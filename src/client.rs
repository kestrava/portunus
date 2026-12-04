use std::io::ErrorKind;
use std::path::Path;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use axum::http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use tokio::net::UnixStream;

use crate::daemon::{
    BackupListResponse, CommandRequest, ErrorResponse, ServerState, StatusResponse,
};

const CLIENT_POLL_INTERVAL: Duration = Duration::from_millis(250);
const START_WAIT_TIMEOUT: Duration = Duration::from_secs(300);
const STOP_WAIT_TIMEOUT: Duration = Duration::from_secs(120);

fn no_daemon_error(socket_path: &Path, err: std::io::Error) -> anyhow::Error {
    anyhow::anyhow!(
        "No Portunus daemon is running (could not connect to '{}': {err}). \
         Run `portunus daemon` or enable the service (`systemctl --user enable --now portunus`).",
        socket_path.display()
    )
}

async fn request_unix_socket(
    socket_path: &Path,
    method: Method,
    uri: &str,
    body: Option<Vec<u8>>,
) -> Result<(StatusCode, Vec<u8>)> {
    let stream = match UnixStream::connect(socket_path).await {
        Ok(s) => s,
        Err(err)
            if matches!(
                err.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused | ErrorKind::ConnectionReset
            ) =>
        {
            return Err(no_daemon_error(socket_path, err));
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "Failed to connect to Portunus daemon at '{}'",
                    socket_path.display()
                )
            });
        }
    };

    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .context("Failed to perform HTTP handshake with Portunus daemon")?;

    tokio::spawn(async move {
        if let Err(err) = conn.await {
            eprintln!("Daemon connection error: {err}");
        }
    });

    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("Host", "localhost");

    let body_bytes = match body {
        Some(b) => {
            builder = builder.header("Content-Type", "application/json");
            Bytes::from(b)
        }
        None => Bytes::new(),
    };

    let req = builder
        .body(Full::new(body_bytes))
        .context("Failed to build HTTP request")?;

    let resp = sender
        .send_request(req)
        .await
        .context("Failed to send request to Portunus daemon")?;

    let status = resp.status();
    let collected = resp
        .into_body()
        .collect()
        .await
        .context("Failed to read response from Portunus daemon")?;

    Ok((status, collected.to_bytes().to_vec()))
}

async fn fetch_status(socket_path: &Path) -> Result<StatusResponse> {
    let (code, body) =
        request_unix_socket(socket_path, Method::GET, "/server/status", None).await?;
    if !code.is_success() {
        let msg = parse_error_message(&body, code);
        bail!("{msg}");
    }
    serde_json::from_slice(&body).context("Failed to parse daemon status response")
}

fn parse_error_message(body: &[u8], code: StatusCode) -> String {
    if let Ok(err) = serde_json::from_slice::<ErrorResponse>(body) {
        return err.error;
    }
    let text = String::from_utf8_lossy(body).trim().to_string();
    if text.is_empty() {
        format!("Daemon returned HTTP {code}")
    } else {
        format!("Daemon returned HTTP {code}: {text}")
    }
}

pub async fn status_command(socket_path: &Path) -> Result<()> {
    let resp = fetch_status(socket_path).await?;
    println!("{}", resp.status);
    if let Some(err) = resp.last_error {
        eprintln!("Last error: {err}");
    }
    Ok(())
}

fn encode_query_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

pub async fn start_command(socket_path: &Path, mc_version: Option<&str>) -> Result<()> {
    start_command_with_timeout(socket_path, mc_version, START_WAIT_TIMEOUT).await
}

pub async fn start_command_with_timeout(
    socket_path: &Path,
    mc_version: Option<&str>,
    timeout: Duration,
) -> Result<()> {
    let uri = match mc_version {
        Some(v) => format!("/server/start?mc_version={}", encode_query_component(v)),
        None => "/server/start".to_string(),
    };

    let (code, body) = request_unix_socket(socket_path, Method::POST, &uri, None).await?;
    if !code.is_success() {
        bail!("{}", parse_error_message(&body, code));
    }

    println!("Starting server...");
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if tokio::time::Instant::now() >= deadline {
            bail!(
                "Timed out after {}s waiting for the server to start. Check the daemon logs (e.g. `journalctl --user -u portunus` or the web UI) for details.",
                timeout.as_secs()
            );
        }
        tokio::time::sleep(
            CLIENT_POLL_INTERVAL
                .min(deadline.saturating_duration_since(tokio::time::Instant::now())),
        )
        .await;
        let resp = fetch_status(socket_path).await?;
        match resp.status {
            ServerState::Running => {
                println!("Server is running.");
                return Ok(());
            }
            ServerState::Stopped => {
                if let Some(err) = resp.last_error {
                    bail!("{err}");
                }
                bail!("Server stopped unexpectedly during startup.");
            }
            ServerState::Starting | ServerState::Stopping => {}
        }
    }
}

pub async fn stop_command(socket_path: &Path) -> Result<()> {
    let (code, body) = request_unix_socket(socket_path, Method::POST, "/server/stop", None).await?;
    if !code.is_success() {
        bail!("{}", parse_error_message(&body, code));
    }

    println!("Stopping server...");
    let deadline = tokio::time::Instant::now() + STOP_WAIT_TIMEOUT;
    loop {
        let resp = fetch_status(socket_path).await?;
        if resp.status == ServerState::Stopped {
            println!("Server stopped cleanly.");
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            bail!(
                "Timed out after {}s waiting for the server to stop.",
                STOP_WAIT_TIMEOUT.as_secs()
            );
        }
        tokio::time::sleep(CLIENT_POLL_INTERVAL).await;
    }
}

pub async fn console_command(socket_path: &Path, args: &[String]) -> Result<()> {
    let raw = args.join(" ");
    let payload = serde_json::to_vec(&CommandRequest { command: raw })?;
    let (code, body) =
        request_unix_socket(socket_path, Method::POST, "/server/command", Some(payload)).await?;
    if !code.is_success() {
        bail!("{}", parse_error_message(&body, code));
    }
    println!("Command sent.");
    Ok(())
}

fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut val = bytes as f64;
    let mut unit = 0;
    while val >= 1024.0 && unit + 1 < UNITS.len() {
        val /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{val:.1} {}", UNITS[unit])
    }
}

pub async fn backups_command(socket_path: &Path) -> Result<()> {
    let (code, body) =
        request_unix_socket(socket_path, Method::GET, "/server/backups", None).await?;
    if !code.is_success() {
        bail!("{}", parse_error_message(&body, code));
    }
    let list: BackupListResponse =
        serde_json::from_slice(&body).context("Failed to parse backups response")?;
    if list.backups.is_empty() {
        println!("No backups found.");
        return Ok(());
    }
    for b in list.backups {
        println!("{}\t{}\t{}", b.id, b.created_at, format_bytes(b.size_bytes));
    }
    Ok(())
}

pub async fn backup_command(socket_path: &Path) -> Result<()> {
    let (code, body) = request_unix_socket(
        socket_path,
        Method::POST,
        "/server/backups",
        Some(b"{}".to_vec()),
    )
    .await?;
    if !code.is_success() {
        bail!("{}", parse_error_message(&body, code));
    }

    println!("Backup started...");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(600);
    loop {
        if tokio::time::Instant::now() >= deadline {
            bail!("Timed out waiting for backup to finish.");
        }
        tokio::time::sleep(CLIENT_POLL_INTERVAL).await;
        let resp = fetch_status(socket_path).await?;
        if !resp.backing_up {
            if let Some(err) = resp.last_error {
                bail!("{err}");
            }
            println!("Backup completed.");
            return Ok(());
        }
    }
}

pub async fn restore_command(socket_path: &Path, id: &str, yes: bool) -> Result<()> {
    if !yes {
        bail!("Restore is destructive and replaces the server directory. Pass --yes to confirm.");
    }
    let uri = format!("/server/backups/{}/restore", encode_query_component(id));
    let (code, body) =
        request_unix_socket(socket_path, Method::POST, &uri, Some(b"{}".to_vec())).await?;
    if !code.is_success() {
        bail!("{}", parse_error_message(&body, code));
    }

    println!("Restoring backup '{id}'...");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(600);
    loop {
        if tokio::time::Instant::now() >= deadline {
            bail!("Timed out waiting for restore to finish.");
        }
        tokio::time::sleep(CLIENT_POLL_INTERVAL).await;
        let resp = fetch_status(socket_path).await?;
        if !resp.restoring {
            if let Some(err) = resp.last_error {
                bail!("{err}");
            }
            println!("Restore completed.");
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use tokio::sync::Notify;

    use crate::container::{
        CommandOutput, CommandRunner, CommandStatus, ContainerRunConfig, ContainerRuntime,
        PodmanRuntime, ServerProcess, ServerStopSender, DEFAULT_JAVA_IMAGE, MINECRAFT_PORT,
    };
    use crate::daemon::{bind_unix_socket, router, DaemonController};
    use crate::server::{PreparedServer, ServerPreparer};

    #[tokio::test]
    async fn cli_commands_print_daemon_hint_when_no_daemon_is_running() {
        let missing_socket = std::env::temp_dir().join(format!(
            "portunus-missing-daemon-{}/portunus.sock",
            std::process::id()
        ));

        for err in [
            status_command(&missing_socket).await.unwrap_err(),
            start_command(&missing_socket, None).await.unwrap_err(),
            stop_command(&missing_socket).await.unwrap_err(),
            console_command(&missing_socket, &["list".to_string()])
                .await
                .unwrap_err(),
        ] {
            let msg = err.to_string();
            assert!(
                msg.contains("No Portunus daemon is running"),
                "unexpected message: {msg}"
            );
            assert!(
                msg.contains("run `portunus daemon` or enable the service")
                    || msg.contains("Run `portunus daemon` or enable the service"),
                "missing hint in message: {msg}"
            );
        }
    }

    struct ClientTestStopSender {
        exit_notify: Arc<Notify>,
    }

    impl ServerStopSender for ClientTestStopSender {
        fn send_stop(&self) -> Result<()> {
            self.exit_notify.notify_waiters();
            Ok(())
        }

        fn send_command(&self, _command: &str) -> Result<()> {
            Ok(())
        }
    }

    struct ClientTestProcess {
        stop_sender: Option<Box<dyn ServerStopSender>>,
        exit_notify: Arc<Notify>,
    }

    impl ServerProcess for ClientTestProcess {
        fn take_stop_sender(&mut self) -> Option<Box<dyn ServerStopSender>> {
            self.stop_sender.take()
        }

        fn wait(&mut self) -> Result<CommandStatus> {
            tokio::runtime::Handle::current().block_on(self.exit_notify.notified());
            Ok(CommandStatus {
                success: true,
                exit_code: Some(0),
            })
        }
    }

    struct ClientTestRunner {
        spawned: Arc<AtomicBool>,
        exit_notify: Arc<Notify>,
    }

    impl CommandRunner for ClientTestRunner {
        fn output(&self, _program: &str, _args: &[&str]) -> std::io::Result<CommandOutput> {
            Ok(CommandOutput {
                success: true,
                exit_code: Some(0),
                stdout: String::new(),
                stderr: String::new(),
            })
        }

        fn run_inherited(&self, _program: &str, _args: &[&str]) -> std::io::Result<CommandStatus> {
            Ok(CommandStatus {
                success: true,
                exit_code: Some(0),
            })
        }

        fn spawn_interactive(
            &self,
            _program: &str,
            _args: &[String],
        ) -> std::io::Result<Box<dyn ServerProcess>> {
            self.spawned.store(true, Ordering::SeqCst);
            Ok(Box::new(ClientTestProcess {
                stop_sender: Some(Box::new(ClientTestStopSender {
                    exit_notify: Arc::clone(&self.exit_notify),
                })),
                exit_notify: Arc::clone(&self.exit_notify),
            }))
        }
    }

    struct ClientTestPreparer;

    impl ServerPreparer for ClientTestPreparer {
        fn prepare(
            &self,
            dir: &Path,
            _mc_version: Option<&str>,
            _runtime: &dyn ContainerRuntime,
        ) -> Result<PreparedServer> {
            Ok(PreparedServer {
                mc_version: "26.3".to_string(),
                build_id: 270,
                container_config: ContainerRunConfig {
                    container_name: "portunus-client-test".to_string(),
                    host_dir: dir.to_path_buf(),
                    image: DEFAULT_JAVA_IMAGE.to_string(),
                    jar_name: "paper-26.3-270.jar".to_string(),
                    port: MINECRAFT_PORT,
                },
            })
        }
    }

    #[tokio::test]
    async fn client_start_status_stop_roundtrip_over_unix_socket() {
        let tmp = std::env::temp_dir().join(format!("portunus-client-e2e-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let sock_path = tmp.join("portunus.sock");

        let exit_notify = Arc::new(Notify::new());
        let spawned = Arc::new(AtomicBool::new(false));
        let runner = ClientTestRunner {
            spawned: Arc::clone(&spawned),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-e2e-server"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(ClientTestPreparer),
            Duration::from_secs(5),
        ));

        let listener = bind_unix_socket(&sock_path).unwrap();
        let app = router(Arc::clone(&controller));
        let shutdown = Arc::new(Mutex::new(None::<tokio::sync::oneshot::Sender<()>>));
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        *shutdown.lock().unwrap() = Some(tx);

        let server_handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await
                .unwrap();
        });

        assert_eq!(
            fetch_status(&sock_path).await.unwrap().status,
            ServerState::Stopped
        );
        assert!(console_command(&sock_path, &["list".to_string()])
            .await
            .is_err());
        start_command(&sock_path, Some("26.3")).await.unwrap();
        assert!(spawned.load(Ordering::SeqCst));
        assert_eq!(
            fetch_status(&sock_path).await.unwrap().status,
            ServerState::Running
        );
        console_command(
            &sock_path,
            &[
                "whitelist".to_string(),
                "add".to_string(),
                "Steve".to_string(),
            ],
        )
        .await
        .unwrap();
        stop_command(&sock_path).await.unwrap();
        assert_eq!(
            fetch_status(&sock_path).await.unwrap().status,
            ServerState::Stopped
        );

        if let Some(tx) = shutdown.lock().unwrap().take() {
            let _ = tx.send(());
        }
        let _ = server_handle.await;
        let _ = fs::remove_dir_all(&tmp);
    }

    struct SlowPreparer {
        delay: Duration,
    }

    impl ServerPreparer for SlowPreparer {
        fn prepare(
            &self,
            dir: &Path,
            _mc_version: Option<&str>,
            _runtime: &dyn ContainerRuntime,
        ) -> Result<PreparedServer> {
            std::thread::sleep(self.delay);
            Ok(PreparedServer {
                mc_version: "26.3".to_string(),
                build_id: 270,
                container_config: ContainerRunConfig {
                    container_name: "portunus-client-timeout-test".to_string(),
                    host_dir: dir.to_path_buf(),
                    image: DEFAULT_JAVA_IMAGE.to_string(),
                    jar_name: "paper-26.3-270.jar".to_string(),
                    port: MINECRAFT_PORT,
                },
            })
        }
    }

    #[tokio::test]
    async fn client_start_times_out_with_daemon_logs_message() {
        let tmp =
            std::env::temp_dir().join(format!("portunus-client-timeout-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let sock_path = tmp.join("portunus.sock");

        let exit_notify = Arc::new(Notify::new());
        let spawned = Arc::new(AtomicBool::new(false));
        let runner = ClientTestRunner {
            spawned,
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-timeout-server"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(SlowPreparer {
                delay: Duration::from_millis(300),
            }),
            Duration::from_secs(5),
        ));

        let listener = bind_unix_socket(&sock_path).unwrap();
        let app = router(Arc::clone(&controller));
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();

        let server_handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await
                .unwrap();
        });

        let err = start_command_with_timeout(&sock_path, None, Duration::from_millis(50))
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("Timed out"), "unexpected error: {msg}");
        assert!(msg.contains("daemon logs"), "unexpected error: {msg}");

        let _ = tx.send(());
        let _ = server_handle.await;
        let _ = fs::remove_dir_all(&tmp);
    }
}
