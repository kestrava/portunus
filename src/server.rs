use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::ChildStdin;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};

use crate::container::{
    canonicalize_dir, container_name_for_dir, ContainerRunConfig, ContainerRuntime, PodmanRuntime,
    SystemCommandRunner, DEFAULT_JAVA_IMAGE, MINECRAFT_PORT,
};
use crate::papermc::PaperClient;

const GRACEFUL_STOP_TIMEOUT_SECS: u64 = 60;
const STOP_TIMEOUT_SECS: u64 = 120;
const DEFAULT_MIN_JAVA_VERSION: u32 = 25;

fn control_dir_from_env(xdg_runtime_dir: Option<&str>) -> PathBuf {
    match xdg_runtime_dir.map(str::trim).filter(|s| !s.is_empty()) {
        Some(dir) => PathBuf::from(dir).join("portunus"),
        None => std::env::temp_dir().join("portunus"),
    }
}

fn control_file_path_for_dir(dir: &Path) -> Result<PathBuf> {
    let container_name = container_name_for_dir(dir)?;
    let xdg = std::env::var("XDG_RUNTIME_DIR").ok();
    Ok(control_dir_from_env(xdg.as_deref()).join(format!("{container_name}.control")))
}

fn validate_java_version(
    detected: Option<u32>,
    required: u32,
    mc_version: &str,
    image: &str,
) -> Result<()> {
    match detected {
        Some(major) if major < required => {
            bail!(
                "Container image '{image}' has Java {major}, which is too old for Paper {mc_version} (requires Java {required} or newer)."
            );
        }
        None => {
            bail!(
                "Could not determine Java version in container image '{image}' from `java -version` output (Paper {mc_version} requires Java {required} or newer)."
            );
        }
        Some(_) => Ok(()),
    }
}

fn generate_control_token() -> Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes)
        .map_err(|err| anyhow::anyhow!("Failed to generate random control token: {err}"))?;
    Ok(hex::encode(bytes))
}

fn write_control_file(path: &Path, port: u16, token: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| {
            format!("Failed to create control directory '{}'", parent.display())
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
        }
    }

    let mut opts = OpenOptions::new();
    opts.write(true).create(true).truncate(true);

    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }

    let mut file = opts
        .open(path)
        .with_context(|| format!("Failed to create control file '{}'", path.display()))?;
    writeln!(file, "{port}")?;
    writeln!(file, "{token}")?;
    file.flush()?;
    Ok(())
}

fn read_control_file(path: &Path) -> Result<(u16, String)> {
    let content = fs::read_to_string(path)
        .with_context(|| format!("Failed to read control file '{}'", path.display()))?;
    let mut lines = content.lines();
    let port_str = lines.next().context("Control file is missing port")?.trim();
    let token = lines
        .next()
        .context("Control file is missing token")?
        .trim()
        .to_string();
    let port: u16 = port_str
        .parse()
        .with_context(|| format!("Invalid port '{port_str}' in control file"))?;
    if token.is_empty() {
        bail!("Control file has an empty token");
    }
    Ok((port, token))
}

pub fn ensure_server_dir_and_eula(dir: &Path) -> Result<()> {
    fs::create_dir_all(dir)
        .with_context(|| format!("Failed to create server directory '{}'", dir.display()))?;

    let eula_path = dir.join("eula.txt");
    let already_accepted = if eula_path.exists() {
        let content = fs::read_to_string(&eula_path)
            .with_context(|| format!("Failed to read '{}'", eula_path.display()))?;
        content.lines().any(|line| line.trim() == "eula=true")
    } else {
        false
    };

    if !already_accepted {
        fs::write(&eula_path, "# Accepted via Portunus\neula=true\n")
            .with_context(|| format!("Failed to write '{}'", eula_path.display()))?;
        println!("Accepted Minecraft EULA in {}", eula_path.display());
    }

    Ok(())
}

fn send_stop_command(stdin_handle: &Arc<Mutex<Option<ChildStdin>>>) -> Result<()> {
    let mut guard = stdin_handle
        .lock()
        .map_err(|_| anyhow::anyhow!("Server stdin lock poisoned"))?;
    if let Some(stdin) = guard.as_mut() {
        stdin
            .write_all(b"stop\n")
            .context("Failed to send 'stop' command to server console")?;
        stdin
            .flush()
            .context("Failed to flush 'stop' command to server console")?;
    }
    Ok(())
}

pub fn start_server(dir: &Path, mc_version: Option<&str>) -> Result<()> {
    let runtime = Arc::new(PodmanRuntime::new(SystemCommandRunner));
    start_server_with_runtime(dir, mc_version, runtime)
}

fn start_server_with_runtime<R: ContainerRuntime + 'static>(
    dir: &Path,
    mc_version: Option<&str>,
    runtime: Arc<R>,
) -> Result<()> {
    if dir.exists() {
        let existing_control_path = control_file_path_for_dir(dir)?;
        if existing_control_path.exists() {
            let running = match read_control_file(&existing_control_path) {
                Ok((port, _)) => TcpStream::connect_timeout(
                    &std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                    Duration::from_secs(1),
                )
                .is_ok(),
                Err(_) => false,
            };

            if running {
                bail!("A server is already running in '{}'.", dir.display());
            }
            let _ = fs::remove_file(&existing_control_path);
        }
    }

    runtime.preflight()?;

    let client = PaperClient::new()?;
    let build = client.resolve_latest_stable(mc_version)?;
    let required_java = build.min_java_version.unwrap_or(DEFAULT_MIN_JAVA_VERSION);
    let detected_java_version = runtime.check_image_java_version(DEFAULT_JAVA_IMAGE)?;
    validate_java_version(
        detected_java_version,
        required_java,
        &build.mc_version,
        DEFAULT_JAVA_IMAGE,
    )?;

    ensure_server_dir_and_eula(dir)?;
    let jar_path = client.download_jar(&build, dir)?;
    let jar_name = jar_path
        .file_name()
        .context("Downloaded JAR path has no filename")?
        .to_string_lossy()
        .into_owned();

    let host_dir = canonicalize_dir(dir)?;
    let container_name = container_name_for_dir(&host_dir)?;
    let control_path = control_file_path_for_dir(&host_dir)?;
    let config = ContainerRunConfig {
        container_name: container_name.clone(),
        host_dir,
        image: DEFAULT_JAVA_IMAGE.to_string(),
        jar_name,
        port: MINECRAFT_PORT,
    };

    let listener = TcpListener::bind("127.0.0.1:0")
        .context("Failed to bind local control socket on 127.0.0.1")?;
    let control_port = listener
        .local_addr()
        .context("Failed to read local control socket address")?
        .port();
    listener
        .set_nonblocking(true)
        .context("Failed to configure control socket")?;

    let token = generate_control_token()?;
    write_control_file(&control_path, control_port, &token)?;

    // Clean up any stale container with the same name left behind by an earlier crash.
    let _ = runtime.remove_container_force(&container_name);

    println!(
        "Starting Paper {} (build {}) in container '{}'...",
        build.mc_version, build.build_id, container_name
    );

    let mut child = match runtime.spawn_server(&config) {
        Ok(child) => child,
        Err(err) => {
            let _ = fs::remove_file(&control_path);
            let _ = runtime.remove_container_force(&container_name);
            return Err(err);
        }
    };

    let child_stdin = child.stdin.take();
    let stdin_handle = Arc::new(Mutex::new(child_stdin));
    let exited_signal = Arc::new((Mutex::new(false), Condvar::new()));

    // Handle Ctrl+C / SIGTERM by sending `stop` to the server console.
    {
        let stdin_ctrlc = Arc::clone(&stdin_handle);
        let _ = ctrlc::set_handler(move || {
            eprintln!("\nReceived interrupt signal, stopping server gracefully...");
            let _ = send_stop_command(&stdin_ctrlc);
        });
    }

    // Forward interactive stdin lines to the Paper console without closing ChildStdin on EOF.
    {
        let stdin_fwd = Arc::clone(&stdin_handle);
        thread::spawn(move || {
            let stdin = std::io::stdin();
            let mut line = String::new();
            loop {
                line.clear();
                match stdin.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if let Ok(mut guard) = stdin_fwd.lock() {
                            if let Some(child_in) = guard.as_mut() {
                                if child_in.write_all(line.as_bytes()).is_err()
                                    || child_in.flush().is_err()
                                {
                                    break;
                                }
                            } else {
                                break;
                            }
                        }
                    }
                }
            }
        });
    }

    // Listen for authenticated `portunus stop` commands over loopback TCP.
    let ipc_thread = {
        let stdin_ipc = Arc::clone(&stdin_handle);
        let signal_ipc = Arc::clone(&exited_signal);
        let runtime_ipc = Arc::clone(&runtime);
        let container_name_ipc = container_name.clone();
        let expected_cmd = format!("{token} stop");
        thread::spawn(move || loop {
            {
                let (lock, _) = &*signal_ipc;
                if let Ok(exited) = lock.lock() {
                    if *exited {
                        break;
                    }
                }
            }

            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                    let mut reader = BufReader::new(match stream.try_clone() {
                        Ok(s) => s,
                        Err(_) => continue,
                    });
                    let mut cmd = String::new();
                    if reader.read_line(&mut cmd).is_ok() && cmd.trim() == expected_cmd {
                        println!("Received stop request; shutting down Paper server...");
                        let _ = send_stop_command(&stdin_ipc);

                        let exited_gracefully = wait_for_exit(
                            &signal_ipc,
                            Duration::from_secs(GRACEFUL_STOP_TIMEOUT_SECS),
                        );

                        if !exited_gracefully {
                            eprintln!(
                                "Server did not exit within {GRACEFUL_STOP_TIMEOUT_SECS}s; running `podman stop {container_name_ipc}`..."
                            );
                            let _ = runtime_ipc.stop_container(&container_name_ipc);
                            if !wait_for_exit(&signal_ipc, Duration::from_secs(5)) {
                                eprintln!(
                                    "Container '{container_name_ipc}' still running; running `podman rm -f {container_name_ipc}`..."
                                );
                                let _ = runtime_ipc.remove_container_force(&container_name_ipc);
                                let _ = wait_for_exit(&signal_ipc, Duration::from_secs(5));
                            }
                        }

                        let _ = stream.write_all(b"stopped\n");
                        let _ = stream.flush();
                        break;
                    }
                }
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(100));
                }
                Err(_) => break,
            }
        })
    };

    let status = child
        .wait()
        .context("Failed while waiting for Paper server container")?;

    // Drop stdin handle so nothing else tries to write to the exited process.
    if let Ok(mut guard) = stdin_handle.lock() {
        *guard = None;
    }

    let _ = fs::remove_file(&control_path);

    {
        let (lock, cvar) = &*exited_signal;
        if let Ok(mut exited) = lock.lock() {
            *exited = true;
            cvar.notify_all();
        }
    }

    let _ = ipc_thread.join();

    if !status.success() {
        let _ = runtime.remove_container_force(&container_name);
        bail!("Paper server container exited with status: {status}");
    }

    println!("Paper server exited cleanly.");
    Ok(())
}

fn wait_for_exit(signal: &Arc<(Mutex<bool>, Condvar)>, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    let (lock, cvar) = &**signal;
    if let Ok(mut exited) = lock.lock() {
        while !*exited {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, wait_result) = match cvar.wait_timeout(exited, remaining) {
                Ok(res) => res,
                Err(_) => return false,
            };
            exited = guard;
            if wait_result.timed_out() && !*exited {
                return false;
            }
        }
        return true;
    }
    false
}

pub fn stop_server(dir: &Path) -> Result<()> {
    if !dir.exists() {
        bail!("No running server found in '{}'.", dir.display());
    }
    let control_path = control_file_path_for_dir(dir)?;
    if !control_path.exists() {
        bail!("No running server found in '{}'.", dir.display());
    }

    let (port, token) = read_control_file(&control_path)?;
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));

    let mut stream = match TcpStream::connect_timeout(&addr, Duration::from_secs(5)) {
        Ok(s) => s,
        Err(err)
            if err.kind() == ErrorKind::ConnectionRefused || err.kind() == ErrorKind::TimedOut =>
        {
            let _ = fs::remove_file(&control_path);
            bail!(
                "No running server found in '{}' (removed stale control file).",
                dir.display()
            );
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!("Failed to connect to running server on 127.0.0.1:{port}")
            });
        }
    };

    let timeout = Duration::from_secs(STOP_TIMEOUT_SECS);
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;

    writeln!(stream, "{token} stop").context("Failed to send stop command to server")?;
    stream.flush()?;

    println!("Stopping server in '{}'...", dir.display());
    let mut reader = BufReader::new(stream);
    let mut response = String::new();
    match reader.read_line(&mut response) {
        Ok(0) => {
            // Socket closed after server exited.
        }
        Ok(_) if response.trim() == "stopped" => {}
        Ok(other) => {
            bail!(
                "Unexpected response from server ({other} bytes): {}",
                response.trim()
            );
        }
        Err(err) if err.kind() == ErrorKind::WouldBlock || err.kind() == ErrorKind::TimedOut => {
            bail!("Timed out after {STOP_TIMEOUT_SECS}s waiting for the server to stop.");
        }
        Err(err) => {
            return Err(err).context("Failed waiting for server shutdown confirmation");
        }
    }

    println!("Server stopped cleanly.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_dir_and_writes_eula() {
        let tmp = std::env::temp_dir().join(format!("portunus-eula-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);

        ensure_server_dir_and_eula(&tmp).unwrap();
        let eula = fs::read_to_string(tmp.join("eula.txt")).unwrap();
        assert!(eula.lines().any(|l| l.trim() == "eula=true"));

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn stop_errors_when_no_server_running() {
        let tmp = std::env::temp_dir().join(format!("portunus-stop-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        let err = stop_server(&tmp).unwrap_err();
        assert!(err.to_string().contains("No running server found"));

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn validate_java_version_rejects_too_old_and_accepts_sufficient() {
        let err = validate_java_version(Some(21), 25, "26.3", DEFAULT_JAVA_IMAGE).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("has Java 21"));
        assert!(msg.contains("too old for Paper 26.3"));
        assert!(msg.contains("requires Java 25 or newer"));

        assert!(validate_java_version(Some(25), 25, "26.3", DEFAULT_JAVA_IMAGE).is_ok());
        assert!(validate_java_version(Some(26), 25, "26.3", DEFAULT_JAVA_IMAGE).is_ok());

        let unparseable_err = validate_java_version(
            crate::container::parse_java_major_version("unparseable java output"),
            25,
            "26.3",
            DEFAULT_JAVA_IMAGE,
        )
        .unwrap_err();
        let unparseable_msg = unparseable_err.to_string();
        assert!(unparseable_msg.contains("Could not determine Java version"));
        assert!(unparseable_msg.contains("requires Java 25 or newer"));
    }

    #[test]
    fn control_dir_prefers_xdg_runtime_dir_and_falls_back_to_temp_dir() {
        assert_eq!(
            control_dir_from_env(Some("/run/user/1000")),
            PathBuf::from("/run/user/1000/portunus")
        );
        assert_eq!(
            control_dir_from_env(Some("  ")),
            std::env::temp_dir().join("portunus")
        );
        assert_eq!(
            control_dir_from_env(None),
            std::env::temp_dir().join("portunus")
        );
    }

    #[test]
    fn control_file_path_is_outside_server_dir() {
        let tmp = std::env::temp_dir().join(format!("portunus-ctrlpath-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        let ctrl_path = control_file_path_for_dir(&tmp).unwrap();
        let canonical_tmp = canonicalize_dir(&tmp).unwrap();
        assert!(!ctrl_path.starts_with(&canonical_tmp));
        assert!(ctrl_path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .ends_with(".control"));

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn control_file_roundtrip_and_token_generation() {
        let tmp = std::env::temp_dir().join(format!("portunus-ctrl-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);

        let path = tmp.join("nested").join("portunus-abc.control");
        let token = generate_control_token().unwrap();
        assert_eq!(token.len(), 64);

        write_control_file(&path, 45678, &token).unwrap();
        let (port, read_token) = read_control_file(&path).unwrap();
        assert_eq!(port, 45678);
        assert_eq!(read_token, token);

        let _ = fs::remove_dir_all(&tmp);
    }
}
