use std::fmt;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use axum::extract::{Query, Request, State};
use axum::http::{header, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::Notify;

use crate::container::{ContainerRuntime, PodmanRuntime, ServerStopSender, SystemCommandRunner};
use crate::server::{DefaultServerPreparer, ServerPreparer, GRACEFUL_STOP_TIMEOUT_SECS};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ServerState {
    Stopped,
    Starting,
    Running,
    Stopping,
}

impl fmt::Display for ServerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stopped => f.write_str("stopped"),
            Self::Starting => f.write_str("starting"),
            Self::Running => f.write_str("running"),
            Self::Stopping => f.write_str("stopping"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusResponse {
    pub status: ServerState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StartRequest {
    #[serde(default)]
    pub mc_version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandRequest {
    pub command: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandResponse {
    pub ok: bool,
}

struct DaemonInner {
    state: ServerState,
    last_error: Option<String>,
    stop_sender: Option<Arc<dyn ServerStopSender>>,
    active_container_name: Option<String>,
}

pub struct DaemonController {
    dir: PathBuf,
    runtime: Arc<dyn ContainerRuntime>,
    preparer: Arc<dyn ServerPreparer>,
    graceful_stop_timeout: Duration,
    inner: Mutex<DaemonInner>,
    state_notify: Arc<Notify>,
}

impl DaemonController {
    pub fn new(
        dir: PathBuf,
        runtime: Arc<dyn ContainerRuntime>,
        preparer: Arc<dyn ServerPreparer>,
        graceful_stop_timeout: Duration,
    ) -> Self {
        Self {
            dir,
            runtime,
            preparer,
            graceful_stop_timeout,
            inner: Mutex::new(DaemonInner {
                state: ServerState::Stopped,
                last_error: None,
                stop_sender: None,
                active_container_name: None,
            }),
            state_notify: Arc::new(Notify::new()),
        }
    }

    pub fn status(&self) -> StatusResponse {
        let guard = self.inner.lock().expect("daemon state lock poisoned");
        StatusResponse {
            status: guard.state,
            last_error: guard.last_error.clone(),
        }
    }

    pub fn start(
        self: &Arc<Self>,
        mc_version: Option<String>,
    ) -> Result<StatusResponse, (StatusCode, String)> {
        {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            match guard.state {
                ServerState::Stopped => {
                    guard.state = ServerState::Starting;
                    guard.last_error = None;
                }
                ServerState::Starting => {
                    return Err((
                        StatusCode::CONFLICT,
                        "Server is already starting.".to_string(),
                    ));
                }
                ServerState::Running => {
                    return Err((
                        StatusCode::CONFLICT,
                        "Server is already running.".to_string(),
                    ));
                }
                ServerState::Stopping => {
                    return Err((
                        StatusCode::CONFLICT,
                        "Server is currently stopping; please wait.".to_string(),
                    ));
                }
            }
        }
        self.state_notify.notify_waiters();

        let controller = Arc::clone(self);
        tokio::spawn(async move {
            controller.run_start_task(mc_version).await;
        });

        Ok(StatusResponse {
            status: ServerState::Starting,
            last_error: None,
        })
    }

    async fn run_start_task(self: Arc<Self>, mc_version: Option<String>) {
        let dir = self.dir.clone();
        let runtime = Arc::clone(&self.runtime);
        let preparer = Arc::clone(&self.preparer);

        let prep_result = tokio::task::spawn_blocking(move || {
            let prepared = preparer.prepare(&dir, mc_version.as_deref(), runtime.as_ref())?;
            let container_name = prepared.container_config.container_name.clone();
            // Clean up any stale container with the same name left behind by an earlier crash.
            let _ = runtime.remove_container_force(&container_name);

            println!(
                "Starting Paper {} (build {}) in container '{}'...",
                prepared.mc_version, prepared.build_id, container_name
            );

            match runtime.spawn_server(&prepared.container_config) {
                Ok(process) => Ok((container_name, process)),
                Err(err) => {
                    let _ = runtime.remove_container_force(&container_name);
                    Err(err)
                }
            }
        })
        .await;

        let (container_name, mut process) = match prep_result {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                self.fail_start(format!("{err:#}"));
                return;
            }
            Err(join_err) => {
                self.fail_start(format!("Start task panicked: {join_err}"));
                return;
            }
        };

        let stop_sender = process.take_stop_sender().map(Arc::from);

        {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            guard.state = ServerState::Running;
            guard.stop_sender = stop_sender;
            guard.active_container_name = Some(container_name.clone());
        }
        self.state_notify.notify_waiters();

        // Wait for the container process to exit in a blocking task.
        let wait_result = tokio::task::spawn_blocking(move || process.wait()).await;

        let mut error_msg = None;
        let should_force_rm = match wait_result {
            Ok(Ok(status)) if status.success => false,
            Ok(Ok(status)) => {
                error_msg = Some(format!(
                    "Paper server container exited with status: {:?}",
                    status.exit_code
                ));
                true
            }
            Ok(Err(err)) => {
                error_msg = Some(format!("Failed while waiting for container: {err:#}"));
                true
            }
            Err(join_err) => {
                error_msg = Some(format!("Container wait task panicked: {join_err}"));
                true
            }
        };

        if should_force_rm {
            let runtime = Arc::clone(&self.runtime);
            let cname = container_name.clone();
            let _ =
                tokio::task::spawn_blocking(move || runtime.remove_container_force(&cname)).await;
        }

        {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            let was_stopping = guard.state == ServerState::Stopping;
            guard.state = ServerState::Stopped;
            guard.stop_sender = None;
            guard.active_container_name = None;
            if !was_stopping {
                if let Some(msg) = error_msg {
                    eprintln!("Server error: {msg}");
                    guard.last_error = Some(msg);
                }
            }
        }
        self.state_notify.notify_waiters();
        println!("Paper server exited.");
    }

    fn fail_start(&self, msg: String) {
        eprintln!("Failed to start server: {msg}");
        {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            guard.state = ServerState::Stopped;
            guard.stop_sender = None;
            guard.active_container_name = None;
            guard.last_error = Some(msg);
        }
        self.state_notify.notify_waiters();
    }

    pub fn stop(self: &Arc<Self>) -> Result<StatusResponse, (StatusCode, String)> {
        let (stop_sender, container_name) = {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            match guard.state {
                ServerState::Stopped => {
                    return Err((
                        StatusCode::CONFLICT,
                        "No server is currently running.".to_string(),
                    ));
                }
                ServerState::Starting => {
                    return Err((
                        StatusCode::CONFLICT,
                        "Server is currently starting; please wait.".to_string(),
                    ));
                }
                ServerState::Stopping => {
                    return Ok(StatusResponse {
                        status: ServerState::Stopping,
                        last_error: guard.last_error.clone(),
                    });
                }
                ServerState::Running => {
                    guard.state = ServerState::Stopping;
                    (
                        guard.stop_sender.clone(),
                        guard.active_container_name.clone(),
                    )
                }
            }
        };
        self.state_notify.notify_waiters();

        let controller = Arc::clone(self);
        tokio::spawn(async move {
            controller.run_stop_task(stop_sender, container_name).await;
        });

        Ok(StatusResponse {
            status: ServerState::Stopping,
            last_error: None,
        })
    }

    async fn run_stop_task(
        self: Arc<Self>,
        stop_sender: Option<Arc<dyn ServerStopSender>>,
        container_name: Option<String>,
    ) {
        println!("Stopping Paper server gracefully...");
        if let Some(sender) = stop_sender {
            let _ = tokio::task::spawn_blocking(move || sender.send_stop()).await;
        }

        if self.wait_until_stopped(self.graceful_stop_timeout).await {
            return;
        }

        if let Some(cname) = container_name {
            eprintln!(
                "Server did not exit within {}s; running `podman stop {cname}`...",
                self.graceful_stop_timeout.as_secs()
            );
            let runtime = Arc::clone(&self.runtime);
            let cname_stop = cname.clone();
            let _ = tokio::task::spawn_blocking(move || runtime.stop_container(&cname_stop)).await;

            if self.wait_until_stopped(Duration::from_secs(5)).await {
                return;
            }

            eprintln!("Container '{cname}' still running; running `podman rm -f {cname}`...");
            let runtime = Arc::clone(&self.runtime);
            let _ =
                tokio::task::spawn_blocking(move || runtime.remove_container_force(&cname)).await;
            let _ = self.wait_until_stopped(Duration::from_secs(5)).await;
        }
    }

    async fn wait_until_stopped(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.state_notify.notified();
            {
                let guard = self.inner.lock().expect("daemon state lock poisoned");
                if guard.state == ServerState::Stopped {
                    return true;
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return false;
            }
            if tokio::time::timeout(deadline - now, notified)
                .await
                .is_err()
            {
                let guard = self.inner.lock().expect("daemon state lock poisoned");
                return guard.state == ServerState::Stopped;
            }
        }
    }

    pub async fn shutdown(self: &Arc<Self>) {
        loop {
            let state = {
                let guard = self.inner.lock().expect("daemon state lock poisoned");
                guard.state
            };
            match state {
                ServerState::Stopped => break,
                ServerState::Starting => {
                    let notified = self.state_notify.notified();
                    let _ = tokio::time::timeout(Duration::from_secs(1), notified).await;
                }
                ServerState::Running => {
                    let _ = self.stop();
                    let _ = self
                        .wait_until_stopped(self.graceful_stop_timeout + Duration::from_secs(15))
                        .await;
                    break;
                }
                ServerState::Stopping => {
                    let _ = self
                        .wait_until_stopped(self.graceful_stop_timeout + Duration::from_secs(15))
                        .await;
                    break;
                }
            }
        }
    }

    pub async fn send_command(&self, raw_command: &str) -> Result<(), (StatusCode, String)> {
        let cmd =
            validate_console_command(raw_command).map_err(|msg| (StatusCode::BAD_REQUEST, msg))?;

        let sender = {
            let guard = self.inner.lock().expect("daemon state lock poisoned");
            if guard.state != ServerState::Running {
                return Err((
                    StatusCode::CONFLICT,
                    format!("Server is not running (current status: {}).", guard.state),
                ));
            }
            guard.stop_sender.clone()
        };

        let Some(sender) = sender else {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Server console stdin is unavailable.".to_string(),
            ));
        };

        tokio::task::spawn_blocking(move || sender.send_command(&cmd))
            .await
            .map_err(|err| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to execute console command task: {err}"),
                )
            })?
            .map_err(|err| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to send console command: {err:#}"),
                )
            })?;

        Ok(())
    }
}

pub fn validate_console_command(raw: &str) -> Result<String, String> {
    if raw.chars().any(|c| c.is_control()) {
        return Err("Command contains invalid control characters or newlines.".to_string());
    }

    let trimmed = raw.trim();
    let cmd = trimmed.strip_prefix('/').unwrap_or(trimmed).trim();

    if cmd.is_empty() {
        return Err("Command cannot be empty.".to_string());
    }

    if cmd
        .split_whitespace()
        .next()
        .is_some_and(|first| first.eq_ignore_ascii_case("stop"))
    {
        return Err("Cannot run 'stop' via console; use `portunus stop` instead.".to_string());
    }

    Ok(cmd.to_string())
}

const INDEX_HTML: &str = include_str!("web/index.html");

pub fn router(controller: Arc<DaemonController>) -> Router {
    Router::new()
        .route("/server/status", get(handle_status))
        .route("/server/start", post(handle_start))
        .route("/server/stop", post(handle_stop))
        .route("/server/command", post(handle_command))
        .with_state(controller)
}

pub fn web_router(controller: Arc<DaemonController>, web_port: u16) -> Router {
    router(controller)
        .route("/", get(handle_index))
        .layer(middleware::from_fn_with_state(
            web_port,
            csrf_protection_middleware,
        ))
}

async fn handle_index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

fn is_allowed_origin(origin: &str, web_port: u16) -> bool {
    let normalized = origin.trim();
    if normalized.eq_ignore_ascii_case(&format!("http://127.0.0.1:{web_port}"))
        || normalized.eq_ignore_ascii_case(&format!("http://localhost:{web_port}"))
    {
        return true;
    }
    if web_port == 80
        && (normalized.eq_ignore_ascii_case("http://127.0.0.1")
            || normalized.eq_ignore_ascii_case("http://localhost"))
    {
        return true;
    }
    false
}

fn is_json_content_type(content_type: &str) -> bool {
    let media_type = content_type.split(';').next().unwrap_or("").trim();
    media_type.eq_ignore_ascii_case("application/json")
}

async fn csrf_protection_middleware(
    State(web_port): State<u16>,
    req: Request,
    next: Next,
) -> Response {
    if matches!(*req.method(), Method::GET | Method::HEAD) {
        return next.run(req).await;
    }

    let origin_ok = req
        .headers()
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|origin| is_allowed_origin(origin, web_port));

    if !origin_ok {
        return (
            StatusCode::FORBIDDEN,
            Json(ErrorResponse {
                error: "Forbidden: missing or invalid Origin header.".to_string(),
            }),
        )
            .into_response();
    }

    let content_type_ok = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(is_json_content_type);

    if !content_type_ok {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Json(ErrorResponse {
                error: "Content-Type must be application/json.".to_string(),
            }),
        )
            .into_response();
    }

    next.run(req).await
}

async fn handle_status(State(controller): State<Arc<DaemonController>>) -> Json<StatusResponse> {
    Json(controller.status())
}

fn validate_mc_version(version: &str) -> bool {
    !version.is_empty()
        && version.len() <= 64
        && version
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

async fn handle_start(
    State(controller): State<Arc<DaemonController>>,
    Query(req): Query<StartRequest>,
) -> Response {
    if let Some(ref version) = req.mc_version {
        if !validate_mc_version(version) {
            return (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "Invalid mc_version parameter.".to_string(),
                }),
            )
                .into_response();
        }
    }

    match controller.start(req.mc_version) {
        Ok(status) => (StatusCode::ACCEPTED, Json(status)).into_response(),
        Err((code, error)) => (code, Json(ErrorResponse { error })).into_response(),
    }
}

async fn handle_stop(State(controller): State<Arc<DaemonController>>) -> Response {
    match controller.stop() {
        Ok(status) => (StatusCode::ACCEPTED, Json(status)).into_response(),
        Err((code, error)) => (code, Json(ErrorResponse { error })).into_response(),
    }
}

async fn handle_command(
    State(controller): State<Arc<DaemonController>>,
    Json(req): Json<CommandRequest>,
) -> Response {
    match controller.send_command(&req.command).await {
        Ok(()) => (StatusCode::OK, Json(CommandResponse { ok: true })).into_response(),
        Err((code, error)) => (code, Json(ErrorResponse { error })).into_response(),
    }
}

pub fn bind_unix_socket(socket_path: &Path) -> Result<UnixListener> {
    if let Some(parent) = socket_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("Failed to create socket directory '{}'", parent.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(parent, fs::Permissions::from_mode(0o700)).with_context(|| {
                format!(
                    "Failed to set permissions 0700 on socket directory '{}'",
                    parent.display()
                )
            })?;
        }
    }

    if socket_path.exists() {
        if StdUnixStream::connect(socket_path).is_ok() {
            bail!(
                "A Portunus daemon is already running (socket '{}' is active).",
                socket_path.display()
            );
        }
        fs::remove_file(socket_path).with_context(|| {
            format!(
                "Failed to remove stale socket file '{}'",
                socket_path.display()
            )
        })?;
    }

    let listener = UnixListener::bind(socket_path)
        .with_context(|| format!("Failed to bind Unix socket at '{}'", socket_path.display()))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(socket_path, fs::Permissions::from_mode(0o600)).with_context(|| {
            format!(
                "Failed to set permissions 0600 on socket '{}'",
                socket_path.display()
            )
        })?;
    }

    Ok(listener)
}

pub async fn bind_web_listener(web_port: u16) -> Result<(TcpListener, u16)> {
    let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, web_port));
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("Failed to bind web UI listener on {addr}"))?;
    let actual_port = listener
        .local_addr()
        .context("Failed to read web UI listener address")?
        .port();
    Ok((listener, actual_port))
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

pub async fn run_daemon(dir: &Path, socket_path: &Path, web_port: u16) -> Result<()> {
    let runtime = Arc::new(PodmanRuntime::new(SystemCommandRunner));
    let preparer = Arc::new(DefaultServerPreparer);
    let controller = Arc::new(DaemonController::new(
        dir.to_path_buf(),
        runtime,
        preparer,
        Duration::from_secs(GRACEFUL_STOP_TIMEOUT_SECS),
    ));

    let unix_listener = bind_unix_socket(socket_path)?;
    let (web_listener, actual_web_port) = match bind_web_listener(web_port).await {
        Ok(res) => res,
        Err(err) => {
            let _ = fs::remove_file(socket_path);
            return Err(err);
        }
    };

    println!(
        "Portunus daemon listening on {} and http://127.0.0.1:{} (server dir: {})",
        socket_path.display(),
        actual_web_port,
        dir.display()
    );

    let unix_app = router(Arc::clone(&controller));
    let web_app = web_router(Arc::clone(&controller), actual_web_port);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let shutdown_controller = Arc::clone(&controller);
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        eprintln!("\nReceived shutdown signal, stopping daemon...");
        shutdown_controller.shutdown().await;
        let _ = shutdown_tx.send(true);
    });

    let mut unix_shutdown = shutdown_rx.clone();
    let unix_server = async move {
        axum::serve(unix_listener, unix_app)
            .with_graceful_shutdown(async move {
                let _ = unix_shutdown.changed().await;
            })
            .await
            .context("Daemon Unix socket HTTP server error")
    };

    let mut web_shutdown = shutdown_rx;
    let web_server = async move {
        axum::serve(web_listener, web_app)
            .with_graceful_shutdown(async move {
                let _ = web_shutdown.changed().await;
            })
            .await
            .context("Daemon web UI HTTP server error")
    };

    let serve_result = tokio::try_join!(unix_server, web_server);
    let _ = fs::remove_file(socket_path);
    serve_result?;

    println!("Portunus daemon stopped cleanly.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    use crate::container::{
        CommandOutput, CommandRunner, CommandStatus, ContainerRunConfig, ServerProcess,
        DEFAULT_JAVA_IMAGE, MINECRAFT_PORT,
    };
    use crate::server::PreparedServer;

    struct MockStopSender {
        stopped_flag: Arc<AtomicBool>,
        exit_on_stop: bool,
        exit_notify: Arc<Notify>,
    }

    impl ServerStopSender for MockStopSender {
        fn send_stop(&self) -> Result<()> {
            self.stopped_flag.store(true, Ordering::SeqCst);
            if self.exit_on_stop {
                self.exit_notify.notify_waiters();
            }
            Ok(())
        }

        fn send_command(&self, _command: &str) -> Result<()> {
            Ok(())
        }
    }

    struct MockServerProcess {
        stop_sender: Option<Box<dyn ServerStopSender>>,
        exit_notify: Arc<Notify>,
        exit_status: Arc<Mutex<CommandStatus>>,
    }

    impl MockServerProcess {
        fn new(
            stopped_flag: Arc<AtomicBool>,
            exit_on_stop: bool,
            exit_notify: Arc<Notify>,
            exit_status: Arc<Mutex<CommandStatus>>,
        ) -> Self {
            let sender = MockStopSender {
                stopped_flag,
                exit_on_stop,
                exit_notify: Arc::clone(&exit_notify),
            };
            Self {
                stop_sender: Some(Box::new(sender)),
                exit_notify,
                exit_status,
            }
        }
    }

    impl ServerProcess for MockServerProcess {
        fn take_stop_sender(&mut self) -> Option<Box<dyn ServerStopSender>> {
            self.stop_sender.take()
        }

        fn wait(&mut self) -> Result<CommandStatus> {
            let rt = tokio::runtime::Handle::current();
            rt.block_on(self.exit_notify.notified());
            Ok(self.exit_status.lock().unwrap().clone())
        }
    }

    struct MockDaemonRunner {
        stopped_flag: Arc<AtomicBool>,
        exit_on_stop: bool,
        exit_notify: Arc<Notify>,
        exit_status: Arc<Mutex<CommandStatus>>,
        podman_stop_called: Arc<AtomicBool>,
        podman_rm_called: Arc<AtomicBool>,
    }

    impl CommandRunner for MockDaemonRunner {
        fn output(&self, program: &str, args: &[&str]) -> std::io::Result<CommandOutput> {
            assert_eq!(program, "podman");
            match args.first().copied() {
                Some("stop") => {
                    self.podman_stop_called.store(true, Ordering::SeqCst);
                    self.exit_notify.notify_waiters();
                    Ok(CommandOutput {
                        success: true,
                        exit_code: Some(0),
                        stdout: String::new(),
                        stderr: String::new(),
                    })
                }
                Some("rm") => {
                    self.podman_rm_called.store(true, Ordering::SeqCst);
                    self.exit_notify.notify_waiters();
                    Ok(CommandOutput {
                        success: true,
                        exit_code: Some(0),
                        stdout: String::new(),
                        stderr: String::new(),
                    })
                }
                _ => Ok(CommandOutput {
                    success: true,
                    exit_code: Some(0),
                    stdout: String::new(),
                    stderr: String::new(),
                }),
            }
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
            Ok(Box::new(MockServerProcess::new(
                Arc::clone(&self.stopped_flag),
                self.exit_on_stop,
                Arc::clone(&self.exit_notify),
                Arc::clone(&self.exit_status),
            )))
        }
    }

    struct MockPreparer {
        delay: Duration,
    }

    impl ServerPreparer for MockPreparer {
        fn prepare(
            &self,
            dir: &Path,
            _mc_version: Option<&str>,
            _runtime: &dyn ContainerRuntime,
        ) -> Result<PreparedServer> {
            if !self.delay.is_zero() {
                std::thread::sleep(self.delay);
            }
            Ok(PreparedServer {
                mc_version: "26.3".to_string(),
                build_id: 270,
                container_config: ContainerRunConfig {
                    container_name: "portunus-test1234".to_string(),
                    host_dir: dir.to_path_buf(),
                    image: DEFAULT_JAVA_IMAGE.to_string(),
                    jar_name: "paper-26.3-270.jar".to_string(),
                    port: MINECRAFT_PORT,
                },
            })
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn socket_is_created_with_0600_and_parent_0700() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = std::env::temp_dir().join(format!("portunus-sock-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let sock_dir = tmp.join("runtime");
        let sock_path = sock_dir.join("portunus.sock");

        let listener = bind_unix_socket(&sock_path).unwrap();
        let dir_mode = fs::metadata(&sock_dir).unwrap().permissions().mode() & 0o777;
        let sock_mode = fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777;

        assert_eq!(dir_mode, 0o700);
        assert_eq!(sock_mode, 0o600);

        drop(listener);
        let _ = fs::remove_dir_all(&tmp);
    }

    async fn get_status(app: &Router) -> StatusResponse {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/server/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn state_transitions_stopped_starting_running_stopping_stopped() {
        let exit_notify = Arc::new(Notify::new());
        let stopped_flag = Arc::new(AtomicBool::new(false));
        let podman_stop_called = Arc::new(AtomicBool::new(false));
        let podman_rm_called = Arc::new(AtomicBool::new(false));
        let exit_status = Arc::new(Mutex::new(CommandStatus {
            success: true,
            exit_code: Some(0),
        }));

        let runner = MockDaemonRunner {
            stopped_flag: Arc::clone(&stopped_flag),
            exit_on_stop: false, // we'll trigger exit manually to observe `stopping`
            exit_notify: Arc::clone(&exit_notify),
            exit_status: Arc::clone(&exit_status),
            podman_stop_called: Arc::clone(&podman_stop_called),
            podman_rm_called,
        };
        let runtime = Arc::new(PodmanRuntime::new(runner));
        let preparer = Arc::new(MockPreparer {
            delay: Duration::from_millis(50),
        });
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-state-test"),
            runtime,
            preparer,
            Duration::from_secs(5),
        ));
        let app = router(Arc::clone(&controller));

        // 1. Initial state is stopped.
        assert_eq!(get_status(&app).await.status, ServerState::Stopped);

        // 2. POST /server/start transitions to starting.
        let start_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/start")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(start_resp.status(), StatusCode::ACCEPTED);
        assert_eq!(get_status(&app).await.status, ServerState::Starting);

        // 3. Wait for transition to running.
        for _ in 0..40 {
            if get_status(&app).await.status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(get_status(&app).await.status, ServerState::Running);

        // 4. Duplicate POST /server/start returns 409 Conflict.
        let dup_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/start")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dup_resp.status(), StatusCode::CONFLICT);

        // 5. POST /server/stop transitions to stopping and sends `stop` to stdin.
        let stop_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/stop")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stop_resp.status(), StatusCode::ACCEPTED);
        assert_eq!(get_status(&app).await.status, ServerState::Stopping);

        for _ in 0..20 {
            if stopped_flag.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(stopped_flag.load(Ordering::SeqCst));

        // 6. Simulate container exiting cleanly -> transitions to stopped.
        exit_notify.notify_waiters();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        assert_eq!(get_status(&app).await.status, ServerState::Stopped);
        assert!(!podman_stop_called.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn stop_falls_back_to_podman_stop_when_graceful_timeout_expires() {
        let exit_notify = Arc::new(Notify::new());
        let stopped_flag = Arc::new(AtomicBool::new(false));
        let podman_stop_called = Arc::new(AtomicBool::new(false));
        let podman_rm_called = Arc::new(AtomicBool::new(false));
        let exit_status = Arc::new(Mutex::new(CommandStatus {
            success: true,
            exit_code: Some(0),
        }));

        let runner = MockDaemonRunner {
            stopped_flag: Arc::clone(&stopped_flag),
            exit_on_stop: false, // ignore stdin stop so fallback triggers
            exit_notify: Arc::clone(&exit_notify),
            exit_status,
            podman_stop_called: Arc::clone(&podman_stop_called),
            podman_rm_called,
        };
        let runtime = Arc::new(PodmanRuntime::new(runner));
        let preparer = Arc::new(MockPreparer {
            delay: Duration::ZERO,
        });
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-fallback-test"),
            runtime,
            preparer,
            Duration::from_millis(40),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(controller.status().status, ServerState::Running);

        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        assert!(stopped_flag.load(Ordering::SeqCst));
        assert!(podman_stop_called.load(Ordering::SeqCst));
        assert_eq!(controller.status().status, ServerState::Stopped);
    }

    #[tokio::test]
    async fn unexpected_container_exit_transitions_to_stopped_and_records_error() {
        let exit_notify = Arc::new(Notify::new());
        let stopped_flag = Arc::new(AtomicBool::new(false));
        let podman_stop_called = Arc::new(AtomicBool::new(false));
        let podman_rm_called = Arc::new(AtomicBool::new(false));
        let exit_status = Arc::new(Mutex::new(CommandStatus {
            success: false,
            exit_code: Some(137),
        }));

        let runner = MockDaemonRunner {
            stopped_flag,
            exit_on_stop: false,
            exit_notify: Arc::clone(&exit_notify),
            exit_status,
            podman_stop_called,
            podman_rm_called: Arc::clone(&podman_rm_called),
        };
        let runtime = Arc::new(PodmanRuntime::new(runner));
        let preparer = Arc::new(MockPreparer {
            delay: Duration::ZERO,
        });
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-crash-test"),
            runtime,
            preparer,
            Duration::from_secs(5),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(controller.status().status, ServerState::Running);

        // Simulate crash
        exit_notify.notify_waiters();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);

        let st = controller.status();
        assert_eq!(st.status, ServerState::Stopped);
        assert!(st.last_error.unwrap().contains("137"));
        assert!(podman_rm_called.load(Ordering::SeqCst));
    }

    struct RecordingStopSender {
        sent_commands: Arc<Mutex<Vec<String>>>,
        exit_notify: Arc<Notify>,
    }

    impl ServerStopSender for RecordingStopSender {
        fn send_stop(&self) -> Result<()> {
            self.exit_notify.notify_waiters();
            Ok(())
        }

        fn send_command(&self, command: &str) -> Result<()> {
            self.sent_commands
                .lock()
                .unwrap()
                .push(format!("{command}\n"));
            Ok(())
        }
    }

    struct RecordingProcess {
        stop_sender: Option<Box<dyn ServerStopSender>>,
        exit_notify: Arc<Notify>,
    }

    impl ServerProcess for RecordingProcess {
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

    struct RecordingRunner {
        sent_commands: Arc<Mutex<Vec<String>>>,
        exit_notify: Arc<Notify>,
    }

    impl CommandRunner for RecordingRunner {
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
            Ok(Box::new(RecordingProcess {
                stop_sender: Some(Box::new(RecordingStopSender {
                    sent_commands: Arc::clone(&self.sent_commands),
                    exit_notify: Arc::clone(&self.exit_notify),
                })),
                exit_notify: Arc::clone(&self.exit_notify),
            }))
        }
    }

    #[test]
    fn validate_console_command_rules() {
        assert_eq!(
            validate_console_command("whitelist add Steve").unwrap(),
            "whitelist add Steve"
        );
        assert_eq!(
            validate_console_command("  /say hello world  ").unwrap(),
            "say hello world"
        );

        assert!(validate_console_command("").is_err());
        assert!(validate_console_command("   ").is_err());
        assert!(validate_console_command("/").is_err());
        assert!(validate_console_command("say hi\nstop").is_err());
        assert!(validate_console_command("say hi\r\n").is_err());
        assert!(validate_console_command("say\t hi").is_err());
        assert!(validate_console_command("say\x00hi").is_err());

        let stop_err = validate_console_command("stop").unwrap_err();
        assert!(stop_err.contains("portunus stop"));
        assert!(validate_console_command("/STOP")
            .unwrap_err()
            .contains("portunus stop"));
    }

    #[tokio::test]
    async fn console_command_endpoint_forwards_when_running_and_rejects_invalid_or_stopped() {
        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify: Arc::clone(&exit_notify),
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-console-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
        ));
        let app = router(Arc::clone(&controller));

        // 1. Command while stopped returns 409 Conflict.
        let stopped_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/command")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"command":"list"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stopped_resp.status(), StatusCode::CONFLICT);

        // 2. Start server and wait for Running.
        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(controller.status().status, ServerState::Running);

        // 3. Valid command (with leading '/') succeeds and forwards normalized command.
        let ok_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/command")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"command":"/whitelist add Steve"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_resp.status(), StatusCode::OK);
        assert_eq!(
            *sent_commands.lock().unwrap(),
            vec!["whitelist add Steve\n".to_string()]
        );

        // 4. Rejects stop, empty, and multi-line commands with 400 Bad Request.
        for bad_payload in [
            r#"{"command":"stop"}"#,
            r#"{"command":""}"#,
            r#"{"command":"say hi\nwhitelist off"}"#,
        ] {
            let bad_resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/server/command")
                        .header("Content-Type", "application/json")
                        .body(Body::from(bad_payload))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
        }

        // Clean up.
        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
    }

    #[tokio::test]
    async fn bind_web_listener_binds_to_localhost_only() {
        let (listener, port) = bind_web_listener(0).await.unwrap();
        let addr = listener.local_addr().unwrap();
        assert_eq!(addr.ip(), std::net::IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(addr.port(), port);
        assert_ne!(port, 0);
    }

    #[tokio::test]
    async fn web_index_serves_embedded_html() {
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-web-index-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
        ));
        let app = web_router(controller, 8080);

        let resp = app
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let content_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(content_type.starts_with("text/html"));

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let html = std::str::from_utf8(&body).unwrap();
        assert!(html.contains("Portunus"));
        assert!(html.contains("/server/status"));
        assert!(html.contains("/server/start"));
        assert!(html.contains("/server/stop"));
        assert!(html.contains("/server/command"));
    }

    #[tokio::test]
    async fn web_routes_match_socket_api_and_enforce_same_rules() {
        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-web-routes-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
        ));
        let socket_app = router(Arc::clone(&controller));
        let web_app = web_router(Arc::clone(&controller), 8080);

        // Status matches between socket API and web API.
        assert_eq!(get_status(&socket_app).await, get_status(&web_app).await);

        // Start via web route with valid Origin and Content-Type.
        let start_resp = web_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/start")
                    .header(header::ORIGIN, "http://localhost:8080")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(start_resp.status(), StatusCode::ACCEPTED);

        for _ in 0..40 {
            if get_status(&web_app).await.status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(get_status(&socket_app).await.status, ServerState::Running);

        // Valid console command via web route.
        let cmd_resp = web_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/command")
                    .header(header::ORIGIN, "http://127.0.0.1:8080")
                    .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
                    .body(Body::from(r#"{"command":"say hello"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cmd_resp.status(), StatusCode::OK);
        assert_eq!(
            *sent_commands.lock().unwrap(),
            vec!["say hello\n".to_string()]
        );

        // `stop` via console is refused identically to the socket API.
        let socket_stop_cmd_resp = socket_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/command")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"command":"stop"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        let web_stop_cmd_resp = web_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/command")
                    .header(header::ORIGIN, "http://localhost:8080")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"command":"stop"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(socket_stop_cmd_resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(web_stop_cmd_resp.status(), socket_stop_cmd_resp.status());
        let socket_err: ErrorResponse = serde_json::from_slice(
            &axum::body::to_bytes(socket_stop_cmd_resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        let web_err: ErrorResponse = serde_json::from_slice(
            &axum::body::to_bytes(web_stop_cmd_resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(web_err.error, socket_err.error);

        // Stop via web route.
        let stop_resp = web_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/stop")
                    .header(header::ORIGIN, "http://localhost:8080")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stop_resp.status(), StatusCode::ACCEPTED);
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        assert_eq!(get_status(&web_app).await.status, ServerState::Stopped);
    }

    #[tokio::test]
    async fn web_csrf_rejects_wrong_or_missing_origin_and_content_type() {
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-web-csrf-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
        ));
        let web_app = web_router(Arc::clone(&controller), 8080);

        for uri in ["/server/start", "/server/stop", "/server/command"] {
            // Missing Origin -> 403 Forbidden.
            let missing_origin = web_app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(uri)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(missing_origin.status(), StatusCode::FORBIDDEN);

            // Wrong Origin -> 403 Forbidden.
            for bad_origin in [
                "https://evil.example",
                "http://localhost:9999",
                "http://127.0.0.1:9090",
                "null",
            ] {
                let wrong_origin = web_app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method("POST")
                            .uri(uri)
                            .header(header::ORIGIN, bad_origin)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from("{}"))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    wrong_origin.status(),
                    StatusCode::FORBIDDEN,
                    "expected 403 for origin {bad_origin} on {uri}"
                );
            }

            // Missing Content-Type -> 415 Unsupported Media Type.
            let missing_ct = web_app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(uri)
                        .header(header::ORIGIN, "http://localhost:8080")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(missing_ct.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

            // Wrong Content-Type -> 415 Unsupported Media Type.
            for bad_ct in ["text/plain", "application/x-www-form-urlencoded"] {
                let wrong_ct = web_app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method("POST")
                            .uri(uri)
                            .header(header::ORIGIN, "http://127.0.0.1:8080")
                            .header(header::CONTENT_TYPE, bad_ct)
                            .body(Body::from("{}"))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    wrong_ct.status(),
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    "expected 415 for content-type {bad_ct} on {uri}"
                );
            }
        }

        // State must remain untouched after all rejected requests.
        assert_eq!(controller.status().status, ServerState::Stopped);
    }
}
