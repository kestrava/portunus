use std::collections::VecDeque;
use std::convert::Infallible;
use std::fmt;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use axum::extract::{Query, Request, State};
use axum::http::{header, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::{broadcast, Notify};

use crate::container::{
    ContainerRuntime, PodmanRuntime, ServerStopSender, SystemCommandRunner, MINECRAFT_PORT,
};
use crate::server::{DefaultServerPreparer, ServerPreparer, GRACEFUL_STOP_TIMEOUT_SECS};
use crate::sleep::{
    bind_sleep_listener_with_retry, spawn_sleep_listener, ActiveSleepListener,
    MinecraftStatusPinger, PlayerCountPinger,
};

pub const LOG_BUFFER_CAPACITY: usize = 1000;
const LOG_BROADCAST_CAPACITY: usize = 1024;
pub const IDLE_POLL_INTERVAL: Duration = Duration::from_secs(30);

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
    #[serde(default)]
    pub sleeping: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub online_players: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_seconds_remaining: Option<u64>,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub seq: u64,
    pub line: String,
}

struct LogBufferInner {
    capacity: usize,
    next_seq: u64,
    lines: VecDeque<LogEntry>,
}

pub struct LogBuffer {
    inner: Mutex<LogBufferInner>,
    tx: broadcast::Sender<LogEntry>,
}

impl LogBuffer {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(LOG_BROADCAST_CAPACITY);
        Self {
            inner: Mutex::new(LogBufferInner {
                capacity: capacity.max(1),
                next_seq: 1,
                lines: VecDeque::with_capacity(capacity.max(1)),
            }),
            tx,
        }
    }

    pub fn push(&self, line: String) {
        let mut guard = self.inner.lock().expect("log buffer lock poisoned");
        let seq = guard.next_seq;
        guard.next_seq += 1;
        let entry = LogEntry { seq, line };
        if guard.lines.len() >= guard.capacity {
            guard.lines.pop_front();
        }
        guard.lines.push_back(entry.clone());
        let _ = self.tx.send(entry);
    }

    pub fn snapshot_and_subscribe(&self) -> (VecDeque<LogEntry>, broadcast::Receiver<LogEntry>) {
        let guard = self.inner.lock().expect("log buffer lock poisoned");
        let rx = self.tx.subscribe();
        let snapshot = guard.lines.clone();
        (snapshot, rx)
    }

    #[cfg(test)]
    pub fn lines(&self) -> Vec<String> {
        let guard = self.inner.lock().expect("log buffer lock poisoned");
        guard.lines.iter().map(|e| e.line.clone()).collect()
    }
}

#[derive(Debug, Clone)]
pub struct IdleTracker {
    idle_timeout: Duration,
    idle_since: Option<tokio::time::Instant>,
    online_players: Option<u32>,
}

impl IdleTracker {
    pub fn new(idle_timeout: Duration) -> Self {
        Self {
            idle_timeout,
            idle_since: None,
            online_players: None,
        }
    }

    pub fn reset(&mut self) {
        self.idle_since = None;
        self.online_players = None;
    }

    pub fn record_ping(&mut self, ping_result: Result<u32>, now: tokio::time::Instant) -> bool {
        match ping_result {
            Ok(0) => {
                self.online_players = Some(0);
                let since = *self.idle_since.get_or_insert(now);
                now.saturating_duration_since(since) >= self.idle_timeout
            }
            Ok(count) => {
                self.online_players = Some(count);
                self.idle_since = None;
                false
            }
            Err(_) => {
                self.online_players = None;
                self.idle_since = None;
                false
            }
        }
    }

    pub fn snapshot(&self, now: tokio::time::Instant) -> (Option<u32>, Option<u64>) {
        let remaining = self.idle_since.map(|since| {
            self.idle_timeout
                .saturating_sub(now.saturating_duration_since(since))
                .as_secs()
        });
        (self.online_players, remaining)
    }
}

struct DaemonInner {
    state: ServerState,
    sleeping: bool,
    idle_tracker: Option<IdleTracker>,
    last_error: Option<String>,
    stop_sender: Option<Arc<dyn ServerStopSender>>,
    active_container_name: Option<String>,
}

pub struct DaemonController {
    dir: PathBuf,
    runtime: Arc<dyn ContainerRuntime>,
    preparer: Arc<dyn ServerPreparer>,
    graceful_stop_timeout: Duration,
    sleep_addr: Option<SocketAddr>,
    sleep_listener: tokio::sync::Mutex<Option<ActiveSleepListener>>,
    shutting_down: AtomicBool,
    inner: Mutex<DaemonInner>,
    state_notify: Arc<Notify>,
    logs: Arc<LogBuffer>,
}

impl DaemonController {
    #[cfg(test)]
    pub fn new(
        dir: PathBuf,
        runtime: Arc<dyn ContainerRuntime>,
        preparer: Arc<dyn ServerPreparer>,
        graceful_stop_timeout: Duration,
    ) -> Self {
        Self::new_with_sleep(dir, runtime, preparer, graceful_stop_timeout, None, None)
    }

    pub fn new_with_sleep(
        dir: PathBuf,
        runtime: Arc<dyn ContainerRuntime>,
        preparer: Arc<dyn ServerPreparer>,
        graceful_stop_timeout: Duration,
        sleep_addr: Option<SocketAddr>,
        idle_timeout: Option<Duration>,
    ) -> Self {
        Self {
            dir,
            runtime,
            preparer,
            graceful_stop_timeout,
            sleep_addr,
            sleep_listener: tokio::sync::Mutex::new(None),
            shutting_down: AtomicBool::new(false),
            inner: Mutex::new(DaemonInner {
                state: ServerState::Stopped,
                sleeping: false,
                idle_tracker: idle_timeout.map(IdleTracker::new),
                last_error: None,
                stop_sender: None,
                active_container_name: None,
            }),
            state_notify: Arc::new(Notify::new()),
            logs: Arc::new(LogBuffer::new(LOG_BUFFER_CAPACITY)),
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub async fn ensure_sleep_listener(self: &Arc<Self>) -> Result<()> {
        let Some(addr) = self.sleep_addr else {
            return Ok(());
        };
        let mut sleep_guard = self.sleep_listener.lock().await;
        if sleep_guard.is_some() {
            return Ok(());
        }
        {
            let inner = self.inner.lock().expect("daemon state lock poisoned");
            if inner.state != ServerState::Stopped || self.shutting_down.load(Ordering::SeqCst) {
                return Ok(());
            }
        }

        let listener = bind_sleep_listener_with_retry(addr, 10, Duration::from_millis(200)).await?;
        let active = spawn_sleep_listener(listener, Arc::clone(self))?;
        *sleep_guard = Some(active);
        {
            let mut inner = self.inner.lock().expect("daemon state lock poisoned");
            inner.sleeping = true;
        }
        Ok(())
    }

    pub async fn release_sleep_listener(&self) {
        let mut sleep_guard = self.sleep_listener.lock().await;
        if let Some(active) = sleep_guard.take() {
            {
                let mut inner = self.inner.lock().expect("daemon state lock poisoned");
                inner.sleeping = false;
            }
            active.stop().await;
        }
    }

    #[cfg(test)]
    pub fn sleep_local_addr(&self) -> Option<SocketAddr> {
        self.sleep_listener
            .try_lock()
            .ok()
            .and_then(|guard| guard.as_ref().map(|active| active.local_addr()))
    }

    pub fn push_log_line(&self, line: String) {
        self.logs.push(line);
    }

    pub fn subscribe_logs(&self) -> (VecDeque<LogEntry>, broadcast::Receiver<LogEntry>) {
        self.logs.snapshot_and_subscribe()
    }

    pub fn status(&self) -> StatusResponse {
        let guard = self.inner.lock().expect("daemon state lock poisoned");
        let (online_players, idle_seconds_remaining) =
            match (guard.state, guard.idle_tracker.as_ref()) {
                (ServerState::Running, Some(tracker)) => {
                    tracker.snapshot(tokio::time::Instant::now())
                }
                _ => (None, None),
            };
        StatusResponse {
            status: guard.state,
            sleeping: guard.sleeping,
            online_players,
            idle_seconds_remaining,
            last_error: guard.last_error.clone(),
        }
    }

    pub fn record_idle_ping(
        self: &Arc<Self>,
        ping_result: Result<u32>,
        now: tokio::time::Instant,
    ) -> bool {
        let auto_stop_timeout = {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            if guard.state != ServerState::Running {
                if let Some(tracker) = &mut guard.idle_tracker {
                    tracker.reset();
                }
                return false;
            }
            let Some(tracker) = &mut guard.idle_tracker else {
                return false;
            };
            if tracker.record_ping(ping_result, now) {
                Some(tracker.idle_timeout)
            } else {
                None
            }
        };

        if let Some(timeout) = auto_stop_timeout {
            let mins = timeout.as_secs() / 60;
            let msg = format!(
                "Auto-stopping server: 0 players online for {mins} minute(s) (sleep mode)."
            );
            println!("{msg}");
            self.push_log_line(msg);
            let _ = self.stop();
            true
        } else {
            false
        }
    }

    pub fn start(
        self: &Arc<Self>,
        mc_version: Option<String>,
    ) -> Result<StatusResponse, (StatusCode, String)> {
        let sleeping = {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            match guard.state {
                ServerState::Stopped => {
                    guard.state = ServerState::Starting;
                    guard.last_error = None;
                    if let Some(tracker) = &mut guard.idle_tracker {
                        tracker.reset();
                    }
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
            guard.sleeping
        };
        self.state_notify.notify_waiters();

        let controller = Arc::clone(self);
        tokio::spawn(async move {
            controller.run_start_task(mc_version).await;
        });

        Ok(StatusResponse {
            status: ServerState::Starting,
            sleeping,
            online_players: None,
            idle_seconds_remaining: None,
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
            Ok::<_, anyhow::Error>(prepared)
        })
        .await;

        let prepared = match prep_result {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                self.fail_start(format!("{err:#}")).await;
                return;
            }
            Err(join_err) => {
                self.fail_start(format!("Start task panicked: {join_err}"))
                    .await;
                return;
            }
        };

        // Release the sleep port listener before Podman binds port 25565.
        self.release_sleep_listener().await;

        let container_name = prepared.container_config.container_name.clone();
        let runtime = Arc::clone(&self.runtime);
        let spawn_result = tokio::task::spawn_blocking(move || {
            println!(
                "Starting Paper {} (build {}) in container '{}'...",
                prepared.mc_version, prepared.build_id, prepared.container_config.container_name
            );

            match runtime.spawn_server(&prepared.container_config) {
                Ok(process) => Ok(process),
                Err(err) => {
                    let _ =
                        runtime.remove_container_force(&prepared.container_config.container_name);
                    Err(err)
                }
            }
        })
        .await;

        let mut process = match spawn_result {
            Ok(Ok(proc_handle)) => proc_handle,
            Ok(Err(err)) => {
                self.fail_start(format!("{err:#}")).await;
                return;
            }
            Err(join_err) => {
                self.fail_start(format!("Start task panicked: {join_err}"))
                    .await;
                return;
            }
        };

        let stop_sender = process.take_stop_sender().map(Arc::from);
        let (stdout_reader, stderr_reader) = process.take_output_readers();

        let stdout_task = stdout_reader.map(|reader| {
            let controller = Arc::clone(&self);
            tokio::task::spawn_blocking(move || {
                read_lines_lossy(reader, |line| {
                    println!("{line}");
                    controller.push_log_line(line);
                });
            })
        });
        let stderr_task = stderr_reader.map(|reader| {
            let controller = Arc::clone(&self);
            tokio::task::spawn_blocking(move || {
                read_lines_lossy(reader, |line| {
                    eprintln!("{line}");
                    controller.push_log_line(line);
                });
            })
        });

        {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            guard.state = ServerState::Running;
            guard.stop_sender = stop_sender;
            guard.active_container_name = Some(container_name.clone());
        }
        self.state_notify.notify_waiters();

        // Wait for the container process to exit in a blocking task.
        let wait_result = tokio::task::spawn_blocking(move || process.wait()).await;

        if let Some(task) = stdout_task {
            let _ = task.await;
        }
        if let Some(task) = stderr_task {
            let _ = task.await;
        }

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

        if let Err(err) = self.ensure_sleep_listener().await {
            eprintln!("Failed to re-bind sleep listener: {err:#}");
        }
    }

    async fn fail_start(self: &Arc<Self>, msg: String) {
        eprintln!("Failed to start server: {msg}");
        {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            guard.state = ServerState::Stopped;
            guard.stop_sender = None;
            guard.active_container_name = None;
            guard.last_error = Some(msg);
        }
        self.state_notify.notify_waiters();

        if let Err(err) = self.ensure_sleep_listener().await {
            eprintln!("Failed to re-bind sleep listener: {err:#}");
        }
    }

    pub fn stop(self: &Arc<Self>) -> Result<StatusResponse, (StatusCode, String)> {
        let (stop_sender, container_name, sleeping) = {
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
                        sleeping: guard.sleeping,
                        online_players: None,
                        idle_seconds_remaining: None,
                        last_error: guard.last_error.clone(),
                    });
                }
                ServerState::Running => {
                    guard.state = ServerState::Stopping;
                    if let Some(tracker) = &mut guard.idle_tracker {
                        tracker.reset();
                    }
                    (
                        guard.stop_sender.clone(),
                        guard.active_container_name.clone(),
                        guard.sleeping,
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
            sleeping,
            online_players: None,
            idle_seconds_remaining: None,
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
        self.shutting_down.store(true, Ordering::SeqCst);
        self.release_sleep_listener().await;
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
        self.release_sleep_listener().await;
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

        let cmd_for_log = cmd.clone();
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

        self.push_log_line(format!("> {cmd_for_log}"));
        Ok(())
    }
}

fn read_lines_lossy<R: Read>(reader: R, mut on_line: impl FnMut(String)) {
    let mut buf_reader = BufReader::new(reader);
    let mut raw = Vec::new();
    loop {
        raw.clear();
        match buf_reader.read_until(b'\n', &mut raw) {
            Ok(0) => break,
            Ok(_) => {
                while matches!(raw.last(), Some(b'\n' | b'\r')) {
                    raw.pop();
                }
                on_line(String::from_utf8_lossy(&raw).into_owned());
            }
            Err(_) => break,
        }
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
        .route("/server/logs/stream", get(handle_logs_stream))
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
        if let Some(origin_header) = req.headers().get(header::ORIGIN) {
            let origin_ok = origin_header
                .to_str()
                .ok()
                .is_some_and(|origin| is_allowed_origin(origin, web_port));
            if !origin_ok {
                return (
                    StatusCode::FORBIDDEN,
                    Json(ErrorResponse {
                        error: "Forbidden: invalid Origin header.".to_string(),
                    }),
                )
                    .into_response();
            }
        }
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

enum LogStreamState {
    Snapshot {
        items: VecDeque<LogEntry>,
        last_seq: Option<u64>,
        rx: broadcast::Receiver<LogEntry>,
    },
    Live {
        last_seq: Option<u64>,
        rx: broadcast::Receiver<LogEntry>,
    },
}

async fn handle_logs_stream(
    State(controller): State<Arc<DaemonController>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (items, rx) = controller.subscribe_logs();
    let initial_state = LogStreamState::Snapshot {
        items,
        last_seq: None,
        rx,
    };

    let stream = stream::unfold(initial_state, |mut state| async move {
        loop {
            match state {
                LogStreamState::Snapshot {
                    mut items,
                    last_seq,
                    rx,
                } => {
                    if let Some(entry) = items.pop_front() {
                        let next_last_seq = Some(entry.seq);
                        let event = Event::default().id(entry.seq.to_string()).data(entry.line);
                        return Some((
                            Ok(event),
                            LogStreamState::Snapshot {
                                items,
                                last_seq: next_last_seq,
                                rx,
                            },
                        ));
                    }
                    state = LogStreamState::Live { last_seq, rx };
                }
                LogStreamState::Live {
                    mut last_seq,
                    mut rx,
                } => match rx.recv().await {
                    Ok(entry) => {
                        if last_seq.is_some_and(|s| entry.seq <= s) {
                            state = LogStreamState::Live { last_seq, rx };
                            continue;
                        }
                        last_seq = Some(entry.seq);
                        let event = Event::default().id(entry.seq.to_string()).data(entry.line);
                        return Some((Ok(event), LogStreamState::Live { last_seq, rx }));
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        state = LogStreamState::Live { last_seq, rx };
                    }
                    Err(broadcast::error::RecvError::Closed) => return None,
                },
            }
        }
    });

    Sse::new(stream).keep_alive(KeepAlive::default())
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

pub async fn run_idle_monitor(
    controller: Arc<DaemonController>,
    pinger: Arc<dyn PlayerCountPinger>,
    ping_addr: SocketAddr,
    poll_interval: Duration,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = tokio::time::sleep(poll_interval) => {}
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
        }

        if *shutdown_rx.borrow() {
            break;
        }

        if controller.status().status != ServerState::Running {
            continue;
        }

        let ping_result = pinger.ping_online_players(ping_addr).await;
        controller.record_idle_ping(ping_result, tokio::time::Instant::now());
    }
}

pub async fn run_daemon(
    dir: &Path,
    socket_path: &Path,
    web_port: u16,
    sleep: bool,
    idle_minutes: u64,
) -> Result<()> {
    let runtime = Arc::new(PodmanRuntime::new(SystemCommandRunner));
    let preparer = Arc::new(DefaultServerPreparer);
    let sleep_addr =
        sleep.then(|| SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, MINECRAFT_PORT)));
    let idle_timeout = sleep.then(|| Duration::from_secs(idle_minutes * 60));
    let controller = Arc::new(DaemonController::new_with_sleep(
        dir.to_path_buf(),
        runtime,
        preparer,
        Duration::from_secs(GRACEFUL_STOP_TIMEOUT_SECS),
        sleep_addr,
        idle_timeout,
    ));

    let unix_listener = bind_unix_socket(socket_path)?;
    let (web_listener, actual_web_port) = match bind_web_listener(web_port).await {
        Ok(res) => res,
        Err(err) => {
            let _ = fs::remove_file(socket_path);
            return Err(err);
        }
    };

    if let Err(err) = controller.ensure_sleep_listener().await {
        let _ = fs::remove_file(socket_path);
        return Err(err);
    }

    println!(
        "Portunus daemon listening on {} and http://127.0.0.1:{} (server dir: {})",
        socket_path.display(),
        actual_web_port,
        dir.display()
    );
    if let Some(addr) = sleep_addr {
        println!(
            "Sleep mode enabled: listening on {addr} while stopped (auto-sleep after {idle_minutes}m idle)."
        );
    }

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

    if sleep {
        let ping_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, MINECRAFT_PORT));
        tokio::spawn(run_idle_monitor(
            Arc::clone(&controller),
            Arc::new(MinecraftStatusPinger),
            ping_addr,
            IDLE_POLL_INTERVAL,
            shutdown_rx.clone(),
        ));
    }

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
        assert!(html.contains("sleeping-badge"));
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

    #[test]
    fn log_buffer_keeps_only_newest_1000_lines() {
        let buffer = LogBuffer::new(LOG_BUFFER_CAPACITY);
        for i in 1..=1250 {
            buffer.push(format!("line {i}"));
        }

        let lines = buffer.lines();
        assert_eq!(lines.len(), 1000);
        assert_eq!(lines.first().unwrap(), "line 251");
        assert_eq!(lines.last().unwrap(), "line 1250");
    }

    #[tokio::test]
    async fn logs_stream_sends_buffered_lines_first_then_new_lines() {
        use http_body_util::BodyExt;

        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-logs-stream-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
        ));

        // Pre-populate buffered lines before the SSE client connects.
        controller.push_log_line("boot line 1".to_string());
        controller.push_log_line("boot line 2".to_string());

        let web_app = web_router(Arc::clone(&controller), 8080);
        let resp = web_app
            .oneshot(
                Request::builder()
                    .uri("/server/logs/stream")
                    .header(header::ORIGIN, "http://localhost:8080")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let content_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(content_type.starts_with("text/event-stream"));

        let mut body = resp.into_body();
        let mut received = String::new();

        // Read the two buffered lines first.
        while !received.contains("data: boot line 2") {
            let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
                .await
                .expect("timed out waiting for buffered SSE frame")
                .expect("stream ended unexpectedly")
                .expect("frame error");
            if let Ok(data) = frame.into_data() {
                received.push_str(&String::from_utf8_lossy(&data));
            }
        }

        // Verify order of buffered lines.
        let idx1 = received.find("data: boot line 1").unwrap();
        let idx2 = received.find("data: boot line 2").unwrap();
        assert!(idx1 < idx2);

        // Push a new live line and verify it arrives after the buffered ones.
        controller.push_log_line("live line 3".to_string());
        while !received.contains("data: live line 3") {
            let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
                .await
                .expect("timed out waiting for live SSE frame")
                .expect("stream ended unexpectedly")
                .expect("frame error");
            if let Ok(data) = frame.into_data() {
                received.push_str(&String::from_utf8_lossy(&data));
            }
        }
        let idx3 = received.find("data: live line 3").unwrap();
        assert!(idx2 < idx3);
    }

    #[tokio::test]
    async fn logs_stream_rejects_disallowed_origin_and_records_console_commands() {
        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands,
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-logs-origin-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
        ));
        let web_app = web_router(Arc::clone(&controller), 8080);

        let bad_resp = web_app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/server/logs/stream")
                    .header(header::ORIGIN, "https://evil.example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_resp.status(), StatusCode::FORBIDDEN);

        // Start server and send `list`; verify `> list` is recorded in the log buffer.
        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        controller.send_command("list").await.unwrap();
        assert!(controller.logs.lines().contains(&"> list".to_string()));

        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
    }

    struct MockPinger {
        next_result: Mutex<Result<u32, String>>,
        calls: std::sync::atomic::AtomicUsize,
    }

    impl MockPinger {
        fn new(initial: Result<u32, String>) -> Self {
            Self {
                next_result: Mutex::new(initial),
                calls: std::sync::atomic::AtomicUsize::new(0),
            }
        }

        fn set(&self, res: Result<u32, String>) {
            *self.next_result.lock().unwrap() = res;
        }
    }

    impl PlayerCountPinger for MockPinger {
        fn ping_online_players(&self, _addr: SocketAddr) -> crate::sleep::PingFuture {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let res = self.next_result.lock().unwrap().clone();
            Box::pin(async move { res.map_err(|msg| anyhow::anyhow!(msg)) })
        }
    }

    #[tokio::test]
    async fn idle_tracker_starts_resets_ignores_errors_and_triggers_at_timeout() {
        let t0 = tokio::time::Instant::now();
        let mut tracker = IdleTracker::new(Duration::from_secs(120));

        // Initial snapshot is unknown.
        assert_eq!(tracker.snapshot(t0), (None, None));

        // First 0-player ping starts the timer.
        assert!(!tracker.record_ping(Ok(0), t0));
        assert_eq!(tracker.snapshot(t0), (Some(0), Some(120)));

        // After 60s with 0 players, countdown is 60s.
        let t1 = t0 + Duration::from_secs(60);
        assert!(!tracker.record_ping(Ok(0), t1));
        assert_eq!(tracker.snapshot(t1), (Some(0), Some(60)));

        // Player joins -> timer resets!
        let t2 = t0 + Duration::from_secs(90);
        assert!(!tracker.record_ping(Ok(2), t2));
        assert_eq!(tracker.snapshot(t2), (Some(2), None));

        // Player leaves -> timer starts fresh from t3.
        let t3 = t0 + Duration::from_secs(100);
        assert!(!tracker.record_ping(Ok(0), t3));
        assert_eq!(tracker.snapshot(t3), (Some(0), Some(120)));

        // Failed ping -> treated as unknown, resets idle timer, never triggers stop.
        let t4 = t3 + Duration::from_secs(150);
        assert!(!tracker.record_ping(Err(anyhow::anyhow!("connection refused")), t4));
        assert_eq!(tracker.snapshot(t4), (None, None));

        // New 0-player streak reaches full 120s -> triggers stop.
        let t5 = t4 + Duration::from_secs(10);
        assert!(!tracker.record_ping(Ok(0), t5));
        assert!(!tracker.record_ping(Ok(0), t5 + Duration::from_secs(119)));
        assert!(tracker.record_ping(Ok(0), t5 + Duration::from_secs(120)));
    }

    #[tokio::test]
    async fn idle_monitor_never_fires_during_starting_or_stopping_and_stops_when_idle() {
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
            exit_on_stop: true,
            exit_notify: Arc::clone(&exit_notify),
            exit_status,
            podman_stop_called,
            podman_rm_called,
        };

        let controller = Arc::new(DaemonController::new_with_sleep(
            PathBuf::from("/tmp/portunus-idle-monitor-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            Some(Duration::from_millis(60)),
        ));

        let pinger = Arc::new(MockPinger::new(Ok(0)));
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let monitor = tokio::spawn(run_idle_monitor(
            Arc::clone(&controller),
            Arc::clone(&pinger) as Arc<dyn PlayerCountPinger>,
            "127.0.0.1:25565".parse().unwrap(),
            Duration::from_millis(15),
            shutdown_rx,
        ));

        // While Stopped, monitor should not ping or stop.
        tokio::time::sleep(Duration::from_millis(35)).await;
        assert_eq!(pinger.calls.load(Ordering::SeqCst), 0);

        // Even if record_idle_ping is called while Starting/Stopping, it never triggers stop.
        controller.start(None).unwrap();
        assert_eq!(controller.status().status, ServerState::Starting);
        assert!(!controller.record_idle_ping(Ok(0), tokio::time::Instant::now()));

        // Wait for Running.
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(controller.status().status, ServerState::Running);

        // Player joins -> timer stays reset while online_players > 0.
        pinger.set(Ok(1));
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(controller.status().online_players, Some(1));
        assert_eq!(controller.status().idle_seconds_remaining, None);
        assert!(!stopped_flag.load(Ordering::SeqCst));

        // Player leaves -> 0 players for idle_timeout triggers graceful stop.
        pinger.set(Ok(0));
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        assert!(stopped_flag.load(Ordering::SeqCst));
        assert!(controller
            .logs
            .lines()
            .iter()
            .any(|l| l.contains("Auto-stopping server: 0 players online")));

        // While Stopping/Stopped, record_idle_ping never fires.
        assert!(!controller.record_idle_ping(Ok(0), tokio::time::Instant::now()));

        let _ = shutdown_tx.send(true);
        let _ = monitor.await;
    }
}
