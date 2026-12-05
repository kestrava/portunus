use std::collections::VecDeque;
use std::convert::Infallible;
use std::fmt;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, Request, State};
use axum::http::{header, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::{broadcast, Notify};

use crate::backup::{
    create_archive_cancellable, delete_backup, has_changes_since_last_backup, is_catchup_due,
    list_backups, next_scheduled_run, prune_backups, resolve_backup_path, restore_archive,
    validate_and_resolve_backup_dir, BackupConfig, BackupInfo,
};
use crate::container::{
    container_name_for_dir, ContainerRuntime, PodmanRuntime, ServerStopSender, SystemCommandRunner,
    MINECRAFT_PORT,
};
use crate::server::{DefaultServerPreparer, ServerPreparer, GRACEFUL_STOP_TIMEOUT_SECS};
use crate::sleep::{
    bind_sleep_listener_with_retry, spawn_sleep_listener, ActiveSleepListener,
    MinecraftStatusPinger, PlayerCountPinger,
};

pub const LOG_BUFFER_CAPACITY: usize = 1000;
const LOG_BROADCAST_CAPACITY: usize = 1024;
pub const MAX_LOG_LINE_BYTES: usize = 8 * 1024;
const TRUNCATED_LINE_MARKER: &str = " ... [truncated]";
pub const CONSOLE_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
pub const IDLE_POLL_INTERVAL: Duration = Duration::from_secs(30);
pub const SAVE_FLUSH_TIMEOUT: Duration = Duration::from_secs(60);
pub const READY_WAIT_TIMEOUT: Duration = Duration::from_secs(300);
const MAX_PLAYERS_UNSET: u64 = u64::MAX;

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
    #[serde(default)]
    pub backing_up: bool,
    #[serde(default)]
    pub restoring: bool,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupListResponse {
    pub backups: Vec<BackupInfo>,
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
    ready: bool,
    sleeping: bool,
    backing_up: bool,
    restoring: bool,
    save_off_active: bool,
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
    backup_config: BackupConfig,
    save_flush_timeout: Duration,
    ready_wait_timeout: Duration,
    backup_cancel: Arc<AtomicBool>,
    shutting_down: AtomicBool,
    cached_max_players: AtomicU64,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    inner: Mutex<DaemonInner>,
    state_notify: Arc<Notify>,
    backup_notify: Arc<Notify>,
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

    #[cfg(test)]
    pub fn new_with_sleep(
        dir: PathBuf,
        runtime: Arc<dyn ContainerRuntime>,
        preparer: Arc<dyn ServerPreparer>,
        graceful_stop_timeout: Duration,
        sleep_addr: Option<SocketAddr>,
        idle_timeout: Option<Duration>,
    ) -> Self {
        let backup_config = BackupConfig {
            backup_dir: crate::backup::default_backup_dir(&dir),
            ..BackupConfig::default()
        };
        Self::new_with_config(
            dir,
            runtime,
            preparer,
            graceful_stop_timeout,
            sleep_addr,
            idle_timeout,
            backup_config,
            SAVE_FLUSH_TIMEOUT,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_config(
        dir: PathBuf,
        runtime: Arc<dyn ContainerRuntime>,
        preparer: Arc<dyn ServerPreparer>,
        graceful_stop_timeout: Duration,
        sleep_addr: Option<SocketAddr>,
        idle_timeout: Option<Duration>,
        backup_config: BackupConfig,
        save_flush_timeout: Duration,
    ) -> Self {
        let (shutdown_tx, _) = tokio::sync::watch::channel(false);
        Self {
            dir,
            runtime,
            preparer,
            graceful_stop_timeout,
            sleep_addr,
            sleep_listener: tokio::sync::Mutex::new(None),
            backup_config,
            save_flush_timeout,
            ready_wait_timeout: READY_WAIT_TIMEOUT,
            backup_cancel: Arc::new(AtomicBool::new(false)),
            shutting_down: AtomicBool::new(false),
            cached_max_players: AtomicU64::new(MAX_PLAYERS_UNSET),
            shutdown_tx,
            inner: Mutex::new(DaemonInner {
                state: ServerState::Stopped,
                ready: false,
                sleeping: false,
                backing_up: false,
                restoring: false,
                save_off_active: false,
                idle_tracker: idle_timeout.map(IdleTracker::new),
                last_error: None,
                stop_sender: None,
                active_container_name: None,
            }),
            state_notify: Arc::new(Notify::new()),
            backup_notify: Arc::new(Notify::new()),
            logs: Arc::new(LogBuffer::new(LOG_BUFFER_CAPACITY)),
        }
    }

    pub fn backup_config(&self) -> &BackupConfig {
        &self.backup_config
    }

    pub fn subscribe_shutdown(&self) -> tokio::sync::watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    // Refreshed when the sleep listener is bound and after restore, so edits
    // to server.properties while sleeping take effect on the next wake/stop cycle.
    pub async fn refresh_max_players(&self) -> u32 {
        let dir = self.dir.clone();
        let val = tokio::task::spawn_blocking(move || crate::sleep::read_max_players(&dir))
            .await
            .unwrap_or(crate::sleep::DEFAULT_MAX_PLAYERS);
        self.cached_max_players
            .store(u64::from(val), Ordering::Relaxed);
        val
    }

    pub async fn max_players(&self) -> u32 {
        let cached = self.cached_max_players.load(Ordering::Relaxed);
        if cached != MAX_PLAYERS_UNSET {
            return cached as u32;
        }
        self.refresh_max_players().await
    }

    pub async fn cleanup_leftover_container(self: &Arc<Self>) {
        let Ok(name) = container_name_for_dir(&self.dir) else {
            return;
        };
        let runtime = Arc::clone(&self.runtime);
        let name_for_task = name.clone();
        let result = tokio::task::spawn_blocking(move || -> Result<bool> {
            if !runtime.is_container_running(&name_for_task)? {
                return Ok(false);
            }
            let _ = runtime.stop_container(&name_for_task);
            let _ = runtime.remove_container_force(&name_for_task);
            Ok(true)
        })
        .await;

        match result {
            Ok(Ok(true)) => {
                let msg = format!(
                    "Stopped and removed leftover container '{name}' from a previous daemon."
                );
                eprintln!("{msg}");
                self.push_log_line(msg);
            }
            Ok(Ok(false)) => {}
            Ok(Err(err)) => {
                eprintln!("Warning: failed to check for leftover container '{name}': {err:#}");
            }
            Err(err) => {
                eprintln!("Warning: leftover container cleanup task panicked: {err}");
            }
        }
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

        self.refresh_max_players().await;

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

    #[cfg(test)]
    pub fn set_restoring_for_test(&self, restoring: bool) {
        let mut guard = self.inner.lock().expect("daemon state lock poisoned");
        guard.restoring = restoring;
    }

    fn parse_paper_log_line(line: &str) -> Option<(&str, &str)> {
        let bytes = line.as_bytes();
        if bytes.len() < 12 || bytes[0] != b'[' {
            return None;
        }
        if !(bytes[1].is_ascii_digit()
            && bytes[2].is_ascii_digit()
            && bytes[3] == b':'
            && bytes[4].is_ascii_digit()
            && bytes[5].is_ascii_digit()
            && bytes[6] == b':'
            && bytes[7].is_ascii_digit()
            && bytes[8].is_ascii_digit()
            && bytes[9] == b' ')
        {
            return None;
        }
        let (level, msg) = line[10..].split_once("]: ")?;
        if level.is_empty() || !level.bytes().all(|b| b.is_ascii_uppercase()) {
            return None;
        }
        Some((level, msg))
    }

    pub fn push_log_line(&self, line: String) {
        let became_ready = if matches!(
            Self::parse_paper_log_line(&line),
            Some(("INFO", msg)) if msg.starts_with("Done (")
        ) {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            if guard.state == ServerState::Running && !guard.ready {
                guard.ready = true;
                true
            } else {
                false
            }
        } else {
            false
        };
        self.logs.push(line);
        if became_ready {
            self.state_notify.notify_waiters();
        }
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
            backing_up: guard.backing_up,
            restoring: guard.restoring,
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
            if guard.backing_up || guard.restoring {
                return false;
            }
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
        let (sleeping, backing_up, restoring) = {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            if guard.restoring {
                return Err((
                    StatusCode::CONFLICT,
                    "A backup restore is currently in progress; please wait.".to_string(),
                ));
            }
            if guard.backing_up {
                return Err((
                    StatusCode::CONFLICT,
                    "A backup is currently in progress; please wait.".to_string(),
                ));
            }
            match guard.state {
                ServerState::Stopped => {
                    guard.state = ServerState::Starting;
                    guard.ready = false;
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
            (guard.sleeping, guard.backing_up, guard.restoring)
        };
        self.state_notify.notify_waiters();

        let controller = Arc::clone(self);
        tokio::spawn(async move {
            controller.run_start_task(mc_version).await;
        });

        Ok(StatusResponse {
            status: ServerState::Starting,
            sleeping,
            backing_up,
            restoring,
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

        if self.cancel_start_if_stopping().await {
            return;
        }

        // Release the sleep port listener before Podman binds port 25565.
        self.release_sleep_listener().await;

        if self.cancel_start_if_stopping().await {
            return;
        }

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

        let stop_requested_during_spawn = {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            guard.stop_sender = stop_sender.clone();
            guard.active_container_name = Some(container_name.clone());
            if guard.state == ServerState::Stopping || self.shutting_down.load(Ordering::SeqCst) {
                guard.state = ServerState::Stopping;
                true
            } else {
                guard.state = ServerState::Running;
                false
            }
        };
        self.state_notify.notify_waiters();

        if stop_requested_during_spawn {
            let controller = Arc::clone(&self);
            let cname = container_name.clone();
            tokio::spawn(async move {
                controller.run_stop_task(stop_sender, Some(cname)).await;
            });
        }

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
            guard.ready = false;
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

    async fn cancel_start_if_stopping(self: &Arc<Self>) -> bool {
        let should_cancel = {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            if guard.state == ServerState::Stopping || self.shutting_down.load(Ordering::SeqCst) {
                guard.state = ServerState::Stopped;
                guard.ready = false;
                guard.stop_sender = None;
                guard.active_container_name = None;
                guard.last_error = None;
                true
            } else {
                false
            }
        };

        if should_cancel {
            self.state_notify.notify_waiters();
            if let Err(err) = self.ensure_sleep_listener().await {
                eprintln!("Failed to re-bind sleep listener: {err:#}");
            }
        }
        should_cancel
    }

    async fn fail_start(self: &Arc<Self>, msg: String) {
        let was_stopping = {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            let stopping = guard.state == ServerState::Stopping;
            guard.state = ServerState::Stopped;
            guard.ready = false;
            guard.stop_sender = None;
            guard.active_container_name = None;
            if !stopping {
                guard.last_error = Some(msg.clone());
            }
            stopping
        };
        if !was_stopping {
            eprintln!("Failed to start server: {msg}");
        }
        self.state_notify.notify_waiters();

        if let Err(err) = self.ensure_sleep_listener().await {
            eprintln!("Failed to re-bind sleep listener: {err:#}");
        }
    }

    pub fn stop(self: &Arc<Self>) -> Result<StatusResponse, (StatusCode, String)> {
        let (spawn_stop_task, stop_sender, container_name, sleeping, backing_up, restoring) = {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            match guard.state {
                ServerState::Stopped => {
                    return Err((
                        StatusCode::CONFLICT,
                        "No server is currently running.".to_string(),
                    ));
                }
                ServerState::Starting => {
                    guard.state = ServerState::Stopping;
                    guard.ready = false;
                    if let Some(tracker) = &mut guard.idle_tracker {
                        tracker.reset();
                    }
                    (
                        false,
                        None,
                        None,
                        guard.sleeping,
                        guard.backing_up,
                        guard.restoring,
                    )
                }
                ServerState::Stopping => {
                    return Ok(StatusResponse {
                        status: ServerState::Stopping,
                        sleeping: guard.sleeping,
                        backing_up: guard.backing_up,
                        restoring: guard.restoring,
                        online_players: None,
                        idle_seconds_remaining: None,
                        last_error: guard.last_error.clone(),
                    });
                }
                ServerState::Running => {
                    guard.state = ServerState::Stopping;
                    guard.ready = false;
                    if let Some(tracker) = &mut guard.idle_tracker {
                        tracker.reset();
                    }
                    if guard.backing_up {
                        self.backup_cancel.store(true, Ordering::SeqCst);
                    }
                    (
                        true,
                        guard.stop_sender.clone(),
                        guard.active_container_name.clone(),
                        guard.sleeping,
                        guard.backing_up,
                        guard.restoring,
                    )
                }
            }
        };
        self.state_notify.notify_waiters();

        if spawn_stop_task {
            let controller = Arc::clone(self);
            tokio::spawn(async move {
                controller.run_stop_task(stop_sender, container_name).await;
            });
        }

        Ok(StatusResponse {
            status: ServerState::Stopping,
            sleeping,
            backing_up,
            restoring,
            online_players: None,
            idle_seconds_remaining: None,
            last_error: None,
        })
    }

    async fn wait_for_save_on(&self) {
        loop {
            let notified = self.backup_notify.notified();
            {
                let guard = self.inner.lock().expect("daemon state lock poisoned");
                if !guard.save_off_active {
                    return;
                }
            }
            notified.await;
        }
    }

    async fn wait_for_backup_or_restore_idle(&self) {
        loop {
            let notified = self.backup_notify.notified();
            {
                let guard = self.inner.lock().expect("daemon state lock poisoned");
                if !guard.backing_up && !guard.restoring {
                    return;
                }
            }
            notified.await;
        }
    }

    async fn run_stop_task(
        self: Arc<Self>,
        stop_sender: Option<Arc<dyn ServerStopSender>>,
        container_name: Option<String>,
    ) {
        // Wait for any in-flight backup to re-enable saving (`save-on`) before stopping.
        self.wait_for_save_on().await;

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
        self.backup_cancel.store(true, Ordering::SeqCst);
        self.release_sleep_listener().await;
        let state = {
            let guard = self.inner.lock().expect("daemon state lock poisoned");
            guard.state
        };
        match state {
            ServerState::Stopped => {}
            ServerState::Starting => {
                let _ = self.stop();
                let _ = self
                    .wait_until_stopped(self.graceful_stop_timeout + Duration::from_secs(15))
                    .await;
            }
            ServerState::Running => {
                let _ = self.stop();
                let _ = self
                    .wait_until_stopped(self.graceful_stop_timeout + Duration::from_secs(15))
                    .await;
            }
            ServerState::Stopping => {
                let _ = self
                    .wait_until_stopped(self.graceful_stop_timeout + Duration::from_secs(15))
                    .await;
            }
        }
        self.wait_for_backup_or_restore_idle().await;
        self.release_sleep_listener().await;
        let _ = self.shutdown_tx.send(true);
    }

    pub async fn send_command(&self, raw_command: &str) -> Result<(), (StatusCode, String)> {
        self.send_command_with_timeout(raw_command, CONSOLE_WRITE_TIMEOUT)
            .await
    }

    pub async fn send_command_with_timeout(
        &self,
        raw_command: &str,
        timeout: Duration,
    ) -> Result<(), (StatusCode, String)> {
        self.send_console_command_internal(raw_command, false, timeout)
            .await
    }

    async fn send_console_command_internal(
        &self,
        raw_command: &str,
        allow_stopping: bool,
        timeout: Duration,
    ) -> Result<(), (StatusCode, String)> {
        let cmd =
            validate_console_command(raw_command).map_err(|msg| (StatusCode::BAD_REQUEST, msg))?;

        let sender = {
            let guard = self.inner.lock().expect("daemon state lock poisoned");
            let state_ok = guard.state == ServerState::Running
                || (allow_stopping && guard.state == ServerState::Stopping);
            if !state_ok {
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
        let write_task = tokio::task::spawn_blocking(move || sender.send_command(&cmd));
        match tokio::time::timeout(timeout, write_task).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(err))) => {
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to send console command: {err:#}"),
                ));
            }
            Ok(Err(err)) => {
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to execute console command task: {err}"),
                ));
            }
            Err(_) => {
                return Err((
                    StatusCode::GATEWAY_TIMEOUT,
                    format!(
                        "Timed out after {}s writing command to server console.",
                        timeout.as_secs()
                    ),
                ));
            }
        }

        self.push_log_line(format!("> {cmd_for_log}"));
        Ok(())
    }

    pub fn trigger_backup(self: &Arc<Self>) -> Result<StatusResponse, (StatusCode, String)> {
        let status = {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            if self.shutting_down.load(Ordering::SeqCst) {
                return Err((StatusCode::CONFLICT, "Daemon is shutting down.".to_string()));
            }
            if guard.backing_up {
                return Err((
                    StatusCode::CONFLICT,
                    "A backup is already in progress.".to_string(),
                ));
            }
            if guard.restoring {
                return Err((
                    StatusCode::CONFLICT,
                    "A backup restore is currently in progress.".to_string(),
                ));
            }
            if matches!(guard.state, ServerState::Starting | ServerState::Stopping) {
                return Err((
                    StatusCode::CONFLICT,
                    format!("Cannot start backup while server is {}.", guard.state),
                ));
            }
            self.backup_cancel.store(false, Ordering::SeqCst);
            guard.backing_up = true;
            guard.last_error = None;
            StatusResponse {
                status: guard.state,
                sleeping: guard.sleeping,
                backing_up: true,
                restoring: false,
                online_players: None,
                idle_seconds_remaining: None,
                last_error: None,
            }
        };
        self.backup_notify.notify_waiters();

        let controller = Arc::clone(self);
        tokio::spawn(async move {
            let _ = controller.run_backup_task(true).await;
        });

        Ok(status)
    }

    async fn run_backup_task(self: &Arc<Self>, prune: bool) -> Result<BackupInfo> {
        let is_running = {
            let guard = self.inner.lock().expect("daemon state lock poisoned");
            guard.state == ServerState::Running
        };

        let result = self.perform_backup(is_running, prune).await;

        {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            guard.backing_up = false;
            guard.save_off_active = false;
            if let Err(ref err) = result {
                let msg = format!("Backup failed: {err:#}");
                eprintln!("{msg}");
                guard.last_error = Some(msg.clone());
                drop(guard);
                self.push_log_line(msg);
            } else if let Ok(ref info) = result {
                let msg = format!("Backup created: {} ({} bytes)", info.id, info.size_bytes);
                println!("{msg}");
                drop(guard);
                self.push_log_line(msg);
            }
        }
        self.backup_notify.notify_waiters();
        result
    }

    async fn wait_for_ready_or_stopped(&self) -> Result<bool> {
        let deadline = tokio::time::Instant::now() + self.ready_wait_timeout;
        loop {
            let notified = self.state_notify.notified();
            {
                if self.backup_cancel.load(Ordering::SeqCst)
                    || self.shutting_down.load(Ordering::SeqCst)
                {
                    bail!("Backup cancelled while waiting for server to finish starting.");
                }
                let guard = self.inner.lock().expect("daemon state lock poisoned");
                match guard.state {
                    ServerState::Stopped => return Ok(false),
                    ServerState::Running if guard.ready => return Ok(true),
                    ServerState::Stopping => {
                        bail!("Backup cancelled while server is stopping.");
                    }
                    _ => {}
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                bail!(
                    "Timed out after {}s waiting for server to finish starting before backup.",
                    self.ready_wait_timeout.as_secs()
                );
            }
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => {
                    bail!(
                        "Timed out after {}s waiting for server to finish starting before backup.",
                        self.ready_wait_timeout.as_secs()
                    );
                }
                _ = notified => {}
            }
        }
    }

    fn strip_system_chat_prefix(msg: &str) -> &str {
        msg.strip_prefix("System chat: ").unwrap_or(msg)
    }

    fn is_command_failure_line(line: &str) -> bool {
        let Some((_level, msg)) = Self::parse_paper_log_line(line) else {
            return false;
        };
        let msg = Self::strip_system_chat_prefix(msg);
        let is_cmd_error = msg.starts_with("Command exception")
            || msg.starts_with("An unexpected error occurred while trying to execute that command");
        is_cmd_error && (msg.contains("save-off") || msg.contains("save-all"))
    }

    fn is_saved_the_game_line(line: &str) -> bool {
        matches!(
            Self::parse_paper_log_line(line),
            Some(("INFO", msg)) if Self::strip_system_chat_prefix(msg).trim_end() == "Saved the game"
        )
    }

    async fn wait_for_saved_the_game(
        &self,
        mut baseline_seq: u64,
        mut rx: broadcast::Receiver<LogEntry>,
    ) -> Result<()> {
        let deadline = tokio::time::Instant::now() + self.save_flush_timeout;
        loop {
            if self.backup_cancel.load(Ordering::SeqCst) {
                bail!("Backup cancelled while waiting for 'Saved the game'.");
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                bail!(
                    "Timed out after {}s waiting for 'Saved the game' after save-all flush.",
                    self.save_flush_timeout.as_secs()
                );
            }
            let state_notified = self.state_notify.notified();
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => {
                    bail!(
                        "Timed out after {}s waiting for 'Saved the game' after save-all flush.",
                        self.save_flush_timeout.as_secs()
                    );
                }
                _ = state_notified => {
                    if self.backup_cancel.load(Ordering::SeqCst) {
                        bail!("Backup cancelled while waiting for 'Saved the game'.");
                    }
                    let guard = self.inner.lock().expect("daemon state lock poisoned");
                    if guard.state == ServerState::Stopped {
                        bail!("Server stopped while waiting for 'Saved the game'.");
                    }
                }
                recv = rx.recv() => {
                    match recv {
                        Ok(entry) => {
                            if entry.seq > baseline_seq {
                                baseline_seq = entry.seq;
                                if Self::is_command_failure_line(&entry.line) {
                                    bail!("Server failed to execute backup command: {}", entry.line);
                                }
                                if Self::is_saved_the_game_line(&entry.line) {
                                    return Ok(());
                                }
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            let (snapshot, new_rx) = self.subscribe_logs();
                            rx = new_rx;
                            for entry in snapshot {
                                if entry.seq > baseline_seq {
                                    baseline_seq = entry.seq;
                                    if Self::is_command_failure_line(&entry.line) {
                                        bail!("Server failed to execute backup command: {}", entry.line);
                                    }
                                    if Self::is_saved_the_game_line(&entry.line) {
                                        return Ok(());
                                    }
                                }
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            bail!("Log stream closed while waiting for 'Saved the game'.");
                        }
                    }
                }
            }
        }
    }

    async fn send_save_on_cleanup(&self) -> Result<()> {
        let res = self
            .send_console_command_internal("save-on", true, CONSOLE_WRITE_TIMEOUT)
            .await;
        {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            guard.save_off_active = false;
        }
        self.backup_notify.notify_waiters();
        res.map_err(|(_, msg)| anyhow::anyhow!(msg))
    }

    async fn perform_backup(&self, is_running: bool, prune: bool) -> Result<BackupInfo> {
        let cancel = Arc::clone(&self.backup_cancel);
        let live_snapshot = if is_running {
            self.wait_for_ready_or_stopped().await?
        } else {
            false
        };

        let info = if live_snapshot {
            {
                let mut guard = self.inner.lock().expect("daemon state lock poisoned");
                guard.save_off_active = true;
            }

            let (snapshot, rx) = self.subscribe_logs();
            let baseline_seq = snapshot.back().map(|e| e.seq).unwrap_or(0);

            if let Err((_, msg)) = self.send_command("save-off").await {
                let _ = self.send_save_on_cleanup().await;
                bail!("Failed to send save-off: {msg}");
            }

            let archive_res = async {
                if let Err((_, msg)) = self.send_command("save-all flush").await {
                    bail!("Failed to send save-all flush: {msg}");
                }
                self.wait_for_saved_the_game(baseline_seq, rx).await?;

                let server_dir = self.dir.clone();
                let backup_dir = self.backup_config.backup_dir.clone();
                let cancel_flag = Arc::clone(&cancel);
                tokio::task::spawn_blocking(move || {
                    create_archive_cancellable(&server_dir, &backup_dir, Some(&cancel_flag))
                })
                .await
                .context("Backup archive task panicked")?
            }
            .await;

            // Always send `save-on`, even on failure or timeout.
            let save_on_res = self.send_save_on_cleanup().await;
            let info = archive_res?;
            if let Err(err) = save_on_res {
                return Err(err)
                    .context("Archive created, but failed to re-enable saving with save-on");
            }
            info
        } else {
            let server_dir = self.dir.clone();
            let backup_dir = self.backup_config.backup_dir.clone();
            let cancel_flag = Arc::clone(&cancel);
            tokio::task::spawn_blocking(move || {
                create_archive_cancellable(&server_dir, &backup_dir, Some(&cancel_flag))
            })
            .await
            .context("Backup archive task panicked")??
        };

        if prune {
            let backup_dir = self.backup_config.backup_dir.clone();
            let keep = self.backup_config.keep;
            tokio::task::spawn_blocking(move || prune_backups(&backup_dir, keep))
                .await
                .context("Backup prune task panicked")??;
        }

        Ok(info)
    }

    pub fn trigger_restore(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<StatusResponse, (StatusCode, String)> {
        let archive_path = resolve_backup_path(&self.backup_config.backup_dir, id)
            .map_err(|err| (StatusCode::BAD_REQUEST, format!("{err:#}")))?;
        if !archive_path.is_file() {
            return Err((StatusCode::NOT_FOUND, format!("Backup '{id}' not found.")));
        }

        let (need_stop, status) = {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            if self.shutting_down.load(Ordering::SeqCst) {
                return Err((StatusCode::CONFLICT, "Daemon is shutting down.".to_string()));
            }
            if guard.backing_up {
                return Err((
                    StatusCode::CONFLICT,
                    "A backup is currently in progress.".to_string(),
                ));
            }
            if guard.restoring {
                return Err((
                    StatusCode::CONFLICT,
                    "A backup restore is already in progress.".to_string(),
                ));
            }
            if guard.state == ServerState::Stopping {
                return Err((
                    StatusCode::CONFLICT,
                    "Server is currently stopping; please wait.".to_string(),
                ));
            }
            let need_stop = matches!(guard.state, ServerState::Running | ServerState::Starting);
            guard.restoring = true;
            guard.last_error = None;
            let status = StatusResponse {
                status: guard.state,
                sleeping: guard.sleeping,
                backing_up: false,
                restoring: true,
                online_players: None,
                idle_seconds_remaining: None,
                last_error: None,
            };
            (need_stop, status)
        };
        self.backup_notify.notify_waiters();

        if need_stop {
            let _ = self.stop();
        }

        let controller = Arc::clone(self);
        let backup_id = id.to_string();
        tokio::spawn(async move {
            controller.run_restore_task(backup_id).await;
        });

        Ok(status)
    }

    async fn run_restore_task(self: &Arc<Self>, id: String) {
        let msg = format!("Restoring backup '{id}'...");
        println!("{msg}");
        self.push_log_line(msg);

        let stop_wait = self.graceful_stop_timeout + Duration::from_secs(15);
        let stopped = self.wait_until_stopped(stop_wait).await;

        let result = if !stopped {
            Err(anyhow::anyhow!(
                "Timed out waiting for server to stop before restore."
            ))
        } else {
            let server_dir = self.dir.clone();
            let backup_dir = self.backup_config.backup_dir.clone();
            let keep = self.backup_config.keep;
            let id_clone = id.clone();
            tokio::task::spawn_blocking(move || {
                restore_archive(&server_dir, &backup_dir, &id_clone, keep)
            })
            .await
            .context("Restore task panicked")
            .and_then(|res| res)
        };

        {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            guard.restoring = false;
            if let Err(ref err) = result {
                let err_msg = format!("Restore failed: {err:#}");
                eprintln!("{err_msg}");
                guard.last_error = Some(err_msg.clone());
                drop(guard);
                self.push_log_line(err_msg);
            } else {
                let ok_msg = format!("Restored backup '{id}'.");
                println!("{ok_msg}");
                drop(guard);
                self.push_log_line(ok_msg);
            }
        }
        self.backup_notify.notify_waiters();
        self.refresh_max_players().await;

        if let Err(err) = self.ensure_sleep_listener().await {
            eprintln!("Failed to ensure sleep listener after restore: {err:#}");
        }
    }

    pub fn delete_backup_by_id(&self, id: &str) -> Result<(), (StatusCode, String)> {
        let path = resolve_backup_path(&self.backup_config.backup_dir, id)
            .map_err(|err| (StatusCode::BAD_REQUEST, format!("{err:#}")))?;

        {
            let guard = self.inner.lock().expect("daemon state lock poisoned");
            if guard.backing_up || guard.restoring {
                return Err((
                    StatusCode::CONFLICT,
                    "Cannot delete a backup while a backup or restore is in progress.".to_string(),
                ));
            }
        }

        if !path.is_file() {
            return Err((StatusCode::NOT_FOUND, format!("Backup '{id}' not found.")));
        }

        delete_backup(&self.backup_config.backup_dir, id)
            .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, format!("{err:#}")))?;
        let msg = format!("Deleted backup '{id}'.");
        println!("{msg}");
        self.push_log_line(msg);
        Ok(())
    }
}

fn read_lines_lossy<R: Read>(reader: R, mut on_line: impl FnMut(String)) {
    let mut buf_reader = BufReader::new(reader);
    let mut raw = Vec::new();
    let mut truncated = false;

    while let Ok(buf) = buf_reader.fill_buf() {
        if buf.is_empty() {
            if !raw.is_empty() || truncated {
                while matches!(raw.last(), Some(b'\r')) {
                    raw.pop();
                }
                let mut line = String::from_utf8_lossy(&raw).into_owned();
                if truncated {
                    line.push_str(TRUNCATED_LINE_MARKER);
                }
                on_line(line);
            }
            break;
        }

        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            if !truncated {
                let remaining = MAX_LOG_LINE_BYTES.saturating_sub(raw.len());
                let to_copy = pos.min(remaining);
                raw.extend_from_slice(&buf[..to_copy]);
                if pos > remaining {
                    truncated = true;
                }
            }
            buf_reader.consume(pos + 1);

            while matches!(raw.last(), Some(b'\r')) {
                raw.pop();
            }
            let mut line = String::from_utf8_lossy(&raw).into_owned();
            if truncated {
                line.push_str(TRUNCATED_LINE_MARKER);
            }
            on_line(line);
            raw.clear();
            truncated = false;
        } else {
            if !truncated {
                let remaining = MAX_LOG_LINE_BYTES.saturating_sub(raw.len());
                let to_copy = buf.len().min(remaining);
                raw.extend_from_slice(&buf[..to_copy]);
                if buf.len() > remaining {
                    truncated = true;
                }
            }
            let len = buf.len();
            buf_reader.consume(len);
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
        .route(
            "/server/backups",
            get(handle_list_backups).post(handle_create_backup),
        )
        .route("/server/backups/{id}", get(handle_download_backup))
        .route("/server/backups/{id}/restore", post(handle_restore_backup))
        .route("/server/backups/{id}/delete", post(handle_delete_backup))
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

fn is_allowed_host(host: &str, web_port: u16) -> bool {
    let normalized = host.trim();
    if normalized.eq_ignore_ascii_case(&format!("127.0.0.1:{web_port}"))
        || normalized.eq_ignore_ascii_case(&format!("localhost:{web_port}"))
    {
        return true;
    }
    if web_port == 80
        && (normalized.eq_ignore_ascii_case("127.0.0.1")
            || normalized.eq_ignore_ascii_case("localhost"))
    {
        return true;
    }
    false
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
    let host_ok = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|host| is_allowed_host(host, web_port));

    if !host_ok {
        return (
            StatusCode::FORBIDDEN,
            Json(ErrorResponse {
                error: "Forbidden: missing or invalid Host header.".to_string(),
            }),
        )
            .into_response();
    }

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
        controller: Arc<DaemonController>,
        items: VecDeque<LogEntry>,
        last_seq: Option<u64>,
        rx: broadcast::Receiver<LogEntry>,
        shutdown_rx: tokio::sync::watch::Receiver<bool>,
    },
    Live {
        controller: Arc<DaemonController>,
        last_seq: Option<u64>,
        rx: broadcast::Receiver<LogEntry>,
        shutdown_rx: tokio::sync::watch::Receiver<bool>,
    },
}

async fn handle_logs_stream(
    State(controller): State<Arc<DaemonController>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (items, rx) = controller.subscribe_logs();
    let shutdown_rx = controller.subscribe_shutdown();
    let initial_state = LogStreamState::Snapshot {
        controller,
        items,
        last_seq: None,
        rx,
        shutdown_rx,
    };

    let stream = stream::unfold(initial_state, |mut state| async move {
        loop {
            match state {
                LogStreamState::Snapshot {
                    controller,
                    mut items,
                    mut last_seq,
                    rx,
                    shutdown_rx,
                } => {
                    if *shutdown_rx.borrow() {
                        return None;
                    }
                    while let Some(entry) = items.pop_front() {
                        if last_seq.is_some_and(|s| entry.seq <= s) {
                            continue;
                        }
                        last_seq = Some(entry.seq);
                        let event = Event::default().id(entry.seq.to_string()).data(entry.line);
                        return Some((
                            Ok(event),
                            LogStreamState::Snapshot {
                                controller,
                                items,
                                last_seq,
                                rx,
                                shutdown_rx,
                            },
                        ));
                    }
                    state = LogStreamState::Live {
                        controller,
                        last_seq,
                        rx,
                        shutdown_rx,
                    };
                }
                LogStreamState::Live {
                    controller,
                    mut last_seq,
                    mut rx,
                    mut shutdown_rx,
                } => {
                    if *shutdown_rx.borrow() {
                        return None;
                    }
                    tokio::select! {
                        changed = shutdown_rx.changed() => {
                            if changed.is_err() || *shutdown_rx.borrow() {
                                return None;
                            }
                            state = LogStreamState::Live {
                                controller,
                                last_seq,
                                rx,
                                shutdown_rx,
                            };
                        }
                        recv = rx.recv() => match recv {
                            Ok(entry) => {
                                if last_seq.is_some_and(|s| entry.seq <= s) {
                                    state = LogStreamState::Live {
                                        controller,
                                        last_seq,
                                        rx,
                                        shutdown_rx,
                                    };
                                    continue;
                                }
                                last_seq = Some(entry.seq);
                                let event = Event::default().id(entry.seq.to_string()).data(entry.line);
                                return Some((
                                    Ok(event),
                                    LogStreamState::Live {
                                        controller,
                                        last_seq,
                                        rx,
                                        shutdown_rx,
                                    },
                                ));
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => {
                                let (items, new_rx) = controller.subscribe_logs();
                                state = LogStreamState::Snapshot {
                                    controller,
                                    items,
                                    last_seq,
                                    rx: new_rx,
                                    shutdown_rx,
                                };
                            }
                            Err(broadcast::error::RecvError::Closed) => return None,
                        }
                    }
                }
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
        && version != "."
        && version != ".."
        && !version.contains("..")
        && !version.contains('/')
        && !version.contains('\\')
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

async fn handle_list_backups(State(controller): State<Arc<DaemonController>>) -> Response {
    let backup_dir = controller.backup_config.backup_dir.clone();
    match tokio::task::spawn_blocking(move || list_backups(&backup_dir)).await {
        Ok(Ok(backups)) => (StatusCode::OK, Json(BackupListResponse { backups })).into_response(),
        Ok(Err(err)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Failed to list backups: {err:#}"),
            }),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Backup list task panicked: {err}"),
            }),
        )
            .into_response(),
    }
}

async fn handle_create_backup(State(controller): State<Arc<DaemonController>>) -> Response {
    match controller.trigger_backup() {
        Ok(status) => (StatusCode::ACCEPTED, Json(status)).into_response(),
        Err((code, error)) => (code, Json(ErrorResponse { error })).into_response(),
    }
}

async fn handle_download_backup(
    State(controller): State<Arc<DaemonController>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let path = match resolve_backup_path(&controller.backup_config.backup_dir, &id) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!("{err:#}"),
                }),
            )
                .into_response();
        }
    };

    let file = match tokio::fs::File::open(&path).await {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: format!("Backup '{id}' not found."),
                }),
            )
                .into_response();
        }
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: format!("Failed to open backup '{id}': {err}"),
                }),
            )
                .into_response();
        }
    };

    let size = file.metadata().await.map(|m| m.len()).ok();
    let stream = stream::unfold(file, |mut f| async move {
        let mut buf = vec![0u8; 64 * 1024];
        match f.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok::<_, std::io::Error>(axum::body::Bytes::from(buf)), f))
            }
            Err(err) => Some((Err(err), f)),
        }
    });

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/zstd")
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{id}\""),
        );
    if let Some(len) = size {
        builder = builder.header(header::CONTENT_LENGTH, len.to_string());
    }
    builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn handle_restore_backup(
    State(controller): State<Arc<DaemonController>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match controller.trigger_restore(&id) {
        Ok(status) => (StatusCode::ACCEPTED, Json(status)).into_response(),
        Err((code, error)) => (code, Json(ErrorResponse { error })).into_response(),
    }
}

async fn handle_delete_backup(
    State(controller): State<Arc<DaemonController>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match controller.delete_backup_by_id(&id) {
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
        if *shutdown_rx.borrow() {
            break;
        }

        if controller.status().status == ServerState::Running {
            let ping_result = pinger.ping_online_players(ping_addr).await;
            controller.record_idle_ping(ping_result, tokio::time::Instant::now());
        }

        tokio::select! {
            _ = tokio::time::sleep(poll_interval) => {}
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }
}

impl DaemonController {
    pub async fn run_scheduled_backup_if_needed(self: &Arc<Self>, reason: &str) -> bool {
        if self.shutting_down.load(Ordering::SeqCst) || !self.dir.is_dir() {
            return false;
        }

        let server_dir = self.dir.clone();
        let backup_dir = self.backup_config.backup_dir.clone();
        let changed = match tokio::task::spawn_blocking(move || {
            has_changes_since_last_backup(&server_dir, &backup_dir)
        })
        .await
        {
            Ok(Ok(changed)) => changed,
            Ok(Err(err)) => {
                let msg = format!("Scheduled {reason} backup check failed: {err:#}");
                eprintln!("{msg}");
                self.push_log_line(msg);
                let mut guard = self.inner.lock().expect("daemon state lock poisoned");
                guard.last_error = Some(format!("Scheduled {reason} backup check failed: {err:#}"));
                return false;
            }
            Err(err) => {
                let msg = format!("Scheduled {reason} backup check panicked: {err}");
                eprintln!("{msg}");
                self.push_log_line(msg);
                return false;
            }
        };

        if !changed {
            let msg = format!("Skipping {reason} backup: no changes since last backup.");
            println!("{msg}");
            self.push_log_line(msg);
            return false;
        }

        {
            let mut guard = self.inner.lock().expect("daemon state lock poisoned");
            if self.shutting_down.load(Ordering::SeqCst)
                || guard.backing_up
                || guard.restoring
                || matches!(guard.state, ServerState::Starting | ServerState::Stopping)
            {
                let msg =
                    format!("Skipping {reason} backup: server or another backup/restore is busy.");
                println!("{msg}");
                drop(guard);
                self.push_log_line(msg);
                return false;
            }
            self.backup_cancel.store(false, Ordering::SeqCst);
            guard.backing_up = true;
            guard.last_error = None;
        }
        self.backup_notify.notify_waiters();

        let msg = format!("Starting {reason} backup...");
        println!("{msg}");
        self.push_log_line(msg);
        let _ = self.run_backup_task(true).await;
        true
    }
}

pub async fn run_backup_scheduler(
    controller: Arc<DaemonController>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) {
    let Some(backup_at) = controller.backup_config().backup_at else {
        return;
    };

    let backup_dir = controller.backup_config().backup_dir.clone();
    let now = chrono::Local::now();
    match is_catchup_due(&backup_dir, backup_at, now) {
        Ok(true) => {
            controller.run_scheduled_backup_if_needed("catch-up").await;
        }
        Ok(false) => {}
        Err(err) => {
            eprintln!("Failed to check catch-up backup status: {err:#}");
        }
    }

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let now = chrono::Local::now();
        let next_run = next_scheduled_run(backup_at, now);

        loop {
            if *shutdown_rx.borrow() {
                return;
            }
            let now = chrono::Local::now();
            if now >= next_run {
                break;
            }
            let remaining = (next_run - now)
                .to_std()
                .unwrap_or_else(|_| Duration::from_secs(1));
            let sleep_for = remaining.min(Duration::from_secs(60));
            tokio::select! {
                _ = tokio::time::sleep(sleep_for) => {}
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        return;
                    }
                }
            }
        }

        if *shutdown_rx.borrow() {
            break;
        }
        controller.run_scheduled_backup_if_needed("nightly").await;
        // Ensure we advance past the scheduled minute before computing next_run.
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn run_daemon(
    dir: &Path,
    socket_path: &Path,
    web_port: u16,
    sleep: bool,
    idle_minutes: u64,
    backup_dir: Option<&Path>,
    backup_at: Option<chrono::NaiveTime>,
    backup_keep: usize,
) -> Result<()> {
    let (canon_dir, canon_backup_dir) = validate_and_resolve_backup_dir(dir, backup_dir)?;
    let backup_config = BackupConfig {
        backup_dir: canon_backup_dir,
        backup_at,
        keep: backup_keep,
    };
    let runtime = Arc::new(PodmanRuntime::new(SystemCommandRunner));
    let preparer = Arc::new(DefaultServerPreparer);
    let sleep_addr =
        sleep.then(|| SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, MINECRAFT_PORT)));
    let idle_timeout = sleep.then(|| Duration::from_secs(idle_minutes * 60));
    let controller = Arc::new(DaemonController::new_with_config(
        canon_dir,
        runtime,
        preparer,
        Duration::from_secs(GRACEFUL_STOP_TIMEOUT_SECS),
        sleep_addr,
        idle_timeout,
        backup_config.clone(),
        SAVE_FLUSH_TIMEOUT,
    ));

    let unix_listener = bind_unix_socket(socket_path)?;
    let (web_listener, actual_web_port) = match bind_web_listener(web_port).await {
        Ok(res) => res,
        Err(err) => {
            let _ = fs::remove_file(socket_path);
            return Err(err);
        }
    };

    controller.cleanup_leftover_container().await;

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
    match backup_config.backup_at {
        Some(time) => println!(
            "Nightly backups enabled: {} local, keep {} (dir: {}).",
            time.format("%H:%M"),
            backup_config.keep,
            backup_config.backup_dir.display()
        ),
        None => println!(
            "Automatic nightly backups disabled (--no-auto-backup); manual backups keep {} (dir: {}).",
            backup_config.keep,
            backup_config.backup_dir.display()
        ),
    }

    let unix_app = router(Arc::clone(&controller));
    let web_app = web_router(Arc::clone(&controller), actual_web_port);

    let shutdown_rx = controller.subscribe_shutdown();
    let shutdown_controller = Arc::clone(&controller);
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        eprintln!("\nReceived shutdown signal, stopping daemon...");
        shutdown_controller.shutdown().await;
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

    if backup_config.backup_at.is_some() {
        tokio::spawn(run_backup_scheduler(
            Arc::clone(&controller),
            shutdown_rx.clone(),
        ));
    }

    let mut unix_shutdown = shutdown_rx.clone();
    let mut unix_shutdown_cap = shutdown_rx.clone();
    let unix_server = async move {
        let mut serve = std::pin::pin!(async move {
            axum::serve(unix_listener, unix_app)
                .with_graceful_shutdown(async move {
                    let _ = unix_shutdown.changed().await;
                })
                .await
        });
        tokio::select! {
            res = &mut serve => res.context("Daemon Unix socket HTTP server error"),
            _ = async {
                let _ = unix_shutdown_cap.changed().await;
                tokio::time::sleep(Duration::from_secs(2)).await;
            } => Ok(()),
        }
    };

    let mut web_shutdown = shutdown_rx.clone();
    let mut web_shutdown_cap = shutdown_rx;
    let web_server = async move {
        let mut serve = std::pin::pin!(async move {
            axum::serve(web_listener, web_app)
                .with_graceful_shutdown(async move {
                    let _ = web_shutdown.changed().await;
                })
                .await
        });
        tokio::select! {
            res = &mut serve => res.context("Daemon web UI HTTP server error"),
            _ = async {
                let _ = web_shutdown_cap.changed().await;
                tokio::time::sleep(Duration::from_secs(2)).await;
            } => Ok(()),
        }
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
                    .header(header::HOST, "localhost:8080")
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
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header(header::HOST, "localhost:8080")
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

        // Start via web route with valid Host, Origin and Content-Type.
        let start_resp = web_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/server/start")
                    .header(header::HOST, "localhost:8080")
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
                    .header(header::HOST, "127.0.0.1:8080")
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
                    .header(header::HOST, "localhost:8080")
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
                    .header(header::HOST, "localhost:8080")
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
                        .header(header::HOST, "localhost:8080")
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
                            .header(header::HOST, "localhost:8080")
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
                        .header(header::HOST, "localhost:8080")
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
                            .header(header::HOST, "127.0.0.1:8080")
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
                    .header(header::HOST, "localhost:8080")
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

        // Failed ping -> online_players becomes unknown, but idle countdown is preserved and never triggers stop.
        let t4 = t3 + Duration::from_secs(60);
        assert!(!tracker.record_ping(Err(anyhow::anyhow!("connection refused")), t4));
        assert_eq!(tracker.snapshot(t4), (None, Some(60)));

        // Even past the timeout, a failed ping itself never triggers stop.
        let t5 = t3 + Duration::from_secs(150);
        assert!(!tracker.record_ping(Err(anyhow::anyhow!("connection refused")), t5));
        assert_eq!(tracker.snapshot(t5), (None, Some(0)));

        // Next 0-player ping continues from the original idle_since and triggers stop.
        assert!(tracker.record_ping(Ok(0), t5));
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

    struct LeftoverContainerRunner {
        ps_output: String,
        #[allow(clippy::type_complexity)]
        calls: Arc<Mutex<Vec<(String, Vec<String>)>>>,
    }

    impl CommandRunner for LeftoverContainerRunner {
        fn output(&self, program: &str, args: &[&str]) -> std::io::Result<CommandOutput> {
            self.calls.lock().unwrap().push((
                program.to_string(),
                args.iter().map(|s| (*s).to_string()).collect(),
            ));
            let stdout = if args.first().copied() == Some("ps") {
                self.ps_output.clone()
            } else {
                String::new()
            };
            Ok(CommandOutput {
                success: true,
                exit_code: Some(0),
                stdout,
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
            unreachable!("not called")
        }
    }

    #[tokio::test]
    async fn leftover_container_is_stopped_and_removed_on_boot_using_mock_runner() {
        let tmp =
            std::env::temp_dir().join(format!("portunus-leftover-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        let expected_name = container_name_for_dir(&tmp).unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let runner = LeftoverContainerRunner {
            ps_output: format!("{expected_name}\n"),
            calls: Arc::clone(&calls),
        };
        let controller = Arc::new(DaemonController::new(
            tmp.clone(),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
        ));

        controller.cleanup_leftover_container().await;

        let recorded = calls.lock().unwrap().clone();
        assert_eq!(recorded.len(), 3);
        assert_eq!(recorded[0].0, "podman");
        assert_eq!(recorded[0].1[0], "ps");
        assert_eq!(recorded[1].1, vec!["stop", &expected_name]);
        assert_eq!(recorded[2].1, vec!["rm", "-f", &expected_name]);
        assert_eq!(controller.status().status, ServerState::Stopped);
        assert!(controller
            .logs
            .lines()
            .iter()
            .any(|l| l.contains("leftover container")));

        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn stop_during_starting_ends_in_stopped() {
        let exit_notify = Arc::new(Notify::new());
        let stopped_flag = Arc::new(AtomicBool::new(false));
        let podman_stop_called = Arc::new(AtomicBool::new(false));
        let podman_rm_called = Arc::new(AtomicBool::new(false));
        let exit_status = Arc::new(Mutex::new(CommandStatus {
            success: true,
            exit_code: Some(0),
        }));

        let runner = MockDaemonRunner {
            stopped_flag,
            exit_on_stop: true,
            exit_notify,
            exit_status,
            podman_stop_called,
            podman_rm_called,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-stop-starting-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::from_millis(80),
            }),
            Duration::from_secs(5),
        ));

        controller.start(None).unwrap();
        assert_eq!(controller.status().status, ServerState::Starting);

        let stop_resp = controller.stop().unwrap();
        assert_eq!(stop_resp.status, ServerState::Stopping);

        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        let final_status = controller.status();
        assert_eq!(final_status.status, ServerState::Stopped);
        assert_eq!(final_status.last_error, None);
    }

    #[tokio::test]
    async fn shutdown_during_starting_completes_promptly() {
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-shutdown-starting-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::from_millis(80),
            }),
            Duration::from_secs(1),
        ));

        controller.start(None).unwrap();
        assert_eq!(controller.status().status, ServerState::Starting);

        tokio::time::timeout(Duration::from_secs(2), controller.shutdown())
            .await
            .expect("shutdown hung while starting");
        assert_eq!(controller.status().status, ServerState::Stopped);
    }

    struct BlockingStopSender {
        release: Arc<Notify>,
        exit_notify: Arc<Notify>,
    }

    impl ServerStopSender for BlockingStopSender {
        fn send_stop(&self) -> Result<()> {
            self.release.notify_waiters();
            self.exit_notify.notify_waiters();
            Ok(())
        }

        fn send_command(&self, _command: &str) -> Result<()> {
            tokio::runtime::Handle::current().block_on(self.release.notified());
            Ok(())
        }
    }

    struct BlockingProcess {
        stop_sender: Option<Box<dyn ServerStopSender>>,
        exit_notify: Arc<Notify>,
    }

    impl ServerProcess for BlockingProcess {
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

    struct BlockingRunner {
        release: Arc<Notify>,
        exit_notify: Arc<Notify>,
    }

    impl CommandRunner for BlockingRunner {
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
            Ok(Box::new(BlockingProcess {
                stop_sender: Some(Box::new(BlockingStopSender {
                    release: Arc::clone(&self.release),
                    exit_notify: Arc::clone(&self.exit_notify),
                })),
                exit_notify: Arc::clone(&self.exit_notify),
            }))
        }
    }

    #[tokio::test]
    async fn blocked_console_stdin_write_returns_timeout_error() {
        let release = Arc::new(Notify::new());
        let exit_notify = Arc::new(Notify::new());
        let runner = BlockingRunner {
            release: Arc::clone(&release),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-blocked-stdin-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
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

        let (code, msg) = controller
            .send_command_with_timeout("list", Duration::from_millis(50))
            .await
            .unwrap_err();
        assert_eq!(code, StatusCode::GATEWAY_TIMEOUT);
        assert!(msg.contains("Timed out"), "unexpected error: {msg}");

        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
    }

    #[tokio::test]
    async fn web_host_header_rejects_disallowed_or_missing_host_on_get_and_post() {
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-host-header-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
        ));
        let web_app = web_router(Arc::clone(&controller), 8080);

        for uri in ["/", "/server/status", "/server/logs/stream"] {
            let evil_get = web_app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(uri)
                        .header(header::HOST, "evil.example")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                evil_get.status(),
                StatusCode::FORBIDDEN,
                "expected 403 for Host: evil.example on GET {uri}"
            );

            let missing_get = web_app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(missing_get.status(), StatusCode::FORBIDDEN);
        }

        for uri in ["/server/start", "/server/stop", "/server/command"] {
            let evil_post = web_app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(uri)
                        .header(header::HOST, "evil.example")
                        .header(header::ORIGIN, "http://localhost:8080")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                evil_post.status(),
                StatusCode::FORBIDDEN,
                "expected 403 for Host: evil.example on POST {uri}"
            );
        }
    }

    #[tokio::test]
    async fn logs_stream_resyncs_from_ring_buffer_when_lagged() {
        use http_body_util::BodyExt;

        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-logs-lag-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
        ));

        controller.push_log_line("initial line".to_string());
        let web_app = web_router(Arc::clone(&controller), 8080);
        let resp = web_app
            .oneshot(
                Request::builder()
                    .uri("/server/logs/stream")
                    .header(header::HOST, "localhost:8080")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let mut body = resp.into_body();
        let mut received = String::new();
        while !received.contains("data: initial line") {
            let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Ok(data) = frame.into_data() {
                received.push_str(&String::from_utf8_lossy(&data));
            }
        }

        // Push more than LOG_BROADCAST_CAPACITY (1024) lines so the broadcast receiver lags.
        for i in 1..=1200 {
            controller.push_log_line(format!("burst line {i}"));
        }

        // The client should resync from the ring buffer (which holds burst lines 201..=1200)
        // instead of silently dropping all 1200 lines.
        while !received.contains("data: burst line 1200") {
            let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
                .await
                .expect("timed out waiting for resynced SSE frames")
                .expect("stream ended unexpectedly")
                .expect("frame error");
            if let Ok(data) = frame.into_data() {
                received.push_str(&String::from_utf8_lossy(&data));
            }
        }
        assert!(received.contains("data: burst line 201"));
        assert!(received.contains("data: burst line 1200"));
    }

    #[test]
    fn read_lines_lossy_truncates_overlong_lines() {
        let long_line = "a".repeat(MAX_LOG_LINE_BYTES + 500);
        let input = format!("{long_line}\nnormal line\n");
        let mut lines = Vec::new();
        read_lines_lossy(std::io::Cursor::new(input.as_bytes()), |line| {
            lines.push(line);
        });

        assert_eq!(lines.len(), 2);
        assert!(lines[0].ends_with(TRUNCATED_LINE_MARKER));
        assert_eq!(
            lines[0].len(),
            MAX_LOG_LINE_BYTES + TRUNCATED_LINE_MARKER.len()
        );
        assert_eq!(lines[1], "normal line");
    }

    #[tokio::test]
    async fn logs_stream_closes_promptly_on_daemon_shutdown() {
        use http_body_util::BodyExt;

        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new(
            PathBuf::from("/tmp/portunus-logs-shutdown-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
        ));

        controller.push_log_line("hello".to_string());
        let web_app = web_router(Arc::clone(&controller), 8080);
        let resp = web_app
            .oneshot(
                Request::builder()
                    .uri("/server/logs/stream")
                    .header(header::HOST, "localhost:8080")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let mut body = resp.into_body();
        let mut received = String::new();
        while !received.contains("data: hello") {
            let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Ok(data) = frame.into_data() {
                received.push_str(&String::from_utf8_lossy(&data));
            }
        }

        tokio::time::timeout(Duration::from_secs(2), controller.shutdown())
            .await
            .expect("shutdown hung");

        let next = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("SSE stream did not close on daemon shutdown");
        assert!(next.is_none());
    }

    #[tokio::test]
    async fn idle_monitor_pings_immediately_on_start() {
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_sleep(
            PathBuf::from("/tmp/portunus-idle-immediate-test"),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            Some(Duration::from_secs(600)),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(controller.status().status, ServerState::Running);

        let pinger = Arc::new(MockPinger::new(Ok(0)));
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let monitor = tokio::spawn(run_idle_monitor(
            Arc::clone(&controller),
            Arc::clone(&pinger) as Arc<dyn PlayerCountPinger>,
            "127.0.0.1:25565".parse().unwrap(),
            Duration::from_secs(60),
            shutdown_rx,
        ));

        for _ in 0..40 {
            if pinger.calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(pinger.calls.load(Ordering::SeqCst), 1);

        let _ = shutdown_tx.send(true);
        let _ = monitor.await;
        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
    }

    #[tokio::test]
    async fn backup_running_sends_save_off_flush_and_always_save_on() {
        let tmp = std::env::temp_dir().join(format!("portunus-snapshot-ok-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"hello-world").unwrap();

        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir,
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_secs(2),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(controller.status().status, ServerState::Running);
        controller
            .push_log_line("[12:00:00 INFO]: Done (1.0s)! For help, type \"help\"".to_string());

        // Spawn a task that watches for `save-all flush` and emits `Saved the game` into logs.
        let ctrl_for_log = Arc::clone(&controller);
        let cmds_for_log = Arc::clone(&sent_commands);
        tokio::spawn(async move {
            for _ in 0..100 {
                if cmds_for_log
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|c| c.trim() == "save-all flush")
                {
                    ctrl_for_log.push_log_line("[12:00:00 INFO]: Saved the game".to_string());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });

        controller.trigger_backup().unwrap();
        controller.wait_for_backup_or_restore_idle().await;

        assert!(controller.status().last_error.is_none());
        assert_eq!(crate::backup::list_backups(&backup_dir).unwrap().len(), 1);
        let cmds = sent_commands.lock().unwrap().clone();
        assert_eq!(cmds, vec!["save-off\n", "save-all flush\n", "save-on\n"]);

        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn backup_running_timeout_writes_no_archive_and_still_sends_save_on() {
        let tmp =
            std::env::temp_dir().join(format!("portunus-snapshot-timeout-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"hello-world").unwrap();

        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir,
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_millis(80),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Mark server ready, then never emit "Saved the game" -> flush times out.
        controller
            .push_log_line("[12:00:00 INFO]: Done (1.0s)! For help, type \"help\"".to_string());
        controller.trigger_backup().unwrap();
        controller.wait_for_backup_or_restore_idle().await;

        let status = controller.status();
        assert!(!status.backing_up);
        assert!(status
            .last_error
            .as_deref()
            .unwrap_or("")
            .contains("Saved the game"));
        assert!(crate::backup::list_backups(&backup_dir).unwrap().is_empty());
        let cmds = sent_commands.lock().unwrap().clone();
        assert_eq!(cmds, vec!["save-off\n", "save-all flush\n", "save-on\n"]);

        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn backup_while_stopped_archives_without_waking_server() {
        let tmp =
            std::env::temp_dir().join(format!("portunus-backup-stopped-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("server.properties"), "motd=Stopped\n").unwrap();

        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir,
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_secs(2),
        ));

        controller.trigger_backup().unwrap();
        controller.wait_for_backup_or_restore_idle().await;

        let status = controller.status();
        assert_eq!(status.status, ServerState::Stopped);
        assert!(!status.backing_up);
        assert!(status.last_error.is_none());
        assert_eq!(crate::backup::list_backups(&backup_dir).unwrap().len(), 1);
        assert!(sent_commands.lock().unwrap().is_empty());

        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn stop_waits_for_save_on_and_idle_monitor_skips_during_backup() {
        let tmp =
            std::env::temp_dir().join(format!("portunus-backup-stop-wait-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"hello-world").unwrap();

        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir,
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            Some(Duration::from_millis(1)),
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_secs(2),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        controller
            .push_log_line("[12:00:00 INFO]: Done (1.0s)! For help, type \"help\"".to_string());
        controller.trigger_backup().unwrap();
        for _ in 0..40 {
            if sent_commands
                .lock()
                .unwrap()
                .iter()
                .any(|c| c.trim() == "save-all flush")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Idle ping while backing up must NOT trigger auto-stop.
        assert!(!controller.record_idle_ping(Ok(0), tokio::time::Instant::now()));
        assert_eq!(controller.status().status, ServerState::Running);

        // User calls stop while backup is waiting for "Saved the game".
        // Stop cancels the in-flight backup, sends `save-on`, and then stops promptly.
        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        controller.wait_for_backup_or_restore_idle().await;
        assert!(crate::backup::list_backups(&backup_dir).unwrap().is_empty());

        let cmds = sent_commands.lock().unwrap().clone();
        assert_eq!(cmds, vec!["save-off\n", "save-all flush\n", "save-on\n"]);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn nightly_skips_when_unchanged_while_manual_still_runs() {
        let tmp =
            std::env::temp_dir().join(format!("portunus-nightly-skip-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(server_dir.join("logs")).unwrap();
        fs::create_dir_all(server_dir.join("cache")).unwrap();
        fs::write(server_dir.join("world.dat"), b"initial").unwrap();

        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir.clone(),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_secs(2),
        ));

        // 1. First scheduled run creates initial backup.
        assert!(controller.run_scheduled_backup_if_needed("nightly").await);
        assert_eq!(crate::backup::list_backups(&backup_dir).unwrap().len(), 1);

        // 2. Touching excluded logs/ and cache/ (even in the future) does NOT trigger scheduled backup.
        let future_time = std::time::SystemTime::now() + Duration::from_secs(5);
        fs::write(server_dir.join("logs/latest.log"), "new log").unwrap();
        fs::File::options()
            .write(true)
            .open(server_dir.join("logs/latest.log"))
            .unwrap()
            .set_modified(future_time)
            .unwrap();
        fs::write(server_dir.join("cache/data.bin"), "new cache").unwrap();
        fs::File::options()
            .write(true)
            .open(server_dir.join("cache/data.bin"))
            .unwrap()
            .set_modified(future_time)
            .unwrap();
        assert!(!controller.run_scheduled_backup_if_needed("nightly").await);
        assert_eq!(crate::backup::list_backups(&backup_dir).unwrap().len(), 1);

        // 3. Manual backup ("Back up now") always runs even when unchanged.
        controller.trigger_backup().unwrap();
        controller.wait_for_backup_or_restore_idle().await;
        assert_eq!(crate::backup::list_backups(&backup_dir).unwrap().len(), 2);

        // 4. Changing a non-excluded file after the backup start timestamp causes next scheduled run to execute.
        fs::write(server_dir.join("world.dat"), b"updated").unwrap();
        fs::File::options()
            .write(true)
            .open(server_dir.join("world.dat"))
            .unwrap()
            .set_modified(future_time)
            .unwrap();
        assert!(controller.run_scheduled_backup_if_needed("nightly").await);
        assert_eq!(crate::backup::list_backups(&backup_dir).unwrap().len(), 3);

        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn catchup_runs_on_scheduler_start_when_todays_slot_passed() {
        let tmp = std::env::temp_dir().join(format!("portunus-catchup-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"world-data").unwrap();

        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        // Schedule at 00:00 so today's slot has always passed.
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir,
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                backup_at: Some(chrono::NaiveTime::from_hms_opt(0, 0, 0).unwrap()),
                keep: 7,
            },
            Duration::from_secs(2),
        ));

        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let sched = tokio::spawn(run_backup_scheduler(Arc::clone(&controller), shutdown_rx));

        for _ in 0..50 {
            if !crate::backup::list_backups(&backup_dir).unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(crate::backup::list_backups(&backup_dir).unwrap().len(), 1);

        let _ = shutdown_tx.send(true);
        let _ = sched.await;
        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn backup_api_and_concurrency_guards() {
        let tmp = std::env::temp_dir().join(format!("portunus-backup-api-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"initial-state").unwrap();

        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::new(Mutex::new(Vec::new())),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir.clone(),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_secs(2),
        ));

        let app = router(Arc::clone(&controller));
        let web_app = web_router(Arc::clone(&controller), 8080);

        // 1. POST /server/backups creates a backup.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/server/backups")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        controller.wait_for_backup_or_restore_idle().await;

        // 2. GET /server/backups lists it.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/server/backups")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes();
        let list: BackupListResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(list.backups.len(), 1);
        let id = list.backups[0].id.clone();

        // 3. GET /server/backups/{id} downloads it.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/server/backups/{id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let dl_bytes = http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(dl_bytes.len() as u64, list.backups[0].size_bytes);

        // 4. While restoring, start and second restore/backup return 409 Conflict.
        {
            let mut guard = controller.inner.lock().unwrap();
            guard.restoring = true;
        }
        let start_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/server/start")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(start_resp.status(), StatusCode::CONFLICT);
        let backup_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/server/backups")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(backup_resp.status(), StatusCode::CONFLICT);
        {
            let mut guard = controller.inner.lock().unwrap();
            guard.restoring = false;
        }

        // 5. POST /server/backups/{id}/delete without JSON Content-Type is rejected on web_router.
        let csrf_resp = web_app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/server/backups/{id}/delete"))
                    .header("Host", "127.0.0.1:8080")
                    .header("Origin", "http://127.0.0.1:8080")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(csrf_resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

        // 6. POST /server/backups/{id}/restore restores the backup.
        fs::write(server_dir.join("world.dat"), b"changed").unwrap();
        let restore_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/server/backups/{id}/restore"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(restore_resp.status(), StatusCode::ACCEPTED);
        controller.wait_for_backup_or_restore_idle().await;
        assert_eq!(
            fs::read(server_dir.join("world.dat")).unwrap(),
            b"initial-state"
        );

        // 7. POST /server/backups/{id}/delete deletes it.
        let del_resp = web_app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/server/backups/{id}/delete"))
                    .header("Host", "127.0.0.1:8080")
                    .header("Origin", "http://127.0.0.1:8080")
                    .header("Content-Type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del_resp.status(), StatusCode::OK);
        assert!(!backup_dir.join(&id).exists());

        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn backup_during_startup_waits_for_readiness_then_snapshots() {
        let tmp =
            std::env::temp_dir().join(format!("portunus-backup-wait-ready-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"world-data").unwrap();

        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir,
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_secs(2),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(controller.status().status, ServerState::Running);

        // Trigger backup while server is Running but NOT ready yet.
        let status = controller.trigger_backup().unwrap();
        assert!(status.backing_up);
        tokio::time::sleep(Duration::from_millis(30)).await;
        // No save-off should have been sent before readiness.
        assert!(sent_commands.lock().unwrap().is_empty());
        assert!(controller.status().backing_up);

        // Server finishes booting.
        controller
            .push_log_line("[18:09:01 INFO]: Done (14.647s)! For help, type \"help\"".to_string());

        // Wait for save-all flush, then emit Saved the game.
        for _ in 0..50 {
            if sent_commands
                .lock()
                .unwrap()
                .iter()
                .any(|c| c.trim() == "save-all flush")
            {
                controller.push_log_line("[18:09:02 INFO]: Saved the game".to_string());
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        controller.wait_for_backup_or_restore_idle().await;
        assert!(controller.status().last_error.is_none());
        assert_eq!(crate::backup::list_backups(&backup_dir).unwrap().len(), 1);
        assert_eq!(
            sent_commands.lock().unwrap().clone(),
            vec!["save-off\n", "save-all flush\n", "save-on\n"]
        );

        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn backup_fails_fast_on_command_exception_without_waiting_60s() {
        let tmp =
            std::env::temp_dir().join(format!("portunus-backup-fail-fast-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"world-data").unwrap();

        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify,
        };
        // Use the full 60s save_flush_timeout to prove we fail fast without waiting 60s.
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir,
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_secs(60),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        controller
            .push_log_line("[18:09:01 INFO]: Done (14.647s)! For help, type \"help\"".to_string());

        let ctrl_for_log = Arc::clone(&controller);
        let cmds_for_log = Arc::clone(&sent_commands);
        tokio::spawn(async move {
            for _ in 0..100 {
                if cmds_for_log
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|c| c.trim() == "save-all flush")
                {
                    ctrl_for_log.push_log_line(
                        "[18:09:01 ERROR]: Command exception: /save-all flush".to_string(),
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });

        controller.trigger_backup().unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            controller.wait_for_backup_or_restore_idle(),
        )
        .await
        .expect("backup did not fail fast on Command exception");

        let status = controller.status();
        assert!(!status.backing_up);
        assert!(status
            .last_error
            .as_deref()
            .unwrap_or("")
            .contains("Command exception"));
        assert!(crate::backup::list_backups(&backup_dir).unwrap().is_empty());
        assert_eq!(
            sent_commands.lock().unwrap().clone(),
            vec!["save-off\n", "save-all flush\n", "save-on\n"]
        );

        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn stop_during_readiness_wait_cancels_backup_cleanly() {
        let tmp = std::env::temp_dir().join(format!(
            "portunus-backup-stop-readiness-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"world-data").unwrap();

        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir,
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_secs(2),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Trigger backup while not ready yet, then immediately stop.
        controller.trigger_backup().unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        controller.stop().unwrap();

        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        controller.wait_for_backup_or_restore_idle().await;
        assert!(sent_commands.lock().unwrap().is_empty());
        assert!(crate::backup::list_backups(&backup_dir).unwrap().is_empty());

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn validate_mc_version_rejects_dot_dotdot_and_paths() {
        assert!(validate_mc_version("1.21.4"));
        assert!(validate_mc_version("26.3"));
        assert!(validate_mc_version("26.4-rc-1"));
        assert!(validate_mc_version("1.21.4_pre1"));

        for bad in [
            "",
            ".",
            "..",
            "../1.21.4",
            "1.21..4",
            "1.21/4",
            "1.21\\4",
            "/1.21.4",
        ] {
            assert!(
                !validate_mc_version(bad),
                "expected mc_version '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn paper_log_matching_requires_genuine_server_log_prefix() {
        assert_eq!(
            DaemonController::parse_paper_log_line("[12:00:00 INFO]: Saved the game"),
            Some(("INFO", "Saved the game"))
        );
        assert_eq!(
            DaemonController::parse_paper_log_line("Saved the game"),
            None
        );
        assert_eq!(
            DaemonController::parse_paper_log_line("> say Done (1.0s)"),
            None
        );

        assert!(DaemonController::is_saved_the_game_line(
            "[12:00:00 INFO]: Saved the game"
        ));
        assert!(DaemonController::is_saved_the_game_line(
            "[12:06:45 INFO]: System chat: Saved the game"
        ));
        assert!(!DaemonController::is_saved_the_game_line(
            "[12:00:00 INFO]: <Player> Saved the game"
        ));
        assert!(!DaemonController::is_saved_the_game_line(
            "[12:00:00 INFO]: <Player> System chat: Saved the game"
        ));
        assert!(!DaemonController::is_saved_the_game_line(
            "prefix [12:00:00 INFO]: Saved the game"
        ));
        assert!(!DaemonController::is_saved_the_game_line("Saved the game"));
        assert!(!DaemonController::is_saved_the_game_line(
            "System chat: Saved the game"
        ));

        assert!(DaemonController::is_command_failure_line(
            "[18:09:01 ERROR]: Command exception: /save-all flush"
        ));
        assert!(DaemonController::is_command_failure_line(
            "[18:09:01 ERROR]: System chat: Command exception: /save-all flush"
        ));
        assert!(DaemonController::is_command_failure_line(
            "[18:09:01 ERROR]: An unexpected error occurred while trying to execute that command: save-off"
        ));
        assert!(DaemonController::is_command_failure_line(
            "[18:09:01 ERROR]: System chat: An unexpected error occurred while trying to execute that command: save-off"
        ));
        assert!(!DaemonController::is_command_failure_line(
            "[18:09:01 ERROR]: Command exception: /tp Steve Alex"
        ));
        assert!(!DaemonController::is_command_failure_line(
            "[18:09:01 ERROR]: System chat: Command exception: /tp Steve Alex"
        ));
        assert!(!DaemonController::is_command_failure_line(
            "[18:09:01 ERROR]: An unexpected error occurred while trying to execute that command"
        ));
        assert!(!DaemonController::is_command_failure_line(
            "[18:09:01 INFO]: <Player> Command exception: /save-all flush"
        ));
        assert!(!DaemonController::is_command_failure_line(
            "[18:09:01 INFO]: <Player> System chat: Command exception: /save-all flush"
        ));
        assert!(!DaemonController::is_command_failure_line(
            "Command exception: /save-all flush"
        ));
    }

    #[tokio::test]
    async fn non_genuine_done_and_unrelated_command_exception_do_not_trigger_ready_or_abort_backup()
    {
        let tmp =
            std::env::temp_dir().join(format!("portunus-log-matching-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"world-data").unwrap();

        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir,
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_secs(5),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Non-genuine Done ( lines must not mark the server ready.
        controller.push_log_line("Done (1.0s)! For help, type \"help\"".to_string());
        controller.push_log_line("[12:00:00 INFO]: <Player> Done (1.0s)".to_string());
        controller.push_log_line("[12:00:00 INFO]: [Plugin] Done (1.0s)".to_string());
        {
            let guard = controller.inner.lock().unwrap();
            assert!(
                !guard.ready,
                "non-genuine Done ( line must not mark server ready"
            );
        }

        // Genuine Done ( line marks the server ready.
        controller
            .push_log_line("[12:00:00 INFO]: Done (1.0s)! For help, type \"help\"".to_string());
        {
            let guard = controller.inner.lock().unwrap();
            assert!(guard.ready, "genuine Done ( line should mark server ready");
        }

        // During backup, an unrelated Command exception and fake Saved the game lines must not abort or complete early,
        // while a genuine Saved the game completes the backup.
        let ctrl_for_log = Arc::clone(&controller);
        let cmds_for_log = Arc::clone(&sent_commands);
        tokio::spawn(async move {
            for _ in 0..100 {
                if cmds_for_log
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|c| c.trim() == "save-all flush")
                {
                    ctrl_for_log.push_log_line(
                        "[12:00:01 ERROR]: Command exception: /tp Steve Alex".to_string(),
                    );
                    ctrl_for_log.push_log_line(
                        "[12:00:01 ERROR]: An unexpected error occurred while trying to execute that command".to_string(),
                    );
                    ctrl_for_log
                        .push_log_line("[12:00:01 INFO]: <Player> Saved the game".to_string());
                    ctrl_for_log.push_log_line(
                        "[12:00:01 INFO]: <Player> System chat: Saved the game".to_string(),
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    ctrl_for_log.push_log_line("[12:00:02 INFO]: Saved the game".to_string());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });

        controller.trigger_backup().unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            controller.wait_for_backup_or_restore_idle(),
        )
        .await
        .expect("backup timed out");

        let status = controller.status();
        assert!(!status.backing_up);
        assert!(
            status.last_error.is_none(),
            "unexpected error: {:?}",
            status.last_error
        );
        assert_eq!(crate::backup::list_backups(&backup_dir).unwrap().len(), 1);

        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn backup_completes_on_system_chat_saved_the_game_lines() {
        let tmp = std::env::temp_dir().join(format!("portunus-system-chat-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let server_dir = tmp.join("server");
        let backup_dir = tmp.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"world-data").unwrap();

        let sent_commands = Arc::new(Mutex::new(Vec::new()));
        let exit_notify = Arc::new(Notify::new());
        let runner = RecordingRunner {
            sent_commands: Arc::clone(&sent_commands),
            exit_notify,
        };
        let controller = Arc::new(DaemonController::new_with_config(
            server_dir,
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(MockPreparer {
                delay: Duration::ZERO,
            }),
            Duration::from_secs(5),
            None,
            None,
            BackupConfig {
                backup_dir: backup_dir.clone(),
                ..BackupConfig::default()
            },
            Duration::from_secs(5),
        ));

        controller.start(None).unwrap();
        for _ in 0..40 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        controller
            .push_log_line("[12:06:40 INFO]: Done (14.647s)! For help, type \"help\"".to_string());

        let ctrl_for_log = Arc::clone(&controller);
        let cmds_for_log = Arc::clone(&sent_commands);
        tokio::spawn(async move {
            for _ in 0..100 {
                if cmds_for_log
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|c| c.trim() == "save-all flush")
                {
                    ctrl_for_log.push_log_line(
                        "[12:06:44 INFO]: System chat: Automatic saving is now disabled"
                            .to_string(),
                    );
                    ctrl_for_log.push_log_line(
                        "[12:06:44 INFO]: System chat: Saving the game (this may take a moment!)"
                            .to_string(),
                    );
                    ctrl_for_log
                        .push_log_line("[12:06:45 INFO]: System chat: Saved the game".to_string());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });

        controller.trigger_backup().unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            controller.wait_for_backup_or_restore_idle(),
        )
        .await
        .expect("backup timed out on System chat: Saved the game");

        let status = controller.status();
        assert!(!status.backing_up);
        assert!(
            status.last_error.is_none(),
            "unexpected error: {:?}",
            status.last_error
        );
        assert_eq!(crate::backup::list_backups(&backup_dir).unwrap().len(), 1);
        assert_eq!(
            sent_commands.lock().unwrap().clone(),
            vec!["save-off\n", "save-all flush\n", "save-on\n"]
        );

        controller.stop().unwrap();
        assert!(controller.wait_until_stopped(Duration::from_secs(2)).await);
        let _ = fs::remove_dir_all(&tmp);
    }
}
