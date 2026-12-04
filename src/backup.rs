use std::ffi::OsString;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Local, NaiveDateTime, NaiveTime, TimeZone};
use serde::{Deserialize, Serialize};

pub const DEFAULT_BACKUP_KEEP: usize = 7;
pub const DEFAULT_BACKUP_AT: &str = "04:00";
const BACKUP_PREFIX: &str = "portunus-";
const BACKUP_SUFFIX: &str = ".tar.zst";
const EXCLUDED_TOP_LEVEL_DIRS: &[&str] = &["logs", "cache"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupInfo {
    pub id: String,
    pub created_at: String,
    pub created_at_unix: i64,
    pub size_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct BackupConfig {
    pub backup_dir: PathBuf,
    pub backup_at: Option<chrono::NaiveTime>,
    pub keep: usize,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            backup_dir: PathBuf::from("./backups"),
            backup_at: Some(
                chrono::NaiveTime::from_hms_opt(4, 0, 0).expect("valid default backup time"),
            ),
            keep: DEFAULT_BACKUP_KEEP,
        }
    }
}

pub fn default_backup_dir(server_dir: &Path) -> PathBuf {
    match server_dir.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join("backups"),
        _ => PathBuf::from("backups"),
    }
}

pub fn ensure_backup_dir(backup_dir: &Path) -> Result<()> {
    fs::create_dir_all(backup_dir).with_context(|| {
        format!(
            "Failed to create backup directory '{}'",
            backup_dir.display()
        )
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(backup_dir, fs::Permissions::from_mode(0o700)).with_context(|| {
            format!(
                "Failed to set permissions 0700 on backup directory '{}'",
                backup_dir.display()
            )
        })?;
    }
    Ok(())
}

pub fn validate_and_resolve_backup_dir(
    server_dir: &Path,
    backup_dir: Option<&Path>,
) -> Result<(PathBuf, PathBuf)> {
    fs::create_dir_all(server_dir).with_context(|| {
        format!(
            "Failed to create server directory '{}'",
            server_dir.display()
        )
    })?;
    let canon_server = fs::canonicalize(server_dir).with_context(|| {
        format!(
            "Failed to canonicalize server directory '{}'",
            server_dir.display()
        )
    })?;

    let raw_backup = backup_dir
        .map(PathBuf::from)
        .unwrap_or_else(|| default_backup_dir(&canon_server));
    ensure_backup_dir(&raw_backup)?;
    let canon_backup = fs::canonicalize(&raw_backup).with_context(|| {
        format!(
            "Failed to canonicalize backup directory '{}'",
            raw_backup.display()
        )
    })?;

    if canon_backup == canon_server {
        bail!(
            "Backup directory '{}' must be outside server directory '{}'.",
            canon_backup.display(),
            canon_server.display()
        );
    }
    if canon_backup.starts_with(&canon_server) {
        bail!(
            "Backup directory '{}' cannot be inside server directory '{}'.",
            canon_backup.display(),
            canon_server.display()
        );
    }
    if canon_server.starts_with(&canon_backup) {
        bail!(
            "Server directory '{}' cannot be inside backup directory '{}'.",
            canon_server.display(),
            canon_backup.display()
        );
    }

    Ok((canon_server, canon_backup))
}

pub fn is_valid_backup_id(id: &str) -> bool {
    if id.is_empty()
        || id.contains('/')
        || id.contains('\\')
        || id.contains('\0')
        || id.contains("..")
    {
        return false;
    }
    let Some(stem) = id
        .strip_prefix(BACKUP_PREFIX)
        .and_then(|s| s.strip_suffix(BACKUP_SUFFIX))
    else {
        return false;
    };
    // Expected: YYYYMMDD-HHMMSS or YYYYMMDD-HHMMSS-N
    let mut parts = stem.split('-');
    let Some(date_part) = parts.next() else {
        return false;
    };
    let Some(time_part) = parts.next() else {
        return false;
    };
    if date_part.len() != 8
        || !date_part.bytes().all(|b| b.is_ascii_digit())
        || time_part.len() != 6
        || !time_part.bytes().all(|b| b.is_ascii_digit())
    {
        return false;
    }
    match parts.next() {
        None => true,
        Some(suffix) => {
            !suffix.is_empty()
                && suffix.bytes().all(|b| b.is_ascii_digit())
                && parts.next().is_none()
        }
    }
}

pub fn resolve_backup_path(backup_dir: &Path, id: &str) -> Result<PathBuf> {
    if !is_valid_backup_id(id) {
        bail!("Invalid backup ID '{id}'.");
    }
    Ok(backup_dir.join(id))
}

fn backup_stem(id: &str) -> &str {
    id.strip_suffix(BACKUP_SUFFIX).unwrap_or(id)
}

fn parse_backup_timestamp(id: &str) -> Option<DateTime<Local>> {
    let stem = id
        .strip_prefix(BACKUP_PREFIX)
        .and_then(|s| s.strip_suffix(BACKUP_SUFFIX))?;
    let datetime_part = stem.get(..15)?; // YYYYMMDD-HHMMSS
    let naive = NaiveDateTime::parse_from_str(datetime_part, "%Y%m%d-%H%M%S").ok()?;
    Local
        .from_local_datetime(&naive)
        .earliest()
        .or_else(|| Local.from_local_datetime(&naive).latest())
}

pub fn generate_backup_filename(backup_dir: &Path, now: DateTime<Local>) -> String {
    let base = now.format("portunus-%Y%m%d-%H%M%S").to_string();
    let candidate = format!("{base}{BACKUP_SUFFIX}");
    if !backup_dir.join(&candidate).exists() {
        return candidate;
    }
    for idx in 1..1000u32 {
        let suffixed = format!("{base}-{idx}{BACKUP_SUFFIX}");
        if !backup_dir.join(&suffixed).exists() {
            return suffixed;
        }
    }
    format!("{base}-{}{BACKUP_SUFFIX}", std::process::id())
}

struct TempFileGuard {
    path: PathBuf,
    persisted: bool,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            persisted: false,
        }
    }

    fn persist(mut self) {
        self.persisted = true;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if !self.persisted {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn append_dir_filtered<W: Write>(
    builder: &mut tar::Builder<W>,
    root_dir: &Path,
    current_dir: &Path,
    is_root: bool,
    cancel: Option<&AtomicBool>,
) -> Result<()> {
    if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
        bail!("Backup cancelled.");
    }

    let mut entries: Vec<_> = fs::read_dir(current_dir)
        .with_context(|| format!("Failed to read directory '{}'", current_dir.display()))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("Failed to list directory '{}'", current_dir.display()))?;
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
            bail!("Backup cancelled.");
        }
        let name = entry.file_name();
        if is_root {
            let name_str = name.to_string_lossy();
            if EXCLUDED_TOP_LEVEL_DIRS
                .iter()
                .any(|excluded| *excluded == name_str)
            {
                continue;
            }
        }
        let path = entry.path();
        let rel = path
            .strip_prefix(root_dir)
            .context("Failed to compute relative path in server directory")?;
        let file_type = entry
            .file_type()
            .with_context(|| format!("Failed to inspect '{}'", path.display()))?;

        if file_type.is_dir() {
            builder.append_dir(rel, &path).with_context(|| {
                format!("Failed to add directory '{}' to archive", rel.display())
            })?;
            append_dir_filtered(builder, root_dir, &path, false, cancel)?;
        } else if file_type.is_file() {
            builder
                .append_path_with_name(&path, rel)
                .with_context(|| format!("Failed to add file '{}' to archive", rel.display()))?;
        } else if file_type.is_symlink() {
            builder
                .append_path_with_name(&path, rel)
                .with_context(|| format!("Failed to add symlink '{}' to archive", rel.display()))?;
        }
    }
    Ok(())
}

pub fn create_archive(server_dir: &Path, backup_dir: &Path) -> Result<BackupInfo> {
    create_archive_cancellable(server_dir, backup_dir, None)
}

pub fn create_archive_cancellable(
    server_dir: &Path,
    backup_dir: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<BackupInfo> {
    if !server_dir.is_dir() {
        bail!(
            "Server directory '{}' does not exist or is not a directory.",
            server_dir.display()
        );
    }

    if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
        bail!("Backup cancelled.");
    }

    ensure_backup_dir(backup_dir)?;

    let now = Local::now();
    let filename = generate_backup_filename(backup_dir, now);
    let final_path = backup_dir.join(&filename);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let temp_path = backup_dir.join(format!(".tmp-{}-{}.tar.zst", std::process::id(), nanos));

    let temp_guard = TempFileGuard::new(temp_path.clone());

    let file = File::create(&temp_path).with_context(|| {
        format!(
            "Failed to create temporary backup file '{}'",
            temp_path.display()
        )
    })?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&temp_path, fs::Permissions::from_mode(0o600)).with_context(|| {
            format!(
                "Failed to set permissions 0600 on backup file '{}'",
                temp_path.display()
            )
        })?;
    }

    let encoder = zstd::Encoder::new(file, 3).context("Failed to initialize zstd encoder")?;
    let mut builder = tar::Builder::new(encoder);
    builder.follow_symlinks(false);
    append_dir_filtered(&mut builder, server_dir, server_dir, true, cancel)?;

    let encoder = builder
        .into_inner()
        .context("Failed to finalize tar archive")?;
    let mut file = encoder
        .finish()
        .context("Failed to finalize zstd compression")?;
    file.flush().context("Failed to flush backup file")?;
    file.sync_all().context("Failed to sync backup file")?;
    drop(file);

    fs::rename(&temp_path, &final_path).with_context(|| {
        format!(
            "Failed to rename temporary backup '{}' to '{}'",
            temp_path.display(),
            final_path.display()
        )
    })?;
    temp_guard.persist();

    let meta = fs::metadata(&final_path)
        .with_context(|| format!("Failed to stat backup '{}'", final_path.display()))?;
    let created_dt = parse_backup_timestamp(&filename).unwrap_or(now);

    Ok(BackupInfo {
        id: filename,
        created_at: created_dt.to_rfc3339(),
        created_at_unix: created_dt.timestamp(),
        size_bytes: meta.len(),
    })
}

pub fn list_backups(backup_dir: &Path) -> Result<Vec<BackupInfo>> {
    if !backup_dir.exists() {
        return Ok(Vec::new());
    }

    let mut backups = Vec::new();
    for entry in fs::read_dir(backup_dir)
        .with_context(|| format!("Failed to read backup directory '{}'", backup_dir.display()))?
    {
        let entry = entry?;
        let name = entry.file_name();
        let Some(id) = name.to_str() else {
            continue;
        };
        if !is_valid_backup_id(id) {
            continue;
        }
        let meta = match entry.metadata() {
            Ok(m) if m.is_file() => m,
            _ => continue,
        };
        let created_dt = parse_backup_timestamp(id).unwrap_or_else(|| {
            meta.modified()
                .map(DateTime::<Local>::from)
                .unwrap_or_else(|_| Local::now())
        });
        backups.push(BackupInfo {
            id: id.to_string(),
            created_at: created_dt.to_rfc3339(),
            created_at_unix: created_dt.timestamp(),
            size_bytes: meta.len(),
        });
    }

    // Sort newest-first by stem so `portunus-YYYYMMDD-HHMMSS-1` sorts after `portunus-YYYYMMDD-HHMMSS`.
    backups.sort_by(|a, b| backup_stem(&b.id).cmp(backup_stem(&a.id)));
    Ok(backups)
}

pub fn prune_backups(backup_dir: &Path, keep: usize) -> Result<Vec<String>> {
    let keep = keep.max(1);
    let backups = list_backups(backup_dir)?;
    let mut deleted = Vec::new();
    for old in backups.into_iter().skip(keep) {
        let path = backup_dir.join(&old.id);
        fs::remove_file(&path)
            .with_context(|| format!("Failed to remove old backup '{}'", path.display()))?;
        deleted.push(old.id);
    }
    Ok(deleted)
}

pub fn delete_backup(backup_dir: &Path, id: &str) -> Result<()> {
    let path = resolve_backup_path(backup_dir, id)?;
    if !path.is_file() {
        bail!("Backup '{id}' not found.");
    }
    fs::remove_file(&path)
        .with_context(|| format!("Failed to delete backup '{}'", path.display()))?;
    Ok(())
}

pub fn parse_backup_at(raw: &str) -> std::result::Result<NaiveTime, String> {
    let trimmed = raw.trim();
    if trimmed.len() != 5 || trimmed.as_bytes().get(2) != Some(&b':') {
        return Err("Time must be in HH:MM (24-hour) format, e.g. 04:00".to_string());
    }
    NaiveTime::parse_from_str(trimmed, "%H:%M")
        .map_err(|_| "Time must be in HH:MM (24-hour) format, e.g. 04:00".to_string())
}

fn local_datetime_for_date_and_time(
    date: chrono::NaiveDate,
    time: NaiveTime,
) -> Option<DateTime<Local>> {
    let naive = date.and_time(time);
    Local
        .from_local_datetime(&naive)
        .earliest()
        .or_else(|| Local.from_local_datetime(&naive).latest())
}

pub fn next_scheduled_run(backup_at: NaiveTime, now: DateTime<Local>) -> DateTime<Local> {
    let today = now.date_naive();
    if let Some(today_slot) = local_datetime_for_date_and_time(today, backup_at) {
        if now < today_slot {
            return today_slot;
        }
    }
    let tomorrow = today.succ_opt().unwrap_or(today);
    local_datetime_for_date_and_time(tomorrow, backup_at)
        .unwrap_or_else(|| now + chrono::Duration::hours(24))
}

pub fn is_catchup_due(
    backup_dir: &Path,
    backup_at: NaiveTime,
    now: DateTime<Local>,
) -> Result<bool> {
    let Some(today_slot) = local_datetime_for_date_and_time(now.date_naive(), backup_at) else {
        return Ok(false);
    };
    if now < today_slot {
        return Ok(false);
    }
    let backups = list_backups(backup_dir)?;
    let Some(newest) = backups.first() else {
        return Ok(true);
    };
    Ok(newest.created_at_unix < today_slot.timestamp())
}

fn dir_has_mtime_at_or_after(
    current_dir: &Path,
    threshold: SystemTime,
    is_root: bool,
) -> Result<bool> {
    if let Ok(meta) = fs::metadata(current_dir) {
        if let Ok(mtime) = meta.modified() {
            if mtime >= threshold {
                return Ok(true);
            }
        }
    }

    for entry in fs::read_dir(current_dir)
        .with_context(|| format!("Failed to read directory '{}'", current_dir.display()))?
    {
        let entry = entry?;
        if is_root {
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if EXCLUDED_TOP_LEVEL_DIRS
                .iter()
                .any(|excluded| *excluded == name_str)
            {
                continue;
            }
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)
            .with_context(|| format!("Failed to stat '{}'", path.display()))?;
        if let Ok(mtime) = meta.modified() {
            if mtime >= threshold {
                return Ok(true);
            }
        }
        if meta.file_type().is_dir() && dir_has_mtime_at_or_after(&path, threshold, false)? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn has_changes_since_last_backup(server_dir: &Path, backup_dir: &Path) -> Result<bool> {
    if !server_dir.is_dir() {
        return Ok(false);
    }
    let backups = list_backups(backup_dir)?;
    let Some(newest) = backups.first() else {
        return Ok(true);
    };
    // Compare against the newest backup's start timestamp (1-second filename granularity)
    // rather than the archive file's finish mtime, so edits made during archiving are detected.
    let start_secs = u64::try_from(newest.created_at_unix).unwrap_or(0);
    let threshold = UNIX_EPOCH + Duration::from_secs(start_secs.saturating_add(1));
    dir_has_mtime_at_or_after(server_dir, threshold, true)
}

struct TempDirGuard {
    path: PathBuf,
    disarmed: bool,
}

impl TempDirGuard {
    fn new(path: PathBuf) -> Result<Self> {
        fs::create_dir_all(&path).with_context(|| {
            format!("Failed to create temporary directory '{}'", path.display())
        })?;
        Ok(Self {
            path,
            disarmed: false,
        })
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        if !self.disarmed {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

fn copy_recursive(src: &Path, dst: &Path) -> Result<()> {
    let meta =
        fs::symlink_metadata(src).with_context(|| format!("Failed to stat '{}'", src.display()))?;
    if meta.file_type().is_dir() {
        fs::create_dir_all(dst)
            .with_context(|| format!("Failed to create directory '{}'", dst.display()))?;
        for entry in fs::read_dir(src)
            .with_context(|| format!("Failed to read directory '{}'", src.display()))?
        {
            let entry = entry?;
            copy_recursive(&entry.path(), &dst.join(entry.file_name()))?;
        }
    } else if meta.file_type().is_symlink() {
        #[cfg(unix)]
        {
            let target = fs::read_link(src)
                .with_context(|| format!("Failed to read symlink '{}'", src.display()))?;
            std::os::unix::fs::symlink(&target, dst).with_context(|| {
                format!(
                    "Failed to create symlink '{}' -> '{}'",
                    dst.display(),
                    target.display()
                )
            })?;
        }
        #[cfg(not(unix))]
        {
            fs::copy(src, dst)?;
        }
    } else {
        fs::copy(src, dst).with_context(|| {
            format!("Failed to copy '{}' to '{}'", src.display(), dst.display())
        })?;
    }
    Ok(())
}

fn move_entry(src: &Path, dst: &Path) -> Result<()> {
    match fs::rename(src, dst) {
        Ok(()) => Ok(()),
        Err(err) if err.raw_os_error() == Some(18) /* EXDEV */ => {
            copy_recursive(src, dst)?;
            let meta = fs::symlink_metadata(src)?;
            if meta.file_type().is_dir() {
                fs::remove_dir_all(src)?;
            } else {
                fs::remove_file(src)?;
            }
            Ok(())
        }
        Err(err) => Err(err).with_context(|| {
            format!("Failed to move '{}' to '{}'", src.display(), dst.display())
        }),
    }
}

fn remove_path_any(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path)
        .with_context(|| format!("Failed to stat '{}'", path.display()))?;
    if meta.file_type().is_dir() {
        fs::remove_dir_all(path)
            .with_context(|| format!("Failed to remove directory '{}'", path.display()))?;
    } else {
        fs::remove_file(path)
            .with_context(|| format!("Failed to remove file '{}'", path.display()))?;
    }
    Ok(())
}

fn is_excluded_top_level(name: &std::ffi::OsStr) -> bool {
    let s = name.to_string_lossy();
    EXCLUDED_TOP_LEVEL_DIRS.iter().any(|ex| *ex == s)
}

fn list_non_excluded_entries(dir: &Path) -> Result<Vec<OsString>> {
    let mut names = Vec::new();
    for entry in fs::read_dir(dir)
        .with_context(|| format!("Failed to read directory '{}'", dir.display()))?
    {
        let entry = entry?;
        let name = entry.file_name();
        if !is_excluded_top_level(&name) {
            names.push(name);
        }
    }
    names.sort();
    Ok(names)
}

pub fn restore_archive(server_dir: &Path, backup_dir: &Path, id: &str, keep: usize) -> Result<()> {
    restore_archive_with_mover(server_dir, backup_dir, id, keep, move_entry)
}

fn restore_archive_with_mover<F>(
    server_dir: &Path,
    backup_dir: &Path,
    id: &str,
    keep: usize,
    mut mover: F,
) -> Result<()>
where
    F: FnMut(&Path, &Path) -> Result<()>,
{
    let archive_path = resolve_backup_path(backup_dir, id)?;
    if !archive_path.is_file() {
        bail!("Backup '{id}' not found.");
    }

    ensure_backup_dir(backup_dir)?;

    // 1. Take a safety backup of current server_dir before replacing anything.
    // Do NOT prune yet so the target archive and safety backup both remain until restore finishes.
    let safety_id = if server_dir.is_dir() {
        let info = create_archive(server_dir, backup_dir)
            .context("Failed to create safety backup before restore")?;
        Some(info.id)
    } else {
        None
    };

    // 2. Extract target archive into a staging directory.
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let staging_dir = TempDirGuard::new(backup_dir.join(format!(
        ".restore-staging-{}-{}",
        std::process::id(),
        nanos
    )))?;

    {
        let file = File::open(&archive_path)
            .with_context(|| format!("Failed to open backup '{}'", archive_path.display()))?;
        let decoder = zstd::Decoder::new(file).with_context(|| {
            format!("Failed to decode zstd backup '{}'", archive_path.display())
        })?;
        let mut archive = tar::Archive::new(decoder);
        archive
            .unpack(&staging_dir.path)
            .with_context(|| format!("Failed to extract backup '{}'", archive_path.display()))?;
    }

    // 3. Swap contents of server_dir without renaming server_dir itself, leaving logs/ and cache/ in place.
    fs::create_dir_all(server_dir).with_context(|| {
        format!(
            "Failed to create server directory '{}'",
            server_dir.display()
        )
    })?;
    let mut old_dir = TempDirGuard::new(backup_dir.join(format!(
        ".restore-old-{}-{}",
        std::process::id(),
        nanos
    )))?;

    let server_entries = list_non_excluded_entries(server_dir)?;
    let mut moved_to_old: Vec<OsString> = Vec::with_capacity(server_entries.len());
    for name in server_entries {
        let src = server_dir.join(&name);
        let dst = old_dir.path.join(&name);
        if let Err(err) = mover(&src, &dst) {
            // Roll back any entries already moved to old_dir.
            let mut rollback_errs = Vec::new();
            for prev in moved_to_old.into_iter().rev() {
                if let Err(rb_err) = mover(&old_dir.path.join(&prev), &server_dir.join(&prev)) {
                    rollback_errs.push(format!("{}: {rb_err:#}", prev.to_string_lossy()));
                }
            }
            if !rollback_errs.is_empty() {
                old_dir.disarm();
                bail!(
                    "Restore failed moving existing server files aside ({err:#}); \
                     rollback also failed ({}). Previous files preserved at '{}' (safety backup: {}).",
                    rollback_errs.join("; "),
                    old_dir.path.display(),
                    safety_id.as_deref().unwrap_or("none")
                );
            }
            return Err(err).context("Failed to move existing server files aside during restore");
        }
        moved_to_old.push(name);
    }

    let staged_entries = list_non_excluded_entries(&staging_dir.path)?;
    let mut moved_from_staging: Vec<OsString> = Vec::with_capacity(staged_entries.len());
    for name in staged_entries {
        let src = staging_dir.path.join(&name);
        let dst = server_dir.join(&name);
        if let Err(err) = mover(&src, &dst) {
            // Roll back: remove partially moved staged entries from server_dir, then restore old entries.
            let mut rollback_errs = Vec::new();
            for staged in moved_from_staging.into_iter().rev() {
                if let Err(rm_err) = remove_path_any(&server_dir.join(&staged)) {
                    rollback_errs.push(format!("remove {}: {rm_err:#}", staged.to_string_lossy()));
                }
            }
            for prev in moved_to_old.into_iter().rev() {
                if let Err(rb_err) = mover(&old_dir.path.join(&prev), &server_dir.join(&prev)) {
                    rollback_errs.push(format!("restore {}: {rb_err:#}", prev.to_string_lossy()));
                }
            }
            if !rollback_errs.is_empty() {
                old_dir.disarm();
                bail!(
                    "Restore failed moving restored files into server directory ({err:#}); \
                     rollback also failed ({}). Previous files preserved at '{}' (safety backup: {}).",
                    rollback_errs.join("; "),
                    old_dir.path.display(),
                    safety_id.as_deref().unwrap_or("none")
                );
            }
            return Err(err).context("Failed to move restored files into server directory");
        }
        moved_from_staging.push(name);
    }

    // 4. Clean up staging/old dirs (via Drop) and prune retention now that restore finished.
    drop(old_dir);
    drop(staging_dir);
    prune_backups(backup_dir, keep)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    fn make_temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "portunus-backup-test-{name}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn default_backup_dir_uses_sibling_backups_directory() {
        assert_eq!(
            default_backup_dir(Path::new("/home/user/portunus/server")),
            PathBuf::from("/home/user/portunus/backups")
        );
        assert_eq!(
            default_backup_dir(Path::new("./server")),
            PathBuf::from("./backups")
        );
        assert_eq!(
            default_backup_dir(Path::new("server")),
            PathBuf::from("backups")
        );
    }

    #[test]
    fn validate_backup_id_rejects_traversal_and_invalid_names() {
        assert!(is_valid_backup_id("portunus-20261204-040000.tar.zst"));
        assert!(is_valid_backup_id("portunus-20261204-040000-1.tar.zst"));
        assert!(!is_valid_backup_id("../portunus-20261204-040000.tar.zst"));
        assert!(!is_valid_backup_id("sub/portunus-20261204-040000.tar.zst"));
        assert!(!is_valid_backup_id(".tmp-123.tar.zst"));
        assert!(!is_valid_backup_id("portunus-20261204-040000.tar.gz"));
        assert!(!is_valid_backup_id("portunus-abcd-040000.tar.zst"));
    }

    #[test]
    fn create_archive_excludes_logs_and_cache_and_sets_permissions() {
        let root = make_temp_dir("archive");
        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        fs::create_dir_all(server_dir.join("world")).unwrap();
        fs::create_dir_all(server_dir.join("logs")).unwrap();
        fs::create_dir_all(server_dir.join("cache")).unwrap();
        fs::write(server_dir.join("server.properties"), "motd=Hello\n").unwrap();
        fs::write(server_dir.join("world/level.dat"), b"world-bytes").unwrap();
        fs::write(server_dir.join("logs/latest.log"), "secret log").unwrap();
        fs::write(server_dir.join("cache/mojang.jar"), "cached jar").unwrap();

        let info = create_archive(&server_dir, &backup_dir).unwrap();
        assert!(is_valid_backup_id(&info.id));
        let archive_path = backup_dir.join(&info.id);
        assert!(archive_path.is_file());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir_mode = fs::metadata(&backup_dir).unwrap().permissions().mode() & 0o777;
            let file_mode = fs::metadata(&archive_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(dir_mode, 0o700);
            assert_eq!(file_mode, 0o600);
        }

        // Inspect tar entries.
        let file = File::open(&archive_path).unwrap();
        let decoder = zstd::Decoder::new(file).unwrap();
        let mut archive = tar::Archive::new(decoder);
        let mut paths = Vec::new();
        for entry in archive.entries().unwrap() {
            let mut entry = entry.unwrap();
            let path = entry.path().unwrap().to_string_lossy().into_owned();
            if path == "world/level.dat" {
                let mut buf = Vec::new();
                entry.read_to_end(&mut buf).unwrap();
                assert_eq!(buf, b"world-bytes");
            }
            paths.push(path);
        }
        assert!(paths.iter().any(|p| p == "server.properties"));
        assert!(paths.iter().any(|p| p == "world/level.dat"));
        assert!(!paths.iter().any(|p| p.starts_with("logs")));
        assert!(!paths.iter().any(|p| p.starts_with("cache")));

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn failed_archive_leaves_no_partial_file() {
        let root = make_temp_dir("failed");
        let missing_server = root.join("does-not-exist");
        let backup_dir = root.join("backups");

        assert!(create_archive(&missing_server, &backup_dir).is_err());
        assert!(list_backups(&backup_dir).unwrap().is_empty());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn prune_backups_keeps_newest_n_and_deletes_oldest() {
        let root = make_temp_dir("retention");
        let backup_dir = root.join("backups");
        fs::create_dir_all(&backup_dir).unwrap();

        let names = [
            "portunus-20261201-040000.tar.zst",
            "portunus-20261202-040000.tar.zst",
            "portunus-20261203-040000.tar.zst",
            "portunus-20261204-040000.tar.zst",
            "portunus-20261204-040000-1.tar.zst",
        ];
        for name in names {
            fs::write(backup_dir.join(name), b"dummy").unwrap();
        }
        // Also create a temp file to ensure it's ignored.
        fs::write(backup_dir.join(".tmp-123.tar.zst"), b"temp").unwrap();

        let listed = list_backups(&backup_dir).unwrap();
        assert_eq!(listed.len(), 5);
        assert_eq!(listed[0].id, "portunus-20261204-040000-1.tar.zst");
        assert_eq!(listed[4].id, "portunus-20261201-040000.tar.zst");

        let deleted = prune_backups(&backup_dir, 3).unwrap();
        assert_eq!(
            deleted,
            vec![
                "portunus-20261202-040000.tar.zst",
                "portunus-20261201-040000.tar.zst",
            ]
        );

        let remaining: Vec<String> = list_backups(&backup_dir)
            .unwrap()
            .into_iter()
            .map(|b| b.id)
            .collect();
        assert_eq!(
            remaining,
            vec![
                "portunus-20261204-040000-1.tar.zst",
                "portunus-20261204-040000.tar.zst",
                "portunus-20261203-040000.tar.zst",
            ]
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn restore_archive_roundtrip_creates_safety_backup_and_prunes_after() {
        let root = make_temp_dir("restore-roundtrip");
        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        fs::create_dir_all(server_dir.join("world")).unwrap();
        fs::write(server_dir.join("world/level.dat"), b"original-world").unwrap();
        fs::write(server_dir.join("server.properties"), "motd=Original\n").unwrap();

        // Create initial backup (keep = 1).
        let first = create_archive(&server_dir, &backup_dir).unwrap();

        // Mutate server_dir: add marker file and overwrite level.dat.
        fs::write(server_dir.join("marker.txt"), "should-be-removed").unwrap();
        fs::write(server_dir.join("world/level.dat"), b"modified-world").unwrap();

        // Restore with keep = 1: safety backup is created, target backup is NOT pruned
        // until restore finishes, then retention prunes the oldest (leaving safety backup).
        restore_archive(&server_dir, &backup_dir, &first.id, 1).unwrap();

        assert!(!server_dir.join("marker.txt").exists());
        assert_eq!(
            fs::read(server_dir.join("world/level.dat")).unwrap(),
            b"original-world"
        );
        assert_eq!(
            fs::read_to_string(server_dir.join("server.properties")).unwrap(),
            "motd=Original\n"
        );

        let backups_after = list_backups(&backup_dir).unwrap();
        assert_eq!(backups_after.len(), 1);
        assert_ne!(backups_after[0].id, first.id);

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn validate_and_resolve_backup_dir_rejects_overlap_and_handles_sibling() {
        let root = make_temp_dir("validate-dir");
        let server_dir = root.join("server");

        // Default sibling backup dir works.
        let (canon_srv, canon_bkp) = validate_and_resolve_backup_dir(&server_dir, None).unwrap();
        assert_eq!(canon_bkp, canon_srv.parent().unwrap().join("backups"));

        // backup_dir == server_dir rejected.
        assert!(validate_and_resolve_backup_dir(&server_dir, Some(&server_dir)).is_err());

        // backup_dir inside server_dir rejected.
        let nested_bkp = server_dir.join("backups");
        assert!(validate_and_resolve_backup_dir(&server_dir, Some(&nested_bkp)).is_err());

        // server_dir inside backup_dir rejected.
        let nested_srv = root.join("all/server");
        let parent_bkp = root.join("all");
        assert!(validate_and_resolve_backup_dir(&nested_srv, Some(&parent_bkp)).is_err());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn restore_archive_preserves_logs_and_cache() {
        let root = make_temp_dir("preserve-logs-cache");
        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        fs::create_dir_all(server_dir.join("world")).unwrap();
        fs::create_dir_all(server_dir.join("logs")).unwrap();
        fs::create_dir_all(server_dir.join("cache")).unwrap();
        fs::write(server_dir.join("world/level.dat"), b"v1").unwrap();
        fs::write(server_dir.join("logs/latest.log"), "keep-me-log").unwrap();
        fs::write(server_dir.join("cache/mojang.jar"), "keep-me-cache").unwrap();

        let first = create_archive(&server_dir, &backup_dir).unwrap();
        fs::write(server_dir.join("world/level.dat"), b"v2").unwrap();

        restore_archive(&server_dir, &backup_dir, &first.id, 7).unwrap();

        assert_eq!(fs::read(server_dir.join("world/level.dat")).unwrap(), b"v1");
        assert_eq!(
            fs::read_to_string(server_dir.join("logs/latest.log")).unwrap(),
            "keep-me-log"
        );
        assert_eq!(
            fs::read_to_string(server_dir.join("cache/mojang.jar")).unwrap(),
            "keep-me-cache"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn restore_archive_rolls_back_on_swap_failure_and_keeps_old_dir_on_rollback_failure() {
        let root = make_temp_dir("restore-rollback");
        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        fs::create_dir_all(server_dir.join("world")).unwrap();
        fs::write(server_dir.join("a.txt"), "orig-a").unwrap();
        fs::write(server_dir.join("b.txt"), "orig-b").unwrap();
        fs::write(server_dir.join("world/level.dat"), b"orig-world").unwrap();

        let first = create_archive(&server_dir, &backup_dir).unwrap();

        // Mutate live server_dir so we can distinguish live data from restored data.
        fs::write(server_dir.join("a.txt"), "live-a").unwrap();
        fs::write(server_dir.join("b.txt"), "live-b").unwrap();
        fs::write(server_dir.join("world/level.dat"), b"live-world").unwrap();

        // Case 1: Fail on 2nd move in Phase 1 (moving b.txt to old_dir).
        // Should roll back a.txt to server_dir and leave live data intact.
        let mut count = 0usize;
        let err = restore_archive_with_mover(&server_dir, &backup_dir, &first.id, 7, |src, dst| {
            count += 1;
            if count == 2 {
                bail!("injected phase 1 failure");
            }
            move_entry(src, dst)
        })
        .unwrap_err();
        assert!(err
            .to_string()
            .contains("Failed to move existing server files"));
        assert_eq!(
            fs::read_to_string(server_dir.join("a.txt")).unwrap(),
            "live-a"
        );
        assert_eq!(
            fs::read_to_string(server_dir.join("b.txt")).unwrap(),
            "live-b"
        );
        assert_eq!(
            fs::read(server_dir.join("world/level.dat")).unwrap(),
            b"live-world"
        );

        // Case 2: Fail on 2nd move in Phase 2 (moving staged b.txt into server_dir).
        // Phase 1 moved 3 entries (a.txt, b.txt, world). Phase 2 moves a.txt (4th), fails on b.txt (5th).
        // Rollback removes staged a.txt and restores live a.txt, b.txt, world.
        let mut count = 0usize;
        let err = restore_archive_with_mover(&server_dir, &backup_dir, &first.id, 7, |src, dst| {
            count += 1;
            if count == 5 {
                bail!("injected phase 2 failure");
            }
            move_entry(src, dst)
        })
        .unwrap_err();
        assert!(err.to_string().contains("Failed to move restored files"));
        assert_eq!(
            fs::read_to_string(server_dir.join("a.txt")).unwrap(),
            "live-a"
        );
        assert_eq!(
            fs::read_to_string(server_dir.join("b.txt")).unwrap(),
            "live-b"
        );
        assert_eq!(
            fs::read(server_dir.join("world/level.dat")).unwrap(),
            b"live-world"
        );

        // Case 3: Fail in Phase 2 AND fail during rollback -> old_dir must be preserved
        // and error must include old_dir path and safety backup id.
        let mut count = 0usize;
        let err = restore_archive_with_mover(&server_dir, &backup_dir, &first.id, 7, |src, dst| {
            count += 1;
            if count >= 5 {
                bail!("injected phase 2 and rollback failure");
            }
            move_entry(src, dst)
        })
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains(".restore-old-"),
            "missing old_dir path in: {msg}"
        );
        assert!(
            msg.contains("safety backup: portunus-"),
            "missing safety backup in: {msg}"
        );
        let old_dirs: Vec<_> = fs::read_dir(&backup_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with(".restore-old-"))
            .collect();
        assert_eq!(old_dirs.len(), 1);
        assert_eq!(
            fs::read_to_string(old_dirs[0].path().join("a.txt")).unwrap(),
            "live-a"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn create_archive_cancellable_aborts_and_leaves_no_partial_file() {
        let root = make_temp_dir("cancel");
        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(server_dir.join("world.dat"), b"data").unwrap();

        let cancel = AtomicBool::new(true);
        let err = create_archive_cancellable(&server_dir, &backup_dir, Some(&cancel)).unwrap_err();
        assert!(err.to_string().contains("cancelled"));
        assert!(list_backups(&backup_dir).unwrap().is_empty());

        let _ = fs::remove_dir_all(&root);
    }
}
