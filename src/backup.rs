use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Local, NaiveDateTime, NaiveTime, TimeZone};
use rustix::fs::{FileType, Mode};
use serde::{Deserialize, Serialize};

use crate::safe_fs::{
    fstat_file, is_not_found_error, open_parent_and_name, set_file_mode, set_file_mtime,
    stat_file_type, stat_mtime, validate_single_name, DirFd, DirTempFileGuard, SafeOpen,
};

pub const DEFAULT_BACKUP_KEEP: usize = 7;
pub const DEFAULT_BACKUP_AT: &str = "04:00";
const BACKUP_PREFIX: &str = "portunus-";
const BACKUP_SUFFIX: &str = ".tar.zst";
const EXCLUDED_TOP_LEVEL_DIRS: &[&str] = &["logs", "cache"];
const MAX_SKIP_WARNINGS: usize = 10;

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

fn warn_skipped(rel: &Path, skipped_count: &mut usize, phase: &str) {
    *skipped_count += 1;
    if *skipped_count <= MAX_SKIP_WARNINGS {
        eprintln!(
            "Warning: skipping non-regular entry '{}' during {phase}.",
            rel.display()
        );
    }
}

fn append_dir_filtered_fd<W: Write>(
    builder: &mut tar::Builder<W>,
    dir_fd: &DirFd,
    rel_prefix: &Path,
    is_root: bool,
    cancel: Option<&AtomicBool>,
    skipped_count: &mut usize,
) -> Result<()> {
    if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
        bail!("Backup cancelled.");
    }

    let names = dir_fd.list_names()?;
    for name in names {
        if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
            bail!("Backup cancelled.");
        }
        if is_root && is_excluded_top_level(&name) {
            continue;
        }
        let rel = if rel_prefix.as_os_str().is_empty() {
            PathBuf::from(&name)
        } else {
            rel_prefix.join(&name)
        };
        let Some(stat) = dir_fd.stat_child(&name)? else {
            continue;
        };

        match stat_file_type(&stat) {
            FileType::Directory => {
                let child_fd = match dir_fd.try_open_subdir(&name)? {
                    SafeOpen::Opened(fd) => fd,
                    SafeOpen::Missing => continue,
                    SafeOpen::NonRegular => {
                        warn_skipped(&rel, skipped_count, "backup");
                        continue;
                    }
                };
                let child_stat = child_fd.stat()?;
                let mut header = tar::Header::new_gnu();
                header.set_entry_type(tar::EntryType::Directory);
                header.set_size(0);
                header.set_mode(child_stat.st_mode & 0o7777);
                header.set_uid(u64::from(child_stat.st_uid));
                header.set_gid(u64::from(child_stat.st_gid));
                if let Ok(mtime) = u64::try_from(child_stat.st_mtime) {
                    header.set_mtime(mtime);
                }
                builder
                    .append_data(&mut header, &rel, std::io::empty())
                    .with_context(|| {
                        format!("Failed to add directory '{}' to archive", rel.display())
                    })?;
                append_dir_filtered_fd(builder, &child_fd, &rel, false, cancel, skipped_count)?;
            }
            FileType::RegularFile => {
                let mut file = match dir_fd.try_open_regular_read(&name)? {
                    SafeOpen::Opened(f) => f,
                    SafeOpen::Missing => continue,
                    SafeOpen::NonRegular => {
                        warn_skipped(&rel, skipped_count, "backup");
                        continue;
                    }
                };
                builder.append_file(&rel, &mut file).with_context(|| {
                    format!("Failed to add file '{}' to archive", rel.display())
                })?;
            }
            _ => {
                warn_skipped(&rel, skipped_count, "backup");
            }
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
    let server_fd = DirFd::open(server_dir).with_context(|| {
        format!(
            "Server directory '{}' does not exist or is not a directory.",
            server_dir.display()
        )
    })?;

    if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
        bail!("Backup cancelled.");
    }

    ensure_backup_dir(backup_dir)?;
    let backup_fd = DirFd::open(backup_dir)?;

    let now = Local::now();
    let filename = generate_backup_filename(backup_dir, now);
    let private_mode = Mode::RUSR | Mode::WUSR;
    let (temp_name, file) = backup_fd
        .create_unique_temp(".tmp-", BACKUP_SUFFIX, private_mode)
        .with_context(|| {
            format!(
                "Failed to create temporary backup file in '{}'",
                backup_dir.display()
            )
        })?;
    set_file_mode(&file, private_mode).with_context(|| {
        format!(
            "Failed to set permissions 0600 on backup file '{}'",
            backup_dir.join(&temp_name).display()
        )
    })?;

    let temp_guard = DirTempFileGuard::new(&backup_fd, temp_name.clone());

    let encoder = zstd::Encoder::new(file, 3).context("Failed to initialize zstd encoder")?;
    let mut builder = tar::Builder::new(encoder);
    builder.follow_symlinks(false);
    let mut skipped_count = 0usize;
    append_dir_filtered_fd(
        &mut builder,
        &server_fd,
        Path::new(""),
        true,
        cancel,
        &mut skipped_count,
    )?;
    if skipped_count > MAX_SKIP_WARNINGS {
        eprintln!("Warning: skipped {skipped_count} non-regular entries total during backup.");
    }

    let encoder = builder
        .into_inner()
        .context("Failed to finalize tar archive")?;
    let mut file = encoder
        .finish()
        .context("Failed to finalize zstd compression")?;
    file.flush().context("Failed to flush backup file")?;
    file.sync_all().context("Failed to sync backup file")?;
    let size_bytes = file.metadata().context("Failed to stat backup file")?.len();
    drop(file);

    backup_fd
        .rename_child(&temp_name, OsStr::new(&filename))
        .with_context(|| {
            format!(
                "Failed to rename temporary backup '{}' to '{}'",
                backup_dir.join(&temp_name).display(),
                backup_dir.join(&filename).display()
            )
        })?;
    temp_guard.persist();

    let created_dt = parse_backup_timestamp(&filename).unwrap_or(now);

    Ok(BackupInfo {
        id: filename,
        created_at: created_dt.to_rfc3339(),
        created_at_unix: created_dt.timestamp(),
        size_bytes,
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

fn dir_has_mtime_at_or_after_fd(
    dir_fd: &DirFd,
    threshold: SystemTime,
    is_root: bool,
) -> Result<bool> {
    if let Ok(stat) = dir_fd.stat() {
        if stat_mtime(&stat).is_some_and(|mtime| mtime >= threshold) {
            return Ok(true);
        }
    }

    for name in dir_fd.list_names()? {
        if is_root && is_excluded_top_level(&name) {
            continue;
        }
        let Some(stat) = dir_fd.stat_child(&name)? else {
            continue;
        };
        match stat_file_type(&stat) {
            FileType::RegularFile => {
                if stat_mtime(&stat).is_some_and(|mtime| mtime >= threshold) {
                    return Ok(true);
                }
            }
            FileType::Directory => {
                if stat_mtime(&stat).is_some_and(|mtime| mtime >= threshold) {
                    return Ok(true);
                }
                let child_fd = match dir_fd.try_open_subdir(&name)? {
                    SafeOpen::Opened(fd) => fd,
                    SafeOpen::Missing | SafeOpen::NonRegular => continue,
                };
                if dir_has_mtime_at_or_after_fd(&child_fd, threshold, false)? {
                    return Ok(true);
                }
            }
            _ => {
                // Skip symlinks, FIFOs, devices, and sockets.
            }
        }
    }
    Ok(false)
}

pub fn has_changes_since_last_backup(server_dir: &Path, backup_dir: &Path) -> Result<bool> {
    let root_fd = match DirFd::open(server_dir) {
        Ok(fd) => fd,
        Err(err) if is_not_found_error(&err) => return Ok(false),
        Err(err) => return Err(err),
    };
    let backups = list_backups(backup_dir)?;
    let Some(newest) = backups.first() else {
        return Ok(true);
    };
    // Compare against the newest backup's start timestamp (1-second filename granularity)
    // rather than the archive file's finish mtime, so edits made during archiving are detected.
    let start_secs = u64::try_from(newest.created_at_unix).unwrap_or(0);
    let threshold = UNIX_EPOCH + Duration::from_secs(start_secs.saturating_add(1));
    dir_has_mtime_at_or_after_fd(&root_fd, threshold, true)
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

fn copy_entry_fd(
    src_dir: &DirFd,
    src_name: &OsStr,
    dst_dir: &DirFd,
    dst_name: &OsStr,
) -> Result<()> {
    let Some(st) = src_dir.stat_child(src_name)? else {
        bail!(
            "Source entry '{}' disappeared during copy",
            src_name.to_string_lossy()
        );
    };
    match stat_file_type(&st) {
        FileType::Directory => {
            let src_sub = src_dir.open_subdir(src_name)?;
            let src_stat = src_sub.stat()?;
            let dst_sub = dst_dir.ensure_subdir(dst_name, Mode::RWXU)?;
            for child in src_sub.list_names()? {
                copy_entry_fd(&src_sub, &child, &dst_sub, &child)?;
            }
            dst_sub.set_mode(Mode::from_raw_mode(src_stat.st_mode & 0o777))?;
            let _ = dst_sub.set_mtime(src_stat.st_mtime, src_stat.st_mtime_nsec);
        }
        FileType::RegularFile => {
            let Some(mut src_file) = src_dir.open_regular_read(src_name)? else {
                bail!(
                    "Source file '{}' disappeared during copy",
                    src_name.to_string_lossy()
                );
            };
            let src_stat = fstat_file(&src_file)?;
            let mut dst_file = dst_dir.create_exclusive(dst_name, Mode::RUSR | Mode::WUSR)?;
            std::io::copy(&mut src_file, &mut dst_file).with_context(|| {
                format!(
                    "Failed to copy '{}' to '{}'",
                    src_name.to_string_lossy(),
                    dst_name.to_string_lossy()
                )
            })?;
            dst_file.flush()?;
            set_file_mode(&dst_file, Mode::from_raw_mode(src_stat.st_mode & 0o777))?;
            let _ = set_file_mtime(&dst_file, src_stat.st_mtime, src_stat.st_mtime_nsec);
        }
        _ => {
            eprintln!(
                "Warning: skipping non-regular entry '{}' during copy.",
                src_name.to_string_lossy()
            );
        }
    }
    Ok(())
}

#[cfg(test)]
fn copy_recursive(src: &Path, dst: &Path) -> Result<()> {
    let (src_dir, src_name) = open_parent_and_name(src)?;
    let (dst_dir, dst_name) = open_parent_and_name(dst)?;
    copy_entry_fd(&src_dir, &src_name, &dst_dir, &dst_name)
}

fn move_entry(src: &Path, dst: &Path) -> Result<()> {
    let (src_dir, src_name) = open_parent_and_name(src)?;
    let (dst_dir, dst_name) = open_parent_and_name(dst)?;
    match src_dir.rename_to(&src_name, &dst_dir, &dst_name) {
        Ok(()) => Ok(()),
        Err(err) if err.raw_os_error() == Some(rustix::io::Errno::XDEV.raw_os_error()) => {
            copy_entry_fd(&src_dir, &src_name, &dst_dir, &dst_name)?;
            src_dir.remove_child_recursive(&src_name)?;
            Ok(())
        }
        Err(err) => Err(err)
            .with_context(|| format!("Failed to move '{}' to '{}'", src.display(), dst.display())),
    }
}

fn remove_path_any(path: &Path) -> Result<()> {
    let (dir_fd, name) = open_parent_and_name(path)?;
    dir_fd.remove_child_recursive(&name)
}

fn is_excluded_top_level(name: &OsStr) -> bool {
    let s = name.to_string_lossy();
    EXCLUDED_TOP_LEVEL_DIRS.iter().any(|ex| *ex == s)
}

fn list_non_excluded_entries(dir: &Path) -> Result<Vec<OsString>> {
    let dir_fd = DirFd::open(dir)?;
    let names = dir_fd
        .list_names()?
        .into_iter()
        .filter(|name| !is_excluded_top_level(name))
        .collect();
    Ok(names)
}

struct UnpackStats {
    skipped_entries: usize,
}

fn unpack_archive_safely(backup_dir: &Path, id: &str, staging_dir: &Path) -> Result<UnpackStats> {
    let backup_fd = DirFd::open(backup_dir)?;
    let archive_file = backup_fd
        .open_regular_read(OsStr::new(id))?
        .with_context(|| format!("Backup '{id}' not found."))?;
    let decoder = zstd::Decoder::new(archive_file)
        .with_context(|| format!("Failed to decode zstd backup '{id}'"))?;
    let mut archive = tar::Archive::new(decoder);

    let dir_mode = Mode::from_raw_mode(0o755);
    let initial_file_mode = Mode::RUSR | Mode::WUSR;
    let mut skipped_entries = 0usize;
    let mut dir_metadata: Vec<(Vec<OsString>, Option<u32>, Option<u64>)> = Vec::new();

    for entry_res in archive
        .entries()
        .with_context(|| format!("Failed to read entries from backup '{id}'"))?
    {
        let mut entry =
            entry_res.with_context(|| format!("Failed to read entry from backup '{id}'"))?;
        let entry_type = entry.header().entry_type();
        let entry_path = entry
            .path()
            .with_context(|| format!("Invalid path in backup '{id}'"))?
            .into_owned();

        let mut parts = Vec::new();
        for component in entry_path.components() {
            match component {
                Component::CurDir => {}
                Component::Normal(seg) => {
                    validate_single_name(seg)?;
                    parts.push(seg.to_os_string());
                }
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    bail!(
                        "Refusing archive entry '{}' with unsafe path component during restore.",
                        entry_path.display()
                    );
                }
            }
        }
        if parts.is_empty() {
            continue;
        }

        match entry_type {
            tar::EntryType::Directory => {
                let mut cur = DirFd::open(staging_dir)?;
                for seg in &parts {
                    cur = cur.ensure_subdir(seg, dir_mode)?;
                }
                dir_metadata.push((
                    parts,
                    entry.header().mode().ok(),
                    entry.header().mtime().ok(),
                ));
            }
            tar::EntryType::Regular | tar::EntryType::Continuous => {
                let mut cur = DirFd::open(staging_dir)?;
                for seg in &parts[..parts.len() - 1] {
                    cur = cur.ensure_subdir(seg, dir_mode)?;
                }
                let leaf = &parts[parts.len() - 1];
                if let Some(st) = cur.stat_child(leaf)? {
                    if stat_file_type(&st) == FileType::RegularFile {
                        cur.unlink_child(leaf)?;
                    } else {
                        bail!(
                            "Refusing to overwrite non-regular staged entry '{}'",
                            entry_path.display()
                        );
                    }
                }
                let mut out_file = cur.create_exclusive(leaf, initial_file_mode)?;
                std::io::copy(&mut entry, &mut out_file).with_context(|| {
                    format!(
                        "Failed to extract '{}' during restore",
                        entry_path.display()
                    )
                })?;
                out_file.flush()?;
                if let Ok(raw_mode) = entry.header().mode() {
                    let safe_bits = (raw_mode & 0o777) | 0o600;
                    let _ = set_file_mode(&out_file, Mode::from_raw_mode(safe_bits));
                } else {
                    let _ = set_file_mode(&out_file, Mode::from_raw_mode(0o644));
                }
                if let Ok(mtime) = entry.header().mtime() {
                    if let Ok(secs) = i64::try_from(mtime) {
                        let _ = set_file_mtime(&out_file, secs, 0);
                    }
                }
            }
            tar::EntryType::XGlobalHeader
            | tar::EntryType::XHeader
            | tar::EntryType::GNULongName
            | tar::EntryType::GNULongLink => {}
            _ => {
                warn_skipped(&entry_path, &mut skipped_entries, "restore");
            }
        }
    }

    if skipped_entries > MAX_SKIP_WARNINGS {
        eprintln!("Warning: skipped {skipped_entries} non-regular entries total during restore.");
    }

    // Apply directory modes and mtimes deepest-first after all children are written.
    dir_metadata.sort_by_key(|a| std::cmp::Reverse(a.0.len()));
    for (parts, mode_opt, mtime_opt) in dir_metadata {
        let mut cur = DirFd::open(staging_dir)?;
        for seg in &parts {
            cur = cur.open_subdir(seg)?;
        }
        if let Some(raw_mode) = mode_opt {
            let safe_bits = (raw_mode & 0o777) | 0o700;
            let _ = cur.set_mode(Mode::from_raw_mode(safe_bits));
        }
        if let Some(mtime) = mtime_opt {
            if let Ok(secs) = i64::try_from(mtime) {
                let _ = cur.set_mtime(secs, 0);
            }
        }
    }

    Ok(UnpackStats { skipped_entries })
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

    let unpack_stats = unpack_archive_safely(backup_dir, id, &staging_dir.path)
        .with_context(|| format!("Failed to extract backup '{}'", archive_path.display()))?;
    let staged_entries = list_non_excluded_entries(&staging_dir.path)?;
    if staged_entries.is_empty() && unpack_stats.skipped_entries > 0 {
        bail!(
            "Backup '{id}' contains no restorable regular files ({} non-regular {} skipped); \
             aborting restore to preserve the current server directory.",
            unpack_stats.skipped_entries,
            if unpack_stats.skipped_entries == 1 {
                "entry"
            } else {
                "entries"
            }
        );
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
    use std::fs::File;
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

    #[test]
    fn backup_skips_symlink_and_fifo_entries() {
        let root = make_temp_dir("skip-special");
        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        let outside_dir = root.join("outside");
        fs::create_dir_all(server_dir.join("world")).unwrap();
        fs::create_dir_all(&outside_dir).unwrap();
        fs::write(server_dir.join("world/level.dat"), b"world-ok").unwrap();
        fs::write(outside_dir.join("secret.txt"), b"outside-secret").unwrap();
        let outside_file = root.join("outside_file.txt");
        fs::write(&outside_file, b"outside-file-secret").unwrap();

        std::os::unix::fs::symlink(&outside_file, server_dir.join("world/file_link")).unwrap();
        std::os::unix::fs::symlink(&outside_dir, server_dir.join("world/dir_link")).unwrap();

        let world_fd = DirFd::open(&server_dir.join("world")).unwrap();
        rustix::fs::mkfifoat(
            world_fd.as_borrowed_fd(),
            "pipe.fifo",
            Mode::RUSR | Mode::WUSR,
        )
        .unwrap();
        drop(world_fd);

        let (tx, rx) = std::sync::mpsc::channel();
        let srv_clone = server_dir.clone();
        let bkp_clone = backup_dir.clone();
        std::thread::spawn(move || {
            let _ = tx.send(create_archive(&srv_clone, &bkp_clone));
        });

        let info = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("create_archive hung on FIFO")
            .unwrap();
        let archive_path = backup_dir.join(&info.id);
        let file = File::open(&archive_path).unwrap();
        let decoder = zstd::Decoder::new(file).unwrap();
        let mut archive = tar::Archive::new(decoder);
        let mut archived_paths = Vec::new();
        for entry in archive.entries().unwrap() {
            let entry = entry.unwrap();
            archived_paths.push(entry.path().unwrap().to_string_lossy().into_owned());
        }

        assert!(archived_paths.iter().any(|p| p == "world/level.dat"));
        assert!(!archived_paths.iter().any(|p| p.contains("file_link")));
        assert!(!archived_paths.iter().any(|p| p.contains("dir_link")));
        assert!(!archived_paths.iter().any(|p| p.contains("secret.txt")));
        assert!(!archived_paths.iter().any(|p| p.contains("pipe.fifo")));

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn dir_fd_walks_ignore_swapped_subdirectory_symlink() {
        let root = make_temp_dir("swapped-walk");
        let server_dir = root.join("server");
        let outside_dir = root.join("outside");
        fs::create_dir_all(server_dir.join("world")).unwrap();
        fs::create_dir_all(&outside_dir).unwrap();
        fs::write(outside_dir.join("secret.txt"), b"outside-secret").unwrap();

        let root_fd = DirFd::open(&server_dir).unwrap();

        // Replace subdirectory after opening root_fd.
        fs::remove_dir(server_dir.join("world")).unwrap();
        std::os::unix::fs::symlink(&outside_dir, server_dir.join("world")).unwrap();

        let mut tar_bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_bytes);
            let mut skipped = 0usize;
            append_dir_filtered_fd(
                &mut builder,
                &root_fd,
                Path::new(""),
                true,
                None,
                &mut skipped,
            )
            .unwrap();
            builder.finish().unwrap();
        }
        let mut archive = tar::Archive::new(tar_bytes.as_slice());
        let archived_paths: Vec<String> = archive
            .entries()
            .unwrap()
            .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
            .collect();
        assert!(
            !archived_paths.iter().any(|p| p.contains("secret.txt")),
            "swapped symlink target was archived: {archived_paths:?}"
        );

        let threshold = SystemTime::now() - Duration::from_secs(60);
        // Set server_dir mtime to the past so only child entries could trigger >= threshold.
        let past_ts = rustix::fs::Timestamps {
            last_access: rustix::fs::Timespec {
                tv_sec: 1_000_000,
                tv_nsec: 0,
            },
            last_modification: rustix::fs::Timespec {
                tv_sec: 1_000_000,
                tv_nsec: 0,
            },
        };
        rustix::fs::futimens(root_fd.as_borrowed_fd(), &past_ts).unwrap();
        assert!(!dir_has_mtime_at_or_after_fd(&root_fd, threshold, true).unwrap());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn restore_skips_escaping_symlinks_and_special_entries() {
        let root = make_temp_dir("restore-safe");
        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        let outside_dir = root.join("outside");
        let outside_file = root.join("outside.txt");
        fs::create_dir_all(server_dir.join("world")).unwrap();
        fs::create_dir_all(&backup_dir).unwrap();
        fs::create_dir_all(&outside_dir).unwrap();
        fs::write(&outside_file, b"keep-outside-intact").unwrap();
        fs::write(server_dir.join("world/old.dat"), b"old").unwrap();

        // Place a FIFO in the live server dir before restore to ensure Phase 1 doesn't hang.
        let world_fd = DirFd::open(&server_dir.join("world")).unwrap();
        rustix::fs::mkfifoat(
            world_fd.as_borrowed_fd(),
            "live.fifo",
            Mode::RUSR | Mode::WUSR,
        )
        .unwrap();
        drop(world_fd);

        let id = "portunus-20261204-040000.tar.zst";
        let archive_path = backup_dir.join(id);
        {
            let file = File::create(&archive_path).unwrap();
            let encoder = zstd::Encoder::new(file, 3).unwrap();
            let mut builder = tar::Builder::new(encoder);

            let mut dir_hdr = tar::Header::new_gnu();
            dir_hdr.set_entry_type(tar::EntryType::Directory);
            dir_hdr.set_mode(0o755);
            dir_hdr.set_size(0);
            builder
                .append_data(&mut dir_hdr, "world", std::io::empty())
                .unwrap();

            let mut reg_hdr = tar::Header::new_gnu();
            reg_hdr.set_entry_type(tar::EntryType::Regular);
            reg_hdr.set_mode(0o644);
            let data = b"restored-world";
            reg_hdr.set_size(data.len() as u64);
            builder
                .append_data(&mut reg_hdr, "world/level.dat", &data[..])
                .unwrap();

            let mut sym_file_hdr = tar::Header::new_gnu();
            sym_file_hdr.set_entry_type(tar::EntryType::Symlink);
            sym_file_hdr.set_mode(0o777);
            sym_file_hdr.set_size(0);
            builder
                .append_link(&mut sym_file_hdr, "escape_file", &outside_file)
                .unwrap();

            let mut sym_dir_hdr = tar::Header::new_gnu();
            sym_dir_hdr.set_entry_type(tar::EntryType::Symlink);
            sym_dir_hdr.set_mode(0o777);
            sym_dir_hdr.set_size(0);
            builder
                .append_link(&mut sym_dir_hdr, "escape_dir", &outside_dir)
                .unwrap();

            let mut fifo_hdr = tar::Header::new_gnu();
            fifo_hdr.set_entry_type(tar::EntryType::Fifo);
            fifo_hdr.set_mode(0o600);
            fifo_hdr.set_size(0);
            builder
                .append_data(&mut fifo_hdr, "world/archive.fifo", std::io::empty())
                .unwrap();

            let encoder = builder.into_inner().unwrap();
            encoder.finish().unwrap();
        }

        let (tx, rx) = std::sync::mpsc::channel();
        let srv_clone = server_dir.clone();
        let bkp_clone = backup_dir.clone();
        std::thread::spawn(move || {
            let _ = tx.send(restore_archive(&srv_clone, &bkp_clone, id, 7));
        });

        rx.recv_timeout(Duration::from_secs(5))
            .expect("restore_archive hung")
            .unwrap();

        assert_eq!(
            fs::read(server_dir.join("world/level.dat")).unwrap(),
            b"restored-world"
        );
        assert_eq!(fs::read(&outside_file).unwrap(), b"keep-outside-intact");
        assert!(fs::symlink_metadata(server_dir.join("escape_file")).is_err());
        assert!(fs::symlink_metadata(server_dir.join("escape_dir")).is_err());
        assert!(fs::symlink_metadata(server_dir.join("world/archive.fifo")).is_err());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn copy_recursive_skips_symlinks_and_fifos_without_hanging() {
        let root = make_temp_dir("copy-safe");
        let src = root.join("src");
        let dst = root.join("dst");
        let outside = root.join("outside.txt");
        fs::create_dir_all(&src).unwrap();
        fs::write(&outside, b"outside").unwrap();
        fs::write(src.join("ok.txt"), b"regular-data").unwrap();
        std::os::unix::fs::symlink(&outside, src.join("link.txt")).unwrap();

        let src_fd = DirFd::open(&src).unwrap();
        rustix::fs::mkfifoat(
            src_fd.as_borrowed_fd(),
            "pipe.fifo",
            Mode::RUSR | Mode::WUSR,
        )
        .unwrap();
        drop(src_fd);

        let (tx, rx) = std::sync::mpsc::channel();
        let src_clone = src.clone();
        let dst_clone = dst.clone();
        std::thread::spawn(move || {
            let _ = tx.send(copy_recursive(&src_clone, &dst_clone));
        });

        rx.recv_timeout(Duration::from_secs(2))
            .expect("copy_recursive hung on FIFO")
            .unwrap();

        assert_eq!(fs::read(dst.join("ok.txt")).unwrap(), b"regular-data");
        assert!(fs::symlink_metadata(dst.join("link.txt")).is_err());
        assert!(fs::symlink_metadata(dst.join("pipe.fifo")).is_err());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn backup_and_change_check_fail_on_unreadable_entries() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        struct ModeRestoreGuard {
            paths: Vec<(PathBuf, u32)>,
        }
        impl Drop for ModeRestoreGuard {
            fn drop(&mut self) {
                for (path, mode) in self.paths.iter().rev() {
                    let _ = fs::set_permissions(path, fs::Permissions::from_mode(*mode));
                }
            }
        }

        let root = make_temp_dir("unreadable");
        if fs::metadata(&root).unwrap().uid() == 0 {
            let _ = fs::remove_dir_all(&root);
            return;
        }

        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        let locked_dir = server_dir.join("locked_dir");
        fs::create_dir_all(&locked_dir).unwrap();
        fs::write(server_dir.join("ok.txt"), b"ok").unwrap();

        let mut guard = ModeRestoreGuard { paths: Vec::new() };
        guard.paths.push((locked_dir.clone(), 0o700));
        fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o000)).unwrap();

        assert!(
            create_archive(&server_dir, &backup_dir).is_err(),
            "backup must fail when a subdirectory is unreadable"
        );

        let root_fd = DirFd::open(&server_dir).unwrap();
        let future_threshold = SystemTime::now() + Duration::from_secs(3600);
        assert!(
            dir_has_mtime_at_or_after_fd(&root_fd, future_threshold, true).is_err(),
            "change check must fail when a subdirectory is unreadable"
        );
        drop(root_fd);

        fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o700)).unwrap();
        let unreadable_file = server_dir.join("unreadable.dat");
        fs::write(&unreadable_file, b"secret").unwrap();
        guard.paths.push((unreadable_file.clone(), 0o600));
        fs::set_permissions(&unreadable_file, fs::Permissions::from_mode(0o000)).unwrap();

        assert!(
            create_archive(&server_dir, &backup_dir).is_err(),
            "backup must fail when a regular file is unreadable"
        );

        drop(guard);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn restore_cross_filesystem_preserves_file_and_dir_modes() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let root = make_temp_dir("copy-modes");
        let src = root.join("src");
        let dst = root.join("dst");
        fs::create_dir_all(src.join("private_dir")).unwrap();
        fs::write(src.join("start.sh"), b"#!/bin/sh\necho hi\n").unwrap();
        fs::write(src.join("secret.conf"), b"password=secret\n").unwrap();
        fs::write(src.join("private_dir/inner.txt"), b"inner").unwrap();

        fs::set_permissions(src.join("start.sh"), fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(src.join("secret.conf"), fs::Permissions::from_mode(0o600)).unwrap();
        fs::set_permissions(src.join("private_dir"), fs::Permissions::from_mode(0o700)).unwrap();

        copy_recursive(&src, &dst).unwrap();
        assert_eq!(
            fs::metadata(dst.join("start.sh")).unwrap().mode() & 0o777,
            0o755
        );
        assert_eq!(
            fs::metadata(dst.join("secret.conf")).unwrap().mode() & 0o777,
            0o600
        );
        assert_eq!(
            fs::metadata(dst.join("private_dir")).unwrap().mode() & 0o777,
            0o700
        );
        let _ = fs::remove_dir_all(&root);

        // If /dev/shm is on a different filesystem from temp_dir, run a full EXDEV restore round-trip.
        let shm = Path::new("/dev/shm");
        let tmp_base = std::env::temp_dir();
        if let (Ok(shm_meta), Ok(tmp_meta)) = (fs::metadata(shm), fs::metadata(&tmp_base)) {
            if shm_meta.dev() != tmp_meta.dev() {
                struct CleanupGuard(PathBuf);
                impl Drop for CleanupGuard {
                    fn drop(&mut self) {
                        let _ = fs::remove_dir_all(&self.0);
                    }
                }

                let nanos = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos();
                let shm_root = shm.join(format!(
                    "portunus-exdev-test-{}-{nanos}",
                    std::process::id()
                ));
                let _shm_guard = CleanupGuard(shm_root.clone());
                let server_dir = shm_root.join("server");
                let backup_root = make_temp_dir("exdev-backups");
                let _bkp_guard = CleanupGuard(backup_root.clone());

                fs::create_dir_all(server_dir.join("private_dir")).unwrap();
                fs::write(server_dir.join("start.sh"), b"#!/bin/sh\necho hi\n").unwrap();
                fs::write(server_dir.join("secret.conf"), b"password=secret\n").unwrap();
                fs::write(server_dir.join("private_dir/inner.txt"), b"inner").unwrap();

                fs::set_permissions(
                    server_dir.join("start.sh"),
                    fs::Permissions::from_mode(0o755),
                )
                .unwrap();
                fs::set_permissions(
                    server_dir.join("secret.conf"),
                    fs::Permissions::from_mode(0o600),
                )
                .unwrap();
                fs::set_permissions(
                    server_dir.join("private_dir"),
                    fs::Permissions::from_mode(0o700),
                )
                .unwrap();

                let info = create_archive(&server_dir, &backup_root).unwrap();
                fs::write(server_dir.join("start.sh"), b"modified").unwrap();
                restore_archive(&server_dir, &backup_root, &info.id, 7).unwrap();

                assert_eq!(
                    fs::metadata(server_dir.join("start.sh")).unwrap().mode() & 0o777,
                    0o755
                );
                assert_eq!(
                    fs::metadata(server_dir.join("secret.conf")).unwrap().mode() & 0o777,
                    0o600
                );
                assert_eq!(
                    fs::metadata(server_dir.join("private_dir")).unwrap().mode() & 0o777,
                    0o700
                );
            }
        }
    }

    #[test]
    fn restore_preserves_file_and_directory_mtimes() {
        use std::os::unix::fs::MetadataExt;

        let root = make_temp_dir("restore-mtime");
        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        let restored_dir = root.join("restored");
        fs::create_dir_all(server_dir.join("world")).unwrap();
        fs::write(server_dir.join("world/level.dat"), b"world-2020").unwrap();

        let target_secs: i64 = 1_577_836_800; // 2020-01-01T00:00:00Z
        let world_fd = DirFd::open(&server_dir.join("world")).unwrap();
        let file = world_fd
            .open_regular_read(OsStr::new("level.dat"))
            .unwrap()
            .unwrap();
        set_file_mtime(&file, target_secs, 0).unwrap();
        drop(file);
        world_fd.set_mtime(target_secs, 0).unwrap();
        drop(world_fd);

        let info = create_archive(&server_dir, &backup_dir).unwrap();
        restore_archive(&restored_dir, &backup_dir, &info.id, 7).unwrap();

        assert_eq!(
            fs::metadata(restored_dir.join("world/level.dat"))
                .unwrap()
                .mtime(),
            target_secs
        );
        assert_eq!(
            fs::metadata(restored_dir.join("world")).unwrap().mtime(),
            target_secs
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn restore_refuses_all_symlink_archive_without_wiping_server_dir() {
        let root = make_temp_dir("restore-empty-skipped");
        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        let outside = root.join("outside.txt");
        fs::create_dir_all(server_dir.join("world")).unwrap();
        fs::create_dir_all(&backup_dir).unwrap();
        fs::write(&outside, b"outside").unwrap();
        fs::write(server_dir.join("world/level.dat"), b"live-world").unwrap();

        let id = "portunus-20261204-040000.tar.zst";
        let archive_path = backup_dir.join(id);
        {
            let file = File::create(&archive_path).unwrap();
            let encoder = zstd::Encoder::new(file, 3).unwrap();
            let mut builder = tar::Builder::new(encoder);

            let mut sym_hdr = tar::Header::new_gnu();
            sym_hdr.set_entry_type(tar::EntryType::Symlink);
            sym_hdr.set_mode(0o777);
            sym_hdr.set_size(0);
            builder
                .append_link(&mut sym_hdr, "only_link", &outside)
                .unwrap();

            let encoder = builder.into_inner().unwrap();
            encoder.finish().unwrap();
        }

        let err = restore_archive(&server_dir, &backup_dir, id, 7).unwrap_err();
        assert!(
            format!("{err:#}").contains("no restorable regular files"),
            "unexpected error: {err:#}"
        );
        assert_eq!(
            fs::read(server_dir.join("world/level.dat")).unwrap(),
            b"live-world"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn has_changes_since_last_backup_ignores_symlinked_dir_with_newer_outside_file() {
        let root = make_temp_dir("mtime-symlink");
        let server_dir = root.join("server");
        let backup_dir = root.join("backups");
        let outside_dir = root.join("outside");
        fs::create_dir_all(server_dir.join("world")).unwrap();
        fs::create_dir_all(&outside_dir).unwrap();
        fs::write(server_dir.join("world/level.dat"), b"world").unwrap();

        let _info = create_archive(&server_dir, &backup_dir).unwrap();

        // Backdate server_dir contents to well before the backup timestamp.
        let past_secs: i64 = 1_000_000;
        let world_fd = DirFd::open(&server_dir.join("world")).unwrap();
        let file = world_fd
            .open_regular_read(OsStr::new("level.dat"))
            .unwrap()
            .unwrap();
        set_file_mtime(&file, past_secs, 0).unwrap();
        drop(file);
        world_fd.set_mtime(past_secs, 0).unwrap();
        drop(world_fd);

        // Create a fresh file outside and link it from server_dir, then backdate server_dir.
        fs::write(outside_dir.join("fresh.txt"), b"newer-than-backup").unwrap();
        std::os::unix::fs::symlink(&outside_dir, server_dir.join("ext_link")).unwrap();
        let root_fd = DirFd::open(&server_dir).unwrap();
        root_fd.set_mtime(past_secs, 0).unwrap();
        drop(root_fd);

        assert!(
            !has_changes_since_last_backup(&server_dir, &backup_dir).unwrap(),
            "symlinked outside directory must not be traversed for mtime checks"
        );

        let _ = fs::remove_dir_all(&root);
    }
}
