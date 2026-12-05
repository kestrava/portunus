use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io::{ErrorKind, Read};
use std::os::fd::OwnedFd;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use rustix::fs::{
    fchmod, fstat, futimens, mkdirat, openat, renameat, statat, unlinkat, AtFlags, Dir, FileType,
    Mode, OFlags, Stat, Timespec, Timestamps, CWD,
};
use rustix::io::Errno;

pub const MAX_CONFIG_FILE_BYTES: usize = 64 * 1024;

#[derive(Debug)]
pub enum SafeOpen<T> {
    Opened(T),
    Missing,
    NonRegular,
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Reject empty names, `.`, `..`, path separators, and NUL bytes so every
/// operation relative to a `DirFd` stays strictly within that directory.
pub fn validate_single_name(name: &OsStr) -> Result<&OsStr> {
    let bytes = name.as_bytes();
    if bytes.is_empty()
        || bytes == b"."
        || bytes == b".."
        || bytes.contains(&b'/')
        || bytes.contains(&b'\0')
    {
        bail!("Invalid path component '{}'", name.to_string_lossy());
    }
    Ok(name)
}

pub fn stat_file_type(stat: &Stat) -> FileType {
    FileType::from_raw_mode(stat.st_mode)
}

pub fn stat_mtime(stat: &Stat) -> Option<SystemTime> {
    let secs = stat.st_mtime;
    let nsec = u32::try_from(stat.st_mtime_nsec)
        .unwrap_or(0)
        .min(999_999_999);
    if secs >= 0 {
        UNIX_EPOCH.checked_add(Duration::new(secs as u64, nsec))
    } else {
        let abs_secs = secs.unsigned_abs();
        if nsec == 0 {
            UNIX_EPOCH.checked_sub(Duration::new(abs_secs, 0))
        } else {
            // Negative epoch seconds with positive sub-second nanoseconds:
            // t = secs + nsec/1e9 = -((abs_secs - 1) + (1e9 - nsec)/1e9).
            UNIX_EPOCH.checked_sub(Duration::new(abs_secs - 1, 1_000_000_000 - nsec))
        }
    }
}

pub fn is_not_found_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io_err| io_err.kind() == ErrorKind::NotFound)
    })
}

/// Directory file descriptor wrapper ensuring child operations use `*at` syscalls
/// without re-resolving parent path strings or following symlinks.
pub struct DirFd {
    fd: OwnedFd,
}

impl DirFd {
    pub fn open(path: &Path) -> Result<Self> {
        let canon = fs::canonicalize(path)
            .with_context(|| format!("Failed to resolve directory '{}'", path.display()))?;
        let fd = openat(
            CWD,
            &canon,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(std::io::Error::from)
        .with_context(|| format!("Failed to open directory '{}'", path.display()))?;
        Ok(Self { fd })
    }

    pub fn try_open_subdir(&self, name: &OsStr) -> Result<SafeOpen<Self>> {
        validate_single_name(name)?;
        // O_DIRECTORY | O_NOFOLLOW fails immediately with ELOOP on symlinks and
        // ENOTDIR on non-directories (including FIFOs) without blocking.
        let fd = match openat(
            &self.fd,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(Errno::NOENT) => return Ok(SafeOpen::Missing),
            Err(Errno::LOOP | Errno::NOTDIR) => return Ok(SafeOpen::NonRegular),
            Err(err) => {
                return Err(std::io::Error::from(err)).with_context(|| {
                    format!(
                        "Failed to open subdirectory '{}' without following symlinks",
                        name.to_string_lossy()
                    )
                });
            }
        };
        let st = fstat(&fd)
            .map_err(std::io::Error::from)
            .with_context(|| format!("Failed to stat subdirectory '{}'", name.to_string_lossy()))?;
        if stat_file_type(&st) != FileType::Directory {
            return Ok(SafeOpen::NonRegular);
        }
        Ok(SafeOpen::Opened(Self { fd }))
    }

    pub fn open_subdir(&self, name: &OsStr) -> Result<Self> {
        match self.try_open_subdir(name)? {
            SafeOpen::Opened(dir) => Ok(dir),
            SafeOpen::Missing => Err(std::io::Error::new(
                ErrorKind::NotFound,
                format!("Subdirectory '{}' does not exist", name.to_string_lossy()),
            ))
            .with_context(|| format!("Failed to open subdirectory '{}'", name.to_string_lossy())),
            SafeOpen::NonRegular => {
                let display = name.to_string_lossy();
                bail!(
                    "Refusing non-directory '{display}' where a directory was expected; \
                     remove or rename '{display}' in the server directory and retry"
                );
            }
        }
    }

    pub fn stat(&self) -> Result<Stat> {
        fstat(&self.fd)
            .map_err(std::io::Error::from)
            .context("Failed to stat open directory")
    }

    pub fn stat_child(&self, name: &OsStr) -> Result<Option<Stat>> {
        validate_single_name(name)?;
        match statat(&self.fd, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) => Ok(Some(st)),
            Err(Errno::NOENT) => Ok(None),
            Err(err) => Err(std::io::Error::from(err))
                .with_context(|| format!("Failed to stat '{}'", name.to_string_lossy())),
        }
    }

    pub fn list_names(&self) -> Result<Vec<OsString>> {
        let mut dir = Dir::read_from(&self.fd)
            .map_err(std::io::Error::from)
            .context("Failed to read directory entries")?;
        dir.rewind();
        let mut names = Vec::new();
        while let Some(entry_res) = dir.read() {
            let entry = entry_res
                .map_err(std::io::Error::from)
                .context("Failed to iterate directory entries")?;
            let bytes = entry.file_name().to_bytes();
            if bytes == b"." || bytes == b".." {
                continue;
            }
            names.push(OsString::from_vec(bytes.to_vec()));
        }
        names.sort();
        Ok(names)
    }

    pub fn try_open_regular_read(&self, name: &OsStr) -> Result<SafeOpen<File>> {
        validate_single_name(name)?;
        let Some(st) = self.stat_child(name)? else {
            return Ok(SafeOpen::Missing);
        };
        if stat_file_type(&st) != FileType::RegularFile {
            return Ok(SafeOpen::NonRegular);
        }

        // O_NONBLOCK ensures a concurrent swap to a FIFO cannot hang openat.
        let fd = match openat(
            &self.fd,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(Errno::NOENT) => return Ok(SafeOpen::Missing),
            Err(Errno::LOOP) => return Ok(SafeOpen::NonRegular),
            Err(err) => {
                return Err(std::io::Error::from(err))
                    .with_context(|| format!("Failed to open '{}'", name.to_string_lossy()));
            }
        };

        let fst = fstat(&fd)
            .map_err(std::io::Error::from)
            .with_context(|| format!("Failed to stat open file '{}'", name.to_string_lossy()))?;
        if stat_file_type(&fst) != FileType::RegularFile {
            return Ok(SafeOpen::NonRegular);
        }

        Ok(SafeOpen::Opened(File::from(fd)))
    }

    pub fn open_regular_read(&self, name: &OsStr) -> Result<Option<File>> {
        match self.try_open_regular_read(name)? {
            SafeOpen::Opened(file) => Ok(Some(file)),
            SafeOpen::Missing => Ok(None),
            SafeOpen::NonRegular => {
                let display = name.to_string_lossy();
                bail!(
                    "Refusing to open non-regular file '{display}'; \
                     remove or rename '{display}' in the server directory and retry"
                );
            }
        }
    }

    pub fn read_regular_to_string_capped(
        &self,
        name: &OsStr,
        max_bytes: usize,
    ) -> Result<Option<String>> {
        let Some(file) = self.open_regular_read(name)? else {
            return Ok(None);
        };
        let mut buf = Vec::new();
        file.take((max_bytes as u64).saturating_add(1))
            .read_to_end(&mut buf)
            .with_context(|| format!("Failed to read '{}'", name.to_string_lossy()))?;
        if buf.len() > max_bytes {
            bail!(
                "File '{}' exceeds maximum allowed size of {} bytes",
                name.to_string_lossy(),
                max_bytes
            );
        }
        let text = String::from_utf8(buf)
            .with_context(|| format!("File '{}' is not valid UTF-8", name.to_string_lossy()))?;
        Ok(Some(text))
    }

    pub fn create_exclusive(&self, name: &OsStr, mode: Mode) -> Result<File> {
        validate_single_name(name)?;
        let fd = openat(
            &self.fd,
            name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            mode,
        )
        .map_err(std::io::Error::from)
        .with_context(|| {
            format!(
                "Failed to create '{}' exclusively without following symlinks",
                name.to_string_lossy()
            )
        })?;
        let fst = fstat(&fd)
            .map_err(std::io::Error::from)
            .with_context(|| format!("Failed to stat '{}'", name.to_string_lossy()))?;
        if stat_file_type(&fst) != FileType::RegularFile {
            bail!(
                "Created entry '{}' is not a regular file",
                name.to_string_lossy()
            );
        }
        Ok(File::from(fd))
    }

    pub fn create_unique_temp(
        &self,
        prefix: &str,
        suffix: &str,
        mode: Mode,
    ) -> Result<(OsString, File)> {
        if prefix.contains('/')
            || prefix.contains('\0')
            || suffix.contains('/')
            || suffix.contains('\0')
        {
            bail!("Invalid temporary file prefix or suffix");
        }
        let pid = std::process::id();
        for _ in 0..64 {
            let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let candidate = format!("{prefix}{pid}-{seq}-{nanos}{suffix}");
            validate_single_name(OsStr::new(&candidate))?;
            match openat(
                &self.fd,
                &candidate,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                mode,
            ) {
                Ok(fd) => {
                    let fst = fstat(&fd)
                        .map_err(std::io::Error::from)
                        .with_context(|| format!("Failed to stat temporary file '{candidate}'"))?;
                    if stat_file_type(&fst) != FileType::RegularFile {
                        bail!("Temporary file '{candidate}' is not a regular file");
                    }
                    return Ok((OsString::from(candidate), File::from(fd)));
                }
                Err(Errno::EXIST) => continue,
                Err(err) => {
                    return Err(std::io::Error::from(err))
                        .with_context(|| format!("Failed to create temporary file '{candidate}'"));
                }
            }
        }
        bail!("Exhausted attempts creating unique temporary file")
    }

    pub fn ensure_regular_or_absent(&self, name: &OsStr) -> Result<()> {
        if let Some(st) = self.stat_child(name)? {
            if stat_file_type(&st) != FileType::RegularFile {
                let display = name.to_string_lossy();
                bail!(
                    "Refusing to replace non-regular file '{display}'; \
                     remove or rename '{display}' in the server directory and retry"
                );
            }
        }
        Ok(())
    }

    pub fn mkdir_child(&self, name: &OsStr, mode: Mode) -> std::io::Result<()> {
        validate_single_name(name)
            .map_err(|err| std::io::Error::new(ErrorKind::InvalidInput, err))?;
        mkdirat(&self.fd, name, mode).map_err(std::io::Error::from)
    }

    pub fn ensure_subdir(&self, name: &OsStr, mode: Mode) -> Result<Self> {
        match self.mkdir_child(name, mode) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("Failed to create directory '{}'", name.to_string_lossy())
                });
            }
        }
        self.open_subdir(name)
    }

    pub fn rename_child(&self, from: &OsStr, to: &OsStr) -> Result<()> {
        validate_single_name(from)?;
        validate_single_name(to)?;
        renameat(&self.fd, from, &self.fd, to)
            .map_err(std::io::Error::from)
            .with_context(|| {
                format!(
                    "Failed to rename '{}' to '{}'",
                    from.to_string_lossy(),
                    to.to_string_lossy()
                )
            })
    }

    pub fn rename_to(&self, from: &OsStr, dst_dir: &DirFd, to: &OsStr) -> std::io::Result<()> {
        validate_single_name(from)
            .map_err(|err| std::io::Error::new(ErrorKind::InvalidInput, err))?;
        validate_single_name(to)
            .map_err(|err| std::io::Error::new(ErrorKind::InvalidInput, err))?;
        renameat(&self.fd, from, &dst_dir.fd, to).map_err(std::io::Error::from)
    }

    pub fn unlink_child(&self, name: &OsStr) -> Result<()> {
        validate_single_name(name)?;
        unlinkat(&self.fd, name, AtFlags::empty())
            .map_err(std::io::Error::from)
            .with_context(|| format!("Failed to remove '{}'", name.to_string_lossy()))
    }

    pub fn unlink_dir_child(&self, name: &OsStr) -> Result<()> {
        validate_single_name(name)?;
        unlinkat(&self.fd, name, AtFlags::REMOVEDIR)
            .map_err(std::io::Error::from)
            .with_context(|| format!("Failed to remove directory '{}'", name.to_string_lossy()))
    }

    pub fn remove_child_recursive(&self, name: &OsStr) -> Result<()> {
        let Some(st) = self.stat_child(name)? else {
            return Ok(());
        };
        if stat_file_type(&st) == FileType::Directory {
            let sub = self.open_subdir(name)?;
            for child in sub.list_names()? {
                sub.remove_child_recursive(&child)?;
            }
            drop(sub);
            self.unlink_dir_child(name)?;
        } else {
            self.unlink_child(name)?;
        }
        Ok(())
    }

    pub fn set_mode(&self, mode: Mode) -> Result<()> {
        fchmod(&self.fd, mode)
            .map_err(std::io::Error::from)
            .context("Failed to set directory permissions")
    }

    pub fn set_mtime(&self, secs: i64, nsec: u64) -> Result<()> {
        let ts = Timespec {
            tv_sec: secs,
            tv_nsec: nsec.min(999_999_999) as i64,
        };
        let timestamps = Timestamps {
            last_access: ts,
            last_modification: ts,
        };
        futimens(&self.fd, &timestamps)
            .map_err(std::io::Error::from)
            .context("Failed to set directory timestamps")
    }

    #[cfg(test)]
    pub fn as_borrowed_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        std::os::fd::AsFd::as_fd(&self.fd)
    }
}

pub fn fstat_file(file: &File) -> Result<Stat> {
    fstat(file)
        .map_err(std::io::Error::from)
        .context("Failed to stat file")
}

pub fn set_file_mode(file: &File, mode: Mode) -> Result<()> {
    fchmod(file, mode)
        .map_err(std::io::Error::from)
        .context("Failed to set file permissions")
}

pub fn set_file_mtime(file: &File, secs: i64, nsec: u64) -> Result<()> {
    let ts = Timespec {
        tv_sec: secs,
        tv_nsec: nsec.min(999_999_999) as i64,
    };
    let timestamps = Timestamps {
        last_access: ts,
        last_modification: ts,
    };
    futimens(file, &timestamps)
        .map_err(std::io::Error::from)
        .context("Failed to set file timestamps")
}

pub fn open_parent_and_name(path: &Path) -> Result<(DirFd, OsString)> {
    let name = path
        .file_name()
        .with_context(|| format!("Path '{}' has no file name", path.display()))?;
    validate_single_name(name)?;
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let dir_fd = DirFd::open(parent)?;
    Ok((dir_fd, name.to_os_string()))
}

pub struct DirTempFileGuard<'a> {
    dir: &'a DirFd,
    name: OsString,
    persisted: bool,
}

impl<'a> DirTempFileGuard<'a> {
    pub fn new(dir: &'a DirFd, name: OsString) -> Self {
        Self {
            dir,
            name,
            persisted: false,
        }
    }

    pub fn persist(mut self) {
        self.persisted = true;
    }
}

impl Drop for DirTempFileGuard<'_> {
    fn drop(&mut self) {
        if !self.persisted {
            let _ = self.dir.unlink_child(&self.name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;
    use std::sync::mpsc;

    fn make_temp_dir(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "portunus-safe-fs-{label}-{}-{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn validate_single_name_rejects_traversal_and_special_names() {
        assert!(validate_single_name(OsStr::new("eula.txt")).is_ok());
        for bad in ["", ".", "..", "a/b", "/abs", "a\0b"] {
            assert!(
                validate_single_name(OsStr::new(bad)).is_err(),
                "expected '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn open_regular_read_rejects_symlink_and_fifo_without_hanging() {
        let root = make_temp_dir("regular-read");
        let dir = root.join("server");
        let outside = root.join("outside.txt");
        fs::create_dir_all(&dir).unwrap();
        fs::write(&outside, "outside-secret").unwrap();
        symlink(&outside, dir.join("link.txt")).unwrap();

        let dir_fd = DirFd::open(&dir).unwrap();
        let err = dir_fd
            .open_regular_read(OsStr::new("link.txt"))
            .unwrap_err();
        assert!(err.to_string().contains("non-regular"));

        rustix::fs::mkfifoat(
            dir_fd.as_borrowed_fd(),
            "pipe.fifo",
            Mode::RUSR | Mode::WUSR,
        )
        .unwrap();

        let (tx, rx) = mpsc::channel();
        let dir_clone = dir.clone();
        std::thread::spawn(move || {
            let fd = DirFd::open(&dir_clone).unwrap();
            let res = fd
                .open_regular_read(OsStr::new("pipe.fifo"))
                .map(|opt| opt.is_some());
            let _ = tx.send(res);
        });

        let res = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("open_regular_read hung on FIFO");
        assert!(res.is_err());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn open_subdir_rejects_swapped_symlink() {
        let root = make_temp_dir("swapped-subdir");
        let dir = root.join("server");
        let outside = root.join("outside_dir");
        fs::create_dir_all(dir.join("world")).unwrap();
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("secret.txt"), "secret").unwrap();

        let root_fd = DirFd::open(&dir).unwrap();
        fs::remove_dir(dir.join("world")).unwrap();
        symlink(&outside, dir.join("world")).unwrap();

        assert!(root_fd.open_subdir(OsStr::new("world")).is_err());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn create_exclusive_and_unique_temp_write_and_persist() {
        let root = make_temp_dir("create-excl");
        let dir_fd = DirFd::open(&root).unwrap();
        let mode = Mode::RUSR | Mode::WUSR;

        let mut f = dir_fd
            .create_exclusive(OsStr::new("one.txt"), mode)
            .unwrap();
        f.write_all(b"hello").unwrap();
        drop(f);
        assert!(dir_fd
            .create_exclusive(OsStr::new("one.txt"), mode)
            .is_err());

        let (tmp_name, mut tf) = dir_fd.create_unique_temp(".tmp-", ".part", mode).unwrap();
        tf.write_all(b"temp").unwrap();
        drop(tf);
        let guard = DirTempFileGuard::new(&dir_fd, tmp_name.clone());
        drop(guard);
        assert!(!root.join(&tmp_name).exists());

        let _ = fs::remove_dir_all(&root);
    }
}
