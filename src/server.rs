use std::ffi::OsStr;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use rustix::fs::Mode;

use crate::container::{
    canonicalize_dir, container_name_for_dir, ContainerRunConfig, ContainerRuntime,
    DEFAULT_JAVA_IMAGE, MINECRAFT_PORT,
};
use crate::papermc::PaperClient;
use crate::safe_fs::{DirFd, DirTempFileGuard, MAX_CONFIG_FILE_BYTES};

pub const GRACEFUL_STOP_TIMEOUT_SECS: u64 = 60;
pub const DEFAULT_MIN_JAVA_VERSION: u32 = 25;

pub fn runtime_dir_from_env(xdg_runtime_dir: Option<&str>) -> PathBuf {
    match xdg_runtime_dir.map(str::trim).filter(|s| !s.is_empty()) {
        Some(dir) => PathBuf::from(dir).join("portunus"),
        None => std::env::temp_dir().join("portunus"),
    }
}

pub fn default_socket_path() -> PathBuf {
    let xdg = std::env::var("XDG_RUNTIME_DIR").ok();
    runtime_dir_from_env(xdg.as_deref()).join("portunus.sock")
}

pub fn validate_java_version(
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

pub fn ensure_server_dir_and_eula(dir: &Path) -> Result<()> {
    fs::create_dir_all(dir)
        .with_context(|| format!("Failed to create server directory '{}'", dir.display()))?;

    let dir_fd = DirFd::open(dir)?;
    let eula_name = OsStr::new("eula.txt");
    let eula_path = dir.join("eula.txt");

    let already_accepted = match dir_fd
        .read_regular_to_string_capped(eula_name, MAX_CONFIG_FILE_BYTES)
        .with_context(|| format!("Failed to inspect '{}'", eula_path.display()))?
    {
        Some(content) => content.lines().any(|line| line.trim() == "eula=true"),
        None => false,
    };

    if !already_accepted {
        let mode = Mode::RUSR | Mode::WUSR | Mode::RGRP | Mode::ROTH;
        let (tmp_name, mut file) = dir_fd
            .create_unique_temp(".eula.txt.tmp-", "", mode)
            .with_context(|| {
                format!(
                    "Failed to create temporary EULA file in '{}'",
                    dir.display()
                )
            })?;
        let guard = DirTempFileGuard::new(&dir_fd, tmp_name.clone());

        file.write_all(b"# Accepted via Portunus\neula=true\n")
            .with_context(|| format!("Failed to write '{}'", eula_path.display()))?;
        file.flush()
            .with_context(|| format!("Failed to flush '{}'", eula_path.display()))?;
        drop(file);

        dir_fd.ensure_regular_or_absent(eula_name)?;
        dir_fd.rename_child(&tmp_name, eula_name).with_context(|| {
            format!(
                "Failed to move accepted EULA into '{}'",
                eula_path.display()
            )
        })?;
        guard.persist();
        println!("Accepted Minecraft EULA in {}", eula_path.display());
    }

    Ok(())
}

#[derive(Debug, Clone)]
pub struct PreparedServer {
    pub mc_version: String,
    pub build_id: u64,
    pub container_config: ContainerRunConfig,
}

pub trait ServerPreparer: Send + Sync {
    fn prepare(
        &self,
        dir: &Path,
        mc_version: Option<&str>,
        runtime: &dyn ContainerRuntime,
    ) -> Result<PreparedServer>;
}

pub struct DefaultServerPreparer;

impl ServerPreparer for DefaultServerPreparer {
    fn prepare(
        &self,
        dir: &Path,
        mc_version: Option<&str>,
        runtime: &dyn ContainerRuntime,
    ) -> Result<PreparedServer> {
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
        let container_config = ContainerRunConfig {
            container_name,
            host_dir,
            image: DEFAULT_JAVA_IMAGE.to_string(),
            jar_name,
            port: MINECRAFT_PORT,
        };

        Ok(PreparedServer {
            mc_version: build.mc_version,
            build_id: build.build_id,
            container_config,
        })
    }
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
    fn ensure_eula_does_not_follow_symlink() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "portunus-eula-symlink-{}-{nanos}",
            std::process::id()
        ));
        let server_dir = root.join("server");
        let outside = root.join("outside.txt");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(&outside, "untouched-host-content\n").unwrap();
        std::os::unix::fs::symlink(&outside, server_dir.join("eula.txt")).unwrap();

        let err = ensure_server_dir_and_eula(&server_dir).unwrap_err();
        assert!(
            format!("{err:#}").contains("non-regular"),
            "unexpected error: {err:#}"
        );
        assert_eq!(
            fs::read_to_string(&outside).unwrap(),
            "untouched-host-content\n"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn ensure_eula_rejects_fifo_without_hanging() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("portunus-eula-fifo-{}-{nanos}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        let dir_fd = DirFd::open(&root).unwrap();
        rustix::fs::mkfifoat(dir_fd.as_borrowed_fd(), "eula.txt", Mode::RUSR | Mode::WUSR).unwrap();
        drop(dir_fd);

        let (tx, rx) = std::sync::mpsc::channel();
        let root_clone = root.clone();
        std::thread::spawn(move || {
            let _ = tx.send(ensure_server_dir_and_eula(&root_clone));
        });

        let res = rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("ensure_server_dir_and_eula hung on FIFO");
        assert!(res.is_err());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn ensure_eula_rejects_oversized_file() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("portunus-eula-big-{}-{nanos}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("eula.txt"), vec![b'a'; MAX_CONFIG_FILE_BYTES + 1]).unwrap();

        let err = ensure_server_dir_and_eula(&root).unwrap_err();
        assert!(
            format!("{err:#}").contains("exceeds maximum allowed size"),
            "unexpected error: {err:#}"
        );

        let _ = fs::remove_dir_all(&root);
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
    fn runtime_dir_prefers_xdg_runtime_dir_and_falls_back_to_temp_dir() {
        assert_eq!(
            runtime_dir_from_env(Some("/run/user/1000")),
            PathBuf::from("/run/user/1000/portunus")
        );
        assert_eq!(
            runtime_dir_from_env(Some("  ")),
            std::env::temp_dir().join("portunus")
        );
        assert_eq!(
            runtime_dir_from_env(None),
            std::env::temp_dir().join("portunus")
        );
    }
}
