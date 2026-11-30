use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};

use crate::container::{
    canonicalize_dir, container_name_for_dir, ContainerRunConfig, ContainerRuntime,
    DEFAULT_JAVA_IMAGE, MINECRAFT_PORT,
};
use crate::papermc::PaperClient;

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
