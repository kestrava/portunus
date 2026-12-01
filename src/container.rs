use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};

use anyhow::{bail, Context, Result};
use serde::Deserialize;
use sha2::{Digest, Sha256};

pub const DEFAULT_JAVA_IMAGE: &str = "docker.io/library/eclipse-temurin:25-jre";
pub const CONTAINER_DATA_DIR: &str = "/data";
pub const MINECRAFT_PORT: u16 = 25565;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutput {
    pub success: bool,
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandStatus {
    pub success: bool,
    pub exit_code: Option<i32>,
}

pub trait ServerStopSender: Send + Sync + 'static {
    fn send_stop(&self) -> Result<()>;
    fn send_command(&self, command: &str) -> Result<()>;
}

pub struct ChildStopSender {
    stdin: std::sync::Mutex<Option<ChildStdin>>,
}

impl ServerStopSender for ChildStopSender {
    fn send_stop(&self) -> Result<()> {
        let mut guard = self
            .stdin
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

    fn send_command(&self, command: &str) -> Result<()> {
        let mut guard = self
            .stdin
            .lock()
            .map_err(|_| anyhow::anyhow!("Server stdin lock poisoned"))?;
        if let Some(stdin) = guard.as_mut() {
            stdin
                .write_all(command.as_bytes())
                .context("Failed to write command to server console")?;
            stdin
                .write_all(b"\n")
                .context("Failed to write newline to server console")?;
            stdin
                .flush()
                .context("Failed to flush command to server console")?;
            Ok(())
        } else {
            bail!("Server console stdin is closed");
        }
    }
}

pub type OutputReader = Box<dyn Read + Send>;
pub type OutputReaders = (Option<OutputReader>, Option<OutputReader>);

pub trait ServerProcess: Send + 'static {
    fn take_stop_sender(&mut self) -> Option<Box<dyn ServerStopSender>>;
    fn take_output_readers(&mut self) -> OutputReaders {
        (None, None)
    }
    fn wait(&mut self) -> Result<CommandStatus>;
}

pub struct ChildServerProcess {
    child: Child,
}

impl ChildServerProcess {
    pub fn new(child: Child) -> Self {
        Self { child }
    }
}

impl ServerProcess for ChildServerProcess {
    fn take_stop_sender(&mut self) -> Option<Box<dyn ServerStopSender>> {
        self.child.stdin.take().map(|stdin| {
            Box::new(ChildStopSender {
                stdin: std::sync::Mutex::new(Some(stdin)),
            }) as Box<dyn ServerStopSender>
        })
    }

    fn take_output_readers(&mut self) -> OutputReaders {
        let stdout = self
            .child
            .stdout
            .take()
            .map(|out| Box::new(out) as OutputReader);
        let stderr = self
            .child
            .stderr
            .take()
            .map(|err| Box::new(err) as OutputReader);
        (stdout, stderr)
    }

    fn wait(&mut self) -> Result<CommandStatus> {
        let status = self
            .child
            .wait()
            .context("Failed while waiting for Paper server container")?;
        Ok(CommandStatus {
            success: status.success(),
            exit_code: status.code(),
        })
    }
}

pub trait CommandRunner: Send + Sync {
    fn output(&self, program: &str, args: &[&str]) -> std::io::Result<CommandOutput>;
    fn run_inherited(&self, program: &str, args: &[&str]) -> std::io::Result<CommandStatus>;
    fn spawn_interactive(
        &self,
        program: &str,
        args: &[String],
    ) -> std::io::Result<Box<dyn ServerProcess>>;
}

pub struct SystemCommandRunner;

impl CommandRunner for SystemCommandRunner {
    fn output(&self, program: &str, args: &[&str]) -> std::io::Result<CommandOutput> {
        let out = Command::new(program)
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()?;

        Ok(CommandOutput {
            success: out.status.success(),
            exit_code: out.status.code(),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        })
    }

    fn run_inherited(&self, program: &str, args: &[&str]) -> std::io::Result<CommandStatus> {
        let status = Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .status()?;

        Ok(CommandStatus {
            success: status.success(),
            exit_code: status.code(),
        })
    }

    fn spawn_interactive(
        &self,
        program: &str,
        args: &[String],
    ) -> std::io::Result<Box<dyn ServerProcess>> {
        let mut cmd = Command::new(program);
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        // Keep `podman run` out of the terminal's foreground process group so Ctrl+C
        // is handled solely by Portunus, which sends `stop` to the container's stdin
        // and lets Paper finish saving cleanly.
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }

        let child = cmd.spawn()?;
        Ok(Box::new(ChildServerProcess::new(child)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerRunConfig {
    pub container_name: String,
    pub host_dir: PathBuf,
    pub image: String,
    pub jar_name: String,
    pub port: u16,
}

pub fn build_run_args(config: &ContainerRunConfig) -> Vec<String> {
    vec![
        "run".to_string(),
        "--rm".to_string(),
        "-i".to_string(),
        "--log-driver=none".to_string(),
        "--userns=keep-id".to_string(),
        "--name".to_string(),
        config.container_name.clone(),
        "-v".to_string(),
        format!("{}:{CONTAINER_DATA_DIR}:Z", config.host_dir.display()),
        "-w".to_string(),
        CONTAINER_DATA_DIR.to_string(),
        "-p".to_string(),
        format!("{}:{}", config.port, config.port),
        config.image.clone(),
        "java".to_string(),
        "-jar".to_string(),
        config.jar_name.clone(),
        "--nogui".to_string(),
    ]
}

pub fn canonicalize_dir(dir: &Path) -> Result<PathBuf> {
    fs::canonicalize(dir)
        .with_context(|| format!("Failed to resolve absolute path for '{}'", dir.display()))
}

pub fn container_name_for_dir(dir: &Path) -> Result<String> {
    let abs = canonicalize_dir(dir)?;
    let mut hasher = Sha256::new();
    hasher.update(abs.to_string_lossy().as_bytes());
    let digest = hex::encode(hasher.finalize());
    Ok(format!("portunus-{}", &digest[..12]))
}

pub fn parse_java_major_version(output: &str) -> Option<u32> {
    let start = output.find('"')? + 1;
    let rest = &output[start..];
    let end = rest.find('"')?;
    let version_str = &rest[..end];

    let mut parts = version_str.split(['.', '-', '_', '+']);
    let first: u32 = parts.next()?.parse().ok()?;
    if first == 1 {
        parts.next()?.parse().ok()
    } else {
        Some(first)
    }
}

pub trait ContainerRuntime: Send + Sync {
    fn preflight(&self) -> Result<()>;
    fn check_image_java_version(&self, image: &str) -> Result<Option<u32>>;
    fn spawn_server(&self, config: &ContainerRunConfig) -> Result<Box<dyn ServerProcess>>;
    fn is_container_running(&self, name: &str) -> Result<bool>;
    fn stop_container(&self, name: &str) -> Result<()>;
    fn remove_container_force(&self, name: &str) -> Result<()>;
}

pub struct PodmanRuntime<R: CommandRunner> {
    runner: R,
}

impl<R: CommandRunner> PodmanRuntime<R> {
    pub fn new(runner: R) -> Self {
        Self { runner }
    }
}

#[derive(Debug, Deserialize)]
struct PodmanInfo {
    host: Option<PodmanHost>,
}

#[derive(Debug, Deserialize)]
struct PodmanHost {
    security: Option<PodmanSecurity>,
}

#[derive(Debug, Deserialize)]
struct PodmanSecurity {
    rootless: Option<bool>,
}

impl<R: CommandRunner> ContainerRuntime for PodmanRuntime<R> {
    fn preflight(&self) -> Result<()> {
        let out = match self.runner.output("podman", &["info", "--format", "json"]) {
            Ok(out) => out,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                bail!(
                    "Podman was not found on your PATH. Portunus requires rootless Podman to run servers.\n\
                     Install Podman (e.g. `sudo apt install podman` on Debian/Ubuntu, or see https://podman.io/docs/installation) and try again."
                );
            }
            Err(err) => return Err(err).context("Failed to run `podman info`"),
        };

        if !out.success {
            bail!(
                "Podman preflight check (`podman info`) failed (exit code {:?}): {}",
                out.exit_code,
                out.stderr.trim()
            );
        }

        let info: PodmanInfo = serde_json::from_str(&out.stdout)
            .context("Failed to parse `podman info --format json` output")?;
        let rootless = info.host.and_then(|h| h.security).and_then(|s| s.rootless);

        match rootless {
            Some(true) => Ok(()),
            Some(false) => bail!(
                "Podman is not running in rootless mode (podman info reported rootless: false). \
                 Portunus requires rootless Podman; please run as a non-root user with rootless Podman configured."
            ),
            None => bail!(
                "Could not determine whether Podman is running in rootless mode from `podman info` output."
            ),
        }
    }

    fn check_image_java_version(&self, image: &str) -> Result<Option<u32>> {
        if let Ok(exists) = self.runner.output("podman", &["image", "exists", image]) {
            if !exists.success {
                println!("Pulling container image {image}...");
                let pull = self
                    .runner
                    .run_inherited("podman", &["pull", image])
                    .with_context(|| format!("Failed to run `podman pull {image}`"))?;
                if !pull.success {
                    bail!(
                        "Failed to pull container image '{image}' (exit code {:?}).",
                        pull.exit_code
                    );
                }
            }
        }

        let out = self
            .runner
            .output("podman", &["run", "--rm", image, "java", "-version"])
            .with_context(|| format!("Failed to inspect Java version in image '{image}'"))?;

        if !out.success {
            bail!(
                "Failed to check Java version in container image '{image}' (exit code {:?}): {}",
                out.exit_code,
                out.stderr.trim()
            );
        }

        let combined = format!("{}\n{}", out.stderr, out.stdout);
        Ok(parse_java_major_version(&combined))
    }

    fn spawn_server(&self, config: &ContainerRunConfig) -> Result<Box<dyn ServerProcess>> {
        let args = build_run_args(config);
        self.runner
            .spawn_interactive("podman", &args)
            .context("Failed to start Paper server container")
    }

    fn is_container_running(&self, name: &str) -> Result<bool> {
        let filter = format!("name=^{name}$");
        let out = self
            .runner
            .output(
                "podman",
                &["ps", "--filter", &filter, "--format", "{{.Names}}"],
            )
            .with_context(|| format!("Failed to run `podman ps` for '{name}'"))?;

        if !out.success {
            bail!(
                "`podman ps` failed (exit code {:?}): {}",
                out.exit_code,
                out.stderr.trim()
            );
        }

        Ok(out.stdout.lines().any(|line| line.trim() == name))
    }

    fn stop_container(&self, name: &str) -> Result<()> {
        let out = self
            .runner
            .output("podman", &["stop", name])
            .with_context(|| format!("Failed to run `podman stop {name}`"))?;

        if !out.success {
            bail!(
                "`podman stop {name}` failed (exit code {:?}): {}",
                out.exit_code,
                out.stderr.trim()
            );
        }
        Ok(())
    }

    fn remove_container_force(&self, name: &str) -> Result<()> {
        let out = self
            .runner
            .output("podman", &["rm", "-f", name])
            .with_context(|| format!("Failed to run `podman rm -f {name}`"))?;

        if !out.success {
            bail!(
                "`podman rm -f {name}` failed (exit code {:?}): {}",
                out.exit_code,
                out.stderr.trim()
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    struct MockRunner {
        outputs: Mutex<VecDeque<std::io::Result<CommandOutput>>>,
        inherited: Mutex<VecDeque<std::io::Result<CommandStatus>>>,
        recorded_calls: Mutex<Vec<(String, Vec<String>)>>,
    }

    impl MockRunner {
        fn new(
            outputs: Vec<std::io::Result<CommandOutput>>,
            inherited: Vec<std::io::Result<CommandStatus>>,
        ) -> Self {
            Self {
                outputs: Mutex::new(outputs.into()),
                inherited: Mutex::new(inherited.into()),
                recorded_calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<(String, Vec<String>)> {
            self.recorded_calls.lock().unwrap().clone()
        }
    }

    impl CommandRunner for MockRunner {
        fn output(&self, program: &str, args: &[&str]) -> std::io::Result<CommandOutput> {
            self.recorded_calls.lock().unwrap().push((
                program.to_string(),
                args.iter().map(|s| (*s).to_string()).collect(),
            ));
            self.outputs
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected output() call in MockRunner")
        }

        fn run_inherited(&self, program: &str, args: &[&str]) -> std::io::Result<CommandStatus> {
            self.recorded_calls.lock().unwrap().push((
                program.to_string(),
                args.iter().map(|s| (*s).to_string()).collect(),
            ));
            self.inherited
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected run_inherited() call in MockRunner")
        }

        fn spawn_interactive(
            &self,
            _program: &str,
            _args: &[String],
        ) -> std::io::Result<Box<dyn ServerProcess>> {
            Err(std::io::Error::new(
                ErrorKind::Unsupported,
                "spawn_interactive not mocked",
            ))
        }
    }

    #[test]
    fn build_run_args_includes_expected_flags_and_values() {
        let config = ContainerRunConfig {
            container_name: "portunus-abcdef123456".to_string(),
            host_dir: PathBuf::from("/srv/minecraft/world"),
            image: DEFAULT_JAVA_IMAGE.to_string(),
            jar_name: "paper-26.3-270.jar".to_string(),
            port: 25565,
        };

        let args = build_run_args(&config);

        assert_eq!(
            args,
            vec![
                "run",
                "--rm",
                "-i",
                "--log-driver=none",
                "--userns=keep-id",
                "--name",
                "portunus-abcdef123456",
                "-v",
                "/srv/minecraft/world:/data:Z",
                "-w",
                "/data",
                "-p",
                "25565:25565",
                DEFAULT_JAVA_IMAGE,
                "java",
                "-jar",
                "paper-26.3-270.jar",
                "--nogui",
            ]
        );
    }

    #[test]
    fn container_name_is_deterministic_and_unique_per_dir() {
        let base = std::env::temp_dir().join(format!("portunus-name-test-{}", std::process::id()));
        let dir_a = base.join("a");
        let dir_b = base.join("b");
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&dir_a).unwrap();
        fs::create_dir_all(&dir_b).unwrap();

        let name_a1 = container_name_for_dir(&dir_a).unwrap();
        let name_a2 = container_name_for_dir(&dir_a).unwrap();
        let name_b = container_name_for_dir(&dir_b).unwrap();

        assert_eq!(name_a1, name_a2);
        assert_ne!(name_a1, name_b);
        assert!(name_a1.starts_with("portunus-"));
        assert_eq!(name_a1.len(), "portunus-".len() + 12);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn preflight_errors_with_install_hint_when_podman_missing() {
        let runner = MockRunner::new(
            vec![Err(std::io::Error::new(
                ErrorKind::NotFound,
                "No such file or directory",
            ))],
            vec![],
        );
        let runtime = PodmanRuntime::new(runner);

        let err = runtime.preflight().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("Podman was not found on your PATH"));
        assert!(msg.contains("Install Podman"));
    }

    #[test]
    fn preflight_errors_when_podman_is_not_rootless() {
        let runner = MockRunner::new(
            vec![Ok(CommandOutput {
                success: true,
                exit_code: Some(0),
                stdout: r#"{"host":{"security":{"rootless":false}}}"#.to_string(),
                stderr: String::new(),
            })],
            vec![],
        );
        let runtime = PodmanRuntime::new(runner);

        let err = runtime.preflight().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("not running in rootless mode"));
    }

    #[test]
    fn preflight_succeeds_when_podman_is_rootless() {
        let runner = MockRunner::new(
            vec![Ok(CommandOutput {
                success: true,
                exit_code: Some(0),
                stdout: r#"{"host":{"security":{"rootless":true}}}"#.to_string(),
                stderr: String::new(),
            })],
            vec![],
        );
        let runtime = PodmanRuntime::new(runner);

        assert!(runtime.preflight().is_ok());
    }

    #[test]
    fn check_image_java_version_pulls_when_missing_and_parses_version() {
        let runner = MockRunner::new(
            vec![
                // podman image exists -> exit 1
                Ok(CommandOutput {
                    success: false,
                    exit_code: Some(1),
                    stdout: String::new(),
                    stderr: String::new(),
                }),
                // podman run --rm <image> java -version
                Ok(CommandOutput {
                    success: true,
                    exit_code: Some(0),
                    stdout: String::new(),
                    stderr: "openjdk version \"25.0.1\" 2025-10-21".to_string(),
                }),
            ],
            vec![
                // podman pull <image>
                Ok(CommandStatus {
                    success: true,
                    exit_code: Some(0),
                }),
            ],
        );
        let runtime = PodmanRuntime::new(runner);

        let version = runtime
            .check_image_java_version(DEFAULT_JAVA_IMAGE)
            .unwrap();
        assert_eq!(version, Some(25));

        let calls = runtime.runner.calls();
        assert_eq!(calls.len(), 3);
        assert_eq!(
            calls[0],
            (
                "podman".to_string(),
                vec![
                    "image".to_string(),
                    "exists".to_string(),
                    DEFAULT_JAVA_IMAGE.to_string()
                ]
            )
        );
        assert_eq!(
            calls[1],
            (
                "podman".to_string(),
                vec!["pull".to_string(), DEFAULT_JAVA_IMAGE.to_string()]
            )
        );
        assert_eq!(
            calls[2],
            (
                "podman".to_string(),
                vec![
                    "run".to_string(),
                    "--rm".to_string(),
                    DEFAULT_JAVA_IMAGE.to_string(),
                    "java".to_string(),
                    "-version".to_string()
                ]
            )
        );
    }

    #[test]
    fn parse_java_major_version_handles_common_formats() {
        assert_eq!(
            parse_java_major_version("openjdk version \"25.0.5.1\" 2026-11-17"),
            Some(25)
        );
        assert_eq!(
            parse_java_major_version("openjdk version \"21.0.2\" 2024-01-16"),
            Some(21)
        );
        assert_eq!(
            parse_java_major_version("openjdk version \"25-ea\" 2025-09-16"),
            Some(25)
        );
        assert_eq!(
            parse_java_major_version("java version \"1.8.0_402\""),
            Some(8)
        );
        assert_eq!(parse_java_major_version("no version here"), None);
    }
}
