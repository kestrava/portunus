use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{ChildStdin, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use anyhow::{bail, Context, Result};

use crate::papermc::PaperClient;

const CONTROL_FILE_NAME: &str = ".portunus.control";
const STOP_TIMEOUT_SECS: u64 = 120;
const DEFAULT_MIN_JAVA_VERSION: u32 = 25;

pub fn check_java() -> Result<(PathBuf, Option<u32>)> {
    let java_bin = find_java_binary();
    check_java_at(&java_bin)
}

fn check_java_at(java_bin: &Path) -> Result<(PathBuf, Option<u32>)> {
    let output = Command::new(java_bin)
        .arg("-version")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output();

    match output {
        Ok(out) if out.status.success() => {
            let combined = format!(
                "{}\n{}",
                String::from_utf8_lossy(&out.stderr),
                String::from_utf8_lossy(&out.stdout)
            );
            let major = parse_java_major_version(&combined);
            Ok((java_bin.to_path_buf(), major))
        }
        Ok(out) => {
            let stderr = String::from_utf8_lossy(&out.stderr);
            bail!(
                "Java check failed (exit code {:?}): {}",
                out.status.code(),
                stderr.trim()
            );
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            bail!(
                "Java was not found on your PATH. Paper requires Java (Java {DEFAULT_MIN_JAVA_VERSION} or newer for the latest Paper) to run. Please install Java and try again."
            );
        }
        Err(err) => Err(err).context("Failed to run `java -version`"),
    }
}

fn parse_java_major_version(output: &str) -> Option<u32> {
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

fn validate_java_version(detected: Option<u32>, required: u32, mc_version: &str) -> Result<()> {
    match detected {
        Some(major) if major < required => {
            bail!(
                "Java {major} is too old for Paper {mc_version} (requires Java {required} or newer). Please upgrade Java and try again."
            );
        }
        None => {
            bail!(
                "Could not determine Java version from `java -version` output (Paper {mc_version} requires Java {required} or newer). Please ensure a supported Java installation is on your PATH."
            );
        }
        Some(_) => Ok(()),
    }
}

fn find_java_binary() -> PathBuf {
    let exe_name = if cfg!(windows) { "java.exe" } else { "java" };
    if let Ok(java_home) = std::env::var("JAVA_HOME") {
        let candidate = PathBuf::from(java_home).join("bin").join(exe_name);
        if candidate.is_file() {
            return candidate;
        }
    }
    PathBuf::from(exe_name)
}

fn generate_control_token() -> Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes)
        .map_err(|err| anyhow::anyhow!("Failed to generate random control token: {err}"))?;
    Ok(hex::encode(bytes))
}

fn write_control_file(path: &Path, port: u16, token: &str) -> Result<()> {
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
    let control_path = dir.join(CONTROL_FILE_NAME);
    if control_path.exists() {
        let running = match read_control_file(&control_path) {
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
        let _ = fs::remove_file(&control_path);
    }

    let (java_bin, detected_java_version) = check_java()?;

    let client = PaperClient::new()?;
    let build = client.resolve_latest_stable(mc_version)?;
    let required_java = build.min_java_version.unwrap_or(DEFAULT_MIN_JAVA_VERSION);
    validate_java_version(detected_java_version, required_java, &build.mc_version)?;

    ensure_server_dir_and_eula(dir)?;
    let jar_path = client.download_jar(&build, dir)?;
    let jar_name = jar_path
        .file_name()
        .context("Downloaded JAR path has no filename")?
        .to_os_string();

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

    println!(
        "Starting Paper {} (build {}) in '{}'...",
        build.mc_version,
        build.build_id,
        dir.display()
    );

    let mut child = match Command::new(&java_bin)
        .current_dir(dir)
        .arg("-jar")
        .arg(&jar_name)
        .arg("--nogui")
        .stdin(Stdio::piped())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
    {
        Ok(child) => child,
        Err(err) => {
            let _ = fs::remove_file(&control_path);
            return Err(err).context("Failed to start Java process");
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

                        let (lock, cvar) = &*signal_ipc;
                        if let Ok(mut exited) = lock.lock() {
                            while !*exited {
                                exited = match cvar.wait(exited) {
                                    Ok(guard) => guard,
                                    Err(_) => break,
                                };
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
        .context("Failed while waiting for Paper server")?;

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
        bail!("Paper server exited with status: {status}");
    }

    println!("Paper server exited cleanly.");
    Ok(())
}

pub fn stop_server(dir: &Path) -> Result<()> {
    let control_path = dir.join(CONTROL_FILE_NAME);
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
    fn check_java_errors_when_binary_missing() {
        let err = check_java_at(Path::new("/nonexistent/portunus-missing-java")).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("Java was not found"));
        assert!(msg.contains("Java 25"));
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

    #[test]
    fn validate_java_version_rejects_too_old_and_accepts_sufficient() {
        let err = validate_java_version(Some(21), 25, "26.3").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("Java 21 is too old for Paper 26.3"));
        assert!(msg.contains("requires Java 25 or newer"));

        assert!(validate_java_version(Some(25), 25, "26.3").is_ok());
        assert!(validate_java_version(Some(26), 25, "26.3").is_ok());

        let unparseable_err = validate_java_version(
            parse_java_major_version("unparseable java output"),
            25,
            "26.3",
        )
        .unwrap_err();
        let unparseable_msg = unparseable_err.to_string();
        assert!(unparseable_msg.contains("Could not determine Java version"));
        assert!(unparseable_msg.contains("requires Java 25 or newer"));
    }

    #[test]
    fn control_file_roundtrip_and_token_generation() {
        let tmp = std::env::temp_dir().join(format!("portunus-ctrl-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        let path = tmp.join(CONTROL_FILE_NAME);
        let token = generate_control_token().unwrap();
        assert_eq!(token.len(), 64);

        write_control_file(&path, 45678, &token).unwrap();
        let (port, read_token) = read_control_file(&path).unwrap();
        assert_eq!(port, 45678);
        assert_eq!(read_token, token);

        let _ = fs::remove_dir_all(&tmp);
    }
}
