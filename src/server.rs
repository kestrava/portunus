use std::fs;
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{ChildStdin, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use anyhow::{bail, Context, Result};

use crate::papermc::PaperClient;

const SOCKET_NAME: &str = ".portunus.sock";
const STOP_TIMEOUT_SECS: u64 = 120;

pub fn check_java() -> Result<PathBuf> {
    let java_bin = find_java_binary();
    let output = Command::new(&java_bin)
        .arg("-version")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output();

    match output {
        Ok(out) if out.status.success() => Ok(java_bin),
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
                "Java was not found on your PATH. Paper requires Java (JRE/JDK 21 or newer) to run. Please install Java and try again."
            );
        }
        Err(err) => Err(err).context("Failed to run `java -version`"),
    }
}

fn find_java_binary() -> PathBuf {
    if let Ok(java_home) = std::env::var("JAVA_HOME") {
        let candidate = PathBuf::from(java_home).join("bin").join("java");
        if candidate.is_file() {
            return candidate;
        }
    }
    PathBuf::from("java")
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
    let sock_path = dir.join(SOCKET_NAME);
    if sock_path.exists() {
        match UnixStream::connect(&sock_path) {
            Ok(_) => {
                bail!("A server is already running in '{}'.", dir.display());
            }
            Err(_) => {
                let _ = fs::remove_file(&sock_path);
            }
        }
    }

    let java_bin = check_java()?;
    ensure_server_dir_and_eula(dir)?;

    let client = PaperClient::new()?;
    let build = client.resolve_latest_stable(mc_version)?;
    let jar_path = client.download_jar(&build, dir)?;
    let jar_name = jar_path
        .file_name()
        .context("Downloaded JAR path has no filename")?
        .to_os_string();

    let listener = UnixListener::bind(&sock_path)
        .with_context(|| format!("Failed to bind control socket at '{}'", sock_path.display()))?;
    listener
        .set_nonblocking(true)
        .context("Failed to configure control socket")?;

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
            let _ = fs::remove_file(&sock_path);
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

    // Listen for `portunus stop` commands over the Unix domain socket.
    let ipc_thread = {
        let stdin_ipc = Arc::clone(&stdin_handle);
        let signal_ipc = Arc::clone(&exited_signal);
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
                    let mut reader = BufReader::new(match stream.try_clone() {
                        Ok(s) => s,
                        Err(_) => continue,
                    });
                    let mut cmd = String::new();
                    if reader.read_line(&mut cmd).is_ok() && cmd.trim() == "stop" {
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

    let _ = fs::remove_file(&sock_path);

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
    let sock_path = dir.join(SOCKET_NAME);
    if !sock_path.exists() {
        bail!("No running server found in '{}'.", dir.display());
    }

    let mut stream = match UnixStream::connect(&sock_path) {
        Ok(s) => s,
        Err(err) if err.kind() == ErrorKind::ConnectionRefused => {
            let _ = fs::remove_file(&sock_path);
            bail!(
                "No running server found in '{}' (removed stale socket).",
                dir.display()
            );
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "Failed to connect to running server at '{}'",
                    sock_path.display()
                )
            });
        }
    };

    let timeout = Duration::from_secs(STOP_TIMEOUT_SECS);
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;

    stream
        .write_all(b"stop\n")
        .context("Failed to send stop command to server")?;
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
    fn check_java_succeeds_in_test_env() {
        // OpenJDK is installed in this environment
        assert!(check_java().is_ok());
    }
}
