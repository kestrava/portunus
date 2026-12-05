use std::ffi::OsStr;
use std::future::Future;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde_json::json;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

use crate::daemon::{DaemonController, ServerState};
use crate::safe_fs::{is_not_found_error, DirFd, MAX_CONFIG_FILE_BYTES};

pub const MAX_PACKET_SIZE: usize = 4096;
pub const MAX_STATUS_RESPONSE_SIZE: usize = 256 * 1024;
pub const READ_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_MAX_PLAYERS: u32 = 20;
pub const SLEEPING_MOTD: &str = "Sleeping - join to wake up";
pub const WAKING_MOTD: &str = "Waking up...";
pub const DISCONNECT_MESSAGE: &str = "Waking up - reconnect in about a minute";
pub const RESTORING_MESSAGE: &str = "Restoring a backup - try again shortly";
pub const BACKING_UP_DISCONNECT_MESSAGE: &str = "Backup in progress - try again shortly";

const MAX_SERVER_ADDR_CHARS: usize = 255;
const MAX_USERNAME_CHARS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextState {
    Status,
    Login,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakePacket {
    pub protocol_version: i32,
    pub server_address: String,
    pub server_port: u16,
    pub next_state: NextState,
}

pub fn write_varint(out: &mut Vec<u8>, value: i32) {
    let mut v = value as u32;
    loop {
        let mut byte = (v & 0x7F) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if v == 0 {
            break;
        }
    }
}

pub fn read_varint_slice(cursor: &mut &[u8]) -> Result<i32> {
    let mut value: u32 = 0;
    let mut position = 0;
    loop {
        if cursor.is_empty() {
            bail!("Unexpected EOF while reading VarInt");
        }
        let byte = cursor[0];
        *cursor = &cursor[1..];

        value |= u32::from(byte & 0x7F) << position;
        if (byte & 0x80) == 0 {
            return Ok(value as i32);
        }
        position += 7;
        if position >= 32 {
            bail!("VarInt is too big");
        }
    }
}

pub fn write_mc_string(out: &mut Vec<u8>, s: &str) {
    write_varint(out, s.len() as i32);
    out.extend_from_slice(s.as_bytes());
}

pub fn read_mc_string(cursor: &mut &[u8], max_chars: usize) -> Result<String> {
    let len = read_varint_slice(cursor)?;
    if len < 0 {
        bail!("Negative string length: {len}");
    }
    let len = len as usize;
    if len > max_chars * 4 {
        bail!("String byte length {len} exceeds maximum allowed for {max_chars} chars");
    }
    if cursor.len() < len {
        bail!("Unexpected EOF while reading string of length {len}");
    }
    let (bytes, rest) = cursor.split_at(len);
    *cursor = rest;

    let s = std::str::from_utf8(bytes).context("String is not valid UTF-8")?;
    if s.chars().count() > max_chars {
        bail!("String character count exceeds {max_chars}");
    }
    Ok(s.to_string())
}

pub fn read_u16_be(cursor: &mut &[u8]) -> Result<u16> {
    if cursor.len() < 2 {
        bail!("Unexpected EOF while reading u16");
    }
    let (bytes, rest) = cursor.split_at(2);
    *cursor = rest;
    Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
}

pub fn read_i64_be(cursor: &mut &[u8]) -> Result<i64> {
    if cursor.len() < 8 {
        bail!("Unexpected EOF while reading i64");
    }
    let (bytes, rest) = cursor.split_at(8);
    *cursor = rest;
    Ok(i64::from_be_bytes(bytes.try_into().expect("8 bytes")))
}

pub fn build_packet(packet_id: i32, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(5 + payload.len());
    write_varint(&mut body, packet_id);
    body.extend_from_slice(payload);

    let mut frame = Vec::with_capacity(5 + body.len());
    write_varint(&mut frame, body.len() as i32);
    frame.extend_from_slice(&body);
    frame
}

pub fn parse_handshake(packet: &[u8]) -> Result<HandshakePacket> {
    let mut cursor = packet;
    let packet_id = read_varint_slice(&mut cursor)?;
    if packet_id != 0x00 {
        bail!("Expected handshake packet ID 0x00, got 0x{packet_id:02x}");
    }

    let protocol_version = read_varint_slice(&mut cursor)?;
    let server_address = read_mc_string(&mut cursor, MAX_SERVER_ADDR_CHARS)?;
    let server_port = read_u16_be(&mut cursor)?;
    let next_state_raw = read_varint_slice(&mut cursor)?;
    let next_state = match next_state_raw {
        1 => NextState::Status,
        2 => NextState::Login,
        other => bail!("Unsupported handshake next state: {other}"),
    };

    if !cursor.is_empty() {
        bail!("Unexpected trailing bytes ({}) in handshake", cursor.len());
    }

    Ok(HandshakePacket {
        protocol_version,
        server_address,
        server_port,
        next_state,
    })
}

pub fn parse_status_request(packet: &[u8]) -> Result<()> {
    let mut cursor = packet;
    let packet_id = read_varint_slice(&mut cursor)?;
    if packet_id != 0x00 {
        bail!("Expected status request packet ID 0x00, got 0x{packet_id:02x}");
    }
    if !cursor.is_empty() {
        bail!(
            "Unexpected trailing bytes ({}) in status request",
            cursor.len()
        );
    }
    Ok(())
}

pub fn parse_ping_request(packet: &[u8]) -> Result<i64> {
    let mut cursor = packet;
    let packet_id = read_varint_slice(&mut cursor)?;
    if packet_id != 0x01 {
        bail!("Expected ping request packet ID 0x01, got 0x{packet_id:02x}");
    }
    let payload = read_i64_be(&mut cursor)?;
    if !cursor.is_empty() {
        bail!(
            "Unexpected trailing bytes ({}) in ping request",
            cursor.len()
        );
    }
    Ok(payload)
}

pub fn parse_login_start(packet: &[u8]) -> Result<String> {
    let mut cursor = packet;
    let packet_id = read_varint_slice(&mut cursor)?;
    if packet_id != 0x00 {
        bail!("Expected login start packet ID 0x00, got 0x{packet_id:02x}");
    }
    let username = read_mc_string(&mut cursor, MAX_USERNAME_CHARS)?;
    if username.is_empty() {
        bail!("Login start username cannot be empty");
    }
    Ok(username)
}

pub fn build_status_response_json(protocol_version: i32, max_players: u32, motd: &str) -> String {
    json!({
        "version": {
            "name": "Portunus",
            "protocol": protocol_version,
        },
        "players": {
            "max": max_players,
            "online": 0,
        },
        "description": {
            "text": motd,
        }
    })
    .to_string()
}

pub fn build_status_response(protocol_version: i32, max_players: u32, motd: &str) -> Vec<u8> {
    let json_str = build_status_response_json(protocol_version, max_players, motd);
    let mut payload = Vec::with_capacity(5 + json_str.len());
    write_mc_string(&mut payload, &json_str);
    build_packet(0x00, &payload)
}

pub fn build_pong_response(payload: i64) -> Vec<u8> {
    build_packet(0x01, &payload.to_be_bytes())
}

pub fn build_login_disconnect(reason: &str) -> Vec<u8> {
    let json_str = json!({ "text": reason }).to_string();
    let mut payload = Vec::with_capacity(5 + json_str.len());
    write_mc_string(&mut payload, &json_str);
    build_packet(0x00, &payload)
}

pub async fn read_packet<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_size: usize,
) -> Result<Option<Vec<u8>>> {
    let mut len_value: u32 = 0;
    let mut position = 0;
    let mut first_byte = true;

    loop {
        let mut byte_buf = [0u8; 1];
        let n = reader.read(&mut byte_buf).await?;
        if n == 0 {
            if first_byte {
                return Ok(None);
            }
            bail!("Unexpected EOF while reading packet length");
        }
        first_byte = false;

        let byte = byte_buf[0];
        len_value |= u32::from(byte & 0x7F) << position;
        if (byte & 0x80) == 0 {
            break;
        }
        position += 7;
        if position >= 32 {
            bail!("Packet length VarInt is too big");
        }
    }

    let len = len_value as i32;
    if len <= 0 {
        bail!("Packet length must be positive, got {len}");
    }
    let len = len as usize;
    if len > max_size {
        bail!("Packet size {len} exceeds maximum allowed ({max_size})");
    }

    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(Some(buf))
}

async fn read_packet_with_timeout<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_size: usize,
    timeout: Duration,
) -> Result<Option<Vec<u8>>> {
    tokio::time::timeout(timeout, read_packet(reader, max_size))
        .await
        .context("Timed out reading packet from client")?
}

pub fn read_max_players(dir: &Path) -> u32 {
    let dir_fd = match DirFd::open(dir) {
        Ok(fd) => fd,
        Err(err) => {
            if !is_not_found_error(&err) {
                eprintln!(
                    "Warning: failed to inspect server directory '{}': {err:#}",
                    dir.display()
                );
            }
            return DEFAULT_MAX_PLAYERS;
        }
    };

    let contents = match dir_fd
        .read_regular_to_string_capped(OsStr::new("server.properties"), MAX_CONFIG_FILE_BYTES)
    {
        Ok(Some(contents)) => contents,
        Ok(None) => return DEFAULT_MAX_PLAYERS,
        Err(err) => {
            eprintln!(
                "Warning: ignoring server.properties in '{}': {err:#}",
                dir.display()
            );
            return DEFAULT_MAX_PLAYERS;
        }
    };

    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            if key.trim() == "max-players" {
                if let Ok(parsed) = value.trim().parse::<u32>() {
                    return parsed;
                }
            }
        }
    }

    DEFAULT_MAX_PLAYERS
}

pub type PingFuture = Pin<Box<dyn Future<Output = Result<u32>> + Send>>;

pub trait PlayerCountPinger: Send + Sync {
    fn ping_online_players(&self, addr: SocketAddr) -> PingFuture;
}

pub struct MinecraftStatusPinger;

impl PlayerCountPinger for MinecraftStatusPinger {
    fn ping_online_players(&self, addr: SocketAddr) -> PingFuture {
        Box::pin(query_online_players(addr))
    }
}

pub async fn query_online_players(addr: SocketAddr) -> Result<u32> {
    let mut stream = tokio::time::timeout(READ_TIMEOUT, TcpStream::connect(addr))
        .await
        .context("Timed out connecting to Minecraft server for status ping")?
        .with_context(|| format!("Failed to connect to Minecraft server at {addr}"))?;

    let mut handshake_payload = Vec::new();
    write_varint(&mut handshake_payload, -1);
    write_mc_string(&mut handshake_payload, &addr.ip().to_string());
    handshake_payload.extend_from_slice(&addr.port().to_be_bytes());
    write_varint(&mut handshake_payload, 1);

    let handshake = build_packet(0x00, &handshake_payload);
    let status_req = build_packet(0x00, &[]);

    tokio::time::timeout(READ_TIMEOUT, async {
        stream.write_all(&handshake).await?;
        stream.write_all(&status_req).await?;
        stream.flush().await?;
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("Timed out sending status ping to Minecraft server")??;

    let Some(resp_bytes) =
        read_packet_with_timeout(&mut stream, MAX_STATUS_RESPONSE_SIZE, READ_TIMEOUT).await?
    else {
        bail!("Minecraft server closed connection before sending status response");
    };

    let mut cursor = resp_bytes.as_slice();
    let packet_id = read_varint_slice(&mut cursor)?;
    if packet_id != 0x00 {
        bail!("Expected status response packet ID 0x00, got 0x{packet_id:02x}");
    }
    let json_str = read_mc_string(&mut cursor, MAX_STATUS_RESPONSE_SIZE)?;
    let parsed: serde_json::Value =
        serde_json::from_str(&json_str).context("Failed to parse status response JSON")?;
    let online = parsed["players"]["online"]
        .as_u64()
        .context("Status response JSON missing players.online")?;
    u32::try_from(online).context("players.online exceeds u32 range")
}

pub async fn handle_connection<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    controller: Arc<DaemonController>,
) -> Result<()> {
    let Some(handshake_bytes) =
        read_packet_with_timeout(&mut stream, MAX_PACKET_SIZE, READ_TIMEOUT).await?
    else {
        return Ok(());
    };
    let handshake = parse_handshake(&handshake_bytes)?;

    match handshake.next_state {
        NextState::Status => {
            let Some(status_bytes) =
                read_packet_with_timeout(&mut stream, MAX_PACKET_SIZE, READ_TIMEOUT).await?
            else {
                return Ok(());
            };
            parse_status_request(&status_bytes)?;

            let status = controller.status();
            let motd = if status.restoring {
                RESTORING_MESSAGE
            } else if status.status == ServerState::Starting {
                WAKING_MOTD
            } else {
                SLEEPING_MOTD
            };
            let max_players = controller.max_players().await;
            let response = build_status_response(handshake.protocol_version, max_players, motd);
            stream.write_all(&response).await?;
            stream.flush().await?;

            if let Ok(Some(ping_bytes)) =
                read_packet_with_timeout(&mut stream, MAX_PACKET_SIZE, READ_TIMEOUT).await
            {
                if let Ok(payload) = parse_ping_request(&ping_bytes) {
                    let pong = build_pong_response(payload);
                    stream.write_all(&pong).await?;
                    stream.flush().await?;
                }
            }
        }
        NextState::Login => {
            let Some(login_bytes) =
                read_packet_with_timeout(&mut stream, MAX_PACKET_SIZE, READ_TIMEOUT).await?
            else {
                return Ok(());
            };
            let _ = parse_login_start(&login_bytes)?;

            let status = controller.status();
            if status.restoring {
                let disconnect = build_login_disconnect(RESTORING_MESSAGE);
                stream.write_all(&disconnect).await?;
                stream.flush().await?;
                println!("A player tried to join while restoring a backup.");
                return Ok(());
            }
            if status.backing_up {
                let disconnect = build_login_disconnect(BACKING_UP_DISCONNECT_MESSAGE);
                stream.write_all(&disconnect).await?;
                stream.flush().await?;
                println!("A player tried to join while a backup is in progress.");
                return Ok(());
            }

            let disconnect = build_login_disconnect(DISCONNECT_MESSAGE);
            stream.write_all(&disconnect).await?;
            stream.flush().await?;

            match controller.start(None) {
                Ok(_) => {
                    println!("A player joined while server was sleeping; starting server...");
                }
                Err(_) => {
                    println!("A player tried to join while server is already waking up.");
                }
            }
        }
    }

    Ok(())
}

pub struct ActiveSleepListener {
    stop_tx: Option<oneshot::Sender<()>>,
    stopped_rx: oneshot::Receiver<()>,
    #[cfg(test)]
    local_addr: SocketAddr,
}

impl ActiveSleepListener {
    #[cfg(test)]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn stop(mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.stopped_rx.await;
    }
}

pub async fn bind_sleep_listener_with_retry(
    addr: SocketAddr,
    max_attempts: usize,
    retry_delay: Duration,
) -> Result<TcpListener> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match TcpListener::bind(addr).await {
            Ok(listener) => return Ok(listener),
            Err(err) if err.kind() == ErrorKind::AddrInUse && attempt < max_attempts => {
                tokio::time::sleep(retry_delay).await;
            }
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("Failed to bind sleep listener on {addr}"));
            }
        }
    }
}

pub fn spawn_sleep_listener(
    listener: TcpListener,
    controller: Arc<DaemonController>,
) -> Result<ActiveSleepListener> {
    #[cfg(test)]
    let local_addr = listener
        .local_addr()
        .context("Failed to read sleep listener local address")?;
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let (stopped_tx, stopped_rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => {
                    break;
                }
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, _peer)) => {
                            let ctrl = Arc::clone(&controller);
                            tokio::spawn(async move {
                                handle_tcp_client(stream, ctrl).await;
                            });
                        }
                        Err(err) => {
                            eprintln!("Sleep listener accept error: {err}");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        }

        drop(listener);
        let _ = stopped_tx.send(());
    });

    Ok(ActiveSleepListener {
        stop_tx: Some(stop_tx),
        stopped_rx,
        #[cfg(test)]
        local_addr,
    })
}

async fn handle_tcp_client(stream: TcpStream, controller: Arc<DaemonController>) {
    if let Err(_err) = handle_connection(stream, controller).await {
        // Malformed, oversized, or timed-out packets are rejected without crashing.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    use tokio::io::AsyncWriteExt;
    use tokio::sync::Notify;

    use crate::container::{
        CommandOutput, CommandRunner, CommandStatus, ContainerRunConfig, ContainerRuntime,
        PodmanRuntime, ServerProcess, ServerStopSender, DEFAULT_JAVA_IMAGE, MINECRAFT_PORT,
    };
    use crate::server::{PreparedServer, ServerPreparer};

    fn make_handshake_packet(protocol: i32, addr: &str, port: u16, next_state: i32) -> Vec<u8> {
        let mut payload = Vec::new();
        write_varint(&mut payload, protocol);
        write_mc_string(&mut payload, addr);
        payload.extend_from_slice(&port.to_be_bytes());
        write_varint(&mut payload, next_state);
        build_packet(0x00, &payload)
    }

    fn make_login_start_packet(username: &str, with_uuid: bool) -> Vec<u8> {
        let mut payload = Vec::new();
        write_mc_string(&mut payload, username);
        if with_uuid {
            payload.extend_from_slice(&[0u8; 16]);
        }
        build_packet(0x00, &payload)
    }

    #[test]
    fn varint_roundtrip_and_rejects_oversized() {
        for val in [0, 1, 127, 128, 255, 767, 25565, 2_097_151, -1] {
            let mut buf = Vec::new();
            write_varint(&mut buf, val);
            let mut slice = buf.as_slice();
            let decoded = read_varint_slice(&mut slice).unwrap();
            assert_eq!(decoded, val);
            assert!(slice.is_empty());
        }

        // 6 bytes with continuation bits set -> too big.
        let bad = [0x80, 0x80, 0x80, 0x80, 0x80, 0x01];
        let mut slice = bad.as_slice();
        assert!(read_varint_slice(&mut slice).is_err());
    }

    #[test]
    fn parses_handshake_for_status_and_login() {
        let status_frame = make_handshake_packet(769, "play.example.com", 25565, 1);
        let mut cursor = status_frame.as_slice();
        let len = read_varint_slice(&mut cursor).unwrap() as usize;
        assert_eq!(len, cursor.len());
        let parsed = parse_handshake(cursor).unwrap();
        assert_eq!(parsed.protocol_version, 769);
        assert_eq!(parsed.server_address, "play.example.com");
        assert_eq!(parsed.server_port, 25565);
        assert_eq!(parsed.next_state, NextState::Status);

        let login_frame = make_handshake_packet(769, "localhost", 25565, 2);
        let mut cursor = login_frame.as_slice();
        let _ = read_varint_slice(&mut cursor).unwrap();
        let parsed = parse_handshake(cursor).unwrap();
        assert_eq!(parsed.next_state, NextState::Login);
    }

    #[test]
    fn rejects_malformed_handshakes_and_status_packets() {
        // Unsupported next state (3)
        let bad_state = make_handshake_packet(769, "localhost", 25565, 3);
        let mut cursor = bad_state.as_slice();
        let _ = read_varint_slice(&mut cursor).unwrap();
        assert!(parse_handshake(cursor).is_err());

        // Wrong packet ID (0x01 instead of 0x00)
        let wrong_id = build_packet(0x01, &[]);
        let mut cursor = wrong_id.as_slice();
        let _ = read_varint_slice(&mut cursor).unwrap();
        assert!(parse_handshake(cursor).is_err());
        assert!(parse_status_request(cursor).is_err());

        // Trailing bytes in status request
        let bad_status = build_packet(0x00, &[0x42]);
        let mut cursor = bad_status.as_slice();
        let _ = read_varint_slice(&mut cursor).unwrap();
        assert!(parse_status_request(cursor).is_err());
    }

    #[test]
    fn builds_status_response_and_login_disconnect_packets() {
        let resp_frame = build_status_response(769, 32, SLEEPING_MOTD);
        let mut cursor = resp_frame.as_slice();
        let pkt_len = read_varint_slice(&mut cursor).unwrap() as usize;
        assert_eq!(pkt_len, cursor.len());
        let pkt_id = read_varint_slice(&mut cursor).unwrap();
        assert_eq!(pkt_id, 0x00);
        let json_str = read_mc_string(&mut cursor, 32767).unwrap();
        assert!(cursor.is_empty());

        let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
        assert_eq!(parsed["version"]["protocol"], 769);
        assert_eq!(parsed["players"]["online"], 0);
        assert_eq!(parsed["players"]["max"], 32);
        assert_eq!(parsed["description"]["text"], SLEEPING_MOTD);

        let disc_frame = build_login_disconnect(DISCONNECT_MESSAGE);
        let mut cursor = disc_frame.as_slice();
        let pkt_len = read_varint_slice(&mut cursor).unwrap() as usize;
        assert_eq!(pkt_len, cursor.len());
        let pkt_id = read_varint_slice(&mut cursor).unwrap();
        assert_eq!(pkt_id, 0x00);
        let disc_json = read_mc_string(&mut cursor, 32767).unwrap();
        let parsed_disc: serde_json::Value = serde_json::from_str(&disc_json).unwrap();
        assert_eq!(parsed_disc["text"], DISCONNECT_MESSAGE);
    }

    #[test]
    fn read_max_players_parses_server_properties_and_defaults() {
        let tmp = std::env::temp_dir().join(format!("portunus-props-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        // Missing file -> default 20
        assert_eq!(read_max_players(&tmp), DEFAULT_MAX_PLAYERS);

        // Present in server.properties
        fs::write(
            tmp.join("server.properties"),
            "#Minecraft server properties\nmotd=Hello\nmax-players=42\n",
        )
        .unwrap();
        assert_eq!(read_max_players(&tmp), 42);

        // Invalid value -> default 20
        fs::write(tmp.join("server.properties"), "max-players=abc\n").unwrap();
        assert_eq!(read_max_players(&tmp), DEFAULT_MAX_PLAYERS);

        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn read_packet_rejects_oversized_and_zero_length_packets() {
        let mut oversized = Vec::new();
        write_varint(&mut oversized, (MAX_PACKET_SIZE + 1) as i32);
        let mut cursor = std::io::Cursor::new(oversized);
        let err = read_packet(&mut cursor, MAX_PACKET_SIZE).await.unwrap_err();
        assert!(err.to_string().contains("exceeds maximum allowed"));

        let mut zero_len = Vec::new();
        write_varint(&mut zero_len, 0);
        let mut cursor = std::io::Cursor::new(zero_len);
        let err = read_packet(&mut cursor, MAX_PACKET_SIZE).await.unwrap_err();
        assert!(err.to_string().contains("must be positive"));
    }

    struct SleepTestStopSender {
        exit_notify: Arc<Notify>,
    }

    impl ServerStopSender for SleepTestStopSender {
        fn send_stop(&self) -> Result<()> {
            self.exit_notify.notify_waiters();
            Ok(())
        }

        fn send_command(&self, _command: &str) -> Result<()> {
            Ok(())
        }
    }

    struct SleepTestProcess {
        stop_sender: Option<Box<dyn ServerStopSender>>,
        exit_notify: Arc<Notify>,
    }

    impl ServerProcess for SleepTestProcess {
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

    struct SleepTestRunner {
        spawned: Arc<AtomicBool>,
        spawn_notify: Arc<Notify>,
        exit_notify: Arc<Notify>,
    }

    impl CommandRunner for SleepTestRunner {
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
            self.spawned.store(true, Ordering::SeqCst);
            self.spawn_notify.notify_waiters();
            Ok(Box::new(SleepTestProcess {
                stop_sender: Some(Box::new(SleepTestStopSender {
                    exit_notify: Arc::clone(&self.exit_notify),
                })),
                exit_notify: Arc::clone(&self.exit_notify),
            }))
        }
    }

    struct SleepTestPreparer {
        gate: Arc<Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
    }

    impl ServerPreparer for SleepTestPreparer {
        fn prepare(
            &self,
            dir: &Path,
            _mc_version: Option<&str>,
            _runtime: &dyn ContainerRuntime,
        ) -> Result<PreparedServer> {
            if let Some(rx) = self.gate.lock().unwrap().take() {
                let _ = rx.recv();
            }
            Ok(PreparedServer {
                mc_version: "26.3".to_string(),
                build_id: 270,
                container_config: ContainerRunConfig {
                    container_name: "portunus-sleep-test".to_string(),
                    host_dir: dir.to_path_buf(),
                    image: DEFAULT_JAVA_IMAGE.to_string(),
                    jar_name: "paper-26.3-270.jar".to_string(),
                    port: MINECRAFT_PORT,
                },
            })
        }
    }

    async fn send_status_ping(addr: SocketAddr, protocol: i32) -> (serde_json::Value, i64) {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(&make_handshake_packet(protocol, "localhost", 25565, 1))
            .await
            .unwrap();
        stream.write_all(&build_packet(0x00, &[])).await.unwrap();
        stream.flush().await.unwrap();

        let resp_pkt = read_packet(&mut stream, 65536).await.unwrap().unwrap();
        let mut cursor = resp_pkt.as_slice();
        let id = read_varint_slice(&mut cursor).unwrap();
        assert_eq!(id, 0x00);
        let json_str = read_mc_string(&mut cursor, 32767).unwrap();
        let status_json: serde_json::Value = serde_json::from_str(&json_str).unwrap();

        let ping_ts = 123456789i64;
        stream
            .write_all(&build_packet(0x01, &ping_ts.to_be_bytes()))
            .await
            .unwrap();
        stream.flush().await.unwrap();

        let pong_pkt = read_packet(&mut stream, 65536).await.unwrap().unwrap();
        let pong_ts = parse_ping_request(&pong_pkt).unwrap();
        (status_json, pong_ts)
    }

    #[tokio::test]
    async fn sleep_listener_handles_ping_waking_state_login_disconnect_and_rebind() {
        let tmp = std::env::temp_dir().join(format!("portunus-sleep-e2e-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        fs::write(tmp.join("server.properties"), "max-players=15\n").unwrap();

        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        let spawned = Arc::new(AtomicBool::new(false));
        let spawn_notify = Arc::new(Notify::new());
        let exit_notify = Arc::new(Notify::new());

        let runner = SleepTestRunner {
            spawned: Arc::clone(&spawned),
            spawn_notify: Arc::clone(&spawn_notify),
            exit_notify: Arc::clone(&exit_notify),
        };

        let controller = Arc::new(DaemonController::new_with_sleep(
            tmp.clone(),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(SleepTestPreparer {
                gate: Arc::new(Mutex::new(Some(gate_rx))),
            }),
            Duration::from_secs(5),
            Some("127.0.0.1:0".parse().unwrap()),
            None,
        ));

        controller.ensure_sleep_listener().await.unwrap();
        let addr = controller.sleep_local_addr().unwrap();
        assert!(controller.status().sleeping);

        // 1. Server list ping while stopped.
        let (json, pong_ts) = send_status_ping(addr, 769).await;
        assert_eq!(json["description"]["text"], SLEEPING_MOTD);
        assert_eq!(json["players"]["online"], 0);
        assert_eq!(json["players"]["max"], 15);
        assert_eq!(json["version"]["protocol"], 769);
        assert_eq!(pong_ts, 123456789);

        // 2. Malformed & oversized packets do not crash the listener.
        {
            let mut bad_stream = TcpStream::connect(addr).await.unwrap();
            let mut oversized = Vec::new();
            write_varint(&mut oversized, 99999);
            bad_stream.write_all(&oversized).await.unwrap();
            bad_stream.flush().await.unwrap();
        }
        {
            let mut garbage_stream = TcpStream::connect(addr).await.unwrap();
            garbage_stream
                .write_all(&[0x03, 0x99, 0x99, 0x99])
                .await
                .unwrap();
            garbage_stream.flush().await.unwrap();
        }

        // 3. Join attempt (Login Start) -> disconnect + starts server.
        {
            let mut login_stream = TcpStream::connect(addr).await.unwrap();
            login_stream
                .write_all(&make_handshake_packet(769, "localhost", 25565, 2))
                .await
                .unwrap();
            login_stream
                .write_all(&make_login_start_packet("Steve", true))
                .await
                .unwrap();
            login_stream.flush().await.unwrap();

            let disc_pkt = read_packet(&mut login_stream, 65536)
                .await
                .unwrap()
                .unwrap();
            let mut cursor = disc_pkt.as_slice();
            assert_eq!(read_varint_slice(&mut cursor).unwrap(), 0x00);
            let disc_json: serde_json::Value =
                serde_json::from_str(&read_mc_string(&mut cursor, 32767).unwrap()).unwrap();
            assert_eq!(disc_json["text"], DISCONNECT_MESSAGE);
        }

        // 4. While preparing (`Starting`), ping returns "Waking up...".
        assert_eq!(controller.status().status, ServerState::Starting);
        let (waking_json, _) = send_status_ping(addr, 769).await;
        assert_eq!(waking_json["description"]["text"], WAKING_MOTD);

        // Release prepare gate so start proceeds to spawn_server (releasing port first).
        gate_tx.send(()).unwrap();
        spawn_notify.notified().await;
        assert!(spawned.load(Ordering::SeqCst));
        for _ in 0..50 {
            if controller.status().status == ServerState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(controller.status().status, ServerState::Running);
        assert!(!controller.status().sleeping);
        assert!(controller.sleep_local_addr().is_none());

        // 5. Stop the server -> sleep listener re-binds automatically.
        controller.stop().unwrap();
        for _ in 0..50 {
            if controller.status().status == ServerState::Stopped && controller.status().sleeping {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(controller.status().status, ServerState::Stopped);
        assert!(controller.status().sleeping);

        let new_addr = controller.sleep_local_addr().unwrap();
        let (rebound_json, _) = send_status_ping(new_addr, 769).await;
        assert_eq!(rebound_json["description"]["text"], SLEEPING_MOTD);

        controller.shutdown().await;
        assert!(!controller.status().sleeping);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn query_online_players_parses_status_response_and_errors_when_closed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let hs = read_packet(&mut stream, MAX_PACKET_SIZE)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(parse_handshake(&hs).unwrap().next_state, NextState::Status);
            let req = read_packet(&mut stream, MAX_PACKET_SIZE)
                .await
                .unwrap()
                .unwrap();
            parse_status_request(&req).unwrap();

            let json_str = json!({
                "version": { "name": "Paper", "protocol": 769 },
                "players": { "max": 20, "online": 3 },
                "description": { "text": "A Minecraft Server" }
            })
            .to_string();
            let mut payload = Vec::new();
            write_mc_string(&mut payload, &json_str);
            stream
                .write_all(&build_packet(0x00, &payload))
                .await
                .unwrap();
            stream.flush().await.unwrap();
        });

        let count = query_online_players(addr).await.unwrap();
        assert_eq!(count, 3);
        server.await.unwrap();

        // Port is now closed; query_online_players should return Err.
        assert!(query_online_players(addr).await.is_err());
    }

    #[tokio::test]
    async fn sleep_listener_refuses_wake_and_shows_restoring_message_while_restoring() {
        let tmp =
            std::env::temp_dir().join(format!("portunus-sleep-restore-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        let spawned = Arc::new(AtomicBool::new(false));
        let runner = SleepTestRunner {
            spawned: Arc::clone(&spawned),
            spawn_notify: Arc::new(Notify::new()),
            exit_notify: Arc::new(Notify::new()),
        };

        let controller = Arc::new(DaemonController::new_with_sleep(
            tmp.clone(),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(SleepTestPreparer {
                gate: Arc::new(Mutex::new(None)),
            }),
            Duration::from_secs(5),
            Some("127.0.0.1:0".parse().unwrap()),
            None,
        ));

        controller.ensure_sleep_listener().await.unwrap();
        let addr = controller.sleep_local_addr().unwrap();

        controller.set_restoring_for_test(true);

        // Status ping sees RESTORING_MESSAGE.
        let (json, _) = send_status_ping(addr, 769).await;
        assert_eq!(json["description"]["text"], RESTORING_MESSAGE);

        // Login attempt sees RESTORING_MESSAGE and does not wake server.
        {
            let mut login_stream = TcpStream::connect(addr).await.unwrap();
            login_stream
                .write_all(&make_handshake_packet(769, "localhost", 25565, 2))
                .await
                .unwrap();
            login_stream
                .write_all(&make_login_start_packet("Steve", true))
                .await
                .unwrap();
            login_stream.flush().await.unwrap();

            let disc_pkt = read_packet(&mut login_stream, 65536)
                .await
                .unwrap()
                .unwrap();
            let mut cursor = disc_pkt.as_slice();
            assert_eq!(read_varint_slice(&mut cursor).unwrap(), 0x00);
            let disc_json: serde_json::Value =
                serde_json::from_str(&read_mc_string(&mut cursor, 32767).unwrap()).unwrap();
            assert_eq!(disc_json["text"], RESTORING_MESSAGE);
        }

        assert_eq!(controller.status().status, ServerState::Stopped);
        assert!(!spawned.load(Ordering::SeqCst));
        assert!(controller.start(None).is_err());

        controller.set_restoring_for_test(false);
        controller.shutdown().await;
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn read_max_players_does_not_follow_symlink() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "portunus-props-symlink-{}-{nanos}",
            std::process::id()
        ));
        let server_dir = root.join("server");
        let outside = root.join("outside.properties");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&server_dir).unwrap();
        fs::write(&outside, "max-players=99\n").unwrap();
        std::os::unix::fs::symlink(&outside, server_dir.join("server.properties")).unwrap();

        assert_eq!(read_max_players(&server_dir), DEFAULT_MAX_PLAYERS);

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn read_max_players_caps_oversized_file() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("portunus-props-big-{}-{nanos}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        let mut content = b"max-players=55\n".to_vec();
        content.resize(MAX_CONFIG_FILE_BYTES + 1024, b'a');
        fs::write(root.join("server.properties"), content).unwrap();
        assert_eq!(read_max_players(&root), DEFAULT_MAX_PLAYERS);

        let _ = fs::remove_file(root.join("server.properties"));
        if Path::new("/dev/zero").exists() {
            std::os::unix::fs::symlink("/dev/zero", root.join("server.properties")).unwrap();
            assert_eq!(read_max_players(&root), DEFAULT_MAX_PLAYERS);
        }

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn read_max_players_does_not_hang_on_fifo() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "portunus-props-fifo-{}-{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        let dir_fd = DirFd::open(&root).unwrap();
        rustix::fs::mkfifoat(
            dir_fd.as_borrowed_fd(),
            "server.properties",
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        )
        .unwrap();
        drop(dir_fd);

        let (tx, rx) = std::sync::mpsc::channel();
        let root_clone = root.clone();
        std::thread::spawn(move || {
            let _ = tx.send(read_max_players(&root_clone));
        });

        let val = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("read_max_players hung on FIFO");
        assert_eq!(val, DEFAULT_MAX_PLAYERS);

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn sleep_listener_status_ping_stays_responsive_with_fifo_properties() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let tmp = std::env::temp_dir().join(format!(
            "portunus-sleep-fifo-{}-{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        let dir_fd = DirFd::open(&tmp).unwrap();
        rustix::fs::mkfifoat(
            dir_fd.as_borrowed_fd(),
            "server.properties",
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        )
        .unwrap();
        drop(dir_fd);

        let spawned = Arc::new(AtomicBool::new(false));
        let runner = SleepTestRunner {
            spawned,
            spawn_notify: Arc::new(Notify::new()),
            exit_notify: Arc::new(Notify::new()),
        };

        let controller = Arc::new(DaemonController::new_with_sleep(
            tmp.clone(),
            Arc::new(PodmanRuntime::new(runner)),
            Arc::new(SleepTestPreparer {
                gate: Arc::new(Mutex::new(None)),
            }),
            Duration::from_secs(5),
            Some("127.0.0.1:0".parse().unwrap()),
            None,
        ));

        tokio::time::timeout(Duration::from_secs(2), controller.ensure_sleep_listener())
            .await
            .expect("ensure_sleep_listener timed out on FIFO")
            .unwrap();

        let addr = controller.sleep_local_addr().unwrap();
        let (json, _) = tokio::time::timeout(Duration::from_secs(2), send_status_ping(addr, 769))
            .await
            .expect("status ping timed out on FIFO");
        assert_eq!(json["players"]["max"], DEFAULT_MAX_PLAYERS);

        controller.shutdown().await;
        let _ = fs::remove_dir_all(&tmp);
    }
}
