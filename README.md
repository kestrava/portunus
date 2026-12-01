# Portunus

**Portunus** is a self-hosted game server manager that installs with one command, runs your worlds in rootless containers, and lets them sleep when nobody's online and wake up the moment a friend joins.

Currently in early development, **Portunus** can run a background daemon that downloads, starts, checks status, and gracefully stops PaperMC Minecraft servers.

## Usage

Requires rootless [Podman](https://podman.io/docs/installation) (no Java installation is needed on the host).

### Running the daemon manually

Start the daemon in one terminal (it listens on `$XDG_RUNTIME_DIR/portunus/portunus.sock` and serves a local web UI on `http://127.0.0.1:8080`, configurable with `--web-port`). Sleep-to-zero mode is enabled by default: while stopped, it listens on port 25565 and wakes the server when a player joins, and auto-stops after `--idle-minutes` (default: `10`) with 0 players. Pass `--no-sleep` to disable sleep-to-zero mode (replacing the old `--sleep` flag):

```bash
portunus daemon --dir ./server
```

Then manage the server from the web UI at `http://127.0.0.1:8080` or from another terminal:

```bash
# Check server status (stopped, starting, running, stopping)
portunus status

# Download (if needed) and start the latest stable Paper server
portunus start

# Specify a Minecraft version
portunus start --mc-version 1.21.4

# Send a server console command (watch daemon logs / journalctl for output)
portunus console whitelist add Steve
portunus console say hello

# Gracefully stop the running server
portunus stop
```

### Running as a systemd user service (recommended)

Install the `portunus` binary (for example, to `~/.local/bin/portunus`), adjust the `ExecStart` paths in `contrib/systemd/portunus.service` if needed, copy the unit file, and enable the user service:

```bash
mkdir -p ~/.config/systemd/user
cp contrib/systemd/portunus.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now portunus
```

To keep the user service running across reboots and while you are logged out, enable lingering for your user:

```bash
loginctl enable-linger "$USER"
```

You can then inspect logs with `journalctl --user -u portunus -f` and control the server with `portunus start`, `portunus status`, `portunus console <command>`, and `portunus stop`.
