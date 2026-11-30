# Portunus

**Portunus** is a self-hosted game server manager that installs with one command, runs your worlds in rootless containers, and lets them sleep when nobody's online and wake up the moment a friend joins.

Currently in early development, **Portunus** can run a background daemon that downloads, starts, checks status, and gracefully stops PaperMC Minecraft servers.

## Usage

Requires rootless [Podman](https://podman.io/docs/installation) (no Java installation is needed on the host).

### Running the daemon manually

Start the daemon in one terminal (it listens on `$XDG_RUNTIME_DIR/portunus/portunus.sock` and serves a local web UI on `http://127.0.0.1:8080`, configurable with `--web-port`, and starts no server until requested):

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

Install the `portunus` binary (for example, to `~/.local/bin/portunus`), copy the unit file, and enable the user service:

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

You can then inspect logs with `journalctl --user -u portunus -f` and control the server with `portunus start`, `portunus status`, and `portunus stop`.
