# Portunus

**Portunus** is a self-hosted game server manager that installs with one command, runs your worlds in rootless containers, and lets them sleep when nobody's online and wake up the moment a friend joins.

Currently in early development, **Portunus** can download, start, and gracefully stop PaperMC Minecraft servers.

## Usage

Requires Java (Java 25 or newer for the latest PaperMC releases).

```bash
# Download (if needed) and start the latest stable Paper server in ./server
portunus start

# Specify a custom directory or Minecraft version
portunus start --dir ./my-server --mc-version 1.21.4

# Gracefully stop a running server
portunus stop
portunus stop --dir ./my-server
```
