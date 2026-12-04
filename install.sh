#!/bin/sh
set -eu

REPO="kestrava/portunus"
INSTALL_BIN="${HOME}/.local/bin/portunus"
UNIT_DIR="${HOME}/.config/systemd/user"
UNIT_FILE="${UNIT_DIR}/portunus.service"
DATA_DIR="${HOME}/portunus"
SERVER_DIR="${DATA_DIR}/server"
BACKUP_DIR="${DATA_DIR}/backups"

UNINSTALL=0
DELETE_DATA=0
ASSUME_YES=0
VERSION="${PORTUNUS_VERSION:-}"
TMP_DIR=""

info() {
    printf '==> %s\n' "$*"
}

warn() {
    printf 'WARNING: %s\n' "$*" >&2
}

err() {
    printf 'ERROR: %s\n' "$*" >&2
}

die() {
    err "$*"
    exit 1
}

cleanup() {
    if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
        rm -rf "$TMP_DIR"
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

usage() {
    cat <<'EOF'
Portunus installer for Debian and Ubuntu

Usage:
  install.sh [OPTIONS]

Options:
  --version <tag>   Install a specific release tag (e.g. v0.1.0). Defaults to latest.
  --uninstall       Stop/disable the systemd user service and remove the unit and binary.
                    Keeps ~/portunus/server and ~/portunus/backups.
  --delete-data     With --uninstall, also delete ~/portunus/server and ~/portunus/backups
                    after confirmation.
  -y, --yes         Skip confirmation prompt when used with --uninstall --delete-data.
  -h, --help        Show this help message.
EOF
}

parse_args() {
    while [ "$#" -gt 0 ]; do
        case "$1" in
            --uninstall)
                UNINSTALL=1
                shift
                ;;
            --delete-data)
                DELETE_DATA=1
                shift
                ;;
            -y|--yes)
                ASSUME_YES=1
                shift
                ;;
            --version)
                [ "$#" -ge 2 ] || die "--version requires an argument"
                VERSION="$2"
                shift 2
                ;;
            -h|--help)
                usage
                exit 0
                ;;
            *)
                die "Unknown option: $1 (use --help for usage)"
                ;;
        esac
    done

    if [ "$DELETE_DATA" -eq 1 ] && [ "$UNINSTALL" -eq 0 ]; then
        die "--delete-data can only be used together with --uninstall"
    fi
}

ensure_systemd_env() {
    if [ -z "${XDG_RUNTIME_DIR:-}" ]; then
        uid=$(id -u)
        if [ -d "/run/user/${uid}" ]; then
            XDG_RUNTIME_DIR="/run/user/${uid}"
            export XDG_RUNTIME_DIR
        fi
    fi
    if [ -z "${DBUS_SESSION_BUS_ADDRESS:-}" ] && [ -n "${XDG_RUNTIME_DIR:-}" ] && [ -S "${XDG_RUNTIME_DIR}/bus" ]; then
        DBUS_SESSION_BUS_ADDRESS="unix:path=${XDG_RUNTIME_DIR}/bus"
        export DBUS_SESSION_BUS_ADDRESS
    fi
}

detect_target() {
    arch=$(uname -m)
    case "$arch" in
        x86_64|amd64)
            printf '%s\n' "x86_64-unknown-linux-gnu"
            ;;
        aarch64|arm64)
            printf '%s\n' "aarch64-unknown-linux-gnu"
            ;;
        *)
            die "Unsupported CPU architecture: ${arch}. Supported architectures: x86_64, aarch64."
            ;;
    esac
}

is_portunus_running() {
    if command -v systemctl >/dev/null 2>&1; then
        if systemctl --user is-active --quiet portunus.service 2>/dev/null; then
            return 0
        fi
    fi
    if command -v pgrep >/dev/null 2>&1; then
        if pgrep -u "$(id -u)" -x portunus >/dev/null 2>&1; then
            return 0
        fi
    fi
    return 1
}

check_port_free_or_portunus() {
    port="$1"
    portunus_active="$2"

    command -v ss >/dev/null 2>&1 || return 0

    listeners=$(ss -H -ltnp "sport = :${port}" 2>/dev/null || true)
    [ -n "$listeners" ] || return 0

    if [ "$portunus_active" -eq 0 ]; then
        die "Port ${port} is already in use by another process. Free port ${port} and re-run the installer."
    fi

    case "$listeners" in
        *"users:(("*)
            if [ "$port" -eq 8080 ]; then
                case "$listeners" in
                    *'"portunus"'*) return 0 ;;
                    *) die "Port 8080 is in use by another process (not Portunus)." ;;
                esac
            elif [ "$port" -eq 25565 ]; then
                case "$listeners" in
                    *'"portunus"'*|*'"pasta"'*|*'"slirp4netns"'*|*'"rootlessport"'*) return 0 ;;
                    *) die "Port 25565 is in use by another process (not Portunus)." ;;
                esac
            fi
            ;;
    esac
}

run_preflight() {
    if [ "$(id -u)" -eq 0 ]; then
        die "Do not run this installer as root. Run it as your normal user (sudo will be used where needed)."
    fi

    TARGET=$(detect_target)

    os_release_file="${PORTUNUS_OS_RELEASE:-/etc/os-release}"
    [ -r "$os_release_file" ] || die "Cannot read ${os_release_file} to verify OS."
    os_id=$(sed -n 's/^ID=//p' "$os_release_file" | head -n 1 | tr -d '"'\''')
    case "$os_id" in
        debian|ubuntu) ;;
        *)
            die "Unsupported OS '${os_id:-unknown}'. Portunus installer supports Debian and Ubuntu only."
            ;;
    esac

    cgroup_file="${PORTUNUS_CGROUP_CONTROLLERS:-/sys/fs/cgroup/cgroup.controllers}"
    [ -f "$cgroup_file" ] || die "cgroup v2 is required (missing ${cgroup_file}). Enable cgroup v2 on your host/VM and try again."

    systemd_run_dir="${PORTUNUS_SYSTEMD_RUN_DIR:-/run/systemd/system}"
    [ -d "$systemd_run_dir" ] || die "systemd is not running as PID 1 (missing ${systemd_run_dir}). A systemd user session is required."

    ensure_systemd_env
    portunus_active=0
    if is_portunus_running; then
        portunus_active=1
    fi
    check_port_free_or_portunus 8080 "$portunus_active"
    check_port_free_or_portunus 25565 "$portunus_active"

    if [ "${PORTUNUS_SKIP_SUDO_CHECK:-0}" -eq 0 ]; then
        command -v sudo >/dev/null 2>&1 || die "sudo is required but not installed. Install sudo and grant your user sudo access."
        sudo -v || die "sudo access is required to install packages and configure rootless Podman."
    fi
}

install_packages() {
    info "Installing required packages (podman, uidmap, dbus-user-session)..."
    sudo apt-get update -qq

    pkgs="podman uidmap dbus-user-session curl tar ca-certificates"
    has_net_pkg=0
    if apt-cache show slirp4netns >/dev/null 2>&1; then
        pkgs="${pkgs} slirp4netns"
        has_net_pkg=1
    fi
    if apt-cache show passt >/dev/null 2>&1; then
        pkgs="${pkgs} passt"
        has_net_pkg=1
    fi
    if [ "$has_net_pkg" -eq 0 ]; then
        warn "Neither slirp4netns nor passt was found in apt; rootless Podman networking may fail."
    fi

    # shellcheck disable=SC2086
    sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq $pkgs
}

configure_subids() {
    current_user=$(id -un)
    need_subuid=0
    need_subgid=0

    if ! grep -q "^${current_user}:" /etc/subuid 2>/dev/null; then
        need_subuid=1
    fi
    if ! grep -q "^${current_user}:" /etc/subgid 2>/dev/null; then
        need_subgid=1
    fi

    if [ "$need_subuid" -eq 0 ] && [ "$need_subgid" -eq 0 ]; then
        return 0
    fi

    info "Configuring /etc/subuid and /etc/subgid for rootless Podman..."
    next_start=$(awk -F: 'NF>=3 { end=$2+$3; if (end > max) max=end } END { if (max < 100000) max=100000; print max }' /etc/subuid /etc/subgid 2>/dev/null || printf '100000\n')
    next_end=$((next_start + 65536 - 1))

    if [ "$need_subuid" -eq 1 ]; then
        if ! sudo usermod --add-subuids "${next_start}-${next_end}" "$current_user" 2>/dev/null; then
            printf '%s:%s:65536\n' "$current_user" "$next_start" | sudo tee -a /etc/subuid >/dev/null
        fi
    fi
    if [ "$need_subgid" -eq 1 ]; then
        if ! sudo usermod --add-subgids "${next_start}-${next_end}" "$current_user" 2>/dev/null; then
            printf '%s:%s:65536\n' "$current_user" "$next_start" | sudo tee -a /etc/subgid >/dev/null
        fi
    fi
}

enable_linger_and_wait_systemd() {
    current_user=$(id -un)
    info "Enabling systemd linger for ${current_user}..."
    sudo loginctl enable-linger "$current_user"

    ensure_systemd_env
    if ! systemctl --user status >/dev/null 2>&1; then
        uid=$(id -u)
        sudo systemctl start "user@${uid}.service" >/dev/null 2>&1 || true
        tries=0
        while [ "$tries" -lt 10 ]; do
            ensure_systemd_env
            if systemctl --user status >/dev/null 2>&1; then
                break
            fi
            tries=$((tries + 1))
            sleep 1
        done
    fi

    if ! systemctl --user status >/dev/null 2>&1; then
        die "No active systemd --user session found. Try logging out and back in, then re-run this installer."
    fi
}

download_and_verify() {
    if [ -n "${PORTUNUS_DOWNLOAD_BASE:-}" ]; then
        base_url="$PORTUNUS_DOWNLOAD_BASE"
    elif [ -n "$VERSION" ]; then
        base_url="https://github.com/${REPO}/releases/download/${VERSION}"
    else
        base_url="https://github.com/${REPO}/releases/latest/download"
    fi

    archive="portunus-${TARGET}.tar.gz"
    TMP_DIR=$(mktemp -d)

    info "Downloading ${archive} and SHA256SUMS..."
    curl -fsSL "${base_url}/SHA256SUMS" -o "${TMP_DIR}/SHA256SUMS" || die "Failed to download SHA256SUMS from ${base_url}/SHA256SUMS"
    curl -fsSL "${base_url}/${archive}" -o "${TMP_DIR}/${archive}" || die "Failed to download ${archive} from ${base_url}/${archive}"

    expected_line=$(grep -E "[[:space:]](\./)?${archive}\$" "${TMP_DIR}/SHA256SUMS" | head -n 1 || true)
    [ -n "$expected_line" ] || die "Checksum entry for ${archive} not found in SHA256SUMS."

    expected_hash=$(printf '%s\n' "$expected_line" | awk '{print $1}')
    actual_hash=$(sha256sum "${TMP_DIR}/${archive}" | awk '{print $1}')
    if [ "$expected_hash" != "$actual_hash" ]; then
        die "SHA-256 checksum mismatch for ${archive}! Expected ${expected_hash}, got ${actual_hash}."
    fi
    info "SHA-256 checksum verified."

    tar -C "$TMP_DIR" -xzf "${TMP_DIR}/${archive}"
    [ -f "${TMP_DIR}/portunus" ] || die "Downloaded archive does not contain portunus binary."
}

install_binary_and_path() {
    mkdir -p "${HOME}/.local/bin"
    cp "${TMP_DIR}/portunus" "${INSTALL_BIN}.tmp.$$"
    chmod 755 "${INSTALL_BIN}.tmp.$$"
    mv -f "${INSTALL_BIN}.tmp.$$" "$INSTALL_BIN"
    info "Installed binary to ${INSTALL_BIN}"

    added_profile=0
    path_missing=0
    case ":${PATH}:" in
        *":${HOME}/.local/bin:"*) ;;
        *)
            path_missing=1
            profile="${HOME}/.profile"
            if ! grep -q '\.local/bin' "$profile" 2>/dev/null; then
                cat <<'EOF' >> "$profile"

# Added by Portunus installer
if [ -d "$HOME/.local/bin" ]; then
    PATH="$HOME/.local/bin:$PATH"
fi
EOF
                added_profile=1
            fi
            ;;
    esac
    PATH_MISSING="$path_missing"
    PATH_UPDATED="$added_profile"
}

write_unit_file() {
    mkdir -p "$UNIT_DIR" "$SERVER_DIR"
    if [ -f "${TMP_DIR}/portunus.service" ]; then
        cp "${TMP_DIR}/portunus.service" "$UNIT_FILE"
    else
        cat > "$UNIT_FILE" <<'EOF'
[Unit]
Description=Portunus Minecraft Server Daemon
After=network-online.target
Wants=network-online.target

[Service]
# Adjust the binary path and --dir path below to match your setup.
# Sleep-to-zero mode is enabled by default (10m idle timeout); pass --no-sleep or --idle-minutes <N> if needed.
# Nightly backups are enabled by default (04:00 local, keep 7 in sibling backups dir); pass --backup-at HH:MM, --no-auto-backup, --backup-keep <N>, or --backup-dir <PATH> if needed.
ExecStart=%h/.local/bin/portunus daemon --dir %h/portunus/server
KillMode=mixed
TimeoutStopSec=120
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
EOF
    fi
    info "Installed systemd user unit to ${UNIT_FILE}"
}

start_or_restart_service() {
    systemctl --user daemon-reload
    if systemctl --user is-active --quiet portunus.service 2>/dev/null; then
        info "Restarting Portunus service..."
        systemctl --user enable portunus.service >/dev/null 2>&1 || true
        systemctl --user restart portunus.service
    else
        info "Enabling and starting Portunus service..."
        systemctl --user enable --now portunus.service
    fi
}

print_summary() {
    current_user=$(id -un)
    host_hint=$(hostname -I 2>/dev/null | awk '{print $1}' || true)
    if [ -z "$host_hint" ]; then
        host_hint=$(hostname 2>/dev/null || printf 'YOUR_SERVER_IP')
    fi

    printf '\n'
    info "Portunus is installed and running!"
    printf '  Service status : %s\n' "$(systemctl --user is-active portunus.service 2>/dev/null || printf 'unknown')"
    printf '  Web UI URL     : http://127.0.0.1:8080\n'
    printf '  SSH tunnel     : ssh -L 8080:127.0.0.1:8080 %s@%s\n' "$current_user" "$host_hint"
    printf '  Server data    : %s\n' "$SERVER_DIR"
    printf '  Backups        : %s\n' "$BACKUP_DIR"
    printf '\n'
    printf 'Run the SSH tunnel command on your laptop, then open http://127.0.0.1:8080 in your browser.\n'
    if [ "${PATH_MISSING:-0}" -eq 1 ]; then
        if [ "${PATH_UPDATED:-0}" -eq 1 ]; then
            printf '\nNOTE: Added ~/.local/bin to ~/.profile. Run ". ~/.profile" or open a new shell to use "portunus" directly.\n'
        else
            printf '\nNOTE: ~/.local/bin is not in your current PATH. Run ". ~/.profile" (or open a new shell) to use "portunus" directly.\n'
        fi
    fi
}

do_uninstall() {
    if [ "$(id -u)" -eq 0 ]; then
        die "Do not run --uninstall as root. Run it as your normal user."
    fi

    ensure_systemd_env
    if command -v systemctl >/dev/null 2>&1; then
        info "Stopping and disabling Portunus user service..."
        systemctl --user stop portunus.service 2>/dev/null || true
        systemctl --user disable portunus.service 2>/dev/null || true
    fi

    if [ -f "$UNIT_FILE" ]; then
        rm -f "$UNIT_FILE"
        info "Removed ${UNIT_FILE}"
    fi
    if command -v systemctl >/dev/null 2>&1; then
        systemctl --user daemon-reload 2>/dev/null || true
    fi

    if [ -f "$INSTALL_BIN" ]; then
        rm -f "$INSTALL_BIN"
        info "Removed ${INSTALL_BIN}"
    fi

    if [ "$DELETE_DATA" -eq 0 ]; then
        info "Uninstall complete. World data and backups were kept in ${DATA_DIR}."
        return 0
    fi

    if [ ! -d "$SERVER_DIR" ] && [ ! -d "$BACKUP_DIR" ]; then
        info "No data directories found in ${DATA_DIR}."
        return 0
    fi

    if [ "$ASSUME_YES" -eq 0 ]; then
        printf '\nThis will permanently delete:\n'
        [ -d "$SERVER_DIR" ] && printf '  - %s (world data and server config)\n' "$SERVER_DIR"
        [ -d "$BACKUP_DIR" ] && printf '  - %s (all backups)\n' "$BACKUP_DIR"
        printf 'Are you sure? [y/N] '
        if [ -r /dev/tty ]; then
            IFS= read -r reply </dev/tty || reply=""
        else
            IFS= read -r reply || reply=""
        fi
        case "$reply" in
            y|Y|yes|YES) ;;
            *)
                info "Data deletion cancelled. Kept ${DATA_DIR}."
                return 0
                ;;
        esac
    fi

    rm -rf "$SERVER_DIR" "$BACKUP_DIR"
    rmdir "$DATA_DIR" 2>/dev/null || true
    info "Removed server data and backups."
}

main() {
    parse_args "$@"

    if [ "$UNINSTALL" -eq 1 ]; then
        do_uninstall
        exit 0
    fi

    run_preflight
    if [ "${PORTUNUS_PREFLIGHT_ONLY:-0}" -eq 1 ]; then
        exit 0
    fi

    if [ "${PORTUNUS_DOWNLOAD_ONLY:-0}" -eq 1 ]; then
        download_and_verify
        exit 0
    fi

    install_packages
    configure_subids
    enable_linger_and_wait_systemd
    download_and_verify
    install_binary_and_path
    write_unit_file
    start_or_restart_service
    print_summary
}

main "$@"
