# Changelog

## 0.1.1

### Changed
- Backups no longer include symbolic links or other non-regular files; they are skipped with a warning.

### Security
- Harden host-side file handling under the server data directory (`GHSA-5gvw-rrw6-j59m`):
  - Open and inspect files relative to directory file descriptors with `O_NOFOLLOW` / `SYMLINK_NOFOLLOW`, rejecting or skipping symlinks, FIFOs, and other non-regular files.
  - Create host-managed files (`eula.txt` and Paper JAR downloads) exclusively in unique temporary files before renaming into place.
  - Cap `eula.txt` and `server.properties` reads to 64 KiB and avoid blocking Tokio worker threads during Minecraft status pings.
  - Use directory-fd-relative walks for backups and change detection, and skip non-regular entries during backup and restore.
