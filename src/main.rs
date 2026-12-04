mod backup;
mod client;
mod container;
mod daemon;
mod papermc;
mod server;
mod sleep;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

fn parse_backup_keep(raw: &str) -> Result<usize, String> {
    let n: usize = raw
        .trim()
        .parse()
        .map_err(|_| "Must be a positive integer (>= 1)".to_string())?;
    if n < 1 {
        return Err("Must be at least 1".to_string());
    }
    Ok(n)
}

#[derive(Parser)]
#[command(
    name = "portunus",
    version,
    about = "Self-hosted Minecraft server manager"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the Portunus background daemon
    Daemon {
        /// Directory where the server files and world data are stored
        #[arg(short, long, default_value = "./server")]
        dir: PathBuf,
        /// TCP port for the local web UI (bound to 127.0.0.1 only)
        #[arg(long, default_value_t = 8080)]
        web_port: u16,
        /// Disable sleep-to-zero mode (do not listen on port 25565 while stopped or auto-stop when idle)
        #[arg(long)]
        no_sleep: bool,
        /// Minutes with 0 players before auto-stopping when sleep mode is enabled
        #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..))]
        idle_minutes: u64,
        /// Local time (HH:MM) for nightly automatic backups
        #[arg(long, default_value = backup::DEFAULT_BACKUP_AT, value_parser = backup::parse_backup_at)]
        backup_at: chrono::NaiveTime,
        /// Disable automatic nightly backups (manual backups remain available)
        #[arg(long)]
        no_auto_backup: bool,
        /// Number of backups to retain (minimum 1)
        #[arg(long, default_value_t = backup::DEFAULT_BACKUP_KEEP, value_parser = parse_backup_keep)]
        backup_keep: usize,
        /// Directory where backup archives are stored (defaults to sibling 'backups' directory)
        #[arg(long)]
        backup_dir: Option<PathBuf>,
    },
    /// Download (if needed) and start the Paper server via the daemon
    Start {
        /// Specific Minecraft version to use (defaults to the latest stable Paper release)
        #[arg(long)]
        mc_version: Option<String>,
    },
    /// Gracefully stop the running Paper server via the daemon
    Stop,
    /// Show the current Paper server status
    Status,
    /// Send a console command to the running Paper server
    Console {
        /// Console command to send (e.g. whitelist add Steve)
        #[arg(required = true, num_args = 1.., trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
    /// List available server backups
    Backups,
    /// Trigger an immediate server backup
    Backup,
    /// Restore a server backup by ID (destructive; requires --yes)
    Restore {
        /// Backup archive ID (filename) to restore
        id: String,
        /// Confirm replacing the server directory contents with the backup
        #[arg(long)]
        yes: bool,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let socket_path = server::default_socket_path();

    let result = match cli.command {
        Commands::Daemon {
            dir,
            web_port,
            no_sleep,
            idle_minutes,
            backup_at,
            no_auto_backup,
            backup_keep,
            backup_dir,
        } => {
            let backup_config = backup::BackupConfig {
                backup_dir: backup_dir.unwrap_or_else(|| backup::default_backup_dir(&dir)),
                backup_at: (!no_auto_backup).then_some(backup_at),
                keep: backup_keep,
            };
            daemon::run_daemon(
                &dir,
                &socket_path,
                web_port,
                !no_sleep,
                idle_minutes,
                backup_config,
            )
            .await
        }
        Commands::Start { mc_version } => {
            client::start_command(&socket_path, mc_version.as_deref()).await
        }
        Commands::Stop => client::stop_command(&socket_path).await,
        Commands::Status => client::status_command(&socket_path).await,
        Commands::Console { command } => client::console_command(&socket_path, &command).await,
        Commands::Backups => client::backups_command(&socket_path).await,
        Commands::Backup => client::backup_command(&socket_path).await,
        Commands::Restore { id, yes } => client::restore_command(&socket_path, &id, yes).await,
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daemon_cli_enables_sleep_by_default_and_allows_no_sleep_opt_out() {
        let default_cli = Cli::try_parse_from(["portunus", "daemon"]).unwrap();
        match default_cli.command {
            Commands::Daemon {
                no_sleep,
                idle_minutes,
                backup_at,
                no_auto_backup,
                backup_keep,
                backup_dir,
                ..
            } => {
                assert!(!no_sleep);
                assert_eq!(idle_minutes, 10);
                assert_eq!(backup_at, chrono::NaiveTime::from_hms_opt(4, 0, 0).unwrap());
                assert!(!no_auto_backup);
                assert_eq!(backup_keep, 7);
                assert!(backup_dir.is_none());
            }
            _ => panic!("expected Daemon subcommand"),
        }

        let opt_out_cli = Cli::try_parse_from([
            "portunus",
            "daemon",
            "--no-sleep",
            "--no-auto-backup",
            "--backup-at",
            "03:30",
            "--backup-keep",
            "14",
            "--backup-dir",
            "/tmp/my-backups",
        ])
        .unwrap();
        match opt_out_cli.command {
            Commands::Daemon {
                no_sleep,
                backup_at,
                no_auto_backup,
                backup_keep,
                backup_dir,
                ..
            } => {
                assert!(no_sleep);
                assert_eq!(
                    backup_at,
                    chrono::NaiveTime::from_hms_opt(3, 30, 0).unwrap()
                );
                assert!(no_auto_backup);
                assert_eq!(backup_keep, 14);
                assert_eq!(backup_dir, Some(PathBuf::from("/tmp/my-backups")));
            }
            _ => panic!("expected Daemon subcommand"),
        }

        assert!(Cli::try_parse_from(["portunus", "daemon", "--sleep"]).is_err());
        assert!(Cli::try_parse_from(["portunus", "daemon", "--backup-keep", "0"]).is_err());
        assert!(Cli::try_parse_from(["portunus", "daemon", "--backup-at", "25:00"]).is_err());
    }

    #[test]
    fn backup_cli_subcommands_parse_as_expected() {
        assert!(matches!(
            Cli::try_parse_from(["portunus", "backups"])
                .unwrap()
                .command,
            Commands::Backups
        ));
        assert!(matches!(
            Cli::try_parse_from(["portunus", "backup"]).unwrap().command,
            Commands::Backup
        ));
        match Cli::try_parse_from([
            "portunus",
            "restore",
            "portunus-20261204-040000.tar.zst",
            "--yes",
        ])
        .unwrap()
        .command
        {
            Commands::Restore { id, yes } => {
                assert_eq!(id, "portunus-20261204-040000.tar.zst");
                assert!(yes);
            }
            _ => panic!("expected Restore subcommand"),
        }
    }
}
