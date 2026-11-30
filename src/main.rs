mod client;
mod container;
mod daemon;
mod papermc;
mod server;
mod sleep;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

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
        /// Listen on port 25565 while stopped and wake the server when a player joins
        #[arg(long)]
        sleep: bool,
        /// Minutes with 0 players before auto-stopping when --sleep is enabled
        #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..))]
        idle_minutes: u64,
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
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let socket_path = server::default_socket_path();

    let result = match cli.command {
        Commands::Daemon {
            dir,
            web_port,
            sleep,
            idle_minutes,
        } => daemon::run_daemon(&dir, &socket_path, web_port, sleep, idle_minutes).await,
        Commands::Start { mc_version } => {
            client::start_command(&socket_path, mc_version.as_deref()).await
        }
        Commands::Stop => client::stop_command(&socket_path).await,
        Commands::Status => client::status_command(&socket_path).await,
        Commands::Console { command } => client::console_command(&socket_path, &command).await,
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Error: {err:#}");
            ExitCode::FAILURE
        }
    }
}
