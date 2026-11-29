mod container;
mod papermc;
mod server;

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
    /// Download (if needed) and start the latest stable Paper server
    Start {
        /// Directory where the server files and world data are stored
        #[arg(short, long, default_value = "./server")]
        dir: PathBuf,

        /// Specific Minecraft version to use (defaults to the latest stable Paper release)
        #[arg(long)]
        mc_version: Option<String>,
    },
    /// Gracefully stop a running Paper server
    Stop {
        /// Directory of the running server
        #[arg(short, long, default_value = "./server")]
        dir: PathBuf,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    let result = match cli.command {
        Commands::Start { dir, mc_version } => server::start_server(&dir, mc_version.as_deref()),
        Commands::Stop { dir } => server::stop_server(&dir),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Error: {err:#}");
            ExitCode::FAILURE
        }
    }
}
