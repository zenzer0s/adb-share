mod client;
mod compress;
mod fastboot;
mod host;
mod ticket;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

pub const ALPN: &[u8] = b"adb-share/3";
pub const AUTH_OK: u8 = 1;
pub const AUTH_DENIED: u8 = 0;
pub const STREAM_ADB: u8 = 1;
pub const STREAM_FASTBOOT: u8 = 2;

#[derive(Parser)]
#[command(
    name = "adb-share",
    version,
    about = "Share local ADB devices globally over P2P (with automatic relay fallback)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Share your local ADB & Fastboot devices with a 6-character code
    Host {
        /// Local ADB server address to forward to
        #[arg(long, default_value = "127.0.0.1:5037")]
        adb_addr: String,

        /// Maximum concurrent remote clients (0 = unlimited)
        #[arg(long, default_value_t = 0)]
        max_clients: usize,

        /// Also print the full offline `adb2:...` ticket
        #[arg(long, default_value_t = false)]
        ticket: bool,
    },
    /// Connect to a remote adb-share host using a 6-char code or full ticket
    Connect {
        /// 6-character code (e.g. K7m2X9) or full `adb2:...` ticket
        code: String,

        /// Local address to listen on for ADB clients
        #[arg(short, long, default_value = "127.0.0.1:5037")]
        listen: String,

        /// Local address to listen on for Fastboot-over-TCP clients (`fastboot -s tcp:...`)
        #[arg(long, default_value = "127.0.0.1:5554")]
        fastboot_listen: String,

        /// Disable automatic reconnect if the connection drops
        #[arg(long, default_value_t = false)]
        no_reconnect: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("adb_share=info,iroh=error")),
        )
        .with_ansi(!cfg!(windows))
        .with_target(false)
        .without_time()
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Host {
            adb_addr,
            max_clients,
            ticket,
        } => host::run_host(adb_addr, max_clients, ticket).await,
        Commands::Connect {
            code,
            listen,
            fastboot_listen,
            no_reconnect,
        } => client::run_client(code, listen, fastboot_listen, !no_reconnect).await,
    }
}
