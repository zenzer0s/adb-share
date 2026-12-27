mod cas;
mod client;
mod compress;
mod fastboot;
mod fastboot_client;
mod flash;
mod host;
mod protocol;
mod session;
mod ticket;

use anyhow::Result;
use clap::{Parser, Subcommand};
use iroh::endpoint::{QuicTransportConfig, VarInt};
use tracing_subscriber::EnvFilter;

pub const ALPN: &[u8] = b"adb-share/4";
pub const AUTH_OK: u8 = 1;
pub const AUTH_DENIED: u8 = 0;
pub const STREAM_ADB: u8 = 1;
pub const STREAM_FASTBOOT_V2: u8 = 3;
pub const STREAM_CACHE_SYNC: u8 = 4;

/// High-BDP QUIC transport tuning so high-RTT WAN links (100–400 ms) are not
/// throttled by QUIC's small default per-stream flow-control window.
pub fn transport_config() -> QuicTransportConfig {
    QuicTransportConfig::builder()
        .stream_receive_window(VarInt::from_u32(32 * 1024 * 1024)) // 32 MiB per stream
        .receive_window(VarInt::from_u32(64 * 1024 * 1024)) // 64 MiB connection window
        .send_window(64 * 1024 * 1024) // 64 MiB send window
        .build()
}

#[derive(Parser)]
#[command(
    name = "adb-share",
    version,
    about = "Share local ADB & Fastboot devices globally over P2P (with delta-sync & pipelining)"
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

        /// Disk cache budget in MiB for FastCDC delta-sync chunks (0 = RAM-only 256 MiB)
        #[arg(long, default_value_t = 2048)]
        cache_mb: u64,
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
    /// Flash one or more images over the active tunnel with pipelined delta-sync prefetching
    Flash {
        /// Targets as `partition:path/to/image.img` or `path/to/image.img` (infers partition from filename)
        #[arg(required = true)]
        targets: Vec<String>,

        /// Reboot phone from ADB into bootloader (or fastbootd with --fastbootd) while prefetching
        #[arg(long, default_value_t = false)]
        from_adb: bool,

        /// With --from-adb, reboot into userspace fastbootd instead of bootloader
        #[arg(long, default_value_t = false)]
        fastbootd: bool,

        /// Reboot phone back to system after all images succeed
        #[arg(long, default_value_t = false)]
        reboot: bool,

        /// Disable background prefetching (still uses delta-sync)
        #[arg(long, default_value_t = false)]
        no_prefetch: bool,

        /// Path to the local `fastboot` binary
        #[arg(long, default_value = "fastboot")]
        fastboot_bin: String,

        /// Path to the local `adb` binary (used with --from-adb)
        #[arg(long, default_value = "adb")]
        adb_bin: String,
    },
    /// Run any `fastboot` command against the active adb-share session without typing `-s tcp:...`
    Fb {
        /// Path to the local `fastboot` binary
        #[arg(long, default_value = "fastboot")]
        fastboot_bin: String,

        /// Arguments passed directly to `fastboot -s tcp:<active>`
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
        args: Vec<String>,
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
            cache_mb,
        } => host::run_host(adb_addr, max_clients, ticket, cache_mb).await,
        Commands::Connect {
            code,
            listen,
            fastboot_listen,
            no_reconnect,
        } => client::run_client(code, listen, fastboot_listen, !no_reconnect).await,
        Commands::Flash {
            targets,
            from_adb,
            fastbootd,
            reboot,
            no_prefetch,
            fastboot_bin,
            adb_bin,
        } => {
            flash::run_flash(
                targets,
                from_adb,
                fastbootd,
                reboot,
                no_prefetch,
                fastboot_bin,
                adb_bin,
            )
            .await
        }
        Commands::Fb { fastboot_bin, args } => flash::run_fb(fastboot_bin, args).await,
    }
}
