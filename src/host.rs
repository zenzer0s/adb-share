use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use iroh::Endpoint;
use iroh::endpoint::{Connection, RecvStream, SendStream, presets};
use subtle::ConstantTimeEq;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tracing::{debug, info, warn};

use crate::cas::ChunkStore;
use crate::compress::{copy_from_compressed, copy_to_compressed};
use crate::fastboot::{self, WarmUsbPool};
use crate::session::cache_base_dir;
use crate::ticket::{AuthToken, ShareTicket, derive_from_code, generate_short_code};
use crate::{
    ALPN, AUTH_DENIED, AUTH_OK, STREAM_ADB, STREAM_CACHE_SYNC, STREAM_FASTBOOT_V2, transport_config,
};

const AUTH_TIMEOUT: Duration = Duration::from_secs(5);

struct ClientGuard {
    active: Arc<AtomicUsize>,
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

pub async fn run_host(
    adb_addr: String,
    max_clients: usize,
    show_ticket: bool,
    cache_mb: u64,
) -> Result<()> {
    ensure_local_adb(&adb_addr).await;

    let cache_root = cache_base_dir();
    let store = Arc::new(ChunkStore::open(&cache_root, cache_mb));
    let (cached_chunks, cached_bytes) = store.stats();
    let usb_pool = WarmUsbPool::new();

    let code = generate_short_code();
    let (secret_key, token) = derive_from_code(&code);

    let endpoint = Endpoint::builder(presets::N0)
        .transport_config(transport_config())
        .secret_key(secret_key)
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await
        .context("failed to bind iroh endpoint")?;

    endpoint.online().await;

    let active_clients = Arc::new(AtomicUsize::new(0));

    println!("adb-share host ready (ADB: {adb_addr}, Fastboot: USB)");
    if cache_mb > 0 {
        println!(
            "Delta cache: {:.1} MiB ({cached_chunks} chunks, limit {cache_mb} MiB)",
            cached_bytes as f64 / (1024.0 * 1024.0)
        );
    } else {
        println!("Delta cache: RAM-only (256 MiB LRU)");
    }
    if max_clients > 0 {
        println!("Max clients: {max_clients}");
    }
    println!();
    println!("Code: {code}");
    println!("Run on remote machine:");
    println!("  adb-share connect {code}");
    if show_ticket {
        let ticket = ShareTicket::new(endpoint.addr(), token).encode()?;
        println!();
        println!("Full ticket:");
        println!("  {ticket}");
    }
    println!();
    println!("Press Ctrl+C to stop.");

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("shutting down host...");
                break;
            }
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else {
                    break;
                };
                let adb_addr = adb_addr.clone();
                let active_clients = active_clients.clone();
                let usb_pool = usb_pool.clone();
                let store = store.clone();
                tokio::spawn(async move {
                    match incoming.await {
                        Ok(conn) => {
                            let remote = conn.remote_id();

                            if let Err(e) = verify_client_auth(&conn, &token).await {
                                warn!("rejected unauthenticated client {remote}: {e:#}");
                                conn.close(1u32.into(), b"unauthorized");
                                return;
                            }

                            if max_clients > 0 {
                                let prev = active_clients.fetch_add(1, Ordering::SeqCst);
                                if prev >= max_clients {
                                    active_clients.fetch_sub(1, Ordering::SeqCst);
                                    warn!("rejected client {remote}: max_clients ({max_clients}) reached");
                                    conn.close(2u32.into(), b"max clients reached");
                                    return;
                                }
                            } else {
                                active_clients.fetch_add(1, Ordering::SeqCst);
                            }

                            let _guard = ClientGuard {
                                active: active_clients.clone(),
                            };
                            let count = active_clients.load(Ordering::SeqCst);
                            info!("client authenticated: {remote} (active: {count})");

                            if let Err(e) = handle_connection(conn, adb_addr, usb_pool, store).await {
                                warn!("connection {remote} ended with error: {e:#}");
                            } else {
                                info!("client disconnected: {remote}");
                            }
                        }
                        Err(e) => {
                            debug!("ignored incoming connection error: {e:#}");
                        }
                    }
                });
            }
        }
    }

    endpoint.close().await;
    Ok(())
}

async fn ensure_local_adb(adb_addr: &str) {
    if TcpStream::connect(adb_addr).await.is_ok() {
        return;
    }

    if adb_addr == "127.0.0.1:5037" || adb_addr == "localhost:5037" {
        info!("local ADB server not running at {adb_addr}, starting `adb start-server`...");
        match tokio::process::Command::new("adb")
            .arg("start-server")
            .status()
            .await
        {
            Ok(status) if status.success() => {
                info!("local ADB server started successfully");
            }
            Ok(status) => {
                warn!("`adb start-server` exited with {status}; continuing anyway");
            }
            Err(e) => {
                warn!(
                    "could not run `adb start-server` ({e}); make sure ADB is running at {adb_addr}"
                );
            }
        }
    } else {
        warn!("could not reach ADB at {adb_addr} yet; will retry on incoming connections");
    }
}

pub async fn verify_client_auth(conn: &Connection, expected: &AuthToken) -> Result<()> {
    let (mut send, mut recv) = tokio::time::timeout(AUTH_TIMEOUT, conn.accept_bi())
        .await
        .context("auth handshake timed out waiting for stream")?
        .context("failed to accept auth stream")?;

    let mut received = [0u8; 32];
    tokio::time::timeout(AUTH_TIMEOUT, recv.read_exact(&mut received))
        .await
        .context("auth handshake timed out reading token")?
        .context("failed to read auth token")?;

    if bool::from(expected.ct_eq(&received)) {
        send.write_all(&[AUTH_OK]).await?;
        let _ = send.finish();
        Ok(())
    } else {
        let _ = send.write_all(&[AUTH_DENIED]).await;
        let _ = send.finish();
        bail!("invalid auth token");
    }
}

async fn handle_connection(
    conn: Connection,
    adb_addr: String,
    usb_pool: Arc<WarmUsbPool>,
    store: Arc<ChunkStore>,
) -> Result<()> {
    loop {
        let (send, recv) = match conn.accept_bi().await {
            Ok(streams) => streams,
            Err(iroh::endpoint::ConnectionError::ApplicationClosed(_))
            | Err(iroh::endpoint::ConnectionError::LocallyClosed) => {
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        };

        let adb_addr = adb_addr.clone();
        let usb_pool = usb_pool.clone();
        let store = store.clone();
        tokio::spawn(async move {
            if let Err(e) = dispatch_stream(send, recv, &adb_addr, usb_pool, store).await {
                debug!("stream ended: {e:#}");
            }
        });
    }
}

async fn dispatch_stream(
    quic_send: SendStream,
    mut quic_recv: RecvStream,
    adb_addr: &str,
    usb_pool: Arc<WarmUsbPool>,
    store: Arc<ChunkStore>,
) -> Result<()> {
    let mut tag = [0u8; 1];
    quic_recv
        .read_exact(&mut tag)
        .await
        .context("failed to read stream service tag")?;

    match tag[0] {
        STREAM_ADB => proxy_stream_to_adb(quic_send, quic_recv, adb_addr).await,
        STREAM_FASTBOOT_V2 => {
            fastboot::handle_fastboot_v2_stream(quic_send, quic_recv, usb_pool, store).await
        }
        STREAM_CACHE_SYNC => fastboot::handle_cache_sync_stream(quic_send, quic_recv, store).await,
        other => bail!("unknown stream service tag: {other}"),
    }
}

async fn proxy_stream_to_adb(
    mut quic_send: SendStream,
    mut quic_recv: RecvStream,
    adb_addr: &str,
) -> Result<()> {
    let tcp = match TcpStream::connect(adb_addr).await {
        Ok(stream) => stream,
        Err(_) => {
            ensure_local_adb(adb_addr).await;
            TcpStream::connect(adb_addr)
                .await
                .with_context(|| format!("failed to connect to local ADB server at {adb_addr}"))?
        }
    };
    let _ = tcp.set_nodelay(true);

    let (mut tcp_read, mut tcp_write) = tcp.into_split();

    let c2s = async {
        let res = copy_from_compressed(&mut quic_recv, &mut tcp_write).await;
        let _ = tcp_write.shutdown().await;
        res
    };

    let s2c = async {
        let res = copy_to_compressed(&mut tcp_read, &mut quic_send).await;
        let _ = quic_send.finish();
        res
    };

    tokio::try_join!(c2s, s2c)?;
    Ok(())
}
