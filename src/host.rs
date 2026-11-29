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

use crate::fastboot;
use crate::ticket::{AuthToken, ShareTicket, generate_token};
use crate::{ALPN, AUTH_DENIED, AUTH_OK, STREAM_ADB, STREAM_FASTBOOT};

const AUTH_TIMEOUT: Duration = Duration::from_secs(5);

struct ClientGuard {
    active: Arc<AtomicUsize>,
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

pub async fn run_host(adb_addr: String, max_clients: usize) -> Result<()> {
    ensure_local_adb(&adb_addr).await;

    let endpoint = Endpoint::builder(presets::N0)
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await
        .context("failed to bind iroh endpoint")?;

    endpoint.online().await;

    let token = generate_token();
    let addr = endpoint.addr();
    let ticket = ShareTicket::new(addr, token).encode()?;
    let active_clients = Arc::new(AtomicUsize::new(0));

    println!("adb-share host is running!");
    println!("Forwarding to local ADB at: {adb_addr}");
    if max_clients > 0 {
        println!("Max concurrent clients: {max_clients}");
    }
    println!();
    println!("Share this ticket with a remote user or AI agent (contains secret auth token):");
    println!("  {ticket}");
    println!();
    println!("On the remote machine, run:");
    println!("  adb-share connect {ticket}");
    println!();
    println!("Press Ctrl+C to stop sharing.");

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

                            if let Err(e) = handle_connection(conn, adb_addr).await {
                                warn!("connection {remote} ended with error: {e:#}");
                            } else {
                                info!("client disconnected: {remote}");
                            }
                        }
                        Err(e) => {
                            warn!("failed to accept incoming connection: {e:#}");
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
                warn!("could not run `adb start-server` ({e}); make sure ADB is running at {adb_addr}");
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

async fn handle_connection(conn: Connection, adb_addr: String) -> Result<()> {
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
        tokio::spawn(async move {
            if let Err(e) = dispatch_stream(send, recv, &adb_addr).await {
                debug!("stream ended: {e:#}");
            }
        });
    }
}

async fn dispatch_stream(
    quic_send: SendStream,
    mut quic_recv: RecvStream,
    adb_addr: &str,
) -> Result<()> {
    let mut tag = [0u8; 1];
    quic_recv
        .read_exact(&mut tag)
        .await
        .context("failed to read stream service tag")?;

    match tag[0] {
        STREAM_ADB => proxy_stream_to_adb(quic_send, quic_recv, adb_addr).await,
        STREAM_FASTBOOT => fastboot::handle_fastboot_stream(quic_send, quic_recv).await,
        other => bail!("unknown stream service tag: {other}"),
    }
}

async fn proxy_stream_to_adb(
    mut quic_send: SendStream,
    mut quic_recv: RecvStream,
    adb_addr: &str,
) -> Result<()> {
    let tcp = TcpStream::connect(adb_addr)
        .await
        .with_context(|| format!("failed to connect to local ADB server at {adb_addr}"))?;
    let _ = tcp.set_nodelay(true);

    let (mut tcp_read, mut tcp_write) = tcp.into_split();

    let c2s = async {
        let res = tokio::io::copy(&mut quic_recv, &mut tcp_write).await;
        let _ = tcp_write.shutdown().await;
        res
    };

    let s2c = async {
        let res = tokio::io::copy(&mut tcp_read, &mut quic_send).await;
        let _ = quic_send.finish();
        res
    };

    tokio::try_join!(c2s, s2c)?;
    Ok(())
}
