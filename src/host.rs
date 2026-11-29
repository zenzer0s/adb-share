use anyhow::{Context, Result};
use iroh::Endpoint;
use iroh::endpoint::{Connection, RecvStream, SendStream, presets};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tracing::{debug, info, warn};

use crate::ALPN;
use crate::ticket::ShareTicket;

pub async fn run_host(adb_addr: String) -> Result<()> {
    let endpoint = Endpoint::builder(presets::N0)
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await
        .context("failed to bind iroh endpoint")?;

    endpoint.online().await;

    let addr = endpoint.addr();
    let ticket = ShareTicket::new(addr).encode()?;

    println!("adb-share host is running!");
    println!("Forwarding to local ADB at: {adb_addr}");
    println!();
    println!("Share this ticket with a remote user or AI agent:");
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
                tokio::spawn(async move {
                    match incoming.await {
                        Ok(conn) => {
                            let remote = conn.remote_id();
                            info!("client connected: {remote}");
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
            if let Err(e) = proxy_stream_to_adb(send, recv, &adb_addr).await {
                debug!("stream proxy ended: {e:#}");
            }
        });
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
