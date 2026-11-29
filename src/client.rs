use anyhow::{Context, Result};
use iroh::Endpoint;
use iroh::endpoint::{Connection, presets};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

use crate::ALPN;
use crate::ticket::ShareTicket;

pub async fn run_client(ticket_str: String, listen_addr: String) -> Result<()> {
    let ticket = ShareTicket::decode(&ticket_str)?;

    let endpoint = Endpoint::builder(presets::N0)
        .bind()
        .await
        .context("failed to bind iroh endpoint")?;

    info!("connecting to host {}...", ticket.addr.id);
    let conn = endpoint
        .connect(ticket.addr, ALPN)
        .await
        .context("failed to connect to host")?;

    let listener = TcpListener::bind(&listen_addr)
        .await
        .with_context(|| format!("failed to bind local TCP listener on {listen_addr}"))?;

    println!("Connected to remote ADB host!");
    println!("Listening locally on: {listen_addr}");
    println!();
    println!("You can now run adb commands, for example:");
    if let Some((_, port)) = listen_addr.rsplit_once(':') {
        if port == "5037" {
            println!("  adb devices");
        } else {
            println!("  adb -P {port} devices");
        }
    }
    println!();
    println!("Press Ctrl+C to disconnect.");

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("disconnecting...");
                break;
            }
            _ = conn.closed() => {
                warn!("connection to host closed");
                break;
            }
            accepted = listener.accept() => {
                let (tcp, peer) = accepted.context("failed to accept local TCP connection")?;
                debug!("accepted local connection from {peer}");
                let conn = conn.clone();
                tokio::spawn(async move {
                    if let Err(e) = proxy_tcp_to_quic(tcp, conn).await {
                        debug!("local stream {peer} ended: {e:#}");
                    }
                });
            }
        }
    }

    conn.close(0u32.into(), b"client shutdown");
    endpoint.close().await;
    Ok(())
}

async fn proxy_tcp_to_quic(tcp: TcpStream, conn: Connection) -> Result<()> {
    let _ = tcp.set_nodelay(true);
    let (mut quic_send, mut quic_recv) = conn
        .open_bi()
        .await
        .context("failed to open bidirectional QUIC stream")?;

    let (mut tcp_read, mut tcp_write) = tcp.into_split();

    let c2s = async {
        let res = tokio::io::copy(&mut tcp_read, &mut quic_send).await;
        let _ = quic_send.finish();
        res
    };

    let s2c = async {
        let res = tokio::io::copy(&mut quic_recv, &mut tcp_write).await;
        let _ = tcp_write.shutdown().await;
        res
    };

    tokio::try_join!(c2s, s2c)?;
    Ok(())
}
