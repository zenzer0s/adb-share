use std::time::Instant;

use anyhow::{Context, Result, bail};
use iroh::Endpoint;
use iroh::endpoint::{Connection, presets};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

use crate::ticket::{AuthToken, ShareTicket};
use crate::{ALPN, AUTH_OK};

pub async fn run_client(ticket_str: String, listen_addr: String) -> Result<()> {
    let ticket = ShareTicket::decode(&ticket_str)?;

    let endpoint = Endpoint::builder(presets::N0)
        .bind()
        .await
        .context("failed to bind iroh endpoint")?;

    info!("connecting to host {}...", ticket.addr.id);
    let conn = match endpoint.connect(ticket.addr, ALPN).await {
        Ok(c) => c,
        Err(e) => {
            endpoint.close().await;
            return Err(e).context("failed to connect to host");
        }
    };

    let auth_start = Instant::now();
    if let Err(e) = authenticate(&conn, &ticket.token).await {
        conn.close(1u32.into(), b"auth failed");
        endpoint.close().await;
        return Err(e);
    }
    let handshake_ms = auth_start.elapsed().as_millis();

    let listener = match TcpListener::bind(&listen_addr).await {
        Ok(l) => l,
        Err(e) => {
            conn.close(0u32.into(), b"bind failed");
            endpoint.close().await;
            return Err(e)
                .with_context(|| format!("failed to bind local TCP listener on {listen_addr}"));
        }
    };

    println!("Authenticated and connected to remote ADB host! (handshake: {handshake_ms}ms)");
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

pub async fn authenticate(conn: &Connection, token: &AuthToken) -> Result<()> {
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .context("failed to open auth handshake stream")?;

    send.write_all(token)
        .await
        .context("failed to send auth token")?;
    let _ = send.finish();

    let mut status = [0u8; 1];
    recv.read_exact(&mut status)
        .await
        .context("host closed connection during authentication")?;

    if status[0] != AUTH_OK {
        bail!("authentication rejected by host (invalid token)");
    }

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
