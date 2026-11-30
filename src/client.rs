use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use iroh::Endpoint;
use iroh::endpoint::{Connection, presets};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

use crate::compress::{copy_from_compressed, copy_to_compressed};
use crate::ticket::{AuthToken, ShareTicket};
use crate::{ALPN, AUTH_OK, STREAM_ADB, STREAM_FASTBOOT};

const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(15);

enum AuthError {
    Rejected,
    Transport(anyhow::Error),
}

pub async fn run_client(
    ticket_str: String,
    listen_addr: String,
    fastboot_listen_addr: String,
    auto_reconnect: bool,
) -> Result<()> {
    let ticket = ShareTicket::parse_code_or_ticket(&ticket_str)?;

    let (adb_listener, adb_fallback) = bind_with_fallback(&listen_addr, 15037)
        .await
        .with_context(|| format!("failed to bind local ADB listener on {listen_addr}"))?;
    let actual_adb = adb_listener.local_addr()?;

    let (fastboot_listener, fb_fallback) = bind_with_fallback(&fastboot_listen_addr, 15554)
        .await
        .with_context(|| {
            format!("failed to bind local Fastboot listener on {fastboot_listen_addr}")
        })?;
    let actual_fb = fastboot_listener.local_addr()?;

    let endpoint = Endpoint::builder(presets::N0)
        .bind()
        .await
        .context("failed to bind iroh endpoint")?;

    let mut backoff = INITIAL_BACKOFF;
    let mut first_connect = true;

    loop {
        info!("connecting to host {}...", ticket.addr.id);
        let conn = match connect_and_auth(&endpoint, &ticket).await {
            Ok((conn, handshake_ms)) => {
                backoff = INITIAL_BACKOFF;
                if first_connect {
                    first_connect = false;
                    println!(
                        "Authenticated and connected to remote ADB host! (handshake: {handshake_ms}ms)"
                    );
                    if adb_fallback {
                        println!("Note: {listen_addr} was in use -> using {actual_adb}");
                    }
                    if fb_fallback {
                        println!("Note: {fastboot_listen_addr} was in use -> using {actual_fb}");
                    }
                    println!("ADB listening on:      {actual_adb}");
                    println!("Fastboot listening on: {actual_fb}");
                    println!();
                    println!("Examples:");
                    if actual_adb.port() == 5037 {
                        println!("  adb devices");
                    } else {
                        println!("  adb -P {} devices", actual_adb.port());
                        println!("  export ANDROID_ADB_SERVER_PORT={}", actual_adb.port());
                    }
                    println!("  fastboot -s tcp:{actual_fb} getvar product");
                    println!();
                    println!("Press Ctrl+C to disconnect.");
                } else {
                    println!("Reconnected to remote ADB host! (handshake: {handshake_ms}ms)");
                }
                conn
            }
            Err(AuthError::Rejected) => {
                endpoint.close().await;
                bail!("authentication rejected by host (invalid token)");
            }
            Err(AuthError::Transport(e)) => {
                if !auto_reconnect {
                    endpoint.close().await;
                    return Err(e);
                }
                warn!(
                    "connection failed ({e:#}); retrying in {}s...",
                    backoff.as_secs()
                );
                if wait_or_ctrl_c(backoff).await {
                    break;
                }
                backoff = (backoff * 2).min(MAX_BACKOFF);
                continue;
            }
        };

        let should_exit = serve_connection(&adb_listener, &fastboot_listener, &conn).await?;
        conn.close(0u32.into(), b"client shutdown");

        if should_exit || !auto_reconnect {
            break;
        }

        warn!(
            "connection to host lost; reconnecting in {}s...",
            backoff.as_secs()
        );
        if wait_or_ctrl_c(backoff).await {
            break;
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }

    endpoint.close().await;
    Ok(())
}

async fn connect_and_auth(
    endpoint: &Endpoint,
    ticket: &ShareTicket,
) -> std::result::Result<(Connection, u128), AuthError> {
    let conn = endpoint
        .connect(ticket.addr.clone(), ALPN)
        .await
        .map_err(|e| AuthError::Transport(anyhow::Error::from(e).context("failed to connect to host")))?;

    let auth_start = Instant::now();
    if let Err(e) = authenticate(&conn, &ticket.token).await {
        conn.close(1u32.into(), b"auth failed");
        return Err(e);
    }
    Ok((conn, auth_start.elapsed().as_millis()))
}

/// Returns `Ok(true)` if user pressed Ctrl+C, `Ok(false)` if the host connection closed.
async fn serve_connection(
    adb_listener: &TcpListener,
    fastboot_listener: &TcpListener,
    conn: &Connection,
) -> Result<bool> {
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("disconnecting...");
                return Ok(true);
            }
            _ = conn.closed() => {
                return Ok(false);
            }
            accepted = adb_listener.accept() => {
                let (tcp, peer) = accepted.context("failed to accept local ADB connection")?;
                debug!("accepted local ADB connection from {peer}");
                let conn = conn.clone();
                tokio::spawn(async move {
                    if let Err(e) = proxy_tcp_to_quic(tcp, conn, STREAM_ADB).await {
                        debug!("local ADB stream {peer} ended: {e:#}");
                    }
                });
            }
            accepted = fastboot_listener.accept() => {
                let (tcp, peer) = accepted.context("failed to accept local Fastboot connection")?;
                debug!("accepted local Fastboot connection from {peer}");
                let conn = conn.clone();
                tokio::spawn(async move {
                    if let Err(e) = proxy_tcp_to_quic(tcp, conn, STREAM_FASTBOOT).await {
                        debug!("local Fastboot stream {peer} ended: {e:#}");
                    }
                });
            }
        }
    }
}

/// Sleeps for `delay` or returns `true` immediately on Ctrl+C.
async fn wait_or_ctrl_c(delay: Duration) -> bool {
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("cancelled reconnect");
            true
        }
        _ = tokio::time::sleep(delay) => false,
    }
}

async fn authenticate(conn: &Connection, token: &AuthToken) -> std::result::Result<(), AuthError> {
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| AuthError::Transport(anyhow::Error::from(e).context("failed to open auth stream")))?;

    send.write_all(token)
        .await
        .map_err(|e| AuthError::Transport(anyhow::Error::from(e).context("failed to send auth token")))?;
    let _ = send.finish();

    let mut status = [0u8; 1];
    recv.read_exact(&mut status)
        .await
        .map_err(|e| AuthError::Transport(anyhow::Error::from(e).context("host closed connection during auth")))?;

    if status[0] != AUTH_OK {
        return Err(AuthError::Rejected);
    }

    Ok(())
}

async fn proxy_tcp_to_quic(tcp: TcpStream, conn: Connection, service_tag: u8) -> Result<()> {
    let _ = tcp.set_nodelay(true);
    let (mut quic_send, mut quic_recv) = conn
        .open_bi()
        .await
        .context("failed to open bidirectional QUIC stream")?;

    quic_send
        .write_all(&[service_tag])
        .await
        .context("failed to write stream service tag")?;

    let (mut tcp_read, mut tcp_write) = tcp.into_split();

    let c2s = async {
        let res = copy_to_compressed(&mut tcp_read, &mut quic_send).await;
        let _ = quic_send.finish();
        res
    };

    let s2c = async {
        let res = copy_from_compressed(&mut quic_recv, &mut tcp_write).await;
        let _ = tcp_write.shutdown().await;
        res
    };

    tokio::try_join!(c2s, s2c)?;
    Ok(())
}

async fn bind_with_fallback(
    preferred: &str,
    fallback_start: u16,
) -> std::io::Result<(TcpListener, bool)> {
    match TcpListener::bind(preferred).await {
        Ok(l) => Ok((l, false)),
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
            let host = preferred
                .rsplit_once(':')
                .map(|(h, _)| h)
                .unwrap_or("127.0.0.1");
            for port in fallback_start..fallback_start + 20 {
                if let Ok(l) = TcpListener::bind((host, port)).await {
                    return Ok((l, true));
                }
            }
            let l = TcpListener::bind((host, 0)).await?;
            Ok((l, true))
        }
        Err(e) => Err(e),
    }
}
