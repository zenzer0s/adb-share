use std::io::Write;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use iroh::Endpoint;
use iroh::endpoint::{Connection, presets};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

use crate::compress::{copy_from_compressed, copy_to_compressed_with_progress};
use crate::ticket::{AuthToken, ShareTicket};
use crate::{ALPN, AUTH_OK, STREAM_ADB, STREAM_FASTBOOT};

const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(15);
const PROGRESS_THRESHOLD_BYTES: u64 = 1024 * 1024; // Only show upload progress for transfers >= 1 MiB
const PROGRESS_INTERVAL: Duration = Duration::from_millis(200);

enum AuthError {
    Rejected,
    VersionMismatch,
    Transport(anyhow::Error),
}

pub async fn run_client(
    ticket_str: String,
    listen_addr: String,
    fastboot_listen_addr: String,
    auto_reconnect: bool,
) -> Result<()> {
    let candidates = ShareTicket::parse_candidates(&ticket_str)?;
    let mut candidate_idx = 0usize;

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
        let ticket = &candidates[candidate_idx];
        info!("connecting to host {}...", ticket.addr.id);
        let conn = match connect_and_auth(&endpoint, ticket).await {
            Ok((conn, handshake_ms)) => {
                backoff = INITIAL_BACKOFF;
                let path_desc = describe_connection_path(&conn);
                if first_connect {
                    first_connect = false;
                    println!(
                        "Authenticated and connected ({path_desc}, handshake: {handshake_ms}ms)"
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
                    println!(
                        "Reconnected to remote ADB host ({path_desc}, handshake: {handshake_ms}ms)"
                    );
                }
                conn
            }
            Err(AuthError::Rejected) => {
                endpoint.close().await;
                bail!("authentication rejected by host (invalid token)");
            }
            Err(AuthError::VersionMismatch) => {
                endpoint.close().await;
                bail!(
                    "version mismatch with host — update both machines to the same adb-share version (check `adb-share --version`)"
                );
            }
            Err(AuthError::Transport(e)) => {
                // Near UTC midnight, immediately try adjacent day candidate before backing off
                if candidate_idx + 1 < candidates.len() {
                    candidate_idx += 1;
                    debug!("trying adjacent UTC day code candidate...");
                    continue;
                }
                candidate_idx = 0;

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

        // Watch for Relay -> Direct P2P upgrades in the background
        let watch_conn = conn.clone();
        let watcher = tokio::spawn(watch_path_upgrades(watch_conn));

        let should_exit = serve_connection(&adb_listener, &fastboot_listener, &conn).await?;
        watcher.abort();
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
        .map_err(|e| {
            let msg = format!("{e:#}");
            if msg.contains("error 120") || msg.contains("doesn't support any known protocol") {
                AuthError::VersionMismatch
            } else {
                AuthError::Transport(anyhow::Error::from(e).context("failed to connect to host"))
            }
        })?;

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
        let start = Instant::now();
        let mut last_print = Instant::now() - PROGRESS_INTERVAL;
        let mut printed_progress = false;
        let label = if service_tag == STREAM_FASTBOOT {
            "FASTBOOT"
        } else {
            "ADB"
        };

        let res = copy_to_compressed_with_progress(&mut tcp_read, &mut quic_send, |stats| {
            if stats.raw_bytes >= PROGRESS_THRESHOLD_BYTES
                && last_print.elapsed() >= PROGRESS_INTERVAL
            {
                let raw_mib = stats.raw_bytes as f64 / (1024.0 * 1024.0);
                let wire_mib = stats.wire_bytes as f64 / (1024.0 * 1024.0);
                let speed = raw_mib / start.elapsed().as_secs_f64().max(0.001);
                let saved = if stats.wire_bytes < stats.raw_bytes {
                    ((stats.raw_bytes - stats.wire_bytes) * 100) / stats.raw_bytes
                } else {
                    0
                };
                print!(
                    "\r[UPLOAD {label}] {raw_mib:6.1} MiB (wire: {wire_mib:.1} MiB, saved {saved}%) — {speed:5.1} MiB/s   "
                );
                let _ = std::io::stdout().flush();
                last_print = Instant::now();
                printed_progress = true;
            }
        })
        .await;

        if printed_progress {
            if let Ok(stats) = res {
                let raw_mib = stats.raw_bytes as f64 / (1024.0 * 1024.0);
                let wire_mib = stats.wire_bytes as f64 / (1024.0 * 1024.0);
                let secs = start.elapsed().as_secs_f64().max(0.001);
                let speed = raw_mib / secs;
                let saved = if stats.wire_bytes < stats.raw_bytes {
                    ((stats.raw_bytes - stats.wire_bytes) * 100) / stats.raw_bytes
                } else {
                    0
                };
                println!(
                    "\r[UPLOAD {label}] {raw_mib:6.1} MiB (wire: {wire_mib:.1} MiB, saved {saved}%) — {speed:5.1} MiB/s ({secs:.2}s)   "
                );
            } else {
                println!();
            }
        }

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

fn describe_connection_path(conn: &Connection) -> String {
    let paths = conn.paths();
    let active = paths
        .iter()
        .find(|p| p.is_selected())
        .or_else(|| paths.iter().next());

    match active {
        Some(p) if p.is_ip() => format!("Direct P2P, {}ms RTT", p.rtt().as_millis()),
        Some(p) if p.is_relay() => format!("Relay, {}ms RTT", p.rtt().as_millis()),
        Some(p) => format!("{}ms RTT", p.rtt().as_millis()),
        None => "connected".to_string(),
    }
}

async fn watch_path_upgrades(conn: Connection) {
    let mut was_direct = conn.paths().iter().any(|p| p.is_selected() && p.is_ip());
    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        if conn.close_reason().is_some() {
            break;
        }
        let paths = conn.paths();
        if let Some(p) = paths.iter().find(|p| p.is_selected()) {
            let is_direct = p.is_ip();
            if is_direct && !was_direct {
                was_direct = true;
                info!("upgraded to Direct P2P ({}ms RTT)", p.rtt().as_millis());
            } else if !is_direct && was_direct {
                was_direct = false;
                info!("switched to Relay ({}ms RTT)", p.rtt().as_millis());
            }
        }
    }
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
