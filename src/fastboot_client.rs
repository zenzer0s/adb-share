use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use iroh::endpoint::{Connection, RecvStream, SendStream};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tracing::{debug, info};

use crate::cas::{self, CHUNK_ZSTD_LEVEL, ChunkHash, encode_chunk_packet};
use crate::protocol::{
    CacheSyncHello, CacheSyncReq, CacheSyncResp, ChunkPacket, FastbootReq, FastbootResp, read_msg,
    write_msg,
};
use crate::{STREAM_CACHE_SYNC, STREAM_FASTBOOT_V2};

const FASTBOOT_HANDSHAKE: &[u8; 4] = b"FB01";
const MAX_TCP_FRAME: usize = 64 * 1024 * 1024; // 64 MiB per fastboot TCP frame
const MAX_RAM_BUFFER: usize = 1024 * 1024 * 1024; // 1 GiB max delta download buffer
const PROGRESS_INTERVAL: Duration = Duration::from_millis(200);
const ENCODE_PIPELINE_DEPTH: usize = 16;
const PREFETCH_WINDOW_BYTES: usize = 64 * 1024 * 1024; // 64 MiB streaming window per file
const MAX_FASTBOOT_INFO_LEN: usize = 64;

#[derive(Default)]
struct GetvarCache {
    primed_all: bool,
    entries: HashMap<String, Vec<u8>>,
}

struct CacheSyncChannel {
    send: SendStream,
    recv: RecvStream,
}

/// Per-connection client state shared across all local Fastboot TCP connections
/// and background prefetch requests.
pub struct ClientFastbootState {
    known_chunks: Arc<StdMutex<HashSet<ChunkHash>>>,
    getvar_cache: Arc<AsyncMutex<GetvarCache>>,
    cache_sync: Arc<AsyncMutex<Option<CacheSyncChannel>>>,
    fence_seq: AtomicU64,
}

impl ClientFastbootState {
    pub async fn init(conn: &Connection) -> Arc<Self> {
        let state = Arc::new(Self {
            known_chunks: Arc::new(StdMutex::new(HashSet::new())),
            getvar_cache: Arc::new(AsyncMutex::new(GetvarCache::default())),
            cache_sync: Arc::new(AsyncMutex::new(None)),
            fence_seq: AtomicU64::new(1),
        });

        match open_cache_sync(conn).await {
            Ok((channel, known)) => {
                let count = known.len();
                {
                    let mut guard = state.known_chunks.lock().unwrap();
                    guard.extend(known);
                }
                *state.cache_sync.lock().await = Some(channel);
                if count > 0 {
                    info!("synced {count} cached chunks from host");
                }
            }
            Err(e) => {
                debug!("cache sync init failed (continuing with empty index): {e:#}");
            }
        }

        state
    }

    fn has_chunk(&self, hash: &ChunkHash) -> bool {
        self.known_chunks.lock().unwrap().contains(hash)
    }

    fn mark_chunks_known(&self, hashes: impl IntoIterator<Item = ChunkHash>) {
        let mut guard = self.known_chunks.lock().unwrap();
        guard.extend(hashes);
    }

    async fn invalidate_getvar_cache(&self) {
        let mut cache = self.getvar_cache.lock().await;
        cache.primed_all = false;
        cache.entries.clear();
    }
}

async fn open_cache_sync(conn: &Connection) -> Result<(CacheSyncChannel, Vec<ChunkHash>)> {
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .context("failed to open cache sync stream")?;
    send.write_all(&[STREAM_CACHE_SYNC])
        .await
        .context("failed to write STREAM_CACHE_SYNC tag")?;

    let hello = read_msg::<_, CacheSyncHello>(&mut recv)
        .await?
        .context("host closed cache sync stream before hello")?;

    Ok((CacheSyncChannel { send, recv }, hello.known_hashes))
}

struct LazyFbStream {
    conn: Connection,
    stream: Option<(SendStream, RecvStream)>,
}

impl LazyFbStream {
    fn new(conn: Connection) -> Self {
        Self { conn, stream: None }
    }

    async fn get_mut(&mut self) -> Result<(&mut SendStream, &mut RecvStream)> {
        if self.stream.is_none() {
            let (mut send, recv) = self
                .conn
                .open_bi()
                .await
                .context("failed to open STREAM_FASTBOOT_V2")?;
            send.write_all(&[STREAM_FASTBOOT_V2])
                .await
                .context("failed to write STREAM_FASTBOOT_V2 tag")?;
            self.stream = Some((send, recv));
        }
        let (s, r) = self.stream.as_mut().unwrap();
        Ok((s, r))
    }

    fn finish(mut self) {
        if let Some((mut send, _)) = self.stream.take() {
            let _ = send.finish();
        }
    }
}

async fn read_local_tcp_frame(tcp: &mut TcpStream) -> Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 8];
    let mut filled = 0usize;
    while filled < 8 {
        let n = tcp.read(&mut len_buf[filled..]).await?;
        if n == 0 {
            if filled == 0 {
                return Ok(None);
            }
            bail!("unexpected EOF reading local fastboot TCP frame length");
        }
        filled += n;
    }

    let len = u64::from_be_bytes(len_buf) as usize;
    if len > MAX_TCP_FRAME {
        bail!("local fastboot TCP frame too large: {len} bytes");
    }

    let mut payload = vec![0u8; len];
    tcp.read_exact(&mut payload)
        .await
        .context("failed to read local fastboot TCP frame payload")?;
    Ok(Some(payload))
}

async fn write_local_tcp_frame(tcp: &mut TcpStream, payload: &[u8]) -> Result<()> {
    let mut framed = Vec::with_capacity(8 + payload.len());
    framed.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    framed.extend_from_slice(payload);
    tcp.write_all(&framed)
        .await
        .context("failed to write local fastboot TCP frame")?;
    Ok(())
}

/// Fastboot-protocol-aware local proxy (`127.0.0.1:5554`):
/// - Completes `FB01` handshake locally (0 ms).
/// - Caches `getvar:all` and individual immutable `getvar:*` responses locally (0 ms).
/// - Intercepts `download:<hex_size>` and performs FastCDC + BLAKE3 delta upload.
pub async fn handle_local_fastboot_tcp(
    mut tcp: TcpStream,
    conn: Connection,
    state: Arc<ClientFastbootState>,
) -> Result<()> {
    let _ = tcp.set_nodelay(true);

    // 1. Local FB01 handshake (saves 1 full WAN RTT per fastboot command!)
    tcp.write_all(FASTBOOT_HANDSHAKE)
        .await
        .context("failed to send local FB01 handshake")?;
    let mut hs = [0u8; 4];
    tcp.read_exact(&mut hs)
        .await
        .context("failed to read local FB01 handshake")?;
    if &hs != FASTBOOT_HANDSHAKE {
        bail!("invalid local fastboot handshake: expected FB01, got {hs:?}");
    }

    let mut fb_stream = LazyFbStream::new(conn);

    // 2. Command/response loop
    while let Some(cmd) = read_local_tcp_frame(&mut tcp).await? {
        debug!("local fastboot cmd: {}", String::from_utf8_lossy(&cmd));

        // Fast path A: cached read-only `getvar:<var>`
        if let Some(var_bytes) = cmd.strip_prefix(b"getvar:") {
            let var_name = String::from_utf8_lossy(var_bytes).trim().to_string();
            if is_cacheable_getvar(&var_name) {
                if let Some(cached_resp) =
                    resolve_cached_getvar(&var_name, &cmd, &mut fb_stream, &state).await?
                {
                    write_local_tcp_frame(&mut tcp, &cached_resp).await?;
                    continue;
                }
            }
        }

        // Fast path B: delta-synced `download:<hex_size>`
        if let Some(hex_bytes) = cmd.strip_prefix(b"download:") {
            let hex_str = std::str::from_utf8(hex_bytes)
                .context("invalid UTF-8 in download length")?
                .trim()
                .to_string();
            if let Ok(total_size) = usize::from_str_radix(&hex_str, 16) {
                if total_size > 0 && total_size <= MAX_RAM_BUFFER {
                    handle_local_delta_download(
                        &mut tcp,
                        &mut fb_stream,
                        &state,
                        cmd,
                        &hex_str,
                        total_size,
                    )
                    .await?;
                    continue;
                }
            }
        }

        // Invalidate getvar cache on state-mutating commands
        if command_invalidates_getvar(&cmd) {
            state.invalidate_getvar_cache().await;
        }

        // Standard pass-through command
        let (send, recv) = fb_stream.get_mut().await?;
        write_msg(send, &FastbootReq::Command(cmd)).await?;

        loop {
            match read_msg::<_, FastbootResp>(recv).await? {
                Some(FastbootResp::UsbPacket(pkt)) => {
                    let is_data = pkt.starts_with(b"DATA");
                    write_local_tcp_frame(&mut tcp, &pkt).await?;

                    if is_data {
                        let hex_str = std::str::from_utf8(&pkt[4..])
                            .context("invalid UTF-8 in DATA length")?
                            .trim();
                        let mut remaining = usize::from_str_radix(hex_str, 16)
                            .with_context(|| format!("invalid hex DATA length: {hex_str}"))?;
                        while remaining > 0 {
                            let Some(chunk) = read_local_tcp_frame(&mut tcp).await? else {
                                bail!("local fastboot disconnected during DATA phase");
                            };
                            remaining = remaining.saturating_sub(chunk.len());
                            write_msg(send, &FastbootReq::RawDataChunk(chunk)).await?;
                        }
                    }
                }
                Some(FastbootResp::CommandDone) => break,
                Some(FastbootResp::Error(msg)) => {
                    state.invalidate_getvar_cache().await;
                    let mut fail = format!("FAIL{msg}");
                    fail.truncate(MAX_FASTBOOT_INFO_LEN);
                    let _ = write_local_tcp_frame(&mut tcp, fail.as_bytes()).await;
                    break;
                }
                Some(_) => bail!("unexpected FastbootResp during command"),
                None => bail!("host closed fastboot stream unexpectedly"),
            }
        }
    }

    fb_stream.finish();
    Ok(())
}

fn is_cacheable_getvar(var: &str) -> bool {
    if var.is_empty() || var == "all" {
        return false;
    }
    !matches!(
        var,
        "battery-voltage" | "battery-soc-ok" | "snapshot-update-status"
    )
}

fn command_invalidates_getvar(cmd: &[u8]) -> bool {
    cmd.starts_with(b"reboot")
        || cmd == b"continue"
        || cmd.starts_with(b"set_active:")
        || cmd.starts_with(b"create-logical-partition:")
        || cmd.starts_with(b"delete-logical-partition:")
        || cmd.starts_with(b"resize-logical-partition:")
        || cmd.starts_with(b"update-super:")
        || cmd.starts_with(b"snapshot-update:")
        || cmd.starts_with(b"oem ")
        || cmd.starts_with(b"flashing ")
}

async fn resolve_cached_getvar(
    var_name: &str,
    cmd: &[u8],
    fb_stream: &mut LazyFbStream,
    state: &Arc<ClientFastbootState>,
) -> Result<Option<Vec<u8>>> {
    {
        let cache = state.getvar_cache.lock().await;
        if let Some(resp) = cache.entries.get(var_name) {
            debug!("getvar cache HIT: {var_name}");
            return Ok(Some(resp.clone()));
        }
    }

    // Prime from host `getvar:all` once per connection/boot state
    let need_prime = {
        let cache = state.getvar_cache.lock().await;
        !cache.primed_all
    };

    if need_prime {
        let (send, recv) = fb_stream.get_mut().await?;
        write_msg(send, &FastbootReq::GetVarAll).await?;
        match read_msg::<_, FastbootResp>(recv).await? {
            Some(FastbootResp::GetVarAll { vars, ok, .. }) => {
                let mut cache = state.getvar_cache.lock().await;
                cache.primed_all = true;
                if ok {
                    for (k, v) in vars {
                        let mut pkt = Vec::with_capacity(4 + v.len());
                        pkt.extend_from_slice(b"OKAY");
                        pkt.extend_from_slice(v.as_bytes());
                        cache.entries.insert(k, pkt);
                    }
                }
                if let Some(resp) = cache.entries.get(var_name) {
                    debug!("getvar cache HIT (after getvar:all): {var_name}");
                    return Ok(Some(resp.clone()));
                }
            }
            Some(FastbootResp::Error(e)) => {
                debug!("getvar:all failed on host ({e}); falling back to direct getvar");
            }
            _ => {}
        }
    }

    // Variable wasn't in `getvar:all` (common for per-partition `is-logical:*` or `has-slot:*`).
    // Query host once and cache the single-packet response.
    let (send, recv) = fb_stream.get_mut().await?;
    write_msg(send, &FastbootReq::Command(cmd.to_vec())).await?;

    let mut final_pkt: Option<Vec<u8>> = None;
    let mut had_extra_packets = false;
    loop {
        match read_msg::<_, FastbootResp>(recv).await? {
            Some(FastbootResp::UsbPacket(pkt)) => {
                if pkt.starts_with(b"OKAY") || pkt.starts_with(b"FAIL") {
                    final_pkt = Some(pkt);
                } else {
                    had_extra_packets = true;
                }
            }
            Some(FastbootResp::CommandDone) => break,
            Some(FastbootResp::Error(msg)) => {
                state.invalidate_getvar_cache().await;
                let mut fail = format!("FAIL{msg}");
                fail.truncate(MAX_FASTBOOT_INFO_LEN);
                return Ok(Some(fail.into_bytes()));
            }
            Some(_) => bail!("unexpected response during getvar"),
            None => bail!("host closed stream during getvar"),
        }
    }

    if let Some(pkt) = final_pkt {
        if !had_extra_packets {
            let mut cache = state.getvar_cache.lock().await;
            cache.entries.insert(var_name.to_string(), pkt.clone());
        }
        return Ok(Some(pkt));
    }

    Ok(None)
}

async fn handle_local_delta_download(
    tcp: &mut TcpStream,
    fb_stream: &mut LazyFbStream,
    state: &Arc<ClientFastbootState>,
    cmd: Vec<u8>,
    hex_str: &str,
    total_size: usize,
) -> Result<()> {
    let start = Instant::now();
    let total_mib = total_size as f64 / (1024.0 * 1024.0);

    // 1. Reply DATA locally immediately and ingest payload from local fastboot over loopback (~GB/s)
    let data_reply = format!("DATA{hex_str}");
    write_local_tcp_frame(tcp, data_reply.as_bytes()).await?;

    let mut payload = Vec::with_capacity(total_size);
    while payload.len() < total_size {
        let Some(frame) = read_local_tcp_frame(tcp).await? else {
            bail!("local fastboot disconnected while sending download payload");
        };
        if payload.len() + frame.len() > total_size {
            bail!("local fastboot sent more bytes than declared download size");
        }
        payload.extend_from_slice(&frame);
    }

    // 2. FastCDC chunking + BLAKE3 hashing on blocking thread pool
    let (payload, chunks, whole_hash) = tokio::task::spawn_blocking(move || {
        let chunks = cas::chunk_slice(&payload);
        let whole_hash = *blake3::hash(&payload).as_bytes();
        (payload, chunks, whole_hash)
    })
    .await
    .context("chunking task panicked")?;

    let manifest = cas::manifest_from_chunks(&chunks);

    // 3. Determine unique chunks missing on host
    let mut unique_push: Vec<(usize, usize, ChunkHash)> = Vec::new();
    let mut planned_push: HashSet<ChunkHash> = HashSet::new();
    let mut cache_hit_bytes: u64 = 0;

    {
        let known = state.known_chunks.lock().unwrap();
        for &(off, len, hash) in &chunks {
            if known.contains(&hash) {
                cache_hit_bytes += len as u64;
            } else if planned_push.insert(hash) {
                unique_push.push((off, len, hash));
            } else {
                // Intra-download duplicate chunk (e.g. repeated zero blocks in dtbo)
                cache_hit_bytes += len as u64;
            }
        }
    }

    let pushing_count = unique_push.len() as u32;
    let payload = Arc::new(payload);

    // 4. Send DeltaDownloadBegin + optimistically stream missing chunks (0 extra RTT!)
    let (send, recv) = fb_stream.get_mut().await?;
    let mut wire_bytes = write_msg(
        send,
        &FastbootReq::DeltaDownloadBegin {
            cmd,
            total_size: total_size as u64,
            whole_hash,
            manifest,
            pushing_count,
        },
    )
    .await? as u64;

    if !unique_push.is_empty() {
        wire_bytes += stream_encoded_chunks(
            send,
            payload.clone(),
            unique_push,
            start,
            total_mib,
            cache_hit_bytes,
            total_size as u64,
        )
        .await?;
    }

    // 5. Handle host responses (including rare NeedChunks reconciliation if host evicted a chunk)
    let mut confirmed_hashes: Vec<ChunkHash> = planned_push.into_iter().collect();
    let mut had_error = false;

    loop {
        match read_msg::<_, FastbootResp>(recv).await? {
            Some(FastbootResp::NeedChunks(needed)) => {
                debug!(
                    "reconciling {} chunks requested by host (evicted or cold)",
                    needed.len()
                );
                let needed_set: HashSet<ChunkHash> = needed.into_iter().collect();
                let mut resend: Vec<(usize, usize, ChunkHash)> = Vec::new();
                let mut seen: HashSet<ChunkHash> = HashSet::new();
                for &(off, len, hash) in &chunks {
                    if needed_set.contains(&hash) && seen.insert(hash) {
                        resend.push((off, len, hash));
                        confirmed_hashes.push(hash);
                    }
                }
                wire_bytes += stream_encoded_chunks(
                    send,
                    payload.clone(),
                    resend,
                    start,
                    total_mib,
                    0,
                    total_size as u64,
                )
                .await?;
            }
            Some(FastbootResp::UsbPacket(pkt)) => {
                write_local_tcp_frame(tcp, &pkt).await?;
            }
            Some(FastbootResp::CommandDone) => break,
            Some(FastbootResp::Error(msg)) => {
                had_error = true;
                state.invalidate_getvar_cache().await;
                let mut fail = format!("FAIL{msg}");
                fail.truncate(MAX_FASTBOOT_INFO_LEN);
                let _ = write_local_tcp_frame(tcp, fail.as_bytes()).await;
                break;
            }
            Some(_) => bail!("unexpected FastbootResp during delta download"),
            None => bail!("host closed stream during delta download"),
        }
    }

    if !had_error {
        state.mark_chunks_known(confirmed_hashes);
        if total_size >= 1024 * 1024 {
            let secs = start.elapsed().as_secs_f64().max(0.001);
            let speed = total_mib / secs;
            let wire_mib = wire_bytes as f64 / (1024.0 * 1024.0);
            let hit_pct = (cache_hit_bytes * 100) / (total_size as u64).max(1);
            println!(
                "\r[FASTBOOT] {total_mib:6.1} MiB (cache {hit_pct:3}%, wire: {wire_mib:.1} MiB) — {speed:5.1} MiB/s ({secs:.2}s)   "
            );
        }
    }

    Ok(())
}

async fn stream_encoded_chunks(
    send: &mut SendStream,
    payload: Arc<Vec<u8>>,
    chunks_to_send: Vec<(usize, usize, ChunkHash)>,
    start: Instant,
    total_mib: f64,
    cache_hit_bytes: u64,
    total_size: u64,
) -> Result<u64> {
    let (pkt_tx, mut pkt_rx) = mpsc::channel::<ChunkPacket>(ENCODE_PIPELINE_DEPTH);
    let encode_task = tokio::task::spawn_blocking(move || -> Result<()> {
        let mut compressor = zstd::bulk::Compressor::new(CHUNK_ZSTD_LEVEL)
            .context("failed to init zstd compressor")?;
        for (off, len, hash) in chunks_to_send {
            let pkt = encode_chunk_packet(hash, &payload[off..off + len], &mut compressor);
            if pkt_tx.blocking_send(pkt).is_err() {
                break;
            }
        }
        Ok(())
    });

    let mut wire_bytes: u64 = 0;
    let mut sent_raw: u64 = cache_hit_bytes;
    let mut last_print = Instant::now() - PROGRESS_INTERVAL;
    let hit_pct = if total_size > 0 {
        (cache_hit_bytes * 100) / total_size
    } else {
        0
    };

    while let Some(pkt) = pkt_rx.recv().await {
        let raw_len = pkt.raw_len as u64;
        wire_bytes += write_msg(send, &FastbootReq::Chunk(pkt)).await? as u64;
        sent_raw += raw_len;

        if total_size >= 1024 * 1024 && last_print.elapsed() >= PROGRESS_INTERVAL {
            let done_mib = (sent_raw.min(total_size)) as f64 / (1024.0 * 1024.0);
            let wire_mib = wire_bytes as f64 / (1024.0 * 1024.0);
            let speed = done_mib / start.elapsed().as_secs_f64().max(0.001);
            print!(
                "\r[FASTBOOT] {done_mib:6.1} / {total_mib:.1} MiB (cache {hit_pct:3}%, wire: {wire_mib:.1} MiB) — {speed:5.1} MiB/s   "
            );
            let _ = std::io::stdout().flush();
            last_print = Instant::now();
        }
    }

    encode_task
        .await
        .context("chunk encoder worker panicked")??;
    Ok(wire_bytes)
}

/// Handles a local loopback prefetch connection from `adb-share flash`.
///
/// Protocol (line-oriented):
///   Client sends: `<idx>\t<path>\n` ... followed by `END\n`
///   Server replies: `READY <idx> <hit_pct> <wire_bytes>\n` as soon as the first 64 MiB
///   (or entire file) is confirmed cached on host, then `DONE\n` when all files finish.
pub async fn handle_local_prefetch_tcp(
    tcp: TcpStream,
    conn: Connection,
    state: Arc<ClientFastbootState>,
) -> Result<()> {
    let _ = tcp.set_nodelay(true);
    let (read_half, mut write_half) = tcp.into_split();
    let mut lines = BufReader::new(read_half).lines();

    let mut files: Vec<(usize, PathBuf)> = Vec::new();
    while let Some(line) = lines.next_line().await? {
        if line == "END" {
            break;
        }
        if let Some((idx_str, path_str)) = line.split_once('\t') {
            if let Ok(idx) = idx_str.parse::<usize>() {
                files.push((idx, PathBuf::from(path_str)));
            }
        }
    }

    if files.is_empty() {
        write_half.write_all(b"DONE\n").await?;
        return Ok(());
    }

    // Ensure STREAM_CACHE_SYNC is open (re-open if it dropped)
    let mut sync_guard = state.cache_sync.lock().await;
    if sync_guard.is_none() {
        let (channel, known) = open_cache_sync(&conn).await?;
        state.mark_chunks_known(known);
        *sync_guard = Some(channel);
    }

    for (idx, path) in files {
        let res = prefetch_single_file(
            idx,
            path,
            sync_guard.as_mut().unwrap(),
            &state,
            &mut write_half,
        )
        .await;

        if let Err(e) = res {
            // Reset broken cache sync stream so next attempt re-opens cleanly
            *sync_guard = None;
            let _ = write_half
                .write_all(format!("ERR {idx} {e:#}\n").as_bytes())
                .await;
            return Err(e);
        }
    }

    write_half.write_all(b"DONE\n").await?;
    Ok(())
}

async fn prefetch_single_file(
    idx: usize,
    path: PathBuf,
    channel: &mut CacheSyncChannel,
    state: &Arc<ClientFastbootState>,
    reply: &mut tokio::net::tcp::OwnedWriteHalf,
) -> Result<()> {
    let mut file = tokio::fs::File::open(&path)
        .await
        .with_context(|| format!("failed to open {} for prefetch", path.display()))?;

    let mut carry: Vec<u8> = Vec::new();
    let mut window_buf = vec![0u8; PREFETCH_WINDOW_BYTES];
    let mut announced_ready = false;
    let mut total_raw: u64 = 0;
    let mut total_hit: u64 = 0;
    let mut total_wire: u64 = 0;
    let mut pending_hashes: Vec<ChunkHash> = Vec::new();

    loop {
        let mut filled = 0usize;
        while filled < window_buf.len() {
            let n = file.read(&mut window_buf[filled..]).await?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        let eof = filled < window_buf.len();

        if filled == 0 && carry.is_empty() {
            break;
        }

        let mut combined = Vec::with_capacity(carry.len() + filled);
        combined.extend_from_slice(&carry);
        combined.extend_from_slice(&window_buf[..filled]);
        carry.clear();

        if !combined.is_empty() {
            let (data, mut chunks) = tokio::task::spawn_blocking(move || {
                let chunks = cas::chunk_slice(&combined);
                (combined, chunks)
            })
            .await
            .context("prefetch chunking task panicked")?;

            // Carry over the final partial chunk when not at EOF so FastCDC boundaries
            // stay bit-for-bit identical to chunking the entire file continuously.
            if !eof && chunks.len() > 1 {
                if let Some((last_off, last_len, _)) = chunks.pop() {
                    carry.extend_from_slice(&data[last_off..last_off + last_len]);
                }
            }

            let mut to_send: Vec<(usize, usize, ChunkHash)> = Vec::new();
            let mut batch_seen: HashSet<ChunkHash> = HashSet::new();
            {
                let known = state.known_chunks.lock().unwrap();
                for &(off, len, hash) in &chunks {
                    total_raw += len as u64;
                    if known.contains(&hash) || !batch_seen.insert(hash) {
                        total_hit += len as u64;
                    } else {
                        to_send.push((off, len, hash));
                        pending_hashes.push(hash);
                    }
                }
            }

            if !to_send.is_empty() {
                let data_arc = Arc::new(data);
                let (pkt_tx, mut pkt_rx) = mpsc::channel::<ChunkPacket>(ENCODE_PIPELINE_DEPTH);
                let enc_task = tokio::task::spawn_blocking(move || -> Result<()> {
                    let mut comp = zstd::bulk::Compressor::new(CHUNK_ZSTD_LEVEL)
                        .context("failed to init zstd compressor")?;
                    for (off, len, hash) in to_send {
                        let pkt = encode_chunk_packet(hash, &data_arc[off..off + len], &mut comp);
                        if pkt_tx.blocking_send(pkt).is_err() {
                            break;
                        }
                    }
                    Ok(())
                });

                while let Some(pkt) = pkt_rx.recv().await {
                    total_wire +=
                        write_msg(&mut channel.send, &CacheSyncReq::PutChunk(pkt)).await? as u64;
                }
                enc_task.await.context("prefetch encoder panicked")??;
            }
        }

        // Emit Fence after the first 64 MiB window (or at EOF) so `fastboot flash`
        // can start flashing chunk 1 immediately while we keep prefetching the rest!
        if !announced_ready || eof {
            let fence_id = state.fence_seq.fetch_add(1, Ordering::Relaxed);
            write_msg(&mut channel.send, &CacheSyncReq::Fence(fence_id)).await?;
            match read_msg::<_, CacheSyncResp>(&mut channel.recv).await? {
                Some(CacheSyncResp::FenceAck(ack)) if ack == fence_id => {}
                other => bail!("unexpected cache sync fence response: {other:?}"),
            }

            state.mark_chunks_known(pending_hashes.drain(..));

            if !announced_ready {
                announced_ready = true;
                let hit_pct = if total_raw > 0 {
                    (total_hit * 100) / total_raw
                } else {
                    100
                };
                reply
                    .write_all(format!("READY {idx} {hit_pct} {total_wire}\n").as_bytes())
                    .await?;
            }
        }

        if eof {
            break;
        }
    }

    if !announced_ready {
        reply.write_all(format!("READY {idx} 100 0\n").as_bytes()).await?;
    }

    Ok(())
}
