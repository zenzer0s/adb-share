use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use iroh::endpoint::{RecvStream, SendStream};
use nusb::descriptors::TransferType;
use nusb::transfer::{Bulk, Direction, In, Out};
use nusb::{Endpoint, Interface};
use tokio::sync::{Mutex, mpsc, oneshot};
use tracing::{debug, info};

use crate::cas::{ChunkHash, ChunkStore, decode_chunk_packet};
use crate::protocol::{
    CacheSyncHello, CacheSyncReq, CacheSyncResp, ChunkPacket, ChunkRef, FastbootReq, FastbootResp,
    read_msg, write_msg,
};

const USB_CLASS_VENDOR: u8 = 0xFF;
const USB_SUBCLASS_ADB: u8 = 0x42;
const USB_PROTOCOL_FASTBOOT: u8 = 0x03;
const MAX_USB_CHUNK: usize = 1024 * 1024; // 1 MiB per URB
const MAX_INFLIGHT_URBS: usize = 4; // 4 MiB in flight concurrently on USB bulk-OUT
const MAX_RAM_BUFFER: usize = 1024 * 1024 * 1024; // 1 GiB max RAM buffer per download
const PROGRESS_INTERVAL: Duration = Duration::from_millis(150);
const USB_WAIT_TIMEOUT: Duration = Duration::from_secs(30); // Handles slow bootloader <-> fastbootd reboots
const USB_POLL_INTERVAL: Duration = Duration::from_millis(400);
const USB_IDLE_TTL: Duration = Duration::from_secs(8);
const MAX_FASTBOOT_INFO_LEN: usize = 64;
const DECODE_PIPELINE_DEPTH: usize = 16;

struct FastbootUsb {
    _interface: Interface,
    bulk_out: Endpoint<Bulk, Out>,
    bulk_in: Endpoint<Bulk, In>,
}

impl FastbootUsb {
    /// Opens the first USB fastboot device, polling if none is present yet
    /// (handles bootloader <-> fastbootd reboots during `fastboot flashall`).
    async fn open_with_wait(timeout: Duration) -> Result<Self> {
        if let Ok(usb) = Self::open_first().await {
            return Ok(usb);
        }

        let start = Instant::now();
        let mut printed_wait = false;
        let mut last_err = None;
        while start.elapsed() < timeout {
            if !printed_wait && start.elapsed() >= Duration::from_secs(1) {
                info!("waiting for USB fastboot device (up to {}s)...", timeout.as_secs());
                printed_wait = true;
            }
            tokio::time::sleep(USB_POLL_INTERVAL).await;
            match Self::open_first().await {
                Ok(usb) => return Ok(usb),
                Err(e) => last_err = Some(e),
            }
        }

        Err(last_err.unwrap_or_else(|| {
            anyhow::anyhow!(
                "no USB fastboot device found (is the phone in bootloader/fastbootd mode?)"
            )
        }))
    }

    async fn open_first() -> Result<Self> {
        let devices = nusb::list_devices()
            .await
            .context("failed to enumerate USB devices")?;

        for dev_info in devices {
            let Ok(device) = dev_info.open().await else {
                continue;
            };
            let Ok(config) = device.active_configuration() else {
                continue;
            };

            for iface in config.interfaces() {
                for alt in iface.alt_settings() {
                    if alt.class() == USB_CLASS_VENDOR
                        && alt.subclass() == USB_SUBCLASS_ADB
                        && alt.protocol() == USB_PROTOCOL_FASTBOOT
                    {
                        let mut ep_in = None;
                        let mut ep_out = None;
                        for ep in alt.endpoints() {
                            if ep.transfer_type() == TransferType::Bulk {
                                match ep.direction() {
                                    Direction::In => ep_in = Some(ep.address()),
                                    Direction::Out => ep_out = Some(ep.address()),
                                }
                            }
                        }

                        if let (Some(in_addr), Some(out_addr)) = (ep_in, ep_out) {
                            let iface_num = alt.interface_number();
                            let interface = device
                                .claim_interface(iface_num)
                                .await
                                .context("failed to claim USB fastboot interface")?;
                            let mut bulk_out = interface
                                .endpoint::<Bulk, Out>(out_addr)
                                .context("failed to open USB bulk-OUT endpoint")?;
                            let mut bulk_in = interface
                                .endpoint::<Bulk, In>(in_addr)
                                .context("failed to open USB bulk-IN endpoint")?;
                            let _ = bulk_out.clear_halt().await;
                            let _ = bulk_in.clear_halt().await;

                            debug!(
                                "opened USB fastboot device (vid={:04x}, pid={:04x}, iface={iface_num})",
                                dev_info.vendor_id(),
                                dev_info.product_id()
                            );
                            return Ok(Self {
                                _interface: interface,
                                bulk_out,
                                bulk_in,
                            });
                        }
                    }
                }
            }
        }

        bail!("no USB fastboot device found (is the phone in bootloader/fastbootd mode?)")
    }

    async fn write_all(&mut self, data: &[u8]) -> Result<()> {
        self.write_all_with_progress(data, |_| {}).await
    }

    /// Pipelined multi-URB USB bulk-OUT transfer (keeps up to `MAX_INFLIGHT_URBS` queued).
    async fn write_all_with_progress<F>(&mut self, data: &[u8], mut on_progress: F) -> Result<()>
    where
        F: FnMut(usize),
    {
        let mut in_flight: usize = 0;
        let mut sent: usize = 0;
        let mut chunk_lens: VecDeque<usize> = VecDeque::with_capacity(MAX_INFLIGHT_URBS);

        for chunk in data.chunks(MAX_USB_CHUNK) {
            if in_flight >= MAX_INFLIGHT_URBS {
                let completion = self.bulk_out.next_complete().await;
                in_flight -= 1;
                let done_len = chunk_lens.pop_front().unwrap_or(0);
                if let Err(e) = completion.status {
                    while in_flight > 0 {
                        let _ = self.bulk_out.next_complete().await;
                        in_flight -= 1;
                    }
                    return Err(
                        anyhow::Error::from(e).context("USB fastboot bulk-OUT transfer failed")
                    );
                }
                sent += done_len;
                on_progress(sent);
            }

            let mut buf = self.bulk_out.allocate(chunk.len());
            buf.extend_from_slice(chunk);
            self.bulk_out.submit(buf);
            chunk_lens.push_back(chunk.len());
            in_flight += 1;
        }

        let mut first_err: Option<anyhow::Error> = None;
        while in_flight > 0 {
            let completion = self.bulk_out.next_complete().await;
            in_flight -= 1;
            let done_len = chunk_lens.pop_front().unwrap_or(0);
            if let Err(e) = completion.status {
                if first_err.is_none() {
                    first_err = Some(
                        anyhow::Error::from(e).context("USB fastboot bulk-OUT transfer failed"),
                    );
                }
            } else {
                sent += done_len;
                on_progress(sent);
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }

    async fn read_response(&mut self) -> Result<Vec<u8>> {
        let buf_len = self.bulk_in.max_packet_size().max(512);
        let buf = self.bulk_in.allocate(buf_len);
        self.bulk_in.submit(buf);
        let completion = self.bulk_in.next_complete().await;
        completion
            .status
            .context("USB fastboot bulk-IN transfer failed")?;
        Ok(completion.buffer[..completion.actual_len].to_vec())
    }
}

struct WarmUsbEntry {
    usb: FastbootUsb,
    last_used: Instant,
}

/// Keeps the USB fastboot interface open across rapid consecutive commands,
/// releasing it automatically after `USB_IDLE_TTL` of inactivity or on error/reboot.
pub struct WarmUsbPool {
    inner: Mutex<Option<WarmUsbEntry>>,
}

impl WarmUsbPool {
    pub fn new() -> Arc<Self> {
        let pool = Arc::new(Self {
            inner: Mutex::new(None),
        });
        let reaper = pool.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(2)).await;
                if let Ok(mut guard) = reaper.inner.try_lock() {
                    if let Some(ref entry) = *guard {
                        if entry.last_used.elapsed() >= USB_IDLE_TTL {
                            debug!("releasing idle USB fastboot interface");
                            *guard = None;
                        }
                    }
                }
            }
        });
        pool
    }

    async fn acquire(&self) -> Result<tokio::sync::MutexGuard<'_, Option<WarmUsbEntry>>> {
        let mut guard = self.inner.lock().await;
        if guard.is_none() {
            let usb = FastbootUsb::open_with_wait(USB_WAIT_TIMEOUT).await?;
            *guard = Some(WarmUsbEntry {
                usb,
                last_used: Instant::now(),
            });
        }
        Ok(guard)
    }
}

/// Handles `STREAM_CACHE_SYNC`: advertises existing host chunk hashes immediately,
/// then ingests background-prefetched chunks and responds to `Fence` checkpoints.
pub async fn handle_cache_sync_stream(
    mut quic_send: SendStream,
    mut quic_recv: RecvStream,
    store: Arc<ChunkStore>,
) -> Result<()> {
    let known_hashes = store.known_hashes();
    debug!("advertising {} cached chunks to client", known_hashes.len());
    write_msg(&mut quic_send, &CacheSyncHello { known_hashes }).await?;

    enum WorkItem {
        Chunk(ChunkPacket),
        Fence(u64, oneshot::Sender<()>),
    }

    let (work_tx, mut work_rx) = mpsc::channel::<WorkItem>(DECODE_PIPELINE_DEPTH);
    let store_worker = store.clone();
    let worker = tokio::task::spawn_blocking(move || -> Result<()> {
        let mut decompressor =
            zstd::bulk::Decompressor::new().context("failed to init zstd decompressor")?;
        while let Some(item) = work_rx.blocking_recv() {
            match item {
                WorkItem::Chunk(pkt) => {
                    if !store_worker.contains(&pkt.hash) {
                        match decode_chunk_packet(&pkt, &mut decompressor) {
                            Ok(raw) => store_worker.put(pkt.hash, raw),
                            Err(e) => debug!("dropped invalid prefetched chunk: {e:#}"),
                        }
                    }
                }
                WorkItem::Fence(_id, ack_tx) => {
                    let _ = ack_tx.send(());
                }
            }
        }
        Ok(())
    });

    while let Some(req) = read_msg::<_, CacheSyncReq>(&mut quic_recv).await? {
        match req {
            CacheSyncReq::PutChunk(pkt) => {
                if work_tx.send(WorkItem::Chunk(pkt)).await.is_err() {
                    break;
                }
            }
            CacheSyncReq::Fence(id) => {
                let (ack_tx, ack_rx) = oneshot::channel();
                if work_tx.send(WorkItem::Fence(id, ack_tx)).await.is_err() {
                    break;
                }
                let _ = ack_rx.await;
                write_msg(&mut quic_send, &CacheSyncResp::FenceAck(id)).await?;
            }
        }
    }

    drop(work_tx);
    let _ = worker.await;
    let _ = quic_send.finish();
    Ok(())
}

/// Handles `STREAM_FASTBOOT_V2`: structured fastboot commands + delta-synced CAS downloads.
pub async fn handle_fastboot_v2_stream(
    mut quic_send: SendStream,
    mut quic_recv: RecvStream,
    usb_pool: Arc<WarmUsbPool>,
    store: Arc<ChunkStore>,
) -> Result<()> {
    while let Some(req) = read_msg::<_, FastbootReq>(&mut quic_recv).await? {
        match req {
            FastbootReq::GetVarAll => {
                handle_getvar_all(&mut quic_send, &usb_pool).await?;
            }
            FastbootReq::Command(cmd) => {
                handle_standard_command(&mut quic_send, &mut quic_recv, &usb_pool, cmd).await?;
            }
            FastbootReq::DeltaDownloadBegin {
                cmd,
                total_size,
                whole_hash,
                manifest,
                pushing_count,
            } => {
                handle_delta_download(
                    &mut quic_send,
                    &mut quic_recv,
                    &usb_pool,
                    &store,
                    cmd,
                    total_size,
                    whole_hash,
                    manifest,
                    pushing_count,
                )
                .await?;
            }
            FastbootReq::RawDataChunk(_) | FastbootReq::Chunk(_) => {
                write_msg(
                    &mut quic_send,
                    &FastbootResp::Error("unexpected data/chunk outside active command".into()),
                )
                .await?;
                break;
            }
        }
    }

    let _ = quic_send.finish();
    Ok(())
}

async fn handle_getvar_all(
    quic_send: &mut SendStream,
    usb_pool: &Arc<WarmUsbPool>,
) -> Result<()> {
    let mut guard = match usb_pool.acquire().await {
        Ok(g) => g,
        Err(e) => {
            write_msg(quic_send, &FastbootResp::Error(format!("{e:#}"))).await?;
            return Ok(());
        }
    };

    if let Err(e) = guard.as_mut().unwrap().usb.write_all(b"getvar:all").await {
        *guard = None;
        write_msg(quic_send, &FastbootResp::Error(format!("{e:#}"))).await?;
        return Ok(());
    }

    let mut vars: Vec<(String, String)> = Vec::new();
    let mut raw_info: Vec<Vec<u8>> = Vec::new();
    let mut ok = false;

    loop {
        let resp = match guard.as_mut().unwrap().usb.read_response().await {
            Ok(r) => r,
            Err(e) => {
                *guard = None;
                write_msg(quic_send, &FastbootResp::Error(format!("{e:#}"))).await?;
                return Ok(());
            }
        };

        if let Some(info_bytes) = resp.strip_prefix(b"INFO") {
            let line = String::from_utf8_lossy(info_bytes);
            if let Some((k, v)) = parse_getvar_all_line(&line) {
                vars.push((k, v));
            }
            raw_info.push(resp);
        } else if resp.starts_with(b"OKAY") {
            ok = true;
            break;
        } else if resp.starts_with(b"FAIL") {
            ok = false;
            break;
        } else if resp.starts_with(b"TEXT") {
            raw_info.push(resp);
        } else {
            break;
        }
    }

    if let Some(entry) = guard.as_mut() {
        entry.last_used = Instant::now();
    }
    drop(guard);

    debug!("cached {} fastboot variables via getvar:all", vars.len());
    write_msg(quic_send, &FastbootResp::GetVarAll { vars, raw_info, ok }).await?;
    Ok(())
}

fn parse_getvar_all_line(line: &str) -> Option<(String, String)> {
    // Bootloaders typically emit "(bootloader) key: value" or "key: value"
    let cleaned = line
        .trim()
        .strip_prefix("(bootloader)")
        .unwrap_or(line)
        .trim();
    let (k, v) = cleaned.split_once(':')?;
    let key = k.trim();
    if key.is_empty() || key.contains(' ') {
        return None;
    }
    Some((key.to_string(), v.trim().to_string()))
}

async fn handle_standard_command(
    quic_send: &mut SendStream,
    quic_recv: &mut RecvStream,
    usb_pool: &Arc<WarmUsbPool>,
    cmd: Vec<u8>,
) -> Result<()> {
    let cmd_str = String::from_utf8_lossy(&cmd).into_owned();
    debug!("fastboot cmd: {cmd_str}");

    let flash_target = cmd
        .strip_prefix(b"flash:")
        .or_else(|| cmd.strip_prefix(b"erase:"))
        .map(|p| String::from_utf8_lossy(p).into_owned());
    let flash_start = Instant::now();
    if let Some(ref part) = flash_target {
        let action = if cmd.starts_with(b"erase:") {
            "Erasing"
        } else {
            "Flashing"
        };
        print!("[FLASH] {action} '{part}' on phone...");
        let _ = std::io::stdout().flush();
    }

    let mut guard = match usb_pool.acquire().await {
        Ok(g) => g,
        Err(e) => {
            if flash_target.is_some() {
                println!(" FAILED ({e})");
            }
            let mut msg = format!("FAIL{e}");
            msg.truncate(MAX_FASTBOOT_INFO_LEN);
            write_msg(quic_send, &FastbootResp::UsbPacket(msg.into_bytes())).await?;
            write_msg(quic_send, &FastbootResp::CommandDone).await?;
            return Ok(());
        }
    };

    if let Err(e) = guard.as_mut().unwrap().usb.write_all(&cmd).await {
        // Stale USB handle (e.g. phone rebooted while idle): reopen once and retry
        debug!("warm USB write failed ({e:#}), reopening USB device...");
        *guard = None;
        let usb = match FastbootUsb::open_with_wait(USB_WAIT_TIMEOUT).await {
            Ok(u) => u,
            Err(open_err) => {
                if flash_target.is_some() {
                    println!(" FAILED ({open_err})");
                }
                let mut msg = format!("FAIL{open_err}");
                msg.truncate(MAX_FASTBOOT_INFO_LEN);
                write_msg(quic_send, &FastbootResp::UsbPacket(msg.into_bytes())).await?;
                write_msg(quic_send, &FastbootResp::CommandDone).await?;
                return Ok(());
            }
        };
        *guard = Some(WarmUsbEntry {
            usb,
            last_used: Instant::now(),
        });
        if let Err(e2) = guard.as_mut().unwrap().usb.write_all(&cmd).await {
            *guard = None;
            if flash_target.is_some() {
                println!(" FAILED ({e2})");
            }
            write_msg(quic_send, &FastbootResp::Error(format!("{e2:#}"))).await?;
            return Ok(());
        }
    }

    let is_reboot = cmd.starts_with(b"reboot") || cmd == b"continue";

    loop {
        let resp = match guard.as_mut().unwrap().usb.read_response().await {
            Ok(r) => r,
            Err(e) => {
                *guard = None;
                if flash_target.is_some() {
                    println!(" FAILED ({e})");
                }
                write_msg(quic_send, &FastbootResp::Error(format!("{e:#}"))).await?;
                return Ok(());
            }
        };

        debug!("fastboot resp: {}", String::from_utf8_lossy(&resp));
        write_msg(quic_send, &FastbootResp::UsbPacket(resp.clone())).await?;

        if resp.starts_with(b"OKAY") {
            if flash_target.is_some() {
                println!(" OKAY ({:.2}s)", flash_start.elapsed().as_secs_f64());
            }
            break;
        } else if resp.starts_with(b"FAIL") {
            if flash_target.is_some() {
                println!(
                    " FAILED ({})",
                    String::from_utf8_lossy(&resp[4..]).trim()
                );
            }
            break;
        } else if resp.starts_with(b"DATA") {
            let hex_str = std::str::from_utf8(&resp[4..])
                .context("invalid UTF-8 in DATA length")?
                .trim();
            let mut remaining = usize::from_str_radix(hex_str, 16)
                .with_context(|| format!("invalid hex DATA length: {hex_str}"))?;
            while remaining > 0 {
                match read_msg::<_, FastbootReq>(quic_recv).await? {
                    Some(FastbootReq::RawDataChunk(chunk)) => {
                        if let Err(e) = guard.as_mut().unwrap().usb.write_all(&chunk).await {
                            *guard = None;
                            write_msg(quic_send, &FastbootResp::Error(format!("{e:#}"))).await?;
                            return Ok(());
                        }
                        remaining = remaining.saturating_sub(chunk.len());
                    }
                    _ => bail!("client disconnected during raw fastboot DATA phase"),
                }
            }
        } else if resp.starts_with(b"INFO") || resp.starts_with(b"TEXT") {
            continue;
        } else {
            *guard = None;
            bail!(
                "unexpected fastboot response: {}",
                String::from_utf8_lossy(&resp)
            );
        }
    }

    if is_reboot {
        *guard = None;
    } else if let Some(entry) = guard.as_mut() {
        entry.last_used = Instant::now();
    }

    write_msg(quic_send, &FastbootResp::CommandDone).await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn handle_delta_download(
    quic_send: &mut SendStream,
    quic_recv: &mut RecvStream,
    usb_pool: &Arc<WarmUsbPool>,
    store: &Arc<ChunkStore>,
    cmd: Vec<u8>,
    total_size: u64,
    whole_hash: ChunkHash,
    manifest: Vec<ChunkRef>,
    pushing_count: u32,
) -> Result<()> {
    let total_size_usize = total_size as usize;
    if total_size_usize > MAX_RAM_BUFFER {
        write_msg(
            quic_send,
            &FastbootResp::Error(format!("download exceeds 1 GiB limit: {total_size}")),
        )
        .await?;
        return Ok(());
    }

    let dl_start = Instant::now();
    let total_mib = total_size as f64 / (1024.0 * 1024.0);
    let mut wire_bytes: u64 = 0;

    // 1. Receive optimistically pushed chunks via a pipelined blocking decoder
    let mut in_download: HashMap<ChunkHash, Vec<u8>> =
        HashMap::with_capacity(pushing_count as usize);
    if pushing_count > 0 {
        receive_and_decode_chunks(
            quic_recv,
            store,
            &mut in_download,
            pushing_count as usize,
            &mut wire_bytes,
            dl_start,
            total_mib,
        )
        .await?;
    }

    // 2. Assemble directly into a single `ram_buf`, recording any cache misses (e.g. evicted chunks)
    let mut ram_buf = vec![0u8; total_size_usize];
    let mut missing_slots: Vec<(usize, usize, ChunkHash)> = Vec::new();
    let mut missing_set: HashSet<ChunkHash> = HashSet::new();
    let mut cache_hit_bytes: u64 = 0;
    let mut offset = 0usize;

    for cref in &manifest {
        let len = cref.raw_len as usize;
        if offset + len > total_size_usize {
            write_msg(
                quic_send,
                &FastbootResp::Error("manifest exceeds declared total_size".into()),
            )
            .await?;
            return Ok(());
        }

        if let Some(bytes) = in_download.get(&cref.hash) {
            if bytes.len() != len {
                write_msg(
                    quic_send,
                    &FastbootResp::Error("pushed chunk length mismatch".into()),
                )
                .await?;
                return Ok(());
            }
            ram_buf[offset..offset + len].copy_from_slice(bytes);
        } else if let Some(bytes) = store.get(&cref.hash) {
            if bytes.len() == len {
                ram_buf[offset..offset + len].copy_from_slice(&bytes);
                cache_hit_bytes += len as u64;
            } else {
                missing_slots.push((offset, len, cref.hash));
                missing_set.insert(cref.hash);
            }
        } else {
            missing_slots.push((offset, len, cref.hash));
            missing_set.insert(cref.hash);
        }

        offset += len;
    }

    if offset != total_size_usize {
        write_msg(
            quic_send,
            &FastbootResp::Error(format!(
                "manifest byte count mismatch ({offset} != {total_size_usize})"
            )),
        )
        .await?;
        return Ok(());
    }

    // Free pushed chunks map early if no misses remain
    if missing_slots.is_empty() {
        drop(in_download);
    } else {
        // 3. Reconcile any evicted/missing chunks with client
        let needed: Vec<ChunkHash> = missing_set.into_iter().collect();
        debug!("requesting {} missing chunks from client", needed.len());
        write_msg(quic_send, &FastbootResp::NeedChunks(needed.clone())).await?;

        receive_and_decode_chunks(
            quic_recv,
            store,
            &mut in_download,
            needed.len(),
            &mut wire_bytes,
            dl_start,
            total_mib,
        )
        .await?;

        for (slot_off, slot_len, hash) in missing_slots {
            let Some(bytes) = in_download.get(&hash) else {
                write_msg(
                    quic_send,
                    &FastbootResp::Error("client did not provide requested chunk".into()),
                )
                .await?;
                return Ok(());
            };
            if bytes.len() != slot_len {
                write_msg(
                    quic_send,
                    &FastbootResp::Error("reconciled chunk length mismatch".into()),
                )
                .await?;
                return Ok(());
            }
            ram_buf[slot_off..slot_off + slot_len].copy_from_slice(bytes);
        }
        drop(in_download);
    }

    // 4. End-to-end cryptographic verification before touching USB!
    let verify_buf = ram_buf;
    let (ram_buf, actual_hash) = tokio::task::spawn_blocking(move || {
        let h = *blake3::hash(&verify_buf).as_bytes();
        (verify_buf, h)
    })
    .await
    .context("BLAKE3 verification task panicked")?;

    if actual_hash != whole_hash {
        write_msg(
            quic_send,
            &FastbootResp::Error(
                "end-to-end BLAKE3 verification failed before USB write (phone untouched)".into(),
            ),
        )
        .await?;
        return Ok(());
    }

    let dl_secs = dl_start.elapsed().as_secs_f64().max(0.001);
    let dl_speed = total_mib / dl_secs;
    let wire_mib = wire_bytes as f64 / (1024.0 * 1024.0);
    let hit_pct = if total_size > 0 {
        (cache_hit_bytes * 100) / total_size
    } else {
        100
    };
    println!(
        "\r[RAM]   {total_mib:6.1} / {total_mib:.1} MiB (100%) — {dl_speed:5.1} MiB/s ({dl_secs:.2}s, cache {hit_pct}%, wire {wire_mib:.1} MiB)   "
    );

    let mut ram_info =
        format!("INFO[adb-share] RAM {total_mib:.1}M ({dl_secs:.1}s, hit {hit_pct}%) -> USB");
    ram_info.truncate(MAX_FASTBOOT_INFO_LEN);
    let _ = write_msg(quic_send, &FastbootResp::UsbPacket(ram_info.into_bytes())).await;

    // 5. Blast verified `ram_buf` over USB using 4-URB async pipelining!
    let mut guard = match usb_pool.acquire().await {
        Ok(g) => g,
        Err(e) => {
            let mut msg = format!("FAIL{e}");
            msg.truncate(MAX_FASTBOOT_INFO_LEN);
            write_msg(quic_send, &FastbootResp::UsbPacket(msg.into_bytes())).await?;
            write_msg(quic_send, &FastbootResp::CommandDone).await?;
            return Ok(());
        }
    };

    let usb_start = Instant::now();
    if let Err(e) = guard.as_mut().unwrap().usb.write_all(&cmd).await {
        // Reopen once if stale USB handle
        *guard = None;
        let usb = match FastbootUsb::open_with_wait(USB_WAIT_TIMEOUT).await {
            Ok(u) => u,
            Err(open_err) => {
                let mut msg = format!("FAIL{open_err}");
                msg.truncate(MAX_FASTBOOT_INFO_LEN);
                write_msg(quic_send, &FastbootResp::UsbPacket(msg.into_bytes())).await?;
                write_msg(quic_send, &FastbootResp::CommandDone).await?;
                return Ok(());
            }
        };
        *guard = Some(WarmUsbEntry {
            usb,
            last_used: Instant::now(),
        });
        if let Err(e2) = guard.as_mut().unwrap().usb.write_all(&cmd).await {
            *guard = None;
            write_msg(quic_send, &FastbootResp::Error(format!("{e2:#}"))).await?;
            return Ok(());
        }
        debug!("recovered stale USB handle during download ({e:#})");
    }

    let usb_resp = match guard.as_mut().unwrap().usb.read_response().await {
        Ok(r) => r,
        Err(e) => {
            *guard = None;
            write_msg(quic_send, &FastbootResp::Error(format!("{e:#}"))).await?;
            return Ok(());
        }
    };

    if !usb_resp.starts_with(b"DATA") {
        write_msg(quic_send, &FastbootResp::UsbPacket(usb_resp)).await?;
        write_msg(quic_send, &FastbootResp::CommandDone).await?;
        return Ok(());
    }

    let mut last_usb_print = Instant::now() - PROGRESS_INTERVAL;
    if let Err(e) = guard
        .as_mut()
        .unwrap()
        .usb
        .write_all_with_progress(&ram_buf, |sent| {
            if last_usb_print.elapsed() >= PROGRESS_INTERVAL {
                let sent_mib = sent as f64 / (1024.0 * 1024.0);
                let pct = (sent * 100) / total_size_usize.max(1);
                let speed = sent_mib / usb_start.elapsed().as_secs_f64().max(0.001);
                print!(
                    "\r[USB]   {sent_mib:6.1} / {total_mib:.1} MiB ({pct:3}%) — {speed:5.1} MiB/s   "
                );
                let _ = std::io::stdout().flush();
                last_usb_print = Instant::now();
            }
        })
        .await
    {
        *guard = None;
        println!();
        write_msg(quic_send, &FastbootResp::Error(format!("{e:#}"))).await?;
        return Ok(());
    }
    drop(ram_buf);

    let usb_secs = usb_start.elapsed().as_secs_f64().max(0.001);
    let usb_speed = total_mib / usb_secs;
    println!(
        "\r[USB]   {total_mib:6.1} / {total_mib:.1} MiB (100%) — {usb_speed:5.1} MiB/s ({usb_secs:.2}s)   "
    );

    let mut usb_info = format!("INFO[adb-share] USB done ({usb_secs:.1}s @ {usb_speed:.1}M/s)");
    usb_info.truncate(MAX_FASTBOOT_INFO_LEN);
    let _ = write_msg(quic_send, &FastbootResp::UsbPacket(usb_info.into_bytes())).await;

    loop {
        let resp = match guard.as_mut().unwrap().usb.read_response().await {
            Ok(r) => r,
            Err(e) => {
                *guard = None;
                write_msg(quic_send, &FastbootResp::Error(format!("{e:#}"))).await?;
                return Ok(());
            }
        };
        let done = resp.starts_with(b"OKAY") || resp.starts_with(b"FAIL");
        write_msg(quic_send, &FastbootResp::UsbPacket(resp)).await?;
        if done {
            break;
        }
    }

    if let Some(entry) = guard.as_mut() {
        entry.last_used = Instant::now();
    }
    write_msg(quic_send, &FastbootResp::CommandDone).await?;
    Ok(())
}

async fn receive_and_decode_chunks(
    quic_recv: &mut RecvStream,
    store: &Arc<ChunkStore>,
    in_download: &mut HashMap<ChunkHash, Vec<u8>>,
    count: usize,
    wire_bytes: &mut u64,
    dl_start: Instant,
    total_mib: f64,
) -> Result<()> {
    let (pkt_tx, mut pkt_rx) = mpsc::channel::<ChunkPacket>(DECODE_PIPELINE_DEPTH);
    let (dec_tx, mut dec_rx) = mpsc::channel::<Result<(ChunkHash, Vec<u8>)>>(DECODE_PIPELINE_DEPTH);

    let store_worker = store.clone();
    let decode_task = tokio::task::spawn_blocking(move || {
        let mut decompressor = match zstd::bulk::Decompressor::new() {
            Ok(d) => d,
            Err(e) => {
                let _ = dec_tx.blocking_send(Err(anyhow::Error::from(e)
                    .context("failed to init zstd decompressor")));
                return;
            }
        };

        while let Some(pkt) = pkt_rx.blocking_recv() {
            let hash = pkt.hash;
            match decode_chunk_packet(&pkt, &mut decompressor) {
                Ok(raw) => {
                    store_worker.put(hash, raw.clone());
                    if dec_tx.blocking_send(Ok((hash, raw))).is_err() {
                        break;
                    }
                }
                Err(e) => {
                    let _ = dec_tx.blocking_send(Err(e));
                    break;
                }
            }
        }
    });

    let mut received_raw: u64 = 0;
    let mut last_print = Instant::now() - PROGRESS_INTERVAL;

    let read_fut = async {
        for _ in 0..count {
            match read_msg::<_, FastbootReq>(quic_recv).await? {
                Some(FastbootReq::Chunk(pkt)) => {
                    *wire_bytes += (pkt.data.len() + 48) as u64;
                    if pkt_tx.send(pkt).await.is_err() {
                        break;
                    }
                }
                _ => bail!("client disconnected while streaming delta chunks (phone untouched)"),
            }
        }
        drop(pkt_tx);
        Ok::<(), anyhow::Error>(())
    };

    let collect_fut = async {
        while let Some(res) = dec_rx.recv().await {
            let (hash, raw) = res?;
            received_raw += raw.len() as u64;
            in_download.insert(hash, raw);

            if last_print.elapsed() >= PROGRESS_INTERVAL {
                let done_mib = received_raw as f64 / (1024.0 * 1024.0);
                let speed = done_mib / dl_start.elapsed().as_secs_f64().max(0.001);
                print!(
                    "\r[RAM]   +{done_mib:5.1} MiB delta / {total_mib:.1} MiB — {speed:5.1} MiB/s   "
                );
                let _ = std::io::stdout().flush();
                last_print = Instant::now();
            }
        }
        Ok::<(), anyhow::Error>(())
    };

    tokio::try_join!(read_fut, collect_fut)?;
    decode_task
        .await
        .context("delta chunk decode worker panicked")?;
    Ok(())
}
