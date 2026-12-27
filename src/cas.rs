use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use tracing::{debug, warn};

use crate::protocol::{ChunkPacket, ChunkRef};

pub type ChunkHash = [u8; 32];

pub const MIN_CHUNK: usize = 64 * 1024; // 64 KiB
pub const AVG_CHUNK: usize = 256 * 1024; // 256 KiB
pub const MAX_CHUNK: usize = 1024 * 1024; // 1 MiB
pub const CHUNK_ZSTD_LEVEL: i32 = 1;
const MIN_COMPRESS_BYTES: usize = 1024;
const HOT_RAM_CAP_BYTES: usize = 192 * 1024 * 1024; // 192 MiB hot RAM cache
const MAX_ADVERTISED_HASHES: usize = 32_768;

// Normalized FastCDC masks (19 bits below AVG_CHUNK, 17 bits at/above AVG_CHUNK)
const MASK_S: u64 = 0xFFFF_E000_0000_0000;
const MASK_L: u64 = 0xFFFF_8000_0000_0000;

const fn generate_gear_table() -> [u64; 256] {
    let mut table = [0u64; 256];
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut i = 0usize;
    while i < 256 {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        table[i] = z ^ (z >> 31);
        i += 1;
    }
    table
}

static GEAR_TABLE: [u64; 256] = generate_gear_table();

/// Computes the next FastCDC chunk boundary length for `data`.
pub fn next_chunk_len(data: &[u8]) -> usize {
    let n = data.len();
    if n <= MIN_CHUNK {
        return n;
    }

    let max_end = n.min(MAX_CHUNK);
    let normal_end = n.min(AVG_CHUNK);
    let mut fp: u64 = 0;
    let mut i = MIN_CHUNK;

    while i < normal_end {
        fp = (fp << 1).wrapping_add(GEAR_TABLE[data[i] as usize]);
        if (fp & MASK_S) == 0 {
            return i + 1;
        }
        i += 1;
    }

    while i < max_end {
        fp = (fp << 1).wrapping_add(GEAR_TABLE[data[i] as usize]);
        if (fp & MASK_L) == 0 {
            return i + 1;
        }
        i += 1;
    }

    max_end
}

/// Splits `data` into content-defined chunks and returns `(offset, len, blake3_hash)` tuples.
pub fn chunk_slice(data: &[u8]) -> Vec<(usize, usize, ChunkHash)> {
    let mut out = Vec::with_capacity((data.len() / AVG_CHUNK) + 2);
    let mut offset = 0usize;
    while offset < data.len() {
        let len = next_chunk_len(&data[offset..]);
        let hash = *blake3::hash(&data[offset..offset + len]).as_bytes();
        out.push((offset, len, hash));
        offset += len;
    }
    out
}

/// Builds a `Vec<ChunkRef>` manifest from chunk tuples.
pub fn manifest_from_chunks(chunks: &[(usize, usize, ChunkHash)]) -> Vec<ChunkRef> {
    chunks
        .iter()
        .map(|&(_, len, hash)| ChunkRef {
            hash,
            raw_len: len as u32,
        })
        .collect()
}

/// Encodes one chunk into a wire `ChunkPacket` using a reusable zstd compressor.
pub fn encode_chunk_packet(
    hash: ChunkHash,
    raw: &[u8],
    compressor: &mut zstd::bulk::Compressor<'_>,
) -> ChunkPacket {
    if raw.len() >= MIN_COMPRESS_BYTES {
        if let Ok(comp) = compressor.compress(raw) {
            if comp.len() + 32 < raw.len() {
                return ChunkPacket {
                    hash,
                    raw_len: raw.len() as u32,
                    compressed: true,
                    data: comp,
                };
            }
        }
    }

    ChunkPacket {
        hash,
        raw_len: raw.len() as u32,
        compressed: false,
        data: raw.to_vec(),
    }
}

/// Decodes and cryptographically verifies a wire `ChunkPacket` using a reusable zstd decompressor.
pub fn decode_chunk_packet(
    pkt: &ChunkPacket,
    decompressor: &mut zstd::bulk::Decompressor<'_>,
) -> Result<Vec<u8>> {
    let expected_len = pkt.raw_len as usize;
    if expected_len > MAX_CHUNK {
        bail!("chunk raw_len exceeds MAX_CHUNK: {expected_len}");
    }

    let raw = if pkt.compressed {
        decompressor
            .decompress(&pkt.data, expected_len.max(1))
            .context("failed to decompress chunk packet")?
    } else {
        pkt.data.clone()
    };

    if raw.len() != expected_len {
        bail!(
            "chunk length mismatch: expected {expected_len} bytes, got {}",
            raw.len()
        );
    }

    let actual_hash = *blake3::hash(&raw).as_bytes();
    if actual_hash != pkt.hash {
        bail!("chunk BLAKE3 integrity check failed");
    }

    Ok(raw)
}

#[derive(Debug, Clone, Copy)]
struct DiskEntry {
    len: u32,
    last_used: u64,
}

#[derive(Debug)]
struct StoreState {
    disk_entries: HashMap<ChunkHash, DiskEntry>,
    disk_bytes: u64,
    hot_ram: HashMap<ChunkHash, (Vec<u8>, u64)>,
    hot_ram_bytes: usize,
    tick: u64,
}

/// Host-side LRU content-addressed chunk store backed by hot RAM + optional persistent disk cache.
pub struct ChunkStore {
    dir: Option<PathBuf>,
    max_disk_bytes: u64,
    max_ram_bytes: usize,
    state: Mutex<StoreState>,
}

impl ChunkStore {
    /// Opens (or initializes) a chunk store.
    /// When `max_disk_mb == 0`, runs in RAM-only mode (up to 256 MiB LRU).
    pub fn open(cache_root: &Path, max_disk_mb: u64) -> Self {
        let max_disk_bytes = max_disk_mb.saturating_mul(1024 * 1024);
        let max_ram_bytes = if max_disk_bytes == 0 {
            256 * 1024 * 1024
        } else {
            HOT_RAM_CAP_BYTES
        };

        let mut disk_entries = HashMap::new();
        let mut disk_bytes = 0u64;
        let mut tick = 0u64;

        let dir = if max_disk_bytes > 0 {
            let chunks_dir = cache_root.join("chunks");
            match std::fs::create_dir_all(&chunks_dir) {
                Ok(()) => {
                    scan_existing_chunks(&chunks_dir, &mut disk_entries, &mut disk_bytes, &mut tick);
                    Some(chunks_dir)
                }
                Err(e) => {
                    warn!(
                        "could not initialize disk chunk cache at {} ({e}); using RAM-only cache",
                        chunks_dir.display()
                    );
                    None
                }
            }
        } else {
            None
        };

        let store = Self {
            dir,
            max_disk_bytes,
            max_ram_bytes,
            state: Mutex::new(StoreState {
                disk_entries,
                disk_bytes,
                hot_ram: HashMap::new(),
                hot_ram_bytes: 0,
                tick,
            }),
        };

        store.evict_disk_if_needed();
        store
    }

    pub fn stats(&self) -> (usize, u64) {
        let state = self.state.lock().unwrap();
        if self.dir.is_some() {
            (state.disk_entries.len(), state.disk_bytes)
        } else {
            (state.hot_ram.len(), state.hot_ram_bytes as u64)
        }
    }

    /// Returns the most recently used chunk hashes currently stored.
    pub fn known_hashes(&self) -> Vec<ChunkHash> {
        let state = self.state.lock().unwrap();
        let mut pairs: Vec<(ChunkHash, u64)> = if self.dir.is_some() {
            state
                .disk_entries
                .iter()
                .map(|(&h, e)| (h, e.last_used))
                .collect()
        } else {
            state
                .hot_ram
                .iter()
                .map(|(&h, (_, lu))| (h, *lu))
                .collect()
        };

        if pairs.len() > MAX_ADVERTISED_HASHES {
            pairs.sort_unstable_by(|a, b| b.1.cmp(&a.1));
            pairs.truncate(MAX_ADVERTISED_HASHES);
        }

        pairs.into_iter().map(|(h, _)| h).collect()
    }

    pub fn contains(&self, hash: &ChunkHash) -> bool {
        let state = self.state.lock().unwrap();
        state.hot_ram.contains_key(hash) || state.disk_entries.contains_key(hash)
    }

    /// Retrieves a chunk by hash, verifying its BLAKE3 digest when loaded from disk.
    pub fn get(&self, hash: &ChunkHash) -> Option<Vec<u8>> {
        {
            let mut state = self.state.lock().unwrap();
            state.tick = state.tick.wrapping_add(1);
            let tick = state.tick;

            if let Some((data, last_used)) = state.hot_ram.get_mut(hash) {
                *last_used = tick;
                let cloned = data.clone();
                if let Some(entry) = state.disk_entries.get_mut(hash) {
                    entry.last_used = tick;
                }
                return Some(cloned);
            }

            if !state.disk_entries.contains_key(hash) {
                return None;
            }
            if let Some(entry) = state.disk_entries.get_mut(hash) {
                entry.last_used = tick;
            }
        }

        // Read from disk outside mutex
        let path = self.chunk_path(hash)?;
        match std::fs::read(&path) {
            Ok(bytes) => {
                if *blake3::hash(&bytes).as_bytes() != *hash {
                    warn!(
                        "evicting corrupted cached chunk {}",
                        encode_hex_prefix(hash)
                    );
                    self.remove_disk_entry(hash, &path);
                    return None;
                }
                self.insert_hot_ram(*hash, bytes.clone());
                Some(bytes)
            }
            Err(_) => {
                self.remove_disk_entry(hash, &path);
                None
            }
        }
    }

    /// Stores a verified chunk into hot RAM and (if enabled) atomically to disk.
    pub fn put(&self, hash: ChunkHash, data: Vec<u8>) {
        let len = data.len();
        if len == 0 || len > MAX_CHUNK {
            return;
        }

        let need_disk_write = {
            let mut state = self.state.lock().unwrap();
            state.tick = state.tick.wrapping_add(1);
            let tick = state.tick;
            if let Some(entry) = state.disk_entries.get_mut(&hash) {
                entry.last_used = tick;
                false
            } else {
                self.dir.is_some()
            }
        };

        if need_disk_write {
            if let Some(path) = self.chunk_path(&hash) {
                if let Err(e) = write_chunk_atomic(&path, &data) {
                    debug!("failed to persist chunk to {}: {e:#}", path.display());
                } else {
                    let mut state = self.state.lock().unwrap();
                    state.tick = state.tick.wrapping_add(1);
                    let tick = state.tick;
                    if state
                        .disk_entries
                        .insert(
                            hash,
                            DiskEntry {
                                len: len as u32,
                                last_used: tick,
                            },
                        )
                        .is_none()
                    {
                        state.disk_bytes = state.disk_bytes.saturating_add(len as u64);
                    }
                }
            }
            self.evict_disk_if_needed();
        }

        self.insert_hot_ram(hash, data);
    }

    fn insert_hot_ram(&self, hash: ChunkHash, data: Vec<u8>) {
        let len = data.len();
        let mut state = self.state.lock().unwrap();
        state.tick = state.tick.wrapping_add(1);
        let tick = state.tick;

        if let Some((_, last_used)) = state.hot_ram.get_mut(&hash) {
            *last_used = tick;
            return;
        }

        state.hot_ram.insert(hash, (data, tick));
        state.hot_ram_bytes = state.hot_ram_bytes.saturating_add(len);

        if state.hot_ram_bytes > self.max_ram_bytes {
            let target = (self.max_ram_bytes * 3) / 4;
            let mut victims: Vec<(ChunkHash, u64)> = state
                .hot_ram
                .iter()
                .map(|(&h, (_, lu))| (h, *lu))
                .collect();
            victims.sort_unstable_by_key(|&(_, lu)| lu);
            for (h, _) in victims {
                if state.hot_ram_bytes <= target {
                    break;
                }
                if let Some((removed, _)) = state.hot_ram.remove(&h) {
                    state.hot_ram_bytes = state.hot_ram_bytes.saturating_sub(removed.len());
                }
            }
        }
    }

    fn evict_disk_if_needed(&self) {
        if self.dir.is_none() || self.max_disk_bytes == 0 {
            return;
        }

        let to_delete: Vec<ChunkHash> = {
            let mut state = self.state.lock().unwrap();
            if state.disk_bytes <= self.max_disk_bytes {
                return;
            }
            let target = (self.max_disk_bytes * 85) / 100;
            let mut victims: Vec<(ChunkHash, u64)> = state
                .disk_entries
                .iter()
                .map(|(&h, e)| (h, e.last_used))
                .collect();
            victims.sort_unstable_by_key(|&(_, lu)| lu);

            let mut removed = Vec::new();
            for (h, _) in victims {
                if state.disk_bytes <= target {
                    break;
                }
                if let Some(entry) = state.disk_entries.remove(&h) {
                    state.disk_bytes = state.disk_bytes.saturating_sub(entry.len as u64);
                    removed.push(h);
                }
            }
            removed
        };

        for hash in to_delete {
            if let Some(path) = self.chunk_path(&hash) {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    fn remove_disk_entry(&self, hash: &ChunkHash, path: &Path) {
        let _ = std::fs::remove_file(path);
        let mut state = self.state.lock().unwrap();
        if let Some(entry) = state.disk_entries.remove(hash) {
            state.disk_bytes = state.disk_bytes.saturating_sub(entry.len as u64);
        }
    }

    fn chunk_path(&self, hash: &ChunkHash) -> Option<PathBuf> {
        let root = self.dir.as_ref()?;
        let hex = encode_hex(hash);
        Some(root.join(&hex[..2]).join(format!("{hex}.bin")))
    }
}

fn write_chunk_atomic(path: &Path, data: &[u8]) -> Result<()> {
    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("tmp.{}.{seq}", std::process::id()));
    std::fs::write(&tmp, data)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

fn scan_existing_chunks(
    root: &Path,
    entries: &mut HashMap<ChunkHash, DiskEntry>,
    total_bytes: &mut u64,
    tick: &mut u64,
) {
    let Ok(subdirs) = std::fs::read_dir(root) else {
        return;
    };

    let mut found: Vec<(ChunkHash, u32, u64)> = Vec::new();
    for sub in subdirs.flatten() {
        let path = sub.path();
        if !path.is_dir() {
            continue;
        }
        let Ok(files) = std::fs::read_dir(&path) else {
            continue;
        };
        for file in files.flatten() {
            let fpath = file.path();
            let Some(name) = fpath.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let Some(hex_stem) = name.strip_suffix(".bin") else {
                continue;
            };
            let Some(hash) = decode_hex(hex_stem) else {
                continue;
            };
            let Ok(meta) = file.metadata() else {
                continue;
            };
            let len = meta.len();
            if len == 0 || len > MAX_CHUNK as u64 {
                let _ = std::fs::remove_file(&fpath);
                continue;
            }
            let mtime = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(0);
            found.push((hash, len as u32, mtime));
        }
    }

    found.sort_unstable_by_key(|&(_, _, mtime)| mtime);
    for (hash, len, _) in found {
        *tick = tick.wrapping_add(1);
        entries.insert(
            hash,
            DiskEntry {
                len,
                last_used: *tick,
            },
        );
        *total_bytes = total_bytes.saturating_add(len as u64);
    }
}

fn encode_hex(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

fn encode_hex_prefix(bytes: &[u8; 32]) -> String {
    encode_hex(bytes)[..12].to_string()
}

fn decode_hex(s: &str) -> Option<ChunkHash> {
    if s.len() != 64 {
        return None;
    }
    let bytes = s.as_bytes();
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fastcdc_chunks_cover_entire_input_and_detect_shifted_data() {
        let mut img_a = vec![0u8; 2 * 1024 * 1024];
        for (i, b) in img_a.iter_mut().enumerate() {
            *b = ((i * 31 + 17) % 251) as u8;
        }

        // Insert 4 KiB at the front (simulating a rebuilt image with shifted offsets)
        let mut img_b = vec![0xAAu8; 4096];
        img_b.extend_from_slice(&img_a);

        let chunks_a = chunk_slice(&img_a);
        let chunks_b = chunk_slice(&img_b);

        let total_a: usize = chunks_a.iter().map(|c| c.1).sum();
        let total_b: usize = chunks_b.iter().map(|c| c.1).sum();
        assert_eq!(total_a, img_a.len());
        assert_eq!(total_b, img_b.len());

        let set_a: std::collections::HashSet<ChunkHash> = chunks_a.iter().map(|c| c.2).collect();
        let reused_bytes: usize = chunks_b
            .iter()
            .filter(|c| set_a.contains(&c.2))
            .map(|c| c.1)
            .sum();
        assert!(
            reused_bytes > (img_a.len() * 60) / 100,
            "expected FastCDC to reuse most shifted chunks, got {reused_bytes} / {}",
            img_a.len()
        );
    }

    #[test]
    fn chunk_packet_roundtrip_and_integrity() {
        let raw = vec![0x42u8; 256 * 1024];
        let hash = *blake3::hash(&raw).as_bytes();
        let mut comp = zstd::bulk::Compressor::new(CHUNK_ZSTD_LEVEL).unwrap();
        let mut decomp = zstd::bulk::Decompressor::new().unwrap();

        let pkt = encode_chunk_packet(hash, &raw, &mut comp);
        assert!(pkt.compressed);
        assert!(pkt.data.len() < 1024);

        let restored = decode_chunk_packet(&pkt, &mut decomp).unwrap();
        assert_eq!(restored, raw);
    }
}
