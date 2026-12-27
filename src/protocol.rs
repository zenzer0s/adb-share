use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::cas::ChunkHash;

/// Maximum serialized control/chunk message size (16 MiB).
const MAX_MSG_LEN: usize = 16 * 1024 * 1024;

/// A single content-addressed chunk on the wire (optionally zstd-compressed).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkPacket {
    pub hash: ChunkHash,
    pub raw_len: u32,
    pub compressed: bool,
    pub data: Vec<u8>,
}

/// Reference to a chunk inside a fastboot download manifest.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ChunkRef {
    pub hash: ChunkHash,
    pub raw_len: u32,
}

/// Initial hello sent by host to client on `STREAM_CACHE_SYNC`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheSyncHello {
    pub known_hashes: Vec<ChunkHash>,
}

/// Messages sent from client to host on `STREAM_CACHE_SYNC` (background prefetch).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CacheSyncReq {
    PutChunk(ChunkPacket),
    Fence(u64),
}

/// Messages sent from host to client on `STREAM_CACHE_SYNC`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CacheSyncResp {
    FenceAck(u64),
}

/// Requests sent from client to host on `STREAM_FASTBOOT_V2`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FastbootReq {
    /// Query `getvar:all` locally over USB and return parsed key/value pairs.
    GetVarAll,
    /// Execute a standard fastboot command (e.g. `flash:boot_a`, `getvar:product`, `reboot`).
    Command(Vec<u8>),
    /// Raw DATA payload chunk when a bootloader enters DATA phase outside DeltaDownload.
    RawDataChunk(Vec<u8>),
    /// Delta-synced `download:<hex_size>` request followed immediately by `pushing_count` `Chunk` messages.
    DeltaDownloadBegin {
        cmd: Vec<u8>,
        total_size: u64,
        whole_hash: ChunkHash,
        manifest: Vec<ChunkRef>,
        pushing_count: u32,
    },
    /// One missing chunk belonging to an active `DeltaDownloadBegin` (or requested via `NeedChunks`).
    Chunk(ChunkPacket),
}

/// Responses sent from host to client on `STREAM_FASTBOOT_V2`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FastbootResp {
    /// Result of `GetVarAll`.
    GetVarAll {
        vars: Vec<(String, String)>,
        raw_info: Vec<Vec<u8>>,
        ok: bool,
    },
    /// Host needs these chunk hashes before assembling the active delta download
    /// (only sent if a chunk was evicted or failed verification on host).
    NeedChunks(Vec<ChunkHash>),
    /// A fastboot protocol response packet (`INFO...`, `TEXT...`, `DATA...`, `OKAY...`, `FAIL...`).
    UsbPacket(Vec<u8>),
    /// Signals that the active command or delta download has completed.
    CommandDone,
    /// Fatal host-side error on this command (also causes client to invalidate caches).
    Error(String),
}

/// Serializes `msg` with `postcard` and writes `[len: u32 BE][payload]` in a single `write_all`.
pub async fn write_msg<W, T>(writer: &mut W, msg: &T) -> Result<usize>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let payload = postcard::to_stdvec(msg).context("failed to serialize protocol message")?;
    if payload.len() > MAX_MSG_LEN {
        bail!(
            "protocol message too large to send: {} bytes",
            payload.len()
        );
    }

    let mut framed = Vec::with_capacity(4 + payload.len());
    framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    framed.extend_from_slice(&payload);
    writer
        .write_all(&framed)
        .await
        .context("failed to write protocol message")?;
    Ok(framed.len())
}

/// Reads `[len: u32 BE][payload]` and deserializes `T`. Returns `Ok(None)` on clean EOF at byte 0.
pub async fn read_msg<R, T>(reader: &mut R) -> Result<Option<T>>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let mut len_buf = [0u8; 4];
    let mut filled = 0usize;
    while filled < 4 {
        let n = reader
            .read(&mut len_buf[filled..])
            .await
            .context("failed to read protocol message length")?;
        if n == 0 {
            if filled == 0 {
                return Ok(None);
            }
            bail!("unexpected EOF reading protocol message length");
        }
        filled += n;
    }

    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_MSG_LEN {
        bail!("protocol message too large: {len} bytes");
    }

    let mut payload = vec![0u8; len];
    reader
        .read_exact(&mut payload)
        .await
        .context("failed to read protocol message payload")?;
    let msg = postcard::from_bytes(&payload).context("failed to deserialize protocol message")?;
    Ok(Some(msg))
}
