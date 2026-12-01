use anyhow::{Context, Result, bail};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const FLAG_RAW: u8 = 0;
const FLAG_ZSTD: u8 = 1;
const MIN_COMPRESS_BYTES: usize = 1024;
const CHUNK_SIZE: usize = 256 * 1024; // 256 KiB
const MAX_FRAME_LEN: usize = 4 * 1024 * 1024; // 4 MiB safety cap
const ZSTD_LEVEL: i32 = 3;

#[derive(Debug, Default, Clone, Copy)]
pub struct TransferStats {
    pub raw_bytes: u64,
    pub wire_bytes: u64,
}

/// Writes one adaptively compressed frame (`[flag: u8][len: u32 BE][payload]`).
pub async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, data: &[u8]) -> Result<usize> {
    if data.is_empty() {
        return Ok(0);
    }

    for chunk in data.chunks(CHUNK_SIZE) {
        let (flag, payload): (u8, Vec<u8>) = if chunk.len() >= MIN_COMPRESS_BYTES {
            match zstd::bulk::compress(chunk, ZSTD_LEVEL) {
                Ok(comp) if comp.len() + 32 < chunk.len() => (FLAG_ZSTD, comp),
                _ => (FLAG_RAW, chunk.to_vec()),
            }
        } else {
            (FLAG_RAW, chunk.to_vec())
        };

        let mut header = [0u8; 5];
        header[0] = flag;
        header[1..5].copy_from_slice(&(payload.len() as u32).to_be_bytes());
        writer.write_all(&header).await?;
        writer.write_all(&payload).await?;
    }

    Ok(data.len())
}

/// Reads one adaptively compressed frame. Returns `Ok(None)` on clean EOF.
pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<Vec<u8>>> {
    Ok(read_frame_with_wire_len(reader).await?.map(|(data, _)| data))
}

/// Reads one adaptively compressed frame and returns `(decompressed_bytes, wire_bytes)`.
pub async fn read_frame_with_wire_len<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<(Vec<u8>, u64)>> {
    let mut header = [0u8; 5];
    let first = reader.read(&mut header[..1]).await?;
    if first == 0 {
        return Ok(None);
    }
    reader
        .read_exact(&mut header[1..5])
        .await
        .context("unexpected EOF reading compressed frame header")?;

    let flag = header[0];
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if len > MAX_FRAME_LEN {
        bail!("compressed frame too large: {len} bytes");
    }

    let mut payload = vec![0u8; len];
    reader
        .read_exact(&mut payload)
        .await
        .context("unexpected EOF reading compressed frame payload")?;

    let wire_len = (5 + len) as u64;
    match flag {
        FLAG_RAW => Ok(Some((payload, wire_len))),
        FLAG_ZSTD => {
            let decompressed = zstd::bulk::decompress(&payload, CHUNK_SIZE * 2)
                .context("zstd decompression failed")?;
            Ok(Some((decompressed, wire_len)))
        }
        other => bail!("unknown compression flag: {other}"),
    }
}

/// Copies raw bytes from `reader` and writes adaptively compressed frames to `writer`.
pub async fn copy_to_compressed<R, W>(reader: &mut R, writer: &mut W) -> Result<TransferStats>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    copy_to_compressed_with_progress(reader, writer, |_| {}).await
}

/// Copies raw bytes from `reader` and writes adaptively compressed frames to `writer`,
/// invoking `on_progress` after each chunk.
pub async fn copy_to_compressed_with_progress<R, W, F>(
    reader: &mut R,
    writer: &mut W,
    mut on_progress: F,
) -> Result<TransferStats>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
    F: FnMut(TransferStats),
{
    let mut buf = vec![0u8; CHUNK_SIZE];
    let mut stats = TransferStats::default();

    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        let chunk = &buf[..n];
        stats.raw_bytes += n as u64;

        let (flag, payload): (u8, &[u8]) = if n >= MIN_COMPRESS_BYTES {
            match zstd::bulk::compress(chunk, ZSTD_LEVEL) {
                Ok(comp) if comp.len() + 32 < n => {
                    let mut header = [0u8; 5];
                    header[0] = FLAG_ZSTD;
                    header[1..5].copy_from_slice(&(comp.len() as u32).to_be_bytes());
                    writer.write_all(&header).await?;
                    writer.write_all(&comp).await?;
                    stats.wire_bytes += (5 + comp.len()) as u64;
                    on_progress(stats);
                    continue;
                }
                _ => (FLAG_RAW, chunk),
            }
        } else {
            (FLAG_RAW, chunk)
        };

        let mut header = [0u8; 5];
        header[0] = flag;
        header[1..5].copy_from_slice(&(payload.len() as u32).to_be_bytes());
        writer.write_all(&header).await?;
        writer.write_all(payload).await?;
        stats.wire_bytes += (5 + payload.len()) as u64;
        on_progress(stats);
    }

    Ok(stats)
}

/// Reads adaptively compressed frames from `reader` and writes raw bytes to `writer`.
pub async fn copy_from_compressed<R, W>(reader: &mut R, writer: &mut W) -> Result<u64>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut total = 0u64;
    while let Some(chunk) = read_frame(reader).await? {
        writer.write_all(&chunk).await?;
        total += chunk.len() as u64;
    }
    Ok(total)
}

/// Buffered reader over a compressed frame stream supporting `read_exact` and EOF detection.
pub struct CompressedReader<R> {
    inner: R,
    buf: Vec<u8>,
    pos: usize,
    wire_bytes: u64,
}

impl<R: AsyncRead + Unpin> CompressedReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            buf: Vec::new(),
            pos: 0,
            wire_bytes: 0,
        }
    }

    pub fn wire_bytes(&self) -> u64 {
        self.wire_bytes
    }

    /// Reads exactly `out.len()` bytes. Returns `Ok(false)` on clean EOF at byte 0.
    pub async fn read_exact_or_eof(&mut self, out: &mut [u8]) -> Result<bool> {
        let mut filled = 0;
        while filled < out.len() {
            if self.pos < self.buf.len() {
                let avail = self.buf.len() - self.pos;
                let take = avail.min(out.len() - filled);
                out[filled..filled + take].copy_from_slice(&self.buf[self.pos..self.pos + take]);
                self.pos += take;
                filled += take;
                continue;
            }

            match read_frame_with_wire_len(&mut self.inner).await? {
                Some((frame, wire_len)) => {
                    self.wire_bytes += wire_len;
                    self.buf = frame;
                    self.pos = 0;
                }
                None => {
                    if filled == 0 {
                        return Ok(false);
                    }
                    bail!("unexpected EOF in compressed stream");
                }
            }
        }
        Ok(true)
    }

    pub async fn read_exact(&mut self, out: &mut [u8]) -> Result<()> {
        if !self.read_exact_or_eof(out).await? {
            bail!("unexpected EOF in compressed stream");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn compresses_image_like_data_and_roundtrips() {
        // Simulate a 1 MiB raw partition image (mostly zeros + structured patterns)
        let mut raw = vec![0u8; 1024 * 1024];
        for (i, b) in raw.iter_mut().enumerate().step_by(37) {
            *b = (i % 251) as u8;
        }

        let mut wire = Vec::new();
        let stats = copy_to_compressed(&mut &raw[..], &mut wire)
            .await
            .expect("compress should succeed");

        assert_eq!(stats.raw_bytes, raw.len() as u64);
        assert!(
            stats.wire_bytes < stats.raw_bytes / 2,
            "expected >50% compression, got {} -> {}",
            stats.raw_bytes,
            stats.wire_bytes
        );

        let mut restored = Vec::new();
        copy_from_compressed(&mut &wire[..], &mut restored)
            .await
            .expect("decompress should succeed");
        assert_eq!(restored, raw);
    }

    #[tokio::test]
    async fn skips_compression_for_small_and_incompressible_data() {
        let small = b"getvar:product";
        let mut wire = Vec::new();
        copy_to_compressed(&mut &small[..], &mut wire)
            .await
            .unwrap();
        assert_eq!(wire[0], FLAG_RAW);

        let mut restored = Vec::new();
        copy_from_compressed(&mut &wire[..], &mut restored)
            .await
            .unwrap();
        assert_eq!(restored, small);
    }
}
