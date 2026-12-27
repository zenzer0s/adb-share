use anyhow::{Context, Result, bail};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

const FLAG_RAW: u8 = 0;
const FLAG_ZSTD: u8 = 1;
const MIN_COMPRESS_BYTES: usize = 1024;
const CHUNK_SIZE: usize = 512 * 1024; // 512 KiB
const MAX_FRAME_LEN: usize = 4 * 1024 * 1024; // 4 MiB safety cap
const ZSTD_LEVEL: i32 = 1;
const PIPELINE_DEPTH: usize = 8;

#[derive(Debug, Default, Clone, Copy)]
pub struct TransferStats {
    pub raw_bytes: u64,
    pub wire_bytes: u64,
}

fn pack_frame(raw: &[u8], compressor: &mut zstd::bulk::Compressor<'_>) -> Vec<u8> {
    if raw.len() >= MIN_COMPRESS_BYTES {
        if let Ok(comp) = compressor.compress(raw) {
            if comp.len() + 32 < raw.len() {
                let mut framed = Vec::with_capacity(5 + comp.len());
                framed.push(FLAG_ZSTD);
                framed.extend_from_slice(&(comp.len() as u32).to_be_bytes());
                framed.extend_from_slice(&comp);
                return framed;
            }
        }
    }

    let mut framed = Vec::with_capacity(5 + raw.len());
    framed.push(FLAG_RAW);
    framed.extend_from_slice(&(raw.len() as u32).to_be_bytes());
    framed.extend_from_slice(raw);
    framed
}

/// Reads one raw wire frame `(flag, payload)` without decompressing yet.
/// Returns `Ok(None)` on clean EOF at byte 0.
async fn read_raw_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<(u8, Vec<u8>)>> {
    let mut header = [0u8; 5];
    let mut filled = 0usize;
    while filled < 5 {
        let n = reader.read(&mut header[filled..]).await?;
        if n == 0 {
            if filled == 0 {
                return Ok(None);
            }
            bail!("unexpected EOF reading compressed frame header");
        }
        filled += n;
    }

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

    Ok(Some((flag, payload)))
}

/// Copies raw bytes from `reader` and writes adaptively compressed frames to `writer`.
pub async fn copy_to_compressed<R, W>(reader: &mut R, writer: &mut W) -> Result<TransferStats>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    copy_to_compressed_with_progress(reader, writer, |_| {}).await
}

/// Pipelined compression copy: async reader -> dedicated blocking zstd worker (reused context)
/// -> async writer. Overlaps network I/O with compression without blocking Tokio worker threads.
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
    let (raw_tx, mut raw_rx) = mpsc::channel::<Vec<u8>>(PIPELINE_DEPTH);
    let (wire_tx, mut wire_rx) = mpsc::channel::<(usize, Vec<u8>)>(PIPELINE_DEPTH);

    let comp_task = tokio::task::spawn_blocking(move || -> Result<()> {
        let mut compressor =
            zstd::bulk::Compressor::new(ZSTD_LEVEL).context("failed to initialize zstd compressor")?;
        while let Some(chunk) = raw_rx.blocking_recv() {
            let raw_len = chunk.len();
            let framed = pack_frame(&chunk, &mut compressor);
            if wire_tx.blocking_send((raw_len, framed)).is_err() {
                break;
            }
        }
        Ok(())
    });

    let read_fut = async {
        let mut buf = vec![0u8; CHUNK_SIZE];
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            if raw_tx.send(buf[..n].to_vec()).await.is_err() {
                break;
            }
        }
        drop(raw_tx);
        Ok::<(), anyhow::Error>(())
    };

    let write_fut = async {
        let mut stats = TransferStats::default();
        while let Some((raw_len, framed)) = wire_rx.recv().await {
            writer.write_all(&framed).await?;
            stats.raw_bytes += raw_len as u64;
            stats.wire_bytes += framed.len() as u64;
            on_progress(stats);
        }
        Ok::<TransferStats, anyhow::Error>(stats)
    };

    let (_, stats) = tokio::try_join!(read_fut, write_fut)?;
    comp_task
        .await
        .context("zstd compression worker panicked")??;
    Ok(stats)
}

/// Pipelined decompression copy: async reader -> dedicated blocking zstd worker (reused context)
/// -> async writer.
pub async fn copy_from_compressed<R, W>(reader: &mut R, writer: &mut W) -> Result<u64>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let (wire_tx, mut wire_rx) = mpsc::channel::<(u8, Vec<u8>)>(PIPELINE_DEPTH);
    let (raw_tx, mut raw_rx) = mpsc::channel::<Result<Vec<u8>>>(PIPELINE_DEPTH);

    let decomp_task = tokio::task::spawn_blocking(move || {
        let mut decompressor = match zstd::bulk::Decompressor::new() {
            Ok(d) => d,
            Err(e) => {
                let _ = raw_tx.blocking_send(Err(anyhow::Error::from(e)
                    .context("failed to initialize zstd decompressor")));
                return;
            }
        };

        while let Some((flag, payload)) = wire_rx.blocking_recv() {
            let out = match flag {
                FLAG_RAW => Ok(payload),
                FLAG_ZSTD => decompressor
                    .decompress(&payload, CHUNK_SIZE * 2)
                    .context("zstd decompression failed"),
                other => Err(anyhow::anyhow!("unknown compression flag: {other}")),
            };
            if raw_tx.blocking_send(out).is_err() {
                break;
            }
        }
    });

    let read_fut = async {
        while let Some((flag, payload)) = read_raw_frame(reader).await? {
            if wire_tx.send((flag, payload)).await.is_err() {
                break;
            }
        }
        drop(wire_tx);
        Ok::<(), anyhow::Error>(())
    };

    let write_fut = async {
        let mut total = 0u64;
        while let Some(res) = raw_rx.recv().await {
            let chunk = res?;
            writer.write_all(&chunk).await?;
            total += chunk.len() as u64;
        }
        Ok::<u64, anyhow::Error>(total)
    };

    let (_, total) = tokio::try_join!(read_fut, write_fut)?;
    decomp_task
        .await
        .context("zstd decompression worker panicked")?;
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn compresses_image_like_data_and_roundtrips() {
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
