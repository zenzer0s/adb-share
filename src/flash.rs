use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, watch};
use tracing::warn;

use crate::session::ActiveSession;

#[derive(Debug, Clone)]
struct FlashTarget {
    partition: String,
    path: PathBuf,
}

#[derive(Default)]
struct PrefetchStatus {
    ready: HashMap<usize, (u64, u64)>, // idx -> (hit_pct, wire_bytes)
    finished: bool,
    failed: Option<String>,
}

/// Runs any `fastboot` subcommand against the active `adb-share connect` tunnel
/// without requiring `-s tcp:...` or breaking `adb` with `ANDROID_SERIAL`.
pub async fn run_fb(fastboot_bin: String, args: Vec<String>) -> Result<()> {
    let session = ActiveSession::load()?;
    let serial = format!("tcp:{}", session.fastboot_addr);

    let status = tokio::process::Command::new(&fastboot_bin)
        .arg("-s")
        .arg(&serial)
        .args(&args)
        .status()
        .await
        .with_context(|| format!("failed to launch `{fastboot_bin}` (is fastboot in PATH?)"))?;

    if !status.success() {
        bail!("fastboot exited with {status}");
    }
    Ok(())
}

/// Pipelined remote flasher:
/// 1. Starts background FastCDC + BLAKE3 cache prefetching to the host immediately
///    (overlapping with `--from-adb` reboot and across partitions).
/// 2. Invokes local `fastboot -s tcp:<active>` for each partition as soon as its first
///    64 MiB (or full image) is cached on the host.
#[allow(clippy::too_many_arguments)]
pub async fn run_flash(
    targets_raw: Vec<String>,
    from_adb: bool,
    fastbootd: bool,
    reboot: bool,
    no_prefetch: bool,
    fastboot_bin: String,
    adb_bin: String,
) -> Result<()> {
    if targets_raw.is_empty() {
        bail!(
            "no images specified. Example: adb-share flash vendor_a:vendor.img boot_a:boot.img --reboot"
        );
    }

    let targets = parse_targets(&targets_raw)?;
    let session = ActiveSession::load()?;
    let total_start = Instant::now();

    println!(
        "Flashing {} image(s) via {} (pipelined delta-sync)...",
        targets.len(),
        session.fastboot_addr
    );

    // 1. Kick off background prefetching immediately (overlaps with phone reboot + prior flashes!)
    let prefetch_state = Arc::new(Mutex::new(PrefetchStatus::default()));
    let (prefetch_tx, mut prefetch_rx) = watch::channel(0u64);
    let prefetch_task = if !no_prefetch {
        Some(spawn_prefetch(
            session.prefetch_addr,
            targets.clone(),
            prefetch_state.clone(),
            prefetch_tx,
        ))
    } else {
        None
    };

    // 2. Optionally reboot phone from ADB into bootloader/fastbootd while prefetch runs
    if from_adb {
        let mode = if fastbootd { "fastboot" } else { "bootloader" };
        println!("[ADB] Rebooting phone into {mode} (prefetching images in background)...");
        let status = tokio::process::Command::new(&adb_bin)
            .arg("-P")
            .arg(session.adb_addr.port().to_string())
            .arg("reboot")
            .arg(mode)
            .status()
            .await
            .with_context(|| format!("failed to launch `{adb_bin}`"))?;
        if !status.success() {
            warn!("`adb reboot {mode}` exited with {status}; continuing to fastboot...");
        }
    }

    // 3. Flash each partition as soon as its prefetch checkpoint is ready
    let serial = format!("tcp:{}", session.fastboot_addr);
    for (idx, target) in targets.iter().enumerate() {
        if prefetch_task.is_some() {
            if let Some((hit_pct, wire_bytes)) =
                wait_for_prefetch_ready(idx, &prefetch_state, &mut prefetch_rx).await
            {
                let wire_mib = wire_bytes as f64 / (1024.0 * 1024.0);
                println!(
                    "[PREFETCH] '{}' ready on host (cache {hit_pct}%, wire {wire_mib:.1} MiB)",
                    target.partition
                );
            }
        }

        let part_start = Instant::now();
        println!(
            "[FLASH {}/{}] {} <- {}",
            idx + 1,
            targets.len(),
            target.partition,
            target.path.display()
        );

        let status = tokio::process::Command::new(&fastboot_bin)
            .arg("-s")
            .arg(&serial)
            .arg("flash")
            .arg(&target.partition)
            .arg(&target.path)
            .status()
            .await
            .with_context(|| format!("failed to launch `{fastboot_bin}`"))?;

        if !status.success() {
            bail!(
                "fastboot flash '{}' failed with {status}",
                target.partition
            );
        }
        println!(
            "[FLASH {}/{}] '{}' finished in {:.2}s",
            idx + 1,
            targets.len(),
            target.partition,
            part_start.elapsed().as_secs_f64()
        );
    }

    if let Some(task) = prefetch_task {
        task.abort();
    }

    // 4. Optional reboot after all images succeed
    if reboot {
        println!("[FASTBOOT] Rebooting phone...");
        let status = tokio::process::Command::new(&fastboot_bin)
            .arg("-s")
            .arg(&serial)
            .arg("reboot")
            .status()
            .await
            .with_context(|| format!("failed to launch `{fastboot_bin}`"))?;
        if !status.success() {
            bail!("fastboot reboot failed with {status}");
        }
    }

    println!(
        "All {} image(s) flashed successfully in {:.2}s!",
        targets.len(),
        total_start.elapsed().as_secs_f64()
    );
    Ok(())
}

fn parse_targets(raw: &[String]) -> Result<Vec<FlashTarget>> {
    let mut out = Vec::with_capacity(raw.len());
    for item in raw {
        let (partition, path_str) = split_partition_and_path(item)?;
        let path = PathBuf::from(path_str);
        if !path.is_file() {
            bail!("image file not found: {}", path.display());
        }
        let abs = if path.is_relative() {
            std::env::current_dir()
                .map(|cwd| cwd.join(&path))
                .unwrap_or(path)
        } else {
            path
        };
        out.push(FlashTarget {
            partition,
            path: abs,
        });
    }
    Ok(out)
}

fn split_partition_and_path(spec: &str) -> Result<(String, &str)> {
    // Support `partition:path/to/file.img` while preserving Windows drive letters like `C:\...`
    if let Some((left, right)) = spec.split_once(':') {
        if left.len() > 1 && !right.is_empty() && !left.contains('/') && !left.contains('\\') {
            return Ok((left.to_string(), right));
        }
    }

    // Otherwise infer partition name from filename stem (`boot.img` -> `boot`)
    let stem = Path::new(spec)
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .with_context(|| {
            format!("cannot infer partition name from '{spec}'; use `partition:file.img`")
        })?;
    Ok((stem.to_string(), spec))
}

fn spawn_prefetch(
    prefetch_addr: std::net::SocketAddr,
    targets: Vec<FlashTarget>,
    state: Arc<Mutex<PrefetchStatus>>,
    tx: watch::Sender<u64>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let res: Result<()> = async {
            let tcp = TcpStream::connect(prefetch_addr)
                .await
                .context("failed to connect to local adb-share prefetch service")?;
            let _ = tcp.set_nodelay(true);
            let (read_half, mut write_half) = tcp.into_split();

            let mut req = String::new();
            for (idx, t) in targets.iter().enumerate() {
                req.push_str(&format!("{idx}\t{}\n", t.path.display()));
            }
            req.push_str("END\n");
            write_half.write_all(req.as_bytes()).await?;
            let _ = write_half.shutdown().await;

            let mut lines = BufReader::new(read_half).lines();
            while let Some(line) = lines.next_line().await? {
                if line == "DONE" {
                    break;
                }
                if let Some(rest) = line.strip_prefix("READY ") {
                    let mut parts = rest.split_whitespace();
                    if let (Some(i), Some(h), Some(w)) =
                        (parts.next(), parts.next(), parts.next())
                    {
                        if let (Ok(idx), Ok(hit_pct), Ok(wire_bytes)) =
                            (i.parse::<usize>(), h.parse::<u64>(), w.parse::<u64>())
                        {
                            state.lock().await.ready.insert(idx, (hit_pct, wire_bytes));
                            tx.send_modify(|v| *v += 1);
                        }
                    }
                } else if let Some(rest) = line.strip_prefix("ERR ") {
                    state.lock().await.failed = Some(rest.to_string());
                    tx.send_modify(|v| *v += 1);
                    break;
                }
            }
            Ok(())
        }
        .await;

        let mut guard = state.lock().await;
        if let Err(e) = res {
            guard.failed = Some(format!("{e:#}"));
        }
        guard.finished = true;
        drop(guard);
        tx.send_modify(|v| *v += 1);
    })
}

async fn wait_for_prefetch_ready(
    idx: usize,
    state: &Arc<Mutex<PrefetchStatus>>,
    rx: &mut watch::Receiver<u64>,
) -> Option<(u64, u64)> {
    loop {
        let _ = rx.borrow_and_update();
        {
            let guard = state.lock().await;
            if let Some(&stats) = guard.ready.get(&idx) {
                return Some(stats);
            }
            if let Some(ref err) = guard.failed {
                warn!("prefetch unavailable ({err}); falling back to direct delta-sync");
                return None;
            }
            if guard.finished {
                return None;
            }
        }
        if rx.changed().await.is_err() {
            let guard = state.lock().await;
            return guard.ready.get(&idx).copied();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_explicit_and_inferred_partitions() {
        assert_eq!(
            split_partition_and_path("vendor_a:/tmp/vendor.img").unwrap(),
            ("vendor_a".to_string(), "/tmp/vendor.img")
        );
        assert_eq!(
            split_partition_and_path("/tmp/out/boot.img").unwrap(),
            ("boot".to_string(), "/tmp/out/boot.img")
        );
        assert_eq!(
            split_partition_and_path("C:\\images\\dtbo.img").unwrap(),
            ("dtbo".to_string(), "C:\\images\\dtbo.img")
        );
    }
}
