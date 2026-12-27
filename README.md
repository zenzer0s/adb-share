# adb-share

Access and flash an Android phone plugged into your PC via USB from anywhere — with just a 6-character code.

* **PC (USB connected) → Cloud VPS:** Build custom ROMs or kernels on a cloud VPS and flash directly to the phone on your desk with FastCDC delta-sync and WAN↔USB pipelining.
* **PC (USB connected) → Another Remote PC:** Let a teammate, friend, or remote agent debug, test, or flash your USB-connected phone from any network.

No VPN. No port forwarding. No manual `scp` of ROM images back and forth.

## What's Fast in v0.4.0

* **High-BDP QUIC transport:** 32 MiB per-stream / 64 MiB connection windows prevent high-RTT WAN links (100–400 ms) from stalling at ~4 MiB/s.
* **FastCDC + BLAKE3 delta-sync cache:** Only changed chunks cross the internet. Re-flashing unchanged images transfers ~0 bytes over WAN; incremental ROM/kernel rebuilds transfer only the changed delta blocks, with end-to-end BLAKE3 verification before touching USB.
* **0 ms local `FB01` & `getvar` cache:** Caches immutable device variables once via host `getvar:all`, saving 1.5–2+ seconds of WAN round-trips on every `fastboot` command.
* **4-URB async USB pipelining + warm USB handle:** Keeps 4 × 1 MiB USB transfers in flight concurrently and reuses the open USB interface across back-to-back commands.
* **Pipelined `adb-share flash`:** Prefetches upcoming images into the host's chunk cache in the background while your phone reboots (`--from-adb`) or flashes earlier partitions over USB.

> **Upgrade note:** v0.4.0 uses protocol `adb-share/4`. Update **both** the host PC and remote machine to v0.4.0+.

## Install

**Linux & macOS:**

```bash
curl -fsSL https://raw.githubusercontent.com/zenzer0s/adb-share/main/install.sh | bash
```

**Windows (PowerShell):**

```powershell
irm https://raw.githubusercontent.com/zenzer0s/adb-share/main/install.ps1 | iex
```

## Quick Start

### 1. On the PC with your phone plugged in

```bash
adb-share host
```

You'll get a 6-character code (and see your local delta cache status):

```text
adb-share host ready (ADB: 127.0.0.1:5037, Fastboot: USB)
Delta cache: 0.0 MiB (0 chunks, limit 2048 MiB)

Code: K7m2X9
Run on remote machine:
  adb-share connect K7m2X9
```

### 2. On your cloud VPS or remote machine

```bash
adb-share connect K7m2X9
```

Keep this terminal running (or run it inside `tmux`/`screen`). It binds local ADB (`127.0.0.1:5037`) and Fastboot (`127.0.0.1:5554`), syncs the host's chunk cache index, and saves session info automatically so `adb-share flash` and `adb-share fb` work from any other terminal.

### 3. Flash and debug seamlessly

```bash
# Seamless pipelined remote flashing (prefetches chunks in the background while flashing!)
adb-share flash vendor_a:vendor.img odm_a:odm.img boot_a:boot.img dtbo:dtbo.img vbmeta:vbmeta.img --reboot

# Start straight from booted Android (reboots via ADB while prefetching images over WAN!)
adb-share flash --from-adb vendor.img odm.img boot.img dtbo.img vbmeta.img --reboot

# Reboot into userspace fastbootd (for dynamic/logical partitions) and flash:
adb-share flash --from-adb --fastbootd vendor_a:vendor.img odm_a:odm.img --reboot

# Run any fastboot command without typing `-s tcp:127.0.0.1:5554` (won't break `adb`!)
adb-share fb getvar product
adb-share fb getvar all
adb-share fb reboot bootloader

# Standard ADB & Fastboot commands also work transparently:
adb devices
adb shell
adb sideload rom.zip
fastboot -s tcp:127.0.0.1:5554 flash boot boot.img
fastboot -s tcp:127.0.0.1:5554 flashall -w
```

> **Tip:** Avoid `export ANDROID_SERIAL=tcp:127.0.0.1:5554` because `adb` also reads `ANDROID_SERIAL`. Use `adb-share flash` and `adb-share fb` instead — they automatically target the active Fastboot tunnel without interfering with `adb`.

Press `Ctrl+C` on your host PC whenever you want to stop sharing.

## CLI Reference

| Command | Description |
| :--- | :--- |
| `adb-share host [--cache-mb 2048] [--max-clients 0] [--ticket]` | Share local ADB & USB Fastboot. `--cache-mb 0` switches delta cache to 256 MiB RAM-only. |
| `adb-share connect <CODE> [--listen 127.0.0.1:5037] [--fastboot-listen 127.0.0.1:5554] [--no-reconnect]` | Connect to host, expose local ADB/Fastboot listeners, and register active session. |
| `adb-share flash [OPTIONS] <TARGETS...>` | Pipelined remote flasher. Targets accept `partition:file.img` or `file.img` (infers partition from filename). Options: `--from-adb`, `--fastbootd`, `--reboot`, `--no-prefetch`, `--fastboot-bin`, `--adb-bin`. |
| `adb-share fb <ARGS...>` | Forwards any `fastboot` subcommand to the active tunnel (`fastboot -s tcp:<addr> <ARGS...>`). |

## Build from Source

Requires Rust 1.85+ (`edition = "2024"`):

```bash
cargo test
cargo build --release
./install.sh
```

## Documentation

* [Remote Flashing Guide](docs/remote-flashing.md) — workflows, delta-sync cache tuning, `--from-adb` / `fastbootd`, and troubleshooting.
* [How It Works](docs/how-it-works.md) — architecture diagram, wire protocol, FastCDC delta-sync, and USB pipelining details.
