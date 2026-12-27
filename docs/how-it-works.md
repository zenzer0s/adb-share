# How `adb-share` Works (v0.4.0)

`adb-share` lets any remote machine debug and flash an Android phone plugged into your PC via USB — with just a 6-character code, no VPN, and near-USB flashing speed on repeat and incremental builds.

## Architecture

```mermaid
flowchart LR
    subgraph HostPC["Host PC (Phone Connected via USB)"]
        PHONE["Android Phone (USB)"]
        ADBD["Local ADB Server (:5037)"]
        USB["Warm USB Pool + 4-URB Pipelined nusb"]
        CAS["ChunkStore (192 MiB Hot RAM + 2 GiB Disk LRU)"]
        HOST["adb-share host\nCode: K7m2X9"]
        PHONE <--> ADBD <-->|"0x01 ADB (pipelined zstd)"| HOST
        PHONE <--> USB <-->|"0x03 Fastboot v2"| HOST
        CAS <-->|"FastCDC + BLAKE3"| USB
        CAS <-->|"0x04 Cache Sync"| HOST
    end

    subgraph Network["High-BDP Encrypted P2P QUIC (iroh)"]
        P2P["Direct P2P UDP / Auto Relay\n32 MiB Stream / 64 MiB Conn Windows"]
    end

    subgraph Remote["Remote Machine / Cloud VPS"]
        CLIENT["adb-share connect K7m2X9\nLocal FB01 + getvar Cache + Delta Encoder"]
        ADB_CLI["adb / scrcpy / gradle"]
        FB_CLI["adb-share flash / adb-share fb\nor fastboot -s tcp:..."]
        CLIENT <-->|"127.0.0.1:5037"| ADB_CLI
        CLIENT <-->|"127.0.0.1:5554 + prefetch"| FB_CLI
    end

    HOST <-->|"TLS/QUIC + 256-bit Auth (ALPN: adb-share/4)"| P2P <--> CLIENT
```

---

## Key Components

### 1. Serverless 6-Character Discovery & Auth
When `adb-share host` starts, it generates a random 6-character alphanumeric code (`A-Za-z0-9`, ~56.8 billion combinations). Both sides derive the host's `iroh` Endpoint ID and a 256-bit auth token from `BLAKE3(code + UTC day)` (with automatic ±2h midnight rollover handling). The host verifies the token in constant time before exposing ADB, USB, or the chunk cache.

### 2. High-BDP QUIC Transport Tuning
Default QUIC per-stream receive windows (~1.25 MiB) artificially cap throughput on high-latency WAN links (e.g., `1.25 MiB / 0.29s ≈ 4.3 MiB/s`). Both host and client configure `QuicTransportConfig` with:
* `stream_receive_window`: **32 MiB**
* `receive_window`: **64 MiB**
* `send_window`: **64 MiB**

Combined with `iroh`'s automatic Relay → Direct P2P UDP upgrade, a single stream can saturate high-bandwidth links even at 200–400 ms RTT.

### 3. Pipelined Reusable-Context Zstd (`src/compress.rs`)
For ADB streams (`0x01`), reading from TCP, compressing/decompressing with zstd level 1 (512 KiB chunks), and writing to QUIC run concurrently across bounded channels with a single reused `zstd::bulk::Compressor` / `Decompressor` per stream and single-write framing (`[flag][len][payload]`), skipping compression automatically on incompressible data.

### 4. Fastboot v2 Protocol (`0x03`) — Zero-RTT Control & Delta-Synced Downloads
Instead of forwarding raw Fastboot-over-TCP bytes over WAN, `adb-share connect` runs a fastboot-protocol-aware proxy (`src/fastboot_client.rs`):

1. **Local `FB01` Handshake (0 ms):** Completed directly over loopback without a WAN round-trip.
2. **Local `getvar` Cache (0 ms):** On the first variable lookup, the host queries `getvar:all` locally over USB (~5 ms) and sends the full snapshot to the client. Immutable queries (`max-download-size`, `product`, `has-slot:*`, `is-logical:*`, `partition-size:*`, `partition-type:*`, `current-slot`, etc.) are answered locally in `<1 ms` (per-partition misses are fetched once and cached too). Any state-mutating command (`reboot*`, `continue`, `set_active:*`, logical partition edits, `oem`, `flashing`) or host error automatically invalidates the cache.
3. **FastCDC + BLAKE3 Delta-Synced Downloads (`src/cas.rs`):**
   * When `fastboot` sends `download:<hex_size>`, the client replies `DATA<hex_size>` locally and reads the payload over loopback at GB/s.
   * The payload is split using normalized **FastCDC** (64 KiB min, 256 KiB avg, 1 MiB max) and hashed with **BLAKE3**.
   * Because the host advertised its cached chunk hashes on connect (`STREAM_CACHE_SYNC`, `0x04`), the client sends `DeltaDownloadBegin` (manifest + whole-payload BLAKE3 hash) immediately followed by **only the missing unique chunks** — **0 extra RTT**!
   * Intra-image duplicate blocks (such as zero-filled regions in `dtbo.img`) are automatically deduplicated even on a cold cache.
   * If a cached chunk was evicted or fails verification on the host, the host sends `NeedChunks` to fetch only those missing chunks.
   * **End-to-end cryptographic safety:** Before touching USB, the host assembles the payload directly into a single `ram_buf` (no double copy) and verifies `BLAKE3(ram_buf) == whole_hash`.

### 5. Warm USB Handle & 4-URB Async USB Pipelining (`src/fastboot.rs`)
* **4-URB pipelining:** `nusb` keeps up to 4 × 1 MiB bulk-OUT transfers queued concurrently with the OS USB controller, eliminating inter-URB turnaround stalls.
* **Warm USB pool:** Keeps the USB fastboot interface claimed across rapid back-to-back commands, automatically releasing it after 8 seconds of inactivity or immediately on `reboot*`/`continue`/USB errors.
* **30-second reboot wait:** Waits up to 30 seconds for USB re-enumeration when switching between `bootloader` and userspace `fastbootd`.

### 6. Background Prefetch Pipelining (`adb-share flash`)
Standard `fastboot` strictly serializes chunks and partitions (waiting for USB write + phone flash before uploading the next image). `adb-share flash` (`src/flash.rs`) removes that bottleneck without reimplementing sparse-image splitting:
1. Reads the active session file (`~/.cache/adb-share/session`) written by `adb-share connect`.
2. Immediately starts streaming missing FastCDC chunks of all queued `.img` files to the host over `STREAM_CACHE_SYNC` (`0x04`) — **overlapping with `--from-adb` phone reboots** and **overlapping with active USB/flash operations**.
3. As soon as a file's first 64 MiB window (or full image) is confirmed stored via a `Fence`/`FenceAck` checkpoint, launches real local `fastboot -s tcp:<addr> flash <partition> <file>` while continuing to prefetch remaining chunks and upcoming partitions in the background.
4. Because FastCDC uses content-defined boundaries, chunks inside sparse-wrapped `fastboot` payloads match ~99% of the prefetched raw image chunks automatically.
