# Remote Flashing Guide

This guide covers how to get the fastest, most seamless remote flashing experience with `adb-share` v0.4.0+.

---

## 1. Basic Setup

Start the host on the PC physically connected to the phone:

```bash
adb-share host
```

Connect from your build server / cloud VPS:

```bash
adb-share connect <6-CHAR-CODE>
```

> **Tip:** Run `adb-share connect <CODE>` in a dedicated `tmux` pane or terminal tab. It automatically writes your active session ports to `~/.cache/adb-share/session` (or `%LOCALAPPDATA%\adb-share\session` on Windows) and cleans it up on exit.

---

## 2. Seamless Flashing with `adb-share flash`

From your build output directory (e.g. `$OUT` in AOSP):

### Flash explicit `partition:file` pairs
```bash
adb-share flash \
  vendor_a:vendor.img \
  odm_a:odm.img \
  boot_a:boot.img \
  dtbo:dtbo.img \
  vbmeta:vbmeta.img \
  --reboot
```

### Infer partition names from filenames
When the filename stem matches the partition name (`boot.img` → `boot`, `dtbo.img` → `dtbo`, `vbmeta.img` → `vbmeta`), you can omit the `partition:` prefix:

```bash
adb-share flash boot.img dtbo.img vbmeta.img --reboot
```

### One-command flash straight from booted Android (`--from-adb`)
If your phone is currently booted in Android (ADB online), let `adb-share flash` reboot it **while prefetching your images in the background**:

```bash
# Reboot to bootloader while prefetching, flash, then reboot back to Android:
adb-share flash --from-adb boot_a:boot.img dtbo:dtbo.img vbmeta:vbmeta.img --reboot

# Reboot to userspace fastbootd (required for dynamic/logical partitions like vendor_a, system_a, odm_a):
adb-share flash --from-adb --fastbootd vendor_a:vendor.img odm_a:odm.img --reboot
```

During the 5–10 seconds your phone spends rebooting into bootloader/fastbootd, `adb-share` is already pushing delta chunks to the host cache over the WAN.

---

## 3. Running Ad-Hoc Fastboot Commands (`adb-share fb`)

Use `adb-share fb` to run any `fastboot` command against your active session without typing `-s tcp:127.0.0.1:5554` and without exporting `ANDROID_SERIAL` (which breaks `adb`):

```bash
adb-share fb getvar product
adb-share fb getvar current-slot
adb-share fb getvar all
adb-share fb set_active a
adb-share fb reboot fastboot
adb-share fb reboot bootloader
adb-share fb erase metadata
adb-share fb flashall -w
```

Standard `fastboot -s tcp:127.0.0.1:5554 ...` commands continue to work identically and still benefit from:
* High-BDP QUIC windows (32 MiB/stream, 64 MiB/connection)
* Local `FB01` handshake & `getvar` cache
* FastCDC + BLAKE3 delta-sync downloads
* 4-URB async USB transfers and warm USB handle

---

## 4. Understanding the Delta Cache

The host maintains a content-addressed chunk store (FastCDC 64 KiB–1 MiB chunks, BLAKE3-verified):
* **Hot RAM cache:** 192 MiB LRU (zero disk reads for recently prefetched or repeated chunks).
* **Persistent disk cache:** Default **2048 MiB (2 GiB)** LRU stored in:
  * `$ADB_SHARE_CACHE_DIR/chunks` (if set)
  * `$XDG_CACHE_HOME/adb-share/chunks`
  * `~/.cache/adb-share/chunks` (Linux/macOS)
  * `%LOCALAPPDATA%\adb-share\chunks` (Windows)

### Configuring Cache Size
```bash
# Increase host disk cache to 4 GiB (great for full ROMs with large system/vendor/product images)
adb-share host --cache-mb 4096

# Disable disk persistence (uses 256 MiB RAM-only LRU)
adb-share host --cache-mb 0
```

### What to Expect in Logs

* **Host output during a delta hit / rebuild:**
  ```text
  [RAM]     64.0 / 64.0 MiB (100%) — 185.2 MiB/s (0.35s, cache 100%, wire 0.0 MiB)
  [USB]     64.0 / 64.0 MiB (100%) —  41.8 MiB/s (1.53s)
  [FLASH] Flashing 'vendor_a' on phone... OKAY (0.41s)
  ```
* **Client output:**
  ```text
  [PREFETCH] 'vendor_a' ready on host (cache 94%, wire 11.2 MiB)
  [FASTBOOT]   64.0 MiB (cache 100%, wire: 0.0 MiB) —  38.2 MiB/s (1.68s)
  ```

### Integrity Guarantee
Every chunk is verified against its BLAKE3 hash when decoded on the host and whenever loaded from disk cache. Additionally, the host computes the BLAKE3 hash of the entire reassembled download buffer and checks it against the client's digest **before sending a single byte to USB**. Corrupted disk chunks are automatically evicted and re-fetched from the client.

---

## 5. Troubleshooting

* **`version mismatch with host`:** v0.4.0 uses ALPN `adb-share/4`. Update both machines to the same version (`adb-share --version`).
* **`no active adb-share session found`:** Start `adb-share connect <CODE>` first in another terminal, or verify both terminals share the same user/cache directory (`ADB_SHARE_CACHE_DIR`).
* **Logical partition errors (`vendor_a`, `system_a`, `odm_a`):** Dynamic partitions must be flashed in userspace **fastbootd**, not bootloader fastboot. Run `adb-share fb reboot fastboot` or use `adb-share flash --from-adb --fastbootd ...`.
* **Custom `fastboot` / `adb` binary path:** Pass `--fastboot-bin /path/to/fastboot` or `--adb-bin /path/to/adb` to `adb-share flash` / `adb-share fb`.
