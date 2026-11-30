# adb-share

Access an Android phone plugged into your PC via USB from anywhere — with just a 6-character code.

* **PC (USB connected) → Cloud VPS:** Build custom ROMs or apps on a cloud VPS and run `adb` / `fastboot flash` directly to the phone on your desk.
* **PC (USB connected) → Another Remote PC:** Let a teammate, friend, or remote AI agent debug or flash your USB-connected phone from any network.

No VPN. No port forwarding. No copying ROM images back and forth.

## Install

**Linux (any distro):**

```bash
curl -fsSL https://raw.githubusercontent.com/zenzer0s/adb-share/main/install.sh | bash
```

**Windows (PowerShell):**

```powershell
irm https://raw.githubusercontent.com/zenzer0s/adb-share/main/install.ps1 | iex
```

Want it installed system-wide on Linux (`/usr/local/bin`)?

```bash
curl -fsSL https://raw.githubusercontent.com/zenzer0s/adb-share/main/install.sh | bash -s -- --system
```

## Quick Start

### 1. On the laptop with your phone plugged in

```bash
adb-share host
```

You'll get a 6-character code:

```text
adb-share host ready (ADB: 127.0.0.1:5037, Fastboot: USB)

Code: K7m2X9
Run on remote machine:
  adb-share connect K7m2X9
```

### 2. On your cloud VPS or remote machine

```bash
adb-share connect K7m2X9
```

### 3. Use `adb` and `fastboot` like the phone is plugged in locally

```bash
# ADB
adb devices
adb shell
adb sideload rom.zip

# Fastboot (flash directly from your VPS build folder)
export ANDROID_SERIAL=tcp:127.0.0.1:5554
fastboot getvar product
fastboot flash boot boot.img
fastboot flashall -w
```

Press `Ctrl+C` on your laptop whenever you want to stop sharing.

## Useful Options

* **Limit clients:** `adb-share host --max-clients 1`
* **Custom local ports (if 5037/5554 are already in use):**
  ```bash
  adb-share connect K7m2X9 --listen 127.0.0.1:15037 --fastboot-listen 127.0.0.1:15554
  adb -P 15037 devices
  fastboot -s tcp:127.0.0.1:15554 getvar product
  ```
* **Auto-reconnect:** Enabled by default if your network drops (pass `--no-reconnect` to disable).

## Build from Source

```bash
cargo build --release
./install.sh
```

## How It Works

See [docs/how-it-works.md](docs/how-it-works.md) for a simple explanation and diagram.
