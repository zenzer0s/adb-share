# adb-share

Share locally connected Android (ADB) devices globally over **P2P QUIC (with automatic relay fallback)** using [iroh](https://iroh.computer).

No VPN, no port forwarding, no public IP, and no custom server to host. Works for both **humans** (`adb`, Android Studio, `scrcpy`) and **remote AI agents** running in cloud sandboxes.

## Features
- **Direct P2P + automatic relay fallback** — lowest possible ping via UDP hole-punching, with seamless relay fallback behind strict NATs/firewalls.
- **End-to-end encrypted + 256-bit auth token** — every host session generates a random secret token embedded in the share ticket (`adb2:...`), verified in constant time before any ADB traffic is forwarded.
- **Auto-starts local ADB** — automatically runs `adb start-server` on the host if needed.
- **Connection limits** — optional `--max-clients` cap on concurrent remote sessions.

## Install (Any Linux Distro)
```bash
curl -fsSL https://raw.githubusercontent.com/zenzer0s/adb-share/main/install.sh | bash
```
Or install system-wide to `/usr/local/bin`:
```bash
curl -fsSL https://raw.githubusercontent.com/zenzer0s/adb-share/main/install.sh | bash -s -- --system
```

## Build from Source
```bash
cargo build --release
./install.sh
```

## Usage

### 1. On your laptop (Host)
Plug in your Android device(s) via USB and run:
```bash
adb-share host
```
Optional flags:
- `--adb-addr 127.0.0.1:5037` — local ADB server address
- `--max-clients 1` — limit concurrent remote clients (`0` = unlimited)

Copy the printed `adb2:...` ticket and share it with the remote user or AI agent. Press `Ctrl+C` at any time to revoke access.

### 2. On any remote machine (Client)
```bash
adb-share connect <ticket>
```
If port `5037` is already in use on the remote machine, pick another port:
```bash
adb-share connect <ticket> --listen 127.0.0.1:15037
adb -P 15037 devices
```

### 3. For Remote AI Agents (Cloud Sandbox / CI)
Pass the ticket as an environment variable (`ADB_TICKET`) and start the tunnel in the background:
```bash
adb-share connect "$ADB_TICKET" --listen 127.0.0.1:15037 &
sleep 2
adb -P 15037 devices
adb -P 15037 shell getprop ro.product.model
```

## Security Notice
Treat the `adb2:...` ticket like a password — anyone with it can access your connected ADB devices until you stop `adb-share host`.
