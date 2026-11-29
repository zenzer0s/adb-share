# How `adb-share` Works

`adb-share` lets any remote machine access an Android phone plugged into your PC via USB — with just a 6-character code.

## Common Setups

1. **PC (USB connected) → Cloud VPS** — Build a custom ROM or app on a powerful cloud VPS and run `adb` / `fastboot flash` directly to the phone on your desk.
2. **PC (USB connected) → Another Remote PC** — Let a teammate, friend, or remote AI agent debug, test, or flash the phone plugged into your PC from any network.

## Architecture

```mermaid
flowchart LR
    subgraph HostPC["Your PC (Phone Connected via USB)"]
        PHONE["Android Phone (USB)"]
        ADBD["Local ADB Server (:5037)"]
        USB["USB Fastboot Bridge (nusb)"]
        HOST["adb-share host\nCode: K7m2X9"]
        PHONE <--> ADBD <-->|"Stream 0x01"| HOST
        PHONE <--> USB <-->|"Stream 0x02"| HOST
    end

    subgraph Network["Encrypted P2P QUIC (iroh)"]
        P2P["Direct P2P (UDP)\nor Auto Relay Fallback"]
    end

    subgraph Remote["Cloud VPS or Another Remote PC"]
        CLIENT["adb-share connect K7m2X9"]
        ADB_CLI["adb / scrcpy / gradle"]
        FB_CLI["fastboot -s tcp:..."]
        CLIENT <-->|"127.0.0.1:5037"| ADB_CLI
        CLIENT <-->|"127.0.0.1:5554"| FB_CLI
    end

    HOST <-->|"TLS/QUIC + 256-bit Auth"| P2P <--> CLIENT
```

## Step-by-Step

### 1. The 6-Character Code (100% Serverless)
When you run `adb-share host` on the PC with the phone plugged in, it generates a random 6-character alphanumeric code (like `K7m2X9` — ~56.8 billion combinations).

Using `BLAKE3(code + today's UTC date)`, both sides independently derive:
* The **host's `iroh` Endpoint ID** (so the remote PC or VPS finds your PC without needing an IP address).
* A **256-bit secret auth token** (so only someone with the code can connect).

### 2. Direct P2P with Automatic Relay Fallback
`iroh` connects in under a second via a lightweight relay, then automatically upgrades to a **direct P2P UDP connection** (lowest ping, full speed). If a strict firewall blocks UDP, it stays on the encrypted relay automatically.

### 3. ADB + Fastboot Over One Tunnel
* **ADB (`0x01`):** `127.0.0.1:5037` on the remote PC/VPS forwards directly to your PC's local ADB server (`127.0.0.1:5037`).
* **Fastboot (`0x02`):** `127.0.0.1:5554` on the remote PC/VPS speaks Fastboot-over-TCP (`FB01`), which your PC translates directly into USB bulk transfers using `nusb`.

### 4. Security
* **End-to-end encrypted:** all traffic is encrypted with QUIC/TLS.
* **Constant-time auth:** the host verifies the 256-bit token before touching ADB or USB.
* **Instant revoke:** press `Ctrl+C` on your PC to cut access immediately.
