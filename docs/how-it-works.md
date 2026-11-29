# How `adb-share` Works

`adb-share` turns your laptop into a secure P2P bridge so any remote machine (like a cloud VPS) can talk to your USB-connected Android phone using normal `adb` and `fastboot` commands.

## Architecture

```mermaid
flowchart LR
    subgraph Remote["Remote Machine / Cloud VPS"]
        ADB_CLI["adb / scrcpy / gradle"]
        FB_CLI["fastboot -s tcp:..."]
        CLIENT["adb-share connect K7m2X9"]
        ADB_CLI -->|"127.0.0.1:5037"| CLIENT
        FB_CLI -->|"127.0.0.1:5554"| CLIENT
    end

    subgraph Network["Encrypted P2P QUIC (iroh)"]
        P2P["Direct P2P (UDP)\nor Auto Relay Fallback"]
    end

    subgraph Laptop["Your Laptop (Host)"]
        HOST["adb-share host"]
        ADBD["Local ADB Server (:5037)"]
        USB["USB Fastboot Bridge (nusb)"]
        PHONE["Android Phone (USB)"]
        HOST -->|"Stream 0x01"| ADBD --> PHONE
        HOST -->|"Stream 0x02"| USB --> PHONE
    end

    CLIENT <-->|"TLS/QUIC + 256-bit Auth"| P2P <--> HOST
```

## Step-by-Step

### 1. The 6-Character Code (100% Serverless)
When you run `adb-share host`, it generates a random 6-character alphanumeric code (like `K7m2X9` — ~56.8 billion possible combinations).

Using `BLAKE3(code + today's UTC date)`, both sides independently derive:
* The **host's `iroh` Endpoint ID** (so the client knows who to connect to without needing an IP address).
* A **256-bit secret auth token** (so only someone with the code can pass the handshake).

The host publishes its address to `iroh`'s public DNS/Pkarr discovery network. When the client runs `adb-share connect K7m2X9`, it looks up your laptop automatically.

### 2. Direct P2P with Automatic Relay Fallback
`iroh` starts the connection over a lightweight relay so it connects in under a second, then automatically attempts UDP hole-punching in the background:
* **Direct P2P succeeds:** traffic flows directly between your VPS and laptop (lowest ping, full speed).
* **Strict firewall/NAT blocks UDP:** traffic stays on the encrypted relay automatically — nothing drops.

### 3. ADB + Fastboot Over One Tunnel
Once authenticated, both services share the same QUIC connection using a 1-byte stream tag:
* **ADB (`0x01`):** local TCP connections on `:5037` are piped directly to your laptop's local ADB server (`127.0.0.1:5037`).
* **Fastboot (`0x02`):** local TCP connections on `:5554` speak the Fastboot-over-TCP protocol (`FB01`), which the host translates directly into USB bulk transfers using `nusb` — no `libusb` or root drivers required.

### 4. Security
* **End-to-end encrypted:** all traffic is encrypted with QUIC/TLS; even if a relay is used, it only sees encrypted bytes.
* **Constant-time auth:** the host verifies the 256-bit token before touching ADB or USB.
* **Instant revoke:** press `Ctrl+C` on your laptop to cut all access immediately.
