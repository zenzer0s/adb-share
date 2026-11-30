use std::time::Instant;

use anyhow::{Context, Result, bail};
use iroh::endpoint::{RecvStream, SendStream};
use nusb::descriptors::TransferType;
use nusb::transfer::{Bulk, Direction, In, Out};
use nusb::{Endpoint, Interface};
use tracing::{debug, info};

use crate::compress::{CompressedReader, write_frame};

const FASTBOOT_HANDSHAKE: &[u8; 4] = b"FB01";
const USB_CLASS_VENDOR: u8 = 0xFF;
const USB_SUBCLASS_ADB: u8 = 0x42;
const USB_PROTOCOL_FASTBOOT: u8 = 0x03;
const MAX_USB_CHUNK: usize = 1024 * 1024; // 1 MiB
const MAX_TCP_FRAME: usize = 64 * 1024 * 1024; // 64 MiB safety cap per TCP frame
const MAX_RAM_BUFFER: usize = 1024 * 1024 * 1024; // 1 GiB max RAM buffer per fastboot download

struct FastbootUsb {
    _interface: Interface,
    bulk_out: Endpoint<Bulk, Out>,
    bulk_in: Endpoint<Bulk, In>,
}

impl FastbootUsb {
    async fn open_first() -> Result<Self> {
        let devices = nusb::list_devices()
            .await
            .context("failed to enumerate USB devices")?;

        for dev_info in devices {
            let Ok(device) = dev_info.open().await else {
                continue;
            };
            let Ok(config) = device.active_configuration() else {
                continue;
            };

            for iface in config.interfaces() {
                for alt in iface.alt_settings() {
                    if alt.class() == USB_CLASS_VENDOR
                        && alt.subclass() == USB_SUBCLASS_ADB
                        && alt.protocol() == USB_PROTOCOL_FASTBOOT
                    {
                        let mut ep_in = None;
                        let mut ep_out = None;
                        for ep in alt.endpoints() {
                            if ep.transfer_type() == TransferType::Bulk {
                                match ep.direction() {
                                    Direction::In => ep_in = Some(ep.address()),
                                    Direction::Out => ep_out = Some(ep.address()),
                                }
                            }
                        }

                        if let (Some(in_addr), Some(out_addr)) = (ep_in, ep_out) {
                            let iface_num = alt.interface_number();
                            let interface = device
                                .claim_interface(iface_num)
                                .await
                                .context("failed to claim USB fastboot interface")?;
                            let mut bulk_out = interface
                                .endpoint::<Bulk, Out>(out_addr)
                                .context("failed to open USB bulk-OUT endpoint")?;
                            let mut bulk_in = interface
                                .endpoint::<Bulk, In>(in_addr)
                                .context("failed to open USB bulk-IN endpoint")?;
                            let _ = bulk_out.clear_halt().await;
                            let _ = bulk_in.clear_halt().await;

                            debug!(
                                "opened USB fastboot device (vid={:04x}, pid={:04x}, iface={iface_num})",
                                dev_info.vendor_id(),
                                dev_info.product_id()
                            );
                            return Ok(Self {
                                _interface: interface,
                                bulk_out,
                                bulk_in,
                            });
                        }
                    }
                }
            }
        }

        bail!("no USB fastboot device found (is the phone in bootloader/fastbootd mode?)")
    }

    async fn write_all(&mut self, data: &[u8]) -> Result<()> {
        for chunk in data.chunks(MAX_USB_CHUNK) {
            let mut buf = self.bulk_out.allocate(chunk.len());
            buf.extend_from_slice(chunk);
            self.bulk_out.submit(buf);
            let completion = self.bulk_out.next_complete().await;
            completion
                .status
                .context("USB fastboot bulk-OUT transfer failed")?;
        }
        Ok(())
    }

    async fn read_response(&mut self) -> Result<Vec<u8>> {
        let buf_len = self.bulk_in.max_packet_size().max(512);
        let buf = self.bulk_in.allocate(buf_len);
        self.bulk_in.submit(buf);
        let completion = self.bulk_in.next_complete().await;
        completion
            .status
            .context("USB fastboot bulk-IN transfer failed")?;
        Ok(completion.buffer[..completion.actual_len].to_vec())
    }
}

async fn read_tcp_frame(recv: &mut CompressedReader<RecvStream>) -> Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 8];
    if !recv.read_exact_or_eof(&mut len_buf).await? {
        return Ok(None);
    }

    let len = u64::from_be_bytes(len_buf) as usize;
    if len > MAX_TCP_FRAME {
        bail!("fastboot TCP frame too large: {len} bytes");
    }

    let mut payload = vec![0u8; len];
    recv.read_exact(&mut payload)
        .await
        .context("failed to read fastboot TCP frame payload")?;
    Ok(Some(payload))
}

async fn write_tcp_frame(send: &mut SendStream, payload: &[u8]) -> Result<()> {
    let mut framed = Vec::with_capacity(8 + payload.len());
    framed.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    framed.extend_from_slice(payload);
    write_frame(send, &framed).await?;
    Ok(())
}

/// Bridges a remote `fastboot -s tcp:...` compressed QUIC stream to the local USB fastboot device.
///
/// For `download:<hex_size>` commands, buffers 100% of the payload into laptop RAM first before
/// sending `download:` + data to USB — preventing USB timeouts or partial transfers on slow Wi-Fi.
pub async fn handle_fastboot_stream(
    mut quic_send: SendStream,
    quic_recv: RecvStream,
) -> Result<()> {
    let mut reader = CompressedReader::new(quic_recv);

    // 1. Fastboot TCP handshake: send "FB01" immediately and verify client's "FB01"
    write_frame(&mut quic_send, FASTBOOT_HANDSHAKE)
        .await
        .context("failed to send fastboot TCP handshake")?;

    let mut hs = [0u8; 4];
    reader
        .read_exact(&mut hs)
        .await
        .context("failed to read fastboot TCP handshake")?;
    if &hs != FASTBOOT_HANDSHAKE {
        bail!("invalid fastboot handshake: expected FB01, got {hs:?}");
    }

    let mut usb = match FastbootUsb::open_first().await {
        Ok(usb) => usb,
        Err(e) => {
            if let Ok(Some(_)) = read_tcp_frame(&mut reader).await {
                let msg = format!("FAIL{e}");
                let _ = write_tcp_frame(&mut quic_send, msg.as_bytes()).await;
            }
            let _ = quic_send.finish();
            return Err(e);
        }
    };

    // 2. Command/Response loop
    while let Some(cmd) = read_tcp_frame(&mut reader).await? {
        debug!("fastboot cmd: {}", String::from_utf8_lossy(&cmd));

        // Intercept `download:<hex_size>` to buffer 100% into laptop RAM before touching USB!
        if let Some(hex_bytes) = cmd.strip_prefix(b"download:") {
            let hex_str = std::str::from_utf8(hex_bytes)
                .context("invalid UTF-8 in download length")?
                .trim();
            if let Ok(total_size) = usize::from_str_radix(hex_str, 16) {
                if total_size <= MAX_RAM_BUFFER {
                    handle_ram_buffered_download(
                        &mut usb,
                        &mut quic_send,
                        &mut reader,
                        &cmd,
                        hex_str,
                        total_size,
                    )
                    .await?;
                    continue;
                }
            }
        }

        // Standard command pass-through
        usb.write_all(&cmd).await?;
        debug!("fastboot cmd written to USB");

        // Read USB responses until OKAY or FAIL
        loop {
            let resp = usb.read_response().await?;
            debug!("fastboot resp: {}", String::from_utf8_lossy(&resp));
            write_tcp_frame(&mut quic_send, &resp).await?;

            if resp.starts_with(b"OKAY") || resp.starts_with(b"FAIL") {
                break;
            } else if resp.starts_with(b"DATA") {
                let hex_str = std::str::from_utf8(&resp[4..])
                    .context("invalid UTF-8 in DATA length")?
                    .trim();
                let mut remaining = usize::from_str_radix(hex_str, 16)
                    .with_context(|| format!("invalid hex DATA length: {hex_str}"))?;
                debug!("fastboot streaming DATA phase: {remaining} bytes");

                while remaining > 0 {
                    let Some(chunk) = read_tcp_frame(&mut reader).await? else {
                        bail!("client disconnected during fastboot DATA transfer");
                    };
                    usb.write_all(&chunk).await?;
                    remaining = remaining.saturating_sub(chunk.len());
                }
            } else if resp.starts_with(b"INFO") || resp.starts_with(b"TEXT") {
                continue;
            } else {
                bail!(
                    "unexpected fastboot response: {}",
                    String::from_utf8_lossy(&resp)
                );
            }
        }
    }

    let _ = quic_send.finish();
    Ok(())
}

async fn handle_ram_buffered_download(
    usb: &mut FastbootUsb,
    quic_send: &mut SendStream,
    reader: &mut CompressedReader<RecvStream>,
    cmd: &[u8],
    hex_str: &str,
    total_size: usize,
) -> Result<()> {
    let mb = total_size as f64 / (1024.0 * 1024.0);
    info!("buffering fastboot image into laptop RAM ({mb:.1} MiB)...");
    let dl_start = Instant::now();

    // Tell remote fastboot client to start sending data into our laptop RAM
    let data_reply = format!("DATA{hex_str}");
    write_tcp_frame(quic_send, data_reply.as_bytes()).await?;

    let mut ram_buf = Vec::with_capacity(total_size);
    while ram_buf.len() < total_size {
        let Some(chunk) = read_tcp_frame(reader).await? else {
            bail!("client disconnected while buffering fastboot download into RAM (phone untouched)");
        };
        ram_buf.extend_from_slice(&chunk);
    }

    let dl_secs = dl_start.elapsed().as_secs_f64();
    info!("buffered {mb:.1} MiB in {dl_secs:.2}s — sending to phone over USB...");

    // Now talk to the USB bootloader at full USB speed!
    let usb_start = Instant::now();
    usb.write_all(cmd).await?;
    let usb_resp = usb.read_response().await?;
    if !usb_resp.starts_with(b"DATA") {
        // Bootloader rejected download (e.g. FAIL...) — forward directly
        write_tcp_frame(quic_send, &usb_resp).await?;
        return Ok(());
    }

    usb.write_all(&ram_buf).await?;
    drop(ram_buf); // free laptop RAM immediately

    let usb_secs = usb_start.elapsed().as_secs_f64();
    info!("USB transfer done in {usb_secs:.2}s");

    // Forward final OKAY / FAIL / INFO from USB to remote client
    loop {
        let resp = usb.read_response().await?;
        write_tcp_frame(quic_send, &resp).await?;
        if resp.starts_with(b"OKAY") || resp.starts_with(b"FAIL") {
            break;
        }
    }

    Ok(())
}
