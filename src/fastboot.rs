use anyhow::{Context, Result, bail};
use iroh::endpoint::{ReadExactError, RecvStream, SendStream};
use nusb::descriptors::TransferType;
use nusb::transfer::{Bulk, Direction, In, Out};
use nusb::{Endpoint, Interface};
use tracing::{debug, info};

const FASTBOOT_HANDSHAKE: &[u8; 4] = b"FB01";
const USB_CLASS_VENDOR: u8 = 0xFF;
const USB_SUBCLASS_ADB: u8 = 0x42;
const USB_PROTOCOL_FASTBOOT: u8 = 0x03;
const MAX_USB_CHUNK: usize = 1024 * 1024; // 1 MiB
const MAX_TCP_FRAME: usize = 64 * 1024 * 1024; // 64 MiB safety cap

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

                            info!(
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

async fn read_tcp_frame(recv: &mut RecvStream) -> Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 8];
    match recv.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(ReadExactError::FinishedEarly(_)) => return Ok(None),
        Err(e) => return Err(e).context("failed to read fastboot TCP frame length"),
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
    let len = (payload.len() as u64).to_be_bytes();
    send.write_all(&len)
        .await
        .context("failed to write fastboot TCP frame length")?;
    send.write_all(payload)
        .await
        .context("failed to write fastboot TCP frame payload")?;
    Ok(())
}

/// Bridges a remote `fastboot -s tcp:...` QUIC stream to the local USB fastboot device.
pub async fn handle_fastboot_stream(
    mut quic_send: SendStream,
    mut quic_recv: RecvStream,
) -> Result<()> {
    // 1. Fastboot TCP handshake: send "FB01" immediately and verify client's "FB01"
    quic_send
        .write_all(FASTBOOT_HANDSHAKE)
        .await
        .context("failed to send fastboot TCP handshake")?;

    let mut hs = [0u8; 4];
    quic_recv
        .read_exact(&mut hs)
        .await
        .context("failed to read fastboot TCP handshake")?;
    if &hs != FASTBOOT_HANDSHAKE {
        bail!("invalid fastboot handshake: expected FB01, got {hs:?}");
    }

    let mut usb = match FastbootUsb::open_first().await {
        Ok(usb) => usb,
        Err(e) => {
            if let Ok(Some(_)) = read_tcp_frame(&mut quic_recv).await {
                let msg = format!("FAIL{e}");
                let _ = write_tcp_frame(&mut quic_send, msg.as_bytes()).await;
            }
            let _ = quic_send.finish();
            return Err(e);
        }
    };

    // 2. Command/Response loop
    while let Some(cmd) = read_tcp_frame(&mut quic_recv).await? {
        debug!("fastboot cmd: {}", String::from_utf8_lossy(&cmd));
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
                debug!("fastboot DATA phase: {remaining} bytes");

                while remaining > 0 {
                    let Some(chunk) = read_tcp_frame(&mut quic_recv).await? else {
                        bail!("client disconnected during fastboot DATA transfer");
                    };
                    usb.write_all(&chunk).await?;
                    remaining = remaining.saturating_sub(chunk.len());
                }
                // After DATA finishes, continue reading OKAY/FAIL from USB
            } else if resp.starts_with(b"INFO") || resp.starts_with(b"TEXT") {
                // Informational message; keep reading responses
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
