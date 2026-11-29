use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use iroh::EndpointAddr;
use serde::{Deserialize, Serialize};

const TICKET_PREFIX: &str = "adb1:";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShareTicket {
    pub addr: EndpointAddr,
}

impl ShareTicket {
    pub fn new(addr: EndpointAddr) -> Self {
        Self { addr }
    }

    pub fn encode(&self) -> Result<String> {
        let bytes = postcard::to_stdvec(self).context("failed to serialize ticket")?;
        Ok(format!("{TICKET_PREFIX}{}", URL_SAFE_NO_PAD.encode(bytes)))
    }

    pub fn decode(s: &str) -> Result<Self> {
        let Some(encoded) = s.trim().strip_prefix(TICKET_PREFIX) else {
            bail!("invalid ticket format: expected prefix '{TICKET_PREFIX}'");
        };
        let bytes = URL_SAFE_NO_PAD
            .decode(encoded)
            .context("invalid base64 in ticket")?;
        let ticket: Self = postcard::from_bytes(&bytes).context("invalid ticket payload")?;
        Ok(ticket)
    }
}
