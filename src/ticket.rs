use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use iroh::EndpointAddr;
use serde::{Deserialize, Serialize};

const TICKET_PREFIX: &str = "adb2:";

pub type AuthToken = [u8; 32];

pub fn generate_token() -> AuthToken {
    let mut token = [0u8; 32];
    rand::fill(&mut token);
    token
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShareTicket {
    pub addr: EndpointAddr,
    pub token: AuthToken,
}

impl ShareTicket {
    pub fn new(addr: EndpointAddr, token: AuthToken) -> Self {
        Self { addr, token }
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

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::SecretKey;

    #[test]
    fn ticket_roundtrip() {
        let secret = SecretKey::from_bytes(&[7u8; 32]);
        let addr = EndpointAddr::new(secret.public());
        let token = generate_token();
        let ticket = ShareTicket::new(addr.clone(), token);

        let encoded = ticket.encode().expect("encode should succeed");
        assert!(encoded.starts_with(TICKET_PREFIX));

        let decoded = ShareTicket::decode(&encoded).expect("decode should succeed");
        assert_eq!(decoded.addr.id, addr.id);
        assert_eq!(decoded.token, token);
    }

    #[test]
    fn reject_invalid_prefix() {
        assert!(ShareTicket::decode("adb1:invalid").is_err());
        assert!(ShareTicket::decode("not-a-ticket").is_err());
    }
}
