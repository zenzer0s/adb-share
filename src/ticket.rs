use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use iroh::{EndpointAddr, SecretKey};
use serde::{Deserialize, Serialize};

const TICKET_PREFIX: &str = "adb2:";
const CODE_ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
const CODE_LEN: usize = 6;

pub type AuthToken = [u8; 32];

pub fn generate_short_code() -> String {
    let mut bytes = [0u8; CODE_LEN];
    rand::fill(&mut bytes);
    bytes
        .iter()
        .map(|b| CODE_ALPHABET[(*b as usize) % CODE_ALPHABET.len()] as char)
        .collect()
}

fn current_utc_day() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        / 86_400
}

pub fn derive_from_code(code: &str) -> (SecretKey, AuthToken) {
    let day = current_utc_day();
    let key_input = format!("adb-share-v2-key:{code}:{day}");
    let auth_input = format!("adb-share-v2-auth:{code}:{day}");

    let key_hash = blake3::hash(key_input.as_bytes());
    let auth_hash = blake3::hash(auth_input.as_bytes());

    let secret = SecretKey::from_bytes(key_hash.as_bytes());
    let token: AuthToken = *auth_hash.as_bytes();
    (secret, token)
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

    /// Parses either a full `adb2:...` ticket or a 6-character alphanumeric code (e.g. `K7m2X9`).
    pub fn parse_code_or_ticket(input: &str) -> Result<Self> {
        let trimmed = input.trim();
        if trimmed.starts_with(TICKET_PREFIX) {
            return Self::decode(trimmed);
        }

        if trimmed.len() == CODE_LEN && trimmed.bytes().all(|b| b.is_ascii_alphanumeric()) {
            let (secret, token) = derive_from_code(trimmed);
            let addr = EndpointAddr::new(secret.public());
            return Ok(Self::new(addr, token));
        }

        bail!("invalid code or ticket: expected a 6-character code (e.g. K7m2X9) or an '{TICKET_PREFIX}' ticket");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ticket_roundtrip() {
        let secret = SecretKey::from_bytes(&[7u8; 32]);
        let addr = EndpointAddr::new(secret.public());
        let token = [42u8; 32];
        let ticket = ShareTicket::new(addr.clone(), token);

        let encoded = ticket.encode().expect("encode should succeed");
        assert!(encoded.starts_with(TICKET_PREFIX));

        let decoded = ShareTicket::decode(&encoded).expect("decode should succeed");
        assert_eq!(decoded.addr.id, addr.id);
        assert_eq!(decoded.token, token);
    }

    #[test]
    fn short_code_derivation_is_deterministic() {
        let code = generate_short_code();
        assert_eq!(code.len(), CODE_LEN);
        assert!(code.bytes().all(|b| b.is_ascii_alphanumeric()));

        let (s1, t1) = derive_from_code(&code);
        let parsed = ShareTicket::parse_code_or_ticket(&code).expect("parse should succeed");
        assert_eq!(parsed.addr.id, s1.public());
        assert_eq!(parsed.token, t1);
    }

    #[test]
    fn reject_invalid_input() {
        assert!(ShareTicket::parse_code_or_ticket("adb1:invalid").is_err());
        assert!(ShareTicket::parse_code_or_ticket("short").is_err());
        assert!(ShareTicket::parse_code_or_ticket("bad!@#").is_err());
    }
}
