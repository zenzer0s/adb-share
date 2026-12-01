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

fn current_utc_day_and_secs() -> (u64, u64) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    (secs / 86_400, secs % 86_400)
}

pub fn derive_from_code(code: &str) -> (SecretKey, AuthToken) {
    let (day, _) = current_utc_day_and_secs();
    derive_from_code_for_day(code, day)
}

pub fn derive_from_code_for_day(code: &str, day: u64) -> (SecretKey, AuthToken) {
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
    /// For 6-character codes, returns today's candidate first, plus an adjacent UTC day fallback
    /// when near UTC midnight (or slight clock skew) so sessions never break across midnight.
    pub fn parse_candidates(input: &str) -> Result<Vec<Self>> {
        let trimmed = input.trim();
        if trimmed.starts_with(TICKET_PREFIX) {
            return Ok(vec![Self::decode(trimmed)?]);
        }

        if trimmed.len() == CODE_LEN && trimmed.bytes().all(|b| b.is_ascii_alphanumeric()) {
            let (day, secs_in_day) = current_utc_day_and_secs();
            let (secret, token) = derive_from_code_for_day(trimmed, day);
            let mut candidates = vec![Self::new(EndpointAddr::new(secret.public()), token)];

            // Within 2 hours after UTC midnight, also allow yesterday's code;
            // within 2 hours before UTC midnight, also allow tomorrow's (clock skew).
            if secs_in_day < 7_200 && day > 0 {
                let (prev_secret, prev_token) = derive_from_code_for_day(trimmed, day - 1);
                candidates.push(Self::new(EndpointAddr::new(prev_secret.public()), prev_token));
            } else if secs_in_day > 79_200 {
                let (next_secret, next_token) = derive_from_code_for_day(trimmed, day + 1);
                candidates.push(Self::new(EndpointAddr::new(next_secret.public()), next_token));
            }
            return Ok(candidates);
        }

        bail!(
            "invalid code or ticket: expected a 6-character code (e.g. K7m2X9) or an '{TICKET_PREFIX}' ticket"
        );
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
        let parsed = ShareTicket::parse_candidates(&code).expect("parse should succeed");
        assert!(!parsed.is_empty());
        assert_eq!(parsed[0].addr.id, s1.public());
        assert_eq!(parsed[0].token, t1);
    }

    #[test]
    fn reject_invalid_input() {
        assert!(ShareTicket::parse_candidates("adb1:invalid").is_err());
        assert!(ShareTicket::parse_candidates("short").is_err());
        assert!(ShareTicket::parse_candidates("bad!@#").is_err());
    }
}
