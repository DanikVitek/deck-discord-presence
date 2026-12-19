use hmac::{
    Hmac,
    KeyInit,
    Mac,
};
use rand::RngExt;
use sha2::Sha256;
use subtle::ConstantTimeEq;

use crate::error::ProtocolError;

type HmacSha256 = Hmac<Sha256>;

/// Generates a 256-bit cryptographically random hex-encoded authentication token.
#[must_use]
pub fn generate_token_hex() -> String {
    let mut bytes = [0_u8; 32];
    rand::rng().fill(&mut bytes);
    hex::encode(bytes)
}

/// Generates a 128-bit cryptographically random hex-encoded challenge nonce.
#[must_use]
pub fn generate_nonce_hex() -> String {
    let mut bytes = [0_u8; 16];
    rand::rng().fill(&mut bytes);
    hex::encode(bytes)
}

/// Generates a random 6-digit numeric pairing PIN formatted with leading zeros.
#[must_use]
pub fn generate_pairing_pin() -> String {
    let value: u32 = rand::rng().random_range(0..1_000_000);
    format!("{value:06}")
}

/// Compares a submitted PIN against the active pairing PIN in constant time.
///
/// Spaces and dashes in user input (e.g. `"123-456"` or `"123 456"`) are ignored.
#[must_use]
pub fn verify_pin(expected: &str, candidate: &str) -> bool {
    let normalized_expected: String = expected.chars().filter(char::is_ascii_digit).collect();
    let normalized_candidate: String = candidate.chars().filter(char::is_ascii_digit).collect();
    if normalized_expected.len() != 6 || normalized_candidate.len() != 6 {
        return false;
    }
    normalized_expected
        .as_bytes()
        .ct_eq(normalized_candidate.as_bytes())
        .into()
}

/// Computes `hex(HMAC-SHA256(key = token, msg = nonce))` for challenge-response auth.
pub fn compute_auth_hmac_hex(token_hex: &str, nonce_hex: &str) -> Result<String, ProtocolError> {
    let key = hex::decode(token_hex)?;
    let nonce = hex::decode(nonce_hex)?;
    let mut mac = HmacSha256::new_from_slice(&key).map_err(|_| ProtocolError::InvalidKeyLength)?;
    mac.update(&nonce);
    Ok(hex::encode(mac.finalize().into_bytes()))
}

/// Verifies a client's challenge-response HMAC in constant time.
pub fn verify_auth_hmac(
    token_hex: &str,
    nonce_hex: &str,
    candidate_hmac_hex: &str,
) -> Result<bool, ProtocolError> {
    let key = hex::decode(token_hex)?;
    let nonce = hex::decode(nonce_hex)?;
    let candidate = hex::decode(candidate_hmac_hex)?;
    let mut mac = HmacSha256::new_from_slice(&key).map_err(|_| ProtocolError::InvalidKeyLength)?;
    mac.update(&nonce);
    Ok(mac.verify_slice(&candidate).is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pin_generation_and_verification() {
        let pin = generate_pairing_pin();
        assert_eq!(pin.len(), 6);
        assert!(pin.chars().all(|c| c.is_ascii_digit()));
        assert!(verify_pin(&pin, &pin));
        assert!(verify_pin(&pin, &format!("{}-{}", &pin[..3], &pin[3..])));
        assert!(verify_pin(&pin, &format!("{} {}", &pin[..3], &pin[3..])));
        assert!(!verify_pin(&pin, "00000"));
        let wrong = if pin == "123456" { "654321" } else { "123456" };
        assert!(!verify_pin(&pin, wrong));
    }

    #[test]
    fn hmac_challenge_response_round_trip() {
        let token = generate_token_hex();
        let nonce = generate_nonce_hex();
        let mac = compute_auth_hmac_hex(&token, &nonce).expect("compute hmac");
        assert!(verify_auth_hmac(&token, &nonce, &mac).expect("verify ok"));

        let other_token = generate_token_hex();
        assert!(!verify_auth_hmac(&other_token, &nonce, &mac).expect("wrong token"));

        let other_nonce = generate_nonce_hex();
        assert!(!verify_auth_hmac(&token, &other_nonce, &mac).expect("wrong nonce"));
    }
}
