//! Cryptographic token, nonce, pairing PIN, and HMAC-SHA256 authentication helpers.

use hmac::{
    Hmac,
    KeyInit,
    Mac,
};
use rand::RngExt;
use sha2::Sha256;
use subtle::ConstantTimeEq;

use crate::error::ProtocolError;
use crate::types::AuthToken;

type HmacSha256 = Hmac<Sha256>;

/// Generates a 256-bit cryptographically random hex-encoded [`AuthToken`].
#[must_use]
pub fn generate_token() -> AuthToken {
    let mut bytes = [0_u8; 32];
    rand::rng().fill(&mut bytes);
    AuthToken::new(hex::encode(bytes))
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

fn extract_pin_digits(input: &str) -> Option<[u8; 6]> {
    let mut digits = [0_u8; 6];
    let mut count = 0_usize;
    for byte in input.bytes() {
        if byte.is_ascii_digit() {
            if count == digits.len() {
                return None;
            }
            digits[count] = byte;
            count += 1;
        }
    }
    (count == digits.len()).then_some(digits)
}

/// Compares a submitted PIN against the active pairing PIN in constant time.
///
/// Spaces and dashes in user input (e.g. `"123-456"` or `"123 456"`) are ignored.
#[must_use]
pub fn verify_pin(expected: &str, candidate: &str) -> bool {
    let (Some(expected_digits), Some(candidate_digits)) =
        (extract_pin_digits(expected), extract_pin_digits(candidate))
    else {
        return false;
    };
    expected_digits.ct_eq(&candidate_digits).into()
}

fn init_hmac(token: &AuthToken, nonce_hex: &str) -> Result<HmacSha256, ProtocolError> {
    let key = hex::decode(token.as_str())?;
    let nonce = hex::decode(nonce_hex)?;
    let mut mac = HmacSha256::new_from_slice(&key).map_err(|_| ProtocolError::InvalidKeyLength)?;
    mac.update(&nonce);
    Ok(mac)
}

/// Computes `hex(HMAC-SHA256(key = token, msg = nonce))` for challenge-response auth.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidHex`] if `token` or `nonce_hex` is not valid hex, or
/// [`ProtocolError::InvalidKeyLength`] if the HMAC primitive rejects the key.
pub fn compute_auth_hmac_hex(token: &AuthToken, nonce_hex: &str) -> Result<String, ProtocolError> {
    let mac = init_hmac(token, nonce_hex)?;
    Ok(hex::encode(mac.finalize().into_bytes()))
}

/// Verifies a client's challenge-response HMAC in constant time.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidHex`] if `token`, `nonce_hex`, or `candidate_hmac_hex` is not
/// valid hex, or [`ProtocolError::InvalidKeyLength`] if the HMAC primitive rejects the key.
pub fn verify_auth_hmac(
    token: &AuthToken,
    nonce_hex: &str,
    candidate_hmac_hex: &str,
) -> Result<bool, ProtocolError> {
    let mac = init_hmac(token, nonce_hex)?;
    let candidate = hex::decode(candidate_hmac_hex)?;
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
        assert!(!verify_pin(&pin, "0000000"));
        let wrong = if pin == "123456" { "654321" } else { "123456" };
        assert!(!verify_pin(&pin, wrong));
    }

    #[test]
    fn hmac_challenge_response_round_trip() {
        let token = generate_token();
        assert_eq!(format!("{token:?}"), "[redacted]");
        let nonce = generate_nonce_hex();
        let mac = compute_auth_hmac_hex(&token, &nonce).expect("compute hmac");
        assert!(verify_auth_hmac(&token, &nonce, &mac).expect("verify ok"));

        let other_token = generate_token();
        assert!(!verify_auth_hmac(&other_token, &nonce, &mac).expect("wrong token"));

        let other_nonce = generate_nonce_hex();
        assert!(!verify_auth_hmac(&token, &other_nonce, &mac).expect("wrong nonce"));
    }
}
