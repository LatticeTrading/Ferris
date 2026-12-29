//! Whether a wallet signed what is shared: a `personal_sign` (EIP-191) of a
//! text that names the layout, so that it stands for nothing else. Only the
//! address is kept, never the signature.

use k256::ecdsa::{RecoveryId, Signature, VerifyingKey};
use serde::Deserialize;
use serde_json::value::RawValue;
use sha3::{Digest, Keccak256};

use super::error::LayoutError;

/// How far the time in the text may be from now, ms. Without it a signature
/// somebody got hold of would be good for ever.
const MAX_AGE: u64 = 60 * 60 * 1_000;

/// The member `signed` of what was sent.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    address: String,
    time: i64,
    signature: String,
}

/// What Lattice lets the wallet sign. `name` and `layout` are as they were
/// sent, the name without JSON's escapes.
pub(super) fn message(name: &str, public: bool, layout: &str, time: i64) -> String {
    let listed = if public { "yes" } else { "no" };
    let hash = hex(&keccak(layout.as_bytes()));
    format!(
        "Share this layout on Lattice\n\n\
         Name: {name}\n\
         Listed in Community: {listed}\n\
         Layout: 0x{hash}\n\
         Time: {time}"
    )
}

/// The address that signed, with the capitals of EIP-55.
pub(super) fn signer(
    signed: &RawValue,
    name: &str,
    public: bool,
    layout: &str,
    now: i64,
) -> Result<String, LayoutError> {
    let signed: Signed = serde_json::from_str(signed.get()).map_err(|_| {
        LayoutError::BadSignature("`signed` has an `address`, a `time` and a `signature`")
    })?;
    let address: [u8; 20] = from_hex(&signed.address).ok_or(LayoutError::BadSignature(
        "the address that signed is no address",
    ))?;
    let signature: [u8; 65] =
        from_hex(&signed.signature).ok_or(LayoutError::BadSignature("a signature has 65 bytes"))?;
    if signed.time.abs_diff(now) > MAX_AGE {
        return Err(LayoutError::BadSignature(
            "the layout was signed more than an hour ago, or the clock is wrong",
        ));
    }
    let message = message(name, public, layout, signed.time);
    if recover(&message, &signature) != Some(address) {
        return Err(LayoutError::BadSignature(
            "the signature is not this address's for this layout",
        ));
    }
    Ok(checksummed(&address))
}

fn recover(message: &str, signature: &[u8; 65]) -> Option<[u8; 20]> {
    let (numbers, parity) = signature.split_at(64);
    let parity = match parity[0] {
        parity @ (0 | 1) => parity,
        parity @ (27 | 28) => parity - 27,
        _ => return None,
    };
    let numbers = Signature::from_slice(numbers).ok()?;
    let parity = RecoveryId::from_byte(parity)?;
    let hash =
        keccak(format!("\x19Ethereum Signed Message:\n{}{message}", message.len()).as_bytes());
    // Refuses the signature's twin with the high `s`, as Ethereum does.
    let key = VerifyingKey::recover_from_prehash(&hash, &numbers, parity).ok()?;
    Some(address_of(&key))
}

pub(super) fn address_of(key: &VerifyingKey) -> [u8; 20] {
    // The first byte only says that both coordinates follow.
    let point = key.to_encoded_point(false);
    let hash = keccak(&point.as_bytes()[1..]);
    *hash.last_chunk().expect("32 bytes end with 20")
}

/// EIP-55: a letter is a capital where the hash of the address has a digit of
/// 8 or more.
fn checksummed(address: &[u8; 20]) -> String {
    let small = hex(address);
    let hash = hex(&keccak(small.as_bytes()));
    let letters = small.chars().zip(hash.chars()).map(|(letter, digit)| {
        if digit >= '8' {
            letter.to_ascii_uppercase()
        } else {
            letter
        }
    });
    "0x".chars().chain(letters).collect()
}

pub(super) fn keccak(bytes: &[u8]) -> [u8; 32] {
    Keccak256::digest(bytes).into()
}

pub(super) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

/// `0x` and exactly `N` bytes, in any case.
fn from_hex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digits = text.strip_prefix("0x")?.as_bytes();
    if digits.len() != 2 * N {
        return None;
    }
    let digit = |byte: u8| char::from(byte).to_digit(16).map(|digit| digit as u8);
    let mut bytes = [0; N];
    for (byte, pair) in bytes.iter_mut().zip(digits.chunks(2)) {
        *byte = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(bytes)
}
