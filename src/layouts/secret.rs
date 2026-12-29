//! Random bytes, the keys that remove a layout, and the hash that tells
//! whether an address has opened a layout today.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use super::asker::Asker;

/// SHA-256 of a key. The keys are long and random, so it needs no salt.
pub(super) type Hash = [u8; 32];

/// From the system. Without it there would be neither keys nor codes, and
/// Linux always has it once it runs.
pub(super) fn random<const N: usize>() -> [u8; N] {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).expect("the system gives random bytes");
    bytes
}

/// A new key, 43 characters that a header can carry.
pub(super) fn new_key() -> String {
    URL_SAFE_NO_PAD.encode(random::<32>())
}

pub(super) fn hash(key: &str) -> Hash {
    Sha256::digest(key).into()
}

/// Takes the same time wherever the two differ.
pub(super) fn is_same(one: &Hash, other: &[u8]) -> bool {
    one.ct_eq(other).into()
}

/// Stands for an address that opened `layout`. Without `secret`, which is gone
/// after the day, nobody can try addresses until one fits.
pub(super) fn seen(secret: &[u8], layout: i64, who: &Asker) -> [u8; 16] {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC takes a key of any length");
    mac.update(&layout.to_le_bytes());
    mac.update(&who.0);
    let whole: [u8; 32] = mac.finalize().into_bytes().into();
    *whole.first_chunk().expect("32 bytes begin with 16")
}
