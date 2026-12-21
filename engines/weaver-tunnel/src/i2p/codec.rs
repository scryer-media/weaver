// I2P's encodings of a destination: its base64, its SHA-256 hash, and the
// base32 `.b32.i2p` name of that hash.
use base64::{
    Engine,
    alphabet::Alphabet,
    engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
};

// Standard base64 with `-` for `+` and `~` for `/`, padded with `=`.
const I2P_ALPHABET: Alphabet =
    match Alphabet::new("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-~") {
        Ok(alphabet) => alphabet,
        Err(_) => panic!("the I2P base64 alphabet is 64 distinct symbols"),
    };

const I2P_BASE64: GeneralPurpose = GeneralPurpose::new(
    &I2P_ALPHABET,
    GeneralPurposeConfig::new()
        .with_encode_padding(true)
        .with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Encodes `bytes` in I2P's base64.
pub fn base64_encode(bytes: &[u8]) -> String {
    I2P_BASE64.encode(bytes)
}

/// Decodes I2P's base64, padded or not.
pub fn base64_decode(text: &str) -> Result<Vec<u8>, DestinationError> {
    I2P_BASE64
        .decode(text)
        .map_err(|_| DestinationError::NotBase64)
}

/// Encodes `bytes` as `.b32.i2p` names do: RFC 4648 base32, lowercase, no
/// padding. 32 bytes give 52 characters.
pub fn base32_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut out = String::with_capacity(bytes.len().div_ceil(5) * 8);
    let mut buffer = 0u16;
    let mut bits = 0u32;
    for &byte in bytes {
        buffer = (buffer << 8) | u16::from(byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(char::from(TABLE[usize::from((buffer >> bits) & 0x1f)]));
        }
    }
    if bits > 0 {
        out.push(char::from(
            TABLE[usize::from((buffer << (5 - bits)) & 0x1f)],
        ));
    }
    out
}

/// Decodes a `.b32.i2p` label of exactly 52 characters into the 32-byte
/// hash it names. Upper case is read as lower case.
pub fn base32_decode_hash(label: &str) -> Option<[u8; 32]> {
    if label.len() != 52 {
        return None;
    }
    let mut out = [0u8; 32];
    let mut buffer = 0u64;
    let mut bits = 0u32;
    let mut at = 0;
    for byte in label.bytes() {
        let value = match byte.to_ascii_lowercase() {
            c @ b'a'..=b'z' => c - b'a',
            c @ b'2'..=b'7' => c - b'2' + 26,
            _ => return None,
        };
        buffer = (buffer << 5) | u64::from(value);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            if at < out.len() {
                out[at] = (buffer >> bits) as u8;
                at += 1;
            }
        }
    }
    // 52 characters carry 260 bits: the 4 left over must be zero.
    (at == out.len() && buffer & ((1 << bits) - 1) == 0).then_some(out)
}

/// SHA-256, from aws-lc-rs through the rustls provider this crate already
/// links.
pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    let suite = tokio_rustls::rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256;
    let hash = suite
        .tls13()
        .expect("a TLS 1.3 cipher suite")
        .common
        .hash_provider
        .hash(bytes);
    hash.as_ref().try_into().expect("SHA-256 is 32 bytes long")
}

// `N` bytes from aws-lc-rs's secure random source, through the same
// provider.
pub(crate) fn random_bytes<const N: usize>() -> [u8; N] {
    let mut bytes = [0u8; N];
    tokio_rustls::rustls::crypto::aws_lc_rs::default_provider()
        .secure_random
        .fill(&mut bytes)
        .expect("the system random source answers");
    bytes
}

/// Why text is not an I2P destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DestinationError {
    #[error("not I2P base64")]
    NotBase64,
    #[error("not an I2P destination")]
    Malformed,
}

// The public keys a destination opens with, before its certificate.
const KEYS_LEN: usize = 384;

/// An I2P destination: the public keys and certificate a peer is reached
/// by, held as the I2P base64 the SAM bridge speaks.
///
/// Built only from text that decodes to a well-formed destination: 384
/// bytes of keys, then a certificate whose length field covers the rest
/// exactly, as libtorrent's `valid_i2p_destination` checks.
#[derive(Clone, PartialEq, Eq)]
pub struct Destination {
    base64: String,
    hash: DestinationHash,
}

impl Destination {
    /// Reads a destination from I2P base64.
    pub fn from_base64(text: &str) -> Result<Self, DestinationError> {
        Self::from_bytes(&base64_decode(text)?)
    }

    /// A destination from its binary form. Its base64 is always the
    /// padded form, whatever form it was read from.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, DestinationError> {
        let Some(&[_, high, low]) = bytes.get(KEYS_LEN..KEYS_LEN + 3) else {
            return Err(DestinationError::Malformed);
        };
        let certificate = usize::from(u16::from_be_bytes([high, low]));
        if bytes.len() != KEYS_LEN + 3 + certificate {
            return Err(DestinationError::Malformed);
        }
        Ok(Self {
            base64: base64_encode(bytes),
            hash: DestinationHash(sha256(bytes)),
        })
    }

    /// The destination in I2P base64.
    pub fn as_base64(&self) -> &str {
        &self.base64
    }

    /// The SHA-256 of the destination's bytes: what its `.b32.i2p` name
    /// encodes and what I2P trackers list in compact peer lists.
    pub fn hash(&self) -> DestinationHash {
        self.hash
    }
}

// A destination is not secret, but it is long; logs name its hash's start.
impl std::fmt::Debug for Destination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Destination({:?})", self.hash)
    }
}

/// The SHA-256 of a destination's bytes.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct DestinationHash(pub [u8; 32]);

impl DestinationHash {
    /// The `<52 base32 characters>.b32.i2p` name of the destination.
    pub fn b32_host(&self) -> String {
        format!("{}.b32.i2p", base32_encode(&self.0))
    }

    /// The hash a `.b32.i2p` name stands for, when it is one of 52
    /// characters.
    pub fn from_b32_host(host: &str) -> Option<Self> {
        let label = strip_suffix_ignore_case(host, ".b32.i2p")?;
        base32_decode_hash(label).map(Self)
    }
}

// Enough of the name to tell sessions apart in a log line.
impl std::fmt::Debug for DestinationHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let b32 = base32_encode(&self.0);
        write!(f, "{}….b32.i2p", &b32[..8])
    }
}

pub(crate) fn strip_suffix_ignore_case<'a>(text: &'a str, suffix: &str) -> Option<&'a str> {
    let split = text.len().checked_sub(suffix.len())?;
    let (head, tail) = (text.get(..split)?, text.get(split..)?);
    tail.eq_ignore_ascii_case(suffix).then_some(head)
}
