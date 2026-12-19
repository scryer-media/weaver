// SPDX-License-Identifier: GPL-3.0-or-later
//! One self-signed P-256 certificate per torrent and route. An outstanding
//! offer retains a cheap clone even after new offers start using a new key.

use std::sync::Arc;

use aws_lc_rs::{
    constant_time, digest, rand,
    signature::{self, KeyPair},
};
use x509_parser::{
    certificate::X509CertificateParser,
    nom::Parser,
    oid_registry::{OID_EC_P256, OID_KEY_TYPE_EC_PUBLIC_KEY},
    time::ASN1Time,
};

use super::Error;

const DAY: i64 = 86_400;

#[derive(Clone)]
pub struct Identity(Arc<Material>);

struct Material {
    key: signature::EcdsaKeyPair,
    certificate: Vec<u8>,
    fingerprint: [u8; 32],
    created: i64,
}

impl Identity {
    pub fn generate(unix_seconds: i64) -> Result<Self, Error> {
        let key = signature::EcdsaKeyPair::generate(&signature::ECDSA_P256_SHA256_ASN1_SIGNING)?;
        let mut serial = [0; 16];
        rand::fill(&mut serial)?;
        // A positive, minimally encoded, non-zero 16-octet INTEGER.
        serial[0] = (serial[0] & 0x7f) | 1;
        let certificate = certificate(&key, &serial, unix_seconds)?;
        let fingerprint = sha256(&certificate);
        Ok(Self(Arc::new(Material {
            key,
            certificate,
            fingerprint,
            created: unix_seconds,
        })))
    }

    pub fn needs_rotation(&self, unix_seconds: i64) -> bool {
        unix_seconds < self.0.created || unix_seconds.saturating_sub(self.0.created) >= 15 * DAY
    }

    pub fn fingerprint(&self) -> [u8; 32] {
        self.0.fingerprint
    }

    pub(super) fn certificate(&self) -> &[u8] {
        &self.0.certificate
    }

    pub(super) fn sign(&self, digest: &digest::Digest) -> Result<signature::Signature, Error> {
        #[cfg(test)]
        let _probe = crate::budget::work::measure(|w| &mut w.sign);
        Ok(self.0.key.sign_digest(digest)?)
    }
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut hash = [0; 32];
    hash.copy_from_slice(digest::digest(&digest::SHA256, bytes).as_ref());
    hash
}

/// The SDP fingerprint authenticates exactly the leaf DER, not a CA or a
/// hostname. Require proof of possession separately in the handshake.
pub(super) struct PeerKey([u8; 65]);

impl PeerKey {
    pub(super) fn pinned(leaf: &[u8], expected: &[u8; 32]) -> Result<Self, Error> {
        constant_time::verify_slices_are_equal(&sha256(leaf), expected)
            .map_err(|_| Error::Fingerprint)?;
        let (rest, cert) = X509CertificateParser::new()
            .with_deep_parse_extensions(false)
            .parse(leaf)
            .map_err(|_| Error::Certificate)?;
        let key = cert.public_key();
        let point = &key.subject_public_key;
        let curve = key
            .algorithm
            .parameters
            .as_ref()
            .and_then(|p| p.as_oid().ok());
        if !rest.is_empty()
            || key.algorithm.algorithm != OID_KEY_TYPE_EC_PUBLIC_KEY
            || curve != Some(OID_EC_P256)
            || point.unused_bits != 0
            || point.data.first() != Some(&4)
        {
            return Err(Error::Certificate);
        }
        Ok(Self(
            point
                .data
                .as_ref()
                .try_into()
                .map_err(|_| Error::Certificate)?,
        ))
    }

    pub(super) fn verify(&self, digest: &digest::Digest, signature: &[u8]) -> Result<(), Error> {
        #[cfg(test)]
        let _probe = crate::budget::work::measure(|w| &mut w.verify);
        signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_ASN1, self.0)
            .verify_digest(digest, signature)
            .map_err(|_| Error::Signature)
    }
}

// These DER builders are used only for the fixed-size local certificate.
fn der(tag: u8, fields: &[&[u8]]) -> Vec<u8> {
    let len = fields.iter().map(|f| f.len()).sum::<usize>();
    let mut bytes = Vec::with_capacity(4 + len);
    bytes.push(tag);
    match len {
        0..=127 => bytes.push(len as u8),
        128..=255 => bytes.extend_from_slice(&[0x81, len as u8]),
        _ => bytes.extend_from_slice(&[0x82, (len >> 8) as u8, len as u8]),
    }
    for f in fields {
        bytes.extend_from_slice(f);
    }
    bytes
}

fn date(seconds: i64) -> Result<Vec<u8>, Error> {
    let time = ASN1Time::from_timestamp(seconds)
        .map_err(|_| Error::Date)?
        .to_datetime();
    let year = time.year();
    if !(1950..=9999).contains(&year) {
        return Err(Error::Date);
    }
    let value = format!(
        "{year:04}{:02}{:02}{:02}{:02}{:02}Z",
        time.month() as u8,
        time.day(),
        time.hour(),
        time.minute(),
        time.second()
    );
    Ok(if year < 2050 {
        der(0x17, &[&value.as_bytes()[2..]])
    } else {
        der(0x18, &[value.as_bytes()])
    })
}

fn certificate(
    key: &signature::EcdsaKeyPair,
    serial: &[u8; 16],
    now: i64,
) -> Result<Vec<u8>, Error> {
    const VERSION_3: &[u8] = &[0xa0, 3, 2, 1, 2];
    const ECDSA_SHA256: &[u8] = &[0x30, 10, 6, 8, 42, 134, 72, 206, 61, 4, 3, 2];
    const P256: &[u8] = &[
        0x30, 19, 6, 7, 42, 134, 72, 206, 61, 2, 1, 6, 8, 42, 134, 72, 206, 61, 3, 1, 7,
    ];
    let cn = der(0x30, &[&[6, 3, 85, 4, 3], &der(0x0c, &[b"WebRTC"])]);
    let name = der(0x30, &[&der(0x31, &[&cn])]);
    // Valid from a day before, for a peer whose clock runs behind ours.
    let start = now.checked_sub(DAY).ok_or(Error::Date)?;
    let expiry = now.checked_add(30 * DAY).ok_or(Error::Date)?;
    let validity = der(0x30, &[&date(start)?, &date(expiry)?]);
    let public = der(0x30, &[P256, &der(3, &[&[0], key.public_key().as_ref()])]);
    let tbs = der(
        0x30,
        &[
            VERSION_3,
            &der(2, &[serial]),
            ECDSA_SHA256,
            &name,
            &validity,
            &name,
            &public,
        ],
    );
    let signature = key.sign_digest(&digest::digest(&digest::SHA256, &tbs))?;
    Ok(der(
        0x30,
        &[&tbs, ECDSA_SHA256, &der(3, &[&[0], signature.as_ref()])],
    ))
}
