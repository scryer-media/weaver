// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Operator-supplied trust data. The digest binds a confirmation to the
//! exact previewed UTF-8 bytes. It does not authenticate the list author.

use super::*;
use serde::{
    Deserialize, Deserializer,
    de::{MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer},
};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, fmt, marker::PhantomData};

const MAX_BYTES: usize = 1 << 20;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: u8,
    sources: Bounded<String, 32>,
    signers: Bounded<Fields<I2pSignerInput>, 32>,
    names: Bounded<Fields<I2pNameInput>, 1000>,
}

// Struct deserialization can otherwise accept positional JSON arrays too.
struct Fields<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Fields<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Object<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
            type Value = Fields<T>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("JSON object")
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Fields)
            }
        }
        d.deserialize_map(Object::<T>(PhantomData))
    }
}

struct Bounded<T, const N: usize>(Vec<T>);

impl<'de, T: Deserialize<'de>, const N: usize> Deserialize<'de> for Bounded<T, N> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Items<T, const N: usize>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>, const N: usize> Visitor<'de> for Items<T, N> {
            type Value = Bounded<T, N>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "at most {N} entries")
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut items = Vec::new();
                while let Some(item) = seq.next_element()? {
                    if items.len() == N {
                        return Err(serde::de::Error::invalid_length(N + 1, &self));
                    }
                    items.push(item);
                }
                Ok(Bounded(items))
            }
        }
        d.deserialize_seq(Items::<T, N>(PhantomData))
    }
}

#[derive(SimpleObject)]
pub(in crate::proxies::i2p) struct I2pListPreview {
    version: u8,
    /// Lowercase SHA-256 over the submitted UTF-8 text.
    sha256: String,
    sources: Vec<String>,
    signers: Vec<I2pSignerPreview>,
    names: Vec<String>,
}

#[derive(SimpleObject)]
struct I2pSignerPreview {
    name: String,
    /// SHA-256 of the 512-byte public RSA modulus.
    fingerprint_sha256: String,
}

pub(in crate::proxies::i2p) struct Parsed {
    sha256: String,
    accepted: store::Bootstrap,
    names: Vec<store::Name>,
}

impl Parsed {
    fn parse(json: &str, now: UnixSeconds) -> Result<Self> {
        if json.len() > MAX_BYTES || !json.trim_start().starts_with('{') {
            return Err(invalid_input(
                "Expected a UTF-8 I2P list object of at most 1 MiB.",
            ));
        }
        let doc: Document = serde_json::from_str(json).map_err(|_| {
            invalid_input("Expected version, up to 32 HTTPS sources, 32 signers and 1,000 names.")
        })?;
        if doc.version != 1 {
            return Err(invalid_input("Unsupported I2P list version."));
        }
        if doc.sources.0.is_empty() || doc.signers.0.is_empty() {
            return Err(invalid_input(
                "A starter list needs an HTTPS source and a trusted SU3 signer.",
            ));
        }
        let accepted = I2pBootstrapInput {
            sources: doc.sources.0,
            signers: doc.signers.0.into_iter().map(|Fields(v)| v).collect(),
        }
        .accepted(now)?;
        let mut seen = HashSet::new();
        let mut names = Vec::with_capacity(doc.names.0.len());
        for Fields(item) in doc.names.0 {
            let entry = item.entry()?;
            if !seen.insert(entry.name.clone()) {
                return Err(invalid_input("Duplicate local I2P name."));
            }
            names.push(entry);
        }
        Ok(Self {
            sha256: hex::encode(Sha256::digest(json.as_bytes())),
            accepted,
            names,
        })
    }

    pub(in crate::proxies::i2p) async fn read(json: String, now: UnixSeconds) -> Result<Self> {
        if json.len() > MAX_BYTES {
            return Err(invalid_input("I2P list exceeds 1 MiB."));
        }
        tokio::task::spawn_blocking(move || Self::parse(&json, now))
            .await
            .map_err(|_| crate::auth::internal_error("I2P list validation unavailable"))?
    }

    pub(in crate::proxies::i2p) fn preview(self) -> I2pListPreview {
        I2pListPreview {
            version: 1,
            sha256: self.sha256,
            sources: self
                .accepted
                .sources
                .into_iter()
                .map(|s| s.location)
                .collect(),
            signers: self
                .accepted
                .signers
                .into_iter()
                .map(|s| I2pSignerPreview {
                    name: s.name,
                    fingerprint_sha256: hex::encode(Sha256::digest(s.modulus)),
                })
                .collect(),
            names: self.names.into_iter().map(|n| n.name).collect(),
        }
    }

    pub(in crate::proxies::i2p) fn confirm(
        self,
        sha256: &str,
        trusted: bool,
    ) -> Result<(store::Bootstrap, Vec<store::Name>)> {
        if !trusted || self.sha256 != sha256 {
            return Err(invalid_input(
                "Preview this exact I2P list and confirm that you trust it.",
            ));
        }
        Ok((self.accepted, self.names))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fixture() -> serde_json::Value {
        let mut bytes = vec![11; 391];
        bytes[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
        json!({"version":1,"sources":["https://seed.invalid/fetch"],
            "signers":[{"name":"test-key","modulusBase64":STANDARD.encode([129;512])}],
            "names":[{"name":"test.i2p","addressBase64":DESTINATION.encode(bytes)}]})
    }

    #[test]
    fn trust_is_explicit_and_bound_to_the_exact_previewed_bytes() {
        let json = fixture().to_string();
        let parse = |text: &str| Parsed::parse(text, UnixSeconds(5)).unwrap();
        let shown = parse(&json).preview();
        assert_eq!(shown.names, ["test.i2p"]);
        assert_eq!(shown.sources, ["https://seed.invalid/fetch"]);
        assert_eq!(shown.signers[0].fingerprint_sha256.len(), 64);
        assert!(parse(&json).confirm(&shown.sha256, false).is_err());
        assert!(
            parse(&format!(" {json}"))
                .confirm(&shown.sha256, true)
                .is_err()
        );
        let (accepted, names) = parse(&json).confirm(&shown.sha256, true).unwrap();
        assert_eq!(accepted.sources.len(), 1);
        assert_eq!(names.len(), 1);
    }

    #[test]
    fn reject_ambiguous_oversized_or_unsupported_lists() {
        let bad =
            |v: serde_json::Value| assert!(Parsed::parse(&v.to_string(), UnixSeconds(0)).is_err());
        let mut changed = fixture();
        changed["version"] = json!(2);
        bad(changed);
        let mut changed = fixture();
        changed["ignored"] = json!(true);
        bad(changed);
        let mut changed = fixture();
        changed["signers"][0] = json!(["test-key", STANDARD.encode([129; 512])]);
        bad(changed);
        let mut changed = fixture();
        changed["sources"] = json!(vec!["https://seed.invalid/fetch"; 33]);
        bad(changed);
        let mut changed = fixture();
        let mut duplicate = changed["names"][0].clone();
        duplicate["name"] = json!("Test.i2p");
        changed["names"].as_array_mut().unwrap().push(duplicate);
        bad(changed);
        assert!(Parsed::parse(&" ".repeat(MAX_BYTES + 1), UnixSeconds(0)).is_err());
    }
}
