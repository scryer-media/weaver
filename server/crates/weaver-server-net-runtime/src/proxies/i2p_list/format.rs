// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The v1 starter list format, for a signed list and the operator's own
//! file alike. A list is bounded before it is parsed.

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{
    Deserialize, Deserializer,
    de::{MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer},
};
use std::{collections::HashSet, fmt, marker::PhantomData};
use weaver_i2p_router::{SourceId, UnixSeconds, bootstrap, names};
use weaver_server_db::persistence::i2p::{
    Bootstrap, CheckedName, MAX_LIST_BYTES, Name, NameRefusal, Signer, Source, SourceKind,
};

/// The most sources a list may have, and the most signers.
pub const MAX_ENTRIES: usize = 32;
const MAX_UPLOAD_BYTES: usize = 512 * 1024;
/// A destination with a certificate, in I2P Base64.
const MAX_ADDRESS_TEXT: usize = 524;

/// Why a file is not a list that can be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListFault {
    TooLarge,
    /// Not UTF-8, not a JSON object, or not the fields of a list within
    /// their bounds.
    Malformed,
    Version,
    /// Neither HTTPS sources nor an SU3 file, or both, or no signer. Names
    /// alone need none of them.
    Incomplete,
    /// A signer that is not a name and an RSA-4096 public key, or is there
    /// twice.
    Signer,
    /// A source that is not a plain HTTPS address, or is there twice.
    Source,
    /// The SU3 file is not Base64 of at most 512 KiB.
    Upload,
    /// No signer of the list signed the SU3 file, or it is out of date.
    UploadUnsigned,
    Name(NameRefusal),
    NameRepeated,
}

/// What a list says.
pub struct List {
    pub bootstrap: Bootstrap,
    pub names: Vec<CheckedName>,
    /// The SU3 file an upload source is.
    pub upload: Option<Vec<u8>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: u8,
    sources: Bounded<SourceEntry, MAX_ENTRIES>,
    #[serde(default, rename = "su3Base64", deserialize_with = "upload_text")]
    su3_base64: Option<String>,
    signers: Bounded<Fields<SignerEntry>, MAX_ENTRIES>,
    names: Bounded<Fields<NameEntry>, { names::MAX_NAMES }>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SignerEntry {
    name: String,
    /// RSA-4096 public modulus in standard padded Base64.
    modulus_base64: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NameEntry {
    name: String,
    /// Complete destination in I2P Base64.
    address_base64: String,
}

// Only an omitted upload selects HTTPS. Reject an explicit null.
fn upload_text<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

/// A source is its HTTPS URL, or an object with `url` and `operator`, the
/// label of who runs it. Sources that name one operator count as one; a
/// source that names none counts as its own.
struct SourceEntry {
    url: String,
    operator: Option<String>,
}

impl<'de> Deserialize<'de> for SourceEntry {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Labelled {
            url: String,
            operator: String,
        }
        struct Entry;
        impl<'de> Visitor<'de> for Entry {
            type Value = SourceEntry;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an HTTPS URL, or an object with url and operator")
            }
            fn visit_str<E: serde::de::Error>(self, url: &str) -> Result<SourceEntry, E> {
                Ok(SourceEntry {
                    url: url.to_owned(),
                    operator: None,
                })
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<SourceEntry, A::Error> {
                let Labelled { url, operator } =
                    Labelled::deserialize(MapAccessDeserializer::new(map))?;
                Ok(SourceEntry {
                    url,
                    operator: Some(operator),
                })
            }
        }
        d.deserialize_any(Entry)
    }
}

// Struct deserialization can otherwise accept positional JSON arrays too.
pub(super) struct Fields<T>(pub(super) T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Fields<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Object<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
            type Value = Fields<T>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("JSON object")
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Fields)
            }
        }
        d.deserialize_map(Object::<T>(PhantomData))
    }
}

pub(super) struct Bounded<T, const N: usize>(pub(super) Vec<T>);

impl<'de, T: Deserialize<'de>, const N: usize> Deserialize<'de> for Bounded<T, N> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Items<T, const N: usize>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>, const N: usize> Visitor<'de> for Items<T, N> {
            type Value = Bounded<T, N>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "at most {N} entries")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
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

impl SignerEntry {
    fn read(self, added_at: UnixSeconds) -> Result<Signer, ListFault> {
        let mut modulus = [0; 512];
        if self.modulus_base64.len() != 684
            || STANDARD
                .decode_slice(self.modulus_base64, &mut modulus)
                .ok()
                != Some(modulus.len())
        {
            return Err(ListFault::Signer);
        }
        let signer = Signer {
            name: self.name,
            modulus,
            added_at,
        };
        signer.trusted().map_err(|_| ListFault::Signer)?;
        Ok(signer)
    }
}

/// A name and its destination in I2P Base64, checked: a list's entry or one
/// the operator types.
pub fn name_entry(name: String, address_base64: &str) -> Result<CheckedName, NameRefusal> {
    // The name first, so an entry wrong twice says so of its name.
    let name = weaver_server_db::persistence::i2p::canonical(&name)?;
    if address_base64.len() > MAX_ADDRESS_TEXT {
        return Err(NameRefusal::Destination);
    }
    let address = names::BASE64
        .decode(address_base64)
        .map_err(|_| NameRefusal::Destination)?;
    Name { name, address }.check()
}

impl List {
    /// `now` dates the signers and is what an SU3 file's age is held to.
    pub fn parse(json: &[u8], now: UnixSeconds) -> Result<Self, ListFault> {
        if json.len() > MAX_LIST_BYTES {
            return Err(ListFault::TooLarge);
        }
        let json = std::str::from_utf8(json).map_err(|_| ListFault::Malformed)?;
        if !json.trim_start().starts_with('{') {
            return Err(ListFault::Malformed);
        }
        let doc: Document = weaver_json::from_str(json).map_err(|_| ListFault::Malformed)?;
        if doc.version != 1 {
            return Err(ListFault::Version);
        }
        let names_alone = doc.sources.0.is_empty()
            && doc.su3_base64.is_none()
            && doc.signers.0.is_empty()
            && !doc.names.0.is_empty();
        if !names_alone
            && (doc.sources.0.is_empty() != doc.su3_base64.is_some() || doc.signers.0.is_empty())
        {
            return Err(ListFault::Incomplete);
        }
        let mut seen = HashSet::new();
        let mut signers = Vec::with_capacity(doc.signers.0.len());
        for Fields(entry) in doc.signers.0 {
            let signer = entry.read(now)?;
            if !seen.insert(signer.name.clone()) {
                return Err(ListFault::Signer);
            }
            signers.push(signer);
        }
        let upload = doc.su3_base64.map(|text| upload(&text)).transpose()?;
        let sources = match &upload {
            Some(file) => {
                let trusted: Vec<bootstrap::Signer> = signers
                    .iter()
                    .map(Signer::trusted)
                    .collect::<Result<_, _>>()
                    .map_err(|_| ListFault::Signer)?;
                bootstrap::envelope(file, &trusted, now.0)
                    .map_err(|_| ListFault::UploadUnsigned)?;
                vec![Source::upload(file)]
            }
            None => (0..)
                .zip(doc.sources.0)
                .map(|(position, entry)| Source {
                    id: SourceId(position),
                    kind: SourceKind::Https,
                    location: entry.url,
                    operator: entry.operator,
                })
                .collect(),
        };
        let bootstrap = Bootstrap { sources, signers };
        // The signers passed already, so what is left to refuse is a source.
        bootstrap.validate().map_err(|_| ListFault::Source)?;
        let mut seen = HashSet::new();
        let mut names = Vec::with_capacity(doc.names.0.len());
        for Fields(entry) in doc.names.0 {
            let entry = name_entry(entry.name, &entry.address_base64).map_err(ListFault::Name)?;
            if !seen.insert(entry.name().to_owned()) {
                return Err(ListFault::NameRepeated);
            }
            names.push(entry);
        }
        Ok(Self {
            bootstrap,
            names,
            upload,
        })
    }
}

fn upload(text: &str) -> Result<Vec<u8>, ListFault> {
    if text.is_empty() || text.len() > MAX_UPLOAD_BYTES.div_ceil(3) * 4 {
        return Err(ListFault::Upload);
    }
    let bytes = STANDARD.decode(text).map_err(|_| ListFault::Upload)?;
    if bytes.is_empty() || bytes.len() > MAX_UPLOAD_BYTES {
        return Err(ListFault::Upload);
    }
    Ok(bytes)
}

#[cfg(test)]
#[path = "format_tests.rs"]
mod tests;
