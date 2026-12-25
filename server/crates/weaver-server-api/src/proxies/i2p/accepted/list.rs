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
use std::{
    collections::{HashMap, HashSet},
    fmt,
    marker::PhantomData,
    sync::OnceLock,
};

use weaver_server_core::i2p_starter::MAX_BYTES;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: u8,
    sources: Bounded<SourceEntry, 32>,
    #[serde(default, rename = "su3Base64", deserialize_with = "upload_text")]
    su3_base64: Option<String>,
    signers: Bounded<Fields<I2pSignerInput>, 32>,
    names: Bounded<Fields<I2pNameInput>, { names::MAX_NAMES }>,
}

// Only an omitted upload selects HTTPS. Reject an explicit null.
fn upload_text<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<String>, D::Error> {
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
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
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
            fn visit_str<E: serde::de::Error>(
                self,
                url: &str,
            ) -> std::result::Result<SourceEntry, E> {
                Ok(SourceEntry {
                    url: url.to_owned(),
                    operator: None,
                })
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<SourceEntry, A::Error> {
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

/// Each built-in source's location and operator label, read once.
fn built_in_operators() -> Result<&'static HashMap<String, String>> {
    static LABELS: OnceLock<HashMap<String, String>> = OnceLock::new();
    if let Some(labels) = LABELS.get() {
        return Ok(labels);
    }
    #[derive(Deserialize)]
    struct Sources {
        sources: Vec<SourceEntry>,
    }
    let list: Sources = weaver_json::from_str(weaver_server_core::i2p_starter::PROPOSED)
        .map_err(|_| crate::auth::internal_error("The built-in I2P list is unreadable"))?;
    let labels = list
        .sources
        .into_iter()
        .filter_map(|entry| Some((entry.url, entry.operator?)))
        .collect();
    Ok(LABELS.get_or_init(|| labels))
}

/// A submitted source that declares no operator takes the label of the same
/// URL in the saved list, else in the built-in list, so an edit that keeps a
/// source keeps who runs it. A source neither list holds stays unlabelled.
pub(in crate::proxies::i2p) fn keep_operators(
    accepted: &mut store::Bootstrap,
    saved: &[(String, String)],
) -> Result<()> {
    let mut known: HashMap<&str, &str> = built_in_operators()?
        .iter()
        .map(|(url, operator)| (url.as_str(), operator.as_str()))
        .collect();
    known.extend(saved.iter().map(|(url, op)| (url.as_str(), op.as_str())));
    for source in &mut accepted.sources {
        if source.kind == store::SourceKind::Https && source.operator.is_none() {
            source.operator = known.get(source.location.as_str()).map(|&op| op.into());
        }
    }
    Ok(())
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
#[graphql(name = "I2pListPreview")]
pub(in crate::proxies::i2p) struct I2pListPreview {
    version: u8,
    /// Lowercase SHA-256 over the submitted UTF-8 text.
    sha256: String,
    sources: Vec<String>,
    su3_sha256: Option<String>,
    signers: Vec<I2pSignerPreview>,
    names: Vec<String>,
    /// What accepting the list would do to each of its names, in list
    /// order. Read from the saved names only when selected.
    name_changes: Vec<I2pListNameChange>,
}

#[derive(SimpleObject)]
#[graphql(name = "I2pListNameChange")]
struct I2pListNameChange {
    name: String,
    change: I2pListNameChangeKind,
}

/// `KEPT_EDITED` and `KEPT_REMOVED` are the operator's: the list does not
/// change them.
#[derive(Clone, Copy, PartialEq, Eq, async_graphql::Enum)]
#[graphql(name = "I2pListNameChangeKind")]
enum I2pListNameChangeKind {
    Add,
    Update,
    Same,
    KeptEdited,
    KeptRemoved,
}

impl From<store::ListNameChange> for I2pListNameChangeKind {
    fn from(change: store::ListNameChange) -> Self {
        match change {
            store::ListNameChange::Added => Self::Add,
            store::ListNameChange::Updated => Self::Update,
            store::ListNameChange::Unchanged => Self::Same,
            store::ListNameChange::KeptEdited => Self::KeptEdited,
            store::ListNameChange::KeptRemoved => Self::KeptRemoved,
        }
    }
}

#[derive(SimpleObject)]
#[graphql(name = "I2pSignerPreview")]
struct I2pSignerPreview {
    name: String,
    /// SHA-256 of the 512-byte public RSA modulus.
    fingerprint_sha256: String,
}

pub(in crate::proxies::i2p) struct Parsed {
    sha256: String,
    accepted: store::Bootstrap,
    names: Vec<store::CheckedName>,
    upload: Option<Vec<u8>>,
}

impl Parsed {
    fn parse(json: &str, now: UnixSeconds) -> Result<Self> {
        if json.len() > MAX_BYTES || !json.trim_start().starts_with('{') {
            return Err(invalid_input(
                "Expected a UTF-8 I2P list object of at most 1 MiB.",
            ));
        }
        let doc: Document = weaver_json::from_str(json).map_err(|_| {
            invalid_input("Expected version, up to 32 HTTPS sources, 32 signers and 1,000 names.")
        })?;
        if doc.version != 1 {
            return Err(invalid_input("Unsupported I2P list version."));
        }
        if doc.sources.0.is_empty() != doc.su3_base64.is_some() || doc.signers.0.is_empty() {
            return Err(invalid_input(
                "Choose HTTPS sources or one SU3 upload and provide trusted SU3 signers.",
            ));
        }
        let upload = doc
            .su3_base64
            .map(|text| {
                const LIMIT: usize = 512 * 1024;
                let invalid = || invalid_input("Provide a Base64 SU3 file of at most 512 KiB.");
                if text.is_empty() || text.len() > LIMIT.div_ceil(3) * 4 {
                    return Err(invalid());
                }
                let bytes = STANDARD.decode(text).map_err(|_| invalid())?;
                if bytes.len() > LIMIT {
                    return Err(invalid());
                }
                Ok(bytes)
            })
            .transpose()?;
        let (sources, operators): (Vec<_>, Vec<_>) = doc
            .sources
            .0
            .into_iter()
            .map(|entry| (entry.url, entry.operator))
            .unzip();
        let accepted = I2pBootstrapInput {
            sources,
            signers: doc.signers.0.into_iter().map(|Fields(v)| v).collect(),
        }
        .with_upload(&operators, now, upload.as_deref())?;
        if let Some(file) = upload.as_ref() {
            let trusted = accepted
                .signers
                .iter()
                .map(|s| s.trusted())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| invalid_input("Invalid SU3 signer."))?;
            weaver_i2p_router::bootstrap::envelope(file, &trusted, now.0)
                .map_err(|_| invalid_input("Check the SU3 file, signer and file age."))?;
        }
        let mut seen = HashSet::new();
        let mut names = Vec::with_capacity(doc.names.0.len());
        for Fields(item) in doc.names.0 {
            let entry = item.entry()?;
            if !seen.insert(entry.name().to_owned()) {
                return Err(invalid_input("Duplicate local I2P name."));
            }
            names.push(entry);
        }
        Ok(Self {
            sha256: hex::encode(Sha256::digest(json.as_bytes())),
            accepted,
            names,
            upload,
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

    pub(in crate::proxies::i2p) fn names(&self) -> &[store::CheckedName] {
        &self.names
    }

    /// `changes`, when read, holds one entry per name in list order.
    pub(in crate::proxies::i2p) fn preview(
        self,
        changes: Option<Vec<store::ListNameChange>>,
    ) -> I2pListPreview {
        let name_changes = match changes {
            Some(changes) => self
                .names
                .iter()
                .zip(changes)
                .map(|(entry, change)| I2pListNameChange {
                    name: entry.name().to_owned(),
                    change: change.into(),
                })
                .collect(),
            None => Vec::new(),
        };
        I2pListPreview {
            name_changes,
            version: 1,
            sha256: self.sha256,
            su3_sha256: self
                .upload
                .map(|_| self.accepted.sources[0].location.clone()),
            sources: self
                .accepted
                .sources
                .into_iter()
                .filter(|s| s.kind == store::SourceKind::Https)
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
            names: self
                .names
                .into_iter()
                .map(|n| n.into_entry().name)
                .collect(),
        }
    }

    pub(in crate::proxies::i2p) fn confirm(
        self,
        sha256: &str,
        trusted: bool,
    ) -> Result<(store::Bootstrap, Vec<store::CheckedName>, Option<Vec<u8>>)> {
        if !trusted || self.sha256 != sha256 {
            return Err(invalid_input(
                "Preview this exact I2P list and confirm that you trust it.",
            ));
        }
        Ok((self.accepted, self.names, self.upload))
    }
}

#[cfg(test)]
#[path = "../../../../../../../engines/weaver-i2p-router/src/bootstrap/fixtures.rs"]
mod fixtures;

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
        let shown = parse(&json).preview(None);
        assert_eq!(shown.names, ["test.i2p"]);
        assert_eq!(shown.sources, ["https://seed.invalid/fetch"]);
        assert_eq!(shown.signers[0].fingerprint_sha256.len(), 64);
        assert!(parse(&json).confirm(&shown.sha256, false).is_err());
        assert!(
            parse(&format!(" {json}"))
                .confirm(&shown.sha256, true)
                .is_err()
        );
        let (accepted, names, upload) = parse(&json).confirm(&shown.sha256, true).unwrap();
        assert!(upload.is_none());
        assert_eq!(accepted.sources.len(), 1);
        assert_eq!(names.len(), 1);
    }

    #[test]
    fn the_preview_says_which_names_the_list_keeps_as_the_operators() {
        let parse = || Parsed::parse(&fixture().to_string(), UnixSeconds(5)).unwrap();
        assert!(parse().preview(None).name_changes.is_empty());
        for (saved, shown) in [
            (store::ListNameChange::Added, I2pListNameChangeKind::Add),
            (
                store::ListNameChange::Updated,
                I2pListNameChangeKind::Update,
            ),
            (
                store::ListNameChange::Unchanged,
                I2pListNameChangeKind::Same,
            ),
            (
                store::ListNameChange::KeptEdited,
                I2pListNameChangeKind::KeptEdited,
            ),
            (
                store::ListNameChange::KeptRemoved,
                I2pListNameChangeKind::KeptRemoved,
            ),
        ] {
            let preview = parse().preview(Some(vec![saved]));
            assert_eq!(preview.name_changes.len(), 1);
            assert_eq!(preview.name_changes[0].name, "test.i2p");
            assert!(preview.name_changes[0].change == shown);
        }
    }

    #[test]
    fn local_upload_is_exclusive_authenticated_and_digest_bound() {
        let mut doc = fixture();
        doc["signers"] = json!([{"name":"fixture", "modulusBase64":fixtures::MODULUS}]);
        doc["su3Base64"] = json!(fixtures::FIRST);
        let now = UnixSeconds(1_745_582_702);
        assert!(Parsed::parse(&doc.to_string(), now).is_err());
        doc["sources"] = json!([]);
        let parsed = || Parsed::parse(&doc.to_string(), now).unwrap();
        let preview = parsed().preview(None);
        assert!(preview.sources.is_empty());
        assert_eq!(preview.su3_sha256.unwrap().len(), 64);
        let (accepted, _, upload) = parsed().confirm(&preview.sha256, true).unwrap();
        assert_eq!(accepted.sources[0].kind, store::SourceKind::Upload);
        assert_eq!(upload.unwrap(), STANDARD.decode(fixtures::FIRST).unwrap());
        doc["su3Base64"] = json!(fixtures::SECOND);
        assert!(
            Parsed::parse(&doc.to_string(), now)
                .unwrap()
                .confirm(&preview.sha256, true)
                .is_err()
        );
        doc["su3Base64"] = json!(STANDARD.encode([0; 1024]));
        assert!(Parsed::parse(&doc.to_string(), now).is_err());
    }

    // The hosts in i2pd's `reseed.urls` default (libi2pd/Config.cpp), less
    // the one it marks as an expired certificate, and the certificates in
    // its contrib/certificates/reseed directory.
    const I2PD_HOSTS: usize = 18;
    const I2PD_SIGNERS: usize = 19;

    #[test]
    fn the_built_in_list_is_i2pds_hosts_and_signers() {
        use weaver_server_core::i2p_starter::PROPOSED;
        let parsed = Parsed::parse(PROPOSED, UnixSeconds(1_800_000_000)).unwrap();
        assert!(parsed.upload.is_none());
        assert_eq!(parsed.names.len(), TRACKERS.len());
        assert_eq!(parsed.accepted.sources.len(), I2PD_HOSTS);
        for source in &parsed.accepted.sources {
            assert_eq!(source.kind, store::SourceKind::Https);
            let url = reqwest::Url::parse(&source.location).unwrap();
            assert_eq!(url.scheme(), "https");
            assert!(
                url.host_str().is_some_and(|host| !host.is_empty()),
                "{}",
                source.location
            );
        }
        // Every built-in source declares who runs it, and the hosts of one
        // operator share the label: i2pd.xyz, skhron.eu and StormyCloud
        // run two each.
        let sources = &parsed.accepted.sources;
        assert!(sources.iter().all(|s| s.operator.is_some()));
        let operator = |host: &str| {
            let source = sources.iter().find(|s| s.location.contains(host));
            source.unwrap().operator.clone()
        };
        assert_eq!(
            operator("reseed-fr.i2pd.xyz"),
            operator("reseed-pl.i2pd.xyz")
        );
        assert_eq!(operator("sto01.i2p-reseed"), operator("waw01.i2p-reseed"));
        assert_eq!(
            operator("reseed.stormycloud.org"),
            operator("reseed2.i2pgit.org")
        );
        let operators: HashSet<_> = sources.iter().map(|s| &s.operator).collect();
        assert_eq!(operators.len(), I2PD_HOSTS - 3);
        assert_eq!(parsed.accepted.signers.len(), I2PD_SIGNERS);
        for signer in &parsed.accepted.signers {
            assert!(signer.trusted().is_ok(), "{}", signer.name);
            assert!(signer.name.contains('@'), "{}", signer.name);
        }
    }

    // The open trackers in i2psnark's KNOWN_OPENTRACKERS (SnarkManager.java)
    // whose destinations Java I2P's installer/resources/hosts.txt lists, with
    // the b32 i2psnark gives; tracker2.postman.i2p is its default by name.
    // tracker.thebland.i2p is left out: its destination signs with P-256.
    const TRACKERS: [(&str, Option<&str>); 8] = [
        ("tracker2.postman.i2p", None),
        (
            "opentracker.dg2.i2p",
            Some("w7tpbzncbcocrqtwwm3nezhnnsw4ozadvi2hmvzdhrqzfxfum7wa"),
        ),
        (
            "psi.i2p",
            Some("avviiexdngd32ccoy4kuckvc3mkf53ycvzbz6vz75vzhv4tbpk5a"),
        ),
        (
            "tracker.crypthost.i2p",
            Some("ri5a27ioqd4vkik72fawbcryglkmwyy4726uu5j3eg6zqh2jswfq"),
        ),
        (
            "opentracker.r4sas.i2p",
            Some("punzipidirfqspstvzpj6gb4tkuykqp6quurj6e23bgxcxhdoe7q"),
        ),
        (
            "opentracker.skank.i2p",
            Some("by7luzwhx733fhc5ug2o75dcaunblq2ztlshzd7qvptaoa73nqua"),
        ),
        (
            "opentracker.simp.i2p",
            Some("wc4sciqgkceddn6twerzkfod6p2npm733p7z3zwsjfzhc4yulita"),
        ),
        (
            "tracker.insulaocculta.i2p",
            Some("2rv2kch37xsn2fqdz6huyevq76njop4inumscnspklh3ufo7mkwa"),
        ),
    ];

    #[test]
    fn the_built_in_names_are_i2psnarks_open_trackers() {
        use weaver_server_core::i2p_starter::PROPOSED;
        let parsed = Parsed::parse(PROPOSED, UnixSeconds(1_800_000_000)).unwrap();
        let budget = weaver_i2p_router::budget::Budget::new(64).unwrap();
        let table = names::Names::new(&budget).unwrap();
        let shipped: Vec<_> = parsed.names.iter().map(|n| n.name()).collect();
        assert_eq!(shipped, TRACKERS.map(|(name, _)| name));
        for (entry, (name, b32)) in parsed.names.iter().zip(TRACKERS) {
            let target = names::destination(entry.address()).unwrap();
            if let Some(b32) = b32 {
                assert_eq!(
                    table.resolve(&format!("{b32}.b32.i2p")),
                    Ok(target),
                    "{name}"
                );
            }
        }
    }

    #[test]
    fn a_name_the_check_refuses_is_invalid_input_with_its_reason() {
        let refusal = |doc: serde_json::Value| {
            let error = Parsed::parse(&doc.to_string(), UnixSeconds(5))
                .err()
                .expect("refused");
            let extensions = error.extensions.expect("extensions");
            let text = |key| match extensions.get(key) {
                Some(async_graphql::Value::String(text)) => text.clone(),
                other => panic!("{key}: {other:?}"),
            };
            (text("code"), text("reason"))
        };
        let mut doc = fixture();
        doc["names"][0]["name"] = json!("tracker.example");
        assert_eq!(
            refusal(doc),
            ("INVALID_INPUT".into(), "I2P_NAME_INVALID".into())
        );
        let mut doc = fixture();
        doc["names"][0]["addressBase64"] = json!(DESTINATION.encode([0; 391]));
        assert_eq!(
            refusal(doc),
            ("INVALID_INPUT".into(), "I2P_DESTINATION_INVALID".into())
        );
    }

    #[test]
    fn a_source_is_a_url_or_a_url_with_its_operator() {
        let mut doc = fixture();
        doc["sources"] = json!([
            "https://seed.invalid/fetch",
            {"url": "https://second.invalid/", "operator": "seed operator"},
        ]);
        let parsed = Parsed::parse(&doc.to_string(), UnixSeconds(0)).unwrap();
        let sources = &parsed.accepted.sources;
        assert_eq!(sources[0].operator, None);
        assert_eq!(sources[1].location, "https://second.invalid/");
        assert_eq!(sources[1].operator.as_deref(), Some("seed operator"));
        assert_eq!(
            parsed.preview(None).sources,
            ["https://seed.invalid/fetch", "https://second.invalid/"]
        );
        for entry in [
            json!({"url": "https://second.invalid/"}),
            json!({"url": "https://second.invalid/", "operator": ""}),
            json!({"url": "https://second.invalid/", "operator": " padded"}),
            json!({"url": "https://second.invalid/", "operator": "x".repeat(65)}),
            json!({"url": "https://second.invalid/", "operator": null}),
            json!({"url": "https://second.invalid/", "operator": "a", "extra": 1}),
            json!(["https://second.invalid/", "a"]),
        ] {
            let mut doc = fixture();
            doc["sources"] = json!([entry]);
            assert!(
                Parsed::parse(&doc.to_string(), UnixSeconds(0)).is_err(),
                "{entry}"
            );
        }
        let twice = fixture().to_string().replace(
            r#"["https://seed.invalid/fetch"]"#,
            r#"[{"url":"https://second.invalid/","operator":"a","operator":"b"}]"#,
        );
        assert!(twice.contains(r#""operator":"a","operator":"b""#));
        assert!(Parsed::parse(&twice, UnixSeconds(0)).is_err());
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
        changed["su3Base64"] = json!(null);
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
