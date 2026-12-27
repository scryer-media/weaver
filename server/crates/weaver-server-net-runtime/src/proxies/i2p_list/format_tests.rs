// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use serde_json::{Value, json};

// The router's own tests use all of them.
#[allow(dead_code)]
#[path = "../../../../../../engines/weaver-i2p-router/src/bootstrap/fixtures.rs"]
mod fixtures;

/// When the SU3 fixtures are in date.
const SIGNED_AT: UnixSeconds = UnixSeconds(1_745_582_702);

fn fixture() -> Value {
    let mut address = vec![11; 391];
    address[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    json!({"version": 1, "sources": ["https://seed.invalid/fetch"],
        "signers": [{"name": "test-key", "modulusBase64": STANDARD.encode([129; 512])}],
        "names": [{"name": "test.i2p", "addressBase64": names::BASE64.encode(address)}]})
}

fn with(field: &str, value: Value) -> Value {
    let mut doc = fixture();
    doc[field] = value;
    doc
}

fn parse(doc: &Value) -> Result<List, ListFault> {
    List::parse(doc.to_string().as_bytes(), SIGNED_AT)
}

fn fault(doc: &Value) -> ListFault {
    parse(doc).err().unwrap_or_else(|| panic!("taken: {doc}"))
}

#[test]
fn a_list_is_its_sources_signers_and_names() {
    let list = parse(&fixture()).unwrap();
    assert_eq!(list.bootstrap.sources.len(), 1);
    assert_eq!(
        list.bootstrap.sources[0].location,
        "https://seed.invalid/fetch"
    );
    assert_eq!(list.bootstrap.signers[0].name, "test-key");
    assert_eq!(list.bootstrap.signers[0].added_at, SIGNED_AT);
    assert_eq!(list.names[0].name(), "test.i2p");
    assert!(list.upload.is_none());
}

#[test]
fn each_fault_of_a_list_has_its_cause() {
    let modulus = STANDARD.encode([129; 512]);
    let signer = json!({"name": "test-key", "modulusBase64": modulus});
    let name = fixture()["names"][0].clone();
    let mut again = name.clone();
    again["name"] = json!("Test.i2p");
    let mut foreign = name.clone();
    foreign["name"] = json!("tracker.example");
    let mut short = name.clone();
    short["addressBase64"] = json!(names::BASE64.encode([0; 391]));
    for (doc, cause) in [
        (with("version", json!(2)), ListFault::Version),
        (with("ignored", json!(true)), ListFault::Malformed),
        (with("su3Base64", json!(null)), ListFault::Malformed),
        (
            with("signers", json!([["test-key", modulus]])),
            ListFault::Malformed,
        ),
        (
            with("sources", json!(vec!["https://seed.invalid/"; 33])),
            ListFault::Malformed,
        ),
        (with("sources", json!([])), ListFault::Incomplete),
        (with("signers", json!([])), ListFault::Incomplete),
        (
            with("signers", json!([{"name": "a", "modulusBase64": "AAAA"}])),
            ListFault::Signer,
        ),
        (with("signers", json!([signer, signer])), ListFault::Signer),
        (
            with(
                "sources",
                json!(["https://a.invalid/", "https://a.invalid/"]),
            ),
            ListFault::Source,
        ),
        (with("names", json!([name, again])), ListFault::NameRepeated),
        (
            with("names", json!([foreign])),
            ListFault::Name(NameRefusal::Name),
        ),
        (
            with("names", json!([short])),
            ListFault::Name(NameRefusal::Destination),
        ),
    ] {
        assert_eq!(fault(&doc), cause, "{doc}");
    }
    let list = |json: &[u8]| List::parse(json, SIGNED_AT).err();
    assert_eq!(
        list(&vec![b' '; MAX_LIST_BYTES + 1]),
        Some(ListFault::TooLarge)
    );
    assert_eq!(list(b"\xff"), Some(ListFault::Malformed));
    assert_eq!(list(b"[1,[],[],[]]"), Some(ListFault::Malformed));
}

#[test]
fn a_source_is_a_plain_https_address() {
    for url in [
        "http://seed.invalid/",
        "https://user@seed.invalid/",
        "https://seed.invalid/?x=1",
        "https://seed.invalid/#x",
        "seed.invalid",
        "",
    ] {
        assert_eq!(
            fault(&with("sources", json!([url]))),
            ListFault::Source,
            "{url}"
        );
    }
}

#[test]
fn a_source_is_a_url_or_a_url_with_its_operator() {
    let list = parse(&with(
        "sources",
        json!([
            "https://seed.invalid/fetch",
            {"url": "https://second.invalid/", "operator": "seed operator"},
        ]),
    ))
    .unwrap();
    let sources = &list.bootstrap.sources;
    assert_eq!(sources[0].operator, None);
    assert_eq!(sources[1].location, "https://second.invalid/");
    assert_eq!(sources[1].operator.as_deref(), Some("seed operator"));
    for (entry, cause) in [
        (json!({"url": "https://a.invalid/"}), ListFault::Malformed),
        (
            json!({"url": "https://a.invalid/", "operator": null}),
            ListFault::Malformed,
        ),
        (
            json!({"url": "https://a.invalid/", "operator": "a", "extra": 1}),
            ListFault::Malformed,
        ),
        (json!(["https://a.invalid/", "a"]), ListFault::Malformed),
        (
            json!({"url": "https://a.invalid/", "operator": ""}),
            ListFault::Source,
        ),
        (
            json!({"url": "https://a.invalid/", "operator": " padded"}),
            ListFault::Source,
        ),
        (
            json!({"url": "https://a.invalid/", "operator": "x".repeat(65)}),
            ListFault::Source,
        ),
    ] {
        assert_eq!(fault(&with("sources", json!([entry]))), cause, "{entry}");
    }
    let twice = fixture().to_string().replace(
        r#"["https://seed.invalid/fetch"]"#,
        r#"[{"url":"https://second.invalid/","operator":"a","operator":"b"}]"#,
    );
    assert!(twice.contains(r#""operator":"a","operator":"b""#));
    assert!(List::parse(twice.as_bytes(), SIGNED_AT).is_err());
}

#[test]
fn an_su3_file_is_the_only_source_and_one_of_the_signers_signed_it() {
    let mut doc = with(
        "signers",
        json!([{"name": "fixture", "modulusBase64": fixtures::MODULUS}]),
    );
    doc["su3Base64"] = json!(fixtures::FIRST);
    assert_eq!(fault(&doc), ListFault::Incomplete);
    doc["sources"] = json!([]);
    let list = parse(&doc).unwrap();
    assert_eq!(list.bootstrap.sources.len(), 1);
    assert_eq!(list.bootstrap.sources[0].kind, SourceKind::Upload);
    assert_eq!(
        list.upload.unwrap(),
        STANDARD.decode(fixtures::FIRST).unwrap()
    );
    let late = UnixSeconds(SIGNED_AT.0 + 10 * 365 * 24 * 60 * 60);
    assert_eq!(
        List::parse(doc.to_string().as_bytes(), late).err(),
        Some(ListFault::UploadUnsigned)
    );
    doc["su3Base64"] = json!(STANDARD.encode([0; 1024]));
    assert_eq!(fault(&doc), ListFault::UploadUnsigned);
    doc["su3Base64"] = json!("");
    assert_eq!(fault(&doc), ListFault::Upload);
    doc["su3Base64"] = json!("A".repeat(MAX_UPLOAD_BYTES.div_ceil(3) * 4 + 4));
    assert_eq!(fault(&doc), ListFault::Upload);
}

// The b32 i2psnark gives for each open tracker it knows (SnarkManager.java).
const KNOWN_TRACKERS: [(&str, &str); 7] = [
    (
        "opentracker.dg2.i2p",
        "w7tpbzncbcocrqtwwm3nezhnnsw4ozadvi2hmvzdhrqzfxfum7wa",
    ),
    (
        "psi.i2p",
        "avviiexdngd32ccoy4kuckvc3mkf53ycvzbz6vz75vzhv4tbpk5a",
    ),
    (
        "tracker.crypthost.i2p",
        "ri5a27ioqd4vkik72fawbcryglkmwyy4726uu5j3eg6zqh2jswfq",
    ),
    (
        "opentracker.r4sas.i2p",
        "punzipidirfqspstvzpj6gb4tkuykqp6quurj6e23bgxcxhdoe7q",
    ),
    (
        "opentracker.skank.i2p",
        "by7luzwhx733fhc5ug2o75dcaunblq2ztlshzd7qvptaoa73nqua",
    ),
    (
        "opentracker.simp.i2p",
        "wc4sciqgkceddn6twerzkfod6p2npm733p7z3zwsjfzhc4yulita",
    ),
    (
        "tracker.insulaocculta.i2p",
        "2rv2kch37xsn2fqdz6huyevq76njop4inumscnspklh3ufo7mkwa",
    ),
];

// The signed list is data that changes with each release, so this holds what
// every one must be, and no count.
#[test]
fn the_built_in_list_is_usable_as_it_is() {
    let list = List::parse(super::super::BUILT_IN.as_bytes(), SIGNED_AT).unwrap();
    assert!(list.upload.is_none());
    for source in &list.bootstrap.sources {
        assert_eq!(source.kind, SourceKind::Https);
        assert!(source.operator.is_some(), "{}", source.location);
    }
    let budget = weaver_i2p_router::budget::Budget::new(64).unwrap();
    let table = names::Names::new(&budget).unwrap();
    for entry in &list.names {
        let known = KNOWN_TRACKERS
            .iter()
            .find(|(name, _)| *name == entry.name());
        if let Some((name, b32)) = known {
            assert_eq!(
                table.resolve(&format!("{b32}.b32.i2p")),
                Ok(names::destination(entry.address()).unwrap()),
                "{name}"
            );
        }
    }
}
