// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_router::UnixSeconds;

fn source(location: &str, operator: Option<&str>) -> Source {
    Source {
        id: SourceId(0),
        kind: SourceKind::Https,
        location: location.into(),
        operator: operator.map(Into::into),
    }
}

fn signer(name: &str, byte: u8) -> Signer {
    Signer {
        name: name.into(),
        modulus: [byte; 512],
        added_at: UnixSeconds(1),
    }
}

fn shown(sources: &[Listed<Source>]) -> Vec<(&str, Option<&str>, ListOrigin)> {
    sources
        .iter()
        .map(|s| {
            (
                s.entry.location.as_str(),
                s.entry.operator.as_deref(),
                s.origin,
            )
        })
        .collect()
}

#[test]
fn the_operators_entry_is_used_where_both_lists_have_one() {
    let signed = Bootstrap {
        sources: vec![
            source("https://one.invalid/", Some("one")),
            source("https://two.invalid/", Some("two")),
            source("https://three.invalid/", Some("three")),
        ],
        signers: vec![signer("shared", 129), signer("signed", 131)],
    };
    let own = Bootstrap {
        sources: vec![
            // The same host, whatever its case, its last dot or its path.
            source("https://TWO.invalid.:443/other", None),
            source("https://one.invalid/", Some("mine")),
            // Another port is another source.
            source("https://three.invalid:8443/", None),
        ],
        signers: vec![signer("shared", 133)],
    };
    let (sources, signers) = bootstrap(Some(&signed), own.clone());
    assert_eq!(
        shown(&sources),
        [
            (
                "https://TWO.invalid.:443/other",
                Some("two"),
                ListOrigin::Own
            ),
            ("https://one.invalid/", Some("mine"), ListOrigin::Own),
            ("https://three.invalid:8443/", None, ListOrigin::Own),
            ("https://three.invalid/", Some("three"), ListOrigin::BuiltIn),
        ]
    );
    let ids: Vec<_> = sources.iter().map(|s| s.entry.id.0).collect();
    assert_eq!(ids, [0, 1, 2, 3]);
    let signers: Vec<_> = signers
        .iter()
        .map(|s| (s.entry.name.as_str(), s.entry.modulus[0], s.origin))
        .collect();
    assert_eq!(
        signers,
        [
            ("shared", 133, ListOrigin::Own),
            ("signed", 131, ListOrigin::BuiltIn)
        ]
    );
    let (sources, signers) = bootstrap(None, own);
    assert!(sources.iter().all(|s| s.origin == ListOrigin::Own));
    assert_eq!((sources.len(), signers.len()), (3, 1));
}

#[test]
fn a_stored_name_is_used_before_the_signed_one_and_a_removed_one_takes_it_away() {
    let hash = |byte| DestHash::new([byte; 32]);
    let signed = ["a.i2p", "b.i2p", "c.i2p"].map(|name| (name.to_owned(), hash(1)));
    let mut table = NameTable::new(signed.into_iter());
    table.store(
        [
            ("b.i2p", NameOrigin::Listed),
            ("c.i2p", NameOrigin::Removed),
            ("d.i2p", NameOrigin::Operator),
            ("e.i2p", NameOrigin::Removed),
        ]
        .map(|(name, origin)| {
            let name = name.to_owned();
            (
                NameTarget {
                    name,
                    hash: hash(2),
                },
                origin,
            )
        })
        .into(),
    );
    assert_eq!(
        table.into_entries(),
        [("a.i2p", 1), ("b.i2p", 2), ("d.i2p", 2)].map(|(name, byte)| (name.into(), hash(byte)))
    );
}

#[test]
fn pages_of_both_lists_are_in_order_and_miss_nothing() {
    let stored = ["b", "d", "e", "h"];
    let signed = ["a", "c", "f", "g", "i"];
    for limit in 1..=10 {
        let mut seen = Vec::new();
        let mut after = "";
        loop {
            let past = |names: &[&'static str]| -> Vec<&'static str> {
                names.iter().copied().filter(|n| *n > after).collect()
            };
            let mut rows = past(&stored);
            let more = rows.len() > limit;
            rows.truncate(limit);
            let page = page(Page { rows, more }, past(&signed), limit, |name| name);
            assert!(page.rows.len() <= limit);
            seen.extend(page.rows);
            if !page.more {
                break;
            }
            after = seen.last().expect("a page with more has a row");
        }
        assert_eq!(
            seen,
            ["a", "b", "c", "d", "e", "f", "g", "h", "i"],
            "{limit}"
        );
    }
}
