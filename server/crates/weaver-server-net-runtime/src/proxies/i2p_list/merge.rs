// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The operator's own list added to the signed one. Where both have an
//! entry the operator's is used: a source by its host and port, a signer or
//! a name by its name.

use std::collections::{BTreeMap, HashMap, HashSet};
use weaver_i2p_router::{DestHash, Page, SourceId};
use weaver_server_db::persistence::i2p::{
    Bootstrap, NameOrigin, NameTarget, Signer, Source, SourceKind,
};

/// Which list an entry in effect comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListOrigin {
    /// The signed list, built in or updated since.
    BuiltIn,
    /// The operator's own.
    Own,
}

#[derive(Clone)]
pub struct Listed<T> {
    pub entry: T,
    pub origin: ListOrigin,
}

impl<T> Listed<T> {
    fn new(entry: T, origin: ListOrigin) -> Self {
        Self { entry, origin }
    }
}

// One host and port however it is written. An address with neither, which
// no accepted source has, is itself.
fn host(source: &Source) -> (String, Option<u16>) {
    let url = match source.kind {
        SourceKind::Https => reqwest::Url::parse(&source.location).ok(),
        SourceKind::Upload => None,
    };
    match url.as_ref().and_then(|url| url.host_str()) {
        Some(host) => (
            host.trim_end_matches('.').to_owned(),
            url.as_ref().and_then(|url| url.port_or_known_default()),
        ),
        None => (source.location.clone(), None),
    }
}

/// The sources and signers in effect, the operator's first. A source of the
/// operator's that says nothing of who runs it takes the label the signed
/// list has for that host. Ids are given afresh, by position.
pub(super) fn bootstrap(
    signed: Option<&Bootstrap>,
    own: Bootstrap,
) -> (Vec<Listed<Source>>, Vec<Listed<Signer>>) {
    let offered: &[Source] = signed.map_or(&[], |list| &list.sources);
    let labels: HashMap<_, _> = offered
        .iter()
        .filter_map(|source| Some((host(source), source.operator.as_ref()?)))
        .collect();
    let mut held = HashSet::new();
    let mut sources = Vec::with_capacity(own.sources.len() + offered.len());
    for mut source in own.sources {
        let key = host(&source);
        if source.operator.is_none() {
            source.operator = labels.get(&key).map(|label| (*label).clone());
        }
        held.insert(key);
        sources.push(Listed::new(source, ListOrigin::Own));
    }
    sources.extend(
        offered
            .iter()
            .filter(|source| !held.contains(&host(source)))
            .map(|source| Listed::new(source.clone(), ListOrigin::BuiltIn)),
    );
    // An upload is the operator's only source, so it keeps the id its file
    // is stored under.
    for (id, source) in (0..).zip(&mut sources) {
        source.entry.id = SourceId(id);
    }

    let known: HashSet<_> = own.signers.iter().map(|key| key.name.clone()).collect();
    let offered: &[Signer] = signed.map_or(&[], |list| &list.signers);
    let signers = own
        .signers
        .into_iter()
        .map(|signer| Listed::new(signer, ListOrigin::Own))
        .chain(
            offered
                .iter()
                .filter(|signer| !known.contains(&signer.name))
                .map(|signer| Listed::new(signer.clone(), ListOrigin::BuiltIn)),
        )
        .collect();
    (sources, signers)
}

/// The names the router resolves: the signed list's under every stored one.
/// A removed name takes the signed list's away.
pub(super) struct NameTable(BTreeMap<String, DestHash>);

impl NameTable {
    pub(super) fn new(signed: impl Iterator<Item = (String, DestHash)>) -> Self {
        Self(signed.collect())
    }

    pub(super) fn store(&mut self, stored: Vec<(NameTarget, NameOrigin)>) {
        for (NameTarget { name, hash }, origin) in stored {
            match origin {
                NameOrigin::Listed | NameOrigin::Edited | NameOrigin::Operator => {
                    self.0.insert(name, hash);
                }
                NameOrigin::Removed => {
                    self.0.remove(&name);
                }
            }
        }
    }

    pub(super) fn into_entries(self) -> Vec<(String, DestHash)> {
        self.0.into_iter().collect()
    }
}

/// One page of stored entries with the signed list's put in their place in
/// the order. `signed` holds those past the page's cursor that have no
/// stored entry, in order.
pub(super) fn page<T>(
    stored: Page<T>,
    signed: Vec<T>,
    limit: usize,
    name: impl Fn(&T) -> &str,
) -> Page<T> {
    let mut signed = signed.into_iter().peekable();
    let mut rows = Vec::with_capacity(limit.min(stored.rows.len() + signed.len()));
    let mut stored_rows = stored.rows.into_iter().peekable();
    while rows.len() < limit {
        let from_signed = match (stored_rows.peek(), signed.peek()) {
            (Some(held), Some(offered)) => name(offered) < name(held),
            // Past the stored page there may be more stored names, and they
            // come before a signed one that is not reached yet.
            (None, Some(_)) => !stored.more,
            (Some(_), None) => false,
            (None, None) => break,
        };
        let next = if from_signed {
            signed.next()
        } else {
            stored_rows.next()
        };
        match next {
            Some(row) => rows.push(row),
            None => break,
        }
    }
    let more = stored.more || stored_rows.peek().is_some() || signed.peek().is_some();
    Page { rows, more }
}

#[cfg(test)]
#[path = "merge_tests.rs"]
mod tests;
