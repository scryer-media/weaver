// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The bytes of a new torrent file, as libtorrent `create_torrent::generate`
//! writes them: keys in byte order, only the keys that carry something.

use std::collections::BTreeMap;

use super::plan::Plan;
use crate::core::Id32;

/// What a torrent file says beside its files and hashes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TorrentMeta {
    /// Tracker tiers, in order; an empty tier is left out.
    pub trackers: Vec<Vec<String>>,
    pub web_seeds: Vec<String>,
    pub comment: Option<String>,
    pub created_by: Option<String>,
    /// Seconds since the Unix epoch; `None` or 0 leaves the key out.
    pub creation_date: Option<i64>,
    pub private: bool,
    /// The info dict's `source`, which gives a torrent made for one tracker
    /// its own info hash.
    pub source: Option<String>,
    /// The root certificate of an SSL torrent, PEM.
    pub ssl_cert: Option<Vec<u8>>,
}

/// A torrent's hashes, by the plan's entries.
#[derive(Clone, Debug, Default)]
pub struct Hashes {
    /// Every piece's SHA-1, in order; empty for a v2 torrent.
    pub v1: Vec<[u8; 20]>,
    /// Each entry's merkle root; `None` for padding and empty files, and
    /// for every entry of a v1 torrent.
    pub roots: Vec<Option<Id32>>,
    /// Each entry's piece layer; `Some` only for a file of two pieces or
    /// more.
    pub layers: Vec<Option<Vec<Id32>>>,
}

#[derive(Clone)]
enum B {
    Int(i64),
    Str(Vec<u8>),
    List(Vec<B>),
    Dict(BTreeMap<Vec<u8>, B>),
    /// Bytes already encoded.
    Raw(Vec<u8>),
}

impl B {
    fn str(s: impl AsRef<[u8]>) -> Self {
        Self::Str(s.as_ref().to_vec())
    }

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Int(i) => {
                out.push(b'i');
                out.extend_from_slice(i.to_string().as_bytes());
                out.push(b'e');
            }
            Self::Str(s) => {
                out.extend_from_slice(s.len().to_string().as_bytes());
                out.push(b':');
                out.extend_from_slice(s);
            }
            Self::List(items) => {
                out.push(b'l');
                for item in items {
                    item.encode(out);
                }
                out.push(b'e');
            }
            Self::Dict(entries) => {
                out.push(b'd');
                for (key, value) in entries {
                    Self::Str(key.clone()).encode(out);
                    value.encode(out);
                }
                out.push(b'e');
            }
            Self::Raw(bytes) => out.extend_from_slice(bytes),
        }
    }
}

#[derive(Default)]
struct Dict(BTreeMap<Vec<u8>, B>);

impl Dict {
    fn put(&mut self, key: &str, value: B) {
        self.0.insert(key.as_bytes().to_vec(), value);
    }

    fn into_b(self) -> B {
        B::Dict(self.0)
    }
}

/// The torrent's info dict, encoded: what its info hashes are taken over.
pub fn info_bytes(plan: &Plan, meta: &TorrentMeta, hashes: &Hashes) -> Vec<u8> {
    let format = plan.format;
    let mut info = Dict::default();
    if format.has_v2() {
        info.put("file tree", file_tree(plan, hashes));
        info.put("meta version", B::Int(2));
    }
    if format.has_v1() {
        if plan.single_file {
            info.put("length", B::Int(plan.entries[0].length as i64));
        } else {
            let files = plan
                .entries
                .iter()
                .map(|entry| {
                    let mut file = Dict::default();
                    if entry.pad {
                        file.put("attr", B::str("p"));
                    }
                    file.put("length", B::Int(entry.length as i64));
                    file.put("path", B::List(entry.path.iter().map(B::str).collect()));
                    file.into_b()
                })
                .collect();
            info.put("files", B::List(files));
        }
        info.put("pieces", B::Str(hashes.v1.concat()));
    }
    info.put("name", B::str(&plan.name));
    info.put("piece length", B::Int(i64::from(plan.piece_length)));
    if meta.private {
        info.put("private", B::Int(1));
    }
    if let Some(source) = meta.source.as_deref().filter(|s| !s.is_empty()) {
        info.put("source", B::str(source));
    }
    if let Some(cert) = meta.ssl_cert.as_deref().filter(|c| !c.is_empty()) {
        info.put("ssl-cert", B::str(cert));
    }
    let mut out = Vec::new();
    info.into_b().encode(&mut out);
    out
}

/// The v2 `file tree`: a dict per folder, a leaf `{"": {length, pieces
/// root}}` per file, padding left out.
fn file_tree(plan: &Plan, hashes: &Hashes) -> B {
    let mut tree = BTreeMap::new();
    for (i, entry) in plan.entries.iter().enumerate().filter(|(_, e)| !e.pad) {
        let mut leaf = Dict::default();
        leaf.put("length", B::Int(entry.length as i64));
        if let Some(root) = hashes.roots.get(i).copied().flatten() {
            leaf.put("pieces root", B::Str(root.0.to_vec()));
        }
        let mut file = Dict::default();
        file.put("", leaf.into_b());
        let path: Vec<&str> = if plan.single_file {
            vec![plan.name.as_str()]
        } else {
            entry.path.iter().map(String::as_str).collect()
        };
        insert(&mut tree, &path, file.into_b());
    }
    B::Dict(tree)
}

fn insert(tree: &mut BTreeMap<Vec<u8>, B>, path: &[&str], leaf: B) {
    let Some((first, rest)) = path.split_first() else {
        return;
    };
    let key = first.as_bytes().to_vec();
    if rest.is_empty() {
        tree.insert(key, leaf);
        return;
    }
    let node = tree.entry(key).or_insert_with(|| B::Dict(BTreeMap::new()));
    if let B::Dict(node) = node {
        insert(node, rest, leaf);
    }
}

/// The torrent file around `info`, the info dict [`info_bytes`] encoded.
pub fn torrent_bytes(plan: &Plan, meta: &TorrentMeta, hashes: &Hashes, info: Vec<u8>) -> Vec<u8> {
    let mut top = Dict::default();
    let tiers: Vec<&Vec<String>> = meta.trackers.iter().filter(|t| !t.is_empty()).collect();
    let urls = tiers.iter().map(|t| t.len()).sum::<usize>();
    if let Some(first) = tiers.first().and_then(|t| t.first()) {
        top.put("announce", B::str(first));
    }
    if urls > 1 {
        let list = tiers
            .iter()
            .map(|tier| B::List(tier.iter().map(B::str).collect()))
            .collect();
        top.put("announce-list", B::List(list));
    }
    if let Some(comment) = meta.comment.as_deref().filter(|c| !c.is_empty()) {
        top.put("comment", B::str(comment));
    }
    if let Some(by) = meta.created_by.as_deref().filter(|c| !c.is_empty()) {
        top.put("created by", B::str(by));
    }
    if let Some(date) = meta.creation_date.filter(|&d| d != 0) {
        top.put("creation date", B::Int(date));
    }
    top.put("info", B::Raw(info));
    if plan.format.has_v2() {
        let mut layers = BTreeMap::new();
        for (i, layer) in hashes.layers.iter().enumerate() {
            if let (Some(layer), Some(root)) = (layer, hashes.roots.get(i).copied().flatten()) {
                let bytes: Vec<u8> = layer.iter().flat_map(|h| h.0).collect();
                layers.insert(root.0.to_vec(), B::Str(bytes));
            }
        }
        top.put("piece layers", B::Dict(layers));
    }
    match meta.web_seeds.as_slice() {
        [] => {}
        [one] => top.put("url-list", B::str(one)),
        many => top.put("url-list", B::List(many.iter().map(B::str).collect())),
    }
    let mut out = Vec::new();
    top.into_b().encode(&mut out);
    out
}
