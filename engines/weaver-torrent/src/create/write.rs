// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The bytes of a new torrent file, as libtorrent `create_torrent::generate`
//! writes them: keys in byte order, only the keys that carry something.

use std::collections::BTreeMap;
use std::ops::Range;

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

/// Tracker tiers as libtorrent `create_torrent::add_tracker` keeps them:
/// an empty URL is left out, a URL already listed in any tier is dropped,
/// the first kept, and a tier left empty goes.
pub fn tracker_tiers(tiers: Vec<Vec<String>>) -> Vec<Vec<String>> {
    let mut seen = std::collections::HashSet::new();
    tiers
        .into_iter()
        .map(|tier| {
            tier.into_iter()
                .filter(|url| !url.is_empty() && seen.insert(url.clone()))
                .collect::<Vec<_>>()
        })
        .filter(|tier| !tier.is_empty())
        .collect()
}

/// A torrent's hashes, by the plan's entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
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

/// The torrent file of `plan`, and where its info dict lies in it: what
/// its info hashes are taken over. Written once, into a buffer of its exact
/// size; the hashes are copied straight from `hashes`.
pub fn torrent(plan: &Plan, meta: &TorrentMeta, hashes: &Hashes) -> (Vec<u8>, Range<usize>) {
    let torrent = Torrent::new(plan, meta, hashes);
    let mut size = Count(0);
    torrent.write(&mut size);
    let mut out = Vec::with_capacity(size.0);
    let info = torrent.write(&mut out);
    debug_assert_eq!(out.len(), size.0, "sized as written");
    (out, info)
}

/// Where encoded bytes go: counted, or written.
trait Out {
    fn put(&mut self, bytes: &[u8]);
    fn at(&self) -> usize;

    fn int(&mut self, value: i64) {
        self.put(b"i");
        self.digits(value);
        self.put(b"e");
    }

    fn str(&mut self, bytes: &[u8]) {
        self.len_prefix(bytes.len());
        self.put(bytes);
    }

    /// The `<length>:` a string of `len` bytes starts with.
    fn len_prefix(&mut self, len: usize) {
        self.digits(i64::try_from(len).unwrap_or(i64::MAX));
        self.put(b":");
    }

    fn digits(&mut self, value: i64) {
        let mut buf = [0u8; 20];
        let mut at = buf.len();
        let mut rest = value.unsigned_abs();
        loop {
            at -= 1;
            buf[at] = b'0' + (rest % 10) as u8;
            rest /= 10;
            if rest == 0 {
                break;
            }
        }
        if value < 0 {
            self.put(b"-");
        }
        self.put(&buf[at..]);
    }
}

struct Count(usize);

impl Out for Count {
    fn put(&mut self, bytes: &[u8]) {
        self.0 += bytes.len();
    }

    fn at(&self) -> usize {
        self.0
    }
}

impl Out for Vec<u8> {
    fn put(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }

    fn at(&self) -> usize {
        self.len()
    }
}

/// A folder of the v2 file tree, by name in byte order; a file is a folder
/// holding its leaf under the empty name.
#[derive(Default)]
struct Folder<'a>(BTreeMap<&'a [u8], Node<'a>>);

enum Node<'a> {
    Folder(Folder<'a>),
    /// The plan entry of a file.
    Leaf(usize),
}

/// What a torrent file is written from, its file tree and piece layers in
/// the order they are written.
struct Torrent<'a> {
    plan: &'a Plan,
    meta: &'a TorrentMeta,
    hashes: &'a Hashes,
    tiers: Vec<&'a [String]>,
    tree: Folder<'a>,
    /// Each file's piece layer by its root, in byte order, one per root.
    layers: Vec<(&'a Id32, &'a [Id32])>,
}

impl<'a> Torrent<'a> {
    fn new(plan: &'a Plan, meta: &'a TorrentMeta, hashes: &'a Hashes) -> Self {
        let mut tree = Folder::default();
        let mut layers = Vec::new();
        if plan.format.has_v2() {
            for (i, entry) in plan.entries.iter().enumerate().filter(|(_, e)| !e.pad) {
                let path: Vec<&[u8]> = match plan.single_file {
                    true => vec![plan.name.as_bytes()],
                    false => entry.path.iter().map(String::as_bytes).collect(),
                };
                tree.insert(&path, i);
            }
            for (i, layer) in hashes.layers.iter().enumerate() {
                if let (Some(layer), Some(Some(root))) = (layer, hashes.roots.get(i)) {
                    layers.push((root, layer.as_slice()));
                }
            }
            // The last layer given for a root is the one kept.
            layers.reverse();
            layers.sort_by_key(|(root, _)| root.0);
            layers.dedup_by_key(|(root, _)| root.0);
        }
        Self {
            plan,
            meta,
            hashes,
            tiers: meta
                .trackers
                .iter()
                .filter(|t| !t.is_empty())
                .map(Vec::as_slice)
                .collect(),
            tree,
            layers,
        }
    }

    /// The torrent written to `out`; returns where its info dict lies.
    fn write(&self, out: &mut impl Out) -> Range<usize> {
        let meta = self.meta;
        out.put(b"d");
        if let Some(first) = self.tiers.first().and_then(|t| t.first()) {
            out.str(b"announce");
            out.str(first.as_bytes());
        }
        if self.tiers.iter().map(|t| t.len()).sum::<usize>() > 1 {
            out.str(b"announce-list");
            out.put(b"l");
            for tier in &self.tiers {
                out.put(b"l");
                for url in *tier {
                    out.str(url.as_bytes());
                }
                out.put(b"e");
            }
            out.put(b"e");
        }
        if let Some(comment) = meta.comment.as_deref().filter(|c| !c.is_empty()) {
            out.str(b"comment");
            out.str(comment.as_bytes());
        }
        if let Some(by) = meta.created_by.as_deref().filter(|c| !c.is_empty()) {
            out.str(b"created by");
            out.str(by.as_bytes());
        }
        if let Some(date) = meta.creation_date.filter(|&d| d != 0) {
            out.str(b"creation date");
            out.int(date);
        }
        out.str(b"info");
        let start = out.at();
        self.info(out);
        let info = start..out.at();
        if self.plan.format.has_v2() {
            out.str(b"piece layers");
            out.put(b"d");
            for (root, layer) in &self.layers {
                out.str(&root.0);
                out.len_prefix(layer.len() * 32);
                for hash in *layer {
                    out.put(&hash.0);
                }
            }
            out.put(b"e");
        }
        match meta.web_seeds.as_slice() {
            [] => {}
            [one] => {
                out.str(b"url-list");
                out.str(one.as_bytes());
            }
            many => {
                out.str(b"url-list");
                out.put(b"l");
                for url in many {
                    out.str(url.as_bytes());
                }
                out.put(b"e");
            }
        }
        out.put(b"e");
        info
    }

    fn info(&self, out: &mut impl Out) {
        let (plan, meta) = (self.plan, self.meta);
        out.put(b"d");
        if plan.format.has_v1() && plan.single_file {
            attr(&plan.entries[0], out);
        }
        if plan.format.has_v2() {
            out.str(b"file tree");
            self.folder(&self.tree, out);
        }
        if plan.format.has_v1() {
            if plan.single_file {
                out.str(b"length");
                out.int(plan.entries[0].length as i64);
            } else {
                out.str(b"files");
                out.put(b"l");
                for entry in &plan.entries {
                    out.put(b"d");
                    attr(entry, out);
                    out.str(b"length");
                    out.int(entry.length as i64);
                    out.str(b"path");
                    out.put(b"l");
                    for part in &entry.path {
                        out.str(part.as_bytes());
                    }
                    out.put(b"e");
                    out.put(b"e");
                }
                out.put(b"e");
            }
        }
        if plan.format.has_v2() {
            out.str(b"meta version");
            out.int(2);
        }
        out.str(b"name");
        out.str(plan.name.as_bytes());
        out.str(b"piece length");
        out.int(i64::from(plan.piece_length));
        if plan.format.has_v1() {
            out.str(b"pieces");
            out.str(self.hashes.v1.as_flattened());
        }
        if meta.private {
            out.str(b"private");
            out.int(1);
        }
        if let Some(source) = meta.source.as_deref().filter(|s| !s.is_empty()) {
            out.str(b"source");
            out.str(source.as_bytes());
        }
        if let Some(cert) = meta.ssl_cert.as_deref().filter(|c| !c.is_empty()) {
            out.str(b"ssl-cert");
            out.str(cert);
        }
        out.put(b"e");
    }

    fn folder(&self, folder: &Folder<'_>, out: &mut impl Out) {
        out.put(b"d");
        for (name, node) in &folder.0 {
            out.str(name);
            match node {
                Node::Folder(inner) => self.folder(inner, out),
                Node::Leaf(i) => {
                    out.put(b"d");
                    attr(&self.plan.entries[*i], out);
                    out.str(b"length");
                    out.int(self.plan.entries[*i].length as i64);
                    if let Some(Some(root)) = self.hashes.roots.get(*i) {
                        out.str(b"pieces root");
                        out.str(&root.0);
                    }
                    out.put(b"e");
                }
            }
        }
        out.put(b"e");
    }
}

/// An entry's `attr` key, when it has one: its flags in libtorrent's
/// order (`get_file_attrs`), padding, hidden, executable.
fn attr(entry: &super::plan::Entry, out: &mut impl Out) {
    let flags = [
        (entry.pad, b'p'),
        (entry.attrs.hidden, b'h'),
        (entry.attrs.executable, b'x'),
    ];
    let mut buf = [0u8; 3];
    let mut len = 0;
    for (set, flag) in flags {
        if set {
            buf[len] = flag;
            len += 1;
        }
    }
    if len > 0 {
        out.str(b"attr");
        out.str(&buf[..len]);
    }
}

impl<'a> Folder<'a> {
    /// The file of entry `entry` at `path`: a folder for each part, the
    /// last holding the file's leaf under the empty name.
    fn insert(&mut self, path: &[&'a [u8]], entry: usize) {
        let Some((first, rest)) = path.split_first() else {
            return;
        };
        if rest.is_empty() {
            let mut file = Folder::default();
            file.0.insert(b"", Node::Leaf(entry));
            self.0.insert(first, Node::Folder(file));
            return;
        }
        let node = self
            .0
            .entry(first)
            .or_insert_with(|| Node::Folder(Folder::default()));
        if let Node::Folder(folder) = node {
            folder.insert(rest, entry);
        }
    }
}
