// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Whether a torrent's files are ones already held. A candidate is a parsed
// .torrent; a searchee is a complete torrent held here. `lookup` finds the
// searchees that may hold a candidate's files, `matcher` pairs the files by
// path and length alone, and `prover` proves a pairing by hashes before
// anything acts on it. `title` keys a release by its name, for a candidate of
// which no more is known.
//
// Nothing here dials, stores or opens a path: the stored torrents come
// through `lookup::Searchees` and a searchee's bytes through
// `prover::SearcheeFiles`.

pub mod lookup;
pub mod matcher;
pub mod prover;
pub mod title;
pub mod torrent;

#[cfg(test)]
mod tests;
