// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Passwords. An encrypted end header proves a password by parsing; a plain
// header over encrypted folders proves it by one file's checksum, since a
// 7z folder carries no password check of its own. The file is the smallest
// one with a checksum, so the proof costs the fewest bytes; its cipher
// blocks are kept, with the block before them as their seed, until a
// candidate deciphers them into the checksum the header wrote. With no such
// file the first candidate left is admitted unproven, on trial: a file whose
// checksum fails on bytes the tree verified condemns it, every folder it
// keyed asks for its bytes again, and they open under the next candidate as
// they come back. A checksum that fails on bytes not verified is damage, as
// under a proved candidate: repair runs first, and the trial goes on over
// the repaired bytes. Every candidate condemned leaves the store asking.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use sevenz_turbo::AesProperties;
use weaver_graph::{ByteRange, Emit, Evidenced, MemberId, Why};
use zeroize::Zeroizing;

use super::header::{self, Start};
use super::map::Map;
use super::{FILE, Lock, SevenZipStore};
use crate::crypt::{self, BLOCK, Cbc, Padding};
use crate::grid::crc32;
use crate::keys::{Derived, Tuple};

// The largest file a password is proved against. Its cipher bytes are kept
// until a candidate is proved, on top of whatever the owner holds.
pub(super) const PROOF_CAP: u64 = 4 * 1024 * 1024;

const FOLDER_TAG: &str = "7z-aes";

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub(super) struct Proof {
    folder: usize,
    entry: usize,
    // The file's cipher blocks in container coordinates, from its seed.
    pub(super) range: ByteRange,
    // Whether the range starts with the seed block, or the folder's IV seeds it.
    seeded: bool,
}

impl Proof {
    // Whether it names a file of this map, as a restored proof must.
    pub(super) fn fits(&self, map: &Map) -> bool {
        self.folder < map.folders.len() && self.entry < map.entries.len()
    }

    pub(super) fn choose(map: &Map) -> Option<Proof> {
        let (entry, folder) = map
            .entries
            .iter()
            .enumerate()
            .filter(|(_, entry)| {
                entry.length > 0 && entry.length <= PROOF_CAP && entry.crc.is_some()
            })
            .filter_map(|(index, entry)| {
                let folder = entry.folder?;
                map.folders[folder].aes?;
                Some((index, folder))
            })
            .min_by_key(|(index, _)| (map.entries[*index].length, *index))?;
        let span = map.entries[entry].span();
        let first = span.start - span.start % BLOCK;
        let seeded = first > 0;
        let start = if seeded { first - BLOCK } else { 0 };
        let end = span.end.div_ceil(BLOCK) * BLOCK;
        let pack = map.folders[folder].pack.start;
        Some(Proof {
            folder,
            entry,
            range: ByteRange::new(pack + start, pack + end),
            seeded,
        })
    }
}

// A folder's key as the pool derived it: `None` when the cache knew the
// candidate wrong, `Err` when sevenz-turbo refused the derivation.
pub(super) type FolderKey = Result<Option<Zeroizing<[u8; 32]>>, ()>;

enum Verdict {
    Waiting,
    Right,
    Wrong,
    Unproven,
    Failed,
}

impl SevenZipStore {
    // Ask the job for a password, once until an offer answers it: asking
    // again before then would only ask the same question.
    pub(super) fn ask(&mut self, out: &mut Vec<Emit>) {
        if !self.asked {
            self.asked = true;
            out.push(Emit::NeedsPassword);
        }
    }

    // A header that does not open under a candidate rules the candidate
    // wrong for these bytes, not for its key, as a folder's proof does: the
    // parse reads far more of the container than the end header, and bytes
    // that read whole there yet lay elsewhere fail every candidate. Another
    // job reads the header again on bytes of its own.
    pub(super) fn open_header(&mut self, start: Start, out: &mut Vec<Emit>) {
        let total = start.total();
        for index in 0..self.candidates.len() {
            if self.candidates[index].header_wrong {
                continue;
            }
            let parsed = header::parse(
                &self.kept,
                total,
                Some(&self.candidates[index].password),
                true,
                &super::limits(&self.budget),
            );
            match parsed {
                header::Parsed::Missing(range) => return self.want_header(range),
                header::Parsed::Unverified => return,
                header::Parsed::Refused(why) => return self.give_up(Emit::Refuse(why), out),
                header::Parsed::Locked | header::Parsed::Broken => {
                    self.candidates[index].header_wrong = true;
                }
                header::Parsed::Archive { archive, read } => {
                    self.opened = Some(index);
                    self.proven = true;
                    return self.build(&archive, &read, out);
                }
            }
        }
        self.ask(out);
    }

    pub(super) fn open_folders(&mut self, out: &mut Vec<Emit>) {
        if !self.folders.iter().any(Lock::is_locked) {
            return;
        }
        if let Some(index) = self.opened {
            if !self.keys_known(index) {
                self.derive_due.insert(index);
                return;
            }
            return self.open_all(index, out);
        }
        for index in 0..self.candidates.len() {
            if self.candidates[index].folder_wrong {
                continue;
            }
            // A key the cache has no answer for is derived on the pool: the
            // folders wait for it, and no later candidate is tried.
            if !self.keys_known(index) {
                self.derive_due.insert(index);
                return;
            }
            match self.prove(index) {
                Verdict::Waiting => return,
                verdict @ (Verdict::Right | Verdict::Unproven) => {
                    self.opened = Some(index);
                    self.proven = matches!(verdict, Verdict::Right);
                    self.rerun_under(index, out);
                    return self.open_all(index, out);
                }
                Verdict::Wrong => self.candidates[index].folder_wrong = true,
                Verdict::Failed => return self.give_up(Emit::NeedsEngine(Why::Unsupported), out),
            }
        }
        self.ask(out);
    }

    // The store opened under `index`, and its coded run last started under
    // another candidate: what the run made, or will make, is under the
    // wrong key. Its members are taken back, which ends the run, and the
    // next starts under the candidate that opened the store.
    fn rerun_under(&mut self, index: usize, out: &mut Vec<Emit>) {
        if self.ran.is_none_or(|ran| ran == index) {
            return;
        }
        self.ran = None;
        let Some(map) = &self.map else {
            return;
        };
        out.extend(
            (0..map.entries.len())
                .map(|id| MemberId(id as u32))
                .filter(|member| map.is_coded(*member))
                .map(Emit::Retract),
        );
    }

    // Whether a proof file is still to rule on a candidate: none opened the
    // folders, a file of the map can prove one, and a candidate it has not
    // ruled wrong is there to try. A store with nothing that proves a
    // password, or no candidate left to try, is never proving.
    pub(super) fn proving(&self) -> bool {
        self.opened.is_none()
            && self.proof.is_some()
            && self
                .candidates
                .iter()
                .any(|candidate| !candidate.folder_wrong)
    }

    // Whether the folders are open under a candidate nothing proved.
    pub(super) fn on_trial(&self) -> bool {
        self.opened.is_some() && !self.proven
    }

    // The candidate on trial is wrong: the next one is tried on the same
    // bytes, which every folder it opened asks for again. The folders stay
    // as they are until those bytes are said again, so what was posted reads
    // back as it was posted.
    pub(super) fn condemn(&mut self, out: &mut Vec<Emit>) {
        let Some(index) = self.opened.take() else {
            return;
        };
        self.candidates[index].folder_wrong = true;
        let Some(map) = self.map.clone() else {
            return;
        };
        for (at, folder) in map.folders.iter().enumerate() {
            if !matches!(self.folders[at], Lock::Open(..)) {
                continue;
            }
            self.condemned.insert(at);
            out.push(Emit::Again {
                volume: FILE,
                range: folder.pack,
            });
        }
    }

    fn folder_tuple<'a>(
        &'a self,
        index: usize,
        properties: &'a AesProperties,
        params: &'a [u8],
    ) -> Tuple<'a> {
        Tuple {
            format: FOLDER_TAG,
            password: &self.candidates[index].secret,
            salt: properties.salt(),
            params,
        }
    }

    // The locked folders under AES, with their properties.
    fn locked_aes(&self) -> Vec<(usize, AesProperties)> {
        let Some(map) = &self.map else {
            return Vec::new();
        };
        map.folders
            .iter()
            .enumerate()
            .filter(|(at, _)| self.folders[*at].is_locked())
            .filter_map(|(at, folder)| Some((at, folder.aes?)))
            .collect()
    }

    // Whether every locked folder's key under a candidate is known without
    // a derivation: the cache holds its answer, or the pool derived it.
    fn keys_known(&self, index: usize) -> bool {
        self.locked_aes().iter().all(|(at, properties)| {
            let params = [properties.cycles_power()];
            self.derived.contains_key(&(index, *at))
                || self
                    .keys
                    .get(&self.folder_tuple(index, properties, &params))
                    .is_some()
        })
    }

    // Derive every folder key a candidate is waiting on, away from the
    // loop: the folders open from them once the store is back. Once `stop`
    // is set no further key is begun, and every candidate with a key still
    // to derive stays due; `false` then.
    pub(super) fn derive_due(&mut self, stop: &AtomicBool) -> bool {
        let mut due = std::mem::take(&mut self.derive_due).into_iter();
        while let Some(index) = due.next() {
            if index >= self.candidates.len() {
                continue;
            }
            for (at, properties) in self.locked_aes() {
                if self.derived.contains_key(&(index, at)) {
                    continue;
                }
                if stop.load(Ordering::Relaxed) {
                    self.derive_due.insert(index);
                    self.derive_due.extend(due);
                    return false;
                }
                let key = self.folder_key(index, at, &properties).map_err(|_| ());
                self.derived.insert((index, at), key);
            }
        }
        self.stale = true;
        true
    }

    // The key for a folder, through the process's cache and sevenz-turbo's
    // own derivation. `Ok(None)` when the cache knows the candidate is wrong.
    // One the cache no longer holds is what the pool derived for it.
    fn folder_key(
        &self,
        index: usize,
        at: usize,
        properties: &AesProperties,
    ) -> Result<Option<Zeroizing<[u8; 32]>>, sevenz_turbo::Error> {
        let params = [properties.cycles_power()];
        let tuple = self.folder_tuple(index, properties, &params);
        if self.keys.get(&tuple).is_none()
            && let Some(derived) = self.derived.get(&(index, at))
        {
            return derived.clone().map_err(|()| {
                sevenz_turbo::Error::Other("a folder key it would not derive".into())
            });
        }
        let password = &self.candidates[index].password;
        let derived = self.keys.derive(&tuple, || {
            properties
                .derive_key(password, &super::limits(&self.budget))
                .map(|key| Zeroizing::new(key.as_bytes().to_vec()))
        })?;
        let Derived::Key(bytes) = derived else {
            return Ok(None);
        };
        let mut key = Zeroizing::new([0u8; 32]);
        if bytes.len() != key.len() {
            return Err(sevenz_turbo::Error::Other(
                "a derived key of the wrong length".into(),
            ));
        }
        key.copy_from_slice(&bytes);
        Ok(Some(key))
    }

    // A store that proved a candidate before a restart is offered that one
    // again, and it stands proved: the proof's bytes are gone to their
    // members, and nothing else would prove it.
    fn prove(&self, index: usize) -> Verdict {
        if self.proven {
            return Verdict::Right;
        }
        let Some(proof) = self.proof else {
            return Verdict::Unproven;
        };
        let Some(map) = &self.map else {
            return Verdict::Waiting;
        };
        let (Some(properties), Some(expected)) =
            (map.folders[proof.folder].aes, map.entries[proof.entry].crc)
        else {
            return Verdict::Failed;
        };
        // Damaged bytes would fail every candidate: wait for their repair.
        let Some(bytes) = self.kept.read(proof.range) else {
            return Verdict::Waiting;
        };
        if !self.kept.verified(proof.range) {
            return Verdict::Waiting;
        }
        let key = match self.folder_key(index, proof.folder, &properties) {
            Ok(Some(key)) => key,
            Ok(None) => return Verdict::Wrong,
            Err(_) => return Verdict::Failed,
        };
        let (seed, blocks) = if proof.seeded {
            let mut seed = [0; 16];
            seed.copy_from_slice(&bytes[..BLOCK as usize]);
            (seed, &bytes[BLOCK as usize..])
        } else {
            (*properties.iv(), bytes)
        };
        let mut plain = blocks.to_vec();
        if crypt::decipher(&key[..], seed, &mut plain).is_err() {
            return Verdict::Failed;
        }
        let entry = &map.entries[proof.entry];
        let from = (entry.offset % BLOCK) as usize;
        // A checksum that fails rules the candidate wrong for these bytes,
        // not for its key: the cache keeps the key, and another job proves
        // it again on bytes of its own.
        if crc32(&plain[from..from + entry.length as usize]) == expected {
            Verdict::Right
        } else {
            Verdict::Wrong
        }
    }

    fn open_all(&mut self, index: usize, out: &mut Vec<Emit>) {
        let Some(map) = self.map.take() else {
            return;
        };
        let mut failed = false;
        for (at, folder) in map.folders.iter().enumerate() {
            let Some(properties) = folder.aes.filter(|_| self.folders[at].is_locked()) else {
                continue;
            };
            let lock = std::mem::replace(&mut self.folders[at], Lock::Locked);
            let opened = match (self.folder_key(index, at, &properties), lock) {
                // Sealed at a restart: the chain it kept, keyed again, when
                // it and the padding kept beside it fit the folder's stream.
                // One that does not opens afresh, as a folder never sealed
                // does.
                (Ok(Some(key)), Lock::Sealed(chain, padding))
                    if chain.fits(folder.pack.len(), folder.plain_len)
                        && padding.fits(folder.pack.len().saturating_sub(folder.plain_len)) =>
                {
                    Cbc::unseal(&key[..], *chain).ok().map(|cbc| (cbc, padding))
                }
                (Ok(Some(key)), _) => Cbc::new(
                    &key[..],
                    *properties.iv(),
                    folder.pack.len(),
                    folder.plain_len,
                )
                .ok()
                .map(|cbc| (cbc, Padding::default())),
                (Ok(None) | Err(_), _) => None,
            };
            match opened {
                Some((cbc, padding)) => {
                    self.folders[at] = Lock::Open(Arc::new(cbc), Arc::new(padding));
                }
                None => failed = true,
            }
        }
        self.map = Some(map);
        if failed {
            return self.give_up(Emit::NeedsEngine(Why::Unsupported), out);
        }
        // The proof's bytes were kept, not held: they go to their members
        // here, and the owner holds the rest of the folder's. Nothing of a
        // folder opened only now has come out, so there is nothing to read.
        if let Some(proof) = self.proof.take() {
            for (range, bytes, provenance) in self.kept.take(proof.range) {
                let bytes = Evidenced::from(bytes);
                self.route(range, &bytes, provenance, &mut |_, _| false, out);
            }
        }
    }
}
