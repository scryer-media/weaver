// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The extents of each bound member checked as its articles are decoded.
//
// Each member a set's file is bound to keeps one `StreamingVerifier` while
// the object hashes it. The decoder hashes a fresh article's bytes with the
// member's `ExtentHashing`, away from the object, and the object accepts
// what came of them right after it is fed those bytes, in the order they
// arrive. Accepted bytes are what the member now holds at that range: the
// verifier rules each extent from the newest bytes over it. A ruling reads
// back only the extents left unknown.
//
// A file with a block extent that carries no fingerprint is not hashed:
// only the whole file's fingerprint checks such an extent, and that needs
// every byte in order. Every verifier draws on one budget per object. A
// piece the budget refuses leaves its extent unknown, and a verifier the
// budget cannot open is not made. Nothing of this is kept across a
// restart: every extent is unknown again, and the ruling reads it back.

use std::collections::BTreeMap;
use std::sync::Arc;

use par3_rs::Par3Set;
use par3_rs::evidence::{ExtentHashing, ExtentVerdicts, HashedExtents, StreamingVerifier};
use par3_rs::layout::{BlockLayout, ExtentKind};
use par3_rs::runtime::{ExecutionOptions, MemoryBudget};
use par3_rs::source::{SourceId, SourceSnapshot};
use weaver_graph::{ByteRange, Hashed, Hashing, MemberId};

// What every verifier of one object may hold at once.
pub(super) const HASHING_MEMORY: usize = 64 << 20;

// A member's hasher, for the decoder.
struct Hasher(ExtentHashing);

impl Hashing for Hasher {
    fn hash(&self, offset: u64, bytes: &[u8]) -> Hashed {
        Hashed::new(self.0.hash(offset, bytes))
    }
}

// One bound member's check: the set and file it is checked as, the
// verifier, and whether it accepted any bytes.
struct Checked {
    set: String,
    file: usize,
    layout: Arc<BlockLayout>,
    verifier: StreamingVerifier,
    hasher: Arc<Hasher>,
    accepted: bool,
}

#[derive(Default)]
pub(super) struct Hashers {
    members: BTreeMap<MemberId, Checked>,
    // What the members were last made for: the bound paths and the sets.
    made_for: Option<(BTreeMap<String, MemberId>, Arc<Vec<Par3Set>>)>,
    budget: Option<MemoryBudget>,
    version: u64,
    #[cfg(test)]
    pub(super) accepted: usize,
}

// The set id `repaired` names a set by: the digest of its root packet.
pub(super) fn set_id(set: &Par3Set) -> String {
    set.root_hash()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

// Whether each extent of the file is checked alone, by its own fingerprint
// or inline bytes.
fn checked_alone(layout: &BlockLayout, file: usize) -> bool {
    layout.files().get(file).is_some_and(|shape| {
        shape.extents.iter().all(|extent| {
            !matches!(
                extent.kind,
                ExtentKind::Block {
                    fingerprint: None,
                    ..
                }
            )
        })
    })
}

impl Hashers {
    pub(super) fn version(&self) -> u64 {
        self.version
    }

    pub(super) fn hashing(&self, member: MemberId) -> Option<Arc<dyn Hashing>> {
        let checked = self.members.get(&member)?;
        Some(Arc::clone(&checked.hasher) as Arc<dyn Hashing>)
    }

    fn options(&mut self) -> ExecutionOptions {
        let budget = self
            .budget
            .get_or_insert_with(|| MemoryBudget::new(HASHING_MEMORY))
            .clone();
        let mut options = ExecutionOptions::default();
        options.memory = budget;
        options
    }

    // Make a verifier for each bound member, under the first set that
    // describes its path, and drop those of members no longer bound there.
    // Only when what is bound or the sets changed: a bind that moved
    // nothing costs one comparison.
    pub(super) fn bind(&mut self, bound: &BTreeMap<String, MemberId>, sets: &Arc<Vec<Par3Set>>) {
        if self
            .made_for
            .as_ref()
            .is_some_and(|(was, read)| Arc::ptr_eq(read, sets) && was == bound)
        {
            return;
        }
        self.made_for = Some((bound.clone(), Arc::clone(sets)));
        let mut wanted: BTreeMap<MemberId, (String, usize, usize)> = BTreeMap::new();
        for (at, set) in sets.iter().enumerate() {
            for (file, described) in set.files().iter().enumerate() {
                if let Some(&member) = bound.get(described.path()) {
                    wanted.entry(member).or_insert((set_id(set), file, at));
                }
            }
        }
        let mut changed = false;
        self.members.retain(|member, checked| {
            let keep = wanted
                .get(member)
                .is_some_and(|(set, file, _)| *set == checked.set && *file == checked.file);
            changed |= !keep;
            keep
        });
        let mut layouts: BTreeMap<usize, Option<Arc<BlockLayout>>> = BTreeMap::new();
        for (member, (id, file, at)) in wanted {
            if self.members.contains_key(&member) {
                continue;
            }
            let options = self.options();
            let layout = layouts
                .entry(at)
                .or_insert_with(|| BlockLayout::new(&sets[at], &options).ok().map(Arc::new))
                .clone();
            let Some(layout) = layout.filter(|layout| checked_alone(layout, file)) else {
                continue;
            };
            let Some(len) = layout.files().get(file).map(|shape| shape.len) else {
                continue;
            };
            let Ok(verifier) = StreamingVerifier::new(
                Arc::clone(&layout),
                file,
                SourceId(u64::from(member.0)),
                SourceSnapshot { len, generation: 0 },
                options,
            ) else {
                continue;
            };
            let hasher = Arc::new(Hasher(verifier.hashing()));
            self.members.insert(
                member,
                Checked {
                    set: id,
                    file,
                    layout,
                    verifier,
                    hasher,
                    accepted: false,
                },
            );
            changed = true;
        }
        if changed {
            self.version += 1;
        }
    }

    // What the decoder made of the fresh bytes `range` of the member, right
    // after they were fed, in the order they arrived.
    pub(super) fn hashed(&mut self, member: MemberId, _range: ByteRange, hashed: Hashed) {
        let Some(checked) = self.members.get_mut(&member) else {
            return;
        };
        let Some(hashed) = hashed.take::<HashedExtents>() else {
            return;
        };
        // Bytes for another layout, or past the file, are none of its.
        if checked.verifier.accept(hashed).is_ok() {
            checked.accepted = true;
            #[cfg(test)]
            {
                self.accepted += 1;
            }
        }
    }

    // What the verifier of the member ruled so far, when it checks the
    // member as file `file` of the set `set` and accepted any of it. It carries on from those
    // rulings; the pieces of extents it held open are let go, and those
    // extents stay unknown. A verifier that cannot carry on is dropped.
    pub(super) fn ruled(
        &mut self,
        member: MemberId,
        set: &str,
        file: usize,
    ) -> Option<ExtentVerdicts> {
        // A verifier that accepted nothing ruled nothing: the member is
        // read back whole, as one never hashed is.
        if self
            .members
            .get(&member)
            .is_none_or(|checked| checked.set != set || checked.file != file || !checked.accepted)
        {
            return None;
        }
        let options = self.options();
        let checked = self.members.remove(&member)?;
        let Checked {
            set,
            file,
            layout,
            verifier,
            hasher,
            accepted,
        } = checked;
        let evidence = verifier.finish();
        match StreamingVerifier::resume(Arc::clone(&layout), &evidence, options) {
            Ok(verifier) => {
                self.members.insert(
                    member,
                    Checked {
                        set,
                        file,
                        layout,
                        verifier,
                        hasher,
                        accepted,
                    },
                );
            }
            Err(_) => self.version += 1,
        }
        Some(evidence.verdicts().clone())
    }
}
