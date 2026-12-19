// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What binding found, kept between binds so a bind weighs only what changed
// since the last: the members the namespace marked since, and the described
// paths their old and new names reach. A bind that finds nothing changed,
// the sets the same and no repair or refusal since, does nothing.
//
// The described files are read again only when the fronts describe other
// sets; the namespace's members are weighed one at a time as they change.
// Each described path keeps the member its name binds and whether any
// member carries its name; each member no described name answers to waits
// in a pool, by its length, for a free file it may be. A member a readback
// identified binds its path while that path stays free and it is the one
// complete member identified there.
//
// None of it is in the facts: a restored object, like a new one, finds it
// in one whole bind.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use par3_rs::Par3Set;
use weaver_graph::recovery::RepairOutcome;
use weaver_graph::{MemberId, Namespace, ObjectId};

use super::{Par3, Ruling, Unnamed};
use crate::elimination::Length;

// A described file as binding by name sees it.
struct File {
    path: String,
    name: String,
    size: u64,
    // Its bare name answers to it: no other described path answers to
    // that name too.
    by_bare: bool,
}

#[derive(Default)]
pub(super) struct Binding {
    // The namespace's generation as the last bind began: a later bind reads
    // the members marked since, its own renames among them.
    seen: Option<u64>,
    // The sets the last bind read the files of.
    sets: Option<Arc<Vec<Par3Set>>>,
    // Whether the last repair's verdict verified the sets' blocks then.
    verified: bool,
    // The object's stamp then: moved by a readback's identification or a
    // refusal.
    stamp: u64,
    // Every described file, in the sets' order.
    files: Vec<File>,
    // Each described path, with its files in order.
    paths: BTreeMap<String, Vec<usize>>,
    // Each name a described path answers to, with those paths.
    looks: BTreeMap<String, BTreeSet<String>>,
    // Every path, and every bare name that answers to one path only.
    answered: BTreeSet<String>,
    // The members' names, each with the members carrying it, of the members
    // that are not the object's own volumes; and each such member's name.
    names: BTreeMap<String, BTreeSet<MemberId>>,
    named: BTreeMap<MemberId, String>,
    // The members no described name answers to, with what may be said of
    // them, by their exact length or by the bound on it.
    pool: BTreeMap<MemberId, Unnamed>,
    exact: BTreeSet<(u64, MemberId)>,
    at_most: BTreeSet<(u64, MemberId)>,
    // The sizes of the files no member's name answers to, each with how
    // many such files are of it.
    free: BTreeMap<u64, usize>,
    // The member each path's name binds.
    by_name: BTreeMap<String, MemberId>,
    // The free paths exactly one complete identified member was identified
    // as, and every identified member by its path.
    by_content: BTreeMap<String, MemberId>,
    claimed: BTreeMap<String, BTreeSet<MemberId>>,
    // Paths a readback identified a member as since the last bind.
    dirty: BTreeSet<String>,
    // Whether what is bound changed since the refusals were last counted.
    pub(super) recount: bool,
    // How many times a member was weighed.
    #[cfg(test)]
    pub(super) weighed: u64,
}

impl Binding {
    // A readback identified `member` as `path`.
    pub(super) fn identified(&mut self, member: MemberId, path: &str) {
        self.claimed
            .entry(path.to_owned())
            .or_default()
            .insert(member);
        self.dirty.insert(path.to_owned());
    }

    // Read the described files afresh: what each path and name answers to.
    // The names every path and bare name answered to before.
    pub(super) fn read<'f>(
        &mut self,
        files: impl Iterator<Item = (&'f str, &'f str, u64)>,
    ) -> BTreeSet<String> {
        self.paths.clear();
        self.looks.clear();
        let before = std::mem::take(&mut self.answered);
        let files: Vec<File> = files
            .map(|(path, name, size)| File {
                path: path.to_owned(),
                name: name.to_owned(),
                size,
                by_bare: false,
            })
            .collect();
        // Each path and bare name with the first path it answers to and
        // whether it answers to more than one.
        let mut answers: BTreeMap<&str, (&str, bool)> = BTreeMap::new();
        for file in &files {
            let bare = (file.name != file.path).then_some(file.name.as_str());
            for key in std::iter::once(file.path.as_str()).chain(bare) {
                let (first, many) = answers.entry(key).or_insert((&file.path, false));
                *many |= *first != file.path;
            }
        }
        let by_bare: Vec<bool> = files
            .iter()
            .map(|file| {
                answers
                    .get(file.name.as_str())
                    .is_some_and(|(_, many)| !many)
            })
            .collect();
        self.files = files;
        for (at, by_bare) in by_bare.into_iter().enumerate() {
            let file = &mut self.files[at];
            file.by_bare = by_bare;
            self.paths.entry(file.path.clone()).or_default().push(at);
            self.answered.insert(file.path.clone());
            self.looks
                .entry(file.path.clone())
                .or_default()
                .insert(file.path.clone());
            if by_bare {
                self.answered.insert(file.name.clone());
                if file.name != file.path {
                    self.looks
                        .entry(file.name.clone())
                        .or_default()
                        .insert(file.path.clone());
                }
            }
        }
        before
    }

    // The member weighed again as it now is, with the names it left and
    // took onto `keys`.
    pub(super) fn weigh(
        &mut self,
        namespace: &Namespace,
        own: ObjectId,
        member: MemberId,
        keys: &mut BTreeSet<String>,
    ) {
        #[cfg(test)]
        {
            self.weighed += 1;
        }
        if let Some(name) = self.named.remove(&member) {
            if let Some(carrying) = self.names.get_mut(&name) {
                carrying.remove(&member);
                if carrying.is_empty() {
                    self.names.remove(&name);
                }
            }
            keys.insert(name);
        }
        if let Some(was) = self.pool.remove(&member) {
            self.unpool(member, was);
        }
        let Some(record) = namespace
            .get(member)
            .filter(|_| namespace.copy_of(member).is_none())
            .filter(|record| record.bound_to != Some(own))
        else {
            return;
        };
        self.named.insert(member, record.name.clone());
        self.names
            .entry(record.name.clone())
            .or_default()
            .insert(member);
        keys.insert(record.name.clone());
        if !self.answered.contains(&record.name)
            && let Some(unnamed) = Unnamed::of(record)
        {
            self.pool.insert(member, unnamed);
            match unnamed.bound() {
                Length::Exact(length) => self.exact.insert((length, member)),
                Length::AtMost(bound) => self.at_most.insert((bound, member)),
            };
        }
    }

    fn unpool(&mut self, member: MemberId, was: Unnamed) {
        match was.bound() {
            Length::Exact(length) => self.exact.remove(&(length, member)),
            Length::AtMost(bound) => self.at_most.remove(&(bound, member)),
        };
    }

    // The member the path's name binds, when exactly one member answers to
    // it by exactly one name, and whether any member answers to it. Of
    // several files at one path, the last that binds and the last file say.
    pub(super) fn answer(&self, path: &str) -> (Option<MemberId>, bool) {
        let mut bound = None;
        let mut carried = false;
        for &at in self.paths.get(path).into_iter().flatten() {
            let file = &self.files[at];
            let by_path = self.names.get(&file.path);
            let by_name = (file.by_bare && file.name != file.path)
                .then(|| self.names.get(&file.name))
                .flatten();
            let only = match (by_path, by_name) {
                (Some(carrying), None) | (None, Some(carrying)) if carrying.len() == 1 => {
                    carrying.first().copied()
                }
                _ => None,
            };
            if only.is_some() {
                bound = only;
            }
            carried = by_path.is_some() || by_name.is_some();
        }
        (bound, carried)
    }

    // The files at `path` are free, or no longer are.
    fn free_at(&mut self, path: &str, free: bool, toggled: &mut BTreeSet<u64>) {
        for &at in self.paths.get(path).into_iter().flatten() {
            let size = self.files[at].size;
            if free {
                let count = self.free.entry(size).or_insert(0);
                *count += 1;
                if *count == 1 {
                    toggled.insert(size);
                }
            } else if let Some(count) = self.free.get_mut(&size) {
                *count -= 1;
                if *count == 0 {
                    self.free.remove(&size);
                    toggled.insert(size);
                }
            }
        }
    }

    // Whether the member could be a free file by its length.
    fn fits(&self, unnamed: Unnamed) -> bool {
        match unnamed.bound() {
            Length::Exact(length) => self.free.contains_key(&length),
            Length::AtMost(bound) => self.free.keys().next().is_some_and(|least| *least <= bound),
        }
    }

    // The length a path is described at: its first file's.
    fn length(&self, path: &str) -> Option<u64> {
        let first = *self.paths.get(path)?.first()?;
        Some(self.files[first].size)
    }

    fn bound(&self, path: &str) -> Option<MemberId> {
        self.by_content
            .get(path)
            .or_else(|| self.by_name.get(path))
            .copied()
    }
}

impl Par3 {
    // Whether the last repair's verdict verified the sets' blocks.
    fn verified(&self) -> bool {
        matches!(
            self.last,
            Some(Ruling::Reached(
                RepairOutcome::Clean | RepairOutcome::Repaired { .. }
            ))
        )
    }

    // The bind `Recovery::bind` makes: only what changed since the last is
    // weighed, and a bind with nothing changed does nothing.
    pub(super) fn bind_changed(&mut self, namespace: &mut Namespace, renamed: &mut Vec<MemberId>) {
        self.newly.clear();
        let generation = namespace.generation();
        let sets = self.front_sets();
        let verified = self.verified();
        let same_sets = self
            .binding
            .sets
            .as_ref()
            .is_some_and(|read| Arc::ptr_eq(read, &sets));
        if same_sets
            && self.binding.seen == Some(generation)
            && self.binding.verified == verified
            && self.binding.stamp == self.stamp
            && self.hashing_paths.is_empty()
        {
            return;
        }
        if self.shown.bind_changed(namespace, self.id) {
            self.damage_shown();
        }
        // Nothing found yet, on a new object or a restored one: every member
        // is weighed. Other sets: every described file is read again.
        let fresh = self.binding.seen.is_none();
        let renew = fresh || !same_sets;
        let id = self.id;
        let binding = &mut self.binding;
        let mut changed: BTreeSet<MemberId> = match binding.seen {
            None => namespace
                .members()
                .map(|member| member.id)
                .chain(self.unnamed.keys().copied())
                .collect(),
            Some(seen) => namespace.changed_since(seen).collect(),
        };
        let least = binding.free.keys().next().copied();
        let mut keys = BTreeSet::new();
        let mut moved: BTreeSet<String> = BTreeSet::new();
        let mut flipped: BTreeSet<String> = BTreeSet::new();
        let mut toggled: BTreeSet<u64> = BTreeSet::new();
        let mut learned = false;
        if renew {
            let before = binding.read(
                sets.iter()
                    .flat_map(Par3Set::files)
                    .map(|file| (file.path(), file.name(), file.size())),
            );
            // A member whose name answers to a path now and did not, or the
            // other way, is weighed again.
            for name in before.symmetric_difference(&binding.answered) {
                changed.extend(binding.names.get(name).into_iter().flatten());
            }
        }
        for &member in &changed {
            binding.weigh(namespace, id, member, &mut keys);
        }
        if renew {
            // Every path: what binds it, whether a name answers to it, and
            // the lengths of the files no name answers to.
            let was = std::mem::take(&mut binding.by_name);
            let free = std::mem::take(&mut binding.free);
            let mut described = BTreeMap::new();
            let paths: Vec<String> = binding.paths.keys().cloned().collect();
            for path in paths {
                let (bound, carried) = binding.answer(&path);
                if let Some(member) = bound {
                    binding.by_name.insert(path.clone(), member);
                }
                if !carried {
                    binding.free_at(&path, true, &mut BTreeSet::new());
                }
                described.insert(path, carried);
            }
            for path in was.keys().chain(binding.by_name.keys()) {
                if binding.by_name.get(path) != was.get(path) {
                    moved.insert(path.clone());
                }
            }
            toggled.extend(
                free.keys()
                    .filter(|size| !binding.free.contains_key(size))
                    .chain(binding.free.keys().filter(|size| !free.contains_key(size))),
            );
            learned = !described.keys().eq(self.described.keys());
            self.described = described;
            moved.extend(self.bound.keys().cloned());
        } else {
            // The paths the names left and taken answer to.
            let reached: BTreeSet<String> = keys
                .iter()
                .filter_map(|key| binding.looks.get(key))
                .flatten()
                .cloned()
                .collect();
            for path in reached {
                let (bound, carried) = binding.answer(&path);
                let was = match bound {
                    Some(member) => binding.by_name.insert(path.clone(), member),
                    None => binding.by_name.remove(&path),
                };
                if was != bound {
                    moved.insert(path.clone());
                }
                if self.described.get(&path) != Some(&carried) {
                    binding.free_at(&path, !carried, &mut toggled);
                    self.described.insert(path.clone(), carried);
                    flipped.insert(path);
                }
            }
        }
        // The members whose standing as unnamed may have moved: each one
        // weighed, each of a length that became free or stopped being, and
        // each whose bound the least free length passed.
        let mut weigh = changed.clone();
        for size in &toggled {
            weigh.extend(
                binding
                    .exact
                    .range((*size, MemberId(0))..=(*size, MemberId(u32::MAX)))
                    .map(|(_, member)| *member),
            );
        }
        let now = binding.free.keys().next().copied();
        if now != least {
            let low = match (least, now) {
                (Some(a), Some(b)) => a.min(b),
                (Some(a), None) | (None, Some(a)) => a,
                (None, None) => 0,
            };
            let high = least.zip(now).map(|(a, b)| a.max(b));
            let from = (low, MemberId(0));
            let through: Vec<MemberId> = match high {
                Some(high) => binding
                    .at_most
                    .range(from..(high, MemberId(0)))
                    .map(|(_, member)| *member)
                    .collect(),
                None => binding
                    .at_most
                    .range(from..)
                    .map(|(_, member)| *member)
                    .collect(),
            };
            weigh.extend(through);
        }
        let mut gone = Vec::new();
        let mut kept = Vec::new();
        for member in weigh {
            #[cfg(test)]
            {
                binding.weighed += 1;
            }
            let now = binding
                .pool
                .get(&member)
                .copied()
                .filter(|unnamed| binding.fits(*unnamed));
            let was = self.unnamed.get(&member).copied();
            if now == was {
                continue;
            }
            learned |= now.is_some_and(|now| now.complete) && was.is_none_or(|was| !was.complete);
            match now {
                Some(now) => {
                    self.unnamed.insert(member, now);
                    kept.push(member);
                }
                None => {
                    self.unnamed.remove(&member);
                    gone.push(member);
                }
            }
        }
        // The identified members no longer unnamed are forgotten, and the
        // paths whose claims may have moved are claimed again.
        let mut claims: BTreeSet<String> = std::mem::take(&mut binding.dirty);
        claims.extend(flipped);
        if fresh {
            self.identified
                .retain(|member, _| self.unnamed.contains_key(member));
            binding.claimed.clear();
            for (member, path) in &self.identified {
                binding
                    .claimed
                    .entry(path.clone())
                    .or_default()
                    .insert(*member);
            }
        }
        for member in kept {
            if let Some(path) = self.identified.get(&member) {
                claims.insert(path.clone());
            }
        }
        for member in gone {
            if let Some(path) = self.identified.remove(&member) {
                if let Some(claimants) = binding.claimed.get_mut(&path) {
                    claimants.remove(&member);
                    if claimants.is_empty() {
                        binding.claimed.remove(&path);
                    }
                }
                claims.insert(path);
            }
        }
        if renew {
            claims.extend(binding.claimed.keys().cloned());
            claims.extend(binding.by_content.keys().cloned());
        }
        for path in &claims {
            let free = self.described.get(path) == Some(&false);
            let mut complete = binding
                .claimed
                .get(path)
                .into_iter()
                .flatten()
                .filter(|member| {
                    self.unnamed
                        .get(member)
                        .is_some_and(|member| member.complete)
                });
            let claim = match (complete.next(), complete.next()) {
                (Some(member), None) if free => Some(*member),
                _ => None,
            };
            let was = match claim {
                Some(member) => binding.by_content.insert(path.clone(), member),
                None => binding.by_content.remove(path),
            };
            if was != claim {
                moved.insert(path.clone());
            }
        }
        // What each path whose binding may have moved binds now, where that
        // differs from what it bound.
        let changes: BTreeMap<String, Option<MemberId>> = moved
            .iter()
            .chain(&claims)
            .map(|path| (path, binding.bound(path)))
            .filter(|(path, now)| self.bound.get(*path).copied() != *now)
            .map(|(path, now)| (path.clone(), now))
            .collect();
        // The name each member recognised had before it.
        let mut before: BTreeMap<MemberId, String> = BTreeMap::new();
        let mut touched = BTreeSet::new();
        for (path, &member) in &binding.by_content {
            let Some(length) = binding.length(path) else {
                continue;
            };
            if let Some(record) = namespace.get(member) {
                before.entry(member).or_insert_with(|| record.name.clone());
            }
            if namespace.recognise(member, path, length).is_some() {
                renamed.push(member);
            }
            touched.insert(member);
        }
        // The bindings to look at again: those that moved, and those of the
        // members that changed or were recognised; every one when the sets
        // or whether they verify changed.
        let mut looked = moved;
        for member in changed.iter().chain(&touched) {
            looked.extend(self.bound_by.get(member).into_iter().flatten().cloned());
        }
        if renew || verified != binding.verified {
            looked.extend(binding.by_name.keys().cloned());
            looked.extend(binding.by_content.keys().cloned());
        }
        // A member bound by its bare name to a path that runs through
        // folders takes the whole path, as one identified by content does;
        // its length stays as `Namespace::take_described` settles it.
        let bare: Vec<(MemberId, &str)> = looked
            .iter()
            .filter_map(|path| {
                let member = binding.bound(path)?;
                let name = &namespace.get(member)?.name;
                (name != path).then_some((member, path.as_str()))
            })
            .collect();
        for (member, path) in bare {
            if let Some(record) = namespace.get(member) {
                before.entry(member).or_insert_with(|| record.name.clone());
            }
            if namespace.rename(member, path).is_some() {
                renamed.push(member);
            }
        }
        // A member bound under the described path itself keeps the name it
        // arrived under, and takes the described length as
        // `Namespace::take_described` says, once the set's blocks verify.
        for path in &looked {
            let (Some(member), Some(size)) = (binding.bound(path), binding.length(path)) else {
                continue;
            };
            if namespace.take_described(member, size, verified) {
                renamed.push(member);
            }
        }
        binding.seen = Some(generation);
        binding.sets = Some(Arc::clone(&sets));
        binding.verified = verified;
        binding.stamp = self.stamp;
        if learned || !changes.is_empty() {
            self.last = None;
        }
        if let Some(added) = self.rebind(changes) {
            for member in added {
                let name = before
                    .remove(&member)
                    .or_else(|| Some(namespace.get(member)?.name.clone()));
                self.newly.extend(name.map(|name| (member, name)));
            }
        }
        if renew || self.binding.recount {
            self.count_refused(&sets);
        }
        let changed = std::mem::take(&mut self.hashing_paths);
        self.hashers.bind(&self.bound, changed, &sets);
    }

    // Bind each path to the member given, or to none: the members newly
    // covered, when what is covered changed.
    fn rebind(
        &mut self,
        changes: BTreeMap<String, Option<MemberId>>,
    ) -> Option<BTreeSet<MemberId>> {
        let mut was: BTreeMap<MemberId, bool> = BTreeMap::new();
        for (path, now) in changes {
            if let Some(member) = self.bound.remove(&path) {
                was.entry(member).or_insert(true);
                if let Some(paths) = self.bound_by.get_mut(&member) {
                    paths.remove(&path);
                    if paths.is_empty() {
                        self.bound_by.remove(&member);
                        self.covered.remove(&member);
                    }
                }
            }
            if let Some(member) = now {
                was.entry(member)
                    .or_insert_with(|| self.covered.contains(&member));
                self.bound.insert(path.clone(), member);
                self.bound_by
                    .entry(member)
                    .or_default()
                    .insert(path.clone());
                self.covered.insert(member);
            }
            self.hashing_paths.insert(path);
            self.binding.recount = true;
        }
        let mut added = BTreeSet::new();
        let mut differs = false;
        for (member, was) in was {
            let now = self.covered.contains(&member);
            differs |= now != was;
            if now && !was {
                added.insert(member);
            }
        }
        if !differs {
            return None;
        }
        self.covered_changes += 1;
        Some(added)
    }
}
