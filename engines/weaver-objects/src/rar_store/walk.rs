// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One volume's headers, walked by unrar-rs over the bytes in hand. The walk
// reads every header and seeks over every data area, so the store keeps only
// header bytes: the signature, then whatever the walk ran short at, as far as
// the point it says the next header reaches. Bytes that arrived damaged are
// kept out of the walk until the volume closes, because a header's own CRC
// only warns and a damaged name would be read as a real one. Where the set
// ends is never read from them at all: the store gives volumes back on it.

use std::collections::HashMap;
use std::sync::Arc;

use unrar_rs::{
    ArchiveFormat, KdfCache, RarArchive, RarError, RarVolumeFacts, RarVolumeFactsCursor,
    RarVolumeFactsDelta, RarVolumeHeaderEncryption,
};
use weaver_graph::{ByteRange, Emit, Why};
use zeroize::Zeroizing;

use super::image::{SparseImage, readable};
use crate::kept::Kept;
use crate::span_end;

// What read_signature reads before it scans.
const SIGNATURE: u64 = 8;

// How much clean prefix a volume may show without one header reading
// before it is not a RAR volume: real headers live in the first few hundred
// bytes.
const MAX_HEADER_PREFIX_BYTES: u64 = 4 * 1024 * 1024;

// A member's data area in this volume, in the order the headers list them.
#[derive(Clone, Debug)]
pub(super) struct Block {
    pub(super) data: ByteRange,
}

#[derive(Debug)]
pub(super) enum Step {
    Walked {
        moved: bool,
        damaged: Option<ByteRange>,
    },
    // The headers are enciphered and no proved password opens them.
    Locked(RarVolumeHeaderEncryption),
    // The bytes in this range make no RAR headers.
    Broken(ByteRange),
    Refuse(Emit),
}

#[derive(Debug, Default)]
pub(super) struct Walk {
    pub(super) facts: Option<RarVolumeFacts>,
    // Where each member's header lies in `facts`, by where its packed data
    // starts: the first header there, as a scan from the front finds it.
    // Filed wherever the facts are taken, so no look scans the headers.
    parts: HashMap<u64, usize>,
    // How far the members' data reaches up to each one, and the services':
    // the last of each is how far all of them do.
    members_reach: Vec<u64>,
    services_reach: Vec<u64>,
    // What the end record says of a volume after this one, once the walk
    // read an end record that arrived whole.
    more: Option<bool>,
    pub(super) ended: bool,
    pub(super) blocks: Vec<Block>,
    pub(super) locked: Option<RarVolumeHeaderEncryption>,
    // Where the next walk reads on from: every header before it was read
    // whole from bytes that have not changed since.
    pub(super) cursor: RarVolumeFactsCursor,
    // The password the cursor last stepped with: under another one it
    // begins again at the signature on its own.
    keyed: Keyed,
    // Which facts these are: a number no facts any walk read had before,
    // drawn each time they change, so a layout laid on them can tell
    // they did not.
    pub(super) stamp: u64,
    // The facts last handed to a layout, and how much of them still stands.
    handed: Handed,
}

// The facts a layout last took a volume on, by their stamp, and what of
// them every step since left standing: the members before `members` and
// the services before `services`. A stamp no facts have matches no layout.
#[derive(Debug)]
struct Handed {
    stamp: u64,
    members: usize,
    services: usize,
}

impl Default for Handed {
    fn default() -> Self {
        Self {
            stamp: 0,
            members: usize::MAX,
            services: usize::MAX,
        }
    }
}

static STAMPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn next_stamp() -> u64 {
    STAMPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
}

// A password kept to compare with, never shown.
#[derive(Default)]
struct Keyed(Option<Zeroizing<String>>);

impl std::fmt::Debug for Keyed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Keyed")
    }
}

// Where each walk's image began on this thread, for a test: 0 for every
// run in hand.
#[cfg(test)]
pub(super) mod imaged {
    use std::cell::RefCell;

    thread_local! {
        static IMAGED: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
    }

    pub(crate) fn note(at: u64) {
        IMAGED.with_borrow_mut(|imaged| imaged.push(at));
    }

    pub(crate) fn take() -> Vec<u64> {
        IMAGED.with(RefCell::take)
    }
}

// Where each walk began on this thread, for a test: 0 from the signature.
#[cfg(test)]
pub(super) mod began {
    use std::cell::RefCell;

    thread_local! {
        static BEGAN: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
    }

    pub(crate) fn note(at: u64) {
        BEGAN.with_borrow_mut(|began| began.push(at));
    }

    pub(crate) fn take() -> Vec<u64> {
        BEGAN.with(RefCell::take)
    }
}

// Every fact of a volume but its members and services.
fn scalars(facts: &RarVolumeFacts) -> RarVolumeFacts {
    let RarVolumeFacts {
        format,
        volume_number,
        more_volumes,
        is_solid,
        is_encrypted,
        is_volume,
        has_recovery_record,
        is_locked,
        has_authenticity_verification,
        has_locator,
        quick_open_offset,
        headers_from_quick_open,
        recovery_record_offset,
        original_name,
        original_name_raw,
        original_creation_time_ns,
        members: _,
        services: _,
    } = facts;
    RarVolumeFacts {
        format: *format,
        volume_number: *volume_number,
        more_volumes: *more_volumes,
        is_solid: *is_solid,
        is_encrypted: *is_encrypted,
        is_volume: *is_volume,
        has_recovery_record: *has_recovery_record,
        is_locked: *is_locked,
        has_authenticity_verification: *has_authenticity_verification,
        has_locator: *has_locator,
        quick_open_offset: *quick_open_offset,
        headers_from_quick_open: *headers_from_quick_open,
        recovery_record_offset: *recovery_record_offset,
        original_name: original_name.clone(),
        original_name_raw: original_name_raw.clone(),
        original_creation_time_ns: *original_creation_time_ns,
        members: Vec::new(),
        services: Vec::new(),
    }
}

// Whether a step's delta changes the facts held before it, in the work of
// the delta: the members and services it states again, and the rest.
fn changes(held: Option<&RarVolumeFacts>, delta: &RarVolumeFactsDelta) -> bool {
    let Some(held) = held else {
        return true;
    };
    held.members.get(delta.members_from..) != Some(delta.facts.members.as_slice())
        || held.services.get(delta.services_from..) != Some(delta.facts.services.as_slice())
        || scalars(held) != scalars(&delta.facts)
}

// The facts held before a step with its delta applied: what `step` returns.
fn applied(held: Option<RarVolumeFacts>, delta: &RarVolumeFactsDelta) -> RarVolumeFacts {
    match held {
        Some(mut facts) => {
            delta.apply_to(&mut facts);
            facts
        }
        // Only a step from the signature follows no facts, and it states
        // them all.
        None => delta.facts.clone(),
    }
}

fn signature_len(facts: &RarVolumeFacts) -> u64 {
    match facts.archive_format() {
        ArchiveFormat::Rar5 => 8,
        ArchiveFormat::Rar4 | ArchiveFormat::Rar14 => 7,
    }
}

// Where the last data area the headers name ends: every byte before it is
// a header or data the headers place.
pub(crate) fn data_end(facts: &RarVolumeFacts) -> u64 {
    let members = facts
        .members
        .iter()
        .map(|member| member.data_offset.saturating_add(member.data_size));
    let services = facts
        .services
        .iter()
        .map(|service| service.data_offset.saturating_add(service.data_size));
    members.chain(services).fold(signature_len(facts), u64::max)
}

// How far data areas reach up to each one, filed on from `from`: what was
// filed before it stands.
fn file_reach(filed: &mut Vec<u64>, from: usize, areas: impl Iterator<Item = (u64, u64)>) {
    filed.truncate(from);
    let mut reach = filed.last().copied().unwrap_or(0);
    filed.extend(areas.map(|(at, len)| {
        reach = reach.max(at.saturating_add(len));
        reach
    }));
}

// The first byte at or after `from` the walk may not read.
fn hole(kept: &Kept, from: u64, closed: bool) -> u64 {
    let mut at = from;
    for (range, _, provenance) in kept.runs_from(from) {
        if !readable(provenance, closed) || range.end <= at {
            continue;
        }
        if range.start > at {
            break;
        }
        at = range.end;
    }
    at
}

// Whether a byte past `from` arrived damaged.
fn damaged_past(kept: &Kept, from: u64) -> bool {
    kept.runs_from(from)
        .any(|(range, _, provenance)| provenance.is_damaged() && range.end > from)
}

// The damaged run a byte sits in.
fn damaged_at(kept: &Kept, at: u64) -> Option<ByteRange> {
    kept.runs_from(at)
        .take_while(|(range, _, _)| range.start <= at)
        .find(|(range, _, provenance)| provenance.is_damaged() && range.contains(at))
        .map(|(range, _, _)| range)
}

// A file header as a physical walk reads it, to hold a Quick Open cache to.
#[derive(PartialEq, Eq)]
struct MemberIdentity {
    name: String,
    data_offset: u64,
    data_size: u64,
    split_before: bool,
    split_after: bool,
}

enum QuickOpenCrossCheck {
    Agreed,
    Inconclusive,
    Mismatch,
}

// The file headers a physical walk finds, with the Quick Open cache
// suppressed; `None` when the walk does not run cleanly.
fn physical_member_identities(
    kept: &Kept,
    closed: bool,
    password: Option<&str>,
    kdf: &KdfCache,
) -> Option<Vec<MemberIdentity>> {
    let mut image = SparseImage::of(kept, closed);
    if unrar_rs::signature::read_signature(&mut image).ok()? != ArchiveFormat::Rar5 {
        return None;
    }
    let parsed = unrar_rs::header::parse_all_headers_with_kdf_cache_and_options(
        &mut image,
        password,
        kdf,
        unrar_rs::header::HeaderParseOptions {
            allow_quick_open: false,
        },
    )
    .ok()?;
    Some(
        parsed
            .files
            .iter()
            .map(|file| MemberIdentity {
                name: file.header.name.clone(),
                data_offset: file.header.data_offset,
                data_size: file.header.data_size,
                split_before: file.header.split_before,
                split_after: file.header.split_after,
            })
            .collect(),
    )
}

fn quick_open_cross_check(
    facts: &RarVolumeFacts,
    kept: &Kept,
    closed: bool,
    password: Option<&str>,
    kdf: &KdfCache,
) -> QuickOpenCrossCheck {
    let claimed: Vec<MemberIdentity> = facts
        .members
        .iter()
        .map(|member| MemberIdentity {
            name: member.name.clone(),
            data_offset: member.data_offset,
            data_size: member.data_size,
            split_before: member.split_before,
            split_after: member.split_after,
        })
        .collect();
    let physical = physical_member_identities(kept, closed, password, kdf);
    if physical.as_deref() == Some(claimed.as_slice()) {
        return QuickOpenCrossCheck::Agreed;
    }
    let walk_stopped_short = physical
        .as_deref()
        .is_none_or(|walked| walked.len() < claimed.len() && claimed.starts_with(walked));
    if !closed && walk_stopped_short {
        return QuickOpenCrossCheck::Inconclusive;
    }
    QuickOpenCrossCheck::Mismatch
}

// Where a walk ran short, as the volume's length judges it. Over an image
// that states no end, as the store's does, unrar-rs answers a walk short
// inside a header whose size it read with that header's end. A header that
// crosses the volume's length would then end the volume once its size is
// read, with bytes before the length still on their way, and say every byte
// to the header's end damaged. Over an image that states its length, a
// header past it is answered one byte past where the bytes stop, and that
// is the answer the length judges: a walk short past the length, on headers
// placing no data past it, is asked again over the image stating the length.
fn past_length(
    facts: &RarVolumeFacts,
    short_at: u64,
    length: u64,
    kept: &Kept,
    password: Option<&str>,
    kdf: &Arc<KdfCache>,
    closed: bool,
) -> Option<u64> {
    let stated = RarArchive::parse_volume_facts_walk_with_shared_kdf_cache(
        SparseImage::of(kept, closed).ending_at(length),
        password,
        Arc::clone(kdf),
    );
    #[cfg(not(test))]
    let _ = facts;
    // Stating the length changes where the walk says it ran short, and
    // nothing it read.
    #[cfg(test)]
    assert_eq!(
        stated.as_ref().ok().map(|stated| &stated.facts),
        Some(facts),
        "a walk over the image stating its length reads the same headers"
    );
    Some(
        stated
            .ok()
            .and_then(|stated| stated.short_at)
            .unwrap_or(short_at),
    )
}

impl Walk {
    // Facts read before, as a checkpoint kept them.
    pub(super) fn restore(&mut self, facts: Option<RarVolumeFacts>) {
        self.facts = facts;
        self.file_from(0, 0);
        self.stamp = next_stamp();
        self.handed = Handed::default();
    }

    // The header of the part whose packed data starts at `data`, as the
    // walk read it.
    pub(super) fn part_at(&self, data: u64) -> Option<&unrar_rs::RarVolumeMemberFacts> {
        let members = &self.facts.as_ref()?.members;
        #[cfg(test)]
        super::counts::bump(|counts| counts.parts_compared += 1);
        let part = members.get(*self.parts.get(&data)?)?;
        (part.data_offset == data).then_some(part)
    }

    // File the facts held now by what is looked up of them: the members from
    // `members` on and the services from `services` on. Those before are the
    // ones filed already, so a step costs what it read and not what it holds.
    fn file_from(&mut self, members: usize, services: usize) {
        for (at, block) in self.blocks.iter().enumerate().skip(members) {
            if self.parts.get(&block.data.start) == Some(&at) {
                self.parts.remove(&block.data.start);
            }
        }
        self.blocks.truncate(members);
        let (read, serving) = self.facts.as_ref().map_or((&[][..], &[][..]), |facts| {
            (
                facts.members.get(members..).unwrap_or_default(),
                facts.services.get(services..).unwrap_or_default(),
            )
        });
        #[cfg(test)]
        super::counts::bump(|counts| counts.filed += read.len() + serving.len());
        for (at, part) in read.iter().enumerate() {
            self.parts.entry(part.data_offset).or_insert(members + at);
        }
        self.blocks.extend(read.iter().map(|member| Block {
            data: ByteRange::at(member.data_offset, member.data_size),
        }));
        file_reach(
            &mut self.members_reach,
            members,
            read.iter()
                .map(|member| (member.data_offset, member.data_size)),
        );
        file_reach(
            &mut self.services_reach,
            services,
            serving
                .iter()
                .map(|service| (service.data_offset, service.data_size)),
        );
    }

    // Where the last data area the facts name ends, as `data_end` reads it
    // of them.
    fn data_end(&self) -> Option<u64> {
        let facts = self.facts.as_ref()?;
        let reach = signature_len(facts)
            .max(self.members_reach.last().copied().unwrap_or(0))
            .max(self.services_reach.last().copied().unwrap_or(0));
        #[cfg(test)]
        assert_eq!(reach, data_end(facts));
        Some(reach)
    }

    // A layout took the volume on the facts it holds now.
    pub(super) fn handed(&mut self) {
        self.handed = Handed {
            stamp: self.stamp,
            ..Handed::default()
        };
    }

    // What changed since the facts stamped `stamp` were handed to a layout,
    // as one delta from the first member and service any step since stated
    // again, with the facts as they are now: none when those were not the
    // facts last handed on. The layout takes it in the work of the delta.
    pub(super) fn delta_since(&self, stamp: u64) -> Option<RarVolumeFactsDelta> {
        let facts = self.facts.as_ref()?;
        if self.handed.stamp != stamp {
            return None;
        }
        let members_from = self.handed.members.min(facts.members.len());
        let services_from = self.handed.services.min(facts.services.len());
        Some(RarVolumeFactsDelta {
            facts: RarVolumeFacts {
                members: facts.members[members_from..].to_vec(),
                services: facts.services[services_from..].to_vec(),
                ..scalars(facts)
            },
            members_from,
            services_from,
            short_at: None,
        })
    }

    // How far the headers place bytes: nothing before any are read, every
    // byte once the volume has ended.
    pub(super) fn reach(&self) -> Option<u64> {
        let reach = self.data_end()?;
        Some(match self.ended {
            true => u64::MAX,
            false => reach,
        })
    }

    // The first byte the next walk needs and may not read yet.
    pub(super) fn hole(&self, kept: &Kept, closed: bool) -> u64 {
        hole(kept, self.data_end().unwrap_or(0), closed)
    }

    // Whether a hole at `at` is the main header, the first header after
    // the signature, or the signature itself.
    pub(super) fn at_main_header(&self, at: u64) -> bool {
        at <= self.facts.as_ref().map_or(SIGNATURE, signature_len)
    }

    // Whether the volume is one of a set. Only the main header sets the
    // volume flag, so a set flag is its word at once; a clear one is its
    // word once the walk is known to have read the main header: it has
    // ended, or it read a file or service header, which only follow the
    // main header in either format. A walk short of the main header
    // reports the flag clear; enciphered headers make that walk common.
    pub(super) fn in_set(&self) -> Option<bool> {
        let facts = self.facts.as_ref()?;
        match (
            facts.is_volume,
            self.ended || super::claim::read_main(facts),
        ) {
            (true, _) => Some(true),
            (false, true) => Some(false),
            (false, false) => None,
        }
    }

    // Whether a volume follows this one: never, for an archive that is no
    // set; otherwise what the end record says, once the walk has read it
    // whole.
    pub(super) fn successor(&self) -> Option<bool> {
        match self.in_set()? {
            false => Some(false),
            true => self.more,
        }
    }

    // Whether the volume's last file header says its file goes on into the
    // next volume.
    pub(super) fn continues(&self) -> bool {
        self.facts
            .as_ref()
            .and_then(|facts| facts.members.last())
            .is_some_and(|member| member.split_after)
    }

    // Whether a volume follows this one: its end record says so, or its
    // last file header says the file goes on in the next.
    pub(super) fn followed(&self) -> bool {
        self.successor() == Some(true) || self.continues()
    }

    // Whether no volume follows this one.
    pub(super) fn is_last(&self) -> bool {
        self.successor() == Some(false)
    }

    // Where the next step reads on from under `password`, when it truly
    // reads on: the cursor holds a resume, and it was keyed with this same
    // password, since under another one it begins at the signature.
    pub(super) fn resumes(&self, password: Option<&str>) -> Option<u64> {
        let keyed = self.keyed.0.as_deref().map(String::as_str);
        self.cursor.resumes_at().filter(|_| keyed == password)
    }

    // The first byte the next step can read. A step reading on reads nothing
    // before its resume, so the runs ending at or before it need not be in
    // its image. Every run is, from the signature, whenever
    // (a) the cursor holds no resume (`resumes_at()` is None),
    // (b) the password differs from the one the cursor last stepped with,
    // (c) the headers read so far carry a Quick Open locator
    //     (`has_locator` or `quick_open_offset`), whose records the step may
    //     read wherever they lie, or
    // (d) the volume is not known to be RAR5: a RAR4 step can read owner
    //     records anywhere in the volume, and a RAR 1.4 one reads from the
    //     signature every time.
    pub(super) fn image_from(&self, password: Option<&str>) -> u64 {
        let Some(at) = self.resumes(password) else {
            return 0;
        };
        match &self.facts {
            Some(facts)
                if facts.archive_format() == ArchiveFormat::Rar5
                    && !facts.has_locator
                    && facts.quick_open_offset.is_none() =>
            {
                at
            }
            _ => 0,
        }
    }

    // A kept byte changed from `at` on: a walk that read on past it begins
    // again from the signature, and one short of it reads on.
    pub(super) fn changed_from(&mut self, at: u64) {
        if self.cursor.resumes_at().is_some_and(|resumes| at < resumes) {
            self.cursor.restart();
        }
    }

    // Walk again over what is kept: the store steps only a volume something
    // the walk reads changed for.
    pub(super) fn step(
        &mut self,
        kept: &mut Kept,
        length: Option<u64>,
        password: Option<&str>,
        kdf: &Arc<KdfCache>,
        closed: bool,
    ) -> Step {
        #[cfg(test)]
        let collected = crate::kept::collected::count();
        let step = self.read(kept, length, password, kdf, closed);
        // A walk looks only at the runs about the bytes it asks after: it
        // never collects every run in hand.
        #[cfg(test)]
        assert_eq!(
            crate::kept::collected::count(),
            collected,
            "a walk collected every run in hand"
        );
        step
    }

    fn read(
        &mut self,
        kept: &mut Kept,
        length: Option<u64>,
        password: Option<&str>,
        kdf: &Arc<KdfCache>,
        closed: bool,
    ) -> Step {
        let signature = ByteRange::new(0, length.map_or(SIGNATURE, |length| length.min(SIGNATURE)));
        kept.want(signature);
        if hole(kept, 0, closed) < signature.end {
            return self.waiting(kept, closed, false);
        }
        #[cfg(test)]
        began::note(self.cursor.resumes_at().unwrap_or(0));
        let from = self.image_from(password);
        #[cfg(test)]
        imaged::note(from);
        let image = SparseImage::past(kept, closed, from);
        let walked = self.cursor.step_delta(image, password, Arc::clone(kdf));
        self.keyed = Keyed(password.map(|password| Zeroizing::new(password.to_owned())));
        let delta = match walked {
            Ok(delta) => delta,
            Err(RarError::EncryptedArchive) => {
                let image = SparseImage::of(kept, closed);
                return match RarArchive::parse_volume_header_encryption(image) {
                    Ok(encryption) => {
                        self.locked = Some(encryption);
                        Step::Locked(encryption)
                    }
                    Err(_) => Step::Broken(self.broken(kept, closed)),
                };
            }
            Err(
                RarError::UnsupportedEncryption { .. }
                | RarError::UnsupportedEncryptionKdf { .. }
                | RarError::InvalidPassword
                | RarError::WrongPassword { .. },
            ) => return Step::Refuse(Emit::NeedsEngine(Why::EncryptedHeader)),
            Err(_) => return self.unparsed(kept, length, closed),
        };
        self.locked = None;
        if delta.facts.headers_from_quick_open {
            // A Quick Open answer is a walk from the signature: its delta
            // states every member and service.
            debug_assert_eq!((delta.members_from, delta.services_from), (0, 0));
            match quick_open_cross_check(&delta.facts, kept, closed, password, kdf) {
                QuickOpenCrossCheck::Agreed => {}
                QuickOpenCrossCheck::Inconclusive => return self.waiting(kept, closed, false),
                QuickOpenCrossCheck::Mismatch => {
                    return Step::Refuse(Emit::NeedsEngine(Why::Unsupported));
                }
            }
        }
        self.accept(delta, kept, length, password, kdf, closed)
    }

    fn accept(
        &mut self,
        delta: RarVolumeFactsDelta,
        kept: &mut Kept,
        length: Option<u64>,
        password: Option<&str>,
        kdf: &Arc<KdfCache>,
        closed: bool,
    ) -> Step {
        #[cfg(test)]
        super::counts::bump(|counts| counts.read_members += delta.facts.members.len());
        // A header whose data ends past what a position can say is one the
        // parser would not read, wherever its size was stated: a Quick Open
        // record states one no walk of the volume was held to.
        if !holds(&delta.facts) {
            self.cursor.restart();
            return self.unparsed(kept, length, closed);
        }
        let differs = changes(self.facts.as_ref(), &delta);
        // What stands of the facts last handed to a layout.
        self.handed.members = self.handed.members.min(delta.members_from);
        self.handed.services = self.handed.services.min(delta.services_from);
        let facts = applied(self.facts.take(), &delta);
        let short_at = delta.short_at;
        self.facts = Some(facts);
        self.file_from(delta.members_from, delta.services_from);
        let reach = self.data_end().unwrap_or(0);
        let Some(facts) = self.facts.as_ref() else {
            return self.waiting(kept, closed, false);
        };
        let past = match (short_at, length) {
            (Some(short_at), Some(length)) if short_at > length && reach <= length => {
                past_length(facts, short_at, length, kept, password, kdf, closed)
            }
            _ => short_at,
        };
        let ended = match (past, length) {
            (None, _) => true,
            (Some(short_at), Some(length)) => short_at > length,
            (Some(_), None) => false,
        };
        let mut damaged = None;
        if let (true, Some(short_at), Some(length)) = (ended, past, length) {
            // Data that runs past the volume's length is judged only at its
            // close: until then that length is its producer's word for now
            // and may yet move.
            if reach > length {
                if closed {
                    damaged = Some(ByteRange::new(length, reach));
                }
            } else if RarArchive::parse_volume_facts_with_shared_kdf_cache(
                SparseImage::of(kept, closed),
                password,
                Arc::clone(kdf),
            )
            .is_err()
            {
                damaged = Some(ByteRange::new(length, short_at.max(length)));
            }
        }
        if let (false, Some(short_at)) = (ended, short_at) {
            let end = length.map_or(short_at, |length| short_at.min(length));
            kept.want(ByteRange::new(reach, end.max(reach)));
        }
        // The end record lies past the last data area: a damaged byte there
        // may be its own.
        let more = (short_at.is_none() && !damaged_past(kept, reach)).then_some(facts.more_volumes);
        let moved = differs || self.ended != ended || self.more != more;
        if differs {
            self.stamp = next_stamp();
        }
        self.more = more;
        self.ended = ended;
        match damaged {
            Some(range) => Step::Walked {
                moved,
                damaged: Some(range),
            },
            None => self.waiting(kept, closed, moved),
        }
    }

    // The walk waits on its next bytes; when those arrived damaged, say so.
    fn waiting(&self, kept: &Kept, closed: bool, moved: bool) -> Step {
        let damaged = match self.ended || closed {
            true => None,
            false => damaged_at(kept, self.hole(kept, closed)),
        };
        Step::Walked { moved, damaged }
    }

    // A walk that read no header: before any is read, a prefix too short to
    // hold the main header, which more bytes answer, until the prefix shown
    // is past the ceiling or nothing more will arrive.
    fn unparsed(&mut self, kept: &mut Kept, length: Option<u64>, closed: bool) -> Step {
        let prefix = hole(kept, 0, closed);
        let whole = length.is_some_and(|length| prefix >= length);
        if self.facts.is_some() || closed || whole || prefix > MAX_HEADER_PREFIX_BYTES {
            return Step::Broken(self.broken(kept, closed));
        }
        let end = length.map_or(prefix * 2, |length| length.min(prefix * 2));
        kept.want(ByteRange::new(0, end));
        self.waiting(kept, closed, false)
    }

    // The bytes a walk that failed read: from the last data area to the
    // first byte it could not see, or from the front.
    fn broken(&self, kept: &Kept, closed: bool) -> ByteRange {
        let from = self.data_end().unwrap_or(0);
        let end = hole(kept, from, closed);
        match end > from {
            true => ByteRange::new(from, end),
            false => ByteRange::new(0, hole(kept, 0, closed)),
        }
    }
}

// Whether every data area the headers state ends where a position can say.
fn holds(facts: &RarVolumeFacts) -> bool {
    let members = facts
        .members
        .iter()
        .map(|member| (member.data_offset, member.data_size));
    let services = facts
        .services
        .iter()
        .map(|service| (service.data_offset, service.data_size));
    members
        .chain(services)
        .all(|(at, len)| span_end(at, len).is_some())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use weaver_graph::Provenance;

    use super::*;

    // A kept volume of many pieces, each with gaps and runs of every kind.
    fn scattered() -> Kept {
        let mut kept = Kept::default();
        let kinds = [
            Provenance::Fresh,
            Provenance::Damaged,
            Provenance::Repaired,
            Provenance::Refuted,
            Provenance::Lost,
        ];
        for piece in 0..40u64 {
            let start = piece * 100;
            kept.want(ByteRange::new(start, start + 60));
            for run in 0..4u64 {
                if (piece + run) % 3 == 2 {
                    continue;
                }
                let at = start + run * 15;
                let kind = kinds[((piece * 7 + run) % kinds.len() as u64) as usize];
                kept.absorb(ByteRange::new(at, at + 10), &[piece as u8; 10], kind);
            }
        }
        kept
    }

    fn hole_collected(kept: &Kept, from: u64, closed: bool) -> u64 {
        let mut at = from;
        for (range, _, provenance) in kept.runs() {
            if !readable(provenance, closed) || range.end <= at {
                continue;
            }
            if range.start > at {
                break;
            }
            at = range.end;
        }
        at
    }

    fn damaged_past_collected(kept: &Kept, from: u64) -> bool {
        kept.runs()
            .into_iter()
            .any(|(range, _, provenance)| provenance.is_damaged() && range.end > from)
    }

    fn damaged_at_collected(kept: &Kept, at: u64) -> Option<ByteRange> {
        kept.runs()
            .into_iter()
            .find(|(range, _, provenance)| provenance.is_damaged() && range.contains(at))
            .map(|(range, _, _)| range)
    }

    // A volume said to end inside a header, past its size field, with a
    // byte of the header before that length still missing: the walk waits
    // for the byte, and only then ends the volume and says the one byte past
    // its length damaged, as when unrar-rs answered a walk short inside a
    // header one byte past where its bytes stop. unrar-rs now answers the
    // header's end, past the length.
    #[test]
    fn a_header_across_the_volume_length_ends_it_once_the_bytes_before_are_in() {
        use super::super::tests::writer::{Item, Options, Version, write};

        let volume = write(
            &[
                Item::File("alpha.bin", crate::testing::payload(1, 3_000)),
                Item::File("beta.bin", crate::testing::payload(2, 3_000)),
            ],
            &Options::new(Version::Rar5),
        )
        .remove(0);
        let whole =
            RarArchive::parse_volume_facts(Cursor::new(volume.clone()), None).expect("the volume");
        let alpha = &whole.members[0];
        let beta = &whole.members[1];
        // Beta's header runs from alpha's data end to beta's data.
        let header = alpha.data_offset + alpha.data_size;
        assert!(beta.data_offset > header + 20);
        let length = header + 16;
        let missing = ByteRange::new(header + 8, header + 10);
        let mut kept = Kept::default();
        kept.want(ByteRange::new(0, length));
        for range in [
            ByteRange::new(0, missing.start),
            ByteRange::new(missing.end, length),
        ] {
            kept.absorb(
                range,
                &volume[range.start as usize..range.end as usize],
                Provenance::Fresh,
            );
        }
        let kdf = Arc::new(KdfCache::new());
        // unrar-rs, over the image as the store builds it, asks for the
        // header's end.
        let raw = RarArchive::parse_volume_facts_walk_with_shared_kdf_cache(
            SparseImage::of(&kept, false),
            None,
            Arc::clone(&kdf),
        )
        .expect("a walk");
        assert_eq!(raw.short_at, Some(beta.data_offset));
        let mut walk = Walk::default();
        let step = walk.step(&mut kept, Some(length), None, &kdf, false);
        assert!(!walk.ended, "{step:?}");
        assert!(
            matches!(step, Step::Walked { damaged: None, .. }),
            "{step:?}"
        );
        kept.absorb(
            missing,
            &volume[missing.start as usize..missing.end as usize],
            Provenance::Fresh,
        );
        let step = walk.step(&mut kept, Some(length), None, &kdf, false);
        assert!(walk.ended, "{step:?}");
        assert!(
            matches!(
                step,
                Step::Walked { damaged: Some(range), .. } if range == ByteRange::new(length, length + 1)
            ),
            "{step:?}"
        );
        assert_eq!(
            walk.facts.as_ref().map(|facts| facts.members.len()),
            Some(1)
        );
    }

    // Read from the runs about an offset, the walk's questions answer as
    // they did over every run collected, at every offset, and collect none.
    #[test]
    fn walk_run_lookups_from_an_offset_answer_as_over_every_run() {
        let kept = scattered();
        assert!(kept.runs().len() > 80);
        for at in 0..4_200 {
            let collected = crate::kept::collected::count();
            let found = (
                hole(&kept, at, false),
                hole(&kept, at, true),
                damaged_past(&kept, at),
                damaged_at(&kept, at),
            );
            assert_eq!(crate::kept::collected::count(), collected, "at {at}");
            assert_eq!(
                found,
                (
                    hole_collected(&kept, at, false),
                    hole_collected(&kept, at, true),
                    damaged_past_collected(&kept, at),
                    damaged_at_collected(&kept, at),
                ),
                "at {at}"
            );
        }
    }

    // Headers stating a data area no position says the end of, a member's
    // or a service's, are answered as headers that do not parse: they are
    // not taken, and the closed volume's bytes make no RAR headers.
    #[test]
    fn a_data_area_ending_past_any_position_is_answered_as_headers_that_do_not_parse() {
        use super::super::tests::writer::{Item, Options, Version, write};

        let mut options = Options::new(Version::Rar5);
        options.recovery = true;
        let volume = write(
            &[Item::File("alpha.bin", crate::testing::payload(1, 3_000))],
            &options,
        )
        .remove(0);
        let read =
            RarArchive::parse_volume_facts(Cursor::new(volume.clone()), None).expect("the volume");
        assert_eq!((read.members.len(), read.services.len()), (1, 1));
        let whole = ByteRange::new(0, volume.len() as u64);
        let kdf = Arc::new(KdfCache::new());
        let accepted = |facts: &RarVolumeFacts| {
            let mut kept = Kept::default();
            kept.want(whole);
            kept.absorb(whole, &volume, Provenance::Fresh);
            let mut walk = Walk::default();
            let delta = RarVolumeFactsDelta {
                facts: facts.clone(),
                members_from: 0,
                services_from: 0,
                short_at: None,
            };
            let step = walk.accept(delta, &mut kept, Some(whole.end), None, &kdf, true);
            (step, walk.facts.is_some())
        };
        let (step, taken) = accepted(&read);
        assert!(
            matches!(step, Step::Walked { damaged: None, .. }),
            "{step:?}"
        );
        assert!(taken);
        let mut member = read.clone();
        member.members[0].data_size = u64::MAX;
        let mut service = read.clone();
        service.services[0].data_size = u64::MAX;
        let mut start = read.clone();
        start.services[0].data_offset = 1 << 63;
        for facts in [member, service, start] {
            let (step, taken) = accepted(&facts);
            assert!(matches!(step, Step::Broken(_)), "{step:?}");
            assert!(!taken);
        }
    }
}
