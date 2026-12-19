// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use crate::jobs::model::JobSpec;
use weaver_server_base::jobs::ids::{JobId, MessageId, NzbFileId, SegmentId};

// A work item representing a segment to download.
#[derive(Clone)]
pub struct DownloadWork {
    // Attached at dispatch; queued articles do not allocate counters.
    pub counters: Option<Arc<crate::pipeline::queue::JobCounters>>,
    pub segment_id: SegmentId,
    pub message_id: MessageId,
    // The file's newsgroups, shared by every segment of the file rather than
    // cloned per segment.
    pub groups: Arc<[String]>,
    pub priority: u32,
    pub byte_estimate: u32,
    pub retry_count: u32,
    // Whether this segment belongs to a recovery file (PAR2 repair blocks).
    pub is_recovery: bool,
    // Whether pipeline progress is explicitly waiting for this segment.
    //
    // This is deliberately orthogonal to `is_recovery`: PAR2 completion work
    // and the bounded direct-store identity probe wave both need to lead the
    // ordinary queue. The flag changes dispatch eligibility only.
    pub completion_critical: bool,
    // Servers to skip for this download (e.g. after decode failure from that server).
    pub exclude_servers: weaver_nntp::ServerSet,
    // Transport-rotation hint: the server whose established connection just
    // failed for this segment. Selection avoids it on the next attempt so the
    // retry lands elsewhere when an alternative exists. Unlike `exclude_servers`, it
    // never counts toward article-not-found exhaustion, so one transient
    // timeout can never help declare an article missing. Replaced (not
    // accumulated) on each transport failure; advisory only, so an index left
    // stale by a pool rebuild merely skips one server for one attempt.
    pub avoid_server: Option<usize>,
    // Where the work sat in its queue when it was taken, if it came from one.
    pub place: Option<QueuePlace>,
}

// Where an item sat in its queue when it was taken, and the servers it was
// excluded from then. An item a server refused since goes back to this
// place instead of the tail, so the servers after it ask it before the
// articles behind it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueuePlace {
    key: Key,
    exclude_servers: weaver_nntp::ServerSet,
}

impl DownloadWork {
    // The fields a queue predicate reads, as a queued item shows them.
    pub fn view(&self) -> QueuedWork<'_> {
        QueuedWork {
            segment_id: self.segment_id,
            priority: self.priority,
            byte_estimate: self.byte_estimate,
            retry_count: self.retry_count,
            is_recovery: self.is_recovery,
            completion_critical: self.completion_critical,
            exclude_servers: self.exclude_servers,
            avoid_server: self.avoid_server,
            item: std::marker::PhantomData,
        }
    }
}

// What a queue predicate sees of one queued item: everything dispatch
// decides on, read in place, without the message id or newsgroups the item
// is fetched by.
#[derive(Clone, Copy, Debug)]
pub struct QueuedWork<'a> {
    pub segment_id: SegmentId,
    pub priority: u32,
    pub byte_estimate: u32,
    pub retry_count: u32,
    pub is_recovery: bool,
    pub completion_critical: bool,
    pub exclude_servers: weaver_nntp::ServerSet,
    pub avoid_server: Option<usize>,
    // Read in place from a queued item, which it may not outlive.
    pub(crate) item: std::marker::PhantomData<&'a ()>,
}

impl QueuedWork<'_> {
    // Whether the work is steered off a server: excluded from one or hinted
    // away from one.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    fn is_steered(&self) -> bool {
        !self.exclude_servers.is_empty() || self.avoid_server.is_some()
    }
}

// One item taken off a queue, or on its way onto one. An article the queue
// was built with carries no message id: it is read from the job's article
// list when the item is dispatched, so a queued article holds no copy of it.
// Work that came back from dispatch keeps the id it was fetched by.
#[derive(Clone)]
pub struct QueueItem {
    pub segment_id: SegmentId,
    pub groups: Arc<[String]>,
    pub priority: u32,
    pub byte_estimate: u32,
    pub retry_count: u32,
    pub is_recovery: bool,
    pub completion_critical: bool,
    pub exclude_servers: weaver_nntp::ServerSet,
    pub avoid_server: Option<usize>,
    pub place: Option<QueuePlace>,
    message_id: Option<MessageId>,
    counters: Option<Arc<crate::pipeline::queue::JobCounters>>,
}

impl QueueItem {
    fn is_steered(&self) -> bool {
        !self.exclude_servers.is_empty() || self.avoid_server.is_some()
    }

    // The work to dispatch. The message id of an article the queue was built
    // with is the one its part has in use in `spec`; None when `spec` holds
    // no such part, which a job's own queue never asks.
    pub fn into_work(self, spec: &JobSpec) -> Option<DownloadWork> {
        let message_id = match self.message_id {
            Some(message_id) => message_id,
            None => MessageId::new(
                spec.files
                    .get(self.segment_id.file_id.file_index as usize)?
                    .segment(self.segment_id.segment_number)?
                    .message_ids
                    .in_use(),
            ),
        };
        Some(DownloadWork {
            counters: self.counters,
            segment_id: self.segment_id,
            message_id,
            groups: self.groups,
            priority: self.priority,
            byte_estimate: self.byte_estimate,
            retry_count: self.retry_count,
            is_recovery: self.is_recovery,
            completion_critical: self.completion_critical,
            exclude_servers: self.exclude_servers,
            avoid_server: self.avoid_server,
            place: self.place,
        })
    }
}

impl From<DownloadWork> for QueueItem {
    fn from(work: DownloadWork) -> Self {
        Self {
            segment_id: work.segment_id,
            groups: work.groups,
            priority: work.priority,
            byte_estimate: work.byte_estimate,
            retry_count: work.retry_count,
            is_recovery: work.is_recovery,
            completion_critical: work.completion_critical,
            exclude_servers: work.exclude_servers,
            avoid_server: work.avoid_server,
            place: work.place,
            message_id: Some(work.message_id),
            counters: work.counters,
        }
    }
}

// Dispatch classes, in the order the queue serves them:
//
// 0. completion-critical work that is not recovery — PAR2 index bootstrap,
//    metadata discovery, the direct-store identity probe wave;
// 1. promoted PAR2 recovery blocks, which share the payload's connections and
//    lead it, because a repair cannot start until they land;
// 2. first articles — one article per file, marked by the owner of the queue.
//    They lead the payload so that the first round trips of a job sample
//    every file in it rather than the first file in it, which is what makes
//    "this post is not there any more" answerable in seconds instead of
//    after a whole file's worth of articles;
// 3. ordinary payload.
//
// Classes 0 and 1 are the completion-critical class and 2 and 3 the
// ordinary one; the rank leads the key, so the critical class is served
// first.
const COMPLETION_RANK_CRITICAL: u8 = 0;
const COMPLETION_RANK_PROMOTED_RECOVERY: u8 = 1;
const COMPLETION_RANK_FIRST_ARTICLE: u8 = 2;
const COMPLETION_RANK_ORDINARY: u8 = 3;

fn completion_rank_for(completion_critical: bool, is_recovery: bool, first_article: bool) -> u8 {
    if !completion_critical {
        if first_article {
            COMPLETION_RANK_FIRST_ARTICLE
        } else {
            COMPLETION_RANK_ORDINARY
        }
    } else if is_recovery {
        COMPLETION_RANK_PROMOTED_RECOVERY
    } else {
        COMPLETION_RANK_CRITICAL
    }
}

// The dispatch key of one queued item, packed into two words: the queue
// serves keys in ascending order of (class, priority, rank, sequence), where
// a lower priority number is served first, an unranked item sorts as the
// highest rank, and the sequence is insertion order. The sequence is unique
// within a queue, except that an item put back at its place keeps its own:
// no two items share a key, and the bit below the sequence, which says
// whether a rank was given, never decides an order.
//
// hi: class (2 bits) | priority (32) | rank, high 30 bits
// lo: rank, low 2 bits | sequence (61) | ranked (1)
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Hash)]
pub(crate) struct Key(u64, u64);

const SEQUENCE_BITS: u32 = 61;
const SEQUENCE_MASK: u64 = (1 << SEQUENCE_BITS) - 1;

// Where insertion order starts. A first article some server has already
// said "not found" for goes back ahead of every first article none has
// asked, with a sequence counted down from here, so its walk to the next
// level starts as soon as a server of that level is free instead of after
// every untried first article has been asked once.
pub const SEQUENCE_START: u64 = 1 << 59;

// Whether a first article goes back ahead of the untried ones.
pub fn walks_ahead(first_article: bool, exclude_servers: weaver_nntp::ServerSet) -> bool {
    first_article && !exclude_servers.is_empty()
}

impl Key {
    // No item: a sequence no queue reaches.
    const NONE: Key = Key(u64::MAX, u64::MAX);
    // The first key of the ordinary class.
    const ORDINARY: Key = Key((COMPLETION_RANK_FIRST_ARTICLE as u64) << 62, 0);

    fn new(completion_rank: u8, priority: u32, rank: Option<u32>, sequence: u64) -> Self {
        debug_assert!(sequence < SEQUENCE_MASK);
        let rank_value = u64::from(rank.unwrap_or(u32::MAX));
        Key(
            (u64::from(completion_rank) << 62) | (u64::from(priority) << 30) | (rank_value >> 2),
            ((rank_value & 3) << 62)
                | ((sequence & SEQUENCE_MASK) << 1)
                | u64::from(rank.is_some()),
        )
    }

    fn completion_rank(self) -> u8 {
        (self.0 >> 62) as u8
    }

    fn completion_critical(self) -> bool {
        self.completion_rank() < COMPLETION_RANK_FIRST_ARTICLE
    }

    fn priority(self) -> u32 {
        (self.0 >> 30) as u32
    }

    fn rank(self) -> Option<u32> {
        (self.1 & 1 == 1).then_some((((self.0 & ((1 << 30) - 1)) << 2) | (self.1 >> 62)) as u32)
    }

    fn sequence(self) -> u64 {
        (self.1 >> 1) & SEQUENCE_MASK
    }

    fn with_priority_rank(self, priority: u32, rank: Option<u32>) -> Self {
        Key::new(self.completion_rank(), priority, rank, self.sequence())
    }
}

// One queued item in dispatch order: its place in the job, its size and
// whether it is recovery. Everything else an article the queue was built
// with is fetched by is the same for every article of its file, or read from
// the job's article list when it is dispatched; an item that carries more
// keeps it in `DownloadQueue::extras`.
#[derive(Clone, Copy)]
struct Entry {
    file_index: u32,
    segment_number: u32,
    byte_estimate: u32,
    // Bit 0: recovery. Above it, one past the item's index in `extras`, or
    // zero for an item without extras.
    meta: u32,
}

impl Entry {
    fn is_recovery(self) -> bool {
        self.meta & 1 == 1
    }

    fn extra(self) -> Option<usize> {
        (self.meta >> 1).checked_sub(1).map(|index| index as usize)
    }
}

// What a queued item carries beyond its entry: anything work back from
// dispatch, or work of another job, holds.
struct Extra {
    // The item's job when it is not the queue's.
    job_id: Option<JobId>,
    message_id: Option<MessageId>,
    // The item's newsgroups when they are not its file's.
    groups: Option<Arc<[String]>>,
    counters: Option<Arc<crate::pipeline::queue::JobCounters>>,
    retry_count: u32,
    exclude_servers: weaver_nntp::ServerSet,
    avoid_server: Option<usize>,
}

// The extras of the items that have them, by index, reusing freed slots.
#[derive(Default)]
struct Extras {
    slots: Vec<Option<Extra>>,
    free: Vec<u32>,
}

impl Extras {
    fn insert(&mut self, extra: Extra) -> u32 {
        if let Some(index) = self.free.pop() {
            self.slots[index as usize] = Some(extra);
            index
        } else {
            self.slots.push(Some(extra));
            (self.slots.len() - 1) as u32
        }
    }

    fn get(&self, index: usize) -> Option<&Extra> {
        self.slots.get(index).and_then(Option::as_ref)
    }

    fn take(&mut self, index: usize) -> Option<Extra> {
        let extra = self.slots.get_mut(index)?.take();
        if extra.is_some() {
            self.free.push(index as u32);
        }
        extra
    }

    fn iter_mut(&mut self) -> impl Iterator<Item = &mut Extra> {
        self.slots.iter_mut().flatten()
    }
}

// The keys of one file's queued items, by segment number: the place to
// find an item by its segment without a walk of the queue.
#[derive(Default)]
struct FileSlots {
    // Queued items of the file.
    queued: u32,
    // The newsgroups of the file's items that carry none of their own.
    groups: Option<Arc<[String]>>,
    // One key per segment number, `Key::NONE` where none is queued.
    dense: Vec<Key>,
    // A second queued item of a segment, or an item whose segment number is
    // far past the dense run.
    more: BTreeSet<(u32, Key)>,
    // The rank last given the file's ordinary items, and the priority it was
    // given at: an item put back at its place takes it, so a rank given
    // while the item was out still reaches it.
    rank: Option<(u32, u32)>,
}

impl FileSlots {
    fn insert(&mut self, segment_number: u32, key: Key) {
        self.queued += 1;
        let index = segment_number as usize;
        // The run grows to a segment number within the room reserved for the
        // file, or within twice its length: a stray far number cannot make
        // it allocate past what the file's articles need.
        if index >= self.dense.len()
            && (index < self.dense.capacity() || index <= self.dense.len().max(1024) * 2)
        {
            self.dense.resize(index + 1, Key::NONE);
        }
        match self.dense.get_mut(index) {
            Some(slot) if *slot == Key::NONE => *slot = key,
            _ => {
                self.more.insert((segment_number, key));
            }
        }
    }

    fn remove(&mut self, segment_number: u32, key: Key) {
        match self.dense.get_mut(segment_number as usize) {
            Some(slot) if *slot == key => *slot = Key::NONE,
            _ => {
                if !self.more.remove(&(segment_number, key)) {
                    return;
                }
            }
        }
        self.queued -= 1;
    }

    fn rekey(&mut self, segment_number: u32, old: Key, new: Key) {
        match self.dense.get_mut(segment_number as usize) {
            Some(slot) if *slot == old => *slot = new,
            _ => {
                if self.more.remove(&(segment_number, old)) {
                    self.more.insert((segment_number, new));
                }
            }
        }
    }

    fn keys_of(&self, segment_number: u32, out: &mut Vec<Key>) {
        if let Some(key) = self.dense.get(segment_number as usize)
            && *key != Key::NONE
        {
            out.push(*key);
        }
        if !self.more.is_empty() {
            out.extend(
                self.more
                    .range((segment_number, Key(0, 0))..=(segment_number, Key::NONE))
                    .map(|(_, key)| *key),
            );
        }
    }

    fn keys(&self) -> impl Iterator<Item = Key> + '_ {
        self.dense
            .iter()
            .copied()
            .filter(|key| *key != Key::NONE)
            .chain(self.more.iter().map(|(_, key)| *key))
    }
}

// Priority queue for download work items.
//
// Each queued item is one ordered-map entry of 32 bytes, its key in its
// file's slots, and, only for an item back from dispatch, an extra. The
// message id of an article the queue was built with is not held here: it is
// read from the job's article list when the item is dispatched.
pub struct DownloadQueue {
    // Every queued item in dispatch order.
    //
    // An ordered map rather than a heap so that a matching read can walk the
    // queue in dispatch order and stop at the first hit, and a removal takes
    // out only the matched entry: skipping an ineligible head costs a read,
    // not a pop and re-push of everything ahead of the match.
    order: BTreeMap<Key, Entry>,
    // Items in the completion-critical class.
    critical_len: usize,
    next_sequence: u64,
    // Counted down from SEQUENCE_START for first articles walking on.
    next_ahead_sequence: u64,
    // The job of the first item queued: an item of it names only its file
    // index.
    job_id: Option<JobId>,
    extras: Extras,
    // Queued items steered off a server: failure exclusions (escalated work
    // that may need a backfill lane) or a rotation hint. Maintained on
    // push/pop.
    excluded_work: usize,
    // How many of those items carry each distinct set of failure
    // exclusions (the empty set for an item with a rotation hint alone).
    // Maintained with `excluded_work`, so a question about what the steered
    // work may be served by is asked once per distinct set, never per item.
    steered_sets: HashMap<weaver_nntp::ServerSet, usize>,
    // Queued recovery items, which the restart checkpoint never holds back.
    // Maintained on push/pop.
    recovery_work: usize,
    // Items put in, counted up on every put, for the counts' stamp.
    puts: u64,
    // Where each file's queued items sit, maintained on every push, removal
    // and re-key. A caller that names the segments it moves finds them here,
    // not by a walk of the queue. A file's slots stay once made, so an item
    // put back costs the same as the first.
    files: HashMap<NzbFileId, FileSlots>,
    // One article per file — the lowest ordinal each file has. Held here
    // rather than on the work item so that every path that puts an article
    // back, including a requeue after a lane gave one up, lands it in the
    // leading class again without having to know it was a first article.
    first_articles: HashSet<SegmentId>,
    // Per server, where its last walk of this queue left off: every item
    // keyed below the floor was refused it, under the conditions its memo
    // names, except the ones put in below it since, which the floor records.
    // A change to the steering every item carries drops them all, so a floor
    // never hides an item the server may take. Indexed by server; empty
    // until one walks.
    scan_floors: Vec<Option<ScanFloor>>,
    // What the files' queued counts last answered the index bootstrap, the
    // list of index files it was answered for, and the counts' stamp then
    // (see [`Self::counts_stamp`]). Read again only while both still match.
    bootstrap_answer: Option<(CountsStamp, Arc<[u32]>, BootstrapAnswer)>,
}

// A value that differs after any change to a file's queued count: every item
// put in counts up the puts, which move one way only, and an item taken out
// with none put in shortens the queue. A re-key moves neither and changes no
// count.
type CountsStamp = (u64, usize);

pub type BootstrapAnswer = Result<(), crate::pipeline::download::worker::BlockedBy>;

// Where a walk of the queue starts or stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScanPoint {
    // Before the first item.
    Head,
    // At an item: the one a walk stopped at, or the lowest put in since.
    At(Key),
    // Past the last item.
    End,
}

// One server's floor: the walk starts at `from`, and `memo` says under
// which conditions the items below it were refused. `below` holds the keys
// put in below `from` since that the server may take; a walk visits them
// first, in order, so the floor never moves back.
struct ScanFloor {
    from: ScanPoint,
    memo: crate::pipeline::download::worker::ScanMemo,
    below: BTreeSet<Key>,
}

// Where a server's walk resumes: its floor, the memo it was recorded under,
// and the keys put in below it since.
pub(in crate::pipeline::download) type ScanResume = (
    ScanPoint,
    crate::pipeline::download::worker::ScanMemo,
    BTreeSet<Key>,
);

impl DownloadQueue {
    pub fn new() -> Self {
        Self {
            order: BTreeMap::new(),
            critical_len: 0,
            next_sequence: SEQUENCE_START,
            next_ahead_sequence: SEQUENCE_START,
            job_id: None,
            extras: Extras::default(),
            puts: 0,
            excluded_work: 0,
            steered_sets: HashMap::new(),
            recovery_work: 0,
            files: HashMap::new(),
            first_articles: HashSet::new(),
            scan_floors: Vec::new(),
            bootstrap_answer: None,
        }
    }

    fn counts_stamp(&self) -> CountsStamp {
        (self.puts, self.order.len())
    }

    // The answer `walk` gives for the files' queued counts and
    // `bootstrap_files`, walked only when a count changed or the list is
    // another one since it was last asked. The list is held, so the same
    // pointer is the same list.
    pub fn bootstrap_answer(
        &mut self,
        bootstrap_files: &Arc<[u32]>,
        walk: impl FnOnce(&Self) -> BootstrapAnswer,
    ) -> BootstrapAnswer {
        let at = self.counts_stamp();
        if let Some((kept_at, files, answer)) = &self.bootstrap_answer
            && *kept_at == at
            && Arc::ptr_eq(files, bootstrap_files)
        {
            return *answer;
        }
        let answer = walk(self);
        self.bootstrap_answer = Some((at, Arc::clone(bootstrap_files), answer));
        answer
    }

    // Takes `server`'s floor, leaving it none: where its walk may start, the
    // memo it was recorded under, and the keys put in below it since.
    pub(in crate::pipeline::download) fn take_scan_floor(
        &mut self,
        server: usize,
    ) -> Option<ScanResume> {
        let floor = self.scan_floors.get_mut(server)?.take()?;
        Some((floor.from, floor.memo, floor.below))
    }

    // Records that every item below `from` but those in `below` was refused
    // `server` under the conditions `memo` names.
    pub(in crate::pipeline::download) fn set_scan_floor(
        &mut self,
        server: usize,
        from: ScanPoint,
        memo: crate::pipeline::download::worker::ScanMemo,
        below: BTreeSet<Key>,
    ) {
        if self.scan_floors.len() <= server {
            self.scan_floors.resize_with(server + 1, || None);
        }
        self.scan_floors[server] = Some(ScanFloor { from, memo, below });
    }

    // An item keyed `key` was put in: a floor of a server that may take it and
    // stands above it records the key, and stays where it is. A server the
    // item is refused to, under the conditions its floor was recorded with,
    // records nothing: the item is one more refusal below it. Nothing is asked
    // where no server has walked, or of a floor already at or above the item.
    // Each other floor is asked once, and an item its exclusions do not
    // already refuse is weighed by the provider policy: its quota check and a
    // walk of the priority levels, so a step or so per server of the pool for
    // each floor. With every one of 50 servers holding a floor that is about
    // 2,500 steps for one item put in, and no allocation.
    fn record_below_floors(
        &mut self,
        key: Key,
        exclude_servers: weaver_nntp::ServerSet,
        byte_estimate: u32,
    ) {
        for (server, floor) in self.scan_floors.iter_mut().enumerate() {
            let Some(floor) = floor else {
                continue;
            };
            match floor.from {
                ScanPoint::At(from) if from <= key => {}
                ScanPoint::Head => {}
                _ if floor.memo.refuses(server, exclude_servers, byte_estimate) => {}
                _ => {
                    floor.below.insert(key);
                }
            }
        }
    }

    // A key left the queue: no floor keeps it, so what a floor records is
    // never more than what is queued.
    fn forget_below_floors(&mut self, key: Key) {
        for floor in self.scan_floors.iter_mut().flatten() {
            if !floor.below.is_empty() {
                floor.below.remove(&key);
            }
        }
    }

    // The first item `matches` takes among the keys `below` records, each
    // key visited leaving it, and then at or after `from`, in dispatch
    // order: every recorded key is below `from`. Says whether the item was a
    // recorded one, which leaves the walk's place at `from`.
    pub(crate) fn find_resumed(
        &self,
        below: &mut BTreeSet<Key>,
        from: ScanPoint,
        mut matches: impl FnMut(&QueuedWork<'_>) -> bool,
    ) -> (ScanPoint, bool) {
        while let Some(key) = below.pop_first() {
            if let Some(entry) = self.order.get(&key)
                && matches(&Self::view(self.job_id, &self.extras, key, *entry))
            {
                return (ScanPoint::At(key), true);
            }
        }
        (self.find_from(from, matches), false)
    }

    // The first item at or after `from` that `matches` takes, in dispatch
    // order; `End` when there is none. Only the items walked are read.
    pub(crate) fn find_from(
        &self,
        from: ScanPoint,
        mut matches: impl FnMut(&QueuedWork<'_>) -> bool,
    ) -> ScanPoint {
        let (job_id, extras) = (self.job_id, &self.extras);
        let range = match from {
            ScanPoint::Head => self.order.range(..),
            ScanPoint::At(key) => self.order.range(key..),
            ScanPoint::End => return ScanPoint::End,
        };
        range
            .map(|(key, entry)| (*key, Self::view(job_id, extras, *key, *entry)))
            .find_map(|(key, work)| matches(&work).then_some(ScanPoint::At(key)))
            .unwrap_or(ScanPoint::End)
    }

    // Takes the item a walk stopped at.
    pub(crate) fn take_at(&mut self, at: ScanPoint) -> Option<QueueItem> {
        match at {
            ScanPoint::At(key) => self.take(key),
            ScanPoint::Head | ScanPoint::End => None,
        }
    }

    // Marks an article as its file's first, which is the class it is served
    // in from now on, however often it is requeued.
    pub fn note_first_article(&mut self, segment_id: SegmentId) {
        self.first_articles.insert(segment_id);
    }

    // Every article this queue holds as a first article, whether or not it is
    // still queued.
    pub fn first_articles(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.first_articles.iter().copied()
    }

    // Room for a file's items with segment numbers below `segments`, sized
    // once, for a queue built from the file's whole article list.
    pub fn reserve_file(&mut self, file_id: NzbFileId, segments: u32) {
        let slots = self.files.entry(file_id).or_default();
        slots
            .dense
            .reserve_exact((segments as usize).saturating_sub(slots.dense.len()));
    }

    // The newsgroups this queue shares among a file's items, once it has
    // queued one of them.
    pub fn file_groups(&self, file_id: NzbFileId) -> Option<&Arc<[String]>> {
        self.files.get(&file_id)?.groups.as_ref()
    }

    // Queues an article of the job as its article list gives it: fetched by
    // the id its part has in use when it is dispatched, from `groups`, never
    // tried, steered nowhere.
    pub fn push_article(
        &mut self,
        segment_id: SegmentId,
        groups: &Arc<[String]>,
        priority: u32,
        byte_estimate: u32,
    ) {
        let job_id = *self.job_id.get_or_insert(segment_id.file_id.job_id);
        if job_id != segment_id.file_id.job_id
            || self
                .files
                .get(&segment_id.file_id)
                .and_then(|slots| slots.groups.as_ref())
                .is_some_and(|own| !Arc::ptr_eq(own, groups))
        {
            self.push(QueueItem {
                segment_id,
                groups: Arc::clone(groups),
                priority,
                byte_estimate,
                retry_count: 0,
                is_recovery: false,
                completion_critical: false,
                exclude_servers: weaver_nntp::ServerSet::EMPTY,
                avoid_server: None,
                place: None,
                message_id: None,
                counters: None,
            });
            return;
        }
        let sequence = self.take_sequence();
        self.puts += 1;
        let first_article = self.first_articles.contains(&segment_id);
        let key = Key::new(
            completion_rank_for(false, false, first_article),
            priority,
            None,
            sequence,
        );
        self.record_below_floors(key, weaver_nntp::ServerSet::EMPTY, byte_estimate);
        let slots = self.files.entry(segment_id.file_id).or_default();
        if slots.groups.is_none() {
            slots.groups = Some(Arc::clone(groups));
        }
        slots.insert(segment_id.segment_number, key);
        self.order.insert(
            key,
            Entry {
                file_index: segment_id.file_id.file_index,
                segment_number: segment_id.segment_number,
                byte_estimate,
                meta: 0,
            },
        );
    }

    fn take_sequence(&mut self) -> u64 {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        sequence
    }

    // Puts an item in. A first article a server refused walks ahead of the
    // untried ones. Any other item a server refused since it was taken goes
    // back to the place it was taken from: its sequence, and its rank while
    // it is in the class and at the priority it left under, the file's rank
    // given since winning over the one it left with. Everything else, and a
    // second copy whose place is taken, goes in at the tail.
    pub fn push(&mut self, item: impl Into<QueueItem>) {
        let item = item.into();
        let first_article = self.first_articles.contains(&item.segment_id);
        let class = completion_rank_for(item.completion_critical, item.is_recovery, first_article);
        let key =
            if walks_ahead(first_article, item.exclude_servers) && self.next_ahead_sequence > 0 {
                self.next_ahead_sequence -= 1;
                Key::new(class, item.priority, None, self.next_ahead_sequence)
            } else {
                self.put_back_key(&item, class)
                    .unwrap_or_else(|| Key::new(class, item.priority, None, self.take_sequence()))
            };
        self.puts += 1;
        let steered = item.is_steered();
        if steered {
            self.excluded_work += 1;
            *self.steered_sets.entry(item.exclude_servers).or_default() += 1;
        }
        self.recovery_work += usize::from(item.is_recovery);
        if item.completion_critical {
            self.critical_len += 1;
        }
        self.record_below_floors(key, item.exclude_servers, item.byte_estimate);
        let file_id = item.segment_id.file_id;
        let job_id = *self.job_id.get_or_insert(file_id.job_id);
        let slots = self.files.entry(file_id).or_default();
        let own_groups = match &slots.groups {
            None => {
                slots.groups = Some(item.groups);
                None
            }
            Some(groups) if Arc::ptr_eq(groups, &item.groups) => None,
            Some(_) => Some(item.groups),
        };
        slots.insert(item.segment_id.segment_number, key);
        let extra = (job_id != file_id.job_id
            || item.message_id.is_some()
            || own_groups.is_some()
            || item.counters.is_some()
            || item.retry_count != 0
            || steered)
            .then(|| Extra {
                job_id: (job_id != file_id.job_id).then_some(file_id.job_id),
                message_id: item.message_id,
                groups: own_groups,
                counters: item.counters,
                retry_count: item.retry_count,
                exclude_servers: item.exclude_servers,
                avoid_server: item.avoid_server,
            });
        let extra = extra.map_or(0, |extra| self.extras.insert(extra) + 1);
        self.order.insert(
            key,
            Entry {
                file_index: file_id.file_index,
                segment_number: item.segment_id.segment_number,
                byte_estimate: item.byte_estimate,
                meta: (extra << 1) | u32::from(item.is_recovery),
            },
        );
    }

    // The key an item a server refused since it was taken goes back under:
    // None for an item with no place, one no new server refused, or one
    // whose place another item holds. One lookup of the file and one of the
    // order.
    fn put_back_key(&self, item: &QueueItem, class: u8) -> Option<Key> {
        let place = item.place?;
        if item
            .exclude_servers
            .difference(place.exclude_servers)
            .is_empty()
        {
            return None;
        }
        let rank = (class == place.key.completion_rank() && item.priority == place.key.priority())
            .then(|| {
                self.files
                    .get(&item.segment_id.file_id)
                    .and_then(|slots| slots.rank)
                    .filter(|(priority, _)| {
                        class == COMPLETION_RANK_ORDINARY && *priority == item.priority
                    })
                    .map(|(_, rank)| rank)
                    .or(place.key.rank())
            })
            .flatten();
        let key = Key::new(class, item.priority, rank, place.key.sequence());
        (!self.order.contains_key(&key)).then_some(key)
    }

    // The predicate's view of one queued item.
    fn view<'a>(
        job_id: Option<JobId>,
        extras: &'a Extras,
        key: Key,
        entry: Entry,
    ) -> QueuedWork<'a> {
        let extra = entry.extra().and_then(|index| extras.get(index));
        QueuedWork {
            segment_id: SegmentId {
                file_id: NzbFileId {
                    job_id: extra
                        .and_then(|extra| extra.job_id)
                        .or(job_id)
                        .unwrap_or(JobId(0)),
                    file_index: entry.file_index,
                },
                segment_number: entry.segment_number,
            },
            priority: key.priority(),
            byte_estimate: entry.byte_estimate,
            retry_count: extra.map_or(0, |extra| extra.retry_count),
            is_recovery: entry.is_recovery(),
            completion_critical: key.completion_critical(),
            exclude_servers: extra
                .map_or(weaver_nntp::ServerSet::EMPTY, |extra| extra.exclude_servers),
            avoid_server: extra.and_then(|extra| extra.avoid_server),
            item: std::marker::PhantomData,
        }
    }

    // Takes the item at `key` out of the queue, with everything it carries.
    fn take(&mut self, key: Key) -> Option<QueueItem> {
        let entry = self.order.remove(&key)?;
        Some(self.taken(key, entry))
    }

    // The item of an entry just removed from `order`, with its counts and
    // slot let go.
    fn taken(&mut self, key: Key, entry: Entry) -> QueueItem {
        self.forget_below_floors(key);
        let extra = entry.extra().and_then(|index| self.extras.take(index));
        let job_id = extra
            .as_ref()
            .and_then(|extra| extra.job_id)
            .or(self.job_id)
            .unwrap_or(JobId(0));
        let file_id = NzbFileId {
            job_id,
            file_index: entry.file_index,
        };
        let slots = self.files.get_mut(&file_id);
        let file_groups = slots.and_then(|slots| {
            slots.remove(entry.segment_number, key);
            slots.groups.as_ref()
        });
        let completion_critical = key.completion_critical();
        if completion_critical {
            self.critical_len -= 1;
        }
        self.recovery_work = self
            .recovery_work
            .saturating_sub(usize::from(entry.is_recovery()));
        let segment_id = SegmentId {
            file_id,
            segment_number: entry.segment_number,
        };
        match extra {
            None => QueueItem {
                segment_id,
                groups: file_groups.map_or_else(|| Arc::from([]), Arc::clone),
                priority: key.priority(),
                byte_estimate: entry.byte_estimate,
                retry_count: 0,
                is_recovery: entry.is_recovery(),
                completion_critical,
                exclude_servers: weaver_nntp::ServerSet::EMPTY,
                avoid_server: None,
                place: Some(QueuePlace {
                    key,
                    exclude_servers: weaver_nntp::ServerSet::EMPTY,
                }),
                message_id: None,
                counters: None,
            },
            Some(extra) => {
                if !extra.exclude_servers.is_empty() || extra.avoid_server.is_some() {
                    self.excluded_work = self.excluded_work.saturating_sub(1);
                    // A field at a time: the file's groups are still borrowed.
                    if let Some(count) = self.steered_sets.get_mut(&extra.exclude_servers) {
                        *count -= 1;
                        if *count == 0 {
                            self.steered_sets.remove(&extra.exclude_servers);
                        }
                    }
                }
                QueueItem {
                    segment_id,
                    groups: extra
                        .groups
                        .unwrap_or_else(|| file_groups.map_or_else(|| Arc::from([]), Arc::clone)),
                    priority: key.priority(),
                    byte_estimate: entry.byte_estimate,
                    retry_count: extra.retry_count,
                    is_recovery: entry.is_recovery(),
                    completion_critical,
                    exclude_servers: extra.exclude_servers,
                    avoid_server: extra.avoid_server,
                    place: Some(QueuePlace {
                        key,
                        exclude_servers: extra.exclude_servers,
                    }),
                    message_id: extra.message_id,
                    counters: extra.counters,
                }
            }
        }
    }

    pub fn pop(&mut self) -> Option<QueueItem> {
        let (key, entry) = self.order.pop_first()?;
        Some(self.taken(key, entry))
    }

    // Number of queued recovery items, in O(1).
    pub fn recovery_work_count(&self) -> usize {
        self.recovery_work
    }

    // Number of queued items with failure exclusions or a rotation hint.
    pub fn excluded_work_count(&self) -> usize {
        self.excluded_work
    }

    // The distinct sets of failure exclusions the queued items steered off
    // a server carry (`excluded_work_count`), in no particular order: one
    // entry per distinct set however many items carry it, so the read is
    // bounded by the combinations of servers tried, never by the queue.
    pub fn steered_exclusion_sets(&self) -> impl Iterator<Item = weaver_nntp::ServerSet> + '_ {
        self.steered_sets.keys().copied()
    }

    // Carry every queued item's tried servers and hint into a rebuilt pool:
    // a server still in the pool keeps its bit under its new index, one that
    // left or is no longer the same server drops out. One pass over the
    // items with extras; no allocation.
    pub fn remap_servers(&mut self, remap: &weaver_nntp::ServerRemap) {
        if self.excluded_work == 0 {
            return;
        }
        // Floors were taken against the old numbering; items refused for
        // their steering may now pass.
        self.scan_floors.clear();
        let mut steered = 0;
        self.steered_sets.clear();
        // Only an item with extras can hold either; neither is in the key.
        for extra in self.extras.iter_mut() {
            extra.exclude_servers = remap.set(extra.exclude_servers);
            extra.avoid_server = extra.avoid_server.and_then(|server| remap.index(server));
            if !extra.exclude_servers.is_empty() || extra.avoid_server.is_some() {
                steered += 1;
                *self.steered_sets.entry(extra.exclude_servers).or_default() += 1;
            }
        }
        self.excluded_work = steered;
    }

    // Drop the rotation hint from all queued work, keeping exclusions: a 430
    // is a fact about the article, a hint only about one failed attempt.
    // Returns how many hints were dropped.
    pub fn clear_rotation_hints(&mut self) -> usize {
        if self.excluded_work == 0 {
            return 0;
        }
        self.scan_floors.clear();
        let mut cleared = 0;
        let mut unsteered = 0;
        for extra in self.extras.iter_mut() {
            if extra.avoid_server.take().is_some() {
                cleared += 1;
                if extra.exclude_servers.is_empty() {
                    unsteered += 1;
                }
            }
        }
        // An item with a hint and no exclusion was counted under the empty
        // set; it is steered no longer.
        self.excluded_work = self.excluded_work.saturating_sub(unsteered);
        if let Some(count) = self.steered_sets.get_mut(&weaver_nntp::ServerSet::EMPTY) {
            *count = count.saturating_sub(unsteered);
            if *count == 0 {
                self.steered_sets.remove(&weaver_nntp::ServerSet::EMPTY);
            }
        }
        cleared
    }

    // Queued items for one file, in O(1).
    pub fn queued_count_for_file(&self, file_id: NzbFileId) -> u32 {
        self.files.get(&file_id).map_or(0, |slots| slots.queued)
    }

    // Every queued item in dispatch order, with its key and the fields its
    // class sets, for the tests that compare two queues.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    #[allow(clippy::type_complexity)]
    pub fn snapshot(&self) -> Vec<(bool, u8, u32, Option<u32>, u64, SegmentId, u32, bool)> {
        self.iter_keyed()
            .map(|(key, work)| {
                (
                    key.completion_critical(),
                    key.completion_rank(),
                    key.priority(),
                    key.rank(),
                    key.sequence(),
                    work.segment_id,
                    work.priority,
                    work.is_recovery,
                )
            })
            .collect()
    }

    // The derived counts as a walk of every queued item finds them, for the
    // tests that hold the maintained ones to it.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn counts_match_a_walk(&self) -> bool {
        let mut by_file: HashMap<NzbFileId, u32> = HashMap::new();
        for work in self.iter() {
            *by_file.entry(work.segment_id.file_id).or_default() += 1;
        }
        let slots_match = self.iter_keyed().all(|(key, work)| {
            self.files
                .get(&work.segment_id.file_id)
                .is_some_and(|slots| {
                    let mut keys = Vec::new();
                    slots.keys_of(work.segment_id.segment_number, &mut keys);
                    keys.contains(&key)
                })
        });
        let slot_count: u32 = self
            .files
            .values()
            .map(|slots| slots.keys().count() as u32)
            .sum();
        slots_match
            && slot_count as usize == self.order.len()
            && self.excluded_work == self.iter().filter(|work| work.is_steered()).count()
            && {
                let mut sets: HashMap<weaver_nntp::ServerSet, usize> = HashMap::new();
                for work in self.iter().filter(|work| work.is_steered()) {
                    *sets.entry(work.exclude_servers).or_default() += 1;
                }
                sets == self.steered_sets
            }
            && self.recovery_work == self.iter().filter(|work| work.is_recovery).count()
            && self.critical_len == self.iter().filter(|work| work.completion_critical).count()
            && self.files.iter().all(|(file, slots)| {
                slots.queued == by_file.get(file).copied().unwrap_or(0)
                    && slots.keys().count() as u32 == slots.queued
            })
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn count_matching(&self, mut predicate: impl FnMut(&QueuedWork<'_>) -> bool) -> usize {
        self.iter().filter(|work| predicate(work)).count()
    }

    // How many keys the servers' floors hold put in below them.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn recorded_below_floors(&self) -> usize {
        self.scan_floors
            .iter()
            .flatten()
            .map(|floor| floor.below.len())
            .sum()
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn drain_all(&mut self) -> Vec<QueueItem> {
        std::iter::from_fn(|| self.pop()).collect()
    }

    // Every queued item with its key, in dispatch order.
    fn iter_keyed(&self) -> impl Iterator<Item = (Key, QueuedWork<'_>)> {
        let (job_id, extras) = (self.job_id, &self.extras);
        self.order
            .iter()
            .map(move |(key, entry)| (*key, Self::view(job_id, extras, *key, *entry)))
    }

    // Every queued item, completion-critical class first, each class in
    // dispatch order.
    fn iter(&self) -> impl Iterator<Item = QueuedWork<'_>> {
        self.iter_keyed().map(|(_, work)| work)
    }

    // The items of one class, in dispatch order.
    fn class_range(
        &self,
        completion_critical: bool,
    ) -> std::collections::btree_map::Range<'_, Key, Entry> {
        if completion_critical {
            self.order.range(..Key::ORDINARY)
        } else {
            self.order.range(Key::ORDINARY..)
        }
    }

    // The head of one class, when `matches` takes it.
    fn class_head_matching(
        &self,
        completion_critical: bool,
        matches: impl FnOnce(&QueuedWork<'_>) -> bool,
    ) -> Option<Key> {
        let (key, entry) = self.class_range(completion_critical).next()?;
        matches(&Self::view(self.job_id, &self.extras, *key, *entry)).then_some(*key)
    }

    pub fn pop_next_matching_in_class(
        &mut self,
        completion_critical: bool,
        matches: impl FnOnce(&QueuedWork<'_>) -> bool,
    ) -> Option<QueueItem> {
        let key = self.class_head_matching(completion_critical, matches)?;
        self.take(key)
    }

    // Removes the highest-priority item matching `matches`, even when another
    // work class currently owns the head. The queue is walked in dispatch
    // order until the first match, so the cost is O(log n) plus one predicate
    // call per item skipped ahead of the match; the skipped items are only
    // read, never moved. With an eligible head it is the same O(log n) as
    // [`Self::pop`].
    // Every dispatch takes this path; the head-only paths above are not
    // used by dispatch.
    pub fn pop_first_matching(
        &mut self,
        mut matches: impl FnMut(&QueuedWork<'_>) -> bool,
    ) -> Option<QueueItem> {
        let (job_id, extras) = (self.job_id, &self.extras);
        let key = self.order.iter().find_map(|(key, entry)| {
            matches(&Self::view(job_id, extras, *key, *entry)).then_some(*key)
        })?;
        self.take(key)
    }

    // The keys of every queued item of the segments, in dispatch order.
    fn keys_of(&self, segments: impl IntoIterator<Item = SegmentId>) -> Vec<Key> {
        let mut found = Vec::new();
        for segment in segments {
            if let Some(slots) = self.files.get(&segment.file_id) {
                slots.keys_of(segment.segment_number, &mut found);
            }
        }
        found.sort_unstable();
        found
    }

    // Removes and returns every queued item of the segments, in the order
    // `extract_matching` returns them, leaving the rest queued in place.
    pub fn extract_segments(
        &mut self,
        segments: impl IntoIterator<Item = SegmentId>,
    ) -> Vec<QueueItem> {
        let keys = self.keys_of(segments);
        let mut extracted = Vec::with_capacity(keys.len());
        for key in keys {
            extracted.extend(self.take(key));
        }
        extracted
    }

    // Sets the priority and rank of every queued item of each segment, as
    // `reprioritize_matching_with_rank` does for the items it matches.
    // Returns how many items moved.
    pub fn reprioritize_segments(
        &mut self,
        segments: impl IntoIterator<Item = (SegmentId, u32, Option<u32>)>,
    ) -> usize {
        let mut changed = 0;
        for (segment, priority, rank) in segments {
            for key in self.keys_of([segment]) {
                if key.priority() == priority && key.rank() == rank {
                    continue;
                }
                self.rekey(key, key.with_priority_rank(priority, rank));
                changed += 1;
            }
        }
        changed
    }

    // Sets the rank of the file's ordinary queued items at `priority`: its
    // first articles and its items in any other class or at any other
    // priority keep their keys. Only the file's own slots are read. Returns
    // how many items moved.
    pub fn rank_ordinary_file(&mut self, file_id: NzbFileId, priority: u32, rank: u32) -> usize {
        let Some(slots) = self.files.get_mut(&file_id) else {
            return 0;
        };
        // Kept for the file's items that are out, which take it when a
        // server refuses them and they go back to their place.
        slots.rank = Some((priority, rank));
        if slots.queued == 0 {
            return 0;
        }
        let moving: Vec<Key> = slots
            .keys()
            .filter(|key| {
                key.completion_rank() == COMPLETION_RANK_ORDINARY
                    && key.priority() == priority
                    && key.rank() != Some(rank)
            })
            .collect();
        for key in &moving {
            self.rekey(*key, key.with_priority_rank(priority, Some(rank)));
        }
        moving.len()
    }

    // Moves one queued item to a new key, and its slot with it.
    fn rekey(&mut self, old: Key, new: Key) {
        let Some(entry) = self.order.remove(&old) else {
            return;
        };
        self.forget_below_floors(old);
        let exclude_servers = entry
            .extra()
            .and_then(|index| self.extras.get(index))
            .map_or(weaver_nntp::ServerSet::EMPTY, |extra| extra.exclude_servers);
        self.record_below_floors(new, exclude_servers, entry.byte_estimate);
        self.order.insert(new, entry);
        let job_id = entry
            .extra()
            .and_then(|index| self.extras.get(index))
            .and_then(|extra| extra.job_id)
            .or(self.job_id)
            .unwrap_or(JobId(0));
        if let Some(slots) = self.files.get_mut(&NzbFileId {
            job_id,
            file_index: entry.file_index,
        }) {
            slots.rekey(entry.segment_number, old, new);
        }
    }

    pub fn peek_next_matching(
        &self,
        matches: impl FnOnce(&QueuedWork<'_>) -> bool,
    ) -> Option<QueuedWork<'_>> {
        let (key, entry) = self.class_range(self.critical_len != 0).next()?;
        let work = Self::view(self.job_id, &self.extras, *key, *entry);
        matches(&work).then_some(work)
    }

    // Read the same candidate as `pop_first_matching`, including work hidden
    // behind an ineligible head: the queue is walked in dispatch order and
    // the walk stops at the first match, so an eligible head is O(log n).
    pub fn peek_first_matching(
        &self,
        mut matches: impl FnMut(&QueuedWork<'_>) -> bool,
    ) -> Option<QueuedWork<'_>> {
        self.iter().find(|work| matches(work))
    }

    // The head of one dispatch class without removing it, in O(log n).
    //
    // For decisions that are about the *shape* of the work rather than the
    // work itself — which newsgroups a connection for this job would have to
    // be opened for, ahead of any lease being cut.
    pub fn peek_in_class(&self, completion_critical: bool) -> Option<QueuedWork<'_>> {
        self.class_range(completion_critical)
            .next()
            .map(|(key, entry)| Self::view(self.job_id, &self.extras, *key, *entry))
    }

    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    // Queued items in one dispatch class, in O(1).
    //
    // Lease sizing divides the remaining work of the class it is about to
    // lease from, so it must never pay for a queue scan: this is a count,
    // read once per lease.
    pub fn len_in_class(&self, completion_critical: bool) -> usize {
        if completion_critical {
            self.critical_len
        } else {
            self.order.len() - self.critical_len
        }
    }

    // Removes and returns every queued item matching the predicate, leaving
    // the rest queued in place.
    pub fn extract_matching(
        &mut self,
        mut predicate: impl FnMut(&QueuedWork<'_>) -> bool,
    ) -> Vec<QueueItem> {
        let (job_id, extras) = (self.job_id, &self.extras);
        let keys: Vec<Key> = self
            .order
            .iter()
            .filter(|(key, entry)| predicate(&Self::view(job_id, extras, **key, **entry)))
            .map(|(key, _)| *key)
            .collect();
        if keys.len() == self.order.len() {
            let order = std::mem::take(&mut self.order);
            return order
                .into_iter()
                .map(|(key, entry)| self.taken(key, entry))
                .collect();
        }
        keys.into_iter().filter_map(|key| self.take(key)).collect()
    }

    // Adds every queued segment id to `out`.
    //
    // For callers that build work items from a spec rather than from the
    // queue and so must not re-queue an article the queue already owns —
    // pushing a second copy would download it twice.
    pub fn extend_segment_ids(&self, out: &mut HashSet<SegmentId>) {
        out.extend(self.iter().map(|work| work.segment_id));
    }

    // Recompute priorities and optional intra-priority ranks for selected queued
    // work. Unranked equal-priority work remains ordered by original insertion.
    pub fn reprioritize_matching_with_rank(
        &mut self,
        mut priority_for: impl FnMut(&QueuedWork<'_>) -> Option<(u32, Option<u32>)>,
    ) -> usize {
        // Only the items whose key changes move; each keeps its sequence, so
        // equal keys still serve in insertion order.
        let rekeyed: Vec<(Key, Key)> = self
            .iter_keyed()
            .filter_map(|(key, work)| {
                let (priority, rank) = priority_for(&work)?;
                (key.priority() != priority || key.rank() != rank)
                    .then(|| (key, key.with_priority_rank(priority, rank)))
            })
            .collect();
        let changed = rekeyed.len();
        for (old, new) in rekeyed {
            self.rekey(old, new);
        }
        changed
    }

    // Keeps `message_id` as the id every queued copy of the segment that
    // carries none of its own is fetched by. Called before the part's id in
    // use moves on, so a copy queued under the old id is still fetched by it.
    pub fn pin_message_id(&mut self, segment_id: SegmentId, message_id: impl Fn() -> MessageId) {
        let Some(slots) = self.files.get(&segment_id.file_id) else {
            return;
        };
        let mut keys = Vec::new();
        slots.keys_of(segment_id.segment_number, &mut keys);
        for key in keys {
            let Some(entry) = self.order.get_mut(&key) else {
                continue;
            };
            match entry.extra() {
                Some(index) => {
                    if let Some(extra) = self.extras.slots.get_mut(index).and_then(Option::as_mut)
                        && extra.message_id.is_none()
                    {
                        extra.message_id = Some(message_id());
                    }
                }
                None => {
                    let index = self.extras.insert(Extra {
                        job_id: None,
                        message_id: Some(message_id()),
                        groups: None,
                        counters: None,
                        retry_count: 0,
                        exclude_servers: weaver_nntp::ServerSet::EMPTY,
                        avoid_server: None,
                    });
                    entry.meta |= (index + 1) << 1;
                }
            }
        }
    }
}

impl Default for DownloadQueue {
    fn default() -> Self {
        Self::new()
    }
}

// The work dispatch makes of an item, for tests that take items off a queue
// by hand.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
impl QueueItem {
    pub(crate) fn dispatched(self, spec: &JobSpec) -> DownloadWork {
        self.into_work(spec).expect("a queued article of the job")
    }
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
impl crate::pipeline::Pipeline {
    pub fn dispatched(&self, item: QueueItem) -> DownloadWork {
        let spec = &self
            .jobs
            .get(&item.segment_id.file_id.job_id)
            .expect("the item's job")
            .spec;
        item.dispatched(spec)
    }
}
