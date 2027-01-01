// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A graph job's checkpoint: the tree's records, the root's facts, which
// members have files, the kept envelopes, the holds paged to scratch and
// which candidate each node was offered last, as the rows the database
// keeps. It is taken when a write of it is due, after a step that reached
// the tree has written its bytes, so it only ever describes bytes on disk;
// holds in
// memory are left out and fetched again. A graceful stop pages every hold it
// can to scratch first, so its last checkpoint leaves out only what scratch
// could not take. The pipeline's parts that arrived and wait to be placed
// are taken with it the same way: those spooled to the job's working
// directory, never those still in memory.
//
// Each checkpoint is written as what it changed of the one before: it
// costs the database the rows the steps since changed, not the job's. One writer per job:
// a change waiting for the database takes in the next one rather than
// queueing behind it, so a slow database costs writes, never order. Changes
// wait for 256 MiB of dirty coverage or five seconds, whichever
// comes first, and a step takes no checkpoint until then: the steps of
// those five seconds are read once, when the write is due, or at once when
// a move waits on a commit. A crash loses at most that last five seconds or 256 MiB of
// coverage while the database keeps up; a restore refetches it, as 0.16.5's
// direct-store barrier did. Database stalls can extend that window. Delaying
// a change does not make it claim unwritten bytes: each step wrote its bytes
// before it was taken. Moves wait for the recorded name to commit, and a
// graceful stop forces the last change into the database queue.
//
// Nothing secret is in any of it. The tree records carry no password and no
// key, the objects' facts carry key tuples and salts but never a key, and a
// node's password is the index of its candidate, never the candidate.

use std::collections::{BTreeMap, btree_map::Entry};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use tracing::{debug, warn};
use weaver_graph::holds::ScratchHold;
use weaver_graph::{
    ByteRange, CoverageRecord, CryptRecord, Facts, Kind, LiftRecord, MemberId, MemberRecord,
    NodeId, NodeRecord, NodeState, ObjectId, Part, Provenance, Run, TreeRecord, VolumeIndex, Why,
};

use tokio::sync::mpsc::UnboundedSender;

use super::engine::{CheckpointFault, Heard, Said};
use super::envelope::durable::KeptRecord;
use super::job::GraphJob;
use super::root::facts::{self, Parts, RootFacts, RootFactsError};
use crate::jobs::graph_checkpoint::{
    Changes, CoverageRow, CryptRow, Delta, EnvelopeRow, GraphCheckpoint, HeldPartRow, HoldRow,
    Lifted, MemberRow, NodeRow, PartRow, Row,
};
use crate::persistence::checkpoint_write::{CheckpointControl, CheckpointWrite};
use crate::pipeline::Pipeline;
use weaver_server_base::jobs::ids::JobId;

// The root row's kind: the root is the article object, not one the builder
// makes.
const ROOT_KIND: &str = "root";

pub const CHECKPOINT_BYTES: u64 = 256 * 1024 * 1024;
pub const CHECKPOINT_AGE: Duration = Duration::from_secs(5);

// A job's checkpoint, as a restore reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub tree: TreeRecord,
    pub root: RootFacts,
    // What the writer holds of each member it holds anything of.
    pub files: BTreeMap<(NodeId, MemberId), FileState>,
    pub kept: Vec<KeptRecord>,
    // The holds each namespace had paged to scratch.
    pub holds: Vec<HoldRecord>,
    // The candidate each node was offered last, by index.
    pub passwords: BTreeMap<NodeId, usize>,
}

// A hold of the namespace at `node` paged to its scratch file, or,
// `on_file`, in its member's spill file at its own offset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HoldRecord {
    pub node: NodeId,
    pub held: ScratchHold,
    pub on_file: bool,
}

// The generations a checkpoint read the job at: of the tree, of the
// writer's files, of its kept envelopes, and of the offers of candidates.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Generations {
    pub tree: u64,
    pub files: u64,
    pub kept: u64,
    pub offered: u64,
}

// The generations a checkpoint read a node's members at: of its namespace,
// and of the writer's files of them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemberGenerations {
    pub(crate) namespace: u64,
    pub(crate) files: u64,
}

// What changed of one node since a checkpoint read it: its own row (its
// object, binding, state or the candidate it was offered), which members
// its namespace marked, which members' files the writer marked or its holds,
// and its kept envelopes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Touched {
    pub own: bool,
    pub members: bool,
    pub files: bool,
    pub kept: bool,
}

impl Touched {
    const ALL: Touched = Touched {
        own: true,
        members: true,
        files: true,
        kept: true,
    };

    pub fn merge(&mut self, other: Self) {
        self.own |= other.own;
        self.members |= other.members;
        self.files |= other.files;
        self.kept |= other.kept;
    }
}

// What the writer holds of one member.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileState {
    pub has_file: bool,
    // The name the file sits at while it waits to move to the member's
    // output name.
    pub on_disk: Option<String>,
    // Why it is a leaf, when something refused to own it.
    pub refused: Option<Why>,
}

// What is wrong with a row of a checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RowRefused {
    #[error("an unknown kind")]
    Kind,
    #[error("its volumes do not decode")]
    Volumes,
    #[error("an unknown state")]
    State,
    #[error("an unknown reason")]
    Reason,
    #[error("a password index")]
    PasswordIndex,
    #[error("a member id")]
    MemberId,
    #[error("a volume")]
    Volume,
    #[error("an unknown refusal")]
    Refusal,
    #[error("a checksum")]
    Checksum,
    #[error("a length")]
    Length,
    #[error("an object id")]
    ObjectId,
    #[error("an unknown refuted kind")]
    RefutedKind,
    #[error("a lifted member's position")]
    LiftPosition,
    #[error("members of a node not in the checkpoint")]
    MembersOrphaned,
    #[error("a provenance")]
    Provenance,
    #[error("coverage of a node not in the checkpoint")]
    CoverageOrphaned,
    #[error("a seed that is not 16 bytes")]
    Seed,
    #[error("a seed of a node not in the checkpoint")]
    SeedOrphaned,
    #[error("an envelope")]
    Envelope,
    #[error("a scratch offset")]
    ScratchOffset,
    #[error("facts parts of a node not in the checkpoint")]
    FactsPartsOrphaned,
    #[error("a node id")]
    NodeId,
    #[error("a facts version")]
    FactsVersion,
    #[error("a range that is inverted or negative")]
    Range,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum CheckpointError {
    #[error("the checkpoint has no root row")]
    NoRoot,
    #[error("node {node}: {reason}")]
    Row { node: i64, reason: RowRefused },
    #[error(transparent)]
    Root(#[from] RootFactsError),
}

// A job's checkpoints on their way to the database: the rows the database
// holds once what is queued is written, and the change queued for it.
#[derive(Clone, Default)]
pub struct Pending(Arc<Writer>);

#[derive(Default)]
struct Writer {
    slot: Mutex<Slot>,
    // An age wake and a forced write must finish queueing in order, so a
    // caller can put its database barrier after the forced write returns.
    dispatch: Mutex<()>,
}

impl Drop for Writer {
    fn drop(&mut self) {
        if let Some(timer) = self
            .slot
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .timer
            .take()
        {
            timer.abort();
        }
        if let Some(due) = self
            .slot
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .due
            .take()
        {
            due.abort();
        }
    }
}

#[derive(Default)]
pub struct Slot {
    control: CheckpointControl,
    root: facts::Encoded,
    // The root's facts parts as `root` last encoded them, by part: what the
    // database holds of them once what is queued is written, when it holds
    // the job at all. They are kept apart from `last`, so a step compares
    // only the parts it changed.
    root_parts: BTreeMap<i64, Arc<[u8]>>,
    // `None` until a checkpoint is written or read: what the database holds
    // of the job is not known, so the next change is the whole job.
    held: Option<Held>,
    // What the stored checkpoint a restore read says is in hand, the
    // ordinals of each volume: left by the restore, and gone once the root
    // is encoded, which then says it.
    restored: Option<Vec<Vec<u32>>>,
    feed_verdict: Option<crate::jobs::feed_verdict::FeedVerdict>,
    // The job's adopted files as the last change that carried them, or the
    // rows a restore read, said them.
    adopted_files: std::collections::BTreeSet<u32>,
    // The change waiting for its barrier or for a queued write to take it.
    queued: Option<Delta>,
    // Changes that record bytes, closed files or names a volume's writer
    // had not yet put on disk when they were taken, oldest first. Each
    // joins `queued` once everything the job had submitted when it was
    // taken has returned, so the database never holds a row the disk does
    // not bear out. Two at most: the first waits on a barrier that does
    // not move, the second takes every later change and the latest
    // barrier, so a job that keeps writing still gets its checkpoints out.
    pub gated: std::collections::VecDeque<Gated>,
    // The stamp of the last checkpoint that reached `queued`.
    released: u64,
    // A write was asked for at once while every change was still gated.
    forced: bool,
    oldest: Option<tokio::time::Instant>,
    pub dirty_bytes: u64,
    pub enqueued: bool,
    pub timer: Option<tokio::task::JoinHandle<()>>,
    // When the first step since the last checkpoint ran, while none has
    // been taken of it, and the wake that mails the job's actor to take
    // one once it is due.
    stepped: Option<tokio::time::Instant>,
    due: Option<tokio::task::JoinHandle<()>>,
    tally: Tally,
    // The stamp of the last checkpoint that changed anything. A write
    // takes the stamp with the change, and once it has committed every
    // checkpoint through that stamp is in the database.
    asked: u64,
    // The last stamp a write committed.
    pub committed: u64,
    // A write failed, so the database holds less than the stamps say until
    // a write of the whole job commits.
    lost: bool,
    // Who to tell once a stamp has committed, or a write has failed, while
    // a member's file waits on it to move.
    owed: Option<Owed>,
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    named: Named,
    // Each member's output name and the name its file sits at, as the last
    // write took them, so a test counts the writes that change a name.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    names_taken: std::collections::HashMap<(i64, i64), (String, Option<String>)>,
}

// A change held until the disk bears it out.
pub struct Gated {
    delta: Delta,
    stamp: u64,
    // `None` for a change that a later checkpoint must correct before it
    // may be written: it takes that checkpoint's barrier.
    barrier: Option<super::disk::JobBarrier>,
    // The job is told when `barrier` returns.
    pub told: bool,
    // The decoded bytes the change spares a restore, said once it is
    // released.
    settled: u64,
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    named: std::collections::BTreeSet<(u32, u32)>,
}

// The articles on disk that a checkpoint names, as a restore after a crash
// would find them: at the last checkpoint that changed anything, at the
// last one a write took, and at the last one a write committed.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
#[derive(Default)]
struct Named {
    put: std::collections::BTreeSet<(u32, u32)>,
    taken: std::collections::BTreeSet<(u32, u32)>,
    committed: std::collections::BTreeSet<(u32, u32)>,
}

// The word a move waits on, and where to send it.
struct Owed {
    control: CheckpointControl,
    stamp: u64,
    scope: u64,
    mail: UnboundedSender<Said>,
}

impl Owed {
    fn send(self, stamp: Option<u64>) {
        // A pipeline that has gone hears nothing, and needs to.
        let _ = self.mail.send(Said {
            scope: self.scope,
            node: NodeId::ROOT,
            generation: self.stamp,
            heard: Heard::Written {
                stamp,
                control: self.control,
            },
        });
    }
}

// Every row the database holds of the job but the root's facts parts, the
// rows of each node apart, its kept envelopes with them, by the node's id as
// the rows have it, and the generations of the job they were read at: a
// step reads and compares again only what was marked since.
#[derive(Default)]
struct Held {
    root: Option<NodeRow>,
    nodes: BTreeMap<i64, HeldNode>,
    // The pipeline's spooled held parts, in key order.
    held_parts: Vec<HeldPartRow>,
    // `None` for rows a restore read, not ones taken from the job: the next
    // step reads every node.
    read: Option<Generations>,
    // The decoded bytes of the articles in hand the rows' root facts name,
    // as the last checkpoint taken from the job encoded them: the job's
    // durable download floor, in the units its downloaded bytes count, as a
    // restore's floor is. 0 for rows a restore read; the restore's own
    // floor stands for them until the job's first checkpoint.
    in_hand_bytes: u64,
}

// The rows the database holds of one node, apart as a step reads them
// again: its own row and facts parts, its kept envelopes, its holds on
// scratch, and each member's row and coverage, by the member's id as the
// rows have it.
#[derive(Default)]
struct HeldNode {
    own: GraphCheckpoint,
    envelopes: GraphCheckpoint,
    holds: GraphCheckpoint,
    members: BTreeMap<i64, GraphCheckpoint>,
    // The generations the members were read at; `None` for rows a restore
    // read, or none read yet: the next step reads every member.
    members_at: Option<MemberGenerations>,
}

impl HeldNode {
    // Bring the rows up to what the job has now of what `touched` says
    // changed, and put what changed into `delta`. `node` is `None` for an
    // id no tree could have, which names a node the job does not have.
    fn step(
        &mut self,
        job: &GraphJob,
        node: Option<NodeId>,
        touched: Touched,
        delta: &mut Delta,
        dirty_bytes: &mut u64,
    ) {
        let id = node.map(|node| i64::from(node.0));
        if touched.own {
            let now = node
                .and_then(|node| job.own_record(node))
                .map_or_else(GraphCheckpoint::default, |(record, password)| {
                    own_rows(record, password.map(|index| index as i64))
                });
            delta.compare(&self.own, &now);
            self.own = now;
        }
        if touched.kept {
            let now = GraphCheckpoint {
                envelopes: node
                    .map_or_else(Vec::new, |node| envelope_rows(&job.kept_records(node))),
                ..GraphCheckpoint::default()
            };
            delta.compare(&self.envelopes, &now);
            self.envelopes = now;
        }
        if touched.files {
            let now = GraphCheckpoint {
                holds: node.map_or_else(Vec::new, |node| hold_rows(node, &job.hold_records(node))),
                ..GraphCheckpoint::default()
            };
            delta.compare(&self.holds, &now);
            self.holds = now;
        }
        if !(touched.members || touched.files || self.members_at.is_none()) {
            return;
        }
        let at = self.members_at.take();
        let changed = node.and_then(|node| Some((node, job.members_changed(node, at, touched)?)));
        let (Some(id), Some((node, mut changed))) = (id, changed) else {
            // The node is gone, and its members with it.
            for (_, was) in std::mem::take(&mut self.members) {
                delta.compare(&was, &GraphCheckpoint::default());
            }
            return;
        };
        if at.is_none() {
            // Members the rows have that no tree could: gone.
            let held: Vec<i64> = self.members.keys().copied().collect();
            for key in held {
                match u32::try_from(key) {
                    Ok(member) => {
                        changed.insert(MemberId(member));
                    }
                    Err(_) => {
                        if let Some(was) = self.members.remove(&key) {
                            delta.compare(&was, &GraphCheckpoint::default());
                        }
                    }
                }
            }
        }
        self.members_at = Some(job.member_generations(node));
        for member in changed {
            let key = i64::from(member.0);
            let now = job
                .member(node, member)
                .map_or_else(GraphCheckpoint::default, |(record, coverage, state)| {
                    member_rows(id, record, coverage, state)
                });
            let mut compare = |was: &GraphCheckpoint| {
                *dirty_bytes =
                    dirty_bytes.saturating_add(added_coverage(&was.coverage, &now.coverage));
                delta.compare(was, &now);
            };
            match self.members.entry(key) {
                Entry::Occupied(mut entry) => {
                    compare(entry.get());
                    if now == GraphCheckpoint::default() {
                        entry.remove();
                    } else {
                        entry.insert(now);
                    }
                }
                Entry::Vacant(entry) => {
                    compare(&GraphCheckpoint::default());
                    if now != GraphCheckpoint::default() {
                        entry.insert(now);
                    }
                }
            }
        }
    }

    fn is_empty(&self) -> bool {
        self.members_at.is_none()
            && self.members.is_empty()
            && self.own == GraphCheckpoint::default()
            && self.envelopes == GraphCheckpoint::default()
            && self.holds == GraphCheckpoint::default()
    }

    // Every row, each table in key order.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    fn rows(&self) -> GraphCheckpoint {
        let mut out = self.own.clone();
        for member in self.members.values() {
            out.members.extend(member.members.iter().cloned());
            out.coverage.extend(member.coverage.iter().cloned());
        }
        out.envelopes.clone_from(&self.envelopes.envelopes);
        out.holds.clone_from(&self.holds.holds);
        out
    }
}

// Newly covered bytes of one member. Both lists are disjoint ranges in
// offset order. A range that grows or splits counts only its new bytes;
// changing its provenance does not count the same bytes again. Count every
// member, so an extractor making progress without another article arriving
// still reaches the byte barrier.
pub fn added_coverage(before: &[CoverageRow], after: &[CoverageRow]) -> u64 {
    let mut before = before.iter().peekable();
    let mut bytes = 0_u64;
    for row in after {
        let mut at = row.start;
        while let Some(old) = before.peek().filter(|old| old.start < row.end) {
            if old.end <= at {
                before.next();
                continue;
            }
            bytes = bytes.saturating_add(old.start.saturating_sub(at).max(0) as u64);
            at = old.end.min(row.end);
            if old.end > row.end {
                break;
            }
            before.next();
        }
        bytes = bytes.saturating_add(row.end.saturating_sub(at).max(0) as u64);
    }
    bytes
}

// How many members' rows the checkpoints taken on this thread built.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
thread_local! {
    static MEMBER_ROWS_BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub fn member_rows_built() -> usize {
    MEMBER_ROWS_BUILT.with(std::cell::Cell::get)
}

// What a job's checkpoints asked the database to write, counted as each is
// taken: how many were taken, how many rows they changed, and how many bytes
// of facts they wrote.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    pub checkpoints: usize,
    pub rows: usize,
    pub(crate) facts: usize,
    // Counted in tests only: the writes taken that change a member's output
    // name or the name its file sits at, and the member rows they change so.
    pub(crate) naming_writes: usize,
    pub(crate) naming_rows: usize,
}

impl Pending {
    pub fn control(&self) -> CheckpointControl {
        self.slot().control.clone()
    }

    pub fn slot(&self) -> std::sync::MutexGuard<'_, Slot> {
        self.0.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Queue what this checkpoint changes, the job's spooled held parts
    // `held_parts` with it, in key order; true when a write must be queued
    // to take it.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn put(&self, job: &GraphJob, held_parts: Vec<HeldPartRow>) -> bool {
        self.put_with_feed(job, held_parts, None, &std::collections::BTreeSet::new())
    }

    // As `put`, with the job's feed verdict and its adopted files: each is
    // carried only when it changed, or the change is the whole job.
    fn put_with_feed(
        &self,
        job: &GraphJob,
        held_parts: Vec<HeldPartRow>,
        feed_verdict: Option<&crate::jobs::feed_verdict::FeedVerdict>,
        adopted_files: &std::collections::BTreeSet<u32>,
    ) -> bool {
        let mut slot = self.slot();
        let slot = &mut *slot;
        // The steps since the last checkpoint are in this one: their change
        // is as old as the first of them.
        let since = slot.stepped.take();
        if let Some(due) = slot.due.take() {
            due.abort();
        }
        let mut delta = Delta {
            whole: slot.held.is_none(),
            ..Delta::default()
        };
        if let Some(verdict) = feed_verdict
            && (delta.whole || slot.feed_verdict.as_ref() != Some(verdict))
        {
            delta.feed_verdict = Some(verdict.clone());
            slot.feed_verdict = Some(verdict.clone());
        }
        // A whole change deletes every adopted row, so an empty set rides
        // it only when the rows said otherwise.
        if (delta.whole && !adopted_files.is_empty()) || slot.adopted_files != *adopted_files {
            delta.adopted_files = Some(adopted_files.clone());
            slot.adopted_files.clone_from(adopted_files);
        }
        let held = slot.held.get_or_insert_with(Held::default);
        let encoding = job.encode_root(&mut slot.root, job.next_node());
        // The root as encoded now says what is in hand.
        slot.restored = None;
        // What a restore is spared is said only once the disk bears the
        // change out: see `release`.
        let settled = job.in_hand_bytes();
        let root = root_row(encoding.version, encoding.bytes);
        if held.root.as_ref() != Some(&root) {
            delta.nodes.insert(root.key(), Some(root.clone()));
            held.root = Some(root);
        }
        let whole = held.read.is_none();
        let mut touched: BTreeMap<i64, Touched> = BTreeMap::new();
        job.visit_touched_since(held.read.unwrap_or_default(), |node, changed| {
            touched.entry(i64::from(node.0)).or_default().merge(changed);
        });
        if whole {
            // Rows a restore read: every node and every member is read again.
            touched.extend(held.nodes.keys().map(|node| (*node, Touched::ALL)));
            touched
                .values_mut()
                .for_each(|touched| *touched = Touched::ALL);
        }
        held.read = Some(job.generations());
        for (key, touched) in touched {
            // An id no tree could have names a node the job does not have.
            let node = u32::try_from(key).ok().map(NodeId);
            let mut step = |entry: &mut HeldNode| {
                if whole {
                    entry.members_at = None;
                }
                entry.step(job, node, touched, &mut delta, &mut slot.dirty_bytes);
            };
            match held.nodes.entry(key) {
                Entry::Occupied(mut entry) => {
                    step(entry.get_mut());
                    if entry.get().is_empty() {
                        entry.remove();
                    }
                }
                Entry::Vacant(entry) => {
                    let mut now = HeldNode::default();
                    step(&mut now);
                    if !now.is_empty() {
                        entry.insert(now);
                    }
                }
            }
        }
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        audit(job, held);
        let was = GraphCheckpoint {
            held_parts: std::mem::take(&mut held.held_parts),
            ..GraphCheckpoint::default()
        };
        let now = GraphCheckpoint {
            held_parts,
            ..GraphCheckpoint::default()
        };
        delta.compare(&was, &now);
        held.held_parts = now.held_parts;
        let changed = root_parts(&mut slot.root_parts, encoding.parts);
        if delta.whole {
            let root = i64::from(NodeId::ROOT.0);
            delta
                .parts
                .extend(slot.root_parts.iter().map(|(part, bytes)| {
                    let row = PartRow {
                        node: root,
                        part: *part,
                        bytes: Arc::clone(bytes),
                    };
                    (row.key(), Some(row))
                }));
        } else {
            delta.parts.extend(changed);
        }
        slot.tally.checkpoints += 1;
        slot.tally.rows += delta.rows();
        slot.tally.facts += delta.facts();
        if delta.is_empty() {
            if slot.gated.is_empty()
                && let Some(held) = slot.held.as_mut()
            {
                held.in_hand_bytes = settled;
            }
            return false;
        }
        slot.asked += 1;
        slot.oldest
            .get_or_insert_with(|| since.unwrap_or_else(tokio::time::Instant::now));
        Self::release(slot);
        let barrier = job.disk_barrier().filter(|barrier| !barrier.passed());
        let corrects = slot
            .gated
            .back()
            .is_some_and(|gated| gated.barrier.is_none());
        if barrier.is_some() || corrects {
            let barrier = barrier.or_else(|| job.disk_barrier());
            let joins = corrects || slot.gated.len() >= 2;
            // What reads back is asked of the disk, which waits for the
            // volume's writer; a test that holds the writer is not made to
            // wait for it.
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            let named = if barrier.as_ref().is_some_and(|barrier| barrier.test_held()) {
                slot.named.put.clone()
            } else {
                job.on_disk()
            };
            match slot.gated.back_mut() {
                Some(last) if joins => {
                    last.delta.absorb(delta);
                    last.stamp = slot.asked;
                    last.barrier = barrier;
                    last.told = false;
                    last.settled = settled;
                    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                    {
                        last.named = named;
                    }
                }
                _ => slot.gated.push_back(Gated {
                    delta,
                    stamp: slot.asked,
                    barrier,
                    told: false,
                    settled,
                    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                    named,
                }),
            }
            Self::release(slot);
            return false;
        }
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        {
            slot.named.put = job.on_disk();
        }
        if let Some(held) = slot.held.as_mut() {
            held.in_hand_bytes = settled;
        }
        slot.released = slot.asked;
        match &mut slot.queued {
            Some(queued) => {
                queued.absorb(delta);
                false
            }
            None => {
                slot.queued = Some(delta);
                true
            }
        }
    }

    // The change a write takes, and the stamp of the last checkpoint it
    // carries: every checkpoint through it is in the database once the
    // write commits.
    pub fn take(&self) -> (Option<Delta>, u64) {
        let mut slot = self.slot();
        Self::release(&mut slot);
        // A write that takes everything carries whatever forced it.
        if slot.gated.is_empty() {
            slot.oldest = None;
            slot.forced = false;
        }
        slot.dirty_bytes = 0;
        slot.enqueued = false;
        if let Some(timer) = slot.timer.take() {
            timer.abort();
        }
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        {
            slot.named.taken = slot.named.put.clone();
            let mut changed = 0;
            if let Some(queued) = slot.queued.as_ref() {
                let rows: Vec<_> = queued
                    .members
                    .values()
                    .flatten()
                    .map(|row| {
                        let names = (row.output_name.clone(), row.on_disk.clone());
                        ((row.node, row.member), names)
                    })
                    .collect();
                for (key, names) in rows {
                    let was = slot.names_taken.insert(key, names.clone());
                    changed += usize::from(was.is_some_and(|was| was != names));
                }
            }
            slot.tally.naming_writes += usize::from(changed > 0);
            slot.tally.naming_rows += changed;
        }
        (slot.queued.take(), slot.released)
    }

    // Every gated change the disk now bears out joins `queued`, in order.
    fn release(slot: &mut Slot) {
        while slot.gated.front().is_some_and(|gated| {
            gated
                .barrier
                .as_ref()
                .is_some_and(|barrier| barrier.passed())
        }) {
            let gated = slot.gated.pop_front().expect("checked above");
            slot.released = gated.stamp;
            if let Some(held) = slot.held.as_mut() {
                held.in_hand_bytes = gated.settled;
            }
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            {
                slot.named.put = gated.named;
            }
            match &mut slot.queued {
                Some(queued) => queued.absorb(gated.delta),
                None => slot.queued = Some(gated.delta),
            }
        }
    }

    // Whether a change waits for a volume's writer.
    pub fn gated(&self) -> bool {
        !self.slot().gated.is_empty()
    }

    // What the gated changes say of a file is no longer so: they are one
    // change now, written only together with the next checkpoint, which
    // corrects it.
    pub(in crate::pipeline) fn await_correction(&self) {
        let mut slot = self.slot();
        let mut all = std::mem::take(&mut slot.gated).into_iter();
        let Some(mut first) = all.next() else {
            return;
        };
        for later in all {
            first.delta.absorb(later.delta);
            first.stamp = later.stamp;
            first.settled = later.settled;
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            {
                first.named = later.named;
            }
        }
        first.barrier = None;
        slot.gated.push_back(first);
    }

    // The articles on disk the database names once the writes queued for
    // it run, as a restore after a crash now finds them: a change queued
    // with no write to take it dies with the process.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(crate) fn named(&self) -> std::collections::BTreeSet<(u32, u32)> {
        let slot = self.slot();
        if slot.enqueued {
            slot.named.put.clone()
        } else {
            slot.named.taken.clone()
        }
    }

    // The job came back from the database's rows, on disk as `job` stands
    // now: every checkpoint so far names that.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(crate) fn restored(&self, job: &GraphJob) {
        let on_disk = job.on_disk();
        let mut slot = self.slot();
        slot.named = Named {
            put: on_disk.clone(),
            taken: on_disk.clone(),
            committed: on_disk,
        };
    }

    // Whether a step ran that no checkpoint has read.
    pub fn unread_steps(&self) -> bool {
        self.slot().stepped.is_some()
    }

    // A step wrote `bytes` of the job's coverage.
    pub fn delivered(&self, bytes: u64) {
        let mut slot = self.slot();
        slot.dirty_bytes = slot.dirty_bytes.saturating_add(bytes);
    }

    // A step reached the job: whether its checkpoint is due now, as the
    // write it joins would be. The first checkpoint is, and so is one after
    // the database's rows were lost. Otherwise the run mail hears once the
    // first step not yet taken is CHECKPOINT_AGE old.
    pub fn stepped(&self, job_id: JobId, mail: &UnboundedSender<Said>) -> bool {
        let mut slot = self.slot();
        let first = *slot.stepped.get_or_insert_with(tokio::time::Instant::now);
        // A change that waits too long joins the steps since, so its write
        // carries them, but only when that write can go now: while one is
        // out, or waits for the disk, a checkpoint per step would read the
        // job again for every step and write nothing sooner. The steps
        // then wait for their own age, as they do while nothing waits.
        let writable = !(slot.enqueued || (slot.queued.is_none() && !slot.gated.is_empty()));
        let due = slot.held.is_none()
            || slot.dirty_bytes >= CHECKPOINT_BYTES
            || first.elapsed() >= CHECKPOINT_AGE
            || (writable
                && slot
                    .oldest
                    .is_some_and(|oldest| oldest.elapsed() >= CHECKPOINT_AGE));
        if !due && slot.due.is_none() {
            let mail = mail.clone();
            let control = slot.control.clone();
            slot.due = Some(tokio::spawn(async move {
                tokio::time::sleep_until(first + CHECKPOINT_AGE).await;
                // A pipeline that has gone takes no checkpoint.
                let _ = mail.send(Said {
                    scope: job_id.0,
                    node: NodeId::ROOT,
                    generation: 0,
                    heard: Heard::CheckpointDue { control },
                });
            }));
        }
        due
    }

    // The stamp of the last checkpoint that changed anything.
    pub fn stamp(&self) -> u64 {
        self.slot().asked
    }

    // A move waits on the checkpoint `stamp`: the last stamp committed when
    // it already has, and otherwise the mail says so once it does, or once
    // a write fails.
    pub fn await_commit(
        &self,
        stamp: u64,
        scope: u64,
        mail: &UnboundedSender<Said>,
        db: &crate::Database,
    ) -> Option<u64> {
        let mut slot = self.slot();
        if !slot.lost && slot.committed >= stamp {
            return Some(slot.committed);
        }
        slot.owed = Some(Owed {
            control: slot.control.clone(),
            stamp,
            scope,
            mail: mail.clone(),
        });
        drop(slot);
        self.queue(db, JobId(scope), mail, true);
        None
    }

    // A write committed every checkpoint through `stamp`; `whole` when it
    // wrote the whole job.
    pub fn committed(&self, stamp: u64, whole: bool) {
        let mut slot = self.slot();
        if whole {
            slot.lost = false;
        }
        if slot.lost {
            return;
        }
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        {
            slot.named.committed = slot.named.taken.clone();
        }
        slot.committed = slot.committed.max(stamp);
        let committed = slot.committed;
        if slot
            .owed
            .as_ref()
            .is_some_and(|owed| owed.stamp <= committed)
            && let Some(owed) = slot.owed.take()
        {
            owed.send(Some(committed));
        }
    }

    // A write failed or was never queued, so what the database holds is not
    // known: the next checkpoint writes the whole job, and queues it. A move
    // waiting on a commit hears so, and waits on the next one.
    // A volume's writer failed an operation the waiting changes counted
    // on, and the job is stopped, so no later checkpoint corrects them:
    // they are dropped as a failed write's are, and whoever waits for
    // their commit hears it failed.
    pub(in crate::pipeline) fn disk_failed(&self) {
        self.forget();
    }

    // The stop left the job with something of it not taken back, because a
    // volume's writer still held its operations: what the job says now is
    // not borne out, so the changes waiting are dropped as a failed write's
    // are and no checkpoint is taken again. The job restarts from the last
    // one written.
    pub(in crate::pipeline) fn left_at_stop(&self) {
        self.forget();
    }

    // The job failed, so no later checkpoint corrects the waiting changes:
    // they are dropped as a failed write's are, and whoever waits for their
    // commit hears it failed.
    pub(in crate::pipeline) fn job_failed(&self) {
        self.forget();
    }

    // No checkpoint of the job is queued from now on, though the changes
    // waiting are kept for a cancel that is handed back. A move waiting on
    // their commit hears now that it will not come: a change still waiting
    // for a volume's writer is never queued once cancelled, and a stopped
    // graph waiting on that word, as one held for a full disk is, would
    // never go. A cancel handed back takes its checkpoint again and waits
    // on that one.
    pub(in crate::pipeline) fn cancel(&self) {
        let mut slot = self.slot();
        slot.control.cancel();
        if let Some(owed) = slot.owed.take() {
            owed.send(None);
        }
    }

    // Whether no checkpoint is taken of the job any more.
    pub fn given_up(&self) -> bool {
        self.slot().control.cancelled()
    }

    pub fn forget(&self) {
        let mut slot = self.slot();
        slot.control.cancel();
        slot.held = None;
        slot.queued = None;
        slot.gated.clear();
        slot.forced = false;
        slot.oldest = None;
        slot.dirty_bytes = 0;
        slot.enqueued = false;
        if let Some(timer) = slot.timer.take() {
            timer.abort();
        }
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        {
            slot.named.taken = slot.named.committed.clone();
        }
        slot.lost = true;
        if let Some(owed) = slot.owed.take() {
            owed.send(None);
        }
    }

    // The database holds these rows, as a restore read them. A job's
    // checkpoints are one `Pending`, told this before it takes any, so its
    // encoder has read nothing and the next encoding reads the root whole
    // and is compared with them.
    pub fn written(&self, rows: GraphCheckpoint) {
        let mut slot = self.slot();
        slot.feed_verdict = rows.feed_verdict;
        slot.adopted_files = rows.adopted_files;
        let root = i64::from(NodeId::ROOT.0);
        let mut held = Held::default();
        for row in rows.nodes {
            if row.node == root {
                held.root = Some(row);
                continue;
            }
            held.nodes.entry(row.node).or_default().own.nodes.push(row);
        }
        for row in rows.members {
            let node = held.nodes.entry(row.node).or_default();
            node.members
                .entry(row.member)
                .or_default()
                .members
                .push(row);
        }
        for row in rows.coverage {
            let node = held.nodes.entry(row.node).or_default();
            node.members
                .entry(row.member)
                .or_default()
                .coverage
                .push(row);
        }
        for row in rows.crypt {
            held.nodes.entry(row.node).or_default().own.crypt.push(row);
        }
        slot.root_parts.clear();
        for row in rows.parts {
            if row.node == root {
                slot.root_parts.insert(row.part, row.bytes);
            } else {
                held.nodes.entry(row.node).or_default().own.parts.push(row);
            }
        }
        for row in rows.envelopes {
            let node = held.nodes.entry(row.node).or_default();
            node.envelopes.envelopes.push(row);
        }
        for row in rows.holds {
            held.nodes
                .entry(row.node)
                .or_default()
                .holds
                .holds
                .push(row);
        }
        held.held_parts = rows.held_parts;
        slot.held = Some(held);
    }

    // The decoded bytes the rows the database holds, once what is queued is
    // written, spare a restore fetching again; 0 while what it holds is not
    // known.
    pub fn in_hand_bytes(&self) -> u64 {
        self.slot()
            .held
            .as_ref()
            .map_or(0, |held| held.in_hand_bytes)
    }

    // What the stored checkpoint a restore read says is not fetched again,
    // by volume: taken by the restore, off the pipeline's thread, from the
    // root facts it had already decoded, and kept until this run's first
    // checkpoint says it instead. The articles in `refetched` are ones the
    // restore found not on disk and fetches again: they are not in hand.
    pub fn stored_settled(&self, root: &RootFacts, refetched: &[(VolumeIndex, u32)]) {
        let again: std::collections::HashSet<(u32, u32)> = refetched
            .iter()
            .map(|(volume, ordinal)| (volume.0, *ordinal))
            .collect();
        let settled = root
            .volumes
            .iter()
            .zip(0u32..)
            .map(|(facts, volume)| {
                facts
                    .articles
                    .iter()
                    .filter(|(ordinal, article)| {
                        *article != facts::ArticleFacts::Waiting
                            && !again.contains(&(volume, *ordinal))
                    })
                    .map(|(ordinal, _)| *ordinal)
                    .collect()
            })
            .collect();
        self.slot().restored = Some(settled);
    }

    // The ordinals of `volume`'s articles the last checkpoint taken from
    // the job says are not fetched again: what a restore has in hand. For a
    // job restored and not yet checkpointed in this run, what its restore
    // took from the stored checkpoint. None while no checkpoint was taken
    // from the job.
    pub fn checkpoint_settled(&self, volume: usize) -> std::collections::HashSet<u32> {
        let slot = self.slot();
        if slot.held.is_none() {
            return std::collections::HashSet::new();
        }
        // The rows are a restore's, and no checkpoint was taken since: what
        // the restore took from them stands.
        if let Some(restored) = &slot.restored {
            return restored
                .get(volume)
                .map_or_default(|settled| settled.iter().copied().collect());
        }
        slot.root.settled(volume)
    }

    // The spool files of the held parts the last checkpoint taken names,
    // each as its row names it, under the job's working directory.
    pub(in crate::pipeline) fn held_spools(&self) -> Vec<String> {
        self.slot().held.as_ref().map_or_else(Vec::new, |held| {
            held.held_parts
                .iter()
                .map(|row| row.spool_path.clone())
                .collect()
        })
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn tally(&self) -> Tally {
        self.slot().tally
    }
}

// A job with no adopted file.
static EMPTY_ADOPTED: std::collections::BTreeSet<u32> = std::collections::BTreeSet::new();

impl Pipeline {
    pub fn cancel_graph_checkpoint_retries(&self, job_id: JobId) {
        if let Some(graph) = self
            .graph_jobs
            .get(&job_id)
            .or_else(|| self.retiring_graph_jobs.get(&job_id))
        {
            graph.pending().cancel();
        }
    }

    // The job failed: no checkpoint of it is taken again. The changes still
    // waiting are dropped as a failed write's are, and a move waiting on
    // their commit hears now that it will not come. Cancelling alone would
    // leave a change that waited for a volume's writer unqueued for good,
    // and the job's retirement waiting on that word for ever.
    pub(in crate::pipeline) fn give_up_failed_graph_checkpoints(&self, job_id: JobId) {
        if let Some(graph) = self
            .graph_jobs
            .get(&job_id)
            .or_else(|| self.retiring_graph_jobs.get(&job_id))
        {
            graph.pending().job_failed();
        }
    }

    // Called only after the ordered archive command answered: every old
    // checkpoint and its completion callback has relinquished this job.
    pub fn recover_cancelled_graph_checkpoint(&mut self, job_id: JobId) {
        // A job held for a full disk has only a graph that says more than
        // its files hold, still to hear its mail: no checkpoint is taken of
        // it. The job goes on from the checkpoint it was held at.
        if self.held_for_full_disk(job_id) {
            return;
        }
        let held = self.held_part_rows(job_id);
        let Some(graph) = self
            .graph_jobs
            .get_mut(&job_id)
            .or_else(|| self.retiring_graph_jobs.get_mut(&job_id))
        else {
            return;
        };
        let pending = graph.pending().clone();
        // Cancellation deliberately did not acknowledge the old delta. Take
        // a new full snapshot rather than revive that obsolete replay payload.
        pending.forget();
        pending.control().resume();
        if let Some(state) = self.jobs.get_mut(&job_id) {
            state.checkpointed_download_bytes = state.downloaded_bytes;
        }
        let adopted = self.adopted_files.get(&job_id).cloned().unwrap_or_default();
        pending.put_with_feed(
            graph,
            held,
            self.post_probes.verdicts.get(&job_id),
            &adopted,
        );
        let stamp = pending.stamp();
        graph.recorded(stamp);
        if pending
            .await_commit(stamp, job_id.0, &self.graph_runs.written(), &self.db)
            .is_none()
        {
            graph.owe_mail(stamp);
        }
    }

    pub(in crate::pipeline) fn pause_graph_checkpoint(
        &mut self,
        job_id: JobId,
        control: &CheckpointControl,
        revision: u64,
        fault: &CheckpointFault,
    ) {
        // A reply belongs to this checkpoint owner, never to a later graph
        // rebuilt under the same job id after a pause or retry.
        if self.job_failure_started(job_id)
            || control.cancelled()
            || control.revision() != revision
            || !self
                .graph_jobs
                .get(&job_id)
                .or_else(|| self.retiring_graph_jobs.get(&job_id))
                .is_some_and(|graph| graph.pending().control().same(control))
        {
            return;
        }
        self.hold_graph_job_on_host_error(
            job_id,
            crate::jobs::hold::JobFault::CheckpointUnwritten(fault.clone()),
        );
    }

    // The host failed the job a step it cannot go on without: the job
    // pauses, keeping its files, with the reason the operator resolves
    // before resuming it. A host error never fails a job.
    pub(in crate::pipeline) fn hold_graph_job_on_host_error(
        &mut self,
        job_id: JobId,
        cause: crate::jobs::hold::JobFault,
    ) {
        let Some(state) = self.jobs.get_mut(&job_id) else {
            return;
        };
        if state.run_state != crate::jobs::model::RunState::Paused {
            state.paused_resume_status = Some(state.status.clone());
            state.paused_resume_download_state = Some(state.download_state);
            state.paused_resume_post_state = Some(state.post_state);
            self.remove_pending_completion_check(job_id);
            self.transition_postprocessing_status(
                job_id,
                crate::jobs::model::JobStatus::Paused,
                crate::pipeline::RuntimeRow::Written,
            );
        }
        if let Some(state) = self.jobs.get_mut(&job_id) {
            state.failure_error = Some(cause);
        }
        self.report_job(job_id);
    }

    // A graph job's durable download floor: the bytes its last checkpoint
    // spares a restore. `None` once the job has gone.
    pub(in crate::pipeline) fn graph_checkpointed_bytes(&self, job_id: JobId) -> Option<u64> {
        self.graph_jobs
            .get(&job_id)
            .map(|graph| graph.pending().in_hand_bytes())
    }

    // Checkpoint the job's tree as it stands now, again for as long as a
    // member's file moved: the move is recorded by the next checkpoint.
    pub(crate) fn checkpoint_graph_job(&mut self, job_id: JobId) {
        let mail = self.graph_runs.written();
        loop {
            let held = self.held_part_rows(job_id);
            let Some(graph) = self.graph_jobs.get_mut(&job_id) else {
                return;
            };
            if graph.pending().control().cancelled() {
                return;
            }
            // What the job counted downloaded is what this checkpoint holds.
            // None is taken while the job holds it back.
            if !graph.checkpoint_held()
                && let Some(state) = self.jobs.get_mut(&job_id)
            {
                state.checkpointed_download_bytes = state.downloaded_bytes;
            }
            let feed_verdict = self.post_probes.verdicts.get(&job_id);
            let adopted = self.adopted_files.get(&job_id).unwrap_or(&EMPTY_ADOPTED);
            match checkpoint_job(
                graph,
                job_id,
                &self.db,
                &mail,
                held,
                feed_verdict,
                adopted,
                false,
            ) {
                Ok(true) => {}
                Ok(false) => return,
                // A file that could not move fails the job, as it does when
                // the run mail says the commit.
                Err(error) => return self.after_graph_result(job_id, Err(error.into())),
            }
        }
    }

    // A step reached the job and wrote its bytes. Its checkpoint is taken
    // once the write it joins is due, or at once while a move waits on a
    // commit; until then nothing is read of the job.
    pub(in crate::pipeline) fn step_graph_checkpoint(&mut self, job_id: JobId) {
        let Some(graph) = self.graph_jobs.get(&job_id) else {
            return;
        };
        let pending = graph.pending();
        if pending.control().cancelled() {
            return;
        }
        if graph.awaits_commit() || pending.stepped(job_id, &self.graph_runs.written()) {
            self.checkpoint_graph_job(job_id);
        }
    }

    // Take the checkpoint of the steps no checkpoint has read yet, if any.
    pub(in crate::pipeline) fn take_stepped_graph_checkpoint(&mut self, job_id: JobId) {
        if self
            .graph_jobs
            .get(&job_id)
            .is_some_and(|graph| graph.pending().unread_steps())
        {
            self.checkpoint_graph_job(job_id);
        }
    }

    // The wake a step armed: its checkpoint is due. One of a graph the job
    // no longer has, or of a writer cancelled since, takes nothing.
    pub(in crate::pipeline) fn graph_checkpoint_due(
        &mut self,
        job_id: JobId,
        control: &CheckpointControl,
    ) {
        if self.job_failure_started(job_id)
            || !self
                .graph_jobs
                .get(&job_id)
                .is_some_and(|graph| graph.pending().control().same(control))
        {
            return;
        }
        self.checkpoint_graph_job(job_id);
    }

    // Queue the job's change for the database now, the steps not yet
    // taken in it first.
    pub fn flush_graph_checkpoint(&mut self, job_id: JobId) {
        self.take_stepped_graph_checkpoint(job_id);
        if let Some(graph) = self.graph_jobs.get(&job_id) {
            graph
                .pending()
                .queue(&self.db, job_id, &self.graph_runs.written(), true);
        }
    }
}

// Take one checkpoint of the job's tree as it stands now. A member's file
// that waits to move moves once the checkpoint that records the name it
// wants has committed: when it already has, the move runs here and the
// caller checkpoints again to record it, which the result says; otherwise
// the database's word that it has comes through `mail`, and a write is
// queued to carry it. The change is queued for the database once its write
// is due, or at once when `force`. Every job checkpoints through here, the
// pipeline's and the ones outside it alike.
//
// While an object is out for its work none is taken: its facts as it left
// hold the work undone, which a restart cannot always do without the tree.
// Nor while a release of held bytes stands, with the closes behind it
// (`GraphJob::checkpoint_held`). The steps stay unread and the checkpoint
// is owed, so nothing more goes out until one is recorded, and the step
// that takes the object back, or pays the release, takes it. A forced one
// still queues at once what earlier checkpoints recorded.
#[allow(clippy::too_many_arguments)]
pub fn checkpoint_job(
    graph: &mut GraphJob,
    job_id: JobId,
    db: &crate::Database,
    mail: &UnboundedSender<Said>,
    held: Vec<HeldPartRow>,
    feed_verdict: Option<&crate::jobs::feed_verdict::FeedVerdict>,
    adopted_files: &std::collections::BTreeSet<u32>,
    force: bool,
) -> Result<bool, crate::pipeline::graph::namespace::WriteError> {
    let pending = graph.pending().clone();
    if graph.checkpoint_held() {
        graph.owe_checkpoint();
        if force {
            pending.queue(db, job_id, mail, true);
        }
        return Ok(false);
    }
    pending.put_with_feed(graph, held, feed_verdict, adopted_files);
    graph.recorded(pending.stamp());
    let mut moved = false;
    if graph.awaits_commit() {
        match pending.await_commit(graph.awaited(), job_id.0, mail, db) {
            Some(committed) => moved = graph.committed(committed)?,
            None => {
                graph.owe_mail(graph.awaited());
            }
        }
    }
    pending.queue(db, job_id, mail, force);
    Ok(moved)
}

impl Pending {
    // The disk bears out a change that waited for it: queue its write.
    pub fn queue_released(
        &self,
        db: &crate::Database,
        job_id: JobId,
        mail: &UnboundedSender<Said>,
    ) {
        if self.gated() || self.slot().queued.is_some() {
            self.queue(db, job_id, mail, false);
        }
    }

    // Queue the write that takes the job's waiting change, if any, and says
    // what it committed. A write dropped before it runs has failed.
    pub fn queue(
        &self,
        db: &crate::Database,
        job_id: JobId,
        mail: &UnboundedSender<Said>,
        force: bool,
    ) {
        let _dispatch = self
            .0
            .dispatch
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut slot = self.slot();
        Self::release(&mut slot);
        let Some(oldest) = slot.oldest else {
            return;
        };
        if slot.control.cancelled() {
            return;
        }
        // The job hears when the writes a held change waits for returned,
        // and its write is queued then. It is told whether or not a write
        // is out now: that write takes only what was released when it ran,
        // and nothing else asks for the next one.
        for gated in slot.gated.iter_mut().filter(|gated| !gated.told) {
            if let Some(barrier) = &gated.barrier {
                gated.told = true;
                barrier.then_tell(job_id, mail);
            }
        }
        // Nothing may be written yet, or the write out takes it: a forced
        // write that cannot go now goes next.
        if slot.enqueued || (slot.queued.is_none() && !slot.gated.is_empty()) {
            slot.forced |= force;
            return;
        }
        let force = force || std::mem::take(&mut slot.forced);
        let due = force
            || slot.dirty_bytes >= CHECKPOINT_BYTES
            || oldest.elapsed() >= CHECKPOINT_AGE
            || slot
                .queued
                .as_ref()
                .is_some_and(|delta| delta.feed_verdict.is_some());
        if !due {
            if slot.timer.is_none() {
                let pending = Arc::downgrade(&self.0);
                let db = db.clone();
                let mail = mail.clone();
                slot.timer = Some(tokio::spawn(async move {
                    tokio::time::sleep_until(oldest + CHECKPOINT_AGE).await;
                    if let Some(pending) = pending.upgrade() {
                        Pending(pending).queue(&db, job_id, &mail, false);
                    }
                }));
            }
            return;
        }
        slot.enqueued = true;
        drop(slot);
        let pending = self.clone();
        let unwritten = Unwritten(Some(pending.clone()));
        let blocked_mail = mail.clone();
        let queued = db.try_queue_graph_checkpoint(job_id, move || {
            let mut unwritten = unwritten;
            let writer = unwritten
                .0
                .as_ref()
                .expect("checkpoint owns its pending state")
                .clone();
            let (delta, stamp) = writer.take();
            let feed_verdict = delta.as_ref().and_then(|delta| delta.feed_verdict.clone());
            let (rows, facts, whole) = delta.as_ref().map_or((0, 0, false), |delta| {
                (delta.rows(), delta.facts(), delta.whole)
            });
            let control = writer.control();
            let failed_control = control.clone();
            let started = Instant::now();
            CheckpointWrite {
                delta: delta.map(Arc::new),
                control,
                blocked: Box::new(move |revision, error| {
                    let _ = blocked_mail.send(Said {
                        scope: job_id.0,
                        node: NodeId::ROOT,
                        generation: stamp,
                        heard: Heard::CheckpointBlocked {
                            control: failed_control.clone(),
                            revision,
                            fault: CheckpointFault::Write(Arc::clone(error)),
                        },
                    });
                }),
                finished: Box::new(move |written| {
                    unwritten.0.take();
                    match written {
                        Ok(()) => {
                            writer.committed(stamp, whole);
                            if let Some(verdict) = feed_verdict {
                                tracing::info!(
                                    job_id = job_id.0,
                                    stamp,
                                    abandoned_files = verdict.abandoned_files().count(),
                                    "server feed verdict committed with checkpoint refusals"
                                );
                            }
                            debug!(
                                job_id = job_id.0,
                                stamp,
                                rows,
                                facts,
                                elapsed_us = started.elapsed().as_micros() as u64,
                                "graph checkpoint written"
                            );
                        }
                        Err(_) => writer.forget(),
                    }
                }),
            }
        });
        if let Err(error) = queued {
            pending.forget();
            // No writer owns this command. Forget its delta, but keep the
            // failure actionable rather than masking it as cancellation.
            pending.control().resume();
            let fault = CheckpointFault::Queue(error.into());
            warn!(job_id = job_id.0, error = %fault, "could not queue the graph checkpoint");
            let _ = mail.send(Said {
                scope: job_id.0,
                node: NodeId::ROOT,
                generation: pending.stamp(),
                heard: Heard::CheckpointBlocked {
                    control: pending.control(),
                    revision: pending.control().revision(),
                    fault,
                },
            });
        }
    }
}

// A queued checkpoint write that has not run. Dropped unrun, as when the
// database's writer goes down first, it has failed.
struct Unwritten(Option<Pending>);

impl Drop for Unwritten {
    fn drop(&mut self) {
        if let Some(pending) = self.0.take() {
            pending.forget();
        }
    }
}

// What an encoding of the root changed of the root's facts parts `held`,
// which it brings up to date: a part counts as changed when its bytes did.
fn root_parts(held: &mut BTreeMap<i64, Arc<[u8]>>, parts: Parts) -> Changes<PartRow> {
    let node = i64::from(NodeId::ROOT.0);
    let mut out = Changes::<PartRow>::new();
    let mut put = |held: &mut BTreeMap<i64, Arc<[u8]>>, part: i64, bytes: Option<Arc<[u8]>>| {
        let row = match bytes {
            Some(bytes) => {
                let same = held
                    .get(&part)
                    .is_some_and(|was| Arc::ptr_eq(was, &bytes) || *was == bytes);
                if same {
                    return;
                }
                held.insert(part, Arc::clone(&bytes));
                Some(PartRow { node, part, bytes })
            }
            None => {
                if held.remove(&part).is_none() {
                    return;
                }
                None
            }
        };
        out.insert((node, part), row);
    };
    match parts {
        Parts::All(parts) => {
            let now: BTreeMap<i64, Arc<[u8]>> = parts
                .into_iter()
                .map(|part| (part.key as i64, part.bytes))
                .collect();
            let gone: Vec<i64> = held
                .keys()
                .filter(|part| !now.contains_key(part))
                .copied()
                .collect();
            for part in gone {
                put(held, part, None);
            }
            for (part, bytes) in now {
                put(held, part, Some(bytes));
            }
        }
        Parts::Changed(parts) => {
            for part in parts {
                put(held, part.key as i64, part.bytes);
            }
        }
    }
    out
}

pub fn part_rows(node: i64, parts: Vec<Part>) -> impl Iterator<Item = PartRow> {
    parts.into_iter().map(move |part| PartRow {
        node,
        // The key's bits, as the column's integer.
        part: part.key as i64,
        bytes: part.bytes,
    })
}

pub fn root_row(version: u16, facts: Vec<u8>) -> NodeRow {
    NodeRow {
        node: i64::from(NodeId::ROOT.0),
        parent: None,
        parent_member: None,
        volumes: None,
        window: None,
        kind: ROOT_KIND.to_owned(),
        state: state_name(NodeState::Live).to_owned(),
        reason: None,
        facts_version: i64::from(version),
        facts,
        winning_password: None,
    }
}

// The rows the job has now of one node: its own, as `node_rows` takes
// them, its kept envelopes' and its holds on scratch.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
fn job_rows(job: &GraphJob, node: NodeId) -> GraphCheckpoint {
    let mut out = job
        .node(node)
        .map_or_else(GraphCheckpoint::default, |(record, files)| {
            node_rows(
                &record,
                |member| files.get(&member).cloned().unwrap_or_default(),
                job.last_offered(node).map(|index| index as i64),
            )
        });
    out.envelopes = envelope_rows(&job.kept_records(node));
    out.holds = hold_rows(node, &job.hold_records(node));
    out
}

// The rows a step keeps match the job's, read whole: a change that marked
// nothing a step reads again shows here.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
fn audit(job: &GraphJob, held: &Held) {
    let mut nodes: std::collections::BTreeSet<i64> = held.nodes.keys().copied().collect();
    job.visit_touched_since(Generations::default(), |node, _| {
        nodes.insert(i64::from(node.0));
    });
    for key in nodes {
        let whole = u32::try_from(key)
            .map(NodeId)
            .map_or_else(|_| GraphCheckpoint::default(), |node| job_rows(job, node));
        let kept = held
            .nodes
            .get(&key)
            .map_or_else(GraphCheckpoint::default, HeldNode::rows);
        assert_eq!(
            kept, whole,
            "node {key}: the rows a step kept are not the job's"
        );
    }
}

// A namespace's holds on disk, in key order, as the ledger lists them.
pub fn hold_rows(node: NodeId, holds: &[(ScratchHold, bool)]) -> Vec<HoldRow> {
    let node = i64::from(node.0);
    let mut out: Vec<HoldRow> = holds
        .iter()
        .map(|(held, on_file)| HoldRow {
            node,
            volume: i64::from(held.volume.0),
            start: held.range.start as i64,
            end: held.range.end as i64,
            scratch_offset: held.scratch_offset as i64,
            on_file: *on_file,
        })
        .collect();
    out.sort_by_key(Row::key);
    out
}

// A node's own rows, each table in key order: its own row and facts parts
// when it holds an object, and its seeds. `password` is the candidate the
// node was offered last.
pub fn own_rows(node: NodeRecord, password: Option<i64>) -> GraphCheckpoint {
    let mut out = GraphCheckpoint::default();
    let id = i64::from(node.node.0);
    if let (Some(kind), Some(facts)) = (node.kind, node.facts) {
        let parent_member = node.volumes.first().map(|(_, member)| i64::from(member.0));
        let volumes: Vec<(u32, u32)> = node
            .volumes
            .into_iter()
            .map(|(volume, member)| (volume.0, member.0))
            .collect();
        out.nodes.push(NodeRow {
            node: id,
            parent: node.parent.map(|parent| i64::from(parent.0)),
            parent_member,
            volumes: rmp_serde::to_vec(&volumes).ok(),
            window: node
                .window
                .map(|window| (window.start as i64, window.end as i64)),
            kind: kind.to_string(),
            state: state_name(node.state).to_owned(),
            reason: node.reason.map(why_text),
            facts_version: i64::from(facts.version),
            facts: facts.bytes,
            winning_password: password,
        });
        out.parts.extend(part_rows(id, facts.parts));
    }
    out.crypt
        .extend(node.crypt.into_iter().map(|crypt| CryptRow {
            node: id,
            member: i64::from(crypt.member.0),
            run_start: crypt.run_start,
            seed: crypt.seed.to_vec(),
        }));
    out.crypt.sort_by_key(Row::key);
    out.parts.sort_by_key(Row::key);
    out
}

// One member's rows: its row and its coverage, in key order. `state` says
// what the writer holds of it.
pub fn member_rows(
    node: i64,
    member: MemberRecord,
    coverage: Vec<CoverageRecord>,
    state: FileState,
) -> GraphCheckpoint {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    MEMBER_ROWS_BUILT.with(|built| built.set(built.get() + 1));
    let mut out = GraphCheckpoint {
        members: vec![member_row(node, member, state)],
        coverage: coverage
            .into_iter()
            .map(|run| coverage_row(node, &run))
            .collect(),
        ..GraphCheckpoint::default()
    };
    out.coverage.sort_by_key(Row::key);
    out
}

fn member_row(node: i64, member: MemberRecord, state: FileState) -> MemberRow {
    MemberRow {
        node,
        member: i64::from(member.member.0),
        name: member.name,
        output_name: member.output_name,
        crc32: member.crc32.map(i64::from),
        length: member.length.map(|length| length as i64),
        closed: member.closed,
        bound: member.bound_to.map(|object| i64::from(object.0)),
        owner: member.owner.map(pair),
        given_up: member.given_up.map(pair),
        buried: member.buried,
        undecided: member.undecided,
        has_file: state.has_file,
        on_disk: state.on_disk,
        refused: state.refused.map(why_text),
        copy_of: member.copy_of.map(|into| i64::from(into.0)),
        refuted_kind: member.refuted.map(|kind| kind.to_string()),
        lifted: member.lifted.map(|lift| Lifted {
            node: i64::from(lift.node.0),
            member: i64::from(lift.member.0),
            position: position_text(&lift.position),
        }),
    }
}

// A lifted member's position, its member ids from the root down, as the
// row keeps it: `0.3.1`.
pub fn position_text(position: &[MemberId]) -> String {
    position
        .iter()
        .map(|member| member.0.to_string())
        .collect::<Vec<_>>()
        .join(".")
}

fn position_named(text: &str) -> Option<Vec<MemberId>> {
    text.split('.')
        .map(|part| part.parse().ok().map(MemberId))
        .collect::<Option<Vec<_>>>()
        .filter(|position| !position.is_empty())
}

fn coverage_row(node: i64, run: &CoverageRecord) -> CoverageRow {
    CoverageRow {
        node,
        member: i64::from(run.member.0),
        start: run.start as i64,
        end: run.end as i64,
        provenance: provenance_name(run.provenance).to_owned(),
        verified: false,
    }
}

// One node's rows, each table in key order: its own, as `own_rows` takes
// them, and its members and their coverage. `files` says what the writer
// holds of each member, `password` the candidate the node was offered last.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub fn node_rows(
    node: &NodeRecord,
    files: impl Fn(MemberId) -> FileState,
    password: Option<i64>,
) -> GraphCheckpoint {
    hooks::borrowed_node_rows(node, files, password)
}

// Test code kept beside the rows it checks: the audit after each step reads it.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
#[doc(hidden)]
pub mod hooks {
    use std::sync::Arc;

    use weaver_graph::{MemberId, NodeRecord};

    use super::FileState;
    use crate::jobs::graph_checkpoint::{GraphCheckpoint, PartRow, Row};

    // The borrowed full-snapshot encoder, independent of incremental owned conversions.
    pub fn borrowed_node_rows(
        node: &NodeRecord,
        files: impl Fn(MemberId) -> FileState,
        password: Option<i64>,
    ) -> GraphCheckpoint {
        let id = i64::from(node.node.0);
        let mut out = GraphCheckpoint::default();
        if let (Some(kind), Some(facts)) = (node.kind, &node.facts) {
            let volumes: Vec<(u32, u32)> = node
                .volumes
                .iter()
                .map(|(volume, member)| (volume.0, member.0))
                .collect();
            out.nodes.push(super::NodeRow {
                node: id,
                parent: node.parent.map(|parent| i64::from(parent.0)),
                parent_member: node.volumes.first().map(|(_, member)| i64::from(member.0)),
                volumes: rmp_serde::to_vec(&volumes).ok(),
                window: node
                    .window
                    .map(|window| (window.start as i64, window.end as i64)),
                kind: kind.to_string(),
                state: super::state_name(node.state).to_owned(),
                reason: node.reason.map(super::why_text),
                facts_version: i64::from(facts.version),
                facts: facts.bytes.clone(),
                winning_password: password,
            });
            out.parts.extend(facts.parts.iter().map(|part| PartRow {
                node: id,
                part: part.key as i64,
                bytes: Arc::clone(&part.bytes),
            }));
        }
        out.crypt
            .extend(node.crypt.iter().map(|crypt| super::CryptRow {
                node: id,
                member: i64::from(crypt.member.0),
                run_start: crypt.run_start,
                seed: crypt.seed.to_vec(),
            }));
        out.members.extend(node.members.iter().map(|member| {
            let state = files(member.member);
            super::MemberRow {
                node: id,
                member: i64::from(member.member.0),
                name: member.name.clone(),
                output_name: member.output_name.clone(),
                crc32: member.crc32.map(i64::from),
                length: member.length.map(|length| length as i64),
                closed: member.closed,
                bound: member.bound_to.map(|object| i64::from(object.0)),
                owner: member.owner.map(super::pair),
                given_up: member.given_up.map(super::pair),
                buried: member.buried,
                undecided: member.undecided,
                has_file: state.has_file,
                on_disk: state.on_disk,
                refused: state.refused.map(super::why_text),
                copy_of: member.copy_of.map(|into| i64::from(into.0)),
                refuted_kind: member.refuted.map(|kind| kind.to_string()),
                lifted: member.lifted.as_ref().map(|lift| super::Lifted {
                    node: i64::from(lift.node.0),
                    member: i64::from(lift.member.0),
                    position: super::position_text(&lift.position),
                }),
            }
        }));
        out.coverage
            .extend(node.coverage.iter().map(|run| super::CoverageRow {
                node: id,
                member: i64::from(run.member.0),
                start: run.start as i64,
                end: run.end as i64,
                provenance: super::provenance_name(run.provenance).to_owned(),
                verified: false,
            }));
        out.members.sort_by_key(Row::key);
        out.coverage.sort_by_key(Row::key);
        out.crypt.sort_by_key(Row::key);
        out.parts.sort_by_key(Row::key);
        out
    }
}

// The kept envelopes' rows, in key order.
pub fn envelope_rows(kept: &[KeptRecord]) -> Vec<EnvelopeRow> {
    let mut out = Vec::new();
    for kept in kept {
        let row = |range: ByteRange, provenance| EnvelopeRow {
            node: i64::from(kept.node.0),
            volume: i64::from(kept.envelope),
            start: range.start as i64,
            end: range.end as i64,
            provenance: provenance_name(provenance).to_owned(),
            closed: kept.closed.map(|length| length as i64),
            settled: kept.settled,
            file: kept.file.clone(),
        };
        // An envelope with nothing kept yet still says whether it closed.
        if kept.runs.is_empty() {
            out.push(row(ByteRange::new(0, 0), Provenance::Fresh));
        }
        out.extend(kept.runs.iter().map(|run| row(run.range, run.provenance)));
    }
    out.sort_by_key(Row::key);
    out
}

pub fn snapshot(rows: &GraphCheckpoint) -> Result<Snapshot, CheckpointError> {
    let root = rows
        .nodes
        .iter()
        .find(|row| row.node == i64::from(NodeId::ROOT.0))
        .filter(|row| row.kind == ROOT_KIND)
        .ok_or(CheckpointError::NoRoot)?;
    let mut parts: BTreeMap<i64, Vec<Part>> = BTreeMap::new();
    for row in &rows.parts {
        parts.entry(row.node).or_default().push(Part {
            key: row.part as u64,
            bytes: Arc::clone(&row.bytes),
        });
    }
    if let Some(node) = parts
        .keys()
        .find(|node| !rows.nodes.iter().any(|row| row.node == **node))
    {
        return Err(CheckpointError::Row {
            node: *node,
            reason: RowRefused::FactsPartsOrphaned,
        });
    }
    let root = facts::decode(
        version(root)?,
        &root.facts,
        parts.get(&root.node).map_or(&[], Vec::as_slice),
    )?;
    let mut nodes: BTreeMap<NodeId, NodeRecord> = BTreeMap::new();
    let mut passwords = BTreeMap::new();
    for row in &rows.nodes {
        let node = node_id(row.node, row.node)?;
        let refuse = |reason| CheckpointError::Row {
            node: row.node,
            reason,
        };
        let mut record = NodeRecord {
            node,
            parent: None,
            volumes: Vec::new(),
            window: None,
            kind: None,
            state: NodeState::Live,
            reason: None,
            facts: None,
            members: Vec::new(),
            coverage: Vec::new(),
            envelopes: Vec::new(),
            crypt: Vec::new(),
        };
        if row.kind != ROOT_KIND {
            let kind = kind_named(&row.kind).ok_or(refuse(RowRefused::Kind))?;
            let volumes: Vec<(u32, u32)> = row
                .volumes
                .as_deref()
                .and_then(|bytes| rmp_serde::from_slice(bytes).ok())
                .ok_or(refuse(RowRefused::Volumes))?;
            record.parent = row
                .parent
                .map(|parent| node_id(row.node, parent))
                .transpose()?;
            record.volumes = volumes
                .into_iter()
                .map(|(volume, member)| (VolumeIndex(volume), MemberId(member)))
                .collect();
            record.window = row
                .window
                .map(|(start, end)| range(row.node, start, end))
                .transpose()?;
            record.kind = Some(kind);
            record.state = state_named(&row.state).ok_or(refuse(RowRefused::State))?;
            record.reason = row
                .reason
                .as_deref()
                .map(|why| why_named(why).ok_or(refuse(RowRefused::Reason)))
                .transpose()?;
            record.facts = Some(Facts {
                kind,
                version: version(row)?,
                bytes: row.facts.clone(),
                parts: parts.remove(&row.node).unwrap_or_default(),
            });
        }
        if let Some(index) = row.winning_password {
            passwords.insert(
                node,
                usize::try_from(index).map_err(|_| refuse(RowRefused::PasswordIndex))?,
            );
        }
        nodes.insert(node, record);
    }
    let mut files = BTreeMap::new();
    for row in &rows.members {
        let node = node_id(row.node, row.node)?;
        let refuse = |reason| CheckpointError::Row {
            node: row.node,
            reason,
        };
        let member = MemberId(u32::try_from(row.member).map_err(|_| refuse(RowRefused::MemberId))?);
        let id_pair = |pair: (i64, i64)| -> Result<(NodeId, VolumeIndex), CheckpointError> {
            Ok((
                node_id(row.node, pair.0)?,
                VolumeIndex(u32::try_from(pair.1).map_err(|_| refuse(RowRefused::Volume))?),
            ))
        };
        let refused = row
            .refused
            .as_deref()
            .map(|why| why_named(why).ok_or(refuse(RowRefused::Refusal)))
            .transpose()?;
        let record = MemberRecord {
            member,
            name: row.name.clone(),
            output_name: row.output_name.clone(),
            crc32: row
                .crc32
                .map(|crc32| u32::try_from(crc32).map_err(|_| refuse(RowRefused::Checksum)))
                .transpose()?,
            length: row
                .length
                .map(|length| u64::try_from(length).map_err(|_| refuse(RowRefused::Length)))
                .transpose()?,
            closed: row.closed,
            bound_to: row
                .bound
                .map(|object| {
                    u32::try_from(object)
                        .map(ObjectId)
                        .map_err(|_| refuse(RowRefused::ObjectId))
                })
                .transpose()?,
            owner: row.owner.map(id_pair).transpose()?,
            given_up: row.given_up.map(id_pair).transpose()?,
            buried: row.buried,
            undecided: row.undecided,
            copy_of: row
                .copy_of
                .map(|into| {
                    u32::try_from(into)
                        .map(MemberId)
                        .map_err(|_| refuse(RowRefused::MemberId))
                })
                .transpose()?,
            // No row keeps it: the tree reads it from the clean coverage at
            // the member's front, and the replay keeps it again.
            fronted: false,
            refuted: row
                .refuted_kind
                .as_deref()
                .map(|kind| kind_named(kind).ok_or(refuse(RowRefused::RefutedKind)))
                .transpose()?,
            lifted: row
                .lifted
                .as_ref()
                .map(|lift| {
                    Ok::<_, CheckpointError>(LiftRecord {
                        node: node_id(row.node, lift.node)?,
                        member: MemberId(
                            u32::try_from(lift.member).map_err(|_| refuse(RowRefused::MemberId))?,
                        ),
                        position: position_named(&lift.position)
                            .ok_or(refuse(RowRefused::LiftPosition))?,
                    })
                })
                .transpose()?,
        };
        nodes
            .get_mut(&node)
            .ok_or(refuse(RowRefused::MembersOrphaned))?
            .members
            .push(record);
        let state = FileState {
            has_file: row.has_file,
            on_disk: row.on_disk.clone(),
            refused,
        };
        if state != FileState::default() {
            files.insert((node, member), state);
        }
    }
    for row in &rows.coverage {
        let node = node_id(row.node, row.node)?;
        let refuse = |reason| CheckpointError::Row {
            node: row.node,
            reason,
        };
        let run = range(row.node, row.start, row.end)?;
        let record = CoverageRecord {
            member: MemberId(u32::try_from(row.member).map_err(|_| refuse(RowRefused::MemberId))?),
            start: run.start,
            end: run.end,
            provenance: provenance_named(&row.provenance).ok_or(refuse(RowRefused::Provenance))?,
        };
        nodes
            .get_mut(&node)
            .ok_or(refuse(RowRefused::CoverageOrphaned))?
            .coverage
            .push(record);
    }
    for row in &rows.crypt {
        let node = node_id(row.node, row.node)?;
        let refuse = |reason| CheckpointError::Row {
            node: row.node,
            reason,
        };
        let record = CryptRecord {
            member: MemberId(u32::try_from(row.member).map_err(|_| refuse(RowRefused::MemberId))?),
            run_start: row.run_start,
            seed: row
                .seed
                .as_slice()
                .try_into()
                .map_err(|_| refuse(RowRefused::Seed))?,
        };
        nodes
            .get_mut(&node)
            .ok_or(refuse(RowRefused::SeedOrphaned))?
            .crypt
            .push(record);
    }
    let mut kept: BTreeMap<(NodeId, u32), KeptRecord> = BTreeMap::new();
    for row in &rows.envelopes {
        let node = node_id(row.node, row.node)?;
        let refuse = |reason| CheckpointError::Row {
            node: row.node,
            reason,
        };
        let envelope = u32::try_from(row.volume).map_err(|_| refuse(RowRefused::Envelope))?;
        let entry = kept.entry((node, envelope)).or_insert_with(|| KeptRecord {
            node,
            envelope,
            runs: Vec::new(),
            closed: None,
            settled: false,
            file: None,
        });
        entry.file.clone_from(&row.file);
        entry.closed = row
            .closed
            .map(|length| u64::try_from(length).map_err(|_| refuse(RowRefused::Length)))
            .transpose()?;
        entry.settled = row.settled;
        let run = range(row.node, row.start, row.end)?;
        if !run.is_empty() {
            entry.runs.push(Run {
                range: run,
                provenance: provenance_named(&row.provenance)
                    .ok_or(refuse(RowRefused::Provenance))?,
            });
        }
    }
    let mut holds = Vec::with_capacity(rows.holds.len());
    for row in &rows.holds {
        let node = node_id(row.node, row.node)?;
        let refuse = |reason| CheckpointError::Row {
            node: row.node,
            reason,
        };
        let scratch_offset =
            u64::try_from(row.scratch_offset).map_err(|_| refuse(RowRefused::ScratchOffset))?;
        holds.push(HoldRecord {
            node,
            held: ScratchHold {
                volume: VolumeIndex(
                    u32::try_from(row.volume).map_err(|_| refuse(RowRefused::Volume))?,
                ),
                range: range(row.node, row.start, row.end)?,
                scratch_offset,
            },
            on_file: row.on_file,
        });
    }
    Ok(Snapshot {
        tree: TreeRecord {
            nodes: nodes.into_values().collect(),
            next_node: root.next_node,
        },
        root,
        files,
        kept: kept.into_values().collect(),
        holds,
        passwords,
    })
}

pub fn pair((node, volume): (NodeId, VolumeIndex)) -> (i64, i64) {
    (i64::from(node.0), i64::from(volume.0))
}

fn node_id(row: i64, id: i64) -> Result<NodeId, CheckpointError> {
    u32::try_from(id)
        .map(NodeId)
        .map_err(|_| CheckpointError::Row {
            node: row,
            reason: RowRefused::NodeId,
        })
}

fn version(row: &NodeRow) -> Result<u16, CheckpointError> {
    u16::try_from(row.facts_version).map_err(|_| CheckpointError::Row {
        node: row.node,
        reason: RowRefused::FactsVersion,
    })
}

fn range(row: i64, start: i64, end: i64) -> Result<ByteRange, CheckpointError> {
    match (u64::try_from(start), u64::try_from(end)) {
        (Ok(start), Ok(end)) if start <= end => Ok(ByteRange::new(start, end)),
        _ => Err(CheckpointError::Row {
            node: row,
            reason: RowRefused::Range,
        }),
    }
}

const KINDS: [Kind; 19] = [
    Kind::RarStore,
    Kind::SevenZipStore,
    Kind::Zip,
    Kind::Tar,
    Kind::Xz,
    Kind::Gzip,
    Kind::Bzip2,
    Kind::Zstd,
    Kind::Brotli,
    Kind::Deflate,
    Kind::Split,
    Kind::RarEngine,
    Kind::SevenZipEngine,
    Kind::ZipEngine,
    Kind::Par2,
    Kind::Par3,
    Kind::Sfv,
    Kind::RarRecovery,
    Kind::RarRecord,
];

// The kind a row names, by the name the kind displays as.
fn kind_named(name: &str) -> Option<Kind> {
    KINDS.into_iter().find(|kind| kind.to_string() == name)
}

// The plan's node states: a live node is open, a retired one refused.
pub fn state_name(state: NodeState) -> &'static str {
    match state {
        NodeState::Live => "open",
        NodeState::Retired => "refused",
    }
}

fn state_named(name: &str) -> Option<NodeState> {
    [NodeState::Live, NodeState::Retired]
        .into_iter()
        .find(|state| state_name(*state) == name)
}

pub fn provenance_name(provenance: Provenance) -> &'static str {
    match provenance {
        Provenance::Fresh => "fresh",
        Provenance::Damaged => "damaged",
        Provenance::Repaired => "repaired",
        Provenance::Refuted => "refuted",
        Provenance::Lost => "lost",
    }
}

fn provenance_named(name: &str) -> Option<Provenance> {
    [
        Provenance::Fresh,
        Provenance::Damaged,
        Provenance::Repaired,
        Provenance::Refuted,
        Provenance::Lost,
    ]
    .into_iter()
    .find(|provenance| provenance_name(*provenance) == name)
}

pub const REASONS: [Why; 19] = [
    Why::Compressed,
    Why::TailUnreachable,
    Why::EncryptedHeader,
    Why::Encrypted,
    Why::UnboundedEntry,
    Why::NotAFile,
    Why::Unrepairable,
    Why::FirstBytesLost,
    Why::HoldsBreached,
    Why::Unsupported,
    Why::Unmapped,
    Why::Unfound { volume: 0 },
    Why::TooDeep,
    Why::InvalidArchive,
    Why::Scattered,
    Why::TooLarge {
        needed: None,
        allowed: None,
    },
    Why::OverMachine {
        needed: 0,
        memory: 0,
    },
    Why::Packed,
    Why::TooMany {
        entries: 0,
        limit: 0,
    },
];

pub fn why_name(why: Why) -> &'static str {
    match why {
        Why::Compressed => "compressed",
        Why::TailUnreachable => "tail_unreachable",
        Why::EncryptedHeader => "encrypted_header",
        Why::Encrypted => "encrypted",
        Why::UnboundedEntry => "unbounded_entry",
        Why::NotAFile => "not_a_file",
        Why::Unrepairable => "unrepairable",
        Why::FirstBytesLost => "first_bytes_lost",
        Why::HoldsBreached => "holds_breached",
        Why::Unsupported => "unsupported",
        Why::Unmapped => "unmapped",
        Why::Unfound { .. } => "unfound",
        Why::TooDeep => "too_deep",
        Why::InvalidArchive => "invalid_archive",
        Why::Scattered => "scattered",
        Why::TooLarge { .. } => "too_large",
        Why::OverMachine { .. } => "over_machine",
        Why::Packed => "packed",
        Why::TooMany { .. } => "too_many",
    }
}

// A reason as a checkpoint row keeps it: its name, and for a decode too
// large the sizes it carried, each `-` where it said none, as
// `too_large:2147483648:-`; for a decode the machine cannot hold, what it
// needed and the machine's memory, as `over_machine:68719476736:34359738368`;
// for a set short of a volume, the volume, as `unfound:2`; for an archive of
// too many entries, how many and the limit, as `too_many:1000001:1000000`.
pub fn why_text(why: Why) -> String {
    let size = |size: Option<u64>| size.map_or_else(|| "-".to_owned(), |size| size.to_string());
    match why {
        Why::Unfound { volume } => format!("{}:{volume}", why_name(why)),
        Why::TooLarge { needed, allowed } => {
            format!("{}:{}:{}", why_name(why), size(needed), size(allowed))
        }
        Why::OverMachine { needed, memory } => {
            format!("{}:{needed}:{memory}", why_name(why))
        }
        Why::TooMany { entries, limit } => format!("{}:{entries}:{limit}", why_name(why)),
        why => why_name(why).to_owned(),
    }
}

pub fn why_named(text: &str) -> Option<Why> {
    let Some((name, sizes)) = text.split_once(':') else {
        return REASONS
            .into_iter()
            .filter(|why| {
                !matches!(
                    why,
                    Why::TooLarge { .. }
                        | Why::OverMachine { .. }
                        | Why::TooMany { .. }
                        | Why::Unfound { .. }
                )
            })
            .find(|why| why_name(*why) == text);
    };
    if name == "unfound" {
        return Some(Why::Unfound {
            volume: sizes.parse().ok()?,
        });
    }
    let size = |size: &str| match size {
        "-" => Some(None),
        size => size.parse().ok().map(Some),
    };
    let (needed, allowed) = sizes.split_once(':')?;
    match name {
        "too_large" => Some(Why::TooLarge {
            needed: size(needed)?,
            allowed: size(allowed)?,
        }),
        "over_machine" => Some(Why::OverMachine {
            needed: needed.parse().ok()?,
            memory: allowed.parse().ok()?,
        }),
        "too_many" => Some(Why::TooMany {
            entries: needed.parse().ok()?,
            limit: allowed.parse().ok()?,
        }),
        _ => None,
    }
}
