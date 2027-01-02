// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Repair by columns: the bytes no article vouched for are the damage, and
// par3-rs's repair session rebuilds only those columns where its plan says
// that needs fewer blocks or costs less than rebuilding whole blocks.
//
// The session reads members and volumes and writes members through traits
// it calls from any thread, and the namespace is reached only from the
// thread the repair runs on. So the session runs on a thread of its own,
// and each read and write it makes is handed back to the repair's thread,
// which serves it through the namespace and answers. The repair's thread
// only serves until the session ends; the session decodes on a pool of its
// own, never on the pool the repair runs in.

#[cfg(test)]
use std::cell::Cell;
use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};

use par3_rs::ingest::IngestedPacket;
use par3_rs::mount::MountKind;
use par3_rs::runtime::{EngineError, ExecutionOptions, MemoryBudget};
use par3_rs::session::{ColumnRepairOutcome, DamageMap};
use par3_rs::source::{SourceAccess, SourceFile, SourceId, SourceSnapshot};
use par3_rs::{Par3RepairSession, Par3Set, ScanLimits};
use weaver_graph::recovery::MemberAccess;
use weaver_graph::{ByteRange, MemberId, VolumeIndex};

use super::volumes::Volumes;

#[cfg(test)]
thread_local! {
    // What the last repair by columns did, once one finished.
    pub(super) static COLUMNS: Cell<Option<ColumnRepairOutcome>> = const { Cell::new(None) };
    // Repairs by columns tried, whether or not one finished.
    pub(super) static TRIED: Cell<u32> = const { Cell::new(0) };
    // Plans made for them.
    pub(super) static PLANS: Cell<u32> = const { Cell::new(0) };
    // Rebuild whole blocks only, as before repair by columns.
    pub(super) static WHOLE: Cell<bool> = const { Cell::new(false) };
    // A member changes once after the first plan, so the plan is made again.
    pub(super) static STALE: Cell<bool> = const { Cell::new(false) };
}

// Whether repairs rebuild whole blocks only.
pub(super) fn whole_only() -> bool {
    #[cfg(test)]
    return WHOLE.with(Cell::get);
    #[cfg(not(test))]
    false
}

#[cfg(test)]
fn stale_once() -> bool {
    STALE.with(|stale| stale.replace(false))
}

#[cfg(not(test))]
fn stale_once() -> bool {
    false
}

// What a repair by columns came to.
pub(super) enum Columns {
    // The damage rebuilt and written, and what that took.
    Repaired(#[cfg_attr(not(test), expect(dead_code))] ColumnRepairOutcome),
    // The plan prices whole blocks no dearer, and they rebuild.
    Ordinary,
    // The set holds fewer recovery blocks than the columns need: this many.
    Short(u64),
    // Nothing written: the damage the articles located missed some, or the
    // session could not plan or run. Whole blocks are rebuilt instead.
    Failed,
}

// One member file as the session sees it: the member it is, if any, and its
// length. A file no member is bound to is absent, damaged whole, and what is
// rebuilt into it is not written.
#[derive(Clone, Copy)]
pub(super) struct File {
    pub(super) member: Option<MemberId>,
    pub(super) len: Option<u64>,
}

// One repair by columns of a set.
pub(super) struct Plan<'a> {
    pub(super) set: &'a Par3Set,
    pub(super) packets: &'a [IngestedPacket],
    pub(super) volumes: &'a Volumes,
    // Each file of the set by path, with the source it is bound to.
    pub(super) files: Vec<(String, SourceId, File)>,
    pub(super) damage: DamageMap,
    // Whether whole blocks rebuild the damage with the blocks in hand.
    pub(super) rebuilds: bool,
    pub(super) memory: u64,
    pub(super) workers: usize,
    pub(super) read_strategy: par3_rs::runtime::ReadStrategy,
}

// The source a file's member is read through: the member's own number, or
// for a file no member is bound to, one counted down from the top by its
// place in the set.
pub(super) fn source(member: Option<MemberId>, file: usize) -> SourceId {
    match member {
        Some(member) => SourceId(u64::from(member.0)),
        None => SourceId(u64::MAX - file as u64),
    }
}

// The damage the articles located in one unproven extent of a member: what
// of `extent` no article vouched for, or the whole extent when articles
// vouched for every byte of it and its bytes still failed. `vouched` is the
// member's runs as `in_order` leaves them, so only the runs that reach into
// the extent are looked at: a member has an extent for every unproven block.
pub(super) fn locate(
    damage: &mut DamageMap,
    source: SourceId,
    extent: Range<u64>,
    vouched: &[ByteRange],
) {
    unvouched(extent, vouched, |range| {
        damage.add_range(source, range);
    });
}

// `locate`'s ranges of `extent`, each handed to `each` in offset order.
pub(super) fn unvouched(
    extent: Range<u64>,
    vouched: &[ByteRange],
    mut each: impl FnMut(Range<u64>),
) {
    let mut located = false;
    let mut at = extent.start;
    let from = vouched.partition_point(|run| run.end <= extent.start);
    for run in &vouched[from..] {
        if run.start >= extent.end {
            break;
        }
        let start = run.start.max(extent.start);
        let end = run.end.min(extent.end);
        if start >= end {
            continue;
        }
        if at < start {
            each(at..start);
            located = true;
        }
        at = at.max(end);
    }
    if at < extent.end {
        each(at..extent.end);
        located = true;
    }
    if !located {
        each(extent);
    }
}

// A member's vouched runs by offset, those that overlap or touch joined and
// the empty ones dropped: the same bytes vouched for, with every run ending
// before the next begins, as `locate` reads them.
pub(super) fn in_order(mut runs: Vec<ByteRange>) -> Vec<ByteRange> {
    runs.retain(|run| run.start < run.end);
    runs.sort_unstable_by_key(|run| (run.start, run.end));
    let mut joined: Vec<ByteRange> = Vec::with_capacity(runs.len());
    for run in runs {
        match joined.last_mut() {
            Some(last) if run.start <= last.end => last.end = last.end.max(run.end),
            _ => joined.push(run),
        }
    }
    joined
}

// A read or write the session asks the repair's thread for.
enum Ask {
    Volume(VolumeIndex, ByteRange),
    Member(MemberId, ByteRange),
    Write(MemberId, u64, Vec<u8>),
}

enum Message {
    Ask(Ask, mpsc::SyncSender<Option<Vec<u8>>>),
    Done,
}

// Why the relay gave a par3-rs access nothing back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum Unread {
    #[error("a PAR3 volume did not read back")]
    Volume,
    #[error("the repair stopped serving writes")]
    Writes,
    #[error("a member did not read back")]
    Member,
}

// The way back to the repair's thread.
#[derive(Clone)]
pub(super) struct Relay(Sender<Message>);

impl Relay {
    // The bytes asked for, or for a write an empty answer; `None` when they
    // did not read back or the repair's thread is gone.
    fn ask(&self, ask: Ask) -> Option<Vec<u8>> {
        let (answer, answered) = mpsc::sync_channel(1);
        self.0.send(Message::Ask(ask, answer)).ok()?;
        answered.recv().ok().flatten()
    }

    // A read of `want` bytes of a volume into `out`.
    pub(super) fn read_volume(
        &self,
        volume: VolumeIndex,
        range: ByteRange,
        out: &mut [u8],
    ) -> io::Result<usize> {
        let bytes = self
            .ask(Ask::Volume(volume, range))
            .filter(|bytes| bytes.len() as u64 == range.len())
            .ok_or_else(|| io::Error::other(Unread::Volume))?;
        out[..bytes.len()].copy_from_slice(&bytes);
        Ok(bytes.len())
    }
}

// The set's files as par3-rs sources, read and written through the relay.
struct Members {
    relay: Relay,
    files: BTreeMap<SourceId, File>,
    // Bumped when a member is to read as changed since the plan.
    generation: AtomicU64,
}

impl Members {
    fn file(&self, source: SourceId) -> Option<File> {
        self.files.get(&source).copied()
    }

    // A rebuilt range into its member; one into a file no member is bound
    // to is dropped.
    fn write(&self, source: SourceId, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let Some(member) = self.file(source).and_then(|file| file.member) else {
            return Ok(());
        };
        self.relay
            .ask(Ask::Write(member, offset, bytes.to_vec()))
            .map(drop)
            .ok_or_else(|| io::Error::other(Unread::Writes))
    }
}

impl SourceAccess for Members {
    fn snapshot(&self, source: SourceId) -> io::Result<Option<SourceSnapshot>> {
        Ok(self
            .file(source)
            .and_then(|file| file.len)
            .map(|len| SourceSnapshot {
                len,
                generation: self.generation.load(Ordering::Relaxed),
            }))
    }

    // A read is answered whole through the namespace, or fails: a member's
    // bytes that never arrived are not made up.
    fn read_at(&self, source: SourceId, offset: u64, out: &mut [u8]) -> io::Result<usize> {
        let (Some(member), Some(len)) = self
            .file(source)
            .map_or((None, None), |file| (file.member, file.len))
        else {
            return Ok(0);
        };
        let want = len.saturating_sub(offset).min(out.len() as u64);
        if want == 0 {
            return Ok(0);
        }
        let range = ByteRange::at(offset, want);
        let bytes = self
            .relay
            .ask(Ask::Member(member, range))
            .filter(|bytes| bytes.len() as u64 == want)
            .ok_or_else(|| io::Error::other(Unread::Member))?;
        out[..bytes.len()].copy_from_slice(&bytes);
        Ok(bytes.len())
    }

    fn next_available(&self, source: SourceId, offset: u64) -> io::Result<Option<Range<u64>>> {
        Ok(self
            .file(source)
            .and_then(|file| file.len)
            .filter(|len| offset < *len)
            .map(|len| offset..len))
    }

    // The members change only through the session's own writes.
    fn pin(
        &self,
        _source: SourceId,
        _options: &ExecutionOptions,
    ) -> io::Result<Option<Arc<dyn SourceAccess>>> {
        Ok(None)
    }

    fn open_sequential(&self, _source: SourceId) -> io::Result<Option<Box<dyn io::Read + Send>>> {
        Ok(None)
    }

    // No member is a local file the session could clone.
    fn open_file(&self, _source: SourceId) -> io::Result<Option<SourceFile>> {
        Ok(None)
    }

    // Each read goes through the namespace on the repair's thread, one at a
    // time, so none is read side by side or ahead.
    fn positioned_reads(&self, _source: SourceId) -> bool {
        false
    }

    fn advise(&self, _source: SourceId, _offset: u64, _len: u64) -> io::Result<bool> {
        Ok(false)
    }

    // The namespace's storage is not a mount par3-rs probes.
    fn mount_kind(&self, _source: SourceId) -> MountKind {
        MountKind::Unknown
    }
}

// Repair the damage by columns, serving the session's reads and writes
// through `access` until it ends.
pub(super) fn repair(plan: &Plan<'_>, access: &mut dyn MemberAccess) -> Columns {
    #[cfg(test)]
    TRIED.with(|tried| tried.set(tried.get() + 1));
    let stale = stale_once();
    let (columns, plans) = served(access, |relay| {
        let _relayed = plan.volumes.relay(relay.clone());
        session(plan, relay, stale)
    })
    .unwrap_or((Columns::Failed, 0));
    #[cfg(test)]
    {
        PLANS.with(|counted| counted.set(counted.get() + plans));
        if let Columns::Repaired(outcome) = columns {
            COLUMNS.with(|done| done.set(Some(outcome)));
        }
    }
    let _ = plans;
    columns
}

// Run `work` on a thread of its own, serving the reads and writes it asks
// through its relay with `access` on this one, until it ends. What it came
// to, or `None` when it panicked.
pub(super) fn served<R: Send>(
    access: &mut dyn MemberAccess,
    work: impl FnOnce(Relay) -> R + Send,
) -> Option<R> {
    let (sender, receiver) = mpsc::channel();
    let relay = Relay(sender);
    std::thread::scope(|scope| {
        let worker = {
            let relay = relay.clone();
            scope.spawn(move || {
                let done = relay.clone();
                let result = work(relay);
                let _ = done.0.send(Message::Done);
                result
            })
        };
        drop(relay);
        while let Ok(message) = receiver.recv() {
            match message {
                Message::Ask(ask, answer) => {
                    let _ = answer.send(serve(ask, access));
                }
                Message::Done => break,
            }
        }
        worker.join().ok()
    })
}

fn serve(ask: Ask, access: &mut dyn MemberAccess) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    match ask {
        Ask::Volume(volume, range) => access
            .read_volume(volume, range, &mut bytes)
            .then_some(bytes),
        Ask::Member(member, range) => access.read(member, range, &mut bytes).then_some(bytes),
        Ask::Write(member, offset, written) => {
            access.write_repaired(member, offset, &written);
            Some(bytes)
        }
    }
}

// The session's side: admit the set's packets, bind its files, and plan and
// run the repair, planning again once if a member changed since the plan.
// What it came to, and the plans made.
fn session(plan: &Plan<'_>, relay: Relay, stale: bool) -> (Columns, u32) {
    let members = Arc::new(Members {
        relay,
        files: plan
            .files
            .iter()
            .map(|(_, source, file)| (*source, *file))
            .collect(),
        generation: AtomicU64::new(0),
    });
    let mut options = ExecutionOptions::default();
    options.memory = MemoryBudget::new(usize::try_from(plan.memory).unwrap_or(usize::MAX));
    options.workers = plan.workers.max(1);
    options.read_strategy = plan.read_strategy;
    options.retained_bytes =
        usize::try_from(ScanLimits::DEFAULT_MAX_RETAINED_BYTES).unwrap_or(usize::MAX);
    let access: Arc<dyn SourceAccess> = members.clone();
    let Ok(mut session) = Par3RepairSession::new(plan.set.input_set_id(), access, options) else {
        return (Columns::Failed, 0);
    };
    for packet in plan.packets {
        // A packet the session refuses is left out, as the scan left out
        // those it could not admit.
        let _ = session.merge(packet.clone());
    }
    for (path, source, _) in &plan.files {
        if session.bind_file(path, *source).is_err() {
            return (Columns::Failed, 0);
        }
    }
    let mut stale = stale;
    let mut plans = 0;
    for _ in 0..2 {
        let need = match session.column_repair_need(&plan.damage) {
            Ok(need) => need,
            Err(_) => return (Columns::Failed, plans),
        };
        if !need.is_ready() {
            return (Columns::Short(need.need()), plans);
        }
        let Ok(columns) = session.plan_column_repair(&plan.damage) else {
            return (Columns::Failed, plans);
        };
        plans += 1;
        if plan.rebuilds && columns.cost_estimate().ordinary_is_cheaper() {
            return (Columns::Ordinary, plans);
        }
        if std::mem::take(&mut stale) {
            members.generation.fetch_add(1, Ordering::Relaxed);
        }
        let write =
            |source: SourceId, offset: u64, bytes: &[u8]| members.write(source, offset, bytes);
        match session.execute_column_repair(&columns, &mut { write }) {
            Ok(outcome) => return (Columns::Repaired(outcome), plans),
            // A member changed or was bound anew since the plan: plan again.
            Err(EngineError::SourceChanged(_) | EngineError::InvalidState(_)) => {}
            Err(_) => return (Columns::Failed, plans),
        }
    }
    (Columns::Failed, plans)
}

impl Volumes {
    // Read through `relay` while the guard stands, from the session's thread.
    pub(super) fn relay(&self, relay: Relay) -> Relayed<'_> {
        *self.relayed() = Some(relay);
        Relayed(self)
    }
}

// Reads of the volumes go through the relay until this drops.
pub(super) struct Relayed<'a>(&'a Volumes);

impl Drop for Relayed<'_> {
    fn drop(&mut self) {
        *self.0.relayed() = None;
    }
}
