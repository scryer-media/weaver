// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A repair's read of the object's volumes, through par3-rs's own packet
// scanner. Each readable span of a volume is one par3-rs source, read
// through the namespace a bounded piece at a time. A metadata packet is
// kept parsed; a data or recovery packet is kept only as where it lies,
// and read back a piece at a time when the rebuild spends it. No volume,
// span or block of recovery is held whole, so a span of any length is
// read and used.
//
// The sets are resolved from the metadata packets as a scan of the whole
// bytes resolved them, and each set's data and recovery packets are kept
// as that resolution kept them: in the order they were found, the first
// copy of each, and a recovery block only under its own set's root, with
// every block that contradicts another for one row of one matrix left out.
// A recovery block is admitted on its header alone; once a repair needs
// the blocks they are hashed whole, falling back to a later copy when the
// first does not hash, and those that hash are what the set has.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use par3_rs::ingest::{IngestedPacket, PacketScanner, PayloadKind, PayloadRef, ScanEvent};
use par3_rs::mount::MountKind;
use par3_rs::runtime::{ExecutionOptions, MemoryBudget, ScanWorkBudget};
use par3_rs::source::{SourceAccess, SourceFile, SourceId, SourceSnapshot};
use par3_rs::{Fingerprint, HEADER_SIZE, InputSetId, Packet, Par3Set, ScanLimits};
use weaver_graph::recovery::MemberAccess;
use weaver_graph::{ByteRange, VolumeIndex};

use super::columns::{Relay, served};

#[cfg(test)]
thread_local! {
    // How often a set's recovery blocks were settled again.
    pub(super) static SETTLED: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    // The most the window's two pieces held at once in the last scan.
    pub(super) static SCAN_WINDOW: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    // While set, what a read takes at once as the scanner's stripe and a
    // piece of the window, in place of what `options` gives the grant: a
    // read below `SCAN_LEAST`, which no grant asks for.
    pub(super) static SCAN_FORCED: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
}

// The most one read of a volume through the namespace takes: the scanner's
// own read size.
pub(super) const PIECE: u64 = 1 << 20;

// The first read a scan takes at an offset it did not just read up to. A
// scan that keeps reading on from a piece reads twice the last piece each
// time, up to `PIECE`: a packet's body streams in a few reads, and the step
// over a recovery block, which reads on only to the next small packet,
// reads no more than this.
const SCAN_PIECE: u64 = 64 * 1024;

// One recovery block of a set: the row of the matrix it is, whether the
// set carries that matrix, and where its bytes lie.
#[derive(Clone)]
pub(super) struct Row {
    pub(super) index: u64,
    pub(super) matrix: Fingerprint,
    pub(super) present: bool,
    pub(super) payload: PayloadRef,
}

// What a set carries beyond its description: its recovery blocks, by index
// then matrix, and its input blocks carried as data, in the order found.
#[derive(Default)]
pub(super) struct Payloads {
    pub(super) recovery: Vec<Row>,
    pub(super) data: Vec<(u64, PayloadRef)>,
    // Every packet of the set the scan admitted, once each, for a repair
    // session to admit in turn.
    pub(super) packets: Vec<IngestedPacket>,
    // Every copy found of each recovery block under the set's root, a
    // checked copy of a block before an unchecked one: what `recovery` is
    // settled from.
    copies: Vec<(Row, IngestedPacket)>,
    // The packets of copies the scan admitted unchecked that authenticated
    // since, as a repair read them.
    passed: HashSet<Fingerprint>,
    // Whether settling left out a block that shared its row of its matrix
    // with another copy that differs: authenticating the copies may tell
    // which of them is the block.
    pub(super) conflicted: bool,
}

impl Payloads {
    // Whether the packet of `payload` is known to hash as it says: the scan
    // hashed it, or a read since did.
    pub(super) fn passed(&self, payload: &PayloadRef) -> bool {
        payload.is_checked() || self.passed.contains(&payload.packet_hash())
    }

    // Whether a copy of a recovery block is yet to be authenticated.
    pub(super) fn unproven(&self) -> bool {
        self.copies
            .iter()
            .any(|(row, _)| !self.passed(&row.payload))
    }

    // Each packet the repair authenticated as it read it.
    pub(super) fn note_passed(&mut self, passed: impl IntoIterator<Item = Fingerprint>) {
        self.passed.extend(passed);
    }

    // The copy of the block `hash` names that the set spends did not
    // authenticate, or did not read: it is left out, and the blocks settled
    // again, so a further copy of the block, or another block, takes its
    // place. Whether there was such a copy.
    pub(super) fn forget(&mut self, hash: Fingerprint) -> bool {
        let Some(at) = self
            .copies
            .iter()
            .position(|(row, _)| row.payload.packet_hash() == hash)
        else {
            return false;
        };
        self.copies.remove(at);
        self.rechoose();
        true
    }

    // `forget` for every block `hashes` names, the blocks settled again
    // once for all of them.
    pub(super) fn forget_all(&mut self, hashes: &HashSet<Fingerprint>) {
        let mut left = hashes.clone();
        self.copies
            .retain(|(row, _)| !left.remove(&row.payload.packet_hash()));
        self.rechoose();
    }

    // The deferred packets handed to a repair session, each as the copy of
    // its block the set keeps, and none for a block it keeps no copy of.
    fn rechoose(&mut self) {
        let chosen: BTreeMap<Fingerprint, &IngestedPacket> = self
            .copies
            .iter()
            .rev()
            .map(|(row, packet)| (row.payload.packet_hash(), packet))
            .collect();
        let deferred = |packet: &IngestedPacket| {
            packet
                .payload()
                .is_some_and(|payload| !payload.is_checked())
        };
        self.packets = std::mem::take(&mut self.packets)
            .into_iter()
            .filter_map(|packet| match deferred(&packet) {
                true => chosen.get(&packet.hash()).map(|&chosen| chosen.clone()),
                false => Some(packet),
            })
            .collect();
        self.settle();
    }

    // The first copy of each block, by index then matrix, with every block
    // left out that shares its row of its matrix with another.
    fn settle(&mut self) {
        #[cfg(test)]
        SETTLED.with(|settled| settled.set(settled.get() + 1));
        let mut first = HashSet::new();
        let mut rows: Vec<Row> = self
            .copies
            .iter()
            .filter(|(row, _)| first.insert(row.payload.packet_hash()))
            .map(|(row, _)| row.clone())
            .collect();
        rows.sort_by_key(|row| (row.index, row.matrix));
        let mut recovery: Vec<Row> = Vec::with_capacity(rows.len());
        // How many rows at the end of `recovery` share one key.
        let mut run = 0;
        let mut conflicted = false;
        for row in rows {
            let same = recovery
                .last()
                .is_some_and(|last| (last.index, last.matrix) == (row.index, row.matrix));
            if !same {
                if run > 1 {
                    recovery.truncate(recovery.len() - run);
                    conflicted = true;
                }
                run = 0;
            }
            recovery.push(row);
            run += 1;
        }
        if run > 1 {
            recovery.truncate(recovery.len() - run);
            conflicted = true;
        }
        self.recovery = recovery;
        self.conflicted = conflicted;
    }

    // Authenticate every recovery block the scan admitted on its header
    // alone and no read has authenticated since, a copy at a time until one
    // passes, and settle the blocks again from those that did. Each packet
    // no longer than `whole` is read whole in one read through the
    // namespace and hashed from that piece. Only a set short of blocks whose copies conflict needs this:
    // otherwise a repair authenticates each block it spends as it reads it.
    // Whether a copy did not authenticate.
    pub(super) fn check(
        &mut self,
        volumes: &Volumes,
        whole: u64,
        access: &mut dyn MemberAccess,
    ) -> bool {
        let options = ExecutionOptions::default();
        let mut passed = HashSet::new();
        let mut failed = false;
        let kept: Vec<bool> = self
            .copies
            .iter()
            .map(|(row, _)| {
                let payload = &row.payload;
                let hash = payload.packet_hash();
                if passed.contains(&hash) {
                    return false;
                }
                let sound =
                    self.passed(payload) || volumes.validate(payload, &options, whole, access);
                failed |= !sound;
                sound && passed.insert(hash)
            })
            .collect();
        let mut kept = kept.into_iter();
        self.copies.retain(|_| kept.next().unwrap_or(false));
        self.passed.extend(passed);
        self.rechoose();
        failed
    }
}

// The sets the volumes describe, each with what it carries, and the reader
// those are read back through.
pub(super) struct Read {
    pub(super) sets: Vec<Par3Set>,
    pub(super) payloads: Vec<Payloads>,
    pub(super) volumes: Arc<Volumes>,
}

// The readable spans of the volumes as par3-rs sources, the span numbered
// `n` being `SourceId(n)`, and the one piece of them held at a time.
pub(super) struct Volumes {
    spans: Mutex<Spans>,
    window: Mutex<Window>,
    // While a repair session reads from a thread of its own, the way its
    // reads go back to the repair's thread.
    relay: Mutex<Option<Relay>>,
}

// The spans by number, and the numbers of spans let go, which a span placed
// later takes: kept across repairs, the spans are as many as the volumes
// hold at once.
#[derive(Default)]
struct Spans {
    at: Vec<Option<(VolumeIndex, ByteRange)>>,
    free: Vec<u64>,
}

// The piece held, and the read the last call found it does not hold. A
// scan also keeps the piece before: stepping over a recovery block reads
// its header and the bytes past its end in one poll, two pieces apart.
#[derive(Default)]
struct Window {
    source: Option<SourceId>,
    start: u64,
    bytes: Vec<u8>,
    before: Option<(SourceId, u64, Vec<u8>)>,
    missed: Option<(SourceId, u64, u64)>,
    // The most one piece holds while a scan reads.
    cap: u64,
    // While a scan reads, a read is answered with what a piece holds from
    // its offset on, short: the scanner reads ahead as far as it can and
    // asks for the rest, rather than for a piece already held again.
    scanning: bool,
    // Packets a check read whole and authenticated, by where they start,
    // held while they fit beside the next a check reads within its bound:
    // a rebuild's reads of them, a stripe of each row in turn, read
    // nothing more. The oldest goes first.
    checked: BTreeMap<(SourceId, u64), Vec<u8>>,
    checked_order: std::collections::VecDeque<(SourceId, u64)>,
    checked_bytes: u64,
}

impl Window {
    // Let the oldest checked packets go until `room` more bytes fit beside
    // them within `most`.
    fn room(&mut self, room: u64, most: u64) {
        while self.checked_bytes + room > most {
            let Some(key) = self.checked_order.pop_front() else {
                return;
            };
            if let Some(gone) = self.checked.remove(&key) {
                self.checked_bytes -= gone.len() as u64;
            }
        }
    }

    // The piece held, a packet just authenticated whole, is kept among the
    // checked ones, within `most` with them.
    fn keep_checked(&mut self, most: u64) {
        let len = self.bytes.len() as u64;
        if len > most {
            return;
        }
        let Some(source) = self.source.take() else {
            return;
        };
        self.room(len, most);
        let key = (source, self.start);
        self.checked_bytes += len;
        self.checked_order.push_back(key);
        if let Some(was) = self.checked.insert(key, std::mem::take(&mut self.bytes)) {
            self.checked_bytes -= was.len() as u64;
        }
    }

    // The held bytes of `want` from `offset` of `source`, if either piece
    // holds them whole; while scanning, as many as a piece holds from
    // `offset` on.
    fn held(&self, source: SourceId, offset: u64, want: u64) -> Option<&[u8]> {
        let current = self
            .source
            .map(|held| (held, self.start, self.bytes.as_slice()));
        let before = self
            .before
            .as_ref()
            .map(|(held, start, bytes)| (*held, *start, bytes.as_slice()));
        let checked = (!self.scanning)
            .then(|| {
                self.checked
                    .range(..=(source, offset))
                    .next_back()
                    .map(|(&(held, start), bytes)| (held, start, bytes.as_slice()))
            })
            .flatten();
        [current, before, checked]
            .into_iter()
            .flatten()
            .find(|&(held, start, bytes)| {
                let end = start + bytes.len() as u64;
                held == source
                    && start <= offset
                    && if self.scanning {
                        offset < end
                    } else {
                        offset + want <= end
                    }
            })
            .map(|(_, start, bytes)| {
                let from = (offset - start) as usize;
                &bytes[from..from + (bytes.len() - from).min(want as usize)]
            })
    }
}

impl Volumes {
    fn new() -> Self {
        Self {
            spans: Mutex::new(Spans::default()),
            window: Mutex::new(Window::default()),
            relay: Mutex::new(None),
        }
    }

    fn spans(&self) -> std::sync::MutexGuard<'_, Spans> {
        self.spans.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The volume and extent the span numbered `source` reads.
    fn placed(&self, source: SourceId) -> Option<(VolumeIndex, ByteRange)> {
        let at = usize::try_from(source.0).ok()?;
        self.spans().at.get(at).copied().flatten()
    }

    fn span(&self, source: SourceId) -> Option<ByteRange> {
        self.placed(source).map(|(_, span)| span)
    }

    // Number `extent` of `volume` as a source, taking the number of a span
    // let go when there is one.
    fn place(&self, volume: VolumeIndex, extent: ByteRange) -> SourceId {
        let mut spans = self.spans();
        match spans.free.pop() {
            Some(at) => {
                spans.at[at as usize] = Some((volume, extent));
                SourceId(at)
            }
            None => {
                spans.at.push(Some((volume, extent)));
                SourceId(spans.at.len() as u64 - 1)
            }
        }
    }

    // The span numbered `source` reads nothing more, and its number is free.
    fn release(&self, source: SourceId) {
        let mut spans = self.spans();
        if let Some(slot) = spans
            .at
            .get_mut(source.0 as usize)
            .filter(|slot| slot.is_some())
        {
            *slot = None;
            spans.free.push(source.0);
        }
    }

    // Before a read: no piece held, and a scan's pieces at most `piece`.
    fn reset(&self, piece: u64) {
        *self.window() = Window {
            cap: piece,
            ..Window::default()
        };
    }

    fn window(&self) -> std::sync::MutexGuard<'_, Window> {
        self.window.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn relayed(&self) -> std::sync::MutexGuard<'_, Option<Relay>> {
        self.relay.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Hold the piece the last read missed, read through the namespace at
    // least `least` wide; only that read's own range when the wider one
    // does not read. With `keep`, the piece held so far is kept beside it.
    // Which read it held, or `None` once the bytes do not read back.
    fn fill(
        &self,
        least: u64,
        keep: bool,
        access: &mut dyn MemberAccess,
    ) -> Option<(SourceId, u64, u64)> {
        let mut window = self.window();
        let missed = window.missed.take()?;
        let (source, offset, mut want) = missed;
        if window.scanning {
            let on =
                window.source == Some(source) && window.start + window.bytes.len() as u64 == offset;
            let most = match on {
                true => (2 * window.bytes.len() as u64).clamp(SCAN_PIECE, PIECE),
                false => SCAN_PIECE,
            }
            .min(window.cap);
            want = want.min(most);
        }
        let (volume, span) = self.placed(source)?;
        let wide = want.max(least).min(span.len().saturating_sub(offset));
        let spare = window.before.take().map(|(_, _, bytes)| bytes);
        let mut bytes = match (keep, window.source.take()) {
            (true, Some(held)) => {
                let start = window.start;
                let kept = std::mem::replace(&mut window.bytes, spare.unwrap_or_default());
                window.before = Some((held, start, kept));
                std::mem::take(&mut window.bytes)
            }
            _ => std::mem::take(&mut window.bytes),
        };
        for len in [wide, want] {
            bytes.clear();
            let range = ByteRange::at(span.start + offset, len);
            if access.read_volume(volume, range, &mut bytes) && bytes.len() as u64 == len {
                window.source = Some(source);
                window.start = offset;
                window.bytes = bytes;
                #[cfg(test)]
                if window.scanning {
                    let before = window
                        .before
                        .as_ref()
                        .map_or(0, |(_, _, bytes)| bytes.len());
                    let held = (window.bytes.len() + before) as u64;
                    SCAN_WINDOW.with(|most| most.set(most.get().max(held)));
                }
                return Some(missed);
            }
            if len == want {
                break;
            }
        }
        window.bytes = bytes;
        None
    }

    // Read `out.len()` bytes of the payload from `offset` through the
    // namespace, no more than asked. Whether all of them read.
    pub(super) fn read(
        &self,
        payload: &PayloadRef,
        offset: u64,
        out: &mut [u8],
        access: &mut dyn MemberAccess,
    ) -> bool {
        let mut last = None;
        loop {
            self.window().missed = None;
            match payload.read_at(offset, out) {
                Ok(read) => return read == out.len(),
                Err(_) => {
                    let missed = self.window().missed;
                    if missed.is_none() || missed == last {
                        return false;
                    }
                    last = self.fill(0, false, access);
                    if last.is_none() {
                        return false;
                    }
                }
            }
        }
    }

    // Whether `payload`'s packet authenticates, read whole in one read
    // through the namespace: a first read of the payload finds where it
    // lies, and the hash reads from the piece that holds the packet, which
    // is held after, so a read of the payload that follows reads nothing.
    // It stays held, beside the others checked, while they fit in `whole`
    // with the next a check reads: a rebuild reads each row a stripe at a
    // time, every row in turn. A packet longer than `whole` is not held: it is hashed as par3-rs
    // reads it, a piece at a time, each read served through the namespace.
    pub(super) fn validate(
        &self,
        payload: &PayloadRef,
        options: &ExecutionOptions,
        whole: u64,
        access: &mut dyn MemberAccess,
    ) -> bool {
        if payload.packet_length() > whole {
            return served(access, |relay| {
                let _relayed = self.relay(relay);
                payload.validate(options).is_ok()
            })
            .unwrap_or(false);
        }
        let checked = {
            // Nothing held answers the first read, so it names the payload's
            // place: the packets checked are set aside for it.
            let mut window = self.window();
            window.missed = None;
            window.source = None;
            window.before = None;
            window.room(payload.packet_length(), whole);
            std::mem::take(&mut window.checked)
        };
        let found = payload.read_at(0, &mut [0; 1]).is_ok_and(|read| read > 0);
        let mut window = self.window();
        window.checked = checked;
        if found {
            return false;
        }
        let Some((source, data, _)) = window.missed else {
            return false;
        };
        let prefix = payload.packet_length() - payload.len();
        let Some(packet) = data.checked_sub(prefix) else {
            return false;
        };
        window.missed = Some((source, packet, payload.packet_length()));
        drop(window);
        let passed = self.fill(0, false, access).is_some() && payload.validate(options).is_ok();
        if passed {
            self.window().keep_checked(whole);
        }
        passed
    }

    // The packets of one span in order, or `None` when the span does not
    // read back whole or the scan fails: such a span contributes nothing.
    // A packet that authenticates and does not parse is stepped past, as
    // the scanner does. A recovery block is admitted on its header alone,
    // unchecked, and its bytes are not read: each read is the one the
    // scanner asks for, so stepping over a block reads only the next
    // packet's header. `Payloads::check` authenticates the blocks once a
    // repair needs them. A packet other than a recovery block that `seen` or
    // the span itself already holds is let go as it is found, so a span of
    // many copies of the description holds one.
    fn scan(
        &self,
        (source, id): (&Arc<dyn SourceAccess>, SourceId),
        options: &ExecutionOptions,
        limits: ScanLimits,
        seen: &HashSet<Fingerprint>,
        access: &mut dyn MemberAccess,
    ) -> Option<Vec<IngestedPacket>> {
        self.window().scanning = true;
        let found = self.scanned((source, id), options, limits, seen, access);
        self.window().scanning = false;
        found
    }

    fn scanned(
        &self,
        (source, id): (&Arc<dyn SourceAccess>, SourceId),
        options: &ExecutionOptions,
        limits: ScanLimits,
        seen: &HashSet<Fingerprint>,
        access: &mut dyn MemberAccess,
    ) -> Option<Vec<IngestedPacket>> {
        let mut scanner = PacketScanner::new(Arc::clone(source), id, options.clone(), limits)
            .ok()?
            .defer_recovery_payloads();
        let mut found = Vec::new();
        let mut here: HashSet<Fingerprint> = HashSet::new();
        // The reads filled since the scan last moved: asked again, the
        // pieces held cannot answer it, and the span does not read back.
        let mut filled = Vec::new();
        let mut was = scanner.position();
        loop {
            self.window().missed = None;
            let at = scanner.position();
            if at != was {
                was = at;
                filled.clear();
            }
            match scanner.poll() {
                Ok(ScanEvent::Packet(packet)) => {
                    let hash = packet.hash();
                    if recovery(&packet) || (!seen.contains(&hash) && here.insert(hash)) {
                        found.push(packet);
                    }
                    filled.clear();
                }
                Ok(ScanEvent::End) => return Some(found),
                Ok(ScanEvent::NeedData { .. }) => {
                    let missed = self.window().missed?;
                    if filled.contains(&missed) {
                        return None;
                    }
                    filled.push(self.fill(0, true, access)?);
                }
                Err(_) if scanner.position() != at => {}
                Err(_) => return None,
            }
        }
    }
}

impl SourceAccess for Volumes {
    fn snapshot(&self, source: SourceId) -> io::Result<Option<SourceSnapshot>> {
        Ok(self.span(source).map(|span| SourceSnapshot {
            len: span.len(),
            generation: 0,
        }))
    }

    // A read is answered whole from the piece held, or not at all, and the
    // read is noted for `fill` (while scanning, with what a piece holds from
    // the offset on, short); from a repair session's thread, whole
    // through the relay or not at all.
    fn read_at(&self, source: SourceId, offset: u64, out: &mut [u8]) -> io::Result<usize> {
        let Some((volume, span)) = self.placed(source) else {
            return Ok(0);
        };
        let want = span.len().saturating_sub(offset).min(out.len() as u64);
        if want == 0 {
            return Ok(0);
        }
        let relay = self.relayed().clone();
        if let Some(relay) = relay {
            return relay.read_volume(volume, ByteRange::at(span.start + offset, want), out);
        }
        let mut window = self.window();
        let Some(held) = window.held(source, offset, want) else {
            window.missed = Some((source, offset, want));
            return Ok(0);
        };
        out[..held.len()].copy_from_slice(held);
        Ok(held.len())
    }

    // Every byte of a readable span arrived.
    fn next_available(&self, source: SourceId, offset: u64) -> io::Result<Option<Range<u64>>> {
        Ok(self
            .span(source)
            .map(|span| span.len())
            .filter(|len| offset < *len)
            .map(|len| offset..len))
    }

    // The pieces held do not change while a scanner reads them.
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

    // No volume is a local file a repair could clone.
    fn open_file(&self, _source: SourceId) -> io::Result<Option<SourceFile>> {
        Ok(None)
    }

    // A volume is read through the namespace on the repair's thread, a
    // piece at a time, so none is read side by side or ahead.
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

#[cfg(test)]
thread_local! {
    // The most the last read of the volumes held of what it scanned, and
    // what it kept of it once every span was scanned.
    pub(super) static SCAN_PEAK: std::cell::Cell<(usize, usize)> =
        const { std::cell::Cell::new((0, 0)) };
}

// The least a scan reads at once: a packet header and the 40 bytes after
// it that name a recovery block, which the scanner reads in one fill to
// step over the block. A narrower stripe does not step over one.
pub(super) const SCAN_LEAST: u64 = HEADER_SIZE as u64 + 40;

// What the scanner's read-ahead and the window's two pieces hold at their
// widest: a grant of this or more scans as wide as they read.
const SCAN_WIDE: u64 = (64 << 10) + PIECE + 2 * PIECE;

// The scanner's own bounds, at the most the scan of the whole bytes let
// one span keep, and the most one piece of the window holds. What a scan
// keeps is metadata, one copy of each description: proportional to the set
// and outside `grant`, it is never refused. What it holds beside that, the
// scanner's buffers and the window's two pieces, is within `grant`: a grant
// narrower than they read at their widest gives each half of it, the
// scanner a stripe narrower than its default, so it reads no further ahead
// than that stripe, and the window pieces of a quarter. Neither reads less
// than `SCAN_LEAST` at a time, so a grant narrower than four of those is
// passed by what they hold.
pub(super) fn options(grant: u64) -> (ExecutionOptions, u64) {
    let mut options = ExecutionOptions::default();
    options.memory = MemoryBudget::new(usize::MAX);
    options.scan_work = ScanWorkBudget::new(u64::MAX);
    options.retained_bytes =
        usize::try_from(ScanLimits::DEFAULT_MAX_RETAINED_BYTES).unwrap_or(usize::MAX);
    if grant >= SCAN_WIDE {
        return (options, PIECE);
    }
    let quarter = grant / 4;
    options.stripe_bytes = quarter.clamp(SCAN_LEAST, (64 << 10) - 1) as usize;
    (options, quarter.clamp(SCAN_LEAST, PIECE))
}

// What the reads of the volumes found, kept from one repair to the next:
// each volume's spans as they were scanned, while the volume holds the
// bytes it held then. Each span keeps what its scan found less the packets
// other than recovery blocks a span before it already had, so what is kept
// holds one copy of each description however many volumes repeat it.
#[derive(Default)]
pub(super) struct Scans {
    volumes: Option<Arc<Volumes>>,
    kept: BTreeMap<VolumeIndex, Kept>,
}

// A volume's spans as scanned while it held the bytes `held` counts.
struct Kept {
    held: u64,
    spans: Vec<KeptSpan>,
}

struct KeptSpan {
    extent: ByteRange,
    source: SourceId,
    // `None` when the span did not read back whole.
    found: Option<Vec<IngestedPacket>>,
}

impl Scans {
    // The pieces of the volumes the last read held go; what it found stays.
    pub(super) fn let_go_pieces(&self) {
        if let Some(volumes) = &self.volumes {
            volumes.reset(PIECE);
        }
    }

    // How many kept spans did not read back whole, and how many did.
    #[cfg(test)]
    pub(super) fn spans_read(&self) -> (usize, usize) {
        let spans = self.kept.values().flat_map(|kept| &kept.spans);
        let unread = spans.clone().filter(|span| span.found.is_none()).count();
        (unread, spans.count() - unread)
    }

    // Whether nothing of a read is kept: no span, no reader.
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.kept.is_empty() && self.volumes.is_none()
    }

    // How many descriptions the kept spans hold, copies counted.
    #[cfg(test)]
    pub(super) fn descriptions(&self) -> usize {
        self.kept
            .values()
            .flat_map(|kept| &kept.spans)
            .flat_map(|span| span.found.iter().flatten())
            .filter(|packet| packet.metadata().is_some())
            .count()
    }
}

impl Kept {
    // Let the spans go, and with them the packets other than recovery
    // blocks first found in them, which are added to `lost`.
    fn release(self, volumes: &Volumes, lost: &mut HashSet<Fingerprint>) {
        for span in self.spans {
            volumes.release(span.source);
            lost.extend(
                span.found
                    .iter()
                    .flatten()
                    .filter(|packet| !recovery(packet))
                    .map(IngestedPacket::hash),
            );
        }
    }
}

#[cfg(test)]
thread_local! {
    // How many spans the reads of the volumes scanned.
    pub(super) static SPANS_SCANNED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

// Every set the readable spans of the volumes describe, read through the
// namespace within the repair's `grant`, with what each carries, each span
// scanned afresh. A job of more sets than `max_sets` has none, as one whose
// packets describe no set whole does.
#[cfg(test)]
pub(super) fn read(
    spans: Vec<(VolumeIndex, ByteRange)>,
    limits: ScanLimits,
    max_sets: usize,
    grant: u64,
    access: &mut dyn MemberAccess,
) -> Read {
    let mut held: Vec<(VolumeIndex, u64, Vec<ByteRange>)> = Vec::new();
    for (volume, extent) in spans {
        match held.last_mut() {
            Some((last, _, extents)) if *last == volume => extents.push(extent),
            _ => held.push((volume, 0, vec![extent])),
        }
    }
    read_kept(&mut Scans::default(), held, limits, max_sets, grant, access)
}

// `read` of the readable extents of each volume, in order, by what each
// holds: a volume holding the bytes it held at the last read is not
// scanned again, and what its spans found then stands. A volume that
// changed or went may have held the first copy of a packet a later span
// let go as already found; when no span before or in its place has that
// packet now, every volume past it is scanned again too, so the read finds
// what a scan of every span finds.
pub(super) fn read_kept(
    scans: &mut Scans,
    held: Vec<(VolumeIndex, u64, Vec<ByteRange>)>,
    limits: ScanLimits,
    max_sets: usize,
    grant: u64,
    access: &mut dyn MemberAccess,
) -> Read {
    let (options, piece) = options(grant);
    #[cfg(test)]
    let (options, piece) = match SCAN_FORCED.with(std::cell::Cell::get) {
        Some(at) => {
            let mut options = options;
            options.stripe_bytes = at as usize;
            (options, at)
        }
        None => (options, piece),
    };
    let volumes = Arc::clone(
        scans
            .volumes
            .get_or_insert_with(|| Arc::new(Volumes::new())),
    );
    volumes.reset(piece);
    let source: Arc<dyn SourceAccess> = volumes.clone();
    #[cfg(test)]
    SCAN_WINDOW.with(|most| most.set(0));
    // What each volume that changed or went first found, until the read
    // passes it.
    let mut lost: BTreeMap<VolumeIndex, HashSet<Fingerprint>> = BTreeMap::new();
    let now: BTreeMap<VolumeIndex, (u64, &[ByteRange])> = held
        .iter()
        .map(|(volume, stamp, extents)| (*volume, (*stamp, extents.as_slice())))
        .collect();
    let stale: Vec<VolumeIndex> = scans
        .kept
        .iter()
        .filter(|&(volume, kept)| {
            now.get(volume).is_none_or(|&(stamp, extents)| {
                stamp != kept.held
                    || !kept
                        .spans
                        .iter()
                        .map(|span| span.extent)
                        .eq(extents.iter().copied())
            })
        })
        .map(|(volume, _)| *volume)
        .collect();
    for volume in stale {
        if let Some(kept) = scans.kept.remove(&volume) {
            kept.release(&volumes, lost.entry(volume).or_default());
        }
    }
    let mut seen: HashSet<Fingerprint> = HashSet::new();
    let mut metadata: Vec<Packet> = Vec::new();
    let mut carried: BTreeMap<InputSetId, Vec<IngestedPacket>> = BTreeMap::new();
    let mut kept: BTreeMap<InputSetId, Vec<IngestedPacket>> = BTreeMap::new();
    // Whether every volume from here on is scanned again.
    let mut afresh = false;
    for (volume, stamp, extents) in held {
        afresh |= missing(&mut lost, &seen, |at| at < volume);
        let mut entry = match scans.kept.remove(&volume) {
            Some(cached) if !afresh => cached,
            cached => {
                if let Some(cached) = cached {
                    cached.release(&volumes, &mut HashSet::new());
                }
                Kept {
                    held: stamp,
                    spans: Vec::new(),
                }
            }
        };
        let fresh = entry.spans.is_empty();
        for (at, extent) in extents.into_iter().enumerate() {
            if fresh {
                let id = volumes.place(volume, extent);
                #[cfg(test)]
                SPANS_SCANNED.with(|scanned| scanned.set(scanned.get() + 1));
                let found = volumes.scan((&source, id), &options, limits, &seen, access);
                entry.spans.push(KeptSpan {
                    extent,
                    source: id,
                    found,
                });
            }
            let Some(found) = entry.spans[at].found.as_mut() else {
                continue;
            };
            // A packet a span before this one found since is let go here.
            found.retain(|packet| {
                // Every copy of a recovery block is kept, for its check to
                // fall back on when the first copy does not hash as its
                // packet says.
                let first = seen.insert(packet.hash());
                if !first && !recovery(packet) {
                    return false;
                }
                if let Some(packet) = packet.metadata() {
                    metadata.push(packet.clone());
                } else if packet.payload().is_some() {
                    carried
                        .entry(packet.input_set_id())
                        .or_default()
                        .push(packet.clone());
                }
                if first {
                    kept.entry(packet.input_set_id())
                        .or_default()
                        .push(packet.clone());
                }
                true
            });
        }
        scans.kept.insert(volume, entry);
        afresh |= missing(&mut lost, &seen, |at| at == volume);
    }
    #[cfg(test)]
    SCAN_PEAK.with(|peak| peak.set((options.memory.peak(), options.memory.used())));
    let empty = |volumes| Read {
        sets: Vec::new(),
        payloads: Vec::new(),
        volumes,
    };
    let Ok(sets) = Par3Set::from_packets(metadata) else {
        return empty(volumes);
    };
    let described: BTreeSet<InputSetId> = sets.iter().map(Par3Set::input_set_id).collect();
    if sets.len() > max_sets || carried.keys().any(|id| !described.contains(id)) {
        return empty(volumes);
    }
    let payloads = sets
        .iter()
        .map(|set| {
            let id = set.input_set_id();
            let mut payloads = payloads(set, carried.remove(&id).unwrap_or_default());
            payloads.packets = kept.remove(&id).unwrap_or_default();
            payloads
        })
        .collect();
    Read {
        sets,
        payloads,
        volumes,
    }
}

// Whether a packet `lost` holds for a volume `passed` takes is in no span
// read so far; the volumes it takes are passed either way.
fn missing(
    lost: &mut BTreeMap<VolumeIndex, HashSet<Fingerprint>>,
    seen: &HashSet<Fingerprint>,
    passed: impl Fn(VolumeIndex) -> bool,
) -> bool {
    let gone: Vec<VolumeIndex> = lost.keys().copied().filter(|&at| passed(at)).collect();
    gone.into_iter()
        .filter_map(|volume| lost.remove(&volume))
        .any(|hashes| !hashes.is_subset(seen))
}

// Whether the packet is a recovery block, every copy of which is kept.
fn recovery(packet: &IngestedPacket) -> bool {
    packet
        .payload()
        .is_some_and(|payload| matches!(payload.kind(), PayloadKind::Recovery { .. }))
}

// What the set carries of `found`, its data and recovery packets in the
// order found: data blocks as they are, and recovery blocks under its own
// root, by index then matrix, with every block left out that shares its
// row of its matrix with another.
fn payloads(set: &Par3Set, found: Vec<IngestedPacket>) -> Payloads {
    let matrices: HashSet<Fingerprint> = set.matrix_packets().iter().map(Packet::hash).collect();
    let mut copies = Vec::new();
    let mut data = Vec::new();
    for packet in found {
        let Some(payload) = packet.payload().cloned() else {
            continue;
        };
        match payload.kind() {
            PayloadKind::Data { index } => data.push((index, payload)),
            PayloadKind::Recovery {
                root,
                matrix,
                index,
            } if root == set.root_hash() => copies.push((
                Row {
                    index,
                    matrix,
                    present: matrices.contains(&matrix),
                    payload,
                },
                packet,
            )),
            PayloadKind::Recovery { .. } => {}
        }
    }
    copies.sort_by_key(|(row, _)| !row.payload.is_checked());
    let mut payloads = Payloads {
        recovery: Vec::new(),
        data,
        packets: Vec::new(),
        copies,
        ..Payloads::default()
    };
    payloads.settle();
    payloads
}
