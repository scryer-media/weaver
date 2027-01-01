// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Walks the packets of one PAR2 volume as its bytes arrive, front to back,
// and hands on only packets whose MD5 passes.
//
// A metadata packet is held whole and parsed by par2-rs, which checks its
// hash; one that fails is not a packet, and the walk resyncs from the byte
// after its magic. A recovery packet is mostly payload, so it is hashed as it
// passes and only its exponent kept; the payload stays in the volume's file
// and is read back when a repair spends it. Bytes that arrive ahead of the
// front are held until the front reaches them, within a bound. Bytes past
// the bound are not held but noted, and when the front reaches them the walk
// asks for them again from the volume's file: a volume is walked to its end
// whatever order its articles came in, so every block it carries is counted.
//
// What the walk has read past it has read as it was then. A range whose
// bytes come again is walked again: from its start, when the front stands
// in it, or by a walk of its own bounded by it, when the front is past it,
// so the walk past the range goes on as it was.
//
// A header is trusted for what it claims only until the bytes say
// otherwise. A streamed packet whose hash fails, or whose claimed end lies
// past the volume's end, was no packet: the walk steps one byte past its
// magic and resyncs from there, as the next packet may begin anywhere in
// what was read as its body. Those bytes have left the hold, so the walk
// asks for them again, and reads them as they come back: from the first
// magic they held, as no byte before it can begin a packet. A volume reads
// again only so much (`REREAD_VOLUMES`); past that the walk goes on from
// where the packet was read to.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use par2_rs::packet::{HEADER_SIZE, MAGIC, PacketHeader, PacketType};
use par2_rs::{FileHashState, Packet, ScannedPacket, parse_packet};
use weaver_graph::ByteRange;

use crate::lost::minus;

// The longest body par2-rs buffers for each metadata type. A longer one, and
// a packet of a type it does not know, is hashed and dropped.
const MAIN_BODY_CAP: u64 = 12 + 32_768 * 16;
const FILE_DESC_BODY_CAP: u64 = 56 + 100_000;
const IFSC_BODY_CAP: u64 = 16 + 32_768 * 20;
const CREATOR_BODY_CAP: u64 = 100_000;
const UNICODE_FILENAME_BODY_CAP: u64 = 16 + 2 * 100_000;
// The one unknown packet par2-rs keeps: the extension that indexes the set's
// slices by a second hash, whose packet is at most 8 MiB. A loading set
// authenticates it against the set's own packets and verifies by it when it
// does; when it does not, the set verifies as if it had none.
pub(super) const EXTENSION_TYPE: [u8; 16] = par2_rs::Blake3Verifier::PACKET_TYPE;
pub(super) const EXTENSION_BODY_CAP: u64 = 8 * 1024 * 1024 - HEADER_SIZE as u64;
// The longest body of the metadata types par2 defines: no other metadata
// packet the walker uses is longer. The extension has its own, longer
// bound, which only a packet of its type is held to.
pub(super) const LONGEST_METADATA_BODY: u64 = max(
    max(MAIN_BODY_CAP, FILE_DESC_BODY_CAP),
    max(
        max(IFSC_BODY_CAP, CREATOR_BODY_CAP),
        UNICODE_FILENAME_BODY_CAP,
    ),
);

const fn max(left: u64, right: u64) -> u64 {
    if left > right { left } else { right }
}
// Bytes ahead of the front a volume may hold. Past it, deliveries wait in
// the volume's file until the front reaches them, and are read from there.
const HOLD_CAP: usize = 8 * 1024 * 1024;
// What a volume may read again because packets in it were none, in lengths
// of the volume. Damage reads little again: a packet with no magic in it
// reads again at most its last seven bytes, and one whose length field is
// wrong at most the rest of the volume. Sixteen whole volumes is far past
// what damage produces, and holds a volume of nested false headers, which
// would read nearly the whole volume again for each, to sixteen volumes of
// extra hashing. Past it a packet that was none is read past, as if it held
// no packet; nothing is refused.
pub(super) const REREAD_VOLUMES: u64 = 16;

// What the walker found at one place in the volume.
#[derive(Debug)]
pub(super) enum Found {
    Metadata {
        set: [u8; 16],
        at: u64,
        hash: [u8; 16],
        packet: Packet,
    },
    Recovery {
        set: [u8; 16],
        exponent: u32,
        range: ByteRange,
    },
    // A packet that passed its hash and is of no use.
    Unused,
    // A packet that failed its hash or ran past the volume's end: examined,
    // and no packet. What it read past is read again (`Again`), while the
    // volume may read bytes again.
    Failed,
    // Places one after another that were not the start of a packet, each
    // stepped past to the next that could be. As many as there were, so a
    // run of them is one entry however long it is.
    Resynced(u64),
    // Bytes the walk read past as a packet that was none, which it reads
    // again from the volume.
    Again(ByteRange),
}

// A packet hashed as it passes.
struct Streamed {
    at: u64,
    header: PacketHeader,
    hasher: FileHashState,
    exponent: u32,
    magic: Magic,
}

// The first magic in a streamed packet's bytes past its own, as far as they
// have passed: where the walk starts again if the packet was none.
#[derive(Default)]
struct Magic {
    first: Option<u64>,
    // The last bytes passed, short of a whole magic, which one may begin in.
    tail: Vec<u8>,
}

impl Magic {
    // The bytes from `at` on pass.
    fn pass(&mut self, at: u64, bytes: &[u8]) {
        if self.first.is_some() {
            return;
        }
        let mut joint = std::mem::take(&mut self.tail);
        let from = at - joint.len() as u64;
        joint.extend_from_slice(&bytes[..bytes.len().min(MAGIC.len() - 1)]);
        self.first = find_magic(&joint)
            .map(|found| from + found)
            .or_else(|| find_magic(bytes).map(|found| at + found));
        let keep = if bytes.len() >= MAGIC.len() - 1 {
            &bytes[bytes.len() + 1 - MAGIC.len()..]
        } else {
            &joint[joint.len().saturating_sub(MAGIC.len() - 1)..]
        };
        self.tail = keep.to_vec();
    }

    // Where a walk that read up to `next` starts again: at the first magic,
    // or where one could still begin.
    fn again(&self, next: u64) -> u64 {
        self.first.unwrap_or(next - self.tail.len() as u64)
    }
}

// Bytes held side by side, those the front passed at their start. The front
// moves over them in place, and what it passed is let go once it is more
// than half: each byte is moved at most once for each time as many are
// passed, and no more than twice what is ahead of the front stays in memory.
#[derive(Default)]
struct Island {
    bytes: Vec<u8>,
    passed: usize,
}

impl Island {
    fn of(bytes: Vec<u8>) -> Self {
        Self { bytes, passed: 0 }
    }

    // The bytes the front has not passed.
    fn ahead(&self) -> &[u8] {
        self.bytes.get(self.passed..).unwrap_or(&[])
    }

    fn len(&self) -> usize {
        self.ahead().len()
    }

    // The front passes this many more bytes: how many had to be moved.
    fn pass(&mut self, bytes: usize) -> usize {
        self.passed += bytes;
        if self.passed <= self.bytes.len() / 2 {
            return 0;
        }
        *self = Self::of(self.ahead().to_vec());
        self.bytes.len()
    }
}

#[derive(Default)]
pub(super) struct Walker {
    // Where the next packet header is expected, or the next byte of the
    // packet being streamed.
    next: u64,
    streamed: Option<Streamed>,
    // The volume's length, once known: no packet runs past it.
    length: Option<u64>,
    // Coalesced islands of bytes at or past `next`, keyed by the offset of
    // the first of them the front has not passed.
    held: BTreeMap<u64, Island>,
    // The bytes the islands hold ahead of the front.
    held_bytes: usize,
    // Bytes copied into and inside the hold.
    #[cfg(test)]
    copied: u64,
    // Ranges no server has; the front steps over them and resyncs, or every
    // packet past a lost article would stay unfound.
    lost: Vec<ByteRange>,
    // Ranges behind the front whose bytes come again, in offset order and
    // apart, each walked again by a walk of its own that ends where the
    // range does.
    again: Vec<(ByteRange, Walker)>,
    // Ranges that arrived past the hold, in offset order and apart: in the
    // volume's file, not yet walked.
    unheld: Vec<ByteRange>,
    // Bytes the volume has read again because packets in it were none,
    // shared by its walk and every walk of its own: see `REREAD_VOLUMES`.
    reread: Arc<AtomicU64>,
    // How far the walk that made this walk of its own had reached: the
    // volume is at least this long.
    reached: u64,
}

impl Walker {
    // A walk resumed where a checkpoint left it, a packet boundary or the
    // start of a range walked again: a packet streamed when the checkpoint
    // was taken is hashed again from its header, and what was held past the
    // front is delivered again by the replay.
    pub(super) fn resumed(front: u64, lost: Vec<ByteRange>) -> Self {
        Self {
            next: front,
            lost,
            ..Self::default()
        }
    }

    // A walk of a range that comes again: it ends at the range's end, as at
    // a loss, and a packet the end cuts is dropped.
    fn bounded(range: ByteRange, of: &Self) -> Self {
        Self {
            length: of.length,
            reread: Arc::clone(&of.reread),
            reached: of.next.max(of.reached),
            ..Self::resumed(range.start, vec![ByteRange::new(range.end, u64::MAX)])
        }
    }

    // The packet boundary the walk has reached, or the earliest a range
    // walked again has: what a resumed walk starts from.
    pub(super) fn front(&self) -> u64 {
        self.resume().0
    }

    // The front a resumed walk starts from and the ranges it steps over:
    // the losses, and what lies between a range walked again and the next
    // place a walk stands, which the walk already read.
    fn resume(&self) -> (u64, Vec<ByteRange>) {
        let mut ahead = self.streamed.as_ref().map_or(self.next, |open| open.at);
        let mut lost = self.lost.clone();
        for (range, walk) in self.again.iter().rev() {
            let (front, inside) = walk.resume();
            lost.extend(
                inside
                    .iter()
                    .filter_map(|piece| piece.intersect(ByteRange::new(0, range.end))),
            );
            if range.end < ahead {
                lost.push(ByteRange::new(range.end, ahead));
            }
            ahead = front;
        }
        (ahead, lost)
    }

    // Whether the packet at the front is a recovery packet: the one being
    // read past it, or one whose header alone has arrived. A volume's first
    // article may hold no more than that header, and it says as much.
    pub(super) fn reading_recovery(&self) -> bool {
        let header = match &self.streamed {
            Some(open) => Some(open.header.packet_type),
            None => self
                .held
                .get(&self.next)
                .map(Island::ahead)
                .filter(|front| front.len() >= HEADER_SIZE && &front[..8] == MAGIC)
                .and_then(|front| PacketHeader::parse(front, self.next).ok())
                .map(|header| header.packet_type),
        };
        matches!(header, Some(PacketType::RecoverySlice))
    }

    // What a resumed walk steps over.
    pub(super) fn lost(&self) -> Vec<ByteRange> {
        self.resume().1
    }

    // The volume's length is known. A packet being streamed past it was
    // none, and is read again from the byte past its magic.
    pub(super) fn sized(&mut self, length: u64, found: &mut Vec<Found>) {
        self.length = Some(length);
        for (_, walk) in &mut self.again {
            walk.sized(length, found);
        }
        if let Some(from) = self
            .streamed
            .as_ref()
            .filter(|open| open.at + open.header.length > length)
            .map(|open| open.magic.again(self.next))
        {
            self.read_again(from, found);
        }
        self.walk(found);
    }

    pub(super) fn deliver(&mut self, offset: u64, bytes: &[u8], found: &mut Vec<Found>) {
        let arrived = ByteRange::at(offset, bytes.len() as u64);
        for (range, walk) in &mut self.again {
            if let Some(piece) = arrived.intersect(*range) {
                let from = (piece.start - offset) as usize;
                walk.deliver(
                    piece.start,
                    &bytes[from..from + piece.len() as usize],
                    found,
                );
            }
        }
        self.again.retain(|(range, walk)| walk.next < range.end);
        if offset + bytes.len() as u64 <= self.next {
            return;
        }
        let skip = self.next.saturating_sub(offset) as usize;
        let start = offset.max(self.next);
        let bytes = &bytes[skip..];
        // Bytes that reach the front are walked whatever is held: they are
        // what lets the held bytes drain. Only bytes that go on hold count.
        if start > self.reach() && self.held_bytes + bytes.len() > HOLD_CAP {
            self.unheld.push(ByteRange::at(start, bytes.len() as u64));
            self.unheld = joined(std::mem::take(&mut self.unheld));
            return;
        }
        self.hold(start, bytes);
        self.walk(found);
    }

    // Where the bytes in hand at the front run out.
    fn reach(&self) -> u64 {
        self.next + self.held.get(&self.next).map_or(0, Island::len) as u64
    }

    // Where the bytes in hand run out at the front and a range that arrived
    // past the hold begins, that range is read again from the volume: it
    // comes to the front, where nothing holds it back.
    fn read_unheld(&mut self, found: &mut Vec<Found>) {
        let reach = self.reach();
        let Some(at) = self
            .unheld
            .iter()
            .position(|range| range.start <= reach && range.end > reach)
        else {
            return;
        };
        let range = ByteRange::new(reach, self.unheld.remove(at).end);
        found.push(Found::Again(range));
    }

    pub(super) fn lose(&mut self, range: ByteRange, found: &mut Vec<Found>) {
        for (bound, walk) in &mut self.again {
            if let Some(piece) = range.intersect(*bound) {
                walk.lose(piece, found);
            }
        }
        self.again.retain(|(range, walk)| walk.next < range.end);
        if range.end > self.next {
            self.lost.push(range);
            self.walk(found);
        }
    }

    // The bytes of the range come again, and what was read of them is not
    // behind the walk: no longer lost, not held, and walked again as they
    // come. When the front stands in the range it starts again from the
    // range's start; a packet the range cuts into is dropped, as its hash
    // read the bytes that were there. When the front is past the range, the
    // range is walked on its own and the walk past it goes on.
    pub(super) fn unposted(&mut self, range: ByteRange, found: &mut Vec<Found>) {
        if range.is_empty() {
            return;
        }
        self.lost = self
            .lost
            .iter()
            .flat_map(|lost| minus(*lost, range))
            .collect();
        self.unheld = self
            .unheld
            .iter()
            .flat_map(|unheld| minus(*unheld, range))
            .collect();
        self.unhold(range);
        for (bound, walk) in &mut self.again {
            if let Some(piece) = range.intersect(*bound) {
                walk.unposted(piece, found);
            }
        }
        if range.start >= self.next {
            return;
        }
        if range.end >= self.next {
            self.streamed = None;
            self.next = range.start;
            // What the walks of their own were to read from the range's
            // start on is read again by this one: they end there.
            for (bound, walk) in &mut self.again {
                if bound.end > range.start {
                    bound.end = range.start.max(bound.start);
                    walk.end_at(bound.end, found);
                }
            }
            self.again.retain(|(bound, walk)| walk.next < bound.end);
            return;
        }
        if self
            .streamed
            .as_ref()
            .is_some_and(|open| open.at < range.end)
        {
            self.streamed = None;
        }
        let mut parts = vec![range];
        for (bound, _) in &self.again {
            parts = parts.iter().flat_map(|part| minus(*part, *bound)).collect();
        }
        let walks: Vec<(ByteRange, Self)> = parts
            .into_iter()
            .map(|part| (part, Self::bounded(part, self)))
            .collect();
        self.again.extend(walks);
        self.again.sort_by_key(|(bound, _)| bound.start);
    }

    // The packet being streamed was none. The walk starts again from `from`,
    // the first magic past its own, and what it read of the packet from
    // there, which has left the hold, comes again from the volume. Once the
    // volume has read again all it may, the walk goes on from where the
    // packet was read to instead, as if those bytes held no packet.
    fn read_again(&mut self, from: u64, found: &mut Vec<Found>) {
        let range = ByteRange::new(from, self.next);
        self.streamed = None;
        if !self.spend_reread(range.len()) {
            found.push(Found::Failed);
            return;
        }
        self.unposted(range, found);
        found.push(Found::Failed);
        found.push(Found::Again(range));
    }

    // Whether the volume may read this many bytes again, which it then has.
    // A volume whose length is not yet known is at least as long as the
    // furthest any of its walks has reached.
    fn spend_reread(&self, bytes: u64) -> bool {
        let length = self.length.unwrap_or(0).max(self.next).max(self.reached);
        let budget = length.saturating_mul(REREAD_VOLUMES);
        let spent = self.reread.load(Ordering::Relaxed);
        let fits = spent.saturating_add(bytes) <= budget;
        if fits {
            self.reread.store(spent + bytes, Ordering::Relaxed);
        }
        fits
    }

    // The bytes the volume has read again because packets in it were none.
    #[cfg(test)]
    pub(super) fn reread(&self) -> u64 {
        self.reread.load(Ordering::Relaxed)
    }

    // A walk of a range walked again ends sooner.
    fn end_at(&mut self, end: u64, found: &mut Vec<Found>) {
        self.lost.retain(|lost| lost.end != u64::MAX);
        self.lost.push(ByteRange::new(end, u64::MAX));
        self.walk(found);
    }

    // Drop the held bytes inside the range.
    fn unhold(&mut self, range: ByteRange) {
        let touching: Vec<u64> = self
            .held
            .range(..range.end)
            .filter(|(at, island)| **at + island.len() as u64 > range.start)
            .map(|(at, _)| *at)
            .collect();
        for at in touching {
            let Some(island) = self.held.remove(&at) else {
                continue;
            };
            self.held_bytes -= island.len();
            let whole = ByteRange::at(at, island.len() as u64);
            for keep in minus(whole, range) {
                let from = (keep.start - at) as usize;
                let kept = island.ahead()[from..from + keep.len() as usize].to_vec();
                self.held_bytes += kept.len();
                self.held.insert(keep.start, Island::of(kept));
            }
        }
    }

    // Merge bytes into the islands; new bytes win where they overlap.
    fn hold(&mut self, start: u64, bytes: &[u8]) {
        let end = start + bytes.len() as u64;
        if !self.unheld.is_empty() {
            let held = ByteRange::new(start, end);
            self.unheld = self
                .unheld
                .iter()
                .flat_map(|unheld| minus(*unheld, held))
                .collect();
        }
        let touching: Vec<u64> = self
            .held
            .range(..=end)
            .filter(|(at, island)| **at + island.len() as u64 >= start)
            .map(|(at, _)| *at)
            .collect();
        let mut merged_start = start;
        let mut merged_end = end;
        let mut islands = Vec::with_capacity(touching.len());
        for at in touching {
            if let Some(island) = self.held.remove(&at) {
                self.held_bytes -= island.len();
                merged_start = merged_start.min(at);
                merged_end = merged_end.max(at + island.len() as u64);
                islands.push((at, island));
            }
        }
        let mut merged = vec![0u8; (merged_end - merged_start) as usize];
        for (at, island) in islands {
            let from = (at - merged_start) as usize;
            merged[from..from + island.len()].copy_from_slice(island.ahead());
        }
        let from = (start - merged_start) as usize;
        merged[from..from + bytes.len()].copy_from_slice(bytes);
        self.held_bytes += merged.len();
        #[cfg(test)]
        {
            self.copied += merged.len() as u64;
        }
        self.held.insert(merged_start, Island::of(merged));
    }

    // Advance the front over every packet the held bytes complete, and over
    // a lost range the front has reached.
    fn walk(&mut self, found: &mut Vec<Found>) {
        while self.step(found) || self.cross_loss() {}
        self.read_unheld(found);
    }

    // Where the held bytes run out and a lost range begins, the front skips
    // to the range's end; a packet the loss cuts is dropped, and what lies
    // past it is not a trusted header and is resynced from.
    fn cross_loss(&mut self) -> bool {
        let reach = self.next + self.held.get(&self.next).map_or(0, Island::len) as u64;
        let Some(lost) = self
            .lost
            .iter()
            .find(|lost| lost.start <= reach && lost.end > self.next)
            .copied()
        else {
            return false;
        };
        self.streamed = None;
        self.advance(lost.end);
        true
    }

    // One packet past the front, or false when the held bytes do not reach
    // the next one.
    fn step(&mut self, found: &mut Vec<Found>) -> bool {
        if self.streamed.is_some() {
            return self.stream(found);
        }
        let Some(front) = self.held.get(&self.next).map(Island::ahead) else {
            return false;
        };
        if front.len() < HEADER_SIZE {
            return false;
        }
        let at = self.next;
        let header = (&front[..8] == MAGIC)
            .then(|| PacketHeader::parse(front, at).ok())
            .flatten();
        let length = self.length;
        let past_end =
            |header: &PacketHeader| length.is_some_and(|length| at + header.length > length);
        let Some(header) = header.filter(|header| !past_end(header)) else {
            let step = resync(front);
            resynced(found);
            self.advance(at + step);
            return true;
        };
        if body_cap(header.packet_type).is_none_or(|cap| header.body_length() > cap) {
            let Some(exponent) = front.get(HEADER_SIZE..HEADER_SIZE + 4) else {
                return false;
            };
            let mut hasher = FileHashState::new();
            hasher.update(&front[32..HEADER_SIZE]);
            let mut magic = Magic::default();
            magic.pass(at + 1, &front[1..HEADER_SIZE]);
            self.streamed = Some(Streamed {
                at,
                exponent: u32::from_le_bytes([exponent[0], exponent[1], exponent[2], exponent[3]]),
                header,
                hasher,
                magic,
            });
            self.advance(at + HEADER_SIZE as u64);
            return true;
        }
        if (front.len() as u64) < header.length {
            return false;
        }
        match parse_packet(&front[..header.length as usize], at) {
            Ok((packet, _)) => {
                found.push(Found::Metadata {
                    set: *header.recovery_set_id.as_bytes(),
                    at,
                    hash: header.packet_hash,
                    packet,
                });
                self.advance(at + header.length);
            }
            Err(_) => {
                resynced(found);
                self.advance(at + 1);
            }
        }
        true
    }

    // Hash what is held of the streamed packet; at its end, hand it on if
    // its hash passes. One that fails was none: the walk starts again from
    // the byte past its magic, reading what it took for the packet again.
    fn stream(&mut self, found: &mut Vec<Found>) -> bool {
        let (Some(open), Some(front)) = (
            self.streamed.as_mut(),
            self.held.get(&self.next).map(Island::ahead),
        ) else {
            return false;
        };
        let end = open.at + open.header.length;
        let take = (end - self.next).min(front.len() as u64) as usize;
        open.hasher.update(&front[..take]);
        open.magic.pass(self.next, &front[..take]);
        let to = self.next + take as u64;
        self.advance(to);
        if to < end {
            return true;
        }
        let Some(open) = self.streamed.take() else {
            return true;
        };
        if open.hasher.finalize() != open.header.packet_hash {
            self.read_again(open.magic.again(self.next), found);
            return true;
        }
        found.push(match open.header.packet_type {
            PacketType::RecoverySlice if open.header.body_length() > 4 => Found::Recovery {
                set: *open.header.recovery_set_id.as_bytes(),
                exponent: open.exponent,
                range: ByteRange::new(open.at, end),
            },
            _ => Found::Unused,
        });
        true
    }

    // Move the front, dropping what it passed.
    fn advance(&mut self, to: u64) {
        self.next = to;
        while let Some(first) = self.held.first_entry()
            && *first.key() < to
        {
            let (at, mut island) = first.remove_entry();
            let len = island.len();
            let passed = usize::try_from(to - at).map_or(len, |passed| passed.min(len));
            self.held_bytes -= passed;
            if passed == len {
                continue;
            }
            let _moved = island.pass(passed);
            #[cfg(test)]
            {
                self.copied += _moved as u64;
            }
            self.held.insert(to, island);
        }
    }

    // The bytes copied into and inside the hold.
    #[cfg(test)]
    pub(super) fn copied(&self) -> u64 {
        self.copied
    }
}

// One place more that was not the start of a packet.
fn resynced(found: &mut Vec<Found>) {
    match found.last_mut() {
        Some(Found::Resynced(places)) => *places += 1,
        _ => found.push(Found::Resynced(1)),
    }
}

// The ranges in offset order, those that touch made one.
fn joined(mut ranges: Vec<ByteRange>) -> Vec<ByteRange> {
    ranges.sort_by_key(|range| range.start);
    let mut out: Vec<ByteRange> = Vec::with_capacity(ranges.len());
    for range in ranges {
        match out.last_mut() {
            Some(last) if range.start <= last.end => {
                *last = ByteRange::new(last.start, last.end.max(range.end));
            }
            _ => out.push(range),
        }
    }
    out
}

fn body_cap(packet_type: PacketType) -> Option<u64> {
    match packet_type {
        PacketType::Main => Some(MAIN_BODY_CAP),
        PacketType::FileDescription => Some(FILE_DESC_BODY_CAP),
        PacketType::InputFileSliceChecksum => Some(IFSC_BODY_CAP),
        PacketType::Creator => Some(CREATOR_BODY_CAP),
        PacketType::UnicodeFilename => Some(UNICODE_FILENAME_BODY_CAP),
        PacketType::Unknown(kind) if kind == EXTENSION_TYPE => Some(EXTENSION_BODY_CAP),
        PacketType::RecoverySlice | PacketType::Unknown(_) => None,
    }
}

// How far to step from a front that is not a trusted header: to the next
// magic in hand, or to where the next magic could still begin.
fn resync(front: &[u8]) -> u64 {
    let found = find_magic(&front[1..]).map(|at| at + 1);
    found.unwrap_or((front.len() + 1 - MAGIC.len()) as u64)
}

fn find_magic(bytes: &[u8]) -> Option<u64> {
    bytes
        .windows(MAGIC.len())
        .position(|window| window == MAGIC)
        .map(|at| at as u64)
}

// What one job's packets may cost across every volume, by par2-rs's three
// scan meters. Its budget keeps them in cells, which an object shared across
// threads cannot hold, so they are counted here the same way.
pub(super) const MAX_EXAMINED: u64 = 1_048_576;
const MAX_RETAINED: usize = 262_144;
const MAX_RETAINED_BYTES: usize = 256 * 1024 * 1024;

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Meter {
    examined: u64,
    retained: usize,
    bytes: usize,
}

impl Meter {
    // A meter that has examined this many packets.
    #[cfg(test)]
    pub(super) fn spent(examined: u64) -> Self {
        Self {
            examined,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(super) fn examined(&self) -> u64 {
        self.examined
    }

    // Charge one packet the walk found, or read as one and found none, or
    // each place it stepped past as the start of none; false once a limit is
    // passed. A step past a place covers all the bytes in hand up to the next
    // magic, so what damage leaves of a volume costs about one for each time
    // bytes of it arrive.
    // Variable metadata plus container and allocation overhead; recovery
    // payloads stay in the volume and cost nothing here.
    pub(super) fn charge(&mut self, found: &Found) -> bool {
        self.examined = self.examined.saturating_add(match found {
            Found::Resynced(places) => *places,
            Found::Metadata { .. }
            | Found::Recovery { .. }
            | Found::Unused
            | Found::Failed
            | Found::Again(_) => 1,
        });
        let variable = match found {
            Found::Unused | Found::Failed | Found::Resynced(_) | Found::Again(_) => None,
            Found::Recovery { .. } => Some(0),
            Found::Metadata { packet, .. } => Some(match packet {
                Packet::Main(main) => (main.recovery_file_ids.len()
                    + main.non_recovery_file_ids.len())
                .saturating_mul(16),
                Packet::FileDescription(file) => file
                    .filename
                    .len()
                    .saturating_add(file.par2_name.len())
                    .saturating_add(file.par2_name_bytes.len()),
                Packet::UnicodeFilename(name) => name.name.len().saturating_mul(5),
                Packet::InputFileSliceChecksum(ifsc) => ifsc
                    .checksums
                    .len()
                    .saturating_mul(size_of::<par2_rs::SliceChecksum>()),
                Packet::Creator(creator) => creator.creator_id.len(),
                Packet::Unknown { body, .. } => body.len(),
                Packet::RecoverySlice(_) => 0,
            }),
        };
        if let Some(variable) = variable {
            self.retained += 1;
            self.bytes = self.bytes.saturating_add(
                variable
                    .saturating_mul(2)
                    .saturating_add(2 * size_of::<ScannedPacket>() + 256),
            );
        }
        self.examined <= MAX_EXAMINED
            && self.retained <= MAX_RETAINED
            && self.bytes <= MAX_RETAINED_BYTES
    }
}
