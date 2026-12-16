// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a repair holds and reads stays with what it needs: an FFT decode
// runs within the memory granted, a cohort reads as many recovery blocks as
// it lost, only intact extents an unproven one names are held for copying,
// and a scan holds one copy of a description however many a volume repeats.

use std::sync::Arc;

use par3_rs::ScanLimits;
use par3_rs::creation::{CreationCodec, CreationOptions, CreationPlan, CreationSource};
use par3_rs::source::{MemorySourceAccess, SourceId};
use weaver_graph::recovery::{MemberAccess, RepairOutcome};
use weaver_graph::{Budget, ByteRange, MemberId, ObjectId, Recovery, VolumeIndex};

use super::super::rebuild::{DECODED, HELD};
use super::super::volumes::{self, SCAN_PEAK, SCAN_WINDOW};
use super::super::{MAX_SETS, Par3};
use crate::par3::columns::WHOLE;
use crate::testing::{Job, Store, par3_set, payload};

const OWN: ObjectId = ObjectId(11);
const MIB: u64 = 1 << 20;

// The set the creator makes over `files` with `codec`, blocks of `block`
// bytes and `recovery` recovery blocks, the index first.
fn made(
    stem: &str,
    files: &[(&str, &[u8])],
    block: u64,
    codec: CreationCodec,
    recovery: Option<u64>,
) -> Vec<(String, Vec<u8>)> {
    let mut access = MemorySourceAccess::default();
    let mut sources = Vec::new();
    for (index, (name, bytes)) in files.iter().enumerate() {
        let source = SourceId(index as u64 + 1);
        access.insert(source, 1, bytes.to_vec().into());
        sources.push(CreationSource {
            name: (*name).into(),
            source,
        });
    }
    let options = CreationOptions {
        block_size: block,
        codec,
        recovery_count: recovery.unwrap_or(0),
        ..CreationOptions::default()
    };
    let access = Arc::new(access);
    let plan = match recovery {
        Some(_) => CreationPlan::build(access, &sources, options),
        None => CreationPlan::build_with_recovery_percent(access, &sources, options, 10),
    }
    .unwrap();
    let out = tempfile::tempdir().unwrap();
    let written = plan.execute(&out.path().join(stem), out.path()).unwrap();
    let mut outputs: Vec<(String, Vec<u8>)> = written
        .iter()
        .map(|path| {
            (
                path.file_name().unwrap().to_str().unwrap().to_owned(),
                std::fs::read(path).unwrap(),
            )
        })
        .collect();
    outputs.sort_by_key(|(name, _)| (name != &format!("{stem}.par3"), name.clone()));
    outputs
}

// The namespace, with the bytes read of the volumes counted.
struct Counted {
    store: Store,
    volume_bytes: u64,
}

impl MemberAccess for Counted {
    fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.store.read(member, range, into)
    }
    fn write_repaired(&mut self, member: MemberId, offset: u64, bytes: &[u8]) {
        self.store.write_repaired(member, offset, bytes);
    }
    fn length(&self, member: MemberId) -> Option<u64> {
        self.store.length(member)
    }
    fn arrived(&self, member: MemberId, range: ByteRange, out: &mut Vec<ByteRange>) {
        self.store.arrived(member, range, out);
    }
    fn read_volume(&mut self, volume: VolumeIndex, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.volume_bytes += range.len();
        self.store.read_volume(volume, range, into)
    }
}

// Sixteen blocks of a mebibyte under one FFT cohort of sixteen recovery
// blocks; the member arrives with `damaged` blocks wrong, and is repaired
// by whole blocks under `budget`. The outcome and the bytes read of the
// volumes.
fn fft_repair(damaged: &[u64], budget: Budget) -> (RepairOutcome, u64) {
    let body = payload(91, (16 * MIB) as usize);
    let fft = CreationCodec::Fft {
        capacity_log2: 4,
        interleave: 0,
    };
    let files = made("grant", &[("grant.bin", &body)], MIB, fft, Some(16));
    let mut job = Job::new(Par3::new(OWN), OWN);
    for (name, bytes) in &files {
        job.volume(name, bytes, 64 << 10, false);
    }
    let mut wrong = body.clone();
    for block in damaged {
        wrong[(block * MIB + 5) as usize] ^= 0x42;
    }
    let member = job.member("grant.bin", &wrong);
    job.object.bind(&mut job.namespace, &mut Vec::new());
    let mut counted = Counted {
        store: std::mem::take(&mut job.store),
        volume_bytes: 0,
    };
    WHOLE.with(|only| only.set(true));
    DECODED.with(|decoded| decoded.set(None));
    let outcome = job.object.repair(&mut counted, budget);
    WHOLE.with(|only| only.set(false));
    assert_eq!(counted.store.members[&member], body);
    (outcome, counted.volume_bytes)
}

// Under a grant far narrower than a block, the FFT decode still rebuilds,
// its stripes narrowed, and its budget is the grant and never passed it.
#[test]
fn an_fft_decode_runs_within_the_memory_granted() {
    let grant = 256 << 10;
    let budget = Budget {
        memory_bytes: Some(grant),
        ..Budget::default()
    };
    let (outcome, _) = fft_repair(&[2, 9], budget);
    assert_eq!(outcome, RepairOutcome::Repaired { slices: 2 });
    let (limit, peak) = DECODED.with(std::cell::Cell::get).unwrap();
    assert_eq!(limit as u64, grant);
    assert!(peak > 0 && peak as u64 <= grant, "{peak}");
}

// Two blocks lost in a cohort of sixteen recovery blocks read two of them,
// not the sixteen, and each once: read whole to authenticate, it stays held
// while the decoder takes it a stripe at a time, so what the damaged repair
// reads past the clean one is two blocks and their packets' headers.
#[test]
fn an_fft_cohort_reads_as_many_recovery_blocks_as_it_lost() {
    let (clean, scanned) = fft_repair(&[], Budget::default());
    assert_eq!(clean, RepairOutcome::Clean);
    let (outcome, read) = fft_repair(&[2, 9], Budget::default());
    assert_eq!(outcome, RepairOutcome::Repaired { slices: 2 });
    let spent = read - scanned;
    assert!((2 * MIB..2 * MIB + MIB / 16).contains(&spent), "{spent}");
}

// One damaged block of many: the intact extents are not held for copying,
// since none carries the damaged block's bytes.
#[test]
fn only_intact_extents_an_unproven_one_names_are_held() {
    let block = 1024;
    let body = payload(92, 64 * block);
    let files = par3_set("held", &[("held.bin", &body)], block as u64, 2);
    let mut job = Job::new(Par3::new(OWN), OWN);
    for (name, bytes) in &files {
        job.volume(name, bytes, 64 << 10, false);
    }
    let mut wrong = body.clone();
    wrong[7 * block + 3] ^= 0x42;
    let member = job.member("held.bin", &wrong);
    job.object.bind(&mut job.namespace, &mut Vec::new());
    HELD.with(|held| held.set(usize::MAX));
    let outcome = job.object.repair(&mut job.store, Budget::default());
    assert_eq!(outcome, RepairOutcome::Repaired { slices: 1 });
    assert_eq!(job.store.members[&member], body);
    assert_eq!(HELD.with(std::cell::Cell::get), 0);
}

// What a read of the volume under `grant` held of what it scanned: the
// scanner's budget at its peak, what it kept once the volume was scanned,
// and the most the window's pieces held; with the recovery blocks found.
struct Scanned {
    peak: u64,
    kept: u64,
    window: u64,
    recovery: usize,
}

impl Scanned {
    // What the scan held beyond the descriptions it kept.
    fn beyond_kept(&self) -> u64 {
        self.peak - self.kept + self.window
    }
}

fn scanned(store: &mut Store, volume: VolumeIndex, grant: u64) -> Scanned {
    let len = store.volumes[&volume].len() as u64;
    let spans = vec![(volume, ByteRange::new(0, len))];
    let read = volumes::read(spans, ScanLimits::default(), MAX_SETS, grant, store);
    assert_eq!(read.sets.len(), 1);
    let (peak, kept) = SCAN_PEAK.with(std::cell::Cell::get);
    Scanned {
        peak: peak as u64,
        kept: kept as u64,
        window: SCAN_WINDOW.with(std::cell::Cell::get),
        recovery: read.payloads[0].recovery.len(),
    }
}

fn scan_peak(store: &mut Store, volume: VolumeIndex) -> u64 {
    scanned(store, volume, u64::MAX).peak
}

// A span of eight copies of the index holds one copy of its description:
// at most what a span of one copy and as many bytes of nothing beside it
// holds, the scanner's own buffers being the same for both, and two copies
// more.
#[test]
fn a_span_of_many_description_copies_holds_one() {
    let block = 64;
    let body = payload(93, 4_000 * block);
    let files = made(
        "copies",
        &[("copies.bin", &body)],
        block as u64,
        CreationCodec::FftAuto,
        None,
    );
    let index = &files[0].1;
    let mut store = Store::default();
    store.volumes.insert(VolumeIndex(0), index.repeat(8));
    let mut once = index.clone();
    once.resize(8 * index.len(), 0);
    store.volumes.insert(VolumeIndex(1), once);
    let many = scan_peak(&mut store, VolumeIndex(0));
    let one = scan_peak(&mut store, VolumeIndex(1));
    assert!(many <= one + 2 * index.len() as u64, "{many} {one}");
}

// A volume far longer than a read-ahead, scanned under a grant narrower
// than one: what the scan holds beyond the descriptions it keeps is within
// the grant and one copy of them, where scanned as wide as it reads it is
// past the grant, and it finds the same set and recovery blocks.
#[test]
fn a_scan_holds_within_the_grant_beyond_the_descriptions_it_keeps() {
    let grant = 256 << 10;
    let body = payload(94, (4 * MIB) as usize);
    let fft = CreationCodec::Fft {
        capacity_log2: 4,
        interleave: 0,
    };
    let files = made("scan", &[("scan.bin", &body)], 256 << 10, fft, Some(16));
    let mut store = Store::default();
    let joined: Vec<u8> = files.iter().flat_map(|(_, bytes)| bytes.clone()).collect();
    assert!(joined.len() as u64 > 2 * MIB);
    store.volumes.insert(VolumeIndex(0), joined);
    let wide = scanned(&mut store, VolumeIndex(0), u64::MAX);
    let narrow = scanned(&mut store, VolumeIndex(0), grant);
    assert!(wide.beyond_kept() > grant, "{}", wide.beyond_kept());
    // A copy of a description met again is held while it hashes, then let
    // go: at most one copy more of what is kept.
    let narrowed = narrow.beyond_kept();
    assert!(
        narrowed <= grant + narrow.kept,
        "{narrowed} {}",
        narrow.kept
    );
    assert_eq!(narrow.kept, wide.kept);
    assert_eq!(narrow.recovery, wide.recovery);
    assert!(narrow.recovery > 0);
    // No grant at all still reads it, a header and a block's name at a time.
    let least = scanned(&mut store, VolumeIndex(0), 0);
    assert_eq!(least.kept, wide.kept);
    assert_eq!(least.recovery, wide.recovery);
}

// The least a scan reads at once is a packet header and the 40 bytes that
// name a recovery block: 88 bytes. A grant narrower than four of those reads
// that much at once all the same, as the scanner's stripe and as a piece of
// the window; a wider one reads a quarter of it.
#[test]
fn a_grant_below_the_scan_floor_reads_at_the_floor() {
    assert_eq!(volumes::SCAN_LEAST, 88);
    for grant in [0, 1, 87, 88, 4 * 88 - 1, 4 * 88] {
        let (options, piece) = volumes::options(grant);
        assert_eq!(options.stripe_bytes, 88, "{grant}");
        assert_eq!(piece, 88, "{grant}");
    }
    let (options, piece) = volumes::options(4 * 89);
    assert_eq!((options.stripe_bytes, piece), (89, 89));
}

// Scanned 88 bytes at a time, the scan steps over each recovery block on
// its header and the 40 bytes after it, and finds the next: every recovery
// block a scan as wide as it reads finds, in the same order, the window
// never holding more than its two pieces of 88.
#[test]
fn a_scan_at_the_floor_steps_over_each_recovery_block_to_the_next() {
    let mut store = floor_volume();
    let (wide, _) = floor_rows(&mut store, u64::MAX).unwrap();
    let (floor, window) = floor_rows(&mut store, 0).unwrap();
    assert!(wide.len() > 1, "{wide:?}");
    assert_eq!(floor, wide);
    assert!(window > 0 && window <= 2 * 88, "{window}");
}

// One volume holding the index and every recovery volume of a small set of
// eight recovery blocks, each of 4 KiB.
fn floor_volume() -> Store {
    let body = payload(95, 64 << 10);
    let fft = CreationCodec::Fft {
        capacity_log2: 3,
        interleave: 0,
    };
    let files = made("floor", &[("floor.bin", &body)], 4 << 10, fft, Some(8));
    let mut store = Store::default();
    let joined: Vec<u8> = files.iter().flat_map(|(_, bytes)| bytes.clone()).collect();
    store.volumes.insert(VolumeIndex(0), joined);
    store
}

// The recovery rows a read of the volume under `grant` found, and the most
// its window held; `None` when it described no set.
fn floor_rows(store: &mut Store, grant: u64) -> Option<(Vec<u64>, u64)> {
    let len = store.volumes[&VolumeIndex(0)].len() as u64;
    let spans = vec![(VolumeIndex(0), ByteRange::new(0, len))];
    let read = volumes::read(spans, ScanLimits::default(), MAX_SETS, grant, store);
    let window = SCAN_WINDOW.with(std::cell::Cell::get);
    let payloads = read.payloads.first()?;
    let rows = payloads.recovery.iter().map(|row| row.index).collect();
    Some((rows, window))
}

// No grant reads less than the floor; a read made to, the scanner's stripe
// and the window's pieces narrower than 88 bytes, gives up on the span: it
// does not read back, contributes nothing, and no set is described. At the
// floor the same span reads.
#[test]
fn a_scan_below_the_floor_gives_up_on_the_span() {
    let mut store = floor_volume();
    let len = store.volumes[&VolumeIndex(0)].len() as u64;
    let read = |store: &mut Store, at: u64| {
        volumes::SCAN_FORCED.with(|forced| forced.set(Some(at)));
        let mut scans = volumes::Scans::default();
        let held = vec![(VolumeIndex(0), 0, vec![ByteRange::new(0, len)])];
        let read = volumes::read_kept(&mut scans, held, ScanLimits::default(), MAX_SETS, 0, store);
        volumes::SCAN_FORCED.with(|forced| forced.set(None));
        (read.sets.len(), scans.spans_read())
    };
    assert_eq!(read(&mut store, 88), (1, (0, 1)));
    for at in [87, 64, 48, 16] {
        assert_eq!(read(&mut store, at), (0, (1, 0)), "{at}");
    }
}

// Carried blocks are written a stripe at a time as wide as the grant: under
// a grant narrower than a block, the stripes not dividing it and a payload
// shorter than its block, the files come out as under a grant wider than
// the block.
#[test]
fn carried_blocks_write_the_same_bytes_under_a_narrow_grant() {
    const BLOCK: u64 = 1024;
    let mut body = payload(71, 5 * BLOCK as usize + 300);
    // Block 1 ends in zeros its payload leaves out.
    body[2 * BLOCK as usize - 200..2 * BLOCK as usize].fill(0);
    let mut files = par3_set("narrow", &[("narrow.bin", &body)], BLOCK, 1);
    let id = par3_rs::scan_packets(&files[0].1).unwrap()[0]
        .1
        .input_set_id();
    for (index, data) in [
        (1, &body[BLOCK as usize..2 * BLOCK as usize - 200]),
        (3, &body[3 * BLOCK as usize..4 * BLOCK as usize]),
    ] {
        let packet = par3_rs::Packet::new(
            id,
            par3_rs::PacketBody::Data(par3_rs::DataPacket {
                block_index: index,
                data: data.to_vec(),
            }),
        );
        files[0].1.extend_from_slice(&packet.to_bytes());
    }
    let repaired = |grant: u64| {
        let mut job = Job::new(Par3::new(OWN), OWN);
        for (name, bytes) in &files {
            job.volume(name, bytes, 700, false);
        }
        let mut wrong = body.clone();
        wrong[BLOCK as usize + 5] ^= 0x42;
        wrong[3 * BLOCK as usize + 1000] ^= 0x42;
        let member = job.member("narrow.bin", &wrong);
        let mut renamed = Vec::new();
        job.object.bind(&mut job.namespace, &mut renamed);
        let writes = job.store.writes;
        let budget = Budget {
            memory_bytes: Some(grant),
            ..Budget::default()
        };
        let outcome = job.object.repair(&mut job.store, budget);
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{grant}: {outcome:?}"
        );
        (
            job.store.members.remove(&member).unwrap(),
            job.store.writes - writes,
        )
    };
    let (wide, wide_writes) = repaired(MIB);
    let (narrow, narrow_writes) = repaired(300);
    assert_eq!(wide, body);
    assert_eq!(narrow, wide);
    // Four stripes of 300, 300, 300 and 124 bytes for each block.
    assert_eq!((wide_writes, narrow_writes), (2, 8));
}
