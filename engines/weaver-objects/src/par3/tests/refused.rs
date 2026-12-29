// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What refusals lose, counted by arithmetic: as a walk of every described
// block counts it, and at the cost of the packets, not of what they
// describe.

use std::collections::{BTreeMap, BTreeSet};

use par3_rs::packet::BlockRange;
use par3_rs::{
    BlockChecksum, ChunkDescription, ChunkTail, ExternalDataPacket, FilePacket, Fingerprint,
    GaloisField, InputSetId, Packet, PacketBody, Par3File, Par3Set, RootPacket, StartPacket,
};
use weaver_graph::{ByteRange, MemberId, Recovery};

use super::super::refused::{Lost, SetBlocks};
use super::{bind, job};
use crate::testing::{par3_set, payload};

struct Seeded(u64);

impl Seeded {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound.max(1)
    }
}

const SET: InputSetId = InputSetId([7; 8]);

fn packet(body: PacketBody) -> Packet {
    Packet::new(SET, body)
}

fn start(block_size: u64) -> Packet {
    packet(PacketBody::Start(StartPacket {
        parent_input_set_id: InputSetId::ZERO,
        parent_root_hash: [0; 16],
        block_size,
        galois_field: GaloisField {
            size: 1,
            generator: 0x1d,
        },
        legacy_random: None,
    }))
}

fn file(name: &str, chunks: Vec<ChunkDescription>) -> Packet {
    packet(PacketBody::File(FilePacket {
        name: name.to_owned(),
        quick_rolling_hash: 0,
        fingerprint: [0; 16],
        option_hashes: Vec::new(),
        chunks,
    }))
}

fn root(blocks: u64, files: &[Packet]) -> Packet {
    packet(PacketBody::Root(RootPacket {
        lowest_unused_block_index: blocks,
        attributes: 0,
        option_hashes: Vec::new(),
        children: files.iter().map(Packet::hash).collect(),
    }))
}

// Every whole block a file describes, with its range and its input block:
// the walk the count made before, kept here only to hold it to.
fn whole_blocks(file: &Par3File, size: u64) -> impl Iterator<Item = (ByteRange, u64)> + '_ {
    let mut at = 0;
    file.chunks().iter().flat_map(move |chunk| {
        let start = at;
        at += chunk.length();
        let (count, first) = match chunk {
            ChunkDescription::Protected {
                length,
                first_block_index: Some(first),
                ..
            } => (length / size, *first),
            _ => (0, 0),
        };
        (0..count).map(move |step| (ByteRange::at(start + step * size, size), first + step))
    })
}

fn walked(
    set: &Par3Set,
    cohorts: u64,
    touched: &[(usize, ByteRange)],
    held: impl Fn(usize, ByteRange) -> bool,
) -> Lost {
    let size = set.block_size();
    let mut prints: BTreeMap<Fingerprint, Vec<(usize, ByteRange)>> = BTreeMap::new();
    for (at, file) in set.files().iter().enumerate() {
        for (range, index) in whole_blocks(file, size) {
            if let Some(sum) = set.block_checksum(index) {
                prints.entry(sum.fingerprint).or_default().push((at, range));
            }
        }
    }
    let mut lost = BTreeSet::new();
    for (at, range) in touched {
        for (block, index) in whole_blocks(&set.files()[*at], size) {
            if block.intersect(*range).is_none() {
                continue;
            }
            let found = set.block_checksum(index).is_some_and(|sum| {
                prints[&sum.fingerprint]
                    .iter()
                    .any(|(at, range)| held(*at, *range))
            });
            if !found {
                lost.insert(index);
            }
        }
    }
    let mut counts: BTreeMap<u64, u64> = BTreeMap::new();
    for index in &lost {
        *counts.entry(index % cohorts).or_insert(0) += 1;
    }
    Lost {
        blocks: lost.len() as u64,
        rows: counts.into_values().max().unwrap_or(0),
    }
}

// Ranges of the set's files refused at random, whole files and slivers
// both, some files not bound: the arithmetic counts what the walk does.
fn agrees(set: &Par3Set, cohorts: u64, rng: &mut Seeded) {
    let whole = SetBlocks::of(set).expect("a set that was read");
    for _ in 0..24 {
        let mut touched = Vec::new();
        for (at, file) in set.files().iter().enumerate() {
            for _ in 0..rng.below(4) {
                let start = rng.below(file.size());
                let most = [3, 200, file.size()][rng.below(3) as usize];
                let len = 1 + rng.below(most);
                let end = (start + len).min(file.size());
                if start < end {
                    touched.push((at, ByteRange::new(start, end)));
                }
            }
        }
        let unbound = rng.below(2 * set.files().len() as u64) as usize;
        let held = |at: usize, block: ByteRange| {
            at != unbound
                && !touched
                    .iter()
                    .any(|(file, range)| *file == at && range.intersect(block).is_some())
        };
        assert_eq!(
            whole.lost(touched.iter().copied(), held),
            walked(set, cohorts, &touched, held),
            "{touched:?}"
        );
    }
}

fn read_set(packets: Vec<Packet>) -> Par3Set {
    let mut sets = Par3Set::from_packets(packets).unwrap();
    assert_eq!(sets.len(), 1);
    sets.remove(0)
}

// Sets the creator makes, with files alike and files of blocks of one byte
// over and over.
#[test]
fn a_created_set_loses_what_a_walk_of_its_blocks_says() {
    let one = payload(301, 20_000);
    let mut two = one.clone();
    two[7_000] ^= 1;
    let same = vec![9u8; 6_000];
    let files = par3_set(
        "set",
        &[
            ("again.bin", &one),
            ("one.bin", &one),
            ("same.bin", &same),
            ("two.bin", &two),
        ],
        256,
        3,
    );
    let packets = par3_rs::scan_packets(&files[0].1)
        .unwrap()
        .into_iter()
        .map(|(_, packet)| packet)
        .collect();
    agrees(&read_set(packets), 1, &mut Seeded(1));
}

// Sets of files whose chunks map blocks other chunks map, chunks nothing
// protects among them, a few checksums over them, blocks dealt round
// several cohorts.
#[test]
fn overlapping_chunks_lose_what_a_walk_of_their_blocks_says() {
    const SIZE: u64 = 40;
    const BLOCKS: u64 = 300;
    for seed in 0..40 {
        let mut rng = Seeded(seed);
        let cohorts = 1 + rng.below(9);
        let files: Vec<Packet> = (0..4)
            .map(|name| {
                let chunks = (0..1 + rng.below(5))
                    .map(|_| {
                        if rng.below(4) == 0 {
                            return ChunkDescription::Unprotected {
                                length: 1 + rng.below(200),
                            };
                        }
                        let first = rng.below(BLOCKS);
                        let count = 1 + rng.below((BLOCKS - first).min(90));
                        let over = rng.below(2) * 5;
                        ChunkDescription::Protected {
                            length: count * SIZE + over,
                            first_block_index: Some(first),
                            tail: match over {
                                0 => ChunkTail::None,
                                _ => ChunkTail::Inline(vec![1; over as usize]),
                            },
                        }
                    })
                    .collect();
                file(&format!("{name}.bin"), chunks)
            })
            .collect();
        let mut packets = vec![start(SIZE), root(BLOCKS, &files)];
        packets.extend(files);
        packets.push(packet(PacketBody::FftMatrix(
            par3_rs::packet::FftMatrixPacket {
                range: BlockRange { first: 0, end: 0 },
                max_recovery_blocks_log2: 3,
                interleave: cohorts - 1,
                interleave_len: 1,
            },
        )));
        for _ in 0..rng.below(5) {
            let first = rng.below(BLOCKS);
            let count = 1 + rng.below((BLOCKS - first).min(60));
            packets.push(packet(PacketBody::ExternalData(ExternalDataPacket {
                first_block_index: first,
                checksums: (0..count)
                    .map(|_| BlockChecksum {
                        rolling_hash: 0,
                        fingerprint: [rng.below(40) as u8; 16],
                    })
                    .collect(),
            })));
        }
        agrees(&read_set(packets), cohorts, &mut rng);
    }
}

// A few hundred bytes of packets describing a file of a billion blocks and
// checking none of them: what a refusal loses is counted from the range, and
// what is held for the set is the size of its packets.
#[test]
fn a_file_described_as_a_billion_blocks_costs_its_packets() {
    const SIZE: u64 = 40;
    const LENGTH: u64 = 42_949_672_960;
    let files = [file(
        "huge.bin",
        vec![ChunkDescription::Protected {
            length: LENGTH,
            first_block_index: Some(0),
            tail: ChunkTail::None,
        }],
    )];
    let mut volume = start(SIZE).to_bytes();
    volume.extend(files[0].to_bytes());
    volume.extend(root(LENGTH / SIZE, &files).to_bytes());
    let mut job = job(&[("huge.par3".to_owned(), volume)]);
    let member: MemberId = job.namespace.announce("huge.bin", Some(LENGTH));
    bind(&mut job);
    assert!(job.object.covers(member));

    let allocated = |object: &super::Par3| -> usize {
        object
            .refusing
            .blocks
            .iter()
            .flatten()
            .map(SetBlocks::allocated)
            .sum()
    };
    Recovery::refused(
        &mut job.object,
        member,
        ByteRange::new(1_000_010, 1_750_000),
    );
    assert_eq!(job.object.refusing.blocks.len(), 1);
    assert_eq!(
        job.object.refused_blocks,
        1_750_000u64.div_ceil(SIZE) - 1_000_010 / SIZE
    );
    assert!(allocated(&job.object) < 1024, "{}", allocated(&job.object));
    Recovery::refused(&mut job.object, member, ByteRange::new(0, LENGTH));
    assert_eq!(job.object.refused_blocks, LENGTH / SIZE);
    assert!(allocated(&job.object) < 1024, "{}", allocated(&job.object));
}
