// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;

use super::*;
use crate::testing::payload;

const KEY: [u8; 32] = [7; 32];
const IV: [u8; 16] = [9; 16];

// A payload and its posted cipher stream, padded the way the stream's writer
// pads: with bytes no member holds.
fn posted(plain_len: usize) -> (Vec<u8>, Vec<u8>) {
    let plain = payload(3, plain_len);
    let cipher_len = block_ceil(plain_len as u64) as usize;
    let mut cipher = plain.clone();
    cipher.extend((0..cipher_len - plain_len).map(|index| 0xA0 + index as u8));
    MemberCipherKey::Aes256(KEY)
        .encrypt_range(&IV, &mut cipher)
        .unwrap();
    (plain, cipher)
}

fn cbc(plain: &[u8], cipher: &[u8]) -> Cbc {
    Cbc::new(&KEY, IV, cipher.len() as u64, plain.len() as u64).unwrap()
}

// The stream's owner: the plaintext as it placed it, with how it came out,
// and the padding it keeps. The cipher reads both and keeps neither.
#[derive(Default)]
struct Out {
    bytes: Vec<u8>,
    coverage: Coverage,
    padding: Padding,
}

impl Out {
    // Cipher bytes through the stream, and what came out placed.
    fn deliver(
        &mut self,
        stream: &mut Cbc,
        offset: u64,
        bytes: &[u8],
        provenance: Provenance,
    ) -> Vec<Plain> {
        let mut plains = Vec::new();
        stream.deliver(
            &self.coverage,
            &mut self.padding,
            (offset, bytes, provenance),
            &mut reader(&self.bytes),
            &mut plains,
        );
        let said = plains.clone();
        self.take(&mut plains);
        said
    }

    fn seal(&self, stream: &Cbc, range: ByteRange, plain: &[u8], into: &mut Vec<u8>) -> bool {
        stream.seal(
            &self.coverage,
            &self.padding,
            range,
            &mut reader(plain),
            into,
        )
    }

    fn take(&mut self, plains: &mut Vec<Plain>) {
        for plain in plains.drain(..) {
            let end = plain.offset as usize + plain.bytes.len();
            if self.bytes.len() < end {
                self.bytes.resize(end, 0);
            }
            self.bytes[plain.offset as usize..end].copy_from_slice(&plain.bytes);
            self.coverage.write(
                ByteRange::at(plain.offset, plain.bytes.len() as u64),
                plain.provenance,
            );
        }
    }
}

// Chunks of the stream in a fixed scrambled order.
fn scrambled(len: usize, chunk: usize) -> Vec<ByteRange> {
    let mut ranges: Vec<ByteRange> = (0..len)
        .step_by(chunk)
        .map(|start| ByteRange::new(start as u64, (start + chunk).min(len) as u64))
        .collect();
    let count = ranges.len();
    for index in 0..count {
        ranges.swap(index, (index * 7 + 3) % count);
    }
    ranges
}

fn reader(plain: &[u8]) -> impl FnMut(ByteRange, &mut Vec<u8>) -> bool + '_ {
    |range, into| {
        into.extend_from_slice(&plain[range.start as usize..range.end as usize]);
        true
    }
}

#[test]
fn bytes_in_any_order_decipher_once_their_seed_is_in() {
    let (plain, cipher) = posted(1000);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    let mut kept = BTreeSet::from([cipher.len() as u64]);
    for range in scrambled(cipher.len(), 37) {
        out.deliver(
            &mut stream,
            range.start,
            &cipher[range.start as usize..range.end as usize],
            Provenance::Fresh,
        );
        if !range.start.is_multiple_of(BLOCK) {
            kept.insert(block_ceil(range.start));
        }
    }
    assert_eq!(out.bytes, plain);
    assert!(out.coverage.verified(ByteRange::new(0, plain.len() as u64)));
    // What is left: the final block, which seals the padding, and each block
    // an arrival started inside.
    assert_eq!(stream.kept(), kept.len());
}

// Frames of a stream cut where article boundaries fall, off the block grid.
fn frames(len: usize, frame: usize) -> Vec<ByteRange> {
    (0..len)
        .step_by(frame)
        .map(|start| ByteRange::new(start as u64, (start + frame).min(len) as u64))
        .collect()
}

// Frames arriving last first: each frame's blocks decipher from its own
// first whole block in one call, and the block after it, which waited for
// it, in one more. What waits is a frame's edge, never its body.
#[test]
fn frames_arriving_backwards_decipher_in_two_calls_each_and_stage_only_edges() {
    let (plain, cipher) = posted(64 * 1024 + 5);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    for range in frames(cipher.len(), 4099).into_iter().rev() {
        let bytes = &cipher[range.start as usize..range.end as usize];
        let came = out.deliver(&mut stream, range.start, bytes, Provenance::Fresh);
        assert!(
            !came.is_empty() && came.len() <= 2,
            "{range}: {}",
            came.len()
        );
        assert!(stream.staged_runs() <= 1, "{range}");
    }
    assert_eq!(out.bytes, plain);
    assert_eq!(stream.staged_runs(), 0);
}

// Kept, the staged blocks are the map of each block by its offset, as they
// always were, whatever runs hold them, and they come back as they went.
#[test]
fn staged_blocks_are_kept_as_a_map_by_offset() {
    let (plain, cipher) = posted(200);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    out.deliver(&mut stream, 5, &cipher[5..100], Provenance::Fresh);
    out.deliver(&mut stream, 120, &cipher[120..], Provenance::Fresh);
    let staged = &stream.chain.staged;
    let map: BTreeMap<u64, Block> = staged.iter().map(|(at, block)| (at, *block)).collect();
    assert_eq!(
        map.keys().copied().collect::<Vec<_>>(),
        vec![0, 16, 96, 112, 128]
    );
    let kept = rmp_serde::to_vec(staged).unwrap();
    assert_eq!(kept, rmp_serde::to_vec(&map).unwrap());
    let back: Staged = rmp_serde::from_slice(&kept).unwrap();
    assert!(back.iter().eq(staged.iter()));
}

// In order, each arrival deciphers in one call, and what is kept is a seed
// per arrival and per stride, never one per block.
#[test]
fn arrivals_in_order_decipher_in_one_call_each_and_keep_only_seeds() {
    let (plain, cipher) = two_strides();
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    let strides = cipher.len() / STRIDE as usize;
    for (index, range) in frames(cipher.len(), 768_013).into_iter().enumerate() {
        let bytes = &cipher[range.start as usize..range.end as usize];
        let came = out.deliver(&mut stream, range.start, bytes, Provenance::Fresh);
        assert_eq!(came.len(), 1, "{range}");
        assert!(
            stream.kept() <= index + strides + 2,
            "{range}: {}",
            stream.kept()
        );
        assert!(stream.staged_runs() <= 1, "{range}");
    }
    assert_eq!(out.bytes, plain);
}

// The cipher blocks staged and the decipher calls made since the last look.
fn counted() -> (usize, usize) {
    COUNTED.with(|counted| counted.replace((0, 0)))
}

// An article in order, on the block grid or off it, stages at most its two
// edge blocks and deciphers in one call: its body goes to the cipher from
// the bytes it came in.
#[test]
fn an_article_in_order_stages_only_its_edges_and_deciphers_once() {
    let (plain, cipher) = two_strides();
    for frame in [768_000, 768_013] {
        let mut stream = cbc(&plain, &cipher);
        let mut out = Out::default();
        counted();
        for range in frames(cipher.len(), frame) {
            let bytes = &cipher[range.start as usize..range.end as usize];
            out.deliver(&mut stream, range.start, bytes, Provenance::Fresh);
            let (staged, deciphered) = counted();
            assert!(staged <= 2, "{frame} {range}: {staged} staged");
            assert_eq!(deciphered, 1, "{frame} {range}");
        }
        assert_eq!(out.bytes, plain);
    }
}

// A repair read back over what came out, a slice at a time, is written as
// it is given: each slice deciphers in one call and stages at most its edge
// blocks. A block an article was cut inside keeps its cut through it, so a
// span un-said from there still comes out again whole.
#[test]
fn a_repair_over_what_came_out_deciphers_once_and_keeps_its_cuts() {
    let (plain, cipher) = two_strides();
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    for range in frames(cipher.len(), 768_013) {
        let bytes = &cipher[range.start as usize..range.end as usize];
        out.deliver(&mut stream, range.start, bytes, Provenance::Fresh);
    }
    counted();
    for range in frames(cipher.len(), 1 << 20) {
        let bytes = &cipher[range.start as usize..range.end as usize];
        out.deliver(&mut stream, range.start, bytes, Provenance::Repaired);
        let (staged, deciphered) = counted();
        assert!(staged <= 2, "{range}: {staged} staged");
        assert_eq!(deciphered, 1, "{range}");
    }
    let (plain_len, cipher_len) = (plain.len() as u64, cipher.len() as u64);
    assert_eq!(out.bytes, plain);
    assert_eq!(
        out.coverage.placed(ByteRange::new(0, plain_len)),
        Some(Provenance::Repaired)
    );
    let seam = 768_013;
    let from = block_floor(seam);
    out.coverage.erase(ByteRange::new(from, plain_len));
    out.padding
        .forget(plain_len, ByteRange::new(from, cipher_len));
    let said = out.deliver(
        &mut stream,
        seam,
        &cipher[seam as usize..],
        Provenance::Repaired,
    );
    assert_eq!(said.first().map(|plain| plain.offset), Some(from));
    assert!(out.coverage.verified(ByteRange::new(0, plain_len)));
    assert_eq!(out.bytes, plain);
}

// A span un-said from inside a block, as its owner un-says it: from the
// start of that block. The bytes before the span do not come again, and the
// block comes out again whole from what the chain kept when the span's
// arrival first started inside it.
#[test]
fn a_span_unsaid_from_inside_a_block_comes_out_again_whole() {
    let (plain, cipher) = posted(100);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    let seam = 41;
    out.deliver(&mut stream, 0, &cipher[..seam], Provenance::Fresh);
    out.deliver(&mut stream, seam as u64, &cipher[seam..], Provenance::Fresh);
    assert_eq!(out.bytes, plain);
    let from = block_floor(seam as u64);
    let (plain_len, cipher_len) = (plain.len() as u64, cipher.len() as u64);
    out.coverage.erase(ByteRange::new(from, plain_len));
    out.padding
        .forget(plain_len, ByteRange::new(from, cipher_len));
    let said = out.deliver(&mut stream, seam as u64, &cipher[seam..], Provenance::Fresh);
    let said: Vec<ByteRange> = said
        .iter()
        .map(|plain| ByteRange::at(plain.offset, plain.bytes.len() as u64))
        .collect();
    assert_eq!(said, vec![ByteRange::new(from, plain_len)]);
    assert_eq!(out.bytes, plain);
    assert!(out.coverage.verified(ByteRange::new(0, plain_len)));
}

// The stream came whole, then the same bytes came again from inside a block
// that had come out, as a second copy whose seams differ does: that block is
// kept as one an arrival started inside, so an un-say from that seam brings it
// out again whole though the bytes before the seam do not come again.
#[test]
fn the_same_bytes_again_from_inside_a_block_keep_it_for_an_unsay_there() {
    let (plain, cipher) = posted(100);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    let seam = 41;
    out.deliver(&mut stream, 0, &cipher, Provenance::Fresh);
    let again = out.deliver(&mut stream, seam as u64, &cipher[seam..], Provenance::Fresh);
    assert!(again.is_empty(), "nothing new: {again:?}");
    let from = block_floor(seam as u64);
    let (plain_len, cipher_len) = (plain.len() as u64, cipher.len() as u64);
    out.coverage.erase(ByteRange::new(from, plain_len));
    out.padding
        .forget(plain_len, ByteRange::new(from, cipher_len));
    let said = out.deliver(&mut stream, seam as u64, &cipher[seam..], Provenance::Fresh);
    let said: Vec<ByteRange> = said
        .iter()
        .map(|plain| ByteRange::at(plain.offset, plain.bytes.len() as u64))
        .collect();
    assert_eq!(said, vec![ByteRange::new(from, plain_len)]);
    assert_eq!(out.bytes, plain);
    assert!(out.coverage.verified(ByteRange::new(0, plain_len)));
}

#[test]
fn a_block_waits_for_the_one_before_it() {
    let (plain, cipher) = posted(64);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    let plains = out.deliver(&mut stream, 32, &cipher[32..48], Provenance::Fresh);
    assert!(plains.is_empty());
    // Its seed is in: the block after it deciphers, it still waits.
    let plains = out.deliver(&mut stream, 16, &cipher[16..32], Provenance::Fresh);
    assert_eq!(plains.len(), 1);
    assert_eq!(plains[0].offset, 32);
    out.deliver(&mut stream, 0, &cipher[..16], Provenance::Fresh);
    assert_eq!(out.bytes, plain[..48]);
}

#[test]
fn partial_edge_blocks_are_kept_and_seal_back() {
    let (plain, cipher) = posted(64);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    let plains = out.deliver(&mut stream, 5, &cipher[5..27], Provenance::Fresh);
    assert!(plains.is_empty());
    let mut into = Vec::new();
    assert!(out.seal(&stream, ByteRange::new(5, 27), &plain, &mut into));
    assert_eq!(into, cipher[5..27]);
    assert!(!out.seal(&stream, ByteRange::new(4, 27), &plain, &mut Vec::new()));
    out.deliver(&mut stream, 0, &cipher[..5], Provenance::Fresh);
    assert_eq!(out.bytes, plain[..16]);
}

#[test]
fn the_padding_is_kept_and_the_final_block_seals_with_it() {
    let (plain, cipher) = posted(1000);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    out.deliver(&mut stream, 0, &cipher, Provenance::Fresh);
    assert_eq!(out.bytes.len(), plain.len());
    let mut into = Vec::new();
    let tail = ByteRange::new(960, cipher.len() as u64);
    assert!(out.seal(&stream, tail, &plain, &mut into));
    assert_eq!(into, cipher[960..]);
}

// Past two strides, so the seeds inside the run are what sealing uses.
fn two_strides() -> (Vec<u8>, Vec<u8>) {
    posted(2 * STRIDE as usize + 4096 + 3)
}

fn chunks(len: usize) -> impl Iterator<Item = ByteRange> {
    (0..len)
        .step_by(65_536)
        .map(move |start| ByteRange::new(start as u64, (start + 65_536).min(len) as u64))
}

#[test]
fn sealing_re_enciphers_from_any_kept_seed() {
    let (plain, cipher) = two_strides();
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    for range in chunks(cipher.len()) {
        out.deliver(
            &mut stream,
            range.start,
            &cipher[range.start as usize..range.end as usize],
            Provenance::Fresh,
        );
    }
    // Two stride seeds and the final block.
    assert_eq!(stream.kept(), 3);
    let cipher_len = cipher.len() as u64;
    for range in [
        ByteRange::new(0, 1),
        ByteRange::new(17, 4000),
        ByteRange::new(STRIDE - 20, STRIDE + 20),
        ByteRange::new(STRIDE + 1, STRIDE + 2),
        ByteRange::new(2 * STRIDE - 1, 2 * STRIDE + 100),
        ByteRange::new(cipher_len - 40, cipher_len),
        ByteRange::new(0, cipher_len),
    ] {
        let mut into = Vec::new();
        assert!(out.seal(&stream, range, &plain, &mut into), "{range}");
        assert_eq!(
            into,
            cipher[range.start as usize..range.end as usize],
            "{range}"
        );
    }
}

// A seal whose seed lies a stride behind its range, and a seal of the whole
// stream, read the plaintext no more than a piece at a time, and give back
// the posted cipher byte for byte.
#[test]
fn sealing_reads_a_bounded_piece_at_a_time_however_far_the_seed() {
    let (plain, cipher) = two_strides();
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    for range in chunks(cipher.len()) {
        out.deliver(
            &mut stream,
            range.start,
            &cipher[range.start as usize..range.end as usize],
            Provenance::Fresh,
        );
    }
    assert_eq!(stream.kept(), 3);
    let cipher_len = cipher.len() as u64;
    for range in [
        ByteRange::new(STRIDE - 40, STRIDE - 3),
        ByteRange::new(2 * STRIDE - 40, 2 * STRIDE - 3),
        ByteRange::new(0, cipher_len),
    ] {
        let (mut most, mut read) = (0, 0);
        let mut reader = |wanted: ByteRange, into: &mut Vec<u8>| {
            most = most.max(wanted.len());
            read += wanted.len();
            into.extend_from_slice(&plain[wanted.start as usize..wanted.end as usize]);
            true
        };
        let mut into = Vec::new();
        assert!(
            stream.seal(&out.coverage, &out.padding, range, &mut reader, &mut into),
            "{range}"
        );
        assert!(most <= SEAL_PIECE, "{range}: one read of {most}");
        assert!(read > SEAL_PIECE, "{range}: the seed lies past a piece");
        assert!(
            into == cipher[range.start as usize..range.end as usize],
            "{range}: byte-identical"
        );
    }
}

// Blocks staged behind a gap post as they came: no seed is needed for
// them, so the gap never comes into it. Across the gap nothing seals.
#[test]
fn staged_blocks_behind_a_gap_seal_without_it() {
    let (plain, cipher) = posted(300);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    for range in [
        ByteRange::new(0, 64),
        ByteRange::new(160, cipher.len() as u64),
    ] {
        let bytes = &cipher[range.start as usize..range.end as usize];
        out.deliver(&mut stream, range.start, bytes, Provenance::Fresh);
    }
    let cipher_len = cipher.len() as u64;
    for range in [
        ByteRange::new(0, 64),
        ByteRange::new(160, cipher_len),
        ByteRange::new(170, 200),
    ] {
        let mut into = Vec::new();
        assert!(out.seal(&stream, range, &plain, &mut into), "{range}");
        assert_eq!(
            into,
            cipher[range.start as usize..range.end as usize],
            "{range}"
        );
    }
    let mut into = Vec::new();
    assert!(!out.seal(&stream, ByteRange::new(48, 176), &plain, &mut into));
}

// A cipher opened again with nothing kept, over its owner's record of what
// it placed, seals each range before the replay delivers it, says nothing
// new, and keeps the seeds the first one kept.
#[test]
fn a_cipher_opened_again_over_its_owners_record_seals_through_a_replay() {
    let (plain, cipher) = two_strides();
    let mut out = Out::default();
    let mut first = cbc(&plain, &cipher);
    for range in chunks(cipher.len()) {
        let bytes = &cipher[range.start as usize..range.end as usize];
        out.deliver(&mut first, range.start, bytes, Provenance::Fresh);
    }
    let mut again = cbc(&plain, &cipher);
    for range in chunks(cipher.len()) {
        let bytes = &cipher[range.start as usize..range.end as usize];
        let mut into = Vec::new();
        assert!(out.seal(&again, range, &plain, &mut into), "{range}");
        assert!(into == bytes, "{range}");
        let said = out.deliver(&mut again, range.start, bytes, Provenance::Fresh);
        assert!(said.is_empty(), "{range}");
    }
    assert_eq!(again.kept(), first.kept());
}

#[test]
fn a_repaired_block_re_chains_the_one_after_it() {
    let (plain, cipher) = posted(80);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    let mut garbled = cipher.clone();
    garbled[20] ^= 0xFF;
    out.deliver(&mut stream, 0, &garbled[..16], Provenance::Fresh);
    out.deliver(&mut stream, 16, &garbled[16..32], Provenance::Damaged);
    out.deliver(&mut stream, 32, &garbled[32..], Provenance::Fresh);
    assert_eq!(
        out.coverage.damaged_ranges().collect::<Vec<_>>(),
        vec![ByteRange::new(16, 48)]
    );
    assert_ne!(out.bytes[16..48], plain[16..48]);
    // The damaged block and the one it seeds are what is kept, besides the
    // final block.
    assert!(stream.kept() >= 3);
    // A posted range rebuilt over damage gives back what was posted.
    let mut into = Vec::new();
    let placed = out.bytes.clone();
    assert!(out.seal(&stream, ByteRange::new(0, 80), &placed, &mut into));
    assert_eq!(into, garbled);

    let plains = out.deliver(&mut stream, 16, &cipher[16..32], Provenance::Repaired);
    let repaired: Vec<(u64, Provenance)> = plains
        .iter()
        .map(|plain| (plain.offset, plain.provenance))
        .collect();
    assert_eq!(repaired, vec![(16, Provenance::Repaired)]);
    assert_eq!(plains[0].bytes.len(), 32);
    assert_eq!(out.bytes, plain);
    assert!(out.coverage.verified(ByteRange::new(0, 80)));
    assert_eq!(stream.kept(), 1);
}

#[test]
fn a_replay_says_nothing_new() {
    let (plain, cipher) = posted(100);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    out.deliver(&mut stream, 0, &cipher, Provenance::Fresh);
    let plains = out.deliver(&mut stream, 0, &cipher, Provenance::Fresh);
    assert!(plains.is_empty());
}

#[test]
fn a_stream_of_partial_blocks_is_refused() {
    assert!(matches!(
        Cbc::new(&KEY, IV, 17, 10),
        Err(CryptError::Unaligned(17))
    ));
    assert!(matches!(
        Cbc::new(&KEY, IV, 16, 17),
        Err(CryptError::Overlong { .. })
    ));
}

// A member's record of thousands of runs with gaps between them: what the
// cipher asks of it, block by block, answers as a map of every byte does,
// for blocks before the first run, in a gap, in a run, across a boundary
// and past the last run.
#[test]
fn placed_agrees_with_a_byte_map_over_thousands_of_runs() {
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut next = |bound: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % bound
    };
    let kinds = [
        Provenance::Fresh,
        Provenance::Repaired,
        Provenance::Damaged,
        Provenance::Refuted,
        Provenance::Lost,
    ];
    let mut coverage = Coverage::new();
    let mut bytes: Vec<Option<Provenance>> = Vec::new();
    let mut at = 5;
    for _ in 0..4000 {
        at += next(4);
        let range = ByteRange::at(at, 1 + next(40));
        let provenance = kinds[next(kinds.len() as u64) as usize];
        bytes.resize(range.end as usize, None);
        bytes[range.start as usize..range.end as usize].fill(Some(provenance));
        coverage.write(range, provenance);
        at = range.end;
    }
    assert!(
        coverage.runs().count() > 2000,
        "{}",
        coverage.runs().count()
    );
    let byte = |offset: u64| bytes.get(offset as usize).copied().flatten();
    let mut starts: Vec<u64> = (0..at + 3 * BLOCK).step_by(BLOCK as usize).collect();
    starts.extend((0..at + 40).step_by(11));
    for run in coverage.runs() {
        for edge in [run.range.start, run.range.end] {
            starts.extend([edge.saturating_sub(1), edge, edge + 1]);
        }
    }
    for start in starts {
        for len in [1, 2, BLOCK, 3 * BLOCK, 50] {
            let range = ByteRange::at(start, len);
            let all: Vec<Option<Provenance>> = (range.start..range.end).map(byte).collect();
            let placed = all
                .iter()
                .copied()
                .collect::<Option<Vec<Provenance>>>()
                .map(|all| all.into_iter().fold(Provenance::Fresh, worse));
            let first = (range.start..range.end).find(|offset| byte(*offset).is_some());
            assert_eq!(coverage.placed(range), placed, "placed {range:?}");
            assert_eq!(
                coverage.first_placed(range),
                first,
                "first_placed {range:?}"
            );
        }
    }
}

// One seeded run of arrivals over a stream with padding: in order, out of
// order, repeated, damaged and then repaired, un-said from inside a block,
// with seals between them. Everything the chain hands out or keeps (the
// plaintext pieces, what each seal gives back, the owner's padding and the
// kept chain, both as their facts encode them) is folded into one CRC32,
// which is the value this run gave before the chain borrowed the padding
// and reused its scratch.
#[test]
fn a_seeded_run_hands_out_and_keeps_what_it_always_did() {
    const EXPECTED: (u32, u64) = (979_244_882, 59_573);
    let (plain, cipher) = posted(4999);
    let (plain_len, cipher_len) = (plain.len() as u64, cipher.len() as u64);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    let mut seed = 0x6a09_e667_f3bc_c908_u64;
    let mut next = move |bound: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % bound
    };
    let mut transcript = Vec::new();
    let kind = |provenance: Provenance| match provenance {
        Provenance::Fresh => 0u8,
        Provenance::Damaged => 1,
        Provenance::Repaired => 2,
        Provenance::Refuted => 3,
        Provenance::Lost => 4,
    };
    let mut arrivals: Vec<(ByteRange, Provenance, bool)> = Vec::new();
    arrivals.extend(
        frames(1200, 97)
            .into_iter()
            .map(|range| (range, Provenance::Fresh, false)),
    );
    for _ in 0..400 {
        let start = next(cipher_len);
        let range = ByteRange::new(start, (start + 1 + next(200)).min(cipher_len));
        let (provenance, corrupt) = match next(6) {
            0 => (Provenance::Damaged, true),
            1 => (Provenance::Damaged, false),
            2 => (Provenance::Repaired, false),
            _ => (Provenance::Fresh, false),
        };
        arrivals.push((range, provenance, corrupt));
    }
    arrivals.extend(
        scrambled(cipher.len(), 61)
            .into_iter()
            .map(|range| (range, Provenance::Repaired, false)),
    );
    for (step, (range, provenance, corrupt)) in arrivals.into_iter().enumerate() {
        let mut bytes = cipher[range.start as usize..range.end as usize].to_vec();
        if corrupt {
            bytes[0] ^= 0x41;
        }
        for piece in out.deliver(&mut stream, range.start, &bytes, provenance) {
            transcript.extend(piece.offset.to_le_bytes());
            transcript.extend(&piece.bytes);
            transcript.push(kind(piece.provenance));
        }
        if step.is_multiple_of(7) {
            let start = next(cipher_len);
            let range = ByteRange::new(start, (start + 1 + next(300)).min(cipher_len));
            let mut into = Vec::new();
            let bytes = out.bytes.clone();
            transcript.push(u8::from(out.seal(&stream, range, &bytes, &mut into)));
            transcript.extend(&into);
        }
        if step % 97 == 50 {
            let from = block_floor(range.start);
            out.coverage
                .erase(ByteRange::new(from.min(plain_len), plain_len));
            out.padding
                .forget(plain_len, ByteRange::new(from, cipher_len));
        }
    }
    transcript.extend(rmp_serde::to_vec(&out.padding).unwrap());
    transcript.extend(rmp_serde::to_vec(&stream.chain()).unwrap());
    transcript.extend((stream.kept() as u64).to_le_bytes());
    let got = (crate::grid::crc32(&transcript), transcript.len() as u64);
    assert_eq!(got, EXPECTED);
}

// A padding read back from facts fits its stream only when it holds no
// byte past the plaintext beyond the payload and marks none past what it
// holds. One hand-built too long, or marking bytes it does not hold, decodes
// without a panic and does not fit; one a stream kept does.
#[test]
fn a_restored_padding_fits_only_within_its_stream() {
    let decode = |tail: Vec<u8>, filled: u16| -> Padding {
        let bytes = rmp_serde::to_vec(&(tail, filled, None::<()>)).unwrap();
        rmp_serde::from_slice(&bytes).expect("decodes")
    };
    assert!(Padding::default().fits(0));
    assert!(Padding::default().fits(9));
    assert!(!decode(vec![0; 40], 0).fits(9));
    assert!(!decode(vec![0; 10], 0).fits(9));
    assert!(decode(vec![0; 9], 0x01ff).fits(9));
    assert!(!decode(vec![0; 9], 0x0200).fits(9));
    assert!(!decode(Vec::new(), 1).fits(9));
    assert!(!decode(vec![0; 16], 0xffff).fits(15));

    let (plain, cipher) = posted(4999);
    let mut stream = cbc(&plain, &cipher);
    let mut out = Out::default();
    out.deliver(&mut stream, 0, &cipher, Provenance::Fresh);
    let padding = cipher.len() as u64 - plain.len() as u64;
    assert!(out.padding.whole(padding));
    let kept: Padding = rmp_serde::from_slice(&rmp_serde::to_vec(&out.padding).unwrap()).unwrap();
    assert!(kept.fits(padding));
    assert!(!kept.fits(padding - 1));
}
