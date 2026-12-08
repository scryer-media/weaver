// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_yenc::crc::Crc32;

use super::*;
use crate::geometry::{DEFAULT_ARTICLE_BYTES, MIN_ARTICLE_BYTES};

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = Crc32::new();
    crc.update(bytes);
    crc.finalize()
}

fn data(len: u64) -> Vec<u8> {
    (0..len)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
        .collect()
}

// Feed every part of `bytes`, CRCs and pieces each in `order`, and return
// what the collector folded.
fn collect(bytes: &[u8], article_bytes: u64, order: &[u32]) -> FileHashes {
    let parts = FileParts::new(bytes.len() as u64, article_bytes).unwrap();
    let mut collector = FileHashCollector::new(parts);
    for (seen, &part_index) in order.iter().enumerate() {
        let range = parts.range(part_index);
        let raw = &bytes[range.start as usize..range.end as usize];
        collector.record_crc(part_index, crc32(raw)).unwrap();
        if seen + 1 < order.len() {
            assert_eq!(collector.file_crc32(), None, "before the last CRC");
        }
        collector
            .record_piece(hash_part(&parts, part_index, raw))
            .unwrap();
    }
    let file_crc = collector.file_crc32();
    let hashes = collector.finish().unwrap();
    assert_eq!(file_crc, Some(hashes.crc32));
    hashes
}

// Forward, reverse and a fixed shuffle of `count` parts.
fn orders(count: u32) -> Vec<Vec<u32>> {
    let forward: Vec<u32> = (0..count).collect();
    let reverse: Vec<u32> = (0..count).rev().collect();
    // A stride coprime with the count visits every part once.
    let stride = (1..)
        .map(|k| 7 + 2 * k)
        .find(|&s: &u64| gcd(s, u64::from(count)) == 1)
        .unwrap();
    let shuffled: Vec<u32> = (0..u64::from(count))
        .map(|i| ((i * stride + 3) % u64::from(count)) as u32)
        .collect();
    vec![forward, reverse, shuffled]
}

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 { a } else { gcd(b, a % b) }
}

#[test]
fn hashes_match_the_whole_file_in_any_order() {
    let odd_article = MIN_ARTICLE_BYTES + 4 * 333;
    let cases = [
        (1, DEFAULT_ARTICLE_BYTES),
        (DEFAULT_ARTICLE_BYTES, DEFAULT_ARTICLE_BYTES),
        (DEFAULT_ARTICLE_BYTES + 1, DEFAULT_ARTICLE_BYTES),
        (36 * MIN_ARTICLE_BYTES + 1_234, MIN_ARTICLE_BYTES),
        (11 * odd_article + 517, odd_article),
    ];
    for (len, article_bytes) in cases {
        let bytes = data(len);
        let expected = FileHashes {
            crc32: crc32(&bytes),
            blake3: *blake3::hash(&bytes).as_bytes(),
        };
        let count = FileParts::new(len, article_bytes).unwrap().count();
        for order in orders(count) {
            assert_eq!(
                collect(&bytes, article_bytes, &order),
                expected,
                "{len} bytes in {article_bytes}-byte parts, order {order:?}"
            );
        }
    }
}

#[test]
fn thirty_seven_parts_with_a_short_tail() {
    let len = 36 * MIN_ARTICLE_BYTES + 1_234;
    assert_eq!(FileParts::new(len, MIN_ARTICLE_BYTES).unwrap().count(), 37);
}

#[test]
fn bad_records_are_refused() {
    let len = 3 * MIN_ARTICLE_BYTES + 10;
    let bytes = data(len);
    let parts = FileParts::new(len, MIN_ARTICLE_BYTES).unwrap();
    let mut collector = FileHashCollector::new(parts);
    let part = |i: u32| {
        let range = parts.range(i);
        &bytes[range.start as usize..range.end as usize]
    };

    collector.record_crc(1, crc32(part(1))).unwrap();
    assert_eq!(
        collector.record_crc(1, 0),
        Err(CollectorError::DuplicateCrc { part_index: 1 })
    );
    collector.record_crc(0, crc32(part(0))).unwrap();
    assert_eq!(
        collector.record_crc(0, 0),
        Err(CollectorError::DuplicateCrc { part_index: 0 })
    );
    assert_eq!(
        collector.record_crc(4, 0),
        Err(CollectorError::PartOutOfRange {
            part_index: 4,
            count: 4
        })
    );

    collector
        .record_piece(hash_part(&parts, 2, part(2)))
        .unwrap();
    assert_eq!(
        collector.record_piece(hash_part(&parts, 2, part(2))),
        Err(CollectorError::DuplicatePiece { part_index: 2 })
    );
    collector
        .record_piece(hash_part(&parts, 0, part(0)))
        .unwrap();
    assert_eq!(
        collector.record_piece(hash_part(&parts, 0, part(0))),
        Err(CollectorError::DuplicatePiece { part_index: 0 })
    );
    assert_eq!(
        collector.record_piece(Piece::new(5, &bytes[5..100], false)),
        Err(CollectorError::PieceNotOnBoundary { start: 5 })
    );
    assert_eq!(
        collector.record_piece(Piece::new(MIN_ARTICLE_BYTES, &bytes[..100], false)),
        Err(CollectorError::PieceLength {
            part_index: 1,
            end: MIN_ARTICLE_BYTES + 100,
            expected: 2 * MIN_ARTICLE_BYTES,
        })
    );
    assert_eq!(
        collector.record_piece(Piece::new(4 * MIN_ARTICLE_BYTES, &bytes[..1], true)),
        Err(CollectorError::PartOutOfRange {
            part_index: 4,
            count: 4
        })
    );

    assert_eq!(collector.file_crc32(), None);
    assert_eq!(
        collector.finish(),
        Err(CollectorError::Incomplete {
            crcs_missing: 2,
            pieces_missing: 2,
        })
    );
}

#[test]
#[should_panic(expected = "part 1 is 65536 bytes")]
fn a_part_of_the_wrong_length_has_no_piece() {
    let parts = FileParts::new(3 * MIN_ARTICLE_BYTES, MIN_ARTICLE_BYTES).unwrap();
    let _ = hash_part(&parts, 1, &[0; 10]);
}

// A part's pieces made chunk by chunk, parts in any order, give the hash of
// the file, as one piece per part does.
#[test]
fn pieces_made_chunk_by_chunk_give_the_whole_file_hash() {
    const CHUNK: usize = 64 * 1024;
    let bytes = data(3 * 100_000 + 4_321);
    let parts = FileParts::new(bytes.len() as u64, 100_000).unwrap();
    let mut pieces = Vec::new();
    for order in orders(parts.count()) {
        let mut collector = FileHashCollector::new(parts);
        for &part_index in &order {
            let range = parts.range(part_index);
            let mut at = range.start;
            while at < range.end {
                let end = (at + CHUNK as u64).min(range.end);
                let chunk = &bytes[at as usize..end as usize];
                pieces.push(Piece::new(at, chunk, end == parts.file_size()));
                at = end;
            }
            collector
                .record_part_pieces(part_index, &mut pieces)
                .unwrap();
            assert!(pieces.is_empty(), "the pieces are drained");
            let raw = &bytes[range.start as usize..range.end as usize];
            collector.record_crc(part_index, crc32(raw)).unwrap();
        }
        let hashes = collector.finish().unwrap();
        assert_eq!(hashes.blake3, *blake3::hash(&bytes).as_bytes(), "{order:?}");
        assert_eq!(hashes.crc32, crc32(&bytes));
    }
}

#[test]
fn part_pieces_must_cover_the_part_in_order() {
    let bytes = data(250_000);
    let parts = FileParts::new(bytes.len() as u64, 100_000).unwrap();
    let mut collector = FileHashCollector::new(parts);
    let piece = |from: usize, to: usize| Piece::new(from as u64, &bytes[from..to], false);
    assert_eq!(
        collector.record_part_pieces(
            1,
            &mut vec![piece(100_000, 150_000), piece(160_000, 200_000)]
        ),
        Err(CollectorError::PiecesNotContiguous { part_index: 1 })
    );
    assert_eq!(
        collector.record_part_pieces(1, &mut vec![piece(100_000, 150_000)]),
        Err(CollectorError::PieceLength {
            part_index: 1,
            end: 150_000,
            expected: 200_000
        })
    );
    collector
        .record_part_pieces(
            1,
            &mut vec![piece(100_000, 150_000), piece(150_000, 200_000)],
        )
        .unwrap();
    assert_eq!(
        collector.record_part_pieces(1, &mut vec![piece(100_000, 200_000)]),
        Err(CollectorError::DuplicatePiece { part_index: 1 })
    );
}

// The parts before the last fold into the CRC the last part's own folds
// onto, to the whole file's CRC32.
#[test]
fn the_folded_crc_of_the_parts_before_the_last_ends_with_the_last() {
    let bytes = data(250_000);
    let parts = FileParts::new(bytes.len() as u64, 100_000).unwrap();
    let mut collector = FileHashCollector::new(parts);
    assert_eq!(collector.folded_crc32(), (0, 0));
    collector
        .record_crc(1, crc32(&bytes[100_000..200_000]))
        .unwrap();
    assert_eq!(collector.folded_crc32().0, 0);
    collector.record_crc(0, crc32(&bytes[..100_000])).unwrap();
    let (folded, crc) = collector.folded_crc32();
    assert_eq!(folded, 2);
    assert_eq!(crc, crc32(&bytes[..200_000]));
    let last = crc32(&bytes[200_000..]);
    assert_eq!(weaver_yenc::crc32_combine(crc, last, 50_000), crc32(&bytes));
}
