// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

#[test]
fn parts_cover_the_file_in_order_with_a_short_tail() {
    let parts = FileParts::new(2 * DEFAULT_ARTICLE_BYTES + 5, DEFAULT_ARTICLE_BYTES).unwrap();
    assert_eq!(parts.count(), 3);
    assert_eq!(parts.range(0), 0..DEFAULT_ARTICLE_BYTES);
    assert_eq!(
        parts.range(1),
        DEFAULT_ARTICLE_BYTES..2 * DEFAULT_ARTICLE_BYTES
    );
    assert_eq!(
        parts.range(2),
        2 * DEFAULT_ARTICLE_BYTES..2 * DEFAULT_ARTICLE_BYTES + 5
    );
}

#[test]
fn an_exact_multiple_has_no_short_part() {
    let parts = FileParts::new(4 * MIN_ARTICLE_BYTES, MIN_ARTICLE_BYTES).unwrap();
    assert_eq!(parts.count(), 4);
    assert_eq!(parts.range(3), 3 * MIN_ARTICLE_BYTES..4 * MIN_ARTICLE_BYTES);
}

#[test]
fn a_one_byte_file_is_one_part() {
    let parts = FileParts::new(1, MAX_ARTICLE_BYTES).unwrap();
    assert_eq!(parts.count(), 1);
    assert_eq!(parts.range(0), 0..1);
}

#[test]
fn bad_geometry_is_refused() {
    assert_eq!(
        FileParts::new(0, DEFAULT_ARTICLE_BYTES),
        Err(GeometryError::EmptyFile)
    );
    for article_bytes in [0, MIN_ARTICLE_BYTES - 1, MAX_ARTICLE_BYTES + 1] {
        assert_eq!(
            FileParts::new(10, article_bytes),
            Err(GeometryError::ArticleBytes { article_bytes })
        );
    }
    let file_size = (u64::from(u32::MAX) + 1) * MIN_ARTICLE_BYTES;
    assert_eq!(
        FileParts::new(file_size, MIN_ARTICLE_BYTES),
        Err(GeometryError::TooManyParts {
            file_size,
            article_bytes: MIN_ARTICLE_BYTES,
            parts: u64::from(u32::MAX) + 1,
        })
    );
    let largest =
        FileParts::new(u64::from(u32::MAX) * MIN_ARTICLE_BYTES, MIN_ARTICLE_BYTES).unwrap();
    assert_eq!(largest.count(), u32::MAX);
}

#[test]
#[should_panic(expected = "part 3 of a 3-part file")]
fn a_part_past_the_end_has_no_range() {
    let parts = FileParts::new(3 * MIN_ARTICLE_BYTES, MIN_ARTICLE_BYTES).unwrap();
    let _ = parts.range(3);
}

// A recovery packet is this much longer than its slice.
const PACKET_EXTRA: u64 = 68;

// The size of a volume of `blocks` recovery packets of `articles_per_slice`
// articles each, every one followed by `small` bytes of other packets, and
// where its recovery packets start.
fn volume(article: u64, articles_per_slice: u64, blocks: u64, small: u64) -> (u64, Vec<u64>) {
    let span = articles_per_slice * article + PACKET_EXTRA + small;
    (blocks * span, (0..blocks).map(|at| at * span).collect())
}

// The parts are in order, meet each other and cover the file; each recovery
// packet starts one; none is past the largest a job counts on; and `part_at`
// answers as `range` does at both ends of each.
fn assert_aligned(parts: &FileParts, article: u64, starts: &[u64]) {
    let largest = CutStyle::Par2PacketAligned.largest_part(article);
    assert!(largest <= MAX_ARTICLE_BYTES);
    let mut at = 0;
    let mut begins = Vec::new();
    for part in 0..parts.count() {
        let range = parts.range(part);
        assert_eq!(range.start, at);
        assert!(range.start < range.end && range.end - range.start <= largest);
        assert_eq!(parts.part_at(range.start), Some(part));
        assert_eq!(parts.part_at(range.end - 1), Some(part));
        begins.push(range.start);
        at = range.end;
    }
    assert_eq!(at, parts.file_size());
    assert_eq!(parts.part_at(at), None);
    for start in starts {
        assert!(begins.contains(start), "{start} starts no part");
    }
}

#[test]
fn a_recovery_packet_takes_its_slices_articles_with_short_small_packets() {
    let article = DEFAULT_ARTICLE_BYTES;
    // The most that is merged: one byte under an eighth of an article.
    let most = article / 8 - 1 - PACKET_EXTRA;
    for per_slice in [1, 2, 16] {
        for blocks in [1, 2, 8] {
            for small in [0, 500, most] {
                let (size, starts) = volume(article, per_slice, blocks, small);
                let parts = FileParts::par2_aligned(size, article, &starts).unwrap();
                assert_eq!(u64::from(parts.count()), per_slice * blocks);
                assert_aligned(&parts, article, &starts);
            }
            for small in [most + 1, article - PACKET_EXTRA] {
                let (size, starts) = volume(article, per_slice, blocks, small);
                let parts = FileParts::par2_aligned(size, article, &starts).unwrap();
                assert_eq!(u64::from(parts.count()), (per_slice + 1) * blocks);
                assert_aligned(&parts, article, &starts);
            }
        }
    }
}

// At the largest article size nothing is merged: the packet's last bytes are
// a part of their own.
#[test]
fn no_part_passes_the_largest_article() {
    let article = MAX_ARTICLE_BYTES;
    for per_slice in [1, 2, 16] {
        let (size, starts) = volume(article, per_slice, 2, 500);
        let parts = FileParts::par2_aligned(size, article, &starts).unwrap();
        assert_eq!(u64::from(parts.count()), (per_slice + 1) * 2);
        assert_aligned(&parts, article, &starts);
    }
    // Just under it, a remainder is merged only up to it.
    let article = MAX_ARTICLE_BYTES - PACKET_EXTRA;
    for (small, count) in [(0, 1), (1, 2)] {
        let (size, starts) = volume(article, 1, 1, small);
        let parts = FileParts::par2_aligned(size, article, &starts).unwrap();
        assert_eq!(parts.count(), count);
        assert_aligned(&parts, article, &starts);
    }
}

#[test]
fn a_file_with_no_recovery_packet_is_one_span() {
    let article = MIN_ARTICLE_BYTES;
    for (size, count) in [
        (1, 1),
        (article, 1),
        (article + article / 8 - 1, 1),
        (article + article / 8, 2),
        (3 * article + 5, 3),
    ] {
        let parts = FileParts::par2_aligned(size, article, &[]).unwrap();
        assert_eq!(parts.count(), count, "{size}");
        assert_aligned(&parts, article, &[]);
    }
}

// Small packets before the first recovery packet are a span of their own.
#[test]
fn bytes_before_the_first_recovery_packet_are_cut_apart() {
    let article = MIN_ARTICLE_BYTES;
    let starts = [300, 300 + article + PACKET_EXTRA];
    let size = starts[1] + article + PACKET_EXTRA;
    let parts = FileParts::par2_aligned(size, article, &starts).unwrap();
    assert_eq!(parts.count(), 3);
    assert_eq!(parts.range(0), 0..300);
    assert_aligned(&parts, article, &starts);
}

#[test]
fn bad_aligned_geometry_is_refused() {
    let article = MIN_ARTICLE_BYTES;
    assert_eq!(
        FileParts::par2_aligned(0, article, &[]),
        Err(GeometryError::EmptyFile)
    );
    assert_eq!(
        FileParts::par2_aligned(10, article - 1, &[]),
        Err(GeometryError::ArticleBytes {
            article_bytes: article - 1
        })
    );
    for (starts, start) in [(&[200, 100][..], 200), (&[0, 1001][..], 1001)] {
        assert_eq!(
            FileParts::par2_aligned(1000, article, starts),
            Err(GeometryError::RecoveryStart { start })
        );
    }
    let file_size = (u64::from(u32::MAX) + 1) * article;
    assert!(matches!(
        FileParts::par2_aligned(file_size, article, &[]),
        Err(GeometryError::TooManyParts { .. })
    ));
}
