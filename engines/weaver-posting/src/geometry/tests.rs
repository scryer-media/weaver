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
