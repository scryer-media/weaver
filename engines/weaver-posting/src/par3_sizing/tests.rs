// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use par3_rs::creation::{CreationOptions, CreationPlan, CreationSource, VolumeLayout};
use par3_rs::source::{MemorySourceAccess, SourceId};

use super::*;
use crate::par2_sizing::{Par2SizingError, par2_shape};

const GIB: u64 = 1024 * 1024 * 1024;
const ARTICLE: u64 = 768_000;

// A 100 GiB input at a 768,000-byte article: the block is the article, the
// input blocks are the articles, and the recovery is the PAR2 shape's
// recovery bytes in blocks (401 blocks of a 35-article slice), completed to
// whole rows of the three cohorts `par3-rs` needs past 65,535 blocks.
#[test]
fn a_100_gib_input_takes_article_sized_blocks() {
    let shape = par3_shape(&[100 * GIB], ARTICLE).unwrap();
    assert_eq!(shape.block_bytes, ARTICLE);
    assert_eq!(shape.input_blocks, (100 * GIB).div_ceil(ARTICLE));
    assert_eq!(shape.input_blocks, 139_811);

    let par2 = par2_shape(&[100 * GIB], ARTICLE).unwrap();
    assert_eq!(par2.slice_bytes, 35 * ARTICLE);
    assert_eq!(par2.recovery_blocks, 401);
    let wanted = par3_recovery_blocks(&[100 * GIB], ARTICLE, 139_811).unwrap();
    assert_eq!(wanted, 401 * 35);
    assert_eq!(wanted, 14_035);
    assert_eq!(shape.cohorts, 3);
    assert_eq!(shape.recovery_blocks, wanted.div_ceil(3) * 3);
    assert_eq!(shape.recovery_blocks, 14_037);
    assert_eq!(shape.rows(), 4_679);
    assert_eq!(shape.volumes().iter().sum::<u64>(), shape.rows());
}

// Recovery bytes of a 50 GiB input at 10%: the PAR2 shape's slice and
// count, the PAR3 set's article-sized blocks holding those same bytes, and a
// flat 10% of the PAR3 blocks for comparison.
#[test]
fn the_50_gib_recovery_of_par2_and_par3() {
    let input = 50 * GIB;
    let par2 = par2_shape(&[input], ARTICLE).unwrap();
    assert_eq!(
        (par2.slice_bytes, par2.input_blocks, par2.recovery_blocks),
        (18 * ARTICLE, 3_884, 391)
    );
    let par2_bytes = u64::from(par2.recovery_blocks) * par2.slice_bytes;
    assert_eq!(par2_bytes, 5_405_184_000);

    let par3 = par3_shape(&[input], ARTICLE).unwrap();
    assert_eq!(
        (par3.input_blocks, par3.recovery_blocks, par3.cohorts),
        (69_906, 7_038, 2)
    );
    assert_eq!(par3.recovery_blocks * ARTICLE, par2_bytes);

    let flat = par3_shape_for(ARTICLE, 69_906, 69_906u64.div_ceil(10)).unwrap();
    assert_eq!((flat.recovery_blocks, flat.cohorts), (6_992, 2));
    assert_eq!(flat.recovery_blocks * ARTICLE, 5_369_856_000);
}

// Under the curve the set stays one cohort, with the count exact, up to
// 57,344 blocks, where the blocks and the 8,192 recovery capacity fill the
// 65,536 the field holds; past it `par3-rs` interleaves the set, and the
// count is first completed to a whole row (one block more) at 57,356.
#[test]
fn the_set_interleaves_past_the_fft_field() {
    let shape = |blocks: u64| {
        par3_shape_for(ARTICLE, blocks, u64::from(recovery_blocks(blocks as u32))).unwrap()
    };
    let first = (1..200_000u64)
        .find(|&blocks| shape(blocks).cohorts > 1)
        .unwrap();
    assert_eq!(first, 57_345);
    assert_eq!(shape(first - 1).cohorts, 1);
    assert_eq!(
        shape(first - 1).recovery_blocks,
        u64::from(recovery_blocks(57_344))
    );
    let curve = |blocks: u64| u64::from(recovery_blocks(blocks as u32));
    let inexact = (1..200_000u64)
        .find(|&blocks| shape(blocks).recovery_blocks != curve(blocks))
        .unwrap();
    assert_eq!(inexact, 57_356);
    assert_eq!(shape(inexact).recovery_blocks, curve(inexact) + 1);
    // Rounding to whole rows adds fewer blocks than there are cohorts.
    for blocks in (1..2_000_000u64).step_by(997) {
        let shape = shape(blocks);
        assert!(
            shape.recovery_blocks - curve(blocks) < shape.cohorts,
            "{shape:?}"
        );
    }
}

// The input blocks are counted as `par3-rs` lays the files out: whole
// blocks, tails packed behind earlier tails, tails under 40 bytes in no
// block.
#[test]
fn input_blocks_are_the_creation_plans() {
    let cases: [(&str, Vec<u64>, u64); 5] = [
        ("one", vec![1000], 100),
        ("many", (0..200).map(|index| 37 * index + 5).collect(), 64),
        (
            "tails",
            (0..300).map(|index| 1000 + 97 * index).collect(),
            4096,
        ),
        ("inline", vec![39, 39, 40, 41, 300], 128),
        (
            "mixed",
            (0..500).map(|index| (index * 7919) % 5000).collect(),
            512,
        ),
    ];
    for (case, sizes, block) in cases {
        let mut access = MemorySourceAccess::default();
        let mut sources = Vec::new();
        for (index, &len) in sizes.iter().enumerate() {
            let source = SourceId(index as u64);
            let bytes: Vec<u8> = (0..len)
                .map(|at| (at as u8) ^ (index as u8).wrapping_mul(31))
                .collect();
            access.insert(source, 1, bytes.into());
            sources.push(CreationSource {
                name: format!("file {index:03}.bin"),
                source,
            });
        }
        let options = CreationOptions {
            block_size: block,
            recovery_count: 1,
            volumes: VolumeLayout::Variable,
            ..CreationOptions::default()
        };
        let plan = CreationPlan::build(Arc::new(access), &sources, options).unwrap();
        assert_eq!(
            par3_input_blocks(&sizes, block),
            plan.requirements().blocks,
            "{case}"
        );
    }
}

#[test]
fn a_set_of_no_block_or_a_bad_article_is_refused() {
    assert_eq!(
        par3_shape(&[0, 39, 12], ARTICLE),
        Err(Par3SizingError::NoBlocks)
    );
    assert_eq!(
        par3_shape(&[GIB], 1000),
        Err(Par3SizingError::ArticleBytes {
            article_bytes: 1000
        })
    );
    assert!(matches!(
        par3_shape_for(ARTICLE, 1, 40_000),
        Err(Par3SizingError::Geometry(_))
    ));
}

const MIB: u64 = 1024 * 1024;

// One file and 37 files of a post: the recovery PAR3 asks for is the PAR2
// shape's recovery bytes for the same post in article-sized blocks, at least
// those bytes and under one block more. Completing the count to whole rows
// adds fewer blocks than there are cohorts.
#[test]
fn par3_recovery_is_the_par2_recovery_bytes() {
    for total in [100 * MIB, 700 * MIB, 9 * GIB, 50 * GIB, 100 * GIB] {
        let many: Vec<u64> = (0..37).map(|index| total / 37 + index * 7_919).collect();
        for sizes in [vec![total], many] {
            let par2 = par2_shape(&sizes, ARTICLE).unwrap();
            let par2_bytes = u64::from(par2.recovery_blocks) * par2.slice_bytes;
            let input = par3_input_blocks(&sizes, ARTICLE);
            let wanted = par3_recovery_blocks(&sizes, ARTICLE, input).unwrap();
            let case = format!("{total} bytes in {} files", sizes.len());
            assert!(wanted * ARTICLE >= par2_bytes, "{case}");
            assert!(wanted * ARTICLE < par2_bytes + ARTICLE, "{case}");
            let shape = par3_shape(&sizes, ARTICLE).unwrap();
            assert_eq!(
                shape.recovery_blocks,
                wanted.div_ceil(shape.cohorts) * shape.cohorts,
                "{case}"
            );
            assert!(
                shape.recovery_blocks * ARTICLE < par2_bytes + shape.cohorts * ARTICLE,
                "{case}"
            );
        }
    }
}

// One file at a 768,000-byte article: the PAR2 slice (in articles) and
// recovery blocks, and the PAR3 recovery blocks and cohorts. About 10% at
// every size from 9 GiB, as PAR2 gives; the curve over PAR3's own blocks
// gave 5,214 (7.5%) at 50 GiB and 9,816 (7.0%) at 100 GiB.
#[test]
fn par3_recovery_by_post_size() {
    let table = [
        (100 * MIB, (1, 24), (24, 1)),
        (700 * MIB, (1, 116), (116, 1)),
        (9 * GIB, (4, 325), (1_300, 1)),
        (50 * GIB, (18, 391), (7_038, 2)),
        (100 * GIB, (35, 401), (14_037, 3)),
    ];
    for (total, par2_expected, par3_expected) in table {
        let par2 = par2_shape(&[total], ARTICLE).unwrap();
        assert_eq!(
            (par2.slice_bytes / ARTICLE, par2.recovery_blocks),
            par2_expected,
            "{total}"
        );
        let par3 = par3_shape(&[total], ARTICLE).unwrap();
        assert_eq!(
            (par3.recovery_blocks, par3.cohorts),
            par3_expected,
            "{total}"
        );
    }
}

// Where the PAR2 slice is the article, the count is the curve over the PAR2
// set's input blocks. For one file those are the PAR3 set's blocks too, so
// the count is the curve over PAR3's own blocks. Files whose tails PAR3
// packs into shared blocks have fewer PAR3 blocks than PAR2 blocks, and
// keep PAR2's bytes: 400 one-tail files are 400 PAR2 blocks and 200 PAR3
// blocks, and ask for the curve over 400.
#[test]
fn a_small_post_asks_for_the_curve_over_its_par2_blocks() {
    for total in [100 * MIB, 700 * MIB, GIB] {
        let par2 = par2_shape(&[total], ARTICLE).unwrap();
        assert_eq!(par2.slice_bytes, ARTICLE);
        let input = par3_input_blocks(&[total], ARTICLE);
        assert_eq!(input, u64::from(par2.input_blocks));
        let wanted = par3_recovery_blocks(&[total], ARTICLE, input).unwrap();
        assert_eq!(wanted, u64::from(recovery_blocks(input as u32)));
        assert_eq!(
            par3_shape(&[total], ARTICLE).unwrap().recovery_blocks,
            wanted
        );
    }

    let tails: Vec<u64> = (0..400)
        .map(|index| 262_144 + index * 7_919 % 50_000)
        .collect();
    let par2 = par2_shape(&tails, ARTICLE).unwrap();
    assert_eq!((par2.slice_bytes, par2.input_blocks), (ARTICLE, 400));
    let input = par3_input_blocks(&tails, ARTICLE);
    assert_eq!(input, 200);
    assert_eq!((recovery_blocks(400), recovery_blocks(200)), (56, 32));
    assert_eq!(par3_recovery_blocks(&tails, ARTICLE, input), Ok(56));
    assert_eq!(par3_shape(&tails, ARTICLE).unwrap().recovery_blocks, 56);
}

// Where the PAR2 shape is refused, there are no PAR2 bytes to match, and the
// count is the curve over the PAR3 set's own blocks: past the input blocks
// a PAR2 set may have, and at an article that is not a multiple of 4.
#[test]
fn without_a_par2_shape_the_curve_counts_the_par3_blocks() {
    let small = vec![1_000u64; 40_000];
    assert!(matches!(
        par2_shape(&small, ARTICLE),
        Err(Par2SizingError::TooManyInputBlocks { .. })
    ));
    let odd = ARTICLE + 2;
    assert!(matches!(
        par2_shape(&[9 * GIB], odd),
        Err(Par2SizingError::SliceNotMultipleOfFour { .. })
    ));
    for (sizes, article) in [(small, ARTICLE), (vec![9 * GIB], odd)] {
        let input = par3_input_blocks(&sizes, article);
        let curve = u64::from(recovery_blocks(input as u32));
        assert_eq!(par3_recovery_blocks(&sizes, article, input), Ok(curve));
        assert_eq!(
            par3_shape(&sizes, article),
            par3_shape_for(article, input, curve)
        );
    }
}
