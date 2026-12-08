// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use par3_rs::creation::{CreationOptions, CreationPlan, CreationSource, VolumeLayout};
use par3_rs::source::{MemorySourceAccess, SourceId};

use super::*;
use crate::par2_sizing::par2_shape;

const GIB: u64 = 1024 * 1024 * 1024;
const ARTICLE: u64 = 768_000;

// A 100 GiB input at a 768,000-byte article: the block is the article, the
// input blocks are the articles, and the recovery is the curve's count over
// them, completed to whole rows of the three cohorts `par3-rs` needs past
// 65,535 blocks. The PAR2 shape of the same input takes a slice of 35
// articles.
#[test]
fn a_100_gib_input_takes_article_sized_blocks() {
    let shape = par3_shape(&[100 * GIB], ARTICLE).unwrap();
    assert_eq!(shape.block_bytes, ARTICLE);
    assert_eq!(shape.input_blocks, (100 * GIB).div_ceil(ARTICLE));
    assert_eq!(shape.input_blocks, 139_811);
    let wanted = u64::from(recovery_blocks(139_811));
    assert_eq!(wanted, 9_816);
    assert_eq!(shape.cohorts, 3);
    assert_eq!(shape.recovery_blocks, wanted.div_ceil(3) * 3);
    assert_eq!(shape.recovery_blocks, 9_816);
    assert_eq!(shape.rows(), 3_272);
    assert_eq!(shape.volumes().iter().sum::<u64>(), shape.rows());

    let par2 = par2_shape(&[100 * GIB], ARTICLE).unwrap();
    assert_eq!(par2.slice_bytes, 35 * ARTICLE);
}

// Recovery bytes of a 50 GiB input at 10%, before (the PAR2 shape's slice
// and count) and after (an article-sized block, the curve and a flat 10%).
#[test]
fn the_50_gib_recovery_before_and_after() {
    let input = 50 * GIB;
    let par2 = par2_shape(&[input], ARTICLE).unwrap();
    assert_eq!(
        (par2.slice_bytes, par2.input_blocks, par2.recovery_blocks),
        (18 * ARTICLE, 3_884, 391)
    );
    let before = u64::from(par2.recovery_blocks) * par2.slice_bytes;
    assert_eq!(before, 5_405_184_000);

    let curve = par3_shape(&[input], ARTICLE).unwrap();
    assert_eq!(
        (curve.input_blocks, curve.recovery_blocks, curve.cohorts),
        (69_906, 5_214, 2)
    );
    assert_eq!(curve.recovery_blocks * ARTICLE, 4_004_352_000);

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
