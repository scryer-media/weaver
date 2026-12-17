// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use par3_rs::creation::{CreationOptions, CreationPlan, CreationSource, VolumeLayout};
use par3_rs::source::{MemorySourceAccess, SourceId};

use super::*;

const GIB: u64 = 1024 * 1024 * 1024;
const ARTICLE: u64 = 768_000;

// A 100 GiB input at a 768,000-byte article: the block is the article, the
// input blocks are the articles, and the recovery is 15% of them, completed
// to whole rows of the cohorts `par3-rs` needs past 65,535 blocks.
#[test]
fn a_100_gib_input_takes_article_sized_blocks() {
    let shape = par3_shape(&[100 * GIB], ARTICLE, 15).unwrap();
    assert_eq!(shape.block_bytes, ARTICLE);
    assert_eq!(shape.input_blocks, (100 * GIB).div_ceil(ARTICLE));
    assert_eq!(shape.input_blocks, 139_811);
    let wanted = par3_recovery_blocks(139_811, 15);
    assert_eq!(wanted, 20_972);
    assert!(shape.cohorts > 1);
    assert_eq!(
        shape.recovery_blocks,
        wanted.div_ceil(shape.cohorts) * shape.cohorts
    );
    assert_eq!(shape.volumes().iter().sum::<u64>(), shape.rows());
}

#[test]
fn recovery_is_the_percentage_of_the_par3_blocks() {
    assert_eq!(par3_recovery_blocks(100, 15), 15);
    assert_eq!(par3_recovery_blocks(101, 15), 16);
    assert_eq!(par3_recovery_blocks(3, 1), 1);
    assert_eq!(par3_recovery_blocks(7, 100), 7);
    // 400 one-tail files pack into 200 PAR3 blocks: 15% of those.
    let tails: Vec<u64> = (0..400)
        .map(|index| 262_144 + index * 7_919 % 50_000)
        .collect();
    assert_eq!(par3_input_blocks(&tails, ARTICLE), 200);
    assert_eq!(par3_shape(&tails, ARTICLE, 15).unwrap().recovery_blocks, 30);
}

// Completing the count to whole rows adds fewer blocks than there are
// cohorts, and a one-cohort set keeps the count exact.
#[test]
fn whole_rows_add_fewer_blocks_than_cohorts() {
    for percent in [1, 10, 15, 30] {
        for blocks in (1..2_000_000u64).step_by(997) {
            let wanted = par3_recovery_blocks(blocks, percent);
            let Ok(shape) = par3_shape_for(ARTICLE, blocks, wanted) else {
                continue;
            };
            assert!(shape.recovery_blocks >= wanted, "{shape:?}");
            assert!(shape.recovery_blocks - wanted < shape.cohorts, "{shape:?}");
            if shape.cohorts == 1 {
                assert_eq!(shape.recovery_blocks, wanted, "{shape:?}");
            }
        }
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
        par3_shape(&[0, 39, 12], ARTICLE, 15),
        Err(Par3SizingError::NoBlocks)
    );
    assert_eq!(
        par3_shape(&[GIB], 1000, 15),
        Err(Par3SizingError::ArticleBytes {
            article_bytes: 1000
        })
    );
    assert!(matches!(
        par3_shape_for(ARTICLE, 1, 40_000),
        Err(Par3SizingError::Geometry(_))
    ));
}
