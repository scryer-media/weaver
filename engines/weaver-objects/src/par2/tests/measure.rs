// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What verifying a clean PAR2 set of members on disk costs; see
// `crate::testing::measure`.
//
//   cargo nextest run --release -p weaver-objects --run-ignored only -E 'test(par2::tests::measure::prepare)'
//   cargo nextest run --release -p weaver-objects --run-ignored only -j 1 -E 'test(par2::tests::measure::) - test(prepare)' --no-capture

use weaver_graph::Storage;

use super::job;
use crate::testing::measure::{Switches, dir, measure, measure_benches, volumes, write_members};

#[test]
#[ignore = "bench: writes a 512 MiB PAR2 set for the measurements"]
fn prepare() {
    use par2_rs::create::{BlockSizing, Par2Creator, Par2CreatorOptions, RecoveryAmount};
    let dir = dir("par2");
    let inputs = write_members(&dir)
        .into_iter()
        .map(|input| dir.join(input))
        .collect();
    let mut options =
        Par2CreatorOptions::with_output(dir.join("set.par2"), Some(dir.clone()), inputs);
    options.block_sizing = BlockSizing::Bytes(716_800);
    options.recovery_amount = RecoveryAmount::Count(8);
    options.volume_count = Some(1);
    let creator = Par2Creator::new(options);
    let plan = creator.plan().unwrap();
    creator.create(&plan).unwrap();
}

fn run(label: &str, pool: Option<usize>, storage: Storage) {
    use crate::par2::repair::{COLUMNS, WHOLE};
    let dir = dir("par2");
    let switches = Switches {
        whole: |on| WHOLE.with(|whole| whole.set(on)),
        columns: || COLUMNS.with(std::cell::Cell::get).is_some(),
    };
    measure(
        label,
        &dir,
        job(&volumes(&dir, "par2")),
        pool,
        storage,
        switches,
    );
}

measure_benches!(run);
