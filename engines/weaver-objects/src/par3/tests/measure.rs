// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What verifying a clean PAR3 set of members on disk costs; see
// `crate::testing::measure`.
//
//   cargo nextest run --release -p weaver-objects --run-ignored only -E 'test(par3::tests::measure::prepare)'
//   cargo nextest run --release -p weaver-objects --run-ignored only -j 1 -E 'test(par3::tests::measure::) - test(prepare)' --no-capture

use weaver_graph::Storage;

use super::job;
use crate::testing::measure::{Switches, dir, measure, measure_benches, volumes, write_members};

#[test]
#[ignore = "bench: writes a 512 MiB PAR3 set for the measurements"]
fn prepare() {
    use par3_rs::create::{CreateOptions, InputSpec, RecoveryAmount, create};
    let dir = dir("par3");
    let inputs = write_members(&dir);
    create(
        &InputSpec::new(&dir, &inputs),
        &dir.join("set.par3"),
        &CreateOptions::default()
            .with_block_size(256 << 10)
            .with_recovery(RecoveryAmount::Blocks(8)),
    )
    .unwrap();
}

fn run(label: &str, pool: Option<usize>, storage: Storage) {
    use crate::par3::columns::{COLUMNS, WHOLE};
    let dir = dir("par3");
    let switches = Switches {
        whole: |on| {
            WHOLE.with(|whole| whole.set(on));
            COLUMNS.with(|done| done.set(None));
        },
        columns: || COLUMNS.with(std::cell::Cell::get).is_some(),
    };
    measure(
        label,
        &dir,
        job(&volumes(&dir, "par3")),
        pool,
        storage,
        switches,
    );
}

measure_benches!(run);
