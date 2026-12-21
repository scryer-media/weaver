// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Post files to a news server on 127.0.0.1 and print one line of timings.

use std::process::ExitCode;

use weaver_posting::SystemClock;
use weaver_posting::bench::{BenchArgs, USAGE, bench_client, run_bench};

fn main() -> ExitCode {
    let args = match BenchArgs::parse(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("{error}\nusage: {USAGE}");
            return ExitCode::from(2);
        }
    };
    let client = match bench_client(&args) {
        Ok(client) => client,
        Err(error) => {
            eprintln!("post_bench failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    match run_bench(&args, &client, &SystemClock::new()) {
        Ok(report) => {
            println!("{report}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("post_bench failed: {error}");
            ExitCode::FAILURE
        }
    }
}
