// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Post files to a news server on 127.0.0.1 and print one line of timings.

use std::process::ExitCode;

use weaver_posting::SystemClock;
use weaver_posting::bench::{BenchArgs, USAGE, bench_client, run_bench};
use weaver_posting::files::local_files::LocalFiles;

fn main() -> ExitCode {
    let args = match BenchArgs::parse(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("{error}\nusage: {USAGE}");
            return ExitCode::from(2);
        }
    };
    // Each path is opened as given.
    let files = LocalFiles::new("");
    let client = match bench_client(&args, &files) {
        Ok(client) => client,
        Err(error) => {
            eprintln!("post_bench failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    match run_bench(&args, &files, &client, &SystemClock::new()) {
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
