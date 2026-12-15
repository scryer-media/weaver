// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The marker files Weaver writes into the folders it owns: a job's working
// folder and a job's output folder.

pub const WORKING_DIR_MARKER: &str = ".weaver-job-dir";
pub const OUTPUT_DIR_MARKER: &str = ".weaver-output-dir";

// The folders at the top of a job's working folder that hold its scratch
// and its run's caches. No output is written under them.
pub const SCRATCH_DIRS: [&str; 2] = [
    weaver_graph::names::INTERNAL_DIR,
    weaver_graph::names::CACHE_DIR,
];
