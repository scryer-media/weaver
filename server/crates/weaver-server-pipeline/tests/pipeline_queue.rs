// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

mod pipeline {
    mod tests {
        mod cancel_batch;
        mod control_lifecycle;
        mod disk_start;
        mod nzb_admission;
        mod queue;
        mod queue_window;
    }
}
