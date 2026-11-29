// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

mod pipeline {
    mod tests {
        mod dispatch_order;
        mod next_up_ring;
        mod queue_scale;
    }
}
