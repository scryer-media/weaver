// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The process allocator on iOS: the system's own.
//
// The server is a library inside the app there, and the app's other code
// allocates through the system allocator already; jemalloc's build does not
// know the simulator target either. The system allocator answers memory
// pressure itself, so the two release points have nothing to do. The module
// presents the same items to the crate root as `allocator_jemalloc` and
// `allocator_mimalloc`.

pub(crate) type ProcessAllocator = std::alloc::System;

pub(crate) const PROCESS_ALLOCATOR: ProcessAllocator = std::alloc::System;

// A parked lane holds nothing of its own to give back.
pub(crate) fn collect_idle_thread() {}

// Nor does a finished job.
pub(crate) fn collect_after_job() {}

// No arena to bind a lane's thread to.
pub(crate) fn bind_lane_thread() {}
