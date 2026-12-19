// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The `copy_file_range` the Android build links in place of bionic's. std
// copies a file through a weak reference to it, and where bionic has none
// (below API 34) it may make the raw system call instead, which the app
// sandbox's seccomp filter on those releases can answer by killing the
// process. This one is always there and says "not supported", so std takes
// its ordinary read and write copy on every release.

#[unsafe(no_mangle)]
unsafe extern "C" fn copy_file_range(
    _fd_in: libc::c_int,
    _off_in: *mut libc::off64_t,
    _fd_out: libc::c_int,
    _off_out: *mut libc::off64_t,
    _len: libc::size_t,
    _flags: libc::c_uint,
) -> libc::ssize_t {
    // SAFETY: bionic's errno location for this thread, always valid.
    unsafe { *libc::__errno() = libc::ENOSYS };
    -1
}
