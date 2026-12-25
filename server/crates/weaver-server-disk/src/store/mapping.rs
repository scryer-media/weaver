// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A file's bytes as memory. Only the platforms that lend scratch windows
// make one; elsewhere the type has no value.

#[cfg(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "ios"
))]
mod sys {
    use std::fs::File;
    use std::io;
    use std::os::fd::AsRawFd;
    use std::ptr::NonNull;

    // A shared writable mapping of a file's first bytes.
    pub(crate) struct Mapping {
        ptr: NonNull<u8>,
        len: usize,
    }

    // SAFETY: the mapping is plain memory owned by this value; moving the
    // owner to another thread moves nothing the mapping depends on, and
    // shared references expose only its address and length.
    unsafe impl Send for Mapping {}
    // SAFETY: as above; no `&self` method reads or writes the bytes.
    unsafe impl Sync for Mapping {}

    impl Mapping {
        // `file` must be open for reading and writing and `len` long.
        pub(crate) fn of(file: &File, len: usize) -> io::Result<Self> {
            // SAFETY: a valid descriptor open for reading and writing, of a
            // file `len` long; the kernel picks the address.
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED,
                    file.as_raw_fd(),
                    0,
                )
            };
            if ptr == libc::MAP_FAILED {
                return Err(io::Error::last_os_error());
            }
            Ok(Self {
                ptr: NonNull::new(ptr.cast())
                    .ok_or_else(|| io::Error::other("mmap returned null"))?,
                len,
            })
        }

        pub(crate) fn ptr(&self) -> *mut u8 {
            self.ptr.as_ptr()
        }

        pub(crate) fn len(&self) -> usize {
            self.len
        }

        // What was written to the memory is in the file once this returns.
        pub(crate) fn sync(&self) -> io::Result<()> {
            // SAFETY: the range is the whole mapping, page aligned at its
            // start as mmap returned it.
            if unsafe { libc::msync(self.ptr().cast(), self.len, libc::MS_SYNC) } != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
    }

    impl Drop for Mapping {
        fn drop(&mut self) {
            // SAFETY: `ptr` and `len` are exactly what mmap returned, and
            // the only references into the mapping were borrowed from its
            // owner, which is being dropped.
            unsafe {
                libc::munmap(self.ptr().cast(), self.len);
            }
        }
    }
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "ios"
)))]
mod sys {
    use std::fs::File;
    use std::io;

    pub(crate) enum Mapping {}

    impl Mapping {
        pub(crate) fn of(_file: &File, _len: usize) -> io::Result<Self> {
            Err(io::ErrorKind::Unsupported.into())
        }

        pub(crate) fn ptr(&self) -> *mut u8 {
            match *self {}
        }

        pub(crate) fn len(&self) -> usize {
            match *self {}
        }

        pub(crate) fn sync(&self) -> io::Result<()> {
            match *self {}
        }
    }
}

pub(crate) use sys::Mapping;
