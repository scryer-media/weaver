// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An open file read or written front to back, for code that takes a stream.

use std::io::{self, IoSlice, IoSliceMut};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, ReadBuf};
use tokio::task::JoinHandle;

use super::DiskFile;
use super::error::{Cause, Result};

// A file and the place in it the next read or write is at.
#[derive(Debug)]
pub struct DiskCursor {
    file: DiskFile,
    at: u64,
}

impl DiskFile {
    // Read or written from `at` on.
    pub fn cursor(self, at: u64) -> DiskCursor {
        DiskCursor { file: self, at }
    }

    // Read from its start on the async runtime.
    pub fn stream(self) -> DiskStream {
        DiskStream {
            file: Arc::new(self),
            at: 0,
            part: Vec::new(),
            taken: 0,
            reading: None,
        }
    }
}

impl DiskCursor {
    pub fn file(&self) -> &DiskFile {
        &self.file
    }
}

impl io::Read for DiskCursor {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let read = self.file.read_at(self.at, out)?;
        self.at += read as u64;
        Ok(read)
    }

    fn read_vectored(&mut self, bufs: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        let read = self.file.0.read_vectored_at(self.at, bufs)?;
        self.at += read as u64;
        Ok(read)
    }

    // The bytes left are asked for in one read, and the end by one more.
    fn read_to_end(&mut self, out: &mut Vec<u8>) -> io::Result<usize> {
        let before = out.len();
        // What makes its bytes up as they are read says no length.
        let left = self.file.len().map_or(0, |len| len.saturating_sub(self.at));
        let left = usize::try_from(left).unwrap_or(0);
        out.try_reserve_exact(left)?;
        out.resize(before + left, 0);
        let mut filled = before;
        let mut more = [0; 8192];
        loop {
            let past = filled == out.len();
            let into = match past {
                true => &mut more[..],
                false => &mut out[filled..],
            };
            match self.read(into) {
                Ok(0) => {
                    out.truncate(filled);
                    return Ok(filled - before);
                }
                Ok(count) => {
                    if past {
                        out.extend_from_slice(&more[..count]);
                    }
                    filled += count;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => {
                    out.truncate(filled);
                    return Err(error);
                }
            }
        }
    }
}

impl io::Write for DiskCursor {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.file.write_all_at(self.at, bytes)?;
        self.at += bytes.len() as u64;
        Ok(bytes.len())
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let written = self.file.write_vectored_at(self.at, bufs)?;
        self.at += written as u64;
        Ok(written)
    }

    // Nothing is held back here; `DiskFile::sync` puts it on the disk.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// A file read in order on the async runtime, each read on a blocking thread.
pub struct DiskStream {
    file: Arc<DiskFile>,
    // Where the next read of the file is.
    at: u64,
    // What was read, and how much of it was handed on.
    part: Vec<u8>,
    taken: usize,
    reading: Option<JoinHandle<Result<Vec<u8>>>>,
}

impl DiskStream {
    // How much one trip to a blocking thread reads.
    const PART: usize = 64 * 1024;
}

impl AsyncRead for DiskStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if this.taken == this.part.len() {
            let reading = this.reading.get_or_insert_with(|| {
                let (file, at) = (Arc::clone(&this.file), this.at);
                let spent = std::mem::take(&mut this.part);
                this.taken = 0;
                weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
                    read(&file, at, spent)
                })
            });
            let done = ready!(Pin::new(reading).poll(cx));
            this.reading = None;
            this.part = match done {
                Ok(part) => part?,
                Err(stopped) => match stopped.try_into_panic() {
                    Ok(panic) => std::panic::resume_unwind(panic),
                    Err(cancelled) => return Poll::Ready(Err(io::Error::other(cancelled))),
                },
            };
            this.at += this.part.len() as u64;
        }
        let left = &this.part[this.taken..];
        let handed = left.len().min(out.remaining());
        out.put_slice(&left[..handed]);
        this.taken += handed;
        Poll::Ready(Ok(()))
    }
}

// One read at `at` into `part`, whatever it held; nothing at the end.
fn read(file: &DiskFile, at: u64, mut part: Vec<u8>) -> Result<Vec<u8>> {
    part.resize(DiskStream::PART, 0);
    loop {
        match file.read_at(at, &mut part) {
            Ok(count) => {
                part.truncate(count);
                return Ok(part);
            }
            Err(error) if error.cause() == Cause::Other(io::ErrorKind::Interrupted) => {}
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};

    use tokio::io::AsyncReadExt;

    use super::*;
    use crate::store::{Disk, Location, OpenMode};

    #[tokio::test]
    async fn one_buffer_serves_a_stream_to_its_end() {
        let dir = tempfile::tempdir().unwrap();
        let at = Location::local(dir.path().join("a.bin"));
        let bytes: Vec<u8> = (0..DiskStream::PART * 3 + 7)
            .map(|at| (at % 251) as u8)
            .collect();
        Disk::local().write_blocking(&at, &bytes).unwrap();
        let file = Disk::local().open_blocking(&at, OpenMode::Read).unwrap();
        let mut stream = file.stream();

        let mut read = vec![stream.read_u8().await.unwrap()];
        let buffer = stream.part.as_ptr();
        while read.len() < bytes.len() {
            let mut some = [0; 1000];
            let count = stream.read(&mut some).await.unwrap();
            assert_ne!(count, 0);
            assert_eq!(stream.part.as_ptr(), buffer);
            read.extend_from_slice(&some[..count]);
        }
        assert_eq!(read, bytes);
        assert_eq!(stream.read(&mut [0; 8]).await.unwrap(), 0);
        assert_eq!(stream.read(&mut [0; 8]).await.unwrap(), 0);
    }

    #[test]
    fn a_cursor_gathers_scatters_and_reads_to_the_end() {
        let dir = tempfile::tempdir().unwrap();
        let at = Location::local(dir.path().join("a.bin"));
        let mut cursor = Disk::local()
            .open_blocking(&at, OpenMode::Replace)
            .unwrap()
            .cursor(0);
        cursor.write_all(b"head").unwrap();
        let bufs = [
            IoSlice::new(b""),
            IoSlice::new(b"one"),
            IoSlice::new(b"two"),
        ];
        let mut written = cursor.write_vectored(&bufs).unwrap();
        assert!(written >= 3);
        while written < 6 {
            written += cursor.write(&b"onetwo"[written..]).unwrap();
        }
        assert_eq!(cursor.at, 10);

        let mut cursor = Disk::local()
            .open_blocking(&at, OpenMode::Read)
            .unwrap()
            .cursor(4);
        let mut out = b"kept".to_vec();
        assert_eq!(cursor.read_to_end(&mut out).unwrap(), 6);
        assert_eq!(out, b"keptonetwo");
        assert_eq!(cursor.read_to_end(&mut out).unwrap(), 0);

        cursor.at = 0;
        let (mut head, mut rest) = ([0; 4], [0; 6]);
        let mut bufs = [IoSliceMut::new(&mut head), IoSliceMut::new(&mut rest)];
        // One call fills both where the system scatters a read, and the
        // first alone where it does not.
        match cursor.read_vectored(&mut bufs).unwrap() {
            10 => {}
            4 => cursor.read_exact(&mut rest).unwrap(),
            other => panic!("read {other}"),
        }
        assert_eq!((&head, &rest), (b"head", b"onetwo"));
    }
}
