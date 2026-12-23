// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An open file read or written front to back, for code that takes a stream.

use std::io;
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
}

impl io::Write for DiskCursor {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.file.write_all_at(self.at, bytes)?;
        self.at += bytes.len() as u64;
        Ok(bytes.len())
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
}
