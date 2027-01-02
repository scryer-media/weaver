// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;
use std::range::Range;

use crate::store::{Disk, DiskFile, Location, OpenMode};

// Presents multiple files as a single contiguous `Read + Seek` stream.
//
// Used for split archives (e.g., `.7z.001`, `.7z.002`) where the archive
// parser expects a single seekable source.
pub struct SplitFileReader {
    // Ordered file parts and their byte spans in the virtual stream.
    parts: Vec<Part>,
    total_size: u64,
    position: u64,
}

struct Part {
    file: DiskFile,
    // Half-open byte span owned by this part in the virtual stream.
    span: Range<u64>,
}

impl SplitFileReader {
    // Create a `SplitFileReader` from an ordered list of file paths.
    //
    // The files are concatenated in the order provided. All files are opened
    // immediately so that errors surface early.
    pub fn open(paths: &[impl AsRef<Path>]) -> io::Result<Self> {
        let paths: Vec<_> = paths
            .iter()
            .map(|path| Location::local(path.as_ref()))
            .collect();
        Self::open_at(&paths)
    }

    // [`Self::open`] of files wherever they are.
    pub fn open_at(parts: &[Location]) -> io::Result<Self> {
        Self::open_parts(parts, None)
    }

    fn open_parts(paths: &[Location], lengths: Option<&[u64]>) -> io::Result<Self> {
        if paths.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SplitFault::NoParts,
            ));
        }

        let mut parts = Vec::with_capacity(paths.len());
        let mut offset = 0u64;

        for (index, path) in paths.iter().enumerate() {
            let file = Disk::local().open_blocking(path, OpenMode::Read)?;
            let physical_size = file.len()?;
            let size = lengths.map_or(physical_size, |lengths| lengths[index]);
            if lengths.is_some() && (size == 0 || size > physical_size) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    SplitFault::PartLength,
                ));
            }
            let end = offset
                .checked_add(size)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, SplitFault::TooLong))?;
            parts.push(Part {
                file,
                span: Range { start: offset, end },
            });
            offset = end;
        }

        Ok(Self {
            parts,
            total_size: offset,
            position: 0,
        })
    }

    // Find the part index and local offset for the current position.
    fn find_part(&self) -> Option<(usize, u64)> {
        if self.position >= self.total_size {
            return None;
        }
        // Binary search: find the last part whose start <= position.
        let idx = self
            .parts
            .partition_point(|p| p.span.start <= self.position)
            .saturating_sub(1);
        let part = &self.parts[idx];
        debug_assert!(part.span.contains(&self.position));
        let local_offset = self.position - part.span.start;
        Some((idx, local_offset))
    }
}

impl Read for SplitFileReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() || self.position >= self.total_size {
            return Ok(0);
        }

        let mut total_read = 0;
        while total_read < buf.len() && self.position < self.total_size {
            let Some((idx, local_offset)) = self.find_part() else {
                break;
            };
            let part = &self.parts[idx];

            // Limit read to remaining bytes in this part.
            let remaining_in_part = part.span.end - self.position;
            let to_read = (buf.len() - total_read)
                .min(usize::try_from(remaining_in_part).unwrap_or(usize::MAX));

            let n = part
                .file
                .read_at(local_offset, &mut buf[total_read..total_read + to_read])?;
            if n == 0 {
                break;
            }
            total_read += n;
            self.position += n as u64;
        }

        Ok(total_read)
    }
}

impl Seek for SplitFileReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let new_pos = match pos {
            SeekFrom::Start(offset) => offset as i64,
            SeekFrom::End(offset) => self.total_size as i64 + offset,
            SeekFrom::Current(offset) => self.position as i64 + offset,
        };

        if new_pos < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SplitFault::SeekBeforeStart,
            ));
        }

        self.position = new_pos as u64;
        Ok(self.position)
    }
}

// Why parts are not read as one file. Carried inside the `io::Error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum SplitFault {
    #[error("no files provided to SplitFileReader")]
    NoParts,
    #[error("invalid logical part length")]
    PartLength,
    #[error("split file size overflow")]
    TooLong,
    #[error("seek to negative position")]
    SeekBeforeStart,
}

#[cfg(test)]
mod tests;
