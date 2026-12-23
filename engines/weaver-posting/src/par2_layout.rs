// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where the recovery packets of a PAR2 file the job made start, read from
// its packet headers. The creator says which files it wrote, not where their
// packets lie, so the file is walked once, header by header, past each body.

use std::io::{BufReader, Read, Seek};
use std::path::Path;

use par2_rs::{PacketHeader, PacketType, Par2Error};
use thiserror::Error;

use crate::files::{Forward, SourceFiles};

const HEADER_BYTES: usize = 64;

// What one read takes: a run of small packets is walked in a few reads, and
// little of a recovery packet's body is read.
const READ_BYTES: usize = 4096;

// Why a file's bytes are not a run of whole PAR2 packets.
#[derive(Debug, Error)]
pub enum LayoutError {
    #[error("the packet at {offset} is cut short in its header")]
    Truncated { offset: u64 },
    #[error("the packet at {offset}: {source}")]
    Header { offset: u64, source: Par2Error },
    #[error("the packet at {offset} is {length} bytes, past the file's end")]
    PastEnd { offset: u64, length: u64 },
}

#[derive(Debug, Error)]
pub enum ScanError {
    #[error(transparent)]
    Read(#[from] std::io::Error),
    #[error(transparent)]
    Layout(#[from] LayoutError),
}

// The offsets, in order, of the recovery packets of the PAR2 file `name`
// below `files`, `size` bytes long.
pub fn recovery_starts(
    files: &dyn SourceFiles,
    name: &Path,
    size: u64,
) -> Result<Vec<u64>, ScanError> {
    let file = files.open(name)?;
    scan(Forward::from(&*file, 0), size)
}

fn scan(file: impl Read + Seek, size: u64) -> Result<Vec<u64>, ScanError> {
    let mut file = BufReader::with_capacity(READ_BYTES, file);
    let mut starts = Vec::new();
    let mut header = [0; HEADER_BYTES];
    let mut offset = 0;
    while offset < size {
        let left = size - offset;
        if left < HEADER_BYTES as u64 {
            return Err(LayoutError::Truncated { offset }.into());
        }
        file.read_exact(&mut header)?;
        let packet = PacketHeader::parse(&header, offset)
            .map_err(|source| LayoutError::Header { offset, source })?;
        let past_end = || LayoutError::PastEnd {
            offset,
            length: packet.length,
        };
        if packet.length > left {
            return Err(past_end().into());
        }
        if packet.packet_type == PacketType::RecoverySlice {
            starts.push(offset);
        }
        // Within the file, so past what a seek can state only in a file no
        // filesystem holds.
        let body = i64::try_from(packet.body_length()).map_err(|_| past_end())?;
        file.seek_relative(body)?;
        offset += packet.length;
    }
    Ok(starts)
}

#[cfg(test)]
mod tests;
