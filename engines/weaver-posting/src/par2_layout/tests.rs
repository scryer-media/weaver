// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io::Cursor;

use super::*;

const MAIN: &[u8; 16] = b"PAR 2.0\0Main\0\0\0\0";
const RECOVERY: &[u8; 16] = b"PAR 2.0\0RecvSlic";

fn packet(kind: &[u8; 16], body: usize) -> Vec<u8> {
    let mut out = b"PAR2\0PKT".to_vec();
    out.extend_from_slice(&((HEADER_BYTES + body) as u64).to_le_bytes());
    out.extend_from_slice(&[7; 32]);
    out.extend_from_slice(kind);
    out.resize(HEADER_BYTES + body, 0x5a);
    out
}

fn file() -> Vec<u8> {
    [
        packet(MAIN, 12),
        packet(RECOVERY, 100_004),
        packet(MAIN, 12),
        packet(MAIN, 0),
        packet(RECOVERY, 100_004),
    ]
    .concat()
}

fn scanned(bytes: &[u8]) -> Result<Vec<u64>, ScanError> {
    scan(Cursor::new(bytes), bytes.len() as u64)
}

#[test]
fn the_scan_finds_every_recovery_packet() {
    assert_eq!(scanned(&file()).unwrap(), [76, 76 + 100_068 + 76 + 64]);
    assert_eq!(scanned(&packet(MAIN, 40)).unwrap(), [0; 0]);
    assert_eq!(scanned(&[]).unwrap(), [0; 0]);
}

// Counts the bytes read from the file under it.
struct Counted<'c> {
    file: Cursor<Vec<u8>>,
    read: &'c std::cell::Cell<usize>,
}

impl Read for Counted<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.file.read(buf)?;
        self.read.set(self.read.get() + read);
        Ok(read)
    }
}

impl Seek for Counted<'_> {
    fn seek(&mut self, to: std::io::SeekFrom) -> std::io::Result<u64> {
        self.file.seek(to)
    }
}

// Bodies are passed over: at most one small read a packet.
#[test]
fn the_scan_does_not_read_the_bodies() {
    let read = std::cell::Cell::new(0);
    let bytes = file();
    let size = bytes.len() as u64;
    let counted = Counted {
        file: Cursor::new(bytes),
        read: &read,
    };
    assert_eq!(scan(counted, size).unwrap().len(), 2);
    assert!(read.get() <= 5 * READ_BYTES, "{} bytes read", read.get());
}

#[test]
fn bytes_that_are_not_whole_packets_are_a_layout_error() {
    let at = 76 + 100_068;
    let cut_body = scanned(&file()[..at - 4]);
    assert!(matches!(
        cut_body,
        Err(ScanError::Layout(LayoutError::PastEnd {
            offset: 76,
            length: 100_068
        }))
    ));
    let cut_header = scanned(&file()[..at + 20]);
    assert!(matches!(
        cut_header,
        Err(ScanError::Layout(LayoutError::Truncated { offset })) if offset == at as u64
    ));
    let mut magic = file();
    magic[at] = b'X';
    assert!(matches!(
        scanned(&magic),
        Err(ScanError::Layout(LayoutError::Header {
            source: Par2Error::InvalidMagic { .. },
            ..
        }))
    ));
    for length in [0u64, 60, 78] {
        let mut bad = file();
        bad[at + 8..at + 16].copy_from_slice(&length.to_le_bytes());
        assert!(
            matches!(
                scanned(&bad),
                Err(ScanError::Layout(LayoutError::Header { offset, .. })) if offset == at as u64
            ),
            "{length}"
        );
    }
    let mut endless = file();
    endless[at + 8..at + 16].copy_from_slice(&(u64::MAX - 3).to_le_bytes());
    assert!(matches!(
        scanned(&endless),
        Err(ScanError::Layout(LayoutError::PastEnd { .. }))
    ));
}

// A file shorter than its stated size is a read error, not another layout.
#[test]
fn a_file_that_shrank_is_a_read_error() {
    let bytes = file();
    let size = bytes.len() as u64;
    assert!(matches!(
        scan(Cursor::new(&bytes[..76]), size),
        Err(ScanError::Read(_))
    ));
}
