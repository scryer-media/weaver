// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One tar entry's headers, read from where it starts: the 512-byte header,
// and ahead of it any extension headers that rename or resize it, a pax
// record set or a GNU long name, each with its data padded to 512. Every
// dialect is read the same way: ustar with its prefix, GNU, pax, and the
// pre-POSIX header with no magic at all.
//
// Only a regular entry is a file. A GNU sparse entry, a multi-volume
// continuation, a contiguous file and any type tar does not name are not
// extracted: their stored data is envelope. A sparse entry's map may run on
// into extension blocks after its header, and its data starts past them.
// A pax sparse entry, a regular one whose pax records carry GNU's sparse
// keys, is a sparse entry too: its stored data is packed extents, behind
// its map in the 1.0 format, and its size counts the map.

use weaver_graph::ByteRange;

use crate::kept::Kept;

pub(super) const BLOCK: u64 = 512;

// The most an extension's data may hold: it is kept in memory to be read.
const EXTENSION_LIMIT: u64 = 1 << 20;

const NAME: std::ops::Range<usize> = 0..100;
const SIZE: std::ops::Range<usize> = 124..136;
const CHECKSUM: std::ops::Range<usize> = 148..156;
const TYPEFLAG: usize = 156;
const MAGIC: std::ops::Range<usize> = 257..263;
const PREFIX: std::ops::Range<usize> = 345..500;
const GNU_MAGIC: std::ops::Range<usize> = 257..265;
// Whether another block of the sparse map follows: in the header, and at the
// end of every extension block.
const SPARSE_EXTENDED: usize = 482;
const EXTENSION_EXTENDED: usize = 504;

// How many header blocks this thread looked at, for a test.
#[cfg(test)]
pub(super) mod looked {
    use std::cell::Cell;

    thread_local! {
        static LOOKED: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn bump() {
        LOOKED.with(|count| count.set(count.get() + 1));
    }

    pub(crate) fn count() -> usize {
        LOOKED.with(Cell::get)
    }
}

// What the entry's data is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Body {
    File,
    Directory,
    // A link, a device, a fifo, a volume label, a sparse or continued
    // piece, a type tar does not name, or a lone zero block: not a file
    // body, so its data, if any, is envelope.
    Skipped,
}

#[derive(Debug)]
pub(super) struct Entry {
    // Where the headers the entry was read from end and its data begins.
    pub data: u64,
    pub name: String,
    pub size: u64,
    pub body: Body,
}

#[derive(Debug)]
pub(super) enum Read {
    // These bytes, from the entry's start, are needed first.
    Wait(ByteRange),
    // This header's checksum failed.
    Damaged(ByteRange),
    // The two zero blocks that end the archive.
    End(ByteRange),
    Entry(Entry),
    // A size field nothing can read, or an extension too large to keep.
    Unsupported,
}

// What extension headers said of the entry they precede.
#[derive(Clone, Default)]
struct Extended {
    path: Option<String>,
    long_name: Option<String>,
    size: Option<u64>,
    // A GNU sparse key: the entry's data is packed extents, not its file.
    sparse: bool,
}

// How far the headers of the entry at `start` were read, so the next look
// reads on from there and not from the entry's start.
#[derive(Clone)]
pub(super) struct Chain {
    start: u64,
    // The first header not read whole.
    at: u64,
    extended: Extended,
    // Past the last sparse map block read, when the header at `at` is a
    // sparse one.
    mapped: Option<u64>,
}

impl Chain {
    fn new(start: u64) -> Self {
        Self {
            start,
            at: start,
            extended: Extended::default(),
            mapped: None,
        }
    }

    // Whether a kept byte that changed at `at` is one this was read from.
    pub(super) fn read_past(&self, at: u64) -> bool {
        at < self.mapped.unwrap_or(self.at)
    }
}

// Read the entry at `start`, on from where `chain` stands when it is that
// entry's. What was read of an entry that is not whole yet is left in it.
pub(super) fn read(kept: &Kept, start: u64, chain: &mut Option<Chain>) -> Read {
    let mut read = chain
        .take()
        .filter(|chain| chain.start == start)
        .unwrap_or_else(|| Chain::new(start));
    let answer = read_on(kept, &mut read);
    if matches!(answer, Read::Wait(_) | Read::Damaged(_)) {
        *chain = Some(read);
    }
    answer
}

fn read_on(kept: &Kept, chain: &mut Chain) -> Read {
    let start = chain.start;
    loop {
        let at = chain.at;
        #[cfg(test)]
        looked::bump();
        let Some(block) = block_at(at) else {
            return Read::Unsupported;
        };
        let Some(header) = kept.read(block) else {
            return Read::Wait(ByteRange::new(start, block.end));
        };
        if is_zero(header) {
            return zero(kept, start, at);
        }
        if !checksum_matches(header) {
            return Read::Damaged(block);
        }
        let Some(size) = number(&header[SIZE]) else {
            return Read::Unsupported;
        };
        let typeflag = header[TYPEFLAG];
        if typeflag == b'S' {
            return sparse(kept, chain, header, block.end, size);
        }
        if !matches!(typeflag, b'x' | b'g' | b'L' | b'K') {
            let extended = std::mem::take(&mut chain.extended);
            return Read::Entry(entry(header, block.end, extended, size));
        }
        if size > EXTENSION_LIMIT {
            return Read::Unsupported;
        }
        let ends = block
            .end
            .checked_add(size)
            .zip(padded(size).and_then(|padded| block.end.checked_add(padded)));
        let Some((data_end, end)) = ends else {
            return Read::Unsupported;
        };
        let data = ByteRange::new(block.end, data_end);
        let Some(bytes) = read_range(kept, data) else {
            return Read::Wait(ByteRange::new(start, end));
        };
        match typeflag {
            b'x' => pax(bytes, &mut chain.extended),
            b'L' => chain.extended.long_name = Some(text(bytes)),
            // A global pax set and a GNU long link name say nothing of a
            // file body's name or size.
            _ => {}
        }
        chain.at = end;
    }
}

// A zero block ends the archive when another follows it; alone, it is
// padding between entries. One inside an extension chain breaks the chain.
fn zero(kept: &Kept, start: u64, at: u64) -> Read {
    let Some(block) = block_at(at) else {
        return Read::Unsupported;
    };
    if at != start {
        return Read::Damaged(block);
    }
    let Some(next) = block_at(block.end) else {
        return Read::Unsupported;
    };
    match kept.read(next) {
        None => Read::Wait(ByteRange::new(start, next.end)),
        Some(bytes) if is_zero(bytes) => Read::End(ByteRange::new(start, next.end)),
        Some(_) => Read::Entry(Entry {
            data: block.end,
            name: String::new(),
            size: 0,
            body: Body::Skipped,
        }),
    }
}

// A GNU sparse entry, read past the extension blocks its map runs on into.
// Only a GNU header carries the map; a sparse type on any other is refused.
fn sparse(kept: &Kept, chain: &mut Chain, header: &[u8], map: u64, size: u64) -> Read {
    if &header[GNU_MAGIC] != b"ustar  \0" {
        return Read::Unsupported;
    }
    let mut data = chain.mapped.unwrap_or(map);
    let mut more = header[SPARSE_EXTENDED] == 1;
    while more {
        let Some(block) = block_at(data) else {
            return Read::Unsupported;
        };
        let Some(extension) = kept.read(block) else {
            return Read::Wait(ByteRange::new(chain.start, block.end));
        };
        #[cfg(test)]
        looked::bump();
        more = extension[EXTENSION_EXTENDED] == 1;
        data = block.end;
        // A block that says another follows is never read again.
        if more {
            chain.mapped = Some(data);
        }
    }
    let extended = std::mem::take(&mut chain.extended);
    Read::Entry(entry(header, data, extended, size))
}

pub(super) fn is_zero_block(kept: &Kept, at: u64) -> bool {
    block_at(at)
        .and_then(|block| kept.read(block))
        .is_some_and(is_zero)
}

fn entry(header: &[u8], data: u64, extended: Extended, size: u64) -> Entry {
    let name = extended
        .path
        .or(extended.long_name)
        .unwrap_or_else(|| ustar_name(header));
    let typeflag = header[TYPEFLAG];
    let body = match typeflag {
        _ if extended.sparse => Body::Skipped,
        b'5' => Body::Directory,
        // A pre-POSIX header marks a directory by its trailing slash alone.
        b'0' | 0 if name.ends_with('/') => Body::Directory,
        b'0' | 0 => Body::File,
        _ => Body::Skipped,
    };
    Entry {
        data,
        name,
        size: extended.size.unwrap_or(size),
        body,
    }
}

// The name field, with POSIX ustar's prefix before it. GNU's "ustar  " keeps
// other fields where the prefix would be, so only "ustar\0" has one.
fn ustar_name(header: &[u8]) -> String {
    let name = text(&header[NAME]);
    if &header[MAGIC] != b"ustar\0" {
        return name;
    }
    let prefix = text(&header[PREFIX]);
    if prefix.is_empty() {
        name
    } else {
        format!("{prefix}/{name}")
    }
}

// pax records: "<length> <key>=<value>\n", the length counting the whole
// record.
fn pax(mut records: &[u8], extended: &mut Extended) {
    while let Some(space) = records.iter().position(|&byte| byte == b' ') {
        let Some(length) = std::str::from_utf8(&records[..space])
            .ok()
            .and_then(|length| length.parse::<usize>().ok())
            .filter(|length| *length > space && *length <= records.len())
        else {
            return;
        };
        let record = &records[space + 1..length];
        let record = record.trim_suffix(b"\n");
        if let Some(equals) = record.iter().position(|&byte| byte == b'=') {
            let value = &record[equals + 1..];
            match &record[..equals] {
                b"path" => extended.path = Some(String::from_utf8_lossy(value).into_owned()),
                b"size" => {
                    extended.size = std::str::from_utf8(value)
                        .ok()
                        .and_then(|size| size.parse().ok());
                }
                key if key.starts_with(b"GNU.sparse.") => extended.sparse = true,
                _ => {}
            }
        }
        records = &records[length..];
    }
}

// The bytes of a range that may be empty.
fn read_range(kept: &Kept, range: ByteRange) -> Option<&[u8]> {
    if range.is_empty() {
        return Some(&[]);
    }
    kept.read(range)
}

// A size with the padding that fills its last block, or `None` past what a
// position can say.
pub(super) fn padded(size: u64) -> Option<u64> {
    size.checked_next_multiple_of(BLOCK)
}

// The block at `at`, or `None` where no position says its end.
fn block_at(at: u64) -> Option<ByteRange> {
    Some(ByteRange::new(at, at.checked_add(BLOCK)?))
}

fn is_zero(block: &[u8]) -> bool {
    block.iter().all(|&byte| byte == 0)
}

fn text(field: &[u8]) -> String {
    let end = field
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(field.len());
    String::from_utf8_lossy(&field[..end]).into_owned()
}

// A numeric field: octal text, space or NUL padded, or GNU's base-256 with
// the top bit of the first byte set.
fn number(field: &[u8]) -> Option<u64> {
    if let Some((&first, rest)) = field.split_first()
        && first & 0x80 != 0
    {
        // A negative base-256 number is no size.
        if first & 0x40 != 0 {
            return None;
        }
        return rest
            .iter()
            .try_fold(u64::from(first & 0x3F), |value, &byte| {
                value.checked_mul(256)?.checked_add(u64::from(byte))
            });
    }
    let mut digits = field
        .iter()
        .skip_while(|&&byte| byte == b' ' || byte == 0)
        .take_while(|&&byte| byte != b' ' && byte != 0);
    // An empty field is zero, which old writers leave for an empty file.
    digits.try_fold(0u64, |value, &digit| {
        (b'0'..=b'7').contains(&digit).then_some(())?;
        value.checked_mul(8)?.checked_add(u64::from(digit - b'0'))
    })
}

// The checksum field holds the sum of the header's bytes with the field
// itself read as spaces; some old writers summed them as signed bytes.
fn checksum_matches(header: &[u8]) -> bool {
    let Some(stored) = number(&header[CHECKSUM]).and_then(|stored| i64::try_from(stored).ok())
    else {
        return false;
    };
    let spaces = CHECKSUM.len() as i64 * i64::from(b' ');
    let outside = |byte: &(usize, &u8)| !CHECKSUM.contains(&byte.0);
    let unsigned: i64 = header
        .iter()
        .enumerate()
        .filter(outside)
        .map(|(_, &byte)| i64::from(byte))
        .sum();
    let signed: i64 = header
        .iter()
        .enumerate()
        .filter(outside)
        .map(|(_, &byte)| i64::from(byte as i8))
        .sum();
    stored == unsigned + spaces || stored == signed + spaces
}
