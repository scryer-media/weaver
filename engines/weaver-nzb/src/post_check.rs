// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{HashMap, HashSet};

use crate::error::{NzbError, NzbWriteRefusal};
use crate::parser::{ParseDiagnostics, parse_nzb_with_diagnostics};
use crate::types::{Nzb, NzbFile, NzbMeta};
use crate::writer::{SEGMENT_BYTES_LIMIT, write_nzb};

// One file as it was posted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostedFile {
    pub name: String,
    pub size: u64,
    pub cut: PostedCut,
    // The whole file's CRC32 and blake3.
    pub crc32: u32,
    pub blake3: [u8; 32],
    // For a PAR2 set's index file written with the BLAKE3 index packet: the
    // packet's pin. The head carries it under `par2-blake3-pin`.
    pub par2_blake3_pin: Option<[u8; 32]>,
    // `parts[i]` is part `i + 1`.
    pub parts: Vec<PostedPart>,
}

// How a posted file was cut into parts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PostedCut {
    // Every part but the last holds `article_size` bytes.
    Fixed { article_size: u64 },
    // `part_sizes[i]` bytes in part `i + 1`.
    Listed { part_sizes: Vec<u64> },
}

// One part of a posted file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PostedPart {
    // The part was accepted under each of these message-IDs, first post
    // first, each article holding `encoded_bytes` bytes.
    Delivered {
        message_ids: Vec<String>,
        encoded_bytes: u32,
    },
    // The part is not in the NZB.
    Omitted,
}

// What was posted, which the written NZB must describe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostedManifest {
    pub files: Vec<PostedFile>,
    pub groups: Vec<String>,
    pub password_in_nzb: Option<String>,
}

// One way a written NZB fails to describe what was posted. `file` is the
// manifest index of the file and `name` its posted name; `part` is a 1-based
// part number. No fault carries a password.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NzbCheckFault {
    // The parser refused the document, or dropped or merged part of it.
    Parse {
        file: Option<usize>,
        problem: ParseProblem,
    },
    // Writing the parsed document and parsing it again does not give the same
    // value and the same bytes.
    RoundTrip(RoundTripBreak),
    // The document does not hold each posted file exactly once, in order.
    // `missing` and `repeated` are manifest indexes, `unknown` document
    // indexes of files whose first message-ID was not posted.
    Files {
        expected: usize,
        found: usize,
        missing: Vec<usize>,
        repeated: Vec<usize>,
        unknown: Vec<usize>,
        out_of_order: bool,
    },
    // A reader names the file otherwise than it was posted.
    Name {
        file: usize,
        name: String,
        filename: Option<String>,
        extracted: Option<String>,
    },
    // The segment numbers are not the delivered parts, or the subject's part
    // total is not the file's part count.
    Parts {
        file: usize,
        name: String,
        missing: Vec<u32>,
        extra: Vec<u32>,
        subject_total: Option<u32>,
        part_count: u32,
    },
    // The manifest's sizes disagree with each other or with the document.
    Sizes {
        file: usize,
        name: String,
        problem: SizeProblem,
    },
    // A message-ID was not posted for its part, is out of the posted order,
    // or appears twice in the document.
    MessageIds {
        file: usize,
        name: String,
        part: u32,
        problem: MessageIdProblem,
    },
    // A segment's bytes are 0 or not below `SEGMENT_BYTES_LIMIT`.
    SegmentBytes {
        file: usize,
        name: String,
        part: u32,
        bytes: u32,
    },
    // The password is missing, unexpected, or not the posted one.
    Password(PasswordProblem),
    // A file's poster or groups are missing or not the posted groups.
    Header {
        file: usize,
        name: String,
        problem: HeaderProblem,
    },
    // Two posted files share a name.
    DuplicateName {
        name: String,
    },
    // The head has no hash entry of this kind for a posted file: a CRC32 and
    // a blake3 for every file, a pin for a PAR2 index file that has one.
    HashMissing {
        file: usize,
        name: String,
        kind: HashKind,
    },
    // A hash entry for a name that was not posted, a second one for a
    // posted file, or a pin for a file that has none.
    HashExtra {
        kind: HashKind,
        name: String,
    },
    // A hash entry that is not lowercase hex of the kind's length, two
    // spaces and a name. `entry` is its index in the head's tags.
    HashMalformed {
        kind: HashKind,
        entry: usize,
        name: Option<String>,
    },
    // A hash entry whose value is not the posted file's.
    HashWrong {
        file: usize,
        name: String,
        kind: HashKind,
    },
    // The hash entries are not after every other tag, all CRC32 entries
    // first, then the blake3 entries, then the pins, each kind in posted file
    // order.
    HashOrder,
}

// The hash entries the head carries, in the order they are written: the two
// whole-file hashes of every posted file, then the BLAKE3 index pin of each
// PAR2 set written with one, under its index file's name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum HashKind {
    Crc32,
    Blake3,
    Par2Blake3Pin,
}

impl HashKind {
    const ALL: [Self; 3] = [Self::Crc32, Self::Blake3, Self::Par2Blake3Pin];

    pub const fn key(self) -> &'static str {
        match self {
            Self::Crc32 => "crc32",
            Self::Blake3 => "blake3",
            Self::Par2Blake3Pin => "par2-blake3-pin",
        }
    }

    const fn hash_len(self) -> usize {
        match self {
            Self::Crc32 => 4,
            Self::Blake3 | Self::Par2Blake3Pin => 32,
        }
    }

    fn of_key(key: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.key() == key)
    }

    // The value `file` was posted with, when it has an entry of this kind.
    fn expected(self, file: &PostedFile) -> Option<Vec<u8>> {
        match self {
            Self::Crc32 => Some(file.crc32.to_be_bytes().to_vec()),
            Self::Blake3 => Some(file.blake3.to_vec()),
            Self::Par2Blake3Pin => file.par2_blake3_pin.map(|pin| pin.to_vec()),
        }
    }

    fn entry(self, name: &str, hash: &[u8]) -> (String, String) {
        (
            self.key().to_owned(),
            format!("{}  {}", hex(hash), hash_name(name)),
        )
    }
}

// The head entries carrying each file's whole-file hashes, for
// `NzbMeta::tags` after any other tags: one `crc32` entry per file, in the
// order given, then one `blake3` entry per file. A value is the lowercase hex
// hash, two spaces and the file's name, as a checksum file writes it. The
// name is written without surrounding whitespace, which the parser would trim
// from the value anyway.
pub fn file_hash_tags(files: &[(&str, u32, [u8; 32])]) -> Vec<(String, String)> {
    let crc32 = files
        .iter()
        .map(|(name, crc32, _)| HashKind::Crc32.entry(name, &crc32.to_be_bytes()));
    let blake3 = files
        .iter()
        .map(|(name, _, blake3)| HashKind::Blake3.entry(name, blake3));
    crc32.chain(blake3).collect()
}

// The head entries carrying each PAR2 set's BLAKE3 index pin, for
// `NzbMeta::tags` after `file_hash_tags`'s: one `par2-blake3-pin` entry per
// set written with the index, in set order, the pin as lowercase hex, two
// spaces and the set's index file's name.
pub fn par2_pin_tags(pins: &[(&str, [u8; 32])]) -> Vec<(String, String)> {
    pins.iter()
        .map(|(name, pin)| HashKind::Par2Blake3Pin.entry(name, pin))
        .collect()
}

// A file's name as a hash entry carries it: trimmed as the parser trims a
// meta value.
pub fn hash_name(name: &str) -> &str {
    name.trim()
}

// One hash entry's value back into its hash bytes and name: lowercase hex of
// an even length, two spaces, and a name that is not empty. A CRC32 comes
// back as its four bytes, most significant first.
pub fn parse_file_hash(value: &str) -> Option<(Vec<u8>, &str)> {
    let (digits, name) = value.split_once("  ")?;
    if name.is_empty() || digits.is_empty() || !digits.len().is_multiple_of(2) {
        return None;
    }
    let nibble = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    };
    let (pairs, _) = digits.as_bytes().as_chunks::<2>();
    let bytes = pairs
        .iter()
        .map(|&[high, low]| Some(nibble(high)? << 4 | nibble(low)?))
        .collect::<Option<Vec<u8>>>()?;
    Some((bytes, name))
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0xf)]));
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseProblem {
    Refused(String),
    // Segments the parser dropped as malformed.
    DroppedSegments(u32),
    // Files the parser dropped because no segment survived.
    DroppedFiles(u32),
    // More repeated part numbers than the manifest's extra message-IDs.
    DuplicateNumbers { found: u32, allowed: u32 },
    // Segments dropped because their message-ID was already listed.
    DuplicateMessageIds(u32),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoundTripBreak {
    Unwritable(String),
    Reparse(String),
    ValuesDiffer,
    BytesDiffer,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SizeProblem {
    ZeroSize,
    ZeroArticleSize,
    PartCount {
        expected: u64,
        found: usize,
    },
    // The listed part sizes do not add up to the file's size.
    PartSizes {
        expected: u64,
        found: u64,
    },
    EncodedBytes {
        part: u32,
        expected: u32,
        found: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageIdProblem {
    NotPosted { id: String },
    NotAsPosted,
    Repeated { id: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PasswordProblem {
    Missing,
    Unexpected,
    Differs,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderProblem {
    EmptyPoster,
    NoGroups,
    GroupsDiffer,
}

// The head entry a failed job's NZB carries, once, as its first tag: the
// document lists only the articles that were accepted before the job failed,
// and is not the whole upload. A complete NZB never carries it.
pub const INCOMPLETE_META: &str = "x-weaver-incomplete";
// The value written under `INCOMPLETE_META`.
pub const INCOMPLETE_META_VALUE: &str = "true";

// Whether a parsed head says the document is a failed job's NZB.
pub fn is_incomplete(meta: &NzbMeta) -> bool {
    meta.tags.iter().any(|(key, _)| key == INCOMPLETE_META)
}

// Check that a written NZB is well formed, without a manifest: the parser
// takes it whole, drops nothing, lists no message-ID twice, and writing it
// back gives the same value and bytes. These are the checks that hold for a
// failed job's NZB, which describes only part of the upload. An empty list is
// a well-formed NZB.
pub fn check_nzb_well_formed(bytes: &[u8]) -> Vec<NzbCheckFault> {
    let mut faults = Vec::new();
    let Some((nzb, diagnostics)) = parse_whole(bytes, &mut faults) else {
        return faults;
    };
    for (index, notes) in diagnostics.files.iter().enumerate() {
        if notes.duplicate_message_ids > 0 {
            faults.push(NzbCheckFault::Parse {
                file: Some(index),
                problem: ParseProblem::DuplicateMessageIds(notes.duplicate_message_ids),
            });
        }
    }
    if let Some(broken) = round_trip(&nzb) {
        faults.push(NzbCheckFault::RoundTrip(broken));
    }
    let mut seen = HashSet::<&str>::new();
    let mut repeated = HashSet::<&str>::new();
    for segment in nzb.files.iter().flat_map(|file| &file.segments) {
        for id in &segment.message_ids {
            if !seen.insert(id.as_str()) {
                repeated.insert(id.as_str());
            }
        }
    }
    if !repeated.is_empty() {
        faults.push(NzbCheckFault::Parse {
            file: None,
            problem: ParseProblem::DuplicateMessageIds(
                u32::try_from(repeated.len()).unwrap_or(u32::MAX),
            ),
        });
    }
    faults
}

// (1) The parser takes the document whole: a refusal, dropped segments and
// dropped files are faults. `None` when the parser refused it.
fn parse_whole(bytes: &[u8], faults: &mut Vec<NzbCheckFault>) -> Option<(Nzb, ParseDiagnostics)> {
    let (nzb, diagnostics) = match parse_nzb_with_diagnostics(bytes) {
        Ok(parsed) => parsed,
        Err(error) => {
            faults.push(NzbCheckFault::Parse {
                file: None,
                problem: ParseProblem::Refused(error.to_string()),
            });
            return None;
        }
    };
    let dropped_segments = diagnostics
        .files
        .iter()
        .map(|file| file.malformed_segments)
        .fold(
            diagnostics.malformed_segments_in_dropped_files,
            u32::saturating_add,
        );
    if dropped_segments > 0 {
        faults.push(NzbCheckFault::Parse {
            file: None,
            problem: ParseProblem::DroppedSegments(dropped_segments),
        });
    }
    if diagnostics.files_without_segments > 0 {
        faults.push(NzbCheckFault::Parse {
            file: None,
            problem: ParseProblem::DroppedFiles(diagnostics.files_without_segments),
        });
    }
    Some((nzb, diagnostics))
}

// Check a written NZB against what was posted. An empty list is a good NZB.
pub fn check_posted_nzb(bytes: &[u8], manifest: &PostedManifest) -> Vec<NzbCheckFault> {
    let mut faults = Vec::new();

    // (1) The parser takes the document whole.
    let Some((nzb, diagnostics)) = parse_whole(bytes, &mut faults) else {
        return faults;
    };

    // Every posted ID, to the file and part it was posted for, built once.
    let mut posted = HashMap::<&str, (usize, u32)>::new();
    for (index, file) in manifest.files.iter().enumerate() {
        for (part, ids) in delivered(file) {
            for id in ids {
                posted.entry(id.as_str()).or_insert((index, part));
            }
        }
    }

    // (3) Each posted file once, in order. A document file is the posted file
    // its first message-ID was posted for.
    let mut placed = vec![Vec::new(); manifest.files.len()];
    let mut unknown = Vec::new();
    for (position, file) in nzb.files.iter().enumerate() {
        match file
            .segments
            .first()
            .and_then(|segment| posted.get(segment.message_id()))
        {
            Some(&(index, _)) => placed[index].push(position),
            None => unknown.push(position),
        }
    }
    let missing: Vec<usize> = (0..placed.len())
        .filter(|&i| placed[i].is_empty())
        .collect();
    let repeated: Vec<usize> = (0..placed.len()).filter(|&i| placed[i].len() > 1).collect();
    let out_of_order = placed
        .iter()
        .enumerate()
        .any(|(index, positions)| positions.len() == 1 && positions[0] != index);
    if nzb.files.len() != manifest.files.len()
        || !missing.is_empty()
        || !repeated.is_empty()
        || !unknown.is_empty()
        || out_of_order
    {
        faults.push(NzbCheckFault::Files {
            expected: manifest.files.len(),
            found: nzb.files.len(),
            missing,
            repeated,
            unknown,
            out_of_order,
        });
    }

    // (1) Repeated numbers only for the extra IDs the manifest lists.
    for (index, positions) in placed.iter().enumerate() {
        let Some(notes) = positions.first().and_then(|&p| diagnostics.files.get(p)) else {
            continue;
        };
        let allowed = delivered(&manifest.files[index])
            .map(|(_, ids)| u32::try_from(ids.len().saturating_sub(1)).unwrap_or(u32::MAX))
            .fold(0u32, u32::saturating_add);
        if notes.duplicate_segment_numbers > allowed {
            faults.push(NzbCheckFault::Parse {
                file: Some(index),
                problem: ParseProblem::DuplicateNumbers {
                    found: notes.duplicate_segment_numbers,
                    allowed,
                },
            });
        }
        if notes.duplicate_message_ids > 0 {
            faults.push(NzbCheckFault::Parse {
                file: Some(index),
                problem: ParseProblem::DuplicateMessageIds(notes.duplicate_message_ids),
            });
        }
    }

    // (2) Parse, write, parse: the same value and the same bytes.
    if let Some(broken) = round_trip(&nzb) {
        faults.push(NzbCheckFault::RoundTrip(broken));
    }

    // (7) No ID twice in the whole document.
    let mut seen = HashSet::<&str>::new();
    let mut repeated_ids = HashSet::<&str>::new();
    for segment in nzb.files.iter().flat_map(|file| &file.segments) {
        for id in &segment.message_ids {
            if !seen.insert(id.as_str()) {
                repeated_ids.insert(id.as_str());
            }
        }
    }

    for (index, positions) in placed.iter().enumerate() {
        if let [position] = positions[..] {
            check_file(
                index,
                &manifest.files[index],
                &nzb.files[position],
                manifest,
                &repeated_ids,
                &mut faults,
            );
        }
    }

    // (10) The password is there exactly when it was meant to be.
    let found = &nzb.meta;
    let problem = match (&manifest.password_in_nzb, &found.password) {
        (None, None) => None,
        (None, Some(_)) => Some(PasswordProblem::Unexpected),
        (Some(_), None) => Some(PasswordProblem::Missing),
        (Some(expected), Some(password)) => {
            (password != expected || found.passwords.len() != 1).then_some(PasswordProblem::Differs)
        }
    };
    if let Some(problem) = problem {
        faults.push(NzbCheckFault::Password(problem));
    }

    check_hashes(&nzb.meta.tags, manifest, &mut faults);

    faults
}

// Exactly one well-formed, matching `crc32` and `blake3` entry per posted
// file, and one `par2-blake3-pin` entry per file posted with a pin and none
// for any other, after every other tag, CRC32 entries first, then blake3,
// then pins, each kind in file order.
fn check_hashes(
    tags: &[(String, String)],
    manifest: &PostedManifest,
    faults: &mut Vec<NzbCheckFault>,
) {
    // Entries are matched on the trimmed name. A name posted twice, after
    // that trim, cannot be told apart in the head: its entries are neither
    // matched nor missed, and the name is the fault.
    let mut by_name = HashMap::<&str, usize>::with_capacity(manifest.files.len());
    let mut duplicated = HashSet::<&str>::new();
    for (index, file) in manifest.files.iter().enumerate() {
        let name = hash_name(&file.name);
        if by_name.insert(name, index).is_some() && duplicated.insert(name) {
            faults.push(NzbCheckFault::DuplicateName {
                name: file.name.clone(),
            });
        }
    }

    // Entries seen per file, by kind.
    let mut seen = vec![[false; HashKind::ALL.len()]; manifest.files.len()];
    let mut in_order = true;
    let mut last: Option<(HashKind, usize)> = None;
    let mut hashes_began = false;
    for (entry, (key, value)) in tags.iter().enumerate() {
        let Some(kind) = HashKind::of_key(key) else {
            in_order &= !hashes_began;
            continue;
        };
        hashes_began = true;
        let parsed = parse_file_hash(value);
        let name = parsed
            .as_ref()
            .map(|(_, name)| *name)
            .or_else(|| value.split_once("  ").map(|(_, name)| name))
            .map(hash_name);
        if name.is_some_and(|name| duplicated.contains(name)) {
            continue;
        }
        let Some(index) = name.and_then(|name| by_name.get(name).copied()) else {
            match (parsed.is_some(), name) {
                (true, Some(name)) => faults.push(NzbCheckFault::HashExtra {
                    kind,
                    name: name.to_owned(),
                }),
                _ => faults.push(NzbCheckFault::HashMalformed {
                    kind,
                    entry,
                    name: name.map(str::to_owned),
                }),
            }
            continue;
        };
        let file = &manifest.files[index];
        let Some(expected) = kind.expected(file) else {
            faults.push(NzbCheckFault::HashExtra {
                kind,
                name: file.name.clone(),
            });
            continue;
        };
        let slot = &mut seen[index][kind as usize];
        if *slot {
            faults.push(NzbCheckFault::HashExtra {
                kind,
                name: file.name.clone(),
            });
            continue;
        }
        *slot = true;

        in_order &= last.is_none_or(|before| (kind, index) > before);
        last = Some((kind, index));

        match parsed {
            Some((bytes, _)) if bytes.len() == kind.hash_len() => {
                if bytes != expected {
                    faults.push(NzbCheckFault::HashWrong {
                        file: index,
                        name: file.name.clone(),
                        kind,
                    });
                }
            }
            _ => faults.push(NzbCheckFault::HashMalformed {
                kind,
                entry,
                name: Some(file.name.clone()),
            }),
        }
    }

    for (index, kinds) in seen.iter().enumerate() {
        if duplicated.contains(hash_name(&manifest.files[index].name)) {
            continue;
        }
        let file = &manifest.files[index];
        for kind in HashKind::ALL {
            if !kinds[kind as usize] && kind.expected(file).is_some() {
                faults.push(NzbCheckFault::HashMissing {
                    file: index,
                    name: manifest.files[index].name.clone(),
                    kind,
                });
            }
        }
    }
    if !in_order {
        faults.push(NzbCheckFault::HashOrder);
    }
}

fn delivered(file: &PostedFile) -> impl Iterator<Item = (u32, &Vec<String>)> {
    file.parts
        .iter()
        .enumerate()
        .filter_map(|(index, part)| match part {
            PostedPart::Delivered { message_ids, .. } => {
                Some((u32::try_from(index + 1).unwrap_or(u32::MAX), message_ids))
            }
            PostedPart::Omitted => None,
        })
}

fn round_trip(nzb: &Nzb) -> Option<RoundTripBreak> {
    let first = match write_nzb(nzb) {
        Ok(bytes) => bytes,
        // An empty poster, an empty group list or a segment's bytes are the
        // header and segment checks' to report.
        Err(NzbError::Unwritable {
            refusal: NzbWriteRefusal::SegmentBytes { .. },
            ..
        })
        | Err(NzbError::Unwritable {
            field: "poster" | "groups",
            refusal: NzbWriteRefusal::Empty,
            ..
        }) => return None,
        Err(error) => return Some(RoundTripBreak::Unwritable(error.to_string())),
    };
    let again = match parse_nzb_with_diagnostics(&first) {
        Ok((again, _)) => again,
        Err(error) => return Some(RoundTripBreak::Reparse(error.to_string())),
    };
    if again != *nzb {
        return Some(RoundTripBreak::ValuesDiffer);
    }
    match write_nzb(&again) {
        Ok(second) if second == first => None,
        Ok(_) => Some(RoundTripBreak::BytesDiffer),
        Err(error) => Some(RoundTripBreak::Unwritable(error.to_string())),
    }
}

fn check_file(
    index: usize,
    posted: &PostedFile,
    file: &NzbFile,
    manifest: &PostedManifest,
    repeated_ids: &HashSet<&str>,
    faults: &mut Vec<NzbCheckFault>,
) {
    let name = || posted.name.clone();

    // (4) Both readers name the file as it was posted. A subject carries the
    // name with every `"` removed, and the readers trim the spaces at its
    // edges, so the name is compared in that form.
    let filename = file.filename();
    let extracted = file.extract_filename().map(|(name, _)| name);
    let subject_name = posted.name.replace('"', "");
    let subject_name = subject_name.trim_matches(' ');
    let reads_back =
        |read: Option<&str>| read.map(|read| read.trim_matches(' ')) == Some(subject_name);
    if !reads_back(filename) || !reads_back(extracted.as_deref()) {
        faults.push(NzbCheckFault::Name {
            file: index,
            name: name(),
            filename: filename.map(str::to_owned),
            extracted,
        });
    }

    // (5) The segments are the delivered parts, and the subject counts them.
    let part_count = u32::try_from(posted.parts.len()).unwrap_or(u32::MAX);
    let numbers: HashSet<u32> = file.segments.iter().map(|segment| segment.number).collect();
    let expected: HashSet<u32> = delivered(posted).map(|(part, _)| part).collect();
    let mut missing: Vec<u32> = expected.difference(&numbers).copied().collect();
    let mut extra: Vec<u32> = numbers.difference(&expected).copied().collect();
    missing.sort_unstable();
    extra.sort_unstable();
    let subject_total = subject_part_total(&file.subject);
    if !missing.is_empty() || !extra.is_empty() || subject_total != Some(part_count) {
        faults.push(NzbCheckFault::Parts {
            file: index,
            name: name(),
            missing,
            extra,
            subject_total,
            part_count,
        });
    }

    // (6) The sizes agree: the file is as many parts as its cut makes, and
    // the parts add up to it.
    let size_fault = |problem| NzbCheckFault::Sizes {
        file: index,
        name: name(),
        problem,
    };
    let part_count_fault = |expected: u64| {
        (u64::try_from(posted.parts.len()).unwrap_or(u64::MAX) != expected).then(|| {
            size_fault(SizeProblem::PartCount {
                expected,
                found: posted.parts.len(),
            })
        })
    };
    if posted.size == 0 {
        faults.push(size_fault(SizeProblem::ZeroSize));
    } else {
        match &posted.cut {
            PostedCut::Fixed { article_size: 0 } => {
                faults.push(size_fault(SizeProblem::ZeroArticleSize));
            }
            PostedCut::Fixed { article_size } => {
                faults.extend(part_count_fault(posted.size.div_ceil(*article_size)));
            }
            PostedCut::Listed { part_sizes } => {
                faults.extend(part_count_fault(
                    u64::try_from(part_sizes.len()).unwrap_or(u64::MAX),
                ));
                let found: u64 = part_sizes.iter().sum();
                if found != posted.size {
                    faults.push(size_fault(SizeProblem::PartSizes {
                        expected: posted.size,
                        found,
                    }));
                }
            }
        }
    }

    for segment in &file.segments {
        let part = segment.number;
        let Some(PostedPart::Delivered {
            message_ids,
            encoded_bytes,
        }) = part
            .checked_sub(1)
            .and_then(|i| posted.parts.get(usize::try_from(i).ok()?))
        else {
            // Not a delivered part: the parts check reports it.
            continue;
        };
        if segment.bytes != *encoded_bytes {
            faults.push(size_fault(SizeProblem::EncodedBytes {
                part,
                expected: *encoded_bytes,
                found: segment.bytes,
            }));
        }

        // (7) The IDs are the ones posted for this part, in posted order.
        let id_fault = |problem| NzbCheckFault::MessageIds {
            file: index,
            name: name(),
            part,
            problem,
        };
        let unposted: Vec<&String> = segment
            .message_ids
            .iter()
            .filter(|id| !message_ids.contains(id))
            .collect();
        for id in &unposted {
            faults.push(id_fault(MessageIdProblem::NotPosted { id: (*id).clone() }));
        }
        if unposted.is_empty() && segment.message_ids != *message_ids {
            faults.push(id_fault(MessageIdProblem::NotAsPosted));
        }
        for id in &segment.message_ids {
            if repeated_ids.contains(id.as_str()) {
                faults.push(id_fault(MessageIdProblem::Repeated { id: id.clone() }));
            }
        }

        // (8) Every segment's bytes in range.
        if segment.bytes == 0 || segment.bytes >= SEGMENT_BYTES_LIMIT {
            faults.push(NzbCheckFault::SegmentBytes {
                file: index,
                name: name(),
                part,
                bytes: segment.bytes,
            });
        }
    }

    // (11) Poster and groups present, and the groups the posted ones.
    let header_fault = |problem| NzbCheckFault::Header {
        file: index,
        name: name(),
        problem,
    };
    if file.poster.is_empty() {
        faults.push(header_fault(HeaderProblem::EmptyPoster));
    }
    if file.groups.is_empty() {
        faults.push(header_fault(HeaderProblem::NoGroups));
    } else if file.groups != manifest.groups {
        faults.push(header_fault(HeaderProblem::GroupsDiffer));
    }
}

// `N` of a subject ending in `(1/N)`, or in `(1/N) size` with the file's
// size in decimal after it.
fn subject_part_total(subject: &str) -> Option<u32> {
    let subject = subject.trim_end();
    let without_size = subject.trim_end_matches(|c: char| c.is_ascii_digit());
    let subject = match without_size.strip_suffix(' ') {
        Some(rest) if without_size.len() < subject.len() => rest,
        _ => subject,
    };
    let inside = subject.trim_end().strip_suffix(')')?;
    let open = inside.rfind('(')?;
    let (first, total) = inside[open + 1..].split_once('/')?;
    (first == "1").then_some(())?;
    total.parse().ok()
}

#[cfg(test)]
mod tests;
