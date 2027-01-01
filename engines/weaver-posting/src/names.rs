// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The names of a job's entries, cleaned once when the plan is made, so every
// file that can be read can be posted. A name that needs no cleaning is kept
// byte for byte. Cleaned names are saved in the plan and never worked out
// again. A file is still read from where it is.
//
// A file has two names:
//
// - its set name: its path below the picked input, parts joined by `/`. It
//   names the file in the PAR2 and PAR3 sets and the 7z archive, which are
//   all that carry the folders.
// - its posted name: the set name's last part. It is in the file's article
//   subjects, its yEnc `name=` and its NZB entry.
//
// The rules, in order:
//
// a. Bytes that are not UTF-8: each run of them becomes `_`. Both names.
// b. Control characters (those an NZB cannot hold): each becomes `_`. Both
//    names.
// c. In direct mode with PAR3 only, set names, part by part: what `par3-rs`
//    refuses in a source name, by its own rule table. `\ : ? * " < > |` and
//    ASCII controls each become `_`, trailing spaces and dots are removed (a
//    part left empty becomes `_`), a Windows device name gets `_` in front,
//    and a part over 255 bytes is cut from its end, its extension kept. A
//    whole name over 4,096 bytes loses leading folders until it fits.
// d. In direct mode, posted names: when the widest Subject or `=ybegin` line
//    of any of a file's articles would pass 998 octets, the name is
//    shortened by the octets it is over. Bytes are cut from its end before
//    its extension (its last `.` and what follows, when that is at most 16
//    bytes and the dot is not its first byte), on a character boundary,
//    keeping its first character.
// e. Two set names now the same, or two posted names the same: the one
//    later in byte order of its set name as read gets ` (2)`, ` (3)` and so
//    on before its extension, the first no other entry has, held to (c) or
//    (d) again. Set names are unique among files and empty files, and
//    apart among empty folders; posted names among the posted files.
//    A file's set name that is a folder's (an empty folder's, or a folder
//    another entry sits in) is never its own: the file is renamed, and the
//    folder keeps its name. A posted name that is a recovery file's is
//    never a payload file's. Posted names are told apart as the posted
//    NZB's hash entries tell them apart, without spaces at their ends.
//
// In 7z mode only (a), (b) and (e) apply, and posted names are not posted.
// Under Names and Full obfuscation (d) measures the derived name that is
// posted, so it never shortens a name.

use std::collections::{HashMap, HashSet};
use std::fmt;

use par3_rs::paths::{MAX_COMPONENT_BYTES, MAX_PATH_BYTES, PathRule, validate_component};
use weaver_nntp::post_article::{
    MAX_HEADER_LINE_OCTETS, PostPart, header_line_octets, ybegin_line_octets,
};
use weaver_nzb::post_check::hash_name;

use crate::geometry::FileParts;
use crate::identity::{FileRef, IdentityPlan};
use crate::walk::Walked;

// The most renames a plan lists.
pub const MAX_LISTED_RENAMES: usize = 20;

// A listed name longer than this is cut in its middle, keeping its first
// `LISTED_HEAD_BYTES` and last `LISTED_TAIL_BYTES`.
pub const LISTED_HEAD_BYTES: usize = 80;
pub const LISTED_TAIL_BYTES: usize = 160;
// The longest name a rename lists: the head, "…" and the tail.
pub const MAX_LISTED_NAME_BYTES: usize = LISTED_HEAD_BYTES + "…".len() + LISTED_TAIL_BYTES;

// The longest extension a shortening keeps, its dot included.
const MAX_KEPT_EXTENSION_BYTES: usize = 16;

// Why a name was changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenameReason {
    NotUtf8,
    ControlCharacter,
    NotAllowedInPar3,
    TooLong,
    DuplicateAfterCleaning,
    // Its posted name is another file's in another folder.
    SameNameInAnotherFolder,
}

impl RenameReason {
    pub const ALL: [Self; 6] = [
        Self::NotUtf8,
        Self::ControlCharacter,
        Self::NotAllowedInPar3,
        Self::TooLong,
        Self::DuplicateAfterCleaning,
        Self::SameNameInAnotherFolder,
    ];

    // The stable code a caller decides on.
    pub const fn code(self) -> &'static str {
        match self {
            Self::NotUtf8 => "NOT_UTF8",
            Self::ControlCharacter => "CONTROL_CHARACTER",
            Self::NotAllowedInPar3 => "NOT_ALLOWED_IN_PAR3",
            Self::TooLong => "TOO_LONG",
            Self::DuplicateAfterCleaning => "DUPLICATE_AFTER_CLEANING",
            Self::SameNameInAnotherFolder => "SAME_NAME_IN_ANOTHER_FOLDER",
        }
    }

    const fn bit(self) -> u8 {
        1 << self as u8
    }
}

// Every reason a name was changed for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RenameReasons(u8);

impl RenameReasons {
    pub fn insert(&mut self, reason: RenameReason) {
        self.0 |= reason.bit();
    }

    pub fn contains(self, reason: RenameReason) -> bool {
        self.0 & reason.bit() != 0
    }

    pub fn is_empty(self) -> bool {
        self.0 == 0
    }

    // The reasons, in the order of `RenameReason::ALL`.
    pub fn iter(self) -> impl Iterator<Item = RenameReason> {
        RenameReason::ALL
            .into_iter()
            .filter(move |reason| self.contains(*reason))
    }

    pub fn bits(self) -> u8 {
        self.0
    }

    fn with(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    // The set `bits` saves, when it is not empty and every bit names a
    // reason.
    pub fn from_bits(bits: u8) -> Option<Self> {
        let all = RenameReason::ALL
            .iter()
            .fold(0, |all, reason| all | reason.bit());
        (bits != 0 && bits & !all == 0).then_some(Self(bits))
    }
}

// One entry whose names are not the ones it was read under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rename {
    // Its set name as read, bytes that are not UTF-8 shown as U+FFFD, cut
    // for display.
    pub from: String,
    // In direct mode, the name a file is posted under, cut for display;
    // `None` for an empty file or folder, and in 7z mode.
    pub to: Option<String>,
    // The name the recovery set or the archive carries, cut for display.
    pub set_name: String,
    pub reasons: RenameReasons,
}

impl fmt::Display for Rename {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.to {
            Some(to) => write!(f, "{:?} -> {:?} ({:?})", self.from, to, self.set_name),
            None => write!(f, "{:?} -> {:?}", self.from, self.set_name),
        }
    }
}

// The entries a plan names otherwise than they were read: the first
// `MAX_LISTED_RENAMES` in the plan's order, and how many there are. A file
// whose posted name is just its set name's last part is not one.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Renames {
    pub listed: Vec<Rename>,
    pub count: usize,
}

impl Renames {
    pub(crate) fn add(
        &mut self,
        raw: &[u8],
        to: Option<&str>,
        set_name: &str,
        reasons: RenameReasons,
    ) {
        if self.listed.len() < MAX_LISTED_RENAMES {
            self.listed.push(Rename {
                from: listed(&String::from_utf8_lossy(raw)),
                to: to.map(listed),
                set_name: listed(set_name),
                reasons,
            });
        }
        self.count += 1;
    }
}

// What the article lines of a direct-mode job are measured with.
#[derive(Clone, Copy)]
pub(crate) struct Lines<'a> {
    pub identity: &'a IdentityPlan,
    pub article_bytes: u64,
    pub line_length: usize,
    // Files the job posts: the payload and the recovery files.
    pub total_files: u32,
    // The recovery files' posted names.
    pub recovery: &'a [String],
}

// Which rules apply past (a) and (b).
#[derive(Clone, Copy)]
pub(crate) struct Rules<'a> {
    // (c): direct mode with PAR3.
    pub par3: bool,
    // (d), and posted names listed: direct mode.
    pub lines: Option<Lines<'a>>,
}

impl Rules<'_> {
    // (a), (b) and (e) only: the walk's own names, and 7z members.
    pub(crate) const BASIC: Rules<'static> = Rules {
        par3: false,
        lines: None,
    };
}

// The set names of entries read as `raws`, under (a), (b), with `par3` (c),
// and (e), and why each was changed. `raws` are in byte order, no two the
// same. With `folders`, the names are files': a name that is one of
// `folders`, or a folder of it or of another name, is held by that folder.
pub(crate) fn clean_names(
    raws: &[&[u8]],
    par3: bool,
    folders: Option<&[String]>,
) -> (Vec<String>, Vec<RenameReasons>) {
    let mut names = Vec::with_capacity(raws.len());
    let mut reasons = Vec::with_capacity(raws.len());
    for raw in raws {
        let mut why = RenameReasons::default();
        let mut parts = clean_parts(raw, par3, &mut why);
        plain_parts(&mut parts);
        names.push(parts.join("/"));
        reasons.push(why);
    }
    let mut held = HashSet::new();
    if let Some(folders) = folders {
        for name in names.iter().chain(folders) {
            held.extend(parents(name).map(str::to_owned));
        }
        held.extend(folders.iter().cloned());
    }
    let renamed = suffix_taken(&names, &held, as_is, |index, n| {
        let mut parts: Vec<String> = names[index].split('/').map(str::to_owned).collect();
        let last = parts.last_mut().expect("a name has a part");
        let keep = add_suffix(last, n);
        let mut why = reasons[index];
        if par3 {
            fix_par3(&mut parts, keep, &mut why);
        }
        plain_parts(&mut parts);
        (parts.join("/"), why)
    });
    for (index, name, why) in renamed {
        names[index] = name;
        reasons[index] = why.with(RenameReason::DuplicateAfterCleaning.into());
    }
    (names, reasons)
}

// The posted names of files read as `raws` (set names as read, in byte
// order, no two the same) of `sizes` bytes: each one's last part under (a),
// (b), with `lines` (d), and (e), and why each was changed.
pub(crate) fn posted_names(
    raws: &[&[u8]],
    sizes: &[u64],
    lines: Option<Lines<'_>>,
) -> (Vec<String>, Vec<RenameReasons>) {
    let held: HashSet<String> = lines
        .map(|lines| lines.recovery)
        .unwrap_or_default()
        .iter()
        .map(|name| hash_name(name).to_owned())
        .collect();
    let mut names = Vec::with_capacity(raws.len());
    let mut reasons = Vec::with_capacity(raws.len());
    for (raw, &size) in raws.iter().zip(sizes) {
        let mut why = RenameReasons::default();
        let mut name = clean_part(last_part(raw), &mut why);
        if let Some(lines) = lines {
            fit_lines(&mut name, 0, lines, size, &mut why);
        }
        plain_part(&mut name);
        names.push(name);
        reasons.push(why);
    }
    let renamed = suffix_taken(&names, &held, hash_name, |index, n| {
        let mut name = names[index].clone();
        let keep = add_suffix(&mut name, n);
        let mut why = reasons[index];
        if let Some(lines) = lines {
            fit_lines(&mut name, keep, lines, sizes[index], &mut why);
        }
        plain_part(&mut name);
        (name, why)
    });
    // A name the first file holds as read, in another folder, is the same
    // name; any other is one cleaning made the same, or a recovery file's.
    let mut holders: HashMap<&str, usize> = HashMap::with_capacity(names.len());
    for (index, name) in names.iter().enumerate() {
        holders.entry(hash_name(name)).or_insert(index);
    }
    let renamed: Vec<(usize, String, RenameReasons)> = renamed
        .into_iter()
        .map(|(index, name, why)| {
            let holder = holders[hash_name(&names[index])];
            let reason = if holder != index && last_part(raws[holder]) == last_part(raws[index]) {
                RenameReason::SameNameInAnotherFolder
            } else {
                RenameReason::DuplicateAfterCleaning
            };
            (index, name, why.with(reason.into()))
        })
        .collect();
    for (index, name, why) in renamed {
        names[index] = name;
        reasons[index] = why;
    }
    (names, reasons)
}

// (e) over `names`, each compared as `key` gives it: a name belongs to the
// first entry that has it, unless `held` (keys) holds it; each other one
// takes the first candidate `make(index, n)` that no entry and nothing held
// has, with n counting from 2 for a name's first duplicate and on from the
// previous duplicate's for each later one, so a name shared by many entries
// is not searched again from the start. The entries renamed, with their new
// names and reasons.
fn suffix_taken(
    names: &[String],
    held: &HashSet<String>,
    key: fn(&str) -> &str,
    mut make: impl FnMut(usize, u64) -> (String, RenameReasons),
) -> Vec<(usize, String, RenameReasons)> {
    let mut taken: HashSet<String> = names.iter().map(|name| key(name).to_owned()).collect();
    taken.extend(held.iter().cloned());
    let mut claimed: HashSet<&str> = HashSet::with_capacity(names.len());
    let mut next: HashMap<&str, u64> = HashMap::new();
    let mut renamed = Vec::new();
    for (index, name) in names.iter().enumerate() {
        let name = key(name);
        if !held.contains(name) && claimed.insert(name) {
            continue;
        }
        let cursor = next.entry(name).or_insert(2);
        let mut n = *cursor;
        let (free, why) = loop {
            let (candidate, why) = make(index, n);
            if !taken.contains(key(&candidate)) {
                break (candidate, why);
            }
            n += 1;
        };
        *cursor = n + 1;
        taken.insert(key(&free).to_owned());
        renamed.push((index, free, why));
    }
    renamed
}

fn as_is(name: &str) -> &str {
    name
}

// The folders `name` sits in: each of its leading parts, joined.
fn parents(name: &str) -> impl Iterator<Item = &str> {
    name.match_indices('/').map(move |(at, _)| &name[..at])
}

// ` (n)` added to `part` before its extension. The bytes at its end a
// shortening keeps: the suffix and the extension.
fn add_suffix(part: &mut String, n: u64) -> usize {
    let ext = extension(part).len();
    let suffix = format!(" ({n})");
    part.insert_str(part.len() - ext, &suffix);
    suffix.len() + ext
}

// The last part of a name as read.
fn last_part(raw: &[u8]) -> &[u8] {
    raw.rsplit(|byte| *byte == b'/').next().unwrap_or(raw)
}

impl From<RenameReason> for RenameReasons {
    fn from(reason: RenameReason) -> Self {
        Self(reason.bit())
    }
}

// Name every entry of `walked` from its set name as read, under `rules`:
// set names of files and empty files in one namespace, of empty folders in
// another, and posted names of files in a third. Each list is left in set
// name order, its read paths and names as read beside it. The renames are
// listed files first, then empty files, then empty folders.
pub(crate) fn name_walked(walked: &mut Walked, rules: Rules<'_>) -> Renames {
    let direct = rules.lines.is_some();
    let mut raw = std::mem::take(&mut walked.raw);
    raw.empty_dirs.sort_unstable();
    // Files and empty files, merged in byte order of their names as read:
    // (index into the files, or into the empty files past the files).
    let files = walked.files.len();
    let raw_of = |at: usize| -> &[u8] {
        if at < files {
            &raw.files[at]
        } else {
            &raw.empty_files[at - files]
        }
    };
    let mut order: Vec<usize> = (0..files + raw.empty_files.len()).collect();
    order.sort_unstable_by(|a, b| raw_of(*a).cmp(raw_of(*b)));
    let raws: Vec<&[u8]> = order.iter().map(|&at| raw_of(at)).collect();
    let dirs: Vec<&[u8]> = raw.empty_dirs.iter().map(Vec::as_slice).collect();
    let (dir_names, dir_reasons) = clean_names(&dirs, rules.par3, None);
    let (names, reasons) = clean_names(&raws, rules.par3, Some(&dir_names));
    let mut file_names = vec![(String::new(), RenameReasons::default()); files];
    let mut empty_names = vec![(String::new(), RenameReasons::default()); raw.empty_files.len()];
    for ((at, name), why) in order.iter().zip(names).zip(reasons) {
        if *at < files {
            file_names[*at] = (name, why);
        } else {
            empty_names[*at - files] = (name, why);
        }
    }
    let mut file_order: Vec<usize> = (0..files).collect();
    file_order.sort_unstable_by(|a, b| raw.files[*a].cmp(&raw.files[*b]));
    let raws: Vec<&[u8]> = file_order
        .iter()
        .map(|&at| raw.files[at].as_slice())
        .collect();
    let sizes: Vec<u64> = file_order.iter().map(|&at| walked.files[at].size).collect();
    let (posted, posted_reasons) = posted_names(&raws, &sizes, rules.lines);
    let mut file_posted = vec![(String::new(), RenameReasons::default()); files];
    for ((at, name), why) in file_order.iter().zip(posted).zip(posted_reasons) {
        file_posted[*at] = (name, why);
    }

    let mut renames = Renames::default();
    let mut named: Vec<_> = std::mem::take(&mut walked.files)
        .into_iter()
        .zip(raw.files)
        .zip(file_names.into_iter().zip(file_posted))
        .collect();
    named.sort_unstable_by(|a, b| (a.1).0.0.cmp(&(b.1).0.0));
    for ((mut file, raw), ((name, why), (posted, posted_why))) in named {
        // A posted name that is the set name's last part as read is not a
        // rename, and in 7z mode no posted name is.
        let posted_changed = direct && posted.as_bytes() != last_part(&raw);
        if name.as_bytes() != raw || posted_changed {
            let why = if posted_changed {
                why.with(posted_why)
            } else {
                why
            };
            renames.add(&raw, direct.then_some(posted.as_str()), &name, why);
        }
        file.name = name;
        file.posted = posted;
        walked.files.push(file);
        walked.raw.files.push(raw);
    }

    let mut named: Vec<_> = std::mem::take(&mut walked.empty_paths)
        .into_iter()
        .zip(raw.empty_files)
        .zip(empty_names)
        .collect();
    named.sort_unstable_by(|a, b| a.1.0.cmp(&b.1.0));
    walked.empty_files.clear();
    for ((path, raw), (name, why)) in named {
        if name.as_bytes() != raw {
            renames.add(&raw, None, &name, why);
        }
        walked.empty_files.push(name);
        walked.empty_paths.push(path);
        walked.raw.empty_files.push(raw);
    }

    let mut named: Vec<_> = raw
        .empty_dirs
        .into_iter()
        .zip(dir_names.into_iter().zip(dir_reasons))
        .collect();
    named.sort_unstable_by(|a, b| a.1.0.cmp(&b.1.0));
    walked.empty_dirs.clear();
    for (raw, (name, why)) in named {
        if name.as_bytes() != raw {
            renames.add(&raw, None, &name, why);
        }
        walked.empty_dirs.push(name);
        walked.raw.empty_dirs.push(raw);
    }
    renames
}

// No part left empty, `.` or `..` by a cut: such a part becomes `_`.
fn plain_parts(parts: &mut [String]) {
    parts.iter_mut().for_each(plain_part);
}

fn plain_part(part: &mut String) {
    if part.is_empty() || part == "." || part == ".." {
        *part = "_".to_owned();
    }
}

// (a), (b) and, with `par3`, (c), part by part.
fn clean_parts(raw: &[u8], par3: bool, why: &mut RenameReasons) -> Vec<String> {
    let mut parts: Vec<String> = raw
        .split(|byte| *byte == b'/')
        .map(|part| clean_part(part, why))
        .collect();
    if par3 {
        fix_par3(&mut parts, 0, why);
    }
    parts
}

// (a) and (b) over one part.
fn clean_part(raw: &[u8], why: &mut RenameReasons) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut after_invalid = false;
    for chunk in raw.utf8_chunks() {
        let valid = chunk.valid();
        if !valid.is_empty() {
            after_invalid = false;
        }
        for c in valid.chars() {
            if forbidden(c) {
                why.insert(RenameReason::ControlCharacter);
                out.push('_');
            } else {
                out.push(c);
            }
        }
        if !chunk.invalid().is_empty() {
            why.insert(RenameReason::NotUtf8);
            // A run of invalid bytes is one `_`.
            if !after_invalid {
                out.push('_');
            }
            after_invalid = true;
        }
    }
    out
}

// A character XML 1.0 cannot hold, or a control character.
pub(crate) fn forbidden(c: char) -> bool {
    c.is_control() || c == '\u{fffe}' || c == '\u{ffff}'
}

// (c): each part made one `par3-rs` takes, by its own table, the last
// part's final `keep` bytes kept through a shortening; then leading folders
// go while the name is past the longest path.
fn fix_par3(parts: &mut Vec<String>, keep: usize, why: &mut RenameReasons) {
    let count = parts.len();
    for (at, part) in parts.iter_mut().enumerate() {
        let keep = if at + 1 == count { keep } else { 0 };
        if fix_par3_part(part, keep) {
            why.insert(RenameReason::NotAllowedInPar3);
        }
    }
    while parts.len() > 1 && joined_len(parts) > MAX_PATH_BYTES {
        parts.remove(0);
        why.insert(RenameReason::NotAllowedInPar3);
    }
}

// One part made one `par3-rs` takes. Whether it changed.
fn fix_par3_part(part: &mut String, keep: usize) -> bool {
    let mut changed = false;
    // Each step answers the rule it meets, and none brings back one an
    // earlier step answered but a device name's `_` past 255 bytes, so a
    // part settles well inside this bound.
    for _ in 0..8 {
        let Err(violation) = validate_component(part) else {
            return changed;
        };
        changed = true;
        match violation.rule {
            PathRule::ComponentTooLong => {
                let over = part.len() - MAX_COMPONENT_BYTES;
                let tail = keep.max(extension(part).len());
                cut_end(part, tail, over);
            }
            PathRule::Backslash
            | PathRule::Colon
            | PathRule::ForbiddenCharacter
            | PathRule::Control => {
                *part = part
                    .chars()
                    .map(|c| {
                        if matches!(c, '\\' | ':' | '?' | '*' | '"' | '<' | '>' | '|')
                            || c.is_ascii_control()
                        {
                            '_'
                        } else {
                            c
                        }
                    })
                    .collect();
            }
            PathRule::TrailingSpaceOrDot => {
                let trimmed = part.trim_end_matches([' ', '.']).len();
                part.truncate(trimmed);
                if part.is_empty() {
                    part.push('_');
                }
            }
            PathRule::ReservedDevice => part.insert(0, '_'),
            // Empty, `.`, `..`, and any rule a later `par3-rs` adds.
            _ => *part = "_".to_owned(),
        }
    }
    if validate_component(part).is_err() {
        *part = "_".to_owned();
    }
    true
}

// (d): `name` shortened until every article line of a file of `size` bytes
// fits, its final `keep` bytes and extension kept. A name with nothing left
// to cut is left as it is: the article builder refuses the part.
fn fit_lines(name: &mut String, keep: usize, lines: Lines<'_>, size: u64, why: &mut RenameReasons) {
    loop {
        let over = lines_over(name, lines, size);
        if over == 0 {
            return;
        }
        why.insert(RenameReason::TooLong);
        let tail = keep.max(extension(name).len());
        if cuttable(name, true, keep) == 0 || cut_end(name, tail, over) == 0 {
            return;
        }
    }
}

// How many octets the widest line of a file named `name` is over 998.
fn lines_over(name: &str, lines: Lines<'_>, size: u64) -> usize {
    let file = posted_file(name, 0, lines.total_files, Some(size), lines.article_bytes);
    let (subject, ybegin) = widest_line_octets(lines.identity, &file, lines.line_length);
    subject.max(ybegin).saturating_sub(MAX_HEADER_LINE_OCTETS)
}

// The bytes of `part` a shortening may cut: all but its first character
// and, for the last part, its final `keep` bytes and extension.
fn cuttable(part: &str, last: bool, keep: usize) -> usize {
    let tail = if last {
        keep.max(extension(part).len())
    } else {
        0
    };
    let first = part.chars().next().map_or(0, char::len_utf8);
    part.len().saturating_sub(tail).saturating_sub(first)
}

// Remove at least `cut` bytes, ending on a character boundary, from `part`
// before its final `tail` bytes, keeping its first character. The bytes
// removed.
fn cut_end(part: &mut String, tail: usize, cut: usize) -> usize {
    let first = part.chars().next().map_or(0, char::len_utf8);
    let end = part.len() - tail.min(part.len());
    if end <= first {
        return 0;
    }
    let mut from = end.saturating_sub(cut).max(first);
    while !part.is_char_boundary(from) {
        from -= 1;
    }
    part.replace_range(from..end, "");
    end - from
}

// A part's extension: its last `.` and what follows, when the dot is not
// its first byte and the two are at most 16 bytes.
fn extension(part: &str) -> &str {
    match part.rfind('.') {
        Some(at) if at > 0 && part.len() - at <= MAX_KEPT_EXTENSION_BYTES => &part[at..],
        _ => "",
    }
}

fn joined_len(parts: &[String]) -> usize {
    parts.iter().map(String::len).sum::<usize>() + parts.len().saturating_sub(1)
}

// A posted file as the subject counter shows it.
pub(crate) fn posted_file(
    name: &str,
    index: u32,
    total_files: u32,
    size: Option<u64>,
    article_bytes: u64,
) -> FileRef<'_> {
    let (file_size, parts) = match size {
        Some(size) => (
            size,
            FileParts::new(size, article_bytes).map_or(u32::MAX, |parts| parts.count()),
        ),
        None => (u64::MAX, u32::MAX),
    };
    FileRef {
        index,
        total_files,
        real_name: name,
        parts,
        file_size,
    }
}

// The widest `Subject:` header line and the widest `=ybegin` line any part
// of `file` takes under `identity`, measured by the code that writes them.
pub(crate) fn widest_line_octets(
    identity: &IdentityPlan,
    file: &FileRef,
    line_length: usize,
) -> (usize, usize) {
    let widest = identity.widest_lines(file);
    let subject = header_line_octets("Subject", widest.subject_octets);
    let ybegin = ybegin_line_octets(&PostPart {
        name: widest.yenc_name,
        file_size: file.file_size,
        part: file.parts,
        total_parts: file.parts,
        begin: 0,
        line_length,
        file_crc32: None,
    });
    (subject, ybegin)
}

// Whether every part of `file` passes the article builder's line bounds.
#[cfg(test)]
pub(crate) fn lines_fit(identity: &IdentityPlan, file: &FileRef, line_length: usize) -> bool {
    let (subject, ybegin) = widest_line_octets(identity, file, line_length);
    subject <= MAX_HEADER_LINE_OCTETS && ybegin <= MAX_HEADER_LINE_OCTETS
}

// `name` as a rename lists it: whole, or its head and tail around "…".
pub(crate) fn listed(name: &str) -> String {
    if name.len() <= LISTED_HEAD_BYTES + LISTED_TAIL_BYTES {
        return name.to_owned();
    }
    let mut head = LISTED_HEAD_BYTES;
    while !name.is_char_boundary(head) {
        head -= 1;
    }
    let mut tail = name.len() - LISTED_TAIL_BYTES;
    while !name.is_char_boundary(tail) {
        tail += 1;
    }
    format!("{}…{}", &name[..head], &name[tail..])
}

#[cfg(test)]
mod tests;
