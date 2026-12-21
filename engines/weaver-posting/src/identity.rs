// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The names and ids each article goes out under.
//
// Every derived byte comes from BLAKE3 keyed with the job seed over a
// purpose tag and the file, part and attempt it is for, so a resumed job
// derives the same values and no two purposes share output.
//
// | Level | Subject                          | yEnc name    | From       | Message-ID domain        |
// |-------|----------------------------------|--------------|------------|--------------------------|
// | None  | `[n/N] - "real" yEnc (p/P) S`    | real name    | configured | configured, else per job |
// | Names | `[n/N] - "derived" yEnc (p/P) S` | derived name | configured | configured, else per job |
// | Full  | 32 derived characters            | derived name | derived    | configured, else per article |
//
// `S` is the file's size in bytes. A subject's name has every `"` removed;
// the yEnc name keeps the name as it is. The NZB subject always carries the
// real name.

use std::fmt;

const LOWER: &[u8] = b"abcdefghijklmnopqrstuvwxyz";
const LOWER_ALNUM: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
const TLDS: [&str; 3] = ["com", "net", "org"];

const DERIVED_NAME_CHARS: usize = 20;
const FULL_SUBJECT_CHARS: usize = 32;
const DOMAIN_LETTERS: usize = 10;
const FROM_LOCAL_LETTERS: usize = 8;

// The job's secret: every derived name and id is a function of it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct JobSeed(pub [u8; 32]);

impl fmt::Debug for JobSeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JobSeed(..)")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Obfuscation {
    None,
    Names,
    Full,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityPlan {
    pub seed: JobSeed,
    pub obfuscation: Obfuscation,
    // The configured From, used at None and Names.
    pub from: String,
    // The configured Message-ID domain; derived when absent.
    pub domain: Option<String>,
}

// One file of the job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileRef<'a> {
    // 0-based.
    pub index: u32,
    pub total_files: u32,
    pub real_name: &'a str,
    pub parts: u32,
    // The file's size in bytes.
    pub file_size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArticleIdentity {
    // Without angle brackets.
    pub message_id: String,
    pub subject: String,
    pub yenc_name: String,
    pub from: String,
}

#[derive(Clone, Copy)]
enum Purpose {
    MessageId,
    JobDomain,
    ArticleDomain,
    FileName,
    Subject,
    FromLocal,
    FromDomain,
    JobFromLocal,
    JobFromDomain,
}

impl Purpose {
    fn tag(self) -> &'static [u8] {
        match self {
            Self::MessageId => b"message-id",
            Self::JobDomain => b"job-domain",
            Self::ArticleDomain => b"article-domain",
            Self::FileName => b"file-name",
            Self::Subject => b"subject",
            Self::FromLocal => b"from-local",
            Self::FromDomain => b"from-domain",
            Self::JobFromLocal => b"job-from-local",
            Self::JobFromDomain => b"job-from-domain",
        }
    }
}

impl IdentityPlan {
    // A From of the job's own, derived from `seed`: the same for every
    // article of the job and on every resume.
    pub fn random_from(seed: JobSeed) -> String {
        let plan = Self {
            seed,
            obfuscation: Obfuscation::None,
            from: String::new(),
            domain: None,
        };
        format!(
            "{}@{}",
            plan.derive_text(
                Purpose::JobFromLocal,
                Coordinates::JOB,
                LOWER,
                FROM_LOCAL_LETTERS
            ),
            plan.domain_for(Purpose::JobFromDomain, Coordinates::JOB)
        )
    }

    // The identity of 0-based part `part_index` of `file`, on its
    // `attempt`th try.
    pub fn article(&self, file: &FileRef, part_index: u32, attempt: u32) -> ArticleIdentity {
        let at = Coordinates {
            file: file.index,
            part: part_index,
            attempt,
        };
        let local = hex(&self.derive_bytes::<16>(Purpose::MessageId, at));
        let domain = match (&self.domain, self.obfuscation) {
            (Some(domain), _) => domain.clone(),
            (None, Obfuscation::Full) => self.domain_for(Purpose::ArticleDomain, at),
            (None, _) => self.domain_for(Purpose::JobDomain, Coordinates::JOB),
        };
        let message_id = format!("{local}@{domain}");
        match self.obfuscation {
            Obfuscation::None => ArticleIdentity {
                message_id,
                subject: subject(file, file.real_name, part_index + 1),
                yenc_name: file.real_name.to_owned(),
                from: self.from.clone(),
            },
            Obfuscation::Names => {
                let name = self.derived_name(file);
                ArticleIdentity {
                    message_id,
                    subject: subject(file, &name, part_index + 1),
                    yenc_name: name,
                    from: self.from.clone(),
                }
            }
            Obfuscation::Full => ArticleIdentity {
                message_id,
                subject: self.derive_text(Purpose::Subject, at, LOWER_ALNUM, FULL_SUBJECT_CHARS),
                yenc_name: self.derived_name(file),
                from: format!(
                    "{}@{}",
                    self.derive_text(Purpose::FromLocal, at, LOWER, FROM_LOCAL_LETTERS),
                    self.domain_for(Purpose::FromDomain, at)
                ),
            },
        }
    }

    // The subject the NZB records for `file`: always the real name.
    pub fn nzb_subject(&self, file: &FileRef) -> String {
        subject(file, file.real_name, 1)
    }

    // The file's derived name: 20 lowercase letters and digits.
    fn derived_name(&self, file: &FileRef) -> String {
        let at = Coordinates {
            file: file.index,
            ..Coordinates::JOB
        };
        self.derive_text(Purpose::FileName, at, LOWER_ALNUM, DERIVED_NAME_CHARS)
    }

    fn domain_for(&self, purpose: Purpose, at: Coordinates) -> String {
        let mut stream = self.stream(purpose, at);
        let name = draw(&mut stream, LOWER, DOMAIN_LETTERS);
        let tld = TLDS[draw_index(&mut stream, TLDS.len())];
        format!("{name}.{tld}")
    }

    fn derive_text(
        &self,
        purpose: Purpose,
        at: Coordinates,
        alphabet: &[u8],
        len: usize,
    ) -> String {
        draw(&mut self.stream(purpose, at), alphabet, len)
    }

    fn derive_bytes<const N: usize>(&self, purpose: Purpose, at: Coordinates) -> [u8; N] {
        let mut out = [0u8; N];
        self.stream(purpose, at).fill(&mut out);
        out
    }

    fn stream(&self, purpose: Purpose, at: Coordinates) -> ByteStream {
        let tag = purpose.tag();
        let mut hasher = blake3::Hasher::new_keyed(&self.seed.0);
        hasher.update(&[tag.len() as u8]);
        hasher.update(tag);
        hasher.update(&at.file.to_le_bytes());
        hasher.update(&at.part.to_le_bytes());
        hasher.update(&at.attempt.to_le_bytes());
        ByteStream {
            reader: hasher.finalize_xof(),
            buffer: [0; 64],
            used: 64,
        }
    }
}

#[derive(Clone, Copy)]
struct Coordinates {
    file: u32,
    part: u32,
    attempt: u32,
}

impl Coordinates {
    // For values derived once per job.
    const JOB: Self = Self {
        file: 0,
        part: 0,
        attempt: 0,
    };
}

struct ByteStream {
    reader: blake3::OutputReader,
    buffer: [u8; 64],
    used: usize,
}

impl ByteStream {
    fn next(&mut self) -> u8 {
        if self.used == self.buffer.len() {
            self.reader.fill(&mut self.buffer);
            self.used = 0;
        }
        let byte = self.buffer[self.used];
        self.used += 1;
        byte
    }

    fn fill(&mut self, out: &mut [u8]) {
        for byte in out {
            *byte = self.next();
        }
    }
}

// A uniform index below `n` (at most 256), by rejection.
fn draw_index(stream: &mut ByteStream, n: usize) -> usize {
    let limit = 256 - 256 % n;
    loop {
        let byte = usize::from(stream.next());
        if byte < limit {
            return byte % n;
        }
    }
}

fn draw(stream: &mut ByteStream, alphabet: &[u8], len: usize) -> String {
    (0..len)
        .map(|_| char::from(alphabet[draw_index(stream, alphabet.len())]))
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    out
}

// `[n/N] - "name" yEnc (p/P) size`, with `n` zero-padded to the width of
// `N`, `size` the file's bytes, and every `"` removed from the name so the
// quotes around it stay the only ones.
fn subject(file: &FileRef, name: &str, part: u32) -> String {
    let mut out = String::new();
    let _ = write_subject(&mut out, file, name, part);
    out
}

fn write_subject(out: &mut impl fmt::Write, file: &FileRef, name: &str, part: u32) -> fmt::Result {
    let width = decimal_digits(u64::from(file.total_files));
    write!(
        out,
        "[{:0width$}/{}] - \"",
        u64::from(file.index) + 1,
        file.total_files
    )?;
    for piece in name.split('"') {
        out.write_str(piece)?;
    }
    write!(out, "\" yEnc ({part}/{}) {}", file.parts, file.file_size)
}

// How many decimal digits `value` is written in.
fn decimal_digits(value: u64) -> usize {
    value.checked_ilog10().map_or(1, |log| log as usize + 1)
}

// A writer that keeps only how many bytes it was given.
struct Count(usize);

impl fmt::Write for Count {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.0 += text.len();
        Ok(())
    }
}

// A stand-in for a derived name: every derived name is this long, and a
// line's length depends on nothing else of it.
const DERIVED_NAME_SPAN: &str = "aaaaaaaaaaaaaaaaaaaa";
const _: () = assert!(DERIVED_NAME_SPAN.len() == DERIVED_NAME_CHARS);

// The widest lines any part of a file goes out under, measured without
// allocating: what the last part's Subject value is, in octets, and the
// yEnc name every part carries, or a name of the same length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WidestLines<'a> {
    pub subject_octets: usize,
    pub yenc_name: &'a str,
}

impl IdentityPlan {
    // The widest lines `file`'s parts take at this plan's level. Every
    // field of a Subject but the part number is the same on every part of
    // a file, and the part number is unpadded, so the last part's Subject
    // is the widest; the same holds for `=ybegin`, whose `part=` is the
    // only field that changes.
    pub fn widest_lines<'a>(&self, file: &FileRef<'a>) -> WidestLines<'a> {
        let mut count = Count(0);
        let yenc_name = match self.obfuscation {
            Obfuscation::None => {
                let _ = write_subject(&mut count, file, file.real_name, file.parts);
                file.real_name
            }
            Obfuscation::Names => {
                let _ = write_subject(&mut count, file, DERIVED_NAME_SPAN, file.parts);
                DERIVED_NAME_SPAN
            }
            Obfuscation::Full => {
                count.0 = FULL_SUBJECT_CHARS;
                DERIVED_NAME_SPAN
            }
        };
        WidestLines {
            subject_octets: count.0,
            yenc_name,
        }
    }
}

#[cfg(test)]
mod tests;
