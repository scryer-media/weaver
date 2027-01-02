// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One run of the zip engine. The zip library reads the directory first, at
// the set's tail, so the run's first reads wait for the tail to land, where
// the last volume's declared length puts it; it then walks the entries in
// directory order, each decoded straight into the sink with its CRC checked
// as it goes. Reads wait for bytes still on their way, so the run inflates
// as the download brings each entry, never ahead of it. A verdict waits for
// the volumes to close, as the lengths it rests on are final only then;
// an ask for a password does not.
//
// Each member is ruled on alone: one that fails is retracted, and the walk
// goes on to the next. A member that bytes nothing will bring cross fails,
// and its owner says why the archive is short.

use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use ::zip::read::ZipReadOptions;
use ::zip::result::ZipError;
use bytes::Bytes;
use weaver_graph::{Emit, Extraction, MemberId, Provenance, Sink, Volumes};

use super::image::{Image, Unopened};
use crate::engine::Joined;
use crate::verdict;
use crate::zip::records::{self, Shape};

pub(super) struct Run {
    password: Option<String>,
}

// Bytes a member's output gathers before the sink hears them. The zip
// library's readers hand back a few kilobytes at a time; each piece the sink
// hears costs a message, a write and the bookkeeping behind both, so pieces
// are gathered into a quarter megabyte first, at the cost of one copy.
pub(super) const EMIT_BYTES: usize = 256 * 1024;

impl Run {
    pub(super) fn new(password: Option<String>) -> Self {
        Self { password }
    }
}

impl Extraction for Run {
    fn run(
        self: Box<Self>,
        volumes: Arc<dyn Volumes>,
        sink: &mut Sink<'_>,
        budget: weaver_graph::Budget,
    ) {
        let joined = Joined::member_by_member(volumes);
        let failed = joined.failure();
        let image = match Image::open(joined.clone(), &budget) {
            Ok(image) => image,
            Err(Unopened::Refused(why)) if !failed.load(Ordering::Acquire) => {
                sink(Emit::Refuse(why));
                return;
            }
            Err(_) => return,
        };
        let disks = image.disks();
        let mut walk = Walk {
            sink,
            joined,
            next: 0,
            open: None,
        };
        // `None`: the owner stopped the run, so it already knows why.
        let Err(Some((error, verdict))) = walk.all(image, self.password.as_deref()) else {
            return;
        };
        // An owner that failed a read already knows why too, as it does
        // when a volume closed at another length than the run read.
        if failed.load(Ordering::Acquire) {
            return;
        }
        // An ask for a password rests on no volume's length, and the tree
        // rules on it only once the job is quiet, so it is said at once: the
        // run the offer starts then decrypts alongside the download.
        if verdict != Emit::NeedsPassword && !disks.settled() {
            return;
        }
        // A member left open was built on bytes the run cannot vouch for.
        if let Some(open) = walk.open.take()
            && !(walk.sink)(Emit::Retract(open))
        {
            return;
        }
        if (walk.sink)(Emit::Failed(verdict::failed(&error))) {
            (walk.sink)(verdict);
        }
    }
}

// How a walk ends early: `None` when the owner stopped it, so it already
// knows why, or the error's text and what it means.
type Ended = Option<(String, Emit)>;

struct Walk<'s, 'a> {
    sink: &'s mut Sink<'a>,
    joined: Joined,
    // The id the next member announced gets: members are numbered in the
    // order the walk meets them, so every run of the same set numbers them
    // alike.
    next: u32,
    open: Option<MemberId>,
}

impl Walk<'_, '_> {
    // A walk that fails ends on the error's text and what it means.
    fn all(&mut self, image: Image, password: Option<&str>) -> Result<(), Ended> {
        let zip = |error: ZipError| Some((error.to_string(), verdict::zip(&error)));
        let archive = image.archive().map_err(zip)?;
        let directory = archive.metadata();
        if directory.has_duplicate_names() {
            return Err(Some((
                "the zip's directory names a member twice".to_owned(),
                Emit::Refuse(weaver_graph::Why::InvalidArchive),
            )));
        }
        let mut image = archive.into_inner();
        // The first member that failed on bytes the run read, which the run
        // ends on once every member is ruled on.
        let mut damaged = None;
        for index in 0..directory.len() {
            let losses = self.joined.losses();
            let Err(Some((error, verdict))) = self.member(&directory, index, &mut image, password)
            else {
                continue;
            };
            // Bytes nothing will bring failed it: its owner, who knows they
            // were lost, says why the archive is short.
            let lost = self.joined.losses() != losses;
            // The owner failed a read, or the member's failure is no damage:
            // the walk ends on it.
            let damage = verdict == Emit::Refuse(weaver_graph::Why::Unrepairable);
            if self.joined.failed() || !(lost || damage) {
                return Err(Some((error, verdict)));
            }
            if let Some(open) = self.open.take() {
                self.say(Emit::Retract(open))?;
            }
            match lost || damaged.is_some() {
                true => self.say(Emit::Failed(verdict::failed(&error)))?,
                false => damaged = Some((error, verdict)),
            }
        }
        damaged.map_or(Ok(()), |damaged| Err(Some(damaged)))
    }

    // One member, read whole into the sink and closed, or the error it
    // failed on.
    fn member(
        &mut self,
        directory: &::zip::read::ZipArchiveMetadata,
        index: usize,
        image: &mut Image,
        password: Option<&str>,
    ) -> Result<(), Ended> {
        let zip = |error: ZipError| Some((error.to_string(), verdict::zip(&error)));
        let entry = directory.entry(index).map_err(zip)?;
        image.check_header(&entry).map_err(zip)?;
        // The directory bounds the read and the decoded output. A stale
        // local size does not discard a member whose CRC still checks.
        let options = ZipReadOptions::new().password(password.map(str::as_bytes));
        let mut file = entry.with_reader(image, options).map_err(zip)?;
        let name = file.name().map_err(zip)?.into_owned();
        // A directory is a member with nothing in it, named as the store
        // names it. Links and devices are not file bodies, so none is a
        // member and the files around them stand.
        let shape = records::shape(&name, file.unix_mode());
        let length = match shape {
            Shape::File => file.size(),
            Shape::Directory => 0,
            Shape::Other => return Ok(()),
        };
        let name = records::member_name(name, shape);
        let member = MemberId(self.next);
        self.next += 1;
        self.say(Emit::Member {
            member,
            name,
            length: Some(length),
        })?;
        self.open = Some(member);
        let encrypted = file.encrypted();
        // The zip library checks a plain member's bytes against the CRC32
        // its directory states as they are read, and fails the read that
        // reaches their end on a mismatch: a member read whole is said
        // checked, before its close, and its own check hashes nothing.
        let checked = (shape == Shape::File && !encrypted).then(|| file.crc32());
        let out = Out {
            sink: &mut *self.sink,
            member,
            offset: 0,
            stopped: false,
        };
        let mut out = io::BufWriter::with_capacity(EMIT_BYTES, out);
        let copied = io::copy(&mut file, &mut out).and_then(|_| out.flush());
        // What is still gathered when the copy failed is not said.
        let (out, _) = out.into_parts();
        if out.stopped {
            return Err(None);
        }
        copied.map_err(|error| Some((error.to_string(), verdict::zip_read(&error, encrypted))))?;
        self.open = None;
        if let Some(crc32) = checked {
            self.say(Emit::Checked { member, crc32 })?;
        }
        self.say(Emit::MemberClosed(member))?;
        Ok(())
    }

    fn say(&mut self, emit: Emit) -> Result<(), Ended> {
        (self.sink)(emit).ok_or(None)
    }
}

// Why the output takes no more bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum OutFault {
    #[error("the owner stopped the run")]
    Stopped,
}

// The decoder's output, handed to the sink as it is written.
struct Out<'s, 'a> {
    sink: &'s mut Sink<'a>,
    member: MemberId,
    offset: u64,
    stopped: bool,
}

impl Write for Out<'_, '_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let heard = (self.sink)(Emit::Bytes {
            member: self.member,
            offset: self.offset,
            bytes: Bytes::copy_from_slice(bytes).into(),
            provenance: Provenance::Fresh,
        });
        if !heard {
            self.stopped = true;
            return Err(io::Error::other(OutFault::Stopped));
        }
        self.offset += bytes.len() as u64;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
