// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Parts that arrive once, in order, from a producer, and cannot be read
// again: each part's raw bytes are held from its arrival until it has
// passed (delivered, with its hashes recorded). A part is held in the
// posting buffer when the buffer has room, and otherwise in a scratch file
// in the job's staging folder. Scratch files are written in order and never
// rewritten, each up to a fixed size, and a file is deleted whole once every
// part in it has passed, oldest first.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{Post, ScratchPlan, read_at};

const SCRATCH_PREFIX: &str = "posting-scratch-";
const SCRATCH_SUFFIX: &str = ".roll";

// Where a held part's raw bytes are.
#[derive(Clone)]
pub(super) enum Held {
    Memory(Arc<Vec<u8>>),
    Scratch {
        roll_id: u64,
        roll: Arc<File>,
        // Where the part starts in the scratch file.
        offset: u64,
    },
}

// Room taken in a scratch file for one part.
pub(super) struct ScratchSpan {
    pub(super) roll_id: u64,
    pub(super) roll: Arc<File>,
    pub(super) offset: u64,
}

struct Roll {
    id: u64,
    path: PathBuf,
    file: Arc<File>,
    // Bytes taken in it.
    len: u64,
    // Parts in it that have not passed.
    live: u32,
    // No part is added to it any more.
    closed: bool,
}

#[derive(Default)]
pub(super) struct Streams {
    // By file: for a streamed file, how many of its parts have arrived.
    arrived: Vec<Option<u32>>,
    // Held parts by their place in the job, counted file by file.
    held: HashMap<u64, Held>,
    // Parts to post or read that have not arrived, by their place.
    waiting: BTreeMap<u64, Post>,
    // Scratch files in use, oldest first.
    rolls: VecDeque<Roll>,
    next_roll: u64,
    // Raw bytes held in the posting buffer.
    pub(super) held_bytes: u64,
    // Bytes in scratch files not yet deleted.
    pub(super) scratch_bytes: u64,
    // Buffer bytes of passed parts not yet given back to the buffer.
    freed: u64,
    // Some file of the job is streamed.
    pub(super) any: bool,
}

impl Streams {
    pub(super) fn new(streamed: &[bool]) -> Self {
        Self {
            arrived: streamed.iter().map(|&on| on.then_some(0)).collect(),
            any: streamed.iter().any(|&on| on),
            ..Self::default()
        }
    }

    pub(super) fn streamed(&self, file: u32) -> bool {
        matches!(self.arrived.get(file as usize), Some(Some(_)))
    }

    // Whether the part can be read now: a file read again from disk always
    // can; a streamed part once it has arrived.
    pub(super) fn available(&self, file: u32, part: u32) -> bool {
        match self.arrived.get(file as usize) {
            Some(Some(arrived)) => part < *arrived,
            _ => true,
        }
    }

    pub(super) fn get(&self, ordinal: u64) -> Option<Held> {
        self.held.get(&ordinal).cloned()
    }

    // `post` waits for its part to arrive.
    pub(super) fn wait(&mut self, ordinal: u64, post: Post) {
        self.waiting.insert(ordinal, post);
    }

    // The next part of streamed file `file` has arrived. Returns the post
    // that waited for it.
    pub(super) fn arrive(&mut self, file: u32, ordinal: u64, held: Held) -> Option<Post> {
        if let Some(Some(arrived)) = self.arrived.get_mut(file as usize) {
            *arrived += 1;
        }
        if let Held::Memory(bytes) = &held {
            self.held_bytes += bytes.len() as u64;
        }
        self.held.insert(ordinal, held);
        self.waiting.remove(&ordinal)
    }

    // The part at `ordinal` has passed: its bytes are let go.
    pub(super) fn release(&mut self, ordinal: u64) -> std::io::Result<()> {
        match self.held.remove(&ordinal) {
            Some(Held::Memory(bytes)) => {
                let len = bytes.len() as u64;
                self.held_bytes -= len;
                self.freed += len;
                Ok(())
            }
            Some(Held::Scratch { roll_id, .. }) => {
                if let Some(front) = self.rolls.front().map(|roll| roll.id)
                    && let Some(roll) = self.rolls.get_mut((roll_id - front) as usize)
                {
                    roll.live -= 1;
                }
                self.sweep()
            }
            None => Ok(()),
        }
    }

    // Buffer bytes to give back, taken once.
    pub(super) fn take_freed(&mut self) -> u64 {
        std::mem::take(&mut self.freed)
    }

    // Room for a part of `len` bytes in a scratch file: in the newest when
    // it fits there, else in a new file when the plan's booking has room for
    // one more. `None` when it does not.
    pub(super) fn place_scratch(
        &mut self,
        len: u64,
        plan: &ScratchPlan<'_>,
    ) -> std::io::Result<Option<ScratchSpan>> {
        if let Some(back) = self.rolls.back_mut()
            && !back.closed
        {
            if back.len + len <= plan.roll_bytes {
                let offset = back.len;
                back.len += len;
                back.live += 1;
                self.scratch_bytes += len;
                return Ok(Some(ScratchSpan {
                    roll_id: back.id,
                    roll: Arc::clone(&back.file),
                    offset,
                }));
            }
            back.closed = true;
            self.sweep()?;
        }
        let in_use = self.rolls.len() as u64 + 1;
        if in_use.saturating_mul(plan.roll_bytes) > plan.booked_bytes {
            return Ok(None);
        }
        let id = self.next_roll;
        let path = plan.dir.join(scratch_name(id));
        // On the job's list before its first byte.
        if let Some(made) = plan.made {
            made(&path);
        }
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        self.next_roll += 1;
        self.rolls.push_back(Roll {
            id,
            path,
            file: Arc::new(file),
            len,
            live: 1,
            closed: false,
        });
        self.scratch_bytes += len;
        let back = self.rolls.back().expect("pushed above");
        Ok(Some(ScratchSpan {
            roll_id: id,
            roll: Arc::clone(&back.file),
            offset: 0,
        }))
    }

    // Every part has arrived: the newest scratch file takes no more.
    pub(super) fn finish(&mut self) -> std::io::Result<()> {
        if let Some(back) = self.rolls.back_mut() {
            back.closed = true;
        }
        self.sweep()
    }

    // Delete every scratch file and let every held part go.
    pub(super) fn clear(&mut self) -> std::io::Result<()> {
        self.held.clear();
        self.waiting.clear();
        self.held_bytes = 0;
        self.scratch_bytes = 0;
        remove_all(self.rolls.drain(..).map(|roll| roll.path))
    }

    // Delete the oldest scratch files while every part in them has passed.
    fn sweep(&mut self) -> std::io::Result<()> {
        let mut gone = Vec::new();
        while self
            .rolls
            .front()
            .is_some_and(|roll| roll.closed && roll.live == 0)
        {
            let roll = self.rolls.pop_front().expect("checked above");
            self.scratch_bytes -= roll.len;
            gone.push(roll.path);
        }
        remove_all(gone.into_iter())
    }
}

fn scratch_name(id: u64) -> String {
    format!("{SCRATCH_PREFIX}{id}{SCRATCH_SUFFIX}")
}

// Whether `name` is one this layer writes.
fn is_scratch_name(name: &str) -> bool {
    name.strip_prefix(SCRATCH_PREFIX)
        .and_then(|rest| rest.strip_suffix(SCRATCH_SUFFIX))
        .is_some_and(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()))
}

// Delete scratch files a run that ended without its clean-up left in `dir`,
// by the names this layer writes and no other.
pub(super) fn clear_leftovers(dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    let mut leftovers = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name().to_str().is_some_and(is_scratch_name) && entry.file_type()?.is_file() {
            leftovers.push(entry.path());
        }
    }
    remove_all(leftovers.into_iter())
}

fn remove_all(paths: impl Iterator<Item = PathBuf>) -> std::io::Result<()> {
    let mut first = None;
    for path in paths {
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                first.get_or_insert(error);
            }
        }
    }
    first.map_or(Ok(()), Err)
}

// Where an article's raw bytes are read from.
pub(super) enum PartReader<'r> {
    // The file itself, at the part's offsets.
    File(&'r File),
    // The part's bytes, held in the buffer.
    Memory(&'r [u8]),
    // A scratch file, the part starting at the offset.
    Scratch(&'r File, u64),
}

impl PartReader<'_> {
    // Fill `buf` with the file's bytes at `at`, in a part starting at
    // `start`.
    pub(super) fn read(&self, buf: &mut [u8], at: u64, start: u64) -> std::io::Result<()> {
        match self {
            PartReader::File(file) => read_at(file, buf, at),
            PartReader::Memory(bytes) => {
                let from = usize::try_from(at - start).unwrap_or(usize::MAX);
                let Some(held) = from
                    .checked_add(buf.len())
                    .and_then(|end| bytes.get(from..end))
                else {
                    return Err(ErrorKind::UnexpectedEof.into());
                };
                buf.copy_from_slice(held);
                Ok(())
            }
            PartReader::Scratch(file, offset) => read_at(file, buf, offset + (at - start)),
        }
    }
}

// Write all of `buf` to `file` at `offset`, without moving a shared
// position.
#[cfg(unix)]
pub(super) fn write_at(file: &File, buf: &[u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, buf, offset)
}

#[cfg(windows)]
pub(super) fn write_at(file: &File, mut buf: &[u8], mut offset: u64) -> std::io::Result<()> {
    while !buf.is_empty() {
        match std::os::windows::fs::FileExt::seek_write(file, buf, offset) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(written) => {
                buf = &buf[written..];
                offset += written as u64;
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_names_this_layer_writes_are_its_own() {
        assert!(is_scratch_name(&scratch_name(0)));
        assert!(is_scratch_name(&scratch_name(12)));
        for other in [
            "posting-scratch-.roll",
            "posting-scratch-1a.roll",
            "posting-scratch-1.roll.bak",
            "archive.7z",
            "set.par2",
        ] {
            assert!(!is_scratch_name(other), "{other}");
        }
    }
}
