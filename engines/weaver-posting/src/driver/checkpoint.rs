// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Checkpoints: when the ledger is saved, what a save carries, and what a
// save lets go. Saves run on a thread of their own, so no posting worker
// holds its connection while the sink writes. A part shipped under a new id,
// or shipped past its owner's mark, still waits until the sink has seen it.

use std::time::Duration;

use weaver_nntp::transfer::StableServerId;

use crate::resume::MAX_OWED_CHECKS;

use super::ledger::{FileState, Ledger, Post, State};
use super::{
    FileCheckpoint, MAX_SAVE_FAILURES, PartException, PostCheckpoint, PostJobError, PostResume,
    Run, SaveFault,
};
use crate::clock::Clock;

pub(super) struct SaveState {
    pub(super) enabled: bool,
    window: u64,
    interval: Duration,
    // A thread is handing a checkpoint to the sink.
    saving: bool,
    // Deliveries, ids or files the sink has not seen.
    pub(super) dirty: bool,
    // When the last checkpoint was taken.
    last: Duration,
    // Parts to post under a new id once the sink has seen it.
    pub(super) held: Vec<Post>,
    // Saves failed in a row. After a failure the next save waits for the
    // interval from the last try.
    failures: u32,
    // A switch of the lanes waits for a save of all it booked.
    pub(super) force: bool,
}

impl SaveState {
    pub(super) fn new(enabled: bool, resume: &PostResume<'_>, now: Duration) -> Self {
        Self {
            enabled,
            window: u64::from(resume.window.max(2)),
            interval: resume.interval,
            saving: false,
            dirty: false,
            last: now,
            held: Vec::new(),
            failures: 0,
            force: false,
        }
    }
}

impl FileState {
    // The file as a checkpoint holds it, with its mark at `mark`, counted
    // over its owner's parts.
    fn checkpoint(&self, mark: u64) -> FileCheckpoint {
        let Some(opened) = &self.opened else {
            return self.prior.clone().unwrap_or_else(FileCheckpoint::unopened);
        };
        let mut parts: Vec<u32> = self
            .attempts
            .keys()
            .chain(self.server_ids.keys())
            .copied()
            .collect();
        parts.sort_unstable();
        parts.dedup();
        let count = opened.parts.count();
        FileCheckpoint {
            delivered: opened.delivered.clone(),
            exceptions: parts
                .into_iter()
                .map(|part| PartException {
                    part,
                    attempt: self.attempt(part),
                    server_id: self.server_ids.get(&part).cloned(),
                })
                .collect(),
            first_accepted: self.first_accepted,
            mark: u32::try_from(mark.saturating_sub(opened.start))
                .unwrap_or(u32::MAX)
                .min(count),
            // Read again, or still as the run started from them.
            hashes: self
                .hashes
                .or_else(|| self.prior.as_ref().and_then(|prior| prior.hashes)),
            owed: {
                let mut owed: Vec<(u32, StableServerId)> = self
                    .owed
                    .iter()
                    .map(|(&part, &stable)| (part, stable))
                    .collect();
                owed.sort_unstable_by_key(|&(part, _)| part);
                owed
            },
        }
    }
}

impl State {
    pub(super) fn save_due(&self, now: Duration) -> bool {
        let save = &self.save;
        if save.enabled && !save.saving && self.stop.is_none() && save.force {
            return true;
        }
        save.enabled
            && !save.saving
            && self.stop.is_none()
            && (save.failures == 0 || now >= save.last.saturating_add(save.interval))
            && (!save.held.is_empty()
                // An owner still opening its files is saved for its read
                // ahead only once it has opened them all, or when its worker
                // waits at the mark: a save between two opens would cap the
                // mark at the parts opened so far.
                || self.owners.iter().any(|owner| {
                    owner.mark < owner.total
                        && (owner.blocked
                            || (owner.opened == owner.files.len()
                                && self.frontier(owner) + save.window / 2 >= owner.mark))
                })
                || (save.dirty && now >= save.last.saturating_add(save.interval)))
    }

    // When a save for deliveries alone, or the try after a failed save,
    // falls due, if one is waiting.
    fn save_deadline(&self) -> Option<Duration> {
        let save = &self.save;
        (save.enabled && (save.dirty || save.failures > 0) && !save.saving)
            .then(|| save.last.saturating_add(save.interval))
    }

    // A checkpoint for the sink, each owner's mark moved a window past its
    // next part in order; the marks; and the parts it lets go out under new
    // ids.
    fn take_checkpoint(&mut self, now: Duration) -> (PostCheckpoint, Vec<u64>, Vec<Post>) {
        let marks: Vec<u64> = self
            .owners
            .iter()
            .map(|owner| {
                (self.frontier(owner) + self.save.window)
                    .min(owner.total)
                    .max(owner.mark)
            })
            .collect();
        self.save.saving = true;
        self.save.force = false;
        self.save.dirty = false;
        self.save.last = now;
        // Owed checks past the bound are left out, in file and part order:
        // each is asked of any server on resume.
        let mut owed_left = MAX_OWED_CHECKS;
        let checkpoint = PostCheckpoint {
            staging: self.staging.clone(),
            files: self
                .files
                .iter()
                .map(|file| {
                    let mut checkpoint = file.checkpoint(marks[file.owner as usize]);
                    checkpoint.owed.truncate(owed_left);
                    owed_left -= checkpoint.owed.len();
                    checkpoint
                })
                .collect(),
            archive: self.archive.clone(),
        };
        (checkpoint, marks, std::mem::take(&mut self.save.held))
    }

    // A switch of the lanes asked for a save, and it is over, whether the
    // sink took it or not.
    pub(super) fn saved_for_switch(&self) -> bool {
        !self.save.force && !self.save.saving
    }

    // The sink has seen a checkpoint with `marks` and the tries of `held`.
    fn saved(&mut self, marks: &[u64], held: Vec<Post>) {
        self.save.saving = false;
        self.save.failures = 0;
        for (owner, &mark) in self.owners.iter_mut().zip(marks) {
            owner.blocked = false;
            owner.mark = owner.mark.max(mark);
        }
        for post in held.into_iter().rev() {
            self.send_again(post);
        }
    }

    // The sink could not save a checkpoint: nothing it held counts as seen.
    // The marks stay, `held` waits for the next save, and what the save
    // carried is still to be saved. Too many failures in a row stop the job.
    fn save_failed(&mut self, held: Vec<Post>, error: SaveFault) {
        let save = &mut self.save;
        save.saving = false;
        save.dirty = true;
        save.failures += 1;
        let later = std::mem::replace(&mut save.held, held);
        save.held.extend(later);
        if save.failures >= MAX_SAVE_FAILURES {
            self.stop_with(PostJobError::StateSaveFailed(error));
        }
    }
}

impl Ledger<'_> {
    // The job's saves, on a thread of their own.
    pub(super) fn save_thread<L, C: Clock>(&self, run: &Run<'_, L, C>) {
        let Some(sink) = run.resume.sink else {
            return;
        };
        let shared = &self.shared;
        let mut state = shared.lock();
        loop {
            if state.finished() || shared.halted() {
                return;
            }
            let now = run.clock.now();
            if state.save_due(now) {
                let (checkpoint, marks, held) = state.take_checkpoint(now);
                drop(state);
                let result = sink(checkpoint);
                state = shared.lock();
                match result {
                    Ok(()) => state.saved(&marks, held),
                    Err(error) => state.save_failed(held, error),
                }
                shared.woken.notify_all();
                continue;
            }
            let deadline = state.save_deadline();
            state = run.clock.wait(&shared.woken, state, deadline);
        }
    }
}
