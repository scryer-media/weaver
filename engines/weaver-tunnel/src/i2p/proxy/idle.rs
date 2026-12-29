// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The streams to sites that wait for a request, which spares the site's
//! next one an open. Each brought an answer that was read to its end. They
//! are few, wait for [`IDLE_FOR`] at most, and are closed with their pool.

use std::collections::VecDeque;
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::Place;
use crate::i2p::http::{Line, NoBody};

/// The most that wait at once.
pub(super) const MOST: usize = 32;
/// The most of them to one site.
pub(super) const MOST_OF_A_SITE: usize = 4;
/// The longest one waits.
pub(super) const IDLE_FOR: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(super) struct Idle(Mutex<Held>);

// Holds nothing, and runs nothing, while no stream waits.
#[derive(Default)]
struct Held {
    // By when they were last used, the longest ago first, which is by when
    // they are closed too. `MOST` bounds every walk of it.
    waiting: VecDeque<Waiting>,
    // Runs exactly while a stream waits.
    closer: Option<Closer>,
}

struct Waiting {
    place: Place,
    line: Line<NoBody>,
    until: Instant,
}

// The task that closes each stream at its time, ended when it is dropped.
struct Closer(JoinHandle<()>);

impl Drop for Closer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Held {
    // Close the streams whose time is over.
    fn close_due(&mut self) {
        let now = Instant::now();
        while self
            .waiting
            .pop_front_if(|waiting| waiting.until <= now)
            .is_some()
        {}
        self.settle();
    }

    // Give all back once nothing waits.
    fn settle(&mut self) {
        if self.waiting.is_empty() {
            *self = Self::default();
        }
    }
}

impl Idle {
    /// Have `line` wait for the next request to `place`. The one longest
    /// unused makes room for it, of the site's or of all.
    pub(super) fn put(self: &Arc<Self>, place: Place, line: Line<NoBody>) {
        if line.is_closed() {
            return;
        }
        let mut held = self.0.lock();
        held.waiting.retain(|waiting| !waiting.line.is_closed());
        let (mut of_site, mut oldest) = (0, None);
        for (at, waiting) in held.waiting.iter().enumerate() {
            if waiting.place == place {
                of_site += 1;
                oldest = oldest.or(Some(at));
            }
        }
        if of_site >= MOST_OF_A_SITE {
            oldest.and_then(|at| held.waiting.remove(at));
        } else if held.waiting.len() >= MOST {
            held.waiting.pop_front();
        }
        held.waiting.push_back(Waiting {
            place,
            line,
            until: Instant::now() + IDLE_FOR,
        });
        if held.closer.is_none() {
            held.closer = Some(Closer(tokio::spawn(close_in_time(Arc::downgrade(self)))));
        }
    }

    /// The stream to `place` used last, which takes a request now. Those found
    /// dead are closed. Dropped while it waits, it closes the one it holds.
    pub(super) async fn take(&self, place: &Place) -> Option<Line<NoBody>> {
        loop {
            let mut line = self.last_used(place)?;
            if line.ready().await.is_ok() {
                return Some(line);
            }
        }
    }

    fn last_used(&self, place: &Place) -> Option<Line<NoBody>> {
        let mut held = self.0.lock();
        held.close_due();
        let at = held
            .waiting
            .iter()
            .rposition(|waiting| waiting.place == *place)?;
        let taken = held.waiting.remove(at)?;
        held.settle();
        Some(taken.line)
    }

    // Close the streams whose time is over, and say when the next one's is.
    fn next_due(&self) -> Option<Instant> {
        let mut held = self.0.lock();
        held.close_due();
        held.waiting.front().map(|waiting| waiting.until)
    }

    #[cfg(test)]
    pub(super) fn places(&self) -> Vec<Place> {
        let held = self.0.lock();
        assert_eq!(held.closer.is_some(), !held.waiting.is_empty());
        held.waiting
            .iter()
            .map(|waiting| waiting.place.clone())
            .collect()
    }
}

// It holds nothing while it sleeps, so it may be ended at any time.
async fn close_in_time(idle: Weak<Idle>) {
    while let Some(due) = idle.upgrade().and_then(|idle| idle.next_due()) {
        tokio::time::sleep_until(due).await;
    }
}
