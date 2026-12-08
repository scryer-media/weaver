// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The instance's posting memory: one budget every posting lane reserves its
// scratch from before allocating it. A lane that does not fit waits until
// another lane gives its reservation back.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("{asked} bytes is more than the whole posting buffer of {budget} bytes")]
pub struct OverBudget {
    pub asked: u64,
    pub budget: u64,
}

pub struct PostingBuffer {
    budget: u64,
    used: Mutex<u64>,
    freed: Condvar,
    high_water: AtomicU64,
}

impl PostingBuffer {
    pub fn new(bytes: u64) -> Self {
        Self {
            budget: bytes,
            used: Mutex::new(0),
            freed: Condvar::new(),
            high_water: AtomicU64::new(0),
        }
    }

    pub fn budget(&self) -> u64 {
        self.budget
    }

    // The most bytes ever reserved at once.
    pub fn high_water(&self) -> u64 {
        self.high_water.load(Ordering::Acquire)
    }

    // The bytes reserved now.
    pub fn in_use(&self) -> u64 {
        *self.used()
    }

    // Reserve `bytes`, waiting until they fit. Refused when they could never
    // fit.
    pub fn reserve(&self, bytes: u64) -> Result<Reservation<'_>, OverBudget> {
        if bytes > self.budget {
            return Err(OverBudget {
                asked: bytes,
                budget: self.budget,
            });
        }
        let mut used = self.used();
        while *used + bytes > self.budget {
            used = self
                .freed
                .wait(used)
                .unwrap_or_else(PoisonError::into_inner);
        }
        *used += bytes;
        self.high_water.fetch_max(*used, Ordering::AcqRel);
        Ok(Reservation {
            buffer: self,
            bytes,
        })
    }

    fn used(&self) -> MutexGuard<'_, u64> {
        self.used.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

// Bytes reserved from a [`PostingBuffer`], given back when dropped.
pub struct Reservation<'a> {
    buffer: &'a PostingBuffer,
    bytes: u64,
}

impl Reservation<'_> {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    // Take `bytes` more if they fit now. Never waits.
    pub fn try_grow(&mut self, bytes: u64) -> bool {
        let mut used = self.buffer.used();
        if *used + bytes > self.buffer.budget {
            return false;
        }
        *used += bytes;
        self.buffer.high_water.fetch_max(*used, Ordering::AcqRel);
        self.bytes += bytes;
        true
    }

    // Give back `bytes` of the reservation, at most what it holds.
    pub fn shrink(&mut self, bytes: u64) {
        let bytes = bytes.min(self.bytes);
        if bytes == 0 {
            return;
        }
        *self.buffer.used() -= bytes;
        self.bytes -= bytes;
        self.buffer.freed.notify_all();
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        *self.buffer.used() -= self.bytes;
        self.buffer.freed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reservation_waits_for_room_and_gives_it_back() {
        let buffer = PostingBuffer::new(100);
        assert_eq!(
            buffer.reserve(101).err(),
            Some(OverBudget {
                asked: 101,
                budget: 100
            })
        );
        let first = buffer.reserve(60).unwrap();
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| buffer.reserve(50).unwrap().bytes());
            drop(first);
            assert_eq!(waiting.join().unwrap(), 50);
        });
        assert_eq!(buffer.in_use(), 0);
        assert!(buffer.high_water() <= 100);
        assert!(buffer.high_water() >= 50);
    }

    #[test]
    fn a_reservation_grows_only_by_what_is_free_now() {
        let buffer = PostingBuffer::new(100);
        let other = buffer.reserve(30).unwrap();
        let mut reservation = buffer.reserve(30).unwrap();
        assert!(reservation.try_grow(30));
        assert!(!reservation.try_grow(30));
        assert_eq!(reservation.bytes(), 60);
        assert_eq!(buffer.in_use(), 90);
        assert_eq!(buffer.high_water(), 90);
        drop((other, reservation));
        assert_eq!(buffer.in_use(), 0);
    }

    #[test]
    fn a_reservation_gives_back_part_of_itself() {
        let buffer = PostingBuffer::new(100);
        let mut reservation = buffer.reserve(0).unwrap();
        assert!(reservation.try_grow(70));
        reservation.shrink(30);
        assert_eq!(reservation.bytes(), 40);
        assert_eq!(buffer.in_use(), 40);
        reservation.shrink(100);
        assert_eq!(reservation.bytes(), 0);
        assert_eq!(buffer.in_use(), 0);
        assert_eq!(buffer.high_water(), 70);
    }
}
