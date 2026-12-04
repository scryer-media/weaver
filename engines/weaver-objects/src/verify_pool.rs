// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How many workers a verification spreads over, and the pool that holds
// them when the pool a repair runs inside is wider than its grant admits.
//
// Each worker stages its own reads. Their staging together takes at most a
// quarter of the repair's grant: the verification keeps slices for the
// repair in half of it and holds what it reads in the rest. PAR2 and PAR3
// size their workers by the same rule, each by what one of its workers
// stages, so a small grant narrows both the same way rather than dropping
// either to one thread.

use std::sync::{Arc, Mutex, PoisonError};

// The workers whose staging, `staged` bytes each, fits in `room`: at least
// one, and no more than `width`.
pub(crate) fn workers(room: u64, staged: u64, width: usize) -> usize {
    let fit = usize::try_from(room / staged.max(1)).unwrap_or(usize::MAX);
    fit.clamp(1, width.max(1))
}

// The width of the pool this runs inside: one outside any pool, where a
// repair runs on its caller's thread alone.
pub(crate) fn width() -> usize {
    if rayon::current_thread_index().is_some() {
        rayon::current_num_threads()
    } else {
        1
    }
}

// A job's pool for verifications narrower than the pool its repairs run
// inside, built the first time one needs it and kept for the job's later
// repairs: a new pool is built only when a later one needs another width.
#[derive(Default)]
pub(crate) struct Narrow(Mutex<Option<Arc<rayon::ThreadPool>>>);

impl Narrow {
    // `work` run on `workers` threads: on the pool this runs inside when it
    // is that wide, otherwise on this job's pool of that width. `None` when
    // no such pool could be built.
    pub(crate) fn install<R: Send>(
        &self,
        workers: usize,
        work: impl FnOnce() -> R + Send,
    ) -> Option<R> {
        if width() == workers {
            return Some(work());
        }
        let pool = {
            let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            match held.as_ref() {
                Some(pool) if pool.current_num_threads() == workers => Arc::clone(pool),
                _ => {
                    let pool = rayon::ThreadPoolBuilder::new()
                        .num_threads(workers)
                        .thread_name(|index| format!("weaver-verify-{index}"))
                        .build()
                        .ok()?;
                    #[cfg(test)]
                    BUILT.with(|built| built.set(built.get() + 1));
                    Arc::clone(held.insert(Arc::new(pool)))
                }
            }
        };
        Some(pool.install(work))
    }
}

// Pools built, on the thread that asked for them.
#[cfg(test)]
thread_local! {
    pub(crate) static BUILT: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    // The repair grant of each hardware profile's cap, and the default
    // repair pool on an 18-thread host.
    const TIERS: [u64; 3] = [128 * MIB, 512 * MIB, 1024 * MIB];
    const WIDTH: usize = 17;

    #[test]
    fn each_tier_takes_the_workers_its_quarter_stages() {
        // PAR2's verify workers stage 16 MiB each where no slice is attested.
        let par2: Vec<usize> = TIERS
            .iter()
            .map(|grant| workers(grant / 4, 16 * MIB, WIDTH))
            .collect();
        assert_eq!(par2, [2, 8, 16]);
        // PAR3's stage one 1 MiB read each.
        let par3: Vec<usize> = TIERS
            .iter()
            .map(|grant| workers(grant / 4, MIB, WIDTH))
            .collect();
        assert_eq!(par3, [17, 17, 17]);
        for (grant, (two, three)) in TIERS.iter().zip(par2.iter().zip(&par3)) {
            assert!(*two as u64 * 16 * MIB <= grant / 4);
            assert!(*three as u64 * MIB <= grant / 4);
        }
        // Below one worker's staging, one worker, never none.
        assert_eq!(workers(8 * MIB, 16 * MIB, WIDTH), 1);
        assert_eq!(workers(u64::MAX, 16 * MIB, 4), 4);
    }

    #[test]
    fn a_narrow_pool_is_built_once_for_its_width() {
        let wide = rayon::ThreadPoolBuilder::new()
            .num_threads(6)
            .build()
            .unwrap();
        let narrow = Narrow::default();
        wide.install(|| {
            BUILT.with(|built| built.set(0));
            for _ in 0..3 {
                assert_eq!(narrow.install(2, rayon::current_num_threads), Some(2));
            }
            assert_eq!(BUILT.with(std::cell::Cell::get), 1);
            assert_eq!(narrow.install(6, rayon::current_num_threads), Some(6));
            assert_eq!(BUILT.with(std::cell::Cell::get), 1);
        });
    }
}
