// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a test asks the scheduler to count: the paths fresh data took and
//! the bytes sent again.

use std::{
    cell::{Cell, RefCell},
    collections::HashSet,
};

use crate::{RouterHash, tunnels::TunnelId};
use weaver_i2p_proto::lease::Lease;

#[derive(Default)]
struct Paths {
    local: HashSet<TunnelId>,
    remote: HashSet<(RouterHash, u32)>,
    live: HashSet<(RouterHash, u32)>,
    min: Option<u8>,
    max: u8,
}

thread_local! {
    static PATHS: RefCell<Option<Paths>> = const { RefCell::new(None) };
    static RESENDS: Cell<Option<Resends>> = const { Cell::new(None) };
}

// The Linux bridge and driver run on one thread. Both cuts are
// synchronous, independent of the periodic diagnostics snapshot.
#[derive(Clone, Copy, Default)]
pub(crate) struct Resends {
    pub attempted_bytes: u64,
    pub committed_bytes: u64,
    pub fresh_probes: u64,
}

pub(crate) fn measure_resends() {
    RESENDS.set(Some(Resends::default()));
}

pub(crate) fn observed_resends() -> Resends {
    RESENDS.take().unwrap()
}

fn record(update: impl FnOnce(&mut Resends)) {
    if let Some(mut totals) = RESENDS.get() {
        update(&mut totals);
        RESENDS.set(Some(totals));
    }
}

#[derive(Clone, Copy)]
pub(in super::super) enum Sample {
    Fresh { choices: Option<u8>, probe: bool },
    Repair(u16),
}

impl Sample {
    pub(in super::super) fn repair(bytes: usize) -> Self {
        let bytes = u16::try_from(bytes).unwrap();
        record(|totals| totals.attempted_bytes += u64::from(bytes));
        Self::Repair(bytes)
    }

    pub(super) fn sent(self) {
        match self {
            Self::Repair(bytes) => record(|totals| totals.committed_bytes += u64::from(bytes)),
            Self::Fresh { probe: true, .. } => record(|totals| totals.fresh_probes += 1),
            Self::Fresh { probe: false, .. } => {}
        }
    }
}

pub(crate) fn measure_paths() {
    PATHS.set(Some(Paths::default()));
}

pub(crate) fn observed_paths() -> (usize, usize, u8, u8) {
    let paths = PATHS.take().unwrap();
    (
        paths.local.len(),
        paths.remote.len(),
        paths.min.unwrap_or_default(),
        paths.max,
    )
}

// Snapshot the scheduler's view, reusing scratch storage for the
// bounded LeaseSet. Commit the sample only if fresh data is sent.
pub(in super::super) fn live_choices(leases: &[Lease], wall: u32) -> Option<u8> {
    PATHS.with_borrow_mut(|measurement| {
        let paths = measurement.as_mut()?;
        paths.live.clear();
        paths.live.extend(
            leases
                .iter()
                .filter(|lease| lease.expires > wall)
                .map(|lease| (lease.gateway, lease.tunnel)),
        );
        Some(u8::try_from(paths.live.len()).unwrap())
    })
}

pub(super) fn observe(via: TunnelId, gateway: RouterHash, id: u32, choices: u8) {
    PATHS.with_borrow_mut(|measurement| {
        if let Some(paths) = measurement {
            paths.local.insert(via);
            paths.remote.insert((gateway, id));
            paths.min = Some(paths.min.map_or(choices, |min| min.min(choices)));
            paths.max = paths.max.max(choices);
        }
    });
}
