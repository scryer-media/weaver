// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::types::GlobalQueueState;
use crate::system::types::DownloadBlock;
use weaver_server_core::jobs::handle::{DownloadBlockState, HoldOrigin, HoldOwner, HoldSet};

pub fn global_queue_state(
    holds: &HoldSet,
    download_block: &DownloadBlockState,
    speed_limit_bytes_per_sec: Option<u64>,
) -> GlobalQueueState {
    GlobalQueueState {
        is_paused: holds.stops(HoldOwner::All, false),
        paused_classes: weaver_server_core::jobs::HeldClass::all()
            .filter(|class| {
                [HoldOrigin::Manual, HoldOrigin::Scheduled]
                    .into_iter()
                    .any(|origin| holds.held_by(origin, HoldOwner::Class(*class)))
            })
            .map(|class| class.protocol().into())
            .collect(),
        speed_limit_bytes_per_sec,
        download_block: DownloadBlock::from(download_block),
    }
}
