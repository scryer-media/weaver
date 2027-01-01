// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_core::SharedPipelineState;
use weaver_server_core::pipeline::queue::paging::JobView;

use weaver_server_api_types::jobs::types::{
    QueueItemState, QueueStateFacts, QueueSummary, queue_item_state,
};

pub use weaver_server_api_types::resolve::paging::MAX_QUEUE_PAGE_SIZE;

/// The most ids one batch may name. A larger set is named by a selection.
pub const MAX_QUEUE_BATCH_IDS: usize = 1_000;

pub fn row_state(view: &JobView<'_>) -> QueueItemState {
    queue_item_state(QueueStateFacts::of_view(view))
}

/// The queue's totals, counted under the lock without copying a row.
pub fn summary(
    state: &SharedPipelineState,
    metrics: &weaver_server_core::operations::metrics::MetricsSnapshot,
) -> QueueSummary {
    state.read_queue(|inner| {
        let mut summary = QueueSummary::empty(metrics);
        for row in &inner.jobs {
            let view = row.view(&inner.globals);
            summary.total_items += 1;
            summary.total_bytes += view.job().total_bytes;
            summary.downloaded_bytes += view.job().downloaded_bytes;
            summary.count_state(row_state(&view));
        }
        for (_, _, job) in inner.owned_rows() {
            summary.total_items += 1;
            summary.total_bytes += job.total_bytes;
            summary.downloaded_bytes += job.downloaded_bytes;
            summary.count_state(queue_item_state(QueueStateFacts::of_job(job)));
        }
        summary
    })
}
