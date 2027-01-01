// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the NZBGet and SABnzbd facades read and write alike: the category a
//! client submitted, the queue's ended rows, a job's stage times, why it
//! failed, and why an NZB was refused.

use weaver_server_api::{
    IntakeStep, QueueItemState, QueueStateFacts, SubmitNzbError, queue_item_state,
};
use weaver_server_core::history::event_kind::EventKind;

// The category string a facade's client submitted, kept beside the canonical
// category it resolved to. NZBGet clients match their downloads by exact,
// case-sensitive category equality, so the facade reports the string the
// client sent while routing keeps using the configured category. The second
// key pins which canonical category the label belongs to: once the job is
// recategorised by any other path the label no longer speaks for it.
pub(super) const SUBMITTED_CATEGORY_KEY: &str = "weaver.nzbget.category";
pub(super) const SUBMITTED_CATEGORY_FOR_KEY: &str = "weaver.nzbget.category_for";

// Longest submitted label kept, in bytes. `listfiles` repeats the label once
// per file, so its size multiplies by the job's file count. Real labels such
// as `tv` or `movies-uhd` are far shorter.
pub(super) const MAX_SUBMITTED_CATEGORY_BYTES: usize = 256;

// Replace the submitted-category label in `metadata` for a job whose
// canonical category is `canonical`. A label equal to the canonical name
// needs no entry. A longer label is cut to `MAX_SUBMITTED_CATEGORY_BYTES` on a
// character boundary.
pub(super) fn record_submitted_category(
    metadata: &mut Vec<(String, String)>,
    submitted: Option<&str>,
    canonical: Option<&str>,
) {
    metadata.retain(|(key, _)| key != SUBMITTED_CATEGORY_KEY && key != SUBMITTED_CATEGORY_FOR_KEY);
    let submitted = submitted
        .map(|value| {
            let value = value.trim();
            let mut end = value.len().min(MAX_SUBMITTED_CATEGORY_BYTES);
            while !value.is_char_boundary(end) {
                end -= 1;
            }
            value[..end].trim_end()
        })
        .filter(|value| !value.is_empty());
    if let (Some(submitted), Some(canonical)) = (submitted, canonical)
        && submitted != canonical
    {
        metadata.push((SUBMITTED_CATEGORY_KEY.to_string(), submitted.to_string()));
        metadata.push((
            SUBMITTED_CATEGORY_FOR_KEY.to_string(),
            canonical.to_string(),
        ));
    }
}

// The category the facade reports for a job: the string the client
// submitted when it still belongs to the job's category, otherwise the
// canonical category.
pub(super) fn reported_category(category: Option<&str>, metadata: &[(String, String)]) -> String {
    if weaver_server_core::history::attributes::set_apart(metadata) {
        return weaver_server_core::torrents::model::reported_category(
            category.map(Into::into),
            Some(&weaver_server_core::torrents::model::CrossSeed::SET_APART),
        )
        .unwrap_or_default()
        .into_owned();
    }
    let lookup = |wanted: &str| {
        metadata
            .iter()
            .rev()
            .find(|(key, _)| key == wanted)
            .map(|(_, value)| value.as_str())
    };
    match (
        category,
        lookup(SUBMITTED_CATEGORY_KEY),
        lookup(SUBMITTED_CATEGORY_FOR_KEY),
    ) {
        (Some(category), Some(label), Some(owner)) if owner == category => label.to_string(),
        (category, _, _) => category.unwrap_or_default().to_string(),
    }
}

// The queue's rows that read as completed or failed, in queue order, as a
// listing copies them. Only the rows the queue keeps as possibly ended are
// visited, each classified as any row is.
pub(crate) fn ended_queue_jobs(
    inner: &weaver_server_core::pipeline::queue::QueueInner,
) -> Vec<weaver_server_core::JobInfo> {
    inner
        .ended_rows()
        .filter_map(|row| {
            let view = row.view(&inner.globals);
            matches!(
                queue_item_state(QueueStateFacts::of_view(&view)),
                QueueItemState::Completed | QueueItemState::Failed
            )
            .then(|| view.list_info())
        })
        .collect()
}

// Stage-boundary event kinds consulted for history duration fields.
pub(super) const HISTORY_STAGE_KINDS: &[EventKind] = &[
    EventKind::DownloadStarted,
    EventKind::DownloadFinished,
    EventKind::JobVerificationStarted,
    EventKind::JobVerificationComplete,
    EventKind::VerificationStarted,
    EventKind::VerificationComplete,
    EventKind::RepairStarted,
    EventKind::RepairComplete,
    EventKind::RepairFailed,
    EventKind::ExtractionReady,
    EventKind::ExtractionComplete,
    EventKind::ExtractionFailed,
    EventKind::MoveToCompleteStarted,
    EventKind::MoveToCompleteFinished,
    EventKind::MoveToCompleteFailed,
];

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct HistoryTimings {
    pub(super) download_sec: u64,
    pub(super) par_sec: u64,
    pub(super) repair_sec: u64,
    pub(super) unpack_sec: u64,
    pub(super) post_total_sec: u64,
}

// Derive NZBGet-style stage durations from per-kind (min,max) event
// timestamp bounds. Bounds are epoch milliseconds; results are seconds.
pub(super) fn history_timings(bounds: Option<&Vec<(EventKind, i64, i64)>>) -> HistoryTimings {
    let Some(bounds) = bounds else {
        return HistoryTimings::default();
    };
    let first = |kinds: &[EventKind]| {
        bounds
            .iter()
            .filter(|(kind, _, _)| kinds.contains(kind))
            .map(|(_, first_ts, _)| *first_ts)
            .min()
    };
    let last = |kinds: &[EventKind]| {
        bounds
            .iter()
            .filter(|(kind, _, _)| kinds.contains(kind))
            .map(|(_, _, last_ts)| *last_ts)
            .max()
    };
    let span = |starts: &[EventKind], ends: &[EventKind]| -> u64 {
        match (first(starts), last(ends)) {
            (Some(start), Some(end)) if end > start => (end - start) as u64 / 1000,
            _ => 0,
        }
    };
    let download_sec = span(
        &[EventKind::DownloadStarted],
        &[EventKind::DownloadFinished],
    );
    let par_sec = span(
        &[
            EventKind::JobVerificationStarted,
            EventKind::VerificationStarted,
        ],
        &[
            EventKind::JobVerificationComplete,
            EventKind::VerificationComplete,
        ],
    );
    let repair_sec = span(
        &[EventKind::RepairStarted],
        &[EventKind::RepairComplete, EventKind::RepairFailed],
    );
    let unpack_sec = span(
        &[EventKind::ExtractionReady],
        &[EventKind::ExtractionComplete, EventKind::ExtractionFailed],
    );
    let move_sec = span(
        &[EventKind::MoveToCompleteStarted],
        &[
            EventKind::MoveToCompleteFinished,
            EventKind::MoveToCompleteFailed,
        ],
    );
    HistoryTimings {
        download_sec,
        par_sec,
        repair_sec,
        unpack_sec,
        post_total_sec: par_sec + repair_sec + unpack_sec + move_sec,
    }
}

// The release name a job shows: its original title, else its own name.
pub(super) fn release_name<'a>(original_title: &'a str, fallback_name: &'a str) -> &'a str {
    let original_title = original_title.trim();
    if original_title.is_empty() {
        fallback_name
    } else {
        original_title
    }
}

// Why an NZB was refused, as the facades' logs name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AppendRejection {
    Parse,
    Empty,
    Save,
    Upload,
    Scheduler,
    State,
    Fetch,
    NotXml,
    Invalid,
    InvalidCategory,
    Duplicate,
    IdempotencyConflict,
    // The call itself did not read as an add.
    InvalidRequest,
}

impl AppendRejection {
    pub(super) const fn of(error: &SubmitNzbError) -> Self {
        match error {
            SubmitNzbError::Parse(_) => Self::Parse,
            SubmitNzbError::Empty => Self::Empty,
            SubmitNzbError::Save(_)
            | SubmitNzbError::Stopped {
                step: IntakeStep::Save,
                ..
            } => Self::Save,
            SubmitNzbError::Upload(_)
            | SubmitNzbError::Stopped {
                step: IntakeStep::Read,
                ..
            } => Self::Upload,
            SubmitNzbError::Scheduler(_) => Self::Scheduler,
            SubmitNzbError::State(_) => Self::State,
            SubmitNzbError::Fetch(_) => Self::Fetch,
            SubmitNzbError::NotXml => Self::NotXml,
            SubmitNzbError::Invalid(_) => Self::Invalid,
            SubmitNzbError::InvalidCategory(_) => Self::InvalidCategory,
            SubmitNzbError::DuplicateBlocked { .. } => Self::Duplicate,
            SubmitNzbError::IdempotencyConflict { .. } => Self::IdempotencyConflict,
        }
    }

    // The word it is logged under.
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Parse => "parse",
            Self::Empty => "empty",
            Self::Save => "save",
            Self::Upload => "upload",
            Self::Scheduler => "scheduler",
            Self::State => "state",
            Self::Fetch => "fetch",
            Self::NotXml => "not xml",
            Self::Invalid => "invalid",
            Self::InvalidCategory => "invalid category",
            Self::Duplicate => "duplicate",
            Self::IdempotencyConflict => "idempotency conflict",
            Self::InvalidRequest => "invalid request",
        }
    }
}
