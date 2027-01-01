// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_jobs::jobs::model::HistoryStatus;

#[derive(Clone, Debug, Default)]
pub struct HistoryMetadataEquals {
    pub key: String,
    pub value: String,
}

// The column a history listing is ordered by. Ties go to the job id, in the
// same direction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HistoryOrderKey {
    #[default]
    CompletedAt,
    TotalBytes,
    Health,
    // The full release name, ASCII letters folded to lower case and the
    // rest compared byte for byte.
    Name,
    // Completed, then failed, then paused: the order of the state names.
    State,
    // The category, folded like the name, a row with none sorting as empty.
    Category,
}

// The order a history listing returns its rows in: newest first unless a
// caller asks otherwise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HistoryOrder {
    pub key: HistoryOrderKey,
    pub descending: bool,
}

impl Default for HistoryOrder {
    fn default() -> Self {
        Self {
            key: HistoryOrderKey::CompletedAt,
            descending: true,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct HistoryFilter {
    pub statuses: Option<Vec<HistoryStatus>>,
    // Exclude rows whose `status` is in this list (exact equality, `NOT IN`).
    //
    // This complements `statuses` for predicates that are more naturally
    // expressed as an exclusion (e.g. the History-page "Failure" bucket, which
    // is every row that is neither `complete` nor `paused`).
    pub status_not_in: Option<Vec<HistoryStatus>>,
    pub item_ids: Option<Vec<u64>>,
    // Exclude rows whose job id is in this list (`NOT IN`). An empty list
    // excludes nothing.
    pub item_ids_not_in: Option<Vec<u64>>,
    pub category: Option<String>,
    // Keep rows whose category is one of these, a row with no category
    // counting as the empty string. An empty list keeps nothing.
    pub categories_any: Option<Vec<String>>,
    // Keep rows of jobs of this class only.
    pub protocol: Option<weaver_server_jobs::jobs::model::Protocol>,
    // Keep rows whose full release name contains this text, ASCII letters
    // folded to lower case on both sides and the rest compared byte for byte,
    // as the name sort compares.
    pub name_contains: Option<String>,
    pub metadata_has_key: Option<String>,
    pub metadata_equals: Option<HistoryMetadataEquals>,
    // Keep rows whose job carries this tag. The empty tag keeps rows whose
    // job carries none (qBittorrent's rule, as `TagSnapshot::passes`). The
    // tag is trimmed first, as a filter's tag always is.
    pub tag: Option<String>,
    // Keep rows completed at or after this time, in epoch seconds, a paused
    // row left out: what the Overview's finished count counts.
    pub completed_since: Option<i64>,
    // Leave out rows a client removed with NZBGet's non-final
    // `HistoryDelete`. Only the NZBGet facade's own `history` sets this:
    // NZBGet keeps such a row as a hidden duplicate, and Weaver's history
    // shows it like any other row.
    pub nzbget_shown_only: bool,
    // Fill each listed row's attributes, one read for the page. A reader
    // that does not use them leaves this off and gets rows without them.
    pub attributes: bool,
    pub order: HistoryOrder,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
}

// What a history row records of how and where its job ended: its status,
// its output folder, its protocol, when it was archived and its share.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryOutput {
    pub status: HistoryStatus,
    pub output_dir: Option<String>,
    pub protocol: weaver_server_jobs::jobs::model::Protocol,
    pub archived_at: Option<i64>,
    // Where its files were sent; `None` when they stayed on this machine.
    pub output_share: Option<weaver_server_jobs::jobs::share_send::OutputShare>,
}

// Who reads one history row, for the timing probe that counts each apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryRowReader {
    ApiItem,
    ApiEvents,
    ApiIntegrationEvents,
    QueueRestart,
}

impl HistoryRowReader {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ApiItem => "db.get_job_history.api_history_item",
            Self::ApiEvents => "db.get_job_history.api_history_events",
            Self::ApiIntegrationEvents => "db.get_job_history.api_history_integration_events",
            Self::QueueRestart => "queue.restart.history",
        }
    }
}

// The columns of a history row that a history edit changes, and when it was
// archived, which an archive changes the same quiet way.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryEditFields {
    pub name: String,
    pub category: Option<String>,
    pub metadata: Vec<(String, String)>,
    pub archived_at: Option<i64>,
}
