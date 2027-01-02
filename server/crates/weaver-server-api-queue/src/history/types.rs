// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{ComplexObject, SimpleObject};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_core::release_display::release_display_info;
use weaver_server_api_types::jobs::types::{
    AttentionCode, Attribute, DuplicateSummaryInfo, JobOutcome, PreparedQueueFilter, ProtocolGql,
    QueueAttention, QueueFilterInput, QueueItemState, matches_attribute_filter_prepared,
};
use weaver_server_core::history::timeline::HistoryTimelineQueries;
use weaver_server_core::jobs::JobsDownloadSummaryPersistenceQueries;
use weaver_server_core::jobs::model::HistoryStatus;
use weaver_server_core::{JobHistoryRow, split_history_metadata};

use weaver_server_api_types::history::types::{
    FullFileName, HistoryCategoryCount, HistoryDeleteRowState, HistoryPageCounts,
    HistoryProtocolCount, JobEvent, JobTimeline,
};
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
#[graphql(complex)]
pub struct HistoryItem {
    pub id: u64,
    #[serde(default)]
    pub protocol: ProtocolGql,
    pub job_hash: Option<String>,
    pub name: String,
    pub display_title: String,
    pub original_title: String,
    pub state: QueueItemState,
    /// How the job ended, a partial delivery as its own value.
    #[serde(default)]
    pub outcome: Option<JobOutcome>,
    pub error: Option<String>,
    pub progress_percent: f64,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub optional_recovery_bytes: u64,
    pub optional_recovery_downloaded_bytes: u64,
    pub failed_bytes: u64,
    pub health: u32,
    pub has_password: bool,
    /// The category it is stored in, which filters and counts go by.
    /// GraphQL answers it as `storedCategory`, and `category` as another
    /// download client is told it.
    #[graphql(skip)]
    pub category: Option<String>,
    /// Whether Weaver made it on its own from the files of another torrent.
    #[serde(default)]
    pub automatic_cross_seed: bool,
    /// The job's public attributes. GraphQL answers them through the
    /// `attributes` resolver, which adds the RSS link for an admin.
    #[graphql(skip)]
    pub attributes: Vec<Attribute>,
    /// The job's RSS link and id as stored, for `rss_link_for_caller`
    /// alone: never answered or serialised as they are.
    #[graphql(skip)]
    #[serde(skip)]
    pub rss_link: Vec<(String, String)>,
    pub client_request_id: Option<String>,
    pub output_dir: Option<String>,
    /// Where on an SMB share the job's files were sent; null when they stay
    /// on this machine.
    #[serde(default)]
    pub output_share: Option<weaver_server_api_types::jobs::types::OutputShareGql>,
    /// Why the job's files could not be sent to its SMB share. Null for a job
    /// that failed for anything else, and for one that failed before this was
    /// kept.
    #[serde(default)]
    pub failure: Option<weaver_server_api_types::jobs::types::ShareSendFailureGql>,
    #[serde(with = "weaver_server_core::date_text::stored")]
    pub created_at: Timestamp,
    #[serde(with = "weaver_server_core::date_text::stored")]
    pub completed_at: Timestamp,
    pub attention: Option<QueueAttention>,
    pub delete_operation: Option<HistoryDeleteRowState>,
    #[serde(default)]
    pub duplicate_summary: Option<DuplicateSummaryInfo>,
    /// When the entry was archived: its files removed and the entry kept.
    /// Null while it is not archived.
    #[serde(default, with = "weaver_server_core::date_text::stored::optional")]
    pub archived_at: Option<Timestamp>,
    // The job's stored record of full file names, read only when a query
    // selects `fullFileNames`.
    #[graphql(skip)]
    #[serde(default)]
    pub full_file_names_record: Option<String>,
    // The job's failure recorded that a decode window was over the memory
    // profile's ceiling, so a reprocess with no limit may finish it.
    #[graphql(skip)]
    #[serde(default)]
    pub failed_over_ceiling: bool,
}

#[ComplexObject]
impl HistoryItem {
    /// The job's attributes. An RSS job's item link and id are among them
    /// for an admin only.
    async fn attributes(&self, ctx: &graphql_turbo::Context<'_>) -> Vec<Attribute> {
        weaver_server_api_types::jobs::types::attributes_for_caller(
            ctx,
            &self.attributes,
            &self.rss_link,
        )
    }

    /// The category it is reported in to an app that watches one: the one
    /// it is stored in, and for an automatic cross-seed that one with
    /// `.cross-seed` after it, or `cross-seed` alone when it is in none. One
    /// stored in a category that is or ends so already is reported in that.
    async fn category(&self) -> Option<String> {
        weaver_server_api_types::jobs::types::reported_category(
            self.category.as_deref(),
            self.automatic_cross_seed,
        )
    }

    /// The category it is stored in, which filters, counts and changes of
    /// category go by.
    async fn stored_category(&self) -> Option<&str> {
        self.category.as_deref()
    }

    /// The job's tags, in tag order.
    async fn tags(&self, ctx: &graphql_turbo::Context<'_>) -> graphql_turbo::Result<Vec<String>> {
        weaver_server_api_types::resolve::tags::tags_of(ctx, self.id).await
    }

    /// The files Weaver gave a name other than their full one, each with its
    /// full name. Empty when every file carries its full name.
    async fn full_file_names(&self) -> Vec<FullFileName> {
        self.full_file_names_record
            .as_deref()
            .map_or_default(weaver_server_core::ingest::parse_full_file_names)
            .into_iter()
            .map(|file| FullFileName {
                name: file.name,
                full_name: file.full_name,
            })
            .collect()
    }

    /// Whether the job failed because a decode window was over the memory
    /// profile's ceiling, so `reprocessJob(noMemoryLimit: true)` may finish it.
    async fn failed_for_memory(&self) -> bool {
        self.state == QueueItemState::Failed && self.failed_over_ceiling
    }
}

#[derive(Debug, Clone, SimpleObject)]
pub struct HistoryPage {
    pub items: Vec<HistoryItem>,
    pub total_count: u32,
    pub counts: HistoryPageCounts,
    /// Every category present in history, with its row count.
    ///
    /// Counted with the search applied but *before* the category and status
    /// filters, so this answers "how many rows would that facet show me" for
    /// each one — including the facets the current selection is hiding. A
    /// caller that built its facet list out of `items` instead would watch the
    /// other categories vanish the moment one was picked.
    pub category_counts: Vec<HistoryCategoryCount>,
    /// Every class of job present in history, with its row count: counted
    /// under the search and the category filter, before the class and status
    /// filters, as the categories are counted under the class.
    pub protocol_counts: Vec<HistoryProtocolCount>,
}

#[derive(Debug, Clone, Serialize, Deserialize, SimpleObject)]
#[graphql(complex)]
pub struct JobDetailSnapshot {
    pub queue_item: Option<weaver_server_api_types::jobs::types::QueueItem>,
    pub history_item: Option<HistoryItem>,
    pub job_timeline: Option<JobTimeline>,
    /// The job's newest events, oldest first: at most 100.
    pub job_events: Vec<JobEvent>,
    /// Which servers served this job's articles, highest count first.
    ///
    /// Counted as articles land, so it covers only articles whose serving
    /// server could be named: it understates rather than misattributes, and
    /// the totals need not add up to the job's article count. Empty for jobs
    /// that finished before the counters existed.
    #[serde(default)]
    pub server_attribution: Vec<weaver_server_api_types::jobs::types::JobServerContribution>,
    #[graphql(skip)]
    #[serde(skip)]
    pub(crate) job_id: u64,
}

#[graphql_turbo::ComplexObject]
impl JobDetailSnapshot {
    /// How many events the job has in all, however many `jobEvents` holds.
    async fn job_event_count(
        &self,
        ctx: &graphql_turbo::Context<'_>,
    ) -> graphql_turbo::Result<u64> {
        let db = ctx.data::<weaver_server_core::Database>()?.clone();
        let job_id = self.job_id;
        spawn_blocking_with(move || db.count_job_events(job_id), state_error).await
    }

    /// How the download went: its archive tree, recovery and post. Null
    /// while the job is queued, and for an entry that finished before
    /// Weaver kept it.
    async fn download_summary(
        &self,
        ctx: &graphql_turbo::Context<'_>,
    ) -> graphql_turbo::Result<Option<crate::history::download_summary::DownloadSummary>> {
        if self.history_item.is_none() {
            return Ok(None);
        }
        let db = ctx.data::<weaver_server_core::Database>()?.clone();
        let job_id = weaver_server_core::JobId(self.job_id);
        let summary =
            spawn_blocking_with(move || db.history_download_summary(job_id), state_error).await?;
        Ok(summary.map(Into::into))
    }
}

pub fn history_item_from_row(
    row: &JobHistoryRow,
    delete_operation: Option<HistoryDeleteRowState>,
) -> HistoryItem {
    let metadata_pairs = &row.metadata[..];
    let (client_request_id, attributes) = split_attributes(metadata_pairs);
    let state = history_state_from_row(row);
    let display = release_display_info(&row.name, metadata_pairs);
    history_item_from_display(
        row,
        metadata_pairs,
        delete_operation,
        client_request_id,
        attributes,
        state,
        display.original_title,
        display.display_title,
    )
}

#[allow(clippy::too_many_arguments)]
fn history_item_from_display(
    row: &JobHistoryRow,
    metadata: &[(String, String)],
    delete_operation: Option<HistoryDeleteRowState>,
    client_request_id: Option<String>,
    attributes: Vec<Attribute>,
    state: QueueItemState,
    original_title: String,
    display_title: String,
) -> HistoryItem {
    let progress_percent = weaver_server_core::jobs::handle::ended_progress(
        row.total_bytes,
        row.downloaded_bytes,
        row.optional_recovery_bytes,
        row.optional_recovery_downloaded_bytes,
    ) * 100.0;
    HistoryItem {
        id: row.job_id,
        protocol: row.protocol.into(),
        job_hash: row.job_hash.as_ref().map(hex::encode),
        name: row.name.clone(),
        display_title,
        original_title,
        state,
        outcome: Some(JobOutcome::of_history(row.status)),
        error: row.error_message.clone(),
        progress_percent,
        total_bytes: row.total_bytes,
        downloaded_bytes: row.downloaded_bytes,
        optional_recovery_bytes: row.optional_recovery_bytes,
        optional_recovery_downloaded_bytes: row.optional_recovery_downloaded_bytes,
        failed_bytes: row.failed_bytes,
        health: row.health,
        has_password: weaver_server_core::history::attributes::history_metadata_has_password(
            metadata,
        ),
        category: row.category.clone(),
        automatic_cross_seed: weaver_server_core::history::attributes::set_apart(metadata),
        attributes,
        rss_link: weaver_server_core::history::attributes::rss_link_pairs(metadata),
        client_request_id,
        output_dir: row.output_dir.clone(),
        output_share: row.output_share.as_ref().map(Into::into),
        failure: row.failure.as_ref().map(Into::into),
        created_at: secs_to_datetime(row.created_at),
        completed_at: secs_to_datetime(row.completed_at),
        attention: attention_for_history_row(row, state),
        delete_operation,
        duplicate_summary: None,
        archived_at: row.archived_at.map(secs_to_datetime),
        full_file_names_record: weaver_server_core::ingest::full_file_names_record(metadata)
            .map(str::to_string),
        failed_over_ceiling: weaver_server_core::history::attributes::failed_for_memory(metadata),
    }
}

pub fn matches_history_filter(item: &HistoryItem, filter: Option<&QueueFilterInput>) -> bool {
    let prepared = PreparedQueueFilter::new(filter);
    matches_history_filter_prepared(item, prepared.as_ref())
}

pub(crate) fn matches_history_filter_prepared(
    item: &HistoryItem,
    filter: Option<&PreparedQueueFilter>,
) -> bool {
    let Some(filter) = filter else {
        return true;
    };
    if let Some(item_ids) = &filter.item_ids
        && !item_ids.contains(&item.id)
    {
        return false;
    }
    if let Some(states) = &filter.states
        && !states.contains(&item.state)
    {
        return false;
    }
    if let Some(category) = &filter.category
        && item.category.as_ref() != Some(category)
    {
        return false;
    }
    matches_attribute_filter_prepared(&item.attributes, filter)
}

fn split_attributes(metadata: &[(String, String)]) -> (Option<String>, Vec<Attribute>) {
    let (client_request_id, attributes) = split_history_metadata(metadata);
    (
        client_request_id,
        attributes
            .into_iter()
            .map(|(key, value)| Attribute { key, value })
            .collect(),
    )
}

fn secs_to_datetime(secs: i64) -> Timestamp {
    Timestamp::from_second(secs).unwrap_or_default()
}

fn attention_for_history_row(row: &JobHistoryRow, state: QueueItemState) -> Option<QueueAttention> {
    if row.status == HistoryStatus::Cancelled {
        return Some(QueueAttention {
            code: AttentionCode::Cancelled,
            message: "item was cancelled".to_string(),
            lost_bytes: None,
        });
    }

    row.error_message.as_ref().map(|message| QueueAttention {
        code: if state == QueueItemState::Failed {
            AttentionCode::JobFailed
        } else {
            AttentionCode::Attention
        },
        message: message.clone(),
        lost_bytes: None,
    })
}

fn history_state_from_row(row: &JobHistoryRow) -> QueueItemState {
    match row.status {
        HistoryStatus::Complete => QueueItemState::Completed,
        HistoryStatus::Partial | HistoryStatus::Failed | HistoryStatus::Cancelled => {
            QueueItemState::Failed
        }
    }
}

#[cfg(test)]
mod tests;
