// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Queue pages, totals and batch selections, read in place.
//!
//! A walk reads every queue row once under the queue lock and keeps a few
//! scalars per row; it copies no report. A page is planned on those scalars
//! and its rows are copied whole, each found through the queue's position
//! index, under the same lock, so the rows agree with the counts beside them.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use weaver_server_core::pipeline::queue::QueueInner;
use weaver_server_core::pipeline::queue::paging::JobView;
use weaver_server_core::tags::TagSnapshot;
use weaver_server_core::{JobId, JobInfo, SharedPipelineState};

use super::types::{
    PreparedQueueFilter, ProtocolGql, QueueCategoryCount, QueueEtaBytes, QueueItemState,
    QueuePageInput, QueuePriority, QueueProtocolCount, QueueSelectionInput, QueueSortDirection,
    QueueSortField, QueueStateCount, QueueStateFacts, QueueSummary, matches_info_filter_prepared,
    matches_view_filter_prepared, queue_item_state,
};

pub(crate) const MAX_QUEUE_PAGE_SIZE: usize = 500;

/// The release name a queue row shows: the original title, or the job name,
/// with dots read as spaces and runs of space collapsed.
pub(crate) fn queue_page_display_name(
    original_title: &str,
    name: &str,
    display_title: &str,
) -> String {
    let release_name = if original_title.trim().is_empty() {
        name.trim()
    } else {
        original_title.trim()
    };
    if release_name.is_empty() {
        return display_title.to_string();
    }

    release_name
        .replace('.', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// The scalars a page, a total or a selection needs of one queue row.
#[derive(Debug, Clone)]
pub(crate) struct WalkedRow {
    pub(crate) id: JobId,
    pub(crate) state: QueueItemState,
    protocol: ProtocolGql,
    // Where the row's report is read from.
    source: RowSource,
    priority: QueuePriority,
    // Index into the walk's category names; `None` for no category.
    category: Option<u32>,
    total_bytes: u64,
    downloaded_bytes: u64,
    // The declared bytes still to come and the declared bytes the job is
    // out to bring, as its report says them.
    remaining: u64,
    wanted: u64,
    progress: f64,
    rate: u64,
    propagating: bool,
    // The job name and its original title, copied only when a search or a
    // name sort needs them.
    titles: Option<(String, String)>,
}

impl WalkedRow {
    // The section the Downloads screen draws the row in, in the screen's
    // order: active (any phase from downloading to the final move), paused,
    // queued, then failed. Matches the screen's own grouping of a status.
    fn group_rank(&self) -> u8 {
        match self.state {
            QueueItemState::Paused => 1,
            QueueItemState::Failed => 3,
            QueueItemState::Queued | QueueItemState::Completed => 2,
            // A held propagation reads as queued on the screen.
            QueueItemState::Downloading if self.propagating => 2,
            QueueItemState::AwaitingQueueScripts
            | QueueItemState::Downloading
            | QueueItemState::FetchingRepairData
            | QueueItemState::FinalizingDownload
            | QueueItemState::Checking
            | QueueItemState::Verifying
            | QueueItemState::Repairing
            | QueueItemState::Extracting
            | QueueItemState::Finalizing
            | QueueItemState::PostProcessing
            | QueueItemState::FetchingMetadata
            | QueueItemState::CheckingFiles
            | QueueItemState::Stalled => 0,
            QueueItemState::Seeding => 2,
        }
    }

    // Queue order puts transferring jobs first, fastest first.
    fn download_rank(&self) -> u8 {
        match self.state {
            QueueItemState::Downloading | QueueItemState::FetchingRepairData => 1,
            _ => 0,
        }
    }

    fn leads(&self) -> bool {
        self.download_rank() == 1 || self.rate > 0
    }

    // The recovery a job holds back until a loss asks for it is not still
    // to come, so a clean post's download ends at zero.
    fn remaining_bytes(&self) -> u64 {
        self.remaining
    }

    // Counted in the queue's bytes still to fetch: whatever waits for or
    // holds a download lane.
    fn awaits_download(&self) -> bool {
        matches!(
            self.state,
            QueueItemState::Queued
                | QueueItemState::Downloading
                | QueueItemState::FinalizingDownload
                | QueueItemState::AwaitingQueueScripts
        )
    }

    // Counted by a time-left estimate: downloading or waiting, propagation
    // holds aside.
    fn counts_toward_eta(&self) -> bool {
        matches!(
            self.state,
            QueueItemState::Queued | QueueItemState::Downloading
        ) && !self.propagating
    }
}

/// Where a walked row's report lives: the queue's own rows, or the rows
/// another class published, by index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowSource {
    Queue,
    Owned(weaver_server_core::jobs::Protocol, usize),
}

/// One walk of the queue: a row per job, in queue order.
#[derive(Debug, Default)]
pub(crate) struct QueueWalk {
    pub(crate) rows: Vec<WalkedRow>,
    category_names: Vec<String>,
    // Rows that lead queue order, so their list is sized once.
    leading: usize,
}

/// What the walk copies beyond the scalars.
#[derive(Clone, Copy, Default)]
pub(crate) struct WalkNeeds {
    pub(crate) titles: bool,
}

fn row_state(view: &JobView<'_>) -> QueueItemState {
    queue_item_state(QueueStateFacts::of_view(view))
}

fn job_progress(job: &JobInfo) -> f64 {
    let progress = job.progress.clamp(0.0, 1.0);
    if job.total_bytes == 0 {
        return progress;
    }
    let processed_bytes = job
        .downloaded_bytes
        .saturating_add(job.failed_bytes)
        .min(job.total_bytes);
    progress.max(processed_bytes as f64 / job.total_bytes as f64)
}

impl QueueWalk {
    /// Reads every queue row once under the queue lock.
    pub(crate) fn read(state: &SharedPipelineState, needs: WalkNeeds) -> Self {
        state.read_queue(|inner| Self::of(inner, needs))
    }

    fn of(inner: &QueueInner, needs: WalkNeeds) -> Self {
        let mut walk = QueueWalk {
            rows: Vec::with_capacity(inner.jobs.len()),
            category_names: Vec::new(),
            leading: 0,
        };
        let mut category_index: HashMap<String, u32> = HashMap::new();
        let titles = |job: &JobInfo| {
            needs.titles.then(|| {
                (
                    job.name.clone(),
                    weaver_server_core::ingest::original_release_title(&job.name, &job.metadata),
                )
            })
        };
        // Other classes' rows fall in among the queue's rows by when each
        // was added, as the job list orders them.
        let mut owned = inner.owned_rows().peekable();
        let push_owned = |walk: &mut QueueWalk,
                          category_index: &mut HashMap<String, u32>,
                          source: RowSource,
                          job: &JobInfo| {
            let category = walk.category_of(category_index, job);
            walk.rows.push(WalkedRow {
                id: job.job_id,
                state: queue_item_state(QueueStateFacts::of_job(job)),
                protocol: job.protocol.into(),
                source,
                priority: QueuePriority::from_metadata(&job.metadata),
                category,
                total_bytes: job.total_bytes,
                downloaded_bytes: job.downloaded_bytes,
                remaining: job.remaining_bytes.min(job.wanted_bytes),
                wanted: job.wanted_bytes,
                progress: job_progress(job),
                rate: job
                    .phase_progress
                    .iter()
                    .filter_map(|phase| phase.rate_bps)
                    .max()
                    .unwrap_or_default(),
                propagating: false,
                titles: titles(job),
            });
            walk.leading += usize::from(walk.rows.last().is_some_and(WalkedRow::leads));
        };
        for row in &inner.jobs {
            let view = row.view(&inner.globals);
            let job = view.job();
            while let Some((protocol, index, owned_job)) = owned.next_if(|(_, _, owned_job)| {
                owned_job.created_at_epoch_ms < job.created_at_epoch_ms
            }) {
                let source = RowSource::Owned(protocol, index);
                push_owned(&mut walk, &mut category_index, source, owned_job);
            }
            let category = walk.category_of(&mut category_index, job);
            walk.rows.push(WalkedRow {
                id: row.id,
                state: row_state(&view),
                protocol: job.protocol.into(),
                source: RowSource::Queue,
                priority: QueuePriority::from_metadata(&job.metadata),
                category,
                total_bytes: job.total_bytes,
                downloaded_bytes: job.downloaded_bytes,
                remaining: job.remaining_bytes.min(job.wanted_bytes),
                wanted: job.wanted_bytes,
                progress: job_progress(job),
                rate: view
                    .phase_progress()
                    .iter()
                    .filter_map(|phase| phase.rate_bps)
                    .max()
                    .unwrap_or_default(),
                propagating: view.download_wait_reason().is_some_and(|wait| {
                    wait.code()
                        == Some(weaver_server_core::jobs::wait_reason::WaitCode::Propagation)
                }),
                titles: titles(job),
            });
            walk.leading += usize::from(walk.rows.last().is_some_and(WalkedRow::leads));
        }
        for (protocol, index, owned_job) in owned {
            let source = RowSource::Owned(protocol, index);
            push_owned(&mut walk, &mut category_index, source, owned_job);
        }
        walk
    }

    // The index of the job's category name, added to the walk's names the
    // first time it is seen; `None` for no category.
    fn category_of(&mut self, names: &mut HashMap<String, u32>, job: &JobInfo) -> Option<u32> {
        job.category.as_deref().map(|name| {
            if let Some(index) = names.get(name) {
                return *index;
            }
            let index = self.category_names.len() as u32;
            self.category_names.push(name.to_string());
            names.insert(name.to_string(), index);
            index
        })
    }

    fn category(&self, row: &WalkedRow) -> &str {
        row.category
            .map_or("", |index| self.category_names[index as usize].as_str())
    }

    /// Every category a queued job carries, sorted.
    pub(crate) fn categories(&self) -> Vec<String> {
        let mut names = self.category_names.clone();
        names.sort();
        names
    }

    /// The queue's totals: counts by state and bytes, over every row.
    pub(crate) fn summary(
        &self,
        metrics: &weaver_server_core::operations::metrics::MetricsSnapshot,
    ) -> QueueSummary {
        let mut summary = QueueSummary::empty(metrics);
        for row in &self.rows {
            summary.total_items += 1;
            summary.total_bytes += row.total_bytes;
            summary.downloaded_bytes += row.downloaded_bytes;
            summary.count_state(row.state);
        }
        summary
    }

    /// Queue order: transferring jobs first, fastest first, then the rest
    /// as queued. Time left counts in this order.
    fn download_cmp(&self, left: usize, right: usize) -> Ordering {
        let (left_row, right_row) = (&self.rows[left], &self.rows[right]);
        right_row
            .leads()
            .cmp(&left_row.leads())
            .then_with(|| {
                if !left_row.leads() {
                    return Ordering::Equal;
                }
                right_row
                    .download_rank()
                    .cmp(&left_row.download_rank())
                    .then_with(|| right_row.rate.cmp(&left_row.rate))
            })
            .then_with(|| left.cmp(&right))
    }

    /// The default page order: section by section as the screen draws them
    /// (active, paused, queued, failed), queue order within each. Sorted in
    /// place, with no copy of the indexes.
    fn display_order(&self, indexes: &mut [usize]) {
        indexes.sort_unstable_by(|&left, &right| {
            self.rows[left]
                .group_rank()
                .cmp(&self.rows[right].group_rank())
                .then_with(|| self.download_cmp(left, right))
        });
    }
}

/// Lowercases and turns the release-name separators `.`, `_` and `-` into
/// single spaces, so `The_Office-S02` and `the office s02` read alike.
fn normalize_search_text(text: &str) -> String {
    let lowered = text.to_lowercase();
    lowered
        .split(|c: char| c.is_whitespace() || matches!(c, '.' | '_' | '-'))
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// A queue search: words in any order, every one required, each a
/// LIKE-style pattern where `%` or `*` stands for any run of characters.
/// `office s02` and `s02 office` both find `The.Office.S02E01`, and
/// `office%1080` finds it too.
struct SearchQuery {
    /// Each word split at its wildcards; the pieces must appear in order.
    words: Vec<Vec<String>>,
}

impl SearchQuery {
    fn parse(search: &str) -> Option<Self> {
        let words: Vec<Vec<String>> = normalize_search_text(search)
            .split(' ')
            .map(|word| {
                word.split(['%', '*'])
                    .filter(|piece| !piece.is_empty())
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
            .filter(|pieces| !pieces.is_empty())
            .collect();
        (!words.is_empty()).then_some(Self { words })
    }

    /// Whether every word matches at least one of the texts, which must
    /// already be normalised.
    fn matches_all(&self, texts: &[&str]) -> bool {
        self.words
            .iter()
            .all(|pieces| texts.iter().any(|text| like_contains(text, pieces)))
    }
}

/// SQL `LIKE '%a%b%'`: the pieces appear in `text` in order.
fn like_contains(text: &str, pieces: &[String]) -> bool {
    let mut rest = text;
    for piece in pieces {
        match rest.find(piece.as_str()) {
            Some(at) => rest = &rest[at + piece.len()..],
            None => return false,
        }
    }
    true
}

/// Which rows a page or a batch keeps. One predicate serves both.
///
/// The state, priority and category lists are read once per request: states
/// and priorities into their distinct values, which are never more than the
/// variants, and categories into a set, so testing a row costs the same however
/// long the lists are.
pub(crate) struct QueueSelection<'a> {
    search: Option<SearchQuery>,
    protocol: Option<ProtocolGql>,
    states: Option<Vec<QueueItemState>>,
    priorities: Option<Vec<QueuePriority>>,
    categories: Option<HashSet<&'a str>>,
    // A tag the job carries, the empty one naming jobs with none, read
    // against `tags`. With no tags given, no job passes a tag.
    tag: Option<&'a str>,
    tags: Option<&'a TagSnapshot>,
}

fn distinct<T: Copy + PartialEq>(values: Option<&Vec<T>>) -> Option<Vec<T>> {
    let values = values.filter(|values| !values.is_empty())?;
    let mut distinct = Vec::new();
    for value in values {
        if !distinct.contains(value) {
            distinct.push(*value);
        }
    }
    Some(distinct)
}

impl<'a> QueueSelection<'a> {
    pub(crate) fn of_page(input: &'a QueuePageInput) -> Self {
        Self::new(
            input.search.as_deref(),
            input.protocol,
            input.states.as_ref(),
            input.priorities.as_ref(),
            input.categories.as_ref(),
            input.tag.as_deref(),
        )
    }

    pub(crate) fn of_input(input: &'a QueueSelectionInput) -> Self {
        Self::new(
            input.search.as_deref(),
            input.protocol,
            input.states.as_ref(),
            input.priorities.as_ref(),
            input.categories.as_ref(),
            input.tag.as_deref(),
        )
    }

    fn new(
        search: Option<&str>,
        protocol: Option<ProtocolGql>,
        states: Option<&'a Vec<QueueItemState>>,
        priorities: Option<&'a Vec<QueuePriority>>,
        categories: Option<&'a Vec<String>>,
        tag: Option<&'a str>,
    ) -> Self {
        Self {
            search: search.and_then(SearchQuery::parse),
            protocol,
            states: distinct(states),
            priorities: distinct(priorities),
            categories: categories
                .filter(|categories| !categories.is_empty())
                .map(|categories| categories.iter().map(String::as_str).collect()),
            tag,
            tags: None,
        }
    }

    /// The tags a tag filter reads.
    pub(crate) fn tagged(mut self, tags: Option<&'a TagSnapshot>) -> Self {
        self.tags = tags;
        self
    }

    /// Whether the selection keeps every job: no search, protocol, state,
    /// priority, category or tag filter.
    pub(crate) fn is_unfiltered(&self) -> bool {
        self.search.is_none()
            && self.protocol.is_none()
            && self.states.is_none()
            && self.priorities.is_none()
            && self.categories.is_none()
            && self.tag.is_none()
    }

    pub(crate) fn needs(&self, sort: Option<QueueSortField>) -> WalkNeeds {
        WalkNeeds {
            titles: self.search.is_some() || sort == Some(QueueSortField::Name),
        }
    }

    // Search, priorities and tag: the stage category counts are taken after.
    fn matches_search(&self, row: &WalkedRow) -> bool {
        if self
            .priorities
            .as_ref()
            .is_some_and(|priorities| !priorities.contains(&row.priority))
        {
            return false;
        }
        if let Some(tag) = self.tag
            && !self.tags.is_some_and(|tags| tags.passes(row.id, tag))
        {
            return false;
        }
        let Some(search) = self.search.as_ref() else {
            return true;
        };
        let Some((name, original_title)) = row.titles.as_ref() else {
            return false;
        };
        let plain_name = normalize_search_text(name);
        if search.matches_all(&[plain_name.as_str()]) {
            return true;
        }
        let display_title =
            weaver_server_core::ingest::derive_release_name(Some(original_title), Some(name));
        let display_name = normalize_search_text(&queue_page_display_name(
            original_title,
            name,
            &display_title,
        ));
        let display_title = normalize_search_text(&display_title);
        search.matches_all(&[
            plain_name.as_str(),
            display_name.as_str(),
            display_title.as_str(),
        ])
    }

    // Categories: the stage state counts are taken after.
    fn matches_category(&self, walk: &QueueWalk, row: &WalkedRow) -> bool {
        self.categories
            .as_ref()
            .is_none_or(|categories| categories.contains(walk.category(row)))
    }

    // Protocol: counted beside categories, each under the other's filter.
    fn matches_protocol(&self, row: &WalkedRow) -> bool {
        self.protocol
            .is_none_or(|protocol| protocol == row.protocol)
    }

    fn matches_state(&self, row: &WalkedRow) -> bool {
        self.states
            .as_ref()
            .is_none_or(|states| states.contains(&row.state))
    }

    /// Ids of every walked row the selection keeps, in queue order.
    pub(crate) fn ids(&self, walk: &QueueWalk) -> Vec<JobId> {
        walk.rows
            .iter()
            .filter(|row| {
                self.matches_search(row)
                    && self.matches_protocol(row)
                    && self.matches_category(walk, row)
                    && self.matches_state(row)
            })
            .map(|row| row.id)
            .collect()
    }
}

/// A page's rows (ids, in page order) and its counts, before the rows
/// themselves are read.
pub(crate) struct PagePlan {
    pub(crate) ids: Vec<JobId>,
    // Where each page row's report is read from, in page order.
    sources: Vec<RowSource>,
    pub(crate) total_count: u32,
    pub(crate) category_counts: Vec<QueueCategoryCount>,
    pub(crate) protocol_counts: Vec<QueueProtocolCount>,
    pub(crate) state_counts: Vec<QueueStateCount>,
    pub(crate) remaining_bytes: u64,
    pub(crate) eta_total_bytes: u64,
    pub(crate) eta_downloaded_bytes: u64,
    pub(crate) eta_through: Vec<QueueEtaBytes>,
}

fn sort_name(row: &WalkedRow) -> String {
    let Some((name, original_title)) = row.titles.as_ref() else {
        return String::new();
    };
    // The display title is the fallback only when both names are blank.
    if original_title.trim().is_empty() && name.trim().is_empty() {
        let display_title =
            weaver_server_core::ingest::derive_release_name(Some(original_title), Some(name));
        return queue_page_display_name(original_title, name, &display_title);
    }
    queue_page_display_name(original_title, name, "")
}

// Where a state sorts among the states: by the name a list shows it under,
// so moving is after finalizing a download, and checking is verifying.
const fn state_order(state: QueueItemState) -> u8 {
    match state {
        QueueItemState::AwaitingQueueScripts => 0,
        QueueItemState::CheckingFiles => 1,
        QueueItemState::Completed => 2,
        QueueItemState::Downloading => 3,
        QueueItemState::Extracting => 4,
        QueueItemState::Failed => 5,
        QueueItemState::FetchingMetadata => 6,
        QueueItemState::FetchingRepairData => 7,
        QueueItemState::FinalizingDownload => 8,
        QueueItemState::Finalizing => 9,
        QueueItemState::Paused => 10,
        QueueItemState::PostProcessing => 11,
        QueueItemState::Queued => 12,
        QueueItemState::Repairing => 13,
        QueueItemState::Seeding => 14,
        QueueItemState::Stalled => 15,
        QueueItemState::Checking | QueueItemState::Verifying => 16,
    }
}

/// What a page answer carries beyond its counts.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PageWants {
    /// The page's rows and their time left. A totals-only answer (the
    /// screen-wide counts every screen reads) asks for neither, and is then
    /// planned without listing, ordering or copying any row.
    pub(crate) rows: bool,
    /// The rows' writes to disk, read once for the page.
    pub(crate) disk_write: bool,
}

impl PagePlan {
    pub(crate) fn plan(
        walk: &QueueWalk,
        input: &QueuePageInput,
        wants: PageWants,
        tags: Option<&TagSnapshot>,
    ) -> Self {
        let selection = QueueSelection::of_page(input).tagged(tags);

        // Everything a page counts follows from three nested stages: search
        // (with priorities), then categories and protocol (each counted under
        // the other), then states.
        let mut category_counts: HashMap<&str, u32> = HashMap::new();
        let mut protocol_counts: Vec<(ProtocolGql, u32)> = Vec::new();
        let mut state_counts: Vec<(QueueItemState, u32)> = Vec::new();
        let mut matching: Vec<usize> = if wants.rows {
            Vec::with_capacity(walk.rows.len())
        } else {
            Vec::new()
        };
        let mut total_count = 0u32;
        for (index, row) in walk.rows.iter().enumerate() {
            if !selection.matches_search(row) {
                continue;
            }
            let in_protocol = selection.matches_protocol(row);
            let in_category = selection.matches_category(walk, row);
            if in_protocol {
                *category_counts.entry(walk.category(row)).or_default() += 1;
            }
            if in_category {
                match protocol_counts
                    .iter_mut()
                    .find(|(protocol, _)| *protocol == row.protocol)
                {
                    Some((_, count)) => *count += 1,
                    None => protocol_counts.push((row.protocol, 1)),
                }
            }
            if !(in_protocol && in_category) {
                continue;
            }
            match state_counts
                .iter_mut()
                .find(|(state, _)| *state == row.state)
            {
                Some((_, count)) => *count += 1,
                None => state_counts.push((row.state, 1)),
            }
            if selection.matches_state(row) {
                total_count = total_count.saturating_add(1);
                if wants.rows {
                    matching.push(index);
                }
            }
        }

        let page: &[usize] = if wants.rows {
            match input.sort_field {
                None => walk.display_order(&mut matching),
                Some(field) => sorted(walk, &mut matching, field, input.sort_direction),
            }
            let page_size = (input.page_size as usize).clamp(1, MAX_QUEUE_PAGE_SIZE);
            let offset = (input.page_index as usize)
                .saturating_mul(page_size)
                .min(matching.len());
            let end = offset.saturating_add(page_size).min(matching.len());
            &matching[offset..end]
        } else {
            &[]
        };

        let eta = EtaTotals::of(walk, page);

        let mut category_counts: Vec<QueueCategoryCount> = category_counts
            .into_iter()
            .map(|(category, count)| QueueCategoryCount {
                category: category.to_string(),
                count,
            })
            .collect();
        category_counts.sort_by(|left, right| left.category.cmp(&right.category));

        PagePlan {
            ids: page.iter().map(|&index| walk.rows[index].id).collect(),
            sources: page.iter().map(|&index| walk.rows[index].source).collect(),
            total_count,
            category_counts,
            protocol_counts: protocol_counts
                .into_iter()
                .map(|(protocol, count)| QueueProtocolCount { protocol, count })
                .collect(),
            state_counts: state_counts
                .into_iter()
                .map(|(state, count)| QueueStateCount { state, count })
                .collect(),
            remaining_bytes: eta.remaining_bytes,
            eta_total_bytes: eta.total_bytes,
            eta_downloaded_bytes: eta.downloaded_bytes,
            eta_through: eta.through,
        }
    }
}

/// The queue's byte totals and each page row's bytes through, in one pass
/// over the rows. Time left counts every job ahead in queue order, filters
/// aside; only the jobs that lead the queue (transferring, or with a rate)
/// are listed, to be ranked, and nothing is kept per row.
struct EtaTotals {
    remaining_bytes: u64,
    total_bytes: u64,
    downloaded_bytes: u64,
    through: Vec<QueueEtaBytes>,
}

impl EtaTotals {
    fn of(walk: &QueueWalk, page: &[usize]) -> Self {
        // A page row's slot by its row index. An empty page allocates none.
        let slots: HashMap<usize, usize> = page
            .iter()
            .enumerate()
            .map(|(slot, &index)| (index, slot))
            .collect();
        let slot = |index: usize| slots.get(&index).copied();
        let mut through: Vec<Option<u64>> = vec![None; page.len()];
        // Only a page ranks the leading jobs; a totals answer lists none.
        let mut leads: Vec<usize> = if page.is_empty() {
            Vec::new()
        } else {
            Vec::with_capacity(walk.leading)
        };
        let (mut remaining_bytes, mut total_bytes, mut downloaded_bytes) = (0u64, 0u64, 0u64);
        // Bytes of the waiting jobs that do not lead, ahead of and including
        // each one, in queue position.
        let mut trailing = 0u64;
        for (index, row) in walk.rows.iter().enumerate() {
            if row.awaits_download() {
                remaining_bytes += row.remaining_bytes();
            }
            if !row.counts_toward_eta() {
                continue;
            }
            // Both in the declared bytes the remaining counts, so the bytes
            // the time-left speed samples move as the remaining falls.
            total_bytes += row.wanted;
            downloaded_bytes += row.wanted - row.remaining;
            if row.leads() {
                if !page.is_empty() {
                    leads.push(index);
                }
                continue;
            }
            trailing += row.remaining_bytes();
            if !page.is_empty()
                && let Some(slot) = slot(index)
            {
                through[slot] = Some(trailing);
            }
        }
        if !page.is_empty() {
            leads.sort_unstable_by(|&left, &right| walk.download_cmp(left, right));
            let mut ahead = 0u64;
            for &index in &leads {
                ahead += walk.rows[index].remaining_bytes();
                if let Some(slot) = slot(index) {
                    through[slot] = Some(ahead);
                }
            }
            // Every leading job is ahead of every one that does not lead.
            for (slot, bytes) in through.iter_mut().enumerate() {
                if let Some(bytes) = bytes
                    && !walk.rows[page[slot]].leads()
                {
                    *bytes += ahead;
                }
            }
        }
        EtaTotals {
            remaining_bytes,
            total_bytes,
            downloaded_bytes,
            through: page
                .iter()
                .zip(through)
                .filter_map(|(&index, bytes)| {
                    bytes.map(|bytes_through| QueueEtaBytes {
                        id: walk.rows[index].id.0,
                        bytes_through,
                    })
                })
                .collect(),
        }
    }
}

fn sorted(
    walk: &QueueWalk,
    indexes: &mut [usize],
    field: QueueSortField,
    direction: Option<QueueSortDirection>,
) {
    // Names are worked out once per row, never per comparison, each as a
    // folded key and the raw name that breaks a tie between equal keys.
    let names: HashMap<usize, (String, String)> = if field == QueueSortField::Name {
        indexes
            .iter()
            .map(|&index| {
                let name = sort_name(&walk.rows[index]);
                (index, (fold_name(&name), name))
            })
            .collect()
    } else {
        HashMap::new()
    };
    let by_field = |left: usize, right: usize| -> Ordering {
        let (left_row, right_row) = (&walk.rows[left], &walk.rows[right]);
        match field {
            QueueSortField::Name => names[&left].cmp(&names[&right]),
            QueueSortField::State => state_order(left_row.state).cmp(&state_order(right_row.state)),
            QueueSortField::Priority => left_row.priority.rank().cmp(&right_row.priority.rank()),
            QueueSortField::Category => {
                let category = |row: &WalkedRow| match row.category {
                    Some(_) => walk.category(row),
                    None => "\u{2014}",
                };
                category(left_row).cmp(category(right_row))
            }
            QueueSortField::Progress => left_row.progress.total_cmp(&right_row.progress),
            QueueSortField::Size => left_row.total_bytes.cmp(&right_row.total_bytes),
        }
    };
    // Section by section as the screen draws them, the field within each.
    indexes.sort_unstable_by(|&left, &right| {
        let (left_row, right_row) = (&walk.rows[left], &walk.rows[right]);
        let order = match direction.unwrap_or(QueueSortDirection::Desc) {
            QueueSortDirection::Asc => by_field(left, right),
            QueueSortDirection::Desc => by_field(left, right).reverse(),
        };
        left_row
            .group_rank()
            .cmp(&right_row.group_rank())
            .then(order)
            .then_with(|| left_row.id.0.cmp(&right_row.id.0))
    });
}

/// A name as a sort compares it: lower case, with the accents of Latin
/// letters dropped, so "alpha", "Beta", "Émile" and "Zulu" sort in that
/// order, as a reader's alphabet has them.
pub(crate) fn fold_name(name: &str) -> String {
    let mut folded = String::with_capacity(name.len());
    for lower in name.chars().flat_map(char::to_lowercase) {
        match lower {
            // Combining accents, as a decomposed name carries them.
            '\u{0300}'..='\u{036F}' => {}
            'ß' => folded.push_str("ss"),
            'ĳ' => folded.push_str("ij"),
            'æ' => folded.push_str("ae"),
            'œ' => folded.push_str("oe"),
            _ => folded.push(base_letter(lower)),
        }
    }
    folded
}

// The Latin-1 and Latin Extended-A letters, in code point order from
// U+0100, as the letter each is an accented form of: one run per letter.
const EXTENDED_A: [(char, u8); 21] = [
    ('a', 6),
    ('c', 8),
    ('d', 4),
    ('e', 10),
    ('g', 8),
    ('h', 4),
    ('i', 10),
    ('i', 2),
    ('j', 2),
    ('k', 3),
    ('l', 10),
    ('n', 9),
    ('o', 8),
    ('r', 6),
    ('s', 8),
    ('t', 6),
    ('u', 12),
    ('w', 2),
    ('y', 3),
    ('z', 6),
    ('s', 1),
];

fn base_letter(letter: char) -> char {
    match letter {
        'à'..='å' => 'a',
        'ç' => 'c',
        'è'..='ë' => 'e',
        'ì'..='ï' => 'i',
        'ð' => 'd',
        'ñ' => 'n',
        'ò'..='ö' | 'ø' => 'o',
        'ù'..='ü' => 'u',
        'ý' | 'ÿ' => 'y',
        '\u{0100}'..='\u{017F}' => {
            let mut offset = letter as u32 - 0x0100;
            for (base, run) in EXTENDED_A {
                if offset < u32::from(run) {
                    return base;
                }
                offset -= u32::from(run);
            }
            letter
        }
        _ => letter,
    }
}

/// One page as a page answer reads it: the walk, the plan and the page's
/// rows, all read under one queue lock, with the queue revision they show.
pub(crate) struct PageRead {
    pub(crate) walk: QueueWalk,
    pub(crate) plan: PagePlan,
    pub(crate) rows: Vec<JobInfo>,
    pub(crate) revision: u64,
}

impl PageRead {
    pub(crate) fn read(
        state: &SharedPipelineState,
        input: &QueuePageInput,
        wants: PageWants,
        tags: Option<&TagSnapshot>,
    ) -> Self {
        let needs = QueueSelection::of_page(input).needs(input.sort_field);
        state.read_queue(|inner| {
            let walk = QueueWalk::of(inner, needs);
            let plan = PagePlan::plan(&walk, input, wants, tags);
            let rows = plan
                .ids
                .iter()
                .zip(&plan.sources)
                .filter_map(|(id, source)| match source {
                    RowSource::Queue => inner.row(*id).map(|row| row.info(&inner.globals)),
                    RowSource::Owned(protocol, index) => {
                        inner.owned(*protocol).get(*index).cloned()
                    }
                })
                .collect();
            PageRead {
                walk,
                plan,
                rows,
                revision: state.queue_revision(),
            }
        })
    }
}

/// Copies the queued rows `filter` keeps, in queue order, as a listing shows
/// them: no per-file bytes, server attribution or discards. The torrents fall
/// in among them by when each was added. The first `skip` kept rows are
/// passed over and at most `take` are copied; the rest are matched in place.
pub(crate) fn read_listing(
    state: &SharedPipelineState,
    filter: Option<&PreparedQueueFilter>,
    skip: usize,
    take: usize,
) -> Vec<JobInfo> {
    state.read_queue(|inner| {
        let mut owned = inner.owned_rows().map(|(_, _, job)| job).peekable();
        let mut listing = Vec::new();
        let mut skipped = 0;
        // Whether a kept row is passed over, copied, or ends the listing.
        let mut keep = |listing: &mut Vec<JobInfo>, info: &dyn Fn() -> JobInfo| {
            if skipped < skip {
                skipped += 1;
            } else if listing.len() < take {
                listing.push(info());
            }
            listing.len() < take
        };
        for row in &inner.jobs {
            let view = row.view(&inner.globals);
            let created_at = view.job().created_at_epoch_ms;
            while let Some(job) = owned.next_if(|job| job.created_at_epoch_ms < created_at) {
                if matches_info_filter_prepared(job, filter) && !keep(&mut listing, &|| job.clone())
                {
                    return listing;
                }
            }
            if matches_view_filter_prepared(&view, filter)
                && !keep(&mut listing, &|| view.list_info())
            {
                return listing;
            }
        }
        for job in owned {
            if matches_info_filter_prepared(job, filter) && !keep(&mut listing, &|| job.clone()) {
                break;
            }
        }
        listing
    })
}

/// Copies one row, found through the position index, or another class's.
pub(crate) fn read_row(state: &SharedPipelineState, id: JobId) -> Option<JobInfo> {
    state.read_queue(|inner| {
        inner
            .row(id)
            .map(|row| row.info(&inner.globals))
            .or_else(|| inner.owned_job(id).cloned())
    })
}

/// The queue's totals, counted under the lock without copying a row.
pub(crate) fn summary(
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

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_server_core::{DownloadState, JobStatus, PipelineMetrics, PostState, RunState};

    fn search_finds(search: &str, name: &str) -> bool {
        let query = SearchQuery::parse(search).expect("a non-empty search");
        query.matches_all(&[normalize_search_text(name).as_str()])
    }

    #[test]
    fn search_words_match_in_any_order_across_separators() {
        let name = "The_Office-S02E01.1080p.WEB-DL";
        for search in [
            "office s02",
            "s02 office",
            "OFFICE",
            "office.s02",
            "office web dl",
            "web-dl",
            "the_office",
        ] {
            assert!(search_finds(search, name), "{search} missed");
        }
        for search in ["offce", "office s03", "office 720p"] {
            assert!(!search_finds(search, name), "{search} matched");
        }
    }

    #[test]
    fn search_wildcards_follow_like() {
        let name = "The.Office.S02E01.1080p.WEB-DL";
        for search in ["office%1080", "office*1080", "s0%e01", "%web%", "the%dl"] {
            assert!(search_finds(search, name), "{search} missed");
        }
        // The pieces of a pattern must appear in order.
        assert!(!search_finds("1080%office", name));
        assert!(SearchQuery::parse(" % * . _ ").is_none());
    }

    fn job(id: u64, status: JobStatus, category: Option<&str>, total_bytes: u64) -> JobInfo {
        let (download_state, run_state, post_state) = match status {
            JobStatus::Downloading => (
                DownloadState::Downloading,
                RunState::Active,
                PostState::Idle,
            ),
            JobStatus::Paused => (DownloadState::Queued, RunState::Paused, PostState::Idle),
            JobStatus::Extracting => (
                DownloadState::Complete,
                RunState::Active,
                PostState::Extracting,
            ),
            JobStatus::Failed { .. } => (DownloadState::Failed, RunState::Active, PostState::Idle),
            _ => (DownloadState::Queued, RunState::Active, PostState::Idle),
        };
        JobInfo {
            send_wait: None,
            output_share: None,
            failure: None,
            job_id: JobId(id),
            protocol: Default::default(),
            job_hash: None,
            name: format!("Show.{id:05}.1080p"),
            status,
            download_state,
            finalizing_download: false,
            fetching_repair_data: false,
            post_state,
            run_state,
            progress: 0.0,
            total_bytes,
            downloaded_bytes: 0,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            phase_progress: Vec::new(),
            failed_bytes: 0,
            health: 1000,
            critical_health: None,
            feed_stop: None,
            terminal_discards: Vec::new(),
            total_files: 1,
            completed_files: 0,
            file_remaining_bytes: Vec::new(),
            file_parked_bytes: Vec::new(),
            remaining_bytes: total_bytes,
            wanted_bytes: total_bytes,
            remaining_par_files: 0,
            password: None,
            category: category.map(str::to_string),
            metadata: Default::default(),
            output_dir: None,
            server_attribution: Vec::new(),
            failure_cause: None,
            error: None,
            download_wait_reason: None,
            download_retry_at_epoch_ms: None,
            disk_need_bytes: None,
            disk_free_bytes: None,
            created_at_epoch_ms: 0.0,
        }
    }

    fn page_input(page_index: u32, page_size: u32) -> QueuePageInput {
        QueuePageInput {
            page_index,
            page_size,
            search: None,
            protocol: None,
            states: None,
            priorities: None,
            categories: None,
            tag: None,
            sort_field: None,
            sort_direction: None,
        }
    }

    // The listing keeps, skips and takes exactly the rows that filtering the
    // queue items of every row would, in the same order.
    #[test]
    fn a_filtered_listing_matches_filtering_every_queue_item() {
        use weaver_server_core::jobs::job_failure::JobFailure;

        use super::super::types::{
            AttributeInput, QueueFilterInput, matches_queue_filter_prepared, queue_item_from_job,
        };
        let statuses = [
            JobStatus::Queued,
            JobStatus::Downloading,
            JobStatus::Paused,
            JobStatus::Extracting,
            JobStatus::Failed {
                error: JobFailure::unclassified("invented"),
            },
        ];
        let categories = [None, Some("tv"), Some("movies")];
        let jobs: Vec<JobInfo> = (1..=90)
            .map(|id| {
                let mut info = job(
                    id,
                    statuses[(id % 5) as usize].clone(),
                    categories[(id % 3) as usize],
                    10,
                );
                if id.is_multiple_of(4) {
                    info.metadata = vec![("tvdbId".to_string(), format!("{}", id % 8))].into();
                }
                if id.is_multiple_of(7) {
                    weaver_server_core::ingest::metadata::edit_shared(&mut info.metadata, |list| {
                        list.push((
                            weaver_server_core::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
                            format!("request-{id}"),
                        ))
                    });
                }
                info
            })
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let filters = [
            None,
            Some(QueueFilterInput::default()),
            Some(QueueFilterInput {
                states: Some(vec![QueueItemState::Downloading, QueueItemState::Paused]),
                ..Default::default()
            }),
            Some(QueueFilterInput {
                category: Some("tv".to_string()),
                item_ids: Some((1..=60).collect()),
                ..Default::default()
            }),
            Some(QueueFilterInput {
                has_attribute_key: Some("tvdbId".to_string()),
                ..Default::default()
            }),
            Some(QueueFilterInput {
                attribute_equals: Some(AttributeInput {
                    key: "tvdbId".to_string(),
                    value: "4".to_string(),
                }),
                ..Default::default()
            }),
            Some(QueueFilterInput {
                has_attribute_key: Some(
                    weaver_server_core::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
                ),
                ..Default::default()
            }),
        ];
        let every_item: Vec<_> = state.read_queue(|inner| {
            inner
                .jobs
                .iter()
                .map(|row| queue_item_from_job(&row.view(&inner.globals).list_info()))
                .collect()
        });
        for filter in &filters {
            let prepared = PreparedQueueFilter::new(filter.as_ref());
            for (skip, take) in [(0, usize::MAX), (0, 5), (7, 3), (200, 5)] {
                let expected: Vec<_> = every_item
                    .iter()
                    .filter(|item| matches_queue_filter_prepared(item, prepared.as_ref()))
                    .skip(skip)
                    .take(take)
                    .cloned()
                    .collect();
                let listed: Vec<_> = read_listing(&state, prepared.as_ref(), skip, take)
                    .iter()
                    .map(queue_item_from_job)
                    .collect();
                assert_eq!(listed, expected, "{filter:?} skip={skip} take={take}");
            }
        }
    }

    const ROWS: PageWants = PageWants {
        rows: true,
        disk_write: false,
    };
    const TOTALS: PageWants = PageWants {
        rows: false,
        disk_write: false,
    };

    fn ids(plan: &PagePlan) -> Vec<u64> {
        plan.ids.iter().map(|id| id.0).collect()
    }

    #[test]
    fn a_default_page_is_a_range_of_queue_order_with_downloads_first() {
        let jobs = (1..=1_200)
            .map(|id| {
                let status = if id == 700 || id == 900 {
                    JobStatus::Downloading
                } else {
                    JobStatus::Queued
                };
                job(id, status, None, 10)
            })
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let walk = QueueWalk::read(&state, WalkNeeds::default());
        assert_eq!(walk.rows.len(), 1_200);

        let first = PagePlan::plan(&walk, &page_input(0, 500), ROWS, None);
        assert_eq!(first.total_count, 1_200);
        let mut expected = vec![700, 900];
        expected.extend((1..=498).collect::<Vec<_>>());
        assert_eq!(ids(&first), expected);

        let last = PagePlan::plan(&walk, &page_input(2, 500), ROWS, None);
        let expected: Vec<u64> = (1_001..=1_200).collect();
        assert_eq!(ids(&last), expected);

        // Time left counts every waiting job ahead in queue order, so a row on
        // the last page counts the pages before it.
        let through: HashMap<u64, u64> = last
            .eta_through
            .iter()
            .map(|eta| (eta.id, eta.bytes_through))
            .collect();
        assert_eq!(through[&1_200], 12_000);
        assert_eq!(last.remaining_bytes, 12_000);
        assert_eq!(last.eta_total_bytes, 12_000);

        let summary = walk.summary(&state.metrics_snapshot());
        assert_eq!(summary.total_items, 1_200);
        assert_eq!(summary.queued_items, 1_198);
        assert_eq!(summary.active_items, 2);
    }

    #[test]
    fn a_filtered_page_counts_each_facet_before_its_own_filter() {
        let mut jobs = Vec::new();
        for id in 1..=60u64 {
            let category = match id % 3 {
                0 => Some("tv"),
                1 => Some("movies"),
                _ => None,
            };
            let status = if id.is_multiple_of(4) {
                JobStatus::Paused
            } else {
                JobStatus::Queued
            };
            jobs.push(job(id, status, category, id * 100));
        }
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let mut input = page_input(0, 5);
        input.search = Some("show 0001".to_string());
        input.categories = Some(vec!["tv".to_string(), String::new()]);
        input.states = Some(vec![QueueItemState::Queued]);
        input.sort_field = Some(QueueSortField::Size);
        input.sort_direction = Some(QueueSortDirection::Desc);
        let selection = QueueSelection::of_page(&input);
        let walk = QueueWalk::read(&state, selection.needs(input.sort_field));
        let plan = PagePlan::plan(&walk, &input, ROWS, None);

        // Each word matches anywhere in the name, as LIKE '%0001%' does:
        // "show 0001" finds Show.00001 and Show.00010..=00019.
        let searched: Vec<u64> = std::iter::once(1).chain(10..=19).collect();
        let in_category: Vec<u64> = searched.iter().copied().filter(|id| id % 3 != 1).collect();
        let mut expected: Vec<u64> = in_category
            .iter()
            .copied()
            .filter(|id| !id.is_multiple_of(4))
            .collect();
        assert_eq!(plan.total_count as usize, expected.len());
        expected.sort_by(|left, right| right.cmp(left));
        expected.truncate(5);
        assert_eq!(ids(&plan), expected);

        let count_of = |category: &str| {
            plan.category_counts
                .iter()
                .find(|count| count.category == category)
                .map_or(0, |count| count.count)
        };
        assert_eq!(
            count_of("tv"),
            searched.iter().filter(|id| id.is_multiple_of(3)).count() as u32
        );
        assert_eq!(
            count_of("movies"),
            searched.iter().filter(|id| *id % 3 == 1).count() as u32
        );
        assert_eq!(
            count_of(""),
            searched.iter().filter(|id| *id % 3 == 2).count() as u32
        );
        let paused = plan
            .state_counts
            .iter()
            .find(|count| count.state == QueueItemState::Paused)
            .map_or(0, |count| count.count);
        assert_eq!(
            paused,
            in_category.iter().filter(|id| id.is_multiple_of(4)).count() as u32
        );
    }

    #[test]
    fn a_name_sort_reads_each_name_once_and_orders_by_it() {
        let jobs = [3u64, 1, 2]
            .into_iter()
            .map(|id| job(id, JobStatus::Queued, None, 1))
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let mut input = page_input(0, 10);
        input.sort_field = Some(QueueSortField::Name);
        input.sort_direction = Some(QueueSortDirection::Asc);
        let walk = QueueWalk::read(
            &state,
            QueueSelection::of_page(&input).needs(input.sort_field),
        );
        assert_eq!(
            ids(&PagePlan::plan(&walk, &input, ROWS, None)),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn a_selection_keeps_every_matching_job_in_queue_order() {
        let jobs = (1..=40u64)
            .map(|id| {
                let status = if id.is_multiple_of(2) {
                    JobStatus::Paused
                } else {
                    JobStatus::Queued
                };
                job(id, status, id.is_multiple_of(5).then_some("tv"), 1)
            })
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let input = QueueSelectionInput {
            states: Some(vec![QueueItemState::Paused]),
            categories: Some(vec!["tv".to_string()]),
            ..Default::default()
        };
        let selection = QueueSelection::of_input(&input);
        let walk = QueueWalk::read(&state, selection.needs(None));
        let selected: Vec<u64> = selection.ids(&walk).iter().map(|id| id.0).collect();
        assert_eq!(selected, vec![10, 20, 30, 40]);

        let everything = QueueSelectionInput::default();
        let selection = QueueSelection::of_input(&everything);
        assert_eq!(selection.ids(&walk).len(), 40);
    }

    // The filter lists as given, each searched in full for every row.
    fn reference_ids(walk: &QueueWalk, input: &QueueSelectionInput) -> Vec<JobId> {
        fn given<T: Clone>(values: Option<&Vec<T>>) -> Option<Vec<T>> {
            values.filter(|values| !values.is_empty()).cloned()
        }
        let states = given(input.states.as_ref());
        let priorities = given(input.priorities.as_ref());
        let categories = given(input.categories.as_ref());
        walk.rows
            .iter()
            .filter(|row| {
                priorities
                    .as_ref()
                    .is_none_or(|priorities| priorities.contains(&row.priority))
                    && categories.as_ref().is_none_or(|categories| {
                        let category = walk.category(row);
                        categories.iter().any(|wanted| wanted == category)
                    })
                    && states
                        .as_ref()
                        .is_none_or(|states| states.contains(&row.state))
            })
            .map(|row| row.id)
            .collect()
    }

    #[test]
    fn long_filter_lists_keep_the_same_rows_and_cost_the_same_per_row() {
        let statuses = [
            JobStatus::Queued,
            JobStatus::Paused,
            JobStatus::Downloading,
            JobStatus::Extracting,
        ];
        let categories = [None, Some("tv"), Some("movies"), Some("")];
        let priorities = ["HIGH", "LOW", "normal", ""];
        let jobs = (1..=120u64)
            .map(|id| {
                let mut job = job(
                    id,
                    statuses[id as usize % statuses.len()].clone(),
                    categories[id as usize / 4 % categories.len()],
                    1,
                );
                let priority = priorities[id as usize / 16 % priorities.len()];
                if !priority.is_empty() {
                    job.metadata = vec![(
                        super::super::types::PRIORITY_ATTRIBUTE_KEY.to_string(),
                        priority.to_string(),
                    )]
                    .into();
                }
                job
            })
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let walk = QueueWalk::read(&state, WalkNeeds::default());

        let all_states = [
            QueueItemState::Queued,
            QueueItemState::Paused,
            QueueItemState::Downloading,
            QueueItemState::Extracting,
            QueueItemState::Completed,
        ];
        let all_priorities = [
            QueuePriority::Low,
            QueuePriority::Normal,
            QueuePriority::High,
        ];
        let all_categories = ["tv", "movies", "", "absent"];
        let mut inputs = vec![QueueSelectionInput::default()];
        for repeat in [1usize, 3, 1_000] {
            for skip in 0..3 {
                let pick = |index: usize| !(index + skip).is_multiple_of(3);
                inputs.push(QueueSelectionInput {
                    states: Some(
                        all_states
                            .iter()
                            .enumerate()
                            .filter(|(index, _)| pick(*index))
                            .map(|(_, value)| *value)
                            .cycle()
                            .take(repeat * 4)
                            .collect(),
                    ),
                    priorities: Some(
                        all_priorities
                            .iter()
                            .enumerate()
                            .filter(|(index, _)| pick(*index))
                            .map(|(_, value)| *value)
                            .cycle()
                            .take(repeat * 2)
                            .collect(),
                    ),
                    categories: Some(
                        all_categories
                            .iter()
                            .enumerate()
                            .filter(|(index, _)| pick(*index))
                            .map(|(_, value)| value.to_string())
                            .cycle()
                            .take(repeat * 3)
                            .collect(),
                    ),
                    ..Default::default()
                });
                inputs.push(QueueSelectionInput {
                    states: Some(Vec::new()),
                    categories: Some(vec![all_categories[skip].to_string(); repeat]),
                    ..Default::default()
                });
            }
        }

        for input in &inputs {
            let selection = QueueSelection::of_input(input);
            assert_eq!(
                selection.ids(&walk),
                reference_ids(&walk, input),
                "{input:?}"
            );
            // What each row is tested against: the distinct values, never the
            // list as given.
            assert!(
                selection
                    .states
                    .as_ref()
                    .is_none_or(|states| states.len() <= all_states.len())
            );
            assert!(
                selection
                    .priorities
                    .as_ref()
                    .is_none_or(|priorities| priorities.len() <= all_priorities.len())
            );
            assert!(
                selection
                    .categories
                    .as_ref()
                    .is_none_or(|categories| categories.len() <= all_categories.len())
            );
        }
        // Some selections keep rows and some keep none.
        assert!(
            inputs
                .iter()
                .any(|input| !reference_ids(&walk, input).is_empty())
        );
        assert!(
            inputs
                .iter()
                .any(|input| reference_ids(&walk, input).len() < walk.rows.len())
        );
    }

    #[test]
    fn a_single_row_is_read_through_the_position_index() {
        let jobs = (1..=50u64)
            .map(|id| job(id, JobStatus::Queued, None, 1))
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        assert_eq!(
            read_row(&state, JobId(37)).map(|job| job.job_id),
            Some(JobId(37))
        );
        assert!(read_row(&state, JobId(51)).is_none());
    }

    #[test]
    fn a_page_is_read_with_its_rows_under_one_lock() {
        let jobs = (1..=50u64)
            .map(|id| job(id, JobStatus::Queued, None, 1))
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let read = PageRead::read(&state, &page_input(1, 20), ROWS, None);
        assert_eq!(ids(&read.plan), (21..=40).collect::<Vec<_>>());
        assert_eq!(
            read.rows.iter().map(|job| job.job_id.0).collect::<Vec<_>>(),
            (21..=40).collect::<Vec<_>>()
        );
        assert_eq!(read.revision, state.queue_revision());
    }

    // 6 (review). A job kept for the disk shows what it needs and what the
    // disk leaves on a page and in a listing alike, copied from its row.
    #[test]
    fn a_page_and_a_listing_show_a_kept_job_s_disk_figures() {
        use super::super::types::queue_item_from_job;
        let jobs = (1..=3u64)
            .map(|id| {
                let mut info = job(id, JobStatus::Queued, None, 10);
                if id == 2 {
                    info.disk_need_bytes = Some(4 << 30);
                    info.disk_free_bytes = Some(1 << 30);
                }
                info
            })
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let figures = |rows: &[JobInfo]| -> Vec<(u64, Option<u64>, Option<u64>)> {
            rows.iter()
                .map(queue_item_from_job)
                .map(|item| (item.id, item.disk_need_bytes, item.disk_free_bytes))
                .collect()
        };
        let expected = vec![
            (1, None, None),
            (2, Some(4 << 30), Some(1 << 30)),
            (3, None, None),
        ];
        let page = PageRead::read(&state, &page_input(0, 20), ROWS, None);
        assert_eq!(figures(&page.rows), expected, "the page");
        let listing = read_listing(&state, None, 0, usize::MAX);
        assert_eq!(figures(&listing), expected, "the listing");
    }

    #[test]
    fn every_active_job_leads_the_default_page_then_paused_queued_and_failed() {
        // Queue position 1 500 extracts, 1 600 is paused, 1 700 failed and
        // 1 800 downloads; everything else waits.
        let jobs = (1..=2_000)
            .map(|id| {
                let status = match id {
                    1_500 => JobStatus::Extracting,
                    1_600 => JobStatus::Paused,
                    1_700 => JobStatus::Failed {
                        error: weaver_server_core::jobs::job_failure::JobFailure::unclassified(
                            "lost",
                        ),
                    },
                    1_800 => JobStatus::Downloading,
                    _ => JobStatus::Queued,
                };
                job(id, status, None, 10)
            })
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let walk = QueueWalk::read(&state, WalkNeeds::default());
        let first = PagePlan::plan(&walk, &page_input(0, 4), ROWS, None);
        assert_eq!(ids(&first), vec![1_800, 1_500, 1_600, 1]);
        let last = PagePlan::plan(&walk, &page_input(499, 4), ROWS, None);
        assert_eq!(ids(&last), vec![1_998, 1_999, 2_000, 1_700]);

        // A sort keeps the sections and orders by its field within each.
        let mut by_size = page_input(0, 3);
        by_size.sort_field = Some(QueueSortField::Size);
        assert_eq!(
            ids(&PagePlan::plan(&walk, &by_size, ROWS, None)),
            vec![1_500, 1_800, 1_600]
        );
    }

    #[test]
    fn a_name_sort_ignores_case_and_accents() {
        let names = ["Zulu", "Émile", "alpha", "Beta", "émile", "Alpha"];
        let jobs = names
            .iter()
            .enumerate()
            .map(|(index, name)| {
                let mut job = job(index as u64 + 1, JobStatus::Queued, None, 1);
                job.name = (*name).to_string();
                job
            })
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let mut input = page_input(0, 10);
        input.sort_field = Some(QueueSortField::Name);
        input.sort_direction = Some(QueueSortDirection::Asc);
        let walk = QueueWalk::read(
            &state,
            QueueSelection::of_page(&input).needs(input.sort_field),
        );
        let ordered: Vec<&str> = ids(&PagePlan::plan(&walk, &input, ROWS, None))
            .iter()
            .map(|id| names[*id as usize - 1])
            .collect();
        // Equal folded names fall back to the raw name, capitals first.
        assert_eq!(
            ordered,
            ["Alpha", "alpha", "Beta", "Émile", "émile", "Zulu"]
        );
        assert_eq!(
            fold_name("Ĳssel Łódź Straße Œuvre"),
            "ijssel lodz strasse oeuvre"
        );
    }

    #[test]
    fn time_left_counts_leading_jobs_then_the_queue_ahead() {
        let jobs = (1..=6)
            .map(|id| {
                let status = if id == 5 {
                    JobStatus::Downloading
                } else {
                    JobStatus::Queued
                };
                job(id, status, None, id * 100)
            })
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let walk = QueueWalk::read(&state, WalkNeeds::default());
        let plan = PagePlan::plan(&walk, &page_input(0, 6), ROWS, None);
        let through: Vec<(u64, u64)> = plan
            .eta_through
            .iter()
            .map(|eta| (eta.id, eta.bytes_through))
            .collect();
        assert_eq!(
            through,
            [
                (5, 500),
                (1, 600),
                (2, 800),
                (3, 1_100),
                (4, 1_500),
                (6, 2_100)
            ]
        );
        assert_eq!(plan.eta_total_bytes, 2_100);
    }

    // Allocations the totals answer makes, at `rows` queued jobs.
    fn totals_allocations(rows: u64) -> u64 {
        let jobs = (1..=rows)
            .map(|id| {
                let status = if id.is_multiple_of(50) {
                    JobStatus::Downloading
                } else {
                    JobStatus::Queued
                };
                job(id, status, id.is_multiple_of(3).then_some("tv"), 10)
            })
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let walk = QueueWalk::read(&state, WalkNeeds::default());
        let before = crate::alloc_probe::allocations();
        let plan = PagePlan::plan(&walk, &page_input(0, 1), TOTALS, None);
        let made = crate::alloc_probe::allocations() - before;
        assert_eq!(plan.total_count as u64, rows);
        assert!(plan.ids.is_empty() && plan.eta_through.is_empty());
        made
    }

    // Allocations a 50-row page makes, at `rows` queued jobs.
    fn page_allocations(rows: u64) -> u64 {
        let jobs = (1..=rows)
            .map(|id| {
                let status = if id.is_multiple_of(50) {
                    JobStatus::Downloading
                } else {
                    JobStatus::Queued
                };
                job(id, status, None, 10)
            })
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), jobs);
        let walk = QueueWalk::read(&state, WalkNeeds::default());
        let before = crate::alloc_probe::allocations();
        let plan = PagePlan::plan(&walk, &page_input(3, 50), ROWS, None);
        let made = crate::alloc_probe::allocations() - before;
        assert_eq!(plan.ids.len(), 50);
        made
    }

    #[test]
    fn a_push_allocates_by_its_page_not_by_the_queue() {
        // The totals answer lists no row: the same few allocations whether
        // the queue holds two thousand jobs or four thousand.
        let small = totals_allocations(2_000);
        assert_eq!(totals_allocations(4_000), small);
        assert!(small <= 8, "{small} allocations for the totals");
        // A page lists the matching rows once and its own rows' time left;
        // nothing is allocated per queued job.
        let small = page_allocations(2_000);
        assert_eq!(page_allocations(4_000), small);
        assert!(small <= 16, "{small} allocations for a page");
    }

    #[tokio::test]
    async fn a_page_push_reads_duplicate_summaries_once_per_queue_revision() {
        let db = weaver_server_core::Database::open_in_memory().unwrap();
        let rows: Vec<JobInfo> = (1..=3_000)
            .map(|id| job(id, JobStatus::Queued, None, 1))
            .collect();
        let mut page: Vec<_> = rows[100..150]
            .iter()
            .map(crate::jobs::types::queue_item_from_job)
            .collect();
        let mut cache = crate::jobs::query::DuplicateSummaryCache::default();
        cache.attach(db.clone(), 7, &mut page).await.unwrap();
        cache.attach(db.clone(), 7, &mut page).await.unwrap();
        assert_eq!(cache.reads(), 1, "the same revision reads once");
        // A totals push carries no row and reads nothing.
        cache.attach(db.clone(), 8, &mut []).await.unwrap();
        assert_eq!(cache.reads(), 1);
        cache.attach(db.clone(), 8, &mut page).await.unwrap();
        assert_eq!(cache.reads(), 2, "a new revision reads again");
    }

    // A disk figure moving is no queue change: the queue's revision stays,
    // so the duplicate summaries are not read again and no queue reader
    // is woken, the rows signal stays, and the figure is read where it is
    // shown, on the download block.
    #[tokio::test]
    async fn a_disk_figure_moves_neither_the_queue_revision_nor_the_duplicate_memo() {
        let db = weaver_server_core::Database::open_in_memory().unwrap();
        let rows: Vec<JobInfo> = (1..=60)
            .map(|id| job(id, JobStatus::Downloading, None, 1))
            .collect();
        let state = SharedPipelineState::new(PipelineMetrics::new(), rows.clone());
        let mut page: Vec<_> = rows[..50]
            .iter()
            .map(crate::jobs::types::queue_item_from_job)
            .collect();
        let held = [JobId(1)];
        state.mark_disk_for_test("/mnt/nas", 28 << 20, 240 << 20, true, &held, &[]);
        let revision = state.job_revision();
        let disk_rows = state.disk_rows_revision();
        let mut cache = crate::jobs::query::DuplicateSummaryCache::default();
        cache.attach(db.clone(), revision, &mut page).await.unwrap();
        state.mark_disk_for_test("/mnt/nas", 9 << 20, 300 << 20, true, &held, &[]);
        assert_eq!(state.job_revision(), revision);
        assert_eq!(state.disk_rows_revision(), disk_rows);
        cache
            .attach(db.clone(), state.job_revision(), &mut page)
            .await
            .unwrap();
        assert_eq!(cache.reads(), 1);
        let shown = state.download_block().disk_volumes;
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].write_rate_bytes_per_sec, 9 << 20);
        assert_eq!(shown[0].waiting_bytes, 300 << 20);
        // Which job waits on which disk is a row change: the rows signal
        // moves, the queue revision still does not.
        state.mark_disk_for_test("/mnt/nas", 9 << 20, 300 << 20, true, &[JobId(2)], &[]);
        assert_ne!(state.disk_rows_revision(), disk_rows);
        assert_eq!(state.job_revision(), revision);
    }

    #[test]
    fn time_left_counts_what_each_job_still_has_to_come() {
        // The download has every wanted article; only recovery held back
        // until a loss asks for it is undone. The queued job has some of its
        // files left. Time left counts only what is still to come.
        let mut downloading = job(1, JobStatus::Downloading, None, 1_000);
        downloading.downloaded_bytes = 870;
        downloading.wanted_bytes = 900;
        downloading.remaining_bytes = 0;
        let mut queued = job(2, JobStatus::Queued, None, 500);
        queued.wanted_bytes = 400;
        queued.remaining_bytes = 150;
        let state = SharedPipelineState::new(PipelineMetrics::new(), vec![downloading, queued]);
        let walk = QueueWalk::read(&state, WalkNeeds::default());
        let plan = PagePlan::plan(&walk, &page_input(0, 10), ROWS, None);

        assert_eq!(plan.remaining_bytes, 150);
        assert_eq!(plan.eta_total_bytes, 1_300);
        assert_eq!(plan.eta_downloaded_bytes, 1_150);
        let through: Vec<(u64, u64)> = plan
            .eta_through
            .iter()
            .map(|eta| (eta.id, eta.bytes_through))
            .collect();
        assert_eq!(through, vec![(1, 0), (2, 150)]);
    }
}
