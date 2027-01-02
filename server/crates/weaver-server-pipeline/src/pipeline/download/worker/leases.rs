// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::pressure::{CheckpointAdmission, CheckpointLease};
use super::*;
use weaver_server_base::operations::metrics::SchedulerBlockClause;

// The clauses that refused a job's articles during one scan, so the
// scheduler can say what kept a blocked job from the asking server.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BlockedBy(u16);

impl BlockedBy {
    pub(in crate::pipeline::download) fn only(clause: SchedulerBlockClause) -> Self {
        Self::default().with(clause)
    }

    fn with(self, clause: SchedulerBlockClause) -> Self {
        Self(self.0 | 1 << clause.index())
    }

    pub(in crate::pipeline::download) fn clauses(
        self,
    ) -> impl Iterator<Item = SchedulerBlockClause> {
        SchedulerBlockClause::ALL
            .into_iter()
            .filter(move |clause| self.0 & 1 << clause.index() != 0)
    }
}

// Whether any queued article could get past the index bootstrap, from each
// listed file's queued count: one step per file the job lists. `Ok` when a
// bootstrap file has an article queued, or when the queue holds an article
// of a file the job does not list, which is left to the scan to judge.
pub fn queued_files_may_pass(
    files: usize,
    bootstrap_files: &[u32],
    queued_in_all: usize,
    mut queued_in: impl FnMut(u32) -> usize,
) -> Result<(), BlockedBy> {
    let mut counted = 0usize;
    let mut blocked = BlockedBy::default();
    for file_index in (0..files).filter_map(|index| u32::try_from(index).ok()) {
        let queued = queued_in(file_index);
        if queued == 0 {
            continue;
        }
        counted += queued;
        if bootstrap_files.contains(&file_index) {
            return Ok(());
        }
        blocked = blocked.with(SchedulerBlockClause::RecoveryMetadataBootstrap);
    }
    if counted != queued_in_all {
        return Ok(());
    }
    Err(blocked)
}

// Whether a memo's list and a filter's are the one list, or both absent.
fn same_list<T: ?Sized>(kept: Option<&Arc<T>>, now: Option<&Arc<T>>) -> bool {
    match (kept, now) {
        (None, None) => true,
        (Some(kept), Some(now)) => Arc::ptr_eq(kept, now),
        _ => false,
    }
}

// One sampled answer to "may this server fetch this article of this job?",
// reusable across a whole queue scan and across every article of one
// handout. Built by [`Pipeline::servable_work_filter`], which is the only
// place the clauses are written down; [`ServableWorkFilter::note_taken`]
// charges each article the handout takes to the byte-budget clauses.
pub(in crate::pipeline::download) struct ServableWorkFilter<'a> {
    server_idx: usize,
    // The pass's one sample of the pool's provider policy, shared by every
    // filter built in that pass.
    provider_policy: Arc<weaver_nntp::provider_policy::ProviderPolicy>,
    // The fill servers a hinted article could go to instead of its hinted
    // one: the dispatch attempt's available fill servers, or a fresh ranking
    // when the handout is not part of one. The rotation hint is a
    // preference: it refuses the hinted server only while one of these the
    // article may use is available, so an article whose only alternative is
    // down is still served by the server it failed on.
    hint_alternatives: weaver_nntp::ServerSet,
    retention_excludes: weaver_nntp::ServerSet,
    bootstrap_files: Option<&'a Arc<[u32]>>,
    uu_cursor_ordinals: Option<&'a Arc<HashMap<NzbFileId, u32>>>,
    checkpoint: CheckpointAdmission,
    // What the handout being built has taken, as the checkpoint weighs it.
    leased: CheckpointLease,
    // Set when at least one article was refused *only* by the restart
    // checkpoint, so a caller that came away empty can tell "held for the
    // checkpoint" from "nothing here for this server" and schedule the
    // recheck the checkpoint needs.
    checkpoint_blocked: std::cell::Cell<bool>,
    // Articles refused so far, and the clauses that refused them; counters
    // only, never consulted by the answer.
    skipped: std::cell::Cell<u64>,
    refused_by: std::cell::Cell<BlockedBy>,
    // The estimate of the first article the server's quota turned away.
    // The scheduler, not the dial, is where a server short of an article's
    // estimate is skipped, so the scan that met it tells the server's quota,
    // which latches its blocked signal.
    quota_short: std::cell::Cell<Option<u64>>,
    // Whether a rotation hint was weighed against `hint_alternatives`, so a
    // refusal this filter made depends on them.
    hint_weighed: std::cell::Cell<bool>,
    // The largest article estimate the provider policy was asked about, so
    // a memo's refusals are tied to the quotas only as far as they weighed
    // them.
    weighed: std::cell::Cell<u64>,
    // The pool layout the filter's server indices belong to.
    pool_generation: u64,
}

// What a server's refusals of a job's queued articles depended on, besides
// the articles themselves: when all of it is unchanged, an article refused
// once is refused again, and the walk can start past it.
//
// The provider policy is held as the sample the refusals were made under
// and compared only as far as it can change their answer
// ([`ProviderPolicy::answers_alike`]): bytes charged to a server with quota
// to spare, or a server of a worse group going down, keep the memo.
#[derive(Clone)]
struct ScanConditions {
    pool_generation: u64,
    provider_policy: Arc<weaver_nntp::provider_policy::ProviderPolicy>,
    // The largest article estimate weighed against the policy.
    weighed: u64,
    retention_excludes: weaver_nntp::ServerSet,
    // Both are derived afresh for every ask, so the memo shares the ask's
    // own copy rather than taking one.
    bootstrap_files: Option<Arc<[u32]>>,
    uu_cursor_ordinals: Option<Arc<HashMap<NzbFileId, u32>>>,
    // The hint alternatives, only once a refusal weighed them.
    hint_alternatives: Option<weaver_nntp::ServerSet>,
}

// The record a server's walk of a job's queue leaves: the conditions its
// refusals were made under, and what they told the counters, so a walk that
// starts past them reports what a full walk would.
pub(in crate::pipeline::download) struct ScanMemo {
    conditions: ScanConditions,
    refused_by: BlockedBy,
    quota_short: Option<u64>,
}

impl ScanMemo {
    // Whether an article put into the queue after the walk is refused
    // `server` under the conditions the walk's refusals were made, and so
    // belongs with them below its floor. Answers the clauses a walk asks
    // first: the article's own exclusions, then the provider policy. An
    // article those admit is left to the next walk, whatever a later clause
    // would say. A refusal joins the memo as the walk would have counted
    // it, estimate included, so the memo still holds only while the policy
    // answers alike for this article too.
    pub(in crate::pipeline::download) fn refuses(
        &mut self,
        server: usize,
        exclude_servers: weaver_nntp::ServerSet,
        byte_estimate: u32,
    ) -> bool {
        use weaver_nntp::provider_policy::ArticleEligibility;
        if exclude_servers.contains(server) {
            self.refused_by = self.refused_by.with(SchedulerBlockClause::ServerExclusion);
            return true;
        }
        let estimate = Pipeline::bandwidth_reservation_estimate(byte_estimate);
        let clause = match self.conditions.provider_policy.eligibility(
            server,
            exclude_servers,
            self.conditions.retention_excludes,
            estimate,
        ) {
            ArticleEligibility::Eligible(_) => return false,
            ArticleEligibility::BackfillProtected => SchedulerBlockClause::Backfill,
            ArticleEligibility::OutOfQuota => {
                self.quota_short.get_or_insert(estimate);
                SchedulerBlockClause::ProviderPriority
            }
            ArticleEligibility::Excluded
            | ArticleEligibility::Unavailable
            | ArticleEligibility::HigherPriority(_) => SchedulerBlockClause::ProviderPriority,
        };
        self.conditions.weighed = self.conditions.weighed.max(estimate);
        self.refused_by = self.refused_by.with(clause);
        true
    }
}

// What [`Pipeline::servable_work_filter`] found for one job and one server.
pub(in crate::pipeline::download) enum ServableWork<'a> {
    // Retention rules this server out for the whole job.
    RetentionExcluded,
    // Every queued article is refused by a clause decided for the whole
    // queue or per file, so no article can pass and there is nothing to
    // scan. Carries the clauses that refused them.
    NoQueuedFilePasses(BlockedBy),
    // Some article may pass; scan the queue with this filter.
    Scan(ServableWorkFilter<'a>),
}

impl ServableWorkFilter<'_> {
    pub(in crate::pipeline::download) fn allows(&self, work: &QueuedWork<'_>) -> bool {
        let Some(clause) = self.refusal(work) else {
            return true;
        };
        self.skipped.set(self.skipped.get() + 1);
        self.refused_by.set(self.refused_by.get().with(clause));
        false
    }

    // The first clause that refuses `work`, in a fixed order; the restart
    // checkpoint is asked last and only of an article every other clause
    // admits.
    fn refusal(&self, work: &QueuedWork<'_>) -> Option<SchedulerBlockClause> {
        let file_index = work.segment_id.file_id.file_index;
        if work.exclude_servers.contains(self.server_idx)
            || (work.avoid_server == Some(self.server_idx) && self.hint_has_alternative(work))
        {
            return Some(SchedulerBlockClause::ServerExclusion);
        }
        use weaver_nntp::provider_policy::ArticleEligibility;
        let estimate = Pipeline::bandwidth_reservation_estimate(work.byte_estimate);
        self.weighed.set(self.weighed.get().max(estimate));
        match self.provider_policy.eligibility(
            self.server_idx,
            work.exclude_servers,
            self.retention_excludes,
            estimate,
        ) {
            ArticleEligibility::Eligible(_) => {}
            ArticleEligibility::BackfillProtected => return Some(SchedulerBlockClause::Backfill),
            ArticleEligibility::OutOfQuota => {
                if self.quota_short.get().is_none() {
                    self.quota_short.set(Some(estimate));
                }
                return Some(SchedulerBlockClause::ProviderPriority);
            }
            ArticleEligibility::Excluded
            | ArticleEligibility::Unavailable
            | ArticleEligibility::HigherPriority(_) => {
                return Some(SchedulerBlockClause::ProviderPriority);
            }
        }
        if self
            .bootstrap_files
            .is_some_and(|files| !files.contains(&file_index))
        {
            return Some(SchedulerBlockClause::RecoveryMetadataBootstrap);
        }
        if self
            .uu_cursor_ordinals
            .is_some_and(|cursors| !Pipeline::uu_work_closes_cursor(cursors, work))
        {
            return Some(SchedulerBlockClause::UuCursor);
        }
        if !self
            .checkpoint
            .decision_with_lease(work, self.leased)
            .allows()
        {
            self.checkpoint_blocked.set(true);
            return Some(SchedulerBlockClause::Checkpoint);
        }
        None
    }

    // Whether a server other than this one could take `work` now: available,
    // not excluded by the article, not ruled out by the job's retention.
    fn hint_has_alternative(&self, work: &QueuedWork<'_>) -> bool {
        self.hint_weighed.set(true);
        let estimate = Pipeline::bandwidth_reservation_estimate(work.byte_estimate);
        self.weighed.set(self.weighed.get().max(estimate));
        // An excluded server is never eligible, so the policy's one answer
        // for the article covers every alternative at once.
        self.provider_policy.any_eligible(
            self.hint_alternatives,
            self.server_idx,
            work.exclude_servers,
            self.retention_excludes,
            estimate,
        )
    }

    // Whether this filter's refusals hold for as long as the conditions a
    // memo records do. The restart checkpoint is the one clause that also
    // weighs what the handout has taken and a lead that moves with every
    // byte written, so a walk in which it refused an article leaves no
    // memo. It is asked last, only of an article every other clause admits,
    // so a walk it refused nothing in rests on the other clauses alone,
    // whether or not the job is under a restored checkpoint.
    pub(in crate::pipeline::download) fn refusals_keep(&self) -> bool {
        !self.checkpoint_blocked.get()
    }

    // Whether `memo` was recorded under the conditions this filter judges
    // by, so every article its walk refused would be refused again.
    fn conditions_hold(&self, conditions: &ScanConditions) -> bool {
        conditions.pool_generation == self.pool_generation
            && (Arc::ptr_eq(&conditions.provider_policy, &self.provider_policy)
                || conditions.provider_policy.answers_alike(
                    &self.provider_policy,
                    self.server_idx,
                    conditions.hint_alternatives.is_some(),
                    conditions.weighed,
                ))
            && conditions.retention_excludes == self.retention_excludes
            // Each list is the one its owner keeps until its answer changes,
            // so the same list is the same answer and no content is read.
            && same_list(conditions.bootstrap_files.as_ref(), self.bootstrap_files)
            && same_list(
                conditions.uu_cursor_ordinals.as_ref(),
                self.uu_cursor_ordinals,
            )
            && conditions
                .hint_alternatives
                .as_ref()
                .is_none_or(|alternatives| *alternatives == self.hint_alternatives)
    }

    // Takes up a walk where `memo`'s left off, when its conditions still
    // hold: the refusals it counted are this filter's too. False when the
    // walk must start from the head.
    // A memo is only ever recorded by a walk the checkpoint refused nothing
    // in (see [`Self::refusals_keep`]).
    pub(in crate::pipeline::download) fn resume(&self, memo: &ScanMemo) -> bool {
        if !self.conditions_hold(&memo.conditions) {
            return false;
        }
        self.refused_by
            .set(BlockedBy(self.refused_by.get().0 | memo.refused_by.0));
        if self.quota_short.get().is_none() {
            self.quota_short.set(memo.quota_short);
        }
        if memo.conditions.hint_alternatives.is_some() {
            self.hint_weighed.set(true);
        }
        true
    }

    // The memo of this filter's walk, covering `prior`'s refusals too when
    // the walk took up from it. The conditions are this filter's: the
    // prior's held, so its refusals answer under this policy as they did,
    // and the estimates and hint both walks weighed are kept.
    pub(in crate::pipeline::download) fn memo(&self, prior: Option<ScanMemo>) -> ScanMemo {
        let mut hint_alternatives = self.hint_weighed.get().then_some(self.hint_alternatives);
        let mut weighed = self.weighed.get();
        if let Some(prior) = prior.filter(|prior| self.conditions_hold(&prior.conditions)) {
            hint_alternatives = prior.conditions.hint_alternatives.or(hint_alternatives);
            weighed = weighed.max(prior.conditions.weighed);
        }
        let conditions = ScanConditions {
            pool_generation: self.pool_generation,
            provider_policy: Arc::clone(&self.provider_policy),
            weighed,
            retention_excludes: self.retention_excludes,
            bootstrap_files: self.bootstrap_files.cloned(),
            uu_cursor_ordinals: self.uu_cursor_ordinals.cloned(),
            hint_alternatives,
        };
        ScanMemo {
            conditions,
            refused_by: self.refused_by.get(),
            quota_short: self.quota_short.get(),
        }
    }

    pub(in crate::pipeline::download) fn checkpoint_blocked(&self) -> bool {
        self.checkpoint_blocked.get()
    }

    // Articles this filter has refused, over every scan it drove.
    pub(in crate::pipeline::download) fn skipped(&self) -> u64 {
        self.skipped.get()
    }

    // The clauses that refused them.
    pub(in crate::pipeline::download) fn refused_by(&self) -> BlockedBy {
        self.refused_by.get()
    }

    // The server this filter scans for, and the estimate of the first
    // article its quota turned away, if one was.
    pub(in crate::pipeline::download) fn quota_short(&self) -> Option<(usize, u64)> {
        self.quota_short
            .get()
            .map(|estimate| (self.server_idx, estimate))
    }

    // Charge an article the handout has just taken, so every later article
    // of the same handout is admitted against the restart checkpoint's
    // projected lead as it now stands.
    pub(in crate::pipeline::download) fn note_taken(&mut self, work: &DownloadWork) {
        self.leased.add(work);
    }
}

impl Pipeline {
    pub(in crate::pipeline::download::worker) fn reserve_download_work_for_dispatch(
        &mut self,
        job_id: JobId,
        work: DownloadWork,
    ) -> Result<Option<DownloadWork>, DispatchAttempt> {
        if !self.primary_download_within_restart_durable_lead(job_id, &work) {
            self.advance_durable_download_floor(job_id);
            if !self.primary_download_within_restart_durable_lead(job_id, &work) {
                self.note_checkpoint_dispatch_block(job_id);
                self.enqueue_download_work(work);
                self.update_queue_metrics();
                return Ok(None);
            }
        }
        self.download_restart_durable_lead_retry_after
            .remove(&job_id);

        Ok(Some(work))
    }

    // Whether work going back on the queue waits in the recovery queue
    // until something asks for it: what the job's root holds parked. An
    // article an object deferred while it was on the wire goes back parked,
    // whatever server failed it, and the root's moves are the one way out.
    pub(in crate::pipeline) fn requeue_parks(&self, work: &DownloadWork) -> bool {
        self.graph_article_parked(work.segment_id).unwrap_or(false)
    }

    // Hold payload work only while declared recovery indexes are unresolved.
    //
    // Checkpoint cuts are fixed when a batch is leased, so an index already
    // present in the primary queue must publish its grid first. Indexless
    // recovery discovery stays completion-bounded instead of turning every
    // optional volume into a pre-download barrier.
    pub(in crate::pipeline::download) fn recovery_metadata_bootstrap_files(
        &mut self,
        job_id: JobId,
    ) -> Option<Arc<[u32]>> {
        // The job's root namespace holds its own payload for the indexes the
        // post declares, as long as it says.
        self.graph_indexes_to_come(job_id)
    }

    // The recovery indexes the post declares that a graph job's root namespace
    // holds its payload for. Root members are numbered as the posted files
    // they are.
    fn graph_indexes_to_come(&mut self, job_id: JobId) -> Option<Arc<[u32]>> {
        let state = self.jobs.get(&job_id)?;
        let declared = state
            .spec
            .files
            .iter()
            .zip(0u32..)
            .filter_map(|(file, index)| {
                crate::pipeline::graph::metadata::RecoveryFormat::declared_index(&file.role)
                    .map(|format| (weaver_graph::MemberId(index), format))
            });
        self.graph_jobs.indexes_to_come(&job_id, declared)
    }

    // The single definition of "this server may fetch this queued article
    // right now", for one job.
    //
    // Both selection paths ask the same question, and they must not be able
    // to answer it differently: one of them pops work onto a live connection
    // and the other decides whether a connection should be given work at
    // all, so a drift between them shows up as either an idle link or an
    // article handed to a server that cannot serve it. Everything the answer
    // depends on — retention, the restart checkpoint, the PAR2 index
    // bootstrap, the UU spool cursor, the work's own exclusions and rotation
    // hint — is sampled once here, so a whole handout costs one sample rather
    // than one per article.
    //
    // Before the queue is scanned, the clauses that can refuse a whole queue
    // or a whole file are put to it at once (see
    // [`Self::queued_work_may_pass`]); when none passes, the answer is
    // [`ServableWork::NoQueuedFilePasses`] and no scan is owed.
    //
    // The filter starts from an empty lease. A caller cutting a batch passes
    // each article it takes to [`ServableWorkFilter::note_taken`], so the
    // restart checkpoint's undurable lead sees the batch's own projection
    // rather than only what the actor has already committed.
    pub(in crate::pipeline::download) fn servable_work_filter<'a>(
        &mut self,
        job_id: JobId,
        server_idx: usize,
        bootstrap_files: Option<&'a Arc<[u32]>>,
        uu_cursor_ordinals: Option<&'a Arc<HashMap<NzbFileId, u32>>>,
    ) -> ServableWork<'a> {
        let retention_excludes = self.job_retention_excludes(job_id);
        if retention_excludes.contains(server_idx) {
            return ServableWork::RetentionExcluded;
        }
        let checkpoint = self.checkpoint_admission(job_id);
        if let Err(blocked) = self.queued_work_may_pass(job_id, checkpoint, bootstrap_files) {
            return ServableWork::NoQueuedFilePasses(blocked);
        }
        ServableWork::Scan(ServableWorkFilter {
            server_idx,
            provider_policy: match &self.download_pass_provider_policy {
                Some(pass) => pass.clone(),
                None => Arc::new(self.nntp.pool().provider_policy()),
            },
            hint_alternatives: self.rotation_hint_alternatives(job_id),
            retention_excludes,
            bootstrap_files,
            uu_cursor_ordinals,
            checkpoint,
            leased: CheckpointLease::default(),
            checkpoint_blocked: std::cell::Cell::new(false),
            skipped: std::cell::Cell::new(0),
            refused_by: std::cell::Cell::new(BlockedBy::default()),
            quota_short: std::cell::Cell::new(None),
            hint_weighed: std::cell::Cell::new(false),
            weighed: std::cell::Cell::new(0),
            pool_generation: self.pool_generation,
        })
    }

    // Whether any queued article of the job could get past the clauses that
    // refuse whole sets of articles at once, answered from the queue's counts
    // without looking at an article: the restart checkpoint, when it holds
    // every payload article and the queue holds no recovery article, and the
    // PAR2 index bootstrap, per file.
    //
    // Only an `Err` is acted on, so this may answer `Ok` freely and must
    // never answer `Err` while some article would pass. The other clauses
    // cannot refuse a whole file this way: the UU cursor admits the article
    // at its ordinal; exclusions, rotation hints and the backfill gate are
    // per article; and a checkpoint that admits some payload sizes but not
    // others is asked article by article. Retention is decided for the whole
    // job before this is asked.
    //
    // The per-file part is walked only when a file's queued count changed or
    // the list of index files is another one since the job was last asked
    // (see [`DownloadQueue::bootstrap_answer`]); the number of files a job
    // lists does not change after it is built. A debug build walks on every
    // ask and checks the kept answer.
    fn queued_work_may_pass(
        &mut self,
        job_id: JobId,
        checkpoint: CheckpointAdmission,
        bootstrap_files: Option<&Arc<[u32]>>,
    ) -> Result<(), BlockedBy> {
        let Some(state) = self.jobs.get(&job_id) else {
            return Ok(());
        };
        let files = state.spec.files.len();
        let Some(queue) = state.articles.download_queue() else {
            return Err(BlockedBy::only(SchedulerBlockClause::Activation));
        };
        if checkpoint.holds_every_payload_article() && queue.recovery_work_count() == 0 {
            return Err(BlockedBy::only(SchedulerBlockClause::Checkpoint));
        }
        if self.volume_refuses_job(job_id) {
            return Err(BlockedBy::only(SchedulerBlockClause::WriteBuffer));
        }
        let Some(bootstrap_files) = bootstrap_files else {
            return Ok(());
        };
        // The job's queue again, to keep the answer in: the volumes were
        // asked in between.
        let Some(queue) = self
            .jobs
            .get_mut(&job_id)
            .and_then(|state| state.articles.download_queue_mut())
        else {
            return Ok(());
        };
        let walk = |queue: &DownloadQueue| {
            queued_files_may_pass(files, bootstrap_files, queue.len(), |file_index| {
                queue.queued_count_for_file(NzbFileId { job_id, file_index }) as usize
            })
        };
        let answer = queue.bootstrap_answer(bootstrap_files, walk);
        debug_assert_eq!(
            answer,
            walk(queue),
            "the bootstrap answer changed without a change to a file's queued count"
        );
        answer
    }

    // Whether a volume the job writes to counts its lease limit: nothing
    // more is leased for the job until it is below. Each such volume is
    // asked for one wake at its room line (`Self::ask_room_wake`); a volume
    // that fell there in the meantime holds nothing. True only with a wake
    // on its way, which wakes dispatch (`Self::volume_room_changed`).
    pub(in crate::pipeline) fn volume_refuses_job(&self, job_id: JobId) -> bool {
        self.volume_holds_budget(job_id) && self.ask_room_wake(job_id)
    }

    // Whether a volume the job writes to counts more than its room line,
    // with a wake asked for at that line. The line is an eighth of the hard
    // limit below it (`Volume::resume_line`), so the loop is not woken per
    // write, and lower still where that would leave no room for the job's
    // next article below the lease limit: a lane woken there finds room.
    // Each such volume is asked once; asking again for the same line costs
    // a load. True only with a wake on its way, which wakes dispatch
    // (`Self::volume_room_changed`): a volume that fell to its line in the
    // meantime holds nothing.
    pub(in crate::pipeline) fn ask_room_wake(&self, job_id: JobId) -> bool {
        let Some(disk) = self.graph_jobs.get(&job_id).and_then(|graph| graph.disk()) else {
            return false;
        };
        let need = self.next_article_bytes(job_id).max(1);
        let mut asked = false;
        let mut now = None;
        for submitter in disk.each() {
            let volume = submitter.volume();
            if volume.buffer_limits().1 == u64::MAX {
                continue;
            }
            // Measured as the volume grants, on what it counts besides
            // carried bytes (`Volume::uncarried_bytes`).
            let line = volume
                .resume_line()
                .min(volume.lease_limit().saturating_sub(need));
            let uncarried = volume.uncarried_bytes();
            let holds = uncarried > line && submitter.wake_below(line);
            // The job's next article does not fit on this volume: it is
            // the one holding dispatch, and the disk vote hears so. It keeps
            // the article and marks each window it still does not fit while
            // the hold is on the disk (most of what the volume counts waits
            // for its writer, not for the wire), since dispatch tries
            // nothing more until a room wake.
            if holds && uncarried.saturating_add(need) > volume.lease_limit() {
                let at = *now.get_or_insert_with(std::time::Instant::now);
                self.disk_vote.note_held(volume, need, at);
            }
            asked |= holds;
        }
        if asked {
            self.volume_budget_held
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        asked
    }

    // The fill servers a hinted article of `job_id` could be sent to instead
    // of its hinted one. Inside a dispatch attempt this is the attempt's own
    // ranking; outside one the pool is asked, but only when the job's queue
    // holds steered work, since nothing else reads the answer. A contended
    // ranking answers with every fill server, which keeps the hint, the
    // strict answer, for at most one pass.
    fn rotation_hint_alternatives(&self, job_id: JobId) -> weaver_nntp::ServerSet {
        if let Some(fill) = self.download_pass_fill_servers {
            return fill;
        }
        if self
            .jobs
            .get(&job_id)
            .and_then(|state| state.articles.download_queue())
            .is_none_or(|queue| queue.excluded_work_count() == 0)
        {
            return weaver_nntp::ServerSet::EMPTY;
        }
        let fill = self.nntp.pool().fill_servers();
        match self
            .nntp
            .blocking_body_server_order(weaver_nntp::ServerSet::EMPTY)
        {
            Some(order) => order
                .into_iter()
                .map(|server| server.0)
                .collect::<weaver_nntp::ServerSet>()
                .intersection(fill),
            None => fill,
        }
    }

    // The UU spool cursors a selection pass must respect, sampled once.
    //
    // Only a capped spool constrains selection; below the cap every encoding
    // dispatches freely and the map is not asked for. The files' owner hands
    // out the one map it keeps until a cursor moves or a file comes or goes.
    pub(in crate::pipeline::download) fn selection_uu_cursor_ordinals(
        &mut self,
        pressure: DownloadPressure,
    ) -> Option<Arc<HashMap<NzbFileId, u32>>> {
        pressure
            .uu_spool_admission_capped
            .then(|| self.uu_files.cursor_ordinals())
    }

    pub(in crate::pipeline::download) fn actual_download_lane_mode(
        lease_mode: DownloadLaneMode,
        server_modes: &[(usize, DownloadLaneMode)],
        server_idx: usize,
        supports_pipelining: bool,
    ) -> DownloadLaneMode {
        let server_mode = server_modes
            .iter()
            .find_map(|(idx, mode)| (*idx == server_idx).then_some(*mode))
            .unwrap_or(DownloadLaneMode::Sequential);
        if !supports_pipelining || server_mode == DownloadLaneMode::Sequential {
            return DownloadLaneMode::Sequential;
        }
        if server_mode.max_depth() <= lease_mode.max_depth() {
            server_mode
        } else {
            lease_mode
        }
    }

    pub fn activate_download_batch_lease(
        &mut self,
        lease: &DownloadBatchLease,
        activation_items: &[(SegmentId, NzbFileId, u64)],
        starts_connection: bool,
    ) {
        if let Some(segment_id) = self.checkpoint_progress_article_for_lease(lease) {
            self.checkpoint_progress_articles
                .insert(lease.job_id, (lease.lane_id, segment_id));
        }
        self.book_download_lane_owner(lease, starts_connection);
        self.activate_download_batch(
            lease.job_id,
            lease.completion_critical,
            lease.lane_mode,
            activation_items,
            starts_connection,
        );
    }

    pub(in crate::pipeline) fn activate_download_batch(
        &mut self,
        job_id: JobId,
        completion_critical: bool,
        lane_mode: DownloadLaneMode,
        activation_items: &[(SegmentId, NzbFileId, u64)],
        starts_connection: bool,
    ) {
        let work_count = activation_items.len();
        if work_count == 0 {
            return;
        }

        // The in-flight article gauges were raised when the lane's record
        // took these articles (see `hold_lane_works`).
        self.metrics
            .download_lane_lease_items_total
            .fetch_add(work_count as u64, Ordering::Relaxed);
        if starts_connection {
            self.active_download_connections += 1;
            self.note_download_lane_started(lane_mode);
            *self
                .active_download_connections_by_job
                .entry(job_id)
                .or_default() += 1;
            if completion_critical {
                self.book_completion_critical_connection(job_id);
            }
        }
        for (segment_id, _, estimate) in activation_items {
            self.reserve_rate_limit_for_dispatch(*segment_id, *estimate);
        }
        self.mark_download_pass_started(job_id);
        self.publish_active_stage_metrics();
    }
}
