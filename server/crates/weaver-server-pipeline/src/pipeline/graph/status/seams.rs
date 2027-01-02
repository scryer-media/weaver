// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The pipeline's hooks into a graph job's status.

use crate::jobs::JobsArchivePasswordInternalQueries;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::jobs::queries::JobsQueries;
use tracing::{debug, info, warn};
use weaver_graph::recovery::{RepairOutcome, SetRuling, UnboundReason};
use weaver_graph::slots::AskerId;
use weaver_graph::{MemberId, NodeId, Why};
use weaver_server_db::persistence::WriteLabel;

use super::claims::{self, Claim, ClaimedMember, Described};
use super::{
    Delivery, Failure, FailureCause, RecoverySummary, RootJob, SetSummary, Step, Unarrived, drive,
    failure, metrics, shown_status,
};
use crate::jobs::JobPhase;
use crate::jobs::hold::JobFault;
use crate::jobs::job_failure::JobFailure;
use crate::jobs::model::JobStatus;
use crate::pipeline::completion::finalize::check::par2_damage_ignorable;
use crate::pipeline::completion::finalize::fault::Undelivered;
use crate::pipeline::extraction::ExtractionError;
use crate::pipeline::graph::job::{GraphJob, Note};
use crate::pipeline::graph::root::phase::RootPhase;
use crate::pipeline::post_health::{Place, names_a_place, names_nothing};
use crate::pipeline::{Pipeline, TerminalReconciliation, health_milli};
use crate::post_processing::model::PipelineFailureStage;
use std::collections::{BTreeMap, HashSet};
use weaver_server_base::events::model::{NotRepairable, PipelineEvent};
use weaver_server_base::jobs::give_up_reason::UnusedSetReason;
use weaver_server_base::jobs::ids::{JobId, NzbFileId};
use weaver_server_base::operations::instrumentation::{JobStageKind, StageOutcomeKind};

// The completion gate hands the job here: there is no whole-file
// verification, no listing check and no re-scan of the output, since the
// tree already ruled on every member as it arrived.
pub async fn advance(pipeline: &mut Pipeline, job_id: JobId) {
    let Some(state) = pipeline.jobs.get(&job_id) else {
        return;
    };
    // A pause, a failure or anything after the tree is done belongs to
    // whoever set it, and the queues still owe bytes while they hold work.
    if !RootPhase::may_replace(&state.status) {
        return;
    }
    // Names placed while the content policy could not be read are judged
    // as soon as a read of it succeeds; one that fails is tried again at the
    // next check, and the job never delivers before it succeeds.
    let unread = pipeline
        .graph_jobs
        .get_mut(&job_id)
        .map_or(Ok(()), GraphJob::learn_policy);
    if pipeline.fail_graph_job_on_breach(job_id) {
        return;
    }
    // The tree opened nothing while the policy was unread: what it held
    // undecided is asked again, once, now that it is read. What that made
    // due is lent, as a step's is.
    match pipeline
        .graph_jobs
        .get_mut(&job_id)
        .map(GraphJob::open_after_policy)
    {
        Some(Err(error)) => {
            pipeline.after_graph_result(job_id, Err(error));
            return;
        }
        Some(Ok(true)) => pipeline.lend_graph_repairs(job_id),
        Some(Ok(false)) | None => {}
    }
    if pipeline.job_has_pending_download_pipeline_work(job_id)
        || pipeline.queue_script_completion_gate(job_id, true)
    {
        return;
    }
    // A slot handed to the job while it waited goes to the repair it could
    // not lend for want of one, so the verdict below waits on that repair
    // rather than taking its slot. Every step lends what it made due.
    if pipeline.graph_status.repairs.handed(asker(job_id)) {
        pipeline.lend_graph_repairs(job_id);
    }
    let limit = pipeline.graph_job_slot_limit(job_id);
    let Some(job) = pipeline.graph_jobs.get_mut(&job_id) else {
        return;
    };
    // Work an object holds goes out before the verdict, which then waits
    // for it: an object holding ciphertext it has keys for is not short.
    // Work done here that could not write fails the job as any step does.
    if let Err(error) = job.lend_work(limit) {
        pipeline.after_graph_result(job_id, Err(error));
        return;
    }
    let step = drive(
        job,
        &mut pipeline.graph_status.repairs,
        asker(job_id),
        limit,
    );
    checkpoint_moves(pipeline, job_id);
    pipeline.report_graph_phase(job_id);
    for woken in pipeline.graph_status.repairs.take_woken() {
        pipeline.schedule_job_completion_check(JobId(woken.0));
    }
    // Nothing is delivered while a name waits to be judged: the job holds
    // its files and waits for the operator, as an unwritable checkpoint
    // does, and its resume reads the policy again.
    let policy_read = unread.is_ok();
    if let (Step::Deliver, Err(error)) = (&step, unread) {
        pipeline.hold_graph_job_on_host_error(job_id, JobFault::PolicyUnread(error));
        return;
    }
    let waits = step == Step::Wait;
    settle(pipeline, job_id, step).await;
    // A wait this turn left with nothing pending can never be lifted. A
    // policy still unread is read again at the next check.
    if waits && policy_read {
        pipeline.end_if_stalled(job_id).await;
    }
}

// A file waiting to move waits on a checkpoint's commit once the job is
// ready to deliver: one is taken, so the database says when. Before then a
// move waits for the delivery, and no checkpoint is taken for it.
pub(super) fn checkpoint_moves(pipeline: &mut Pipeline, job_id: JobId) {
    if pipeline
        .graph_jobs
        .get(&job_id)
        .is_some_and(|job| job.moves_waiting() && job.awaits_commit())
    {
        pipeline.checkpoint_graph_job(job_id);
    }
}

// What an advance came to, applied to the job. A job with nothing left to
// wait for ends as its settled claims say: it fails when no file it hands
// over is whole.
pub(super) async fn settle(pipeline: &mut Pipeline, job_id: JobId, step: Step) {
    if pipeline.fail_graph_job_on_breach(job_id) {
        return;
    }
    match step {
        Step::Wait => {}
        Step::Deliver => {
            note_disputed(pipeline, job_id);
            deliver(pipeline, job_id).await;
        }
    }
}

// What a listing disputes is said as the job delivers, whatever it comes
// to: only then is a listing's own text in. The root is done before that,
// as a set's own volumes are no payload it waits on, so a listing may
// still be arriving when it is.
fn note_disputed(pipeline: &mut Pipeline, job_id: JobId) {
    let events = pipeline
        .graph_jobs
        .get(&job_id)
        .map_or_default(|job| disputed_files(job_id, job));
    for event in events {
        pipeline.emit_job_event(event);
    }
}

// The job with nothing left to wait for, ended as its claims say.
async fn deliver(pipeline: &mut Pipeline, job_id: JobId) {
    let status = pipeline.graph_terminal_status(job_id);
    if status == Some(JobStatus::Partial) {
        pipeline.log_delivered_in_part(job_id);
    }
    match status {
        Some(JobStatus::Failed { error }) if pipeline.graph_failure_from_feed(job_id) => {
            // Nothing came whole of a post the feed gave up: it failed
            // at its download, in the feed's words.
            metrics::failed(metrics::FailedFor::PostDead);
            pipeline
                .pipeline_failure_stages
                .entry(job_id)
                .or_insert(PipelineFailureStage::Download);
            pipeline.fail_job_on_health(job_id, error);
        }
        Some(JobStatus::Failed { error }) => {
            // The stage that left the delivery short is the one that
            // broke, whatever the root showed.
            let stage = pipeline.graph_shortfall(job_id).map(|(stage, _)| stage);
            pipeline.enter_short_stage(job_id, stage);
            pipeline.mark_failed_for_memory(job_id);
            if pipeline.graph_failure_is_health(job_id) {
                pipeline.fail_job_on_health(job_id, error);
            } else {
                pipeline.fail_job(job_id, error);
            }
        }
        _ => {
            pipeline.record_validated_archive_password(job_id);
            pipeline.log_deliveries(job_id);
            // A repair ruled before this delivery: the moment the e2e
            // post-repair hook names, between the ruling and the move.
            let hold = pipeline
                .graph_recovery_summary(job_id)
                .is_some_and(|summary| summary.repaired())
                .then_some(weaver_server_base::e2e_failpoint::DIRECT_STORE_POST_REPAIR_VERIFY);
            if let Err(error) = pipeline.start_move_to_complete_held(job_id, hold).await {
                pipeline.fail_job(job_id, error.failure());
            }
        }
    }
}

// Every recovery object's ruling, said once, when the root is done and no
// object will rule again: one line a set for an object that reports its
// sets, and one from the object's own outcome for an object that reports
// none (a RAR recovery record, a `.rev` set). A listing stands aside and
// rules nothing.
fn log_set_rulings(job_id: JobId, job: &GraphJob) {
    // The words a ruling is logged in, `None` for one not made.
    fn words(outcome: RepairOutcome, read: bool) -> Option<(&'static str, u64, &'static str)> {
        match outcome {
            RepairOutcome::Waiting | RepairOutcome::Unread => None,
            RepairOutcome::Clean if read => Some(("clean", 0, "read")),
            RepairOutcome::Clean => Some(("clean", 0, "grid")),
            RepairOutcome::Repaired { slices } => Some(("repaired", slices, "")),
            RepairOutcome::Impossible { .. } => Some(("impossible", 0, "")),
        }
    }
    let mut rulings = Vec::new();
    for object in RootJob::recovery_summary(job).sets {
        rulings.clear();
        job.writer().rulings(job.tree(), object.node, &mut rulings);
        if rulings.is_empty() {
            let Some(outcome) = object.outcome else {
                continue;
            };
            let Some((said, slices_repaired, _)) = words(outcome, false) else {
                continue;
            };
            let (damaged_slices, blocks_reachable) = match outcome {
                RepairOutcome::Impossible { damaged, reachable } => (damaged, reachable),
                _ => (0, 0),
            };
            info!(
                job_id = job_id.0,
                node = object.node.0,
                kind = %object.kind,
                set = %object.name,
                blocks_reachable = blocks_reachable,
                damaged_slices = damaged_slices,
                outcome = %said,
                slices_repaired = slices_repaired,
                "recovery set ruled"
            );
            continue;
        }
        for ruling in &rulings {
            let SetRuling {
                outcome: Some(outcome),
                ..
            } = ruling
            else {
                continue;
            };
            let Some((outcome, slices_repaired, verification)) = words(*outcome, ruling.read)
            else {
                continue;
            };
            info!(
                job_id = job_id.0,
                node = object.node.0,
                kind = %object.kind,
                set = %ruling.name.as_deref().unwrap_or(&object.name),
                recovery_set_id = %ruling.id,
                slice_size = ruling.slice_size,
                blocks_reachable = ruling.blocks_reachable,
                damaged_slices = ruling.damaged_slices,
                outcome = %outcome,
                slices_repaired = slices_repaired,
                verification = %verification,
                "recovery set ruled"
            );
        }
    }
}

fn unused_set_reason(reason: UnboundReason) -> UnusedSetReason {
    match reason {
        UnboundReason::NoSet => UnusedSetReason::NoSet,
        UnboundReason::Undescribed => UnusedSetReason::Undescribed,
        UnboundReason::Unreadable => UnusedSetReason::Unreadable,
        UnboundReason::TooLarge => UnusedSetReason::TooLarge,
        UnboundReason::Unmatched => UnusedSetReason::Unmatched,
    }
}

// Every recovery set the job ends with that bound no file, said once, when
// the root is done, as its object gives the reason: a line of the log and
// an event of the job's each.
fn unused_sets(job_id: JobId, job: &GraphJob) -> Vec<PipelineEvent> {
    let tree = job.tree();
    job.writer()
        .unbound(tree)
        .into_iter()
        .map(|(node, kind, unbound)| {
            let set = job
                .writer()
                .set_name(tree, node)
                .map_or_else(|| kind.to_string(), str::to_owned);
            let reason = unused_set_reason(unbound.reason);
            info!(
                job_id = job_id.0,
                node = node.0,
                kind = %kind,
                set = %set,
                recovery_set_id = unbound.id.as_deref().unwrap_or(""),
                reason = reason.as_str(),
                "{}",
                weaver_server_base::events::model::recovery_set_unused_message(&set, reason)
            );
            PipelineEvent::RecoverySetUnused {
                job_id,
                set,
                reason,
            }
        })
        .collect()
}

// Every file a set disputes, said once, when the job delivers: a line of
// the log and an event of the job's each. A checksum listing says so of a
// file whose CRC32 disagrees with its own; it changes nothing of the job.
fn disputed_files(job_id: JobId, job: &GraphJob) -> Vec<PipelineEvent> {
    let tree = job.tree();
    job.writer()
        .disputed(tree)
        .into_iter()
        .map(|(set, node, member)| {
            let listing = job
                .writer()
                .set_name(tree, set)
                .unwrap_or_default()
                .to_owned();
            let file = tree
                .namespace(node)
                .and_then(|namespace| namespace.get(member))
                .map_or_default(|record| record.output_name.clone());
            info!(
                job_id = job_id.0,
                node = set.0,
                file = %file,
                listing = %listing,
                "{}",
                weaver_server_base::events::model::sfv_mismatch_message(&file, &listing)
            );
            PipelineEvent::SfvMismatch {
                job_id,
                file,
                listing,
            }
        })
        .collect()
}

pub(super) fn asker(job_id: JobId) -> AskerId {
    AskerId(job_id.0)
}

// Whether a root member is a file of the payload, as the census and the
// delivery read it. The object that holds it says what it is: a member a
// recovery object holds is recovery whatever its posted name, and one any
// other object holds is payload. A member named as recovery that a
// recovery object refused stays recovery; one another object refused is
// payload. A member no object holds or refused is what its front says,
// once the front has said, whatever its posted name: a `readme.par2` of
// text is payload, a PAR1 volume under a hash is recovery
// (`Namespace::recovery_by_front`). Short of a front, it is recovery data
// when the tree spends it (`Tree::spends`: its posted name says it is
// recovery among the names beside it, `.rev`, `.pNN` and `.parNN` among
// them), and otherwise what it was posted as; one past the posted files is
// a file a recovery object announced, which is payload.
fn is_payload(job: &GraphJob, posted: &dyn Fn(MemberId) -> bool, member: MemberId) -> bool {
    let tree = job.tree();
    if let Some((owner, _)) = tree.child_of(NodeId::ROOT, member) {
        return !tree.recovers(owner);
    }
    if let Some(owner) = tree.refused_by(NodeId::ROOT, member) {
        return posted(member) || !tree.recovers(owner);
    }
    match job.namespace().recovery_by_front(member) {
        Some(recovery) => !recovery,
        None => posted(member) && !tree.spends(NodeId::ROOT, member),
    }
}

// Whether a posted file is a recovery volume, the job's optional recovery
// bytes, by the rule `is_payload` reads: a file a recovery object holds is
// recovery whatever its posted name, one another object holds or refused
// is payload, and one no object holds yet is what its posted name says
// until its front says it is no recovery data, so the figure rises as a
// volume posted under another name binds. A set's index is no volume,
// whoever holds it, when its name says it is one.
pub fn recovery_volume(
    job: &GraphJob,
    file: &crate::jobs::model::FileSpec,
    member: MemberId,
) -> bool {
    let tree = job.tree();
    let index = !file.role.counts_toward_health() && !file.role.is_recovery();
    if let Some((owner, _)) = tree.child_of(NodeId::ROOT, member) {
        return tree.recovers(owner) && !index;
    }
    file.role.is_recovery()
        && job.namespace().recovery_by_front(member) != Some(false)
        && tree
            .refused_by(NodeId::ROOT, member)
            .is_none_or(|owner| tree.recovers(owner))
}

// What a job's posted files say, for `delivery_of`: the one place a job
// class says it of its own files, the rest being read off the graph job.
pub struct Posted<'a> {
    // How many files the job was posted with, root members 0 to this.
    pub files: u32,
    // Whether a root member no object holds or refused is payload, by what
    // it was posted as.
    pub payload: &'a dyn Fn(MemberId) -> bool,
    // The posted name of a root member none of whose declared bytes came,
    // given up whole.
    pub lost: &'a dyn Fn(MemberId) -> Option<&'a str>,
    // The extensions whose damage leaves a delivery whole.
    pub ignore: &'a [String],
    // Why the job's post was given up, when the rulings say nothing.
    pub given_up: Option<Failure>,
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
thread_local! {
    // What `delivery_of` asked of the files the feed gave up on this thread.
    pub static ARRIVED_COST: std::cell::Cell<ArrivedCost> =
        const { std::cell::Cell::new(ArrivedCost { calls: 0, lost_calls: 0, most_asks: 0, reads: 0 }) };
}

// Counts of `delivery_of`'s readings: how many it made, how many asked of
// a file the feed gave up, the most such files one asked of, and how many
// times the places of the files that arrived were read.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArrivedCost {
    pub calls: usize,
    pub lost_calls: usize,
    pub most_asks: usize,
    pub reads: usize,
}

// Whether a delivery with this failure failed for its post.
fn failure_is_health(delivery: &Delivery, failure: Option<&Failure>) -> bool {
    match failure {
        Some(failure) => failure.refusal().is_none(),
        None => delivery.withheld.is_empty(),
    }
}

// The places the posted files that brought clean bytes are named into.
fn arrived_places(job: &GraphJob) -> impl Iterator<Item = Place> + '_ {
    job.tree()
        .namespace(NodeId::ROOT)
        .into_iter()
        .flat_map(|namespace| namespace.members())
        .filter(|member| {
            member.coverage.bytes_covered()
                > member
                    .coverage
                    .damaged_ranges()
                    .map(|range| range.len())
                    .sum()
        })
        .filter_map(|member| names_a_place(&member.name))
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
thread_local! {
    // How many of the summary's sets `NamespaceSets` read on this thread:
    // each set once as it is filed, and each set it hands a namespace's
    // reader.
    pub static SET_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
fn sets_read(count: usize) {
    SET_READS.with(|reads| reads.set(reads.get() + count));
}

#[cfg(not(any(test, feature = "pipeline-test-fixtures")))]
fn sets_read(_: usize) {}

// A recovery summary's sets as one delivery reads them, filed once by the
// namespace they live in: each namespace's sets and its failed ones, in
// summary order, and whether any of its sets ruled. A reader of one
// namespace reads its sets only.
pub struct NamespaceSets<'s> {
    by: BTreeMap<NodeId, Filed<'s>>,
}

#[derive(Default)]
struct Filed<'s> {
    sets: Vec<&'s SetSummary>,
    failed: Vec<&'s SetSummary>,
    ruled: bool,
}

impl<'s> NamespaceSets<'s> {
    // File `sets`, those `failed` says failed among them as failed too.
    pub fn new(sets: &'s [SetSummary], failed: impl Fn(&SetSummary) -> bool) -> Self {
        sets_read(sets.len());
        let mut by: BTreeMap<NodeId, Filed<'s>> = BTreeMap::new();
        for set in sets {
            let filed = by.entry(set.namespace).or_default();
            filed.sets.push(set);
            if failed(set) {
                filed.failed.push(set);
            }
            filed.ruled |= set
                .outcome
                .is_some_and(|outcome| outcome != RepairOutcome::Unread);
        }
        Self { by }
    }

    // The sets that live in `node`, in summary order.
    pub fn of(&self, node: NodeId) -> &[&'s SetSummary] {
        let sets = self.by.get(&node).map_or(&[][..], |filed| &filed.sets[..]);
        sets_read(sets.len());
        sets
    }

    // The failed sets that live in `node`, in summary order.
    pub fn failed_of(&self, node: NodeId) -> &[&'s SetSummary] {
        let sets = self
            .by
            .get(&node)
            .map_or(&[][..], |filed| &filed.failed[..]);
        sets_read(sets.len());
        sets
    }

    // Whether recovery was carried for `node` that none of its sets ruled
    // on: a namespace with sets when none ruled, and the root with none
    // when `posted_recovery` says the post carried recovery for it.
    pub fn unruled(&self, node: NodeId, posted_recovery: impl FnOnce() -> bool) -> bool {
        match self.by.get(&node) {
            Some(filed) => !filed.ruled,
            None => node == NodeId::ROOT && posted_recovery(),
        }
    }
}

// What a graph job hands over, file by file at every depth, off its
// settled claims, with the repair failure that left any of it short: the
// one reading of every job class's delivery.
pub fn delivery_of(job: &GraphJob, posted: Posted<'_>) -> (Delivery, Option<Failure>) {
    {
        let summary = RootJob::recovery_summary(job);
        let outcomes = summary.outcomes();
        // The rulings' own failure, or else the feed's words when it gave
        // the post up.
        let failure = failure(&summary, &outcomes, job).or(posted.given_up);
        let ignore = posted.ignore;
        // Root members are numbered as the posted files they are; one past
        // them is a file a recovery object announced, which is payload.
        // Once an object owns a member, its role wins over the posted
        // filename. A misleading recovery suffix cannot hide an archive's
        // outputs, including those kept when the archive refused.
        let payload = |member: MemberId| is_payload(job, posted.payload, member);
        // A set whose repair failed covers the member: each failed object,
        // with the namespace it lives in and its short sets, as the summary
        // read them once, filed with the rest by their namespace.
        let is_failed = |set: &SetSummary| {
            failure
                .as_ref()
                .is_some_and(|failure| failure.objects.contains(&set.node))
        };
        let sets = NamespaceSets::new(&summary.sets, is_failed);
        // Recovery the post carried for a namespace that no set of it ruled
        // on, because nothing that described what it covers survived: what
        // is short there is short because that recovery could not be used.
        // Undecided recovery names still count as possible recovery, but
        // an object that identified an archive has resolved that hint.
        // A volume of a set that does not rebuild, as a listing is, is no
        // recovery: it stands aside, and the post carried none for it.
        let checks_only = |member: MemberId| {
            job.tree()
                .child_of(NodeId::ROOT, member)
                .is_some_and(|(owner, _)| !job.tree().rebuilds(owner))
        };
        // Read on the first ask: only a root none of whose sets live in it
        // asks.
        let carried = || {
            (0..posted.files)
                .map(MemberId)
                .any(|member| !payload(member) && !checks_only(member))
        };
        let posted_recovery = std::cell::OnceCell::new();
        let unruled = |node: NodeId| sets.unruled(node, || *posted_recovery.get_or_init(carried));
        // What the sets of a member's namespace say of it: unrepaired where
        // a failed set covers it or the recovery carried for it went
        // unused, vouched where a set that vouched covers it, and unchecked
        // where a set of it vouched and none of its sets describes the
        // member (only what a set describes is checked once one verified). The one place a member
        // is asked whether a set describes it. A set that describes no
        // member checked nothing, and vouches for nothing: an SFV whose
        // entries name none of the job's files leaves them as they are.
        let vouches =
            |set: &SetSummary| set.vouched() && job.writer().covers_some(job.tree(), set.node);
        let described = |node: NodeId, member: MemberId| {
            let covers = |set: NodeId| job.writer().covers(job.tree(), set, member);
            if unruled(node)
                || sets
                    .failed_of(node)
                    .iter()
                    .any(|set| set.leaves_short(member, || covers(set.node)))
            {
                Described::Unrepaired
            } else {
                let of = sets.of(node);
                if of.iter().any(|set| vouches(set) && covers(set.node)) {
                    Described::Vouched
                } else if of.iter().any(|set| vouches(set))
                    && !of.iter().any(|set| covers(set.node))
                {
                    Described::Unchecked
                } else {
                    Described::Otherwise
                }
            }
        };
        // A posted file that is not whole, read by the name it was posted
        // under once the feed gave up every byte the post declared for it:
        // another posting of the place a posted file that brought clean
        // bytes is named into, or a name that says no kind of file. A file
        // that brought anything is short of the rest. The places are read
        // once, when a file the feed gave up first asks.
        let arrived = std::cell::OnceCell::new();
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        let asks = std::cell::Cell::new(0usize);
        let unarrived = |member: MemberId| {
            let Some(name) = (posted.lost)(member) else {
                return Unarrived::Short;
            };
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            asks.set(asks.get() + 1);
            let arrived = arrived.get_or_init(|| {
                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                ARRIVED_COST.with(|cost| {
                    let mut now = cost.get();
                    now.reads += 1;
                    cost.set(now);
                });
                arrived_places(job).collect::<HashSet<Place>>()
            });
            let again = names_a_place(name).is_some_and(|place| arrived.contains(&place));
            if again {
                Unarrived::Again
            } else if names_nothing(name) {
                Unarrived::Unnamed
            } else {
                Unarrived::Short
            }
        };
        let delivery = Delivery::read(
            job.tree(),
            payload,
            |name| par2_damage_ignorable(name, ignore),
            described,
            // A container withheld as never placing every member it named,
            // whose object's run refused to make the members it makes, is
            // withheld for what the run said.
            |node, member| {
                let refused = job.writer().refused(node, member);
                match refused.or_else(|| job.tree().withholds(node, member)) {
                    None | Some(Why::Unmapped) => job
                        .tree()
                        .refused_by(node, member)
                        .and_then(|object| job.writer().run_refused(object))
                        .filter(|why| why.withholds())
                        .or(refused),
                    _ => refused,
                }
            },
            // Read by the name the member is delivered under, so a file a
            // recovery set renamed to what it is counts as that. A piece is
            // no usable file at any depth: a joined split or an archive an
            // archive held is a piece as much as a posted volume is. A
            // member whose name the file system refused has no file at all,
            // and is no usable file either, however long it is. A name that
            // says recovery data says nothing once the member's front rules
            // recovery out (`Namespace::recovery_by_front`): it is the plain
            // file its bytes are.
            |node, member| {
                job.writer().unnamable(node, member)
                    || job.tree().namespace(node).is_some_and(|ns| {
                        ns.get(member).is_some_and(|record| {
                            crate::pipeline::post_health::names_a_piece(&record.output_name)
                                && !(weaver_graph::sniff::names_recovery(&record.output_name)
                                    && ns.recovery_by_front(member) == Some(false))
                        })
                    })
            },
            unarrived,
        );
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        ARRIVED_COST.with(|cost| {
            let mut now = cost.get();
            now.calls += 1;
            now.lost_calls += usize::from(asks.get() > 0);
            now.most_asks = now.most_asks.max(asks.get());
            cost.set(now);
        });
        // A file with an unwanted extension the policy deletes is no file
        // of the delivery: the final move leaves it out.
        let mut delivery = delivery;
        delivery.password_given = job.has_passwords();
        delivery.unmade = job.writer().unmade(job.tree());
        if let Some(policy) = job.writer().removes() {
            delivery.remove_unwanted(|name| policy.removes(name));
        }
        (delivery, failure)
    }
}

// Why a delivery is short of whole, by cause, as every job class words it.
#[derive(Debug, Clone, Copy)]
pub enum Shortfall<'a> {
    // Delivered in part: it says what it lacks, from its lists.
    InPart(&'a Delivery, Option<&'a Failure>),
    // Its failure, and what the policy left out beside it.
    Failed(&'a Failure, &'a Delivery),
    // What was withheld, and what the policy left out beside it.
    Withheld(&'a Delivery),
    // Only what the policy left out.
    Removed(&'a Delivery),
}

impl<'a> Shortfall<'a> {
    pub fn of(delivery: &'a Delivery, failure: Option<&'a Failure>) -> Option<Self> {
        if delivery.status(failure) == JobStatus::Partial {
            return Some(Self::InPart(delivery, failure));
        }
        match failure {
            Some(failure) => Some(Self::Failed(failure, delivery)),
            None if !delivery.withheld.is_empty() => Some(Self::Withheld(delivery)),
            None if !delivery.removed.is_empty() => Some(Self::Removed(delivery)),
            None => None,
        }
    }
}

impl Shortfall<'_> {
    pub fn failure(&self) -> JobFailure {
        match self {
            Self::InPart(delivery, failure) => delivery.partial_failure(*failure),
            Self::Failed(failure, _) => JobFailure::of(failure.code(), self),
            Self::Withheld(delivery) => match delivery.withheld_failure() {
                Some(withheld) => JobFailure::of(withheld.code(), self),
                None => JobFailure::archive_unreadable(self),
            },
            Self::Removed(_) => JobFailure::unwanted_content(self),
        }
    }
}

impl std::fmt::Display for Shortfall<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (why, delivery) = match self {
            Self::InPart(delivery, _) => return formatter.write_str(&delivery.partial_error()),
            Self::Failed(failure, delivery) => (Some(failure.to_string()), delivery),
            Self::Withheld(delivery) => (delivery.withheld_error(), delivery),
            Self::Removed(delivery) => (None, delivery),
        };
        let words: Vec<String> = why.into_iter().chain(delivery.removed_error()).collect();
        formatter.write_str(&words.join("; "))
    }
}

impl Pipeline {
    // A graph job its extraction budget refused fails now, at the
    // extraction stage, with the refusal as its reason. Asked after every
    // step, so nothing more is fetched or decoded for it. True when it
    // failed.
    pub(in crate::pipeline::graph) fn fail_graph_job_on_breach(&mut self, job_id: JobId) -> bool {
        if self.job_failure_started(job_id) {
            return true;
        }
        let breached = self
            .graph_jobs
            .get(&job_id)
            .is_some_and(|job| RootJob::refusal(job).is_some());
        if !breached {
            return false;
        }
        let Some((
            _,
            Some(Failure {
                cause: FailureCause::Refused(rejection),
                ..
            }),
        )) = self.graph_ruling(job_id)
        else {
            return false;
        };
        metrics::failed(metrics::FailedFor::Refused(rejection.reason()));
        self.metrics
            .note_extraction_rejection(rejection.reason().counted_as());
        self.transition_postprocessing_status(
            job_id,
            JobStatus::Extracting,
            crate::pipeline::RuntimeRow::Kept,
        );
        self.fail_job_on_extraction_error(job_id, ExtractionError::Refused(rejection));
        true
    }

    // A graph job its rulings settle before its download ends fails now,
    // in the words of the sets that could not rebuild what they cover, at
    // the repair stage. True when it failed.
    pub(in crate::pipeline) fn fail_graph_job_ruled_short(&mut self, job_id: JobId) -> bool {
        if self.job_failure_started(job_id) {
            return true;
        }
        let Some(failure) = self.graph_jobs.get(&job_id).and_then(super::ruled_short) else {
            return false;
        };
        self.enter_short_stage(job_id, Some(PipelineFailureStage::Repair));
        self.fail_job(job_id, JobFailure::of(failure.code(), &failure));
        true
    }

    // A graph job that comes short fails at the stage that left it so: at
    // repair when a recovery set could not rebuild what it covers, and
    // otherwise at extraction, where nothing came whole.
    fn enter_short_stage(&mut self, job_id: JobId, stage: Option<PipelineFailureStage>) {
        let stalled = match stage {
            Some(PipelineFailureStage::Repair) => {
                metrics::failed(metrics::FailedFor::RepairImpossible);
                JobStatus::Repairing
            }
            Some(
                PipelineFailureStage::Download
                | PipelineFailureStage::Verify
                | PipelineFailureStage::Extract
                | PipelineFailureStage::Move,
            )
            | None => {
                metrics::failed(metrics::FailedFor::NothingWhole);
                JobStatus::Extracting
            }
        };
        self.transition_postprocessing_status(job_id, stalled, crate::pipeline::RuntimeRow::Kept);
    }

    // What the root's recovery objects can say of a graph job now, read
    // off the tree whenever it is asked.
    pub(in crate::pipeline) fn graph_recovery_summary(
        &self,
        job_id: JobId,
    ) -> Option<RecoverySummary> {
        self.graph_jobs.get(&job_id).map(RootJob::recovery_summary)
    }

    // The scripts' PAR status: a recovery object vouched for the job.
    pub(in crate::pipeline) fn graph_recovery_verified(&self, job_id: JobId) -> bool {
        self.graph_recovery_summary(job_id)
            .is_some_and(|summary| summary.verified())
    }

    // The scripts' unpack status: an object below the root produced members.
    pub(in crate::pipeline) fn graph_unpacked(&self, job_id: JobId) -> bool {
        self.graph_jobs.get(&job_id).is_some_and(RootJob::unpacked)
    }

    // A job going away gives back an idle repair slot and its place in the
    // queue. A repair still out keeps its ticket until retirement hears it.
    pub(in crate::pipeline) fn forget_graph_repair(&mut self, job_id: JobId) {
        if let Some(ticket) = self
            .graph_jobs
            .get_mut(&job_id)
            .and_then(GraphJob::forget_slot)
        {
            self.graph_status.repairs.release(ticket);
        }
        self.graph_status.repairs.forget(asker(job_id));
    }

    // The terminal record of the job's delivery, from the census of its
    // root namespace at the last gate before the payload leaves. Returns the
    // files the census refuses the delivery for.
    pub fn reconcile_terminal_delivery(&mut self, job_id: JobId) -> Result<(), Undelivered> {
        let (Some(job), Some(state)) = (self.graph_jobs.get(&job_id), self.jobs.get(&job_id))
        else {
            return Ok(());
        };
        let namespace = job.namespace();
        let ignore = self.par2_ignore_extensions();
        let census: Vec<ClaimedMember> = state
            .spec
            .files
            .iter()
            .zip(0u32..)
            .filter(|(_, index)| {
                is_payload(
                    job,
                    &|member: MemberId| {
                        state
                            .spec
                            .files
                            .get(member.0 as usize)
                            .is_none_or(|file| file.role.counts_toward_health())
                    },
                    MemberId(*index),
                )
            })
            .filter_map(|(file, index)| {
                let member = namespace.get(MemberId(index))?;
                let file_id = NzbFileId {
                    job_id,
                    file_index: index,
                };
                let mut row = ClaimedMember::read(
                    member,
                    par2_damage_ignorable(&member.output_name, &ignore),
                );
                // An article the feed stopped asking for was never lost.
                let losses = self
                    .given_up
                    .get(&job_id)
                    .map_or_default(|given_up| given_up.file(file_id.file_index));
                row.lost_articles = losses.lost;
                row.lost_bytes = losses.bytes;
                row.declared_bytes = file.segments.iter().map(|s| u64::from(s.bytes)).sum();
                Some(row)
            })
            .collect();
        let total_bytes = state.spec.total_bytes;
        metrics::claimed(&census);
        // A file that lost articles on its way in is one missing file, with
        // every article it never received, however often the census runs.
        for row in census.iter().filter(|row| row.lost_articles > 0) {
            let file_id = NzbFileId {
                job_id,
                file_index: row.member.0,
            };
            if self.files_counted_missing.insert(file_id) {
                self.metrics
                    .job_lifecycle
                    .note_file_missing(row.lost_articles as u64);
            }
        }

        let delivery = self.graph_delivery(job_id).unwrap_or_default();
        let refused = claims::refused(&census, &delivery);
        if !refused.is_empty() {
            let undelivered = Undelivered {
                names: refused.iter().map(|row| row.name.clone()).collect(),
                declared_bytes: refused.iter().map(|row| row.declared_bytes).sum(),
            };
            self.semantic_terminal_causes.insert(
                job_id,
                crate::jobs::SemanticTerminalCause::MissingArticlesOrLowHealth,
            );
            return Err(undelivered);
        }

        // An unnamed file that never arrived beside a set extracted whole,
        // such as a recovery volume the repair never needed, is no shortfall.
        let excused: std::collections::HashSet<&str> = if delivery.extracted() {
            delivery.unnamed.iter().map(String::as_str).collect()
        } else {
            Default::default()
        };
        for row in &census {
            match row.claim {
                Claim::Complete => {}
                Claim::Missing { bytes } if excused.contains(row.name.as_str()) => debug!(
                    job_id = job_id.0,
                    member = %row.name,
                    missing_bytes = bytes,
                    "an unnamed posted file never arrived beside a set extracted whole"
                ),
                Claim::Damaged { bytes } => info!(
                    job_id = job_id.0,
                    member = %row.name,
                    damaged_bytes = bytes,
                    lost_articles = row.lost_articles,
                    "delivering a member with damaged ranges as it stands"
                ),
                Claim::Missing { bytes } => warn!(
                    job_id = job_id.0,
                    member = %row.name,
                    missing_bytes = bytes,
                    lost_articles = row.lost_articles,
                    "delivering a member that never fully arrived"
                ),
            }
        }
        let failed_bytes = census
            .iter()
            .map(ClaimedMember::failed_bytes)
            .fold(0u64, u64::saturating_add)
            .min(total_bytes);
        let health = if total_bytes == 0 {
            1000
        } else {
            health_milli(total_bytes, failed_bytes)
        };
        self.terminal_reconciliations.insert(
            job_id,
            TerminalReconciliation {
                failed_bytes,
                health,
                discards: Vec::new(),
            },
        );
        Ok(())
    }

    // The password an archive of the job opened with, kept sealed in the
    // job's metadata as the job delivers, so the history can say which
    // candidate worked. Nothing is kept when no archive needed one.
    fn record_validated_archive_password(&mut self, job_id: JobId) {
        let Some(password) = self
            .graph_jobs
            .get(&job_id)
            .and_then(GraphJob::opening_password)
        else {
            return;
        };
        let sealed = match self.db.seal_validated_archive_password(password) {
            Ok(sealed) => sealed,
            Err(error) => {
                warn!(job_id = job_id.0, error = %error, "could not seal the validated archive password");
                return;
            }
        };
        let Some(state) = self.jobs.get_mut(&job_id) else {
            return;
        };
        let key = crate::history::attributes::VALIDATED_ARCHIVE_PASSWORD_ATTRIBUTE_KEY;
        let mut metadata = state.spec.metadata.to_vec();
        metadata.retain(|(name, _)| name != key);
        metadata.push((key.to_string(), sealed));
        state.spec.metadata = metadata.as_slice().into();
        let update = crate::jobs::JobUpdate {
            metadata: crate::jobs::FieldUpdate::Set(metadata),
            ..Default::default()
        };
        if let Err(error) = self.db.update_active_job(job_id, &update) {
            warn!(job_id = job_id.0, error = %error, "could not persist the validated archive password");
        }
    }

    // Each file the job hands over, said once, as the job delivers: the
    // tree places names until then.
    fn log_deliveries(&self, job_id: JobId) {
        for file in self.graph_delivery(job_id).unwrap_or_default().files {
            info!(
                job_id = job_id.0,
                name = %file.name,
                from = %file.from,
                depth = file.depth,
                whole = file.whole,
                "member delivered"
            );
        }
    }

    // What a graph job hands over, file by file at every depth, off its
    // settled claims, with the repair failure that left any of it short.
    // `None` once the job has gone. The reading is `delivery_of`'s, with
    // what the post says of each posted file.
    fn graph_ruling(&self, job_id: JobId) -> Option<(Delivery, Option<Failure>)> {
        let job = self.graph_jobs.get(&job_id)?;
        let state = self.jobs.get(&job_id)?;
        let given_up = self.given_up.get(&job_id);
        let files = &state.spec.files;
        let (mut delivery, failure) = delivery_of(
            job,
            Posted {
                files: files.len() as u32,
                payload: &|member| {
                    files
                        .get(member.0 as usize)
                        .is_none_or(|file| file.role.counts_toward_health())
                },
                // A posted file the feed gave up every byte of that the
                // post declared for it, lost or abandoned.
                lost: &|member| {
                    let file = files.get(member.0 as usize)?;
                    let declared: u64 = file
                        .segments
                        .iter()
                        .map(|segment| u64::from(segment.bytes))
                        .sum();
                    let lost = given_up.map_or(0, |given_up| given_up.file(member.0).bytes);
                    (declared > 0 && lost >= declared).then_some(file.filename.as_str())
                },
                ignore: &self.par2_ignore_extensions(),
                given_up: self
                    .post_probes
                    .dead
                    .get(&job_id)
                    .map(Failure::post_given_up),
            },
        );
        delivery.articles_lost = given_up.is_some_and(|given_up| given_up.missing_bytes() > 0);
        Some((delivery, failure))
    }

    // Whether a graph job that delivered nothing whole failed for its post:
    // a recovery object could not rebuild what it found, or what it lacks
    // never arrived. A member an object withheld, a password it was not
    // given or a refusal of the job's extraction budget is the extraction's
    // failure, not the post's.
    pub(in crate::pipeline) fn graph_failure_is_health(&self, job_id: JobId) -> bool {
        self.graph_ruling(job_id)
            .is_some_and(|(delivery, failure)| failure_is_health(&delivery, failure.as_ref()))
    }

    // What `graph_delivery` and `graph_failure_is_health` answer, off one
    // reading of the job: the two read the same state.
    #[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
    pub(in crate::pipeline) fn graph_delivery_and_health(
        &self,
        job_id: JobId,
    ) -> (Option<Delivery>, bool) {
        match self.graph_ruling(job_id) {
            Some((delivery, failure)) => {
                let health = failure_is_health(&delivery, failure.as_ref());
                (Some(delivery), health)
            }
            None => (None, false),
        }
    }

    // Record with a failing graph job that what it withheld was refused
    // only because the policy holds runs to the profile's ceiling, so its
    // history offers a reprocess with no memory limit. A window over the
    // machine, or any other refusal, records nothing.
    fn mark_failed_for_memory(&mut self, job_id: JobId) {
        use crate::history::attributes::{FAILED_FOR_MEMORY_ATTRIBUTE_KEY, failed_for_memory};
        let too_large = self.graph_ruling(job_id).is_some_and(|(delivery, _)| {
            delivery
                .withheld
                .iter()
                .any(|(_, why)| matches!(why, weaver_graph::Why::TooLarge { .. }))
        });
        let held = self
            .graph_jobs
            .get(&job_id)
            .is_some_and(GraphJob::held_to_ceiling);
        let Some(state) = self.jobs.get_mut(&job_id) else {
            return;
        };
        if too_large && held && !failed_for_memory(&state.spec.metadata) {
            weaver_server_base::ingest::metadata::edit_shared(&mut state.spec.metadata, |list| {
                list.push((FAILED_FOR_MEMORY_ATTRIBUTE_KEY.to_string(), "1".to_string()))
            });
        }
    }

    // Whether a graph job's failure is the feed's: no set failed and the
    // feed gave the post up.
    fn graph_failure_from_feed(&self, job_id: JobId) -> bool {
        self.graph_ruling(job_id)
            .and_then(|(_, failure)| failure)
            .is_some_and(|failure| failure.from_feed())
    }

    pub fn graph_delivery(&self, job_id: JobId) -> Option<Delivery> {
        self.graph_ruling(job_id).map(|(delivery, _)| delivery)
    }

    // Why a graph job delivered short of whole, for its terminal record: the
    // stage that left it short, and the error a recovery object that could
    // not rebuild what it found words, or else what was withheld. `None`
    // once the job has gone.
    pub fn graph_shortfall(
        &self,
        job_id: JobId,
    ) -> Option<(PipelineFailureStage, Option<JobFailure>)> {
        self.graph_delivered_verdict(job_id)
            .map(|verdict| (verdict.shortfall_stage, verdict.shortfall))
    }

    // What a graph job's delivery came to, as its row keeps it from the
    // moment the final move begins. `None` once the job has gone.
    pub(in crate::pipeline) fn graph_delivered_verdict(
        &self,
        job_id: JobId,
    ) -> Option<crate::post_processing::model::DeliveredVerdict> {
        let (delivery, failure) = self.graph_ruling(job_id)?;
        let partial = delivery.status(failure.as_ref()) == JobStatus::Partial;
        Some(crate::post_processing::model::DeliveredVerdict {
            partial,
            shortfall_stage: delivery.shortfall_stage(failure.as_ref()),
            shortfall: Shortfall::of(&delivery, failure.as_ref()).map(|why| why.failure()),
            recovery_verified: self.graph_recovery_verified(job_id),
            unpacked: self.graph_unpacked(job_id),
        })
    }

    // The status a graph job with nothing left to wait for ends in. `None`
    // once the job has gone.
    pub fn graph_terminal_status(&self, job_id: JobId) -> Option<JobStatus> {
        let (delivery, failure) = self.graph_ruling(job_id)?;
        Some(delivery.status(failure.as_ref()))
    }

    // What a job that delivered in part delivered, said once, as it is
    // delivered.
    fn log_delivered_in_part(&self, job_id: JobId) {
        let Some((delivery, _)) = self.graph_ruling(job_id) else {
            return;
        };
        info!(
            job_id = job_id.0,
            whole = ?delivery.whole,
            damaged = ?delivery.damaged,
            unrepaired = ?delivery.unrepaired,
            withheld = ?delivery.withheld,
            "the job delivered in part"
        );
    }

    // Show the root's phase as the job's status when it changed, and keep
    // it with the job. Reaching Done is the one moment every recovery object
    // that will ever rule has ruled: nothing waits on bytes, none is still
    // to rule, and no object below the root is still producing members that
    // could bring another. Each set's ruling and what the repair came to are
    // said then, once, as the phase is. The job leaves the root there, and
    // its health probe with it: nothing is downloading for a round to rule
    // on.
    pub(in crate::pipeline::graph) fn report_graph_phase(&mut self, job_id: JobId) {
        if !self.jobs.contains_key(&job_id) {
            return;
        }
        let Some(graph) = self.graph_jobs.get_mut(&job_id) else {
            return;
        };
        let before = graph.reported_phase();
        let Some(phase) = graph.phase_change() else {
            return;
        };
        metrics::phase(phase);
        let mut stage = stage_events(
            job_id,
            before,
            phase,
            &*graph,
            graph.repair_reported(),
            graph.repair_ended_at(),
        );
        if phase == RootPhase::Done {
            self.post_probes.retire(job_id);
            log_set_rulings(job_id, graph);
            stage.extend(unused_sets(job_id, graph));
            let summary = RootJob::recovery_summary(&*graph);
            metrics::repaired(&summary, &summary.outcomes());
        }
        for event in stage {
            self.emit_job_event(event);
        }
        self.time_graph_stage(job_id, phase);
        let Some(state) = self.jobs.get_mut(&job_id) else {
            return;
        };
        let entered = shown_status(phase, &state.status);
        if let Some(status) = entered.clone() {
            let lane = state.post_state;
            state.status = status;
            state.refresh_runtime_lanes_from_status();
            self.metrics.post_state_moved(lane, state.post_state);
        }
        if let Err(error) =
            self.db
                .try_queue_job_write(job_id, WriteLabel::SaveActiveJobRootPhase, move |db| {
                    db.save_active_job_root_phase(job_id, phase)
                })
        {
            warn!(job_id = job_id.0, error = %error, "could not queue the root phase write");
        }
        // The status the job entered, as the e2e hooks name it, once the
        // phase it shows is queued for the database. Extracting is held on
        // the engine run that does it, off this loop.
        let hook = match entered {
            Some(JobStatus::Verifying) => {
                Some(weaver_server_base::e2e_failpoint::STATUS_ENTER_VERIFYING)
            }
            Some(JobStatus::Repairing) => {
                Some(weaver_server_base::e2e_failpoint::STATUS_ENTER_REPAIRING)
            }
            _ => None,
        };
        if let Some(hook) = hook {
            weaver_server_base::e2e_failpoint::maybe_delay(hook);
            weaver_server_base::e2e_failpoint::maybe_trip(hook);
        }
    }

    // The stage clocks and phase rows of the root's phases. A phase opens
    // its own as the root enters it; reaching a later phase closes every
    // earlier one. A root back to downloading for recovery, then repairing
    // again, keeps the repair it opened first.
    pub(in crate::pipeline::graph) fn time_graph_stage(&mut self, job_id: JobId, phase: RootPhase) {
        let order = |phase: RootPhase| match phase {
            RootPhase::Downloading => 0,
            RootPhase::Verifying => 1,
            RootPhase::Repairing => 2,
            RootPhase::Extracting => 3,
            RootPhase::Done => 4,
        };
        let reached = order(phase);
        if reached > order(RootPhase::Verifying) {
            self.note_stage_finished(job_id, JobStageKind::Verify);
        }
        if reached > order(RootPhase::Repairing) {
            self.phase_end(job_id, JobPhase::Repairing);
        }
        if reached > order(RootPhase::Extracting) {
            self.phase_end(job_id, JobPhase::Extracting);
        }
        match phase {
            RootPhase::Verifying => self.note_stage_started(job_id, JobStageKind::Verify),
            RootPhase::Repairing => self.phase_begin_unsampled(job_id, JobPhase::Repairing),
            RootPhase::Extracting => self.phase_begin_unsampled(job_id, JobPhase::Extracting),
            RootPhase::Downloading | RootPhase::Done => {}
        }
    }

    // What the job's last step did, as its events: a posted file that
    // landed is a file complete and the queue scripts' FILE_DOWNLOADED.
    pub(in crate::pipeline::graph) fn publish_graph_notes(&mut self, job_id: JobId) {
        let Some(graph) = self.graph_jobs.get_mut(&job_id) else {
            return;
        };
        for note in graph.take_notes() {
            match note {
                Note::Landed(volume) => {
                    let Some(file) = self
                        .jobs
                        .get(&job_id)
                        .and_then(|state| state.spec.files.get(volume.0 as usize))
                    else {
                        continue;
                    };
                    let event = PipelineEvent::FileComplete {
                        file_id: NzbFileId {
                            job_id,
                            file_index: volume.0,
                        },
                        filename: file.filename.clone(),
                        total_bytes: file
                            .segments
                            .iter()
                            .map(|segment| u64::from(segment.bytes))
                            .sum(),
                    };
                    self.raise_queue_script_event(
                        job_id,
                        crate::post_processing::model::QueueEvent::FileDownloaded,
                        None,
                    );
                    self.emit_job_event(event);
                }
                // A repair is complete when it comes back applied, and is
                // said then, once: no phase the job enters says it again.
                Note::Repaired(slices) => {
                    self.metrics
                        .job_lifecycle
                        .note_repair(StageOutcomeKind::Complete, slices);
                    if let Some(state) = self.jobs.get_mut(&job_id) {
                        state.repaired = true;
                    }
                    let _ = self.event_tx.send(PipelineEvent::RepairComplete {
                        job_id,
                        slices_repaired: u32::try_from(slices).unwrap_or(u32::MAX),
                    });
                }
                Note::GivenBack(given_back) => {
                    let reason = crate::pipeline::graph::checkpoint::give_up_reason(given_back.why);
                    self.note_demotion_support_fact(job_id, reason);
                    self.emit_job_event(PipelineEvent::ArchiveDemoted {
                        job_id,
                        member: given_back.member,
                        container: given_back.container,
                        reason,
                    });
                }
                // The queue fetches it again as first dispatched.
                Note::Unread(volume, ordinal) => {
                    if self.revert_adopted_file_to_nntp(job_id, volume.0) {
                        continue;
                    }
                    let segment_id = weaver_server_base::jobs::ids::SegmentId {
                        file_id: NzbFileId {
                            job_id,
                            file_index: volume.0,
                        },
                        segment_number: ordinal,
                    };
                    self.push_requeued_segment(segment_id);
                }
            }
        }
    }
}

// The stage events a change of the job's phase says: the stage it left
// ends, and the one it entered starts. Verification passed when it led to
// no repair and every set vouched. A repair failed is said once, as a job
// that entered repair ends, when the job's own failure names a set that
// could not rebuild what it found: a set that ruled so while another object
// had still to repair is said nothing of when that repair made it good. A
// set that ruled so where another set of its namespace vouched and left it
// clean is not a failure of the job, and says none. The failure carries when
// the repair stopped running, so the job's timeline puts it there and not at
// the job's end.
pub fn stage_events(
    job_id: JobId,
    before: Option<RootPhase>,
    phase: RootPhase,
    job: &dyn RootJob,
    repair_reported: bool,
    repair_ended_at: Option<i64>,
) -> Vec<PipelineEvent> {
    let summary = job.recovery_summary();
    let mut events = Vec::new();
    match before {
        Some(RootPhase::Verifying) => events.push(PipelineEvent::JobVerificationComplete {
            job_id,
            passed: phase != RootPhase::Repairing && summary.settled(),
        }),
        Some(RootPhase::Extracting) => events.push(PipelineEvent::ExtractionComplete { job_id }),
        Some(RootPhase::Repairing | RootPhase::Downloading | RootPhase::Done) | None => {}
    }
    if phase == RootPhase::Done && repair_reported {
        let outcomes = summary.outcomes();
        let failed = failure(&summary, &outcomes, job).map_or_default(|failure| failure.objects);
        if let Some((damaged, reachable)) =
            summary
                .sets
                .iter()
                .zip(outcomes)
                .find_map(|(set, outcome)| match outcome {
                    RepairOutcome::Impossible { damaged, reachable }
                        if failed.contains(&set.node) =>
                    {
                        Some((damaged, reachable))
                    }
                    _ => None,
                })
        {
            events.push(PipelineEvent::RepairFailed {
                job_id,
                fault: NotRepairable { damaged, reachable },
                ended_at_ms: repair_ended_at,
            });
        }
    }
    match phase {
        RootPhase::Verifying => events.push(PipelineEvent::JobVerificationStarted { job_id }),
        RootPhase::Repairing => events.push(PipelineEvent::RepairStarted { job_id }),
        RootPhase::Extracting => events.push(PipelineEvent::ExtractionReady { job_id }),
        RootPhase::Downloading | RootPhase::Done => {}
    }
    events
}
