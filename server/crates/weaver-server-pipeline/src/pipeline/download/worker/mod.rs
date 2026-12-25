// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::pipeline::download::scheduler::Handout;
use crate::pipeline::download::transport::{RungChange, ServerPipelineExplorer};
use crate::pipeline::graph::disk::VolumeLeases;
use weaver_nntp::client::FetchAttemptOutcome;
use weaver_server_disk::operations::disk::volume::Reservation;
use weaver_server_disk::operations::disk::writer::Prepaid;

mod completion;
mod eligibility;
mod landing;
mod lanes;
mod leases;
mod metrics;
mod ownership;
mod pressure;
mod refill;
mod spawn;
pub mod volume_pace;

use landing::{Armed, Landing};
pub use landing::{ParkedResults, StepCredit, VolumeHolds};

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub use leases::queued_files_may_pass;
pub(in crate::pipeline::download) use leases::{
    BlockedBy, ScanMemo, ServableWork, ServableWorkFilter,
};
pub(in crate::pipeline) use refill::HeldDownloadRefill;
#[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
pub(in crate::pipeline) use spawn::lane_acquire_failure_for_work;

enum DispatchAttempt {
    // A lease for this job went to a worker.
    Dispatched(JobId),
    NoWork,
    StopAll,
}

#[derive(Debug, Default, Clone, Copy)]
struct DownloadPipelineBacklog {
    articles_in_flight: usize,
    active_connections: usize,
    active_decodes: usize,
    delayed_retries: usize,
    released_results: usize,
    released_result_bytes: u64,
    pending_decodes: usize,
}

const DOWNLOAD_PRESSURE_SOFT_PERCENT: u64 = 70;
const SOFT_PRESSURE_DISPATCH_MAX_DELAY: Duration = Duration::from_millis(150);
const SOFT_PRESSURE_DISPATCH_MIN_DELAY: Duration = Duration::from_millis(1);
const NO_ELIGIBLE_SERVER_WARN_INTERVAL: Duration = Duration::from_secs(60);
const BODY_LANE_CAPACITY_LOG_INTERVAL: Duration = Duration::from_secs(60);
const BODY_FETCH_FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(60);
const OWNED_LANE_ACQUIRE_FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(60);
// How often one job may write each kind of per-article warning at WARN.
pub(crate) const ARTICLE_WARNING_LOG_INTERVAL: Duration = Duration::from_secs(60);

// The warnings one article raises, each throttled apart per job, so a burst
// of one kind does not hide the first line of another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArticleWarning {
    // Every server is missing the article.
    Missing,
    // The article spent its retries.
    RetriesSpent,
    // The article's retry is held behind a quarantined server's probe.
    RetryHeld,
    // A body arrived for a job that is gone.
    JobGone,
    // A body did not decode, and the article is asked for again.
    DecodeFailed,
    // A body did not decode, and the article is given up.
    DecodeGivenUp,
    // No server may fetch the article.
    Unservable,
    // A part was left to repair for want of a start.
    NoUsableStart,
    // A decoded part found no room on disk, and the job waits for room.
    NoRoom,
    // A decoded part found no room for a job that no longer fetches.
    NoRoomAfterFetch,
}
// How often one job may report that a dispatch pass found it ineligible.
//
// A dispatch wake costs a pass, and passes come in bursts: a job in a phase
// that dispatches nothing — extracting, repairing, moving — is re-visited by
// every one of them. Unthrottled that is hundreds of identical lines a second
// for as long as the phase lasts, written synchronously on the pipeline actor
// thread, which is the same thread the stall itself needs to get work moving.
pub(crate) const DISPATCH_INELIGIBLE_LOG_INTERVAL: Duration = Duration::from_secs(60);
// How often a dispatch pass re-asks for its first server ranking while the
// health lock is held by a lane worker, and how long it waits between asks.
// The critical sections behind that lock are microseconds long, so the whole
// budget is well under a millisecond and nearly every ask after the first
// lands.
const PASS_RANKING_CONTENTION_RETRIES: usize = 8;
const PASS_RANKING_CONTENTION_PAUSE: Duration = Duration::from_micros(50);

// The per-job window every job-scoped log throttle uses.
pub type JobLogThrottle = weaver_log_throttle::KeyedThrottle<JobId>;

// How long the servers must stay below their connection cap, with work
// queued, before that is reported. Short enough to catch a lane that never
// opens, long enough that ordinary refill gaps between batches say nothing.
const DOWNLOAD_LANES_UNDER_CAP_WINDOW: Duration = Duration::from_secs(5);
const DOWNLOAD_RESTART_DURABLE_LEAD_RETRY_DELAY: Duration = Duration::from_millis(250);
const BODY_LANE_UNAVAILABLE_RETRY_DELAY: Duration = Duration::from_millis(250);
const BODY_SERVER_BLOCKED_RECHECK_DELAY: Duration = Duration::from_secs(5);
pub(in crate::pipeline) const DOWNLOAD_DISPATCH_STALL_LOG_INTERVAL: Duration =
    Duration::from_secs(10);
// How long a dispatch stall nothing explains may last before the watchdog
// kicks it: every dispatch-side hold on the stalled jobs is cleared and a
// pass runs against the result.
pub(in crate::pipeline) const DOWNLOAD_DISPATCH_STALL_KICK_AFTER: Duration =
    Duration::from_secs(2 * 60);
// How long after a kick that moved none of the stalled jobs' bytes the
// watchdog releases them: their queued articles are booked missing, as for
// work no server can serve, and each job goes on to its completion check.
pub(in crate::pipeline) const DOWNLOAD_DISPATCH_STALL_RELEASE_AFTER: Duration =
    Duration::from_secs(10 * 60);

// The environment variable that switches the stall watchdog's escalations.
// Recovery is on unless it says `0`, `false` or `off`.
pub(crate) const DOWNLOAD_STALL_RECOVERY_ENV: &str = "WEAVER_DOWNLOAD_STALL_RECOVERY";

// Whether the stall watchdog escalates, from the value of
// [`DOWNLOAD_STALL_RECOVERY_ENV`]. On by default: absent, empty, or any value
// other than `0`, `false` or `off` (case-insensitive) enables it.
pub(crate) fn download_stall_recovery_from_env_value(value: Option<String>) -> bool {
    let Some(value) = value else {
        return true;
    };
    let value = value.trim();
    !(value == "0" || value.eq_ignore_ascii_case("false") || value.eq_ignore_ascii_case("off"))
}

// A download dispatch stall the watchdog is timing: queued work, dispatch
// running, and no article completing anywhere.
#[derive(Debug, Clone)]
pub(crate) struct DispatchStallWatch {
    // When the stall began counting: first seen, or when the last timed
    // wait that explained it ends.
    pub(in crate::pipeline) since: Instant,
    // The completed-article count when the watch started. Any article
    // downloaded after that ends the stall.
    pub(in crate::pipeline) segments_downloaded: u64,
    // When the stall was kicked, and each stalled job's downloaded bytes at
    // that moment. A job whose bytes moved since is not released.
    pub(in crate::pipeline) kick: Option<(Instant, HashMap<JobId, u64>)>,
}

// How many retries inside one stall-log window, with nothing downloaded in
// the same window, read as a retry storm rather than as ordinary churn. A
// healthy pipeline retries a handful of articles per window and finishes
// others alongside them; a thousand retries and no completion is a loop.
pub(in crate::pipeline) const DOWNLOAD_RETRY_STORM_THRESHOLD: u64 = 1_000;

#[derive(Debug, Clone, Copy)]
pub struct DownloadPressure {
    pub(in crate::pipeline) state: DownloadPressureState,
    reason: DownloadPressureReason,
    decode_backlog_bytes: u64,
    // Resident bytes control shared write pressure.
    write_buffered_bytes: u64,
    // Known UU files may dispatch only their cursor-closing work while capped.
    uu_spool_admission_capped: bool,
    decode_hard_limit_bytes: u64,
    write_hard_limit_bytes: u64,
}

impl Pipeline {
    // The job every handout comes from while it can serve the asking
    // server: the first eligible job in dispatch order.
    pub(in crate::pipeline) fn current_hot_job(&self) -> Option<JobId> {
        self.download_scheduler_eligible_jobs().first().copied()
    }

    // The servers a dispatch pass hands leases to, best first. A pass's
    // first ranking is worth a short wait when the health lock is busy: the
    // only fallback is the idle connections, and a pass that starts with
    // none of those would otherwise send nothing at all.
    fn rank_servers_for_pass(&self, first_of_pass: bool) -> Option<Vec<usize>> {
        let attempts = if first_of_pass {
            PASS_RANKING_CONTENTION_RETRIES
        } else {
            1
        };
        for attempt in 0..attempts {
            if let Some(order) = self
                .nntp
                .blocking_body_server_order(weaver_nntp::ServerSet::EMPTY)
            {
                return Some(order.into_iter().map(|server| server.0).collect());
            }
            if attempt + 1 < attempts {
                std::thread::sleep(PASS_RANKING_CONTENTION_PAUSE);
            }
        }
        None
    }

    // Order the servers one dispatch attempt may ask, in place.
    //
    // Idle-first, but only inside a priority group. The pool's ranking
    // already puts the higher group first, and a lower group may take
    // ordinary work only once the higher one is out of seats — a preference
    // order, unlike backfill, which is a reservation and so stays last
    // whatever group it is in. Sorting on idleness alone promoted whichever
    // server happened to be holding a cached lane over the whole group above
    // it, so a job retrying hard on a low-priority server quietly handed it
    // everyone else's work. The sort is stable, so the pool's own ranking
    // survives inside each group.
    // The fill servers this pass may send a hinted article to instead of its
    // hinted one, for the rotation hint: the article stays off its server
    // only while one of these could take it now. A fill server takes an
    // article now only through an idle lane, the same fact the candidate
    // order prefers; one whose every lane is busy would leave the hinted
    // server idle for as long as its current body runs. Unknown when the
    // pass never ranked.
    pub(in crate::pipeline) fn rotation_alternatives_for_pass(
        ranked: Option<&[usize]>,
        backfill_flags: &[bool],
        idle_by_server: &HashMap<usize, usize>,
    ) -> Option<weaver_nntp::ServerSet> {
        ranked.map(|order| {
            order
                .iter()
                .copied()
                .filter(|server| !backfill_flags.get(*server).copied().unwrap_or(false))
                .filter(|server| idle_by_server.contains_key(server))
                .collect()
        })
    }

    pub fn order_dispatch_candidates(
        servers: &mut [usize],
        groups: &[u32],
        backfill_flags: &[bool],
        idle_by_server: &HashMap<usize, usize>,
    ) {
        servers.sort_by_key(|server| {
            (
                backfill_flags.get(*server).copied().unwrap_or(false),
                groups.get(*server).copied().unwrap_or(u32::MAX),
                !idle_by_server.contains_key(server),
            )
        });
    }

    // Start one more connection: choose the server, ask the scheduler what
    // that server should fetch, lease it and hand it to a worker.
    //
    // The server comes first because the scheduler's answer is per server:
    // the hot job may have nothing left that server A may fetch while server
    // B could still carry it. Servers are tried in the pool's own ranking,
    // and within one priority group those where an idle worker already
    // holds a connection come ahead of the rest. A server is only asked
    // while it can still seat the lease:
    // an idle connection or a free permit beyond what this pass has already
    // sent it. Without that, a pass that opens several lanes would send two
    // dials at a server with one free permit, and the second would sit in
    // the pool's contention loop instead of fetching. The seat count is the
    // one the pass started with, not a fresh reading — see the retain below.
    fn dispatch_one_download_lane(
        &mut self,
        pressure: DownloadPressure,
        sent_this_pass: &mut HashMap<usize, usize>,
        headroom_at_pass_start: &mut HashMap<usize, usize>,
        ranked_this_pass: &mut Option<Vec<usize>>,
    ) -> DispatchAttempt {
        let idle_by_server = self.idle_download_lanes_by_server();
        let backfill_flags = self.nntp.pool().server_backfill_flags();
        let mut servers: Vec<usize> = match self.rank_servers_for_pass(ranked_this_pass.is_none()) {
            Some(order) => {
                *ranked_this_pass = Some(order.clone());
                order
            }
            // The ranking is contended right now, most likely by the lane
            // workers this very pass just started, which take the same health
            // lock as they dial. The order the pass last ranked is still good
            // for the seats it started with; only a pass that never ranked
            // falls back to the idle connections, and the next pass ranks
            // again. Giving up here instead cut a pass short at whatever
            // point the contention landed, and at a different one each run.
            None => match ranked_this_pass {
                Some(order) => order.clone(),
                None => idle_by_server.keys().copied().collect(),
            },
        };
        self.download_pass_fill_servers = Self::rotation_alternatives_for_pass(
            ranked_this_pass.as_deref(),
            backfill_flags,
            &idle_by_server,
        );
        let groups = self.nntp.pool().server_groups().to_vec();
        Self::order_dispatch_candidates(&mut servers, &groups, backfill_flags, &idle_by_server);
        // The backfill tier comes last, and only for what the fill tier has
        // given up on: the scheduler's filter holds a backfill server to
        // articles every available fill server is excluded from.
        if !servers.iter().any(|server| backfill_flags[*server]) {
            let fill = self.nntp.pool().fill_servers();
            if let Some(order) = self.nntp.blocking_body_server_order(fill) {
                for server in order {
                    if backfill_flags[server.0] && !servers.contains(&server.0) {
                        servers.push(server.0);
                    }
                }
            }
        }
        servers.retain(|server| {
            self.pass_has_seat(
                *server,
                &idle_by_server,
                sent_this_pass,
                headroom_at_pass_start,
            )
        });
        for server_idx in servers {
            let spill_in_flight = self.spill_job_in_flight_on(server_idx);
            // The lane does not exist yet, so it holds nothing: `lane_id` is
            // taken before the ask so the share is measured against it, and
            // the scheduler cannot find it saturated. It is taken before the
            // mode too: on the trial a lapsed pin gets, one lane alone runs
            // pipelined.
            let lane_id = Self::next_download_lane_id();
            let lane_mode = self.download_lane_mode_for_lane(server_idx, pressure, true, lane_id);
            let want = self.download_refill_want(lane_mode);
            let lane_share = crate::pipeline::download::scheduler::LaneShare {
                lane_id,
                depth: lane_mode.max_depth(),
            };
            let works = match self.next_works_for_lane(
                server_idx,
                want,
                Some(lane_share),
                spill_in_flight,
                pressure,
            ) {
                Handout::Idle | Handout::Saturated { .. } => continue,
                Handout::Yield(_) => return DispatchAttempt::StopAll,
                Handout::Works(works) => works,
            };
            let Some(lease) =
                self.lease_for_handout(lane_id, server_idx, lane_mode, pressure, works)
            else {
                return DispatchAttempt::NoWork;
            };
            let activation_items = Self::activation_items(&lease);
            self.activate_download_batch_lease(&lease, &activation_items, true);
            if let Some(owner) = self.download_lane_owners.get_mut(&lane_id) {
                owner.server_idx = Some(server_idx);
            }
            let job_id = lease.job_id;
            self.spawn_download_batch(lease);
            *sent_this_pass.entry(server_idx).or_default() += 1;
            return DispatchAttempt::Dispatched(job_id);
        }
        DispatchAttempt::NoWork
    }

    // The servers of the connections idle workers are keeping, and how many
    // each keeps.
    pub(in crate::pipeline) fn idle_download_lanes_by_server(&self) -> HashMap<usize, usize> {
        let mut idle_by_server: HashMap<usize, usize> = HashMap::new();
        for server in self
            .owned_download_lane_pool
            .idle_lane_servers()
            .into_iter()
            .flatten()
        {
            *idle_by_server.entry(server).or_default() += 1;
        }
        idle_by_server
    }

    // The servers posting has filled now: a posting lane holds a permit or a
    // post waits for one, and every free permit and idle download lane is
    // set aside for a waiting post, so none is left to take a lease. With no
    // post waiting that is no free permit and no idle lane. A few atomic
    // reads per server; the idle lanes are counted only when some server is
    // otherwise filled.
    pub(in crate::pipeline) fn servers_filled_by_posting(&self) -> weaver_nntp::ServerSet {
        let pool = self.nntp.pool();
        let filled: weaver_nntp::ServerSet = (0..pool.server_count())
            .filter(|idx| {
                let server = weaver_nntp::ServerId(*idx);
                let waiting = pool.post_waiters(server);
                (pool.post_lanes_held(server) > 0 || waiting > 0)
                    && pool.server_load(*idx).0 <= waiting
            })
            .collect();
        if filled.is_empty() {
            return filled;
        }
        let idle = self.idle_download_lanes_by_server();
        filled
            .iter()
            .filter(|idx| {
                let idle = idle.get(idx).copied().unwrap_or(0);
                pool.server_load(*idx).0 + idle <= pool.post_waiters(weaver_nntp::ServerId(*idx))
            })
            .collect()
    }

    // Whether `server` can still seat one more connection this pass: an idle
    // connection or a free permit beyond what the pass has already sent it.
    pub(in crate::pipeline) fn pass_has_seat(
        &self,
        server: usize,
        idle_by_server: &HashMap<usize, usize>,
        sent_this_pass: &HashMap<usize, usize>,
        headroom_at_pass_start: &mut HashMap<usize, usize>,
    ) -> bool {
        let idle = idle_by_server.get(&server).copied().unwrap_or(0);
        // A server holding new connections back (a quarantine waiting on
        // its one probe, or the delay after a failed dial) seats only the
        // connections it already has, and one whose probe is due seats
        // one more, the probe. A lease past those would only come back
        // refused, and every refusal would put the work back for the next
        // pass to send again. The work waits in its queue instead, and the
        // run loop wakes dispatch on the server's recovery or on the
        // hold's deadline.
        let available = self.nntp.pool().new_connection_seats(server);
        // The seat count is read once per server per pass, the first time
        // the pass looks at it and so before it has sent anything there.
        // Re-reading it would charge each lease twice: once as a lease in
        // `sent`, and again as the permit its lane has meanwhile taken —
        // the lane worker runs on its own thread, so how much of that has
        // happened by the next iteration is a matter of thread scheduling.
        // A pass that measured itself that way stopped around half its
        // configured capacity, and stopped at a different place each run.
        let seats = *headroom_at_pass_start
            .entry(server)
            .or_insert_with(|| self.download_seats_left_by_posts(server, idle + available));
        let sent = sent_this_pass.get(&server).copied().unwrap_or(0);
        seats > sent
    }

    // `seats` of `server` less one for each post waiting for one of its
    // permits. A permit that comes back goes to the waiting post, which lets
    // it go at once for its own lease to take; while the post is still
    // counted as waiting, that free permit is the post's and not a seat for
    // a download dial. One atomic read.
    fn download_seats_left_by_posts(&self, server: usize, seats: usize) -> usize {
        seats.saturating_sub(self.nntp.pool().post_waiters(weaver_nntp::ServerId(server)))
    }

    // Open the connections a barred job is about to need, while it is barred.
    //
    // A job whose first wave is held behind a barrier, the recovery index
    // bootstrap being the standing case, may only lease the barrier's own
    // work, so dispatch cuts one batch and stops. Nothing in the barrier
    // requires the connections to wait: without this, the moment payload
    // leases go out, each lane pays a TCP, TLS, greeting and authentication
    // exchange before its first BODY, one after another, on a job that has
    // been waiting on exactly those bytes.
    //
    // The warm is the job's share and no more. It never exceeds the free
    // connections, the job's even split of the connection capacity across
    // admitted NZBs, or the payload articles it has queued, since a warm
    // connection no lease will claim is a socket held open for nothing.
    //
    // A warm only ever fills a seat no demanded work has claimed. The pass's
    // own seat ledger says which: a server's seats at pass start, less what
    // the pass handed out there, less the idle connections holding seats now.
    // A lease handed to a worker has claimed its seat whether or not the
    // worker has dialed yet. Each warm is held to one such seat, and is
    // entered in the same ledger so a second barred job cannot claim it too.
    //
    // A warm lane is idle, not active: it is counted in no connection gauge,
    // and if the barrier never lifts it parks with the rest of the pool. Each
    // warm runs on its own worker thread, so nothing already leased waits on
    // one.
    fn warm_idle_download_lanes_for_barrier(
        &mut self,
        job_id: JobId,
        sent_this_pass: &mut HashMap<usize, usize>,
        headroom_at_pass_start: &mut HashMap<usize, usize>,
    ) {
        let capacity = self
            .effective_download_connection_capacity(self.tuner.params().max_concurrent_downloads);
        let free = capacity.saturating_sub(self.active_download_connections);
        if free == 0 {
            return;
        }
        // Only while the job is actually holding work back. Ordinary dispatch
        // needs no help: it leases into every free connection itself.
        if self.recovery_metadata_bootstrap_files(job_id).is_none() {
            return;
        }
        let share = capacity.div_ceil(self.nzb_admitted.len().max(1));
        // Sized for a payload article. A job with no payload queued has
        // nothing for a warm connection to carry.
        let Some((queued, byte_estimate)) = self
            .jobs
            .get(&job_id)
            .and_then(|state| state.articles.download_queue())
            .and_then(|queue| {
                queue
                    .peek_in_class(false)
                    .map(|work| (queue.len_in_class(false), work.byte_estimate))
            })
        else {
            return;
        };
        let limit = free.min(share).min(queued);
        if limit == 0 {
            return;
        }
        let exclude_servers = self.effective_exclude_servers(job_id, weaver_nntp::ServerSet::EMPTY);
        // The servers a lease for this job could be routed to, best first.
        // Provider policy is asked again at the dial.
        let Some(order) = self.nntp.blocking_body_server_order(exclude_servers) else {
            return;
        };
        let order: Vec<usize> = order.into_iter().map(|server| server.0).collect();
        let mut idle_by_server: HashMap<usize, usize> = HashMap::new();
        for server in self
            .owned_download_lane_pool
            .idle_lane_servers()
            .into_iter()
            .flatten()
        {
            *idle_by_server.entry(server).or_default() += 1;
        }
        for server in &order {
            let idle = idle_by_server.get(server).copied().unwrap_or(0);
            let (available, _) = self.nntp.pool().server_load(*server);
            headroom_at_pass_start
                .entry(*server)
                .or_insert_with(|| self.download_seats_left_by_posts(*server, idle + available));
        }
        let seats = Self::unclaimed_warm_seats(
            &order,
            headroom_at_pass_start,
            sent_this_pass,
            &idle_by_server,
            limit,
        );
        let mut warmed = 0;
        for (server, count) in seats {
            let asked = self.owned_download_lane_pool.warm(
                &self.nntp,
                exclude_servers,
                Self::bandwidth_reservation_estimate(byte_estimate),
                weaver_nntp::pool::ServerId(server),
                count,
            );
            *sent_this_pass.entry(server).or_default() += asked;
            warmed += asked;
        }
        if warmed > 0 {
            debug!(
                job_id = job_id.0,
                lanes = warmed,
                "warming idle download lanes behind a job barrier"
            );
        }
    }

    // How many warms each server in `order` may take, at most `limit` in
    // all: its seats at pass start, less what the pass has handed out there,
    // less the idle connections holding seats now.
    pub fn unclaimed_warm_seats(
        order: &[usize],
        headroom_at_pass_start: &HashMap<usize, usize>,
        sent_this_pass: &HashMap<usize, usize>,
        idle_by_server: &HashMap<usize, usize>,
        limit: usize,
    ) -> Vec<(usize, usize)> {
        let mut remaining = limit;
        let mut seats = Vec::new();
        for server in order {
            if remaining == 0 {
                break;
            }
            let unclaimed = headroom_at_pass_start
                .get(server)
                .copied()
                .unwrap_or(0)
                .saturating_sub(sent_this_pass.get(server).copied().unwrap_or(0))
                .saturating_sub(idle_by_server.get(server).copied().unwrap_or(0));
            let count = unclaimed.min(remaining);
            if count > 0 {
                seats.push((*server, count));
                remaining -= count;
            }
        }
        seats
    }

    fn mark_download_pass_started(&mut self, job_id: JobId) {
        // Transition Queued → Downloading when the first segment is dispatched.
        if let Some(state) = self.jobs.get_mut(&job_id)
            && matches!(state.status, JobStatus::Queued)
        {
            let _ = state;
            self.transition_postprocessing_status(
                job_id,
                JobStatus::Downloading,
                crate::pipeline::RuntimeRow::Written,
            );
        }
        self.note_download_activity(job_id);
        if self.active_download_passes.insert(job_id) {
            let total = self
                .jobs
                .get(&job_id)
                .map(|state| state.spec.total_bytes)
                .unwrap_or(0);
            let tuner_max = self.tuner.params().max_concurrent_downloads;
            debug!(
                job_id = job_id.0,
                total_bytes = total,
                configured_server_count = self.nntp.pool().server_count(),
                tuner_max_connections = tuner_max,
                "NNTP download pass started"
            );
            self.phase_begin(job_id, JobPhase::Downloading, Some(total));
            self.emit_job_event(PipelineEvent::DownloadStarted { job_id });
        }
    }

    // Say of each job holding a slot whether this pass left it download work
    // to hand out, for the lanes whose press waits on that work (see
    // `JobCounters::drained_through`). One read of the queue per pass, over
    // the jobs holding a slot, and an atomic per job, stored only when it
    // changes: no revision, no event, no write to the database.
    pub(in crate::pipeline) fn publish_download_drained(&self) {
        use std::sync::atomic::Ordering::Relaxed;
        self.shared_state.queue.read(|inner| {
            for job_id in &self.nzb_admitted {
                let (Some(state), Some(row)) = (self.jobs.get(job_id), inner.job(*job_id)) else {
                    continue;
                };
                let drained = !state.articles.has_queued_download_work()
                    && !self.pending_retries_by_job.contains_key(job_id);
                let counters = &row.counters;
                let through = if drained {
                    counters.lane_refusals_heard.load(Relaxed)
                } else {
                    0
                };
                if counters.drained_through.load(Relaxed) != through {
                    counters.drained_through.store(through, Relaxed);
                }
            }
        });
    }

    pub(crate) fn maybe_finish_download_pass(&mut self, job_id: JobId) {
        if self.adoption_blocks_pass_finish(job_id) {
            return;
        }
        let in_flight = self
            .articles_in_flight_by_job
            .get(&job_id)
            .copied()
            .unwrap_or(0);
        let has_remaining_work = self.jobs.get(&job_id).is_some_and(|state| {
            // Optional recovery files remain parked in `recovery_queue` until
            // explicitly promoted, so they must not keep a download pass open
            // once all dispatchable work has drained.
            state.articles.has_queued_download_work()
        }) || self
            .pending_retries_by_job
            .get(&job_id)
            .copied()
            .unwrap_or(0)
            > 0;

        if in_flight == 0 && !has_remaining_work {
            self.emit_download_finished_if_active(job_id);
            self.schedule_job_completion_check(job_id);
        }
    }

    // Fill idle connections from the global article scheduler.
    //
    // After the whole-link gates (pause, rate limiter, NNTP handover,
    // download quota, byte pressure), each connection asks the one global
    // "what should this server fetch next?" in turn: articles come from the
    // hot job, and from exactly one spill job only when the hot job has
    // nothing that server may fetch. Completion-critical work (PAR2
    // completion reads, the direct-store identity probe wave) is drained
    // ahead of ordinary bytes within the chosen job only, never across jobs.
    // There are no per-server leases and no lane caps; soft byte pressure
    // limits the pass to a single article from the hot job.
    pub(crate) fn dispatch_downloads(&mut self) {
        self.dispatch_downloads_at(Instant::now());
    }

    // One dispatch pass at `now`, the instant the pass's timers and the stall
    // watchdog measure against.
    pub(crate) fn dispatch_downloads_at(&mut self, now: Instant) {
        self.download_pass_provider_policy = Some(Arc::new(self.nntp.pool().provider_policy()));
        self.dispatch_download_pass(now);
        self.download_pass_provider_policy = None;
        self.report_changed_dispatch_holds();
        self.publish_download_drained();
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        self.audit_lane_holdings();
    }

    fn dispatch_download_pass(&mut self, now: Instant) {
        self.download_dispatch_wake = false;
        // The liveness stall's clock runs until something shows the stall is
        // over: work in flight here, and below an operator pause, a handoff,
        // nothing dispatch would serve, or a pass that leaves a connection
        // running. A gate that only holds this pass back (the rate limit,
        // byte pressure) leaves it running but explains the pass
        // (`download_dispatch_explained_at`): a stall is reported only once
        // it has held a whole interval after the last pass a gate held back,
        // so one that outlasts its gate is still reported. A lane yielded to
        // a health probe batch is the exception: while the batch answers on
        // it, the connection is busy, and the clock starts over (see
        // `log_download_dispatch_liveness_stall`).
        if self.articles_in_flight != 0 || self.active_download_connections != 0 {
            self.download_dispatch_liveness_since = None;
        }
        // Every early return below except an operator pause is a gate that
        // can lift with no event to announce it, so the pass is retried on
        // the idle tick until one gets as far as the eligible jobs.
        let paused = self.shared_state.is_paused();
        self.download_dispatch_retry = !paused;
        // Lanes already connected and waiting in the actor are answered
        // before any dial: an established socket outranks a new one.
        self.service_held_download_refills();
        // Read once for the pass: every job's posting wait and the stall
        // watchdog test their own servers against this set.
        self.download_pass_posting_filled = self.servers_filled_by_posting();
        // Posting filling every server explains every job's wait, with no
        // job asked: one comparison per pass. Posting filling only some
        // servers explains a job only by the servers its work may use,
        // which is asked when a stall clock comes due.
        let server_count = self.nntp.pool().server_count();
        if server_count > 0
            && self
                .download_pass_posting_filled
                .covers(weaver_nntp::ServerSet::first(server_count))
        {
            self.download_dispatch_explained_at = Some(now);
        }
        if paused || self.shared_state.schedule_replay_paused() || self.rate_limiter.should_wait() {
            if paused || self.shared_state.schedule_replay_paused() {
                self.download_dispatch_liveness_since = None;
            } else {
                // Held back by the rate limit: explained, and the window
                // starts again once the limit lets a pass through.
                self.download_dispatch_explained_at = Some(now);
            }
            if self.articles_in_flight == 0 {
                debug!(
                    paused,
                    rate_wait = self.rate_limiter.should_wait(),
                    "dispatch blocked: paused/rate"
                );
            }
            return;
        }
        if self.nntp_handoff_draining {
            self.download_dispatch_liveness_since = None;
            return;
        }
        // The pass's seat ledger. Health probe batches are seated first: a
        // batch is a few round trips on a seat and asks for no bytes, so byte
        // pressure does not hold it back, and a seat it takes is one no lease
        // below may take as well.
        let mut sent_this_pass: HashMap<usize, usize> = HashMap::new();
        let mut headroom_at_pass_start: HashMap<usize, usize> = HashMap::new();
        self.seat_waiting_probes(now, &mut sent_this_pass, &mut headroom_at_pass_start);
        let pressure = self.refresh_download_pressure();
        if pressure.is_hard() {
            self.download_dispatch_explained_at = Some(now);
            self.update_queue_metrics();
            if self.articles_in_flight == 0 {
                debug!(
                    pressure_state = pressure.state.as_str(),
                    pressure_reason = pressure.reason.as_str(),
                    decode_backlog_bytes = pressure.decode_backlog_bytes,
                    decode_hard_limit_bytes = pressure.decode_hard_limit_bytes,
                    write_buffered_bytes = pressure.write_buffered_bytes,
                    write_hard_limit_bytes = pressure.write_hard_limit_bytes,
                    "dispatch blocked: byte pressure"
                );
            }
            return;
        }
        let soft_dispatch_delay = self.soft_pressure_dispatch_delay(pressure);
        let mut dispatch_budget = usize::MAX;
        if let Some(delay) = soft_dispatch_delay {
            if self
                .download_pressure_soft_dispatch_after
                .is_some_and(|ready_at| ready_at > now)
            {
                self.download_dispatch_explained_at = Some(now);
                self.update_queue_metrics();
                if self.articles_in_flight == 0 {
                    debug!(
                        pressure_state = pressure.state.as_str(),
                        pressure_reason = pressure.reason.as_str(),
                        decode_backlog_bytes = pressure.decode_backlog_bytes,
                        write_buffered_bytes = pressure.write_buffered_bytes,
                        "dispatch delayed: soft byte pressure"
                    );
                }
                return;
            }
            self.download_pressure_soft_dispatch_after = Some(now + delay);
            dispatch_budget = 1;
        } else {
            self.download_pressure_soft_dispatch_after = None;
        }
        let params = self.tuner.params();
        let tuner_max = params.max_concurrent_downloads;
        let max = self.effective_download_connection_capacity(tuner_max);
        let eligible = self.download_scheduler_eligible_jobs();
        // Eligibility changes only through job state, which every path that
        // changes it follows with a turn of its own; work that is eligible
        // but could not be placed is retried on the tick.
        // A probe batch still waiting for a seat is retried the same way.
        self.download_dispatch_retry = !eligible.is_empty() || !self.post_probes.waiting.is_empty();
        if eligible.is_empty() && self.articles_in_flight == 0 {
            // Only a job holding a slot can download, so only those are
            // looked at one by one; the jobs waiting for a slot are one
            // condition, reported once a window below. Collected rather than
            // logged in place: the warning is throttled per job, and the
            // throttle needs `&mut self` while this walk borrows the jobs.
            let mut slot_holders: Vec<(usize, JobId)> = self.shared_state.queue.read(|inner| {
                self.nzb_admitted
                    .iter()
                    .map(|id| (inner.job_position(*id).unwrap_or(usize::MAX), *id))
                    .collect()
            });
            slot_holders.sort_unstable();
            let mut ineligible_jobs = Vec::new();
            for (i, jid) in slot_holders.iter().map(|(i, jid)| (*i, jid)) {
                if let Some(s) = self.jobs.get(jid) {
                    let status_allows_dispatch = Self::status_allows_download_dispatch(&s.status);
                    let download_pipeline_draining = !s.articles.has_queued_download_work()
                        && status_allows_dispatch
                        && self.job_has_pending_download_pipeline_work(*jid);
                    if download_pipeline_draining {
                        debug!(
                            job_id = jid.0,
                            idx = i,
                            status = ?s.status,
                            queue_len = s.articles.queued_download_len(),
                            parked_recovery_len = s.articles.queued_recovery_len(),
                            status_allows_dispatch,
                            "dispatch idle: download pipeline draining"
                        );
                    } else if self.held_for_added_scripts(*jid) {
                        // Held on purpose until the scripts that block on its
                        // arrival have run; their end releases it.
                        debug!(
                            job_id = jid.0,
                            idx = i,
                            status = ?s.status,
                            queue_len = s.articles.queued_download_len(),
                            "dispatch idle: waiting for scripts that run when a job is added"
                        );
                    } else if self.held_for_full_disk(*jid) {
                        // A write found the disk full: a reading with room
                        // releases it.
                        debug!(
                            job_id = jid.0,
                            idx = i,
                            status = ?s.status,
                            "dispatch idle: waiting for room after a write found the disk full"
                        );
                    } else if matches!(
                        s.status,
                        JobStatus::Paused
                            | JobStatus::Complete
                            | JobStatus::Partial
                            | JobStatus::Failed { .. }
                    ) {
                        // A job someone paused, or one that is already over, is
                        // not dispatching because it was told not to. Warning
                        // about it once per job per pass is how a single paused
                        // job fills a log.
                        debug!(
                            job_id = jid.0,
                            idx = i,
                            status = ?s.status,
                            queue_len = s.articles.queued_download_len(),
                            parked_recovery_len = s.articles.queued_recovery_len(),
                            status_allows_dispatch,
                            "dispatch idle: job not eligible by status"
                        );
                    } else if !Self::has_dispatchable_work(s) {
                        // A job with nothing queued to fetch — its download is
                        // done and it is verifying, extracting or moving its
                        // output, or its last articles are still settling — is
                        // not waiting on dispatch, and neither is a phase that
                        // dispatches nothing. Only queued work that dispatch
                        // will not hand out is a stall.
                        debug!(
                            job_id = jid.0,
                            idx = i,
                            status = ?s.status,
                            queue_len = s.articles.queued_download_len(),
                            parked_recovery_len = s.articles.queued_recovery_len(),
                            status_allows_dispatch,
                            "dispatch idle: nothing for dispatch to hand out"
                        );
                    } else {
                        ineligible_jobs.push((
                            *jid,
                            i,
                            s.status.clone(),
                            s.articles.queued_download_len(),
                            s.articles.queued_recovery_len(),
                            status_allows_dispatch,
                        ));
                    }
                }
            }
            // Whether a job holding a slot has work dispatch could hand out
            // and no hold explains: the jobs left above, past the draining,
            // the scripts, the full disk and a paused or finished status. A
            // slot held by a job with none (verifying, repairing or
            // extracting, its recovery parked) is held by design, so jobs
            // waiting behind it are not a dispatch stall.
            let holder_unexplained = !ineligible_jobs.is_empty();
            for (job_id, idx, status, queue_len, parked_recovery_len, status_allows_dispatch) in
                ineligible_jobs
            {
                let Some(suppressed_since_last) = self.dispatch_ineligible_log_throttle.admit_at(
                    job_id,
                    DISPATCH_INELIGIBLE_LOG_INTERVAL,
                    now,
                ) else {
                    continue;
                };
                warn!(
                    job_id = job_id.0,
                    idx,
                    status = ?status,
                    queue_len,
                    parked_recovery_len,
                    status_allows_dispatch,
                    suppressed_since_last,
                    "dispatch stall: job not eligible"
                );
                self.dump_job_debug_ring(job_id, "dispatch stall: job not eligible");
            }
            // A window kept for a job that has left the pipeline is dropped,
            // so the map holds only jobs that can still stall.
            self.dispatch_ineligible_log_throttle
                .retain(|job_id| self.jobs.contains_key(job_id));
            // Jobs wait for a slot only while every slot is taken, by a job
            // holding one or one whose slot is being written. A job between
            // its submit and its admission is taking a slot, and a job paused
            // has let its slot go on purpose: neither waits for one. Nor does
            // a job that is leaving, or one kept for its post or for the
            // disk: it would not start with a slot free, and says so on its
            // row. Those kept are counted beside the ones that wait.
            let slots_taken = self.nzb_admitted.len() + self.nzb_admitting.len();
            if holder_unexplained {
                let slots = self.admission_slots();
                let mut waiting = 0usize;
                let mut kept_for_disk = 0usize;
                let mut propagating = 0usize;
                if slots > 0 && slots_taken >= slots {
                    let without_slot = self
                        .jobs
                        .iter()
                        .filter(|(id, state)| {
                            state.run_state != crate::RunState::Paused
                                && !self.nzb_admitted.contains(*id)
                                && !self.nzb_admitting.contains(*id)
                        })
                        .map(|(id, _)| *id);
                    for (_, standing) in self.slot_standings(without_slot) {
                        use crate::pipeline::nzb_admission::SlotStanding;
                        match standing {
                            SlotStanding::Waiting | SlotStanding::Restoring => waiting += 1,
                            SlotStanding::Disk(_) => kept_for_disk += 1,
                            SlotStanding::Propagating => propagating += 1,
                            SlotStanding::Held
                            | SlotStanding::WriteOut
                            | SlotStanding::Leaving
                            | SlotStanding::Paused => {}
                        }
                    }
                }
                if waiting > 0
                    && let Some(suppressed_since_last) = self
                        .dispatch_slot_wait_log_throttle
                        .admit_at((), DISPATCH_INELIGIBLE_LOG_INTERVAL, now)
                {
                    warn!(
                        waiting,
                        kept_for_disk,
                        propagating,
                        slots_held = self.nzb_admitted.len(),
                        slots_taken,
                        suppressed_since_last,
                        "dispatch stall: jobs wait for a slot while no job holding one downloads"
                    );
                }
            }
        }

        if !eligible.is_empty() && self.articles_in_flight == 0 {
            debug!(
                eligible_count = eligible.len(),
                max,
                tuner_max,
                rate_wait = self.rate_limiter.should_wait(),
                "dispatch: eligible jobs found, attempting dispatch"
            );
        }

        let eligible_count = eligible.len();
        if eligible.is_empty() {
            // Nothing dispatch would serve: no stall to time, and a stall
            // timed before stays behind, not carried to the next job.
            self.download_dispatch_stall = None;
            self.download_dispatch_liveness_since = None;
            self.update_queue_metrics();
            return;
        }
        let active_connections_before_dispatch = self.active_download_connections;
        let mut ranked_this_pass: Option<Vec<usize>> = None;
        let mut leased_jobs: Vec<JobId> = Vec::new();
        while self.active_download_connections < max
            && !self.rate_limiter.should_wait()
            && dispatch_budget > 0
        {
            let attempt = self.dispatch_one_download_lane(
                pressure,
                &mut sent_this_pass,
                &mut headroom_at_pass_start,
                &mut ranked_this_pass,
            );
            // Handouts outside a dispatch attempt rank the servers themselves.
            self.download_pass_fill_servers = None;
            match attempt {
                DispatchAttempt::Dispatched(job_id) => {
                    dispatch_budget = dispatch_budget.saturating_sub(1);
                    if !leased_jobs.contains(&job_id) {
                        leased_jobs.push(job_id);
                    }
                }
                DispatchAttempt::NoWork => break,
                DispatchAttempt::StopAll => return,
            }
        }
        // Warms come after the pass, once every lease it cut has claimed its
        // seat, so a warm can only take a seat the pass left unclaimed.
        for job_id in leased_jobs {
            self.warm_idle_download_lanes_for_barrier(
                job_id,
                &mut sent_this_pass,
                &mut headroom_at_pass_start,
            );
        }
        if active_connections_before_dispatch == 0 && self.active_download_connections == 0 {
            if self.watch_download_dispatch_stall(now, pressure, max, eligible_count) {
                // The kick cleared the holds this pass ran against; the
                // next pass runs against what is left, now.
                self.dispatch_downloads_at(now);
                return;
            }
            self.log_download_dispatch_liveness_stall(now, pressure, max, eligible_count);
        } else {
            self.download_dispatch_liveness_since = None;
        }
        self.log_download_retry_storm(now);
        self.log_download_lanes_under_cap(now, max);
        self.update_queue_metrics();
    }
}
