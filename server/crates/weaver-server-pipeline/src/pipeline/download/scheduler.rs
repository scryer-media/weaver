// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One global answer to "what should this server fetch next?".
//
// # The rule
//
// A link that is paid for by the month is only worth what it carries, so the
// first obligation is that a connection is never sent away empty while any
// job the user has running still holds an article that connection's server
// is allowed to fetch. The only things allowed to leave a slot idle are the
// ones that are about the whole link rather than about any one job: a global
// pause, hard byte pressure, an exhausted download quota, the rate
// limiter, and an NNTP pool handover still draining its old sockets.
//
// The second obligation pulls the other way and is just as firm: a
// downloading job should finish, not creep. Spreading a link's articles over
// every queued job at once finishes none of them and leaves the user
// watching ten bars crawl. So work is handed out from *one* job — the hot
// job — and only when that job cannot serve the asking server does the next
// one get a turn.
//
// Put together:
//
// 1. **Hot job.** The hot job is the first eligible job in
//    `(dispatch priority, submission order)`, recomputed on every call.
//    Eligible means the job's status allows downloading and its queue is not
//    empty. While the hot job can yield anything at all to the asking
//    server, every article handed to that server comes from it.
// 2. **Blocked is per server, per call.** A job is blocked on a server when
//    it yields nothing to that server *right now*: retention rules the
//    server out, every queued article excludes it or points its rotation
//    hint at it, per-set disk admission holds the file, a demotion sweep
//    holds it, the restart checkpoint holds it, the UU spool cursor has not
//    reached it, the PAR2 index bootstrap is still claiming the queue, the
//    post is still propagating, or the queue is simply empty of anything
//    else. Nothing here is remembered between calls.
// 3. **Spill goes to exactly one job.** When the hot job is blocked, the
//    walk continues down the same order and stops at the first job that
//    yields. Obligation 1 outranks "the next one only": if the next job is
//    blocked too, the walk keeps going. A spill job that already has
//    articles out on this server keeps it while it can still serve it, so
//    an earlier job that unblocks waits for that ring to drain rather than
//    opening a second spill beside it; only the hot job outranks a spill in
//    flight. Because the walk is in order it can never start a job behind
//    one that still has servable work either.
// 4. **A handout never spans jobs.** If the chosen job yields fewer articles
//    than were asked for, that is the handout.
// 5. **Completion-critical work orders a job internally, never globally.**
//    Inside the chosen job its completion-critical heap is drained ahead of
//    its ordinary heap. No other job's critical work displaces the hot job's
//    ordinary work.
// 6. **Soft byte pressure** clamps every handout to a single article and
//    changes nothing else: the hot job still comes first, and a hot job
//    blocked on the asking server still passes it down the walk. Pressure
//    shapes how deep a lane fetches, never whether a server with servable
//    work is sent away empty. Only hard pressure, a whole-link gate, does
//    that. A hot job whose own buffered bytes raised the pressure, waiting on
//    articles a clause holds back on every server, would otherwise idle the
//    whole link against a backlog nothing was left running to drain.
// 7. **A lane holds its share of a job, not a fixed runway.** An article
//    handed to a lane has left the queue, and that lane fetches what it holds
//    one after another on one socket. A runway sized per lane alone lets the
//    first lanes to ask reserve a small job whole: the job's queue reads
//    empty while most of it has yet to be fetched, rule 3 sends every other
//    connection on to the next job, and the link ends up spread over jobs it
//    was supposed to finish one at a time. So what a lane may hold of a job
//    is that job's unfetched articles — queued, plus those out on lanes —
//    divided over the connections the link has, never less than a full pipe
//    plus the article behind it. And a lane opens a job it holds nothing of
//    only once its whole pipe is below that same floor: a lane still full of
//    one job does not pre-lease the next one, whether the walk reached it
//    because the first job's queue ran dry or because this lane's share of it
//    is out. A lane held by either rule is not blocked and does not spill: it
//    is [`Handout::Saturated`], and asks again once it has fetched down below
//    the count the rule named. A large job's share is far beyond any runway,
//    so nothing changes for it until its queue empties, when the boundary
//    rule takes over.
//
// There is nothing else: no newsgroup dimension, no equal-priority rule, no
// requirement that one handout be all recovery or all payload, and no loans
// between jobs.
//
// # What the caller still owes
//
// [`Pipeline::next_works`] is queue-side only. It performs the bookkeeping
// that belongs to *taking work out of a queue*:
//
// * PAR2 index-bootstrap claims, for each article popped while a bootstrap
//   is in force;
// * the checkpoint recheck note, when a job came away empty only because the
//   restart checkpoint held its articles.
//
// Everything lane-side is the caller's: recording the lane's owner,
// connection and lane gauges, download quota reservations, activation of the
// work it was handed, and returning unused work to the queue.

use super::queue::ScanPoint;
use super::worker::DownloadPressure;
use super::worker::{BlockedBy, ServableWork, ServableWorkFilter};
use super::*;
use crate::jobs::model::JobArticles;
use weaver_server_base::operations::metrics::SchedulerBlockClause;

// Whether a walk may start at a server's floor. Always, except in a test
// that walks every queue whole to hold the floors' answers to it.
#[cfg(not(any(test, feature = "pipeline-test-fixtures")))]
fn scan_floors_enabled() -> bool {
    true
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
thread_local! {
    static SCAN_FLOORS_OFF: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
fn scan_floors_enabled() -> bool {
    !SCAN_FLOORS_OFF.with(std::cell::Cell::get)
}

// Walks every queue whole on this thread while `off` holds.
#[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
pub(in crate::pipeline) fn set_scan_floors_off(off: bool) {
    SCAN_FLOORS_OFF.with(|cell| cell.set(off));
}

// Where a walk starts: at the floor and its recorded keys while nothing its
// refusals rested on has changed, else at the head with none. Hands back the
// floor's memo either way.
fn resume_point(
    prior: Option<super::queue::ScanResume>,
    filter: &ServableWorkFilter<'_>,
) -> (
    Option<super::worker::ScanMemo>,
    ScanPoint,
    std::collections::BTreeSet<super::queue::Key>,
) {
    match prior {
        Some((from, memo, below)) if filter.resume(&memo) => (Some(memo), from, below),
        prior => (
            prior.map(|(_, memo, _)| memo),
            ScanPoint::Head,
            std::collections::BTreeSet::new(),
        ),
    }
}

// What a server gets when it asks for work.
pub enum Handout {
    // Articles to fetch, all from one job, in the order they should go out.
    Works(Vec<DownloadWork>),
    // No job can serve this server right now.
    Idle,
    // A whole-link gate is shut; this is not about any job's queue.
    Yield(YieldReason),
    // The job this lane would be served from has work for it, but the lane
    // already holds its share of that job, or a full pipe of some other. It
    // is busy, not idle: answer it again once the wake's count holds.
    Saturated(SaturationWake),
}

// What a saturated lane is waiting to fetch down to before it is asked
// about again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SaturationWake {
    // The job whose articles are counted; every job's when `None`.
    pub of: Option<JobId>,
    // Answer the lane again once it holds fewer than this many of them.
    pub below: usize,
    // Held for the room of the job's volumes instead: the lane is answered
    // again once each volume the job writes to has fallen to its resume
    // line, however much it holds; `below` is not read. Each volume was
    // asked for one wake at that line, so a lane is not asked again while
    // its volume is still above it.
    pub room: bool,
}

// The asking lane, so what it already holds of a job can be set against
// its share of that job.
#[derive(Debug, Clone, Copy)]
pub struct LaneShare {
    pub lane_id: u64,
    // The pipeline depth the lane runs at.
    pub depth: usize,
}

// The only reasons a slot may be left empty while work is queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum YieldReason {
    Paused,
    HardPressure,
    RateLimited,
    HandoffDraining,
}

// What one job yields to one lane.
enum ShareTaken {
    Works(Vec<DownloadWork>),
    Saturated(SaturationWake),
    // Nothing for this server, refused by these clauses.
    Blocked(BlockedBy),
    // The job's volume has no room for another whole pipe on the lane: the
    // lane's room goes to the jobs after it first, and the job is asked
    // again only when none of them had work.
    Later,
}

// A lane's share of a job for the room the job's volume has left, and
// whether the room itself, not the lane's part of it, set it.
struct VolumeShare {
    share: usize,
    by_room: bool,
}

// Whether a job whose volume is short of room may pass its turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Turn {
    // On the walk: a lane with no room left for a whole pipe of the job
    // passes it by.
    MayPass,
    // After the walk found nothing else: the job answers.
    Last,
}

// Which class of handout a counter should record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandoutKind {
    Hot,
    Spill,
}

impl Pipeline {
    // The next articles for `server_idx`, at most `want` of them.
    //
    // `spill_in_flight` names the job that already has articles out on this
    // server behind the hot one, if any. While the hot job is blocked and
    // that job can still serve the server, it keeps it: a second spill job
    // never opens beside one in flight. `pressure` is the pressure sample the
    // caller already took for this pass.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(in crate::pipeline) fn next_works(
        &mut self,
        server_idx: usize,
        want: usize,
        spill_in_flight: Option<JobId>,
        pressure: DownloadPressure,
    ) -> Handout {
        self.next_works_for_lane(server_idx, want, None, spill_in_flight, pressure)
    }

    // [`Self::next_works`] for a lane whose holdings are known, so the
    // handout can be held to the lane's share of the job it comes from.
    // `None` hands out `want` regardless, as a caller with no lane does.
    pub fn next_works_for_lane(
        &mut self,
        server_idx: usize,
        want: usize,
        lane: Option<LaneShare>,
        spill_in_flight: Option<JobId>,
        pressure: DownloadPressure,
    ) -> Handout {
        if let Some(reason) = self.download_scheduler_link_gate(pressure) {
            return Handout::Yield(reason);
        }

        // Soft pressure keeps the link moving one article at a time per
        // handout until the decode and write backlogs drain.
        let want = if pressure.state == DownloadPressureState::Soft {
            want.min(1)
        } else {
            want
        };
        if want == 0 {
            return Handout::Idle;
        }

        let eligible = self.download_scheduler_eligible_jobs();
        let Some((hot_job, spill_candidates)) = eligible.split_first() else {
            return Handout::Idle;
        };

        // A job whose volume has no room for another whole pipe on the
        // lane limits the job, not the lane: the lane passes the job by, so
        // its room goes to the jobs after it, on volumes that have room.
        // Such a job is come back to, in the walk's order, when no other
        // job had work for the lane, and answers then: a whole pipe once
        // the lane has fetched one of it down.
        let mut passed: Vec<JobId> = Vec::new();
        match self.take_lane_share(*hot_job, server_idx, want, lane, pressure, Turn::MayPass) {
            ShareTaken::Works(works) => return self.record_handout(HandoutKind::Hot, works),
            ShareTaken::Saturated(wake) => return Handout::Saturated(wake),
            ShareTaken::Blocked(blocked) => self.note_hot_blocked(blocked),
            ShareTaken::Later => passed.push(*hot_job),
        }

        if let Some(in_flight) = spill_in_flight
            && spill_candidates.contains(&in_flight)
        {
            match self.take_lane_share(in_flight, server_idx, want, lane, pressure, Turn::MayPass) {
                ShareTaken::Works(works) => {
                    return self.record_handout(HandoutKind::Spill, works);
                }
                ShareTaken::Saturated(wake) => return Handout::Saturated(wake),
                ShareTaken::Blocked(_) | ShareTaken::Later => {}
            }
        }

        for job_id in spill_candidates {
            match self.take_lane_share(*job_id, server_idx, want, lane, pressure, Turn::MayPass) {
                ShareTaken::Works(works) => {
                    return self.record_handout(HandoutKind::Spill, works);
                }
                ShareTaken::Saturated(wake) => return Handout::Saturated(wake),
                ShareTaken::Blocked(_) => {}
                ShareTaken::Later => passed.push(*job_id),
            }
        }

        for job_id in passed {
            let kind = if job_id == *hot_job {
                HandoutKind::Hot
            } else {
                HandoutKind::Spill
            };
            match self.take_lane_share(job_id, server_idx, want, lane, pressure, Turn::Last) {
                ShareTaken::Works(works) => return self.record_handout(kind, works),
                ShareTaken::Saturated(wake) => return Handout::Saturated(wake),
                ShareTaken::Blocked(blocked) if kind == HandoutKind::Hot => {
                    self.note_hot_blocked(blocked);
                }
                ShareTaken::Blocked(_) | ShareTaken::Later => {}
            }
        }

        self.note_scheduler_idle(server_idx, &eligible, pressure);
        Handout::Idle
    }

    // The gates that are about the link rather than about any job's queue.
    pub(in crate::pipeline) fn download_scheduler_link_gate(
        &mut self,
        pressure: DownloadPressure,
    ) -> Option<YieldReason> {
        if self.shared_state.is_paused() || self.shared_state.schedule_replay_paused() {
            return Some(YieldReason::Paused);
        }
        if self.rate_limiter.should_wait() {
            return Some(YieldReason::RateLimited);
        }
        if self.nntp_handoff_draining {
            return Some(YieldReason::HandoffDraining);
        }
        if pressure.state == DownloadPressureState::Hard {
            return Some(YieldReason::HardPressure);
        }
        None
    }

    // Every job that could be downloaded from, in the order the hot job and
    // then each spill candidate are drawn from: dispatch priority first,
    // queue order within a priority. Only a job holding a slot can download,
    // so the walk is over the slots, each found in the queue by its index.
    pub fn download_scheduler_eligible_jobs(&self) -> Vec<JobId> {
        let candidates: Vec<(JobId, usize)> = self.shared_state.queue.read(|inner| {
            self.nzb_admitted
                .iter()
                .filter_map(|job_id| {
                    if let Some(row) = inner.job(*job_id)
                        && (row.intents.cancelled.is_some() || row.intents.paused == Some(true))
                    {
                        return None;
                    }
                    // A job installed without a queue row ranks after every
                    // row, in install order.
                    let position = inner.dispatch_position(*job_id, &self.job_order)?;
                    Some((*job_id, position))
                })
                .collect()
        });
        let mut eligible = candidates
            .into_iter()
            .filter_map(|(job_id, position)| {
                let state = self.jobs.get(&job_id)?;
                if !Self::has_dispatchable_work(state)
                    || self.held_for_added_scripts(job_id)
                    || self.held_for_full_disk(job_id)
                {
                    return None;
                }
                Some(crate::pipeline::queue::order::DispatchKey::new(
                    Self::job_dispatch_priority(state),
                    position,
                    job_id,
                ))
            })
            .collect::<Vec<_>>();
        eligible.sort_unstable();
        eligible.into_iter().map(|key| key.job_id()).collect()
    }

    // How many of one job's articles a single lane may hold at once.
    //
    // The job's unfetched articles — queued, plus those already out on
    // lanes — divided over every connection the link may run, rounded up,
    // so a job with fewer articles than the lanes' combined runway is spread
    // over all of them instead of being reserved by the first few to ask.
    // Measured against the whole rather than the queue alone so the share is
    // the same for the last lane to ask as for the first. Never less than
    // `depth + 1`: a full pipe, and the article that keeps it full while the
    // next ask is answered.
    pub fn lane_share_of_job(&self, job_id: JobId, depth: usize) -> usize {
        let queued = self
            .jobs
            .get(&job_id)
            .map_or(0, |state| state.articles.queued_download_len());
        let out_on_lanes = self
            .articles_in_flight_by_job
            .get(&job_id)
            .copied()
            .unwrap_or(0);
        let connections = self.tuner.params().max_concurrent_downloads.max(1);
        queued
            .saturating_add(out_on_lanes)
            .div_ceil(connections)
            .max(depth.max(1) + 1)
    }

    // How many of a job's articles one lane may hold for the room the
    // job's volume has left below its lease limit (`VolumeLeases::lease_room`),
    // in articles the size of the job's next one: its part of that room
    // over every connection, more than it holds now, and never less than a
    // full pipe, but never more than the room holds either. The next
    // article is the one a lease reserves next and the one the room wake
    // is asked for (`Self::ask_room_wake`), so a volume that holds room for
    // it holds room for one more here: what the lane carries of other jobs,
    // or the larger articles it holds, do not size it. A job with nothing
    // queued is sized by what the lane holds. A volume that counts nothing
    // holds one article whatever its size. `None` when the job writes to
    // no sized volume: the share stands.
    //
    // What the lanes hold is reserved on the volume as it is leased
    // (`Pipeline::reserve_lane_work`), so the room is what is left after
    // it, and the lease takes only what fits: this share and the lease
    // grant by the one rule, and nothing is fetched past the limit.
    fn volume_share_of_lane(
        &self,
        job_id: JobId,
        lane_id: u64,
        holds: usize,
        full_pipe: usize,
    ) -> Option<VolumeShare> {
        let room = self.volume_room(job_id)?;
        let article = match self.next_article_bytes(job_id) {
            0 => {
                let (held, held_bytes) = self.download_lane_held_bytes(lane_id);
                held_bytes.checked_div(held as u64).unwrap_or(0)
            }
            next => next,
        }
        .max(1);
        let connections = self.tuner.params().max_concurrent_downloads.max(1) as u64;
        let articles = |bytes: u64| usize::try_from(bytes / article).unwrap_or(usize::MAX);
        let fits = if self.volume_counts_nothing(job_id) {
            articles(room).max(1)
        } else {
            articles(room)
        };
        let part = holds
            .saturating_add(articles(room / connections))
            .max(full_pipe);
        let room_holds = holds.saturating_add(fits);
        Some(VolumeShare {
            share: part.min(room_holds),
            by_room: room_holds < part,
        })
    }

    // The bytes the job's next article is reserved at; zero when nothing
    // is queued.
    pub(in crate::pipeline) fn next_article_bytes(&self, job_id: JobId) -> u64 {
        self.jobs
            .get(&job_id)
            .and_then(|state| state.articles.download_queue())
            .and_then(|queue| {
                queue
                    .peek_in_class(false)
                    .or_else(|| queue.peek_in_class(true))
            })
            .map_or(0, |work| Self::reserved_bytes_of(work.byte_estimate))
    }

    // One job's answer to one lane: work within the lane's share, a lane
    // already at its share, or a job that is blocked on this server.
    fn take_lane_share(
        &mut self,
        job_id: JobId,
        server_idx: usize,
        want: usize,
        lane: Option<LaneShare>,
        pressure: DownloadPressure,
        turn: Turn,
    ) -> ShareTaken {
        if let Err(blocked) = self.job_articles_built(job_id) {
            return ShareTaken::Blocked(blocked);
        }
        // At its volume's hard limit the job's queue answers for it, as
        // blocked. Below it the lane is handed whole pipes, held to the room
        // the volume has below.
        let Some(lane) = lane else {
            return match self.take_servable_works(job_id, server_idx, want, pressure) {
                Ok(works) => ShareTaken::Works(works),
                Err(blocked) => ShareTaken::Blocked(blocked),
            };
        };
        let share = self.lane_share_of_job(job_id, lane.depth);
        // Only what the lane holds *of this job* counts against its share of
        // it. Articles of another job it is still carrying say nothing about
        // how this one is spread over the link.
        let holds = self.download_lane_holdings_of_job(lane.lane_id, job_id);
        let full_pipe = lane.depth.max(1) + 1;
        // The volume's room decides only where it is short of the job's
        // share: the lane is then held to it.
        let (share, room_short, by_room) =
            match self.volume_share_of_lane(job_id, lane.lane_id, holds, full_pipe) {
                Some(volume) if volume.share < share => (volume.share, true, volume.by_room),
                _ => (share, false, false),
            };
        // A lease is a whole pipe; under a lane that asks for less, what it
        // asks for.
        let whole = full_pipe.min(want).max(1);
        // Asked last, a lane the volume's room holds short of a whole pipe
        // takes what fits: the room is not left unused while the writer may
        // run out of work, and it is no trickle, since a lane with nothing
        // that fits waits for the volume's resume line below.
        let takes_what_fits = turn == Turn::Last && by_room && share > holds;
        if room_short && holds.saturating_add(whole) > share && !takes_what_fits {
            // The volume has no room for another whole pipe on this lane.
            // On the walk, the lane's room goes to the jobs after this one,
            // on volumes that have room.
            if turn == Turn::MayPass {
                return ShareTaken::Later;
            }
            // Above its resume line the volume answers for the lane: it is
            // asked again once the volume has fallen to that line, one wake
            // for every lane held there. Below the line, where the room is
            // short only for the lane's part of it, the lane waits until it
            // has fetched a whole pipe of the job down.
            //
            // A share short of a whole pipe here is held by the room itself
            // (`share` is then what the lane holds: no next article fits),
            // so the volume is above the line the room wake is asked at,
            // and the wake is asked. It goes unasked only when the writer
            // brought the volume to that line between the look at its room
            // and the ask: the room is there now. The lane is answered again on the
            // next pass, which this rings, and finds it.
            return match self.job_servable_work_for_server(job_id, server_idx, pressure, true) {
                Ok(()) if self.ask_room_wake(job_id) => ShareTaken::Saturated(SaturationWake {
                    of: Some(job_id),
                    below: 0,
                    room: true,
                }),
                Ok(()) if share >= whole => ShareTaken::Saturated(SaturationWake {
                    of: Some(job_id),
                    below: share + 1 - whole,
                    room: false,
                }),
                Ok(()) => {
                    self.download_dispatch_wake = true;
                    ShareTaken::Saturated(SaturationWake {
                        of: Some(job_id),
                        below: holds + 1,
                        room: false,
                    })
                }
                Err(blocked) => ShareTaken::Blocked(blocked),
            };
        }
        let wake = if holds == 0 && self.download_lane_holdings(lane.lane_id) >= full_pipe {
            // A lane still full of another job does not open this one. The
            // share above is what keeps one job spread over the link; this
            // is what keeps a job that has left the queue — every article of
            // it out on lanes — from pulling the next job onto every lane
            // that carries a piece of it.
            Some(SaturationWake {
                of: None,
                below: full_pipe,
                room: false,
            })
        } else if holds >= share {
            Some(SaturationWake {
                of: Some(job_id),
                below: share,
                room: false,
            })
        } else {
            None
        };
        if let Some(wake) = wake {
            // Only a job that would actually have served this lane may hold it:
            // one that is blocked here must let the walk go on, or a lane at
            // its share of a job it cannot fetch from would shut out the rest.
            return match self.job_servable_work_for_server(job_id, server_idx, pressure, true) {
                Ok(()) => ShareTaken::Saturated(wake),
                Err(blocked) => ShareTaken::Blocked(blocked),
            };
        }
        let room = share - holds;
        match self.take_servable_works(job_id, server_idx, want.min(room), pressure) {
            Ok(works) => ShareTaken::Works(works),
            Err(blocked) => ShareTaken::Blocked(blocked),
        }
    }

    // A job is handed work only once its articles are built. The first time
    // the walk reaches a job waiting its turn, its articles are sent for, and
    // until they arrive the job is blocked on every server, so its turn
    // passes down the walk as any blocked job's does. A restored job whose
    // recovery is still reading back what arrived of its volumes is still
    // finishing its activation: it fetches nothing until that is heard.
    fn job_articles_built(&mut self, job_id: JobId) -> Result<(), BlockedBy> {
        match self.jobs.get(&job_id).map(|state| &state.articles) {
            None | Some(JobArticles::Active(_))
                if self
                    .graph_jobs
                    .get(&job_id)
                    .is_some_and(|graph| graph.rewalks_owed()) =>
            {
                Err(BlockedBy::only(SchedulerBlockClause::Activation))
            }
            None | Some(JobArticles::Active(_)) => Ok(()),
            Some(JobArticles::Activating(..)) => {
                Err(BlockedBy::only(SchedulerBlockClause::Activation))
            }
            Some(JobArticles::Queued(_)) => {
                // A job too young to fetch from is not sent for until it is
                // old enough to be handed work.
                if self.propagation_hold_until(job_id).is_some() {
                    return Err(BlockedBy::only(SchedulerBlockClause::Propagation));
                }
                self.request_job_activation(job_id);
                Err(BlockedBy::only(SchedulerBlockClause::Activation))
            }
        }
    }

    // Take up to `want` articles of one job that `server_idx` may fetch.
    //
    // `Ok` is never empty; `Err` means this job is blocked on this server
    // for this call, and names the clauses that refused it. The job's
    // completion-critical heap leads its ordinary one, which is what the
    // queue's own "first matching" scan already does.
    #[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
    pub(in crate::pipeline) fn take_servable_works_or_none(
        &mut self,
        job_id: JobId,
        server_idx: usize,
        want: usize,
        pressure: DownloadPressure,
    ) -> Option<Vec<DownloadWork>> {
        self.take_servable_works(job_id, server_idx, want, pressure)
            .ok()
    }

    fn take_servable_works(
        &mut self,
        job_id: JobId,
        server_idx: usize,
        want: usize,
        pressure: DownloadPressure,
    ) -> Result<Vec<DownloadWork>, BlockedBy> {
        // Too young to fetch: asking now produces not-founds indistinguishable
        // from articles that were never posted.
        if self.propagation_hold_until(job_id).is_some() {
            return Err(BlockedBy::only(SchedulerBlockClause::Propagation));
        }
        let bootstrap_files = self.recovery_metadata_bootstrap_files(job_id);
        let uu_cursor_ordinals = self.selection_uu_cursor_ordinals(pressure);

        // Sampled once for the whole handout. Each article taken is charged
        // to the filter, so the byte-budget clauses see what this handout has
        // already taken, exactly as a batch lease does.
        let mut filter = match self.servable_work_filter(
            job_id,
            server_idx,
            bootstrap_files.as_ref(),
            uu_cursor_ordinals.as_ref(),
        ) {
            ServableWork::Scan(filter) => filter,
            ServableWork::NoQueuedFilePasses(blocked) => {
                if blocked
                    .clauses()
                    .any(|clause| clause == SchedulerBlockClause::Checkpoint)
                {
                    self.note_checkpoint_dispatch_block(job_id);
                }
                return Err(blocked);
            }
            ServableWork::RetentionExcluded => {
                // Retention rules this server out for the job. When it rules
                // every server out, no lane will ever take the queue: retire
                // it as missing now rather than leave the job waiting.
                let server_count = self.nntp.pool().server_count();
                let retention = self.job_retention_excludes(job_id);
                if Self::unavailable_server_count_from_excludes(
                    self.nntp.pool(),
                    weaver_nntp::ServerSet::EMPTY,
                    retention,
                ) >= server_count
                {
                    self.retire_unservable_queued_work(job_id);
                }
                return Err(BlockedBy::only(SchedulerBlockClause::Retention));
            }
        };
        let mut taken: Vec<DownloadWork> = Vec::new();
        if let Some(state) = self.jobs.get_mut(&job_id)
            && let Some(queue) = state.articles.download_queue_mut()
        {
            // The walk starts where this server's last one left off while
            // nothing its refusals rested on has changed, and each article
            // after the first is looked for past the one before: everything
            // walked over was refused, and is refused again.
            let prior = queue
                .take_scan_floor(server_idx)
                .filter(|_| scan_floors_enabled());
            let (prior, mut at, mut below) = resume_point(prior, &filter);
            while taken.len() < want {
                // The keys put in below the floor come first; taking one
                // leaves the walk's place where it was.
                let (found, recorded) =
                    queue.find_resumed(&mut below, at, |work| filter.allows(work));
                let Some(item) = queue.take_at(found) else {
                    self.metrics
                        .download_scheduler_scan_no_match_total
                        .fetch_add(1, Ordering::Relaxed);
                    at = ScanPoint::End;
                    break;
                };
                if !recorded {
                    at = found;
                }
                let segment_id = item.segment_id;
                let Some(work) = item.into_work(&state.spec) else {
                    // The job's queue only holds parts of its own article list.
                    error!(
                        segment = %segment_id,
                        "queued article is not in its job's article list; dropping it"
                    );
                    continue;
                };
                filter.note_taken(&work);
                taken.push(work);
            }
            if scan_floors_enabled() && filter.refusals_keep() {
                queue.set_scan_floor(server_idx, at, filter.memo(prior), below);
            }
        } else if want > 0 {
            self.metrics
                .download_scheduler_scan_no_match_total
                .fetch_add(1, Ordering::Relaxed);
        }

        self.note_scan_skips(&filter);
        if taken.is_empty() {
            if filter.checkpoint_blocked() {
                self.note_checkpoint_dispatch_block(job_id);
            }
            return Err(filter.refused_by());
        }
        Ok(taken)
    }

    fn note_scan_skips(&self, filter: &ServableWorkFilter<'_>) {
        if let Some((server_idx, estimate)) = filter.quota_short()
            && let Some(quota) = self
                .nntp
                .pool()
                .server_transfer_control(weaver_nntp::pool::ServerId(server_idx))
        {
            quota.quota_rejection_for_dispatch(estimate);
        }
        let skipped = filter.skipped();
        if skipped != 0 {
            self.metrics
                .download_scheduler_scan_items_skipped_total
                .fetch_add(skipped, Ordering::Relaxed);
        }
    }

    // Count what kept the hot job from the asking server, once per clause
    // that refused it.
    fn note_hot_blocked(&self, blocked: BlockedBy) {
        for clause in blocked.clauses() {
            self.metrics.download_scheduler_hot_blocked_total[clause.index()]
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_handout(&mut self, kind: HandoutKind, mut works: Vec<DownloadWork>) -> Handout {
        // A handout never spans jobs, so its job's queue row is found once.
        let Some(job_id) = works.first().map(|work| work.segment_id.file_id.job_id) else {
            return Handout::Idle;
        };
        let counters = self.shared_state.queue.read(|inner| {
            inner.job(job_id).map(|row| {
                row.counters
                    .totals
                    .get_or_init(|| self.shared_state.queue.counters.clone());
                Arc::clone(&row.counters)
            })
        });
        for work in &mut works {
            work.counters = counters.clone();
        }
        let counter = match kind {
            HandoutKind::Hot => &self.metrics.download_scheduler_handouts_total_hot,
            HandoutKind::Spill => &self.metrics.download_scheduler_handouts_total_spill,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        Handout::Works(works)
    }

    // Prove that an idle answer was honest.
    //
    // The walk above already visited every eligible job and took nothing, so
    // in a release build that walk *is* the proof and the counter stays at
    // zero. A debug build pays for a second, independent pass: it re-asks
    // each eligible job whether it holds an article this server could fetch,
    // which catches a walk that skipped a job it should have offered work
    // to. The counter therefore reads the same in both builds unless the
    // scheduler is wrong, and only a debug build can notice that it is.
    fn note_scheduler_idle(
        &mut self,
        server_idx: usize,
        eligible: &[JobId],
        pressure: DownloadPressure,
    ) {
        if !cfg!(debug_assertions) {
            return;
        }
        // A whole walk, past every floor: the floors are what it checks.
        let servable = eligible.iter().any(|job_id| {
            self.job_has_servable_work_for_server(*job_id, server_idx, pressure, false)
        });
        if servable {
            self.metrics
                .download_scheduler_idle_with_servable_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    // Whether any eligible job holds an article some server other than
    // `server_idx` may fetch: the sign that a lane idle on `server_idx` is
    // holding a slot a dial elsewhere could use.
    pub(in crate::pipeline) fn servable_work_on_other_server(
        &mut self,
        server_idx: usize,
        pressure: DownloadPressure,
    ) -> bool {
        let eligible = self.download_scheduler_eligible_jobs();
        if eligible.is_empty() {
            return false;
        }
        let server_count = self.nntp.pool().server_count();
        (0..server_count)
            .filter(|other| *other != server_idx)
            .any(|other| {
                eligible.iter().any(|job_id| {
                    self.job_has_servable_work_for_server(*job_id, other, pressure, true)
                })
            })
    }

    // Whether one job holds an article `server_idx` may fetch, without
    // taking it. The read-only twin of [`Self::take_servable_works`].
    fn job_has_servable_work_for_server(
        &mut self,
        job_id: JobId,
        server_idx: usize,
        pressure: DownloadPressure,
        from_floor: bool,
    ) -> bool {
        self.job_servable_work_for_server(job_id, server_idx, pressure, from_floor)
            .is_ok()
    }

    // [`Self::job_has_servable_work_for_server`], naming the clauses that
    // refused the job when it holds nothing for the server. `from_floor`
    // lets the walk start where the server's last one left off; without it
    // the whole queue is read, as an independent check of those floors is.
    fn job_servable_work_for_server(
        &mut self,
        job_id: JobId,
        server_idx: usize,
        pressure: DownloadPressure,
        from_floor: bool,
    ) -> Result<(), BlockedBy> {
        if self.propagation_hold_until(job_id).is_some() {
            return Err(BlockedBy::only(SchedulerBlockClause::Propagation));
        }
        let bootstrap_files = self.recovery_metadata_bootstrap_files(job_id);
        let uu_cursor_ordinals = self.selection_uu_cursor_ordinals(pressure);
        let filter = match self.servable_work_filter(
            job_id,
            server_idx,
            bootstrap_files.as_ref(),
            uu_cursor_ordinals.as_ref(),
        ) {
            ServableWork::Scan(filter) => filter,
            ServableWork::NoQueuedFilePasses(blocked) => return Err(blocked),
            ServableWork::RetentionExcluded => {
                return Err(BlockedBy::only(SchedulerBlockClause::Retention));
            }
        };
        let Some(state) = self.jobs.get_mut(&job_id) else {
            return Err(BlockedBy::default());
        };
        let Some(queue) = state.articles.download_queue_mut() else {
            return Err(BlockedBy::only(SchedulerBlockClause::Activation));
        };
        let found = if from_floor {
            let prior = queue
                .take_scan_floor(server_idx)
                .filter(|_| scan_floors_enabled());
            let (prior, from, mut below) = resume_point(prior, &filter);
            let (at, recorded) = queue.find_resumed(&mut below, from, |work| filter.allows(work));
            // Nothing is taken: a recorded item found stays recorded, and
            // the place stays where it was.
            let place = if let (true, ScanPoint::At(key)) = (recorded, at) {
                below.insert(key);
                from
            } else {
                at
            };
            if scan_floors_enabled() && filter.refusals_keep() {
                queue.set_scan_floor(server_idx, place, filter.memo(prior), below);
            }
            at != ScanPoint::End
        } else {
            queue
                .peek_first_matching(|work| filter.allows(work))
                .is_some()
        };
        self.note_scan_skips(&filter);
        if found {
            return Ok(());
        }
        self.metrics
            .download_scheduler_scan_no_match_total
            .fetch_add(1, Ordering::Relaxed);
        Err(filter.refused_by())
    }
}
