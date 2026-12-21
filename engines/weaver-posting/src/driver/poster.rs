// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A posting worker: one thread, at most one posting lane. It takes the checks
// that are due, a batch at a time, else the next ready article: it adds the
// headers its try goes out under, sends it, and hands the answer to the
// ledger. It never reads a file, and lets an article's bytes go once it has
// been sent, whatever the answer. It gives its lane back once the job has had
// nothing to send, no article to come and no check due for `IDLE_LANE_HOLD`,
// and while its egress holds new articles, so the connection is free for
// other work while the job waits. Work goes to a worker holding a lane
// before one with none dials.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use weaver_nntp::pool::ServerId;
use weaver_nntp::post_article::{PostHeaders, write_headers};
use weaver_nntp::upload::UploadWatch;
use weaver_nntp::{BlockingPostLane, NntpError, PostDisposition, PostFailure};

use super::ledger::{At, LaneOn, Ledger, State, Work, next_work, refusal_of};
use super::stack::ReadyArticle;
use super::{PostJobError, READ_CHUNK_BYTES, Run, ServerRefusal};
use crate::cancel::StopSignal;
use crate::clock::Clock;
use crate::holds::{PostHold, PostHoldCode};
use crate::identity::FileRef;
use crate::lanes::{NoLane, PostingLanes};

// Why a worker has no lane for its work.
#[derive(Debug, Clone, PartialEq, Eq)]
enum NoLaneNow {
    // The job is stopped.
    Stopped,
    // Wait for a lane to come back, or for the retry time.
    Busy,
    // The pool holds the server off after errors: wait as for `Busy`,
    // reported as backing off.
    HeldOff,
    // Every connection of `servers` is taken: wait for one to come back.
    // Reported as connections all taken only `by_others`: when work other
    // than the job's own lanes and its route's probe holds one. Held by the
    // job's own alone, the wait keeps the hold their own state gives.
    Full {
        servers: Vec<ServerId>,
        by_others: bool,
    },
    // Every server a new lane may come from now has a posting route with no
    // leg that carries, and the others back off: wait, reported as the route
    // down, until the first of those others may be dialled again.
    RouteDownBackingOff,
    // The posting route has no leg up: wait for one, held.
    RouteDown,
    // Ask again at once.
    Again,
    // Every server a new lane may come from has its one redial out after a
    // refusal: wait until it ends.
    RedialOut,
    // Every server a lane may come from is backing off after connection
    // faults: wait until one may be dialled.
    BackingOff,
    // Every server a lane may come from is set aside after it refused the
    // job: wait, held, until the first may be tried again.
    SetAside,
    // The pool has the server out after it refused the pool's login: wait
    // as for `Busy`, reported as the refusal.
    RefusalWait,
}

// What came of one article on a lane.
struct Sent {
    message_id: String,
    encoded_bytes: u32,
    // The lane took at least one write of the article's body.
    body_sent: bool,
    result: Result<weaver_nntp::Posted, PostFailure>,
}

struct Worker<'r, 'a, 'b, L, C> {
    run: &'r Run<'a, L, C>,
    ledger: &'r Ledger<'b>,
    // The servers lanes come from, when the lanes name them.
    servers: Vec<ServerId>,
    // The switch of the lanes `servers` was read after.
    switched: u64,
    // The article's headers and `=ybegin` lines, sent as its first write.
    head: Vec<u8>,
    // Servers that answered a check with 412 (no group selected): each
    // batch asked of one has a group selected first.
    wants_group: Vec<ServerId>,
}

// Ask `lane` whether it holds each of `ids`. A server that wants a group
// selected before it answers (412) has `group` selected, and is asked one id
// alone: a second 412 ends the batch with it, so a server that keeps
// answering 412 is asked one STAT per GROUP. A server that answered 412
// once has the group selected before each later batch. With what was
// found, the server's reply to each id not found.
type Answers = (Vec<bool>, Vec<Option<(u16, String)>>);

fn ask_checks(
    lane: &mut BlockingPostLane,
    ids: &[String],
    group: Option<&String>,
    wants_group: &mut Vec<ServerId>,
) -> weaver_nntp::Result<Answers> {
    let server = lane.server_id();
    let Some(group) = group else {
        return lane.check_posted_misses(ids);
    };
    if !wants_group.contains(&server) {
        match lane.check_posted_misses(ids) {
            Err(NntpError::NoGroupSelected) => wants_group.push(server),
            answer => return answer,
        }
    }
    lane.select_group(group)?;
    let Some((first, rest)) = ids.split_first() else {
        return Ok((Vec::new(), Vec::new()));
    };
    let (mut found, mut misses) = lane.check_posted_misses(std::slice::from_ref(first))?;
    if !rest.is_empty() {
        let (more, more_misses) = lane.check_posted_misses(rest)?;
        found.extend(more);
        misses.extend(more_misses);
    }
    Ok((found, misses))
}

// A watch on the lane's egress when its quota or a zero limit holds new
// articles there; none when the lane may start one.
fn upload_held(lane: &BlockingPostLane) -> Option<UploadWatch> {
    let watch = lane.upload_watch()?;
    watch.admitted().is_err().then_some(watch)
}

pub(super) fn posting_worker<L: PostingLanes, C: Clock>(run: &Run<'_, L, C>, ledger: &Ledger<'_>) {
    #[cfg(test)]
    super::read_log::posting_worker();
    let mut worker = Worker {
        run,
        ledger,
        servers: run.lanes.servers(),
        switched: 0,
        head: Vec::with_capacity(4096),
        wants_group: Vec::new(),
    };
    worker.work();
}

impl<L: PostingLanes, C: Clock> Worker<'_, '_, '_, L, C> {
    fn work(&mut self) {
        let shared = &self.ledger.shared;
        let mut lane: Option<BlockingPostLane> = None;
        loop {
            let switched = shared.lanes_switched.load(Ordering::Acquire);
            if switched != self.switched {
                self.switched = switched;
                self.servers = self.run.lanes.servers();
            }
            let on = lane.as_ref().map(|lane| LaneOn {
                server: lane.server_id(),
                stable: lane.stable_server_id(),
            });
            match next_work(self.run, shared, on) {
                Work::Exit => break,
                // The job has had nothing to do for the idle hold: the lane
                // goes back, and the next work opens one.
                Work::Idle => self.give_back(&mut lane),
                Work::Post(mut article) => {
                    // With no lane, a hold the job already knows of is
                    // waited out without dialling to learn of it.
                    let known_hold = lane.is_none().then(|| self.known_hold()).flatten();
                    if let Some(watch) = known_hold {
                        let mut state = shared.lock();
                        state.ready.put_back(article);
                        state.article_dials -= 1;
                        drop(state);
                        shared.woken.notify_all();
                        self.wait_upload(&watch);
                        continue;
                    }
                    if lane.is_none() {
                        // The article belongs to no server until one takes
                        // it: it goes back before the dial, so a lane that
                        // is open takes it while this one is dialled, and a
                        // server slow to answer the dial holds no article.
                        // The lane dialled takes the first article ready.
                        shared.lock().ready.put_back(article);
                        shared.woken.notify_all();
                        let dialled = self.ensure_lane(&mut lane, None).map(|_| ());
                        let mut state = shared.lock();
                        state.article_dials -= 1;
                        let next = dialled.is_ok().then(|| state.ready.take()).flatten();
                        drop(state);
                        shared.woken.notify_all();
                        match (dialled, next) {
                            (Err(none), _) => {
                                self.after_no_lane(none);
                                continue;
                            }
                            (Ok(()), None) => continue,
                            (Ok(()), Some(next)) => article = next,
                        }
                    }
                    let held = match self.ensure_lane(&mut lane, None) {
                        Ok(held) => held,
                        Err(none) => {
                            shared.lock().ready.put_back(article);
                            shared.woken.notify_all();
                            self.after_no_lane(none);
                            continue;
                        }
                    };
                    let server = held.server_id();
                    if let Some(watch) = upload_held(held) {
                        // The egress holds new articles: the article is
                        // handed back and the lane given back, and the
                        // hold is waited out with neither.
                        shared.lock().ready.put_back(article);
                        shared.woken.notify_all();
                        self.give_back(&mut lane);
                        self.wait_upload(&watch);
                        continue;
                    }
                    let post = article.post;
                    let reserved = article.reserved;
                    let sent = {
                        let _sending = self.run.progress.holds.sending();
                        self.send(held, article)
                    };
                    // The article's bytes go back whatever the answer: a
                    // part sent again is read again by its owner.
                    self.ledger.release(reserved);
                    match sent {
                        Ok(sent) => self.settle(&mut lane, server, post, sent),
                        Err(error) => {
                            if lane.as_ref().is_some_and(|lane| !lane.is_healthy()) {
                                self.discard(&mut lane);
                            }
                            shared.lock().stop_with(error);
                            shared.woken.notify_all();
                        }
                    }
                }
                Work::Checks { checks, dial } => {
                    // Another server's checks: the lane held goes back, and
                    // one on that server is dialled.
                    if let Some(server) = dial
                        && lane.as_ref().is_some_and(|held| held.server_id() != server)
                    {
                        self.give_back(&mut lane);
                    }
                    let held = match self.ensure_lane(&mut lane, dial) {
                        Ok(held) => held,
                        Err(none) => {
                            shared.lock().checks_back(checks);
                            shared.woken.notify_all();
                            self.after_no_lane(none);
                            continue;
                        }
                    };
                    let ids: Vec<String> = checks
                        .iter()
                        .map(|check| check.message_id.clone())
                        .collect();
                    let server = held.server_id();
                    let answer = {
                        let _sending = self.run.progress.holds.sending();
                        ask_checks(
                            held,
                            &ids,
                            self.run.job.groups.first(),
                            &mut self.wants_group,
                        )
                    };
                    let now = self.run.clock.now();
                    match answer {
                        Ok((found, misses)) => {
                            let at = self.run.clock.unix_time().as_secs();
                            let mut state = shared.lock();
                            state.settle_checks(
                                self.run.job,
                                self.run.progress,
                                server,
                                checks,
                                (&found, &misses),
                                now,
                                at,
                            );
                            state.worked(now);
                        }
                        // No findings: the lane is closed (a fresh one logs in
                        // again), and the checks wait for the server.
                        Err(_) => {
                            self.discard(&mut lane);
                            let mut state = shared.lock();
                            state.check_lane_failed(server, checks, now);
                            state.worked(now);
                        }
                    }
                    shared.woken.notify_all();
                }
            }
        }
        self.give_back(&mut lane);
    }

    // Send one article: its headers and `=ybegin` lines, then its body, in
    // writes of at most `READ_CHUNK_BYTES`. The headers are built before the
    // POST, so a refused value never leaves for the server inside an
    // article.
    fn send(
        &mut self,
        lane: &mut BlockingPostLane,
        article: ReadyArticle,
    ) -> Result<Sent, PostJobError> {
        let run = self.run;
        let job = run.job;
        let post = article.post;
        let file = &job.files[post.file as usize];
        let reference = FileRef {
            index: post.file,
            total_files: u32::try_from(job.files.len()).unwrap_or(u32::MAX),
            real_name: &file.name,
            parts: article.total_parts,
            file_size: article.file_size,
        };
        let identity = job.identity.article(&reference, post.part, post.attempt);
        let headers = PostHeaders {
            from: &identity.from,
            newsgroups: &job.groups,
            subject: &identity.subject,
            message_id: &identity.message_id,
            date_unix: job.date_unix,
        };
        let head = &mut self.head;
        head.clear();
        write_headers(&headers, head).map_err(|source| PostJobError::Article {
            name: file.name.clone(),
            part: post.part + 1,
            source,
        })?;
        head.extend_from_slice(&article.bytes[..article.ybegin_end]);
        let message_id = identity.message_id;
        let upload = self.ledger.shared.signal.upload();
        let mut in_flight = match lane.begin_post_until(article.raw_len, upload) {
            Ok(in_flight) => in_flight,
            Err(failure) => {
                return Ok(Sent {
                    message_id,
                    encoded_bytes: 0,
                    body_sent: false,
                    result: Err(failure),
                });
            }
        };
        let progress = run.progress;
        let encoded_bytes = super::segment_bytes(article.bytes.len());
        // The first write is the head; each write after it that the lane
        // took carried some of the body.
        let mut writes = 0u64;
        let mut wrote = |bytes: &[u8]| -> Result<(), PostFailure> {
            in_flight.write(bytes)?;
            writes += 1;
            progress
                .bytes_posted
                .fetch_add(bytes.len() as u64, Ordering::AcqRel);
            Ok(())
        };
        let mut written = wrote(head);
        for chunk in article.bytes[article.ybegin_end..].chunks(READ_CHUNK_BYTES) {
            if written.is_err() {
                break;
            }
            written = wrote(chunk);
        }
        let body_sent = writes > 1;
        Ok(match written {
            Ok(()) => Sent {
                message_id,
                encoded_bytes: u32::try_from(encoded_bytes).unwrap_or(u32::MAX),
                body_sent,
                result: in_flight.finish(),
            },
            Err(failure) => Sent {
                message_id,
                encoded_bytes: 0,
                body_sent,
                result: Err(failure),
            },
        })
    }

    fn settle(
        &self,
        lane: &mut Option<BlockingPostLane>,
        server: ServerId,
        post: super::ledger::Post,
        sent: Sent,
    ) {
        let run = self.run;
        let shared = &self.ledger.shared;
        let Sent {
            message_id,
            encoded_bytes,
            body_sent,
            result,
        } = sent;
        let failure = match result {
            Ok(posted) => {
                let now = run.clock.now();
                let at = run.clock.unix_time().as_secs();
                let mut state = shared.lock();
                state.worked(now);
                state.settle_accepted(
                    run.job,
                    run.progress,
                    server,
                    post,
                    message_id,
                    posted.server_message_id,
                    encoded_bytes,
                    now,
                    at,
                );
                drop(state);
                shared.woken.notify_all();
                return;
            }
            Err(failure) => failure,
        };
        if matches!(failure.error, NntpError::Stopped) {
            // The job stopped while the article was paced: it was cut off
            // and its lane is lost with it. The part was not sent; a resumed
            // run posts it under the same id.
            self.discard(lane);
            let mut state = shared.lock();
            state.send_again(post);
            state.worked(run.clock.now());
            drop(state);
            shared.woken.notify_all();
            return;
        }
        run.progress.failures.fetch_add(1, Ordering::AcqRel);
        let verdict = failure.verdict();
        // A server that refuses the job is set aside: its lane closes, even
        // where the connection would stay in step.
        if !verdict.keep_connection || refusal_of(verdict.disposition).is_some() {
            self.discard(lane);
        }
        if verdict.disposition == PostDisposition::WaitForConnectionRoom {
            // Room is waited for in the posting route's line when the
            // failure names it, reported as connections all taken; else the
            // lane that is opened next waits as any lane does.
            let _held = run
                .progress
                .holds
                .hold(PostHold::of(PostHoldCode::ConnectionsBusy));
            run.lanes.wait_for_room(&failure.error, &self.lane_signal());
        }
        let now = run.clock.now();
        let mut state = shared.lock();
        state.settle_failed(
            run.job,
            run.progress,
            server,
            post,
            message_id,
            encoded_bytes,
            body_sent,
            (&failure, verdict),
            now,
        );
        state.worked(now);
        drop(state);
        shared.woken.notify_all();
    }

    // This worker's lane, opened if it has none: from `dial` when given,
    // else from any server a lane may come from. A new lane comes only from
    // a server that is not backing off or set aside.
    fn ensure_lane<'l>(
        &self,
        lane: &'l mut Option<BlockingPostLane>,
        dial: Option<ServerId>,
    ) -> Result<&'l mut BlockingPostLane, NoLaneNow> {
        let shared = &self.ledger.shared;
        if lane.is_none() {
            let (clear, signal, redials) = {
                let mut state = shared.lock();
                // No lane opens while the lanes switch, nor from servers read
                // before they did.
                if state.switching || shared.lanes_switched.load(Ordering::Acquire) != self.switched
                {
                    return Err(NoLaneNow::Again);
                }
                if state.stop.is_some() {
                    return Err(NoLaneNow::Stopped);
                }
                let now = self.run.clock.now();
                let clear = match dial {
                    // One server's checks: from that server alone, which
                    // the work waits for while it may not be dialled.
                    Some(server) => {
                        if state.dial_block(server, now).is_some() {
                            return Err(NoLaneNow::Again);
                        }
                        if state.redial_out(server) {
                            return Err(NoLaneNow::RedialOut);
                        }
                        Some(vec![server])
                    }
                    None => {
                        // A server set aside is asked for no lane until it
                        // may be tried again.
                        if state.refusal_wait(&self.servers, now).is_some() {
                            return Err(NoLaneNow::SetAside);
                        }
                        let usable = state.usable(&self.servers, now);
                        if state.redial_wait(&usable, now).is_some() {
                            return Err(NoLaneNow::BackingOff);
                        }
                        // A server whose one redial is out is dialled no
                        // other lane until it ends.
                        let ready: Vec<ServerId> = usable
                            .iter()
                            .copied()
                            .filter(|&server| !state.backing_off(server, now))
                            .collect();
                        if state.waits_for_redial(&ready) {
                            return Err(NoLaneNow::RedialOut);
                        }
                        let redial_out = ready.iter().any(|&server| state.redial_out(server));
                        let backing_off = ready.len() != usable.len();
                        let set_aside = usable.len() != self.servers.len();
                        (backing_off || set_aside || redial_out).then(|| {
                            ready
                                .into_iter()
                                .filter(|&server| !state.redial_out(server))
                                .collect::<Vec<_>>()
                        })
                    }
                };
                let redials = state.take_redials(clear.as_deref().unwrap_or(&self.servers));
                state.lanes_open += 1;
                (clear, Arc::clone(&state.lane_signal), redials)
            };
            let acquired = match &clear {
                Some(servers) => self.run.lanes.acquire_from(servers, &signal),
                None => self.run.lanes.acquire(&signal),
            };
            if acquired.is_err() {
                self.lane_closed();
            }
            // The redials taken for this dial stay out only for the server
            // that gave the lane or refused it.
            if !redials.is_empty() {
                let kept = match &acquired {
                    Ok(lane) => Some(lane.server_id()),
                    Err(NoLane::Stop { server, .. }) => Some(*server),
                    Err(_) => None,
                };
                let mut state = shared.lock();
                state.give_back_redials(&redials, kept);
                drop(state);
                shared.woken.notify_all();
            }
            match acquired {
                Ok(acquired) => {
                    let mut state = shared.lock();
                    // A dial under way when a switch began, or made on a
                    // client a rebuild has since left behind, sends nothing
                    // there: the lane goes back unused, and the work with it.
                    if state.switching
                        || shared.lanes_switched.load(Ordering::Acquire) != self.switched
                        || !self.run.lanes.in_force()
                    {
                        state.lane_up(acquired.server_id());
                        drop(state);
                        *lane = Some(acquired);
                        self.give_back(lane);
                        return Err(NoLaneNow::Again);
                    }
                    state.note_watch(acquired.server_id(), acquired.upload_watch());
                    state.note_lane(
                        acquired.server_id(),
                        acquired.host(),
                        acquired.stable_server_id(),
                    );
                    state.lane_up(acquired.server_id());
                    drop(state);
                    *lane = Some(acquired);
                }
                // The server refuses the job: it is set aside (see
                // `State::refuse`), and the work goes to another server, or
                // waits for it, or the job is held once none is left.
                Err(NoLane::Stop {
                    server,
                    disposition,
                    message,
                    reply,
                }) => {
                    let refusal = refusal_of(disposition).unwrap_or(ServerRefusal::NotPermitted);
                    let now = self.run.clock.now();
                    let mut state = shared.lock();
                    let at = reply.map(|reply| {
                        state.note_host(server, &reply.host);
                        state.failed_try(
                            None,
                            &At {
                                server,
                                message_id: "",
                                stage: reply.stage,
                                reply: Some((reply.code, &reply.text)),
                                answered: true,
                            },
                        )
                    });
                    state.refuse(server, refusal, message, at, now);
                    drop(state);
                    shared.woken.notify_all();
                    return Err(NoLaneNow::Again);
                }
                // The pool's quiet time after a refused login answers the one
                // redial of a server in doubt: it is set aside, as a second
                // refusal sets it aside.
                Err(NoLane::RefusalWait { server }) => {
                    let mut state = shared.lock();
                    let set_aside = state.pool_refuses(server, self.run.clock.now());
                    drop(state);
                    if set_aside {
                        shared.woken.notify_all();
                        return Err(NoLaneNow::Again);
                    }
                    return Err(NoLaneNow::RefusalWait);
                }
                // Dials failed: each server's new lanes back off as after a
                // lost connection, and the lane is asked again of the others.
                Err(NoLane::DialFailed { servers }) => {
                    let now = self.run.clock.now();
                    let mut state = shared.lock();
                    for server in servers {
                        state.connection_faulted(server, now);
                    }
                    drop(state);
                    shared.woken.notify_all();
                    return Err(NoLaneNow::Again);
                }
                Err(NoLane::Busy) => return Err(NoLaneNow::Busy),
                Err(NoLane::HeldOff) => return Err(NoLaneNow::HeldOff),
                // Whether or not an idle download lane was recalled for it,
                // the lane waits for a connection to come back.
                Err(NoLane::Full {
                    servers, by_others, ..
                }) => return Err(NoLaneNow::Full { servers, by_others }),
                // Asked only of the servers not backing off: their routes
                // coming back is not all the lane waits for, since a server
                // backing off may be dialled again first.
                Err(NoLane::RouteDown) if clear.is_some() => {
                    return Err(NoLaneNow::RouteDownBackingOff);
                }
                Err(NoLane::RouteDown) => return Err(NoLaneNow::RouteDown),
                Err(NoLane::Contended) => return Err(NoLaneNow::Again),
                Err(NoLane::Ended) => return Err(NoLaneNow::Stopped),
            }
        }
        Ok(lane.as_mut().expect("opened above"))
    }

    // While the egress's quota or a zero limit holds new articles, wait for
    // its limits to change, with no lane, nothing polled and nothing
    // written, and report the hold. Ends once an article may start there,
    // or the job stops.
    fn wait_upload(&self, watch: &UploadWatch) {
        let mut holding = None;
        loop {
            // Armed before the question, so a change between the two wakes
            // the wait.
            let change = watch.change();
            let hold = match watch.admitted() {
                Ok(()) => return,
                Err(hold) => PostHold::from(hold),
            };
            match &holding {
                None => holding = Some(self.run.progress.holds.hold(hold)),
                Some(holding) => holding.set(hold),
            }
            if !watch.wait_change(change, self.lane_signal().stopped()) {
                return;
            }
        }
    }

    // A watch on an egress that holds new articles, when every server a
    // lane could be dialled from is known to hold them: read from the
    // watches of lanes the job opened before, with no dial.
    fn known_hold(&self) -> Option<UploadWatch> {
        let watches = {
            let state = self.ledger.shared.lock();
            state.known_watches(&self.usable(&state, self.run.clock.now()))?
        };
        let mut held = None;
        for watch in watches {
            if watch.admitted().is_ok() {
                return None;
            }
            held.get_or_insert(watch);
        }
        held
    }

    // The servers lanes come from that are not set aside at `now`; none
    // when the lanes name none.
    fn usable(&self, state: &State, now: std::time::Duration) -> Vec<ServerId> {
        state.usable(&self.servers, now)
    }

    // A lane the worker is done with for now, its connection in step.
    fn give_back(&self, lane: &mut Option<BlockingPostLane>) {
        if let Some(lane) = lane.take() {
            let server = lane.server_id();
            self.run.lanes.give_back(lane);
            self.lane_returned(server);
        }
    }

    // After the work is handed back, every wait is reported as the job's
    // hold for as long as it lasts: a server that gives no lane now is
    // waited for; a route with no leg up until a leg comes back; a full
    // server until one of its connections comes back; a server backing off
    // until it may be dialled. A contended pick is tried again at once.
    fn after_no_lane(&self, none: NoLaneNow) {
        let holds = &self.run.progress.holds;
        match none {
            NoLaneNow::Busy => {
                let _held = holds.hold(PostHold::of(PostHoldCode::ServerBusy));
                self.wait_busy();
            }
            // Held off in the pool after errors: the server backs off, and
            // is shown so, as the job's own backoff is.
            NoLaneNow::HeldOff => {
                let _held = holds.hold(PostHold::of(PostHoldCode::ServerBackingOff));
                self.wait_busy();
            }
            NoLaneNow::Full { servers, by_others } => {
                let _held =
                    by_others.then(|| holds.hold(PostHold::of(PostHoldCode::ConnectionsBusy)));
                if !self.run.lanes.wait_for_lane(&servers, &self.lane_signal()) {
                    self.wait_busy();
                }
            }
            NoLaneNow::RouteDown => {
                let _held = holds.hold(PostHold::of(PostHoldCode::RouteDown));
                if !self.run.lanes.wait_route_up(&self.lane_signal()) {
                    self.wait_busy();
                }
            }
            NoLaneNow::RouteDownBackingOff => {
                let _held = holds.hold(PostHold::of(PostHoldCode::RouteDown));
                self.wait_backoff_end();
            }
            NoLaneNow::RefusalWait => {
                let _held = holds.hold(PostHold::of(PostHoldCode::ServerRefused));
                self.wait_busy();
            }
            NoLaneNow::BackingOff => self.wait_redial(),
            NoLaneNow::SetAside => self.wait_set_aside(),
            NoLaneNow::RedialOut => self.wait_redial_out(),
            NoLaneNow::Stopped | NoLaneNow::Again => {}
        }
    }

    // Every server a new lane may come from has its one redial out: wait
    // until one ends, the lanes switch or the job ends.
    fn wait_redial_out(&self) {
        let shared = &self.ledger.shared;
        let mut state = shared.lock();
        while !state.finished() && !state.switching && !shared.halted() {
            let now = self.run.clock.now();
            let usable = state.usable(&self.servers, now);
            if !state.waits_for_redial(&usable) {
                return;
            }
            state = self.run.clock.wait(&shared.woken, state, None);
        }
    }

    // Every server a lane may come from is set aside after it refused the
    // job: wait in place, held, until the first may be tried again, the
    // lanes switch or the job ends. One wait, on the clock.
    fn wait_set_aside(&self) {
        let shared = &self.ledger.shared;
        let holds = &self.run.progress.holds;
        let mut holding = None;
        let mut state = shared.lock();
        while !state.finished() && !state.switching && !shared.halted() {
            let now = self.run.clock.now();
            let Some((code, until)) = state.refusal_wait(&self.servers, now) else {
                return;
            };
            let hold = PostHold::of(code);
            match &holding {
                None => holding = Some(holds.hold(hold)),
                Some(holding) => holding.set(hold),
            }
            state = self.run.clock.wait(&shared.woken, state, Some(until));
        }
    }

    // Wait until a server a new lane may come from is past its backoff, or
    // the job ends, reported as backing off; once a server it waits on is
    // unreachable, as unreachable for the rest of the wait.
    fn wait_redial(&self) {
        let shared = &self.ledger.shared;
        let holds = &self.run.progress.holds;
        let mut holding = None;
        let mut state = shared.lock();
        while !state.finished() && !state.switching && !shared.halted() {
            let now = self.run.clock.now();
            let usable = self.usable(&state, now);
            let Some(until) = state.redial_wait(&usable, now) else {
                return;
            };
            let unreachable = state.unreachable_at(&usable, now);
            let hold = PostHold::of(if unreachable.is_some_and(|at| at <= now) {
                PostHoldCode::ServerUnreachable
            } else {
                PostHoldCode::ServerBackingOff
            });
            match &holding {
                None => holding = Some(holds.hold(hold)),
                Some(holding) => holding.set(hold),
            }
            let deadline = match unreachable {
                Some(at) if at > now => until.min(at),
                _ => until,
            };
            state = self.run.clock.wait(&shared.woken, state, Some(deadline));
        }
    }

    // Wait until the first of the servers now backing off may be dialled
    // again, or the job ends.
    fn wait_backoff_end(&self) {
        let shared = &self.ledger.shared;
        let mut state = shared.lock();
        let usable = self.usable(&state, self.run.clock.now());
        let Some(until) = state.backoff_ends(&usable, self.run.clock.now()) else {
            return;
        };
        while !state.finished()
            && !state.switching
            && !shared.halted()
            && self.run.clock.now() < until
        {
            state = self.run.clock.wait(&shared.woken, state, Some(until));
        }
    }

    // No lane now: wait until another worker gives one back, the job ends,
    // or the retry time comes.
    fn wait_busy(&self) {
        let shared = &self.ledger.shared;
        let mut state = shared.lock();
        let returns = state.lane_returns;
        let deadline = self
            .run
            .clock
            .now()
            .saturating_add(self.run.job.limits.busy_retry);
        while !state.finished()
            && !state.switching
            && state.lane_returns == returns
            && self.run.clock.now() < deadline
            && !shared.halted()
        {
            state = self.run.clock.wait(&shared.woken, state, Some(deadline));
        }
    }

    fn discard(&self, lane: &mut Option<BlockingPostLane>) {
        if let Some(lane) = lane.take() {
            let server = lane.server_id();
            self.run.lanes.discard(lane);
            self.lane_returned(server);
        }
    }

    fn lane_returned(&self, server: ServerId) {
        let shared = &self.ledger.shared;
        let mut state = shared.lock();
        state.lane_down(server);
        state.lane_returns += 1;
        state.lanes_open -= 1;
        drop(state);
        shared.woken.notify_all();
    }

    // A lane being opened came to nothing.
    fn lane_closed(&self) {
        let shared = &self.ledger.shared;
        shared.lock().lanes_open -= 1;
        shared.woken.notify_all();
    }

    // What ends this worker's waits for a lane, for room or for an egress:
    // the job's stop, or a switch of the lanes.
    fn lane_signal(&self) -> Arc<StopSignal> {
        Arc::clone(&self.ledger.shared.lock().lane_signal)
    }
}
