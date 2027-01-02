// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use weaver_nntp::NntpClient;
use weaver_nntp::plan_timing::{
    POST_REDIAL_FIRST as REDIAL_FIRST, POST_UNREACHABLE_AFTER as UNREACHABLE_AFTER,
};
use weaver_nntp::pool::{RouteRole, ServerId};
use weaver_nntp::pool_fixtures::{pool_client, runtime, scripted_route};
use weaver_nntp::route_dialer::RouteDialer;
use weaver_nzb::parse_nzb;
use weaver_yenc::crc::Crc32;

use weaver_nntp::NntpError;
use weaver_nntp::blocking::BlockingPostLane;

use super::ledger::{Claim, Post, Tries, next_attempt, redial_delay};
use super::*;
use crate::cancel::StopSignal;
use crate::clock::Woken;
use crate::files::local_files::LocalFiles;
use crate::geometry::{FileParts, MAX_ARTICLE_BYTES, MIN_ARTICLE_BYTES};
use crate::holds::{PostHold, PostHoldCode};
use crate::identity::{JobSeed, Obfuscation};
use crate::lanes::{NoLane, PoolLanes};
use crate::send_limits::{LOST_SEND_REPOSTS, LOST_SENDS_PER_ID};

const LISTS_POST: &[u8] = b"101 Capability list:\r\nVERSION 2\r\nREADER\r\nPOST\r\n.\r\n";

// A part as the server sees it: the yEnc name and the 1-based part number.
pub(crate) type PartKey = (String, u32);

pub(crate) fn key(name: &str, part: u32) -> PartKey {
    (name.to_string(), part)
}

// What the scripted server does other than take every article.
#[derive(Default)]
pub(crate) struct Script {
    // Greet with 201 ("no posting") rather than 200.
    pub(crate) greet_no_posting: bool,
    // Answer every POST with 440.
    pub(crate) refuse_offers: bool,
    // Answer these POSTs (1-based, counted over all connections) with 440.
    pub(crate) refused_offers: HashSet<usize>,
    // Hold the 340 of these POSTs (1-based, counted over all connections)
    // until the gate opens.
    pub(crate) gate_offers: HashSet<usize>,
    // Hold the reply to this article (1-based) until the gate opens.
    pub(crate) gate_reply: Option<usize>,
    // Hold the answer to this STAT (1-based) until the gate opens.
    pub(crate) gate_stat: Option<usize>,
    // Hang up inside this part's article once, after its `=ybegin` line.
    pub(crate) hang_mid: Option<PartKey>,
    // Read this part's article whole once, keep it or not, and hang up
    // without a reply.
    pub(crate) hang_after: Option<(PartKey, bool)>,
    // Answer 441 to this part's articles this many times.
    pub(crate) reject: HashMap<PartKey, u32>,
    // The first Message-ID this part is posted under is never found.
    pub(crate) hide_first: HashSet<PartKey>,
    // Answer this part's 240 naming an id of the server's own, and file the
    // article under it.
    pub(crate) server_id: Option<(PartKey, String)>,
    // Hang up on these POSTs (1-based, counted over all connections) before
    // the 340.
    pub(crate) hang_offers: HashSet<usize>,
    // Hold these POSTs (1-based, counted over all connections) until the
    // gate opens, then hang up before the 340.
    pub(crate) gate_hang_offers: HashSet<usize>,
    // Hang up inside this part's articles once this many bytes of the body
    // after its yEnc header lines are read, this many times.
    pub(crate) hang_body: Option<(PartKey, usize, u32)>,
    // What the server answers before it hangs up for `hang_body`; nothing
    // when empty.
    pub(crate) hang_body_reply: &'static str,
    // Read this part's articles whole, keep none, and hang up without a
    // reply, this many times. Taken before `hang_body`.
    pub(crate) lose_reply: Option<(PartKey, u32)>,
    // Answer these POSTs (1-based, counted over all connections) with 400.
    pub(crate) unavailable_offers: HashSet<usize>,
    // Answer these POSTs (1-based, counted over all connections) with a
    // 502 that names a connection limit.
    pub(crate) limit_offers: HashSet<usize>,
    // Answer 441 to this part's articles this many times, but keep them.
    pub(crate) reject_stored: HashMap<PartKey, u32>,
    // Refuse articles with 437 rather than 441.
    pub(crate) reject_437: bool,
    // Hang up on every STAT.
    pub(crate) close_on_stat: bool,
    // The first STAT answers 430 whatever is held, and so does a HEAD for
    // its id before the next POST: an article not yet there to be found.
    pub(crate) miss_first_stat: bool,
    // Answer 480 until AUTHINFO USER and PASS give this username and
    // password.
    pub(crate) login: Option<(String, String)>,
    // Refuse this many logins with 481, the right password included.
    pub(crate) login_refusals: u32,
    // Answer AUTHINFO USER with the first of these lines, taken, while any
    // is left; then ask for the password as usual.
    pub(crate) user_replies: Vec<&'static str>,
    // Greet each new connection with the first of these lines, taken, and
    // hang up; once none is left, greet as usual.
    pub(crate) greetings: Vec<&'static str>,
    // Greet this many new connections with nothing until the gate opens,
    // then hang up: a server that takes the connection and never answers.
    pub(crate) silent_greetings: usize,
    // Answer each STAT with the first of these lines, taken; an empty one
    // hangs up. Once none is left, answer as usual.
    pub(crate) stat_replies: Vec<&'static str>,
    // Read each article whole, keep none, and answer it with the first of
    // these lines, taken; an empty one hangs up. Once none is left, take
    // articles as usual.
    pub(crate) article_replies: Vec<&'static str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Event {
    Offer {
        conn: usize,
    },
    Held,
    Released,
    HungUpMid {
        conn: usize,
        id: String,
    },
    HungUpInBody {
        id: String,
    },
    LostReply {
        id: String,
    },
    Article {
        conn: usize,
        // The index of its POST's event.
        offer: usize,
        id: String,
        key: PartKey,
        stored: bool,
    },
    Stat {
        id: String,
        found: bool,
    },
}

#[derive(Default)]
pub(crate) struct ServerState {
    script: Script,
    pub(crate) events: Vec<Event>,
    // Articles held, by the id they are filed under: the bytes after the
    // empty line ending the head, and the whole article's length.
    pub(crate) store: HashMap<String, (Vec<u8>, usize)>,
    // The head of each article held, by the id it is filed under.
    pub(crate) heads: HashMap<String, Vec<u8>>,
    hidden: HashSet<String>,
    // The STAT `miss_first_stat` missed: its HEAD misses too, until the
    // next POST.
    missed: Option<String>,
    connections: usize,
    offers: usize,
    pub(crate) articles: usize,
    // STATs asked, answered or held.
    pub(crate) stats_asked: usize,
    // STATs answered by hanging up.
    stats_refused: usize,
    // Each AUTHINFO PASS, and whether it was accepted.
    logins: Vec<bool>,
    // GROUP commands answered.
    pub(crate) groups: usize,
    gate_open: bool,
}

impl ServerState {
    pub(crate) fn offers(&self) -> usize {
        self.offers
    }

    pub(crate) fn articles(&self) -> Vec<(usize, usize, String, PartKey, bool)> {
        self.events
            .iter()
            .filter_map(|event| match event {
                Event::Article {
                    conn,
                    offer,
                    id,
                    key,
                    stored,
                } => Some((*conn, *offer, id.clone(), key.clone(), *stored)),
                _ => None,
            })
            .collect()
    }

    pub(crate) fn stats(&self, id: &str) -> Vec<bool> {
        self.events
            .iter()
            .filter_map(|event| match event {
                Event::Stat { id: seen, found } if seen == id => Some(*found),
                _ => None,
            })
            .collect()
    }

    fn position(&self, wanted: &Event) -> Option<usize> {
        self.events.iter().position(|event| event == wanted)
    }
}

pub(crate) struct ServerShared {
    state: Mutex<ServerState>,
    changed: Condvar,
}

#[derive(Clone)]
pub(crate) struct Server {
    pub(crate) port: u16,
    shared: Arc<ServerShared>,
}

impl Server {
    pub(crate) fn start(script: Script) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let shared = Arc::new(ServerShared {
            state: Mutex::new(ServerState {
                script,
                ..ServerState::default()
            }),
            changed: Condvar::new(),
        });
        let accepting = Arc::clone(&shared);
        // Left to the end of the test process: it accepts until then.
        std::thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(socket) = socket else { return };
                let shared = Arc::clone(&accepting);
                let conn = {
                    let mut state = shared.lock();
                    state.connections += 1;
                    state.connections
                };
                std::thread::spawn(move || serve(socket, conn, &shared));
            }
        });
        Self { port, shared }
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, ServerState> {
        self.shared.lock()
    }

    // The state once `until` holds of it.
    pub(crate) fn wait_until(
        &self,
        mut until: impl FnMut(&ServerState) -> bool,
    ) -> MutexGuard<'_, ServerState> {
        let mut state = self.lock();
        while !until(&state) {
            state = self
                .shared
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        state
    }

    pub(crate) fn open_gate(&self) {
        self.lock().gate_open = true;
        self.shared.changed.notify_all();
    }
}

impl ServerShared {
    fn lock(&self) -> MutexGuard<'_, ServerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, state: &mut ServerState, event: Event) -> usize {
        state.events.push(event);
        self.changed.notify_all();
        state.events.len() - 1
    }

    // Hold until the gate opens.
    fn hold(&self, mut state: MutexGuard<'_, ServerState>) {
        self.push(&mut state, Event::Held);
        while !state.gate_open {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        self.push(&mut state, Event::Released);
    }
}

fn serve(mut socket: TcpStream, conn: usize, shared: &ServerShared) {
    {
        let mut state = shared.lock();
        if state.script.silent_greetings > 0 {
            state.script.silent_greetings -= 1;
            shared.hold(state);
            return;
        }
    }
    let refused = {
        let mut state = shared.lock();
        (!state.script.greetings.is_empty()).then(|| state.script.greetings.remove(0))
    };
    if let Some(line) = refused {
        let _ = socket.write_all(format!("{line}\r\n").as_bytes());
        return;
    }
    let greeting: &[u8] = if shared.lock().script.greet_no_posting {
        b"201 no posting\r\n"
    } else {
        b"200 posting allowed\r\n"
    };
    if socket.write_all(greeting).is_err() {
        return;
    }
    let mut reader = BufReader::new(socket.try_clone().unwrap());
    let login = shared.lock().script.login.clone();
    // Logged in, or no login asked; and the username given, if any.
    let mut logged_in = login.is_none();
    let mut user: Option<String> = None;
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        let line = line.trim_end_matches(['\r', '\n']).to_string();
        let upper = line.to_ascii_uppercase();
        let answer: Vec<u8> = if upper == "CAPABILITIES" {
            LISTS_POST.to_vec()
        } else if upper.starts_with("MODE READER") {
            b"200 reader\r\n".to_vec()
        } else if upper == "QUIT" {
            let _ = socket.write_all(b"205 closing\r\n");
            return;
        } else if upper.starts_with("AUTHINFO USER ") {
            user = Some(line["AUTHINFO USER ".len()..].to_string());
            let mut state = shared.lock();
            if state.script.user_replies.is_empty() {
                b"381 password required\r\n".to_vec()
            } else {
                state.logins.push(false);
                shared.changed.notify_all();
                format!("{}\r\n", state.script.user_replies.remove(0)).into_bytes()
            }
        } else if upper.starts_with("AUTHINFO PASS ") {
            let pass = &line["AUTHINFO PASS ".len()..];
            let accepted = login
                .as_ref()
                .is_some_and(|(name, password)| user.as_deref() == Some(name) && pass == password);
            let mut state = shared.lock();
            let accepted = accepted && {
                let refuse = state.script.login_refusals > 0;
                state.script.login_refusals = state.script.login_refusals.saturating_sub(1);
                !refuse
            };
            state.logins.push(accepted);
            shared.changed.notify_all();
            if accepted {
                logged_in = true;
                b"281 authentication accepted\r\n".to_vec()
            } else {
                b"481 authentication failed\r\n".to_vec()
            }
        } else if !logged_in {
            b"480 authentication required\r\n".to_vec()
        } else if let Some(group) = line.strip_prefix("GROUP ") {
            shared.lock().groups += 1;
            format!("211 0 0 0 {group}\r\n").into_bytes()
        } else if upper == "POST" {
            match post(&mut socket, &mut reader, conn, shared) {
                Some(answer) => answer,
                None => return,
            }
        } else if let Some(id) = line.strip_prefix("STAT ") {
            let id = id.trim_start_matches('<').trim_end_matches('>').to_string();
            let fault = {
                let mut state = shared.lock();
                (!state.script.stat_replies.is_empty()).then(|| state.script.stat_replies.remove(0))
            };
            if let Some(reply) = fault {
                shared.changed.notify_all();
                if reply.is_empty() || socket.write_all(format!("{reply}\r\n").as_bytes()).is_err()
                {
                    return;
                }
                continue;
            }
            {
                let mut state = shared.lock();
                if state.script.close_on_stat {
                    state.stats_refused += 1;
                    shared.changed.notify_all();
                    return;
                }
                state.stats_asked += 1;
                if state.script.gate_stat == Some(state.stats_asked) {
                    shared.hold(state);
                }
            }
            let mut found = held(shared, &id);
            let mut state = shared.lock();
            if state.script.miss_first_stat {
                state.script.miss_first_stat = false;
                state.missed = Some(id.clone());
                found = false;
            }
            shared.push(
                &mut state,
                Event::Stat {
                    id: id.clone(),
                    found,
                },
            );
            if found {
                format!("223 0 <{id}>\r\n").into_bytes()
            } else {
                b"430 no such article\r\n".to_vec()
            }
        } else if let Some(id) = line.strip_prefix("HEAD ") {
            let id = id.trim_start_matches('<').trim_end_matches('>').to_string();
            let missed = shared.lock().missed.as_deref() == Some(id.as_str());
            if !missed && held(shared, &id) {
                format!("221 0 <{id}>\r\nMessage-ID: <{id}>\r\n.\r\n").into_bytes()
            } else {
                b"430 no such article\r\n".to_vec()
            }
        } else {
            b"500 unknown command\r\n".to_vec()
        };
        if socket.write_all(&answer).is_err() {
            return;
        }
    }
}

fn held(shared: &ServerShared, id: &str) -> bool {
    let state = shared.lock();
    state.store.contains_key(id) && !state.hidden.contains(id)
}

// One POST: the offer, the article and the reply. `None` hangs up.
fn post(
    socket: &mut TcpStream,
    reader: &mut BufReader<TcpStream>,
    conn: usize,
    shared: &ServerShared,
) -> Option<Vec<u8>> {
    let mut state = shared.lock();
    state.offers += 1;
    state.missed = None;
    let number = state.offers;
    let offer = shared.push(&mut state, Event::Offer { conn });
    if state.script.refuse_offers || state.script.refused_offers.contains(&number) {
        return Some(b"440 posting not permitted\r\n".to_vec());
    }
    if state.script.hang_offers.contains(&number) {
        return None;
    }
    if state.script.gate_hang_offers.contains(&number) {
        shared.hold(state);
        return None;
    }
    if state.script.unavailable_offers.contains(&number) {
        return Some(b"400 service unavailable\r\n".to_vec());
    }
    if state.script.limit_offers.contains(&number) {
        return Some(b"502 too many connections\r\n".to_vec());
    }
    if state.script.gate_offers.contains(&number) {
        shared.hold(state);
    } else {
        drop(state);
    }
    socket.write_all(b"340 send article\r\n").ok()?;

    // The article, line by line, unstuffed.
    let mut article = Vec::new();
    let mut id = String::new();
    let mut part_key: Option<PartKey> = None;
    // For a part `hang_body` names, the body bytes to read before hanging
    // up, and those read.
    let mut hang_in_body: Option<usize> = None;
    let mut body_read = 0usize;
    // For a part `lose_reply` names, read whole and hang up with no reply.
    let mut lose = false;
    loop {
        let mut line = Vec::new();
        if reader.read_until(b'\n', &mut line).ok()? == 0 {
            return None;
        }
        if line == b".\r\n" {
            break;
        }
        if let Some(after) = hang_in_body
            && !line.starts_with(b"=y")
        {
            body_read += line.len();
            if body_read >= after {
                let mut state = shared.lock();
                if let Some((_, _, left)) = &mut state.script.hang_body {
                    *left -= 1;
                }
                let reply = state.script.hang_body_reply;
                shared.push(&mut state, Event::HungUpInBody { id: id.clone() });
                drop(state);
                if !reply.is_empty() {
                    let _ = socket.write_all(format!("{reply}\r\n").as_bytes());
                }
                return None;
            }
        }
        let line = if line.starts_with(b"..") {
            &line[1..]
        } else {
            &line[..]
        };
        let text = String::from_utf8_lossy(line);
        if let Some(value) = text.strip_prefix("Message-ID: ") {
            id = value
                .trim_end()
                .trim_start_matches('<')
                .trim_end_matches('>')
                .to_string();
        }
        if part_key.is_none() && text.starts_with("=ybegin ") {
            let found = ybegin_key(&text);
            let mut state = shared.lock();
            if state.script.hang_mid.as_ref() == Some(&found) {
                state.script.hang_mid = None;
                shared.push(
                    &mut state,
                    Event::HungUpMid {
                        conn,
                        id: id.clone(),
                    },
                );
                return None;
            }
            lose = matches!(
                &state.script.lose_reply,
                Some((at, left)) if *at == found && *left > 0
            );
            hang_in_body = match &state.script.hang_body {
                Some((at, after, left)) if !lose && *at == found && *left > 0 => Some(*after),
                _ => None,
            };
            part_key = Some(found);
        }
        article.extend_from_slice(line);
    }
    let part_key = part_key.expect("the article has a =ybegin line");
    let body_at = article
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("the article has a head")
        + 4;

    let mut state = shared.lock();
    if !state.script.article_replies.is_empty() {
        let reply = state.script.article_replies.remove(0);
        state.articles += 1;
        shared.push(
            &mut state,
            Event::Article {
                conn,
                offer,
                id,
                key: part_key,
                stored: false,
            },
        );
        return (!reply.is_empty()).then(|| format!("{reply}\r\n").into_bytes());
    }
    if lose {
        if let Some((_, left)) = &mut state.script.lose_reply {
            *left -= 1;
        }
        shared.push(&mut state, Event::LostReply { id });
        return None;
    }
    state.articles += 1;
    let number = state.articles;
    let hang_after = match &state.script.hang_after {
        Some((hang, keep)) if *hang == part_key => Some(*keep),
        _ => None,
    };
    let rejected = match state.script.reject.get_mut(&part_key) {
        Some(left) if *left > 0 => {
            *left -= 1;
            true
        }
        _ => false,
    };
    let rejected_kept = !rejected
        && match state.script.reject_stored.get_mut(&part_key) {
            Some(left) if *left > 0 => {
                *left -= 1;
                true
            }
            _ => false,
        };
    let server_id = match &state.script.server_id {
        Some((at, server_id)) if *at == part_key => Some(server_id.clone()),
        _ => None,
    };
    let filed_as = server_id.clone().unwrap_or_else(|| id.clone());
    let stored = hang_after.unwrap_or(!rejected);
    let rejected = rejected || rejected_kept;
    let refusal: &[u8] = if state.script.reject_437 {
        b"437 article rejected\r\n"
    } else {
        b"441 posting failed\r\n"
    };
    if stored {
        if state.script.hide_first.remove(&part_key) {
            state.hidden.insert(filed_as.clone());
        }
        let length = article.len();
        state
            .heads
            .insert(filed_as.clone(), article[..body_at].to_vec());
        state
            .store
            .insert(filed_as, (article[body_at..].to_vec(), length));
    }
    shared.push(
        &mut state,
        Event::Article {
            conn,
            offer,
            id,
            key: part_key,
            stored,
        },
    );
    if hang_after.is_some() {
        state.script.hang_after = None;
        return None;
    }
    if state.script.gate_reply == Some(number) {
        shared.hold(state);
    } else {
        drop(state);
    }
    Some(match (rejected, server_id) {
        (true, _) => refusal.to_vec(),
        (false, Some(server_id)) => format!("240 <{server_id}> article posted\r\n").into_bytes(),
        (false, None) => b"240 article posted\r\n".to_vec(),
    })
}

fn ybegin_key(line: &str) -> PartKey {
    let part = line
        .split_whitespace()
        .find_map(|field| field.strip_prefix("part="))
        .expect("a part number")
        .parse()
        .unwrap();
    let name = line
        .split_once(" name=")
        .expect("a name")
        .1
        .trim_end()
        .to_string();
    (name, part)
}

// The Unix time a `ManualClock` starts at.
pub(crate) const MANUAL_CLOCK_EPOCH: Duration = Duration::from_secs(1_800_000_000);

// A clock the test moves. It keeps the deadlines threads wait for, so a test
// can wait until a thread waits on one.
#[derive(Default)]
pub(crate) struct ManualClock {
    state: Mutex<ClockState>,
    moved: Condvar,
}

// A thread waiting on the clock: its deadline, if any, and the rings of
// what it waits on when it began, so one rung since is not counted as
// waiting until it looks again.
struct Parked {
    id: u64,
    deadline: Option<Duration>,
    woken: Woken,
    seen: u64,
}

impl Parked {
    fn still(&self) -> bool {
        self.woken.rings() == self.seen
    }
}

#[derive(Default)]
struct ClockState {
    now: Duration,
    parked: Vec<Parked>,
    next_id: u64,
    wakes: Vec<Arc<dyn Fn() + Send + Sync>>,
    // The run the test drives has returned.
    finished: bool,
}

impl ClockState {
    // The deadlines threads wait on.
    fn waiting(&self) -> Vec<Duration> {
        self.parked
            .iter()
            .filter_map(|parked| parked.deadline)
            .collect()
    }

    // `threads` threads wait on the clock, none of them rung since it began.
    fn quiet(&self, threads: usize) -> bool {
        self.parked.len() == threads && self.parked.iter().all(Parked::still)
    }
}

impl ManualClock {
    fn lock(&self) -> MutexGuard<'_, ClockState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn wait_for_waiter(&self, deadline: Duration) {
        let mut state = self.lock();
        while !state.waiting().contains(&deadline) {
            state = self
                .moved
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    // The deadlines of `count` threads, once that many wait on one.
    fn wait_for_waiters(&self, count: usize) -> Vec<Duration> {
        let mut state = self.lock();
        while state.waiting().len() < count {
            state = self
                .moved
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        state.waiting()
    }

    // Once the deadlines threads wait on satisfy `until`.
    fn wait_for_waiting(&self, until: impl Fn(&[Duration]) -> bool) {
        let mut state = self.lock();
        while !until(&state.waiting()) {
            state = self
                .moved
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    // Once every one of a run's `threads` threads waits on the clock and
    // none has been rung since it began to: nothing in the run moves until
    // the clock does. The earliest deadline past now they wait on, or none
    // when they wait on none. `None` too once the run is finished.
    //
    // A thread rung between beginning to wait and waiting misses the ring,
    // harmlessly: it had looked at the state after the change the ring
    // tells of. It is rung again here, so it looks again and is counted.
    pub(crate) fn wait_quiet(&self, threads: usize) -> Option<Duration> {
        let mut state = self.lock();
        loop {
            if state.finished {
                return None;
            }
            if state.quiet(threads) {
                let now = state.now;
                return state.waiting().into_iter().filter(|&at| at > now).min();
            }
            if state.parked.len() == threads {
                let rung: Vec<Woken> = state
                    .parked
                    .iter()
                    .filter(|parked| !parked.still())
                    .map(|parked| parked.woken.clone())
                    .collect();
                drop(state);
                for woken in rung {
                    woken.notify_all();
                }
                std::thread::yield_now();
                state = self.lock();
                continue;
            }
            state = self
                .moved
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    // Each time every one of a run's `threads` threads waits on the clock,
    // move it to the earliest deadline they wait on, until the run is
    // finished. A run whose threads all wait on no deadline is stuck: the
    // test fails.
    pub(crate) fn run_quiet(&self, threads: usize) {
        loop {
            match self.wait_quiet(threads) {
                Some(at) => self.advance_to(at),
                None if self.lock().finished => return,
                None => panic!("every thread of the run waits, on no deadline"),
            }
        }
    }

    // The run the test drives has returned: `wait_quiet` waits no more.
    fn finish(&self) {
        self.lock().finished = true;
        self.moved.notify_all();
    }

    pub(crate) fn advance_to(&self, to: Duration) {
        let wakes = {
            let mut state = self.lock();
            state.now = to;
            state.wakes.clone()
        };
        for wake in wakes {
            wake();
        }
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Duration {
        self.lock().now
    }

    fn unix_time(&self) -> Duration {
        MANUAL_CLOCK_EPOCH + self.now()
    }

    fn wait<'a, T>(
        &self,
        woken: &Woken,
        guard: MutexGuard<'a, T>,
        deadline: Option<Duration>,
    ) -> MutexGuard<'a, T> {
        let id = {
            let mut state = self.lock();
            if deadline.is_some_and(|deadline| state.now >= deadline) {
                return guard;
            }
            let id = state.next_id;
            state.next_id += 1;
            state.parked.push(Parked {
                id,
                deadline,
                woken: woken.clone(),
                seen: woken.rings(),
            });
            self.moved.notify_all();
            id
        };
        let guard = woken
            .condvar()
            .wait(guard)
            .unwrap_or_else(PoisonError::into_inner);
        let mut state = self.lock();
        if let Some(at) = state.parked.iter().position(|parked| parked.id == id) {
            state.parked.swap_remove(at);
        }
        drop(state);
        self.moved.notify_all();
        guard
    }

    fn on_move(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        self.lock().wakes.push(wake);
    }
}

// Files written for one test, in a folder of its own.
struct Files {
    dir: PathBuf,
    files: Vec<PostFile>,
    data: Vec<Vec<u8>>,
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn make_files(sizes: &[usize]) -> Files {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "weaver-posting-driver-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let mut seed = 0x2545_f491_u32;
    let mut files = Vec::new();
    let mut data = Vec::new();
    for (index, &size) in sizes.iter().enumerate() {
        // Every byte value, the ones yEnc escapes included.
        let bytes: Vec<u8> = (0..size)
            .map(|_| {
                seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                (seed >> 16) as u8
            })
            .collect();
        let name = format!("file{index}.bin");
        let path = dir.join(&name);
        std::fs::write(&path, &bytes).unwrap();
        files.push(PostFile {
            path,
            name,
            size: size as u64,
        });
        data.push(bytes);
    }
    Files { dir, files, data }
}

// The files of these tests are named by their whole paths.
pub(crate) static ANYWHERE: LocalFiles = LocalFiles::anywhere();

fn on_disk(job: &PostJob) -> PostInput<'_> {
    PostInput {
        job,
        source: &ANYWHERE,
    }
}

fn identity() -> IdentityPlan {
    IdentityPlan {
        seed: JobSeed([7; 32]),
        obfuscation: Obfuscation::None,
        from: "poster <poster@example.invalid>".into(),
        domain: Some("example.invalid".into()),
    }
}

fn job(files: &Files, lane_count: usize) -> PostJob {
    let mut job = PostJob::new(
        files.files.clone(),
        identity(),
        vec!["alt.binaries.test".into()],
        1_700_000_000,
        lane_count,
    );
    job.article_bytes = MIN_ARTICLE_BYTES;
    job.check_delay = Duration::ZERO;
    job
}

// A pipeline worker's reads, let through a part at a time by the test: a
// reader as slow as the test makes it.
#[derive(Default)]
struct ReadGate {
    // Parts let through, and the part the reader waits to read.
    state: Mutex<(u32, Option<u32>)>,
    changed: Condvar,
}

impl ReadGate {
    fn lock(&self) -> MutexGuard<'_, (u32, Option<u32>)> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The reader: wait until `part` is let through.
    fn pass(&self, part: u32) {
        let mut state = self.lock();
        state.1 = Some(part);
        self.changed.notify_all();
        while state.0 <= part {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        state.1 = None;
    }

    // Let the reader read parts below `parts`.
    fn let_through(&self, parts: u32) {
        self.lock().0 = parts;
        self.changed.notify_all();
    }

    // Once the reader waits to read `part`: it ships nothing until let.
    fn wait_at(&self, part: u32) {
        let mut state = self.lock();
        while state.1 != Some(part) {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
}

// A pipeline worker that reads the first file of `files`, the job's only
// one, a part at a time as `gate` lets it, ships each part as it is read,
// then posts what comes back.
fn gated_reader<'s, 'b>(
    job: &'s PostJob,
    files: &'s Files,
    gate: &'s ReadGate,
) -> PipelineWorker<'s, 'b, ManualClock, PostJobError> {
    Box::new(move |feed| {
        let file = &job.files[0];
        let data = &files.data[0];
        feed.written(u64::MAX);
        if !feed.open(0, &ANYWHERE, &file.path, file.size)? {
            return Ok(());
        }
        let parts = FileParts::new(file.size, job.article_bytes).unwrap();
        for part in 0..parts.count() {
            gate.pass(part);
            let range = parts.range(part);
            let raw = &data[range.start as usize..range.end as usize];
            let last = part + 1 == parts.count();
            match feed.claim(0, part, true) {
                Some(Claim::Ship(post)) => {
                    match feed.ship_part(post, &parts, raw, last.then(|| crc32(data)), true) {
                        Ok(_) => {}
                        Err(Some(error)) => return Err(error),
                        Err(None) => return Ok(()),
                    }
                }
                None => return Ok(()),
                Some(Claim::Skip(_) | Claim::NotYet) => panic!("a fresh part is shipped"),
            }
        }
        feed.read_done(
            0,
            WholeFileHashes {
                crc32: crc32(data),
                blake3: *blake3::hash(data).as_bytes(),
            },
        );
        feed.post();
        Ok(())
    })
}

// The threads a harness run of `job` waits with: one posting worker per lane
// (the harness's buffer fits them all), one pipeline worker, and the run's
// own, which waits for the end. No save thread: the harness saves nothing.
pub(crate) fn threads(job: &PostJob) -> usize {
    job.lane_count + 2
}

// The Message-ID part `part` (0-based) of file `file` goes out under on its
// `attempt`th try.
fn message_id(job: &PostJob, file: usize, part: u32, attempt: u32) -> String {
    let posted = &job.files[file];
    let parts = FileParts::new(posted.size, job.article_bytes).unwrap();
    let reference = FileRef {
        index: file as u32,
        total_files: job.files.len() as u32,
        real_name: &posted.name,
        parts: parts.count(),
        file_size: posted.size,
    };
    job.identity.article(&reference, part, attempt).message_id
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = Crc32::new();
    crc.update(bytes);
    crc.finalize()
}

pub(crate) struct Harness {
    pub(crate) server: Server,
    pub(crate) client: NntpClient,
    pub(crate) clock: ManualClock,
    pub(crate) buffer: PostingBuffer,
    pub(crate) progress: PostProgress,
    pub(crate) cancel: PostCancel,
}

impl Harness {
    pub(crate) fn new(script: Script, connections: usize) -> Self {
        Self::on(Server::start(script), connections)
    }

    // A harness of its own (client, clock, progress, cancel) on `server`.
    pub(crate) fn on(server: Server, connections: usize) -> Self {
        let client = pool_client(
            server.port,
            connections,
            RouteDialer::direct_for_tests(),
            None,
        );
        Self::with(server, client)
    }

    fn with(server: Server, client: NntpClient) -> Self {
        Self {
            server,
            client,
            clock: ManualClock::default(),
            buffer: PostingBuffer::new(64 * 1024 * 1024),
            progress: PostProgress::default(),
            cancel: PostCancel::new(),
        }
    }

    fn run(&self, job: &PostJob) -> Result<PostedJob, PostJobError> {
        let lanes = PoolLanes::new(&self.client, ServerId(0));
        self.run_on(job, &lanes)
    }

    fn run_on<L: PostingLanes>(&self, job: &PostJob, lanes: &L) -> Result<PostedJob, PostJobError> {
        post_files(
            on_disk(job),
            lanes,
            &self.clock,
            &self.buffer,
            &self.progress,
            &self.cancel,
        )
    }

    // A run of `job` with the clock moved to the earliest deadline each time
    // all of the run's threads wait on it, until the run returns.
    fn run_driven(&self, job: &PostJob) -> Result<PostedJob, PostJobError> {
        let lanes = PoolLanes::new(&self.client, ServerId(0));
        self.run_driven_on(job, &lanes)
    }

    fn run_driven_on<L: PostingLanes + Sync>(
        &self,
        job: &PostJob,
        lanes: &L,
    ) -> Result<PostedJob, PostJobError> {
        std::thread::scope(|scope| {
            let running = scope.spawn(|| {
                let result = self.run_on(job, lanes);
                self.clock.finish();
                result
            });
            self.clock.run_quiet(threads(job));
            running.join().unwrap()
        })
    }

    // A run of `job` on `lanes` driven as `drive` drives it.
    fn drive_on<L: PostingLanes + Sync>(
        &self,
        job: &PostJob,
        lanes: &L,
        at_each: impl FnMut(),
    ) -> Result<PostedJob, PostJobError> {
        drive(
            &self.clock,
            threads(job),
            || self.run_on(job, lanes),
            at_each,
        )
    }

    // Lanes from the server that note the clock's time at each dial.
    fn dial_log(&self) -> DialLog<'_> {
        DialLog {
            inner: PoolLanes::new(&self.client, ServerId(0)),
            clock: &self.clock,
            dials: Mutex::new(Vec::new()),
            given_back: Mutex::new(Vec::new()),
            discards: AtomicUsize::new(0),
        }
    }
}

pub(crate) struct DialLog<'a> {
    inner: PoolLanes<'a>,
    clock: &'a ManualClock,
    dials: Mutex<Vec<Duration>>,
    // The clock's time at each lane given back in step.
    given_back: Mutex<Vec<Duration>>,
    // Lanes dropped as lost.
    discards: AtomicUsize,
}

impl DialLog<'_> {
    fn dials(&self) -> Vec<Duration> {
        self.dials
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn given_back(&self) -> Vec<Duration> {
        self.given_back
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn discards(&self) -> usize {
        self.discards.load(Ordering::SeqCst)
    }

    // A lane opened: the time of the dial that opened it. A pick the pool
    // found contended opened none, and is not counted.
    fn note(&self, at: Duration, acquired: &Result<BlockingPostLane, NoLane>) {
        if acquired.is_ok() {
            self.dials
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(at);
        }
    }
}

impl PostingLanes for DialLog<'_> {
    fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
        let at = self.clock.now();
        let acquired = self.inner.acquire(stop);
        self.note(at, &acquired);
        acquired
    }

    fn servers(&self) -> Vec<ServerId> {
        self.inner.servers()
    }

    fn stable_ids(&self) -> Vec<(ServerId, weaver_nntp::transfer::StableServerId)> {
        self.inner.stable_ids()
    }

    fn acquire_from(
        &self,
        servers: &[ServerId],
        stop: &StopSignal,
    ) -> Result<BlockingPostLane, NoLane> {
        let at = self.clock.now();
        let acquired = self.inner.acquire_from(servers, stop);
        self.note(at, &acquired);
        acquired
    }

    fn wait_route_up(&self, stop: &StopSignal) -> bool {
        self.inner.wait_route_up(stop)
    }

    fn wait_for_room(&self, error: &NntpError, stop: &StopSignal) -> bool {
        self.inner.wait_for_room(error, stop)
    }

    fn give_back(&self, lane: BlockingPostLane) {
        let now = self.clock.now();
        self.given_back
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(now);
        self.inner.give_back(lane);
    }

    fn discard(&self, lane: BlockingPostLane) {
        self.discards.fetch_add(1, Ordering::SeqCst);
        self.inner.discard(lane);
    }
}

// Run `run`, a run of `threads` threads on `clock`: each time every one of
// them waits on the clock, call `at_each`, then move the clock to the
// earliest deadline they wait on, until the run returns.
pub(crate) fn drive<T: Send>(
    clock: &ManualClock,
    threads: usize,
    run: impl FnOnce() -> T + Send,
    mut at_each: impl FnMut(),
) -> T {
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = run();
            clock.finish();
            result
        });
        loop {
            let next = clock.wait_quiet(threads);
            at_each();
            match next {
                Some(at) => clock.advance_to(at),
                None if clock.lock().finished => break,
                None => panic!("every thread of the run waits, on no deadline"),
            }
        }
        running.join().unwrap()
    })
}

// The job's holds as they change, read where a run is driven.
#[derive(Default)]
pub(crate) struct HoldLog(Vec<PostHoldCode>);

impl HoldLog {
    pub(crate) fn note(&mut self, progress: &PostProgress) {
        if let Some(hold) = progress.holds.current()
            && self.0.last() != Some(&hold.code)
        {
            self.0.push(hold.code);
        }
    }

    pub(crate) fn seen(&self, code: PostHoldCode) -> Option<usize> {
        self.0.iter().position(|&seen| seen == code)
    }
}

// Move the clock past the idle hold of a worker that found no work at
// `from`, once it waits on it: the worker gives its lane back.
fn pass_idle_hold(clock: &ManualClock, from: Duration) {
    let at = from + IDLE_LANE_HOLD;
    clock.wait_for_waiter(at);
    clock.advance_to(at);
}

fn secs(seconds: &[u64]) -> Vec<Duration> {
    seconds.iter().map(|&at| Duration::from_secs(at)).collect()
}

// The ids the NZB gives each part of each file.
fn nzb_ids(posted: &PostedJob) -> Vec<Vec<String>> {
    let nzb = parse_nzb(&posted.nzb).expect("the NZB parses back");
    nzb.files
        .iter()
        .map(|file| {
            file.segments
                .iter()
                .map(|segment| {
                    assert_eq!(segment.message_ids.len(), 1);
                    segment.message_ids[0].clone()
                })
                .collect()
        })
        .collect()
}

// An NZB segment's bytes count the yEnc text from `=ybegin` through the
// `=yend` line and the 3-byte terminator, not the headers: an article of 224
// bytes of headers and 315489 of yEnc text is 315492, not 315713.
#[test]
fn a_segments_bytes_leave_out_the_headers_and_count_the_terminator() {
    assert_eq!(segment_bytes(315_489), 315_492);
    assert_ne!(segment_bytes(315_489), 224 + 315_489);
}

// Three files of one, three and five parts over four lanes: every article
// arrives once and decodes to its bytes, each last part carries its file's
// CRC32, the hashes are the files', and the NZB names what arrived.
#[test]
fn files_of_several_parts_post_whole_over_four_lanes() {
    let files = make_files(&[40_000, 3 * 65_536 - 1_000, 5 * 65_536]);
    let harness = Harness::new(Script::default(), 4);
    let job = job(&files, 4);
    let posted = harness.run(&job).expect("the job is delivered");

    let state = harness.server.lock();
    let articles = state.articles();
    assert_eq!(articles.len(), 9, "every article arrives once");
    assert_eq!(state.offers(), 9);
    let ids = nzb_ids(&posted);
    for (index, data) in files.data.iter().enumerate() {
        let name = &files.files[index].name;
        let parts = FileParts::new(data.len() as u64, job.article_bytes).unwrap();
        assert_eq!(posted.files[index].crc32, crc32(data));
        assert_eq!(posted.files[index].blake3, *blake3::hash(data).as_bytes());
        assert_eq!(ids[index].len(), parts.count() as usize);
        for part in 0..parts.count() {
            let id = message_id(&job, index, part, 0);
            assert_eq!(ids[index][part as usize], id);
            assert_eq!(posted.files[index].message_ids[part as usize], id);
            assert!(articles.iter().any(|(_, _, seen, at, stored)| *seen == id
                && *at == key(name, part + 1)
                && *stored));
            // The NZB's bytes: from `=ybegin` through the `=yend` line and
            // the terminating ".\r\n", the headers left out.
            let (body, length) = &state.store[&id];
            let head = &state.heads[&id];
            assert_eq!(head.len() + body.len(), *length);
            assert_eq!(
                posted.files[index].encoded_bytes[part as usize] as usize,
                body.len() + 3
            );
            let mut out = vec![0; weaver_yenc::max_decoded_len(body.len())];
            let decoded = weaver_yenc::decode(body, &mut out).unwrap();
            let range = parts.range(part);
            assert_eq!(
                &out[..decoded.bytes_written],
                &data[range.start as usize..range.end as usize]
            );
            assert_eq!(
                decoded.expected_part_crc,
                Some(crc32(&data[range.start as usize..range.end as usize]))
            );
            if part + 1 == parts.count() {
                assert_eq!(decoded.expected_file_crc, Some(crc32(data)));
            }
        }
    }
    assert_eq!(harness.progress.parts_delivered.load(Ordering::SeqCst), 9);
    assert_eq!(harness.progress.parts_posted.load(Ordering::SeqCst), 9);
}

// A file's last part carries the whole file's CRC32, which its owner has
// once it has read the file: it waits for no part before it to go out. With
// a middle part's 340 held, the last part is posted on the other lane.
#[test]
fn the_last_part_goes_out_while_a_part_before_it_is_held() {
    let files = make_files(&[4 * 65_536]);
    let harness = Harness::new(
        Script {
            gate_offers: HashSet::from([2]),
            ..Script::default()
        },
        2,
    );
    let job = job(&files, 2);
    let name = files.files[0].name.clone();
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        let state = harness.server.wait_until(|state| {
            state.position(&Event::Held).is_some()
                && state
                    .articles()
                    .iter()
                    .any(|(_, _, _, at, _)| *at == key(&name, 4))
        });
        assert!(state.position(&Event::Released).is_none());
        drop(state);
        harness.server.open_gate();
        let posted = running.join().unwrap().expect("the job is delivered");
        assert_eq!(posted.files[0].crc32, crc32(&files.data[0]));
    });
    let state = harness.server.lock();
    let last = state
        .articles()
        .into_iter()
        .find(|(_, _, _, at, _)| *at == key(&name, 4))
        .unwrap();
    let body = &state.store[&last.2].0;
    let mut out = vec![0; weaver_yenc::max_decoded_len(body.len())];
    let decoded = weaver_yenc::decode(body, &mut out).unwrap();
    assert_eq!(decoded.expected_file_crc, Some(crc32(&files.data[0])));
}

// A part the server refuses (441) is tried again under its id, then posted
// under the next attempt's id, which the NZB carries.
#[test]
fn a_refused_part_is_retried_then_posted_under_its_next_id() {
    let files = make_files(&[3 * 65_536]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            reject: HashMap::from([(key(&name, 2), 2)]),
            ..Script::default()
        },
        2,
    );
    let job = job(&files, 2);
    let posted = harness.run(&job).expect("the job is delivered");

    let first = message_id(&job, 0, 1, 0);
    let next = message_id(&job, 0, 1, 1);
    let state = harness.server.lock();
    let tries: Vec<(String, bool)> = state
        .articles()
        .into_iter()
        .filter(|(_, _, _, at, _)| *at == key(&name, 2))
        .map(|(_, _, id, _, stored)| (id, stored))
        .collect();
    assert_eq!(
        tries,
        vec![
            (first.clone(), false),
            (first.clone(), false),
            (next.clone(), true)
        ]
    );
    // After each refusal, before anything is sent again, the article is
    // looked for under the id it was refused under, and is not there.
    assert_eq!(state.stats(&first), vec![false, false]);
    assert_eq!(nzb_ids(&posted)[0][1], next);
}

// A one-part job whose server refuses its article with `reply` `refusals`
// times, keeping it or not.
fn refused_after_the_article(
    reply_437: bool,
    kept: bool,
    refusals: u32,
) -> (Harness, PostJob, Files, Result<PostedJob, PostJobError>) {
    let files = make_files(&[50_000]);
    let name = files.files[0].name.clone();
    let refused = HashMap::from([(key(&name, 1), refusals)]);
    let harness = Harness::new(
        Script {
            reject: if kept {
                HashMap::new()
            } else {
                refused.clone()
            },
            reject_stored: if kept { refused } else { HashMap::new() },
            reject_437: reply_437,
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
    let result = harness.run(&job);
    (harness, job, files, result)
}

// A 441 after the article, the article held all the same: the look before
// anything is sent again finds it, and it counts as posted under the id it
// was refused under, sent once.
#[test]
fn a_441_after_the_article_finds_it_held_before_any_resend() {
    let (harness, job, _files, result) = refused_after_the_article(false, true, 2);
    let posted = result.expect("the job is delivered");
    let first = message_id(&job, 0, 0, 0);
    let state = harness.server.lock();
    let ids: Vec<String> = state.articles().into_iter().map(|at| at.2).collect();
    assert_eq!(ids, vec![first.clone()], "sent once");
    assert_eq!(state.stats(&first), vec![true]);
    assert_eq!(nzb_ids(&posted)[0][0], first);
    assert_eq!(harness.progress.reposts.load(Ordering::SeqCst), 0);
    assert_eq!(harness.progress.parts_posted.load(Ordering::SeqCst), 1);
}

// A server that keeps every article and answers each with 441: each is
// looked for and found, and none is sent twice. As many POSTs as articles.
#[test]
fn a_server_that_keeps_and_refuses_every_article_is_sent_each_once() {
    let files = make_files(&[6 * 65_536]);
    let name = files.files[0].name.clone();
    let job = job(&files, 2);
    let parts = FileParts::new(files.files[0].size, job.article_bytes)
        .unwrap()
        .count();
    let harness = Harness::new(
        Script {
            reject_stored: (1..=parts).map(|part| (key(&name, part), 1)).collect(),
            ..Script::default()
        },
        2,
    );
    let posted = harness.run(&job).expect("the job is delivered");
    let state = harness.server.lock();
    assert_eq!(state.offers(), parts as usize);
    assert_eq!(state.articles().len(), parts as usize);
    assert_eq!(nzb_ids(&posted)[0].len(), parts as usize);
    assert_eq!(harness.progress.reposts.load(Ordering::SeqCst), 0);
}

// A server that answers every STAT 412 for a minute and a half: each try
// of the checks is one GROUP and one more STAT past the first ask, the batch
// then waiting out the server's backoff. Once the server answers, the
// checks find every article.
#[test]
fn a_sticky_412_is_asked_one_stat_per_group() {
    const STICKY: usize = 10_000;
    let files = make_files(&[4 * 65_536]);
    let job = job(&files, 1);
    let parts = FileParts::new(files.files[0].size, job.article_bytes)
        .unwrap()
        .count() as usize;
    let harness = Harness::new(
        Script {
            stat_replies: vec!["412 No newsgroup selected"; STICKY],
            ..Script::default()
        },
        1,
    );
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let mut sticky = None;
    let posted = harness
        .drive_on(&job, &lanes, || {
            if sticky.is_none() && harness.clock.now() >= Duration::from_secs(90) {
                let mut state = harness.server.lock();
                sticky = Some((STICKY - state.script.stat_replies.len(), state.groups));
                state.script.stat_replies.clear();
            }
        })
        .expect("the job is delivered");
    let (stats, groups) = sticky.expect("the run passed a minute and a half");
    assert!(groups >= 2, "the checks were tried again: {groups}");
    assert!(
        stats <= parts + groups,
        "{stats} STATs answered 412 for {groups} GROUPs"
    );
    assert_eq!(nzb_ids(&posted)[0].len(), parts);
}

// The same for a 437: held, it counts as posted; not held, it goes out
// under its next id.
#[test]
fn a_437_after_the_article_is_handled_as_a_441() {
    let (harness, job, _files, result) = refused_after_the_article(true, true, 2);
    let posted = result.expect("the job is delivered");
    let first = message_id(&job, 0, 0, 0);
    {
        let state = harness.server.lock();
        assert_eq!(state.offers(), 1);
        assert_eq!(state.stats(&first), vec![true]);
    }
    assert_eq!(nzb_ids(&posted)[0][0], first);

    let (harness, job, _files, result) = refused_after_the_article(true, false, 2);
    let posted = result.expect("the job is delivered");
    let first = message_id(&job, 0, 0, 0);
    let next = message_id(&job, 0, 0, 1);
    let state = harness.server.lock();
    let ids: Vec<String> = state.articles().into_iter().map(|at| at.2).collect();
    assert_eq!(ids, vec![first.clone(), first.clone(), next.clone()]);
    assert_eq!(state.stats(&first), vec![false, false]);
    assert_eq!(nzb_ids(&posted)[0][0], next);
}

// A part refused with 437 to the end fails with the server's 437 line as
// its reason's text, not as an unexpected answer.
#[test]
fn a_part_refused_with_437_fails_with_the_servers_line() {
    let (_harness, _job, _files, result) = refused_after_the_article(true, false, 3);
    match result {
        Err(PostJobError::PartFailed {
            why: PartFailure::Rejected(text),
            at: Some(at),
            ..
        }) => {
            assert_eq!(text.to_string(), "437 article rejected");
            assert_eq!(at.reply, Some((437, "article rejected".to_string())));
        }
        other => panic!("the part fails on its refusals: {other:?}"),
    }
}

// A part its checks never find fails with the server's answer to the last
// check: its 430 and text, at the check.
#[test]
fn a_part_never_found_fails_with_the_last_checks_reply() {
    let files = make_files(&[2 * 65_536]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            hide_first: HashSet::from([key(&name, 1)]),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.limits.check_tries = 1;
    job.limits.missing_reposts = 0;
    match harness.run_driven(&job) {
        Err(PostJobError::PartFailed {
            part: 1,
            why: why @ PartFailure::Missing,
            at: Some(at),
            ..
        }) => {
            assert_eq!(why.reason(), PostFailureReason::CheckNeverFound);
            assert_eq!(at.stage, PostStage::Check);
            assert_eq!(at.reply, Some((430, "no such article".to_string())));
            assert_eq!(
                at.message_id.as_deref(),
                Some(message_id(&job, 0, 0, 0).as_str())
            );
        }
        other => panic!("the part fails as never found: {other:?}"),
    }
}

// A third 441 fails the part: the same id once, a look, a new id, and its
// refusal. The failure names the server, the id, the stage, the reply and
// the counts of sends and ids.
#[test]
fn a_third_441_fails_the_part_with_its_last_try() {
    let (harness, job, _files, result) = refused_after_the_article(false, false, 3);
    let first = message_id(&job, 0, 0, 0);
    let next = message_id(&job, 0, 0, 1);
    let at = match result {
        Err(PostJobError::PartFailed {
            part: 1,
            why: why @ PartFailure::Rejected(_),
            at: Some(at),
            ..
        }) => {
            assert_eq!(why.reason(), PostFailureReason::Rejected);
            at
        }
        other => panic!("the part fails on its refusals: {other:?}"),
    };
    assert_eq!(at.message_id.as_deref(), Some(next.as_str()));
    assert_eq!(at.stage, PostStage::AwaitingReply);
    assert_eq!(at.reply, Some((441, "posting failed".to_string())));
    assert_eq!(at.sends, Some(3));
    assert_eq!(at.ids, Some(2));
    assert!(at.server.is_some(), "the server's host is named");
    let state = harness.server.lock();
    let ids: Vec<String> = state.articles().into_iter().map(|at| at.2).collect();
    assert_eq!(ids, vec![first.clone(), first.clone(), next.clone()]);
    assert_eq!(state.stats(&first), vec![false, false]);
    assert!(state.stats(&next).is_empty(), "no look before failing");
}

// A reply's text kept with a failed part has its control characters taken
// out and is cut to its bound.
#[test]
fn a_kept_reply_text_is_cleaned_and_bounded() {
    assert_eq!(
        reply_text("posting\u{1b}[31m failed\r\n"),
        "posting[31m failed"
    );
    let long = "x".repeat(MAX_REPLY_TEXT_CHARS + 50);
    assert_eq!(reply_text(&long).chars().count(), MAX_REPLY_TEXT_CHARS);
}

// A connection lost while the article is sent: the same Message-ID goes out
// again on a new lane.
#[test]
fn an_article_cut_off_while_sent_goes_again_under_its_id_on_a_new_lane() {
    let files = make_files(&[300_000]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            hang_mid: Some(key(&name, 1)),
            ..Script::default()
        },
        2,
    );
    let mut job = job(&files, 1);
    job.article_bytes = DEFAULT_ARTICLE_BYTES;
    let posted = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run(&job);
            harness.clock.finish();
            result
        });
        // A cut seen while the body is written backs the server off, and
        // the new lane waits out its first backoff; a cut seen only at the
        // reply is checked first. Which one the client sees depends on when
        // the hang-up reaches it.
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    })
    .expect("the job is delivered");

    let id = message_id(&job, 0, 0, 0);
    let state = harness.server.lock();
    let cut = state
        .events
        .iter()
        .find_map(|event| match event {
            Event::HungUpMid { conn, id } => Some((*conn, id.clone())),
            _ => None,
        })
        .unwrap();
    assert_eq!(cut.1, id);
    let articles = state.articles();
    assert_eq!(articles.len(), 1);
    assert_eq!(articles[0].2, id);
    assert_ne!(articles[0].0, cut.0, "it goes again on a new connection");
    assert_eq!(nzb_ids(&posted)[0][0], id);
}

// A connection lost after the terminator, with the article held: the server
// backs off a second, STAT finds it, and it is not posted again.
#[test]
fn an_article_held_when_its_reply_is_lost_is_not_posted_again() {
    let files = make_files(&[50_000]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            hang_after: Some((key(&name, 1), true)),
            ..Script::default()
        },
        2,
    );
    let job = job(&files, 1);
    let posted = harness.run_driven(&job).expect("the job is delivered");

    let id = message_id(&job, 0, 0, 0);
    let state = harness.server.lock();
    assert_eq!(state.offers(), 1, "no second POST");
    assert_eq!(state.stats(&id), vec![true]);
    assert_eq!(nzb_ids(&posted)[0][0], id);
}

// The same, with the article not held: it is posted again under its id.
#[test]
fn an_article_missing_when_its_reply_is_lost_is_posted_again_under_its_id() {
    let files = make_files(&[50_000]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            hang_after: Some((key(&name, 1), false)),
            ..Script::default()
        },
        2,
    );
    let job = job(&files, 1);
    let posted = harness.run_driven(&job).expect("the job is delivered");

    let id = message_id(&job, 0, 0, 0);
    let state = harness.server.lock();
    let ids: Vec<(String, bool)> = state
        .articles()
        .into_iter()
        .map(|(_, _, id, _, stored)| (id, stored))
        .collect();
    assert_eq!(ids, vec![(id.clone(), false), (id.clone(), true)]);
    assert_eq!(state.stats(&id), vec![false, true]);
    assert_eq!(nzb_ids(&posted)[0][0], id);
}

// A job that does not check its posts still checks once before it sends an
// article whose reply was lost: held, it is not posted again.
#[test]
fn a_job_without_checks_checks_once_before_a_lost_reply_is_resent() {
    let files = make_files(&[50_000]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            hang_after: Some((key(&name, 1), true)),
            ..Script::default()
        },
        2,
    );
    let mut job = job(&files, 1);
    job.check = false;
    let posted = harness.run_driven(&job).expect("the job is delivered");

    let id = message_id(&job, 0, 0, 0);
    let state = harness.server.lock();
    assert_eq!(state.offers(), 1, "no second POST");
    assert_eq!(state.stats(&id), vec![true]);
    assert_eq!(nzb_ids(&posted)[0][0], id);
}

// The reply to a post is lost and the check before the resend misses it,
// so it is sent again under its id; the server refuses that (441) because
// it holds the first post. STAT finds it, and it is delivered with no new
// id and no further POST.
#[test]
fn a_441_after_a_lost_reply_is_checked_before_it_counts_as_a_refusal() {
    let files = make_files(&[50_000]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            hang_after: Some((key(&name, 1), true)),
            miss_first_stat: true,
            // The first article takes one: it is kept by `hang_after`.
            reject: HashMap::from([(key(&name, 1), 2)]),
            ..Script::default()
        },
        2,
    );
    let job = job(&files, 1);
    let posted = harness.run_driven(&job).expect("the job is delivered");

    let id = message_id(&job, 0, 0, 0);
    let state = harness.server.lock();
    assert_eq!(state.offers(), 2, "the lost post and the refused resend");
    assert_eq!(state.stats(&id), vec![false, true]);
    assert_eq!(nzb_ids(&posted)[0][0], id);
    assert_eq!(harness.progress.reposts.load(Ordering::SeqCst), 0);
}

// A try past the last the reposts allow is never made, even at the top of
// the count.
#[test]
fn the_next_try_stops_at_the_last_the_reposts_allow() {
    let files = make_files(&[50_000]);
    let mut job = job(&files, 1);
    let post = |attempt| Post {
        file: 0,
        part: 0,
        attempt,
        tries: Tries::default(),
        read_crc32: None,
    };
    assert_eq!(next_attempt(&job, &post(0)), Some(1));
    assert_eq!(next_attempt(&job, &post(job.limits.max_attempt())), None);
    job.limits.rejected_reposts = u32::MAX;
    assert_eq!(next_attempt(&job, &post(u32::MAX)), None);
}

// A posted article the check does not find after the delay is checked
// again after the wait between checks, then posted under its next id.
#[test]
fn an_article_the_checks_miss_is_checked_again_then_posted_again() {
    let files = make_files(&[50_000]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            hide_first: HashSet::from([key(&name, 1)]),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.check_delay = Duration::from_secs(5);
    let recheck = job.limits.recheck_delay;
    let first = message_id(&job, 0, 0, 0);
    let next = message_id(&job, 0, 0, 1);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        // Each wait longer than the idle hold first gives the lane back.
        drop(
            harness
                .server
                .wait_until(|state| state.articles().len() == 1),
        );
        pass_idle_hold(&harness.clock, Duration::ZERO);
        let at = job.check_delay;
        harness.clock.wait_for_waiter(at);
        assert!(harness.server.lock().stats(&first).is_empty());
        harness.clock.advance_to(at);

        pass_idle_hold(&harness.clock, at);
        let at = at + recheck;
        harness.clock.wait_for_waiter(at);
        assert_eq!(harness.server.lock().stats(&first), vec![false]);
        harness.clock.advance_to(at);

        drop(
            harness
                .server
                .wait_until(|state| state.articles().len() == 2),
        );
        pass_idle_hold(&harness.clock, at);
        let at = at + job.check_delay;
        harness.clock.wait_for_waiter(at);
        {
            let state = harness.server.lock();
            assert_eq!(state.stats(&first), vec![false, false]);
            assert_eq!(state.articles().len(), 2);
            assert!(state.stats(&next).is_empty());
        }
        harness.clock.advance_to(at);

        let posted = running.join().unwrap().expect("the job is delivered");
        assert_eq!(nzb_ids(&posted)[0][0], next);
        assert_eq!(harness.server.lock().stats(&next), vec![true]);
    });
}

// A part a check finds missing is posted again and accepted a second time:
// the server took four articles, and the job's accepted count is its three
// parts, each once.
#[test]
fn a_part_accepted_again_after_a_missed_check_counts_once() {
    let files = make_files(&[3 * 65_536]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            hide_first: HashSet::from([key(&name, 2)]),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.limits.check_tries = 1;
    harness.run(&job).expect("the job is delivered");
    let stored = harness
        .server
        .lock()
        .articles()
        .into_iter()
        .filter(|(_, _, _, _, stored)| *stored)
        .count();
    assert_eq!(stored, 4);
    assert_eq!(harness.progress.parts_accepted.load(Ordering::SeqCst), 3);
}

// A part a check finds missing is no longer counted as accepted: the
// server took its only article, the check did not find it, no repost is
// allowed, and the job ends with none accepted.
#[test]
fn a_part_a_check_finds_missing_is_counted_out_of_the_accepted() {
    let files = make_files(&[50_000]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            hide_first: HashSet::from([key(&name, 1)]),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.limits.check_tries = 1;
    job.limits.missing_reposts = 0;
    let result = harness.run(&job);
    assert!(
        matches!(result, Err(PostJobError::PartFailed { .. })),
        "{result:?}"
    );
    assert_eq!(harness.server.lock().articles().len(), 1);
    assert_eq!(harness.progress.parts_accepted.load(Ordering::SeqCst), 0);
}

// Once every article is sent and its check waits, the job is checking,
// and is again once an article a check missed is sent again. Each article
// a check found counts as checked, and the job stops checking at the end.
#[test]
fn a_job_is_checking_once_every_article_is_sent_and_checks_remain() {
    let files = make_files(&[50_000, 50_000]);
    let name = files.files[1].name.clone();
    let harness = Harness::new(
        Script {
            hide_first: HashSet::from([key(&name, 1)]),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.check_delay = Duration::from_secs(5);
    job.limits.check_tries = 1;
    let checking = || harness.progress.checking.load(Ordering::SeqCst);
    let checked = || harness.progress.checked.load(Ordering::SeqCst);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        // Each wait longer than the idle hold first gives the lane back.
        drop(
            harness
                .server
                .wait_until(|state| state.articles().len() == 2),
        );
        pass_idle_hold(&harness.clock, Duration::ZERO);
        let at = job.check_delay;
        harness.clock.wait_for_waiter(at);
        assert_eq!(harness.server.lock().articles().len(), 2);
        assert!(checking());
        assert_eq!(checked(), 0);
        harness.clock.advance_to(at);

        // The second file's article was missed and went again.
        drop(
            harness
                .server
                .wait_until(|state| state.articles().len() == 3),
        );
        pass_idle_hold(&harness.clock, at);
        let at = at + job.check_delay;
        harness.clock.wait_for_waiter(at);
        assert_eq!(harness.server.lock().articles().len(), 3);
        assert_eq!(checked(), 1);
        assert!(checking());
        harness.clock.advance_to(at);

        running.join().unwrap().expect("the job is delivered");
    });
    assert!(!checking());
    assert_eq!(checked(), 2);
}

// A 240 that names an id of the server's own: that id is checked and
// written to the NZB.
#[test]
fn the_id_a_240_names_is_the_one_checked_and_written() {
    let files = make_files(&[50_000]);
    let name = files.files[0].name.clone();
    let server_id = "server-filed@example.invalid".to_string();
    let harness = Harness::new(
        Script {
            server_id: Some((key(&name, 1), server_id.clone())),
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
    let posted = harness.run(&job).expect("the job is delivered");

    let state = harness.server.lock();
    assert_eq!(state.stats(&server_id), vec![true]);
    assert!(state.stats(&message_id(&job, 0, 0, 0)).is_empty());
    assert_eq!(nzb_ids(&posted)[0][0], server_id);
    assert_eq!(posted.files[0].message_ids[0], server_id);
}

// The only server refusing POST (440), with no other lane of the job on it,
// is dialled again at once; refused again, it is set aside for the quiet
// time, the job held as not permitted; refusing again once it is tried after
// it stops the job to be held as one no server will post, and nothing more
// is offered.
#[test]
fn a_server_refusing_posts_twice_stops_the_job() {
    let files = make_files(&[3 * 65_536]);
    let harness = Harness::new(
        Script {
            refuse_offers: true,
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
    let quiet = weaver_nntp::plan_timing::timing().login_refusal_cooldown;
    let held = std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        harness.clock.wait_for_waiter(quiet);
        let held = harness.progress.holds.current();
        harness.clock.advance_to(quiet);
        assert_eq!(harness.clock.now(), quiet);
        match running.join().unwrap() {
            Err(PostJobError::ServersRefused { refusal, .. }) => {
                assert_eq!(refusal, ServerRefusal::NotPermitted);
            }
            other => panic!("the job stops: {other:?}"),
        }
        held
    });
    assert_eq!(
        held.map(|hold| hold.code),
        Some(PostHoldCode::PostingNotPermitted)
    );
    let state = harness.server.lock();
    assert_eq!(
        state.offers(),
        3,
        "once, once more at once, and once after the quiet time"
    );
    assert!(state.articles().is_empty());
    assert_eq!(harness.progress.bytes_posted.load(Ordering::SeqCst), 0);
}

// A full posting route: the job waits in the route's Post line, makes no
// dial while it waits, and goes on when the route rings with room.
#[test]
fn a_full_posting_route_holds_the_job_in_its_line_until_room_rings() {
    let runtime = runtime();
    let files = make_files(&[50_000]);
    let server = Server::start(Script::default());
    let (download, _) = scripted_route(&runtime, vec![1]);
    let (post, post_route) = scripted_route(&runtime, vec![1]);
    post_route.full.store(true, Ordering::SeqCst);
    let client = pool_client(server.port, 2, download, Some(post));
    let harness = Harness::with(server, client);
    let job = job(&files, 1);
    let mut waiting = harness
        .client
        .pool()
        .route_line_waiting(ServerId(0), RouteRole::Post);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        runtime
            .block_on(waiting.wait_for(|waiting| *waiting >= 1))
            .unwrap();
        let dials = post_route.dials();
        assert_eq!(harness.server.lock().connections, 0);
        post_route.full.store(false, Ordering::SeqCst);
        post_route.freed.notify_waiters();
        running.join().unwrap().expect("the job is delivered");
        assert_eq!(
            post_route.dials(),
            dials + 1,
            "one dial, once the route has room"
        );
    });
    assert_eq!(harness.server.lock().connections, 1);
}

// A job that does not check: each part is delivered at its 240, no STAT
// reaches the server, and the NZB still describes the post.
#[test]
fn a_job_without_checks_sends_no_stat_and_its_nzb_holds() {
    let files = make_files(&[40_000, 3 * 65_536]);
    let harness = Harness::new(Script::default(), 2);
    let mut job = job(&files, 2);
    job.check = false;
    job.check_delay = Duration::from_secs(5);
    let posted = harness.run(&job).expect("the job is delivered");
    let state = harness.server.lock();
    assert!(
        !state
            .events
            .iter()
            .any(|event| matches!(event, Event::Stat { .. })),
        "no STAT is sent"
    );
    assert_eq!(state.articles().len(), 4);
    assert_eq!(harness.clock.now(), Duration::ZERO);
    assert_eq!(harness.progress.parts_delivered.load(Ordering::SeqCst), 4);
    let ids = nzb_ids(&posted);
    for (index, file) in files.files.iter().enumerate() {
        let parts = FileParts::new(file.size, job.article_bytes).unwrap();
        for part in 0..parts.count() {
            assert_eq!(ids[index][part as usize], message_id(&job, index, part, 0));
        }
    }
}

// The bench's run, unchecked on real time: every file's articles reach the
// loopback server, and the report counts them.
#[test]
fn the_bench_posts_its_files_to_a_loopback_server() {
    use crate::bench::{BenchArgs, DEFAULT_GROUP, bench_client, run_bench};

    let files = make_files(&[40_000, 3 * 65_536]);
    let server = Server::start(Script::default());
    let args = BenchArgs {
        port: server.port,
        login: None,
        files: files.files.iter().map(|file| file.path.clone()).collect(),
        lanes: 2,
        article_bytes: MIN_ARTICLE_BYTES,
        group: DEFAULT_GROUP.into(),
        check: false,
        nzb: Some(files.dir.join("bench.nzb")),
    };
    let client = bench_client(&args, &ANYWHERE).unwrap();
    let report = run_bench(&args, &ANYWHERE, &client, &crate::clock::SystemClock::new())
        .expect("the bench run completes");
    assert_eq!(report.files, 2);
    assert_eq!(report.bytes, 40_000 + 3 * 65_536);
    assert_eq!(report.articles, 4);
    assert!(report.bytes_posted > report.bytes);
    // At least one article was held, and never more than the buffer.
    assert!(report.buffer_high_water_bytes > 0);
    assert!(report.buffer_high_water_bytes <= crate::bench::BENCH_BUFFER_BYTES);
    let line = report.to_string();
    for key in [
        "files=2 ",
        "bytes=",
        "articles=4 ",
        "wall_seconds=",
        "bytes_posted=",
        "MiB_per_second=",
        "buffer_high_water_bytes=",
    ] {
        assert!(line.contains(key), "{line}");
    }
    let state = server.lock();
    assert_eq!(state.articles().len(), 4);
    assert!(
        !state
            .events
            .iter()
            .any(|event| matches!(event, Event::Stat { .. }))
    );
    let nzb = std::fs::read(files.dir.join("bench.nzb")).unwrap();
    assert_eq!(parse_nzb(&nzb).unwrap().files.len(), 2);
}

// The bench's run with checks: the article is checked once its delay has
// passed on the clock it is given.
#[test]
fn the_bench_checks_what_it_posts_when_asked() {
    use crate::bench::{BenchArgs, DEFAULT_GROUP, bench_client, run_bench};

    let files = make_files(&[50_000]);
    let server = Server::start(Script::default());
    let args = BenchArgs {
        port: server.port,
        login: None,
        files: vec![files.files[0].path.clone()],
        lanes: 1,
        article_bytes: MIN_ARTICLE_BYTES,
        group: DEFAULT_GROUP.into(),
        check: true,
        nzb: None,
    };
    let client = bench_client(&args, &ANYWHERE).unwrap();
    let clock = ManualClock::default();
    std::thread::scope(|scope| {
        let running = scope.spawn(|| run_bench(&args, &ANYWHERE, &client, &clock));
        // The lane goes back once the idle hold passes, before the check.
        drop(server.wait_until(|state| state.articles().len() == 1));
        pass_idle_hold(&clock, Duration::ZERO);
        clock.wait_for_waiter(DEFAULT_CHECK_DELAY);
        clock.advance_to(DEFAULT_CHECK_DELAY);
        let report = running.join().unwrap().expect("the bench run completes");
        assert_eq!(report.articles, 1);
    });
    let state = server.lock();
    let id = match &state.articles()[..] {
        [(_, _, id, _, true)] => id.clone(),
        other => panic!("one article is held: {other:?}"),
    };
    assert_eq!(state.stats(&id), vec![true]);
}

// The bench's arguments against a server that answers 480 until AUTHINFO,
// logging in with `password_in_file` written to a file of the test's own.
fn bench_login_args(files: &Files, password_in_file: &str) -> (Server, crate::bench::BenchArgs) {
    use crate::bench::{BenchArgs, BenchLogin, DEFAULT_GROUP};

    let server = Server::start(Script {
        login: Some(("bench-user".into(), "test-password-1".into())),
        ..Script::default()
    });
    let password_file = files.dir.join("password.txt");
    std::fs::write(&password_file, password_in_file).unwrap();
    let args = BenchArgs {
        port: server.port,
        login: Some(BenchLogin {
            username: "bench-user".into(),
            password_file,
        }),
        files: vec![files.files[0].path.clone()],
        lanes: 1,
        article_bytes: MIN_ARTICLE_BYTES,
        group: DEFAULT_GROUP.into(),
        check: false,
        nzb: None,
    };
    (server, args)
}

// A bench run against a server that answers 480 until AUTHINFO, logging in
// with `password_in_file`.
fn bench_with_login(
    files: &Files,
    password_in_file: &str,
) -> (
    Server,
    Result<crate::bench::BenchReport, crate::bench::BenchFault>,
) {
    use crate::bench::{bench_client, run_bench};

    let (server, args) = bench_login_args(files, password_in_file);
    let client = bench_client(&args, &ANYWHERE).unwrap();
    let result = run_bench(&args, &ANYWHERE, &client, &crate::clock::SystemClock::new());
    (server, result)
}

// The bench logs in with the password from its file, trailing newline
// trimmed, and posts.
#[test]
fn the_bench_logs_in_with_its_password_file_and_posts() {
    let files = make_files(&[50_000]);
    let (server, result) = bench_with_login(&files, "test-password-1\n");
    let report = result.expect("the bench run completes");
    assert_eq!(report.articles, 1);
    let state = server.lock();
    assert_eq!(state.logins, vec![true]);
    assert_eq!(state.articles().len(), 1);
}

// A wrong password, refused again once tried after the quiet time, stops
// the run as a refused account, and the error does not carry the password.
#[test]
fn the_bench_with_a_wrong_password_stops_for_credentials_without_showing_it() {
    use crate::bench::{bench_client, run_bench};

    let files = make_files(&[50_000]);
    let (server, args) = bench_login_args(&files, "wrong-password-2\n");
    let client = bench_client(&args, &ANYWHERE).unwrap();
    let clock = ManualClock::default();
    let quiet = weaver_nntp::plan_timing::timing().login_refusal_cooldown;
    let result = std::thread::scope(|scope| {
        let running = scope.spawn(|| run_bench(&args, &ANYWHERE, &client, &clock));
        clock.wait_for_waiter(quiet);
        // The pool's own wait after the refused login runs on real time.
        client.lapse_login_refusal_for_test(ServerId(0));
        clock.advance_to(quiet);
        running.join().unwrap()
    });
    let error = result.expect_err("the login is refused").to_string();
    assert!(
        error.contains(&ServerRefusal::Account.to_string()),
        "{error}"
    );
    assert!(!error.contains("wrong-password-2"), "{error}");
    let state = server.lock();
    assert_eq!(state.logins, vec![false, false]);
    assert!(state.articles().is_empty());
}

// A posting buffer that fits two articles, with four lanes asked: two
// posting workers run, so at most two connections are ever opened, the
// buffer is never passed, and the job completes.
#[test]
fn lanes_past_the_posting_buffer_are_not_started_and_the_job_completes() {
    let files = make_files(&[40_000, 3 * 65_536, 2 * 65_536 + 7]);
    let mut harness = Harness::new(Script::default(), 4);
    let job = job(&files, 4);
    let article =
        article_reservation_bytes(job.article_bytes, job.line_length, longest_name(&job)).unwrap();
    harness.buffer = PostingBuffer::new(2 * article);
    let posted = harness.run(&job).expect("the job is delivered");
    assert_eq!(posted.files.len(), 3);
    assert!(harness.server.lock().connections <= 2);
    assert!(harness.buffer.high_water() > 0);
    assert!(harness.buffer.high_water() <= 2 * article);
    assert_eq!(harness.buffer.in_use(), 0);
}

// The largest line length an article takes is the largest the article
// bound allows.
#[test]
fn an_article_takes_line_lengths_up_to_the_article_bound_only() {
    let reserve = |line| article_reservation_bytes(DEFAULT_ARTICLE_BYTES, line, 64);
    assert!(reserve(MAX_LINE_LENGTH).is_ok());
    assert!(matches!(
        reserve(MAX_LINE_LENGTH + 1),
        Err(PostJobError::LineLength(length)) if length == MAX_LINE_LENGTH + 1
    ));
    assert!(matches!(
        reserve(MIN_LINE_LENGTH - 1),
        Err(PostJobError::LineLength(_))
    ));
}

// Cancel while a thread waits in the posting route's line: the wait ends,
// the job ends cancelled, and nothing is dialled.
#[test]
fn cancel_ends_a_wait_in_the_posting_routes_line() {
    let runtime = runtime();
    let files = make_files(&[50_000]);
    let server = Server::start(Script::default());
    let (download, _) = scripted_route(&runtime, vec![1]);
    let (post, post_route) = scripted_route(&runtime, vec![1]);
    post_route.full.store(true, Ordering::SeqCst);
    let client = pool_client(server.port, 2, download, Some(post));
    let harness = Harness::with(server, client);
    let job = job(&files, 2);
    let mut waiting = harness
        .client
        .pool()
        .route_line_waiting(ServerId(0), RouteRole::Post);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        runtime
            .block_on(waiting.wait_for(|waiting| *waiting >= 1))
            .unwrap();
        let dials = post_route.dials();
        harness.cancel.cancel();
        let result = running.join().unwrap();
        assert!(matches!(result, Err(PostJobError::Cancelled)), "{result:?}");
        assert_eq!(post_route.dials(), dials, "nothing is dialled");
    });
    assert_eq!(harness.server.lock().connections, 0);
}

// Cancel while every thread waits for a check that is not yet due: the job
// ends cancelled, and the clock never moves.
#[test]
fn cancel_ends_a_wait_for_a_check_not_yet_due() {
    let files = make_files(&[50_000]);
    let harness = Harness::new(Script::default(), 2);
    let mut job = job(&files, 2);
    job.check_delay = Duration::from_secs(5);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        harness.clock.wait_for_waiter(job.check_delay);
        harness.cancel.cancel();
        let result = running.join().unwrap();
        assert!(matches!(result, Err(PostJobError::Cancelled)), "{result:?}");
    });
    assert_eq!(harness.clock.now(), Duration::ZERO);
    assert_eq!(harness.server.lock().articles().len(), 1);
}

// Every article is taken and its checks are a minute off: each lane is given
// back once the idle hold passes, no lane is held on the server while the
// checks wait, and the checks then go out on a lane dialled for them.
#[test]
fn lanes_go_back_after_the_idle_hold_while_checks_wait() {
    let files = make_files(&[50_000, 50_000]);
    let harness = Harness::new(Script::default(), 2);
    let mut job = job(&files, 2);
    let delay = Duration::from_secs(60);
    job.check_delay = delay;
    let lanes = harness.dial_log();
    let held = || harness.client.pool().post_lanes_held(ServerId(0));
    let posted = std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run_on(&job, &lanes));
        drop(
            harness
                .server
                .wait_until(|state| state.articles().len() == 2),
        );
        // Both workers wait: one with a lane on its idle hold, or none on
        // the checks.
        harness.clock.wait_for_waiting(|waiting| {
            waiting
                .iter()
                .filter(|&&at| at == IDLE_LANE_HOLD || at == delay)
                .count()
                == 2
        });
        assert!(held() >= 1, "a lane is kept through the idle hold");
        assert!(lanes.given_back().is_empty());
        harness.clock.advance_to(IDLE_LANE_HOLD);
        harness
            .clock
            .wait_for_waiting(|waiting| waiting.iter().filter(|&&at| at == delay).count() == 2);
        assert_eq!(held(), 0, "no lane is held while the checks wait");
        assert_eq!(lanes.given_back().len(), lanes.dials().len());
        assert!(lanes.given_back().iter().all(|&at| at == IDLE_LANE_HOLD));
        assert!(lanes.dials().iter().all(|&at| at == Duration::ZERO));
        assert!(
            !harness
                .server
                .lock()
                .events
                .iter()
                .any(|event| matches!(event, Event::Stat { .. }))
        );
        harness.clock.advance_to(delay);
        running.join().unwrap()
    })
    .expect("the job is delivered");
    assert_eq!(lanes.dials().last(), Some(&delay), "the checks dial a lane");
    let state = harness.server.lock();
    for id in nzb_ids(&posted).iter().flatten() {
        assert_eq!(state.stats(id), vec![true]);
    }
    assert_eq!(state.articles().len(), 2);
}

// Checks that come due within the idle hold go out on the lane that posted:
// nothing is given back and nothing more is dialled until the job ends.
#[test]
fn work_within_the_idle_hold_keeps_the_lane() {
    let files = make_files(&[50_000]);
    let harness = Harness::new(Script::default(), 1);
    let mut job = job(&files, 1);
    let delay = Duration::from_secs(1);
    assert!(delay < IDLE_LANE_HOLD);
    job.check_delay = delay;
    let lanes = harness.dial_log();
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run_on(&job, &lanes));
        drop(
            harness
                .server
                .wait_until(|state| state.articles().len() == 1),
        );
        harness.clock.wait_for_waiter(delay);
        assert!(lanes.given_back().is_empty());
        harness.clock.advance_to(delay);
        running.join().unwrap().expect("the job is delivered");
    });
    assert_eq!(lanes.dials(), secs(&[0]));
    assert_eq!(lanes.given_back(), vec![delay], "only at the job's end");
    assert_eq!(harness.server.lock().connections, 1);
}

// A cancel while the only worker waits for its checks with no lane: the job
// ends cancelled, nothing more is dialled, posted or checked.
#[test]
fn cancel_ends_a_wait_for_checks_with_no_lane() {
    let files = make_files(&[50_000]);
    let harness = Harness::new(Script::default(), 1);
    let mut job = job(&files, 1);
    job.check_delay = Duration::from_secs(60);
    let lanes = harness.dial_log();
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run_on(&job, &lanes));
        drop(
            harness
                .server
                .wait_until(|state| state.articles().len() == 1),
        );
        pass_idle_hold(&harness.clock, Duration::ZERO);
        harness.clock.wait_for_waiter(job.check_delay);
        assert_eq!(harness.client.pool().post_lanes_held(ServerId(0)), 0);
        harness.cancel.cancel();
        let result = running.join().unwrap();
        assert!(matches!(result, Err(PostJobError::Cancelled)), "{result:?}");
    });
    assert_eq!(lanes.dials(), secs(&[0]));
    assert_eq!(lanes.given_back(), vec![IDLE_LANE_HOLD]);
    let state = harness.server.lock();
    assert_eq!(state.offers(), 1);
    assert_eq!(state.stats_asked, 0);
}

// A server that hangs up on every STAT: the check is taken again on a new
// lane after each backoff, and spends none of the resends, so the part never
// fails; only the cancel ends the job.
#[test]
fn a_check_whose_connection_is_lost_every_time_backs_off_and_never_fails() {
    let files = make_files(&[50_000]);
    let harness = Harness::new(
        Script {
            close_on_stat: true,
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.limits.resends = 0;
    let lanes = harness.dial_log();
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run_on(&job, &lanes));
        for at in secs(&[1, 3]) {
            harness.clock.wait_for_waiter(at);
            harness.clock.advance_to(at);
        }
        harness.clock.wait_for_waiter(Duration::from_secs(7));
        harness.cancel.cancel();
        assert!(matches!(
            running.join().unwrap(),
            Err(PostJobError::Cancelled)
        ));
    });
    assert_eq!(lanes.dials(), secs(&[0, 1, 3]));
    let state = harness.server.lock();
    assert_eq!(state.stats_refused, 3, "the first check and two more");
    assert_eq!(state.articles().len(), 1, "the article is not posted again");
}

// Five connections in a row lost before the article, then one that takes
// it: the job posts, and none of the five spent a resend.
#[test]
fn connections_lost_before_the_article_spend_none_of_its_resends() {
    let files = make_files(&[50_000]);
    let harness = Harness::new(
        Script {
            hang_offers: (1..=5).collect(),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.limits.resends = 0;
    let lanes = harness.dial_log();
    let posted = std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run_on(&job, &lanes));
        for at in secs(&[1, 3, 7, 15, 31]) {
            harness.clock.wait_for_waiter(at);
            harness.clock.advance_to(at);
        }
        running.join().unwrap()
    })
    .expect("the job is delivered");

    let id = message_id(&job, 0, 0, 0);
    assert_eq!(nzb_ids(&posted)[0][0], id);
    let state = harness.server.lock();
    assert_eq!(state.offers(), 6);
    assert_eq!(state.articles().len(), 1);
    assert_eq!(harness.progress.failures.load(Ordering::SeqCst), 5);
    assert_eq!(harness.progress.reposts.load(Ordering::SeqCst), 0);
}

// Each connection fault in a row doubles the wait before the server's next
// new lane, from one second up to a minute.
#[test]
fn redials_after_connection_faults_double_up_to_a_minute() {
    let files = make_files(&[50_000]);
    let harness = Harness::new(
        Script {
            hang_offers: (1..=8).collect(),
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
    let lanes = harness.dial_log();
    let posted = std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run_on(&job, &lanes));
        for at in secs(&[1, 3, 7, 15, 31, 63, 123, 183]) {
            harness.clock.wait_for_waiter(at);
            harness.clock.advance_to(at);
        }
        running.join().unwrap()
    });
    posted.expect("the job is delivered");
    assert_eq!(lanes.dials(), secs(&[0, 1, 3, 7, 15, 31, 63, 123, 183]));
    assert_eq!(harness.server.lock().offers(), 9);
}

// An article the server takes ends its backoff: the next fault waits one
// second again, not the doubled wait.
#[test]
fn an_accepted_article_resets_the_redial_wait() {
    let files = make_files(&[3 * 65_536]);
    let harness = Harness::new(
        Script {
            // The first part's first two offers, then the second part's
            // first, on the lane the first part went out on.
            hang_offers: HashSet::from([1, 2, 4]),
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
    let lanes = harness.dial_log();
    let posted = std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run_on(&job, &lanes));
        for at in secs(&[1, 3, 4]) {
            harness.clock.wait_for_waiter(at);
            harness.clock.advance_to(at);
        }
        running.join().unwrap()
    });
    posted.expect("the job is delivered");
    assert_eq!(lanes.dials(), secs(&[0, 1, 3, 4]));
    assert_eq!(harness.server.lock().articles().len(), 3);
}

// A cancel while the only thread waits out a backoff ends the job at once:
// the clock never moves and nothing more is dialled.
#[test]
fn cancel_ends_a_backoff_wait() {
    let files = make_files(&[50_000]);
    let harness = Harness::new(
        Script {
            hang_offers: HashSet::from([1]),
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
    let lanes = harness.dial_log();
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run_on(&job, &lanes));
        harness.clock.wait_for_waiter(REDIAL_FIRST);
        harness.cancel.cancel();
        assert!(matches!(
            running.join().unwrap(),
            Err(PostJobError::Cancelled)
        ));
    });
    assert_eq!(harness.clock.now(), Duration::ZERO);
    assert_eq!(lanes.dials(), secs(&[0]));
    assert_eq!(harness.server.lock().offers(), 1);
}

// A server turning the POST away before the article (400) says nothing of
// the article: past the resends it is still not charged, and the server's
// new lanes back off 1 s, then 2 s, until it takes the article.
#[test]
fn a_refusal_before_the_article_is_not_charged_and_backs_the_server_off() {
    let files = make_files(&[50_000]);
    let harness = Harness::new(
        Script {
            unavailable_offers: HashSet::from([1, 2, 3]),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.limits.resends = 2;
    let lanes = harness.dial_log();
    let result = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    });
    result.expect("the part is posted once the server takes it");
    let state = harness.server.lock();
    assert_eq!(state.offers(), 4);
    assert_eq!(state.articles().len(), 1);
    assert_eq!(lanes.dials(), secs(&[0, 1, 3, 7]));
    assert_eq!(lanes.discards(), 3);
}

// Six refusals for want of room before the article (502 naming a
// connection limit) never fail the part: none counts against it, and each
// backs the server off, 1, 2, 4, 8, 16 and 32 s.
#[test]
fn six_connection_limit_refusals_before_the_article_do_not_fail_the_part() {
    let files = make_files(&[50_000]);
    let harness = Harness::new(
        Script {
            limit_offers: (1..=6).collect(),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.limits.resends = 0;
    let lanes = harness.dial_log();
    let result = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    });
    result.expect("the part is posted");
    let state = harness.server.lock();
    assert_eq!(state.offers(), 7);
    assert_eq!(state.articles().len(), 1);
    assert_eq!(lanes.dials(), dials_after_faults(7));
    assert_eq!(harness.progress.parts_delivered.load(Ordering::SeqCst), 1);
}

// Body bytes the server reads before it hangs up in `hang_body`: past the
// first chunk's encoding, so the lane took a write of the body. An article
// of `MAX_ARTICLE_BYTES` is far larger than this and what the sockets
// between can hold, so it is never sent whole.
const HANG_IN_BODY: usize = 80_000;

// The instants a lane is dialled when every one of `faults` dials in a row,
// the first at zero, ends in a connection fault, with each fault a second or
// more after the last.
fn dials_after_faults(faults: u32) -> Vec<Duration> {
    let mut at = Duration::ZERO;
    let mut dials = vec![at];
    for fault in 1..faults {
        at += redial_delay(fault);
        dials.push(at);
    }
    dials
}

// A server that refuses the article part way through its body and hangs up:
// the sends are lost as any cut off are, and as many, and the job ends with
// what the server said. Windows may discard that with the connection.
#[cfg(not(windows))]
#[test]
fn an_article_refused_while_it_is_sent_fails_with_the_servers_words() {
    let files = make_files(&[MAX_ARTICLE_BYTES as usize]);
    let harness = Harness::new(
        Script {
            hang_body: Some((key(&files.files[0].name, 1), HANG_IN_BODY, u32::MAX)),
            hang_body_reply: "400 service going down",
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.article_bytes = MAX_ARTICLE_BYTES;
    let result = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run(&job);
            harness.clock.finish();
            result
        });
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    });
    match result {
        Err(PostJobError::PartFailed {
            why: PartFailure::ServerErrors(error),
            at: Some(at),
            ..
        }) => {
            assert_eq!(error.to_string(), "400 service going down");
            assert_eq!(at.reply, Some((400, "service going down".to_string())));
            let ids = LOST_SEND_REPOSTS + 1;
            assert_eq!(
                (at.sends, at.ids),
                (Some(LOST_SENDS_PER_ID * ids), Some(ids))
            );
        }
        other => panic!("the part fails with the server's reply: {other:?}"),
    }
}

// An article whose connection is lost part way through its body goes again
// under its id, under a new id after every `LOST_SENDS_PER_ID` losses, and
// fails after `LOST_SEND_REPOSTS` new ids have had as many. The job's other
// article is posted.
#[test]
fn an_article_whose_body_is_cut_off_again_and_again_goes_out_under_new_ids_then_fails() {
    let files = make_files(&[50_000, MAX_ARTICLE_BYTES as usize]);
    let name = files.files[1].name.clone();
    let harness = Harness::new(
        Script {
            hang_body: Some((key(&name, 1), HANG_IN_BODY, u32::MAX)),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.article_bytes = MAX_ARTICLE_BYTES;
    let lanes = harness.dial_log();
    let result = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    });
    match result {
        Err(PostJobError::PartFailed {
            name: failed,
            part,
            why: PartFailure::ConnectionDrops(_),
            ..
        }) => {
            assert_eq!(failed, name);
            assert_eq!(part, 1);
        }
        other => panic!("the part fails on its lost connections: {other:?}"),
    }
    let drops = LOST_SENDS_PER_ID * (LOST_SEND_REPOSTS + 1);
    let state = harness.server.lock();
    let cut: Vec<String> = state
        .events
        .iter()
        .filter_map(|event| match event {
            Event::HungUpInBody { id } => Some(id.clone()),
            _ => None,
        })
        .collect();
    let expected: Vec<String> = (0..=LOST_SEND_REPOSTS)
        .flat_map(|attempt| {
            std::iter::repeat_n(message_id(&job, 1, 0, attempt), LOST_SENDS_PER_ID as usize)
        })
        .collect();
    assert_eq!(cut, expected, "five losses under each of four ids");
    assert_eq!(cut.len(), drops as usize);
    let other = message_id(&job, 0, 0, 0);
    let articles = state.articles();
    assert_eq!(articles.len(), 1);
    assert_eq!(articles[0].2, other);
    assert!(articles[0].4, "the other article is held");
    assert_eq!(
        harness.progress.reposts.load(Ordering::SeqCst),
        u64::from(LOST_SEND_REPOSTS)
    );
    // A new lane after each lost send: for the resend when the cut is seen
    // while the body is written, for the check first when it is seen only
    // at the reply. Which one depends on when the hang-up reaches the
    // client, and with it whether the server backs off and when each lane
    // is dialled, so the last cut asks for a lane only when it was checked;
    // that lane is given back when the part fails. Each lost send drops its
    // lane, and none goes back for idling: the part is always on its way
    // again.
    let last_cut = state
        .events
        .iter()
        .rposition(|event| matches!(event, Event::HungUpInBody { .. }))
        .unwrap();
    let checked_last = state.events[last_cut..].iter().any(
        |event| matches!(event, Event::Stat { id, .. } if *id == expected[expected.len() - 1]),
    );
    let dials = lanes.dials();
    assert_eq!(dials.len(), drops as usize + usize::from(checked_last));
    assert_eq!(dials[0], Duration::ZERO);
    assert_eq!(lanes.discards(), drops as usize);
    let given_back = if checked_last {
        vec![dials[dials.len() - 1]]
    } else {
        Vec::new()
    };
    assert_eq!(lanes.given_back(), given_back);
}

// Sends lost under one id count together whatever lost them: two replies
// lost and found missing, then three bodies cut, and the article goes out
// under its next id; there five more cuts, and so on until it fails.
#[test]
fn lost_replies_and_cut_bodies_under_one_id_count_together() {
    let files = make_files(&[MAX_ARTICLE_BYTES as usize]);
    let name = files.files[0].name.clone();
    let lost_replies = 2;
    let harness = Harness::new(
        Script {
            lose_reply: Some((key(&name, 1), lost_replies)),
            hang_body: Some((key(&name, 1), HANG_IN_BODY, u32::MAX)),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.article_bytes = MAX_ARTICLE_BYTES;
    // Resends after a server answer stay out of it: none are allowed.
    job.limits.resends = 0;
    let result = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run(&job);
            harness.clock.finish();
            result
        });
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    });
    assert!(
        matches!(
            result,
            Err(PostJobError::PartFailed {
                part: 1,
                why: PartFailure::ConnectionDrops(_),
                ..
            })
        ),
        "{result:?}"
    );
    let state = harness.server.lock();
    let sends: Vec<String> = state
        .events
        .iter()
        .filter_map(|event| match event {
            Event::LostReply { id } | Event::HungUpInBody { id } => Some(id.clone()),
            _ => None,
        })
        .collect();
    let expected: Vec<String> = (0..=LOST_SEND_REPOSTS)
        .flat_map(|attempt| {
            std::iter::repeat_n(message_id(&job, 0, 0, attempt), LOST_SENDS_PER_ID as usize)
        })
        .collect();
    assert_eq!(sends, expected, "five lost sends under each of four ids");
    let first = message_id(&job, 0, 0, 0);
    let lost: Vec<Event> = state
        .events
        .iter()
        .filter(|event| matches!(event, Event::LostReply { .. }))
        .cloned()
        .collect();
    assert_eq!(
        lost,
        vec![Event::LostReply { id: first }; lost_replies as usize],
        "both lost replies fall under the first id"
    );
    assert!(state.articles().is_empty());
    assert_eq!(
        harness.progress.reposts.load(Ordering::SeqCst),
        u64::from(LOST_SEND_REPOSTS)
    );
}

// Two lost replies, each checked and found absent, and three cut bodies
// under one id add up to `LOST_SENDS_PER_ID`: the article stops there and
// goes out under its next id, where it is posted.
#[test]
fn lost_replies_and_cut_bodies_add_up_to_a_new_id() {
    let files = make_files(&[MAX_ARTICLE_BYTES as usize]);
    let name = files.files[0].name.clone();
    let lost_replies = 2;
    let cut_bodies = LOST_SENDS_PER_ID - lost_replies;
    let harness = Harness::new(
        Script {
            lose_reply: Some((key(&name, 1), lost_replies)),
            hang_body: Some((key(&name, 1), HANG_IN_BODY, cut_bodies)),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.article_bytes = MAX_ARTICLE_BYTES;
    // Resends after a server answer stay out of it: none are allowed.
    job.limits.resends = 0;
    let result = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run(&job);
            harness.clock.finish();
            result
        });
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    });
    assert!(result.is_ok(), "{result:?}");
    let first = message_id(&job, 0, 0, 0);
    let next = message_id(&job, 0, 0, 1);
    let state = harness.server.lock();
    let sends: Vec<Event> = state
        .events
        .iter()
        .filter(|event| matches!(event, Event::LostReply { .. } | Event::HungUpInBody { .. }))
        .cloned()
        .collect();
    let expected: Vec<Event> = std::iter::repeat_n(
        Event::LostReply { id: first.clone() },
        lost_replies as usize,
    )
    .chain(std::iter::repeat_n(
        Event::HungUpInBody { id: first.clone() },
        cut_bodies as usize,
    ))
    .collect();
    assert_eq!(sends, expected, "both causes count under the first id");
    // Each lost reply was checked, and the server answered that the
    // article was absent; no check ever found it.
    let stats = state.stats(&first);
    assert!(stats.len() >= lost_replies as usize, "{stats:?}");
    assert!(stats.iter().all(|found| !found), "{stats:?}");
    let articles = state.articles();
    assert_eq!(articles.len(), 1);
    assert_eq!(articles[0].2, next, "posted under its next id");
    assert_eq!(harness.progress.reposts.load(Ordering::SeqCst), 1);
}

// Connections lost before any of the body, more often than lost bodies may
// be, spend nothing: the article goes out under its first id.
#[test]
fn connections_lost_before_the_body_never_count_against_the_article() {
    let files = make_files(&[50_000]);
    let lost = LOST_SENDS_PER_ID * (LOST_SEND_REPOSTS + 1) + 5;
    let harness = Harness::new(
        Script {
            hang_offers: (1..=lost as usize).collect(),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.limits.resends = 0;
    let lanes = harness.dial_log();
    let posted = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    })
    .expect("the job is delivered");

    let id = message_id(&job, 0, 0, 0);
    assert_eq!(nzb_ids(&posted)[0][0], id);
    let state = harness.server.lock();
    assert_eq!(state.offers(), lost as usize + 1);
    assert_eq!(state.articles().len(), 1);
    assert_eq!(harness.progress.reposts.load(Ordering::SeqCst), 0);
    assert_eq!(lanes.dials(), dials_after_faults(lost + 1));
}

// Four lanes lost at the same instant count as one fault: the server's next
// lanes wait one second, not the eight four faults would make.
#[test]
fn lanes_lost_in_the_same_second_move_the_wait_once() {
    let files = make_files(&[5 * 65_536]);
    let harness = Harness::new(
        Script {
            gate_hang_offers: (1..=4).collect(),
            ..Script::default()
        },
        4,
    );
    let job = job(&files, 4);
    let lanes = harness.dial_log();
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        drop(harness.server.wait_until(|state| {
            state
                .events
                .iter()
                .filter(|event| **event == Event::Held)
                .count()
                == 4
        }));
        harness.server.open_gate();
        // Every lane waits out the server's backoff from the same instant.
        // The clock then stays there: a lane's idle hold never passes, so
        // every later lane comes from the backoff's end.
        assert_eq!(harness.clock.wait_for_waiters(4), [REDIAL_FIRST; 4]);
        harness.clock.advance_to(REDIAL_FIRST);
        running.join().unwrap().expect("the job is delivered");
    });
    // Four lanes at once, each lost; how many of the five articles' lanes
    // are dialled after the wait depends on how soon an open lane is free
    // to take the next.
    let dials = lanes.dials();
    let first = dials.iter().take_while(|&&at| at == Duration::ZERO).count();
    assert_eq!(first, 4, "{dials:?}");
    assert!(dials.len() > first);
    assert!(
        dials[first..].iter().all(|&at| at == REDIAL_FIRST),
        "every later dial after one second: {dials:?}"
    );
    let state = harness.server.lock();
    assert_eq!(state.offers(), 9);
    assert_eq!(state.articles().len(), 5);
}

// A server that has taken nothing for five minutes since its first fault
// holds the job as unreachable while its lanes keep redialling a minute
// apart; before that, the job is held as backing off. The article it then
// takes ends the unreachable hold: a fault right after it waits a second,
// held as backing off again.
#[test]
fn a_server_unreachable_for_five_minutes_holds_the_job_until_it_takes_an_article() {
    let files = make_files(&[2 * 65_536]);
    // Eleven offers lost take the waits past five minutes; the twelfth is
    // taken, and the next, the second part's first, is lost.
    let mut lost: HashSet<usize> = (1..=11).collect();
    lost.insert(13);
    let harness = Harness::new(
        Script {
            hang_offers: lost,
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
    let lanes = harness.dial_log();
    let after_taken = Duration::from_secs(364);
    // The job's hold while each wait runs, by the time the wait ends.
    let reads = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        let mut reads = Vec::new();
        while let Some(at) = harness.clock.wait_quiet(threads(&job)) {
            reads.push((at, harness.progress.holds.current().map(|hold| hold.code)));
            harness.clock.advance_to(at);
        }
        running.join().unwrap().expect("the job is delivered");
        reads
    });
    assert!(!reads.is_empty());
    for (at, code) in reads {
        let expected = if at <= UNREACHABLE_AFTER || at == after_taken {
            PostHoldCode::ServerBackingOff
        } else {
            PostHoldCode::ServerUnreachable
        };
        assert_eq!(code, Some(expected), "the wait ending at {at:?}");
    }
    assert_eq!(
        lanes.dials(),
        secs(&[0, 1, 3, 7, 15, 31, 63, 123, 183, 243, 303, 363, 364])
    );
    assert_eq!(harness.progress.holds.current(), None);
    assert_eq!(harness.server.lock().articles().len(), 2);
}

// A job that saves records the new id a run of lost sends gives a part,
// past the ids rejections and misses alone would allow. The resume state
// holding it decodes, and a run from it posts the part under that id. The
// sends are lost replies the check before each resend does not find: the
// server hangs up on each article after reading it whole, so the client
// meets every loss at the same place and no lane waits on the clock.
#[test]
fn a_state_saved_after_a_new_id_for_lost_sends_decodes_and_the_job_goes_on() {
    let files = make_files(&[50_000]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            lose_reply: Some((key(&name, 1), LOST_SENDS_PER_ID)),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.limits.rejected_reposts = 0;
    job.limits.missing_reposts = 0;
    let saved: Mutex<Option<PostCheckpoint>> = Mutex::new(None);
    let sink = |checkpoint: PostCheckpoint| {
        if !checkpoint.files[0].exceptions.is_empty() {
            *saved.lock().unwrap() = Some(checkpoint);
            harness.cancel.cancel();
        }
        Ok(())
    };
    let lanes = harness.dial_log();
    // Each lost reply backs the server off before the check; the new id is
    // held until a save has seen it, so its save is due at once. The clock
    // moves while every thread, the save thread's included, waits on it.
    let result = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = post_files_resumable(
                on_disk(&job),
                &lanes,
                &harness.clock,
                &harness.buffer,
                &harness.progress,
                &harness.cancel,
                PostResume {
                    sink: Some(&sink),
                    ..PostResume::NONE
                },
            );
            harness.clock.finish();
            result
        });
        harness.clock.run_quiet(threads(&job) + 1);
        running.join().unwrap()
    });
    assert!(matches!(result, Err(PostJobError::Cancelled)), "{result:?}");
    let saved = saved.into_inner().unwrap().expect("the new id was saved");
    assert_eq!(
        saved.files[0].exceptions,
        [PartException {
            part: 0,
            attempt: 1,
            server_id: None
        }]
    );
    let first = message_id(&job, 0, 0, 0);
    let state = harness.server.lock();
    let lost: Vec<String> = state
        .events
        .iter()
        .filter_map(|event| match event {
            Event::LostReply { id } => Some(id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(lost, vec![first.clone(); LOST_SENDS_PER_ID as usize]);
    assert_eq!(state.stats(&first), vec![false; LOST_SENDS_PER_ID as usize]);
    assert!(state.articles().is_empty());
    drop(state);
    // The first lane, and one for the check after each lost reply, each
    // once the backoff it began has passed.
    assert_eq!(lanes.dials(), dials_after_faults(LOST_SENDS_PER_ID + 1));

    let mut plan = crate::resume::tests::plan();
    plan.settings.limits = job.limits;
    let prior =
        PostCheckpoint::decode(&saved.encode().unwrap(), &plan).expect("the checkpoint decodes");

    let again = Harness::new(Script::default(), 1);
    let posted = post_files_resumable(
        on_disk(&job),
        &PoolLanes::new(&again.client, ServerId(0)),
        &again.clock,
        &again.buffer,
        &again.progress,
        &again.cancel,
        PostResume {
            prior: Some(&prior),
            ..PostResume::NONE
        },
    )
    .expect("the job is delivered");
    let id = message_id(&job, 0, 0, 1);
    assert_eq!(nzb_ids(&posted)[0][0], id);
    let articles = again.server.lock().articles();
    assert_eq!(articles.len(), 1);
    assert_eq!(articles[0].2, id);
}

// Cancel while an article is sent: the article finishes and is counted, and
// nothing new starts.
#[test]
fn cancel_lets_the_article_in_flight_finish_and_starts_nothing_new() {
    let files = make_files(&[3 * 65_536]);
    let harness = Harness::new(
        Script {
            gate_reply: Some(1),
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        drop(
            harness
                .server
                .wait_until(|state| state.position(&Event::Held).is_some()),
        );
        harness.cancel.cancel();
        harness.server.open_gate();
        assert!(matches!(
            running.join().unwrap(),
            Err(PostJobError::Cancelled)
        ));
    });
    let state = harness.server.lock();
    assert_eq!(state.offers(), 1);
    assert_eq!(state.articles().len(), 1);
    assert_eq!(harness.progress.parts_posted.load(Ordering::SeqCst), 1);
    assert!(harness.progress.bytes_posted.load(Ordering::SeqCst) > 0);
}

// The sink writes on a thread of its own: while it saves, the job's only
// lane goes on posting. The save for deliveries comes due while the second
// article's reply is held; the sink returns only once a third article has
// arrived, which a lane busy saving could never send.
#[test]
fn a_save_does_not_hold_the_lane() {
    let files = make_files(&[4 * 65_536]);
    let harness = Harness::new(
        Script {
            gate_reply: Some(2),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.check = false;
    let interval = Duration::from_secs(10);
    let calls = AtomicUsize::new(0);
    let (entered, saving) = std::sync::mpsc::channel::<()>();
    let entered = Mutex::new(entered);
    let sink = |_checkpoint: PostCheckpoint| {
        // The first save moves the mark past every part; the second is the
        // save for deliveries.
        if calls.fetch_add(1, Ordering::SeqCst) == 1 {
            entered.lock().unwrap().send(()).unwrap();
            drop(harness.server.wait_until(|state| state.articles >= 3));
        }
        Ok(())
    };
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    std::thread::scope(|scope| {
        let run = scope.spawn(|| {
            post_files_resumable(
                on_disk(&job),
                &lanes,
                &harness.clock,
                &harness.buffer,
                &harness.progress,
                &harness.cancel,
                PostResume {
                    sink: Some(&sink),
                    window: 64,
                    interval,
                    ..PostResume::NONE
                },
            )
        });
        drop(
            harness
                .server
                .wait_until(|state| state.events.contains(&Event::Held)),
        );
        harness.clock.advance_to(interval);
        saving.recv().unwrap();
        harness.server.open_gate();
        run.join().unwrap().expect("the job is delivered");
    });
    assert!(calls.load(Ordering::SeqCst) >= 2);
}

// A job that saves offers no part past the mark its sink last saw, and
// posts a part under a new id only once its sink has seen that id. A
// missing part is reposted under its next id, and the checkpoint holding
// that try was saved while the new id had not gone out.
#[test]
fn a_saving_job_offers_within_its_mark_and_saves_a_new_id_before_posting_it() {
    let files = make_files(&[6 * 65_536, 3 * 65_536]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            hide_first: HashSet::from([key(&name, 2)]),
            ..Script::default()
        },
        2,
    );
    let mut job = job(&files, 2);
    job.limits.check_tries = 1;
    let next = message_id(&job, 0, 1, 1);
    // Each checkpoint, with the parts offered when it was saved.
    let saves: Mutex<Vec<(PostCheckpoint, usize, bool)>> = Mutex::new(Vec::new());
    let sink = |checkpoint: PostCheckpoint| {
        let state = harness.server.lock();
        let sent_next = state.articles().iter().any(|(_, _, id, _, _)| *id == next);
        let offered = state.offers();
        drop(state);
        saves.lock().unwrap().push((checkpoint, offered, sent_next));
        Ok(())
    };
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let posted = post_files_resumable(
        on_disk(&job),
        &lanes,
        &harness.clock,
        &harness.buffer,
        &harness.progress,
        &harness.cancel,
        PostResume {
            sink: Some(&sink),
            window: 2,
            ..PostResume::NONE
        },
    )
    .expect("the job is delivered");
    assert_eq!(nzb_ids(&posted)[0][1], next);

    let saves = saves.into_inner().unwrap();
    // The mark never moves back, and no offer passes the mark saved before
    // it (one more for the repost).
    assert!(saves.len() >= 2, "{} saves", saves.len());
    // One pipeline worker ships the files in order, so its mark is the
    // sum of the files' marks.
    let mark = |checkpoint: &PostCheckpoint| -> u64 {
        checkpoint
            .files
            .iter()
            .map(|file| u64::from(file.mark))
            .sum()
    };
    for pair in saves.windows(2) {
        let (later, offered, _) = &pair[1];
        assert!(
            *offered as u64 <= mark(&pair[0].0) + 1,
            "{offered} offers, mark {}",
            mark(&pair[0].0)
        );
        assert!(mark(later) >= mark(&pair[0].0));
    }
    let (saved, _, sent_next) = saves
        .iter()
        .find(|(checkpoint, _, _)| !checkpoint.files[0].exceptions.is_empty())
        .expect("the new try was saved");
    assert!(!sent_next, "saved before it went out");
    assert_eq!(
        saved.files[0].exceptions,
        [PartException {
            part: 1,
            attempt: 1,
            server_id: None
        }]
    );
}

// A save the sink fails is not counted as made: the mark does not move, so
// nothing is offered, and the save is tried again an interval later. The
// third failure in a row stops the job.
#[test]
fn failed_saves_move_nothing_and_three_in_a_row_stop_the_job() {
    let files = make_files(&[4 * 65_536]);
    let harness = Harness::new(Script::default(), 1);
    let mut job = job(&files, 1);
    job.check = false;
    let interval = Duration::from_secs(10);
    let calls = AtomicUsize::new(0);
    let sink = |_checkpoint: PostCheckpoint| {
        calls.fetch_add(1, Ordering::SeqCst);
        Err(SaveFault::Write)
    };
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    std::thread::scope(|scope| {
        let run = scope.spawn(|| {
            post_files_resumable(
                on_disk(&job),
                &lanes,
                &harness.clock,
                &harness.buffer,
                &harness.progress,
                &harness.cancel,
                PostResume {
                    sink: Some(&sink),
                    window: 64,
                    interval,
                    ..PostResume::NONE
                },
            )
        });
        for tries in 1..MAX_SAVE_FAILURES {
            let next = interval * tries;
            harness.clock.wait_for_waiter(next);
            assert_eq!(calls.load(Ordering::SeqCst), tries as usize);
            harness.clock.advance_to(next);
        }
        match run.join().unwrap() {
            Err(PostJobError::StateSaveFailed(error)) => assert_eq!(error, SaveFault::Write),
            other => panic!("the job stops on failed saves: {other:?}"),
        }
    });
    assert_eq!(calls.load(Ordering::SeqCst), MAX_SAVE_FAILURES as usize);
    assert_eq!(harness.server.lock().offers(), 0, "nothing passed the mark");
}

// A save that fails once is tried again an interval later; nothing is
// offered until a save is made, and the job then posts to its end.
#[test]
fn a_failed_save_is_tried_again_and_the_job_goes_on() {
    let files = make_files(&[4 * 65_536]);
    let harness = Harness::new(Script::default(), 1);
    let mut job = job(&files, 1);
    job.check = false;
    let interval = Duration::from_secs(10);
    // The server's offers when each save was asked for.
    let saves: Mutex<Vec<usize>> = Mutex::new(Vec::new());
    let sink = |_checkpoint: PostCheckpoint| {
        let offered = harness.server.lock().offers();
        let mut saves = saves.lock().unwrap();
        saves.push(offered);
        if saves.len() == 1 {
            Err(SaveFault::Write)
        } else {
            Ok(())
        }
    };
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    std::thread::scope(|scope| {
        let run = scope.spawn(|| {
            post_files_resumable(
                on_disk(&job),
                &lanes,
                &harness.clock,
                &harness.buffer,
                &harness.progress,
                &harness.cancel,
                PostResume {
                    sink: Some(&sink),
                    window: 64,
                    interval,
                    ..PostResume::NONE
                },
            )
        });
        harness.clock.wait_for_waiter(interval);
        assert_eq!(harness.server.lock().offers(), 0);
        harness.clock.advance_to(interval);
        run.join().unwrap().expect("the job is delivered");
    });
    let saves = saves.into_inner().unwrap();
    assert_eq!(saves[..2], [0, 0], "nothing offered before a save was made");
    assert_eq!(harness.server.lock().articles().len(), 4);
}

mod faults;
mod lanes;
mod pipeline;
mod upload;

// A download lane of the server the job posts to, holding one of its
// connection permits, its work in flight.
fn download_lane(harness: &Harness) -> weaver_nntp::blocking::BlockingBodyLane {
    let lane = harness
        .client
        .try_acquire_blocking_body_lane(&[], weaver_nntp::ServerSet::EMPTY)
        .expect("a free permit opens a download lane");
    lane.mark_active();
    lane
}

// The server's one connection is held by an idle download lane: the job's
// lane asks it to close, through the recall its owner registered, and takes
// its connection at once. Nothing waits on the clock and nothing is held.
#[test]
fn a_post_takes_an_idle_download_lanes_connection_at_once() {
    let files = make_files(&[2 * 65_536]);
    let harness = Harness::new(Script::default(), 1);
    let lane = download_lane(&harness);
    let owned = Arc::new(Mutex::new(Some(lane)));
    let recalls = Arc::new(AtomicUsize::new(0));
    let hook = {
        let owned = Arc::clone(&owned);
        let recalls = Arc::clone(&recalls);
        Arc::new(move |_id| {
            recalls.fetch_add(1, Ordering::SeqCst);
            drop(owned.lock().unwrap().take());
        })
    };
    owned.lock().unwrap().as_ref().unwrap().mark_idle(hook);

    let job = job(&files, 1);
    harness.run(&job).expect("the job is delivered");
    assert_eq!(recalls.load(Ordering::SeqCst), 1);
    assert!(owned.lock().unwrap().is_none());
    assert_eq!(harness.clock.now(), Duration::ZERO);
    assert_eq!(harness.progress.holds.current(), None);
    assert_eq!(harness.server.lock().articles().len(), 2);
}

// The server's one connection does download work: the job's lane waits,
// the job is held as every connection busy, and nothing is offered. When
// the download lane lets its connection go, the hold clears and the job
// posts, with no clock advance.
#[test]
fn a_post_waits_held_while_every_connection_does_work_then_posts() {
    let files = make_files(&[2 * 65_536]);
    let harness = Harness::new(Script::default(), 1);
    let lane = download_lane(&harness);
    let job = job(&files, 1);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        assert_eq!(
            harness.progress.holds.wait_held(),
            PostHold {
                code: PostHoldCode::ConnectionsBusy,
                egress: None,
            }
        );
        assert_eq!(harness.server.lock().offers(), 0);
        drop(lane);
        running.join().unwrap().expect("the job is delivered");
    });
    assert_eq!(harness.clock.now(), Duration::ZERO);
    assert_eq!(harness.progress.holds.current(), None);
    assert_eq!(harness.server.lock().articles().len(), 2);
}

// What a job says of a checkpoint that is not its own.
#[test]
fn a_checkpoint_misfit_reads_as_its_cause_says() {
    let name = || "a.bin".to_owned();
    for (misfit, words) in [
        (
            CheckpointMisfit::Files { saved: 1, job: 2 },
            "1 files, the job has 2",
        ),
        (
            CheckpointMisfit::Parts {
                name: name(),
                count: 3,
                saved: 4,
            },
            "a.bin has 3 parts, the checkpoint 4",
        ),
        (
            CheckpointMisfit::Mark {
                name: name(),
                count: 3,
                mark: 5,
            },
            "mark 5 past the 3 parts of a.bin",
        ),
        (
            CheckpointMisfit::ExceptionPart {
                name: name(),
                count: 3,
                part: 3,
            },
            "part 4 of a.bin is past its 3",
        ),
        (
            CheckpointMisfit::Attempt {
                name: name(),
                part: 0,
                attempt: 9,
            },
            "part 1 of a.bin is on try 9, past the job's reposts",
        ),
        (
            CheckpointMisfit::OwedPart {
                name: name(),
                count: 3,
                part: 3,
            },
            "part 4 of a.bin owes a check past its 3",
        ),
        (
            CheckpointMisfit::Hash { name: name() },
            "a.bin does not hash as it did when it was posted",
        ),
    ] {
        assert_eq!(misfit.to_string(), words);
    }
}
