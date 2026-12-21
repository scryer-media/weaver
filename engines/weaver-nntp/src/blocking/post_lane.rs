// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A posting lane: one owned blocking connection that offers built articles
// with POST, one at a time.
//
// POST is never pipelined (RFC 3977 6.3.1.1). The lane sends POST, waits for
// 340, writes the article and its terminator, and waits for 240 before the
// next POST. Where a failure happened decides what is safe next, so every
// failure carries its point: before the article (nothing was sent), while
// sending (the terminator never left), or awaiting the reply (the server may
// hold the article). [`post_verdict`] turns a failure and its point into what
// the caller does with the article and with the connection.
//
// Whether a server takes posts is kept in `server_caps`. The lane asks
// CAPABILITIES once for a server nothing is known about yet, and the answer
// to POST itself overrides the listing either way.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::login_text::{error_without_login, without_login};
use super::{BlockingNntpConnection, MIN_TIMEOUT, clone_nntp_error};
use crate::commands::Command;
use crate::connection::ServerConfig;
use crate::error::{NntpError, Result};
use crate::pool::{BlockingConnectionPermit, PostLaneHold, ServerId};
use crate::server_caps::{self, Posting};
use crate::transfer::StableServerId;
use crate::upload::{UploadLane, UploadStop, UploadWatch};

// Slowest an article write may run before it counts as stalled. An article
// gets this rate's time for its size, and never less than the shortest
// command timeout.
pub const POST_WRITE_FLOOR_BYTES_PER_SEC: u64 = 32 * 1024;

// Where in one POST a failure happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PostPoint {
    // Before the 340: no byte of the article was sent.
    BeforeArticle,
    // While the article was being sent: the terminator never left.
    Sending,
    // After the terminator, before the reply: the server may hold it.
    AwaitingReply,
}

// One failed POST.
#[derive(Debug)]
pub struct PostFailure {
    pub point: PostPoint,
    pub error: NntpError,
    // The connection's route went away under it (see
    // `ConnectionOutcome::route_lost`): a failure of its transport then says
    // nothing of the server.
    pub route_lost: bool,
    // The server's reply line behind the failure, when it answered: its
    // code and text, the lane's own login hidden in it. Of an article cut
    // short it is the refusal the server sent before its connection went;
    // `error` is still the connection's, and the verdict with it.
    pub reply: Option<(u16, String)>,
}

impl PostFailure {
    // A failure at `point`, on a connection whose route stands.
    pub fn new(point: PostPoint, error: NntpError) -> Self {
        Self {
            point,
            error,
            route_lost: false,
            reply: None,
        }
    }

    // A failure at `point` that is the server's reply `code` and `text`.
    fn answered(point: PostPoint, code: u16, text: &str, error: NntpError) -> Self {
        Self {
            reply: Some((code, text.to_string())),
            ..Self::new(point, error)
        }
    }

    pub fn verdict(&self) -> PostVerdict {
        post_verdict(self)
    }
}

// What a failed POST means for its article.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PostDisposition {
    // The server takes no posts. Stop posting to it.
    ServerRefusesPosting,
    // The server refused this article (441). Its text is in the error.
    Rejected,
    // The server's settings forbid this session (483).
    ServerConfiguration,
    // The account was refused; wait for the credentials to change.
    WaitForCredentials,
    // The server has no room for the connection; wait for one.
    WaitForConnectionRoom,
    // The server cannot hold the article; send it again under the same id.
    ResendSameId,
    // The server may hold the article; check for it before sending again.
    CheckBeforeResend,
}

// A failed POST's disposition, and whether its connection may post again.
// `route_lost` when the failure is the loss of the connection's route, not
// a fault of the server: it is booked against neither the server nor its
// redial backoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PostVerdict {
    pub disposition: PostDisposition,
    pub keep_connection: bool,
    pub route_lost: bool,
}

// What a failure means for its article. A connection is kept only when the
// server answered the POST itself in step; every other failure leaves the
// session in an unknown place and drops it.
pub fn post_verdict(failure: &PostFailure) -> PostVerdict {
    let (disposition, keep_connection) = match (&failure.error, failure.point) {
        (
            NntpError::PostingNotPermitted | NntpError::CommandNotRecognized,
            PostPoint::BeforeArticle,
        ) => (PostDisposition::ServerRefusesPosting, true),
        (NntpError::PostingFailed { .. }, PostPoint::BeforeArticle | PostPoint::AwaitingReply) => {
            (PostDisposition::Rejected, true)
        }
        // A 437 to the article ("article rejected") is a refusal of the
        // article, as a 441 is; a 436 is not, and is checked for.
        (NntpError::UnexpectedResponse { code, .. }, PostPoint::AwaitingReply)
            if code.raw() == 437 =>
        {
            (PostDisposition::Rejected, true)
        }
        (NntpError::TlsRequired, _) => (PostDisposition::ServerConfiguration, false),
        (
            NntpError::AuthenticationFailed
            | NntpError::AuthenticationRejected
            | NntpError::AccessDenied
            | NntpError::GreetingAccessDenied,
            _,
        ) => (PostDisposition::WaitForCredentials, false),
        (NntpError::TooManyConnections | NntpError::ServerOverLimit { .. }, _) => {
            (PostDisposition::WaitForConnectionRoom, false)
        }
        (NntpError::UnexpectedResponse { .. } | NntpError::MalformedResponse(_), _) => {
            (PostDisposition::CheckBeforeResend, false)
        }
        (_, PostPoint::BeforeArticle | PostPoint::Sending) => {
            (PostDisposition::ResendSameId, false)
        }
        (_, PostPoint::AwaitingReply) => (PostDisposition::CheckBeforeResend, false),
    };
    // Only a failure of the connection itself is the route's: an answer the
    // server gave, however it reads, is the server's.
    let route_lost = failure.route_lost
        && !matches!(
            failure.error,
            NntpError::UnexpectedResponse { .. }
                | NntpError::MalformedResponse(_)
                | NntpError::PostingFailed { .. }
                | NntpError::Stopped
        )
        && matches!(
            disposition,
            PostDisposition::ResendSameId | PostDisposition::CheckBeforeResend
        );
    PostVerdict {
        disposition,
        keep_connection,
        route_lost,
    }
}

// A post the server took (240).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Posted {
    // The Message-ID the server named at the start of its 240 text
    // (`<id>`), without brackets. A server may file the article under an
    // id of its own; the caller compares it with the one it sent.
    pub server_message_id: Option<String>,
}

// The id inside a leading `<...>` of a 240's text, if the text begins
// with one. An unterminated or empty `<` names none.
fn named_message_id(text: &str) -> Option<String> {
    let (id, _) = text.strip_prefix('<')?.split_once('>')?;
    (!id.is_empty()).then(|| id.to_string())
}

// An owned blocking connection that posts.
pub struct BlockingPostLane {
    conn: BlockingNntpConnection,
    // The failure that dropped the connection, once one has.
    lost: Option<NntpError>,
    server_id: ServerId,
    stable_server_id: StableServerId,
    // The egress the lane's socket was dialled on, and what admits, charges
    // and paces posting there; none off a route that meters uploads.
    upload: Option<UploadLane>,
    // One of the server's connection permits, held for the lane's life.
    _permit: BlockingConnectionPermit,
    // The lane counted as posting on its server for as long as it holds
    // the permit; dropped after it.
    _post_hold: PostLaneHold,
}

impl BlockingPostLane {
    // Connect through the config's route on a permit the pool granted and
    // log in, then learn whether the server lists POST if nothing is known
    // about it yet. The permit and its posting hold are kept until the lane
    // is dropped, and dropped together if the connect fails.
    pub fn connect_leased(
        server_id: ServerId,
        stable_server_id: StableServerId,
        config: &ServerConfig,
        permit: BlockingConnectionPermit,
        post_hold: PostLaneHold,
    ) -> Result<Self> {
        let mut conn = BlockingNntpConnection::connect(config)?;
        conn.health = Some(Arc::clone(&permit.health_lease.0));
        permit.socket_slot.set_path(conn.route_path.as_ref());
        permit
            .socket_slot
            .observe_outcome(conn.route_outcome.as_ref());
        Self::learn_posting(&mut conn)?;
        permit.socket_slot.active();
        let upload = config
            .dialer
            .egress_controls
            .upload_meter()
            .zip(conn.route_path.as_ref())
            .map(|(meter, path)| {
                UploadLane::open(meter, path.egress, config.dialer.runtime.clone())
            });
        Ok(Self {
            conn,
            lost: None,
            server_id,
            stable_server_id,
            upload,
            _permit: permit,
            _post_hold: post_hold,
        })
    }

    // A watch on the limits of the lane's egress, which outlives the lane:
    // what admits an article there, and what rings when the limits change.
    // None off a route that meters uploads; such a lane always may start
    // one.
    pub fn upload_watch(&self) -> Option<UploadWatch> {
        self.upload.as_ref().map(UploadLane::watch)
    }

    // A lane outside any pool, for tests of the lane itself.
    #[cfg(test)]
    pub(crate) fn connect(config: &ServerConfig) -> Result<Self> {
        Self::connect_leased(
            ServerId(0),
            StableServerId::default(),
            config,
            BlockingConnectionPermit::for_tests(),
            PostLaneHold::for_tests(),
        )
    }

    pub fn server_id(&self) -> ServerId {
        self.server_id
    }

    // The host the lane is connected to, as the server's settings name it.
    pub fn host(&self) -> &str {
        &self.conn.host
    }

    // The lane's route reports the stream aborted under it, as a route that
    // went away does: see `ConnectionOutcome::route_lost`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn lose_route_for_test(&mut self) {
        let route = Arc::new(weaver_tunnel::bridge::ConnectionOutcome::default());
        route.route_lost();
        self.conn.route_outcome = Some(route);
    }

    pub fn stable_server_id(&self) -> StableServerId {
        self.stable_server_id
    }

    fn learn_posting(conn: &mut BlockingNntpConnection) -> Result<()> {
        if server_caps::posting_for(&conn.host, conn.port) == Posting::Unknown {
            let advertised = if conn.capabilities_listed {
                Some(conn.capabilities.supports_post())
            } else if conn.capabilities_round_trip.is_some() {
                // Asked at setup and answered without a listing.
                None
            } else {
                // Kept apart from the connection's own listing, which also
                // decides pipelining.
                conn.request_capabilities()?
                    .map(|listing| listing.supports_post())
            };
            if let Some(advertised) = advertised {
                server_caps::note_posting_advertised(&conn.host, conn.port, advertised);
            }
        }
        Ok(())
    }

    // What is known about whether this lane's server takes posts.
    pub fn posting(&self) -> Posting {
        server_caps::posting_for(&self.conn.host, self.conn.port)
    }

    // Whether the greeting was 200, "posting allowed". Recorded only.
    pub fn greeting_allows_posting(&self) -> bool {
        self.conn.greeting_allows_posting()
    }

    // Whether the lane can post again.
    pub fn is_healthy(&self) -> bool {
        self.lost.is_none() && !self.conn.poisoned
    }

    // Offer one article built by `post_article::build_article`, without its
    // terminator. `Ok` is the server's 240, with the Message-ID the server
    // named in it, if it named one.
    pub fn post(&mut self, article: &[u8]) -> std::result::Result<Posted, PostFailure> {
        let mut in_flight = self.begin(article.len(), None)?;
        in_flight.write(article)?;
        in_flight.finish()
    }

    // Offer one article that is sent as it is encoded: POST, and the 340.
    // The article's bytes follow through [`PostInFlight::write`], its head
    // (`post_article::write_head`), body and tail
    // (`post_article::write_tail`) in order, and
    // [`PostInFlight::finish`] ends it. The article's one deadline is set
    // here, from the most bytes a part of `raw_part_bytes` raw bytes can take
    // once encoded, at the shortest line a posted article may have.
    pub fn begin_post(
        &mut self,
        raw_part_bytes: u64,
    ) -> std::result::Result<PostInFlight<'_>, PostFailure> {
        self.begin(encoded_upper_bound(raw_part_bytes), None)
    }

    // As [`Self::begin_post`], with the article's paced writes ended by
    // `stop`: a write whose wait for the rate is cut short by it fails at
    // [`PostPoint::Sending`] with [`NntpError::Stopped`], and the lane is
    // lost, since the server is left inside the article.
    pub fn begin_post_until<'a>(
        &'a mut self,
        raw_part_bytes: u64,
        stop: &'a UploadStop,
    ) -> std::result::Result<PostInFlight<'a>, PostFailure> {
        self.begin(encoded_upper_bound(raw_part_bytes), Some(stop))
    }

    // POST and its 340, for an article of at most `article_bytes` bytes.
    fn begin<'a>(
        &'a mut self,
        article_bytes: usize,
        stop: Option<&'a UploadStop>,
    ) -> std::result::Result<PostInFlight<'a>, PostFailure> {
        if !self.is_healthy() {
            let error = self
                .lost
                .as_ref()
                .map_or(NntpError::ConnectionClosed, clone_nntp_error);
            return Err(self.on_route(PostFailure::new(PostPoint::BeforeArticle, error)));
        }
        if let Err(failure) = self.offer() {
            return Err(self.failed(failure));
        }
        // The article takes its grant as it starts; it ends when it drops.
        if let Some(upload) = &self.upload {
            upload.meter.article(upload.egress, true);
        }
        // One deadline for the article, its terminator and the flush.
        let deadline = article_deadline(Instant::now(), article_bytes);
        Ok(PostInFlight {
            lane: self,
            deadline,
            ended: false,
            stop,
        })
    }

    // A failure of this lane's POST: a connection the server left in an
    // unknown place is not used again. What it quotes of the server's reply
    // does not carry the lane's login.
    fn failed(&mut self, failure: PostFailure) -> PostFailure {
        let mut failure = self.on_route(failure);
        if failure.point == PostPoint::Sending && failure.reply.is_none() {
            failure.reply = self.conn.refusal_waiting();
        }
        let login = self.login();
        failure.error = error_without_login(failure.error, login);
        failure.reply = failure
            .reply
            .map(|(code, text)| (code, without_login(&text, login)));
        if !failure.verdict().keep_connection {
            self.lose(clone_nntp_error(&failure.error));
        }
        failure
    }

    // The name and password the lane logged in with, when it did.
    fn login(&self) -> Option<(&str, &str)> {
        self.conn
            .credentials
            .as_ref()
            .map(|(name, password)| (name.as_str(), password.as_str()))
    }

    // `failure`, marked when the connection's route went away under it.
    fn on_route(&self, mut failure: PostFailure) -> PostFailure {
        failure.route_lost = self
            .conn
            .route_outcome
            .as_ref()
            .is_some_and(|route| route.lost_route());
        failure
    }

    // Charge `bytes` the lane sent outside an article's paced writes (its
    // commands and the article's terminator) to its egress's uploads, with
    // no wait: the articles' own pacing pays for them.
    fn charge_unpaced(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        if let Some(upload) = &self.upload {
            upload
                .meter
                .charge_unpaced(upload.egress, usize::try_from(bytes).unwrap_or(usize::MAX));
        }
    }

    // Charge the command bytes the connection sent since it had sent
    // `before`.
    fn charge_commands_since(&self, before: u64) {
        self.charge_unpaced(self.conn.command_bytes_sent.saturating_sub(before));
    }

    fn lose(&mut self, error: NntpError) {
        self.conn.poisoned = true;
        if self.lost.is_none() {
            self.lost = Some(error);
        }
    }

    // POST, and the server's offer to take the article (340).
    fn offer(&mut self) -> std::result::Result<(), PostFailure> {
        let at = |point| move |error| PostFailure::new(point, error);

        let before = self.conn.command_bytes_sent;
        let written = self.conn.write_command_frame(&Command::Post);
        self.charge_commands_since(before);
        written
            .and_then(|()| self.conn.flush_commands())
            .map_err(at(PostPoint::BeforeArticle))?;
        let offer = self
            .conn
            .read_response()
            .map_err(at(PostPoint::BeforeArticle))?;
        // The server answered its command: for a server in recovery whose
        // probe this lane is, that is the answer the probe waits for. A
        // refusal of posting says nothing against the server.
        if answers_recovery(offer.code.raw()) {
            self.conn.note_answered();
        }
        if offer.code.raw() != 340 {
            let error = NntpError::from_status(offer.code, &offer.message);
            if matches!(
                error,
                NntpError::PostingNotPermitted | NntpError::CommandNotRecognized
            ) && server_caps::note_posting_refused(&self.conn.host, self.conn.port)
            {
                tracing::warn!(
                    host = %self.conn.host,
                    port = self.conn.port,
                    code = offer.code.raw(),
                    "server refuses posting"
                );
            }
            return Err(PostFailure::answered(
                PostPoint::BeforeArticle,
                offer.code.raw(),
                &offer.message,
                error,
            ));
        }
        server_caps::note_posting_accepted(&self.conn.host, self.conn.port);
        Ok(())
    }

    // The terminator, and the server's reply to the article.
    fn end_article(&mut self, deadline: Instant) -> std::result::Result<Posted, PostFailure> {
        let at = |point| move |error| PostFailure::new(point, error);

        self.conn
            .write_bytes_before(ARTICLE_TERMINATOR, deadline)
            .map_err(at(PostPoint::Sending))?;
        self.charge_unpaced(ARTICLE_TERMINATOR.len() as u64);
        self.conn
            .flush_commands_before(deadline)
            .map_err(at(PostPoint::Sending))?;
        let reply = self
            .conn
            .read_response()
            .map_err(at(PostPoint::AwaitingReply))?;
        if answers_recovery(reply.code.raw()) {
            self.conn.note_answered();
        }
        if reply.code.raw() == 240 {
            return Ok(Posted {
                server_message_id: named_message_id(&reply.message),
            });
        }
        Err(PostFailure::answered(
            PostPoint::AwaitingReply,
            reply.code.raw(),
            &reply.message,
            NntpError::from_status(reply.code, &reply.message),
        ))
    }

    // Which of `message_ids` the server holds, on this lane's connection.
    pub fn probe_exists(&mut self, message_ids: &[String]) -> Result<Vec<bool>> {
        if let Some(error) = &self.lost {
            return Err(clone_nntp_error(error));
        }
        let before = self.conn.command_bytes_sent;
        let found = self.conn.probe_exists(message_ids);
        self.charge_commands_since(before);
        found
    }

    // Which of the articles this poster sent the server holds. As
    // `probe_exists`, except that a STAT 223 counts only when its text
    // names the article (`n <id>`): some providers answer a bare 223 for
    // an article they do not hold. Such a reply is a miss, which HEAD then
    // settles.
    pub fn check_posted(&mut self, message_ids: &[String]) -> Result<Vec<bool>> {
        if let Some(error) = &self.lost {
            return Err(clone_nntp_error(error));
        }
        let before = self.conn.command_bytes_sent;
        let found = self
            .conn
            .probe_exists_with(message_ids, super::StatProof::NamedArticle);
        self.charge_commands_since(before);
        found
    }

    // As `check_posted`, with the status line that settled each id not
    // found, by its place in `message_ids` (none for one found).
    pub fn check_posted_misses(
        &mut self,
        message_ids: &[String],
    ) -> Result<(Vec<bool>, Vec<CheckMiss>)> {
        if let Some(error) = &self.lost {
            return Err(clone_nntp_error(error));
        }
        let before = self.conn.command_bytes_sent;
        let mut misses = Vec::new();
        let found = self.conn.probe_misses_with(
            message_ids,
            super::StatProof::NamedArticle,
            Some(&mut misses),
        );
        self.charge_commands_since(before);
        let login = self.login();
        let found = found.map_err(|error| error_without_login(error, login))?;
        for (_, text) in misses.iter_mut().flatten() {
            *text = without_login(text, login);
        }
        Ok((found, misses))
    }

    // Select `group` on the lane's connection: what a server that answers a
    // check with 412 (no group selected) asks for before it answers again.
    pub fn select_group(&mut self, group: &str) -> Result<()> {
        if let Some(error) = &self.lost {
            return Err(clone_nntp_error(error));
        }
        let before = self.conn.command_bytes_sent;
        let selected = self.conn.select_group(group);
        self.charge_commands_since(before);
        selected
    }

    // End the session: QUIT on a healthy connection, a plain close otherwise.
    pub fn quit(mut self) {
        if self.is_healthy() {
            let _ = self.conn.quit();
        }
    }
}

// One article being sent on a posting lane, after the server's 340. Dropped
// without [`PostInFlight::finish`], the server is left in the middle of an
// article, so the lane is lost.
pub struct PostInFlight<'a> {
    lane: &'a mut BlockingPostLane,
    deadline: Instant,
    // The article ended: finished, or failed and the lane lost.
    ended: bool,
    // What ends a paced write's wait, if anything does.
    stop: Option<&'a UploadStop>,
}

impl PostInFlight<'_> {
    // Send the next bytes of the article. A failure is at
    // [`PostPoint::Sending`], and the lane is lost.
    //
    // On a metered egress the bytes sent are charged to it and the lane then
    // waits for the rate it was granted. The article's deadline moves on by
    // every such wait, so its write budget runs only while the lane is free
    // to send: a write held to a low grant is not a stalled one.
    pub fn write(&mut self, bytes: &[u8]) -> std::result::Result<(), PostFailure> {
        let written = if self.ended {
            Err(self
                .lane
                .lost
                .as_ref()
                .map_or(NntpError::ConnectionClosed, clone_nntp_error))
        } else {
            self.lane.conn.write_bytes_before(bytes, self.deadline)
        };
        match written {
            Ok(()) => {
                let Some(upload) = &self.lane.upload else {
                    return Ok(());
                };
                let paced = match self.stop {
                    Some(stop) => upload.meter.pace_until(upload.egress, bytes.len(), stop),
                    None => Ok(upload.meter.pace(upload.egress, bytes.len())),
                };
                match paced {
                    Ok(waited) => {
                        self.deadline = self.deadline.checked_add(waited).unwrap_or(self.deadline);
                        Ok(())
                    }
                    Err(_) => {
                        self.ended = true;
                        self.lane.lose(NntpError::Stopped);
                        Err(PostFailure::new(PostPoint::Sending, NntpError::Stopped))
                    }
                }
            }
            Err(error) => {
                self.ended = true;
                Err(self
                    .lane
                    .failed(PostFailure::new(PostPoint::Sending, error)))
            }
        }
    }

    // End the article: its terminator, and the server's reply. `Ok` is the
    // server's 240, with the Message-ID the server named in it, if it named
    // one.
    pub fn finish(mut self) -> std::result::Result<Posted, PostFailure> {
        if self.ended {
            let error = self
                .lane
                .lost
                .as_ref()
                .map_or(NntpError::ConnectionClosed, clone_nntp_error);
            return Err(self
                .lane
                .on_route(PostFailure::new(PostPoint::Sending, error)));
        }
        self.ended = true;
        let deadline = self.deadline;
        self.lane
            .end_article(deadline)
            .map_err(|failure| self.lane.failed(failure))
    }
}

impl Drop for PostInFlight<'_> {
    fn drop(&mut self) {
        if !self.ended {
            self.lane.lose(NntpError::ConnectionClosed);
        }
        if let Some(upload) = &self.lane.upload {
            upload.meter.article(upload.egress, false);
        }
    }
}

// Replies to POST, or to the article after it, that show a server in
// recovery working: the offer (340), a refusal to take posts (440, 500), and
// a post it turned down (441).
fn answers_recovery(code: u16) -> bool {
    matches!(code, 340 | 440 | 441 | 500)
}

const ARTICLE_TERMINATOR: &[u8] = b".\r\n";

// Most bytes the head of a posted article takes: its header lines and the
// `=ybegin` and `=ypart` lines. Only an article's write deadline reads it.
const HEAD_ALLOWANCE_BYTES: usize = 8 * 1024;

// The most bytes an article of `raw_part_bytes` raw bytes takes with its head
// and tail, yEnc-encoded at the shortest line a posted article may have.
fn encoded_upper_bound(raw_part_bytes: u64) -> usize {
    let raw = usize::try_from(raw_part_bytes).unwrap_or(usize::MAX / 4);
    weaver_yenc::encode_max_len(
        raw.min(usize::MAX / 4),
        crate::post_article::MIN_LINE_LENGTH,
    )
    .saturating_add(HEAD_ALLOWANCE_BYTES)
}

// When the write of an article of `len` bytes, started at `start`, must be
// done: its bytes and terminator at the floor rate.
fn article_deadline(start: Instant, len: usize) -> Instant {
    let budget = write_budget(len.saturating_add(ARTICLE_TERMINATOR.len()));
    start.checked_add(budget).unwrap_or(start + MIN_TIMEOUT)
}

// Time allowed for one article's write at the floor rate.
fn write_budget(len: usize) -> Duration {
    let millis = (len as u128 * 1000) / u128::from(POST_WRITE_FLOOR_BYTES_PER_SEC);
    Duration::from_millis(u64::try_from(millis).unwrap_or(u64::MAX)).max(MIN_TIMEOUT)
}

#[cfg(test)]
mod tests;

/// The status line that settled a checked id as not found: its code and
/// text, the lane's own login hidden in it. None for an id that was found.
pub type CheckMiss = Option<(u16, String)>;
