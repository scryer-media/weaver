// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;

use thiserror::Error;

use crate::{
    response_fault::{ResponseFault, TlsFault},
    types::StatusCode,
};

// Render [`NntpError::AcquireTimeout`], whose zero case is not a duration at
// all but the statement that we declined to wait.
fn acquire_timeout_message(seconds: u64) -> String {
    if seconds == 0 {
        "no connection available; did not wait".to_string()
    } else {
        format!("no connection available within {seconds}s")
    }
}

// What was being read when a server's reply ran out of time. It decides the
// words of the fault and nothing else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SoftRead {
    ArticleBody,
    CapabilityListing,
    // Whether the server has an article: the reply to STAT or HEAD.
    ArticleProbe,
}

impl SoftRead {
    pub const ALL: [Self; 3] = [
        Self::ArticleBody,
        Self::CapabilityListing,
        Self::ArticleProbe,
    ];
}

impl fmt::Display for SoftRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ArticleBody => "article fetch soft timeout",
            Self::CapabilityListing => "timed out reading the server's capability listing",
            Self::ArticleProbe => "timed out checking whether the server has an article",
        })
    }
}

// Errors that can occur during NNTP operations.
#[derive(Debug, Error)]
pub enum NntpError {
    #[error("route: {0}")]
    Route(std::sync::Arc<weaver_tunnel::pipe::DialError>),
    // --- Transport errors ---
    // An I/O error occurred on the underlying transport.
    #[error("I/O error: {0}")]
    Io(#[source] std::sync::Arc<std::io::Error>),

    // A TLS error occurred during handshake or encrypted communication.
    #[error("TLS error: {0}")]
    Tls(#[from] tokio_rustls::rustls::Error),

    // The operation timed out.
    #[error("connection timed out")]
    Timeout,

    // The server closed the connection unexpectedly.
    #[error("connection closed by server")]
    ConnectionClosed,

    // --- Protocol errors ---
    // The server returned an unexpected response code.
    #[error("unexpected response: {code} {message}")]
    UnexpectedResponse { code: StatusCode, message: String },

    // The server sent a response that could not be parsed.
    #[error("malformed response: {0}")]
    MalformedResponse(ResponseFault),

    // The server disconnected while a multi-line article body was still in flight.
    #[error("server disconnected mid-body")]
    ServerDisconnectedMidBody,

    // The server stalled before completing a multi-line article body.
    #[error("truncated multi-line body")]
    TruncatedMultilineBody,

    // The server started a multiline terminator but never completed it.
    #[error("malformed multiline terminator")]
    MalformedMultilineTerminator,

    // The server is recovering and its one probe connection is already out,
    // or the probe is not demanded work. Local admission, not a refusal by
    // the server and not a shortage of permits: a server can be wide open on
    // sockets and still answer this.
    #[error("server is recovering; the recovery probe is already out")]
    ServerRecovering,

    // The server asked for authentication again (480) part-way through a
    // pipelined batch. The session expired mid-stream; the credentials were
    // never rejected, so this is the session's problem and not the server's:
    // this article was not answered, and the connection logs in again once
    // the replies queued behind the 480 have been read.
    #[error("session expired mid-pipeline (480)")]
    SessionExpired,

    // --- Authentication errors ---
    // The server requires authentication (480).
    #[error("authentication required (480)")]
    AuthenticationRequired,

    // Authentication failed — bad credentials (481).
    #[error("authentication failed (481)")]
    AuthenticationFailed,

    // Authentication credentials were rejected (482).
    #[error("authentication rejected (482)")]
    AuthenticationRejected,

    // --- Article/group errors ---
    // The requested article does not exist on this server (430).
    #[error("no such article: {message_id}")]
    NoSuchArticle { message_id: String },

    // Article not found (430) without a specific message-id context.
    #[error("article not found on server (430)")]
    ArticleNotFound,

    // No such newsgroup (411).
    #[error("no such newsgroup (411)")]
    NoSuchGroup,

    // No newsgroup selected (412).
    #[error("no newsgroup selected (412)")]
    NoGroupSelected,

    // No article with that number in the current group (423).
    #[error("no article with that number (423)")]
    NoArticleWithNumber,

    // --- Server errors ---
    // Service temporarily unavailable (400).
    #[error("service temporarily unavailable (400)")]
    ServiceUnavailable,

    // Command not recognized by the server (500).
    #[error("command not recognized (500)")]
    CommandNotRecognized,

    // The provider declines one more connection: a connection limit, or one
    // account in use from too many addresses (400, 481, 482, 502).
    // Transient — back off and retry, do NOT disable the server.
    #[error("too many connections (502)")]
    TooManyConnections,

    // Access denied — server refuses this account with a 502 at login that
    // is not a connection limit.
    #[error("access denied (502)")]
    AccessDenied,

    // The same refusal as `AccessDenied`, answered as the greeting, before
    // any command was sent. A download dial books it as `AccessDenied`; a
    // posting dial books it as a failed dial (see
    // `Self::is_posting_greeting_refusal`).
    #[error("access denied at the greeting (502)")]
    GreetingAccessDenied,

    // A fresh connect was skipped because this server recently answered one
    // with "too many connections". Nothing was sent, so the server is not
    // implicated: the caller waits and retries after the deadline.
    #[error("server is over its connection limit until {until_epoch_ms} (epoch ms)")]
    ServerOverLimit { until_epoch_ms: u64 },

    // The server requires TLS before proceeding (483).
    #[error("TLS required (483)")]
    TlsRequired,

    // --- Posting errors ---
    // The server does not take posts from this session (440). An answer
    // about the server, not the article or the connection.
    #[error("posting not permitted (440)")]
    PostingNotPermitted,

    // The server refused one article (441). The reply text is kept as the
    // server sent it.
    #[error("posting failed (441): {message}")]
    PostingFailed { message: String },

    // --- Pool errors (defined here for completeness; used later) ---
    // No connections are available in the pool.
    #[error("no connections available")]
    PoolExhausted,

    // The connection pool has been shut down.
    #[error("pool is shut down")]
    PoolShutdown,

    // The caller stopped a transfer before its answer had arrived. The
    // server is not implicated; the socket is mid-response and is let go.
    #[error("transfer stopped by its caller")]
    Stopped,

    // A reply exceeded its time, triggering failover to the next server.
    //
    // This is a *live connection* condition: the command was sent (or the
    // socket was already ours) and the reply never arrived in time, so the
    // server is implicated.
    #[error("{reading} ({seconds}s)")]
    SoftTimeout { reading: SoftRead, seconds: u64 },

    // No pooled connection became available before the caller's deadline.
    //
    // Nothing was ever sent to the server: the request never got past our own
    // connection semaphore. This is a local capacity condition (every lane is
    // leased, or the adaptive limit is saturated), never a server fault, so it
    // must not cool the server down or advance its failure counters — see
    // `cooldown_reason` and `record_transient_server_failure` in `client.rs`.
    //
    // A zero means the acquire never waited: either the caller's deadline was
    // already spent, or every connection was held by a busy download lane and
    // queueing behind it would only have burned the caller's whole budget.
    #[error("{}", acquire_timeout_message(*.0))]
    AcquireTimeout(u64),

    // A per-server BODY quota rejected admission before the command was sent.
    // This is scheduler policy, never a server health failure.
    #[error("server download quota blocked: {0:?}")]
    QuotaBlocked(Box<crate::transfer::QuotaRejection>),

    // A preceding pipeline item was quota-rejected, so this BODY was never sent.
    #[error(
        "BODY ({requested_body_bytes} estimated bytes) was not requested after quota rejection: {preceding_rejection:?}"
    )]
    BodyNotRequestedDueToQuota {
        preceding_rejection: Box<crate::transfer::QuotaRejection>,
        requested_body_bytes: u64,
    },
}

impl From<std::io::Error> for NntpError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(std::sync::Arc::new(error))
    }
}

impl From<ResponseFault> for NntpError {
    fn from(fault: ResponseFault) -> Self {
        Self::MalformedResponse(fault)
    }
}

impl From<TlsFault> for NntpError {
    fn from(fault: TlsFault) -> Self {
        Self::MalformedResponse(ResponseFault::Tls(fault))
    }
}

// Convenience type alias.
pub type Result<T> = std::result::Result<T, NntpError>;

impl NntpError {
    pub fn quota_blocked(rejection: crate::transfer::QuotaRejection) -> Self {
        Self::QuotaBlocked(Box::new(rejection))
    }

    pub fn body_not_requested_due_to_quota(
        preceding_rejection: crate::transfer::QuotaRejection,
        requested_body_bytes: u64,
    ) -> Self {
        Self::BodyNotRequestedDueToQuota {
            preceding_rejection: Box::new(preceding_rejection),
            requested_body_bytes,
        }
    }

    // Whether this error is the server's "I do not have that article"
    // answer (430/423, or the message-id-carrying form the lanes rewrite it
    // into).
    //
    // A not-found answer is a *complete* server response: the status line was
    // read in full and no multiline body follows, so the connection is still
    // in a known-good state and the next pipelined BODY response is exactly
    // where the reader expects it. Callers use this to keep a lane and its
    // pipelining proof alive across an article that simply is not on this
    // server.
    pub fn is_article_not_found(&self) -> bool {
        matches!(
            self,
            NntpError::ArticleNotFound
                | NntpError::NoSuchArticle { .. }
                | NntpError::NoArticleWithNumber
        )
    }

    // Whether this is the server refusing the account: its credentials (480,
    // 481, 482, 452), or a 502 at login that is not a connection limit.
    pub fn is_credentials_refusal(&self) -> bool {
        matches!(
            self,
            NntpError::AuthenticationFailed
                | NntpError::AuthenticationRejected
                | NntpError::AuthenticationRequired
                | NntpError::AccessDenied
                | NntpError::GreetingAccessDenied
        )
    }

    // Whether this refusal, met by a dial for `posting`, is the server
    // declining the connection rather than the account: a 502 greeting that
    // names no connection limit, on a posting dial. It is a failed dial: it
    // neither latches the login admission nor quarantines the server.
    pub fn is_posting_greeting_refusal(&self, posting: bool) -> bool {
        posting && matches!(self, NntpError::GreetingAccessDenied)
    }

    // Whether this is a credentials refusal as a dial for `posting` books
    // it: see `Self::is_posting_greeting_refusal`.
    pub fn is_credentials_refusal_for(&self, posting: bool) -> bool {
        self.is_credentials_refusal() && !self.is_posting_greeting_refusal(posting)
    }

    // Whether this is an answer the client has no class for: a code it does
    // not know, a line that does not parse, a command the server does not
    // know, or a demand for TLS. Read while a connection is being opened (the
    // greeting, STARTTLS, AUTHINFO, the GROUP prologue), it is the server's
    // trouble at admission and says nothing about any article: the dial cools
    // the server as a refused connect does, and the work keeps its tries.
    pub fn is_unclassed_setup_answer(&self) -> bool {
        matches!(
            self,
            NntpError::UnexpectedResponse { .. }
                | NntpError::MalformedResponse(_)
                | NntpError::CommandNotRecognized
                | NntpError::TlsRequired
        )
    }

    // Whether the server's network route turned the dial away for room: a
    // tunnel on it is full, or its WireGuard session budget is spent. Nothing
    // reached the server, so it says nothing about the server.
    pub fn is_route_capacity(&self) -> bool {
        matches!(self, NntpError::Route(route) if route.is_capacity())
    }

    // What rings as a full route gets room again: the slots its tunnel named,
    // or the session budget's ring when its tunnel could not come up for the
    // budget. `None` for anything that is not a full route.
    pub fn route_room_slots(&self) -> Option<Vec<std::sync::Arc<tokio::sync::Notify>>> {
        match self {
            NntpError::Route(route) => match route.as_ref() {
                weaver_tunnel::pipe::DialError::AtCapacity(capacity) => {
                    Some(capacity.waits.clone())
                }
                weaver_tunnel::pipe::DialError::SessionBudget => {
                    Some(vec![weaver_tunnel::pipe::session_budget_freed()])
                }
                _ => None,
            },
            _ => None,
        }
    }

    // The demands a full route's refusal left: usenet presses for the room
    // while whoever wants the connection holds them.
    pub fn route_demand(&self) -> Vec<weaver_tunnel::pipe::Demand> {
        match self {
            NntpError::Route(route) => match route.as_ref() {
                weaver_tunnel::pipe::DialError::AtCapacity(capacity) => capacity.demand.clone(),
                _ => Vec::new(),
            },
            _ => Vec::new(),
        }
    }

    // Create an `UnexpectedResponse` from a status code and message.
    pub fn unexpected(code: StatusCode, message: impl Into<String>) -> Self {
        NntpError::UnexpectedResponse {
            code,
            message: message.into(),
        }
    }

    // Classify a reply read on an established session: any command after
    // the greeting and AUTHINFO have been answered.
    pub fn from_status(code: StatusCode, message: &str) -> Self {
        Self::classify(code, message, ReplyPhase::Session)
    }

    // Classify a reply read while the connection is still being admitted:
    // the greeting, and the answers to AUTHINFO USER and PASS.
    pub fn from_login_status(code: StatusCode, message: &str) -> Self {
        Self::classify(code, message, ReplyPhase::Login)
    }

    // The one map from an NNTP reply to an error class.
    //
    // Providers put the same refusal behind different codes, so the text
    // decides as much as the code does. The checks run in a fixed order: a
    // connection limit first (400, 481, 482, 502), then an account in use
    // from too many addresses (481, 482, 502), both of which are the
    // provider declining one more socket; then the codes on their own.
    //
    // Any other 502 while the connection is being admitted turns the account
    // away, whether it names the login, the account's paid allowance, or
    // nothing. Once the session is up, the account was already accepted, so
    // any other 502 costs this connection and a fresh one is dialled; if the
    // account has really gone bad, that dial's login reply says so.
    //
    // A 500 that names the login is only read as a refusal while logging in:
    // later, "500 invalid command" is the server not knowing the command.
    //
    // Real replies:
    // - "502 Too Many Connections - Teknews", "502 maximum connections",
    //   "400 too many connections": connection limit.
    // - "481 max simultaneous IP addresses reached": addresses.
    // - "452 Authentication rejected", "500 username required" (login):
    //   credentials.
    // - "502 byte limit exceeded", "502 download limit exceeded": allowance,
    //   a refusal at login and a reconnect mid-session.
    // - "451 article not found": the article is missing.
    fn classify(code: StatusCode, message: &str, phase: ReplyPhase) -> Self {
        let text = message.to_lowercase();
        let raw = code.raw();
        if matches!(raw, 400 | 481 | 482 | 502) && names_connection_limit(&text) {
            return NntpError::TooManyConnections;
        }
        if matches!(raw, 481 | 482 | 502) && names_address_sharing(&text) {
            return NntpError::TooManyConnections;
        }
        match raw {
            400 => NntpError::ServiceUnavailable,
            411 => NntpError::NoSuchGroup,
            412 => NntpError::NoGroupSelected,
            423 => NntpError::NoArticleWithNumber,
            430 | 451 => NntpError::ArticleNotFound,
            452 => NntpError::AuthenticationFailed,
            480 => NntpError::AuthenticationRequired,
            481 => NntpError::AuthenticationFailed,
            482 => NntpError::AuthenticationRejected,
            483 => NntpError::TlsRequired,
            // The answers to POST (RFC 3977 6.3.1). 441 keeps its text
            // verbatim: providers word an article refusal in their own ways.
            440 if phase == ReplyPhase::Session => NntpError::PostingNotPermitted,
            441 if phase == ReplyPhase::Session => NntpError::PostingFailed {
                message: message.to_string(),
            },
            500 if phase == ReplyPhase::Login && names_login(&text) => {
                NntpError::AuthenticationFailed
            }
            500 => NntpError::CommandNotRecognized,
            502 => match phase {
                ReplyPhase::Login => NntpError::AccessDenied,
                ReplyPhase::Session => NntpError::ServiceUnavailable,
            },
            // The server's own trouble once the session is up: 503 is a
            // fault or a feature it cannot offer now, 499 is the code some
            // providers send for an internal error. Like 400 and the bare
            // 502, it costs the connection, not the article.
            499 | 503 if phase == ReplyPhase::Session => NntpError::ServiceUnavailable,
            _ => NntpError::unexpected(code, message),
        }
    }
}

// Where in a connection's life a reply was read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplyPhase {
    // The greeting and the AUTHINFO exchange.
    Login,
    // Every command after the connection was admitted.
    Session,
}

// Whether lower-cased reply text names a connection limit. A limit on bytes
// or downloads is the account's allowance, not a limit on sockets.
fn names_connection_limit(text: &str) -> bool {
    !text.contains("download")
        && !text.contains("byte")
        && ["exceed", "connections", "too many", "threads", "limit"]
            .iter()
            .any(|clue| text.contains(clue))
}

// Whether lower-cased reply text names one account used from too many
// addresses at once.
fn names_address_sharing(text: &str) -> bool {
    ["simultaneous ip", "multiple ip"]
        .iter()
        .any(|clue| text.contains(clue))
}

// Whether lower-cased reply text names the login.
fn names_login(text: &str) -> bool {
    ["username", "password", "invalid", "authen", "access denied"]
        .iter()
        .any(|clue| text.contains(clue))
}

impl fmt::Display for StatusCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.raw())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_status_rfc3977_codes() {
        let sc = |raw| StatusCode::new(raw);

        assert!(matches!(
            NntpError::from_status(sc(400), ""),
            NntpError::ServiceUnavailable
        ));
        assert!(matches!(
            NntpError::from_status(sc(411), ""),
            NntpError::NoSuchGroup
        ));
        assert!(matches!(
            NntpError::from_status(sc(412), ""),
            NntpError::NoGroupSelected
        ));
        assert!(matches!(
            NntpError::from_status(sc(423), ""),
            NntpError::NoArticleWithNumber
        ));
        assert!(matches!(
            NntpError::from_status(sc(430), ""),
            NntpError::ArticleNotFound
        ));
        assert!(matches!(
            NntpError::from_status(sc(480), ""),
            NntpError::AuthenticationRequired
        ));
        assert!(matches!(
            NntpError::from_status(sc(481), "bad credentials"),
            NntpError::AuthenticationFailed
        ));
        assert!(matches!(
            NntpError::from_status(sc(482), "out of sequence"),
            NntpError::AuthenticationRejected
        ));
        assert!(matches!(
            NntpError::from_status(sc(483), ""),
            NntpError::TlsRequired
        ));
        assert!(matches!(
            NntpError::from_status(sc(500), ""),
            NntpError::CommandNotRecognized
        ));
    }

    #[test]
    fn classify_502_too_many_connections() {
        let sc = |raw| StatusCode::new(raw);

        // Common "too many connections" messages from real providers.
        assert!(matches!(
            NntpError::from_status(sc(502), "too many connections"),
            NntpError::TooManyConnections
        ));
        assert!(matches!(
            NntpError::from_status(sc(502), "Too Many Connections - Teknews"),
            NntpError::TooManyConnections
        ));
        assert!(matches!(
            NntpError::from_status(sc(502), "max connection limit reached"),
            NntpError::TooManyConnections
        ));
        assert!(matches!(
            NntpError::from_status(sc(502), "connection limit exceeded"),
            NntpError::TooManyConnections
        ));
        assert!(matches!(
            NntpError::from_status(sc(502), "connections exceeded for account"),
            NntpError::TooManyConnections
        ));
    }

    #[test]
    fn classify_502_access_denied() {
        let sc = |raw| StatusCode::new(raw);

        // Any 502 that is not a connection limit refuses the account while
        // logging in.
        assert!(matches!(
            NntpError::from_login_status(sc(502), "Access Denied"),
            NntpError::AccessDenied
        ));
        // A 502 that says nothing more refuses the account while logging in.
        assert!(matches!(
            NntpError::from_login_status(sc(502), "You have no permission to talk"),
            NntpError::AccessDenied
        ));
        assert!(matches!(
            NntpError::from_login_status(sc(502), ""),
            NntpError::AccessDenied
        ));
    }

    #[test]
    fn mid_session_bare_502_reconnects() {
        let sc = |raw| StatusCode::new(raw);

        // Once the session is up, a 502 without connection-limit wording
        // costs the connection, not the account, whatever else it says.
        for message in [
            "",
            "You have no permission to talk",
            "service closed",
            "Access Denied",
            "byte limit exceeded",
            "download limit exceeded",
            "Account expired",
        ] {
            let error = NntpError::from_status(sc(502), message);
            assert!(
                matches!(error, NntpError::ServiceUnavailable),
                "{message:?} gave {error:?}"
            );
            assert!(!error.is_credentials_refusal());
        }
    }

    #[test]
    fn provider_replies_take_their_class() {
        let sc = |raw| StatusCode::new(raw);
        let login = |raw, message| NntpError::from_login_status(sc(raw), message);
        let session = |raw, message| NntpError::from_status(sc(raw), message);

        // An account in use from too many addresses: the provider declines
        // a socket, it does not reject the credentials.
        let error = login(481, "max simultaneous IP addresses reached");
        assert!(matches!(error, NntpError::TooManyConnections), "{error:?}");
        assert!(!error.is_credentials_refusal());
        let error = login(502, "Too many connections from multiple IP addresses");
        assert!(matches!(error, NntpError::TooManyConnections), "{error:?}");

        // The paid allowance is spent: at login the account is refused (a
        // spent allowance part-way through a session reconnects, and the
        // next login lands here).
        for message in ["byte limit exceeded", "download limit exceeded"] {
            let error = login(502, message);
            assert!(
                matches!(error, NntpError::AccessDenied),
                "{message:?} gave {error:?}"
            );
            assert!(error.is_credentials_refusal());
        }
        let error = login(502, "Account expired");
        assert!(matches!(error, NntpError::AccessDenied), "{error:?}");
        let error = login(481, "download limit exceeded");
        assert!(
            matches!(error, NntpError::AuthenticationFailed),
            "{error:?}"
        );

        // The connection-limit wording is wider than the literal phrase.
        for (code, message) in [
            (502, "maximum connections"),
            (502, "max connection limit reached"),
            (502, "connections exceeded for account"),
            (502, "too many threads"),
            (481, "Connection limit exceeded"),
            (482, "Too many connections"),
        ] {
            let error = login(code, message);
            assert!(
                matches!(error, NntpError::TooManyConnections),
                "{code} {message:?} gave {error:?}"
            );
        }

        // A 400 that names the limit, at the greeting or after login.
        for error in [
            login(400, "too many connections"),
            session(400, "too many connections"),
        ] {
            assert!(matches!(error, NntpError::TooManyConnections), "{error:?}");
        }
        // A 400 that says nothing more is the server's passing trouble.
        assert!(matches!(
            login(400, "idle timeout"),
            NntpError::ServiceUnavailable
        ));

        // Credentials.
        let error = login(452, "Authentication rejected");
        assert!(
            matches!(error, NntpError::AuthenticationFailed),
            "{error:?}"
        );
        assert!(error.is_credentials_refusal());
        let error = login(500, "username required");
        assert!(
            matches!(error, NntpError::AuthenticationFailed),
            "{error:?}"
        );
        assert!(error.is_credentials_refusal());
        let error = login(502, "Invalid username or password");
        assert!(matches!(error, NntpError::AccessDenied), "{error:?}");

        // A 500 that happens to name the login, once the session is up, is
        // still the server not knowing the command.
        let error = session(500, "invalid command");
        assert!(
            matches!(error, NntpError::CommandNotRecognized),
            "{error:?}"
        );
        assert!(matches!(
            login(500, "command not recognized"),
            NntpError::CommandNotRecognized
        ));

        // 451 is the article missing, beside 423 and 430.
        let error = session(451, "article not found");
        assert!(matches!(error, NntpError::ArticleNotFound), "{error:?}");
        assert!(error.is_article_not_found());
    }

    #[test]
    fn classify_481_too_many_connections() {
        let sc = |raw| StatusCode::new(raw);

        // Some servers return 481 with "too many connections" text.
        assert!(matches!(
            NntpError::from_status(sc(481), "too many connections for your user"),
            NntpError::TooManyConnections
        ));
        assert!(matches!(
            NntpError::from_status(sc(481), "connection limit exceeded"),
            NntpError::TooManyConnections
        ));

        // Normal 481 auth failure.
        assert!(matches!(
            NntpError::from_status(sc(481), "Authentication failed"),
            NntpError::AuthenticationFailed
        ));
    }

    #[test]
    fn classify_482_too_many_connections() {
        let sc = |raw| StatusCode::new(raw);

        // Some servers return 482 for account sharing / connection limits.
        assert!(matches!(
            NntpError::from_status(sc(482), "Too many connections"),
            NntpError::TooManyConnections
        ));

        // Normal 482 auth rejection.
        assert!(matches!(
            NntpError::from_status(sc(482), "Authentication commands issued out of sequence"),
            NntpError::AuthenticationRejected
        ));
    }

    #[test]
    fn from_status_unknown_falls_through() {
        let err = NntpError::from_status(StatusCode::new(501), "test msg");
        assert!(matches!(err, NntpError::UnexpectedResponse { .. }));
    }

    // 499 and 503 after login are the server's trouble, read as 400 and the
    // bare 502 are: the connection goes, the article is not charged.
    #[test]
    fn server_error_codes_in_a_session_are_service_unavailable() {
        let sc = |raw| StatusCode::new(raw);
        for code in [400, 499, 502, 503] {
            let error = NntpError::from_status(sc(code), "internal server error");
            assert!(
                matches!(error, NntpError::ServiceUnavailable),
                "{code} gave {error:?}"
            );
        }
        // While logging in they keep their own reading: nothing the session
        // phase learned changes how the admission is told.
        assert!(matches!(
            NntpError::from_login_status(sc(503), "maintenance"),
            NntpError::UnexpectedResponse { .. }
        ));
    }

    // The two refusals of a post take their own classes once the session is
    // up. Neither is a connection fault, a transient trouble or a refusal of
    // the account; 441 keeps the server's words as they were sent.
    #[test]
    fn posting_refusals_take_their_classes() {
        let sc = |raw| StatusCode::new(raw);
        let error = NntpError::from_status(sc(440), "posting not permitted");
        assert!(matches!(error, NntpError::PostingNotPermitted), "{error:?}");
        assert!(!error.is_credentials_refusal());
        assert!(!error.is_unclassed_setup_answer());
        assert!(!error.is_article_not_found());

        // Text that would read as a connection limit or a login elsewhere is
        // still a refused article on a 441.
        for message in [
            "Posting failed",
            "  Too Many Connections: duplicate Message-ID  ",
            "",
        ] {
            let error = NntpError::from_status(sc(441), message);
            match &error {
                NntpError::PostingFailed { message: kept } => assert_eq!(kept, message),
                other => panic!("{message:?} gave {other:?}"),
            }
            assert!(!error.is_credentials_refusal());
            assert!(!error.is_unclassed_setup_answer());
        }

        // 240 and 340 are the post going well, not an error class.
        for code in [240, 340] {
            assert!(matches!(
                NntpError::from_status(sc(code), ""),
                NntpError::UnexpectedResponse { .. }
            ));
        }
    }

    // What a dial reads before its lane opens and has no class for is the
    // server's trouble at admission, not an answer about an article.
    #[test]
    fn odd_setup_answers_are_told_apart() {
        let sc = |raw| StatusCode::new(raw);
        for error in [
            NntpError::unexpected(sc(500), "maintenance"),
            NntpError::MalformedResponse(ResponseFault::NoBodyLine),
            NntpError::CommandNotRecognized,
            NntpError::TlsRequired,
        ] {
            assert!(error.is_unclassed_setup_answer(), "{error:?}");
        }
        for error in [
            NntpError::ServiceUnavailable,
            NntpError::NoSuchGroup,
            NntpError::AuthenticationFailed,
            NntpError::TooManyConnections,
        ] {
            assert!(!error.is_unclassed_setup_answer(), "{error:?}");
        }
    }
}
