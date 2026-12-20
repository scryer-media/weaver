// The SAM v3.1 line protocol, as libtorrent's `i2p_stream` speaks it
// (include/libtorrent/i2p_stream.hpp): one command line out, one reply line
// back, every line ending in `\n`.
//
// Everything the bridge sends is read under `MAX_LINE`: a longer line fails
// its connection before more of it is held. Every command sent is under
// `MAX_COMMAND`.
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use super::codec::{Destination, DestinationError};
use crate::TunnelStream;

/// The longest line read from a bridge, newline excluded.
///
/// The longest line a bridge sends is `SESSION STATUS` carrying the
/// session's private keys: a destination (391 bytes with an Ed25519 key
/// certificate, 775 with the largest RSA one) plus its private keys (256 +
/// up to 512 bytes), about 2,100 base64 characters at most. A destination
/// alone, in a `NAMING REPLY` or an accepted peer's line, is 524 to 1,036
/// characters. 8 KiB clears the largest by four times.
pub const MAX_LINE: usize = 8 * 1024;

/// The longest command sent to a bridge, newline included.
///
/// libtorrent refuses a command past 1,024 bytes (`format_command`). The
/// longest command is `STREAM CONNECT`: 42 bytes, a 40-character session id
/// and the destination. 1,024 bytes would leave room for a destination of
/// about 940 base64 characters, which a destination with a larger key
/// certificate (RSA, 1,036 characters) passes. 4 KiB holds a destination of
/// over 4,000 characters, which clears every certificate in use by four
/// times, and stays under `MAX_LINE`, the bound on what a bridge sends back.
pub const MAX_COMMAND: usize = 4 * 1024;

// The read buffer a bridge connection keeps. A stream keeps it for its
// life, holding what the bridge sent past the reply line.
const READ_BUFFER: usize = 2 * 1024;

pub(crate) type Connection = BufReader<Box<dyn TunnelStream>>;

pub(crate) fn connection(stream: Box<dyn TunnelStream>) -> Connection {
    BufReader::with_capacity(READ_BUFFER, stream)
}

pub use weaver_i2p_proto::session::SamResult;
use weaver_i2p_proto::session::{Fault, NameFault, Protocol, RouterFault};

// How a bridge exchange failed. No variant carries a reply line: the
// `SESSION STATUS` line holds the session's private keys.
#[derive(Debug, thiserror::Error)]
pub(crate) enum SamError {
    #[error("the SAM bridge closed the connection")]
    Closed,
    #[error("the SAM bridge connection failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("the SAM bridge sent a line longer than {MAX_LINE} bytes")]
    TooLong,
    #[error("the SAM bridge sent a malformed reply")]
    Malformed,
    #[error("the SAM bridge sent a reply without a RESULT")]
    NoResult,
    #[error("the SAM bridge sent a reply with more than one RESULT")]
    SecondResult,
    #[error("the SAM command would be longer than {MAX_COMMAND} bytes")]
    CommandTooLong,
    #[error("the SAM bridge answered {0}")]
    Refused(SamResult),
    #[error("the SAM bridge named a peer that is not an I2P destination: {0}")]
    Destination(#[from] DestinationError),
}

impl SamError {
    // The cause, as a session's user is told it: the bridge's answer, or
    // how the bridge broke its protocol or its connection.
    pub(crate) fn fault(&self) -> Fault {
        Fault::Router(match self {
            Self::Closed => RouterFault::Protocol(Protocol::Closed),
            Self::Io(error) => RouterFault::Transport(error.kind()),
            Self::TooLong => RouterFault::Protocol(Protocol::LineTooLong),
            Self::Malformed | Self::NoResult | Self::SecondResult => {
                RouterFault::Protocol(Protocol::Malformed)
            }
            Self::CommandTooLong => return Fault::Name(NameFault::TooLong),
            Self::Refused(result) => RouterFault::Sam(*result),
            Self::Destination(_) => RouterFault::Protocol(Protocol::NotADestination),
        })
    }
    // The cause of a failed `STREAM CONNECT`.
    pub(crate) fn open_fault(&self) -> Fault {
        match self {
            Self::Refused(result) => result.open_fault(),
            Self::Closed
            | Self::Io(_)
            | Self::TooLong
            | Self::Malformed
            | Self::NoResult
            | Self::SecondResult
            | Self::CommandTooLong
            | Self::Destination(_) => self.fault(),
        }
    }
    // Whether only the request failed, leaving the connection in step:
    // anything else leaves it unusable.
    pub(crate) fn is_refusal(&self) -> bool {
        match self {
            Self::Refused(_) | Self::Destination(_) | Self::CommandTooLong => true,
            Self::Closed
            | Self::Io(_)
            | Self::TooLong
            | Self::Malformed
            | Self::NoResult
            | Self::SecondResult => false,
        }
    }
}

// Reads one line, without its `\n`. A line past `MAX_LINE`, one that is
// not text, or a connection that ends first fails.
pub(crate) async fn read_line(conn: &mut Connection) -> Result<String, SamError> {
    let mut line = Vec::new();
    loop {
        let buffer = conn.fill_buf().await?;
        if buffer.is_empty() {
            return Err(SamError::Closed);
        }
        let (taken, done) = match buffer.iter().position(|&byte| byte == b'\n') {
            Some(end) => (end, true),
            None => (buffer.len(), false),
        };
        if line.len() + taken > MAX_LINE {
            return Err(SamError::TooLong);
        }
        line.extend_from_slice(&buffer[..taken]);
        conn.consume(taken + usize::from(done));
        if done {
            return String::from_utf8(line).map_err(|_| SamError::Malformed);
        }
    }
}

pub(crate) async fn send(conn: &mut Connection, command: &str) -> Result<(), SamError> {
    if command.len() > MAX_COMMAND {
        return Err(SamError::CommandTooLong);
    }
    let stream = conn.get_mut();
    stream.write_all(command.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}

// Sends `command` and reads the reply it expects.
pub(crate) async fn exchange(
    conn: &mut Connection,
    command: &str,
    expect: (&str, &str),
) -> Result<Reply, SamError> {
    send(conn, command).await?;
    Reply::parse(&read_line(conn).await?, expect)
}

// What libtorrent's `read_line` reads of a reply: its RESULT and VALUE.
// The session's private keys (`DESTINATION=` of `SESSION STATUS`) and every
// other key are passed over, never held.
//
// Every reply read here is one the SAM v3 specification defines with a
// RESULT: `HELLO REPLY`, `SESSION STATUS`, `STREAM STATUS` and `NAMING
// REPLY`. The lines it defines without one (`DEST REPLY`, `PONG`, `DATAGRAM
// RECEIVED`, `RAW RECEIVED`, an accepted peer's line) are never read as a
// `Reply`.
pub(crate) struct Reply {
    value: Option<String>,
}

impl Reply {
    // Parses `line`, which must open with `expect`'s two words: then
    // `KEY=value` pairs split on spaces, a value double-quoted when it holds
    // spaces. A RESULT other than OK is the bridge's refusal. A reply
    // carries exactly one RESULT: unlike libtorrent's, one with none, or
    // with a second, fails rather than passing for OK.
    pub(crate) fn parse(line: &str, expect: (&str, &str)) -> Result<Self, SamError> {
        let mut rest = line;
        for word in [expect.0, expect.1] {
            let (token, tail) = split(rest, ' ');
            if token != word {
                return Err(SamError::Malformed);
            }
            rest = tail;
        }
        let mut result = None;
        let mut value = None;
        loop {
            let (name, tail) = split(rest.trim_start_matches(' '), '=');
            if name.is_empty() {
                break;
            }
            let (text, tail) = match tail.strip_prefix('"') {
                Some(quoted) => split(quoted, '"'),
                None => split(tail, ' '),
            };
            match name {
                "RESULT" if result.is_some() => return Err(SamError::SecondResult),
                "RESULT" => result = Some(SamResult::of(text)),
                "VALUE" => value = Some(text.to_owned()),
                _ => {}
            }
            rest = tail;
        }
        match result {
            None => Err(SamError::NoResult),
            Some(Some(refused)) => Err(SamError::Refused(refused)),
            Some(None) => Ok(Self { value }),
        }
    }
    pub(crate) fn value(&self) -> Option<&str> {
        self.value.as_deref()
    }
}

// Splits at the first `separator`, as libtorrent's `split_string` does: the
// whole text when there is none.
fn split(text: &str, separator: char) -> (&str, &str) {
    match text.split_once(separator) {
        Some((head, tail)) => (head, tail),
        None => (text, ""),
    }
}

pub(crate) const HELLO: &str = "HELLO VERSION MIN=3.1 MAX=3.1\n";

// The lease set encryption types a session asks for, preferred first.
// The first ask is ML-KEM-768 with X25519 (type 6), then X25519 (type 4),
// as the SAM specification advises. It carries no ElGamal (type 0): a Java
// router refuses a list that mixes ElGamal with a post-quantum type.
// i2pd built without post-quantum support skips the types above 4. A
// router that refuses the hybrid list, by an error reply or by closing the
// connection, is asked again with X25519 and ElGamal.
pub(crate) const HYBRID_ENCRYPTION: &str = "6,4";
pub(crate) const CLASSIC_ENCRYPTION: &str = "4,0";

pub(crate) fn session_create(id: &str, options: &super::I2pSessionOptions, hybrid: bool) -> String {
    let encryption = if hybrid {
        HYBRID_ENCRYPTION
    } else {
        CLASSIC_ENCRYPTION
    };
    format!(
        "SESSION CREATE STYLE=STREAM ID={id} DESTINATION=TRANSIENT SIGNATURE_TYPE=7 \
         i2cp.leaseSetEncType={encryption} {}\n",
        options.sam_options()
    )
}

// `destination` is a whole destination in base64, or a checked `.i2p` or
// `.b32.i2p` name the router resolves itself.
pub(crate) fn stream_connect(id: &str, destination: &str) -> String {
    format!("STREAM CONNECT ID={id} DESTINATION={destination}\n")
}

pub(crate) fn stream_accept(id: &str) -> String {
    format!("STREAM ACCEPT ID={id}\n")
}

// `name` is a checked name (`super::provider::checked_name`) or `ME`.
pub(crate) fn naming_lookup(name: &str) -> String {
    format!("NAMING LOOKUP NAME={name}\n")
}

// The peer an accepted stream's first line names: its first word. SAM 3.1
// sends the destination alone; a later bridge appends `FROM_PORT=` and
// `TO_PORT=`, which are not part of it. A bridge may instead send a
// `STREAM STATUS` line with an error (the specification's "Errors After
// OK") and close: that is the bridge's failure, not a peer's.
pub(crate) fn accepted_peer(line: &str) -> Result<Destination, SamError> {
    if line.starts_with("STREAM STATUS") {
        Reply::parse(line, ("STREAM", "STATUS"))?;
        return Err(SamError::Malformed);
    }
    let (destination, _) = split(line, ' ');
    Ok(Destination::from_base64(destination)?)
}
