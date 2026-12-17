// The SAM v3.1 line protocol, as libtorrent's `i2p_stream` speaks it
// (include/libtorrent/i2p_stream.hpp): one command line out, one reply line
// back, every line ending in `\n`.
//
// Everything the bridge sends is read under `MAX_LINE`: a longer line fails
// its connection before more of it is held.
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

// The read buffer a bridge connection keeps. A stream keeps it for its
// life, holding what the bridge sent past the reply line.
const READ_BUFFER: usize = 2 * 1024;

pub(crate) type Connection = BufReader<Box<dyn TunnelStream>>;

pub(crate) fn connection(stream: Box<dyn TunnelStream>) -> Connection {
    BufReader::with_capacity(READ_BUFFER, stream)
}

// How a bridge exchange failed.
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
    // The bridge answered with a RESULT other than OK.
    #[error("the SAM bridge answered {result}{}", message.as_ref().map(|m| format!(": {m}")).unwrap_or_default())]
    Refused {
        result: String,
        message: Option<String>,
    },
    #[error("the SAM bridge named a peer that is not an I2P destination: {0}")]
    Destination(#[from] DestinationError),
}

impl SamError {
    // Whether the bridge refused only the request, leaving the connection
    // in step: anything else leaves it unusable.
    pub(crate) fn is_refusal(&self) -> bool {
        matches!(self, Self::Refused { .. } | Self::Destination(_))
    }
    // Whether the bridge could not reach the peer or name asked for, which
    // is the destination's fault and not the bridge's.
    pub(crate) fn is_unreachable(&self) -> bool {
        matches!(self, Self::Refused { result, .. } if matches!(
            result.as_str(),
            "CANT_REACH_PEER" | "TIMEOUT" | "INVALID_KEY" | "KEY_NOT_FOUND" | "PEER_NOT_FOUND"
        ))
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

// A reply line: its two words, then `KEY=value` pairs, a value quoted when
// it holds spaces, as libtorrent's `read_line` splits them.
pub(crate) struct Reply {
    pairs: Vec<(String, String)>,
}

impl Reply {
    // Parses `line`, which must open with `expect`'s two words and carry
    // `RESULT=OK`; any other RESULT is the bridge's refusal.
    pub(crate) fn parse(line: &str, expect: (&str, &str)) -> Result<Self, SamError> {
        let mut rest = line;
        for word in [expect.0, expect.1] {
            let (token, tail) = split(rest, ' ');
            if token != word {
                return Err(SamError::Malformed);
            }
            rest = tail;
        }
        let mut pairs = Vec::new();
        loop {
            let (name, tail) = split(rest, '=');
            if name.is_empty() {
                break;
            }
            let (value, tail) = match tail.strip_prefix('"') {
                Some(quoted) => split(quoted, '"'),
                None => split(tail, ' '),
            };
            pairs.push((name.trim_start().to_owned(), value.to_owned()));
            rest = tail.trim_start_matches(' ');
        }
        let reply = Self { pairs };
        match reply.get("RESULT") {
            Some("OK") => Ok(reply),
            Some(result) => Err(SamError::Refused {
                result: result.to_owned(),
                message: reply.get("MESSAGE").map(str::to_owned),
            }),
            None => Err(SamError::Malformed),
        }
    }
    pub(crate) fn get(&self, name: &str) -> Option<&str> {
        self.pairs
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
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

pub(crate) fn session_create(id: &str, options: &super::I2pSessionOptions) -> String {
    format!(
        "SESSION CREATE STYLE=STREAM ID={id} DESTINATION=TRANSIENT SIGNATURE_TYPE=7 \
         i2cp.leaseSetEncType=4,0 {}\n",
        options.sam_options()
    )
}

pub(crate) fn stream_connect(id: &str, destination: &Destination) -> String {
    format!(
        "STREAM CONNECT ID={id} DESTINATION={}\n",
        destination.as_base64()
    )
}

pub(crate) fn stream_accept(id: &str) -> String {
    format!("STREAM ACCEPT ID={id}\n")
}

// `name` is a checked name (`super::provider::checked_name`) or `ME`.
pub(crate) fn naming_lookup(name: &str) -> String {
    format!("NAMING LOOKUP NAME={name}\n")
}

// The peer an accepted stream's first line names: under SAM 3.1 the line is
// the destination alone, as libtorrent reads it.
pub(crate) fn accepted_peer(line: &str) -> Result<Destination, SamError> {
    Ok(Destination::from_base64(line)?)
}
