// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a session on an I2P router answers its user: why a destination
//! was not reached, why a name was not, what the router cannot do, and how
//! a session ended. The built-in router and an external one answer with
//! these same causes. No value here names a destination, a hash or a name.

use std::{fmt, time::Duration};

/// The longest the built-in router looks a destination's lease set up for
/// one open. Every caller that bounds an open on I2P derives its own bound
/// from this one, so the lookup always ends, with its cause, first.
pub const LOOKUP_BOUND: Duration = Duration::from_secs(30);

/// Why a stream to a destination was not opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unreached {
    /// The floodfills asked answered that they hold no lease set for it.
    NotFound,
    /// No floodfill answered the lease-set lookup.
    NoReply,
    /// A lease set came back that cannot be used.
    Refused(Refusal),
    /// The session had no tunnels to send the lease-set lookup through.
    NoTunnels,
    /// The lease set was found, and the stream's SYN was not answered.
    Unanswered,
    /// The lease set was found, and the end-to-end session to the
    /// destination could not carry the open.
    Session,
    /// Not looked up: lookups for it missed three times within the last
    /// two minutes, the last for this cause.
    Recently(Missed),
}

/// How a lease-set lookup missed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Missed {
    NotFound,
    NoReply,
    Refused(Refusal),
}

impl Missed {
    /// The miss a lookup's cause counts as, if it is one.
    pub fn of(cause: Unreached) -> Option<Self> {
        match cause {
            Unreached::NotFound => Some(Self::NotFound),
            Unreached::NoReply => Some(Self::NoReply),
            Unreached::Refused(refusal) => Some(Self::Refused(refusal)),
            Unreached::NoTunnels
            | Unreached::Unanswered
            | Unreached::Session
            | Unreached::Recently(_) => None,
        }
    }

    pub fn cause(self) -> Unreached {
        match self {
            Self::NotFound => Unreached::NotFound,
            Self::NoReply => Unreached::NoReply,
            Self::Refused(refusal) => Unreached::Refused(refusal),
        }
    }
}

impl fmt::Display for Unreached {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => f.write_str("no floodfill asked holds its lease set"),
            Self::NoReply => f.write_str("no floodfill answered the lease set lookup"),
            Self::Refused(refusal) => write!(f, "its lease set was refused: {refusal}"),
            Self::NoTunnels => f.write_str("no tunnels to send the lease set lookup"),
            Self::Unanswered => f.write_str("the stream open was not answered"),
            Self::Session => f.write_str("no end-to-end session carried the open"),
            Self::Recently(missed) => write!(
                f,
                "its lookups missed three times in two minutes, last: {}",
                missed.cause()
            ),
        }
    }
}

impl std::error::Error for Unreached {}

/// Why a lease set a floodfill returned cannot be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// A lease set of a type other than LeaseSet2.
    Format(LeaseSetType),
    /// No X25519 or hybrid encryption key, such as an ElGamal key alone.
    Keys,
    /// It failed verification.
    Invalid,
    /// Every lease has ended.
    Expired,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Format(kind) => write!(f, "lease set type {} is not supported", kind.code()),
            Self::Keys => f.write_str("no supported encryption key"),
            Self::Invalid => f.write_str("failed verification"),
            Self::Expired => f.write_str("every lease has ended"),
        }
    }
}

/// The type of a lease set, as a database store names it in its low four
/// bits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseSetType {
    /// The original lease set (1).
    Original,
    /// LeaseSet2 (3), the one a router uses.
    LeaseSet2,
    /// An encrypted lease set (5).
    Encrypted,
    /// A meta lease set (7).
    Meta,
    /// Any other type.
    Unknown(u8),
}

impl LeaseSetType {
    /// The type `code` names.
    pub const fn of(code: u8) -> Self {
        match code {
            1 => Self::Original,
            3 => Self::LeaseSet2,
            5 => Self::Encrypted,
            7 => Self::Meta,
            code => Self::Unknown(code),
        }
    }

    /// The code that names the type.
    pub const fn code(self) -> u8 {
        match self {
            Self::Original => 1,
            Self::LeaseSet2 => 3,
            Self::Encrypted => 5,
            Self::Meta => 7,
            Self::Unknown(code) => code,
        }
    }
}

/// Why a name was not turned into a destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameFault {
    /// The router knows no destination by that name.
    Unknown,
    /// It is not a name the router reads: not an I2P host, a `.b32.i2p`
    /// name or a destination.
    Invalid,
    /// It is longer than [`MAX_NAME`], and was not looked up.
    TooLong,
}

impl fmt::Display for NameFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unknown => "unknown I2P name",
            Self::Invalid => "not an I2P name",
            Self::TooLong => "the I2P name is too long",
        })
    }
}

/// The longest name looked up, in bytes: a DNS name's limit.
pub const MAX_NAME: usize = 253;

/// Whether `host` is a name the router is asked to look up: an I2P host
/// (`example.i2p`) or a `.b32.i2p` name, of letters, digits, `-` and `.`,
/// at most [`MAX_NAME`] bytes. The length is checked first, so no part of
/// a longer name is read.
pub fn check_name(host: &str) -> Result<(), NameFault> {
    if host.len() > MAX_NAME {
        return Err(NameFault::TooLong);
    }
    let label = host
        .len()
        .checked_sub(4)
        .filter(|&at| host.is_char_boundary(at) && host[at..].eq_ignore_ascii_case(".i2p"))
        .map(|at| &host[..at])
        .ok_or(NameFault::Invalid)?;
    if label.is_empty()
        || !host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'.')
    {
        return Err(NameFault::Invalid);
    }
    Ok(())
}

/// The kinds of datagram a session sends and receives.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DatagramKind {
    /// Raw: no sender, no signature.
    Raw,
    /// Datagram1: the sender's destination and its signature of the
    /// payload alone. Any destination it reaches can send the same bytes
    /// on to another.
    Datagram1,
    /// Datagram2: the sender's destination, signed, replayable-checked.
    Datagram2,
    /// Datagram3: the sender's hash, unsigned.
    Datagram3,
}

impl DatagramKind {
    /// Every kind.
    pub const ALL: [Self; 4] = [Self::Raw, Self::Datagram1, Self::Datagram2, Self::Datagram3];

    const fn bit(self) -> u8 {
        match self {
            Self::Raw => 1,
            Self::Datagram2 => 2,
            Self::Datagram3 => 4,
            Self::Datagram1 => 8,
        }
    }
}

impl fmt::Display for DatagramKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Raw => "raw datagrams",
            Self::Datagram1 => "Datagram1",
            Self::Datagram2 => "Datagram2",
            Self::Datagram3 => "Datagram3",
        })
    }
}

/// A set of datagram kinds.
#[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct DatagramKinds(u8);

impl DatagramKinds {
    /// No kind.
    pub const NONE: Self = Self(0);

    /// This set with `kind`.
    pub const fn with(self, kind: DatagramKind) -> Self {
        Self(self.0 | kind.bit())
    }

    /// Whether `kind` is in the set.
    pub const fn has(self, kind: DatagramKind) -> bool {
        self.0 & kind.bit() != 0
    }

    /// Whether the set holds no kind.
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// The first kind of this set that `other` lacks.
    pub fn beyond(self, other: Self) -> Option<DatagramKind> {
        DatagramKind::ALL
            .into_iter()
            .find(|&kind| self.has(kind) && !other.has(kind))
    }
}

impl fmt::Debug for DatagramKinds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set()
            .entries(DatagramKind::ALL.into_iter().filter(|kind| self.has(*kind)))
            .finish()
    }
}

/// What a session on a router can do beyond streams and names. What it
/// sends and what it takes are told apart per kind: a DHT node starts only
/// where queries go out and come in as Datagram1 and answers raw both
/// ways.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Capabilities {
    /// The datagram kinds a bound port sends.
    pub sends: DatagramKinds,
    /// The datagram kinds a port can be bound to take.
    pub takes: DatagramKinds,
}

/// How a datagram a session sends names its sender to the destination it
/// goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sender {
    /// Raw: the payload alone, no sender named. A DHT reply, error and
    /// announce go so, to the asker's port after its query port (i2psnark,
    /// i2pd).
    Raw,
    /// Datagram1: our whole destination, signed over the payload alone,
    /// for any destination. A DHT query goes so (i2psnark, i2pd).
    Repliable,
    /// Datagram2: our whole destination, signed for that destination only.
    Signed,
    /// Datagram3: our hash, unsigned.
    Hashed,
}

impl Sender {
    /// The kind of datagram it is sent as.
    pub const fn kind(self) -> DatagramKind {
        match self {
            Self::Raw => DatagramKind::Raw,
            Self::Repliable => DatagramKind::Datagram1,
            Self::Signed => DatagramKind::Datagram2,
            Self::Hashed => DatagramKind::Datagram3,
        }
    }
}

/// Which of a router's users an open is for, so the router shares its
/// pending opens fairly between them: one per torrent, given at add and
/// kept for the run, and [`Caller::SHARED`] for every other user. It is no
/// identity, and is never written out.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Caller(u32);

impl Caller {
    /// The one key of every user that is not a torrent.
    pub const SHARED: Self = Self(u32::MAX);

    /// The key of the user at index `index`, its low 32 bits.
    pub fn of_index(index: usize) -> Self {
        let bytes = index.to_le_bytes();
        Self(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    /// The key as a number, for a router's own tables.
    pub const fn index(self) -> u32 {
        self.0
    }
}

impl fmt::Debug for Caller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Caller")
    }
}

/// What an open sends before anything else on its stream, at most
/// [`FirstBytes::MAX`] bytes: the opening message of the protocol it
/// carries, so a peer that reads that message before it answers has it
/// with the stream's first packet. [`FirstBytes::NONE`] for an open with
/// nothing to say first.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct FirstBytes<'a>(&'a [u8]);

impl<'a> FirstBytes<'a> {
    /// The most an open sends first: room beside a SYN in its signed
    /// packet, and more than a BitTorrent handshake's 68 bytes.
    pub const MAX: usize = 128;

    /// Nothing to send first.
    pub const NONE: FirstBytes<'static> = FirstBytes(&[]);

    /// `bytes` to send first, or `None` past [`Self::MAX`].
    pub fn new(bytes: &'a [u8]) -> Option<Self> {
        (bytes.len() <= Self::MAX).then_some(Self(bytes))
    }

    /// The bytes to send first.
    pub fn bytes(self) -> &'a [u8] {
        self.0
    }

    /// Whether there is nothing to send first.
    pub fn is_empty(self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for FirstBytes<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FirstBytes({} bytes)", self.0.len())
    }
}

/// A datagram a bound port received: its kind, who sent it, from which of
/// its ports, and what it holds. A port receives only the kinds it was
/// bound for.
pub struct Received {
    pub kind: DatagramKind,
    /// Who sent it; never a hash the datagram only claims.
    pub peer: Origin,
    pub from_port: u16,
    pub payload: bytes::Bytes,
}

/// Who sent a datagram, as far as the router can tell.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// Raw: the destination whose session carried it. Datagram1: the
    /// signer the datagram was verified against, which is that destination
    /// too when a session named it.
    Known(crate::DestHash),
    /// A raw datagram whose garlic opened a session with no lease set and
    /// no session held its key: nothing names its sender, as i2pd hands
    /// one on (Garlic.cpp:545-551).
    Unnamed,
}

impl Origin {
    /// The sender, when one is named.
    pub fn known(self) -> Option<crate::DestHash> {
        match self {
            Self::Known(hash) => Some(hash),
            Self::Unnamed => None,
        }
    }
}

// A sender's destination is never written.
impl fmt::Debug for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Known(_) => f.write_str("Known"),
            Self::Unnamed => f.write_str("Unnamed"),
        }
    }
}

// A datagram names no destination when written.
impl fmt::Debug for Received {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Received")
            .field("kind", &self.kind)
            .field("from_port", &self.from_port)
            .field("len", &self.payload.len())
            .finish_non_exhaustive()
    }
}

/// What a router does not do, asked of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unsupported {
    /// Datagrams of this kind.
    Datagrams(DatagramKind),
    /// HTTPS to an I2P host.
    Https,
}

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Datagrams(kind) => write!(f, "{kind} are not supported on this I2P route"),
            Self::Https => f.write_str("HTTPS to an I2P host is not supported"),
        }
    }
}

/// A RESULT other than OK in a SAM v3 reply, as libtorrent's `i2p_error`
/// names them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SamResult {
    CantReachPeer,
    I2pError,
    InvalidKey,
    InvalidId,
    Timeout,
    KeyNotFound,
    DuplicatedId,
    DuplicatedDest,
    PeerNotFound,
    LeasesetNotFound,
    NoVersion,
    /// Any other RESULT.
    Unknown,
}

impl SamResult {
    /// The result a reply's `RESULT=` value names; None for OK.
    pub fn of(result: &str) -> Option<Self> {
        Some(match result {
            "OK" => return None,
            "CANT_REACH_PEER" => Self::CantReachPeer,
            "I2P_ERROR" => Self::I2pError,
            "INVALID_KEY" => Self::InvalidKey,
            "INVALID_ID" => Self::InvalidId,
            "TIMEOUT" => Self::Timeout,
            "KEY_NOT_FOUND" => Self::KeyNotFound,
            "DUPLICATED_ID" => Self::DuplicatedId,
            "DUPLICATED_DEST" => Self::DuplicatedDest,
            "PEER_NOT_FOUND" => Self::PeerNotFound,
            "LEASESET_NOT_FOUND" => Self::LeasesetNotFound,
            "NOVERSION" => Self::NoVersion,
            _ => Self::Unknown,
        })
    }

    /// The `RESULT=` value that names it; None for one not known.
    pub const fn code(self) -> Option<&'static str> {
        Some(match self {
            Self::CantReachPeer => "CANT_REACH_PEER",
            Self::I2pError => "I2P_ERROR",
            Self::InvalidKey => "INVALID_KEY",
            Self::InvalidId => "INVALID_ID",
            Self::Timeout => "TIMEOUT",
            Self::KeyNotFound => "KEY_NOT_FOUND",
            Self::DuplicatedId => "DUPLICATED_ID",
            Self::DuplicatedDest => "DUPLICATED_DEST",
            Self::PeerNotFound => "PEER_NOT_FOUND",
            Self::LeasesetNotFound => "LEASESET_NOT_FOUND",
            Self::NoVersion => "NOVERSION",
            Self::Unknown => return None,
        })
    }
}

impl SamResult {
    /// What the result of a `STREAM CONNECT` says of the open, in the
    /// seam's causes: a lease set no one holds is not found, a SYN no one
    /// answered is unanswered, and the router's own failures stay its own.
    pub const fn open_fault(self) -> Fault {
        match self {
            Self::LeasesetNotFound | Self::PeerNotFound => Fault::Unreached(Unreached::NotFound),
            Self::CantReachPeer | Self::Timeout => Fault::Unreached(Unreached::Unanswered),
            Self::InvalidKey => Fault::Name(NameFault::Invalid),
            Self::KeyNotFound => Fault::Name(NameFault::Unknown),
            Self::I2pError
            | Self::InvalidId
            | Self::DuplicatedId
            | Self::DuplicatedDest
            | Self::NoVersion
            | Self::Unknown => Fault::Router(RouterFault::Sam(self)),
        }
    }
}

impl fmt::Display for SamResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code().unwrap_or("an unknown result"))
    }
}

/// How an exchange with an external router failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouterFault {
    /// It could not be reached.
    Unreachable,
    /// It answered a RESULT other than OK.
    Sam(SamResult),
    /// It broke its protocol.
    Protocol(Protocol),
    /// The connection to it failed.
    Transport(std::io::ErrorKind),
}

impl fmt::Display for RouterFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreachable => f.write_str("the SAM bridge could not be reached"),
            Self::Sam(result) => write!(f, "the SAM bridge answered {result}"),
            Self::Protocol(protocol) => write!(f, "{protocol}"),
            Self::Transport(kind) => write!(f, "the SAM bridge connection failed: {kind}"),
        }
    }
}

/// How an external router broke its protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    /// It closed the connection.
    Closed,
    /// It sent a line past the bound on one.
    LineTooLong,
    /// It sent a reply that does not parse.
    Malformed,
    /// A command to it would be past the bound on one.
    CommandTooLong,
    /// It named a peer that is not an I2P destination.
    NotADestination,
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Closed => "the SAM bridge closed the connection",
            Self::LineTooLong => "the SAM bridge sent a line that is too long",
            Self::Malformed => "the SAM bridge sent a malformed reply",
            Self::CommandTooLong => "the SAM command would be too long",
            Self::NotADestination => "the SAM bridge named a peer that is not an I2P destination",
        })
    }
}

/// Why a router cannot start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Blocked {
    /// It has no bootstrap sources.
    NeedsSources,
    NeedsDns,
    /// Its bootstrap sources are invalid.
    InvalidSources,
    /// Bootstrapping failed.
    BootstrapFailed,
    /// Its identity cannot be read.
    UnreadableIdentity,
    /// It has no transport to use.
    NoTransport,
    /// Its storage is unavailable.
    Storage,
    /// Its own record cannot be built from its identity.
    LocalRecord,
}

impl fmt::Display for Blocked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NeedsSources => "it has no bootstrap sources",
            Self::NeedsDns => "it has no DNS profile for its bootstrap sources",
            Self::InvalidSources => "its bootstrap sources are invalid",
            Self::BootstrapFailed => "bootstrapping failed",
            Self::UnreadableIdentity => "its identity cannot be read",
            Self::NoTransport => "it has no transport to use",
            Self::Storage => "its storage is unavailable",
            Self::LocalRecord => "its own record cannot be built",
        })
    }
}

/// Why the router is not up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouterDownCause {
    /// It stopped while the session was in use.
    Ended,
    /// The route is stopping, or let the router go.
    Stopped,
    /// It is not running, and a probe does not start it.
    NotRunning,
    /// It cannot start, for this reason.
    Blocked(Blocked),
    /// It failed to start, or to take new settings.
    Failed,
}

impl fmt::Display for RouterDownCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ended => f.write_str("the I2P router stopped"),
            Self::Stopped => f.write_str("the I2P route is stopping"),
            Self::NotRunning => f.write_str("the I2P router is not running"),
            Self::Blocked(reason) => write!(f, "the I2P router cannot start: {reason}"),
            Self::Failed => f.write_str("the I2P router failed to start"),
        }
    }
}

/// How a session ended. A session that ended stays ended: the next one is
/// a new generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lost {
    /// The router is not up, for this reason.
    RouterDown(RouterDownCause),
    /// The router closed the session.
    Closed,
    /// The route let the session go.
    Revoked,
    /// The external router's control connection failed.
    Control(RouterFault),
}

impl fmt::Display for Lost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RouterDown(cause) => write!(f, "{cause}"),
            Self::Closed => f.write_str("the I2P session was closed"),
            Self::Revoked => f.write_str("the route let the I2P session go"),
            Self::Control(fault) => write!(f, "the I2P session was lost: {fault}"),
        }
    }
}

/// Why no session is up to open on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoSessionCause {
    /// None was opened.
    NotOpened,
    /// One was up and ended, and none is up since.
    Ended,
    /// The leg, or its session, was shut down.
    Shut,
}

impl fmt::Display for NoSessionCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotOpened => "none was opened",
            Self::Ended => "the last one ended",
            Self::Shut => "it was shut down",
        })
    }
}

/// Which of a router's tables has no room.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Table {
    /// The address's own: its streams, dials, lookups and ports, which the
    /// router does not tell apart.
    Address,
    /// Garlic sessions with peers.
    Sessions,
    /// Records of peers.
    Records,
    /// Names given to destinations.
    Names,
    /// The datagram port asked for is bound already.
    Ports,
}

impl fmt::Display for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Address => "the I2P address is at capacity",
            Self::Sessions => "no room for another I2P garlic session",
            Self::Records => "no room for another I2P peer record",
            Self::Names => "the I2P name table is full",
            Self::Ports => "the I2P datagram port is bound already",
        })
    }
}

/// Why a session operation failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The destination was not reached.
    Unreached(Unreached),
    /// The name was not turned into a destination.
    Name(NameFault),
    /// The session is still opening.
    NotReady,
    /// No session is up to open on, for this reason. How one ended is the
    /// session's state, not the open's answer.
    NoSession(NoSessionCause),
    /// The session ended.
    Lost(Lost),
    /// The router has no room in this table.
    Busy(Table),
    /// The session's settings are not ones the router takes.
    Settings,
    /// The random source failed.
    Random,
    /// The router does not do it.
    Unsupported(Unsupported),
    /// A datagram past the largest a session sends.
    DatagramTooLarge { max: usize },
    /// The external router failed.
    Router(RouterFault),
}

impl Fault {
    /// Whether the far side is at fault: the destination or its name, not
    /// the router or the route. A lookup our session had no tunnels to send
    /// never asked after the destination, so it is not.
    pub const fn is_destinations(&self) -> bool {
        match self {
            Self::Unreached(
                Unreached::NotFound
                | Unreached::NoReply
                | Unreached::Refused(_)
                | Unreached::Unanswered
                | Unreached::Session
                | Unreached::Recently(_),
            )
            | Self::Name(_) => true,
            Self::Unreached(Unreached::NoTunnels)
            | Self::NotReady
            | Self::NoSession(_)
            | Self::Lost(_)
            | Self::Busy(_)
            | Self::Settings
            | Self::Random
            | Self::Unsupported(_)
            | Self::DatagramTooLarge { .. }
            | Self::Router(_) => false,
        }
    }

    /// Whether the router or the session is at fault: what a route holds
    /// against the leg. The far side's faults and what was asked of the
    /// router that it does not do are not, nor is a session with no tunnels
    /// at the moment: it builds them again by itself.
    pub const fn is_routers(&self) -> bool {
        match self {
            Self::NotReady
            | Self::NoSession(_)
            | Self::Lost(_)
            | Self::Busy(_)
            | Self::Settings
            | Self::Random
            | Self::Router(_) => true,
            Self::Unreached(_)
            | Self::Name(_)
            | Self::Unsupported(_)
            | Self::DatagramTooLarge { .. } => false,
        }
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreached(cause) => write!(f, "I2P destination unreachable: {cause}"),
            Self::Name(fault) => write!(f, "{fault}"),
            Self::NotReady => f.write_str("the I2P session is still opening"),
            Self::NoSession(cause) => write!(f, "no I2P session is up: {cause}"),
            Self::Lost(lost) => write!(f, "{lost}"),
            Self::Busy(table) => write!(f, "{table}"),
            Self::Settings => f.write_str("invalid I2P tunnel settings"),
            Self::Random => f.write_str("random source unavailable"),
            Self::Unsupported(what) => write!(f, "{what}"),
            Self::DatagramTooLarge { max } => {
                write!(f, "an I2P datagram is at most {max} bytes")
            }
            Self::Router(fault) => write!(f, "{fault}"),
        }
    }
}

impl std::error::Error for Fault {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lease_set_type_reads_back_as_its_code() {
        for code in 0..16 {
            assert_eq!(LeaseSetType::of(code).code(), code);
        }
        assert_eq!(LeaseSetType::of(5), LeaseSetType::Encrypted);
    }

    #[test]
    fn a_sam_result_reads_back_as_its_code() {
        for code in [
            "CANT_REACH_PEER",
            "I2P_ERROR",
            "INVALID_KEY",
            "INVALID_ID",
            "TIMEOUT",
            "KEY_NOT_FOUND",
            "DUPLICATED_ID",
            "DUPLICATED_DEST",
            "PEER_NOT_FOUND",
            "LEASESET_NOT_FOUND",
            "NOVERSION",
        ] {
            assert_eq!(SamResult::of(code).unwrap().code(), Some(code));
        }
        assert_eq!(SamResult::of("OK"), None);
        assert_eq!(SamResult::of("SOMETHING"), Some(SamResult::Unknown));
        assert_eq!(SamResult::Unknown.code(), None);
        assert!(SamResult::LeasesetNotFound.open_fault().is_destinations());
        assert!(SamResult::CantReachPeer.open_fault().is_destinations());
        assert!(!SamResult::I2pError.open_fault().is_destinations());
        assert!(Fault::Router(RouterFault::Sam(SamResult::I2pError)).is_routers());
        assert!(!Fault::Unsupported(Unsupported::Https).is_routers());
    }

    // A lookup with no tunnels to go through is our session's fault, not
    // the destination's, and the route holds nothing against the leg for
    // it. Every other way a destination was not reached is the far side's.
    #[test]
    fn a_session_with_no_tunnels_is_no_fault_of_the_destination_or_the_leg() {
        let no_tunnels = Fault::Unreached(Unreached::NoTunnels);
        assert!(!no_tunnels.is_destinations());
        assert!(!no_tunnels.is_routers());
        for cause in [
            Unreached::NotFound,
            Unreached::NoReply,
            Unreached::Refused(Refusal::Expired),
            Unreached::Unanswered,
            Unreached::Session,
            Unreached::Recently(Missed::NotFound),
        ] {
            assert!(Fault::Unreached(cause).is_destinations(), "{cause}");
            assert!(!Fault::Unreached(cause).is_routers(), "{cause}");
        }
    }

    #[test]
    fn a_set_of_datagram_kinds_holds_what_it_was_given() {
        let set = DatagramKinds::NONE.with(DatagramKind::Datagram3);
        assert!(set.has(DatagramKind::Datagram3));
        assert!(!set.has(DatagramKind::Raw));
        assert_eq!(format!("{set:?}"), "{Datagram3}");
        let both = DatagramKinds::NONE
            .with(DatagramKind::Raw)
            .with(DatagramKind::Datagram1);
        assert_eq!(format!("{both:?}"), "{Raw, Datagram1}");
        assert!(DatagramKinds::NONE.is_empty() && !both.is_empty());
        assert_eq!(both.beyond(set), Some(DatagramKind::Raw));
        assert_eq!(
            set.with(DatagramKind::Datagram1).beyond(both),
            Some(DatagramKind::Datagram3)
        );
        assert_eq!(both.beyond(both), None);
        assert_eq!(Sender::Repliable.kind(), DatagramKind::Datagram1);
        assert_eq!(Sender::Raw.kind(), DatagramKind::Raw);
    }
}
