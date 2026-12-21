// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! KRPC messages of the I2P DHT (BEP 5 with the changes in i2p-www
//! `docs/applications/bittorrent.html`, "DHT"), read and written as
//! i2psnark (`KRPC.java`) and i2pd (`TorrentsDHT.cpp`) write and read them.
//!
//! - A message is bounded before it is read: its size, the depth of its
//!   lists and dictionaries, the number of values in it.
//! - Dictionary keys are taken in any order: i2pd writes them in the order
//!   it lists them, not sorted (`CreateDictionary`, Torrents.cpp:194-205;
//!   its get_peers reply puts `token` before `nodes`,
//!   TorrentsDHT.cpp:984-993). Ours are written sorted, as i2psnark's
//!   `TreeMap` writes them.
//! - Of a reply's `nodes`, the first 24 whole entries are read (i2psnark
//!   `receiveNodes`, three buckets' worth, KRPC.java:1410-1427); of its
//!   `values`, the first 72 of 32 bytes, others skipped (i2psnark
//!   `receivePeers`, twice `MAX_WANT`, KRPC.java:1433-1451).
//! - Unknown keys are skipped. An unknown message type or query method is
//!   refused.

use crate::core::hash_id::Id20;
use crate::network::DestHash;

use super::id::{COMPACT_NODE_LEN, CompactNode, ID_LEN, NodeFault, NodeId};

/// The largest message read: an I2P datagram body's bound
/// (`weaver_i2p_proto::datagram::MAX_BODY`).
pub(crate) const MAX_MESSAGE: usize = 16 * 1024;

/// The deepest nesting read. A reply's `values` list sits at depth 3; one
/// more is left for an unknown key's value.
const MAX_DEPTH: usize = 4;

/// The most values (strings, integers, lists, dictionaries) read in one
/// message. A full-size reply of 32-byte values holds under 500.
const MAX_ITEMS: usize = 1024;

/// The longest transaction id read (i2psnark `MsgID`, MsgID.java:19,34).
pub(crate) const MAX_TID: usize = 16;

/// The longest token read (i2psnark `Token`, Token.java:20,37).
pub(crate) const MAX_TOKEN: usize = 64;

/// The most nodes read from one reply.
pub(crate) const NODES_READ: usize = 24;

/// The most peers read from one reply.
pub(crate) const VALUES_READ: usize = 72;

/// The `port` an announce names. It is ignored on I2P; i2psnark names its
/// fixed one (KRPC.java:787-788, `TrackerClient.PORT`).
const ANNOUNCE_PORT: i64 = 6881;

/// Our transaction ids: 8 bytes, as both references draw theirs
/// (`MsgID`, KRPC.java:904; TorrentsDHT.cpp:885). i2pd ignores a reply whose
/// id is shorter (TorrentsDHT.cpp:710-714).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Tid(pub [u8; 8]);

/// A field of a message, named in a [`Fault`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Field {
    T,
    Y,
    Q,
    A,
    R,
    Id,
    Target,
    InfoHash,
    Token,
    Nodes,
    Values,
    NoSeed,
    Seed,
}

/// Why a message was not read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Fault {
    /// Longer than [`MAX_MESSAGE`].
    TooLarge,
    /// Nested deeper than [`MAX_DEPTH`].
    TooDeep,
    /// More than [`MAX_ITEMS`] values.
    TooManyItems,
    /// Not bencode, or bytes after the message.
    Malformed,
    /// A field the message needs is absent.
    Missing(Field),
    /// A field of the wrong type or length.
    Invalid(Field),
    /// A `y` other than `q`, `r`, `e`.
    UnknownKind,
    /// A query method other than the four.
    UnknownMethod,
}

/// A message read.
#[derive(Debug)]
pub(crate) struct Message<'a> {
    /// Its transaction id, 1 to [`MAX_TID`] bytes.
    pub tid: &'a [u8],
    pub body: Body<'a>,
}

#[derive(Debug)]
pub(crate) enum Body<'a> {
    Query {
        from: NodeId,
        query: Query<'a>,
    },
    Response(Response<'a>),
    /// An error reply. What it says is not read: the query it answers
    /// failed.
    Error,
}

/// A query's method and arguments.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Query<'a> {
    Ping,
    FindNode {
        target: [u8; ID_LEN],
    },
    GetPeers {
        info_hash: Id20,
        /// Seeds are not wanted (i2psnark, KRPC.java:762-764,1164-1167).
        noseed: bool,
    },
    AnnouncePeer {
        info_hash: Id20,
        token: &'a [u8],
        seed: bool,
    },
}

/// A reply. Its kind is the query it answers, matched by transaction id.
#[derive(Debug)]
pub(crate) struct Response<'a> {
    pub from: NodeId,
    /// 1 to [`MAX_TOKEN`] bytes.
    pub token: Option<&'a [u8]>,
    /// Whole compact nodes, at most [`NODES_READ`].
    nodes: &'a [u8],
    /// At most [`VALUES_READ`].
    pub values: Vec<DestHash>,
}

impl Response<'_> {
    /// The nodes the reply named, each checked.
    pub(crate) fn nodes(&self) -> impl Iterator<Item = Result<CompactNode, NodeFault>> + '_ {
        self.nodes
            .as_chunks::<COMPACT_NODE_LEN>()
            .0
            .iter()
            .map(CompactNode::parse)
    }
}

/// Reads one message.
pub(crate) fn decode(buf: &[u8]) -> Result<Message<'_>, Fault> {
    if buf.len() > MAX_MESSAGE {
        return Err(Fault::TooLarge);
    }
    let mut reader = Reader {
        buf,
        pos: 0,
        items: 0,
        depth: 0,
    };
    let mut tid = None;
    let mut kind = None;
    let mut method = None;
    let mut args = None;
    let mut reply = None;
    reader.open(b'd')?;
    while !reader.close()? {
        match reader.bytes()? {
            b"t" => tid = Some(reader.field_bytes(Field::T)?),
            b"y" => kind = Some(reader.field_bytes(Field::Y)?),
            b"q" => method = Some(reader.field_bytes(Field::Q)?),
            b"a" => args = Some(reader.fields(Field::A)?),
            b"r" => reply = Some(reader.fields(Field::R)?),
            // An error reply's `e` and any unknown key.
            _ => reader.skip()?,
        }
    }
    if reader.pos != buf.len() {
        return Err(Fault::Malformed);
    }
    let tid = tid.ok_or(Fault::Missing(Field::T))?;
    if tid.is_empty() || tid.len() > MAX_TID {
        return Err(Fault::Invalid(Field::T));
    }
    let body = match kind.ok_or(Fault::Missing(Field::Y))? {
        b"q" => {
            let args = args.ok_or(Fault::Missing(Field::A))?;
            let from = args.id()?;
            let query = match method.ok_or(Fault::Missing(Field::Q))? {
                b"ping" => Query::Ping,
                b"find_node" => Query::FindNode {
                    target: args.target.ok_or(Fault::Missing(Field::Target))?,
                },
                b"get_peers" => Query::GetPeers {
                    info_hash: args.info_hash()?,
                    noseed: args.noseed,
                },
                b"announce_peer" => Query::AnnouncePeer {
                    info_hash: args.info_hash()?,
                    token: args.token.ok_or(Fault::Missing(Field::Token))?,
                    seed: args.seed,
                },
                _ => return Err(Fault::UnknownMethod),
            };
            Body::Query { from, query }
        }
        b"r" => {
            let reply = reply.ok_or(Fault::Missing(Field::R))?;
            Body::Response(Response {
                from: reply.id()?,
                token: reply.token,
                nodes: reply.nodes,
                values: reply.values,
            })
        }
        b"e" => Body::Error,
        _ => return Err(Fault::UnknownKind),
    };
    Ok(Message { tid, body })
}

/// The fields of an `a` or `r` dictionary that are read.
#[derive(Default)]
struct Fields<'a> {
    id: Option<[u8; ID_LEN]>,
    target: Option<[u8; ID_LEN]>,
    info_hash: Option<[u8; 20]>,
    token: Option<&'a [u8]>,
    noseed: bool,
    seed: bool,
    nodes: &'a [u8],
    values: Vec<DestHash>,
}

impl Fields<'_> {
    fn id(&self) -> Result<NodeId, Fault> {
        self.id.map(NodeId::new).ok_or(Fault::Missing(Field::Id))
    }

    fn info_hash(&self) -> Result<Id20, Fault> {
        self.info_hash
            .map(Id20::new)
            .ok_or(Fault::Missing(Field::InfoHash))
    }
}

/// A bounded bencode reader over one message.
struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
    items: usize,
    depth: usize,
}

impl<'a> Reader<'a> {
    fn peek(&self) -> Option<u8> {
        self.buf.get(self.pos).copied()
    }

    fn item(&mut self) -> Result<(), Fault> {
        self.items += 1;
        if self.items > MAX_ITEMS {
            return Err(Fault::TooManyItems);
        }
        Ok(())
    }

    /// Opens a list (`l`) or dictionary (`d`).
    fn open(&mut self, tag: u8) -> Result<(), Fault> {
        if self.peek() != Some(tag) {
            return Err(Fault::Malformed);
        }
        self.item()?;
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(Fault::TooDeep);
        }
        self.pos += 1;
        Ok(())
    }

    /// Whether the open list or dictionary ends here; it is closed if so.
    fn close(&mut self) -> Result<bool, Fault> {
        match self.peek() {
            Some(b'e') => {
                self.pos += 1;
                self.depth -= 1;
                Ok(true)
            }
            Some(_) => Ok(false),
            None => Err(Fault::Malformed),
        }
    }

    /// Reads decimal digits up to `end`, at most `max` of them, with no
    /// leading zero.
    fn digits(&mut self, end: u8, max: usize) -> Result<u64, Fault> {
        let start = self.pos;
        let mut value: u64 = 0;
        loop {
            match self.peek() {
                Some(digit @ b'0'..=b'9') => {
                    if self.pos - start == max {
                        return Err(Fault::Malformed);
                    }
                    value = value * 10 + u64::from(digit - b'0');
                    self.pos += 1;
                }
                Some(byte) if byte == end => break,
                _ => return Err(Fault::Malformed),
            }
        }
        let len = self.pos - start;
        if len == 0 || (len > 1 && self.buf[start] == b'0') {
            return Err(Fault::Malformed);
        }
        self.pos += 1;
        Ok(value)
    }

    fn bytes(&mut self) -> Result<&'a [u8], Fault> {
        self.item()?;
        // Five digits cover every length below MAX_MESSAGE.
        let len = usize::try_from(self.digits(b':', 5)?).map_err(|_| Fault::Malformed)?;
        let end = self.pos.checked_add(len).ok_or(Fault::Malformed)?;
        let bytes = self.buf.get(self.pos..end).ok_or(Fault::Malformed)?;
        self.pos = end;
        Ok(bytes)
    }

    fn int(&mut self) -> Result<i64, Fault> {
        if self.peek() != Some(b'i') {
            return Err(Fault::Malformed);
        }
        self.item()?;
        self.pos += 1;
        let negative = self.peek() == Some(b'-');
        if negative {
            self.pos += 1;
        }
        let magnitude = self.digits(b'e', 18)?;
        let magnitude = i64::try_from(magnitude).map_err(|_| Fault::Malformed)?;
        match (negative, magnitude) {
            (true, 0) => Err(Fault::Malformed),
            (true, value) => Ok(-value),
            (false, value) => Ok(value),
        }
    }

    fn field_bytes(&mut self, field: Field) -> Result<&'a [u8], Fault> {
        match self.peek() {
            Some(b'0'..=b'9') => self.bytes(),
            _ => Err(Fault::Invalid(field)),
        }
    }

    fn field_array<const N: usize>(&mut self, field: Field) -> Result<[u8; N], Fault> {
        <[u8; N]>::try_from(self.field_bytes(field)?).map_err(|_| Fault::Invalid(field))
    }

    /// An integer flag: set when it is 1 (KRPC.java:1164-1167,1176-1178).
    fn flag(&mut self, field: Field) -> Result<bool, Fault> {
        match self.peek() {
            Some(b'i') => Ok(self.int()? == 1),
            _ => Err(Fault::Invalid(field)),
        }
    }

    /// Skips one value of any kind.
    fn skip(&mut self) -> Result<(), Fault> {
        match self.peek() {
            Some(b'i') => self.int().map(drop),
            Some(b'0'..=b'9') => self.bytes().map(drop),
            Some(b'l') => {
                self.open(b'l')?;
                while !self.close()? {
                    self.skip()?;
                }
                Ok(())
            }
            Some(b'd') => {
                self.open(b'd')?;
                while !self.close()? {
                    self.bytes()?;
                    self.skip()?;
                }
                Ok(())
            }
            _ => Err(Fault::Malformed),
        }
    }

    /// Reads an `a` or `r` dictionary.
    fn fields(&mut self, field: Field) -> Result<Fields<'a>, Fault> {
        if self.peek() != Some(b'd') {
            return Err(Fault::Invalid(field));
        }
        self.open(b'd')?;
        let mut fields = Fields::default();
        while !self.close()? {
            match self.bytes()? {
                b"id" => fields.id = Some(self.field_array(Field::Id)?),
                b"target" => fields.target = Some(self.field_array(Field::Target)?),
                b"info_hash" => fields.info_hash = Some(self.field_array(Field::InfoHash)?),
                b"token" => {
                    let token = self.field_bytes(Field::Token)?;
                    if token.is_empty() || token.len() > MAX_TOKEN {
                        return Err(Fault::Invalid(Field::Token));
                    }
                    fields.token = Some(token);
                }
                b"noseed" => fields.noseed = self.flag(Field::NoSeed)?,
                b"seed" => fields.seed = self.flag(Field::Seed)?,
                b"nodes" => {
                    let nodes = self.field_bytes(Field::Nodes)?;
                    let whole = (nodes.len() / COMPACT_NODE_LEN).min(NODES_READ);
                    fields.nodes = &nodes[..whole * COMPACT_NODE_LEN];
                }
                b"values" => fields.values = self.values()?,
                _ => self.skip()?,
            }
        }
        Ok(fields)
    }

    /// Reads a `values` list: the first [`VALUES_READ`] strings of 32
    /// bytes, the rest only checked.
    fn values(&mut self) -> Result<Vec<DestHash>, Fault> {
        if self.peek() != Some(b'l') {
            return Err(Fault::Invalid(Field::Values));
        }
        self.open(b'l')?;
        let mut values = Vec::new();
        while !self.close()? {
            let value = self.field_bytes(Field::Values)?;
            if values.len() < VALUES_READ
                && let Ok(hash) = <[u8; 32]>::try_from(value)
            {
                values.push(DestHash::new(hash));
            }
        }
        Ok(values)
    }
}

/// A query we send.
#[derive(Debug)]
pub(crate) enum Ask<'a> {
    Ping,
    FindNode {
        target: &'a [u8; ID_LEN],
    },
    GetPeers {
        info_hash: &'a Id20,
        noseed: bool,
    },
    AnnouncePeer {
        info_hash: &'a Id20,
        token: &'a [u8],
        seed: bool,
    },
}

/// A reply we send.
#[derive(Debug)]
pub(crate) enum Answer<'a> {
    /// To a ping or an announce: our id alone (KRPC.java:804-811;
    /// TorrentsDHT.cpp:698-701,919-925).
    Pong,
    /// To a find_node (no token) or a get_peers we hold no peers for.
    Nodes {
        token: Option<&'a [u8]>,
        nodes: &'a [CompactNode],
    },
    /// To a get_peers we hold peers for.
    Peers {
        token: &'a [u8],
        values: &'a [DestHash],
    },
}

/// A query as i2psnark writes one (`sendQuery` and its callers,
/// KRPC.java:721-795,878-904): keys sorted, `id` added to the arguments.
pub(crate) fn query(tid: &Tid, id: &NodeId, ask: &Ask<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(b'd');
    key(&mut out, b"a");
    out.push(b'd');
    key(&mut out, b"id");
    string(&mut out, id.as_bytes());
    let method: &[u8] = match ask {
        Ask::Ping => b"ping",
        Ask::FindNode { target } => {
            key(&mut out, b"target");
            string(&mut out, &target[..]);
            b"find_node"
        }
        Ask::GetPeers { info_hash, noseed } => {
            key(&mut out, b"info_hash");
            string(&mut out, &info_hash.0);
            if *noseed {
                key(&mut out, b"noseed");
                int(&mut out, 1);
            }
            b"get_peers"
        }
        Ask::AnnouncePeer {
            info_hash,
            token,
            seed,
        } => {
            key(&mut out, b"info_hash");
            string(&mut out, &info_hash.0);
            key(&mut out, b"port");
            int(&mut out, ANNOUNCE_PORT);
            key(&mut out, b"seed");
            int(&mut out, i64::from(*seed));
            key(&mut out, b"token");
            string(&mut out, token);
            b"announce_peer"
        }
    };
    out.push(b'e');
    key(&mut out, b"q");
    string(&mut out, method);
    key(&mut out, b"t");
    string(&mut out, &tid.0);
    key(&mut out, b"y");
    string(&mut out, b"q");
    out.push(b'e');
    out
}

/// A reply as i2psnark writes one (`sendResponse` and its callers,
/// KRPC.java:804-845,928-951): keys sorted, `id` added to the reply.
pub(crate) fn response(tid: &[u8], id: &NodeId, answer: &Answer<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(b'd');
    key(&mut out, b"r");
    out.push(b'd');
    key(&mut out, b"id");
    string(&mut out, id.as_bytes());
    match answer {
        Answer::Pong => {}
        Answer::Nodes { token, nodes } => {
            key(&mut out, b"nodes");
            decimal(&mut out, (nodes.len() * COMPACT_NODE_LEN) as u64);
            out.push(b':');
            for node in *nodes {
                node.write(&mut out);
            }
            if let Some(token) = token {
                key(&mut out, b"token");
                string(&mut out, token);
            }
        }
        Answer::Peers { token, values } => {
            key(&mut out, b"token");
            string(&mut out, token);
            key(&mut out, b"values");
            out.push(b'l');
            for value in *values {
                string(&mut out, value.as_bytes());
            }
            out.push(b'e');
        }
    }
    out.push(b'e');
    key(&mut out, b"t");
    string(&mut out, tid);
    key(&mut out, b"y");
    string(&mut out, b"r");
    out.push(b'e');
    out
}

fn key(out: &mut Vec<u8>, name: &[u8]) {
    string(out, name);
}

fn string(out: &mut Vec<u8>, bytes: &[u8]) {
    decimal(out, bytes.len() as u64);
    out.push(b':');
    out.extend_from_slice(bytes);
}

fn int(out: &mut Vec<u8>, value: i64) {
    out.push(b'i');
    if value < 0 {
        out.push(b'-');
    }
    decimal(out, value.unsigned_abs());
    out.push(b'e');
}

fn decimal(out: &mut Vec<u8>, mut value: u64) {
    let mut digits = [0; 20];
    let mut at = digits.len();
    loop {
        at -= 1;
        digits[at] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(&digits[at..]);
}

#[cfg(test)]
mod tests;
