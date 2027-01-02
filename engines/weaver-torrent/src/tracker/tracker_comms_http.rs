// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use crate::EncryptionPolicy;
use crate::buffers::ByteBuf;
use crate::core::net::{
    ClientShape, ClientUse, HttpClients, HttpTarget, NamedBy, NoI2p, Resolved, Resolver,
    is_i2p_name, is_idna, is_public, stamped_in,
};
use crate::reply::Reply;
use crate::tracker::shape::AnnounceShape;
use crate::tracker::tracker_comms::{NotPublic, Reachable, Unanswered, only_reachable};
use anyhow::Context;
use either::Either;
use futures::StreamExt;
use serde::Deserializer;
use serde_derive::Deserialize;
use std::{
    marker::PhantomData,
    net::{IpAddr, SocketAddr, SocketAddrV4, SocketAddrV6},
    time::Duration,
};
use tokio::time::Instant;
use weaver_tunnel::i2p::http::{HttpFault, I2pGetEnd, Opened, Progress};

use crate::core::{
    compact_ip::{CompactListInBuffer, CompactSerialize, CompactSerializeFixedLen},
    hash_id::Id20,
};

/// The `event` of an announce (BEP 3). A regular re-announce carries none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrackerRequestEvent {
    Started,
    Stopped,
    Completed,
    /// A regular announce of a torrent that has every piece it wants and
    /// is not a seed (BEP 21; libtorrent `torrent::announce_with_tracker`).
    Paused,
}

pub struct TrackerRequest<'a> {
    pub info_hash: &'a Id20,
    pub peer_id: &'a Id20,
    pub event: Option<TrackerRequestEvent>,
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    /// Bytes that failed their hash check.
    pub corrupt: u64,
    /// Bytes received and not used.
    pub redundant: u64,
    pub compact: bool,
    pub no_peer_id: bool,
    /// How many peers to ask for.
    pub numwant: u32,
    pub key: Option<u32>,
    /// The `tracker id` this tracker gave in an earlier answer.
    pub trackerid: Option<&'a [u8]>,
    /// The encryption our connections are made under: a policy that
    /// encrypts says `supportcrypto`, and one that only encrypts says
    /// `requirecrypto` too.
    pub encryption: EncryptionPolicy,
    /// The public addresses this session announces from, which libtorrent
    /// lists for a private torrent as `ipv4` and `ipv6`
    /// (`torrent::announce_with_tracker`). Only a shape whose fields name
    /// them says them.
    pub own_addrs: &'a [IpAddr],
}

#[derive(Deserialize, Debug)]
pub struct TrackerError<'a> {
    #[serde(rename = "failure reason", borrow)]
    pub failure_reason: ByteBuf<'a>,
    /// How long until the tracker may be asked again, when it says.
    #[serde(default, deserialize_with = "optional_interval")]
    pub interval: Option<Duration>,
}

/// The longest interval a tracker may ask for. libtorrent holds a
/// tracker's intervals as `seconds32` (`tracker_response`,
/// `parse_tracker_response`), so none is longer than this; a longer one is
/// taken as this, and no announce time reckoned from it can overflow.
pub(crate) const MAX_INTERVAL: Duration = Duration::from_secs(i32::MAX as u64);

/// A tracker's interval, in seconds, at most [`MAX_INTERVAL`].
fn interval<'de, D: Deserializer<'de>>(de: D) -> Result<Duration, D::Error> {
    let secs: u64 = serde::Deserialize::deserialize(de)?;
    Ok(Duration::from_secs(secs).min(MAX_INTERVAL))
}

/// The `interval` of an answer that names none (libtorrent
/// `parse_tracker_response`).
pub(crate) const DEFAULT_INTERVAL: Duration = Duration::from_secs(1800);

fn default_interval() -> Duration {
    DEFAULT_INTERVAL
}

/// The `min interval` of an answer that names none (libtorrent
/// `parse_tracker_response`).
const DEFAULT_MIN_INTERVAL: Duration = Duration::from_secs(30);

fn default_min_interval() -> Duration {
    DEFAULT_MIN_INTERVAL
}

/// As [`interval`], for one a refusal may leave out.
fn optional_interval<'de, D: Deserializer<'de>>(de: D) -> Result<Option<Duration>, D::Error> {
    let secs: Option<u64> = serde::Deserialize::deserialize(de)?;
    Ok(secs.map(|secs| Duration::from_secs(secs).min(MAX_INTERVAL)))
}

pub enum Peers<'a, AddrType> {
    DictPeers(Vec<SocketAddr>),
    Compact(CompactListInBuffer<ByteBuf<'a>, AddrType>),
}

impl<'a, AddrType> std::fmt::Debug for Peers<'a, AddrType>
where
    AddrType:
        std::fmt::Debug + CompactSerialize + CompactSerializeFixedLen + Copy + Into<SocketAddr>,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

impl<'a, AddrType> Default for Peers<'a, AddrType> {
    fn default() -> Self {
        Self::DictPeers(Default::default())
    }
}

impl<'a, AddrType> Peers<'a, AddrType>
where
    AddrType: CompactSerialize + CompactSerializeFixedLen + Copy + Into<SocketAddr>,
{
    fn iter(&self) -> impl Iterator<Item = SocketAddr> {
        match self {
            Peers::DictPeers(a) => Either::Left(a.iter().copied()),
            Peers::Compact(l) => Either::Right(l.iter().map(Into::into)),
        }
    }
}

impl<'a, 'de, AddrType> serde::de::Deserialize<'de> for Peers<'a, AddrType>
where
    AddrType: CompactSerialize + CompactSerializeFixedLen + Into<SocketAddr> + 'static,
    'de: 'a,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct DictPeer {
            #[serde(deserialize_with = "ip_from_str")]
            ip: IpAddr,
            port: u16,
        }

        // The address comes as a string and parses as `IpAddr` text.
        fn ip_from_str<'de, D: Deserializer<'de>>(deserializer: D) -> Result<IpAddr, D::Error> {
            struct IpVisitor;
            impl serde::de::Visitor<'_> for IpVisitor {
                type Value = IpAddr;

                fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                    formatter.write_str("a string")
                }

                fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<IpAddr, E> {
                    v.parse().map_err(E::custom)
                }
            }
            deserializer.deserialize_str(IpVisitor)
        }

        struct Visitor<'a, 'de, AddrType> {
            phantom: std::marker::PhantomData<&'de &'a AddrType>,
        }
        impl<'a, 'de, AddrType> serde::de::Visitor<'de> for Visitor<'a, 'de, AddrType>
        where
            AddrType: CompactSerialize + CompactSerializeFixedLen + Into<SocketAddr>,
        {
            type Value = Peers<'de, AddrType>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a list of peers in dict or compact format")
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut addrs = Vec::new();
                while let Some(peer) = seq.next_element::<DictPeer>()? {
                    addrs.push(SocketAddr::from((peer.ip, peer.port)))
                }
                Ok(Peers::DictPeers(addrs))
            }

            fn visit_borrowed_bytes<E>(self, v: &'de [u8]) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(Peers::Compact(CompactListInBuffer::new_from_buf(v.into())))
            }
        }
        deserializer.deserialize_any(Visitor {
            phantom: PhantomData,
        })
    }
}

/// A tracker's accepted answer, its `peers` read as `P`: by default as
/// BEP 3 and BEP 23 write them, as [`I2pPeers`] from a tracker on I2P.
#[derive(Deserialize, Debug)]
#[serde(bound(deserialize = "'de: 'a, P: serde::Deserialize<'de> + Default"))]
pub struct TrackerResponse<'a, P = Peers<'a, SocketAddrV4>> {
    /// Shown beside the tracker, the announce accepted (libtorrent
    /// `parse_tracker_response` reads it into `announce_entry::message`).
    #[serde(rename = "warning message", borrow)]
    pub warning_message: Option<ByteBuf<'a>>,
    pub complete: Option<u64>,
    /// Downloads the tracker has seen finish (libtorrent
    /// `parse_tracker_response` reads `downloaded`).
    pub downloaded: Option<u64>,
    #[serde(default = "default_interval", deserialize_with = "interval")]
    pub interval: Duration,
    #[serde(
        rename = "min interval",
        default = "default_min_interval",
        deserialize_with = "interval"
    )]
    pub min_interval: Duration,
    /// To be sent back as `trackerid` on every later announce to this tracker.
    #[serde(rename = "tracker id", borrow)]
    pub tracker_id: Option<ByteBuf<'a>>,
    pub incomplete: Option<u64>,
    /// IPv4 peers when compact (BEP 23), or peers of either family as
    /// dictionaries. Absent when the tracker lists only IPv6 peers.
    #[serde(default)]
    pub peers: P,
    /// IPv6 peers (BEP 7).
    #[serde(default, borrow)]
    pub peers6: Peers<'a, SocketAddrV6>,
    /// Our address as the tracker saw it (BEP 24), compact: 4 bytes for
    /// IPv4, 16 for IPv6 (libtorrent `parse_tracker_response`).
    #[serde(rename = "external ip", default, borrow)]
    pub external_ip: Option<ByteBuf<'a>>,
}

impl TrackerResponse<'_> {
    pub fn iter_peers(&self) -> impl Iterator<Item = SocketAddr> {
        self.peers.iter().chain(self.peers6.iter())
    }
}

impl<P> TrackerResponse<'_, P> {
    /// The `external ip` the answer gave, None when it gave none or one of
    /// neither length.
    pub fn external_ip(&self) -> Option<IpAddr> {
        let bytes: &[u8] = self.external_ip.as_ref()?.as_ref();
        match bytes.len() {
            4 => <[u8; 4]>::try_from(bytes).ok().map(IpAddr::from),
            16 => <[u8; 16]>::try_from(bytes).ok().map(IpAddr::from),
            _ => None,
        }
    }
}

/// The `peers` of a tracker on I2P's answer. A string is the hash of each
/// peer's destination, 32 bytes apiece, a short one at its end left out;
/// libtorrent 2.1 refuses a string whose length is not a multiple of 32
/// (`parse_tracker_response`, src/http_tracker_connection.cpp:46-50,
/// 605-609). A list holds dictionaries
/// whose `ip` is a whole destination in I2P base64, with or without
/// `.i2p`, or a `.b32.i2p` name, or holds 32-byte hashes (i2psnark
/// `TrackerInfo.getPeers`, `PeerID(Map)`; libtorrent `torrent::tracker_response`
/// hands the destination to SAM). Either is taken as the destination's
/// hash, computed here, so either router dials it as it dials a compact
/// entry. A dictionary naming its peer by any other `.i2p` name is counted
/// in `named` and not taken, and an entry of any other kind is left out.
/// A compact answer is bounded by the longest length read, and a listed
/// one gives at most [`MAX_I2P_PEERS`], as many as that length could hold
/// compact. `peers6` names no I2P peer.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct I2pPeers {
    pub hashes: Vec<crate::peer_book::DestHash>,
    pub named: usize,
}

/// The length of an I2P destination's hash.
const I2P_HASH_LEN: usize = 32;

/// The most I2P peers one answer gives.
pub(crate) const MAX_I2P_PEERS: usize = MAX_RESPONSE_LENGTH / I2P_HASH_LEN;

impl I2pPeers {
    fn of_compact(bytes: &[u8]) -> Self {
        Self {
            hashes: bytes
                .as_chunks::<I2P_HASH_LEN>()
                .0
                .iter()
                .map(|hash| crate::peer_book::DestHash::new(*hash))
                .collect(),
            named: 0,
        }
    }
}

/// One entry of a listed answer's `peers`.
enum I2pEntry {
    Hash(crate::peer_book::DestHash),
    /// Named by a `.i2p` name, which no lookup here resolves.
    Named,
    Other,
}

impl I2pEntry {
    /// An entry's `ip`: a destination, a `.b32.i2p` name, or another name.
    fn of_ip(ip: &[u8]) -> Self {
        let Ok(ip) = std::str::from_utf8(ip) else {
            return Self::Other;
        };
        if let Some(hash) = weaver_tunnel::i2p::hash_of_b32_host(ip) {
            return Self::Hash(hash);
        }
        let bare = ip
            .len()
            .checked_sub(4)
            .filter(|&at| ip.is_char_boundary(at) && ip[at..].eq_ignore_ascii_case(".i2p"))
            .map_or(ip, |at| &ip[..at]);
        if bare.len() >= weaver_tunnel::i2p::FULL_DESTINATION
            && let Ok(destination) = weaver_tunnel::i2p::Destination::from_base64(bare)
        {
            return Self::Hash(destination.hash());
        }
        if is_i2p_name(ip) {
            Self::Named
        } else {
            Self::Other
        }
    }
}

impl<'de> serde::de::Deserialize<'de> for I2pEntry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = I2pEntry;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("an I2P peer")
            }

            fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<I2pEntry, E> {
                Ok(match <[u8; I2P_HASH_LEN]>::try_from(v) {
                    Ok(hash) => I2pEntry::Hash(crate::peer_book::DestHash::new(hash)),
                    Err(_) => I2pEntry::Other,
                })
            }

            fn visit_borrowed_bytes<E: serde::de::Error>(
                self,
                v: &'de [u8],
            ) -> Result<I2pEntry, E> {
                self.visit_bytes(v)
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<I2pEntry, A::Error> {
                let mut entry = I2pEntry::Other;
                while let Some(key) = map.next_key::<ByteBuf<'de>>()? {
                    if key.as_ref() == b"ip" {
                        entry = I2pEntry::of_ip(map.next_value::<ByteBuf<'de>>()?.as_ref());
                    } else {
                        map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(entry)
            }

            fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<I2pEntry, E> {
                Ok(I2pEntry::Other)
            }

            fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<I2pEntry, E> {
                Ok(I2pEntry::Other)
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<I2pEntry, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(I2pEntry::Other)
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

impl<'de> serde::de::Deserialize<'de> for I2pPeers {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = I2pPeers;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("I2P peers, compact or as a list")
            }

            fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<I2pPeers, E> {
                Ok(I2pPeers::of_compact(v))
            }

            fn visit_borrowed_bytes<E: serde::de::Error>(
                self,
                v: &'de [u8],
            ) -> Result<I2pPeers, E> {
                Ok(I2pPeers::of_compact(v))
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<I2pPeers, A::Error> {
                let mut peers = I2pPeers::default();
                while let Some(entry) = seq.next_element::<I2pEntry>()? {
                    match entry {
                        I2pEntry::Hash(hash) if peers.hashes.len() < MAX_I2P_PEERS => {
                            peers.hashes.push(hash);
                        }
                        I2pEntry::Hash(_) | I2pEntry::Other => {}
                        I2pEntry::Named => peers.named += 1,
                    }
                }
                Ok(peers)
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

impl TrackerRequestEvent {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Stopped => "stopped",
            Self::Completed => "completed",
            Self::Paused => "paused",
        }
    }
}

impl TrackerRequest<'_> {
    /// The query of this announce, in `shape`.
    pub fn as_querystring(&self, shape: &AnnounceShape) -> String {
        shape.query(self)
    }
}

/// The most bytes a tracker's answer may hold, counted after decompression
/// (libtorrent `settings_pack::tracker_maximum_response_length`).
pub(crate) const MAX_RESPONSE_LENGTH: usize = 1024 * 1024;

/// An address family, which a GET may be held to: libtorrent announces once
/// from each listen socket, and each reaches only the tracker's addresses
/// of its own family (`http_tracker_connection::on_filter`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Family {
    V4,
    V6,
}

impl Family {
    pub(crate) fn of(ip: IpAddr) -> Self {
        match ip.to_canonical() {
            IpAddr::V4(_) => Self::V4,
            IpAddr::V6(_) => Self::V6,
        }
    }
}

/// The arguments an announce carries. A tracker URL whose own query names
/// one already is refused, the names compared as given, ignoring case.
const TRACKER_ARGS: [&str; 9] = [
    "info_hash",
    "event",
    "port",
    "left",
    "key",
    "uploaded",
    "downloaded",
    "corrupt",
    "peer_id",
];

pub(super) fn has_tracker_query(query: &str) -> bool {
    query.split('&').any(|arg| {
        let name = arg.split_once('=').map_or(arg, |(name, _)| name);
        TRACKER_ARGS.iter().any(|a| a.eq_ignore_ascii_case(name))
    })
}

/// Why a GET of `url`, whose host resolved to `addrs`, may not be sent: a
/// tracker at a loopback address is asked only at a path that starts
/// `/announce` and has no `/`, `\` or `%` after it, as `/announce` and
/// `/announce.php` (libtorrent `http_tracker_connection::on_filter`:
/// 2.0.15 src/http_tracker_connection.cpp:347 checks the `/announce`
/// prefix alone, and the 2.1 branch, src/http_tracker_connection.cpp:
/// 337-338, the separators after it too). A path that could
/// reach another resource once the server decodes it, as
/// `/announce%2F..%2Fx`, is refused, and so is a passkey path,
/// `/<passkey>/announce` or `/announce/<passkey>`. The URL judged is the one
/// asked.
/// The client picks the address it connects to, so every address must
/// pass. Only a tracker the operator named reaches it: one that came with
/// the torrent is never asked at loopback (see [`NamedBy::may_ask`]). With
/// local trackers on, any path is asked.
fn ssrf_refusal(url: &url::Url, addrs: &[IpAddr]) -> Option<HttpRefusal> {
    if crate::core::net::local_trackers() {
        return None;
    }
    let loopback = addrs.iter().any(|a| a.to_canonical().is_loopback());
    let announce_path = url
        .path()
        .strip_prefix("/announce")
        .is_some_and(|rest| !rest.contains(['/', '\\', '%']));
    (loopback && !announce_path).then_some(HttpRefusal::LoopbackPath)
}

/// `url`'s host as a client is told it, and its addresses: the address it
/// names, or what `resolver` finds for its name. None when the session's
/// network resolves the name where it exits, and for a name on I2P, which
/// no resolver is asked: the route's I2P looks it up (libtorrent 2.0.15
/// `http_connection::get` hands a `.i2p` name to the SAM session,
/// src/http_connection.cpp:291-300).
pub(crate) async fn addresses(
    url: &url::Url,
    resolver: &dyn Resolver,
) -> anyhow::Result<(String, Vec<IpAddr>)> {
    let port = url.port_or_known_default().unwrap_or(0);
    let name = match url.host() {
        Some(url::Host::Ipv4(ip)) => return Ok((ip.to_string(), vec![IpAddr::V4(ip)])),
        Some(url::Host::Ipv6(ip)) => return Ok((ip.to_string(), vec![IpAddr::V6(ip)])),
        Some(url::Host::Domain(name)) => name,
        None => anyhow::bail!(super::shape::NoHost),
    };
    if is_i2p_name(name) {
        return Ok((name.to_owned(), Vec::new()));
    }
    let found = match crate::core::net::look_up(resolver, name, port)
        .await
        .with_context(|| format!("error looking up hostname {name}"))?
    {
        Resolved::Addresses(found) => found,
        Resolved::AtExit => return Ok((name.to_owned(), Vec::new())),
    };
    anyhow::ensure!(!found.is_empty(), HttpRefusal::NoAddress);
    Ok((name.to_owned(), found.iter().map(SocketAddr::ip).collect()))
}

/// A client from `clients` for a GET of `url`, named by `named_by`, and the
/// addresses it is held to: it reaches the URL's host at the
/// addresses found for it now that the tracker may be asked at and the
/// session may reach (see [`only_reachable`]), in the order found, and
/// nowhere else, and follows no redirect. Refused when none is left, or
/// when [`ssrf_refusal`] holds the GET back from those left. Each address is
/// filtered on its own, so the order of the checks changes only which
/// refusal is named; [`ssrf_refusal`] refuses the GET for any loopback
/// address the client may pick, so it judges the addresses the client is
/// handed, after the filter. A name the session's network resolves where it
/// exits has no address here: only the name is checked (see
/// [`NamedBy::may_ask_by_name`]), and the client hands it on. Its header
/// names and content encodings come from the tracker request kind.
pub(super) async fn reach(
    clients: &dyn HttpClients,
    url: &url::Url,
    named_by: NamedBy,
    family: Option<Family>,
    resolver: &dyn Resolver,
    reachable: &Reachable,
    kind: TrackerFetch<'_>,
) -> anyhow::Result<(reqwest::Client, Vec<IpAddr>)> {
    let (host, mut found) = addresses(url, resolver).await?;
    // No address: the name is resolved at the network's exit.
    if found.is_empty() && !named_by.may_announce_by_name(&host) {
        return Err(anyhow::Error::new(NotPublic).context("the tracker's name is a local one"));
    }
    if let Some(family) = family
        && !found.is_empty()
    {
        found.retain(|ip| Family::of(*ip) == family);
        anyhow::ensure!(!found.is_empty(), HttpRefusal::NoFamily { family });
    }
    let addrs = only_reachable(found, |ip| *ip, reachable, named_by)?;
    if let Some(why) = ssrf_refusal(url, &addrs) {
        anyhow::bail!(why);
    }
    let target = HttpTarget {
        host: &host,
        port: url.port_or_known_default().unwrap_or(0),
        addrs: &addrs,
    };
    let purpose = match kind {
        TrackerFetch::Announce(shape) => ClientUse::Tracker {
            title_case: shape.title_case,
        },
        TrackerFetch::Upgrade(shape) => ClientUse::TrackerUpgrade {
            title_case: shape.title_case,
        },
    };
    let client = clients.client(Some(target), &ClientShape::of(purpose))?;
    Ok((client, addrs))
}

pub(super) enum TrackerFetch<'a> {
    Announce(&'a AnnounceShape),
    Upgrade(&'a AnnounceShape),
}

/// The most redirects one GET follows.
pub(super) const MAX_REDIRECTS: usize = 5;

/// Whether a redirect came from a tracker at a public address, reached at
/// one of `addrs` and answering from `endpoint`: the address it connected
/// to, when it is one of those, decides; otherwise every address must be
/// public, as the client may have picked any. With no address the name was
/// resolved where the session's network exits, and nothing is known.
fn moved_by_a_public_tracker(endpoint: Option<IpAddr>, addrs: &[IpAddr]) -> bool {
    let reached = endpoint.filter(|ip| addrs.iter().any(|a| a.to_canonical() == ip.to_canonical()));
    match reached {
        Some(ip) => is_public(ip),
        None => !addrs.is_empty() && addrs.iter().all(|a| is_public(*a)),
    }
}

/// The body of a tracker's answer to a GET of `tracker`, its announce URL,
/// named by `named_by`, with `query` added ahead of the URL's
/// own. The GET is not
/// sent when the URL's own query already names an announce argument, and
/// goes only where [`reach`] lets it. A redirect is a GET of where it
/// points, reached the same way before it is sent, at most
/// [`MAX_REDIRECTS`] of them; past that the redirect is the answer. A hop
/// answered at a public address (see [`moved_by_a_public_tracker`]), or
/// one whose name was resolved at the network's exit, moves the GET to
/// public addresses only,
/// as a tracker that came with the torrent is held, whoever named the
/// first. The answer fails when the status is not a success or the body
/// passes [`MAX_RESPONSE_LENGTH`], a bound of the engine's own, so it holds
/// whatever client is used. How long each part of each hop may take is
/// [`Phases::of`] the tracker, with `completion` the announce's completion
/// timeout. `shape` places the URL's own query and names
/// the headers set. `host` is the host the URL names, as written, when
/// `tracker` reads it by a whole I2P destination's hash: the GET is dialled
/// at the hash and names `host` in its `Host` header, as a redirect to a
/// URL so named, or on the same host, does. A GET on I2P opens its stream
/// for `caller`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn get(
    clients: &dyn HttpClients,
    resolver: &dyn Resolver,
    reachable: &Reachable,
    tracker: &url::Url,
    host: Option<&str>,
    mut named_by: NamedBy,
    family: Option<Family>,
    query: &str,
    user_agent: &str,
    shape: &AnnounceShape,
    allow_idna: bool,
    completion: Duration,
    caller: weaver_tunnel::i2p::session::Caller,
) -> anyhow::Result<Answer> {
    let phases = Phases::of(tracker, completion);
    let mut url = tracker.clone();
    let mut host = host.map(str::to_owned);
    if tracker.query().is_some_and(has_tracker_query) {
        anyhow::bail!(HttpRefusal::QueryNamesArgument)
    }
    shape.place_query(&mut url, tracker.query(), query);
    let mut redirects = 0;
    // A tracker on I2P stays on I2P, and one off it stays off it: a hop
    // across would ask the route's I2P for a name off it, or leave an
    // I2P torrent's announce off I2P.
    let on_i2p = |url: &url::Url| url.host_str().is_some_and(is_i2p_name);
    // The client is kept until the body is read: what it rides may end with
    // it, and a response does not hold its client.
    let (_client, response, connecting, opened, progress) = loop {
        let began = Instant::now();
        // Every hop, before its name is looked up (libtorrent
        // `http_tracker_connection::on_filter_hostname`, which
        // `http_connection::get` runs on the first URL and each redirect).
        if !allow_idna && url.host_str().is_some_and(is_idna) {
            anyhow::bail!(HttpRefusal::Idna);
        }
        let headers_set = shape.headers(&url, host.as_deref(), user_agent)?;
        let (client, addrs, response, connecting, opened, progress) = if on_i2p(&url) {
            // On I2P the router finds the tracker: nothing is looked up,
            // and the stream it opens is the connection.
            let leg = clients.i2p().ok_or(NoI2p)?;
            let connecting = phases.connecting(began, Instant::now());
            let progress = Progress::default();
            let reply = headers(phases, connecting, progress.opened(), async {
                crate::i2p::reply::get(
                    &*leg,
                    &url,
                    headers_set,
                    shape.title_case,
                    Some(&progress),
                    caller,
                )
                .await
                .map_err(OnI2p::Fault)
            })
            .await
            .map_err(|e| ended_on_i2p(e, &progress, tracker))?;
            let opened = progress.opened().clone();
            (
                None,
                Vec::new(),
                Reply::I2p(reply),
                connecting,
                opened,
                Some(progress),
            )
        } else {
            let (client, addrs) = by(
                || phases.found(began),
                reach(
                    clients,
                    &url,
                    named_by,
                    family,
                    resolver,
                    reachable,
                    TrackerFetch::Announce(shape),
                ),
            )
            .await?;
            let request = client.get(url.clone()).headers(headers_set);
            let connecting = phases.connecting(began, Instant::now());
            let opened = Opened::default();
            let response = headers(phases, connecting, &opened, async {
                anyhow::Ok(request.send().await?)
            })
            .await?;
            (
                Some(client),
                addrs,
                Reply::Routed(response),
                connecting,
                opened,
                None,
            )
        };
        if !response.status().is_redirection() || redirects == MAX_REDIRECTS {
            break (client, response, connecting, opened.at(), progress);
        }
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|l| l.to_str().ok())
            .context(HttpRefusal::NoLocation)?;
        (url, host) = crate::core::net::redirect_url(&url, host.as_deref(), location)
            .context("the tracker redirected to no URL")?;
        if on_i2p(&url) != on_i2p(tracker) {
            anyhow::bail!(HttpRefusal::AcrossI2p);
        }
        // A hop whose name was resolved where the session's network exits
        // was answered at an address nothing here knows: the operator's
        // trust stays with what was looked up here, and the redirect is
        // held as a tracker that came with the torrent is.
        let endpoint = response.remote_addr().map(|a| a.ip());
        if addrs.is_empty() || moved_by_a_public_tracker(endpoint, &addrs) {
            named_by = NamedBy::Torrent;
        }
        redirects += 1;
    };
    if !response.status().is_success() {
        return Err(HttpStatus(response.status()).into());
    }
    let from = response.remote_addr().map(|addr| addr.ip());
    let body = match (response, &progress) {
        (Reply::I2p(reply), Some(progress)) => {
            let chunks = futures::stream::try_unfold(reply, |mut reply| async move {
                let chunk = reply.chunk().await.map_err(OnI2p::Fault)?;
                Ok(chunk.map(|chunk| (chunk, reply)))
            });
            read_body(timed(phases, connecting, opened, chunks))
                .await
                .map_err(|e| ended_on_i2p(e, progress, tracker))?
        }
        (response, _) => {
            let chunks = futures::stream::try_unfold(response, |mut response| async move {
                anyhow::Ok(response.chunk().await?.map(|chunk| (chunk, response)))
            });
            read_body(timed(phases, connecting, opened, chunks)).await?
        }
    };
    Ok(Answer { body, from })
}

/// A tracker that answered with a status that is not a success.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("tracker responded with {0:?}")]
pub(crate) struct HttpStatus(pub(crate) reqwest::StatusCode);

/// How a GET to a tracker on I2P ended short of its answer.
#[derive(Debug)]
enum OnI2p {
    /// A bound its caller gave it ran out.
    RanOut(Unanswered),
    /// The GET failed.
    Fault(HttpFault),
    /// The answer passed [`MAX_RESPONSE_LENGTH`].
    TooLong(TooLong),
}

impl From<Unanswered> for OnI2p {
    fn from(ran_out: Unanswered) -> Self {
        Self::RanOut(ran_out)
    }
}

impl From<TooLong> for OnI2p {
    fn from(too_long: TooLong) -> Self {
        Self::TooLong(too_long)
    }
}

/// `e`, the GET to `tracker` that `progress` follows having ended short of
/// its answer, with the part it ended in and why ([`I2pGetEnd`]) when the
/// router was asked: logged with the tracker's scheme, host and port.
fn ended_on_i2p(e: OnI2p, progress: &Progress, tracker: &url::Url) -> anyhow::Error {
    let (e, end) = match e {
        OnI2p::RanOut(ran_out) => (
            anyhow::Error::new(ran_out),
            Some(I2pGetEnd::ran_out(progress)),
        ),
        OnI2p::Fault(fault) => {
            let end = I2pGetEnd::of(progress, &fault);
            (anyhow::Error::new(fault), end)
        }
        OnI2p::TooLong(too_long) => (anyhow::Error::new(too_long), None),
    };
    let Some(end) = end else {
        return e;
    };
    tracing::debug!(
        tracker = %crate::tracker::redacted_tracker_url(tracker.as_str()),
        phase = ?end.phase,
        cause = ?end.cause,
        "a GET to a tracker on I2P ended short of its answer"
    );
    e.context(end)
}

/// How long a tracker on I2P may take to be looked up, connected to and
/// sent the request, together, and then to send its answer's headers
/// (i2psnark `I2PSnarkUtil.EEPGET_CONNECT_TIMEOUT`, I2PSnarkUtil.java:95,
/// handed to `EepGet.fetch` as its header timeout, I2PSnarkUtil.java:586;
/// EepGet's `SocketTimeout` is made before the request is sent and reset
/// once it is, EepGet.java:678-700). The built-in router's lookup bound,
/// then 15 s to connect and send, so a lookup always ends first.
pub(crate) const I2P_HEADER_TIMEOUT: Duration =
    Duration::from_secs(weaver_i2p_proto::session::LOOKUP_BOUND.as_secs() + 15);

/// How long a tracker on I2P may pause between reads of its answer's body
/// (EepGet's default inactivity timeout, EepGet.java:103, 755-780).
pub(crate) const I2P_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);

/// How long each part of one hop of a GET to a tracker may take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phases {
    /// libtorrent 2.1 `http_connection` (src/http_connection.cpp): the
    /// name's lookup may take twice `completion` from the start (399-408).
    /// The clock starts again once the name is found (512), and the
    /// connection may take `completion` to open; it starts again once the
    /// connection opens (622-623), and the request and the whole answer
    /// may take `completion` (410-436).
    Clearnet { completion: Duration },
    /// i2psnark over EepGet: [`I2P_HEADER_TIMEOUT`] for the lookup, the
    /// connect and the send together, as long again from the send for the
    /// headers, then [`I2P_INACTIVITY_TIMEOUT`] between reads of the body,
    /// with no bound on the whole (SocketTimeout.java:48-70, 93-100).
    I2p,
}

impl Phases {
    /// The phases of a GET of `tracker`, whose announce's completion
    /// timeout is `completion`.
    pub(crate) fn of(tracker: &url::Url, completion: Duration) -> Self {
        match tracker.host_str().is_some_and(is_i2p_name) {
            true => Self::I2p,
            false => Self::Clearnet { completion },
        }
    }

    /// By when the hop that began at `began` must have its client, the
    /// tracker's name found.
    fn found(self, began: Instant) -> Deadline {
        match self {
            Self::Clearnet { completion } => Deadline::after(began, completion * 2),
            Self::I2p => Deadline::after(began, I2P_HEADER_TIMEOUT),
        }
    }

    /// When the time to open the connection is counted from, the hop having
    /// begun at `began` and found its client at `found`.
    fn connecting(self, began: Instant, found: Instant) -> Instant {
        match self {
            Self::Clearnet { .. } => found,
            Self::I2p => began,
        }
    }

    /// By when the answer's headers must arrive: the connection began to
    /// be made at `connecting`, and opened at `opened` once it has.
    fn headers(self, connecting: Instant, opened: Option<Instant>) -> Deadline {
        let bound = match self {
            Self::Clearnet { completion } => completion,
            Self::I2p => I2P_HEADER_TIMEOUT,
        };
        Deadline::after(opened.unwrap_or(connecting), bound)
    }

    /// By when the body's next bytes must arrive, the last having arrived
    /// at `last`.
    fn body(self, connecting: Instant, opened: Option<Instant>, last: Instant) -> Deadline {
        match self {
            Self::Clearnet { completion } => {
                Deadline::after(opened.unwrap_or(connecting), completion)
            }
            Self::I2p => Deadline::after(last, I2P_INACTIVITY_TIMEOUT),
        }
    }
}

/// When a part of a GET must be done by, and the bound it was given.
#[derive(Clone, Copy, Debug)]
struct Deadline {
    at: Instant,
    bound: Duration,
}

impl Deadline {
    fn after(from: Instant, bound: Duration) -> Self {
        Self {
            at: from + bound,
            bound,
        }
    }
}

/// `work`, given up as unanswered once the deadline `due` gives has passed.
/// `due` is read again when the deadline it gave passes, as what it counts
/// from may have moved since.
async fn by<T, E: From<Unanswered>>(
    due: impl Fn() -> Deadline,
    work: impl std::future::Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let mut work = std::pin::pin!(work);
    loop {
        let deadline = due();
        tokio::select! {
            biased;
            done = &mut work => return done,
            () = tokio::time::sleep_until(deadline.at) => {
                let deadline = due();
                if deadline.at <= Instant::now() {
                    return Err(Unanswered(deadline.bound).into());
                }
            }
        }
    }
}

/// The answer's headers, from `send`, under `phases`: the connection
/// `send` opens is stamped in `opened`, which starts the time the headers
/// are given.
async fn headers<R, E: From<Unanswered>>(
    phases: Phases,
    connecting: Instant,
    opened: &Opened,
    send: impl std::future::Future<Output = Result<R, E>>,
) -> Result<R, E> {
    by(
        || phases.headers(connecting, opened.at()),
        stamped_in(opened, send),
    )
    .await
}

/// `chunks`, each given up as unanswered once `phases` says the body's
/// next bytes are late.
fn timed<E: From<Unanswered>>(
    phases: Phases,
    connecting: Instant,
    opened: Option<Instant>,
    chunks: impl futures::Stream<Item = Result<bytes::Bytes, E>>,
) -> impl futures::Stream<Item = Result<bytes::Bytes, E>> {
    futures::stream::try_unfold(
        (Box::pin(chunks), Instant::now()),
        move |(mut chunks, last)| async move {
            let next = by(|| phases.body(connecting, opened, last), async {
                chunks.next().await.transpose()
            })
            .await?;
            Ok(next.map(|chunk| (chunk, (chunks, Instant::now()))))
        },
    )
}

/// A tracker's answer to a GET.
pub(crate) struct Answer {
    pub(crate) body: Vec<u8>,
    /// The address the answer came from, when the client tells it.
    pub(crate) from: Option<IpAddr>,
}

/// A tracker's answer longer than [`MAX_RESPONSE_LENGTH`].
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("the tracker's answer is longer than {MAX_RESPONSE_LENGTH} bytes")]
pub(crate) struct TooLong;

/// Collects a body from `chunks`, [`MAX_RESPONSE_LENGTH`] in all
/// (libtorrent `http_connection::on_read`'s size limit).
async fn read_body<E: From<TooLong>>(
    chunks: impl futures::Stream<Item = Result<bytes::Bytes, E>>,
) -> Result<Vec<u8>, E> {
    let mut chunks = std::pin::pin!(chunks);
    let mut body = Vec::new();
    loop {
        let Some(chunk) = chunks.next().await.transpose()? else {
            return Ok(body);
        };
        if body.len() + chunk.len() > MAX_RESPONSE_LENGTH {
            return Err(TooLong.into());
        }
        body.extend_from_slice(&chunk);
    }
}

/// Why a tracker is not asked over HTTP, or its answer not taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum HttpRefusal {
    #[error("SSRF mitigation: the tracker URL's query names an announce argument")]
    QueryNamesArgument,
    #[error("blocked by IDNA: the tracker's host has an internationalized name")]
    Idna,
    #[error("the tracker redirected without a location")]
    NoLocation,
    #[error("the tracker redirected on or off I2P")]
    AcrossI2p,
    #[error("the tracker's name has no address")]
    NoAddress,
    #[error("the tracker has no {family:?} address")]
    NoFamily { family: Family },
    #[error("SSRF mitigation: a loopback tracker asked at a path other than /announce")]
    LoopbackPath,
}

#[cfg(test)]
mod tests {
    use super::*;

    // A resolver that answers every name with `answer`, counting the asks.
    struct Answering {
        answer: Resolved,
        asked: std::sync::atomic::AtomicUsize,
    }

    impl Resolver for Answering {
        fn resolve<'a>(
            &'a self,
            _: &'a str,
            _: u16,
        ) -> crate::core::net::BoxFuture<'a, std::io::Result<Resolved>> {
            self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move { Ok(self.answer.clone()) })
        }
    }

    // The targets clients were built for, and the clients, kept as a
    // session's embedder keeps them: a test client's bridge to the system
    // egress lives only while a client of it does, and `get` lets go of
    // its own once the answer's head is in, before it reads the body.
    #[derive(Default)]
    struct Targets(
        std::sync::Mutex<Vec<(String, u16, Vec<IpAddr>)>>,
        std::sync::Mutex<Vec<reqwest::Client>>,
    );

    impl HttpClients for Targets {
        fn i2p(&self) -> Option<std::sync::Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }

        fn client(
            &self,
            target: Option<HttpTarget<'_>>,
            shape: &ClientShape,
        ) -> anyhow::Result<reqwest::Client> {
            let target = target.expect("a tracker is asked through a target");
            self.0.lock().unwrap().push((
                target.host.to_owned(),
                target.port,
                target.addrs.to_vec(),
            ));
            let client =
                crate::test_support::client(reqwest::Client::builder().no_proxy(), None, shape)?;
            self.1.lock().unwrap().push(client.clone());
            Ok(client)
        }
    }

    // A tracker's client is built for exactly the addresses its name
    // resolved to that the session may reach; a name the network resolves
    // at its exit is handed on with no address and nothing checked.
    #[tokio::test]
    async fn a_trackers_client_carries_what_its_name_resolved_to() {
        // The documentation addresses are not public: the operator named
        // this tracker.
        let url = url::Url::parse("http://tracker.test:6969/announce").unwrap();
        let blocked = IpAddr::from([192, 0, 2, 2]);
        let reachable: Reachable = std::sync::Arc::new(move |ip| {
            if ip == blocked {
                Err(crate::tracker::tracker_comms::Unreachable::Filtered)
            } else {
                Ok(())
            }
        });
        for (answer, checked) in [
            (
                Resolved::Addresses(vec![
                    SocketAddr::from(([192, 0, 2, 1], 6969)),
                    SocketAddr::new(blocked, 6969),
                ]),
                vec![IpAddr::from([192, 0, 2, 1])],
            ),
            (Resolved::AtExit, Vec::new()),
        ] {
            let resolver = Answering {
                answer,
                asked: Default::default(),
            };
            let clients = Targets::default();
            reach(
                &clients,
                &url,
                NamedBy::Operator,
                None,
                &resolver,
                &reachable,
                TrackerFetch::Announce(&AnnounceShape::WEAVER),
            )
            .await
            .unwrap();
            assert_eq!(resolver.asked.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(
                *clients.0.lock().unwrap(),
                [("tracker.test".to_owned(), 6969, checked)]
            );
        }
    }
    // A tracker that came with the torrent is refused at a loopback,
    // private, link-local or unique-local address, at a tracker's path or
    // any other, and no client is built; one the operator named is asked at
    // loopback at a tracker's path. Under a public-looking name the network
    // resolves at its exit nothing is refused by address, whoever named it.
    // The e2e carveout asks a torrent's tracker at these local addresses.
    #[cfg(not(feature = "e2e-local-trackers"))]
    #[tokio::test]
    async fn a_tracker_the_torrent_named_is_asked_at_public_addresses_only() {
        let reachable: Reachable = std::sync::Arc::new(|_| Ok(()));
        let at = |ip: &str| Answering {
            answer: Resolved::Addresses(vec![SocketAddr::new(ip.parse().unwrap(), 80)]),
            asked: Default::default(),
        };
        for ip in [
            "127.0.0.1",
            "10.0.0.1",
            "192.168.1.1",
            "169.254.1.1",
            "fd00::1",
        ] {
            for path in ["/announce", "/scrape", "/admin"] {
                let url = url::Url::parse(&format!("http://tracker.test{path}")).unwrap();
                let clients = Targets::default();
                let refused = reach(
                    &clients,
                    &url,
                    NamedBy::Torrent,
                    None,
                    &at(ip),
                    &reachable,
                    TrackerFetch::Announce(&AnnounceShape::WEAVER),
                )
                .await
                .err()
                .unwrap_or_else(|| panic!("{ip} {path} was asked"));
                assert!(
                    refused
                        .downcast_ref::<crate::tracker::tracker_comms::NotPublic>()
                        .is_some(),
                    "{ip} {path}: {refused:#}"
                );
                assert!(clients.0.lock().unwrap().is_empty(), "{ip} {path}");
            }
        }

        let url = url::Url::parse("http://tracker.test/announce").unwrap();
        let clients = Targets::default();
        let (_, addrs) = reach(
            &clients,
            &url,
            NamedBy::Operator,
            None,
            &at("127.0.0.1"),
            &reachable,
            TrackerFetch::Announce(&AnnounceShape::WEAVER),
        )
        .await
        .unwrap();
        assert_eq!(addrs, [IpAddr::from([127, 0, 0, 1])]);

        for named_by in [NamedBy::Torrent, NamedBy::Operator] {
            let clients = Targets::default();
            let at_exit = Answering {
                answer: Resolved::AtExit,
                asked: Default::default(),
            };
            reach(
                &clients,
                &url,
                named_by,
                None,
                &at_exit,
                &reachable,
                TrackerFetch::Announce(&AnnounceShape::WEAVER),
            )
            .await
            .unwrap();
            assert_eq!(
                *clients.0.lock().unwrap(),
                [("tracker.test".to_owned(), 80, Vec::new())]
            );
        }
    }

    // Where the network resolves names at its exit, a tracker that came
    // with the torrent under a plainly local name is refused as one at a
    // local address is, and no client is built; a public-looking name is
    // asked, and so is a local name the operator named.
    #[cfg(not(feature = "e2e-local-trackers"))]
    #[tokio::test]
    async fn a_local_name_resolved_at_the_exit_is_asked_only_when_the_operator_named_it() {
        let reachable: Reachable = std::sync::Arc::new(|_| Ok(()));
        let ask = |host: &str, named_by: NamedBy| {
            let url = url::Url::parse(&format!("http://{host}/announce")).unwrap();
            let reachable = reachable.clone();
            async move {
                let clients = Targets::default();
                let at_exit = Answering {
                    answer: Resolved::AtExit,
                    asked: Default::default(),
                };
                let asked = reach(
                    &clients,
                    &url,
                    named_by,
                    None,
                    &at_exit,
                    &reachable,
                    TrackerFetch::Announce(&AnnounceShape::WEAVER),
                )
                .await;
                let built = clients.0.lock().unwrap().clone();
                (asked.map(|(_, addrs)| addrs), built)
            }
        };
        for host in ["nas.lan", "localhost", "NAS", "printer.local."] {
            let (asked, built) = ask(host, NamedBy::Torrent).await;
            let refused = asked.err().unwrap_or_else(|| panic!("{host} was asked"));
            assert!(
                refused
                    .downcast_ref::<crate::tracker::tracker_comms::NotPublic>()
                    .is_some(),
                "{host}: {refused:#}"
            );
            assert!(built.is_empty(), "{host}");
        }
        for (host, named_by) in [
            ("tracker.example.org", NamedBy::Torrent),
            ("nas.lan", NamedBy::Operator),
        ] {
            let (asked, built) = ask(host, named_by).await;
            assert_eq!(asked.unwrap(), Vec::<IpAddr>::new(), "{host}");
            assert_eq!(built, [(host.to_owned(), 80, Vec::new())]);
        }
    }

    // In an e2e build a tracker that came with the torrent is asked at any
    // address, at any path.
    #[cfg(feature = "e2e-local-trackers")]
    #[tokio::test]
    async fn an_e2e_build_asks_a_tracker_the_torrent_named_at_local_addresses() {
        let reachable: Reachable = std::sync::Arc::new(|_| Ok(()));
        let at = |ip: &str| Answering {
            answer: Resolved::Addresses(vec![SocketAddr::new(ip.parse().unwrap(), 80)]),
            asked: Default::default(),
        };
        let ask_at = |ip: &'static str, path: &str| {
            let url = url::Url::parse(&format!("http://tracker.test{path}")).unwrap();
            let at = at(ip);
            let reachable = reachable.clone();
            async move {
                let clients = Targets::default();
                let asked = reach(
                    &clients,
                    &url,
                    NamedBy::Torrent,
                    None,
                    &at,
                    &reachable,
                    TrackerFetch::Announce(&AnnounceShape::WEAVER),
                )
                .await;
                let built = !clients.0.lock().unwrap().is_empty();
                (asked, built)
            }
        };

        for ip in [
            "127.0.0.1",
            "10.0.0.1",
            "192.168.1.1",
            "169.254.1.1",
            "fd00::1",
        ] {
            for path in ["/announce", "/scrape", "/0123abcd/announce", "/admin"] {
                let (asked, built) = ask_at(ip, path).await;
                let (_, addrs) = asked.unwrap_or_else(|e| panic!("{ip} {path}: {e:#}"));
                assert_eq!(addrs, [ip.parse::<IpAddr>().unwrap()], "{ip} {path}");
                assert!(built, "{ip} {path}");
            }
        }
    }

    use crate::tracker::qbittorrent::{self, CAPTURED_ANNOUNCE, CAPTURED_HASH, captured_request};

    // `paused` goes where any event goes, in either shape.
    #[test]
    fn a_paused_announce_says_so() {
        let info_hash = Id20::new(CAPTURED_HASH);
        let peer_id = Id20::new(*b"-WV0170-CDwwoycKIZ6y");
        for shape in [&AnnounceShape::WEAVER, &qbittorrent::SHAPE] {
            let request = TrackerRequest {
                event: Some(TrackerRequestEvent::Paused),
                ..captured_request(&info_hash, &peer_id, EncryptionPolicy::Disabled)
            };
            let query = request.as_querystring(shape);
            assert!(query.contains("&event=paused&"), "{query}");
        }
    }

    // Weaver's own announces list none of the session's addresses.
    #[test]
    fn a_weaver_announce_lists_no_own_address() {
        let info_hash = Id20::new(CAPTURED_HASH);
        let own: [IpAddr; 2] = ["2001:db8::1".parse().unwrap(), [198, 51, 100, 1].into()];
        let peer_id = Id20::new(*b"-WV0170-CDwwoycKIZ6y");
        let request = TrackerRequest {
            own_addrs: &own,
            ..captured_request(&info_hash, &peer_id, EncryptionPolicy::Disabled)
        };
        let query = request.as_querystring(&AnnounceShape::WEAVER);
        assert!(
            !query.contains("ipv4") && !query.contains("ipv6"),
            "{query}"
        );
    }

    // Weaver's query written out field by field: RFC 3986 escaping, the
    // request's own compact and no peer id, both crypto flags under a
    // policy that only encrypts, the key in decimal.
    fn weaver_by_hand(r: &TrackerRequest<'_>) -> String {
        use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_encode};
        const SET: &AsciiSet = &NON_ALPHANUMERIC
            .remove(b'-')
            .remove(b'.')
            .remove(b'_')
            .remove(b'~');
        let set = SET;
        let mut s = format!(
            "info_hash={}&peer_id={}",
            percent_encode(&r.info_hash.0, set),
            percent_encode(&r.peer_id.0, set)
        );
        if let Some(event) = r.event {
            s += &format!("&event={}", event.as_str());
        }
        s += &format!(
            "&port={}&uploaded={}&downloaded={}&left={}&corrupt={}&redundant={}&compact={}&no_peer_id={}&numwant={}",
            r.port,
            r.uploaded,
            r.downloaded,
            r.left,
            r.corrupt,
            r.redundant,
            u8::from(r.compact),
            u8::from(r.no_peer_id),
            r.numwant
        );
        s += match r.encryption {
            EncryptionPolicy::Disabled => "",
            EncryptionPolicy::Allow | EncryptionPolicy::Prefer => "&supportcrypto=1",
            EncryptionPolicy::Require => "&supportcrypto=1&requirecrypto=1",
        };
        if let Some(key) = r.key {
            s += &format!("&key={key}");
        }
        if let Some(id) = r.trackerid {
            s += &format!("&trackerid={}", percent_encode(id, set));
        }
        s
    }

    // libtorrent's query written out field by field, as
    // `http_tracker_connection::start` writes it.
    fn libtorrent_by_hand(r: &TrackerRequest<'_>) -> String {
        let esc = |bytes: &[u8]| -> String {
            bytes
                .iter()
                .map(|&b| {
                    if b.is_ascii_alphanumeric() || b"-_!.~*()".contains(&b) {
                        char::from(b).to_string()
                    } else {
                        format!("%{b:02x}")
                    }
                })
                .collect()
        };
        let mut s = format!(
            "info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&corrupt={}",
            esc(&r.info_hash.0),
            esc(&r.peer_id.0),
            r.port,
            r.uploaded,
            r.downloaded,
            r.left,
            r.corrupt
        );
        if let Some(key) = r.key {
            s += &format!("&key={key:08X}");
        }
        if let Some(event) = r.event {
            s += &format!("&event={}", event.as_str());
        }
        s += &format!("&numwant={}&compact=1&no_peer_id=1", r.numwant);
        if r.encryption != EncryptionPolicy::Disabled {
            s += "&supportcrypto=1";
        }
        s += &format!("&redundant={}", r.redundant);
        if let Some(id) = r.trackerid {
            s += &format!("&trackerid={}", esc(id));
        }
        for ip in r
            .own_addrs
            .iter()
            .filter(|ip| Family::of(**ip) == Family::V4)
        {
            s += &format!("&ipv4={}", esc(ip.to_string().as_bytes()));
        }
        for ip in r
            .own_addrs
            .iter()
            .filter(|ip| Family::of(**ip) == Family::V6)
        {
            s += &format!("&ipv6={}", esc(ip.to_string().as_bytes()));
        }
        s
    }

    // Each row writes exactly the query its fields name, over every event,
    // policy, flag, key, tracker id and own address list, and a hash and
    // peer id that take in every byte.
    #[test]
    fn each_row_writes_its_query_field_by_field() {
        let own: [IpAddr; 3] = [
            "2001:db8::1".parse().unwrap(),
            [198, 51, 100, 1].into(),
            [203, 0, 113, 9].into(),
        ];
        let all: Vec<u8> = (0..=255).collect();
        let mut checked = 0;
        for chunk in all.chunks(20) {
            let mut bytes = [0u8; 20];
            bytes[..chunk.len()].copy_from_slice(chunk);
            let id = Id20::new(bytes);
            for event in [
                None,
                Some(TrackerRequestEvent::Started),
                Some(TrackerRequestEvent::Stopped),
                Some(TrackerRequestEvent::Completed),
                Some(TrackerRequestEvent::Paused),
            ] {
                for encryption in [
                    EncryptionPolicy::Disabled,
                    EncryptionPolicy::Allow,
                    EncryptionPolicy::Prefer,
                    EncryptionPolicy::Require,
                ] {
                    for (compact, no_peer_id) in [(true, false), (false, true)] {
                        for key in [None, Some(0), Some(0xAEB9ABBF)] {
                            for trackerid in [None, Some(&b"a b&!*~"[..])] {
                                for own_addrs in [&own[..0], &own[..]] {
                                    let request = TrackerRequest {
                                        info_hash: &id,
                                        peer_id: &id,
                                        event,
                                        port: 6881,
                                        uploaded: 1 << 40,
                                        downloaded: 7,
                                        left: u64::MAX,
                                        corrupt: 3,
                                        redundant: 5,
                                        compact,
                                        no_peer_id,
                                        numwant: 200,
                                        key,
                                        trackerid,
                                        encryption,
                                        own_addrs,
                                    };
                                    assert_eq!(
                                        request.as_querystring(&AnnounceShape::WEAVER),
                                        weaver_by_hand(&request)
                                    );
                                    assert_eq!(
                                        request.as_querystring(&qbittorrent::SHAPE),
                                        libtorrent_by_hand(&request)
                                    );
                                    checked += 1;
                                }
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(checked, 13 * 5 * 4 * 2 * 3 * 2 * 2);
    }

    // The request a tracker reads off the wire for a GET of `tracker` in
    // `shape`, the tracker answering an empty announce, and the port it
    // listened on, which `tracker` names as `PORT`.
    async fn sent(
        tracker: &str,
        shape: &AnnounceShape,
        query: &str,
        user_agent: &str,
    ) -> (String, u16) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let tracker = url::Url::parse(&tracker.replace("PORT", &port.to_string())).unwrap();
        let read = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                let mut byte = [0u8; 1];
                socket.read_exact(&mut byte).await.unwrap();
                head.push(byte[0]);
            }
            let body = b"d8:intervali1800e5:peers0:e";
            let answer = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            socket.write_all(answer.as_bytes()).await.unwrap();
            socket.write_all(body).await.unwrap();
            String::from_utf8(head).unwrap()
        });
        let reachable: Reachable = std::sync::Arc::new(|_| Ok(()));
        get(
            &Targets::default(),
            &crate::core::net::NoNames,
            &reachable,
            &tracker,
            None,
            NamedBy::Operator,
            None,
            query,
            user_agent,
            shape,
            false,
            crate::tracker::tracker_comms::COMPLETION_TIMEOUT,
            weaver_tunnel::i2p::session::Caller::SHARED,
        )
        .await
        .unwrap();
        (read.await.unwrap(), port)
    }

    // In libtorrent's shape the tracker URL's own query comes first and the
    // headers are libtorrent's, in its order and case. reqwest adds an
    // `Accept: */*` libtorrent does not send, last.
    #[tokio::test]
    async fn a_libtorrent_get_carries_libtorrents_headers() {
        let (head, port) = sent(
            "http://127.0.0.1:PORT/announce?passkey=abc",
            &qbittorrent::SHAPE,
            CAPTURED_ANNOUNCE,
            "qBittorrent/5.3.0",
        )
        .await;
        assert_eq!(
            head,
            format!(
                "GET /announce?passkey=abc&{CAPTURED_ANNOUNCE} HTTP/1.1\r\n\
                 Host: 127.0.0.1:{port}\r\n\
                 User-Agent: qBittorrent/5.3.0\r\n\
                 Accept-Encoding: gzip\r\n\
                 Connection: close\r\n\
                 Accept: */*\r\n\r\n"
            )
        );
    }

    // Weaver's own GET puts its query ahead of the URL's and sets only its
    // user agent; reqwest adds the rest after it.
    #[tokio::test]
    async fn a_weaver_get_keeps_its_own_shape() {
        let (head, port) = sent(
            "http://127.0.0.1:PORT/announce?passkey=abc",
            &AnnounceShape::WEAVER,
            "info_hash=x",
            "Weaver/0.17.0",
        )
        .await;
        assert_eq!(
            head,
            format!(
                "GET /announce?info_hash=x&passkey=abc HTTP/1.1\r\n\
                 user-agent: Weaver/0.17.0\r\n\
                 accept: */*\r\n\
                 accept-encoding: zstd,gzip,deflate,br\r\n\
                 host: 127.0.0.1:{port}\r\n\r\n"
            )
        );
    }

    #[test]
    fn test_serialize() {
        let info_hash = Id20::new([
            1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
        ]);
        let peer_id = info_hash;
        let request = TrackerRequest {
            info_hash: &info_hash,
            peer_id: &peer_id,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1024 * 1024,
            corrupt: 0,
            redundant: 0,
            compact: true,
            no_peer_id: false,
            event: Some(TrackerRequestEvent::Started),
            numwant: 50,
            key: None,
            trackerid: None,
            encryption: EncryptionPolicy::Disabled,
            own_addrs: &[],
        };
        dbg!(request.as_querystring(&AnnounceShape::WEAVER));
    }

    #[test]
    fn query_values_escape_all_but_unreserved_bytes() {
        let all: Vec<u8> = (0..=255).collect();
        for chunk in all.chunks(20) {
            let mut id = [0u8; 20];
            id[..chunk.len()].copy_from_slice(chunk);
            let id = Id20::new(id);
            let request = TrackerRequest {
                info_hash: &id,
                peer_id: &id,
                port: 1,
                uploaded: 0,
                downloaded: 0,
                left: 0,
                corrupt: 0,
                redundant: 0,
                compact: true,
                no_peer_id: false,
                event: None,
                numwant: 50,
                key: None,
                trackerid: None,
                encryption: EncryptionPolicy::Disabled,
                own_addrs: &[],
            };
            let e: String =
                id.0.iter()
                    .map(|&b| match b {
                        b'0'..=b'9' | b'A'..=b'Z' | b'a'..=b'z' | b'-' | b'.' | b'_' | b'~' => {
                            char::from(b).to_string()
                        }
                        _ => format!("%{b:02X}"),
                    })
                    .collect();
            assert_eq!(
                request.as_querystring(&AnnounceShape::WEAVER),
                format!(
                    "info_hash={e}&peer_id={e}&port=1&uploaded=0&downloaded=0&left=0&corrupt=0&redundant=0&compact=1&no_peer_id=0&numwant=50"
                )
            );
        }
    }

    #[test]
    fn test_parse_tracker_response_compact() {
        let data = b"d8:intervali1800e5:peers6:iiiipp6:peers618:iiiiiiiiiiiiiiiippe";
        let response = crate::bencode::from_bytes::<TrackerResponse>(data).unwrap();
        assert_eq!(
            response.iter_peers().collect::<Vec<_>>(),
            vec![
                "105.105.105.105:28784".parse().unwrap(),
                "[6969:6969:6969:6969:6969:6969:6969:6969]:28784"
                    .parse()
                    .unwrap()
            ]
        );
        dbg!(response);
    }

    #[test]
    fn every_listed_peer_of_either_family_is_read() {
        let v4: SocketAddr = "105.105.105.105:28784".parse().unwrap();
        let v6: SocketAddr = "[6969:6969:6969:6969:6969:6969:6969:6969]:28784"
            .parse()
            .unwrap();

        // Only IPv6 peers: no `peers` key at all.
        let data = b"d8:intervali1800e6:peers618:iiiiiiiiiiiiiiiippe";
        let response = crate::bencode::from_bytes::<TrackerResponse>(data).unwrap();
        assert_eq!(response.iter_peers().collect::<Vec<_>>(), vec![v6]);

        // Both lists in dictionary form.
        let data = b"d8:intervali1800e5:peersld2:ip15:105.105.105.1054:porti28784eee6:peers6ld2:ip39:6969:6969:6969:6969:6969:6969:6969:69694:porti28784eeee";
        let response = crate::bencode::from_bytes::<TrackerResponse>(data).unwrap();
        assert_eq!(response.iter_peers().collect::<Vec<_>>(), vec![v4, v6]);
    }

    // A compact answer naming many peers in `peers` and `peers6` gives
    // every one, in the order named.
    #[test]
    fn a_compact_answer_gives_every_peer_of_both_lists() {
        let v4: Vec<SocketAddr> = (1..=50u8)
            .map(|i| SocketAddr::from(([10, 0, 0, i], 6000 + u16::from(i))))
            .collect();
        let v6: Vec<SocketAddr> = (1..=20u16)
            .map(|i| SocketAddr::from(([0x2001, 0xdb8, 0, 0, 0, 0, 0, i], 7000 + i)))
            .collect();
        let compact = |peers: &[SocketAddr]| -> Vec<u8> {
            peers
                .iter()
                .flat_map(|peer| {
                    let ip = match peer.ip() {
                        IpAddr::V4(ip) => ip.octets().to_vec(),
                        IpAddr::V6(ip) => ip.octets().to_vec(),
                    };
                    [ip, peer.port().to_be_bytes().to_vec()].concat()
                })
                .collect()
        };
        let (v4_bytes, v6_bytes) = (compact(&v4), compact(&v6));
        let mut data = b"d8:completei1151e10:incompletei25e8:intervali1800e".to_vec();
        data.extend(format!("5:peers{}:", v4_bytes.len()).bytes());
        data.extend(&v4_bytes);
        data.extend(format!("6:peers6{}:", v6_bytes.len()).bytes());
        data.extend(&v6_bytes);
        data.push(b'e');

        let response = crate::bencode::from_bytes::<TrackerResponse>(&data).unwrap();
        let expected: Vec<SocketAddr> = v4.iter().chain(&v6).copied().collect();
        assert_eq!(response.iter_peers().collect::<Vec<_>>(), expected);
    }

    #[test]
    fn test_parse_tracker_response_counts() {
        let data = b"d8:completei3e10:incompletei5e8:intervali1800e5:peers0:e";
        let response = crate::bencode::from_bytes::<TrackerResponse>(data).unwrap();
        assert_eq!(response.complete, Some(3));
        assert_eq!(response.incomplete, Some(5));

        // Both counts are optional.
        let data = b"d8:intervali1800e5:peers0:e";
        let response = crate::bencode::from_bytes::<TrackerResponse>(data).unwrap();
        assert_eq!(response.complete, None);
        assert_eq!(response.incomplete, None);
    }

    #[test]
    fn the_external_ip_a_tracker_answer_gives_is_read_in_either_family() {
        let data = b"d11:external ip4:\xcb\x00\x71\x058:intervali1800e5:peers0:e";
        let response = crate::bencode::from_bytes::<TrackerResponse>(data).unwrap();
        assert_eq!(response.external_ip(), Some("203.0.113.5".parse().unwrap()));

        let mut data = b"d11:external ip16:".to_vec();
        data.extend_from_slice(
            &"2001:db8::5"
                .parse::<std::net::Ipv6Addr>()
                .unwrap()
                .octets(),
        );
        data.extend_from_slice(b"8:intervali1800e5:peers0:e");
        let response = crate::bencode::from_bytes::<TrackerResponse>(&data).unwrap();
        assert_eq!(response.external_ip(), Some("2001:db8::5".parse().unwrap()));

        // Of neither length, or left out: none.
        let data = b"d11:external ip3:abc8:intervali1800e5:peers0:e";
        let response = crate::bencode::from_bytes::<TrackerResponse>(data).unwrap();
        assert_eq!(response.external_ip(), None);
        let data = b"d8:intervali1800e5:peers0:e";
        let response = crate::bencode::from_bytes::<TrackerResponse>(data).unwrap();
        assert_eq!(response.external_ip(), None);
    }

    #[test]
    fn tracker_id_is_read_and_sent_back_escaped() {
        let data = b"d8:intervali1800e5:peers0:10:tracker id4:a b&e";
        let response = crate::bencode::from_bytes::<TrackerResponse>(data).unwrap();
        let id = response.tracker_id.as_ref().map(|id| id.as_ref());
        assert_eq!(id, Some(&b"a b&"[..]));

        let hash = Id20::new([0x61; 20]);
        let request = TrackerRequest {
            info_hash: &hash,
            peer_id: &hash,
            port: 1,
            uploaded: 0,
            downloaded: 0,
            left: 0,
            corrupt: 0,
            redundant: 0,
            compact: true,
            no_peer_id: false,
            event: None,
            numwant: 200,
            key: None,
            trackerid: id,
            encryption: EncryptionPolicy::Disabled,
            own_addrs: &[],
        };
        assert!(
            request
                .as_querystring(&AnnounceShape::WEAVER)
                .ends_with("&numwant=200&trackerid=a%20b%26"),
            "{}",
            request.as_querystring(&AnnounceShape::WEAVER)
        );
    }

    #[test]
    fn a_query_naming_an_announce_argument_is_one_a_tracker_url_may_not_carry() {
        // libtorrent has_tracker_query_string: the names, ignoring case.
        for q in [
            "info_hash=x",
            "a=1&Peer_ID=2",
            "port",
            "left=&b",
            "key=k",
            "uploaded=0",
            "downloaded=0",
            "corrupt=0",
            "event=started",
        ] {
            assert!(has_tracker_query(q), "{q}");
        }
        for q in ["passkey=info_hash", "", "info_hashes=1", "numwant=1&ip=1"] {
            assert!(!has_tracker_query(q), "{q}");
        }
    }

    #[cfg(not(feature = "e2e-local-trackers"))]
    #[test]
    fn a_loopback_tracker_is_asked_only_at_the_announce_path() {
        // Only a tracker the operator named reaches this rule.
        let url = |s: &str| url::Url::parse(s).unwrap();
        let loopback: [IpAddr; 2] = ["127.0.0.2".parse().unwrap(), "::1".parse().unwrap()];
        let lan: IpAddr = "192.168.1.2".parse().unwrap();
        let global: IpAddr = "93.184.216.34".parse().unwrap();
        for a in loopback {
            for u in [
                "http://h/announce",
                "http://h/announce.php",
                "http://h/announce?x=1",
                "http://h/announce.php?x=1#y",
                // A separator after the path, in the query, is not one.
                "http://h/announce?x=1/../y%2F",
            ] {
                assert_eq!(ssrf_refusal(&url(u), &[a]), None, "{u} {a}");
            }
            for u in [
                "http://h/abcd/announce",
                "http://h/announce/abcd",
                "http://h/admin/announce",
                "http://h/announce%2F..%2Fdelete",
                "http://h/announce\\x",
                "http://h/admin",
                "http://h/",
                // A scrape path never starts `/announce`.
                "http://h/scrape",
                "http://h/scrape.php",
                "http://h/abcd/scrape",
            ] {
                assert!(ssrf_refusal(&url(u), &[a]).is_some(), "{u} {a}");
                // One loopback address among others is enough.
                assert!(ssrf_refusal(&url(u), &[global, a]).is_some(), "{u} {a}");
            }
        }
        // A v4 loopback written as v6 is loopback.
        let mapped: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        assert!(ssrf_refusal(&url("http://h/x"), &[mapped]).is_some());
        // Elsewhere any path is asked.
        for a in [lan, global] {
            assert_eq!(ssrf_refusal(&url("http://h/x"), &[a]), None);
        }
    }

    #[test]
    fn a_redirect_is_trusted_as_the_address_that_answered_it() {
        let public: IpAddr = "93.184.216.34".parse().unwrap();
        let lan: IpAddr = "192.168.1.2".parse().unwrap();
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let proxy: IpAddr = "10.9.9.9".parse().unwrap();
        // A name found at one public and one local address: the one that
        // answered decides, whichever was found first.
        for local in [lan, loopback] {
            for found in [[public, local], [local, public]] {
                assert!(moved_by_a_public_tracker(Some(public), &found), "{found:?}");
                assert!(!moved_by_a_public_tracker(Some(local), &found), "{found:?}");
                // Written as v6, the same address.
                let mapped = match public {
                    IpAddr::V4(v4) => IpAddr::V6(v4.to_ipv6_mapped()),
                    v6 => v6,
                };
                assert!(moved_by_a_public_tracker(Some(mapped), &found));
                // Unknown, or an address it was not reached at (a proxy's):
                // any of them may have answered, so not every one is public.
                for endpoint in [None, Some(proxy)] {
                    assert!(!moved_by_a_public_tracker(endpoint, &found), "{endpoint:?}");
                }
            }
        }
        // Every address public: public whatever the endpoint says.
        let both = [public, "8.8.8.8".parse().unwrap()];
        for endpoint in [None, Some(public), Some(loopback), Some(proxy)] {
            assert!(moved_by_a_public_tracker(endpoint, &both), "{endpoint:?}");
        }
        // Every address local, and none at all: never.
        for endpoint in [None, Some(lan), Some(public)] {
            assert!(!moved_by_a_public_tracker(endpoint, &[lan, loopback]));
            assert!(!moved_by_a_public_tracker(endpoint, &[]));
        }
    }

    /// A body sent as `chunks`, each `gap` after the one before.
    fn trickle(
        chunks: Vec<Vec<u8>>,
        gap: Duration,
    ) -> impl futures::Stream<Item = anyhow::Result<bytes::Bytes>> {
        futures::stream::iter(chunks).then(move |chunk| async move {
            tokio::time::sleep(gap).await;
            Ok(bytes::Bytes::from(chunk))
        })
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_is_read_up_to_the_length_cap_and_refused_past_it() {
        let half = MAX_RESPONSE_LENGTH / 2;
        let body = read_body(trickle(
            vec![vec![b'a'; half], vec![b'b'; half]],
            Duration::ZERO,
        ))
        .await
        .unwrap();
        assert_eq!(body.len(), MAX_RESPONSE_LENGTH);

        let e = read_body(trickle(
            vec![vec![b'a'; half], vec![b'b'; half], vec![b'c']],
            Duration::ZERO,
        ))
        .await
        .unwrap_err();
        assert!(e.is::<TooLong>(), "{e:#}");
    }

    // The longest answer read holds fewer than MAX_I2P_PEERS compact I2P
    // peers: the shortest answer that holds that many is refused before it
    // is parsed, so the length cap is what bounds a compact answer.
    #[tokio::test(start_paused = true)]
    async fn the_length_cap_bounds_a_compact_i2p_answer() {
        let answer = |hashes: usize| {
            let mut body = format!("d5:peers{}:", hashes * I2P_HASH_LEN).into_bytes();
            body.resize(body.len() + hashes * I2P_HASH_LEN, 7);
            body.push(b'e');
            body
        };
        let longest = (0..MAX_I2P_PEERS)
            .rev()
            .find(|&hashes| answer(hashes).len() <= MAX_RESPONSE_LENGTH)
            .unwrap();
        let body = read_body(trickle(vec![answer(longest)], Duration::ZERO))
            .await
            .unwrap();
        let read = crate::bencode::from_bytes::<TrackerResponse<'_, I2pPeers>>(&body)
            .unwrap()
            .peers;
        assert_eq!(read.hashes.len(), longest);
        assert!(longest < MAX_I2P_PEERS);
        for hashes in [longest + 1, MAX_I2P_PEERS] {
            let e = read_body(trickle(vec![answer(hashes)], Duration::ZERO))
                .await
                .unwrap_err();
            assert!(e.is::<TooLong>(), "{e:#}");
        }
    }

    // libtorrent's `http_connection` bounds a GET by its completion timeout
    // alone: a tracker that pauses between bytes for longer than the
    // receive timeout of a UDP tracker still has its answer read.
    #[tokio::test(start_paused = true)]
    async fn a_tracker_may_pause_between_bytes_past_the_receive_timeout() {
        let gap = crate::tracker::tracker_comms::RECEIVE_TIMEOUT * 4;
        let body = read_body(trickle(vec![b"d".to_vec(), b"e".to_vec()], gap))
            .await
            .unwrap();
        assert_eq!(body, b"de");
    }

    // A connector whose connection opens `after` it is asked for.
    #[derive(Clone)]
    struct OpensAfter(Duration);

    impl tower_service::Service<()> for OpensAfter {
        type Response = ();
        type Error = anyhow::Error;
        type Future =
            std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<()>> + Send>>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<anyhow::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, (): ()) -> Self::Future {
            let after = self.0;
            Box::pin(async move {
                tokio::time::sleep(after).await;
                Ok(())
            })
        }
    }

    // One hop of a GET under `phases`, its connection made through the
    // tracker clients' stamping layer: the name is found `lookup` after the
    // hop begins, the connection opens `open` after that, the headers come
    // `head` after it opens, and each of `gaps` passes before a byte of the
    // body. The body read, or the bound it was given up at.
    async fn hop(
        phases: Phases,
        lookup: Duration,
        open: Duration,
        head: Duration,
        gaps: &[Duration],
    ) -> Result<Vec<u8>, Duration> {
        let given_up = |e: anyhow::Error| e.downcast::<Unanswered>().unwrap().0;
        let began = Instant::now();
        by(|| phases.found(began), async {
            tokio::time::sleep(lookup).await;
            Ok(())
        })
        .await
        .map_err(given_up)?;
        let connecting = phases.connecting(began, Instant::now());
        let opened = Opened::default();
        let mut connector =
            tower_layer::Layer::layer(&crate::core::net::StampsOpened, OpensAfter(open));
        headers(phases, connecting, &opened, async {
            tower_service::Service::call(&mut connector, ()).await?;
            tokio::time::sleep(head).await;
            Ok(())
        })
        .await
        .map_err(given_up)?;
        let chunks = futures::stream::iter(gaps.to_vec()).then(|gap| async move {
            tokio::time::sleep(gap).await;
            Ok(bytes::Bytes::from_static(b"x"))
        });
        read_body(timed(phases, connecting, opened.at(), chunks))
            .await
            .map_err(given_up)
    }

    const fn secs(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    // i2psnark gives the lookup, connect and send of a GET to an I2P tracker
    // 45 s together, the headers 45 s from the send, and the body 60 s
    // between reads with no bound on the whole.
    #[tokio::test(start_paused = true)]
    async fn an_i2p_tracker_has_45_s_to_open_45_s_to_answer_and_60_s_between_reads() {
        let i2p = Phases::I2p;
        let slow = [secs(59), secs(59), secs(59)];
        assert_eq!(
            hop(i2p, secs(0), secs(40), secs(40), &slow).await,
            Ok(b"xxx".to_vec())
        );
        assert_eq!(
            hop(i2p, secs(0), secs(46), secs(0), &[]).await,
            Err(I2P_HEADER_TIMEOUT),
            "a connection that opens 46 s in"
        );
        assert_eq!(
            hop(i2p, secs(20), secs(26), secs(0), &[]).await,
            Err(I2P_HEADER_TIMEOUT),
            "the lookup counts toward the 45 s"
        );
        assert_eq!(
            hop(i2p, secs(0), secs(1), secs(46), &[]).await,
            Err(I2P_HEADER_TIMEOUT),
            "headers 46 s after the send"
        );
        assert_eq!(
            hop(i2p, secs(0), secs(1), secs(1), &[secs(59), secs(61)]).await,
            Err(I2P_INACTIVITY_TIMEOUT),
            "a 61 s pause in the body"
        );
    }

    // libtorrent 2.1 gives a GET off I2P twice the completion timeout for
    // its lookup, the completion timeout again to open the connection, and
    // the completion timeout from the open for the rest
    // (src/http_connection.cpp:399-436, 512, 622-623).
    #[tokio::test(start_paused = true)]
    async fn a_tracker_off_i2p_has_its_lookup_its_connect_and_its_answer_timed_apart() {
        let completion = crate::tracker::tracker_comms::COMPLETION_TIMEOUT;
        assert_eq!(completion, secs(30));
        let clearnet = Phases::Clearnet { completion };
        assert_eq!(
            hop(clearnet, secs(59), secs(29), secs(10), &[secs(10), secs(9)]).await,
            Ok(b"xx".to_vec())
        );
        assert_eq!(
            hop(clearnet, secs(61), secs(0), secs(0), &[]).await,
            Err(completion * 2),
            "a lookup past twice the completion timeout"
        );
        assert_eq!(
            hop(clearnet, secs(0), secs(31), secs(0), &[]).await,
            Err(completion),
            "a connection that opens 31 s after the lookup"
        );
        assert_eq!(
            hop(clearnet, secs(0), secs(1), secs(10), &[secs(10), secs(11)]).await,
            Err(completion),
            "an answer that ends 31 s after the open"
        );
    }

    // Which phases a tracker's GET is timed by: i2psnark's on I2P,
    // libtorrent's off it.
    #[test]
    fn a_get_is_timed_as_its_trackers_network_has_it() {
        let completion = secs(30);
        let of = |url: &str| Phases::of(&url.parse().unwrap(), completion);
        assert_eq!(of("http://tracker.i2p/announce"), Phases::I2p);
        assert_eq!(
            of("http://tracker.example.org/announce"),
            Phases::Clearnet { completion }
        );
    }

    // The connection a tracker's client opens is stamped in the slot of the
    // request sent; a fetch client's is not.
    #[tokio::test]
    async fn a_tracker_clients_connection_is_stamped_as_opened() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", listener.local_addr().unwrap());
        let serve = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    let mut byte = [0u8; 1];
                    socket.read_exact(&mut byte).await.unwrap();
                    head.push(byte[0]);
                }
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
            }
        });
        let tracker = ClientShape::of(ClientUse::Tracker { title_case: false });
        for (shape, stamped) in [(tracker, true), (ClientShape::FETCH, false)] {
            let client =
                crate::test_support::client(reqwest::Client::builder().no_proxy(), None, &shape)
                    .unwrap();
            let opened = Opened::default();
            let response = stamped_in(&opened, client.get(&url).send()).await.unwrap();
            assert!(response.status().is_success());
            assert_eq!(opened.at().is_some(), stamped, "{shape:?}");
        }
        serve.await.unwrap();
    }

    #[test]
    fn parse_peers_dict() {
        let buf = b"ld2:ip9:127.0.0.14:porti100eed2:ip39:6969:6969:6969:6969:6969:6969:6969:69694:porti101eee";
        dbg!(crate::bencode::dyn_from_bytes::<ByteBuf>(buf).unwrap());
        let peers = crate::bencode::from_bytes::<Peers<SocketAddrV4>>(buf).unwrap();
        assert_eq!(
            peers.iter().collect::<Vec<_>>(),
            vec![
                "127.0.0.1:100".parse().unwrap(),
                "[6969:6969:6969:6969:6969:6969:6969:6969]:101"
                    .parse()
                    .unwrap()
            ]
        );
    }

    // The one address [`refusing`] answers, which the session refuses.
    const REFUSED: IpAddr = IpAddr::V4(std::net::Ipv4Addr::new(192, 0, 2, 9));

    // A GET of `tracker` for an announce, named by the operator, through
    // `resolver`; every address but [`REFUSED`] may be reached.
    async fn announce_at(
        tracker: &url::Url,
        resolver: &dyn Resolver,
        allow_idna: bool,
    ) -> anyhow::Result<Answer> {
        let reachable: Reachable = std::sync::Arc::new(|ip| {
            if ip == REFUSED {
                Err(crate::tracker::tracker_comms::Unreachable::Filtered)
            } else {
                Ok(())
            }
        });
        get(
            &Held,
            resolver,
            &reachable,
            tracker,
            None,
            NamedBy::Operator,
            None,
            "info_hash=x",
            "Weaver",
            &AnnounceShape::WEAVER,
            allow_idna,
            crate::tracker::tracker_comms::COMPLETION_TIMEOUT,
            weaver_tunnel::i2p::session::Caller::SHARED,
        )
        .await
    }

    // Clients held to their target, as the session's are: each follows no
    // redirect, so every hop comes back to the engine.
    struct Held;

    impl HttpClients for Held {
        fn i2p(&self) -> Option<std::sync::Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }

        fn client(
            &self,
            target: Option<HttpTarget<'_>>,
            shape: &ClientShape,
        ) -> anyhow::Result<reqwest::Client> {
            crate::test_support::client(reqwest::Client::builder().no_proxy(), target, shape)
        }
    }

    // A resolver that answers every name with [`REFUSED`], so a GET past
    // the name rule fails at the address with nothing sent.
    fn refusing() -> Answering {
        Answering {
            answer: Resolved::Addresses(vec![SocketAddr::new(REFUSED, 80)]),
            asked: Default::default(),
        }
    }

    // A tracker whose host has an internationalized label, written as such
    // or in Unicode, is refused before its name is looked up, unless the
    // session allows such names (libtorrent `allow_idna`, off by default).
    #[tokio::test]
    async fn a_tracker_at_an_internationalized_name_is_refused_unlooked_up() {
        for tracker in [
            "http://xn--bcher-kva.example/announce",
            "http://b\u{fc}cher.example/announce",
            "https://tracker.XN--bcher-kva.example:8443/announce",
        ] {
            let tracker = url::Url::parse(tracker).unwrap();
            let resolver = refusing();
            let refused = announce_at(&tracker, &resolver, false).await.err().unwrap();
            assert!(
                format!("{refused:#}").contains("IDNA"),
                "{tracker}: {refused:#}"
            );
            assert_eq!(resolver.asked.load(std::sync::atomic::Ordering::SeqCst), 0);

            let resolver = refusing();
            let failed = announce_at(&tracker, &resolver, true).await.err().unwrap();
            assert!(
                !format!("{failed:#}").contains("IDNA"),
                "{tracker}: {failed:#}"
            );
            assert_eq!(resolver.asked.load(std::sync::atomic::Ordering::SeqCst), 1);
        }
        // A plain name is looked up.
        let resolver = refusing();
        let plain = url::Url::parse("http://tracker.example/announce").unwrap();
        assert!(announce_at(&plain, &resolver, false).await.is_err());
        assert_eq!(resolver.asked.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    // A tracker that redirects to an internationalized name is refused at
    // the redirect, before the name is looked up.
    #[tokio::test]
    async fn a_redirect_to_an_internationalized_name_is_refused() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    let mut byte = [0u8; 1];
                    socket.read_exact(&mut byte).await.unwrap();
                    head.push(byte[0]);
                }
                socket
                    .write_all(
                        b"HTTP/1.1 302 Found\r\n\
                          Location: http://xn--bcher-kva.example/announce\r\n\
                          Content-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
            }
        });
        let tracker = url::Url::parse(&format!("http://127.0.0.1:{port}/announce")).unwrap();
        let resolver = refusing();
        let refused = announce_at(&tracker, &resolver, false).await.err().unwrap();
        assert!(format!("{refused:#}").contains("IDNA"), "{refused:#}");
        assert_eq!(resolver.asked.load(std::sync::atomic::Ordering::SeqCst), 0);
        // Allowed, the redirect's name is looked up.
        let resolver = refusing();
        let followed = announce_at(&tracker, &resolver, true).await;
        assert!(followed.is_err());
        assert_eq!(resolver.asked.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn an_internationalized_label_is_one_starting_xn_dash_dash() {
        for host in ["xn--bcher-kva.example", "a.XN--x.example", "a.b.xn--"] {
            assert!(is_idna(host), "{host}");
        }
        for host in [
            "example.com",
            "xn-.example",
            "axn--b.example",
            "x",
            "",
            "\u{fc}.de",
        ] {
            assert!(!is_idna(host), "{host}");
        }
    }
}
