// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use crate::core::hash_id::Id20;
use crate::core::peer_id::rtc_peer_id;
use crate::meter::Meter;
use crate::rtc::{OfferedBy, Reservation, ReservedFor, TorrentPlace};
use crate::tracker::Unreachable;
use crate::{
    listen::PeerAcceptor,
    mse::{Encryption, EncryptionPolicy},
    peer_handle::{Candidate, PeerHandle, TrackerPeerId},
    read_buf::ReadBuf,
    session_stats::incoming::{EncryptionEnd, IncomingEnd},
    stream_connect::{ConnectionKind, Link},
    torrent_state::{AddIncomingPeerResult, TorrentStateLive},
};
use anyhow::{Context, bail};
use futures::{StreamExt, TryFutureExt, stream::FuturesUnordered};
use tracing::{Instrument, debug, debug_span, trace, warn};

use super::{
    ACCEPT_BACKOFF, CheckedIncomingConnection, FetchingMagnet, IncomingForFetch, Session, Target,
    TorrentId,
};

impl Session {
    /// Whether this route has an endpoint for WebRTC peers.
    pub fn webrtc_available(&self) -> bool {
        self.rtc.is_some()
    }

    /// Route-local counters and gauges with a fixed vocabulary and no peer identifiers.
    pub fn webrtc_metrics(&self) -> Vec<(&'static str, u64)> {
        self.webrtc_snapshot()
            .into_iter()
            .map(|(metric, n)| (metric.name(), n))
            .collect()
    }

    /// All live routes draw from these same process pools.
    pub fn webrtc_pools(&self) -> Vec<crate::session_stats::webrtc::WebRtcPool> {
        use crate::session_stats::webrtc::WebRtcPool;
        use weaver_webrtc::budget::Class;
        let Some(endpoint) = &self.rtc else {
            return Vec::new();
        };
        let trackers = endpoint.trackers();
        let budget = trackers.budget();
        [
            ("packet", Class::Packet),
            ("receive", Class::Receive),
            ("send", Class::Send),
            ("handshake", Class::Handshake),
            ("signalling", Class::Signalling),
            ("offer", Class::Offer),
        ]
        .into_iter()
        .map(|(name, class)| {
            let (used, limit, denials) = budget.usage(class);
            WebRtcPool {
                name,
                in_slots: matches!(class, Class::Offer),
                used: used as u64,
                limit: limit as u64,
                denials,
            }
        })
        .chain([trackers.setup_pool()])
        .collect()
    }

    pub fn webrtc_snapshot(&self) -> Vec<(crate::session_stats::webrtc::WebRtcMetric, u64)> {
        use crate::session_stats::webrtc::WebRtcMetric::Event;
        let Some(rtc) = &self.rtc else {
            return Vec::new();
        };
        let mut metrics = rtc.metrics();
        let events = self
            .stats
            .incoming
            .rtc_admission()
            .into_iter()
            .chain(self.stats.swarm.rtc_ends());
        metrics.extend(events.map(|(name, n)| (Event(name), n)));
        metrics
    }

    /// A checked file may already be announcing under the add's claim,
    /// before it has a live peer table. A removed torrent has no claim.
    pub(crate) fn rtc_claimed(&self, hash: crate::core::hash_id::Id20) -> bool {
        use crate::peer_handle::Network;
        let db = self.db.read();
        let target = db.target_of(hash);
        let claimed = db.index.by_hash(hash).is_some();
        drop(db);
        match target {
            Some(Target::Torrent(_, t)) => t.networks().holds(Network::Rtc),
            Some(Target::Fetching(m)) => m.networks.holds(Network::Rtc),
            None => claimed,
        }
    }

    /// An add can start announcing before its handle is installed. Use its
    /// full claim so a hybrid shares one allowance from the first announce.
    pub(crate) fn rtc_hashes(
        &self,
        hash: crate::core::hash_id::Id20,
    ) -> Option<crate::core::hash_id::InfoHashes> {
        let db = self.db.read();
        match db.index.by_hash(hash)? {
            super::Indexed::Torrent(id) => Some(db.torrents.get(&id)?.info_hashes()),
            super::Indexed::Fetching(key) => Some(db.fetching.get(&key)?.info_hashes),
        }
    }

    pub(crate) fn rtc_permits(
        &self,
        hash: crate::core::hash_id::Id20,
        candidate: Candidate,
    ) -> bool {
        use crate::peer_handle::Network;
        // Only a new setup needs a free slot of the session's, and a torrent
        // that takes connections. Address checks during ICE already own
        // theirs, including when that took the last one.
        let new_setup = match candidate {
            Candidate::Ip(a) => {
                if self.may_reach(a.ip()).is_err() || self.refuses_port(a.port()) {
                    return false;
                }
                false
            }
            Candidate::Rtc(_) if self.connection_slots.free() == 0 => return false,
            Candidate::Rtc(_) => true,
            // No data channel reaches a destination.
            Candidate::I2p(_) => return false,
        };
        let (target, fetch_permits) = {
            let db = self.db.read();
            (db.target_of(hash), db.fetch_rtc_permits(hash, candidate))
        };
        match target {
            Some(Target::Torrent(_, t)) if t.networks().holds(Network::Rtc) => {
                t.running().is_some_and(|live| {
                    (!new_setup || live.accepts_rtc()) && live.rtc_permits(candidate)
                })
            }
            Some(Target::Fetching(m)) => m.networks.holds(Network::Rtc) && fetch_permits,
            _ => false,
        }
    }

    /// Both a remote offer and an answer to our offer start real setup
    /// work. Neither may borrow the listener's over-cap slack. At a full
    /// torrent a peer's offer goes on without a place of the torrent's.
    pub(crate) fn reserve_rtc(
        &self,
        hash: crate::core::hash_id::Id20,
        peer: TrackerPeerId,
        offered_by: OfferedBy,
    ) -> Option<Reservation> {
        use crate::peer_handle::Network;
        let candidate = Candidate::Rtc(peer);
        let slot = self.connection_slots.try_open()?;
        let (target, fetch_permits) = {
            let db = self.db.read();
            (db.target_of(hash), db.fetch_rtc_permits(hash, candidate))
        };
        let target = match target {
            Some(Target::Torrent(_, t)) if t.networks().holds(Network::Rtc) => {
                let live = t.running()?;
                if !live.rtc_permits(candidate) {
                    return None;
                }
                ReservedFor::Live(Arc::downgrade(&live), live.reserve_rtc(offered_by)?)
            }
            Some(Target::Fetching(m)) if m.networks.holds(Network::Rtc) && fetch_permits => {
                ReservedFor::Fetch(Arc::downgrade(&m))
            }
            _ => return None,
        };
        Some(Reservation {
            slot: Some(slot),
            target,
        })
    }

    pub(crate) fn finish_rtc(&self, hashes: crate::core::hash_id::InfoHashes) {
        if let Some(endpoint) = &self.rtc {
            for hash in hashes.ids20() {
                endpoint.finish(hash);
            }
        }
    }

    pub(crate) fn end_rtc(&self, hashes: crate::core::hash_id::InfoHashes) {
        if let Some(endpoint) = &self.rtc {
            for hash in hashes.ids20() {
                endpoint.end(hash);
            }
        }
    }

    // The session's one address rule, whichever direction the connection
    // goes (libtorrent `session_impl::incoming_connection` refuses a
    // filtered endpoint with `peer_blocked_alert::ip_filter`; it never sees
    // one of a family it has no listen socket for).
    fn address_rules(
        &self,
        addr: std::net::SocketAddr,
        refused: &impl Fn(IncomingEnd),
    ) -> anyhow::Result<()> {
        if let Err(why) = self.may_reach(addr.ip()) {
            if why == Unreachable::Filtered {
                self.stats
                    .counters
                    .blocked_incoming
                    .fetch_add(1, Ordering::Relaxed);
                refused(IncomingEnd::Filtered);
            } else {
                refused(IncomingEnd::Family);
            }
            bail!(IncomingRefusal::Unreachable { why });
        }
        // No peer on a privileged port is kept, whichever way it connects
        // (libtorrent `torrent::privileged_port_updated` disconnects one).
        if self.refuses_port(addr.port()) {
            refused(IncomingEnd::PrivilegedPort);
            bail!(IncomingRefusal::PrivilegedPort);
        }
        Ok(())
    }

    /// The checks a link that arrived to one of the session's transports
    /// passes before it goes to what it greets: every transport's incoming
    /// links come here, `peer` being who is at the remote end.
    #[cfg(test)]
    pub(super) async fn check_incoming_connection(
        self: Arc<Self>,
        peer: PeerHandle,
        kind: ConnectionKind,
        tls: bool,
        reader: crate::type_aliases::BoxAsyncReadVectored,
        writer: crate::type_aliases::BoxAsyncWrite,
    ) -> anyhow::Result<(CheckedFor, CheckedIncomingConnection)> {
        self.check_link(Link::new(kind, peer, reader, writer, None), tls)
            .await
    }

    async fn check_link(
        self: Arc<Self>,
        link: Link,
        tls: bool,
    ) -> anyhow::Result<(CheckedFor, CheckedIncomingConnection)> {
        let Link {
            peer,
            kind,
            read: reader,
            write: writer,
            rtc,
            ..
        } = link;
        anyhow::ensure!(
            (kind == ConnectionKind::Rtc) == rtc.is_some()
                && matches!(peer, PeerHandle::Rtc(_)) == rtc.is_some()
                && !(tls && rtc.is_some()),
            IncomingRefusal::WrongTransport
        );
        let handshake_timeout = self.peer_opts.handshake_timeout_over(kind);
        let refused = |end: IncomingEnd| self.stats.incoming.ended(kind, end);

        // The address rules hold for a peer at an address; one with none
        // (an I2P peer) has no IP to filter and no port to judge.
        if let Some(addr) = peer.addr() {
            self.address_rules(addr, &refused)?;
        }

        // Every byte from here on crossed the peer's socket for the torrent
        // it greets, and is charged to it once the connection is its own.
        let (meter, mut reader, writer) = Meter::wrap(reader, writer);

        let mut reserved = None;
        let mut fetching = None;
        let mut send_first = None;
        let opened_by_peer = rtc.as_ref().is_none_or(|offer| !offer.ours);
        let (encryption, mut writer, named, skey_named) = if let Some(offer) = rtc {
            // DTLS has already secured this channel. Bind our greeting to
            // the offered hash before either side waits for the other.
            use crate::peer_handle::Network;
            let target = self.db.read().target_of(offer.hash);
            send_first = Some(match (target, offer.reservation.target) {
                (Some(Target::Torrent(_, t)), ReservedFor::Live(owner, place))
                    if t.networks().holds(Network::Rtc) =>
                {
                    let Some(live) = t.live().filter(|live| owner.ptr_eq(&Arc::downgrade(live)))
                    else {
                        refused(IncomingEnd::NotLive);
                        bail!(IncomingRefusal::RestartedInSetup);
                    };
                    if !live.accepts_rtc() {
                        refused(IncomingEnd::NotAllowed);
                        bail!(IncomingRefusal::NoDataChannels);
                    }
                    if peer
                        .addr()
                        .is_some_and(|addr| !live.rtc_permits(Candidate::Ip(addr)))
                    {
                        refused(IncomingEnd::Banned);
                        bail!(IncomingRefusal::Banned);
                    }
                    reserved = Some((live, place));
                    let hashes = t.info_hashes();
                    crate::peer_connection::greeting(
                        hashes,
                        rtc_peer_id(t.shared().peer_id),
                        hashes.is_v2(offer.hash),
                        !t.is_private() && self.get_dht().is_some(),
                    )
                }
                (Some(Target::Fetching(m)), ReservedFor::Fetch(owner))
                    if m.networks.holds(Network::Rtc) && owner.ptr_eq(&Arc::downgrade(&m)) =>
                {
                    let id = rtc_peer_id(m.peer_id);
                    fetching = Some(m);
                    crate::peer_protocol::Handshake::new(offer.hash, id)
                }
                _ => {
                    refused(IncomingEnd::NotAllowed);
                    bail!(IncomingRefusal::DataChannelRefused);
                }
            });
            (
                crate::mse::Encryption::None,
                writer.into(),
                None,
                Some(offer.hash),
            )
        } else if tls {
            // TLS starts with the torrent's SNI. Its CA checks the peer's
            // chain and our identity under it answers. No MSE runs inside it.
            let greeted = tokio::time::timeout(handshake_timeout, async {
                let incoming = crate::ssl::Incoming::start(reader, writer)
                    .await
                    .context("not a TLS connection")?;
                let sni = incoming.server_name().context(IncomingRefusal::NamesNone)?;
                let (id, config) = crate::ssl::SslTorrent::hash_named(&sni)
                    .and_then(|hash| {
                        let db = self.db.read();
                        let (id, t) = db.by_hash(hash)?;
                        let ssl = t.shared().ssl.as_ref()?;
                        ssl.answers_to(&sni).then(|| (id, ssl.server_config()))
                    })
                    .with_context(|| IncomingRefusal::UnknownName {
                        sni: sni.to_string(),
                    })?;
                let config = config.context(IncomingRefusal::NoIdentity { id })?;
                let (r, w) = incoming.accept(config).await.context("TLS handshake")?;
                anyhow::Ok((r, w, id))
            })
            .await
            .context("TLS handshake timed out");
            let (r, w, named) = match greeted {
                Ok(Ok(greeted)) => greeted,
                Ok(Err(e)) | Err(e) => {
                    refused(IncomingEnd::Tls);
                    return Err(e);
                }
            };
            reader = r;
            (crate::mse::Encryption::None, w.into(), Some(named), None)
        } else {
            // With encryption enabled, an encrypted connection is unwrapped here
            // and a plaintext one passed through (or refused); with it disabled
            // the halves are left as they are. A method is settled only when the
            // encryption handshake ran.
            // Each connection is kept under its torrent's encryption: an
            // encrypted one names its torrent in the encryption handshake, a
            // plaintext one only in its BitTorrent handshake.
            let session_policy = self.connector.encryption();
            let incoming = self.db.read().index.incoming(session_policy);
            let (encryption, writer, skey) = crate::mse::upgrade_incoming(
                incoming,
                &mut reader,
                writer,
                handshake_timeout,
                |obfuscated| {
                    let (hash, _, policy) = self
                        .db
                        .read()
                        .index
                        .by_obfuscated(obfuscated, session_policy)?;
                    Some((hash, policy))
                },
            )
            .await
            .inspect_err(|e| {
                refused(IncomingEnd::Encryption);
                self.stats.incoming.encryption(kind, EncryptionEnd::of(e));
            })
            .context("error in the encryption handshake")?;
            (encryption, writer, None, skey)
        };

        let mut read_buf = ReadBuf::new();
        let greeting = async {
            if let Some(ours) = send_first {
                let mut bytes = [0; 68];
                let len = ours.serialize_unchecked_len(&mut bytes);
                tokio::time::timeout(handshake_timeout, writer.write_all(&mut bytes[..len]))
                    .await
                    .context("data channel greeting timed out")?
                    .context("writing data channel greeting")?;
            }
            read_buf
                .read_handshake(&mut reader, handshake_timeout)
                .await
                .context("error reading handshake")
        };
        // A peer need not be reading our greeting. Cancel the write as
        // well as the read when the run ends or the fetch closes its queue.
        let h = if kind == ConnectionKind::Rtc {
            let ended = async {
                if let Some((live, _)) = &reserved {
                    live.rtc_ended().await;
                } else if let Some(magnet) = &fetching {
                    magnet.incoming.closed().await;
                }
            };
            tokio::select! {
                biased;
                () = ended => {
                    refused(IncomingEnd::NotLive);
                    bail!(IncomingRefusal::EndedInHandshake);
                }
                result = greeting => result,
            }
        } else {
            greeting.await
        }
        .inspect_err(|_| refused(IncomingEnd::Handshake))?;
        trace!(%peer, ?kind, "received handshake");

        let target = self
            .db
            .read()
            .target_of(h.info_hash)
            .context(IncomingRefusal::UnknownTorrent)
            .inspect_err(|_| refused(IncomingEnd::UnknownTorrent))?;
        let checked = |reader, writer, handshake, read_buf| CheckedIncomingConnection {
            opened_by_peer,
            peer,
            reader,
            writer,
            kind,
            handshake,
            read_buf,
            encryption,
            meter,
        };
        let (id, torrent) = match target {
            Target::Torrent(id, torrent) => (id, torrent),
            // A magnet whose metadata is being fetched takes the connection
            // into its fetch, as libtorrent attaches a peer to a torrent
            // with no metadata yet (`peer_connection::attach_to_torrent`).
            // It has no SSL certificate before its metadata, so it is
            // never named over TLS.
            Target::Fetching(magnet) => {
                if reserved.is_some()
                    || fetching
                        .as_ref()
                        .is_some_and(|original| !Arc::ptr_eq(original, &magnet))
                {
                    refused(IncomingEnd::NotLive);
                    bail!(IncomingRefusal::TorrentEndedInHandshake);
                }
                // The encryption handshake must have named this magnet's
                // add by a hash its claim holds now: the ones the link
                // named, and those its metadata added once it held them.
                if let Some(skey) = skey_named
                    && !matches!(
                        self.db.read().target_of(skey),
                        Some(Target::Fetching(named)) if Arc::ptr_eq(&named, &magnet)
                    )
                {
                    refused(IncomingEnd::Encryption);
                    self.stats
                        .incoming
                        .encryption(kind, EncryptionEnd::TorrentMismatch);
                    bail!(IncomingRefusal::NamedAnotherMagnet { skey });
                }
                if h.peer_id == magnet.peer_id
                    || (kind == ConnectionKind::Rtc && h.peer_id == rtc_peer_id(magnet.peer_id))
                {
                    refused(IncomingEnd::Ourselves);
                    bail!(IncomingRefusal::Ourselves);
                }
                if named.is_some() {
                    refused(IncomingEnd::Tls);
                    bail!(IncomingRefusal::TlsForMagnet);
                }
                let policy = magnet
                    .peer_opts
                    .encryption_under(self.connector.encryption());
                if !kind.capabilities().encrypted && !policy.allows(encryption) {
                    refused(IncomingEnd::NotAllowed);
                    bail!(IncomingRefusal::MagnetEncryption { encryption, policy });
                }
                return Ok((
                    CheckedFor::Fetch(magnet),
                    checked(reader, writer, h, read_buf),
                ));
            }
        };
        self.checked_for_torrent(
            id,
            torrent,
            skey_named,
            named,
            checked(reader, writer, h, read_buf),
            reserved,
        )
    }

    /// The checks a connection that greets torrent `id` passes: it is taken
    /// only by the torrent's run. `skey_named` is the id its encryption
    /// handshake named, `named` the torrent its TLS connection named.
    fn checked_for_torrent(
        &self,
        id: crate::session::TorrentId,
        torrent: crate::torrent_state::ManagedTorrentHandle,
        skey_named: Option<crate::core::hash_id::Id20>,
        named: Option<crate::session::TorrentId>,
        checked: CheckedIncomingConnection,
        reserved: Option<(Arc<TorrentStateLive>, TorrentPlace)>,
    ) -> anyhow::Result<(CheckedFor, CheckedIncomingConnection)> {
        let (kind, encryption) = (checked.kind, checked.encryption);
        let refused = |end: IncomingEnd| self.stats.incoming.ended(kind, end);
        let h = &checked.handshake;
        // The encryption handshake keyed the stream to one torrent; the
        // BitTorrent handshake must greet that torrent, by either of a
        // hybrid's ids (libtorrent `bt_peer_connection::on_receive`, "verify
        // info hash" once attached by `find_encrypted_torrent`).
        if let Some(skey) = skey_named
            && !torrent.info_hashes().answers_to(skey)
        {
            refused(IncomingEnd::Encryption);
            self.stats
                .incoming
                .encryption(kind, EncryptionEnd::TorrentMismatch);
            bail!(IncomingRefusal::NamedAnotherTorrent { skey, id });
        }
        let local = torrent.shared().peer_id;
        if h.peer_id == local || (kind == ConnectionKind::Rtc && h.peer_id == rtc_peer_id(local)) {
            refused(IncomingEnd::Ourselves);
            bail!(IncomingRefusal::Ourselves);
        }
        // An SSL torrent takes a connection only through TLS under its own
        // CA, and a TLS connection only greets the torrent it named.
        match named {
            Some(named) if named != id => {
                refused(IncomingEnd::Tls);
                bail!(IncomingRefusal::TlsNamedAnother { named, id })
            }
            Some(_) => {}
            None if torrent.is_ssl() => {
                refused(IncomingEnd::NotAllowed);
                bail!(IncomingRefusal::PlainToSsl { id })
            }
            None => {
                let policy = torrent
                    .shared()
                    .options
                    .peer_opts
                    .encryption_under(self.connector.encryption());
                if !kind.capabilities().encrypted && !policy.allows(encryption) {
                    refused(IncomingEnd::NotAllowed);
                    bail!(IncomingRefusal::TorrentEncryption {
                        id,
                        encryption,
                        policy
                    });
                }
            }
        }

        // Only a live torrent takes a peer that connects: one that checks
        // its files, or is paused, refuses it before a byte of ours is
        // written (libtorrent `torrent::attach_peer` disconnects it with
        // `torrent_not_ready` while the files are checked).
        match torrent.live() {
            Some(live) => {
                let permit = match reserved {
                    Some((run, place)) if Arc::ptr_eq(&run, &live) => match place {
                        TorrentPlace::Held(permit) => Some(permit),
                        TorrentPlace::AtAdmission => None,
                    },
                    Some(_) => {
                        refused(IncomingEnd::NotLive);
                        bail!(IncomingRefusal::RestartedInHandshake);
                    }
                    None => None,
                };
                Ok((CheckedFor::Live(live, permit), checked))
            }
            None => {
                refused(IncomingEnd::NotLive);
                bail!(IncomingRefusal::NotLive { id });
            }
        }
    }

    /// Accepts on a listener's sockets; `tls` says it is the SSL listener.
    pub(super) fn spawn_listeners(
        self: &Arc<Self>,
        listening: crate::listen::Listening,
        tls: bool,
        max_pending_incoming_handshake_checks: usize,
    ) {
        let addr = listening.addr;
        for acceptor in listening.acceptors() {
            self.spawn_acceptor(
                acceptor.into(),
                addr,
                tls,
                max_pending_incoming_handshake_checks,
            );
        }
    }

    /// Accepts on one acceptor; `addr` is its socket's, which a kind with no
    /// address leaves out of its span.
    pub(super) fn spawn_acceptor(
        self: &Arc<Self>,
        acceptor: Arc<dyn PeerAcceptor>,
        addr: std::net::SocketAddr,
        tls: bool,
        max_pending_incoming_handshake_checks: usize,
    ) {
        let kind = acceptor.kind();
        let this = self.clone();
        self.spawn_on_swarm(
            kind.listen_span(self.rs(), addr, tls),
            kind.listen_task(),
            async move {
                this.task_listener(acceptor, tls, max_pending_incoming_handshake_checks)
                    .await
            },
        );
    }

    async fn task_listener(
        self: Arc<Self>,
        l: Arc<dyn PeerAcceptor>,
        tls: bool,
        max_pending_incoming_handshake_checks: usize,
    ) -> anyhow::Result<()> {
        let kind = l.kind();
        let mut futs = FuturesUnordered::new();
        let session = Arc::downgrade(&self);
        drop(self);
        // After a failed accept (out of descriptors, say) the listener rests
        // for ACCEPT_BACKOFF while the handshakes in hand go on, so one that
        // completes frees its descriptor or takes its slot meanwhile.
        let mut backoff = std::pin::pin!(tokio::time::sleep(Duration::ZERO));
        let mut resting = false;

        loop {
            tokio::select! {
                () = backoff.as_mut(), if resting => resting = false,
                r = l.accept(), if !resting && futs.len() < max_pending_incoming_handshake_checks => {
                    match r {
                        Ok(mut link) => {
                            let peer = link.peer;
                            let home = link.home.take();
                            trace!("accepted connection from {peer}");
                            let session = session.upgrade().ok_or(crate::Error::SessionDestroyed)?;
                            // Dropping the halves closes a connection past the
                            // session's cap and its slack.
                            let slot = if kind == ConnectionKind::Rtc {
                                link.rtc.as_mut().and_then(|offer| offer.reservation.slot.take())
                            } else {
                                session.connection_slots.try_accept()
                            };
                            let Some(slot) = slot else {
                                if kind == ConnectionKind::Rtc {
                                    debug!(%peer, "WebRTC channel has no reserved connection slot, closing it");
                                } else {
                                    debug!(%peer, "at the session's connection limit, closing incoming connection");
                                }
                                session.stats.incoming.ended(kind, IncomingEnd::SessionLimit);
                                continue;
                            };
                            let span = debug_span!(
                                parent: session.rs(),
                                "incoming",
                                addr = %peer,
                                %kind,
                                offered = tracing::field::Empty,
                            );
                            if let Some(offer) = &link.rtc {
                                span.record("offered", offer.ours);
                            }
                            let rtc_check = link.rtc.as_ref().map(|offer| offer.checked.clone());
                            futs.push(
                                session.check_link(link, tls)
                                    .map_ok(move |(live, checked)| {
                                        if let Some(passed) = rtc_check {
                                            passed.store(true, Ordering::Relaxed);
                                        }
                                        (live, checked, slot, home)
                                    })
                                    .map_err(|e| {
                                        debug!("error checking connection: {e:#}");
                                        e
                                    })
                                    .instrument(span)
                            );
                        }
                        Err(e) if l.is_closed(&e) => {
                            debug!("listener closed: {e:#}");
                            return Ok(());
                        }
                        Err(e) => {
                            warn!("error accepting: {e:#}");
                            backoff.as_mut().reset(tokio::time::Instant::now() + ACCEPT_BACKOFF);
                            resting = true;
                        }
                    }
                },
                // Every finished check is taken here, a failed one too. A
                // pattern that refuses a value turns its branch off for the
                // rest of this select!, so a failed check would leave every
                // other check unpolled until the next accept. The failure is
                // logged where the check is pushed.
                Some(r) = futs.next(), if !futs.is_empty() => {
                    let Ok((target, checked, slot, home)) = r else { continue };
                    if let Some(session) = session.upgrade() {
                        session.take_incoming(target, checked, slot, home);
                    }
                },
                else => continue,
            }
        }
    }

    /// A connection that passed the session's checks goes to what it
    /// greets, which counts how it ends.
    pub(super) fn take_incoming(
        self: &Arc<Self>,
        target: CheckedFor,
        checked: CheckedIncomingConnection,
        slot: crate::connection_slots::ConnectionSlot,
        home: Option<tokio::runtime::Handle>,
    ) {
        let (live, reserved) = match target {
            CheckedFor::Live(live, permit) => (live, permit),
            CheckedFor::Fetch(magnet) => return self.hand_to_fetch(&magnet, checked, slot, home),
        };
        let (addr, kind) = (checked.peer, checked.kind);
        let added = match reserved {
            Some(permit) => live.add_reserved_rtc(checked, slot, home, permit),
            None => live.add_incoming_peer(checked, slot, home),
        };
        self.stats.incoming.ended(kind, IncomingEnd::of(&added));
        if let Ok(AddIncomingPeerResult::AlreadyActive(already)) = &added {
            self.stats.incoming.already(kind, *already);
        }
        match added {
            Ok(AddIncomingPeerResult::Added) => self.settle_over_limit(&live, addr),
            Ok(_) => {}
            Err(e) => {
                warn!(
                    ?addr,
                    ?kind,
                    "error handing over incoming connection: {e:#}"
                );
            }
        }
    }

    /// Hands a connection that greeted a magnet whose metadata is being
    /// fetched to that fetch, which counts how it ends. A fetch with as many
    /// connections waiting as it holds refuses it. One that has let go as
    /// its torrent took its place hands it to the torrent, which checks
    /// and takes it as it takes one that greets it.
    pub(super) fn hand_to_fetch(
        self: &Arc<Self>,
        magnet: &FetchingMagnet,
        checked: CheckedIncomingConnection,
        slot: crate::connection_slots::ConnectionSlot,
        home: Option<tokio::runtime::Handle>,
    ) {
        use tokio::sync::mpsc::error::TrySendError;
        let kind = checked.kind;
        let handed = IncomingForFetch {
            checked,
            slot,
            home,
            our_port: self.listen_addr().map_or(0, |a| a.port()),
            stats: self.stats.clone(),
        };
        match magnet.incoming.try_send(handed) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                debug!("the magnet's fetch holds as many incoming connections as it may");
                self.stats.incoming.ended(kind, IncomingEnd::TorrentLimit);
            }
            Err(TrySendError::Closed(handed)) => {
                let target = self.db.read().target_of(handed.checked.handshake.info_hash);
                let Some(Target::Torrent(id, torrent)) = target else {
                    self.stats.incoming.ended(kind, IncomingEnd::NotLive);
                    return;
                };
                let IncomingForFetch {
                    checked,
                    slot,
                    home,
                    ..
                } = handed;
                // The fetch checked what the encryption handshake named
                // against the link's ids, which the torrent answers to, and
                // took no TLS connection. A torrent that checks its files
                // refuses it as it refuses one that greets it.
                match self.checked_for_torrent(id, torrent, None, None, checked, None) {
                    Ok((target, checked)) => self.take_incoming(target, checked, slot, home),
                    Err(e) => debug!("error checking incoming connection: {e:#}"),
                }
            }
        }
    }
}

/// What a connection that passed the session's checks greets.
pub(super) enum CheckedFor {
    Live(
        Arc<TorrentStateLive>,
        Option<tokio::sync::OwnedSemaphorePermit>,
    ),
    /// A magnet whose metadata is being fetched.
    Fetch(Arc<FetchingMagnet>),
}

/// Why a connection a peer opened was not taken.
#[derive(Debug, thiserror::Error)]
enum IncomingRefusal {
    #[error("incoming connection refused: peer is on a privileged port")]
    PrivilegedPort,
    #[error("wrong transport for data channel")]
    WrongTransport,
    #[error("data channel's torrent stopped or restarted during setup")]
    RestartedInSetup,
    #[error("torrent no longer accepts data channels")]
    NoDataChannels,
    #[error("data channel's peer is banned")]
    Banned,
    #[error("torrent does not accept data channels")]
    DataChannelRefused,
    #[error("the TLS connection names no torrent")]
    NamesNone,
    #[error("data channel ended during handshake")]
    EndedInHandshake,
    #[error("didn't find a matching torrent")]
    UnknownTorrent,
    #[error("data channel's torrent ended during handshake")]
    TorrentEndedInHandshake,
    #[error("seems like we are connecting to ourselves, ignoring")]
    Ourselves,
    #[error("a TLS connection greets a magnet whose metadata is being fetched")]
    TlsForMagnet,
    #[error("data channel's torrent restarted during handshake")]
    RestartedInHandshake,
    #[error("incoming connection refused: peer is {why}")]
    Unreachable { why: Unreachable },
    #[error("no SSL torrent is named {sni}")]
    UnknownName { sni: String },
    #[error("torrent {id} has no identity to present")]
    NoIdentity { id: TorrentId },
    #[error(
        "the encryption handshake named {skey:?} and the BitTorrent handshake greets another magnet"
    )]
    NamedAnotherMagnet { skey: Id20 },
    #[error("the magnet keeps no {encryption:?} connection under {policy:?}")]
    MagnetEncryption {
        encryption: Encryption,
        policy: EncryptionPolicy,
    },
    #[error(
        "the encryption handshake named {skey:?} and the BitTorrent handshake greets torrent {id}"
    )]
    NamedAnotherTorrent { skey: Id20, id: TorrentId },
    #[error("the TLS connection named torrent {named} and greets torrent {id}")]
    TlsNamedAnother { named: TorrentId, id: TorrentId },
    #[error("torrent {id} is an SSL torrent and takes no plain connection")]
    PlainToSsl { id: TorrentId },
    #[error("torrent {id} keeps no {encryption:?} connection under {policy:?}")]
    TorrentEncryption {
        id: TorrentId,
        encryption: Encryption,
        policy: EncryptionPolicy,
    },
    #[error("torrent {id} is not live, ignoring connection")]
    NotLive { id: TorrentId },
}
