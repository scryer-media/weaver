// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{
    net::SocketAddr,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use crate::meter::Meter;
use crate::tracker::Unreachable;
use crate::{
    listen::PeerAcceptor,
    read_buf::ReadBuf,
    session_stats::incoming::{EncryptionEnd, IncomingEnd},
    stream_connect::{ConnectionKind, Link},
    torrent_state::{AddIncomingPeerResult, TorrentStateLive},
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite},
};
use anyhow::{Context, bail};
use futures::{StreamExt, TryFutureExt, stream::FuturesUnordered};
use tracing::{Instrument, debug, debug_span, trace, warn};

use super::{
    ACCEPT_BACKOFF, CheckedIncomingConnection, FetchingMagnet, IncomingForFetch, Session, Target,
};

impl Session {
    pub(super) async fn check_incoming_connection(
        self: Arc<Self>,
        addr: SocketAddr,
        kind: ConnectionKind,
        tls: bool,
        reader: BoxAsyncReadVectored,
        writer: BoxAsyncWrite,
    ) -> anyhow::Result<(CheckedFor, CheckedIncomingConnection)> {
        let handshake_timeout = self.peer_opts.handshake_timeout();
        let refused = |end: IncomingEnd| self.stats.incoming.ended(kind, end);

        // The session's one address rule, whichever direction the connection
        // goes (libtorrent `session_impl::incoming_connection` refuses a
        // filtered endpoint with `peer_blocked_alert::ip_filter`; it never
        // sees one of a family it has no listen socket for).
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
            bail!("incoming connection refused: {} is {why}", addr.ip());
        }
        // An address banned for bad data sent to any torrent is refused
        // before a byte is read, whichever torrent it greets.
        if self.bad_data_bans.contains(addr.ip()) {
            refused(IncomingEnd::Banned);
            bail!("incoming connection refused: {} is banned", addr.ip());
        }
        // No peer on a privileged port is kept, whichever way it connects
        // (libtorrent `torrent::privileged_port_updated` disconnects one).
        if self.refuses_port(addr.port()) {
            refused(IncomingEnd::PrivilegedPort);
            bail!("incoming connection refused: {addr} is on a privileged port");
        }

        // Every byte from here on crossed the peer's socket for the torrent
        // it greets, and is charged to it once the connection is its own.
        let (meter, mut reader, writer) = Meter::wrap(reader, writer);

        // A connection on the SSL listener is TLS from its first byte, under
        // the torrent its SNI names: that torrent's CA checks the peer's
        // chain and our identity under it answers. No encryption handshake
        // runs inside it.
        let (encryption, writer, named, skey_named) = if tls {
            let greeted = tokio::time::timeout(handshake_timeout, async {
                let incoming = crate::ssl::Incoming::start(reader, writer)
                    .await
                    .context("not a TLS connection")?;
                let sni = incoming
                    .server_name()
                    .context("the TLS connection names no torrent")?;
                let (id, config) = crate::ssl::SslTorrent::hash_named(&sni)
                    .and_then(|hash| {
                        let db = self.db.read();
                        let (id, t) = db.by_hash(hash)?;
                        let ssl = t.shared().ssl.as_ref()?;
                        ssl.answers_to(&sni).then(|| (id, ssl.server_config()))
                    })
                    .with_context(|| format!("no SSL torrent is named {sni}"))?;
                let config =
                    config.with_context(|| format!("torrent {id} has no identity to present"))?;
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
        let h = read_buf
            .read_handshake(&mut reader, handshake_timeout)
            .await
            .inspect_err(|_| refused(IncomingEnd::Handshake))
            .context("error reading handshake")?;
        trace!("received handshake from {addr}: {:?}", h);

        let target = self
            .db
            .read()
            .target_of(h.info_hash)
            .with_context(|| format!("didn't find a matching torrent {:?}", h.info_hash))
            .inspect_err(|_| refused(IncomingEnd::UnknownTorrent))?;
        let checked = |reader, writer, handshake, read_buf| CheckedIncomingConnection {
            addr,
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
                if let Some(skey) = skey_named
                    && !magnet.info_hashes.answers_to(skey)
                {
                    refused(IncomingEnd::Encryption);
                    self.stats
                        .incoming
                        .encryption(kind, EncryptionEnd::TorrentMismatch);
                    bail!(
                        "the encryption handshake named {skey:?} and the BitTorrent handshake greets another magnet"
                    );
                }
                if h.peer_id == magnet.peer_id {
                    refused(IncomingEnd::Ourselves);
                    bail!("seems like we are connecting to ourselves, ignoring");
                }
                if named.is_some() {
                    refused(IncomingEnd::Tls);
                    bail!("a TLS connection greets a magnet whose metadata is being fetched");
                }
                let policy = magnet
                    .peer_opts
                    .encryption_under(self.connector.encryption());
                if !policy.allows(encryption) {
                    refused(IncomingEnd::NotAllowed);
                    bail!("the magnet keeps no {encryption:?} connection under {policy:?}");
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
        )
        .await
    }

    /// The checks a connection that greets torrent `id` passes, and for one
    /// that checks its files, its handshake answered. `skey_named` is the
    /// id its encryption handshake named, `named` the torrent its TLS
    /// connection named.
    async fn checked_for_torrent(
        &self,
        id: crate::session::TorrentId,
        torrent: crate::torrent_state::ManagedTorrentHandle,
        skey_named: Option<crate::core::hash_id::Id20>,
        named: Option<crate::session::TorrentId>,
        checked: CheckedIncomingConnection,
    ) -> anyhow::Result<(CheckedFor, CheckedIncomingConnection)> {
        let (addr, kind, encryption) = (checked.addr, checked.kind, checked.encryption);
        let handshake_timeout = self.peer_opts.handshake_timeout();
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
            bail!(
                "the encryption handshake named {skey:?} and the BitTorrent handshake greets torrent {id}"
            );
        }
        if h.peer_id == torrent.shared().peer_id {
            refused(IncomingEnd::Ourselves);
            bail!("seems like we are connecting to ourselves, ignoring");
        }
        // An SSL torrent takes a connection only through TLS under its own
        // CA, and a TLS connection only greets the torrent it named.
        match named {
            Some(named) if named != id => {
                refused(IncomingEnd::Tls);
                bail!("the TLS connection named torrent {named} and greets torrent {id}")
            }
            Some(_) => {}
            None if torrent.is_ssl() => {
                refused(IncomingEnd::NotAllowed);
                bail!("torrent {id} is an SSL torrent and takes no plain connection")
            }
            None => {
                let policy = torrent
                    .shared()
                    .options
                    .peer_opts
                    .encryption_under(self.connector.encryption());
                if !policy.allows(encryption) {
                    refused(IncomingEnd::NotAllowed);
                    bail!("torrent {id} keeps no {encryption:?} connection under {policy:?}");
                }
            }
        }

        if let Some(live) = torrent.live() {
            return Ok((CheckedFor::Live(live), checked));
        }
        // A torrent that checks its files keeps the connection for the run
        // that follows, its handshake answered now (libtorrent attaches the
        // peer and answers it, and initializes the connection once the
        // files are checked: `torrent::files_checked`). A paused one takes
        // none.
        if !torrent.is_checking() {
            refused(IncomingEnd::NotLive);
            bail!("torrent {id} is not live, ignoring connection");
        }
        let many_per_ip = self
            .allow_multiple_connections_per_ip
            .load(Ordering::Relaxed);
        if let Some(end) = torrent.would_not_keep(addr, many_per_ip) {
            refused(end);
            bail!("torrent {id} keeps no more connections while it checks");
        }
        let info_hashes = torrent.info_hashes();
        let speaks_v2 = info_hashes.is_v2(h.info_hash) || h.offers_v2();
        if speaks_v2 && info_hashes.v2.is_none() {
            refused(IncomingEnd::NotAllowed);
            bail!("torrent {id} has no v2 hashes to answer a v2 handshake");
        }
        let offers_dht = !torrent.is_private() && self.get_dht().is_some();
        let mut answer = [0u8; 68];
        let len = crate::peer_connection::greeting(
            info_hashes,
            torrent.shared().peer_id,
            speaks_v2,
            offers_dht,
        )
        .serialize_unchecked_len(&mut answer);
        let mut checked = checked;
        tokio::time::timeout(
            handshake_timeout,
            checked.writer.write_all(&mut answer[..len]),
        )
        .await
        .context("writing the handshake timed out")
        .and_then(|written| written.context("error writing the handshake"))
        .inspect_err(|_| refused(IncomingEnd::Handshake))?;
        // Counted as a connection's own handshakes are, once it reads them.
        let transport = crate::session_stats::Transport::ALL[kind as usize];
        let swarm = &self.stats.swarm;
        swarm.handshake(
            transport,
            crate::session_stats::swarm::Direction::In,
            crate::session_stats::swarm::Encryption::of(encryption),
        );
        swarm.bytes(
            transport,
            crate::session_stats::swarm::Direction::In,
            crate::session_stats::swarm::ByteKind::Protocol,
            checked
                .meter
                .received()
                .saturating_sub(checked.read_buf.buffered() as u64),
        );
        swarm.bytes(
            transport,
            crate::session_stats::swarm::Direction::Out,
            crate::session_stats::swarm::ByteKind::Protocol,
            checked.meter.sent(),
        );
        Ok((CheckedFor::Checking(torrent, speaks_v2), checked))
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
    }

    async fn task_listener(
        self: Arc<Self>,
        l: Box<dyn PeerAcceptor>,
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
                        Ok(Link { remote: addr, read, write, home, .. }) => {
                            trace!("accepted connection from {addr}");
                            let session = session.upgrade().context("session is dead")?;
                            // Dropping the halves closes a connection past the
                            // session's cap and its slack.
                            let Some(slot) = session.connection_slots.try_accept() else {
                                debug!(%addr, "at the session's connection limit, closing incoming connection");
                                session.stats.incoming.ended(kind, IncomingEnd::SessionLimit);
                                continue;
                            };
                            let span = debug_span!(parent: session.rs(), "incoming", addr=%addr);
                            futs.push(
                                session.check_incoming_connection(addr, kind, tls, read, write)
                                    .map_ok(|(live, checked)| (live, checked, slot, home))
                                    .map_err(|e| {
                                        debug!("error checking incoming connection: {e:#}");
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
        let live = match target {
            CheckedFor::Live(live) => live,
            CheckedFor::Checking(torrent, speaks_v2) => {
                return self.keep_while_checking(&torrent, checked, speaks_v2, slot, home);
            }
            CheckedFor::Fetch(magnet) => return self.hand_to_fetch(&magnet, checked, slot, home),
        };
        let (addr, kind) = (checked.addr, checked.kind);
        let added = live.add_incoming_peer(checked, slot, home);
        self.stats.incoming.ended(kind, IncomingEnd::of(&added));
        if let Ok(AddIncomingPeerResult::AlreadyActive(already)) = &added {
            self.stats.incoming.already(kind, *already);
        }
        match added {
            Ok(AddIncomingPeerResult::Added) => self.settle_over_limit(&live, addr.into()),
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

    /// Keeps a connection whose handshake was answered for `torrent`, which
    /// checks its files, until the torrent goes live; one that comes as it
    /// goes live joins the run.
    fn keep_while_checking(
        &self,
        torrent: &Arc<crate::ManagedTorrent>,
        checked: CheckedIncomingConnection,
        speaks_v2: bool,
        slot: crate::connection_slots::ConnectionSlot,
        home: Option<tokio::runtime::Handle>,
    ) {
        use crate::peer_info_reader::{KeptConnection, NotKept};
        let kind = checked.kind;
        let kept =
            KeptConnection::answered(checked, speaks_v2, slot, home, self.stats.swarm.clone());
        let many_per_ip = self
            .allow_multiple_connections_per_ip
            .load(Ordering::Relaxed);
        let end = match torrent.keep_while_checking(kept, many_per_ip) {
            Ok(()) => IncomingEnd::Accepted,
            Err(NotKept::Full) => IncomingEnd::TorrentLimit,
            Err(NotKept::Already) => IncomingEnd::AlreadyConnected,
            Err(NotKept::NotChecking(kept)) => match torrent.live() {
                Some(live) => {
                    live.admit_fetch_connections(vec![*kept]);
                    IncomingEnd::Accepted
                }
                None => IncomingEnd::NotLive,
            },
        };
        self.stats.incoming.ended(kind, end);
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
                let session = self.clone();
                tokio::spawn(async move {
                    let IncomingForFetch {
                        checked,
                        slot,
                        home,
                        ..
                    } = handed;
                    // The fetch checked what the encryption handshake
                    // named against the link's ids, which the torrent
                    // answers to, and took no TLS connection.
                    match session
                        .checked_for_torrent(id, torrent, None, None, checked)
                        .await
                    {
                        Ok((target, checked)) => session.take_incoming(target, checked, slot, home),
                        Err(e) => debug!("error checking incoming connection: {e:#}"),
                    }
                });
            }
        }
    }
}

/// What a connection that passed the session's checks greets.
pub(super) enum CheckedFor {
    Live(Arc<TorrentStateLive>),
    /// A torrent that checks its files; the peer speaks v2 or not.
    Checking(Arc<crate::ManagedTorrent>, bool),
    /// A magnet whose metadata is being fetched.
    Fetch(Arc<FetchingMagnet>),
}
