// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

//! Message stream encryption between two sessions on loopback.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use crate::core::hash_id::Id20;
use crate::peer_protocol::Handshake;
use anyhow::Context;
use tempfile::TempDir;

use crate::{
    AddTorrent, AddTorrentOptions, EncryptionPolicy, Error, MseError, PeerConnectionOptions,
    Session, SessionOptions,
    storage::StorageFactory,
    stream_connect::{EncryptionStatsSnapshot, Guard, Transports},
    tests::{
        embedder_util::{MemoryStorageFactory, TestTorrent, isolated_session_opts},
        test_util::setup_test_logging,
    },
};

const PIECE_LENGTH: u32 = 16384;
const FILE_SIZE: usize = 8 * PIECE_LENGTH as usize + 1000;

fn opts(listen: bool, encryption: EncryptionPolicy) -> SessionOptions {
    SessionOptions {
        encryption,
        ..isolated_session_opts(listen)
    }
}

/// Seed `t` from its directory with `encryption`; returns the session and its address.
async fn seed(
    t: &TestTorrent,
    encryption: EncryptionPolicy,
) -> anyhow::Result<(Arc<Session>, SocketAddr)> {
    let session = Session::new_with_opts(t.dir.path().into(), opts(true, encryption)).await?;
    session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(t.dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?
        .wait_until_completed()
        .await?;
    let addr = session.listen_addr().context("seeder is not listening")?;
    Ok((session, addr))
}

struct Downloader {
    session: Arc<Session>,
    handle: crate::torrent_state::ManagedTorrentHandle,
    storage: MemoryStorageFactory,
    _out: TempDir,
}

async fn download_from(
    t: &TestTorrent,
    seeder: SocketAddr,
    encryption: EncryptionPolicy,
) -> anyhow::Result<Downloader> {
    download_under(t, seeder, encryption, None).await
}

/// [`download_from`], the torrent's connections under `torrent` over the
/// session's `encryption`.
async fn download_under(
    t: &TestTorrent,
    seeder: SocketAddr,
    encryption: EncryptionPolicy,
    torrent: Option<EncryptionPolicy>,
) -> anyhow::Result<Downloader> {
    let out = TempDir::with_prefix("test_mse_out")?;
    let session = Session::new_with_opts(out.path().into(), opts(false, encryption)).await?;
    let storage = MemoryStorageFactory::default();
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                initial_peers: Some(vec![seeder]),
                peer_opts: Some(PeerConnectionOptions {
                    encryption: torrent,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    Ok(Downloader {
        session,
        handle,
        storage,
        _out: out,
    })
}

fn encryption_stats(session: &Session) -> EncryptionStatsSnapshot {
    session.connector.stats().encryption.snapshot()
}

/// Wait until the downloader has seen an encrypted handshake fail.
async fn wait_for_handshake_failure(session: &Session) {
    while encryption_stats(session).failures == 0 {
        tokio::task::yield_now().await;
    }
}

async fn assert_downloads_encrypted(
    downloader_policy: EncryptionPolicy,
    seeder_policy: EncryptionPolicy,
) -> anyhow::Result<()> {
    let t = TestTorrent::new("test_mse_encrypted", FILE_SIZE, PIECE_LENGTH).await?;
    let (_seeder, seeder_addr) = seed(&t, seeder_policy).await?;
    let d = download_from(&t, seeder_addr, downloader_policy).await?;
    d.handle.wait_until_completed().await?;
    assert!(
        d.storage.log.file_contents(0) == t.content,
        "content differs"
    );

    let stats = encryption_stats(&d.session);
    assert!(stats.rc4 >= 1, "{stats:?}");
    assert_eq!(stats.failures, 0, "{stats:?}");
    assert_eq!(stats.plaintext, 0, "{stats:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_require_downloader_from_allow_seeder_is_encrypted() -> anyhow::Result<()> {
    setup_test_logging();
    assert_downloads_encrypted(EncryptionPolicy::Require, EncryptionPolicy::Allow).await
}

// libtorrent `torrent_peer::pe_support` starts false, so under `pe_enabled`
// the first connection to a new peer sends the plain handshake
// (`bt_peer_connection::on_connected`), which a seeder that requires
// encryption refuses. The encrypted retry that follows, a reconnect wait
// later, is shown in `session::incoming_tests` over a paused clock.
#[tokio::test(flavor = "multi_thread")]
async fn test_allow_downloader_tries_a_require_seeder_plain_first() -> anyhow::Result<()> {
    use crate::session_stats::incoming::{EncryptionEnd, IncomingEnd};
    setup_test_logging();
    let t = TestTorrent::new("test_mse_prefer_vs_require", FILE_SIZE, PIECE_LENGTH).await?;
    let (seeder, seeder_addr) = seed(&t, EncryptionPolicy::Require).await?;
    let d = download_from(&t, seeder_addr, EncryptionPolicy::Allow).await?;
    let refused = || {
        seeder
            .stats
            .incoming
            .snapshot()
            .ends
            .iter()
            .map(|ends| ends[IncomingEnd::Encryption as usize])
            .sum::<u64>()
    };
    while refused() == 0 {
        tokio::task::yield_now().await;
    }
    // Each is counted by its cause: a plaintext connection where encryption
    // is required, and no other.
    let incoming = seeder.stats.incoming.snapshot();
    let by_cause = |cause: EncryptionEnd| -> u64 {
        incoming
            .encryption
            .iter()
            .map(|causes| causes[cause as usize])
            .sum()
    };
    assert!(
        by_cause(EncryptionEnd::PlaintextRefused) >= 1,
        "{incoming:?}"
    );
    assert_eq!(
        incoming.encryption.iter().flatten().sum::<u64>(),
        by_cause(EncryptionEnd::PlaintextRefused),
        "{incoming:?}"
    );
    let stats = encryption_stats(&d.session);
    assert!(stats.plaintext >= 1, "{stats:?}");
    assert_eq!(stats.failures, 0, "{stats:?}");
    Ok(())
}

/// How many connections `seeder` refused for their encryption.
fn refused_for_encryption(seeder: &Session) -> u64 {
    use crate::session_stats::incoming::IncomingEnd;
    seeder
        .stats
        .incoming
        .snapshot()
        .ends
        .iter()
        .map(|ends| ends[IncomingEnd::Encryption as usize])
        .sum()
}

// Under Prefer the first connection to a new peer sends the encrypted
// handshake, so a seeder that requires encryption is reached at once and
// refuses nothing; both ends prefer RC4, so the payload runs RC4.
#[tokio::test(flavor = "multi_thread")]
async fn test_prefer_downloader_reaches_a_require_seeder_on_the_first_dial() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_mse_prefer_vs_require_first", FILE_SIZE, PIECE_LENGTH).await?;
    let (seeder, seeder_addr) = seed(&t, EncryptionPolicy::Require).await?;
    let d = download_from(&t, seeder_addr, EncryptionPolicy::Prefer).await?;
    d.handle.wait_until_completed().await?;
    assert!(
        d.storage.log.file_contents(0) == t.content,
        "content differs"
    );
    let stats = encryption_stats(&d.session);
    assert!(stats.rc4 >= 1, "{stats:?}");
    assert_eq!(stats.failures, 0, "{stats:?}");
    assert_eq!(stats.plaintext, 0, "{stats:?}");
    assert_eq!(refused_for_encryption(&seeder), 0);
    Ok(())
}

// A torrent set to Prefer in a session set to Allow is dialled as under
// Prefer: encrypted first.
#[tokio::test(flavor = "multi_thread")]
async fn test_prefer_torrent_in_allow_session_dials_encrypted_first() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_mse_torrent_prefer", FILE_SIZE, PIECE_LENGTH).await?;
    let (seeder, seeder_addr) = seed(&t, EncryptionPolicy::Require).await?;
    let d = download_under(
        &t,
        seeder_addr,
        EncryptionPolicy::Allow,
        Some(EncryptionPolicy::Prefer),
    )
    .await?;
    d.handle.wait_until_completed().await?;
    let stats = encryption_stats(&d.session);
    assert!(stats.rc4 >= 1, "{stats:?}");
    assert_eq!(stats.plaintext, 0, "{stats:?}");
    assert_eq!(refused_for_encryption(&seeder), 0);
    Ok(())
}

// Under Prefer a seeder that speaks only plaintext drops the encrypted
// handshake; the plain one follows at once on a new connection and the
// download completes over it.
#[tokio::test(flavor = "multi_thread")]
async fn test_prefer_downloader_falls_back_to_plaintext_for_a_disabled_seeder() -> anyhow::Result<()>
{
    setup_test_logging();
    let t = TestTorrent::new("test_mse_prefer_vs_disabled", FILE_SIZE, PIECE_LENGTH).await?;
    let (_seeder, seeder_addr) = seed(&t, EncryptionPolicy::Disabled).await?;
    let d = download_from(&t, seeder_addr, EncryptionPolicy::Prefer).await?;
    d.handle.wait_until_completed().await?;
    assert!(
        d.storage.log.file_contents(0) == t.content,
        "content differs"
    );
    let stats = encryption_stats(&d.session);
    assert!(stats.attempts >= 1, "{stats:?}");
    assert!(stats.failures >= 1, "{stats:?}");
    assert!(stats.plaintext >= 1, "{stats:?}");
    assert_eq!(stats.rc4 + stats.header_only, 0, "{stats:?}");
    Ok(())
}

// The payload after an encrypted handshake: RC4 when the seeder prefers it
// too, plaintext (header only) when the seeder allows plaintext and does
// not prefer RC4.
#[tokio::test(flavor = "multi_thread")]
async fn test_prefer_downloader_payload_follows_the_seeders_pick() -> anyhow::Result<()> {
    setup_test_logging();
    for (seeder_policy, rc4) in [
        (EncryptionPolicy::Prefer, true),
        (EncryptionPolicy::Allow, false),
    ] {
        let t = TestTorrent::new("test_mse_prefer_payload", FILE_SIZE, PIECE_LENGTH).await?;
        let (_seeder, seeder_addr) = seed(&t, seeder_policy).await?;
        let d = download_from(&t, seeder_addr, EncryptionPolicy::Prefer).await?;
        d.handle.wait_until_completed().await?;
        let stats = encryption_stats(&d.session);
        if rc4 {
            assert!(stats.rc4 >= 1, "{seeder_policy:?}: {stats:?}");
            assert_eq!(stats.header_only, 0, "{seeder_policy:?}: {stats:?}");
        } else {
            assert!(stats.header_only >= 1, "{seeder_policy:?}: {stats:?}");
            assert_eq!(stats.rc4, 0, "{seeder_policy:?}: {stats:?}");
        }
        assert_eq!(stats.plaintext, 0, "{seeder_policy:?}: {stats:?}");
    }
    Ok(())
}

// Weaver as responder: under Prefer a peer that offers both methods is
// selected RC4 and one that offers plaintext alone gets plaintext, kept;
// under Allow both get plaintext after the handshake. The peers listing
// shows the method each connection runs.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_seeders_policy_picks_the_payload_method_its_listing_shows() -> anyhow::Result<()> {
    use crate::mse::{CRYPTO_PLAINTEXT, CRYPTO_RC4, Encryption};
    use tokio::io::AsyncReadExt;
    setup_test_logging();
    let both = CRYPTO_RC4 | CRYPTO_PLAINTEXT;
    for (policy, offer, expected) in [
        (EncryptionPolicy::Prefer, both, Encryption::Rc4),
        (
            EncryptionPolicy::Prefer,
            CRYPTO_PLAINTEXT,
            Encryption::HeaderOnly,
        ),
        (EncryptionPolicy::Allow, both, Encryption::HeaderOnly),
        (
            EncryptionPolicy::Allow,
            CRYPTO_PLAINTEXT,
            Encryption::HeaderOnly,
        ),
    ] {
        let t = TestTorrent::new("test_mse_responder_pick", FILE_SIZE, PIECE_LENGTH).await?;
        let (seeder, seeder_addr) = seed(&t, policy).await?;
        let handle = seeder
            .with_torrents(|torrents| torrents.next().map(|(_, handle)| handle.clone()))
            .context("the seeder holds the torrent")?;
        let info_hash = handle.info_hash();
        let (read, write) = crate::test_support::tcp(seeder_addr).await?;
        let mut hs = [0u8; 68];
        let len = Handshake::new(info_hash, Id20::new([7; 20])).serialize_unchecked_len(&mut hs);
        let mut established =
            crate::mse::initiate(read, write, &info_hash, offer, false, &hs[..len]).await?;
        assert_eq!(established.encryption, expected, "{policy:?} {offer}");
        let mut answer = Vec::new();
        (&mut established.reader)
            .take(68)
            .read_to_end(&mut answer)
            .await?;
        assert_eq!(answer.len(), 68, "{policy:?} {offer}: the seeder hung up");
        while handle
            .peers()
            .iter()
            .all(|peer| peer.encryption == Encryption::None)
        {
            tokio::task::yield_now().await;
        }
        let [peer] = <[_; 1]>::try_from(handle.peers())
            .ok()
            .context("one peer")?;
        assert_eq!(peer.encryption, expected, "{policy:?} {offer}");
        drop(established);
        seeder.stop().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_require_downloader_against_disabled_seeder_is_refused() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_mse_require_vs_disabled", FILE_SIZE, PIECE_LENGTH).await?;
    let (_seeder, seeder_addr) = seed(&t, EncryptionPolicy::Disabled).await?;
    let d = download_from(&t, seeder_addr, EncryptionPolicy::Require).await?;

    wait_for_handshake_failure(&d.session).await;
    let stats = encryption_stats(&d.session);
    assert_eq!(stats.rc4, 0, "{stats:?}");
    assert_eq!(stats.header_only, 0, "{stats:?}");
    assert_eq!(stats.plaintext, 0, "{stats:?}");
    assert_eq!(d.handle.stats().progress_bytes, 0);
    assert!(d.storage.log.written_pieces().is_empty());

    // The same connection attempt, made directly, says why: the seeder hung
    // up on the key exchange.
    let info_hash: Id20 = d.handle.info_hash();
    let mut hs = vec![0u8; 68];
    let len = Handshake::new(info_hash, Id20::new([9; 20])).serialize_unchecked_len(&mut hs);
    let err = d
        .session
        .connector
        .connect_and_send_handshake(
            seeder_addr,
            Transports::Any,
            Guard::Mse(d.session.connector.encryption()),
            &info_hash,
            &hs[..len],
            |_, _| unreachable!("encryption is required, so nothing is asked"),
            Duration::MAX,
            Duration::MAX,
        )
        .await
        .err()
        .context("expected the encrypted handshake to be refused")?;
    assert!(
        matches!(err, Error::Mse(MseError::Closed { .. })),
        "unexpected error: {err:#}"
    );
    Ok(())
}

// libtorrent `bt_peer_connection::on_connected`: `pe_support` starts
// false, so the first connection to a new peer is plain, and a plain one
// that completes keeps it so: a seeder that speaks only plaintext is never
// sent an encrypted handshake.
#[tokio::test(flavor = "multi_thread")]
async fn test_allow_downloader_sends_plaintext_first_to_disabled_seeder() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_mse_prefer_vs_disabled", FILE_SIZE, PIECE_LENGTH).await?;
    let (_seeder, seeder_addr) = seed(&t, EncryptionPolicy::Disabled).await?;
    let d = download_from(&t, seeder_addr, EncryptionPolicy::Allow).await?;
    d.handle.wait_until_completed().await?;
    assert!(
        d.storage.log.file_contents(0) == t.content,
        "content differs"
    );

    let stats = encryption_stats(&d.session);
    assert_eq!(stats.attempts, 0, "{stats:?}");
    assert!(stats.plaintext >= 1, "{stats:?}");
    Ok(())
}

// A torrent's own encryption is the one its connections are made under,
// over the session's: one that requires it downloads encrypted in a session
// that would send plaintext.
#[tokio::test(flavor = "multi_thread")]
async fn test_require_torrent_in_disabled_session_downloads_encrypted() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_mse_torrent_require", FILE_SIZE, PIECE_LENGTH).await?;
    let (_seeder, seeder_addr) = seed(&t, EncryptionPolicy::Allow).await?;
    let d = download_under(
        &t,
        seeder_addr,
        EncryptionPolicy::Disabled,
        Some(EncryptionPolicy::Require),
    )
    .await?;
    d.handle.wait_until_completed().await?;
    assert!(
        d.storage.log.file_contents(0) == t.content,
        "content differs"
    );
    let stats = encryption_stats(&d.session);
    assert!(stats.rc4 >= 1, "{stats:?}");
    assert_eq!(stats.plaintext, 0, "{stats:?}");
    Ok(())
}
