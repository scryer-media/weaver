// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SSL torrents between sessions on loopback: their peer connections are TLS
//! under the torrent's CA, and their HTTPS announces present our identity.

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Context;
use bytes::Bytes;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use rustls_pki_types::{CertificateDer, pem::PemObject};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_rustls::rustls;

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerMode, ListenerOptions, Session,
    SessionOptions, SslIdentity, TorrentStatsState,
    core::hash_id::{Id20, InfoHashes},
    create_torrent,
    peer_protocol::Handshake,
    spawn_utils::BlockingSpawner,
    ssl::{Incoming, SslTorrent},
    storage::StorageFactory,
    tests::{
        embedder_util::{MemoryStorageFactory, isolated_session_opts},
        test_util::{create_default_random_dir_with_torrents, setup_test_logging},
    },
    torrent_state::ManagedTorrentHandle,
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite},
    vectored_traits::AsyncReadVectoredIntoCompat,
};

const PIECE_LENGTH: u32 = 16384;
const FILE_SIZE: usize = 4 * PIECE_LENGTH as usize + 1000;

/// Issued from a day ago for a month: short enough for any platform's
/// verifier to take a server certificate under it.
fn valid_now(params: &mut CertificateParams) -> anyhow::Result<()> {
    let now = rcgen::date_time_ymd(1970, 1, 1) + SystemTime::now().duration_since(UNIX_EPOCH)?;
    const DAY: Duration = Duration::from_secs(24 * 60 * 60);
    params.not_before = now - DAY;
    params.not_after = now + 30 * DAY;
    Ok(())
}

/// A CA and the identities it issues.
struct Ca {
    pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl Ca {
    fn new(name: &str) -> anyhow::Result<Self> {
        let mut params = CertificateParams::new(Vec::<String>::new())?;
        params.distinguished_name.push(DnType::CommonName, name);
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        valid_now(&mut params)?;
        let key = KeyPair::generate()?;
        let cert = params.self_signed(&key)?;
        Ok(Self {
            pem: cert.pem(),
            issuer: Issuer::new(params, key),
        })
    }

    /// A peer's identity under the CA, issued to `t`.
    fn peer(&self, name: &str, t: &SslTestTorrent) -> anyhow::Result<SslIdentity> {
        self.peer_for(name, &t.name)
    }

    /// A peer's identity under the CA, issued to the torrent named
    /// `torrent`.
    fn peer_for(&self, name: &str, torrent: &str) -> anyhow::Result<SslIdentity> {
        let (cert, key) = self.issue(name, vec![torrent.to_owned()], Vec::new())?;
        Ok(SslIdentity::from_pem(cert.as_bytes(), key.as_bytes())?)
    }

    /// A certificate under the CA and its key, both PEM.
    fn issue(
        &self,
        name: &str,
        names: Vec<String>,
        usages: Vec<ExtendedKeyUsagePurpose>,
    ) -> anyhow::Result<(String, String)> {
        let mut params = CertificateParams::new(names)?;
        params.distinguished_name.push(DnType::CommonName, name);
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = usages;
        valid_now(&mut params)?;
        let key = KeyPair::generate()?;
        let cert = params.signed_by(&key, &self.issuer)?;
        Ok((cert.pem(), key.serialize_pem()))
    }
}

/// One file of random bytes, as an SSL torrent under `ca`.
struct SslTestTorrent {
    dir: TempDir,
    // The torrent's name: its directory's.
    name: String,
    torrent: Bytes,
    info_hashes: InfoHashes,
    content: Vec<u8>,
}

impl SslTestTorrent {
    async fn new(name: &str, ca: &Ca) -> anyhow::Result<Self> {
        let dir = create_default_random_dir_with_torrents(1, FILE_SIZE, Some(name));
        let created = create_torrent(
            crate::SourceReads::AtOnce,
            dir.path(),
            CreateTorrentOptions {
                format: crate::TorrentFormat::V1,
                meta: crate::TorrentMeta {
                    ssl_cert: Some(ca.pem.as_bytes().to_vec()),
                    ..Default::default()
                },
                piece_length: Some(PIECE_LENGTH),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await?;
        let info_hashes = InfoHashes {
            v1: Some(created.info_hashes().v1.unwrap()),
            v2: None,
        };
        let torrent = created.torrent_bytes();
        let content = std::fs::read(dir.path().join("0.data"))?;
        let name = dir
            .path()
            .file_name()
            .and_then(|name| name.to_str())
            .context("the torrent's directory has no name")?
            .to_owned();
        Ok(Self {
            dir,
            name,
            torrent,
            info_hashes,
            content,
        })
    }

    fn info_hash(&self) -> Id20 {
        self.info_hashes.best()
    }
}

/// Listening on loopback over `mode`, the SSL listener on a port of its own.
fn listening_opts(mode: ListenerMode) -> SessionOptions {
    SessionOptions {
        listen: Some(ListenerOptions {
            mode,
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            ssl_listen_port: Some(0),
            ..Default::default()
        }),
        ..isolated_session_opts(false)
    }
}

/// The torrent seeded from its directory under `identity`, its session
/// listening for SSL peers over TCP.
async fn seed(t: &SslTestTorrent, identity: SslIdentity) -> anyhow::Result<Arc<Session>> {
    seed_over(t, identity, ListenerMode::TcpOnly).await
}

async fn seed_over(
    t: &SslTestTorrent,
    identity: SslIdentity,
    mode: ListenerMode,
) -> anyhow::Result<Arc<Session>> {
    let session = Session::new_with_opts(t.dir.path().into(), listening_opts(mode)).await?;
    session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(t.dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ssl_identity: Some(identity),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?
        .wait_until_completed()
        .await?;
    Ok(session)
}

struct Downloader {
    session: Arc<Session>,
    handle: ManagedTorrentHandle,
    storage: MemoryStorageFactory,
    _out: TempDir,
}

/// The torrent added to download from `peer` under `identity`.
async fn download(
    t: &SslTestTorrent,
    peer: SocketAddr,
    identity: Option<SslIdentity>,
) -> anyhow::Result<Downloader> {
    download_with(t, peer, identity, isolated_session_opts(false)).await
}

async fn download_with(
    t: &SslTestTorrent,
    peer: SocketAddr,
    identity: Option<SslIdentity>,
    opts: SessionOptions,
) -> anyhow::Result<Downloader> {
    let out = TempDir::with_prefix("test_ssl_out")?;
    let session = Session::new_with_opts(out.path().into(), opts).await?;
    let storage = MemoryStorageFactory::default();
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                initial_peers: Some(vec![peer]),
                ssl_identity: identity,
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

fn handshake(info_hash: Id20) -> Vec<u8> {
    let mut hs = vec![0u8; 68];
    let len = Handshake::new(info_hash, Id20::new([9; 20])).serialize_unchecked_len(&mut hs);
    hs.truncate(len);
    hs
}

fn halves(stream: TcpStream) -> (BoxAsyncReadVectored, BoxAsyncWrite) {
    let (r, w) = stream.into_split();
    (Box::new(r.into_vectored_compat()), Box::new(w))
}

/// Everything the other end sends until it closes; a reset ends it too.
async fn read_until_closed(reader: &mut BoxAsyncReadVectored) -> Vec<u8> {
    let mut got = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => return got,
            Ok(n) => got.extend_from_slice(&buf[..n]),
        }
    }
}

/// TLS to `addr` for `t` under `ca_pem`, presenting `identity`, then the
/// BitTorrent handshake: what comes back before the connection closes, or
/// the 68 bytes of the answering handshake.
async fn tls_handshake(
    t: &SslTestTorrent,
    addr: SocketAddr,
    ca_pem: &str,
    identity: SslIdentity,
) -> anyhow::Result<Vec<u8>> {
    let ssl = SslTorrent::new(ca_pem.as_bytes(), t.info_hashes, &t.name)?;
    ssl.set_identity(Some(identity))?;
    let (r, w) = crate::test_support::tcp(addr).await?;
    let (mut r, mut w) = match ssl.connect(r, w).await {
        Ok(halves) => halves,
        Err(_) => return Ok(Vec::new()),
    };
    if w.write_all(&handshake(t.info_hash())).await.is_err() || w.flush().await.is_err() {
        return Ok(Vec::new());
    }
    let mut answer = vec![0u8; 68];
    match r.read_exact(&mut answer).await {
        Ok(_) => Ok(answer),
        Err(_) => Ok(read_until_closed(&mut r).await),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ssl_torrent_transfers_over_tls() -> anyhow::Result<()> {
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let t = SslTestTorrent::new("test_ssl_transfer", &ca).await?;
    let seeder = seed(&t, ca.peer("seeder", &t)?).await?;
    let ssl_addr = seeder
        .ssl_listen_addr()
        .context("seeder has no SSL listener")?;

    let d = download(&t, ssl_addr, Some(ca.peer("downloader", &t)?)).await?;
    d.handle.wait_until_completed().await?;
    assert!(
        d.storage.log.file_contents(0) == t.content,
        "content differs"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ssl_torrent_transfers_over_tls_on_utp() -> anyhow::Result<()> {
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let t = SslTestTorrent::new("test_ssl_transfer_utp", &ca).await?;
    let seeder = seed_over(&t, ca.peer("seeder", &t)?, ListenerMode::UtpOnly).await?;
    let ssl_addr = seeder
        .ssl_listen_addr()
        .context("seeder has no SSL listener")?;

    let d = download_with(
        &t,
        ssl_addr,
        Some(ca.peer("downloader", &t)?),
        listening_opts(ListenerMode::UtpOnly),
    )
    .await?;
    d.handle.wait_until_completed().await?;
    assert!(
        d.storage.log.file_contents(0) == t.content,
        "content differs"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ssl_torrent_without_identity_needs_certificate_and_dials_tls() -> anyhow::Result<()> {
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let t = SslTestTorrent::new("test_ssl_needs_certificate", &ca).await?;
    // A peer on a plain port: what the torrent sends it is seen here.
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;

    let d = download(&t, peer.local_addr()?, None).await?;
    d.handle.wait_until_initialized().await?;
    assert!(matches!(
        d.handle.stats().state,
        TorrentStatsState::NeedsCertificate
    ));
    assert!(d.handle.needs_certificate());
    // Not running: no peer is connected to, no tracker announced to.
    assert!(d.handle.live().is_none());

    // An identity starts it, and its peer is reached through TLS naming the
    // torrent, never with a plain handshake.
    d.session
        .set_ssl_identity(&d.handle, Some(ca.peer("downloader", &t)?))?;
    assert!(d.handle.live().is_some());
    assert!(!matches!(
        d.handle.stats().state,
        TorrentStatsState::NeedsCertificate
    ));
    let (stream, _) = peer.accept().await?;
    let (r, w) = halves(stream);
    let incoming = Incoming::start(r, w)
        .await
        .context("the torrent's connection does not open with TLS")?;
    assert_eq!(
        incoming.server_name().as_deref(),
        Some(t.info_hash().as_string().as_str())
    );

    // Its identity taken away, it stops and waits again.
    d.session.set_ssl_identity(&d.handle, None)?;
    assert!(d.handle.live().is_none());
    assert!(matches!(
        d.handle.stats().state,
        TorrentStatsState::NeedsCertificate
    ));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ssl_listener_refuses_a_peer_under_another_ca() -> anyhow::Result<()> {
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let other = Ca::new("test_ssl_other_ca")?;
    let t = SslTestTorrent::new("test_ssl_foreign_ca", &ca).await?;
    let seeder = seed(&t, ca.peer("seeder", &t)?).await?;
    let ssl_addr = seeder
        .ssl_listen_addr()
        .context("seeder has no SSL listener")?;

    // Under the torrent's CA the seeder answers with its handshake.
    let answer = tls_handshake(&t, ssl_addr, &ca.pem, ca.peer("peer", &t)?).await?;
    assert_eq!(answer.len(), 68, "{answer:?}");
    assert_eq!(&answer[28..48], &t.info_hash().0[..]);

    // The same, presenting an identity under another CA: refused.
    let answer = tls_handshake(&t, ssl_addr, &ca.pem, other.peer("stranger", &t)?).await?;
    assert!(answer.is_empty(), "{answer:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ssl_peers_refuse_a_certificate_issued_to_another_torrent() -> anyhow::Result<()> {
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let t = SslTestTorrent::new("test_ssl_peer_names", &ca).await?;
    let seeder = seed(&t, ca.peer("seeder", &t)?).await?;
    let ssl_addr = seeder
        .ssl_listen_addr()
        .context("seeder has no SSL listener")?;

    // Issued to `*`, or to another torrent in its subjectAltName but to
    // this one by its common name: the seeder answers, as libtorrent does.
    let (cert, key) = ca.issue(&t.name, vec!["another".to_owned()], Vec::new())?;
    for identity in [
        ca.peer_for("peer", "*")?,
        SslIdentity::from_pem(cert.as_bytes(), key.as_bytes())?,
    ] {
        let answer = tls_handshake(&t, ssl_addr, &ca.pem, identity).await?;
        assert_eq!(answer.len(), 68, "{answer:?}");
    }

    // Under the torrent's CA but issued to another torrent: refused.
    let answer = tls_handshake(&t, ssl_addr, &ca.pem, ca.peer_for("peer", "another")?).await?;
    assert!(answer.is_empty(), "{answer:?}");

    // A seeder issued to another torrent: the peer dialling it refuses it.
    let impostor = seed(&t, ca.peer_for("seeder", "another")?).await?;
    let impostor_addr = impostor
        .ssl_listen_addr()
        .context("impostor has no SSL listener")?;
    let ssl = SslTorrent::new(ca.pem.as_bytes(), t.info_hashes, &t.name)?;
    ssl.set_identity(Some(ca.peer("peer", &t)?))?;
    let (r, w) = crate::test_support::tcp(impostor_addr).await?;
    let err = ssl
        .connect(r, w)
        .await
        .err()
        .context("the TLS to a seeder issued to another torrent completed")?;
    let err = err
        .get_ref()
        .and_then(|e| e.downcast_ref::<rustls::Error>());
    assert!(
        matches!(
            err,
            Some(rustls::Error::InvalidCertificate(
                rustls::CertificateError::NotValidForName
            ))
        ),
        "{err:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ssl_torrent_refuses_plain_connections() -> anyhow::Result<()> {
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let t = SslTestTorrent::new("test_ssl_plain_refused", &ca).await?;
    let seeder = seed(&t, ca.peer("seeder", &t)?).await?;

    // A plain handshake on the SSL listener: not TLS, refused.
    let ssl_addr = seeder
        .ssl_listen_addr()
        .context("seeder has no SSL listener")?;
    let (mut r, mut w) = crate::test_support::tcp(ssl_addr).await?;
    w.write_all(&handshake(t.info_hash())).await?;
    let got = read_until_closed(&mut r).await;
    assert!(got.first() != Some(&19), "{got:?}");

    // A plain handshake for the torrent on the plain listener: refused.
    let plain_addr = seeder.listen_addr().context("seeder is not listening")?;
    let (mut r, mut w) = crate::test_support::tcp(plain_addr).await?;
    w.write_all(&handshake(t.info_hash())).await?;
    let got = read_until_closed(&mut r).await;
    assert!(got.first() != Some(&19), "{got:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ssl_torrent_https_tracker_sees_identity_and_ssl_port() -> anyhow::Result<()> {
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let t = SslTestTorrent::new("test_ssl_tracker", &ca).await?;
    let (client_cert, client_key) = ca.issue("downloader", Vec::new(), Vec::new())?;
    let identity = SslIdentity::from_pem(client_cert.as_bytes(), client_key.as_bytes())?;
    let presented = identity.certificate_chain[0].clone();

    // The tracker: HTTPS under the torrent's CA, asking for a client
    // certificate under it.
    let (tracker_cert, tracker_key) = ca.issue(
        "tracker",
        vec!["127.0.0.1".to_owned()],
        vec![ExtendedKeyUsagePurpose::ServerAuth],
    )?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from_pem_slice(ca.pem.as_bytes())?)?;
    let tracker_identity = SslIdentity::from_pem(tracker_cert.as_bytes(), tracker_key.as_bytes())?;
    let config = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?
        .with_client_cert_verifier(
            rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()?,
        )
        .with_single_cert(
            tracker_identity.certificate_chain,
            tracker_identity.private_key,
        )?;
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("https://{}/announce", tracker.local_addr()?);

    let out = TempDir::with_prefix("test_ssl_tracker_out")?;
    let mut opts = listening_opts(ListenerMode::TcpOnly);
    if let Some(listen) = opts.listen.as_mut() {
        // Announced at all: the SSL torrent announces its own port.
        listen.announce_port = Some(1);
    }
    let session = Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            disable_trackers: false,
            http_client: Some(crate::test_support::loopback()),
            ..opts
        },
    )
    .await?;
    let ssl_port = session.ssl_listen_addr().context("no SSL listener")?.port();
    let _handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                ssl_identity: Some(identity),
                ..Default::default()
            }),
        )
        .await?;

    let (stream, _) = tracker.accept().await?;
    let mut stream = acceptor.accept(stream).await?;
    let certificates = stream
        .get_ref()
        .1
        .peer_certificates()
        .context("no client certificate")?
        .to_vec();
    assert_eq!(certificates.first(), Some(&presented));

    let mut request = Vec::new();
    let mut chunk = [0u8; 1024];
    while !request.array_windows::<4>().any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut chunk).await?;
        anyhow::ensure!(n > 0, "connection closed before the request was read");
        request.extend_from_slice(&chunk[..n]);
    }
    let request = String::from_utf8(request)?;
    let path = request.split(' ').nth(1).context("no request path")?;
    let query = path.split_once('?').context("no query")?.1;
    let port = query
        .split('&')
        .find_map(|kv| kv.strip_prefix("port="))
        .context("no port")?;
    assert_eq!(port, ssl_port.to_string());
    Ok(())
}

/// A session that announces to trackers on loopback: its plain port told as
/// 1, its SSL listener's as it is.
async fn announcing_session(out: &TempDir) -> anyhow::Result<Arc<Session>> {
    let mut opts = listening_opts(ListenerMode::TcpOnly);
    if let Some(listen) = opts.listen.as_mut() {
        listen.announce_port = Some(1);
    }
    Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            disable_trackers: false,
            http_client: Some(crate::test_support::loopback()),
            ..opts
        },
    )
    .await
}

/// Adds `t` by its magnet, its tracker at `tracker`, the metadata hook
/// answering `after`; the tracker's `started` is answered with a peer that
/// serves the metadata. Returns the torrent and the `started` query.
async fn add_ssl_magnet(
    session: &Arc<Session>,
    t: &SslTestTorrent,
    tracker: &TcpListener,
    after: crate::AfterMetadata,
) -> anyhow::Result<(ManagedTorrentHandle, String)> {
    use super::e2e_tracker_announces::{
        answer_with_peer, magnet_of, named, read_announce_query, respond_bytes, serve_metadata,
    };
    let (_server, source) = serve_metadata(&t.torrent).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let add = session.add_torrent(
        AddTorrent::from_url(magnet_of(&t.torrent)?),
        Some(AddTorrentOptions {
            tracker_tiers: Some(named(vec![vec![url]])),
            metadata_hook: Some(crate::test_support::answering_hook(after)),
            ..Default::default()
        }),
    );
    let tracker = async {
        let (conn, query) = read_announce_query(tracker).await?;
        respond_bytes(conn, &answer_with_peer(source)?).await?;
        anyhow::Ok(query)
    };
    let (added, started) = tokio::join!(add, tracker);
    let started = started?;
    let handle = added?.into_handle().context("expected a handle")?;
    Ok((handle, started))
}

// An SSL magnet is one torrent to its tracker, from its fetch through its
// run, as libtorrent's is: the fetch's `started`, then the run's
// `completed`, with no `stopped` and no second `started` between. The fetch
// announced the plain port; the SSL torrent announces its SSL listener's.
#[tokio::test(flavor = "multi_thread")]
async fn test_an_ssl_magnet_is_one_torrent_to_its_tracker() -> anyhow::Result<()> {
    use super::e2e_tracker_announces::{live_run, param, read_announce_query, respond};
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let t = SslTestTorrent::new("test_ssl_magnet_tracker", &ca).await?;
    let seeder = seed(&t, ca.peer("seeder", &t)?).await?;
    let ssl_seeder = seeder.ssl_listen_addr().context("no SSL listener")?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let out = TempDir::with_prefix("test_ssl_magnet_tracker_out")?;
    let session = announcing_session(&out).await?;
    let ssl_port = session.ssl_listen_addr().context("no SSL listener")?.port();

    let (handle, started) = add_ssl_magnet(
        &session,
        &t,
        &tracker,
        crate::AfterMetadata {
            ssl_identity: Some(ca.peer("downloader", &t)?),
            storage_factory: Some(MemoryStorageFactory::default().clone_box()),
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(param(&started, "event"), Some("started"));
    assert_eq!(param(&started, "port"), Some("1"));

    // The seeder is named to the run alone: the fetch never dialled it.
    live_run(&handle)
        .await
        .add_peer(ssl_seeder, crate::type_aliases::PeerSourceFlag::Tracker);
    handle.wait_until_completed().await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    assert_eq!(param(&query, "port"), Some(ssl_port.to_string().as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    assert!(handle.is_ssl());
    // A tracker whose announce waits for its answer is not sent `stopped`:
    // the pause comes once the answer is in.
    handle
        .tracker_status()
        .context("the run's table")?
        .subscribe()
        .wait_for(|a| !a[0].in_flight && a[0].last.is_some())
        .await?;

    // Paused: one `stopped`, from the same task.
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

// An SSL magnet with no identity of ours asks no tracker once its metadata
// is in: the fetch's `started` is followed by its `stopped`, then nothing.
#[tokio::test(flavor = "multi_thread")]
async fn test_an_ssl_magnet_without_identity_stops_at_its_tracker() -> anyhow::Result<()> {
    use super::e2e_tracker_announces::{param, read_announce_query, respond};
    use futures::FutureExt;
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let t = SslTestTorrent::new("test_ssl_magnet_no_identity", &ca).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let out = TempDir::with_prefix("test_ssl_magnet_no_identity_out")?;
    let session = announcing_session(&out).await?;

    let (handle, started) = add_ssl_magnet(
        &session,
        &t,
        &tracker,
        crate::AfterMetadata {
            storage_factory: Some(MemoryStorageFactory::default().clone_box()),
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(param(&started, "event"), Some("started"));
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;

    // Checked, it waits for an identity; the session's stop waits for every
    // announce it makes, and it made none.
    handle.wait_until_initialized().await?;
    assert!(handle.needs_certificate());
    session.stop().await;
    assert!(tracker.accept().now_or_never().is_none());
    Ok(())
}

// An SSL magnet its hook adds paused lets go of the fetch's task at its
// add: `started`, then `stopped`.
#[tokio::test(flavor = "multi_thread")]
async fn test_an_ssl_magnet_added_paused_stops_at_its_tracker() -> anyhow::Result<()> {
    use super::e2e_tracker_announces::{param, read_announce_query, respond};
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let t = SslTestTorrent::new("test_ssl_magnet_paused", &ca).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let out = TempDir::with_prefix("test_ssl_magnet_paused_out")?;
    let session = announcing_session(&out).await?;

    let (_handle, started) = add_ssl_magnet(
        &session,
        &t,
        &tracker,
        crate::AfterMetadata {
            ssl_identity: Some(ca.peer("downloader", &t)?),
            storage_factory: Some(MemoryStorageFactory::default().clone_box()),
            paused: true,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(param(&started, "event"), Some("started"));
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

// A peer an SSL magnet's fetch was still dialling plain when the metadata
// came is dialled under TLS at once: the plain attempt is let go, as an SSL
// torrent takes no plain connection, so no wait to reconnect guards it.
#[tokio::test(start_paused = true)]
async fn test_an_ssl_magnet_dials_at_once_a_peer_its_fetch_was_opening_plain() -> anyhow::Result<()>
{
    use crate::peer_info_reader::tests::{Dialed, MockPeer};
    setup_test_logging();
    let ca = Ca::new("test_ssl_ca")?;
    let t = SslTestTorrent::new("test_ssl_magnet_opening", &ca).await?;
    let info = Bytes::from(
        crate::core::torrent_metainfo::torrent_from_bytes(&t.torrent)?
            .info
            .raw_bytes
            .as_ref()
            .to_vec(),
    );
    let (tx, mut dials) = tokio::sync::mpsc::unbounded_channel();
    let out = TempDir::with_prefix("test_ssl_magnet_opening_out")?;
    let session = Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            socket_factory: Arc::new(Dialed(tx)),
            encryption: crate::mse::EncryptionPolicy::Disabled,
            connect: Some(crate::ConnectionOptions {
                enable_tcp: true,
                enable_utp: None,
                utp_on_demand: false,
                peer_opts: None,
            }),
            ..isolated_session_opts(false)
        },
    )
    .await?;
    let source: SocketAddr = "127.0.0.1:6881".parse()?;
    let opening: SocketAddr = "127.0.0.2:6881".parse()?;
    let magnet = format!(
        "{}&x.pe={source}&x.pe={opening}",
        super::e2e_tracker_announces::magnet_of(&t.torrent)?
    );
    let start = tokio::time::Instant::now();
    let add = session.add_torrent(
        AddTorrent::from_url(magnet),
        Some(AddTorrentOptions {
            metadata_hook: Some(crate::test_support::answering_hook(crate::AfterMetadata {
                ssl_identity: Some(ca.peer("downloader", &t)?),
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                ..Default::default()
            })),
            ..Default::default()
        }),
    );
    // The source serves the metadata; the other peer takes the plain dial
    // and never answers it, so it is still opening as the metadata comes.
    let peers = async {
        let mut plain = Vec::new();
        let mut served = None;
        while served.is_none() {
            let (addr, stream) = dials.recv().await.context("no dial")?;
            if addr == source {
                let mut peer = MockPeer::greet(stream, t.info_hashes).await;
                peer.send_extended_handshake(u32::try_from(info.len())?)
                    .await;
                let (_, piece) = peer.read_until_metadata_request().await;
                peer.send_piece(&info, piece.context("no metadata request")?)
                    .await;
                served = Some(peer);
            } else {
                assert_eq!(addr, opening);
                plain.push(stream);
            }
        }
        anyhow::Ok((plain, served))
    };
    let (added, peers) = tokio::join!(add, peers);
    let _handle = added?.into_handle().context("expected a handle")?;
    let (plain, _served) = peers?;
    assert_eq!(plain.len(), 1, "the fetch dialled the other peer plain");

    // The next dial to it carries a ClientHello naming the torrent.
    let stream = loop {
        let (addr, stream) = dials.recv().await.context("no dial")?;
        if addr == opening {
            break stream;
        }
    };
    let hello =
        tokio_rustls::LazyConfigAcceptor::new(rustls::server::Acceptor::default(), stream).await?;
    let sni = hello
        .client_hello()
        .server_name()
        .context("no server name")?
        .to_owned();
    assert_eq!(SslTorrent::hash_named(&sni), Some(t.info_hash()));
    assert_eq!(tokio::time::Instant::now(), start, "the clock advanced");
    Ok(())
}
