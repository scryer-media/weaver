// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Cross-seeds from a held torrent's files: matched, proven, linked and
// seeded under their own identity, and refused with nothing left behind.

use std::io;

use weaver_server_cross_seed::matcher::{self, Mode};
use weaver_server_cross_seed::prover::{self, Proof};
use weaver_server_disk::runtime::fs::{Linked, clone_exclusive, hard_link_exclusive};
use weaver_server_disk::store::DiskFile;
use weaver_server_torrent_store::torrents::cross_place::{self, Links};
use weaver_server_torrent_store::torrents::model::{
    CrossSeed, CrossSeedOrigin, CrossSeedSourceKind, LinkKind, WritePolicy,
};
use weaver_server_torrents::torrents::service::cross_seed::{
    CrossSeedOutcome, CrossSeedProof, CrossSeedRefusal, CrossSeeded,
};
use weaver_server_torrents::torrents::status::Stated;
use weaver_server_torrents::torrents::store::LinkedFault;

use super::*;
use crate::jobs::class::{CrossSeedAsker, CrossSeedWait};
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
use crate::settings::TorrentEncryption;
use crate::torrents::cross_seed::Reached;
use crate::torrents::net::LegKind;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;

const PIECE: usize = 16_384;

// A mount that makes the links it says it does.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Mount {
    clones: bool,
    hard_links: bool,
}

impl Links for Mount {
    fn clone_file(&self, source: &DiskFile, to: &Location) -> io::Result<Linked> {
        if self.clones {
            clone_exclusive(source, to)
        } else {
            Ok(Linked::Unsupported)
        }
    }

    fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked> {
        if self.hard_links {
            hard_link_exclusive(source, to)
        } else {
            Ok(Linked::Unsupported)
        }
    }
}

const HARD_LINKS: Mount = Mount {
    clones: false,
    hard_links: true,
};

const NO_LINKS: Mount = Mount {
    clones: false,
    hard_links: false,
};

fn bytes(len: u32, step: u32) -> Vec<u8> {
    (0..len).map(|at| (at / step % 251) as u8).collect()
}

// The two files held, `a.bin` and `sub/b.bin` in the torrent that has them.
fn content() -> [Vec<u8>; 2] {
    [bytes(60_000, 7), bytes(40_000, 11)]
}

// Another torrent of `a` and `b`, under other names in the other order.
fn renamed(a: &[u8], b: &[u8], private: bool, tracker: Option<&str>) -> Vec<u8> {
    let plain = metainfo("Other", &[("x/two.bin", b), ("one.bin", a)], PIECE, private);
    match tracker {
        Some(url) => announcing(&plain, url),
        None => plain,
    }
}

// An open rig with the content held, whole, by a torrent of category `tv`.
struct Held {
    rig: Rig,
    source: JobId,
    dir: PathBuf,
}

// The content held on a leg bound to loopback: its session takes connections
// and datagrams, and looks for no peer of its own.
async fn bound(set: impl FnOnce(&mut TorrentSettings)) -> Held {
    let leg = LegKind::SourceAddress(std::net::Ipv4Addr::LOCALHOST.into());
    Held::on(leg, |settings| {
        settings.torrent.base_port = 0;
        settings.torrent.upnp = false;
        settings.torrent.dht = false;
        settings.torrent.lsd = false;
        set(settings);
    })
    .await
}

// The torrent held.
fn held_metainfo() -> Vec<u8> {
    let [a, b] = content();
    metainfo("held", &[("a.bin", &a), ("sub/b.bin", &b)], PIECE, false)
}

impl Held {
    async fn new() -> Self {
        Self::with(|_| {}).await
    }

    // Under the settings `set` makes of the defaults.
    async fn with(set: impl FnOnce(&mut TorrentSettings)) -> Self {
        Self::on(LegKind::Ladder, set).await
    }

    // The same, on a loopback leg of `kind`.
    async fn on(kind: LegKind, set: impl FnOnce(&mut TorrentSettings)) -> Self {
        let rig = rig(set_clock());
        on_loopback_as(&rig.routes, kind);
        let mut settings = rig.service.settings();
        set(&mut settings);
        rig.service.set_settings(settings).await;
        rig.service.open().await.unwrap();
        let [a, b] = content();
        let source = rig
            .service
            .add_opened(AddRequest {
                category: Some("tv".into()),
                unpack: Some(false),
                ..request(AddSource::Metainfo(held_metainfo()))
            })
            .await
            .unwrap();
        fetch_every_piece(&rig.service, source, &[a, b].concat()).await;
        let dir = rig.service.torrent(source).await.unwrap().storage_dir;
        Self {
            dir: PathBuf::from(dir.unwrap()),
            source,
            rig,
        }
    }

    // Where cross-seeds of the torrent held go.
    fn place(&self) -> PathBuf {
        self.dir.parent().unwrap().join("cross-seed")
    }

    // The renamed torrent of the content cross-seeded by `links`, once it
    // seeds.
    async fn seeded(&self, links: Mount, private: bool) -> (CrossSeeded, PathBuf) {
        let [a, b] = content();
        let queue = queue();
        let mut changes = queue.state().subscribe_job_changes();
        self.rig.service.publish_to(queue);
        let added = self
            .rig
            .service
            .cross_seed_by(
                renamed(&a, &b, private, None),
                Mode::default(),
                Arc::new(links),
            )
            .await
            .unwrap();
        let view = seeding_view(&self.rig.service, &mut changes, added.job_id).await;
        (added, PathBuf::from(view.storage_dir.unwrap()))
    }

    async fn refused(&self, metainfo: Vec<u8>, links: Mount) -> CrossSeedRefusal {
        self.rig
            .service
            .cross_seed_by(metainfo, Mode::default(), Arc::new(links))
            .await
            .unwrap_err()
    }

    // Only the torrent held is here, and nothing was placed.
    async fn assert_nothing_added(&self) {
        let live = self.rig.service.inner.live.lock().await;
        assert_eq!(live.keys().copied().collect::<Vec<_>>(), [self.source]);
        assert!(!self.place().exists());
        self.assert_held_whole();
    }

    fn assert_held_whole(&self) {
        let [a, b] = content();
        assert_eq!(std::fs::read(self.dir.join("a.bin")).unwrap(), a);
        assert_eq!(std::fs::read(self.dir.join("sub/b.bin")).unwrap(), b);
    }
}

fn assert_placed(dir: &Path) {
    let [a, b] = content();
    assert_eq!(std::fs::read(dir.join("one.bin")).unwrap(), a);
    assert_eq!(std::fs::read(dir.join("x/two.bin")).unwrap(), b);
}

// Every announce heard, each answered with no peers once it is kept.
pub(super) async fn hearing_tracker() -> (String, watch::Receiver<Vec<String>>) {
    hearing_tracker_naming(None).await
}

// The same, each answered with `peer`, if any.
async fn hearing_tracker_naming(
    peer: Option<std::net::SocketAddrV4>,
) -> (String, watch::Receiver<Vec<String>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let (tell, heard) = watch::channel(Vec::new());
    tokio::spawn(async move {
        loop {
            let (stream, request) = heard_request(&listener).await;
            tell.send_modify(|heard| heard.push(request));
            match peer {
                Some(peer) => answer_peer(stream, peer).await,
                None => answer_no_peers(stream).await,
            }
        }
    });
    (url, heard)
}

async fn answer_peer(mut stream: tokio::net::TcpStream, peer: std::net::SocketAddrV4) {
    use tokio::io::AsyncWriteExt;

    let mut body = b"d8:intervali1800e5:peers6:".to_vec();
    body.extend_from_slice(&peer.ip().octets());
    body.extend_from_slice(&peer.port().to_be_bytes());
    body.push(b'e');
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(&[head.as_bytes(), &body].concat())
        .await
        .unwrap();
}

// Speaks peer exchange on `stream`, and tells the hash and each extended
// handshake it is given, until the connection ends.
async fn exchange_handshakes(
    mut stream: tokio::net::TcpStream,
    tell: tokio::sync::mpsc::UnboundedSender<([u8; 20], String)>,
) -> io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut theirs = [0u8; 68];
    stream.read_exact(&mut theirs).await?;
    let hash: [u8; 20] = theirs[28..48].try_into().unwrap();
    let mut ours = theirs;
    ours[20..28].copy_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0]);
    ours[48..].copy_from_slice(b"-XX0001-exchangepeer");
    let handshake = b"d1:md6:ut_pexi1eee";
    let mut said = ours.to_vec();
    said.extend_from_slice(&(2 + handshake.len() as u32).to_be_bytes());
    said.extend_from_slice(&[20, 0]);
    said.extend_from_slice(handshake);
    stream.write_all(&said).await?;
    loop {
        let len = stream.read_u32().await?;
        let mut message = vec![0u8; len as usize];
        stream.read_exact(&mut message).await?;
        if let [20, 0, payload @ ..] = message.as_slice() {
            let _ = tell.send((hash, String::from_utf8_lossy(payload).into_owned()));
        }
    }
}

// A peer on loopback that speaks peer exchange, and the hash and the
// extended handshake of each connection made to it.
async fn listening_peer() -> (
    std::net::SocketAddrV4,
    tokio::sync::mpsc::UnboundedReceiver<([u8; 20], String)>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        unreachable!("bound to an IPv4 address")
    };
    let (tell, told) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let tell = tell.clone();
            tokio::spawn(exchange_handshakes(stream, tell));
        }
    });
    (addr, told)
}

// What the DHT sends a node on loopback.
struct Node(tokio::net::UdpSocket);

impl Node {
    async fn next(&self) -> Vec<u8> {
        let mut buf = [0u8; 2048];
        let (len, _) = self.0.recv_from(&mut buf).await.unwrap();
        buf[..len].to_vec()
    }

    // Whether `message` is of `hash`, asking for its peers or naming one.
    fn is_of(message: &[u8], hash: &[u8; 20]) -> bool {
        let named = [b"9:info_hash20:".as_slice(), hash].concat();
        message.windows(named.len()).any(|part| part == named)
    }

    // Waits for a message of `hash`; whether one of `other` came before it.
    async fn heard_before(&self, hash: &[u8; 20], other: &[u8; 20]) -> bool {
        let mut seen = false;
        loop {
            let message = self.next().await;
            if Self::is_of(&message, hash) {
                return seen;
            }
            seen |= Self::is_of(&message, other);
        }
    }

    // Whether the DHT of `session` sent a message of `hash` before its
    // answer to a ping sent now, which leaves after all it sent till then.
    async fn heard_by_now(&self, session: &Session, hash: &[u8; 20]) -> bool {
        let mut dht = session.get_dht().unwrap().listen_addr();
        dht.set_ip(std::net::Ipv4Addr::LOCALHOST.into());
        self.0
            .send_to(
                b"d1:ad2:id20:aaaaaaaaaaaaaaaaaaaae1:q4:ping1:t2:pz1:y1:qe",
                dht,
            )
            .await
            .unwrap();
        let mut seen = false;
        loop {
            let message = self.next().await;
            if message.windows(6).any(|part| part == b"1:t2:p")
                && message.windows(6).any(|part| part == b"1:y1:r")
            {
                return seen;
            }
            seen |= Self::is_of(&message, hash);
        }
    }
}

fn hash_of(metainfo: &[u8]) -> [u8; 20] {
    parse(metainfo).unwrap().hashes.v1.unwrap().0
}

// The torrent an announce is of, however its hash is escaped.
fn announced(request: &str) -> [u8; 20] {
    let escaped = said(request, "info_hash").unwrap().as_bytes();
    let (mut hash, mut at) = (Vec::new(), 0);
    while at < escaped.len() {
        if escaped[at] == b'%' {
            let hex = std::str::from_utf8(&escaped[at + 1..at + 3]).unwrap();
            hash.push(u8::from_str_radix(hex, 16).unwrap());
            at += 3;
        } else {
            hash.push(escaped[at]);
            at += 1;
        }
    }
    hash.try_into().unwrap()
}

async fn heard_past(heard: &mut watch::Receiver<Vec<String>>, count: usize) -> String {
    heard
        .wait_for(|requests| requests.len() > count)
        .await
        .unwrap()[count]
        .clone()
}

// What `request` says of `name`; none when it does not.
// What the announce `request` tells its tracker.
fn event(request: &str) -> Told {
    Told::of(said(request, "event"))
}

// The same of each announce heard, in order.
fn events(heard: &watch::Receiver<Vec<String>>) -> Vec<Told> {
    heard
        .borrow()
        .iter()
        .map(|request| event(request))
        .collect()
}

fn said<'a>(request: &'a str, name: &str) -> Option<&'a str> {
    let query = request.split(' ').nth(1)?.split_once('?')?.1;
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value)
}

// A torrent of the held files under other names is a seed at once: its
// tracker hears it start with every counter at zero and nothing left, and
// never that it completed. It goes by its own peer id and key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_starts_as_a_seed_of_its_own_and_never_completes() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (source_url, mut source_heard) = hearing_tracker().await;
    tracked(service, held.source, &source_url).await;
    let of_source = heard_past(&mut source_heard, 0).await;

    let [a, b] = content();
    let (url, mut heard) = hearing_tracker().await;
    let queue = queue();
    let mut changes = queue.state().subscribe_job_changes();
    service.publish_to(queue);
    let added = service
        .cross_seed(renamed(&a, &b, false, Some(&url)), Mode::default())
        .await
        .unwrap();
    assert_eq!(added.source, held.source);
    assert!(
        matches!(added.proof, CrossSeedProof::Before(Proof::ByReading { pieces }) if pieces > 0)
    );
    let view = seeding_view(service, &mut changes, added.job_id).await;
    assert_eq!(
        (view.have_bytes, view.downloaded_bytes, view.uploaded_bytes),
        (100_000, 0, 0)
    );
    assert_eq!(view.category.as_deref(), Some("tv"));
    // Its tracker's host alone names the folder.
    let dir = PathBuf::from(view.storage_dir.unwrap());
    assert_eq!(dir, held.place().join("127.0.0.1").join("Other"));
    assert_placed(&dir);
    let record = held.rig.db.get_torrent(added.job_id).unwrap().unwrap();
    assert!(record.seed_mode);
    assert_eq!(
        record.cross_seed,
        Some(CrossSeed {
            source_kind: Some(CrossSeedSourceKind::Torrent),
            source: Some(held.source),
            usenet_source: None,
            link: Some(added.link),
            origin: Some(CrossSeedOrigin::Operator),
            origin_id: None,
            linked_files: None,
        })
    );

    tracked(service, added.job_id, &url).await;
    let started = heard_past(&mut heard, 0).await;
    let counters = ["uploaded", "downloaded", "left"];
    assert_eq!(
        (event(&started), counters.map(|name| said(&started, name))),
        (Told::Started, [Some("0"); 3]),
        "{started}"
    );
    for name in ["peer_id", "key", "info_hash"] {
        assert!(said(&started, name).is_some(), "{started}");
        assert_ne!(said(&started, name), said(&of_source, name), "{name}");
    }
    announces_answered(service, added.job_id).await;
    service.reannounce(added.job_id).await.unwrap();
    let next = heard_past(&mut heard, 1).await;
    assert_eq!(
        (event(&next), counters.map(|name| said(&next, name))),
        (Told::Regular, [Some("0"); 3]),
        "{next}"
    );
    announces_answered(service, added.job_id).await;
    announces_answered(service, held.source).await;
    // Its stop is the last its tracker hears.
    service.stop().await;
    assert_eq!(
        events(&heard),
        [Told::Started, Told::Regular, Told::Stopped]
    );
    held.assert_held_whole();
}

// Files of the right lengths and other bytes: refused at the piece that
// says so, with no torrent to ask a tracker and no folder made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_not_proven_reaches_no_tracker_and_leaves_no_folder() {
    let held = Held::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let [mut a, b] = content();
    a[0] ^= 1;
    let refused = held
        .refused(renamed(&a, &b, false, Some(&url)), HARD_LINKS)
        .await;
    assert!(
        matches!(
            refused,
            CrossSeedRefusal::NotProven {
                source_job,
                refusal: prover::Refusal::Mismatch { .. },
                more: false,
            } if source_job == held.source
        ),
        "{refused:?}"
    );
    held.assert_nothing_added().await;
    held.rig.service.stop().await;
    // Everything that could have dialled has ended, so a request would be
    // waiting to be taken.
    let listener = listener.into_std().unwrap();
    let waiting = listener.accept().map(|_| ()).unwrap_err();
    assert_eq!(waiting.kind(), io::ErrorKind::WouldBlock);
}

// A refusal of each other stage is that stage's own, and leaves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_refused_says_which_stage_refused_it() {
    let held = Held::new().await;
    let [a, b] = content();
    // The torrent held.
    let same = metainfo("held", &[("a.bin", &a), ("sub/b.bin", &b)], PIECE, false);
    assert_eq!(
        held.refused(same, HARD_LINKS).await,
        CrossSeedRefusal::AlreadyHeld(held.source)
    );
    assert!(matches!(
        held.refused(b"d4:spam4:eggse".to_vec(), HARD_LINKS).await,
        CrossSeedRefusal::Add(AddError::Invalid(_))
    ));
    let larger = metainfo("Larger", &[("a.bin", &bytes(70_000, 7))], PIECE, false);
    assert_eq!(
        held.refused(larger, HARD_LINKS).await,
        CrossSeedRefusal::NothingAlike { more: false }
    );
    let one_more = metainfo(
        "More",
        &[("a.bin", &a), ("b.bin", &b), ("c.bin", &b[..999])],
        PIECE,
        false,
    );
    assert_eq!(
        held.refused(one_more, HARD_LINKS).await,
        CrossSeedRefusal::NoMatch {
            source_job: held.source,
            refusal: matcher::Refusal::NoPartner { file: 2 },
            more: false,
        }
    );
    held.assert_nothing_added().await;
    held.rig.service.stop().await;
}

// A torrent still short of a piece is no source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_incomplete_torrent_is_no_source() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let [a, b] = content();
    let source = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "held",
            &[("a.bin", &a), ("sub/b.bin", &b)],
            PIECE,
            false,
        ))))
        .await
        .unwrap();
    let whole = [&a[..], &b[..]].concat();
    fetch_pieces(&rig.service, source, &whole, Some(&[0, 1, 2]), |_| {}).await;
    assert_eq!(
        rig.service
            .cross_seed(renamed(&a, &b, false, None), Mode::default())
            .await,
        Err(CrossSeedRefusal::NotProven {
            source_job: source,
            refusal: prover::Refusal::Incomplete,
            more: false,
        })
    );
    rig.service.stop().await;
}

// A cross-seed serves pieces it has not all checked, so none is made from
// it until it has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_is_a_source_once_it_checked_every_piece() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (first, dir) = held.seeded(HARD_LINKS, false).await;
    service.remove(held.source, false).await.unwrap();
    let [a, b] = content();
    let third = metainfo("Third", &[("1.bin", &a), ("2.bin", &b)], PIECE, false);
    assert_eq!(
        held.refused(third.clone(), HARD_LINKS).await,
        CrossSeedRefusal::NotProven {
            source_job: first.job_id,
            refusal: prover::Refusal::SeedModeUnchecked,
            more: false,
        }
    );
    let handle = handle_of(service, first.job_id).await;
    tokio::task::spawn_blocking(move || {
        for piece in 0..7 {
            assert!(handle.check_seeded(piece).unwrap().unwrap());
        }
    })
    .await
    .unwrap();
    let added = service
        .cross_seed_by(third, Mode::default(), Arc::new(HARD_LINKS))
        .await
        .unwrap();
    assert_eq!(added.source, first.job_id);
    assert_placed(&dir);
    service.stop().await;
}

// A private cross-seed asks its trackers alone: not the DHT, not local
// discovery, not peer exchange.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_cross_seed_is_on_no_discovery() {
    let held = Held::new().await;
    let (added, _) = held.seeded(HARD_LINKS, true).await;
    let handle = handle_of(&held.rig.service, added.job_id).await;
    assert!(handle.is_private());
    assert!(!handle.speaks_pex());
    assert_eq!(
        handle.discovery(),
        weaver_torrent::Discovery {
            dht: false,
            lsd: false,
            i2p_dht: false,
        }
    );
    let record = held.rig.db.get_torrent(added.job_id).unwrap().unwrap();
    assert!(record.private);
    // It names no tracker.
    let dir = PathBuf::from(record.storage_dir.unwrap());
    assert_eq!(dir, held.place().join("no-tracker").join("Other"));
    held.rig.service.stop().await;
}

// What a private cross-seed sends: announces to its own tracker, which hears
// of no other torrent, and nothing to the DHT its session runs. The peer its
// tracker names is offered no peer exchange. The public torrent it is of, on
// the same session, asks the DHT and offers that peer the exchange.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_cross_seed_contacts_its_own_trackers_alone() {
    let node = Node(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let bootstrap = node.0.local_addr().unwrap().to_string();
    let kind = LegKind::SourceAddress(std::net::Ipv4Addr::LOCALHOST.into());
    let held = Held::on(kind, |settings| {
        settings.torrent.base_port = 0;
        settings.torrent.upnp = false;
        settings.torrent.dht_bootstrap_nodes = bootstrap;
        settings.torrent.encryption = TorrentEncryption::Disabled;
    })
    .await;
    let service = &held.rig.service;
    let [a, b] = content();
    let of_source = hash_of(&held_metainfo());
    let (peer, mut told) = listening_peer().await;
    let (source_url, mut source_heard) = hearing_tracker_naming(Some(peer)).await;
    let (url, mut heard) = hearing_tracker_naming(Some(peer)).await;
    let private = renamed(&a, &b, true, Some(&url));
    let of_private = hash_of(&private);

    let added = service.cross_seed(private, Mode::default()).await.unwrap();
    let session = session_of(service, added.job_id).await;
    assert!(session.get_dht().is_some());
    tracked(service, added.job_id, &url).await;
    assert_eq!(announced(&heard_past(&mut heard, 0).await), of_private);
    let (hash, handshake) = told.recv().await.unwrap();
    assert_eq!(hash, of_private);
    assert!(!handshake.contains("ut_pex"), "{handshake}");
    assert!(!node.heard_by_now(&session, &of_private).await);

    // The torrent it is of, looked for once more.
    tracked(service, held.source, &source_url).await;
    assert_eq!(
        announced(&heard_past(&mut source_heard, 0).await),
        of_source
    );
    let (hash, handshake) = told.recv().await.unwrap();
    assert_eq!(hash, of_source);
    assert!(handshake.contains("ut_pex"), "{handshake}");
    service.pause(held.source).await.unwrap();
    service.resume(held.source).await.unwrap();
    assert!(!node.heard_before(&of_source, &of_private).await);

    service.stop().await;
    for (heard, hash) in [(&heard, of_private), (&source_heard, of_source)] {
        for request in heard.borrow().iter() {
            assert_eq!(announced(request), hash, "{request}");
        }
    }
}

// The removal of a cross-seed takes its links and the folders made for it,
// and leaves the torrent it is of whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_removed_leaves_its_source_whole() {
    let held = Held::new().await;
    let (added, dir) = held.seeded(HARD_LINKS, false).await;
    assert_eq!(added.link, LinkKind::HardLinked);
    assert_placed(&dir);
    held.rig.service.remove(added.job_id, true).await.unwrap();
    assert_eq!(files_under(&held.place()), Vec::<PathBuf>::new());
    held.rig.service.stop().await;
    assert!(!held.place().exists());
    held.assert_held_whole();
}

// The removal of its source leaves a cross-seed whole and seeding, of no
// source from then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_removed_leaves_its_cross_seed_whole() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (added, dir) = held.seeded(HARD_LINKS, false).await;
    service.remove(held.source, true).await.unwrap();
    assert_eq!(files_under(&held.dir), Vec::<PathBuf>::new());
    assert_placed(&dir);
    let handle = handle_of(service, added.job_id).await;
    let checked = tokio::task::spawn_blocking(move || handle.check_seeded(0))
        .await
        .unwrap();
    assert!(checked.unwrap().unwrap());
    service.stop().await;
    let kept = held.rig.db.get_torrent(added.job_id).unwrap().unwrap();
    assert_eq!(kept.cross_seed.as_ref().unwrap().source, None);
    assert_eq!(
        WritePolicy::of(kept.cross_seed.as_ref()),
        WritePolicy::Linked
    );
}

// A move by rename leaves a cross-seed's files its source's too; one to
// another disk copies them, and they are its own from then on: written to,
// now and after a restart, with the source's left as they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hard_linked_cross_seed_copied_by_a_move_is_written_to() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (added, _) = held.seeded(HARD_LINKS, false).await;
    let job_id = added.job_id;
    let link_kept = || {
        let kept = held.rig.db.get_torrent(job_id).unwrap().unwrap();
        kept.cross_seed.unwrap().link
    };
    let piece = Bytes::from(content().concat()[..PIECE].to_vec());
    let store = service.inner.live.lock().await[&job_id]
        .store
        .clone()
        .unwrap();

    let near = held.rig.dir.path().join("near");
    let parent = near.to_string_lossy().into_owned();
    service.set_location(job_id, parent).await.unwrap();
    assert_eq!(link_kept(), Some(LinkKind::HardLinked));
    assert!(store.policy() == WritePolicy::Linked);
    held.assert_held_whole();

    let seams = &service.inner.holds.seams;
    seams.move_crosses_disks.store(true, Ordering::Release);
    let far = held.rig.dir.path().join("far");
    let parent = far.to_string_lossy().into_owned();
    service.set_location(job_id, parent).await.unwrap();
    assert!(!seams.move_crosses_disks.load(Ordering::Acquire));
    assert_eq!(link_kept(), Some(LinkKind::Copied));
    assert!(store.policy() == WritePolicy::Writable);
    drop(store);
    service.stop().await;

    let rig = &held.rig;
    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&restarted).await;
    let (store, live_link) = {
        let live = restarted.inner.live.lock().await;
        let torrent = &live[&job_id];
        let link = torrent.record.cross_seed.as_ref().unwrap().link;
        (torrent.store.clone().unwrap(), link)
    };
    assert_eq!(live_link, Some(LinkKind::Copied));
    assert!(store.verified(0, &piece).is_ok());
    drop(store);
    restarted.stop().await;
    held.assert_held_whole();
}

// A hard-linked file changed under a cross-seed: the piece fails its check,
// and the torrent stops for that. Nothing is written over the file, which is
// its source's too, then or after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_linked_file_that_changed_stops_its_cross_seed_and_is_not_written() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (added, dir) = held.seeded(HARD_LINKS, false).await;
    let job_id = added.job_id;
    let [_, mut b] = content();
    b[0] ^= 1;
    {
        use std::io::Write;
        let file = dir.join("x/two.bin");
        let mut file = std::fs::OpenOptions::new().write(true).open(file).unwrap();
        file.write_all(&b[..1]).unwrap();
    }
    let changed = LinkedFault::Changed { piece: 0 }.to_string();
    let handle = handle_of(service, job_id).await;
    let checked = tokio::task::spawn_blocking(move || handle.check_seeded(0))
        .await
        .unwrap();
    assert!(!matches!(checked, Some(Ok(true))), "{checked:?}");
    let stopped = |view: &TorrentView| {
        view.state == TorrentState::Stopped
            && view.stated == Some(Stated::Linked(LinkedFault::Changed { piece: 0 }))
            && view.detail_words().as_deref() == Some(&*changed)
    };
    view_once(service, job_id, stopped).await;
    let source_file = held.dir.join("sub/b.bin");
    assert_eq!(std::fs::read(&source_file).unwrap(), b);
    service.stop().await;

    let rig = &held.rig;
    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&restarted).await;
    view_once(&restarted, job_id, stopped).await;
    let store = restarted.inner.live.lock().await[&job_id]
        .store
        .clone()
        .unwrap();
    let piece = Bytes::from(content().concat()[..PIECE].to_vec());
    let refused = store.verified(0, &piece).unwrap_err();
    assert_eq!(
        refused.downcast_ref::<LinkedFault>(),
        Some(&LinkedFault::Write)
    );
    drop(store);
    assert_eq!(std::fs::read(&source_file).unwrap(), b);
    assert_eq!(std::fs::read(dir.join("x/two.bin")).unwrap(), b);
    restarted.stop().await;
}

// Hard links, the first made as another add of the same torrent is stored.
struct Overtaken {
    db: Database,
    first: Mutex<Option<TorrentRecord>>,
}

impl Links for Overtaken {
    fn clone_file(&self, _: &DiskFile, _: &Location) -> io::Result<Linked> {
        Ok(Linked::Unsupported)
    }

    fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked> {
        if let Some(record) = self.first.lock().unwrap().take() {
            self.db.insert_torrent(&record, &[]).unwrap();
        }
        hard_link_exclusive(source, to)
    }
}

// An add that cannot be stored once its files are placed takes them away.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_not_stored_is_undone() {
    let held = Held::new().await;
    let db = &held.rig.db;
    let [a, b] = content();
    let candidate = renamed(&a, &b, false, None);
    let other = JobId(9_000);
    let record = TorrentRecord {
        job_id: other,
        infohash_v1: parse(&candidate).unwrap().hashes.v1.map(|hash| hash.0),
        ..db.get_torrent(held.source).unwrap().unwrap()
    };
    let refused = held
        .rig
        .service
        .cross_seed_by(
            candidate,
            Mode::default(),
            Arc::new(Overtaken {
                db: db.clone(),
                first: Mutex::new(Some(record)),
            }),
        )
        .await;
    assert_eq!(refused, Err(CrossSeedRefusal::AlreadyHeld(other)));
    held.assert_nothing_added().await;
    held.rig.service.stop().await;
}

// Hard links, the first made as the source's files are taken from it.
struct TakenMeanwhile {
    service: TorrentService,
    source: JobId,
    taken: Mutex<Option<Arc<crate::torrents::store::TorrentStore>>>,
}

impl Links for TakenMeanwhile {
    fn clone_file(&self, _: &DiskFile, _: &Location) -> io::Result<Linked> {
        Ok(Linked::Unsupported)
    }

    fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked> {
        let mut taken = self.taken.lock().unwrap();
        if taken.is_none() {
            let mut live = self.service.inner.live.blocking_lock();
            *taken = live.get_mut(&self.source).unwrap().store.take();
        }
        hard_link_exclusive(source, to)
    }
}

// A source that has no files any more by the time they are placed is none:
// nothing is stored, what was placed goes, and the item waits. With the
// source as it was before, it is added.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_changes_as_its_files_are_placed_is_waited_for() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let [a, b] = content();
    let links = Arc::new(TakenMeanwhile {
        service: service.clone(),
        source: held.source,
        taken: Mutex::default(),
    });
    let ask = || {
        service.cross_seed_by(
            renamed(&a, &b, false, None),
            Mode::default(),
            Arc::clone(&links) as Arc<dyn Links>,
        )
    };
    let refused = ask().await.unwrap_err();
    assert!(
        matches!(
            refused,
            CrossSeedRefusal::NotPlaced {
                refusal: cross_place::Refusal::SourceClosed,
                ..
            }
        ),
        "{refused:?}"
    );
    assert_eq!(refused.wait(), Some(CrossSeedWait::SourceUnread));
    held.assert_nothing_added().await;
    let store = links.taken.lock().unwrap().clone();
    assert!(store.is_some());
    service
        .inner
        .live
        .lock()
        .await
        .get_mut(&held.source)
        .unwrap()
        .store = store;
    assert_eq!(ask().await.unwrap().source, held.source);
    service.stop().await;
}

// Asked for early in a start, while the stored torrents load: the torrent it
// is of is brought back for it, and it is added.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_still_to_be_restored_is_restored_for_it() {
    let held = Held::new().await;
    held.rig.service.stop().await;
    let rig = &held.rig;
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    again.hold_load(true);
    again.start_loading().await.unwrap();
    assert!(again.loading());
    let [a, b] = content();
    let added = again
        .cross_seed(renamed(&a, &b, false, None), Mode::default())
        .await
        .unwrap();
    assert_eq!(added.source, held.source);
    again.hold_load(false);
    again.loaded().await;
    again.stop().await;
}

// The same, its restore held by a store that cannot be read: nothing is
// decided of the torrent asked for, and nothing of it is left. It is added
// once the store reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_whose_restore_is_held_decides_nothing() {
    let held = Held::new().await;
    held.rig.service.stop().await;
    let rig = &held.rig;
    let rename = |from: &'static str, to: &'static str| {
        let datastore = rig.db.datastore();
        rig.db
            .run_sql_blocking(async move {
                SqlRuntime::execute(
                    datastore.write_exec(),
                    &format!("ALTER TABLE {from} RENAME TO {to}"),
                    &[] as &[SqlArg],
                )
                .await?;
                Ok(())
            })
            .unwrap();
    };
    let [a, b] = content();
    let asked = renamed(&a, &b, false, None);
    let not_yet = |tried| CrossSeedRefusal::NotRestored {
        source_job: held.source,
        held: tried,
    };
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    again.hold_load(true);
    again.start_loading().await.unwrap();

    // Its rows do not read, so it is not brought back at all.
    rename("torrent_counters", "torrent_counters_away");
    let refused = again.cross_seed(asked.clone(), Mode::default()).await;
    assert_eq!(refused, Err(not_yet(false)));
    assert!(!again.inner.live.lock().await.contains_key(&held.source));
    rename("torrent_counters_away", "torrent_counters");

    // Brought back, what it kept does not read: its restore is held.
    assert!(again.torrent(held.source).await.is_some());
    {
        let mut live = again.inner.live.lock().await;
        let source = live.get_mut(&held.source).unwrap();
        assert!(source.store.is_none());
        source.kept_at_boot = None;
    }
    rename("torrent_counters", "torrent_counters_away");
    let refused = again.cross_seed(asked.clone(), Mode::default()).await;
    assert_eq!(refused, Err(not_yet(true)));
    assert!(
        again.inner.live.lock().await[&held.source]
            .restore_held
            .is_some()
    );
    rename("torrent_counters_away", "torrent_counters");

    assert!(!held.place().exists());
    assert_eq!(rig.db.list_torrents().unwrap().len(), 1);
    let added = again.cross_seed(asked, Mode::default()).await.unwrap();
    assert_eq!(added.source, held.source);
    again.hold_load(false);
    again.loaded().await;
    again.stop().await;
}

async fn asked_for(
    service: &TorrentService,
    metainfo: Vec<u8>,
    asker: CrossSeedAsker,
) -> Result<CrossSeedOutcome, CrossSeedRefusal> {
    service
        .cross_seed_asked(metainfo, None, asker, Reached::default())
        .await
        .came
}

async fn listed(service: &TorrentService, job_id: JobId) -> Vec<(u32, String)> {
    let trackers = service.trackers(job_id).await.unwrap();
    let listed = trackers.into_iter();
    listed.map(|tracker| (tracker.tier, tracker.url)).collect()
}

// A torrent the operator asks for that is here already, and is public,
// gives the torrent here the trackers it did not list, after its own. They
// are its metainfo's to name, not the operator's: asked at public addresses
// alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_public_torrent_held_gains_the_trackers_of_one_asked_for() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let own = "http://own.invalid/announce";
    let new = "http://new.invalid/announce";
    tracked(service, held.source, own).await;

    let asked = announcing(&held_metainfo(), new);
    // A feed's adds none.
    let refused = CrossSeedRefusal::AlreadyHeld(held.source);
    assert_eq!(
        asked_for(service, asked.clone(), CrossSeedAsker::feed(1)).await,
        Err(refused.clone())
    );
    assert_eq!(listed(service, held.source).await, [(0, own.to_owned())]);

    assert_eq!(
        asked_for(service, asked.clone(), CrossSeedAsker::OPERATOR).await,
        Ok(CrossSeedOutcome::TrackersAdded {
            job_id: held.source,
            count: 1,
            left_out: 0,
        })
    );
    let both = [(0, own.to_owned()), (1, new.to_owned())];
    assert_eq!(listed(service, held.source).await, both);
    let named_by = service.inner.live.lock().await[&held.source]
        .trackers
        .iter()
        .map(|tracker| tracker.named_by)
        .collect::<Vec<_>>();
    assert_eq!(named_by, [NamedBy::Operator, NamedBy::Torrent]);

    // With nothing to gain it is refused.
    assert_eq!(
        asked_for(service, asked, CrossSeedAsker::OPERATOR).await,
        Err(refused)
    );
    assert_eq!(listed(service, held.source).await, both);
    held.assert_nothing_added().await;
    service.stop().await;
}

// A tracker of the network a torrent is not on is left out of what it gains,
// and counted, so it stays on its own. With no other to gain, nothing is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_held_stays_on_its_network_whatever_it_gains() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let hidden = "http://tracker.i2p/announce";
    let new = "http://new.invalid/announce";
    let i2p = || held.rig.db.get_torrent(held.source).unwrap().unwrap().i2p;

    let alone = announcing(&held_metainfo(), hidden);
    assert_eq!(
        asked_for(service, alone, CrossSeedAsker::OPERATOR).await,
        Ok(CrossSeedOutcome::TrackersLeftOut {
            job_id: held.source,
            left_out: 1,
        })
    );
    assert_eq!(listed(service, held.source).await, []);
    assert!(!i2p());

    // Named in an `announce-list` of two tiers, before the `info`.
    let mut both = b"d13:announce-listl".to_vec();
    for url in [hidden, new] {
        both.push(b'l');
        bstr(&mut both, url.as_bytes());
        both.push(b'e');
    }
    both.push(b'e');
    both.extend_from_slice(&held_metainfo()[1..]);
    assert_eq!(
        asked_for(service, both, CrossSeedAsker::OPERATOR).await,
        Ok(CrossSeedOutcome::TrackersAdded {
            job_id: held.source,
            count: 1,
            left_out: 1,
        })
    );
    let listed = listed(service, held.source).await;
    let urls: Vec<_> = listed.iter().map(|(_, url)| url.as_str()).collect();
    assert_eq!(urls, [new]);
    assert!(!i2p());
    service.stop().await;
}

// A private torrent here gains no tracker of another .torrent of it, whoever
// asks, and none is announced to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_torrent_held_gains_no_tracker() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let [a, b] = content();
    let (own, mut own_heard) = hearing_tracker().await;
    let (other, other_heard) = hearing_tracker().await;
    let added = service
        .cross_seed(renamed(&a, &b, true, Some(&own)), Mode::default())
        .await
        .unwrap();
    tracked(service, added.job_id, &own).await;
    heard_past(&mut own_heard, 0).await;

    let asked = renamed(&a, &b, true, Some(&other));
    for asker in [CrossSeedAsker::OPERATOR, CrossSeedAsker::feed(1)] {
        assert_eq!(
            asked_for(service, asked.clone(), asker).await,
            Err(CrossSeedRefusal::AlreadyHeld(added.job_id))
        );
    }
    assert_eq!(listed(service, added.job_id).await, [(0, own)]);
    announces_answered(service, added.job_id).await;
    service.reannounce(added.job_id).await.unwrap();
    heard_past(&mut own_heard, 1).await;
    // Its stop is the last any tracker of its would hear.
    service.stop().await;
    assert!(other_heard.borrow().is_empty());
}

// One a feed asked for is reported apart from its category, and one the
// operator did is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_a_feed_asked_for_is_reported_apart() {
    let [a, b] = content();
    let operator = CrossSeedAsker::OPERATOR;
    for (asker, reported) in [(CrossSeedAsker::feed(1), "tv.cross-seed"), (operator, "tv")] {
        let held = Held::new().await;
        let service = &held.rig.service;
        let came = asked_for(service, renamed(&a, &b, true, None), asker).await;
        let Ok(CrossSeedOutcome::Added(added)) = came else {
            panic!("{came:?}");
        };
        let view = service.torrent(added.job_id).await.unwrap();
        assert_eq!(view.category.as_deref(), Some("tv"));
        let said = crate::torrents::model::reported_category(
            view.category.map(Into::into),
            view.cross_seed.as_ref(),
        );
        assert_eq!(said.as_deref(), Some(reported));
        service.stop().await;
    }
}

mod announces;
mod controls;
mod feeds;
mod full_check;
mod in_place;
mod listed;
mod looked_up;
mod partial;
mod reader;
mod shared_files;
mod sources;
mod stored;
mod usenet;
mod waits;
