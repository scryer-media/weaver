// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use weaver_torrent::{
    AddTorrent, AddTorrentOptions, AnnounceErrorKind, ClientShape, ClientUse, CreateTorrentOptions,
    HttpClients, HttpTarget, Session, SessionOptions,
};
use weaver_tunnel::pipe::{DialError, Dialed, Dialer, Resolution, Target};

use super::{LegClients, LegKind, LegNames, LegSockets, plain_builder};
use crate::pipeline::graph::lines::Lines;

// A leg's route with no I2P that counts what it is asked to dial or look
// up, and does neither.
#[derive(Default)]
struct Counted {
    dials: AtomicUsize,
    lookups: AtomicUsize,
}

#[async_trait::async_trait]
impl Dialer for Counted {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    fn budget(&self) -> std::time::Duration {
        std::time::Duration::from_secs(30)
    }

    fn describe(&self) -> String {
        "counted".into()
    }

    async fn dial(&self, _target: &Target) -> Result<Dialed, DialError> {
        self.dials.fetch_add(1, Ordering::SeqCst);
        Err(DialError::Skipped(weaver_tunnel::Skip::NoDestination))
    }

    async fn resolve(&self, _host: &str) -> Result<Resolution, DialError> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        Err(DialError::Skipped(weaver_tunnel::Skip::NoDestination))
    }
}

// The resolver a client of the leg is built with: it counts every name it
// is asked, and answers none.
#[derive(Default)]
struct Names(Arc<AtomicUsize>);

impl reqwest::dns::Resolve for Names {
    fn resolve(&self, _name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err("counted".into()) })
    }
}

fn leg(
    route: &Arc<Counted>,
    names: &Arc<AtomicUsize>,
) -> LegClients<
    impl Fn() -> Result<reqwest::ClientBuilder, crate::torrents::leg_fault::LegFault>
    + Send
    + Sync
    + 'static,
> {
    let names = Arc::clone(names);
    LegClients::new(
        move || {
            Ok(plain_builder(&LegKind::System).dns_resolver(Arc::new(Names(Arc::clone(&names)))))
        },
        None,
        LegKind::System,
        Arc::clone(route) as Arc<dyn Dialer>,
    )
}

// A name on I2P asked of a leg with no I2P is refused for every use, with
// the refusal trackers get, before a client is built.
#[test]
fn a_leg_with_no_i2p_refuses_an_i2p_name_for_every_use() {
    let route = Arc::new(Counted::default());
    let names = Arc::new(AtomicUsize::new(0));
    let clients = leg(&route, &names);
    let torrent = weaver_torrent::core::Id20::new([1; 20]);
    for shape in [
        ClientShape::FETCH,
        ClientShape::FETCH.for_torrent(torrent),
        ClientShape::of(ClientUse::Tracker { title_case: false }),
        ClientShape::of(ClientUse::Tracker { title_case: true }),
        ClientShape::GATEWAY,
    ] {
        for host in ["seed.i2p", "SEED.I2P.", "i2p"] {
            let refused = clients
                .client(
                    Some(HttpTarget {
                        host,
                        port: 80,
                        addrs: &[],
                    }),
                    &shape,
                )
                .err()
                .unwrap_or_else(|| panic!("{host} {shape:?}"));
            assert_eq!(
                refused.downcast_ref::<weaver_torrent::network::NoI2p>(),
                Some(&weaver_torrent::network::NoI2p),
                "{host} {shape:?}"
            );
        }
    }
    assert_eq!(clients.built(), 0);
    assert_eq!(route.dials.load(Ordering::SeqCst), 0);
    assert_eq!(route.lookups.load(Ordering::SeqCst), 0);
    assert_eq!(names.load(Ordering::SeqCst), 0);
}

// A client held to a name with no checked address, on a leg with no bridge,
// never asks the host's resolver: its request fails at its own resolver,
// which answers no name.
#[tokio::test]
async fn an_unchecked_target_with_no_bridge_looks_no_name_up() {
    let route = Arc::new(Counted::default());
    let names = Arc::new(AtomicUsize::new(0));
    let clients = leg(&route, &names);
    let client = clients
        .client(
            Some(HttpTarget {
                host: "seed.test",
                port: 80,
                addrs: &[],
            }),
            &ClientShape::FETCH,
        )
        .unwrap();
    let failed = client.get("http://seed.test/").send().await.unwrap_err();
    assert!(
        format!("{failed:?}").contains("a client with no target looks no name up"),
        "{failed:?}"
    );
    assert_eq!(names.load(Ordering::SeqCst), 0);
    assert_eq!(route.dials.load(Ordering::SeqCst), 0);
}

// A torrent on I2P, its tracker and its web seed both on I2P, in a session
// on a leg with no I2P: nothing is looked up or dialled, the tracker tells
// it has no I2P to go over, and the seed's connection ends in the refusal.
#[tokio::test]
async fn an_i2p_torrent_on_a_leg_with_no_i2p_asks_no_resolver_and_dials_nothing() {
    let (lines, _guard) = Lines::capture_at("weaver_torrent", tracing::Level::DEBUG);
    let route = Arc::new(Counted::default());
    let names = Arc::new(AtomicUsize::new(0));
    let dialer = Arc::clone(&route) as Arc<dyn Dialer>;
    let sockets = Arc::new(LegSockets::new(Arc::clone(&dialer), &LegKind::System));
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new_with_opts(
        dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: None,
            disable_local_service_discovery: true,
            resolver: Some(Arc::new(LegNames(Arc::clone(&dialer)))),
            http_client: Some(Arc::new(leg(&route, &names)) as Arc<dyn HttpClients>),
            ..SessionOptions::new(sockets)
        },
    )
    .await
    .unwrap();

    let content = tempfile::tempdir().unwrap();
    let file = content.path().join("payload.bin");
    std::fs::write(&file, vec![7u8; 3 * 16 * 1024]).unwrap();
    let created = weaver_torrent::create_torrent(
        weaver_torrent::SourceReads::InOrder,
        &file,
        CreateTorrentOptions {
            format: weaver_torrent::TorrentFormat::V1,
            meta: weaver_torrent::TorrentMeta {
                trackers: vec![vec!["http://tracker.i2p/announce".into()]],
                web_seeds: vec!["http://files.i2p/payload.bin".into()],
                ..Default::default()
            },
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &weaver_torrent::spawn_utils::BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let fetched = tempfile::tempdir().unwrap();
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(created.torrent_bytes()),
            Some(AddTorrentOptions {
                output_folder: Some(fetched.path().display().to_string()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    let status = loop {
        if let Some(status) = handle.tracker_status() {
            break status;
        }
        tokio::task::yield_now().await;
    };
    let rows = status
        .subscribe()
        .wait_for(|rows| rows.iter().any(|row| row.last.is_some()))
        .await
        .unwrap()
        .clone();
    let error = rows[0].last.clone().unwrap().result.unwrap_err();
    assert_eq!(
        (error.kind, error.message().as_str()),
        (AnnounceErrorKind::NoI2p, "the route has no I2P")
    );
    while session.stats_snapshot().web_seeds.failed == 0 {
        tokio::task::yield_now().await;
    }

    let refused = lines.of("web seed connection failed:");
    assert!(
        !refused.is_empty()
            && refused
                .iter()
                .all(|line| line.ends_with("the route has no I2P")),
        "{refused:?}"
    );
    assert_eq!(
        session
            .stats_snapshot()
            .web_seeds
            .requests
            .iter()
            .sum::<u64>(),
        0
    );
    assert_eq!(route.dials.load(Ordering::SeqCst), 0);
    assert_eq!(route.lookups.load(Ordering::SeqCst), 0);
    assert_eq!(names.load(Ordering::SeqCst), 0);
    session.stop().await;
}
