// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A magnet's metadata is fetched by one add to its route's session and run
// by a second. Its tracker hears one torrent across the two: `started` once,
// from the fetch, and no `stopped` between them unless the torrent is
// really held as it joins.

use std::sync::atomic::AtomicU64;

use super::disk_room::{NEVER, disk_env};
use super::*;
use weaver_server_disk::operations::disk::{DiskSpace, StorageCapacity, StorageRoot};

// What the disk reads free: room for anything these tests fetch.
const ROOM: u64 = 1 << 40;

// An announce a tracker heard: its event, "" for none, and its `left`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Heard {
    event: String,
    left: Option<u64>,
}

// What a tracker has heard, in the order it heard it.
type Hearing = tokio::sync::watch::Receiver<Vec<Heard>>;

// A tracker on loopback that answers every announce with `peer`, and keeps
// each announce it heard.
async fn hearing_tracker(peer: std::net::SocketAddrV4) -> (String, Hearing) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let (heard, hearing) = tokio::sync::watch::channel(Vec::new());
    let heard = Arc::new(heard);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let heard = Arc::clone(&heard);
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                while !request.array_windows::<4>().any(|end| end == b"\r\n\r\n") {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => request.extend_from_slice(&buf[..read]),
                    }
                }
                let request = String::from_utf8_lossy(&request);
                let query = request
                    .lines()
                    .next()
                    .and_then(|line| line.split(' ').nth(1))
                    .and_then(|path| path.split_once('?'))
                    .map_or_default(|(_, query)| query.to_owned());
                let field = |name: &str| {
                    query
                        .split('&')
                        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
                        .map(str::to_owned)
                };
                heard.send_modify(|heard| {
                    heard.push(Heard {
                        event: field("event").unwrap_or_default(),
                        left: field("left").and_then(|left| left.parse().ok()),
                    })
                });
                let mut body = b"d8:intervali1800e5:peers6:".to_vec();
                body.extend_from_slice(&peer.ip().octets());
                body.extend_from_slice(&peer.port().to_be_bytes());
                body.push(b'e');
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(&[head.as_bytes(), &body].concat()).await;
            });
        }
    });
    (url, hearing)
}

// The events heard, in order.
fn events(hearing: &Hearing) -> Vec<String> {
    hearing
        .borrow()
        .iter()
        .map(|heard| heard.event.clone())
        .collect()
}

// Until the tracker has heard `event`.
async fn heard_event_named(hearing: &mut Hearing, event: &str) {
    hearing
        .wait_for(|heard| heard.iter().any(|heard| heard.event == event))
        .await
        .unwrap();
}

struct TwoAdds {
    rig: Rig,
    hearing: Hearing,
    seeding: Arc<Session>,
    queue: SchedulerHandle,
    _seeds: tempfile::TempDir,
}

// A magnet of a torrent of four 16 KiB pieces, on a rig whose disks are
// read as the daemon's are, so its folder's disk is looked up once its
// metadata is in hand. Its one tracker, which the operator names, answers
// with the seeder, as does the magnet itself (`x.pe`). With `held`, the
// operator's pause of every torrent holds it from its resume.
async fn two_adds(held: bool) -> TwoAdds {
    let data: Vec<u8> = (0..65_536u32).map(|at| (at % 251) as u8).collect();
    let files = [("set/a.bin", data.as_slice())];
    let plain = metainfo("set", &files, 16_384, false);
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder(seeds.path(), &plain, &files).await;
    let std::net::SocketAddr::V4(peer) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    let (url, hearing) = hearing_tracker(peer).await;

    let read = Arc::new(AtomicU64::new(ROOM));
    let probe = move |_: &Path| {
        Ok(DiskSpace {
            total_bytes: 1 << 41,
            available_bytes: read.load(Ordering::Acquire),
        })
    };
    let roots = [0, 1, 2].map(|_| seeds.path().to_path_buf());
    let capacity = Arc::new(StorageCapacity::with_probe(roots, NEVER, Arc::new(probe)));
    for root in StorageRoot::ALL {
        capacity.wait_for_probes(root, 1);
    }
    let rig = rig_with(set_clock(), disk_env(&capacity));
    on_loopback(&rig.routes);
    let queue = queue();
    rig.service.publish_to(queue.clone());
    rig.service.open().await.unwrap();

    let hash = parse(&plain).unwrap().hashes.v1.unwrap().as_string();
    let encoded = url.replace(':', "%3A").replace('/', "%2F");
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(format!(
                "magnet:?xt=urn:btih:{hash}&tr={encoded}&x.pe={peer}"
            )))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    if held {
        let mut set = HoldSet::default();
        set.hold(Hold::manual(HoldOwner::Class(crate::torrents::CLASS)));
        queue.state().restore_holds(set);
    }
    rig.service.resume(job_id).await.unwrap();
    TwoAdds {
        rig,
        hearing,
        seeding,
        queue,
        _seeds: seeds,
    }
}

// A magnet whose metadata is fetched and whose folder's disk is looked up
// as it joins its session is one torrent to its tracker: `started` from the
// fetch, no `stopped`, and `completed` once the run has every piece, with
// nothing left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_run_after_its_fetch_announces_started_once_with_its_disk_looked_up() {
    let mut adds = two_adds(false).await;
    heard_event_named(&mut adds.hearing, "completed").await;
    assert_eq!(events(&adds.hearing), ["started", "completed"]);
    assert_eq!(adds.hearing.borrow()[1].left, Some(0));
    adds.rig.service.stop().await;
    adds.seeding.stop().await;
}

// A magnet held by the operator's pause of every torrent still fetches its
// metadata, and its run joins paused: the fetch's `started`, then its
// `stopped`, and nothing more while the hold stands. Lifted, the run starts:
// `started` again, from nothing had, then `completed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_held_as_its_run_joins_sends_stopped_and_starts_again_when_released() {
    let mut adds = two_adds(true).await;
    heard_event_named(&mut adds.hearing, "stopped").await;
    assert_eq!(events(&adds.hearing), ["started", "stopped"]);

    adds.queue.state().restore_holds(HoldSet::default());
    heard_event_named(&mut adds.hearing, "completed").await;
    assert_eq!(
        events(&adds.hearing),
        ["started", "stopped", "started", "completed"]
    );
    assert_eq!(adds.hearing.borrow()[2].left, Some(65_536));
    adds.rig.service.stop().await;
    adds.seeding.stop().await;
}
