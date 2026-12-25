// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::intake::{attached_seeds, names_handed_to};
use super::*;
use crate::torrents::service::cause::InvalidCause;

const ONE: &str = "http://one.invalid/files";
const TWO: &str = "https://two.invalid/files";
const THREE: &str = "ftp://three.invalid/files";

// The torrent's web seeds as the service lists them.
async fn listed(service: &TorrentService, job_id: JobId) -> Vec<String> {
    service
        .web_seeds_of(&[job_id])
        .await
        .remove(&job_id)
        .unwrap()
}

// A torrent in no session, its route down, has its web seeds added,
// removed and edited, each in its stored metainfo; its info hash is kept,
// and it starts with them once its route is up, and again after a
// restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_in_no_session_starts_with_the_web_seeds_edited_meanwhile() {
    let rig = rig(set_clock());
    rig.routes.set_down(Some("down"));
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("set", 1)))
        })
        .await
        .unwrap();
    let hash = rig.service.torrent(job_id).await.unwrap().infohash_v1;

    rig.service
        .add_web_seeds(job_id, values(&[ONE, TWO, ONE]))
        .await
        .unwrap();
    assert_eq!(listed(&rig.service, job_id).await, [ONE, TWO]);
    rig.service
        .remove_web_seeds(job_id, values(&[ONE]))
        .await
        .unwrap();
    assert_eq!(listed(&rig.service, job_id).await, [TWO]);
    rig.service
        .edit_web_seed(job_id, TWO.to_owned(), THREE.to_owned())
        .await
        .unwrap();
    assert_eq!(listed(&rig.service, job_id).await, [THREE]);
    assert!(matches!(
        rig.service
            .edit_web_seed(job_id, TWO.to_owned(), ONE.to_owned())
            .await,
        Err(ActionError::Conflict(_))
    ));
    // The same URL twice changes nothing, listed or not.
    rig.service
        .edit_web_seed(job_id, ONE.to_owned(), ONE.to_owned())
        .await
        .unwrap();
    assert_eq!(listed(&rig.service, job_id).await, [THREE]);
    assert_eq!(rig.service.torrent(job_id).await.unwrap().infohash_v1, hash);

    rig.routes.set_down(None);
    on_loopback(&rig.routes);
    rig.service.attach(job_id).await;
    assert_eq!(attached_seeds(&rig.service, job_id).await, [THREE]);
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(listed(&again, job_id).await, [THREE]);
    assert_eq!(attached_seeds(&again, job_id).await, [THREE]);
    assert_eq!(again.torrent(job_id).await.unwrap().infohash_v1, hash);
    again.stop().await;
}

// A torrent in its session has its run's web seeds changed with its list,
// and keeps them through a pause and resume and a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_torrents_web_seeds_change_in_its_run_and_are_kept() {
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("set", 2))))
        .await
        .unwrap();
    assert!(attached_seeds(&rig.service, job_id).await.is_empty());

    rig.service
        .add_web_seeds(job_id, values(&[ONE, TWO]))
        .await
        .unwrap();
    assert_eq!(attached_seeds(&rig.service, job_id).await, [ONE, TWO]);
    rig.service
        .edit_web_seed(job_id, ONE.to_owned(), THREE.to_owned())
        .await
        .unwrap();
    assert_eq!(attached_seeds(&rig.service, job_id).await, [THREE, TWO]);
    rig.service
        .remove_web_seeds(job_id, values(&[TWO]))
        .await
        .unwrap();
    assert_eq!(attached_seeds(&rig.service, job_id).await, [THREE]);
    assert_eq!(listed(&rig.service, job_id).await, [THREE]);

    rig.service.pause(job_id).await.unwrap();
    rig.service.resume(job_id).await.unwrap();
    assert_eq!(attached_seeds(&rig.service, job_id).await, [THREE]);
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(attached_seeds(&again, job_id).await, [THREE]);
    again.stop().await;
}

// A torrent the service does not hold has no web seeds to change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn web_seeds_of_a_torrent_not_held_are_not_found() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let gone = JobId(4242);
    assert!(matches!(
        rig.service.add_web_seeds(gone, values(&[ONE])).await,
        Err(ActionError::NotFound(_))
    ));
    assert!(matches!(
        rig.service.remove_web_seeds(gone, values(&[ONE])).await,
        Err(ActionError::NotFound(_))
    ));
    assert!(matches!(
        rig.service
            .edit_web_seed(gone, ONE.to_owned(), TWO.to_owned())
            .await,
        Err(ActionError::NotFound(_))
    ));
    assert!(rig.service.web_seeds_of(&[gone]).await.is_empty());
    rig.service.stop().await;
}

// A web seed named after the torrent started serves it: the torrent has no
// peer and no tracker, so each piece it verifies came from the seed. The
// seed's host is a public-looking name the route's SOCKS5 proxy double maps
// to a server on loopback that answers each byte range from the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_web_seed_added_after_the_start_serves_the_torrent() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use weaver_tunnel::test_support::proxy::ProxyServerDouble;
    use weaver_tunnel::transport::TransportKind;

    let data: Vec<u8> = (0..40_000u32).map(|at| (at % 229) as u8).collect();
    let shared = metainfo("set.bin", &[("set.bin", &data)], 16_384, false);

    // The seed server: each request's path, in the order they came, each
    // answered with the range it asks for.
    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin_addr = origin.local_addr().unwrap();
    let (paths_tx, mut paths) = tokio::sync::mpsc::unbounded_channel::<String>();
    let file = Arc::new(data.clone());
    let served = tokio::spawn(async move {
        loop {
            let (mut stream, _) = origin.accept().await.unwrap();
            let paths_tx = paths_tx.clone();
            let file = Arc::clone(&file);
            tokio::spawn(async move {
                let mut held = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
                    let Some(end) = held.array_windows::<4>().position(|end| end == b"\r\n\r\n")
                    else {
                        match stream.read(&mut buf).await {
                            Ok(read) if read > 0 => held.extend_from_slice(&buf[..read]),
                            _ => return,
                        }
                        continue;
                    };
                    let head = String::from_utf8_lossy(&held[..end]).into_owned();
                    held.drain(..end + 4);
                    let path = head
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or_default()
                        .to_owned();
                    let range = head
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("range: bytes=")
                                .map(str::to_owned)
                        })
                        .and_then(|range| {
                            let (from, to) = range.split_once('-')?;
                            Some((from.parse::<usize>().ok()?, to.parse::<usize>().ok()?))
                        });
                    let _ = paths_tx.send(path);
                    let Some((from, to)) =
                        range.filter(|(from, to)| from <= to && *to < file.len())
                    else {
                        let _ = stream
                            .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
                            .await;
                        return;
                    };
                    let body = &file[from..=to];
                    let answer = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {from}-{to}/{}\r\nContent-Length: {}\r\n\r\n",
                        file.len(),
                        body.len()
                    );
                    if stream.write_all(answer.as_bytes()).await.is_err()
                        || stream.write_all(body).await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    let proxy = ProxyServerDouble::start(
        TransportKind::Socks5,
        None,
        std::collections::HashMap::from([(("seed.example".to_owned(), 80), origin_addr)]),
    )
    .await;

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let (proxies, routes) = names_handed_to(&db, proxy.addr.port());
    let service = service_over(&db, dir.path(), routes, job_env(), set_clock());
    service.open().await.unwrap();
    let job_id = service
        .add_opened(request(AddSource::Metainfo(shared)))
        .await
        .unwrap();
    assert!(attached_seeds(&service, job_id).await.is_empty());
    assert_eq!(job_have(&service, job_id).await, 0);

    service
        .add_web_seeds(job_id, values(&["http://seed.example/set.bin"]))
        .await
        .unwrap();
    handle_of(&service, job_id)
        .await
        .wait_until_completed()
        .await
        .unwrap();
    // Each piece verified against its hash.
    assert_eq!(job_have(&service, job_id).await, 3);
    assert_eq!(paths.recv().await.unwrap(), "/set.bin");
    service.stop().await;
    served.abort();
    proxies.network.shutdown().await;
}

// A web seed URL past `MAX_ADDED_WEB_SEED_URL_BYTES` is refused whole once
// the torrent's metainfo is in, as it is before, by add and by edit: the
// refusal names the bound and nothing of the change is kept. One at the
// bound is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_web_seed_url_past_its_bound_is_refused_after_the_metadata() {
    use weaver_server_torrent_store::torrents::model::MAX_ADDED_WEB_SEED_URL_BYTES;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("bounded", 1)))
        })
        .await
        .unwrap();
    let of_length = |bytes: usize| {
        let head = "http://long.invalid/";
        format!("{head}{}", "a".repeat(bytes - head.len()))
    };
    let refused = |result: Result<(), ActionError>| match result {
        Err(ActionError::Invalid(why)) => assert_eq!(why, InvalidCause::WebSeedTooLong),
        other => panic!("not refused as invalid: {other:?}"),
    };
    let over = of_length(MAX_ADDED_WEB_SEED_URL_BYTES + 1);
    refused(
        rig.service
            .add_web_seeds(job_id, vec![ONE.to_owned(), over.clone()])
            .await,
    );
    assert!(listed(&rig.service, job_id).await.is_empty());
    rig.service
        .add_web_seeds(job_id, values(&[ONE]))
        .await
        .unwrap();
    refused(
        rig.service
            .edit_web_seed(job_id, ONE.to_owned(), over)
            .await,
    );
    assert_eq!(listed(&rig.service, job_id).await, [ONE]);
    let at = of_length(MAX_ADDED_WEB_SEED_URL_BYTES);
    rig.service
        .add_web_seeds(job_id, vec![at.clone()])
        .await
        .unwrap();
    assert_eq!(listed(&rig.service, job_id).await, [ONE.to_owned(), at]);
    rig.service.stop().await;
}

// A web seed double on loopback: each request's path, in the order they
// came, and each answered with the byte range it asks of the file `served`
// names for its path. A path it serves no file for is answered 503 with a
// `Retry-After` of an hour, so a run asks it once.
pub(super) struct SeedDouble {
    pub(super) addr: std::net::SocketAddr,
    pub(super) paths: tokio::sync::mpsc::UnboundedReceiver<String>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for SeedDouble {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) async fn seed_double(served: Vec<(&'static str, Vec<u8>)>) -> SeedDouble {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = origin.local_addr().unwrap();
    let (paths_tx, paths) = tokio::sync::mpsc::unbounded_channel::<String>();
    let served: Arc<HashMap<&'static str, Vec<u8>>> = Arc::new(served.into_iter().collect());
    let task = tokio::spawn(async move {
        loop {
            let (mut stream, _) = origin.accept().await.unwrap();
            let paths_tx = paths_tx.clone();
            let served = Arc::clone(&served);
            tokio::spawn(async move {
                let mut held = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
                    let Some(end) = held.array_windows::<4>().position(|end| end == b"\r\n\r\n")
                    else {
                        match stream.read(&mut buf).await {
                            Ok(read) if read > 0 => held.extend_from_slice(&buf[..read]),
                            _ => return,
                        }
                        continue;
                    };
                    let head = String::from_utf8_lossy(&held[..end]).into_owned();
                    held.drain(..end + 4);
                    let path = head
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or_default()
                        .to_owned();
                    let range = head
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("range: bytes=")
                                .map(str::to_owned)
                        })
                        .and_then(|range| {
                            let (from, to) = range.split_once('-')?;
                            Some((from.parse::<usize>().ok()?, to.parse::<usize>().ok()?))
                        });
                    let _ = paths_tx.send(path.clone());
                    let Some(file) = served.get(path.as_str()) else {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 3600\r\n\
                                  Content-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        return;
                    };
                    let Some((from, to)) =
                        range.filter(|(from, to)| from <= to && *to < file.len())
                    else {
                        let _ = stream
                            .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
                            .await;
                        return;
                    };
                    let body = &file[from..=to];
                    let answer = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {from}-{to}/{}\r\nContent-Length: {}\r\n\r\n",
                        file.len(),
                        body.len()
                    );
                    if stream.write_all(answer.as_bytes()).await.is_err()
                        || stream.write_all(body).await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    SeedDouble { addr, paths, task }
}

// The web seed rows of `job_id` kept as the operator's.
fn operator_rows(db: &Database, job_id: JobId) -> u64 {
    db.torrent_operator_web_seed_rows(job_id).unwrap()
}

// A web seed the operator adds after the metadata is theirs at any
// address: its session asks it on loopback, and asks it again after a
// restart, which reads it back as theirs. Removed, its row goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operators_web_seed_after_the_metadata_is_asked_on_loopback_across_a_restart() {
    let data: Vec<u8> = (0..40_000u32).map(|at| (at % 229) as u8).collect();
    let mut double = seed_double(Vec::new()).await;
    let seed = format!("http://{}/set.bin", double.addr);
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set.bin",
            &[("set.bin", &data)],
            16_384,
            false,
        ))))
        .await
        .unwrap();
    rig.service
        .add_web_seeds(job_id, vec![seed.clone()])
        .await
        .unwrap();
    assert_eq!(operator_rows(&rig.db, job_id), 1);
    assert_eq!(double.paths.recv().await.unwrap(), "/set.bin");
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(double.paths.recv().await.unwrap(), "/set.bin");
    again.remove_web_seeds(job_id, vec![seed]).await.unwrap();
    assert_eq!(operator_rows(&rig.db, job_id), 0);
    assert!(listed(&again, job_id).await.is_empty());
    again.stop().await;
}

// A web seed the torrent file names is the torrent's: on loopback it is
// never asked, and stays the torrent's when the operator edits another seed
// into it. The torrent completes from a seed the operator named, the only
// path the double hears.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_files_own_web_seed_on_loopback_is_not_asked() {
    use weaver_server_torrent_store::torrents::metainfo::with_web_seeds;
    use weaver_torrent::{WebSeed, WebSeedKind};

    let data: Vec<u8> = (0..40_000u32).map(|at| (at % 229) as u8).collect();
    let mut double = seed_double(vec![("/operator.bin", data.clone())]).await;
    let own = format!("http://{}/own.bin", double.addr);
    let operator = format!("http://{}/operator.bin", double.addr);
    let bytes = with_web_seeds(
        bytes::Bytes::from(metainfo("set.bin", &[("set.bin", &data)], 16_384, false)),
        &[WebSeed {
            url: own.clone(),
            kind: WebSeedKind::Url,
            named_by: NamedBy::Torrent,
        }],
    );
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(bytes.to_vec())))
        .await
        .unwrap();
    let passing = "http://passing.invalid/own.bin";
    rig.service
        .add_web_seeds(job_id, values(&[passing]))
        .await
        .unwrap();
    assert_eq!(operator_rows(&rig.db, job_id), 1);
    rig.service
        .edit_web_seed(job_id, passing.to_owned(), own.clone())
        .await
        .unwrap();
    assert_eq!(operator_rows(&rig.db, job_id), 0);
    rig.service
        .add_web_seeds(job_id, vec![operator.clone()])
        .await
        .unwrap();
    assert_eq!(operator_rows(&rig.db, job_id), 1);
    handle_of(&rig.service, job_id)
        .await
        .wait_until_completed()
        .await
        .unwrap();
    assert_eq!(job_have(&rig.service, job_id).await, 3);
    assert_eq!(listed(&rig.service, job_id).await, [own, operator]);
    let mut heard = Vec::new();
    while let Ok(path) = double.paths.try_recv() {
        heard.push(path);
    }
    assert!(!heard.is_empty());
    assert!(
        heard.iter().all(|path| path == "/operator.bin"),
        "{heard:?}"
    );
    rig.service.stop().await;
}

// Web seeds added as the torrent's own, as a tracker's copy with the same
// info hash adds its `url-list`, are the torrent's: listed, kept with no
// row as the operator's, and on loopback never asked, in the run they join
// nor after a restart. Only the operator's own add of that URL makes it
// theirs, and then it is asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn web_seeds_a_trackers_copy_names_are_the_torrents_across_a_restart() {
    let data: Vec<u8> = (0..40_000u32).map(|at| (at % 229) as u8).collect();
    let mut double = seed_double(vec![("/copy.bin", data.clone())]).await;
    let copy = format!("http://{}/copy.bin", double.addr);
    let public = "http://public.invalid/copy.bin".to_owned();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "copy.bin",
            &[("copy.bin", &data)],
            16_384,
            false,
        ))))
        .await
        .unwrap();
    rig.service
        .add_torrent_named_web_seeds(job_id, vec![copy.clone(), public.clone()])
        .await
        .unwrap();
    assert_eq!(operator_rows(&rig.db, job_id), 0);
    assert_eq!(
        listed(&rig.service, job_id).await,
        [copy.clone(), public.clone()]
    );
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(operator_rows(&rig.db, job_id), 0);
    assert_eq!(listed(&again, job_id).await, [copy.clone(), public.clone()]);
    assert_eq!(job_have(&again, job_id).await, 0);
    assert!(double.paths.try_recv().is_err());

    // The operator's add of a URL the torrent lists makes it theirs, where
    // it was in the list; the torrent naming it again leaves it theirs.
    again
        .add_web_seeds(job_id, vec![copy.clone()])
        .await
        .unwrap();
    assert_eq!(operator_rows(&rig.db, job_id), 1);
    assert_eq!(listed(&again, job_id).await, [copy.clone(), public.clone()]);
    again
        .add_torrent_named_web_seeds(job_id, vec![copy.clone()])
        .await
        .unwrap();
    assert_eq!(operator_rows(&rig.db, job_id), 1);
    assert_eq!(double.paths.recv().await.unwrap(), "/copy.bin");
    handle_of(&again, job_id)
        .await
        .wait_until_completed()
        .await
        .unwrap();
    again.stop().await;
}

// After the metadata, an add or edit that would take the web seeds the
// operator named past `MAX_ADDED_WEB_SEEDS` is refused whole, naming the
// bound; one that keeps them at it is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_web_seeds_past_their_count_are_refused_after_the_metadata() {
    use weaver_server_torrent_store::torrents::model::MAX_ADDED_WEB_SEEDS;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("counted", 1)))
        })
        .await
        .unwrap();
    let seed = |n: usize| format!("http://seed{n}.invalid/files");
    let full: Vec<String> = (0..MAX_ADDED_WEB_SEEDS).map(seed).collect();
    rig.service
        .add_web_seeds(job_id, full.clone())
        .await
        .unwrap();
    let refused = |result: Result<(), ActionError>| match result {
        Err(ActionError::Invalid(message)) => {
            assert!(
                message
                    .to_string()
                    .contains(&MAX_ADDED_WEB_SEEDS.to_string()),
                "{message}"
            );
        }
        other => panic!("not refused as invalid: {other:?}"),
    };
    refused(
        rig.service
            .add_web_seeds(job_id, vec![seed(MAX_ADDED_WEB_SEEDS)])
            .await,
    );
    assert_eq!(listed(&rig.service, job_id).await, full);
    rig.service
        .edit_web_seed(job_id, seed(0), seed(MAX_ADDED_WEB_SEEDS))
        .await
        .unwrap();
    assert_eq!(operator_rows(&rig.db, job_id), MAX_ADDED_WEB_SEEDS as u64);
    rig.service.stop().await;
}

// A torrent file listing more web seeds than the operator may add is
// loaded whole, and its own seeds do not count against the operator's,
// who may still add theirs up to `MAX_ADDED_WEB_SEEDS`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_listing_many_web_seeds_still_takes_the_operators() {
    use weaver_server_torrent_store::torrents::metainfo::with_web_seeds;
    use weaver_server_torrent_store::torrents::model::MAX_ADDED_WEB_SEEDS;
    use weaver_torrent::{WebSeed, WebSeedKind};

    let own: Vec<WebSeed> = (0..MAX_ADDED_WEB_SEEDS + 50)
        .map(|n| WebSeed {
            url: format!("http://own{n}.invalid/files"),
            kind: WebSeedKind::Url,
            named_by: NamedBy::Torrent,
        })
        .collect();
    let bytes = with_web_seeds(bytes::Bytes::from(plain("many", 1)), &own);
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(bytes.to_vec()))
        })
        .await
        .unwrap();
    assert_eq!(listed(&rig.service, job_id).await.len(), own.len());
    let operator: Vec<String> = (0..MAX_ADDED_WEB_SEEDS)
        .map(|n| format!("http://operator{n}.invalid/files"))
        .collect();
    rig.service.add_web_seeds(job_id, operator).await.unwrap();
    assert!(matches!(
        rig.service
            .add_web_seeds(job_id, values(&["http://one-more.invalid/files"]))
            .await,
        Err(ActionError::Invalid(_))
    ));
    assert_eq!(
        listed(&rig.service, job_id).await.len(),
        own.len() + MAX_ADDED_WEB_SEEDS
    );
    rig.service.stop().await;
}
