// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::intake::{attached_seeds, names_handed_to};
use super::*;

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
        Err(ActionError::Invalid(message)) => {
            assert!(message.contains(&MAX_ADDED_WEB_SEED_URL_BYTES.to_string()));
        }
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
