// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::history::queries::HistoryQueries;
use crate::post_processing::settings::PostProcessingSettingsQueries;
use crate::proxies::ProxiesDnsPersistenceQueries;
use crate::proxies::ProxiesPersistenceQueries;
use crate::tags::TagsQueries;
use crate::torrents::queries::TorrentsQueries;
use crate::torrents::service::cause::{AddInvalid, NoNetworkCause};
use weaver_server_settings::categories::persistence::CategoriesPersistenceQueries;
use weaver_server_settings::categories::queries::CategoriesQueries;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_takes_the_tags_it_was_added_with_and_its_view_shows_them() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            tags: vec!["tv".to_owned(), "HD".to_owned()],
            ..request(AddSource::Metainfo(plain("set", 1)))
        })
        .await
        .unwrap();
    assert_eq!(rig.db.job_tags(job_id).unwrap(), ["HD", "tv"]);
    let before = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(before.tags, ["HD", "tv"]);
    rig.db.add_job_tags(&[job_id], ["new"]).unwrap();
    assert_eq!(
        rig.service.torrents(None).await.remove(0).tags,
        ["HD", "new", "tv"]
    );
    let after = rig.service.torrent(job_id).await.unwrap();
    let steady = super::fingerprint::ViewParts::Steady;
    let before_without = TorrentView {
        tags: after.tags.clone(),
        ..before.clone()
    };
    assert_eq!(before_without.tags, after.tags);
    assert_ne!(
        before.fingerprint(steady),
        before_without.fingerprint(steady)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_metainfo_becomes_a_job_and_its_duplicate_is_refused() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let bytes = plain("set", 1);
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(bytes.clone())))
        .await
        .unwrap();
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(stored.name, "set");
    assert_eq!(stored.source, TorrentSource::Metainfo);
    assert_eq!(
        stored.storage_dir.as_deref(),
        Some(
            rig.dir
                .path()
                .join("complete")
                .join("set")
                .to_str()
                .unwrap()
        )
    );
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(view.total_bytes, 3000);
    assert_eq!(view.files.len(), 1);
    assert_eq!(view.files[0].path, "set/a.bin");
    assert!(view.route.is_some());
    assert_eq!(
        rig.service
            .add_opened(request(AddSource::Metainfo(bytes)))
            .await,
        Err(AddError::Duplicate(job_id))
    );
    let infos = rig.service.job_infos().await;
    assert_eq!(infos.len(), 1);
    assert_eq!(infos[0].protocol, Protocol::Torrent);
}

// A file with an extension the operator does not want is left out of the
// download, its level kept as `Ignored`, and the torrent completes on the
// files it wants. One whose every file is unwanted is added with nothing
// wanted and completes at once, fetching nothing, as qBittorrent's filename
// filter leaves such a torrent finished. One named after an executable is
// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_leaves_out_unwanted_files_even_all_of_them_and_refuses_executables() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    rig.db
        .save_post_processing_settings(&PostProcessingSettings {
            unacceptable_extensions: vec!["nfo".into()],
            ..PostProcessingSettings::default()
        })
        .unwrap();
    let files: [(&str, &[u8]); 2] = [("a.bin", &[1; 128]), ("b.nfo", &[2; 64])];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set", &files, 64, false,
        ))))
        .await
        .unwrap();
    assert_eq!(
        rig.db.torrent_file_priorities(job_id).unwrap(),
        [FilePriority::Normal, FilePriority::Ignored]
    );
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(view.wanted_bytes, 128);

    // Only the wanted file's pieces come, and it completes.
    let mut published = rig.service.inner.published.subscribe();
    let whole: Vec<u8> = files.iter().flat_map(|(_, bytes)| bytes.to_vec()).collect();
    fetch_pieces(&rig.service, job_id, &whole, Some(&[0, 1]), |_| {}).await;
    published
        .wait_for(|_| {
            rig.db
                .get_torrent(job_id)
                .unwrap()
                .unwrap()
                .completed_at_ms
                .is_some()
        })
        .await
        .unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();
    assert!(view.completed_at_ms.is_some());
    assert_eq!(view.wanted_bytes, 128);

    let unwanted = metainfo("notes", &[("set/b.nfo", &[2; 10])], 64, false);
    let mut published = rig.service.inner.published.subscribe();
    let nothing_wanted = rig
        .service
        .add_opened(request(AddSource::Metainfo(unwanted)))
        .await
        .unwrap();
    assert_eq!(
        rig.db.torrent_file_priorities(nothing_wanted).unwrap(),
        [FilePriority::Ignored]
    );
    published
        .wait_for(|_| {
            rig.db
                .get_torrent(nothing_wanted)
                .unwrap()
                .unwrap()
                .completed_at_ms
                .is_some()
        })
        .await
        .unwrap();
    let view = rig.service.torrent(nothing_wanted).await.unwrap();
    assert_eq!((view.wanted_bytes, view.downloaded_bytes), (0, 0));
    let executable = metainfo("setup.exe", &[("setup.exe", &[1; 100])], 64, false);
    assert_eq!(
        rig.service
            .add_opened(request(AddSource::Metainfo(executable)))
            .await,
        Err(AddError::Refused(Refusal::Executable("setup.exe".into())))
    );
    assert_eq!(rig.db.list_torrents().unwrap().len(), 2);
    rig.service.stop().await;
}

// The magnet of `job_id`, the service's first, once its fetch has ended and
// left it held. A fetch's end rings after the hold is set; the published
// figures do not move for a torrent no publish of every torrent has placed.
async fn magnet_held(service: &TorrentService, job_id: JobId) {
    service.fetches_ended(1).await;
    let live = service.inner.live.lock().await;
    assert!(live[&job_id].held.is_some() && live[&job_id].resolving.is_none());
}

// A magnet is added whatever its route's state (libtorrent
// `session_impl::add_torrent` starts a magnet at once): on a route that is
// down it is held, as a torrent file's is, and fetches nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_added_on_a_route_that_is_down_is_held() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let hash = "0123456789abcdef0123456789abcdef01234567";
    rig.routes.set_down(Some("tunnel gone"));
    let magnet = format!("magnet:?xt=urn:btih:{hash}&tr=http%3A%2F%2F127.0.0.1%3A9%2Fannounce");
    let job_id = rig
        .service
        .add(request(AddSource::Magnet(magnet)))
        .await
        .unwrap();
    magnet_held(&rig.service, job_id).await;
    assert_eq!(rig.routes.opened.load(Ordering::SeqCst), 0);
    // A base32 hash names the same torrent as its hex form.
    let base32 = "AERUKZ4JVPG66AJDIVTYTK6N54ASGRLH";
    let magnet = format!("magnet:?xt=urn:btih:{base32}&tr=http%3A%2F%2F127.0.0.1%3A9%2Fannounce");
    assert_eq!(
        rig.service.add(request(AddSource::Magnet(magnet))).await,
        Err(AddError::Duplicate(job_id))
    );
    assert_eq!(rig.db.list_torrents().unwrap().len(), 1);
    rig.service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_fetch_refuses_a_down_route_even_on_an_open_session() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("open", 7)))
        })
        .await
        .unwrap();
    let session = session_of(&rig.service, job).await;
    rig.routes.set_down(Some("tunnel gone"));
    *rig.routes.last_naming.lock().unwrap() = None;
    let magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&tr=http%3A%2F%2Ftracker.i2p%2Fannounce";
    let id = rig
        .service
        .add(request(AddSource::Magnet(magnet.into())))
        .await
        .unwrap();
    magnet_held(&rig.service, id).await;
    assert!(matches!(
        rig.service.inner.live.lock().await[&id].held,
        Some(Held::RouteDown(_))
    ));
    assert!(rig.routes.last_naming.lock().unwrap().is_none());
    assert!(Arc::ptr_eq(&session, &session_of(&rig.service, job).await));
    rig.service.stop().await;
}

// A magnet's add is answered while its route's session is still opening: it
// does not wait on the route, and its fetch does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnets_add_is_answered_before_its_routes_session_opens() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    rig.routes.unanswered.send_replace(true);
    let mut asked = rig.routes.asked.subscribe();
    let before = *asked.borrow_and_update();

    // The route's open is held unanswered, and the add still answers.
    let hash = "0123456789abcdef0123456789abcdef01234567";
    let magnet = format!("magnet:?xt=urn:btih:{hash}&tr=http%3A%2F%2F127.0.0.1%3A9%2Fannounce");
    let job_id = rig
        .service
        .add(request(AddSource::Magnet(magnet)))
        .await
        .unwrap();
    asked.wait_for(|asked| *asked > before).await.unwrap();
    assert_eq!(rig.routes.opened.load(Ordering::SeqCst), 0);
    assert!(matches!(
        rig.service.inner.live.lock().await[&job_id].resolving,
        Some(Resolving::Fetching(_))
    ));
    rig.service.stop().await;
}

// A pause and a resume of a magnet whose metainfo is fetched, the resume
// asked while the pause waits its turn at the torrents: the pause's intent
// and the end of its fetch land together, before the resume, which finds
// the fetch ended and starts it again. The magnet ends fetching, resumed.
// The test holds the torrents while both are asked, so the pause comes
// first and the resume waits behind it.
#[tokio::test]
async fn a_resume_asked_while_a_magnets_pause_lands_leaves_it_fetching() {
    use crate::torrents::{KeptIntent, TorrentIntent};
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    rig.routes.unanswered.send_replace(true);
    let mut asked = rig.routes.asked.subscribe();
    let before = *asked.borrow_and_update();
    let hash = "1123456789abcdef0123456789abcdef01234567";
    let magnet = format!("magnet:?xt=urn:btih:{hash}&tr=http%3A%2F%2F127.0.0.1%3A9%2Fannounce");
    let job_id = rig
        .service
        .add(request(AddSource::Magnet(magnet)))
        .await
        .unwrap();
    asked.wait_for(|asked| *asked > before).await.unwrap();
    assert!(matches!(
        rig.service.inner.live.lock().await[&job_id].resolving,
        Some(Resolving::Fetching(_))
    ));

    // Both are asked while the torrents are held: on this one thread each
    // runs until it waits for them, the pause first.
    let held = rig.service.inner.live.lock().await;
    let pause = tokio::spawn({
        let service = rig.service.clone();
        async move { service.pause(job_id).await }
    });
    let resume = tokio::spawn({
        let service = rig.service.clone();
        async move { service.resume(job_id).await }
    });
    tokio::task::yield_now().await;
    drop(held);
    pause.await.unwrap().unwrap();
    resume.await.unwrap().unwrap();

    let live = rig.service.inner.live.lock().await;
    assert_eq!(
        live[&job_id].record.kept,
        KeptIntent::Intent(TorrentIntent::Resumed)
    );
    assert!(
        matches!(live[&job_id].resolving, Some(Resolving::Fetching(_))),
        "the resumed magnet does not fetch"
    );
    drop(live);
    assert_eq!(
        rig.db.get_torrent(job_id).unwrap().unwrap().kept,
        KeptIntent::Intent(TorrentIntent::Resumed)
    );
    rig.service.stop().await;
}

// A route with no DHT cannot find peers for a magnet with no trackers. The
// add says so when the route's session runs; one added before the route
// opened fails with the same words once it has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_with_no_trackers_is_turned_away_on_a_route_with_no_dht() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let bare = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";

    // No session runs on the route yet: the add answers, and the fetch
    // fails the job once the route is open.
    let mut retired = rig.service.retired();
    let before = *retired.borrow_and_update();
    let job_id = rig
        .service
        .add(request(AddSource::Magnet(bare.to_owned())))
        .await
        .unwrap();
    retired.wait_for(|retired| *retired > before).await.unwrap();
    let history = rig.db.get_job_history(job_id.0).unwrap().unwrap();
    assert_eq!(history.status, crate::jobs::model::HistoryStatus::Failed);
    assert_eq!(history.error_message.as_deref(), Some(NEEDS_DHT));

    // The route's session runs: the add is refused.
    rig.service
        .add_opened(request(AddSource::Metainfo(plain("set", 1))))
        .await
        .unwrap();
    let other = "magnet:?xt=urn:btih:89abcdef0123456789abcdef0123456789abcdef";
    assert_eq!(
        rig.service
            .add(request(AddSource::Magnet(other.to_owned())))
            .await,
        Err(AddError::NoNetwork(NoNetworkCause::NeedsDht))
    );
    rig.service.stop().await;
}

// The DHT switched off is a route with no DHT for a magnet with no trackers:
// the same refusal, also while the route's session still runs the node it
// opened with.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_with_no_trackers_is_turned_away_with_the_dht_switched_off() {
    let rig = rig(set_clock());
    unbound_leg(&rig.routes);
    rig.service.open().await.unwrap();
    // The node's bootstrap stays on loopback.
    let mut settings = rig.service.settings();
    settings.torrent.dht_bootstrap_nodes = "127.0.0.1:9".into();
    rig.service.set_settings(settings.clone()).await;
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("set", 1)))
        })
        .await
        .unwrap();
    let session = session_of(&rig.service, job_id).await;
    assert!(session.get_dht().is_some());

    settings.torrent.dht = false;
    rig.service.set_settings(settings).await;
    // Before the tick reopens the route, its session still runs a node.
    assert!(session.get_dht().is_some());
    let bare = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        rig.service
            .add(request(AddSource::Magnet(bare.to_owned())))
            .await,
        Err(AddError::NoNetwork(NoNetworkCause::NeedsDht))
    );

    // Reopened without one, the add is still refused.
    rig.service.tick().await;
    rig.service.restored().await;
    let other = "magnet:?xt=urn:btih:89abcdef0123456789abcdef0123456789abcdef";
    assert_eq!(
        rig.service
            .add(request(AddSource::Magnet(other.to_owned())))
            .await,
        Err(AddError::NoNetwork(NoNetworkCause::NeedsDht))
    );
    rig.service.stop().await;
}

const V2_ONLY: &[u8] = include_bytes!(concat!(
    std::env!("CARGO_MANIFEST_DIR"),
    "/../../../engines/weaver-torrent/resources/test/libtorrent/v2_only.torrent"
));
const V2_HYBRID: &[u8] = include_bytes!(concat!(
    std::env!("CARGO_MANIFEST_DIR"),
    "/../../../engines/weaver-torrent/resources/test/libtorrent/v2_hybrid.torrent"
));

// A v2 or hybrid torrent is one job, found by either of its hashes, whether
// it arrives as metainfo or as a magnet naming one hash.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_v2_torrent_is_added_and_found_by_either_hash() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();

    let v2_only = rig
        .service
        .add_opened(request(AddSource::Metainfo(V2_ONLY.to_vec())))
        .await
        .unwrap();
    let stored = rig.db.get_torrent(v2_only).unwrap().unwrap();
    assert_eq!(stored.infohash_v1, None);
    let v2 = Id32::new(stored.infohash_v2.unwrap()).as_string();
    let view = rig.service.torrent(v2_only).await.unwrap();
    assert_eq!(view.version, Some(TorrentVersion::V2));
    assert_eq!(view.infohash_v1, None);
    assert_eq!(view.infohash_v2.as_deref(), Some(v2.as_str()));
    assert_eq!(view.infohash, v2[..40]);
    assert_eq!(
        rig.service
            .add_opened(request(AddSource::Metainfo(V2_ONLY.to_vec())))
            .await,
        Err(AddError::Duplicate(v2_only))
    );

    let hybrid = rig
        .service
        .add_opened(request(AddSource::Metainfo(V2_HYBRID.to_vec())))
        .await
        .unwrap();
    let stored = rig.db.get_torrent(hybrid).unwrap().unwrap();
    let v1 = Id20::new(stored.infohash_v1.unwrap()).as_string();
    let v2 = Id32::new(stored.infohash_v2.unwrap()).as_string();
    let view = rig.service.torrent(hybrid).await.unwrap();
    assert_eq!(view.version, Some(TorrentVersion::Hybrid));
    assert_eq!(view.infohash, v1);
    assert!(view.magnet.contains(&format!("urn:btih:{v1}")));
    assert!(view.magnet.contains(&format!("urn:btmh:1220{v2}")));
    let tracker = "&tr=http%3A%2F%2F127.0.0.1%3A9%2Fannounce";
    for xt in [format!("urn:btih:{v1}"), format!("urn:btmh:1220{v2}")] {
        assert_eq!(
            rig.service
                .add_opened(request(AddSource::Magnet(format!(
                    "magnet:?xt={xt}{tracker}"
                ))))
                .await,
            Err(AddError::Duplicate(hybrid))
        );
    }

    // A magnet naming only a v2 hash waits for its metainfo with that hash.
    let fresh = "ab".repeat(32);
    let magnet = rig
        .service
        .add_opened(request(AddSource::Magnet(format!(
            "magnet:?xt=urn:btmh:1220{fresh}{tracker}"
        ))))
        .await
        .unwrap();
    let stored = rig.db.get_torrent(magnet).unwrap().unwrap();
    assert_eq!(stored.infohash_v1, None);
    assert_eq!(stored.infohash_v2, Some([0xab; 32]));
}

// The bytes of a query value's percent-encoding.
fn percent_decoded(value: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(value.len());
    let mut rest = value.as_bytes();
    while let Some((&byte, after)) = rest.split_first() {
        if byte == b'%' && after.len() >= 2 {
            let hex = std::str::from_utf8(&after[..2]).unwrap();
            bytes.push(u8::from_str_radix(hex, 16).unwrap());
            rest = &after[2..];
        } else {
            bytes.push(byte);
            rest = after;
        }
    }
    bytes
}

// What a gated tracker heard: each announce's info hash and what it told,
// in order.
type Heard = tokio::sync::watch::Receiver<Vec<(Vec<u8>, Told)>>;

// A tracker on loopback that answers every announce once its gate holds
// the compact peers to name: its port, the gate, and what it heard.
async fn gated_tracker() -> (u16, tokio::sync::watch::Sender<Option<Vec<u8>>>, Heard) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (gate, opened) = tokio::sync::watch::channel(None::<Vec<u8>>);
    let (heard, hearing) = tokio::sync::watch::channel(Vec::new());
    let heard = Arc::new(heard);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let heard = Arc::clone(&heard);
            let mut opened = opened.clone();
            tokio::spawn(async move {
                // A connection closed before its request is no announce.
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
                        .unwrap_or_default()
                };
                let hash = percent_decoded(field("info_hash"));
                let event = Told::of(Some(field("event")));
                heard.send_modify(|heard| heard.push((hash, event)));
                let Ok(peers) = opened
                    .wait_for(Option::is_some)
                    .await
                    .map(|peers| peers.clone())
                else {
                    return;
                };
                let peers = peers.unwrap_or_default();
                let mut body = format!("d8:intervali1800e5:peers{}:", peers.len()).into_bytes();
                body.extend_from_slice(&peers);
                body.push(b'e');
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(&[head.as_bytes(), &body].concat()).await;
            });
        }
    });
    (port, gate, hearing)
}

// A magnet fetching its metainfo from a gated tracker the operator names.
struct Fetching {
    job_id: JobId,
    gate: tokio::sync::watch::Sender<Option<Vec<u8>>>,
    heard: Heard,
}

impl Fetching {
    // Its tracker answers with `peers`; until then it answers nothing.
    fn open(&self, peers: Vec<u8>) {
        self.gate.send_replace(Some(peers));
    }

    // The events its tracker heard under the 20-byte `hash`, in order.
    fn events(&self, hash: &[u8]) -> Vec<Told> {
        self.heard
            .borrow()
            .iter()
            .filter(|(heard, _)| heard == hash)
            .map(|(_, event)| *event)
            .collect()
    }

    // The 20-byte hashes its tracker heard, each once, in order.
    fn hashes(&self) -> Vec<Vec<u8>> {
        let mut hashes: Vec<Vec<u8>> = Vec::new();
        for (hash, _) in self.heard.borrow().iter() {
            if !hashes.contains(hash) {
                hashes.push(hash.clone());
            }
        }
        hashes
    }
}

// The magnet `xt` in `category` fetching its metainfo from a gated tracker
// the operator names.
async fn fetching_by(service: &TorrentService, xt: &str, category: Option<&str>) -> Fetching {
    let (port, gate, heard) = gated_tracker().await;
    let url = format!("http://127.0.0.1:{port}/announce");
    let job_id = service
        .add_opened(AddRequest {
            paused: true,
            category: category.map(str::to_owned),
            ..request(AddSource::Magnet(format!(
                "magnet:?xt={xt}&tr=http%3A%2F%2F127.0.0.1%3A{port}%2Fannounce"
            )))
        })
        .await
        .unwrap();
    tracked(service, job_id, &url).await;
    service.resume(job_id).await.unwrap();
    Fetching {
        job_id,
        gate,
        heard,
    }
}

// Until the magnet's fetch has its tracker's answer to `started`.
async fn started_answered(service: &TorrentService, job_id: JobId) {
    let mut updates = service.updates(job_id);
    loop {
        let views = updates.next().await.torrents;
        let tracker = views.first().and_then(|view| view.trackers.first());
        if tracker.is_some_and(|tracker| tracker.status == TrackerStatus::Working) {
            return;
        }
    }
}

// The first I2P tracker changes an active magnet's network even when the
// route stays the same. Its old IP tracker hears a stop and no new start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_moved_to_i2p_releases_its_ip_fetch_before_claiming_the_hash_again() {
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let hash = [0x78; 20];
    let xt = format!("urn:btih:{}", hex::encode(hash));
    let mut add = fetching_by(&rig.service, &xt, None).await;
    add.open(Vec::new());
    started_answered(&rig.service, add.job_id).await;
    let mut published = rig.service.inner.published.subscribe();
    let hidden = "http://tracker.i2p/announce";
    rig.service
        .add_trackers(add.job_id, vec![vec![hidden.into()]])
        .await
        .unwrap();
    add.heard
        .wait_for(|heard| heard.iter().any(|(_, event)| *event == Told::Stopped))
        .await
        .unwrap();
    let fetch = loop {
        published.borrow_and_update();
        if let Some(fetch) = rig.service.inner.live.lock().await[&add.job_id]
            .fetching
            .clone()
        {
            break fetch;
        }
        published.changed().await.unwrap();
    };
    // The route has no I2P transport. Its table may keep the unavailable
    // tracker but must have no IP tracker to fall back to.
    let table = fetch.trackers.unwrap();
    assert!(
        table
            .announces()
            .iter()
            .all(|tracker| tracker.url == hidden)
    );
    rig.service.stop().await;
    assert_eq!(add.events(&hash), [Told::Started, Told::Stopped]);
}

// A peer on loopback holding the hybrid's metainfo and none of its pieces,
// and its compact address.
async fn hybrid_seeder(dir: &Path) -> (Arc<Session>, Vec<u8>) {
    let (seeding, _) = sharing(dir, V2_HYBRID, &[]).await;
    let std::net::SocketAddr::V4(peer) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    let mut compact = peer.ip().octets().to_vec();
    compact.extend_from_slice(&peer.port().to_be_bytes());
    (seeding, compact)
}

// A hybrid added once by each of its hashes, on one session or, with
// `two_routes`, each on a route of its own: whichever metadata comes
// first, the add by its v1 hash ends in history with the duplicate error,
// and the add by its v2 hash is the one torrent left, holding both hashes.
// Each add's tracker hears one `started` and one `stopped` under the hash
// the add named: the v1 add's as it ends, the v2 add's as the service
// stops.
async fn a_hybrid_added_by_each_hash_goes_on_as_its_v2_add(v2_first: bool, two_routes: bool) {
    let seeds = tempfile::tempdir().unwrap();
    let (seeding, seeder) = hybrid_seeder(seeds.path()).await;
    let hashes = parse(V2_HYBRID).unwrap().hashes;
    let (v1, v2) = (hashes.v1.unwrap(), hashes.v2.unwrap());

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    let category = two_routes.then(|| {
        rig.routes.route(TorrentScope::Category(1), 2);
        "tv"
    });
    rig.service.open().await.unwrap();
    let by_v1 = fetching_by(&rig.service, &format!("urn:btih:{}", v1.as_string()), None).await;
    let by_v2 = fetching_by(
        &rig.service,
        &format!("urn:btmh:1220{}", v2.as_string()),
        category,
    )
    .await;
    {
        let live = rig.service.inner.live.lock().await;
        let routes = (
            live[&by_v1.job_id].route.key(),
            live[&by_v2.job_id].route.key(),
        );
        assert_eq!(routes.0 != routes.1, two_routes, "{routes:?}");
    }
    let (by_v1, by_v2, v1_add, v2_add) = (by_v1.job_id, by_v2.job_id, by_v1, by_v2);
    if v2_first {
        v1_add.open(Vec::new());
        started_answered(&rig.service, by_v1).await;
        v2_add.open(seeder);
    } else {
        v1_add.open(seeder.clone());
        rig.service.fetches_ended(1).await;
        v2_add.open(seeder);
    }
    rig.service.fetches_ended(2).await;

    let history = rig.db.get_job_history(by_v1.0).unwrap().unwrap();
    assert_eq!(history.status, crate::jobs::model::HistoryStatus::Failed);
    ended_for_another(&rig, by_v1);
    let stored = rig.db.get_torrent(by_v2).unwrap().unwrap_or_else(|| {
        let ended = rig.db.get_job_history(by_v2.0).unwrap();
        panic!("the v2 add ended: {:?}", ended.map(|row| row.error_message))
    });
    assert_eq!(
        (stored.infohash_v1, stored.infohash_v2),
        (Some(v1.0), Some(v2.0))
    );
    assert!(rig.db.get_torrent(by_v1).unwrap().is_none());
    let left: Vec<JobId> = rig
        .service
        .torrents(None)
        .await
        .iter()
        .map(|view| view.job_id)
        .collect();
    assert_eq!(left, [by_v2]);
    rig.service.stop().await;
    // Each add's tracker heard `started` and `stopped` under the hash it
    // named. Under the other hash, which the add's announces take on once
    // its metadata names both, it heard nothing, or `started`, then
    // `stopped` only if that `started` was answered before the stop.
    let (v1_hash, v2_hash) = (v1.0.to_vec(), v2.0[..20].to_vec());
    for (add, own, other) in [(&v1_add, &v1_hash, &v2_hash), (&v2_add, &v2_hash, &v1_hash)] {
        assert_eq!(add.events(own), [Told::Started, Told::Stopped]);
        let grown = add.events(other);
        assert!(
            matches!(
                grown[..],
                [] | [Told::Started] | [Told::Started, Told::Stopped]
            ),
            "{grown:?}"
        );
        assert!(add.hashes().iter().all(|hash| hash == own || hash == other));
    }
    seeding.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_added_by_each_hash_goes_on_as_its_v2_add_when_its_metadata_comes_first() {
    a_hybrid_added_by_each_hash_goes_on_as_its_v2_add(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_added_by_each_hash_goes_on_as_its_v2_add_when_the_v1_metadata_comes_first() {
    a_hybrid_added_by_each_hash_goes_on_as_its_v2_add(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_added_by_each_hash_on_two_routes_goes_on_as_its_v2_add_when_its_metadata_comes_first()
 {
    a_hybrid_added_by_each_hash_goes_on_as_its_v2_add(true, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_added_by_each_hash_on_two_routes_goes_on_as_its_v2_add_when_the_v1_metadata_comes_first()
 {
    a_hybrid_added_by_each_hash_goes_on_as_its_v2_add(false, true).await;
}

// Until the next step at `hold` is there, by the receiver; it goes on once
// the sender is used or dropped.
fn held_at_next(
    hold: &crate::torrents::service::Hold,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (reaching, reached) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    hold.set(reaching, released);
    (reached, release)
}

// The magnets by the v1 and the v2 hash of the hybrid.
fn hybrid_xts() -> [String; 2] {
    let hashes = parse(V2_HYBRID).unwrap().hashes;
    [
        format!("urn:btih:{}", hashes.v1.unwrap().as_string()),
        format!("urn:btmh:1220{}", hashes.v2.unwrap().as_string()),
    ]
}

// The add of the hybrid by its v1 hash ended in history as a duplicate, and
// its add by the v2 hash is the one torrent left, holding both hashes. Once
// the service has stopped, the v2 add's tracker heard one `started` and one
// `stopped` under the hash that add named, and under the other, which its
// announces take on with its metadata, at most the same. The v1 add's heard
// that hash alone: one `started` and one `stopped`, or nothing of an add that
// ended before it claimed its hash, `v1_announced` unset.
async fn left_as_the_v2_add(rig: &Rig, by_v1: &Fetching, by_v2: &Fetching, v1_announced: bool) {
    let hashes = parse(V2_HYBRID).unwrap().hashes;
    let (v1, v2) = (hashes.v1.unwrap(), hashes.v2.unwrap());
    let history = in_history(rig, by_v1.job_id).await;
    assert_eq!(history.status, crate::jobs::model::HistoryStatus::Failed);
    ended_for_another(rig, by_v1.job_id);
    let stored = rig
        .db
        .get_torrent(by_v2.job_id)
        .unwrap()
        .unwrap_or_else(|| {
            let ended = rig.db.get_job_history(by_v2.job_id.0).unwrap();
            panic!("the v2 add ended: {:?}", ended.map(|row| row.error_message))
        });
    assert_eq!(
        (stored.infohash_v1, stored.infohash_v2),
        (Some(v1.0), Some(v2.0))
    );
    assert!(rig.db.get_torrent(by_v1.job_id).unwrap().is_none());
    let views = rig.service.torrents(None).await;
    let left: Vec<JobId> = views.iter().map(|view| view.job_id).collect();
    assert_eq!(left, [by_v2.job_id]);
    rig.service.stop().await;

    let (v1_hash, v2_hash) = (v1.0.to_vec(), v2.0[..20].to_vec());
    assert_eq!(by_v2.events(&v2_hash), [Told::Started, Told::Stopped]);
    let grown = by_v2.events(&v1_hash);
    assert!(
        [Told::Started, Told::Stopped].starts_with(&grown),
        "{grown:?}"
    );
    if v1_announced {
        assert_eq!(by_v1.events(&v1_hash), [Told::Started, Told::Stopped]);
        assert_eq!(by_v1.hashes(), [v1_hash]);
    } else {
        assert!(by_v1.hashes().is_empty());
    }
}

// A hybrid added once by each of its hashes on one session, the metadata of
// the first add in before the second claims its hash there: the add by the
// v2 hash goes on, and the other ends as a duplicate.
async fn a_hybrid_whose_other_add_has_not_claimed_goes_on_as_its_v2_add(v2_first: bool) {
    let seeds = tempfile::tempdir().unwrap();
    let (seeding, seeder) = hybrid_seeder(seeds.path()).await;
    let xts = hybrid_xts();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let first = fetching_by(&rig.service, &xts[usize::from(v2_first)], None).await;
    let mut heard = first.heard.clone();
    heard.wait_for(|heard| !heard.is_empty()).await.unwrap();
    let (claiming, claim) = held_at_next(&rig.service.inner.holds.resolve_claim);
    let second = fetching_by(&rig.service, &xts[usize::from(!v2_first)], None).await;
    claiming.await.unwrap();

    first.open(seeder.clone());
    second.open(seeder);
    let (by_v1, by_v2) = if v2_first {
        (&second, &first)
    } else {
        (&first, &second)
    };
    in_history(&rig, by_v1.job_id).await;
    // Dropped where it waited when it is the one that ended.
    let _ = claim.send(());
    rig.service
        .fetches_ended(if v2_first { 1 } else { 2 })
        .await;
    left_as_the_v2_add(&rig, by_v1, by_v2, !v2_first).await;
    seeding.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrids_v2_add_goes_on_when_the_v1_metadata_comes_before_its_claim() {
    a_hybrid_whose_other_add_has_not_claimed_goes_on_as_its_v2_add(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrids_v2_add_goes_on_when_its_metadata_comes_before_the_v1_claim() {
    a_hybrid_whose_other_add_has_not_claimed_goes_on_as_its_v2_add(true).await;
}

// The add by the v2 hash stored once the add by the v1 hash has passed its
// duplicate check and before it writes its metainfo: that write is refused,
// the v1 add ends as a duplicate, and the v2 add, which waited for its claim,
// goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrids_v2_add_stored_before_the_v1_metainfo_is_written_goes_on() {
    let seeds = tempfile::tempdir().unwrap();
    let (seeding, seeder) = hybrid_seeder(seeds.path()).await;
    let xts = hybrid_xts();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let (writing, write) = held_at_next(&rig.service.inner.holds.claimed);
    let by_v1 = fetching_by(&rig.service, &xts[0], None).await;
    by_v1.open(seeder.clone());
    writing.await.unwrap();
    let by_v2 = fetching_by(&rig.service, &xts[1], None).await;
    by_v2.open(seeder);
    write.send(()).unwrap();
    rig.service.fetches_ended(2).await;
    left_as_the_v2_add(&rig, &by_v1, &by_v2, true).await;
    seeding.stop().await;
}

// The other order: the add by the v1 hash stored once the add by the v2 hash
// has passed its duplicate check. Its session ends it, and it is on its way
// to history as the v2 add's write is refused: the v2 add waits for it to
// leave, then writes its metainfo.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrids_v2_add_goes_on_when_the_v1_add_is_stored_before_its_metainfo_is_written() {
    let seeds = tempfile::tempdir().unwrap();
    let (seeding, seeder) = hybrid_seeder(seeds.path()).await;
    let xts = hybrid_xts();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let (writing, write) = held_at_next(&rig.service.inner.holds.claimed);
    let by_v2 = fetching_by(&rig.service, &xts[1], None).await;
    by_v2.open(seeder);
    writing.await.unwrap();
    let (failing, fail) = held_at_next(&rig.service.inner.holds.fail);
    let by_v1 = fetching_by(&rig.service, &xts[0], None).await;
    failing.await.unwrap();
    write.send(()).unwrap();
    // An edit, which changes nothing, waits for the v2 add's metadata step:
    // it is taken once the refused write has let that go.
    rig.service.set_forced(by_v2.job_id, false).await.unwrap();
    assert!(rig.db.get_torrent(by_v1.job_id).unwrap().is_some());
    fail.send(()).unwrap();
    rig.service.fetches_ended(2).await;
    left_as_the_v2_add(&rig, &by_v1, &by_v2, false).await;
    seeding.stop().await;
}

// A magnet of a torrent its session holds and the service does not know
// fails as a duplicate, not for a metainfo that never came.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_its_session_already_has_fails_as_a_duplicate() {
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("set", 1))))
        .await
        .unwrap();
    let session = session_of(&rig.service, job_id).await;
    let bytes = plain("elsewhere", 1);
    let hash = parse(&bytes).unwrap().hashes.v1.unwrap();
    session
        .add_torrent(
            weaver_torrent::AddTorrent::from_bytes(bytes),
            Some(weaver_torrent::AddTorrentOptions {
                paused: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    let magnet = fetching_by(
        &rig.service,
        &format!("urn:btih:{}", hash.as_string()),
        None,
    )
    .await;
    in_history(&rig, magnet.job_id).await;
    ended_for_another(&rig, magnet.job_id);
    assert!(magnet.hashes().is_empty());
    rig.service.stop().await;
}

// The torrent `job_id` failed because another add of it goes on, whichever of
// the service and its session found that first.
fn ended_for_another(rig: &Rig, job_id: JobId) {
    use weaver_torrent::{AddEnded, AddFault};
    let failed = locked(&rig.service.inner.holds.seams.failed);
    let causes: Vec<_> = failed
        .iter()
        .filter(|(failed, _)| *failed == job_id)
        .map(|(_, cause)| cause)
        .collect();
    assert!(
        matches!(
            causes[..],
            [FailCause::AddedTwice
                | FailCause::Refused(AddError::EndedFor(_))
                | FailCause::Session(AddFault::Ended(AddEnded::Duplicate))]
        ),
        "{causes:?}"
    );
}

// The finished job `job_id` ended in, once it is in history.
async fn in_history(rig: &Rig, job_id: JobId) -> crate::history::JobHistoryRow {
    let mut retired = rig.service.retired();
    loop {
        retired.borrow_and_update();
        if let Some(row) = rig.db.get_job_history(job_id.0).unwrap() {
            return row;
        }
        retired.changed().await.unwrap();
    }
}

// A hybrid added once by each of its hashes, each on a route of its own,
// the session of one still opening as the other's metadata comes in: the
// add by its v1 hash ends in history with the duplicate error, and the add
// by its v2 hash is the one torrent left, holding both hashes.
async fn a_hybrid_whose_other_session_is_opening_goes_on_as_its_v2_add(v2_first: bool) {
    let seeds = tempfile::tempdir().unwrap();
    let (seeding, seeder) = hybrid_seeder(seeds.path()).await;
    let hashes = parse(V2_HYBRID).unwrap().hashes;
    let (v1, v2) = (hashes.v1.unwrap(), hashes.v2.unwrap());
    let xts = [
        format!("urn:btih:{}", v1.as_string()),
        format!("urn:btmh:1220{}", v2.as_string()),
    ];

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.routes.route(TorrentScope::Category(1), 2);
    rig.service.open().await.unwrap();
    // The first add has its session, and its tracker has its `started`.
    let first = fetching_by(&rig.service, &xts[usize::from(v2_first)], None).await;
    let mut heard = first.heard.clone();
    heard.wait_for(|heard| !heard.is_empty()).await.unwrap();
    // The route of the second does not answer: its session is opening.
    rig.routes.unanswered.send_replace(true);
    let mut asked = rig.routes.asked.subscribe();
    let before = *asked.borrow_and_update();
    let second = fetching_by(&rig.service, &xts[usize::from(!v2_first)], Some("tv")).await;
    asked.wait_for(|asked| *asked > before).await.unwrap();

    first.open(seeder.clone());
    let (by_v1, by_v2) = if v2_first {
        (&second, &first)
    } else {
        (&first, &second)
    };
    let history = in_history(&rig, by_v1.job_id).await;
    assert_eq!(history.status, crate::jobs::model::HistoryStatus::Failed);
    ended_for_another(&rig, by_v1.job_id);
    assert_eq!(
        rig.db
            .get_job_history(by_v2.job_id.0)
            .unwrap()
            .map(|row| row.error_message),
        None
    );
    // The route answers: only the add by the v2 hash is left to use it.
    rig.routes.unanswered.send_replace(false);
    second.open(seeder);
    rig.service
        .fetches_ended(if v2_first { 1 } else { 2 })
        .await;
    let stored = rig.db.get_torrent(by_v2.job_id).unwrap().unwrap();
    assert_eq!(
        (stored.infohash_v1, stored.infohash_v2),
        (Some(v1.0), Some(v2.0))
    );
    assert!(rig.db.get_torrent(by_v1.job_id).unwrap().is_none());
    let left: Vec<JobId> = rig
        .service
        .torrents(None)
        .await
        .iter()
        .map(|view| view.job_id)
        .collect();
    assert_eq!(left, [by_v2.job_id]);
    rig.service.stop().await;
    // An add dropped before its session opened never told its tracker.
    if v2_first {
        assert!(by_v1.hashes().is_empty());
    }
    seeding.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrids_v1_add_ends_for_a_v2_add_whose_session_is_still_opening() {
    a_hybrid_whose_other_session_is_opening_goes_on_as_its_v2_add(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrids_v2_add_ends_a_v1_add_whose_session_is_still_opening() {
    a_hybrid_whose_other_session_is_opening_goes_on_as_its_v2_add(true).await;
}

// A paused magnet by the v1 hash `hex`, and those hashes.
async fn paused_magnet(
    service: &TorrentService,
    hex: &str,
) -> (JobId, weaver_torrent::core::InfoHashes) {
    let job_id = service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(format!("magnet:?xt=urn:btih:{hex}")))
        })
        .await
        .unwrap();
    let hashes = weaver_torrent::core::InfoHashes {
        v1: Some(hex.parse().unwrap()),
        v2: None,
    };
    (job_id, hashes)
}

// The ended add's row still stored, out of the live torrents and never
// on its way to history, as a lost history write leaves it: nothing more
// comes of it in this run, and the add that goes on does not wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_add_whose_row_stays_stored_is_not_waited_for() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (ended, hashes) = paused_magnet(&rig.service, &"a1".repeat(20)).await;
    let (going_on, _) = paused_magnet(&rig.service, &"a2".repeat(20)).await;
    rig.service.inner.live.lock().await.remove(&ended);

    rig.service.ended_as_duplicate(going_on, hashes).await;
    assert!(rig.db.get_torrent(ended).unwrap().is_some());
    rig.service.stop().await;
}

// The ended add being removed when the add that goes on finds it: failed
// as a duplicate, which its removal keeps. A removal whose mark is then
// refused fails it with that error, and the wait ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_add_whose_removal_is_refused_fails_as_a_duplicate() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (ended, hashes) = paused_magnet(&rig.service, &"a3".repeat(20)).await;
    let (going_on, _) = paused_magnet(&rig.service, &"a4".repeat(20)).await;

    let (marking, at_mark) = tokio::sync::oneshot::channel();
    let (let_mark, mark_released) = tokio::sync::oneshot::channel();
    rig.service.inner.holds.mark.set(marking, mark_released);
    let removing = tokio::spawn({
        let service = rig.service.clone();
        async move { service.remove(ended, false).await }
    });
    at_mark.await.unwrap();
    let waiting = tokio::spawn({
        let service = rig.service.clone();
        async move { service.ended_as_duplicate(going_on, hashes).await }
    });
    // Until the add that goes on has failed it, which its removal keeps.
    while rig.service.inner.live.lock().await[&ended]
        .failed_removing
        .is_none()
    {
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        rig.service.inner.live.lock().await[&ended].failed_removing,
        Some(FailCause::AddedTwice)
    ));
    assert!(!waiting.is_finished());

    *crate::torrents::persistence::MARK_REFUSED.lock().unwrap() =
        Some(crate::torrents::persistence::MarkRefusal::Failed);
    let_mark.send(()).unwrap();
    let removed = removing.await.unwrap();
    *crate::torrents::persistence::MARK_REFUSED.lock().unwrap() = None;
    assert!(removed.is_err());
    waiting.await.unwrap();

    let history = rig.db.get_job_history(ended.0).unwrap().unwrap();
    assert_eq!(history.status, crate::jobs::model::HistoryStatus::Failed);
    ended_for_another(&rig, ended);
    assert!(rig.db.get_torrent(ended).unwrap().is_none());
    rig.service.stop().await;
}

// The ended add's failure dropped by its caller after its torrent left the
// live ones and before its job reached the finished jobs: the job is no
// longer on its way, `retired` rings, and the add that goes on, waiting
// for it, ends its wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_add_whose_failure_is_dropped_on_its_way_is_not_waited_for() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (ended, hashes) = paused_magnet(&rig.service, &"a5".repeat(20)).await;
    let (going_on, _) = paused_magnet(&rig.service, &"a6".repeat(20)).await;

    let (failing, at_fail) = tokio::sync::oneshot::channel();
    let (_let_fail, fail_released) = tokio::sync::oneshot::channel::<()>();
    rig.service.inner.holds.fail.set(failing, fail_released);
    let failure = tokio::spawn({
        let service = rig.service.clone();
        async move { service.fail(ended, "cut short".into()).await }
    });
    at_fail.await.unwrap();
    let mut retired = rig.service.retired();
    retired.borrow_and_update();
    let waiting = tokio::spawn({
        let service = rig.service.clone();
        async move { service.ended_as_duplicate(going_on, hashes).await }
    });

    failure.abort();
    assert!(failure.await.unwrap_err().is_cancelled());
    retired.changed().await.unwrap();
    waiting.await.unwrap();
    // Never retired: its row stays stored, and nothing more comes of it.
    assert!(rig.db.get_torrent(ended).unwrap().is_some());
    rig.service.stop().await;
}

// The metainfo's own word on who made it, when, and why stays with the
// torrent; a torrent without it says nothing.
#[test]
fn a_metainfo_says_who_made_it_and_when() {
    let bare = plain("set", 1);
    let mut said = b"d".to_vec();
    bstr(&mut said, b"comment");
    bstr(&mut said, b"  a note ");
    bstr(&mut said, b"created by");
    bstr(&mut said, b"maker 1.0");
    bstr(&mut said, b"creation date");
    bint(&mut said, 1_600_000_000);
    said.extend_from_slice(&bare[1..]);
    let about = parse(&said).unwrap().about;
    assert_eq!(
        (about.created_by, about.created_at_ms, about.comment),
        (
            Some("maker 1.0".to_owned()),
            Some(1_600_000_000_000),
            Some("a note".to_owned()),
        )
    );
    let about = parse(&bare).unwrap().about;
    assert_eq!(
        (about.created_by, about.created_at_ms, about.comment),
        (None, None, None)
    );
}

// Two torrents with one name each get a directory of their own, made when
// they are added.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn torrents_with_one_name_get_their_own_directories() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let mut dirs = Vec::new();
    for seed in [1, 2] {
        let job_id = rig
            .service
            .add_opened(request(AddSource::Metainfo(plain("set", seed))))
            .await
            .unwrap();
        let dir = rig
            .db
            .get_torrent(job_id)
            .unwrap()
            .unwrap()
            .storage_dir
            .unwrap();
        assert!(Path::new(&dir).is_dir());
        dirs.push(dir);
    }
    assert_eq!(
        dirs[0],
        rig.dir
            .path()
            .join("complete")
            .join("set")
            .to_str()
            .unwrap()
    );
    assert_ne!(dirs[0], dirs[1]);
}

// A magnet's trackers are announced to while its metainfo is fetched, and
// its rows say so: updating while the announce waits, working once the
// tracker answers, with the next announce due at the tracker's interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnets_trackers_read_as_announced_while_its_metainfo_is_fetched() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = format!("http://127.0.0.1:{port}/announce");
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = fetching_from(&rig.service, &"fe".repeat(20), port).await;
    // A fetch's table is followed like a run's: its tracker's answers move
    // the torrent's row, which wakes its follower.
    let mut updates = rig.service.updates(job_id);

    let mut started = heard_announce(&listener).await;
    let updating = loop {
        let views = updates.next().await.torrents;
        if views[0].trackers[0].updating {
            break views[0].clone();
        }
    };
    assert_eq!(updating.state, TorrentState::FetchingMetadata);
    assert_eq!(updating.trackers[0].url, url);

    let body = b"d8:completei3e10:incompletei5e8:intervali1800e5:peers0:e";
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    started
        .write_all(&[head.as_bytes(), body].concat())
        .await
        .unwrap();
    let working = loop {
        let views = updates.next().await.torrents;
        if views[0].trackers[0].status == TrackerStatus::Working {
            break views[0].clone();
        }
    };
    assert_eq!(working.state, TorrentState::FetchingMetadata);
    let tracker = &working.trackers[0];
    assert!(!tracker.updating);
    assert_eq!((tracker.seeders, tracker.leechers), (Some(3), Some(5)));
    let at = tracker.last_announce_ms.unwrap();
    assert_eq!(tracker.next_announce_ms, Some(at + 1_800_000));
    // Gone, the tracker refuses the stopped announce at once.
    drop(listener);
    rig.service.stop().await;
}

// A magnet's fetch announces `started`, held unanswered until its row reads
// updating, then answered: the tracker is owed `stopped`.
async fn started_and_answered(
    listener: &tokio::net::TcpListener,
    updates: &mut updates::TorrentUpdates,
) {
    let (stream, event) = heard_event(listener).await;
    assert_eq!(event, Told::Started);
    while !updates.next().await.torrents[0].trackers[0].updating {}
    answer_no_peers(stream).await;
    loop {
        let views = updates.next().await.torrents;
        let tracker = &views[0].trackers[0];
        if !tracker.updating && tracker.status == TrackerStatus::Working {
            break;
        }
    }
}

// A magnet paused while its metainfo is fetched stops at its tracker, once,
// and fetches again when resumed; removed while fetching, it stops again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_paused_or_removed_while_its_metainfo_is_fetched_stops_at_its_tracker() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = fetching_from(&rig.service, &"fd".repeat(20), port).await;
    let mut updates = rig.service.updates(job_id);

    started_and_answered(&listener, &mut updates).await;
    let table = rig.service.inner.live.lock().await[&job_id]
        .fetching
        .clone();

    rig.service.pause(job_id).await.unwrap();
    let (stream, event) = heard_event(&listener).await;
    assert_eq!(event, Told::Stopped);
    answer_no_peers(stream).await;
    // The ended fetch's table, given late, is not the paused magnet's.
    assert!(table.is_some());
    rig.service.fetching(job_id, table).await;
    assert!(
        rig.service.inner.live.lock().await[&job_id]
            .fetching
            .is_none()
    );
    // Paused, the magnet shows no fetch's table, so the rows read from here
    // on are the next fetch's.
    while updates.next().await.torrents[0].trackers[0].status != TrackerStatus::NotContacted {}

    rig.service.resume(job_id).await.unwrap();
    started_and_answered(&listener, &mut updates).await;

    rig.service.remove(job_id, false).await.unwrap();
    let (stream, event) = heard_event(&listener).await;
    assert_eq!(event, Told::Stopped);
    answer_no_peers(stream).await;
    rig.service.stop().await;
}

// A magnet claims its directory only once its metainfo is in hand: paused
// and then removed while it is fetched, it leaves no directory behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_removed_before_its_metainfo_leaves_no_directory() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let complete = rig.dir.path().join("complete");
    let left = || {
        std::fs::read_dir(&complete)
            .map(|entries| entries.count())
            .unwrap_or(0)
    };
    let job_id = fetching_from(&rig.service, &"fc".repeat(20), port).await;
    let mut updates = rig.service.updates(job_id);
    started_and_answered(&listener, &mut updates).await;
    assert_eq!(left(), 0);

    rig.service.pause(job_id).await.unwrap();
    let (stream, event) = heard_event(&listener).await;
    assert_eq!(event, Told::Stopped);
    answer_no_peers(stream).await;
    rig.service.remove(job_id, false).await.unwrap();
    assert!(rig.service.torrent(job_id).await.is_none());
    assert_eq!(left(), 0);
    rig.service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webrtc_rule_edit_restarts_only_a_changed_fetch_on_the_same_route() {
    use crate::settings::repository::SettingsRepositoryQueries;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let mut settings = rig.service.settings();
    settings.torrent.webrtc = true;
    settings.torrent.stun_server.clear();
    rig.service.set_settings(settings).await;
    rig.service.inner.sessions.settled().await;
    let job = fetching_from(
        &rig.service,
        &"fb".repeat(20),
        listener.local_addr().unwrap().port(),
    )
    .await;
    let mut updates = rig.service.updates(job);
    started_and_answered(&listener, &mut updates).await;
    let attempts = || {
        crate::torrents::service::locked(&rig.service.inner.holds.seams.resolve_tiers)
            .iter()
            .filter(|(id, _)| *id == job)
            .count()
    };
    let mut rule = rig
        .db
        .insert_tracker_rule(
            &TrackerRule {
                name: "local".into(),
                host_patterns: vec!["127.0.0.1".into()],
                webrtc: Some(false),
                ..Default::default()
            },
            EPOCH_MS,
        )
        .unwrap();
    for value in [Some(false), None] {
        rule.webrtc = value;
        rig.db.update_tracker_rule(&rule, EPOCH_MS).unwrap();
        let before = attempts();
        rig.service.reload_tracker_rules().await.unwrap();
        rig.service.follow_routes().await;
        assert_eq!(attempts(), before + 1);
        let mut events = Vec::new();
        for _ in 0..2 {
            let (stream, event) = heard_event(&listener).await;
            events.push(event);
            answer_no_peers(stream).await;
        }
        events.sort();
        assert_eq!(events, [Told::Started, Told::Stopped]);
        while !updates.next().await.torrents[0]
            .trackers
            .iter()
            .any(|t| t.status == TrackerStatus::Working && !t.updating)
        {}
        rig.service.follow_routes().await;
        assert_eq!(attempts(), before + 1);
    }
    drop(listener);
    rig.service.stop().await;
}

// A batch edit may hold a magnet's turn when a settings change retires
// its session. The fetch must be cancelled before the session goes away,
// or the end of the session fails a still-wanted magnet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outdated_session_never_strands_a_fetch_under_an_intent_write() {
    use super::magnet_metadata::{edits_waiting, waits_so_far};
    use crate::torrents::metrics::FetchOutcome;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let job = fetching_from(&rig.service, &"ab".repeat(20), port).await;
    let mut updates = rig.service.updates(job);
    started_and_answered(&listener, &mut updates).await;

    let mut settings = rig.service.settings();
    settings.torrent.webrtc = true;
    settings.torrent.stun_server.clear();
    rig.service.set_settings(settings).await;
    rig.service.inner.sessions.settled().await;
    let key = rig.routes.plan(TorrentScope::Default).key;
    assert!(rig.service.inner.sessions.outdated().await.contains(&key));

    let (reached, at) = tokio::sync::oneshot::channel();
    let (go_on, released) = tokio::sync::oneshot::channel();
    rig.service.inner.holds.intents.set(reached, released);
    let service = rig.service.clone();
    let pause = tokio::spawn(async move { service.pause(job).await });
    at.await.unwrap();
    let waits = waits_so_far(&rig.service);
    let pass = rig.service.follow_routes();
    tokio::pin!(pass);
    let finished = tokio::select! {
        () = &mut pass => true,
        () = edits_waiting(&rig.service, waits + 1) => false,
    };
    assert!(
        rig.service
            .inner
            .sessions
            .running()
            .await
            .contains_key(&key)
            || rig
                .service
                .metrics()
                .fetches
                .contains(&(FetchOutcome::Cancelled, 1)),
        "a settings change closed the session under an active magnet"
    );
    go_on.send(()).unwrap();
    pause.await.unwrap().unwrap();
    if !finished {
        pass.await;
    }

    let (stream, event) = heard_event(&listener).await;
    assert_eq!(event, Told::Stopped);
    answer_no_peers(stream).await;
    rig.service.follow_routes().await;
    rig.service.resume(job).await.unwrap();
    started_and_answered(&listener, &mut updates).await;
    drop(listener);
    rig.service.stop().await;
}

// A magnet whose route changes while its metainfo is fetched ends that
// fetch, which its old session lets go with `stopped`, and fetches again on
// the new route's session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_fetching_when_its_route_changes_fetches_again_on_the_new_route() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = fetching_from(&rig.service, &"fc".repeat(20), port).await;
    let mut updates = rig.service.updates(job_id);
    started_and_answered(&listener, &mut updates).await;
    let old = rig.service.inner.live.lock().await[&job_id]
        .route
        .key()
        .cloned()
        .unwrap();

    rig.routes.route(TorrentScope::Default, 2);
    let new = rig.routes.plan(TorrentScope::Default).key;
    assert_ne!(old, new);
    rig.service.follow_routes().await;

    // The old fetch's `stopped` and the new one's `started`, in either order.
    let mut events = Vec::new();
    for _ in 0..2 {
        let (stream, event) = heard_event(&listener).await;
        events.push(event);
        answer_no_peers(stream).await;
    }
    events.sort();
    assert_eq!(events, [Told::Started, Told::Stopped]);
    let live = rig.service.inner.live.lock().await;
    assert_eq!(live[&job_id].route.key(), Some(&new));
    assert!(matches!(
        live[&job_id].resolving,
        Some(Resolving::Fetching(_))
    ));
    drop(live);
    let running = rig.service.inner.sessions.running().await;
    assert!(running.contains_key(&new), "{:?}", running.keys());
    // Gone, the tracker refuses the stopped announce at once.
    drop(listener);
    rig.service.stop().await;
}

// A magnet added paused fetches nothing and announces nothing until it is
// resumed; resumed, its fetch announces `started` once, and removed, it
// stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_added_paused_announces_only_once_resumed() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(format!(
                "magnet:?xt=urn:btih:{}&tr=http%3A%2F%2F127.0.0.1%3A{port}%2Fannounce",
                "fe".repeat(20)
            )))
        })
        .await
        .unwrap();
    // The add started no fetch: the magnet waits for its resume.
    assert!(matches!(
        rig.service.inner.live.lock().await[&job_id].resolving,
        Some(Resolving::Paused)
    ));
    tracked(
        &rig.service,
        job_id,
        &format!("http://127.0.0.1:{port}/announce"),
    )
    .await;
    let mut updates = rig.service.updates(job_id);

    rig.service.resume(job_id).await.unwrap();
    started_and_answered(&listener, &mut updates).await;

    // The next announce the tracker hears is the remove's `stopped`: one
    // fetch, one presence.
    rig.service.remove(job_id, false).await.unwrap();
    let (stream, event) = heard_event(&listener).await;
    assert_eq!(event, Told::Stopped);
    answer_no_peers(stream).await;
    rig.service.stop().await;
}

// The magnet added, the `fetch`th whose fetch ends on `service`, and the
// figures published for it once its metainfo is in hand. A fetch's end
// publishes only the torrents already in the figures; a new one joins them
// at the next publish of every torrent, the tick's, which this rig's clock
// never makes, so the test makes it. A magnet retired, as a failed fetch
// retires it, fails.
async fn resolved_magnet(
    service: &TorrentService,
    magnet: String,
    fetch: u64,
) -> (JobId, TorrentSeries) {
    let retired = *service.retired().borrow();
    let job_id = service
        .add(request(AddSource::Magnet(magnet)))
        .await
        .unwrap();
    service.fetches_ended(fetch).await;
    assert_eq!(
        *service.retired().borrow(),
        retired,
        "the magnet was retired: {:?}",
        service
            .inner
            .db
            .get_job_history(job_id.0)
            .unwrap()
            .map(|job| job.error_message)
    );
    service.publish().await;
    let published = service.inner.published.borrow();
    let torrent = published.job(job_id).unwrap().torrent;
    assert_ne!(torrent.total_bytes, 0, "the metainfo is in hand");
    (job_id, TorrentSeries::clone(torrent))
}

// A magnet of `metainfo` naming the seeder at `peer` as its one source:
// no trackers, and `more` after its peer.
fn magnet_of_peer(metainfo: &[u8], peer: std::net::SocketAddr, more: &str) -> String {
    let hash = parse(metainfo).unwrap().hashes.v1.unwrap().as_string();
    format!("magnet:?xt=urn:btih:{hash}&x.pe={peer}{more}")
}

// A magnet with no trackers that names its peers (`x.pe`) finds them on a
// route with no DHT: its fetch is not failed for the DHT it does not need,
// and, once the route's session runs, neither is its add.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_that_names_its_peers_needs_no_dht() {
    let data: Vec<u8> = (0..40_000u32).map(|at| (at % 241) as u8).collect();
    let first = metainfo("first", &[("first/a.bin", &data)], 16_384, false);
    let second = metainfo(
        "second",
        &[("second/b.bin", &data[..30_000])],
        16_384,
        false,
    );
    let seeds = tempfile::tempdir().unwrap();
    let (one, _) = sharing(seeds.path(), &first, &[]).await;
    let (two, _) = sharing(seeds.path(), &second, &[]).await;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    // The route's session is opened by this magnet's fetch.
    let magnet = magnet_of_peer(&first, one.listen_addr().unwrap(), "");
    let (_, resolved) = resolved_magnet(&rig.service, magnet, 1).await;
    assert_eq!(resolved.total_bytes, 40_000);
    // The route's session runs now.
    let magnet = magnet_of_peer(&second, two.listen_addr().unwrap(), "");
    let (_, resolved) = resolved_magnet(&rig.service, magnet, 2).await;
    assert_eq!(resolved.total_bytes, 30_000);
    rig.service.stop().await;
    one.stop().await;
    two.stop().await;
}

// A magnet that selects some of its files (`so=`) downloads those alone,
// as libtorrent's `parse_magnet_uri` has it: the files it leaves out are
// Ignored once its metainfo is in hand.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnets_selection_is_kept_with_its_metainfo() {
    let data: Vec<u8> = (0..50_000u32).map(|at| (at % 239) as u8).collect();
    let files = [
        ("set/a.bin", &data[..20_000]),
        ("set/b.bin", &data[20_000..]),
    ];
    let shared = metainfo("set", &files, 16_384, false);
    let seeds = tempfile::tempdir().unwrap();
    let (seeding, _) = sharing(seeds.path(), &shared, &[]).await;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let magnet = magnet_of_peer(&shared, seeding.listen_addr().unwrap(), "&so=0");
    let (job_id, resolved) = resolved_magnet(&rig.service, magnet, 1).await;
    assert_eq!(resolved.total_bytes, 50_000);
    assert_eq!(resolved.wanted_bytes, 20_000);
    assert_eq!(
        rig.db.torrent_file_priorities(job_id).unwrap(),
        [FilePriority::Normal, FilePriority::Ignored]
    );
    rig.service.stop().await;
    seeding.stop().await;
}

// The web seeds a torrent's run has, once the torrent is attached.
pub(super) async fn attached_seeds(service: &TorrentService, job_id: JobId) -> Vec<String> {
    let mut published = service.inner.published.subscribe();
    loop {
        published.borrow_and_update();
        {
            let live = service.inner.live.lock().await;
            if let Some(attached) = live
                .get(&job_id)
                .and_then(|torrent| torrent.attached.as_ref())
            {
                let mut seeds: Vec<String> = attached
                    .handle
                    .web_seeds()
                    .into_iter()
                    .map(|seed| seed.url)
                    .collect();
                seeds.sort();
                return seeds;
            }
        }
        published.changed().await.unwrap();
    }
}

// A torrent's metainfo, as stored.
fn stored_metainfo(db: &Database, job_id: JobId) -> Vec<u8> {
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        let rows = SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT metainfo FROM torrent_metainfo WHERE job_id = {}",
            &[SqlArg::I64(job_id.0 as i64)],
        )
        .await?;
        let metainfo = rows[0].bytes("metainfo")?;
        Ok::<_, crate::StateError>(metainfo)
    })
    .unwrap()
}

// `urls` as a bencoded list.
fn bencoded_list(urls: &[&str]) -> Vec<u8> {
    let mut list = b"l".to_vec();
    for url in urls {
        list.extend_from_slice(format!("{}:{url}", url.len()).as_bytes());
    }
    list.push(b'e');
    list
}

// A magnet's web seeds (`ws`) are kept with its metainfo, each once, in the
// stored row sealed with the rest of it, and the torrent's run has them, as
// it does again after a restart reads them back from that row. The seeds
// are on loopback, so the run never asks them: a seed the torrent names is
// asked at a public address only (`NamedBy::may_ask`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnets_web_seeds_are_stored_with_its_metainfo_and_kept_across_a_restart() {
    use weaver_torrent::torrent_from_bytes;

    let data: Vec<u8> = (0..40_000u32).map(|at| (at % 233) as u8).collect();
    let shared = metainfo("set", &[("set/a.bin", &data)], 16_384, false);
    let seeds = tempfile::tempdir().unwrap();
    let (seeding, _) = sharing(seeds.path(), &shared, &[]).await;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let one = "http://127.0.0.1:9/one";
    let two = "http://127.0.0.1:9/two";
    let magnet = magnet_of_peer(
        &shared,
        seeding.listen_addr().unwrap(),
        &format!("&ws={one}&ws={two}&ws={one}"),
    );
    let (job_id, _) = resolved_magnet(&rig.service, magnet, 1).await;
    assert_eq!(attached_seeds(&rig.service, job_id).await, [one, two]);

    // Stored once each, after the fetched metainfo's own (it has none), in
    // a metainfo of the torrent's info hash.
    let opened = rig
        .db
        .get_torrent(job_id)
        .unwrap()
        .unwrap()
        .metainfo
        .unwrap();
    let read = torrent_from_bytes(&opened).unwrap();
    assert_eq!(
        read.url_list.as_ref().map(|list| list.0.0),
        Some(&bencoded_list(&[one, two])[..])
    );
    assert_eq!(
        parse(&opened).unwrap().hashes.v1,
        parse(&shared).unwrap().hashes.v1
    );
    // The row holds it sealed: no seed is readable in it.
    let stored = stored_metainfo(&rig.db, job_id);
    assert!(stored.starts_with(b"enc:b1:"));
    assert!(!stored.array_windows::<11>().any(|at| at == b"127.0.0.1:9"));

    rig.service.stop().await;
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(attached_seeds(&again, job_id).await, [one, two]);
    again.stop().await;
    seeding.stop().await;
}

// The default scope's route on `db`: one ladder through the SOCKS5 proxy
// on loopback `port`, which is handed each name to resolve. The proxy
// runtime and the routes its sessions open on.
pub(super) fn names_handed_to(
    db: &Database,
    port: u16,
) -> (Arc<crate::proxies::ProxyRuntime>, Arc<dyn Routes>) {
    use crate::proxies::{DnsProfile, DnsProfileKind, DnsTrust, DnsWho, Rung};

    db.save_proxy_profile(&loopback_proxy(port)).unwrap();
    // Names resolve at the proxy: the seed's host is handed to it.
    let handed = db
        .save_dns_profile(
            DnsProfile {
                kind: DnsProfileKind::Route,
                id: 0,
                name: "Proxy".into(),
                who: DnsWho::Proxy,
                transit: None,
                trust: DnsTrust::AsSent,
                server_list_id: None,
                system_fallback: false,
            },
            true,
        )
        .unwrap();
    db.save_proxy_routing_policy(
        Consumer::Torrent(TorrentScope::Default),
        &RoutingPolicy {
            legs: vec![RouteLeg {
                egress_id: SYSTEM_EGRESS_ID,
                weight: 100,
                path: LegPath::Ladder {
                    rungs: vec![Rung::Proxy { id: 1 }],
                    direct_fallback: false,
                },
            }],
            dns_profile_id: Some(handed.id),
            ..Default::default()
        },
    )
    .unwrap();
    let proxies =
        crate::proxies::ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let routes: Arc<dyn Routes> = Arc::new(crate::torrents::sessions::NetworkRoutes::new(
        Arc::clone(&proxies),
        Duration::from_secs(30),
    ));
    (proxies, routes)
}

// A magnet's web seed, named by a public-looking host that the route's
// exit resolves, is asked for the torrent's data once its metainfo is in
// hand, and again after a restart reads the seed back from the stored
// metainfo. The route is a SOCKS5 proxy double that is handed the name and
// maps it to a seed server on loopback; the magnet's peer gives the
// metainfo and no piece, so only the web seed can serve the data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnets_web_seed_is_asked_once_its_metainfo_is_known_and_after_a_restart() {
    use tokio::io::AsyncReadExt;
    use weaver_tunnel::test_support::proxy::ProxyServerDouble;
    use weaver_tunnel::transport::TransportKind;

    let data: Vec<u8> = (0..40_000u32).map(|at| (at % 227) as u8).collect();
    let shared = metainfo("set", &[("set/a.bin", &data)], 16_384, false);
    let seeds = tempfile::tempdir().unwrap();
    // It holds no file: it gives the metainfo and no piece.
    let (peer, _) = sharing(seeds.path(), &shared, &[]).await;
    let peer_addr = peer.listen_addr().unwrap();

    // The seed server: each request's head, in the order they came. Each
    // connection is held open unanswered, so the seed asks no more on it.
    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin_addr = origin.local_addr().unwrap();
    let (heads_tx, mut heads) = tokio::sync::mpsc::unbounded_channel::<String>();
    let served = tokio::spawn(async move {
        loop {
            let (mut stream, _) = origin.accept().await.unwrap();
            let heads_tx = heads_tx.clone();
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut buf = [0u8; 1024];
                while !head.array_windows::<4>().any(|end| end == b"\r\n\r\n") {
                    match stream.read(&mut buf).await {
                        Ok(read) if read > 0 => head.extend_from_slice(&buf[..read]),
                        _ => return,
                    }
                }
                let _ = heads_tx.send(String::from_utf8_lossy_owned(head));
                while matches!(stream.read(&mut buf).await, Ok(read) if read > 0) {}
            });
        }
    });
    let proxy = ProxyServerDouble::start(
        TransportKind::Socks5,
        None,
        std::collections::HashMap::from([
            (("seed.example".to_owned(), 80), origin_addr),
            ((peer_addr.ip().to_string(), peer_addr.port()), peer_addr),
        ]),
    )
    .await;

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let (proxies, routes) = names_handed_to(&db, proxy.addr.port());
    let asked = |head: &str| {
        let lower = head.to_ascii_lowercase();
        assert!(head.starts_with("GET /"), "{head}");
        assert!(lower.contains("host: seed.example"), "{head}");
        assert!(lower.contains("range: bytes="), "{head}");
    };

    let service = service_over(&db, dir.path(), Arc::clone(&routes), job_env(), set_clock());
    service.open().await.unwrap();
    let magnet = magnet_of_peer(&shared, peer_addr, "&ws=http://seed.example/");
    let (job_id, _) = resolved_magnet(&service, magnet, 1).await;
    asked(&heads.recv().await.unwrap());
    service.stop().await;
    // What the first run asked is behind it.
    while heads.try_recv().is_ok() {}

    let again = service_over(&db, dir.path(), Arc::clone(&routes), job_env(), set_clock());
    reopen(&again).await;
    assert!(again.inner.live.lock().await.contains_key(&job_id));
    asked(&heads.recv().await.unwrap());
    // The name went to the proxy, never to a resolver here.
    assert!(
        proxy
            .targets
            .lock()
            .unwrap()
            .iter()
            .any(|(host, port)| host == "seed.example" && *port == 80)
    );
    again.stop().await;
    served.abort();
    peer.stop().await;
    proxies.network.shutdown().await;
}

// The seeds a magnet names join the metainfo's own `url-list` after them,
// each URL once; a link that names none, or names more than a torrent file
// may hold, leaves the metainfo as fetched.
#[test]
fn a_magnets_web_seeds_join_the_metainfos_url_list_once() {
    use super::super::intake::with_web_seeds;
    use weaver_torrent::bencode::bencode_serialize_to_writer;
    use weaver_torrent::{
        ByteBuf, MAX_TORRENT_FILE_BYTES, SeedUrls, WebSeed, WebSeedKind, torrent_from_bytes,
    };

    let seed = |url: &str, kind| WebSeed {
        url: url.to_owned(),
        kind,
        named_by: Default::default(),
    };
    let own = "http://a.example/";
    let added = "http://b.example/";
    let fetched = plain("set", 1);
    let url_list = |bytes: &[u8]| {
        torrent_from_bytes(bytes)
            .unwrap()
            .url_list
            .map(|list| list.0.0.to_vec())
    };

    // None named: the bytes as fetched.
    assert_eq!(with_web_seeds(Bytes::from(fetched.clone()), &[]), fetched);
    let http = [seed(added, WebSeedKind::Http), seed("", WebSeedKind::Url)];
    assert_eq!(with_web_seeds(Bytes::from(fetched.clone()), &http), fetched);

    // The metainfo's own seed, a string, stays first; the link's copy of it
    // and its own second copy are written once.
    let mut meta = torrent_from_bytes(&fetched).unwrap();
    let string = format!("{}:{own}", own.len()).into_bytes();
    meta.url_list = Some(SeedUrls(ByteBuf(&string)));
    let mut with_own = Vec::new();
    bencode_serialize_to_writer(&meta, &mut with_own).unwrap();
    let named = [
        seed(own, WebSeedKind::Url),
        seed(added, WebSeedKind::Url),
        seed(added, WebSeedKind::Url),
    ];
    let merged = with_web_seeds(Bytes::from(with_own.clone()), &named);
    assert_eq!(url_list(&merged), Some(bencoded_list(&[own, added])));
    assert_eq!(
        parse(&merged).unwrap().hashes.v1,
        parse(&fetched).unwrap().hashes.v1
    );
    // Merged again, nothing changes.
    assert_eq!(with_web_seeds(merged.clone(), &named), merged);

    // A seed that takes the metainfo past what a torrent file may hold is
    // not kept.
    let huge = format!("http://c.example/{}", "x".repeat(MAX_TORRENT_FILE_BYTES));
    let refused = with_web_seeds(
        Bytes::from(with_own.clone()),
        &[seed(&huge, WebSeedKind::Url)],
    );
    assert_eq!(refused, with_own);
}

// The server's settings over the rig's categories, stored as a server stores
// them, for the service to make a category in.
fn making_in(rig: &Rig) -> crate::settings::SharedConfig {
    for category in rig.service.settings().categories {
        rig.db.insert_category(&category).unwrap();
    }
    let config = Arc::new(tokio::sync::RwLock::new(crate::settings::Config {
        seeding: None,
        upload_cap: None,
        torrent: Default::default(),
        posting: Default::default(),
        data_dir: rig.dir.path().to_string_lossy().into_owned(),
        hardware_profile: None,
        intermediate_dir: None,
        complete_dir: Some(
            rig.dir
                .path()
                .join("complete")
                .to_string_lossy()
                .into_owned(),
        ),
        servers: vec![],
        categories: rig.service.settings().categories.to_vec(),
        retry: None,
        bandwidth: Default::default(),
        cleanup_after_extract: None,
        delete_failed_job_files: None,
        history_retention_days: None,
        propagation_delay_secs: None,
        max_concurrent_nzbs: None,
        watch_folder: Default::default(),
        duplicate_policy: Default::default(),
        direct_store: None,
        delivery_naming: None,
        metrics: Default::default(),
        config_path: None,
    }));
    rig.service.make_categories_in(config.clone());
    config
}

fn in_category(source: AddSource, category: &str) -> AddRequest {
    AddRequest {
        category: Some(category.to_owned()),
        ..request(source)
    }
}

// qBittorrent `SessionImpl::addTorrent_impl` (sessionimpl.cpp:2853-2857):
// a name no category goes by is made a category, stored and in the settings,
// with no folder of its own, and the torrent is in it, saved under the
// default save folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_add_in_a_category_there_is_none_of_makes_it() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let config = making_in(&rig);
    let job_id = rig
        .service
        .add_opened(in_category(AddSource::Metainfo(plain("set", 1)), "films"))
        .await
        .unwrap();
    let stored = rig.db.list_categories().unwrap();
    let names: Vec<&str> = stored
        .iter()
        .map(|category| category.name.as_str())
        .collect();
    assert_eq!(names, ["films", "tv"]);
    let films = &stored[0];
    assert_eq!(films.dest_dir, None);
    assert_ne!(films.id, stored[1].id);
    assert!(
        config
            .read()
            .await
            .categories
            .iter()
            .any(|category| category.id == films.id && category.name == "films")
    );
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(view.category.as_deref(), Some("films"));
    assert_eq!(
        rig.db
            .get_torrent(job_id)
            .unwrap()
            .unwrap()
            .storage_dir
            .as_deref(),
        Some(
            rig.dir
                .path()
                .join("complete")
                .join("films")
                .join("set")
                .to_str()
                .unwrap()
        )
    );
    rig.service.stop().await;
}

// A name that matches a category by its aliases is that category: nothing is
// made. A name that cannot be a category adds the torrent with none, as
// qBittorrent adds one whose category it cannot make.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alias_match_or_a_bad_name_makes_no_category() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let mut settings = rig.service.settings();
    settings
        .categories
        .edit(|list| list[0].aliases = "series*".to_owned());
    rig.service.set_settings(settings).await;
    let config = making_in(&rig);
    let by_alias = rig
        .service
        .add_opened(in_category(
            AddSource::Metainfo(plain("one", 1)),
            "series-hd",
        ))
        .await
        .unwrap();
    let bad = rig
        .service
        .add_opened(in_category(AddSource::Metainfo(plain("two", 2)), "a/b"))
        .await
        .unwrap();
    assert_eq!(rig.db.list_categories().unwrap().len(), 1);
    assert_eq!(config.read().await.categories.len(), 1);
    assert_eq!(
        rig.service
            .torrent(by_alias)
            .await
            .unwrap()
            .category
            .as_deref(),
        Some("tv")
    );
    assert_eq!(rig.service.torrent(bad).await.unwrap().category, None);
    rig.service.stop().await;
}

// Two adds that name one new category at once make one, and both torrents
// are in it; a refused add, here a duplicate, makes none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_adds_in_one_new_category_make_one() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let config = making_in(&rig);
    let (one, two) = tokio::join!(
        rig.service
            .add_opened(in_category(AddSource::Metainfo(plain("one", 1)), "films")),
        rig.service
            .add_opened(in_category(AddSource::Metainfo(plain("two", 2)), "FILMS")),
    );
    let stored = rig.db.list_categories().unwrap();
    assert_eq!(stored.len(), 2, "{stored:?}");
    assert_eq!(
        config
            .read()
            .await
            .categories
            .iter()
            .filter(|category| category.name.eq_ignore_ascii_case("films"))
            .count(),
        1
    );
    for job_id in [one.unwrap(), two.unwrap()] {
        let view = rig.service.torrent(job_id).await.unwrap();
        assert!(
            view.category
                .as_deref()
                .is_some_and(|name| name.eq_ignore_ascii_case("films")),
            "{:?}",
            view.category
        );
    }
    assert!(matches!(
        rig.service
            .add_opened(in_category(AddSource::Metainfo(plain("one", 1)), "docs"))
            .await,
        Err(AddError::Duplicate(_))
    ));
    assert_eq!(rig.db.list_categories().unwrap().len(), 2);
    rig.service.stop().await;
}

// A service with nowhere to make a category in, as one built without the
// server's settings, refuses an add in a category there is none of, as it
// did before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_with_nowhere_to_make_a_category_refuses_a_new_one() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    assert_eq!(
        rig.service
            .add_opened(in_category(AddSource::Metainfo(plain("one", 1)), "films"))
            .await,
        Err(AddError::Invalid(AddInvalid::NoCategory(
            "films".to_owned()
        )))
    );
    assert!(rig.db.list_categories().unwrap().is_empty());
    rig.service.stop().await;
}
