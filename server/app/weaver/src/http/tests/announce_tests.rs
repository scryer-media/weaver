// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Who may announce a release, what one may say, and what it is answered.
// Nothing here fetches what waits, so an answer is one given before a fetch.

use weaver_server_core::rss::persistence::announce_hash;
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_core::settings::model::CrossSeedingState;
use weaver_server_core::torrents::model::CrossSeedOrigin;
use weaver_server_core::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use weaver_server_core::torrents::service::{AddRequest, AddSource, Placement, TorrentService};
use weaver_server_core::torrents::snatches::{CrossSeedSnatches, SnatchKey, SnatchState};

use super::super::announce::{BadAnnounce, MAX_ANNOUNCE_BODY_BYTES, Said, announce_handler, parse};
use super::torrent_graphql::{metainfo, started};
use super::*;

const KEY: &str = "a-control-key";
const LINK: &str = "http://127.0.0.1:9/a.torrent?passkey=5ecre7";

// The endpoint of a server that holds one whole torrent of 3000 bytes.
struct Served {
    _dir: tempfile::TempDir,
    db: Database,
    torrents: TorrentService,
    app: Router,
}

impl Served {
    async fn new() -> Self {
        Self::of(CrossSeedingState::On).await
    }

    // With cross-seeding on, off or not in the build.
    async fn of(cross_seeding: CrossSeedingState) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open_in_memory().unwrap();
        let queue = test_scheduler_handle();
        let torrents = started(dir.path(), &db, None).await;
        torrents.publish_to(queue.handle.clone());
        let bytes = {
            use base64::Engine as _;
            base64::engine::general_purpose::STANDARD
                .decode(metainfo("Silver.Horizon.S01E02.1080p.mkv", 3000))
                .unwrap()
        };
        let held = torrents
            .add(AddRequest {
                source: AddSource::Metainfo(bytes),
                category: None,
                policy_override: None,
                paused: true,
                forced: false,
                unpack: None,
                metadata: Vec::new(),
                upload_limit: None,
                download_limit: None,
                placement: Placement::default(),
                tags: Vec::new(),
            })
            .await
            .unwrap();
        assert!(db.set_torrent_completed(held, 1, 1).unwrap());
        let config = test_config();
        config.write().await.torrent.cross_seeding = cross_seeding;
        let app = app(&db, &queue, config);
        Self {
            _dir: dir,
            db,
            torrents,
            app,
        }
    }

    async fn post(&self, headers: &[(&str, &str)], uri: &str, body: Body) -> (StatusCode, Vec<u8>) {
        let mut request = Request::post(uri).header(header::CONTENT_TYPE, "application/json");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request.body(body).unwrap();
        let response = self.app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, bytes.to_vec())
    }

    async fn announced(&self, body: &serde_json::Value) -> (StatusCode, Vec<u8>) {
        let body = Body::from(body.to_string());
        self.post(&[("x-api-key", KEY)], "/api/announce", body)
            .await
    }

    fn state_of(&self, guid: &str) -> Option<SnatchState> {
        let key = SnatchKey {
            origin: CrossSeedOrigin::Announce,
            origin_id: 0,
            guid_hash: announce_hash("A tracker", guid),
        };
        self.db.snatch(key).unwrap().map(|snatch| snatch.state)
    }
}

fn app(db: &Database, queue: &TestQueue, config: SharedConfig) -> Router {
    let keys = api_key_cache(KEY, CallerScope::Control);
    for (id, key, scope) in [
        (0, "a-read-key", CallerScope::Read),
        (1, "a-admin-key", CallerScope::Admin),
    ] {
        keys.upsert(ApiKeyAuthRow {
            key_hash: hash_api_key(key),
            id,
            scope,
        });
    }
    let rss = weaver_server_api::RssService::new(queue.handle.clone(), config, db.clone());
    Router::new()
        .route("/api/announce", post(announce_handler))
        .layer(Extension(rss))
        .layer(Extension(RequestAuthContext {
            db: db.clone(),
            auth_cache: LoginAuthCache::default(),
            api_key_cache: keys,
            session_token: SessionToken(Arc::new("browser-session-token".to_owned())),
            security: Arc::new(RuntimeSecurityConfig::default()),
            oauth: Default::default(),
        }))
}

fn release() -> serde_json::Value {
    serde_json::json!({
        "name": "silver horizon s01e02 (1080p)",
        "link": LINK,
        "tracker": "A tracker",
    })
}

fn code(body: &[u8]) -> String {
    let body: serde_json::Value = serde_json::from_slice(body).unwrap();
    body["code"].as_str().unwrap().to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_alike_is_taken_and_one_unlike_is_not() {
    let served = Served::new().await;
    let mut unlike = release();
    unlike["name"] = "Another Title S01E02".into();
    assert_eq!(
        served.announced(&unlike).await,
        (StatusCode::NO_CONTENT, Vec::new())
    );
    let mut sized = release();
    sized["size"] = 4000.into();
    assert_eq!(served.announced(&sized).await.0, StatusCode::NO_CONTENT);
    assert_eq!(served.state_of(LINK), None);
    // Taken, and as it was when announced again. Its guid is its link.
    for _ in 0..2 {
        assert_eq!(
            served.announced(&release()).await,
            (StatusCode::ACCEPTED, Vec::new())
        );
        assert_eq!(served.state_of(LINK), Some(SnatchState::Fetching));
    }
    served.torrents.stop().await;
}

// With cross-seeding off, or in a build without it, no release is taken, and
// nothing of it is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_release_is_taken_unless_cross_seeding_is_on() {
    for (state, why) in [
        (CrossSeedingState::Off, "CROSS_SEEDING_OFF"),
        (CrossSeedingState::LeftOut, "NOT_IN_BUILD"),
    ] {
        let served = Served::of(state).await;
        let (status, body) = served.announced(&release()).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(code(&body), why);
        assert_eq!(served.state_of(LINK), None);
        served.torrents.stop().await;
    }
}

// A key that may change the queue, in a header either way; nothing less, and
// none in the URL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_key_that_may_control_announces() {
    let served = Served::new().await;
    let with_key = format!("/api/announce?apikey={KEY}");
    let bearer = |key: &str| format!("Bearer {key}");
    let [read, control] = ["a-read-key", KEY].map(bearer);
    let mut taken = 0;
    for (headers, uri, status, said) in [
        (vec![], "/api/announce", 401, "AUTHENTICATION_REQUIRED"),
        (vec![], with_key.as_str(), 401, "AUTHENTICATION_REQUIRED"),
        (
            vec![("x-api-key", "unknown")],
            "/api/announce",
            401,
            "INVALID_API_KEY",
        ),
        (
            vec![("x-api-key", "a-read-key")],
            "/api/announce",
            403,
            "FORBIDDEN",
        ),
        (
            vec![("authorization", read.as_str())],
            "/api/announce",
            403,
            "FORBIDDEN",
        ),
        (vec![("x-api-key", KEY)], "/api/announce", 202, ""),
        (
            vec![("authorization", control.as_str())],
            "/api/announce",
            202,
            "",
        ),
        (vec![("x-api-key", "a-admin-key")], "/api/announce", 202, ""),
    ] {
        let body = Body::from(release().to_string());
        let (answered, body) = served.post(&headers, uri, body).await;
        assert_eq!(answered.as_u16(), status, "{headers:?}");
        if said.is_empty() {
            taken += 1;
        } else {
            assert_eq!(code(&body), said, "{headers:?}");
            assert_eq!(served.state_of(LINK), None);
        }
    }
    assert_eq!(taken, 3);
    served.torrents.stop().await;
}

// The caller comes first: a body is not read of one who may not announce.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_is_refused_with_a_code() {
    let served = Served::new().await;
    let unread = || {
        Body::from_stream(graphql_turbo::futures_util::stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<Vec<u8>, std::io::Error>>> {
                panic!("the body was read")
            },
        ))
    };
    let (status, _) = served.post(&[], "/api/announce", unread()).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // Said to be too large, it is not read either.
    let length = (MAX_ANNOUNCE_BODY_BYTES + 1).to_string();
    let headers = [("x-api-key", KEY), ("content-length", length.as_str())];
    let (status, body) = served.post(&headers, "/api/announce", unread()).await;
    assert_eq!(
        (status, code(&body).as_str()),
        (StatusCode::PAYLOAD_TOO_LARGE, "UPLOAD_TOO_LARGE")
    );
    let streamed = graphql_turbo::futures_util::stream::iter([
        Ok::<_, std::io::Error>(vec![b' '; MAX_ANNOUNCE_BODY_BYTES]),
        Ok(release().to_string().into_bytes()),
    ]);
    let (status, _) = served
        .post(
            &[("x-api-key", KEY)],
            "/api/announce",
            Body::from_stream(streamed),
        )
        .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    let mut unknown = release();
    unknown["5ecre7"] = "5ecre7".into();
    let (status, body) = served.announced(&unknown).await;
    assert_eq!(
        (status, code(&body).as_str()),
        (StatusCode::BAD_REQUEST, "INVALID_INPUT")
    );
    assert!(!String::from_utf8(body).unwrap().contains("5ecre7"));
    assert_eq!(served.state_of(LINK), None);
    served.torrents.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_that_cannot_be_taken_now_is_refused_with_a_code() {
    let served = Served::new().await;
    let mut taken = 0;
    let (status, body) = loop {
        let mut release = release();
        release["guid"] = taken.to_string().into();
        let (status, body) = served.announced(&release).await;
        if status != StatusCode::ACCEPTED {
            break (status, body);
        }
        taken += 1;
    };
    assert_eq!(
        (status, code(&body).as_str()),
        (StatusCode::SERVICE_UNAVAILABLE, "ANNOUNCES_FULL")
    );
    assert!(taken > 0);
    assert_eq!(served.state_of(&taken.to_string()), None);
    served.torrents.stop().await;

    // One that runs no torrents.
    let db = Database::open_in_memory().unwrap();
    let config = test_config();
    config.write().await.torrent.cross_seeding = CrossSeedingState::On;
    let none = Served {
        app: app(&db, &test_scheduler_handle(), config),
        db,
        ..served
    };
    let (status, body) = none.announced(&release()).await;
    assert_eq!(
        (status, code(&body).as_str()),
        (StatusCode::SERVICE_UNAVAILABLE, "TORRENTS_DISABLED")
    );
}

#[test]
fn each_bad_body_is_told_apart() {
    let with = |field: &str, value: serde_json::Value| {
        let mut release = release();
        release[field] = value;
        parse(release.to_string().as_bytes())
    };
    let null = serde_json::Value::Null;
    for body in ["", "{", "[]", "null", "\"a\"", "{} {}"] {
        assert_eq!(parse(body.as_bytes()).err(), Some(BadAnnounce::NoObject));
    }
    for said in [Said::Name, Said::Link, Said::Tracker] {
        let key = match said {
            Said::Name => "name",
            Said::Link => "link",
            _ => "tracker",
        };
        let mut without = release();
        without.as_object_mut().unwrap().remove(key);
        let without = parse(without.to_string().as_bytes()).err();
        assert_eq!(without, Some(BadAnnounce::Missing(said)));
        assert_eq!(
            with(key, null.clone()).err(),
            Some(BadAnnounce::Missing(said))
        );
        assert_eq!(with(key, 1.into()).err(), Some(BadAnnounce::NotText(said)));
        assert_eq!(
            with(key, " \t".into()).err(),
            Some(BadAnnounce::Blank(said))
        );
    }
    for (field, value, refused) in [
        ("guid", " ".into(), BadAnnounce::Blank(Said::Guid)),
        ("guid", 7.into(), BadAnnounce::NotText(Said::Guid)),
        ("cookie", 7.into(), BadAnnounce::NotText(Said::Cookie)),
        ("cookie", "a\r\nb: c".into(), BadAnnounce::Cookie),
        ("link", "a.torrent".into(), BadAnnounce::Link),
        ("link", "file:///etc/passwd".into(), BadAnnounce::Link),
        ("link", "magnet:?xt=urn:btih:00".into(), BadAnnounce::Link),
        ("size", "1".into(), BadAnnounce::Size),
        ("size", (-1).into(), BadAnnounce::Size),
        ("size", 1.5.into(), BadAnnounce::Size),
        ("infoHash", "00".into(), BadAnnounce::UnknownField),
    ] {
        let given: serde_json::Value = value;
        assert_eq!(with(field, given).err(), Some(refused), "{field}");
    }
    let plain = parse(release().to_string().as_bytes()).unwrap();
    assert_eq!(
        (plain.guid.as_str(), plain.cookie, plain.size),
        (LINK, None, None)
    );
    let full = parse(
        serde_json::json!({
            "name": " A name ", "link": LINK, "tracker": " A tracker ",
            "guid": "7", "cookie": " uid=1 ", "size": 3000,
        })
        .to_string()
        .as_bytes(),
    )
    .unwrap();
    assert_eq!(
        (
            full.name.as_str(),
            full.tracker.as_str(),
            full.guid.as_str()
        ),
        ("A name", "A tracker", "7")
    );
    assert_eq!(
        (full.cookie.as_deref(), full.size),
        (Some("uid=1"), Some(3000))
    );
    assert_eq!(with("size", 0.into()).unwrap().size, None);
    assert_eq!(with("cookie", " ".into()).unwrap().cookie, None);
}
