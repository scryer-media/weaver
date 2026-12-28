// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a feed that links named secrets is asked with, against a listener of
// this process, and that nothing else is told of them.

use axum::extract::Request;
use base64::Engine as _;
use weaver_server_secrets::{PostProcessingSecretsQueries, SecretId};

use super::searching::{Lines, execute};
use super::*;
use crate::rss::feed_secrets::{FeedLinkIds, FeedSecretSlot};
use crate::rss::persistence::SavedFeed;
use crate::rss::search_request::LinkFault;

const TOKEN: &str = "t0ken/va lue&x";
const SENT_TOKEN: &str = "t0ken%2Fva%20lue%26x";
const WORD: &str = "pa55:word";

// What was asked for, with which password and entity tag.
type Asked = Arc<StdMutex<Vec<(String, Option<String>, Option<String>)>>>;

// Serves a feed at every address but one whose path begins with `old`, which
// it sends on to `new`.
async fn listens() -> (String, Asked) {
    let asked = Asked::default();
    let hears = Arc::clone(&asked);
    let app = Router::new().fallback(get(move |request: Request| async move {
        let said = |name: header::HeaderName| {
            let value = request.headers().get(name)?;
            Some(value.to_str().unwrap().to_owned())
        };
        let at = request.uri().to_string();
        let heard = (
            at.clone(),
            said(header::AUTHORIZATION),
            said(header::IF_NONE_MATCH),
        );
        hears.lock().unwrap().push(heard);
        if let Some(path) = at.strip_prefix("/old/") {
            return Redirect::temporary(&format!("/new/{path}")).into_response();
        }
        let feed = sample_rss_feed("one", "An item", "/one.nzb");
        ([(header::ETAG, "tag")], feed).into_response()
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (base, asked)
}

fn basic(password: &str) -> Option<String> {
    let pair = base64::engine::general_purpose::STANDARD.encode(format!("user:{password}"));
    Some(format!("Basic {pair}"))
}

#[test]
fn a_feed_is_asked_with_its_secrets_and_tells_none() {
    let lines = Lines::default();
    let heard = lines.clone();
    // This thread is the runtime's one worker.
    let _here = tracing::subscriber::set_default(lines.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(move || {
            // For as long as the thread runs.
            std::mem::forget(tracing::subscriber::set_default(heard.clone()));
        })
        .build()
        .unwrap();
    let told = runtime.block_on(polls());
    let logged = lines.0.lock().unwrap().clone();
    assert!(logged.contains("RSS feed poll failed"));
    for text in [told, logged] {
        for value in [TOKEN, SENT_TOKEN, WORD, "n3w", "t0ken"] {
            assert!(!text.contains(value), "{text}");
        }
    }
}

// Polls a feed as its secrets change, and gives all that was kept and told.
async fn polls() -> String {
    let temp = TempDir::new().unwrap();
    let db = Database::open_in_memory().unwrap();
    let (base, asked) = listens().await;
    let token = db.create_secret("Token", TOKEN).unwrap().id;
    let word = db.create_secret("Word", WORD).unwrap().id;
    let row = RssFeedRow {
        password: None,
        ..basic_auth_feed(format!(
            "{base}/old/{{secret:{token}}}?k={{secret:{token}}}"
        ))
    };
    let links = FeedLinkIds::from([
        (FeedSecretSlot::Url, SecretId::new(&token)),
        (FeedSecretSlot::Password, SecretId::new(&word)),
    ]);
    let saved = db.insert_linked_rss_feed(&row, links, None).unwrap();
    assert_eq!(saved, SavedFeed::Saved);
    let service = build_service(temp.path(), db.clone());
    route_feeds(&service, &db);
    let took = || std::mem::take(&mut *asked.lock().unwrap());
    let mut told = String::new();

    // Sent on within its own host, it goes with its password still.
    let report = service.run_feed_sync(1).await.unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_eq!(report.items_fetched, 1);
    let at = |path: &str| format!("/{path}/{SENT_TOKEN}?k={SENT_TOKEN}");
    assert_eq!(
        took(),
        [
            (at("old"), basic(WORD), None),
            (at("new"), basic(WORD), None),
        ]
    );
    told.push_str(&format!("{report:?}"));
    assert_eq!(service.preview_feed(1).await.unwrap().len(), 1);
    assert_eq!(took().len(), 2);

    // The next is asked with what they hold by then, and on condition.
    db.update_secret(&token, Some("Renamed"), Some("n3w"))
        .unwrap();
    db.update_secret(&word, None, Some("n3w")).unwrap();
    service.run_feed_sync(1).await.unwrap();
    assert_eq!(
        took()[0],
        (
            "/old/n3w?k=n3w".to_owned(),
            basic("n3w"),
            Some("tag".to_owned())
        )
    );
    let kept = |told: &mut String| {
        told.push_str(&format!(
            "{:?} {:?}",
            db.get_rss_feed(1).unwrap(),
            db.list_rss_seen_items(None, None).unwrap()
        ));
    };
    kept(&mut told);

    // With one that cannot be sent or does not open, nothing is asked.
    db.update_secret(&word, None, Some("n3w\nline")).unwrap();
    let unopened = "UPDATE secrets SET value = 'enc:v1:AAAA'";
    for (fault, first) in [
        (LinkFault::Unusable, None),
        (LinkFault::Sealed, Some(unopened)),
    ] {
        if let Some(first) = first {
            execute(&db, first, vec![]);
        }
        let report = service.run_feed_sync(1).await.unwrap();
        let [SyncFault::OfFeed { fault: told_of, .. }] = &report.errors[..] else {
            panic!("the feed fails: {:?}", report.errors);
        };
        let RssServiceError::Http(FeedUnfetched::Secret(found)) = &**told_of else {
            panic!("it fails of its secret: {told_of:?}");
        };
        assert_eq!(*found, fault);
        let last = db.get_rss_feed(1).unwrap().unwrap().last_error;
        assert_eq!(last, Some(told_of.to_string()));
        told.push_str(&format!("{report:?}"));
        kept(&mut told);
        assert!(service.preview_feed(1).await.is_err());
    }
    assert_eq!(took(), []);
    told
}
