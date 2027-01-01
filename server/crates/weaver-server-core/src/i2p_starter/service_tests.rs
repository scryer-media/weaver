// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::Database;
use crate::proxies::i2p_list::{BUILT_IN, BUILT_IN_BUNDLE, BUILT_IN_RELEASE, BookForm};
use crate::proxies::{
    Consumer, I2pFirstEnable, I2pMode, LegPath, ProxiesPersistenceQueries, ProxyKind, ProxyProfile,
    RouteLeg, RoutingPolicy, Rung, TorrentScope,
};
use std::num::NonZeroU32;
use std::sync::Mutex;
use weaver_server_db::persistence::i2p::{BookEntry, BookSites, BrowsingSettings, ListSettings};

// Gives its answers in turn, noting the release each call was asked against.
// No socket is ever opened.
#[derive(Default)]
struct Scripted {
    answers: Mutex<Vec<Result<Option<Fetched>, Failure>>>,
    asked: Mutex<Vec<Release>>,
    books: Mutex<Vec<Result<Option<FetchedBook>, Failure>>>,
    books_asked: Mutex<Vec<Option<Release>>>,
}

impl ListFetcher for Arc<Scripted> {
    fn newer(&self, in_use: Release) -> Download<'_, Fetched> {
        self.asked.lock().unwrap().push(in_use);
        let answer = self.answers.lock().unwrap().remove(0);
        Box::pin(async move { answer })
    }

    fn newer_book(&self, held: Option<Release>) -> Download<'_, FetchedBook> {
        self.books_asked.lock().unwrap().push(held);
        let answer = self.books.lock().unwrap().remove(0);
        Box::pin(async move { answer })
    }
}

fn release(number: u32) -> Release {
    Release::from(NonZeroU32::new(number).unwrap())
}

// The pinned list and its bundle, offered as `release`.
fn offered(release: Release) -> Result<Option<Fetched>, Failure> {
    Ok(Some(Fetched {
        release,
        list: BUILT_IN.as_bytes().to_vec(),
        bundle: BUILT_IN_BUNDLE.to_vec(),
    }))
}

// An instance on release 1 whose torrents go over the built-in router.
async fn service(
    answers: Vec<Result<Option<Fetched>, Failure>>,
) -> (StarterListService, Arc<ProxyRuntime>, Arc<Scripted>) {
    let db = Database::open_in_memory().unwrap();
    let router = db
        .save_first_i2p_router(
            &ProxyProfile {
                dns_profile_id: 0,
                id: 0,
                name: "i2p".into(),
                kind: ProxyKind::I2p,
                enabled: true,
                host: String::new(),
                port: 0,
                dns_servers: vec![],
                tunnel_addresses: vec![],
                peer_public_key: None,
                mtu: 1420,
                keepalive_seconds: None,
                timeout_seconds: 1,
                host_key_fingerprint: None,
                natpmp: false,
                forwarded_port: None,
                i2p: None,
                i2p_mode: I2pMode::BuiltIn,
                revision: 0,
                registered_dns_servers: None,
                secrets: Default::default(),
            },
            &I2pFirstEnable {
                egress_id: 0,
                proxy_ids: vec![],
                dns_profile_id: 0,
            },
        )
        .unwrap();
    let route = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Proxy { id: router.id }],
                direct_fallback: false,
            },
        }],
        ..Default::default()
    };
    db.save_proxy_routing_policy(Consumer::Torrent(TorrentScope::Default), &route)
        .unwrap();
    let proxies = ProxyRuntime::new(db, tokio::runtime::Handle::current()).unwrap();
    let lists = proxies.network.i2p_lists();
    lists.go_back_to(release(1), BUILT_IN).unwrap();
    let scripted = Arc::new(Scripted {
        answers: Mutex::new(answers),
        ..Default::default()
    });
    let service = StarterListService {
        proxies: proxies.clone(),
        fetcher: Box::new(scripted.clone()),
    };
    (service, proxies, scripted)
}

async fn save(proxies: &ProxyRuntime, auto_update: bool, built_in_disabled: bool) {
    let settings = ListSettings {
        auto_update,
        built_in_disabled,
    };
    let store = proxies.network.i2p_store().unwrap();
    store.save_list_settings(settings).await.unwrap();
}

async fn in_use(proxies: &ProxyRuntime) -> Release {
    let store = proxies.network.i2p_store().unwrap();
    let lists = proxies.network.i2p_lists();
    lists.signed(&store).await.unwrap().release()
}

#[tokio::test]
async fn no_host_is_asked_while_updating_or_the_built_in_list_is_off() {
    let (service, proxies, scripted) = service(vec![]).await;
    assert!(proxies.network.i2p_route_key().is_ok());
    // Nothing saved, then each choice that needs no newer list.
    assert_eq!(service.pass().await, Ok(Pass::NotWanted));
    for (auto_update, built_in_disabled) in [(false, false), (false, true), (true, true)] {
        save(&proxies, auto_update, built_in_disabled).await;
        assert_eq!(service.pass().await, Ok(Pass::NotWanted));
    }
    assert!(scripted.asked.lock().unwrap().is_empty());
    proxies.stop_all().await;
}

#[tokio::test]
async fn no_host_is_asked_without_a_route_over_the_built_in_router() {
    let db = Database::open_in_memory().unwrap();
    let proxies = ProxyRuntime::new(db, tokio::runtime::Handle::current()).unwrap();
    save(&proxies, true, false).await;
    let scripted = Arc::new(Scripted::default());
    let service = StarterListService {
        proxies: proxies.clone(),
        fetcher: Box::new(scripted.clone()),
    };
    assert_eq!(service.pass().await, Ok(Pass::NotWanted));
    assert!(scripted.asked.lock().unwrap().is_empty());
    proxies.stop_all().await;
}

#[tokio::test]
async fn a_newer_verified_list_is_used_and_an_older_or_badly_signed_one_is_not() {
    let (service, proxies, scripted) = service(vec![
        offered(release(9_999)),
        Err(Failure::Unreachable),
        offered(BUILT_IN_RELEASE),
        offered(release(1)),
        Ok(None),
    ])
    .await;
    save(&proxies, true, false).await;
    // A bundle signs its own release and no other.
    assert_eq!(service.pass().await, Err(Failure::Signature));
    assert_eq!(service.pass().await, Err(Failure::Unreachable));
    assert_eq!(in_use(&proxies).await, release(1));
    assert_eq!(service.pass().await, Ok(Pass::Updated));
    assert_eq!(in_use(&proxies).await, BUILT_IN_RELEASE);
    assert_eq!(service.pass().await, Err(Failure::Older));
    assert_eq!(service.pass().await, Ok(Pass::Current));
    assert_eq!(in_use(&proxies).await, BUILT_IN_RELEASE);
    let asked: Vec<_> = scripted.asked.lock().unwrap().clone();
    let (old, new) = (release(1), BUILT_IN_RELEASE);
    assert_eq!(asked, [old, old, old, new, new]);
    proxies.stop_all().await;
}

#[tokio::test]
async fn each_tick_is_one_pass_and_the_last_failure_is_told() {
    let (service, proxies, scripted) = service(vec![Err(Failure::Status)]).await;
    save(&proxies, true, false).await;
    let (ticks, receiver) = watch::channel(0);
    let task = service.start_background_loop(receiver);
    ticks.send_modify(|tick| *tick += 1);
    // The loop ends with the ticks, once the pass it began is done.
    drop(ticks);
    task.await.unwrap();
    assert_eq!(scripted.asked.lock().unwrap().len(), 1);
    let lists = proxies.network.i2p_lists();
    assert_eq!(lists.last_failure(), Some(Failure::Status));
    proxies.stop_all().await;
}

async fn browsing(proxies: &ProxyRuntime, enabled: bool) {
    let settings = BrowsingSettings {
        enabled,
        ..Default::default()
    };
    let store = proxies.network.i2p_browsing_store();
    store.save_settings(&settings).await.unwrap();
}

// A book of `release` whose bundle is the pinned list's, which signs other
// bytes.
fn book(release: Release) -> Result<Option<FetchedBook>, Failure> {
    Ok(Some(FetchedBook {
        release,
        form: BookForm::Json,
        file: br#"{"version":1,"names":[]}"#.to_vec(),
        bundle: BUILT_IN_BUNDLE.to_vec(),
    }))
}

#[tokio::test]
async fn no_host_is_asked_for_a_book_nobody_wants() {
    let (service, proxies, scripted) = service(vec![]).await;
    for asked in [BookAsked::Tick, BookAsked::Operator] {
        save(&proxies, true, false).await;
        assert_eq!(service.book_pass(asked).await, Ok(Pass::NotWanted));
        browsing(&proxies, false).await;
        assert_eq!(service.book_pass(asked).await, Ok(Pass::NotWanted));
    }
    // The schedule asks only where the starter list updates itself.
    browsing(&proxies, true).await;
    save(&proxies, false, false).await;
    assert_eq!(
        service.book_pass(BookAsked::Tick).await,
        Ok(Pass::NotWanted)
    );
    assert!(scripted.books_asked.lock().unwrap().is_empty());

    scripted.books.lock().unwrap().extend([Ok(None), Ok(None)]);
    let asked = BookAsked::Operator;
    assert_eq!(service.book_pass(asked).await, Ok(Pass::Current));
    save(&proxies, true, false).await;
    assert_eq!(service.book_pass(BookAsked::Tick).await, Ok(Pass::Current));
    assert_eq!(*scripted.books_asked.lock().unwrap(), [None, None]);
    proxies.stop_all().await;
}

#[tokio::test]
async fn a_build_without_browsing_fetches_no_book() {
    let mut db = Database::open_in_memory().unwrap();
    db.set_i2p_browsing(crate::settings::model::I2pBrowsing::LeftOut);
    let proxies = ProxyRuntime::new(db, tokio::runtime::Handle::current()).unwrap();
    browsing(&proxies, true).await;
    save(&proxies, true, false).await;
    let scripted = Arc::new(Scripted::default());
    let service = StarterListService {
        proxies: proxies.clone(),
        fetcher: Box::new(scripted.clone()),
    };
    for asked in [BookAsked::Tick, BookAsked::Operator] {
        assert_eq!(service.book_pass(asked).await, Ok(Pass::NotWanted));
    }
    assert!(scripted.books_asked.lock().unwrap().is_empty());
    proxies.stop_all().await;
}

#[tokio::test]
async fn a_book_that_is_older_or_not_signed_leaves_the_one_held() {
    let (service, proxies, scripted) = service(vec![]).await;
    browsing(&proxies, true).await;
    let store = proxies.network.i2p_browsing_store();
    let held = BookRelease {
        release: BUILT_IN_RELEASE.number(),
        fetched_at: UnixSeconds(1),
    };
    let entry = BookEntry {
        name: "a.i2p".into(),
        b32: "a".repeat(52),
    };
    store.replace_book(held, vec![entry]).await.unwrap();
    // Signed, for the release it says, but not these bytes.
    let next = release(BUILT_IN_RELEASE.number().get() + 1);
    *scripted.books.lock().unwrap() = vec![
        book(BUILT_IN_RELEASE),
        book(next),
        book(release(1)),
        Err(Failure::Unreachable),
    ];
    let asked = BookAsked::Operator;
    assert_eq!(service.book_pass(asked).await, Err(Failure::Signature));
    assert_eq!(service.book_pass(asked).await, Err(Failure::Signature));
    assert_eq!(service.book_pass(asked).await, Err(Failure::Older));
    assert_eq!(service.book_pass(asked).await, Err(Failure::Unreachable));
    assert_eq!(store.book_release().await.unwrap(), Some(held));
    let listed = weaver_server_db::persistence::i2p::BookSite {
        name: "a.i2p".into(),
        b32: Some("a".repeat(52)),
        favorite: false,
        source: weaver_server_db::persistence::i2p::SiteSource::Book,
    };
    assert_eq!(
        store
            .book_page(BookSites::All, None, None, 9)
            .await
            .unwrap()
            .rows,
        [listed]
    );
    let asked = scripted.books_asked.lock().unwrap().clone();
    assert_eq!(asked, [Some(BUILT_IN_RELEASE); 4]);
    proxies.stop_all().await;
}

#[tokio::test]
async fn an_update_asked_for_is_under_way_until_it_is_answered() {
    let (service, proxies, scripted) = service(vec![]).await;
    browsing(&proxies, true).await;
    *scripted.books.lock().unwrap() = vec![Err(Failure::NotPublished), Ok(None)];
    let state = Arc::clone(proxies.network.i2p_browsing());
    assert!(!state.book_updating());
    let (ticks, receiver) = watch::channel(0);
    let task = service.start_background_loop(receiver);
    for failure in [Some(Failure::NotPublished), None] {
        state.want_book();
        assert!(state.book_updating());
        while state.book_updating() {
            tokio::task::yield_now().await;
        }
        assert_eq!(state.book_failure(), failure);
    }
    drop(ticks);
    task.await.unwrap();
    assert_eq!(scripted.books_asked.lock().unwrap().len(), 2);
    proxies.stop_all().await;
}
