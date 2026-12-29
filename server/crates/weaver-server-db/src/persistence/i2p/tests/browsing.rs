// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::num::{NonZeroU16, NonZeroU32};
use weaver_server_base::runtime::environment::DeploymentEnvironment;

async fn browsing() -> (SqlRouterStore, BrowsingStore) {
    let router = store().await;
    let browsing = BrowsingStore::new(router.sql.db.clone());
    (router, browsing)
}

fn enabled() -> BrowsingSettings {
    BrowsingSettings {
        enabled: true,
        ..Default::default()
    }
}

fn held(release: u32) -> BookRelease {
    BookRelease {
        release: NonZeroU32::new(release).unwrap(),
        fetched_at: UnixSeconds(1_800_000_000),
    }
}

fn entry(name: &str) -> BookEntry {
    BookEntry {
        name: name.into(),
        b32: "a".repeat(BOOK_B32_LEN),
    }
}

fn site(name: &str) -> BookSite {
    BookSite {
        entry: entry(name),
        favorite: false,
    }
}

async fn names(s: &BrowsingStore, filter: Option<&str>) -> Vec<String> {
    let page = s.book_page(filter, None, MAX_BOOK_PAGE).await.unwrap();
    page.rows.into_iter().map(|site| site.entry.name).collect()
}

#[test]
fn a_container_offers_no_loopback_and_listens_on_what_it_offers() {
    use BrowsingBind::{AllInterfaces, Loopback};
    use DeploymentEnvironment::{Container, Docker, Native};

    assert_eq!(BrowsingBind::offered(Native), [Loopback, AllInterfaces]);
    for bind in [Loopback, AllInterfaces] {
        assert_eq!(bind.in_effect(Native), bind);
    }
    for deployment in [Docker, Container] {
        assert_eq!(BrowsingBind::offered(deployment), [AllInterfaces]);
        for bind in [Loopback, AllInterfaces] {
            assert_eq!(bind.in_effect(deployment), AllInterfaces);
        }
    }
}

#[tokio::test]
async fn settings_are_kept_whole_and_start_off_on_loopback() {
    let (_router, s) = browsing().await;
    let fresh = s.settings().await.unwrap();
    assert!(!fresh.enabled && fresh.login.is_none());
    assert_eq!(
        (fresh.port.get(), fresh.bind),
        (4444, BrowsingBind::Loopback)
    );
    for bind in [BrowsingBind::AllInterfaces, BrowsingBind::Loopback] {
        let settings = BrowsingSettings {
            enabled: true,
            port: NonZeroU16::MAX,
            bind,
            login: Some(BrowsingLogin {
                username: "amber-turtle".into(),
                password_hash: [7; 32],
            }),
        };
        s.save_settings(&settings).await.unwrap();
        assert!(s.settings().await.unwrap() == settings);
    }
}

#[tokio::test]
async fn a_book_is_replaced_whole_and_goes_with_browsing() {
    let (_router, s) = browsing().await;
    // Browsing off holds none, saved or not.
    assert!(!s.replace_book(held(1), vec![entry("a.i2p")]).await.unwrap());
    s.save_settings(&BrowsingSettings::default()).await.unwrap();
    assert!(!s.replace_book(held(1), vec![entry("a.i2p")]).await.unwrap());
    assert_eq!(s.book_release().await.unwrap(), None);

    s.save_settings(&enabled()).await.unwrap();
    // More than one statement binds.
    let many: Vec<_> = (0..40_000).map(|n| entry(&format!("n{n}.i2p"))).collect();
    assert!(s.replace_book(held(1), many).await.unwrap());
    assert!(s.book_b32("n39999.i2p").await.unwrap().is_some());
    let next = vec![entry("b.i2p"), entry("c.i2p")];
    assert!(s.replace_book(held(2), next).await.unwrap());
    assert_eq!(names(&s, None).await, ["b.i2p", "c.i2p"]);
    assert_eq!(s.book_release().await.unwrap(), Some(held(2)));

    // One it cannot hold leaves the one held.
    let twice = vec![entry("d.i2p"), entry("d.i2p")];
    assert!(s.replace_book(held(3), twice).await.is_err());
    let past = vec![entry("d.i2p"); MAX_BOOK_NAMES + 1];
    assert_eq!(
        s.replace_book(held(3), past).await,
        Err(I2pFault::NamesFull)
    );
    assert_eq!(names(&s, None).await, ["b.i2p", "c.i2p"]);
    assert_eq!(s.book_release().await.unwrap(), Some(held(2)));

    s.save_settings(&BrowsingSettings::default()).await.unwrap();
    assert!(names(&s, None).await.is_empty());
    assert_eq!(s.book_b32("b.i2p").await.unwrap(), None);
    assert_eq!(s.book_release().await.unwrap(), None);
}

#[tokio::test]
async fn a_page_is_bounded_and_a_filter_is_plain_text() {
    let (_router, s) = browsing().await;
    s.save_settings(&enabled()).await.unwrap();
    let mut book: Vec<_> = (100..400).map(|n| entry(&format!("site{n}.i2p"))).collect();
    book.extend(["a-b.i2p", "xn--a.i2p"].map(entry));
    s.replace_book(held(1), book).await.unwrap();

    let first = s.book_page(Some("site"), None, 2).await.unwrap();
    assert!(first.more);
    assert_eq!(first.rows, [site("site100.i2p"), site("site101.i2p")]);
    let next = s.book_page(Some("site"), Some("site101.i2p"), 2).await;
    assert_eq!(next.unwrap().rows[0], site("site102.i2p"));
    let last = s.book_page(Some("site"), Some("site398.i2p"), 2).await;
    let last = last.unwrap();
    assert!(!last.more);
    assert_eq!(last.rows, [site("site399.i2p")]);
    let most = s.book_page(None, None, usize::MAX).await.unwrap();
    assert_eq!((most.rows.len(), most.more), (MAX_BOOK_PAGE, true));

    assert_eq!(names(&s, Some("A-B")).await, ["a-b.i2p"]);
    for pattern in ["%", "_", "\\", "a%b", "a_b"] {
        assert!(names(&s, Some(pattern)).await.is_empty(), "{pattern}");
    }
}

#[tokio::test]
async fn a_name_the_routers_own_table_has_is_not_the_books_to_answer() {
    let (router, s) = browsing().await;
    s.save_settings(&enabled()).await.unwrap();
    s.replace_book(held(1), vec![entry("a.i2p"), entry("b.i2p")])
        .await
        .unwrap();
    // One the operator took out of a list keeps its row there.
    Sql::execute(
        router.sql.db.write_exec(),
        "INSERT INTO i2p_name (name, destination, target, origin) VALUES ('a.i2p', {}, {}, 3)",
        &[Arg::Text("a".repeat(516)), Arg::Text("a".repeat(44))],
    )
    .await
    .unwrap();
    assert_eq!(s.book_b32("a.i2p").await.unwrap(), None);
    assert!(s.book_b32("b.i2p").await.unwrap().is_some());
    assert_eq!(s.book_b32("c.i2p").await.unwrap(), None);
}
