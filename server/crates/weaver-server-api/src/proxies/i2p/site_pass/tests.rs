// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use SiteScripts::{Off, On};

fn session(n: u8) -> PassHolder {
    PassHolder {
        identity: CallerIdentity::Jwt([n; 32]),
        scope: CallerScope::Admin,
        evidence: NetworkRequestSecurityContext {
            peer: None,
            headers: Default::default(),
        },
    }
}

#[tokio::test(start_paused = true)]
async fn a_pass_is_one_sessions_to_one_site_until_it_ends() {
    let passes = I2pSitePasses::default();
    let pass = passes.give("a.i2p", session(1), On).unwrap();
    assert_eq!(pass.len(), 43);
    assert!(pass.bytes().all(|byte| byte.is_ascii_alphanumeric()));
    assert_eq!(passes.give("a.i2p", session(1), On).unwrap(), pass);
    let other_site = passes.give("b.i2p", session(1), On).unwrap();
    let other_session = passes.give("a.i2p", session(2), On).unwrap();
    assert!(pass != other_site && pass != other_session && other_site != other_session);

    let (holder, _) = passes.holder(&pass, "a.i2p").unwrap();
    assert!(holder.identity == CallerIdentity::Jwt([1; 32]));
    assert!(passes.holder(&pass, "b.i2p").is_none());
    assert!(passes.holder("", "a.i2p").is_none());

    passes.end(&pass);
    assert!(passes.holder(&pass, "a.i2p").is_none());
    assert!(passes.holder(&other_session, "a.i2p").is_some());

    // Each use starts the idle time over.
    let almost = SITE_PASS_IDLE - Duration::from_secs(1);
    tokio::time::advance(almost).await;
    assert!(passes.holder(&other_site, "b.i2p").is_some());
    tokio::time::advance(almost).await;
    assert!(passes.holder(&other_site, "b.i2p").is_some());
    assert!(passes.holder(&other_session, "a.i2p").is_none());

    passes.end_all();
    assert!(passes.holder(&other_site, "b.i2p").is_none());
}

#[test]
fn a_site_ends_with_every_pass_to_it_alone() {
    let passes = I2pSitePasses::default();
    let mine = passes.give("a.i2p", session(1), On).unwrap();
    let theirs = passes.give("a.i2p", session(2), On).unwrap();
    let other = passes.give("b.i2p", session(1), On).unwrap();
    let of = |pass: &str, host: &str| passes.holder(pass, host).map(|(_, scripts)| scripts);
    assert_eq!(of(&mine, "a.i2p"), Some(On));
    assert_eq!(passes.give("a.i2p", session(1), On).unwrap(), mine);

    passes.end_site("a.i2p");
    assert_eq!((of(&mine, "a.i2p"), of(&theirs, "a.i2p")), (None, None));
    assert_eq!(of(&other, "b.i2p"), Some(On));
    let next = passes.give("a.i2p", session(1), Off).unwrap();
    assert_ne!(next, mine);
    assert_eq!(of(&next, "a.i2p"), Some(Off));

    // What a pass allows never changes: another is given in its place.
    let changed = passes.give("a.i2p", session(1), On).unwrap();
    assert_ne!(changed, next);
    assert_eq!(
        (of(&next, "a.i2p"), of(&changed, "a.i2p")),
        (None, Some(On))
    );
}

// An open that read what a set had just stored has its pass before the set
// ends the others: that one holds, and is kept.
#[test]
fn a_set_site_keeps_the_passes_given_with_what_was_set() {
    let passes = I2pSitePasses::default();
    let before = passes.give("a.i2p", session(1), On).unwrap();
    let since = passes.give("a.i2p", session(2), Off).unwrap();
    let other = passes.give("b.i2p", session(1), On).unwrap();
    passes.end_site_but("a.i2p", Off);
    let of = |pass: &str, host: &str| passes.holder(pass, host).map(|(_, scripts)| scripts);
    assert_eq!(of(&before, "a.i2p"), None);
    assert_eq!(of(&since, "a.i2p"), Some(Off));
    assert_eq!(of(&other, "b.i2p"), Some(On));
}

#[tokio::test]
async fn a_pass_is_not_given_by_what_was_stored_before_the_sites_scripts_were_set() {
    let passes = I2pSitePasses::default();
    let old = passes.give("a.i2p", session(1), On).unwrap();
    // Set once this has read what was stored before, and before it gives.
    let reads = std::cell::Cell::new(0);
    let read = || {
        reads.set(reads.get() + 1);
        let first = reads.get() == 1;
        let passes = &passes;
        async move {
            if first {
                passes.end_site("a.i2p");
                Ok(On)
            } else {
                Ok(Off)
            }
        }
    };
    let given = passes.give_stored("a.i2p", session(1), read).await;
    let (pass, scripts) = given.unwrap().unwrap();
    assert_eq!((scripts, reads.get()), (Off, 2));
    assert_ne!(pass, old);
    assert!(passes.holder(&old, "a.i2p").is_none());
    assert_eq!(passes.holder(&pass, "a.i2p").unwrap().1, Off);

    // With nothing read, none is given, and the live one stays.
    let read = async || Err(store::I2pFault::Storage);
    assert!(passes.give_stored("b.i2p", session(1), read).await.is_err());
    assert!(passes.holder(&pass, "a.i2p").is_some());
}

#[tokio::test(start_paused = true)]
async fn one_pass_too_many_ends_the_one_unused_the_longest() {
    let passes = I2pSitePasses::default();
    let mut given = Vec::new();
    for n in 0..MAX_SITE_PASSES {
        let host = format!("s{n}.i2p");
        given.push((passes.give(&host, session(1), On).unwrap(), host));
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    // The first is used again, which leaves the second the oldest.
    assert!(passes.holder(&given[0].0, &given[0].1).is_some());
    passes.give("one-more.i2p", session(1), On).unwrap();
    let held = |(pass, host): &(String, String)| passes.holder(pass, host).is_some();
    assert!(held(&given[0]));
    assert!(!held(&given[1]));
    assert!(given[2..].iter().all(held));
}

fn magnet(name: &str) -> (AddSource, Told) {
    let told = Told {
        name: name.to_owned(),
        total: None,
    };
    (AddSource::Magnet(format!("magnet:?dn={name}")), told)
}

fn names(passes: &I2pSitePasses, n: u8, host: &str) -> Vec<String> {
    let held = passes.held(&CallerIdentity::Jwt([n; 32]), host);
    held.into_iter().map(|held| held.name).collect()
}

#[tokio::test(start_paused = true)]
async fn what_is_held_is_bounded_and_goes_with_its_time_or_its_pass() {
    let passes = I2pSitePasses::default();
    let pass = passes.give("a.i2p", session(1), On).unwrap();
    let hold = |pass: &str, host: &str, name: &str| {
        let (source, told) = magnet(name);
        passes.hold(pass, host, source, told)
    };
    assert!(!hold("wrong", "a.i2p", "x"));
    assert!(!hold(&pass, "b.i2p", "x"));
    assert!(hold(&pass, "a.i2p", "0"));
    tokio::time::advance(Duration::from_secs(1)).await;
    for n in 1..MAX_SITE_HELD {
        assert!(hold(&pass, "a.i2p", &n.to_string()));
    }
    assert_eq!(names(&passes, 1, "a.i2p"), ["0", "1", "2", "3"]);
    assert!(names(&passes, 1, "b.i2p").is_empty());
    assert!(names(&passes, 2, "a.i2p").is_empty());
    // One more ends the oldest.
    assert!(hold(&pass, "a.i2p", "4"));
    assert_eq!(names(&passes, 1, "a.i2p"), ["1", "2", "3", "4"]);

    // Its time up, it is let go of though nobody asks.
    let me = CallerIdentity::Jwt([1; 32]);
    let id = passes.held(&me, "a.i2p")[0].id.clone();
    let source = Arc::downgrade(&passes.held_source(&me, &id).unwrap());
    assert!(source.upgrade().is_some());
    tokio::time::advance(SITE_HELD_FOR - Duration::from_secs(1)).await;
    assert_eq!(names(&passes, 1, "a.i2p").len(), MAX_SITE_HELD);
    tokio::time::advance(Duration::from_secs(1)).await;
    while source.upgrade().is_some() {
        tokio::task::yield_now().await;
    }
    assert!(names(&passes, 1, "a.i2p").is_empty());

    assert!(hold(&pass, "a.i2p", "5"));
    passes.end_site("a.i2p");
    assert_eq!(passes.give("a.i2p", session(1), On).map(|_| ()), Some(()));
    assert!(names(&passes, 1, "a.i2p").is_empty());
}

#[tokio::test(start_paused = true)]
async fn the_torrents_held_for_every_pass_fit_one_bound() {
    let passes = I2pSitePasses::default();
    let hold = |n: u8, name: &str, bytes: usize| {
        let pass = passes.give("a.i2p", session(n), On).unwrap();
        let told = magnet(name).1;
        assert!(passes.hold(&pass, "a.i2p", AddSource::Metainfo(vec![0; bytes]), told));
    };
    hold(1, "first", 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    hold(2, "second", MAX_SITE_HELD_BYTES - 1);
    assert_eq!(names(&passes, 1, "a.i2p"), ["first"]);
    assert_eq!(names(&passes, 2, "a.i2p"), ["second"]);
    tokio::time::advance(Duration::from_secs(1)).await;
    hold(1, "third", 1);
    assert_eq!(names(&passes, 1, "a.i2p"), ["third"]);
    assert_eq!(names(&passes, 2, "a.i2p"), ["second"]);
}
