// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use SiteScripts::{Off, On};

const FIRST: SiteTab = SiteTab(0);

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
    let pass = passes.give("a.i2p", FIRST, session(1), On).unwrap();
    assert_eq!(pass.len(), 43);
    assert!(pass.bytes().all(|byte| byte.is_ascii_alphanumeric()));
    assert_eq!(passes.give("a.i2p", FIRST, session(1), On).unwrap(), pass);
    let other_site = passes.give("b.i2p", FIRST, session(1), On).unwrap();
    let other_session = passes.give("a.i2p", FIRST, session(2), On).unwrap();
    assert!(pass != other_site && pass != other_session && other_site != other_session);

    let (holder, ..) = passes.holder(&pass, "a.i2p").unwrap();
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
    let mine = passes.give("a.i2p", FIRST, session(1), On).unwrap();
    let theirs = passes.give("a.i2p", FIRST, session(2), On).unwrap();
    let other = passes.give("b.i2p", FIRST, session(1), On).unwrap();
    let of = |pass: &str, host: &str| passes.holder(pass, host).map(|(_, scripts, _)| scripts);
    assert_eq!(of(&mine, "a.i2p"), Some(On));
    assert_eq!(passes.give("a.i2p", FIRST, session(1), On).unwrap(), mine);

    passes.end_site("a.i2p");
    assert_eq!((of(&mine, "a.i2p"), of(&theirs, "a.i2p")), (None, None));
    assert_eq!(of(&other, "b.i2p"), Some(On));
    let next = passes.give("a.i2p", FIRST, session(1), Off).unwrap();
    assert_ne!(next, mine);
    assert_eq!(of(&next, "a.i2p"), Some(Off));

    // What a pass allows never changes: another is given in its place.
    let changed = passes.give("a.i2p", FIRST, session(1), On).unwrap();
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
    let before = passes.give("a.i2p", FIRST, session(1), On).unwrap();
    let since = passes.give("a.i2p", FIRST, session(2), Off).unwrap();
    let other = passes.give("b.i2p", FIRST, session(1), On).unwrap();
    passes.end_site_but("a.i2p", Off);
    let of = |pass: &str, host: &str| passes.holder(pass, host).map(|(_, scripts, _)| scripts);
    assert_eq!(of(&before, "a.i2p"), None);
    assert_eq!(of(&since, "a.i2p"), Some(Off));
    assert_eq!(of(&other, "b.i2p"), Some(On));
}

#[tokio::test]
async fn a_pass_is_not_given_by_what_was_stored_before_the_sites_scripts_were_set() {
    let passes = I2pSitePasses::default();
    let old = passes.give("a.i2p", FIRST, session(1), On).unwrap();
    // Set once this has read what was stored before, and before it gives.
    let reads = std::cell::Cell::new(0);
    let read = || {
        reads.set(reads.get() + 1);
        let first = reads.get() == 1;
        let passes = &passes;
        async move {
            if first {
                passes.end_site("a.i2p");
                Ok(SiteScriptsChoice::On)
            } else {
                Ok(SiteScriptsChoice::Off)
            }
        }
    };
    let look = PageLook::default();
    let given = passes
        .give_stored("a.i2p", FIRST, session(1), look, read)
        .await;
    let Given::Pass(pass, scripts) = given.unwrap() else {
        panic!("no pass was given");
    };
    assert_eq!((scripts, reads.get()), (Off, 2));
    assert_ne!(pass, old);
    assert!(passes.holder(&old, "a.i2p").is_none());
    assert_eq!(passes.holder(&pass, "a.i2p").unwrap().1, Off);

    // None is given to a site that nothing is chosen for.
    let read = async || Ok(SiteScriptsChoice::NotChosen);
    let given = passes
        .give_stored("b.i2p", FIRST, session(1), look, read)
        .await;
    assert!(matches!(given, Ok(Given::ScriptsNotChosen)));

    // With nothing read, none is given, and the live one stays.
    let read = async || Err(store::I2pFault::Storage);
    assert!(
        passes
            .give_stored("b.i2p", FIRST, session(1), look, read)
            .await
            .is_err()
    );
    assert!(passes.holder(&pass, "a.i2p").is_some());
}

#[tokio::test(start_paused = true)]
async fn one_pass_too_many_ends_the_one_unused_the_longest() {
    let passes = I2pSitePasses::default();
    let mut given = Vec::new();
    for n in 0..MAX_SITE_PASSES {
        let host = format!("s{n}.i2p");
        let holder = session(u8::from(n < MAX_HOLDER_PASSES));
        given.push((passes.give(&host, FIRST, holder, On).unwrap(), host));
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    // The first is used again, which leaves the second the oldest.
    assert!(passes.holder(&given[0].0, &given[0].1).is_some());
    passes.give("one-more.i2p", FIRST, session(2), On).unwrap();
    let held = |(pass, host): &(String, String)| passes.holder(pass, host).is_some();
    assert!(held(&given[0]));
    assert!(!held(&given[1]));
    assert!(given[2..].iter().all(held));
}

#[tokio::test(start_paused = true)]
async fn one_too_many_of_a_session_ends_one_of_its_own() {
    let passes = I2pSitePasses::default();
    let theirs = passes.give("a.i2p", FIRST, session(2), On).unwrap();
    let mut given = Vec::new();
    for n in 0..MAX_HOLDER_PASSES {
        tokio::time::advance(Duration::from_secs(1)).await;
        let host = format!("s{n}.i2p");
        given.push((passes.give(&host, FIRST, session(1), On).unwrap(), host));
    }
    tokio::time::advance(Duration::from_secs(1)).await;
    // The live one again is no more.
    let last = given.last().unwrap();
    let again = passes.give(&last.1, FIRST, session(1), On).unwrap();
    assert_eq!(again, last.0);
    let held = |(pass, host): &(String, String)| passes.holder(pass, host).is_some();
    let live = passes.live().len();
    assert_eq!(live, MAX_HOLDER_PASSES + 1);
    passes.give("s1.i2p", SiteTab(7), session(1), On).unwrap();
    assert!(!held(&given[0]));
    assert!(given[1..].iter().all(held));
    assert!(passes.holder(&theirs, "a.i2p").is_some());
}

#[test]
fn each_tab_on_a_site_has_a_pass_and_a_page_of_its_own() {
    assert_eq!(SiteTab::new(0), Some(FIRST));
    assert_eq!(SiteTab::new(7), Some(SiteTab(7)));
    for out in [-1, 8, 256, i32::MAX] {
        assert_eq!(SiteTab::new(out), None, "{out}");
    }
    let passes = I2pSitePasses::default();
    let second = SiteTab(1);
    let one = passes.give("a.i2p", FIRST, session(1), On).unwrap();
    let two = passes.give("a.i2p", second, session(1), On).unwrap();
    assert_ne!(one, two);
    assert_eq!(passes.give("a.i2p", FIRST, session(1), On).unwrap(), one);
    let page = |tab| {
        let me = CallerIdentity::Jwt([1; 32]);
        passes.page(&me, CallerScope::Admin, "a.i2p", tab)
    };
    let on = |at: Option<&str>, icon: Option<&str>| {
        Some(I2pSitePage {
            at: at.map(str::to_owned),
            icon: icon.map(str::to_owned),
            transitions: 0,
        })
    };
    let icon = PageIcon::default();
    passes.set_page(&one, "a.i2p", Some(("/1", icon.clone())));
    assert_eq!(page(FIRST), on(Some("/1"), None));
    let is_icon = |pass: &str, at: &str| passes.is_icon(pass, "a.i2p", at);
    assert!(is_icon(&one, "/favicon.ico") && !is_icon(&one, "/i"));
    // Noted as the page is read on, the first that is not too long.
    icon.note(&"i".repeat(MAX_SITE_PAGE_BYTES + 1));
    icon.note("/i");
    icon.note("/other");
    assert_eq!(page(FIRST), on(Some("/1"), Some("/i")));
    assert!(is_icon(&one, "/i") && !is_icon(&one, "/favicon.ico"));
    assert!(!is_icon(&two, "/i") && !is_icon(&two, "/favicon.ico"));
    assert!(!passes.is_icon(&one, "b.i2p", "/i"));
    assert_eq!(page(second), on(None, None));
    assert_eq!(page(SiteTab(2)), None);
    passes.set_page(&one, "a.i2p", Some(("/2", PageIcon::default())));
    assert_eq!(page(FIRST), on(Some("/2"), None));

    // Setting the site's scripts ends every tab's.
    passes.end_site("a.i2p");
    assert_eq!((page(FIRST), page(second)), (None, None));
}

#[tokio::test(start_paused = true)]
async fn who_follows_a_pass_is_told_of_its_end_unused() {
    let passes = I2pSitePasses::default();
    let pass = passes.give("a.i2p", FIRST, session(1), On).unwrap();
    let me = CallerIdentity::Jwt([1; 32]);
    let turns = passes.follow(&me, CallerScope::Admin, "a.i2p", FIRST);
    let mut told = Box::pin(passes.clone().told(turns.unwrap()));
    passes.sets_out(&pass, "a.i2p", None);
    let told_of = |transitions, arrived| {
        Some(I2pSiteTransition {
            transitions,
            arrived,
        })
    };
    assert_eq!(told.next().await, told_of(1, false));
    // The page it set out for begins to arrive, which is told once.
    passes.arrives(&pass, "a.i2p");
    passes.arrives(&pass, "a.i2p");
    assert_eq!(told.next().await, told_of(1, true));
    // Setting out again, none has.
    passes.sets_out(&pass, "a.i2p", None);
    assert_eq!(told.next().await, told_of(2, false));
    // Nothing else looks at the passes.
    assert_eq!(told.next().await, None);
}

#[test]
fn a_kept_page_unpacks_to_what_was_sent_or_not_at_all() {
    let pack = |sent: &[u8]| KeptPage::pack(HeaderMap::new(), PageIcon::default(), sent);
    let mixed: Vec<u8> = (0..200_000_u32).flat_map(u32::to_le_bytes).collect();
    for sent in [&b""[..], b"<p>\xff\0", &mixed] {
        assert_eq!(pack(sent).unwrap().unpack().unwrap(), sent);
    }
    assert!(pack(&vec![b'a'; MAX_KEPT_PAGE_BYTES]).is_some());
    assert!(pack(&vec![b'a'; MAX_KEPT_PAGE_BYTES + 1]).is_none());

    let page = pack(&mixed).unwrap();
    for length in [0, 1, mixed.len() - 1, mixed.len() + 1] {
        let page = KeptPage {
            length,
            ..page.clone()
        };
        assert!(page.unpack().is_none(), "{length}");
    }
    for packed in [
        Vec::new(),
        b"none of it".to_vec(),
        page.packed[..page.packed.len() / 2].to_vec(),
    ] {
        let page = KeptPage {
            packed: Arc::new(packed),
            ..page.clone()
        };
        assert!(page.unpack().is_none());
    }
}

#[test]
fn the_pages_kept_for_a_pass_fit_its_bounds() {
    let passes = I2pSitePasses::default();
    let pass = passes.give("a.i2p", FIRST, session(1), On).unwrap();
    // One that takes `bytes` packed, however many were sent.
    let keep = |at: &str, bytes: usize| {
        let page = KeptPage {
            headers: HeaderMap::new(),
            icon: PageIcon::default(),
            packed: Arc::new(vec![0; bytes]),
            length: MAX_KEPT_PAGE_BYTES,
        };
        passes.keep(&pass, "a.i2p", at, page);
    };
    let me = CallerIdentity::Jwt([1; 32]);
    let mark = |at: &str| passes.revisit(&me, CallerScope::Admin, "a.i2p", FIRST, at);
    let kept = || {
        let live = passes.live();
        let kept = live[0].kept.iter().map(|(at, _)| at.clone());
        kept.collect::<Vec<_>>()
    };
    for n in 0..MAX_KEPT_PAGES {
        keep(&n.to_string(), 1);
    }
    assert_eq!(kept().len(), MAX_KEPT_PAGES);
    // The first is shown again, which leaves the second the oldest.
    assert!(mark("0"));
    assert!(passes.sets_out(&pass, "a.i2p", Some("0")).is_some());
    keep("one more", 1);
    assert_eq!(kept().len(), MAX_KEPT_PAGES);
    assert_eq!(kept()[0], "2");
    assert_eq!(kept()[MAX_KEPT_PAGES - 2..], ["0", "one more"]);
    // Kept again, it is the one that was given last.
    keep("3", 2);
    assert_eq!(kept().len(), MAX_KEPT_PAGES);
    assert_eq!(kept()[..2], ["2", "4"]);
    assert_eq!(kept()[MAX_KEPT_PAGES - 1], "3");

    keep("over", MAX_KEPT_BYTES + 1);
    assert_eq!(kept().len(), MAX_KEPT_PAGES);
    for n in 0..4 {
        keep(&format!("large{n}"), MAX_KEPT_BYTES / 4);
    }
    assert_eq!(kept(), ["large0", "large1", "large2", "large3"]);
    keep("small", 1);
    assert_eq!(kept(), ["large1", "large2", "large3", "small"]);

    // One mark at a time, for the next page alone.
    assert!(mark("large1") && mark("small"));
    assert!(passes.sets_out(&pass, "a.i2p", Some("large1")).is_none());
    assert!(passes.sets_out(&pass, "a.i2p", Some("small")).is_none());
    assert!(mark("small") && !mark("large0"));
    assert!(passes.sets_out(&pass, "a.i2p", Some("small")).is_none());
    assert!(mark("small"));
    assert!(passes.sets_out(&pass, "a.i2p", None).is_none());
    assert!(passes.sets_out(&pass, "a.i2p", Some("small")).is_none());

    // They go with the pass.
    let packed = Arc::downgrade(&passes.live()[0].kept[0].1.packed);
    assert!(packed.upgrade().is_some());
    passes.end_site("a.i2p");
    assert!(packed.upgrade().is_none());
    keep("late", 1);
    assert!(!mark("late"));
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
    let pass = passes.give("a.i2p", FIRST, session(1), On).unwrap();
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
    assert_eq!(
        passes.give("a.i2p", FIRST, session(1), On).map(|_| ()),
        Some(())
    );
    assert!(names(&passes, 1, "a.i2p").is_empty());
}

#[tokio::test(start_paused = true)]
async fn the_torrents_held_for_every_pass_fit_one_bound() {
    let passes = I2pSitePasses::default();
    let hold = |n: u8, name: &str, bytes: usize| {
        let pass = passes.give("a.i2p", FIRST, session(n), On).unwrap();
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

#[test]
fn a_pass_keeps_its_look_and_one_in_another_ends_it() {
    let passes = I2pSitePasses::default();
    let of = |pass: &str| passes.holder(pass, "a.i2p").map(|(_, _, look)| look);
    let give = |look| {
        let pass = passes.give_in_look("a.i2p", FIRST, session(1), On, look);
        pass.unwrap()
    };
    let theirs = passes.give("a.i2p", FIRST, session(2), On).unwrap();
    let mut last = passes.give("a.i2p", FIRST, session(1), On).unwrap();
    assert_eq!(of(&last), Some(PageLook::default()));
    assert_eq!(give(PageLook::default()), last);
    for (colors, scheme) in [
        (I2pSiteColors::Rewritten, I2pColorScheme::Dark),
        (I2pSiteColors::Rewritten, I2pColorScheme::Light),
        (I2pSiteColors::DarkReader, I2pColorScheme::Light),
        (I2pSiteColors::DarkReader, I2pColorScheme::Dark),
        (I2pSiteColors::Sites, I2pColorScheme::Dark),
    ] {
        let look = PageLook { colors, scheme };
        let next = give(look);
        assert_ne!(next, last);
        assert_eq!((of(&last), of(&next)), (None, Some(look)));
        assert_eq!(give(look), next);
        last = next;
    }
    assert_eq!(of(&theirs), Some(PageLook::default()));
}

#[test]
fn the_library_runs_toward_dark_alone() {
    use super::super::page_look::PageColors;
    use {I2pColorScheme as Scheme, I2pSiteColors as Colors};
    for (colors, scheme, done) in [
        (Colors::Sites, Scheme::Light, PageColors::Sites),
        (Colors::Sites, Scheme::Dark, PageColors::Sites),
        (
            Colors::Rewritten,
            Scheme::Light,
            PageColors::Rewritten(Scheme::Light),
        ),
        (
            Colors::Rewritten,
            Scheme::Dark,
            PageColors::Rewritten(Scheme::Dark),
        ),
        (
            Colors::DarkReader,
            Scheme::Light,
            PageColors::Rewritten(Scheme::Light),
        ),
        (Colors::DarkReader, Scheme::Dark, PageColors::Library),
    ] {
        assert_eq!(PageLook { colors, scheme }.page_colors(), done);
    }
}
