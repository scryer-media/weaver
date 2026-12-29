// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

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
    let pass = passes.give("a.i2p", session(1)).unwrap();
    assert_eq!(pass.len(), 43);
    assert!(pass.bytes().all(|byte| byte.is_ascii_alphanumeric()));
    assert_eq!(passes.give("a.i2p", session(1)).unwrap(), pass);
    let other_site = passes.give("b.i2p", session(1)).unwrap();
    let other_session = passes.give("a.i2p", session(2)).unwrap();
    assert!(pass != other_site && pass != other_session && other_site != other_session);

    let holder = passes.holder(&pass, "a.i2p").unwrap();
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

#[tokio::test(start_paused = true)]
async fn one_pass_too_many_ends_the_one_unused_the_longest() {
    let passes = I2pSitePasses::default();
    let mut given = Vec::new();
    for n in 0..MAX_SITE_PASSES {
        let host = format!("s{n}.i2p");
        given.push((passes.give(&host, session(1)).unwrap(), host));
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    // The first is used again, which leaves the second the oldest.
    assert!(passes.holder(&given[0].0, &given[0].1).is_some());
    passes.give("one-more.i2p", session(1)).unwrap();
    let held = |(pass, host): &(String, String)| passes.holder(pass, host).is_some();
    assert!(held(&given[0]));
    assert!(!held(&given[1]));
    assert!(given[2..].iter().all(held));
}
