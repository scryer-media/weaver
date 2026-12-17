// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Fake, Lab};
use crate::{
    bootstrap::{
        self,
        tests::{Files, NOW, signer},
    },
    budget::Budget,
    driver::{Error, Router, Seed},
    recovery::Clear,
    tcp::Limits,
};
use std::{sync::Arc, time::Duration};

fn driver(lab: &Lab, sources: &'static [u32], store: Arc<Fake>) -> Router {
    Router::new(
        Arc::new(lab.net.clone()),
        Arc::new(Files(sources)),
        store,
        Budget::new(64).unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn signed_bootstrap_to_clean_restart_and_independent_resets() {
    let mut lab = Lab::new();
    lab.sim
        .advance(Duration::from_millis(NOW - super::NOW * 1000));
    let mut router = driver(&lab, &[1, 2], lab.db.clone());
    let mut first = router
        .start(&mut lab.env, Limits::default(), false)
        .await
        .unwrap();
    let hash = first.hash();
    assert_eq!(first.known(), 0);
    assert!(matches!(
        first.seed(&lab.env, &[signer()]).await.unwrap(),
        Seed::Imported {
            added: 2,
            single_source: false,
            ..
        }
    ));
    assert!(matches!(
        first.seed(&lab.env, &[]).await.unwrap(),
        Seed::Ready
    ));
    first.shutdown(&lab.env).await.unwrap();
    assert_eq!(lab.db.0.lock().unwrap().routers.len(), 2);
    let mut second = router
        .start(&mut lab.env, Limits::default(), false)
        .await
        .unwrap();
    assert_eq!(second.hash(), hash);
    assert_eq!(second.known(), 2);
    second.clear(Clear::History).await.unwrap();
    assert_eq!(second.known(), 2);
    second.shutdown(&lab.env).await.unwrap();
    let mut reset = router
        .start(&mut lab.env, Limits::default(), true)
        .await
        .unwrap();
    assert_ne!(reset.hash(), hash);
    assert_eq!(reset.known(), 2);
    reset.clear(Clear::Routers).await.unwrap();
    assert_eq!(reset.known(), 0);
    assert!(lab.db.0.lock().unwrap().routers.is_empty());
    lab.net.change(None);
    assert!(matches!(
        reset.seed(&lab.env, &[signer()]).await,
        Err(Error::Route)
    ));
}

#[tokio::test]
async fn threshold_and_retry_use_the_injected_clock() {
    let mut lab = Lab::new();
    let mut router = driver(&lab, &[0], lab.db.clone());
    let mut active = router
        .start(&mut lab.env, Limits::default(), false)
        .await
        .unwrap();
    assert!(matches!(
        active.seed(&lab.env, &[signer()]).await,
        Err(Error::Bootstrap(bootstrap::Error::Failed(_)))
    ));
    assert!(matches!(
        active.seed(&lab.env, &[]).await,
        Ok(Seed::Waiting(_))
    ));
    lab.sim.advance(Duration::from_secs(30));
    for _ in 0..49 {
        active.directory().direct(lab.peer()).unwrap();
    }
    assert!(matches!(
        active.seed(&lab.env, &[signer()]).await,
        Err(Error::Bootstrap(bootstrap::Error::Failed(_)))
    ));
    active.directory().direct(lab.peer()).unwrap();
    assert!(matches!(active.seed(&lab.env, &[]).await, Ok(Seed::Ready)));
}
