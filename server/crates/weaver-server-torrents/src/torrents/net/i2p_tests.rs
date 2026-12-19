// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use tokio::sync::watch;
use weaver_tunnel::TunnelError;
use weaver_tunnel::i2p::{I2pLeg, Peer, SessionState};
use weaver_tunnel::pipe::{DialError, Dialed, InboundListener};

// A leg that knows no tracker named `missing.i2p`, and is asked nothing
// else.
struct NamedOnly;

#[async_trait::async_trait]
impl I2pLeg for NamedOnly {
    fn check_tracker_name(&self, host: &str) -> Result<(), weaver_tunnel::i2p::UnknownTrackerName> {
        if host == "missing.i2p" {
            return Err(weaver_tunnel::i2p::UnknownTrackerName);
        }
        Ok(())
    }
    fn session_state(&self) -> watch::Receiver<SessionState> {
        watch::channel(SessionState::Down).1
    }
    fn capabilities(&self) -> weaver_tunnel::i2p::session::Capabilities {
        weaver_tunnel::i2p::session::Capabilities::default()
    }
    async fn open(&self, _: Peer<'_>, _: u16) -> Result<Dialed, DialError> {
        panic!("unexpected open")
    }
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        panic!("unexpected listen")
    }
}

#[test]
fn missing_tracker_name_survives_the_route_without_building_an_http_client() {
    use super::{LegClients, LegKind};
    use weaver_torrent::{
        AnnounceError, AnnounceErrorKind, ClientShape, ClientUse, HttpClients, HttpTarget,
    };
    use weaver_tunnel::pipe::{Dialer, Revocable, Target};

    struct Stage(Arc<NamedOnly>);
    #[async_trait::async_trait]
    impl Dialer for Stage {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn I2pLeg>> {
            Some(self.0.clone())
        }
        async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
            panic!("unexpected dial")
        }
        fn budget(&self) -> std::time::Duration {
            std::time::Duration::ZERO
        }
        fn describe(&self) -> String {
            "test".into()
        }
    }
    let leg = Arc::new(NamedOnly);
    let clients = LegClients::new(
        || panic!("unexpected HTTP client"),
        None,
        LegKind::Ladder,
        Arc::new(Revocable::new(Arc::new(Stage(leg)))),
    );
    let target = HttpTarget {
        host: "missing.i2p",
        port: 80,
        addrs: &[],
    };
    let shape = ClientShape::of(ClientUse::Tracker { title_case: false });
    let error = clients.client(Some(target), &shape).unwrap_err();
    assert_eq!(
        AnnounceError::from(&error).kind,
        AnnounceErrorKind::UnknownI2pName
    );
    assert_eq!(clients.built(), 0);
}
