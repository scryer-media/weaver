// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use tokio::sync::watch;
use weaver_tunnel::TunnelError;
use weaver_tunnel::i2p::{I2pLeg, Peer, SessionState};
use weaver_tunnel::pipe::{DialError, Dialed, InboundListener};

// A leg's I2P that is asked nothing.
struct NamedOnly;

#[async_trait::async_trait]
impl I2pLeg for NamedOnly {
    fn session_state(&self) -> watch::Receiver<SessionState> {
        watch::channel(SessionState::Down).1
    }
    fn capabilities(&self) -> weaver_tunnel::i2p::session::Capabilities {
        weaver_tunnel::i2p::session::Capabilities::default()
    }
    async fn open(
        &self,
        _: Peer<'_>,
        _: u16,
        _: weaver_tunnel::i2p::session::Caller,
        _: weaver_tunnel::i2p::session::FirstBytes<'_>,
    ) -> Result<Dialed, DialError> {
        panic!("unexpected open")
    }
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        panic!("unexpected listen")
    }
    async fn bind_datagrams(
        &self,
        _port: u16,
        _takes: weaver_tunnel::i2p::session::DatagramKinds,
    ) -> Result<Box<dyn weaver_tunnel::i2p::I2pDatagrams>, weaver_tunnel::pipe::DialError> {
        Err(weaver_tunnel::i2p::unsupported_datagrams())
    }
}

// A leg that reaches I2P builds no client: a host off I2P, or any host at
// all, is refused before a client is built, as the route cannot reach it.
#[test]
fn a_leg_on_i2p_builds_no_http_client() {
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
    let tracker = ClientShape::of(ClientUse::Tracker { title_case: false });
    for (host, shape) in [
        ("tracker.example", &tracker),
        ("192.0.2.1", &tracker),
        ("tracker.i2p", &tracker),
        ("seed.example", &ClientShape::FETCH),
        ("gateway.example", &ClientShape::GATEWAY),
    ] {
        let target = HttpTarget {
            host,
            port: 80,
            addrs: &[],
        };
        let error = clients.client(Some(target), shape).unwrap_err();
        assert_eq!(
            AnnounceError::from(&error).kind,
            AnnounceErrorKind::Skipped,
            "{host}"
        );
    }
    assert!(clients.client(None, &ClientShape::FETCH).is_err());
    assert_eq!(clients.built(), 0);
}
