// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A route's I2P leg for tests of HTTP to I2P hosts, here and in the crates
// that ask for it: it reaches one loopback listener and nothing else.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::watch;

use crate::TunnelError;
use crate::i2p::session::{Caller, Capabilities, DatagramKinds, Fault, FirstBytes};
use crate::i2p::{B32Host, I2pDatagrams, I2pLeg, Peer, SessionState, unsupported_datagrams};
use crate::pipe::{DialError, Dialed, DialedStream, InboundListener};

/// The hosts a test leg was asked for: name, port, and the addresses given.
pub type Asked = Arc<Mutex<Vec<(String, u16, Vec<IpAddr>)>>>;

/// A route's I2P leg whose every stream opens at one loopback listener.
/// It records each host it was asked for, by name, or by the `.b32.i2p`
/// name of the hash it was handed, with the port; it is the only thing
/// that reaches the listener.
pub struct Hosted {
    at: SocketAddr,
    /// The hosts asked for, with their ports, and no address.
    pub asked: Asked,
    state: watch::Sender<SessionState>,
    /// What each open answers while it is set.
    pub refuse: Mutex<Option<Fault>>,
    /// While it holds, an open waits before its stream opens.
    pub hold: watch::Sender<bool>,
    /// The opens asked of it.
    pub opens: watch::Sender<usize>,
    /// Whom each open was for, in order.
    pub callers: Arc<Mutex<Vec<Caller>>>,
}

impl Hosted {
    pub fn at(at: SocketAddr) -> Self {
        Self {
            at,
            asked: Arc::default(),
            state: watch::Sender::new(SessionState::Down),
            refuse: Mutex::new(None),
            hold: watch::Sender::new(false),
            opens: watch::Sender::new(0),
            callers: Arc::default(),
        }
    }

    /// The names asked for, in order.
    pub fn hosts(&self) -> Vec<String> {
        self.asked
            .lock()
            .iter()
            .map(|(host, ..)| host.clone())
            .collect()
    }
}

#[async_trait::async_trait]
impl I2pLeg for Hosted {
    fn session_state(&self) -> watch::Receiver<SessionState> {
        self.state.subscribe()
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }

    async fn open(
        &self,
        peer: Peer<'_>,
        port: u16,
        caller: Caller,
        _: FirstBytes<'_>,
    ) -> Result<Dialed, DialError> {
        let host = match peer {
            Peer::Hash(hash) => hash.b32_host(),
            Peer::Destination(destination) => destination.hash().b32_host(),
            Peer::Name(name) => name.to_owned(),
        };
        self.asked.lock().push((host, port, Vec::new()));
        self.callers.lock().push(caller);
        self.opens.send_modify(|opens| *opens += 1);
        let mut hold = self.hold.subscribe();
        hold.wait_for(|held| !*held).await.unwrap();
        if let Some(fault) = *self.refuse.lock() {
            return Err(DialError::I2p(fault));
        }
        let socket = crate::test_support::loopback::connect(self.at)
            .await
            .expect("the test's host listens");
        Ok(Dialed {
            stream: DialedStream::Socket(socket),
            outcome: Arc::default(),
            path: Default::default(),
            peer: None,
            source: None,
            setup: None,
            read_mark: None,
        })
    }

    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        panic!("nothing listens on the test's leg")
    }
    async fn bind_datagrams(
        &self,
        _port: u16,
        _takes: DatagramKinds,
    ) -> Result<Box<dyn I2pDatagrams>, DialError> {
        Err(unsupported_datagrams())
    }
}
