// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Address commands for the real-driver contract tests. Cargo gives a
//! unit-test crate and the library used by its dev-dependency distinct
//! Rust types. Only this command boundary crosses between those builds.
//! This module has no router network provider, network ID or sockets.

use super::*;
use crate::RouteKey;

pub struct Bridge {
    opens: mpsc::Receiver<Open>,
    _caps: watch::Sender<Capabilities>,
}

pub struct Request(Open);
pub struct Session(Endpoint);

pub enum Operation {
    Connect {
        peer: [u8; 32],
        port: u16,
        first: Bytes,
        reply: oneshot::Sender<Result<Opened>>,
    },
    Listen {
        incoming: Incoming,
        reply: Listening,
    },
    BindDatagrams {
        port: u16,
        takes: weaver_i2p_proto::session::DatagramKinds,
        incoming: mpsc::Sender<Received>,
        reply: oneshot::Sender<Result<()>>,
    },
    SendDatagram {
        peer: [u8; 32],
        from_port: u16,
        to_port: u16,
        sender: Sender,
        payload: Bytes,
    },
}

/// The listener's side of a hand-off: one stream out at a time.
pub struct Incoming {
    tx: mpsc::UnboundedSender<(DestHash, Opened)>,
    handed: Arc<Handed>,
    ready: Arc<Notify>,
}

/// The listener closed.
#[derive(Debug)]
pub struct Closed;

impl Incoming {
    /// Hands `stream` over once the listener has taken the last one.
    pub async fn send(&self, peer: DestHash, stream: Opened) -> std::result::Result<(), Closed> {
        while !self.handed.may_hand(1) {
            tokio::select! {
                _=self.tx.closed()=>return Err(Closed),
                _=self.ready.notified()=>{},
            }
        }
        self.handed.hand();
        self.tx.send((peer, stream)).map_err(|_| {
            self.handed.taken();
            Closed
        })
    }

    pub async fn closed(&self) {
        self.tx.closed().await
    }
}

/// The answer to a listen.
pub struct Listening {
    reply: oneshot::Sender<Result<Arc<Notify>>>,
    ready: Arc<Notify>,
}

impl Listening {
    pub fn send(self, result: Result<()>) {
        let _ = self.reply.send(result.map(|()| self.ready));
    }
}

impl Bridge {
    pub fn bind() -> (RouterHandle, Self) {
        let generation = Generation(1);
        let (caps, route) = watch::channel(Capabilities {
            generation,
            route: Some(RouteKey([1; 32])),
            ipv4: None,
            ipv6: None,
        });
        let (handle, opens) =
            RouterHandle::bind(Budget::new(64).unwrap(), route, generation, 2).unwrap();
        (handle, Self { opens, _caps: caps })
    }

    pub async fn next_request(&mut self) -> Option<Request> {
        self.opens.recv().await.map(Request)
    }
}

impl Request {
    pub fn options(&self) -> Options {
        self.0.options
    }

    pub fn complete(self, result: Result<&[u8]>) -> Option<Session> {
        let accepted = result.is_ok();
        self.0.reply.send(result.map(Bytes::copy_from_slice)).ok()?;
        accepted.then_some(Session(self.0.endpoint))
    }
}

impl Session {
    pub async fn next_operation(&mut self) -> Option<Operation> {
        let command = tokio::select! {
            biased;
            _=self.0.owner.changed()=>return None,
            command=self.0.commands.recv()=>command?,
        };
        Some(match command {
            Command::Connect {
                peer,
                port,
                first,
                reply,
                ..
            } => Operation::Connect {
                peer: *peer.as_bytes(),
                port,
                first,
                reply,
            },
            Command::Listen {
                incoming,
                handed,
                reply,
            } => {
                let ready = Arc::new(Notify::new());
                Operation::Listen {
                    incoming: Incoming {
                        tx: incoming,
                        handed,
                        ready: ready.clone(),
                    },
                    reply: Listening { reply, ready },
                }
            }
            Command::BindDatagrams {
                port,
                takes,
                incoming,
                reply,
            } => Operation::BindDatagrams {
                port,
                takes,
                incoming,
                reply,
            },
            Command::SendDatagram(sent) => Operation::SendDatagram {
                peer: *sent.peer.as_bytes(),
                from_port: sent.from_port,
                to_port: sent.to_port,
                sender: sent.sender,
                payload: sent.payload,
            },
        })
    }
}

#[cfg(test)]
pub(crate) async fn released(handle: &RouterHandle, count: u32) {
    let _all = handle.slots.acquire_many(count).await.unwrap();
}
