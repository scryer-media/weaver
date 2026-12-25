// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    Family, tunnels,
    udp::{Event, Hub},
};

pub(super) enum Path {
    Tcp(Box<Link>),
    Udp(Box<Hub>, u64),
}

impl tunnels::sealed::Authenticated for Path {}
impl Transport for Path {
    fn generation(&self) -> Generation {
        match self {
            Self::Tcp(t) => t.generation(),
            Self::Udp(h, _) => h.generation(),
        }
    }
    fn peer(&self) -> RouterHash {
        match self {
            Self::Tcp(t) => t.peer(),
            Self::Udp(h, id) => h.link(*id).unwrap().peer(),
        }
    }
    fn enqueue(
        &mut self,
        env: &impl Env,
        wire: Vec<u8>,
    ) -> std::result::Result<(), tunnels::Error> {
        match self {
            Self::Tcp(t) => t.enqueue(env, wire),
            Self::Udp(h, id) => h
                .writable(*id)
                .map_err(|_| tunnels::Error::Full)?
                .enqueue(env, wire),
        }
    }
    fn enqueue_shared(
        &mut self,
        env: &impl Env,
        wire: &Bytes,
    ) -> std::result::Result<(), tunnels::Error> {
        self.enqueue(env, wire.to_vec())
    }
}

impl Path {
    pub(super) async fn open(
        tcp: &Tcp,
        peer: &Verified,
        signed: Bytes,
        keys: (X25519, [u8; 32]),
        limit: Option<u16>,
    ) -> Self {
        let Some(max) = limit else {
            return Self::Tcp(Box::new(
                tcp.connect_verified(&Lab, peer, Entropy::draw(&mut Lab))
                    .await
                    .unwrap(),
            ));
        };
        let mut hub = Hub::open(tcp, Family::V4, 8, signed, keys)
            .await
            .unwrap()
            .unwrap();
        let id = hub.start_connect(&mut Lab, peer, None).unwrap();
        match hub.next(&mut Lab).await.unwrap() {
            Event::Connected { id: live, .. } => assert_eq!(id, live),
            Event::Ended { reason, .. } => panic!("SSU2 establishment: {reason}"),
            _ => panic!("unexpected event before establishment"),
        }
        let link = hub.link(id).unwrap();
        assert_eq!(link.peer(), peer.hash());
        assert_eq!(link.version(), if max >= 1290 { 4 } else { 3 });
        assert!(link.observed().is_some());
        eprintln!(
            "SSU2 version {} payload {} established",
            link.version(),
            link.limit().bytes()
        );
        Self::Udp(Box::new(hub), id)
    }
    pub(super) async fn flush(&mut self) {
        match self {
            Self::Tcp(t) => t.flush(&Lab).await.unwrap(),
            Self::Udp(h, _) => h.flush(&mut Lab).await.unwrap(),
        }
    }
    pub(super) async fn next(&mut self, kind: MessageType) -> Vec<Vec<u8>> {
        match self {
            Self::Tcp(t) => circuits::next(t, kind).await,
            Self::Udp(h, id) => loop {
                match h.next(&mut Lab).await.unwrap() {
                    Event::Messages { id: live, batch } => {
                        assert_eq!(live, *id);
                        let items: Vec<_> = batch
                            .into_iter()
                            .filter_map(|msg| {
                                (Message::parse(Header::Short, &msg.bytes, 65535)
                                    .unwrap()
                                    .kind
                                    == kind)
                                    .then(|| msg.bytes.to_vec())
                            })
                            .collect();
                        if !items.is_empty() {
                            return items;
                        }
                    }
                    Event::Ended { reason, .. } => panic!("SSU2 disconnected: {reason}"),
                    _ => {}
                }
            },
        }
    }
}
