// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Contract network. Only tunnel transport and floodfills are simulated.
//! Each address signs its own LeaseSet and exchanges encrypted garlic
//! messages with the receiving address's real stream driver.

use super::{
    pump::{Input, Out, Port, Pump},
    *,
};
use crate::{RouteKey, RouterHash, sim::Simulation, tcp::worker::Workers};
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, UNIX_EPOCH},
};
use weaver_i2p_proto::lease::Lease;

const NOW: u32 = 1_800_000_000;
pub(super) struct Network {
    handle: RouterHandle,
    _route: watch::Sender<Capabilities>,
    root: tokio::task::JoinHandle<()>,
    control: Arc<Control>,
}

struct Member {
    input: mpsc::Sender<Input>,
    record: Bytes,
    listening: watch::Receiver<bool>,
}

struct Control {
    held: watch::Sender<bool>,
    available: watch::Sender<bool>,
    end: watch::Sender<u64>,
    asked: Mutex<Vec<Options>>,
    members: Mutex<HashMap<DestHash, Member>>,
}

impl Control {
    async fn forward(self: Arc<Self>, mut port: Port, mut end: watch::Receiver<u64>, id: u32) {
        let hash = port.owner;
        let lease = Lease {
            gateway: RouterHash::new(*hash.as_bytes()),
            tunnel: id,
            expires: NOW + 600,
        };
        port.input.send(Input::Leases(vec![lease])).await.unwrap();
        loop {
            let item = tokio::select! {
                _=end.changed()=>break,
                value=port.out.recv()=>value,
            };
            match item {
                Some(Out::Store(record)) => {
                    self.members.lock().unwrap().insert(
                        hash,
                        Member {
                            record,
                            input: port.input.clone(),
                            listening: port.listening.clone(),
                        },
                    );
                    if port.input.send(Input::Published).await.is_err() {
                        break;
                    }
                }
                Some(Out::Lookup(peer)) => {
                    let found = self
                        .members
                        .lock()
                        .unwrap()
                        .get(&peer)
                        .filter(|p| !p.input.is_closed())
                        .map(|p| p.record.clone())
                        .ok_or(Error::Unreachable);
                    if port.input.send(Input::Lookup(peer, found)).await.is_err() {
                        break;
                    }
                }
                Some(Out::Packet(packet, charge)) => {
                    let target = DestHash::new(*packet.gateway.gateway.as_bytes());
                    if let Some(member) = self.members.lock().unwrap().get(&target) {
                        let _ = member.input.try_send(Input::Packet(packet.wire, charge));
                    }
                }
                None => break,
            }
        }
        self.members.lock().unwrap().remove(&hash);
    }
}

impl Network {
    pub(super) fn new() -> Self {
        let (route, caps) = watch::channel(Capabilities {
            generation: Generation(1),
            route: Some(RouteKey([7; 32])),
            ipv4: None,
            ipv6: None,
        });
        let budget = Budget::new(64).unwrap();
        let workers = Arc::new(Workers::new(budget.clone()).unwrap());
        let (handle, mut requests) = RouterHandle::bind(budget, caps, Generation(1), 8).unwrap();
        let control = Arc::new(Control {
            held: watch::Sender::new(false),
            available: watch::Sender::new(true),
            end: watch::Sender::new(0),
            asked: Mutex::default(),
            members: Mutex::default(),
        });
        let state = control.clone();
        let sender = handle.clone();
        let root = tokio::spawn(async move {
            let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(u64::from(NOW)));
            let mut sequence = 0u32;
            while let Some(open) = requests.recv().await {
                state.asked.lock().unwrap().push(open.options);
                let mut held = state.held.subscribe();
                let _ = held.wait_for(|value| !*value).await;
                if !*state.available.borrow() {
                    let _ = open.reply.send(Err(Error::Down));
                    continue;
                }
                sequence += 1;
                let end = state.end.subscribe();
                let (pump, port) =
                    Pump::start(open, sim.env(u64::from(sequence)), &sender, workers.clone())
                        .await
                        .unwrap();
                tokio::spawn(pump.run());
                tokio::spawn(state.clone().forward(port, end, sequence));
            }
        });
        Self {
            handle,
            _route: route,
            root,
            control,
        }
    }

    pub(super) fn handle(&self) -> RouterHandle {
        self.handle.clone()
    }
    pub(super) fn hold_sessions(&self, hold: bool) {
        self.control.held.send_replace(hold);
    }
    pub(super) fn set_available(&self, available: bool) {
        self.control.available.send_replace(available);
    }
    pub(super) fn sessions_asked(&self) -> Vec<Options> {
        self.control.asked.lock().unwrap().clone()
    }
    pub(super) async fn accepting(&self, hash: DestHash, open: bool) {
        let mut listening = self.control.members.lock().unwrap()[&hash]
            .listening
            .clone();
        listening.wait_for(|v| *v == open).await.unwrap();
    }
    pub(super) fn end_sessions(&self) {
        self.control.end.send_modify(|n| *n += 1);
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        self.end_sessions();
        self.root.abort()
    }
}

#[tokio::test]
async fn address_streams_carry_bytes_over_encrypted_packets() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let network = Network::new();
    let handle = network.handle();
    let a = handle.open_address(Options::default()).await.unwrap();
    let b = handle.open_address(Options::default()).await.unwrap();
    let mut listener = b.listen().await.unwrap();
    let mut outgoing = a.connect_hash(b.local().unwrap().1, 80).await.unwrap();
    let (peer, mut incoming) = listener.accept().await.unwrap();
    assert_eq!(peer, a.local().unwrap().1);
    outgoing.write_all(b"test").await.unwrap();
    let mut got = [0; 4];
    incoming.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"test");
    incoming.write_all(b"back").await.unwrap();
    outgoing.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"back");
    network.end_sessions();
    a.closed().await;
    b.closed().await;
}
