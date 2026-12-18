// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Contract network. Only tunnel transport and floodfills are simulated.
//! Each address signs its own LeaseSet and exchanges encrypted garlic
//! messages with the receiving address's real stream driver.

use super::{
    pump::{Input, Out, Port, Pump},
    *,
};
use crate::{Env, RouteKey, RouterHash, worker::Workers};
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use weaver_i2p_proto::lease::Lease;

const NOW: u32 = 1_800_000_000;
struct Clock(Instant);

impl Env for Clock {
    fn now(&self) -> Instant {
        self.0
    }

    fn wall(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(u64::from(NOW))
    }

    fn fill(&mut self, bytes: &mut [u8]) {
        getrandom::fill(bytes).unwrap();
    }
}

pub struct Network {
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
    workers: Arc<Workers>,
    budget: Budget,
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
        if port.renew(vec![lease]).is_err() {
            return;
        }
        loop {
            let item = tokio::select! {
                _=end.changed()=>break,
                value=port.out.recv()=>value,
            };
            match item {
                Some(Out::Store(_, None)) => continue,
                Some(Out::Store(_, Some(record))) => {
                    self.members.lock().unwrap().insert(
                        hash,
                        Member {
                            record,
                            input: port.input.clone(),
                            listening: port.listening.clone(),
                        },
                    );
                    if port.published().is_err() {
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
                    let found = if let Ok(wire) = found {
                        let budget = self.budget.clone();
                        self.workers
                            .run_wait(Generation(1), 16384, move || {
                                let charge = budget
                                    .charge(Class::Directory, 2304)
                                    .map_err(|_| Error::Busy)?;
                                records::Validated::verify(peer, &wire, NOW, charge).map(Box::new)
                            })
                            .await
                            .unwrap()
                            .value
                    } else {
                        Err(Error::Unreachable)
                    };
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

impl Default for Network {
    fn default() -> Self {
        Self::new()
    }
}

impl Network {
    pub fn new() -> Self {
        let (route, caps) = watch::channel(Capabilities {
            generation: Generation(1),
            route: Some(RouteKey([7; 32])),
            ipv4: None,
            ipv6: None,
        });
        let budget = Budget::new(64).unwrap();
        let workers = Arc::new(Workers::new(budget.clone()).unwrap());
        let (handle, mut requests) =
            RouterHandle::bind(budget.clone(), caps, Generation(1), 8).unwrap();
        let control = Arc::new(Control {
            budget,
            workers: workers.clone(),
            held: watch::Sender::new(false),
            available: watch::Sender::new(true),
            end: watch::Sender::new(0),
            asked: Mutex::default(),
            members: Mutex::default(),
        });
        let state = control.clone();
        let sender = handle.clone();
        let root = tokio::spawn(async move {
            let now = Instant::now();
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
                let Ok((pump, port)) =
                    Pump::start(open, Clock(now), &sender, workers.clone(), Arc::default()).await
                else {
                    continue;
                };
                tokio::spawn(pump.run_loopback());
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

    pub fn handle(&self) -> RouterHandle {
        self.handle.clone()
    }
    pub fn hold_sessions(&self, hold: bool) {
        self.control.held.send_replace(hold);
    }
    pub fn set_available(&self, available: bool) {
        self.control.available.send_replace(available);
    }
    pub fn sessions_asked(&self) -> Vec<Options> {
        self.control.asked.lock().unwrap().clone()
    }
    pub async fn accepting(&self, hash: DestHash, open: bool) {
        let mut listening = self.control.members.lock().unwrap()[&hash]
            .listening
            .clone();
        listening.wait_for(|v| *v == open).await.unwrap();
    }
    pub fn end_sessions(&self) {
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
