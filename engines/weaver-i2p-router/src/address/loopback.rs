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
    sync::{
        Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use weaver_i2p_proto::lease::Lease;

const NOW: u32 = 1_800_000_000;
struct Clock(Instant, Arc<AtomicU32>);

impl Env for Clock {
    fn now(&self) -> Instant {
        self.0
    }

    fn wall(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(u64::from(self.1.load(Ordering::Relaxed)))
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
    renew: mpsc::Sender<oneshot::Sender<()>>,
}

struct Control {
    wall: Arc<AtomicU32>,
    workers: Arc<Workers>,
    budget: Budget,
    held: watch::Sender<bool>,
    available: watch::Sender<bool>,
    end: watch::Sender<u64>,
    asked: Mutex<Vec<Options>>,
    members: Mutex<HashMap<DestHash, Member>>,
}

/// The caller's answer to an open, and the pump's. The pump answers once its
/// first signed store has gone out; the caller is answered once this
/// network has that record, so a peer opened after it always finds it.
struct Opening {
    caller: Option<oneshot::Sender<Result<Bytes>>>,
    answer: oneshot::Receiver<Result<Bytes>>,
    answered: Option<Result<Bytes>>,
}

impl Opening {
    fn hand(&mut self, registered: bool) {
        let ready = match &self.answered {
            None => false,
            Some(answer) => registered || answer.is_err(),
        };
        if let Some(caller) = self.caller.take_if(|_| ready) {
            let _ = caller.send(self.answered.take().unwrap());
        }
    }
}

impl Control {
    async fn forward(
        self: Arc<Self>,
        mut port: Port,
        mut end: watch::Receiver<u64>,
        id: u32,
        mut opening: Opening,
    ) {
        let hash = port.owner;
        let mut registered = false;
        let mut lease = Lease {
            gateway: RouterHash::new(*hash.as_bytes()),
            tunnel: id,
            expires: self.wall.load(Ordering::Relaxed) + 600,
        };
        let (renew, mut renewals) = mpsc::channel::<oneshot::Sender<()>>(1);
        let mut pending = None;
        if port.renew(vec![lease]).is_err() {
            return;
        }
        loop {
            let item = tokio::select! {
                _=end.changed()=>break,
                answer = &mut opening.answer, if opening.caller.is_some() && opening.answered.is_none() => {
                    opening.answered = Some(answer.unwrap_or(Err(Error::Down)));
                    opening.hand(registered);
                    continue;
                }
                Some(reply) = renewals.recv(), if pending.is_none() => {
                    lease.tunnel += 100;
                    lease.expires = self.wall.load(Ordering::Relaxed) + 600;
                    if port.renew(vec![lease]).is_err() {
                        break;
                    }
                    pending = Some(reply);
                    continue;
                }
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
                            renew: renew.clone(),
                        },
                    );
                    registered = true;
                    opening.hand(registered);
                    if let Some(reply) = pending.take() {
                        let _ = reply.send(());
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
                        let now = self.wall.load(Ordering::Relaxed);
                        self.workers
                            .run_wait(
                                Generation(1),
                                records::verify_scratch(wire.len()),
                                move || {
                                    let charge = budget
                                        .charge(Class::Directory, wire.len())
                                        .map_err(|_| Error::Busy)?;
                                    records::Validated::verify(peer, &wire, now, charge)
                                        .map(Box::new)
                                        .map_err(|refusal| Error::Open(Unreached::Refused(refusal)))
                                },
                            )
                            .await
                            .unwrap()
                            .value
                    } else {
                        Err(Error::Open(Unreached::NotFound))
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
        let budget = Budget::new(64).unwrap();
        let workers = Arc::new(Workers::new(budget.clone()).unwrap());
        Self::with_workers(budget, workers)
    }

    pub(crate) fn with_workers(budget: Budget, workers: Arc<Workers>) -> Self {
        let (route, caps) = watch::channel(Capabilities {
            generation: Generation(1),
            route: Some(RouteKey([7; 32])),
            ipv4: None,
            ipv6: None,
        });
        let (handle, mut requests) =
            RouterHandle::bind(budget.clone(), caps, Generation(1), 8).unwrap();
        let control = Arc::new(Control {
            wall: Arc::new(AtomicU32::new(NOW)),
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
            while let Some(mut open) = requests.recv().await {
                state.asked.lock().unwrap().push(open.options);
                let mut held = state.held.subscribe();
                let _ = held.wait_for(|value| !*value).await;
                if !*state.available.borrow() {
                    let _ = open.reply.send(Err(Error::Down));
                    continue;
                }
                sequence += 1;
                let end = state.end.subscribe();
                let (answer, answered) = oneshot::channel();
                let mut opening = Opening {
                    caller: Some(std::mem::replace(&mut open.reply, answer)),
                    answer: answered,
                    answered: None,
                };
                let Ok((pump, port)) = Pump::start(
                    open,
                    Clock(now, state.wall.clone()),
                    &sender,
                    workers.clone(),
                    Arc::default(),
                )
                .await
                else {
                    // A start that fails answers the open itself.
                    if let (Some(caller), Ok(answer)) = (opening.caller, opening.answer.try_recv())
                    {
                        let _ = caller.send(answer);
                    }
                    continue;
                };
                tokio::spawn(pump.run_loopback());
                tokio::spawn(state.clone().forward(port, end, sequence, opening));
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
    #[cfg(test)]
    pub(crate) fn advance_wall(&self, seconds: u32) {
        self.control.wall.fetch_add(seconds, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) async fn stop_forwarding(&self) {
        self.end_sessions();
        self.control.end.closed().await;
    }

    pub async fn renew(&self, hash: DestHash) {
        let renew = self.control.members.lock().unwrap()[&hash].renew.clone();
        let (reply, published) = oneshot::channel();
        renew.send(reply).await.unwrap();
        published.await.unwrap();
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
    let mut outgoing = a
        .connect_first(
            b.local().unwrap().1,
            80,
            weaver_i2p_proto::session::Caller::SHARED,
            weaver_i2p_proto::session::FirstBytes::NONE,
        )
        .await
        .unwrap()
        .stream;
    let (peer, incoming) = listener.accept().await.unwrap();
    let mut incoming = incoming.stream;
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

#[tokio::test]
async fn a_read_mark_holds_the_reader_and_does_not_keep_the_stream() {
    use std::{
        pin::pin,
        sync::atomic::AtomicUsize,
        task::{Context, Wake, Waker},
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Counts the reader's wakes and passes each on to the test task.
    #[derive(Default)]
    struct Wakes(AtomicUsize, Mutex<Option<Waker>>);
    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
            if let Some(task) = self.1.lock().unwrap().take() {
                task.wake();
            }
        }
    }

    const BLOCK: usize = 16 * 1024;
    let network = Network::new();
    let handle = network.handle();
    let a = handle.open_address(Options::default()).await.unwrap();
    let b = handle.open_address(Options::default()).await.unwrap();
    let mut listener = b.listen().await.unwrap();
    let mut outgoing = a
        .connect_first(
            b.local().unwrap().1,
            80,
            weaver_i2p_proto::session::Caller::SHARED,
            weaver_i2p_proto::session::FirstBytes::NONE,
        )
        .await
        .unwrap()
        .stream;
    let (_, Opened { stream, read_mark }) = listener.accept().await.unwrap();
    let mut incoming = stream;
    read_mark.clone().set(BLOCK);

    let wakes = Arc::new(Wakes::default());
    let mut got = vec![0; BLOCK];
    let read = {
        let mut read = pin!(incoming.read(&mut got));
        let waker = Waker::from(wakes.clone());
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        outgoing.write_all(&[7; BLOCK]).await.unwrap();
        outgoing.flush().await.unwrap();
        std::future::poll_fn(|cx| {
            *wakes.1.lock().unwrap() = Some(cx.waker().clone());
            read.as_mut().poll(&mut Context::from_waker(&waker))
        })
        .await
        .unwrap()
    };
    // Every packet below the mark arrived without waking the reader.
    assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(read, BLOCK);
    assert!(got.iter().all(|&byte| byte == 7));

    drop(incoming);
    read_mark.set(1);
    assert_eq!(outgoing.read(&mut got).await.unwrap(), 0);
    network.end_sessions();
    a.closed().await;
    b.closed().await;
}
