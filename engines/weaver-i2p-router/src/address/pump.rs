// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One task per destination. The route driver exchanges only signed
//! records and encrypted messages with it. No byte streams cross between
//! destinations. A closed driver or generation change drops all streams.

use super::{
    records::Keys,
    sessions::{Crypto, Delivery},
    *,
};
use crate::{Env, streaming::Streams, tcp::worker::Workers};
use std::{
    collections::HashMap,
    time::{Duration, Instant, UNIX_EPOCH},
};
use weaver_i2p_proto::{
    i2np::{Header, Message},
    lease::{Lease, LeaseSet},
};

pub(super) enum Out {
    Lookup(DestHash),
    Store(Bytes),
    Packet(Delivery, Charge),
}

pub(super) enum Input {
    Lookup(DestHash, Result<Bytes>),
    Packet(Bytes, Charge),
    Leases(Vec<Lease>),
    Published,
}

pub(super) struct Port {
    pub owner: DestHash,
    pub input: mpsc::Sender<Input>,
    pub out: mpsc::Receiver<Out>,
    #[cfg(test)]
    pub listening: watch::Receiver<bool>,
}

pub(super) struct Pump<E> {
    route: Route,
    workers: Arc<Workers>,
    env: Option<E>,
    crypto: Option<Crypto>,
    streams: Streams,
    endpoint: Endpoint,
    incoming: Option<mpsc::Sender<(DestHash, Stream)>>,
    listening: watch::Sender<bool>,
    waiting: HashMap<DestHash, Vec<Dial>>,
    queued: usize,
    connecting: HashMap<u32, (Stream, oneshot::Sender<Result<Stream>>)>,
    reply: Option<oneshot::Sender<Result<Bytes>>>,
    output: mpsc::Sender<Out>,
    input: mpsc::Receiver<Input>,
    _charge: Charge,
}

struct Dial {
    port: u16,
    reply: oneshot::Sender<Result<Stream>>,
}

fn seconds(env: &impl Env) -> Result<u32> {
    env.wall()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Down)?
        .as_secs()
        .try_into()
        .map_err(|_| Error::Down)
}

async fn timer(deadline: Option<Instant>, now: Instant) {
    match deadline {
        Some(at) => tokio::time::sleep(at.saturating_duration_since(now)).await,
        None => std::future::pending().await,
    }
}

impl<E: Env + Sync> Pump<E> {
    pub(super) async fn start(
        open: Open,
        mut env: E,
        handle: &RouterHandle,
        workers: Arc<Workers>,
    ) -> Result<(Self, Port)> {
        handle.route.check()?;
        let generation = handle.route.generation;
        let budget = handle.budget.clone();
        let charge = budget
            .charge(Class::Control, 65536)
            .map_err(|_| Error::Busy)?;
        let work = workers.clone();
        let (env, crypto, streams) = workers
            .run(generation, 16384, move || {
                Ok((|| {
                    let keys = Keys::generate(&mut env)?;
                    let streams = Streams::new(
                        keys.destination.clone(),
                        keys.signing.clone(),
                        budget.clone(),
                        work,
                        generation,
                        256,
                    )
                    .map_err(|_| Error::Busy)?;
                    Ok::<_, Error>((env, Crypto::new(keys, budget)?, streams))
                })())
            })
            .await
            .map_err(|_| Error::Busy)?
            .value?;
        handle.route.check()?;
        let (input, rx) = mpsc::channel(PENDING);
        let (output, out) = mpsc::channel(PENDING);
        let (listening, _status) = watch::channel(false);
        let owner = crypto.keys.hash;
        Ok((
            Self {
                route: handle.route.clone(),
                workers,
                env: Some(env),
                crypto: Some(crypto),
                streams,
                endpoint: open.endpoint,
                incoming: None,
                listening,
                waiting: HashMap::new(),
                queued: 0,
                connecting: HashMap::new(),
                reply: Some(open.reply),
                output,
                input: rx,
                _charge: charge,
            },
            Port {
                owner,
                input,
                out,
                #[cfg(test)]
                listening: _status,
            },
        ))
    }

    async fn work<T: Send + 'static>(
        &mut self,
        job: impl FnOnce(&mut Crypto, &mut E, u32) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let mut env = self.env.take().ok_or(Error::Down)?;
        let mut crypto = self.crypto.take().ok_or(Error::Down)?;
        let now = seconds(&env)?;
        let done = self
            .workers
            .run(self.route.generation, 131072, move || {
                let result = job(&mut crypto, &mut env, now);
                Ok((env, crypto, result))
            })
            .await
            .map_err(|_| Error::Down)?;
        self.route.check()?;
        let (env, crypto, result) = done.value;
        self.env = Some(env);
        self.crypto = Some(crypto);
        result
    }

    fn dial(&mut self, destination: Bytes, dial: Dial) {
        if dial.reply.is_closed() {
            return;
        }
        match self
            .streams
            .open(self.env.as_mut().unwrap(), destination, 0, dial.port)
        {
            Ok((id, stream)) => {
                self.connecting.insert(id, (stream, dial.reply));
            }
            Err(_) => {
                let _ = dial.reply.send(Err(Error::Busy));
            }
        }
    }

    fn finish(&mut self) {
        while let Some(id) = self.streams.completed() {
            if let Some((stream, reply)) = self.connecting.remove(&id) {
                let established = self.streams.is_established(id).unwrap_or(false);
                let _ = reply.send(if established {
                    Ok(stream)
                } else {
                    Err(Error::Unreachable)
                });
            }
        }
        if let Some(incoming) = &self.incoming {
            while let Ok(slot) = incoming.try_reserve() {
                let Some(peer) = self.streams.accept() else {
                    break;
                };
                slot.send(peer);
            }
        }
    }

    fn close_listener(&mut self) {
        self.streams.close_listener();
        self.incoming = None;
        self.listening.send_replace(false);
    }

    async fn command(&mut self, cmd: Command, now: u32) -> Result<()> {
        match cmd {
            Command::Listen { incoming, reply } => {
                if self.incoming.as_ref().is_some_and(mpsc::Sender::is_closed) {
                    self.close_listener()
                }
                let result = self.streams.listen(0).map_err(|_| Error::Listener);
                if result.is_ok() {
                    self.incoming = Some(incoming);
                    self.listening.send_replace(true);
                }
                let _ = reply.send(result);
            }
            Command::Connect { peer, port, reply } => {
                if self.queued + self.connecting.len() >= PENDING {
                    let _ = reply.send(Err(Error::Busy));
                    return Ok(());
                }
                let dial = Dial { port, reply };
                if let Some(record) = self.crypto.as_mut().unwrap().cache.get(peer, now) {
                    let dest = record.destination.clone();
                    self.dial(dest, dial);
                } else {
                    let waiting = self.waiting.entry(peer).or_default();
                    if waiting.is_empty() {
                        self.output
                            .send(Out::Lookup(peer))
                            .await
                            .map_err(|_| Error::Down)?
                    }
                    waiting.push(dial);
                    self.queued += 1;
                }
            }
        }
        Ok(())
    }

    async fn transmit(
        &mut self,
        peer: DestHash,
        data: Option<crate::streaming::Outbound>,
    ) -> Result<()> {
        let result = self
            .work(move |crypto, env, now| {
                let packet =
                    crypto.send(env, peer, data.as_ref().map(|item| item.data.as_ref()), now)?;
                let charge = crypto
                    .budget
                    .charge(Class::Links, packet.wire.len())
                    .map_err(|_| Error::Busy)?;
                Ok(Out::Packet(packet, charge))
            })
            .await;
        match result {
            Ok(packet) => self.output.send(packet).await.map_err(|_| Error::Down),
            Err(Error::Down) => Err(Error::Down),
            Err(_) => Ok(()), // Stream retransmission handles dropped packets.
        }
    }

    async fn event(&mut self, event: Input) -> Result<()> {
        match event {
            Input::Leases(leases) => {
                let record = self
                    .work(move |crypto, _, now| {
                        crypto.publish(&leases, now)?;
                        Ok(crypto.local.clone())
                    })
                    .await?;
                self.output
                    .send(Out::Store(record))
                    .await
                    .map_err(|_| Error::Down)?;
            }
            Input::Published => {
                if let Some(reply) = self.reply.take() {
                    let crypto = self.crypto.as_ref().unwrap();
                    if crypto.local.is_empty() {
                        return Err(Error::Down);
                    }
                    reply
                        .send(Ok(crypto.keys.destination.clone()))
                        .map_err(|_| Error::Down)?;
                }
            }
            Input::Lookup(peer, wire) => {
                let Some(dials) = self.waiting.remove(&peer) else {
                    return Ok(());
                };
                self.queued -= dials.len();
                let result = self
                    .work(move |crypto, _, now| {
                        let wire = wire?;
                        let verified = LeaseSet::parse(&wire)?.verify(now)?;
                        if verified.hash() != peer || verified.unpublished() {
                            return Err(Error::Unreachable);
                        }
                        crypto.cache.insert(&crypto.budget, &verified, now)?;
                        Ok(crypto
                            .cache
                            .get(peer, now)
                            .ok_or(Error::Unreachable)?
                            .destination
                            .clone())
                    })
                    .await;
                if matches!(result, Err(Error::Down)) {
                    return Err(Error::Down);
                }
                for dial in dials {
                    match &result {
                        Ok(dest) => self.dial(dest.clone(), dial),
                        Err(e) => {
                            let _ = dial.reply.send(Err(*e));
                        }
                    }
                }
            }
            Input::Packet(wire, charge) => {
                let result = self
                    .work(move |crypto, _, now| {
                        let _charge = charge;
                        let msg = Message::parse(Header::Standard, &wire, 65535)
                            .map_err(|_| Error::Unreachable)?;
                        crypto.receive(msg, now)
                    })
                    .await;
                let received = match result {
                    Ok(item) => item,
                    Err(Error::Down) => return Err(Error::Down),
                    Err(_) => return Ok(()),
                };
                for data in received.data {
                    let _ = self
                        .streams
                        .input(self.env.as_mut().unwrap(), received.peer, data)
                        .await;
                }
                self.finish();
                if received.reply {
                    let outgoing = self
                        .streams
                        .output(self.env.as_ref().unwrap())
                        .await
                        .map_err(|_| Error::Busy)?;
                    if let Some(item) = outgoing {
                        let matched = item.peer == received.peer;
                        self.transmit(item.peer, Some(item)).await?;
                        if matched {
                            return Ok(());
                        }
                    }
                    self.transmit(received.peer, None).await?;
                }
            }
        }
        Ok(())
    }

    async fn drive(&mut self) -> Result<()> {
        let ready = self.streams.ready();
        loop {
            self.route.check()?;
            self.finish();
            for turn in 0..8 {
                let item = self
                    .streams
                    .output(self.env.as_ref().unwrap())
                    .await
                    .map_err(|_| Error::Busy)?;
                self.finish();
                let Some(item) = item else { break };
                self.transmit(item.peer, Some(item)).await?;
                if turn == 7 {
                    ready.notify_one()
                }
            }
            let env = self.env.as_ref().unwrap();
            let now = seconds(env)?;
            let instant = env.now();
            let crypto = self.crypto.as_mut().unwrap();
            crypto.expire(now);
            let deadline = crypto
                .deadline()
                .and_then(|at| {
                    instant.checked_add(Duration::from_secs(u64::from(at.saturating_sub(now))))
                })
                .into_iter()
                .chain(self.streams.next_deadline())
                .min();
            tokio::select! {
                event=self.input.recv()=>self.event(event.ok_or(Error::Down)?).await?,
                cmd=self.endpoint.commands.recv()=>self.command(cmd.ok_or(Error::Down)?,now).await?,
                _=ready.notified()=>{},
                _=timer(deadline,instant)=>{},
                _=async{if let Some(tx)=&self.incoming{tx.closed().await}else{std::future::pending().await}}=>self.close_listener(),
            }
        }
    }

    pub(super) async fn run(mut self) {
        let route = self.route.clone();
        let output = self.output.clone();
        tokio::select! {biased;_=route.revoked()=>{},_=output.closed()=>{},_=self.drive()=>{}}
        self.streams.revoke();
    }
}
