// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Production BuiltInLeg against the unit-test router. Every destination
//! and stream belongs to the real driver. The adapter only bridges Cargo's
//! two type identities, plus the contract's explicit lifecycle controls.

use crate::{
    DestHash,
    address::{self, AddressHandle, Options, RouterHandle, Shape},
};
use linked::address::{
    Error,
    bridge::{Bridge, Operation, Request, Session},
};
use std::{
    collections::HashSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    sync::watch,
    task::{JoinHandle, JoinSet},
};
use weaver_tunnel::i2p::{
    BuiltInLeg, Destination, I2pSessionOptions, NamesLock, TunnelShape,
    contract::{self, I2pNetwork, LegUnderTest, linked_router as linked},
};

#[test]
#[ignore = "requires up-multi on private network 77"]
fn private_driver_contract() {
    super::with_driver(None, |handle| suite(handle, 2))
}

// Exercise the adapter without the sidecars on every test-support build.
#[tokio::test]
async fn contract_command_bridge() {
    let network = address::loopback::Network::new();
    suite(network.handle(), 8).await;
}

async fn suite(handle: RouterHandle, slots: u32) {
    macro_rules! run {
        ($($case:ident),+ $(,)?) => {
            $(
                eprintln!("built-in contract {}",stringify!($case));
                contract::$case(Harness::new(handle.clone())).await;
                // Wait for both the forwarding task and the real owner
                // to retire every address before claiming the next slots.
                address::bridge::released(&handle,slots).await;
            )+
        };
    }
    run!(
        a_session_goes_from_creating_to_up,
        inbound_and_outbound_tunnels_reach_the_router_as_set,
        a_peer_is_reached_by_hash,
        a_peer_is_reached_by_destination,
        a_tracker_is_reached_by_name_and_by_b32_name,
        a_closed_listener_lets_go,
        a_session_the_router_ends_ends_its_streams,
        a_session_the_leg_ends_goes_down,
        shutdown_during_creation_is_permanent,
        a_revoked_route_ends_its_streams_and_listener,
        each_failure_has_its_typed_error,
    );
}

struct Controls {
    hold: watch::Sender<bool>,
    available: AtomicBool,
    ended: watch::Sender<()>,
    asked: Mutex<Vec<Options>>,
    listening: watch::Sender<HashSet<[u8; 32]>>,
}

pub(crate) struct Harness {
    client: linked::address::RouterHandle,
    names: Arc<NamesLock>,
    controls: Arc<Controls>,
    task: JoinHandle<()>,
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Harness {
    pub(crate) fn new(handle: RouterHandle) -> Self {
        let (client, mut bridge) = Bridge::bind();
        let names = Arc::new(NamesLock::new(client.names().unwrap()));
        let controls = Arc::new(Controls {
            hold: watch::Sender::new(false),
            ended: watch::Sender::new(()),
            available: AtomicBool::new(true),
            asked: Mutex::default(),
            listening: watch::Sender::new(HashSet::new()),
        });
        let state = controls.clone();
        let task = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            loop {
                tokio::select! {
                    request=bridge.next_request()=>{
                        let Some(request)=request else{break};
                        sessions.spawn(serve(request,handle.clone(),state.clone()));
                    }
                    Some(done)=sessions.join_next()=>done.unwrap(),
                }
            }
        });
        Self {
            client,
            names,
            controls,
            task,
        }
    }

    async fn wait_listener(&self, hash: DestHash, open: bool) {
        self.controls
            .listening
            .subscribe()
            .wait_for(|active| active.contains(hash.as_bytes()) == open)
            .await
            .unwrap();
    }
}

fn observed(shape: Shape) -> TunnelShape {
    TunnelShape::new(
        shape.quantity.into(),
        shape.length.into(),
        shape.variance.into(),
    )
    .unwrap()
}

#[contract::async_trait]
impl I2pNetwork for Harness {
    fn options(&self) -> I2pSessionOptions {
        let shape = TunnelShape::new(1, 2, 0).unwrap();
        I2pSessionOptions {
            inbound: shape,
            outbound: shape,
        }
    }

    fn asymmetric(&self) -> I2pSessionOptions {
        I2pSessionOptions {
            inbound: TunnelShape::new(2, 1, -1).unwrap(),
            outbound: TunnelShape::new(1, 2, 0).unwrap(),
        }
    }

    fn leg(&self, options: I2pSessionOptions) -> LegUnderTest {
        let route = Arc::new(BuiltInLeg::with_names(
            self.client.clone(),
            options,
            self.names.clone(),
        ));
        LegUnderTest {
            leg: route.clone(),
            route,
        }
    }
    fn hold_sessions(&self, hold: bool) {
        self.controls.hold.send_replace(hold);
    }
    fn set_available(&self, available: bool) {
        self.controls.available.store(available, Ordering::Release);
    }
    fn add_name(&self, name: &str, destination: Destination) {
        self.names.lock().set(name, destination.hash()).unwrap();
    }
    fn sessions_asked(&self) -> Vec<I2pSessionOptions> {
        self.controls
            .asked
            .lock()
            .unwrap()
            .iter()
            .map(|opts| I2pSessionOptions {
                inbound: observed(opts.inbound),
                outbound: observed(opts.outbound),
            })
            .collect()
    }
    async fn accepting(&self, hash: DestHash) {
        self.wait_listener(hash, true).await;
    }
    async fn not_accepting(&self, hash: DestHash) {
        self.wait_listener(hash, false).await;
    }
    fn end_sessions(&self) {
        self.controls.ended.send_replace(());
    }
}

fn shape(value: linked::address::Shape) -> Shape {
    Shape {
        quantity: value.quantity,
        length: value.length,
        variance: value.variance,
    }
}
fn error(value: address::Error) -> Error {
    match value {
        address::Error::Busy | address::Error::Sessions | address::Error::Records => Error::Busy,
        address::Error::Down | address::Error::Closed | address::Error::Random => Error::Down,
        address::Error::Settings => Error::Settings,
        address::Error::Listener(cause) => Error::Listener(match cause {
            address::ListenerCause::PortTaken => linked::address::ListenerCause::PortTaken,
            address::ListenerCause::ChannelClosed => linked::address::ListenerCause::ChannelClosed,
            address::ListenerCause::ListenFailed => linked::address::ListenerCause::ListenFailed,
        }),
        address::Error::Unreachable | address::Error::Open(_) => Error::Unreachable,
        address::Error::Name(_) => panic!("validated hashes do not require name resolution"),
    }
}

async fn serve(request: Request, handle: RouterHandle, state: Arc<Controls>) {
    let mut ended = state.ended.subscribe();
    if state
        .hold
        .subscribe()
        .wait_for(|held| !*held)
        .await
        .is_err()
    {
        return;
    }
    if !state.available.load(Ordering::Acquire) {
        request.complete(Err(Error::Down));
        return;
    }
    let asked = request.options();
    let options = Options {
        inbound: shape(asked.inbound),
        outbound: shape(asked.outbound),
    };
    state.asked.lock().unwrap().push(options);
    let address = match handle.open_address(options).await {
        Ok(address) => address,
        Err(e) => {
            request.complete(Err(error(e)));
            return;
        }
    };
    let Some(session) = request.complete(address.local().map(|(wire, _)| wire).map_err(error))
    else {
        return;
    };
    tokio::select! {
        _=ended.changed()=>{},
        _=address.closed()=>{},
        _=forward(session,&address,&state)=>{},
    }
    address.close();
}

async fn forward(mut session: Session, address: &AddressHandle, state: &Controls) {
    let mut listeners = JoinSet::new();
    loop {
        tokio::select! {
            command=session.next_operation()=>match command {
                None=>return,
                Some(Operation::Connect{peer,port,first,reply})=>{
                    let first=weaver_i2p_proto::session::FirstBytes::new(&first).unwrap();
                    let stream=address.connect_first(DestHash::new(peer),port, weaver_i2p_proto::session::Caller::SHARED, first).await;
                    let _=reply.send(stream.map(|s|linked::Opened{stream:Box::new(s.stream),read_mark:Default::default()}).map_err(error));
                }
                Some(Operation::Listen{incoming,reply})=>{
                    match address.listen().await {
                        Ok(listener)=>{
                            let hash=*address.local().unwrap().1.as_bytes();
                            state.listening.send_modify(|set|{set.insert(hash);});
                            listeners.spawn(accept(listener,incoming,state.listening.clone(),hash));
                            reply.send(Ok(()));
                        }
                        Err(e)=>reply.send(Err(error(e))),
                    }
                }
                // The linked contract carries streams only; a dropped reply
                // answers a datagram operation as unavailable.
                Some(Operation::BindDatagrams{..} | Operation::SendDatagram{..})=>{}
            },
            Some(done)=listeners.join_next()=>done.unwrap(),
        }
    }
}

async fn accept(
    mut listener: address::Listener,
    incoming: linked::address::bridge::Incoming,
    listening: watch::Sender<HashSet<[u8; 32]>>,
    hash: [u8; 32],
) {
    loop {
        let accepted = tokio::select! {
            _=incoming.closed()=>break,
            pair=listener.accept()=>pair,
        };
        let Ok((peer, stream)) = accepted else { break };
        if incoming
            .send(
                linked::DestHash::new(*peer.as_bytes()),
                linked::Opened {
                    stream: Box::new(stream.stream),
                    read_mark: Default::default(),
                },
            )
            .await
            .is_err()
        {
            break;
        }
    }
    drop(listener);
    listening.send_modify(|set| {
        set.remove(&hash);
    });
}
