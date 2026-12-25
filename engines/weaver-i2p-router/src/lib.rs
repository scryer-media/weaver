// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! An I2P router that lives inside another program.
//!
//! The router opens no socket, reads no clock and touches no database by
//! itself. It asks through four ports, which the program implements:
//!
//! - [`RouterNet`]: sockets, on the route beneath the I2P hop;
//! - [`Bootstrap`]: the starter files, fetched over that same route;
//! - [`RouterStore`]: what a restart needs;
//! - [`Env`]: the clock and randomness.
//!
//! Nothing a port returns falls back to another route. A port that cannot
//! do what it was asked says so, and the router waits.

#![forbid(unsafe_code)]

pub mod address;
pub mod bootstrap;
pub mod budget;
pub(crate) mod directory;
pub mod driver;
pub mod events;
pub mod names;
pub(crate) mod ports;
pub mod recovery;
pub mod relay;
pub(crate) mod streaming;
pub mod tcp;
pub(crate) mod timers;
pub mod tunnels;
pub mod udp;
pub(crate) mod worker;

#[cfg(not(test))]
const NETWORK: u8 = 2;
#[cfg(test)]
pub(crate) const NETWORK: u8 = 77;

#[cfg(test)]
pub(crate) mod acceptance;
#[cfg(test)]
mod pressure;
#[cfg(test)]
pub(crate) mod sim;

pub use ports::{
    BoxFuture,
    bootstrap::{Bootstrap, BootstrapError, ConnectFault, ReadFault, SourceId},
    env::{Env, RandomUnavailable},
    net::{
        AcceptError, AddressSource, ByteStream, Capabilities, Datagrams, Family, FamilyCaps,
        Generation, Listener, MayOpen, Outgoing, Received, RouteFault, RouteKey, Routed, RouterNet,
        SendError, Stream,
    },
    store::{
        CHECKPOINT_BATCH, CHECKPOINT_ROUTERS, Delta, HISTORY_CHECKPOINT_BATCH, HISTORY_PAGE,
        HistoryBytes, Identity, IdentityError, MAX_ROUTERS, Page, Prune, ROUTER_PAGE,
        RouterInfoBytes, RouterStore, StoreFault, StoredHistory, StoredRouter, TooLong,
        UnixSeconds,
    },
};
pub use streaming::{
    Opened, ReadMark,
    limits::{
        Limit, LimitSample, LimitSink, MeterPair, MeterSample, Phase as MeterPhase, WindowSample,
        set_limit_sink,
    },
};
pub use weaver_i2p_proto::{DestHash, ROUTER_INFO_MAX, RouterHash};
