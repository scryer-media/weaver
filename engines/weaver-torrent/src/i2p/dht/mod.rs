// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The I2P DHT (i2p-www `docs/applications/bittorrent.html`, "DHT"),
//! spoken as i2psnark (`org.klomp.snark.dht`) and i2pd
//! (`libi2pd_client/TorrentsDHT.cpp`) speak it: BEP 5 KRPC over I2P
//! datagrams, nodes named by destination hash and query port, ids bound to
//! both.

pub(crate) mod codec;
mod counters;
mod draw;
pub(crate) mod id;
pub(crate) mod lookups;
pub(crate) mod node;
pub(crate) mod saved;
mod store;
mod table;
#[cfg(test)]
pub(crate) mod testing;
mod tokens;
pub(crate) mod wire;
