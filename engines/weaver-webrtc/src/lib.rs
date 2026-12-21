// SPDX-License-Identifier: GPL-3.0-or-later
//! WebTorrent data channels. All network I/O and clock reads belong to the caller.
#![forbid(unsafe_code)]

pub mod budget;
pub mod connection;
pub mod dtls;
pub mod ice;
pub mod sctp;
pub mod sdp;
pub mod stun;

// Pion's WebRTC mux stores a two-byte length followed by each DTLS record.
// Use the same conservative limit for every peer, including callers driving
// the association directly without a Connection.
const WEBRTC_QUEUE: sctp::DatagramQueue = sctp::DatagramQueue {
    capacity: 1_000_000,
    overhead: 2 + dtls::OVERHEAD,
};
