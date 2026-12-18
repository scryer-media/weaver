// SPDX-License-Identifier: GPL-3.0-or-later
//! Fixed labels for a route's WebRTC gauges and event counters.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WebRtcMetric {
    Event(&'static str),
    Checking,
    Securing,
    Opening,
    Open,
    Closing,
    Route,
    Mapping,
    Dht,
    Stun,
}

pub enum WebRtcFamily {
    Event,
    Connection(&'static str),
    Candidate(&'static str),
}

impl WebRtcMetric {
    /// The stable diagnostic key and the labelled series are separate contracts.
    pub fn descriptor(self) -> (&'static str, WebRtcFamily) {
        use WebRtcFamily::{Candidate, Connection};
        match self {
            Self::Event(name) => (name, WebRtcFamily::Event),
            Self::Checking => ("connections_checking", Connection("checking")),
            Self::Securing => ("connections_securing", Connection("securing")),
            Self::Opening => ("connections_opening", Connection("opening")),
            Self::Open => ("connections_open", Connection("open")),
            Self::Closing => ("connections_closing", Connection("closing")),
            Self::Route => ("address_route", Candidate("route")),
            Self::Mapping => ("address_mapping", Candidate("mapping")),
            Self::Dht => ("address_dht", Candidate("dht")),
            Self::Stun => ("address_stun", Candidate("stun")),
        }
    }

    pub fn name(self) -> &'static str {
        self.descriptor().0
    }
}
