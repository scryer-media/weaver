// SPDX-License-Identifier: GPL-3.0-or-later
//! Fixed labels for a route's WebRTC gauges and event counters.

/// Process-wide allocation pool. Offer and setup slots are counts, never bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WebRtcPool {
    pub name: &'static str,
    pub in_slots: bool,
    pub used: u64,
    pub limit: u64,
    pub denials: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WebRtcMetric {
    Event(&'static str),
    Resource(&'static str),
    DatagramsReceived,
    DatagramsSent,
    StreamBytesReceived,
    StreamBytesSent,
    UdpBytesReceived,
    UdpBytesSent,
    OffererNanos,
    AnswererNanos,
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
    Resource,
    Datagrams(&'static str),
    StreamBytes(&'static str),
    UdpBytes(&'static str),
    SetupNanos(&'static str),
    Connection(&'static str),
    Candidate(&'static str),
}

impl WebRtcMetric {
    /// The stable diagnostic key and the labelled series are separate contracts.
    pub fn descriptor(self) -> (&'static str, WebRtcFamily) {
        use WebRtcFamily::{Candidate, Connection};
        match self {
            Self::Event(name) => (name, WebRtcFamily::Event),
            Self::Resource(name) => (name, WebRtcFamily::Resource),
            Self::DatagramsReceived => ("datagrams_received", WebRtcFamily::Datagrams("received")),
            Self::DatagramsSent => ("datagrams_sent", WebRtcFamily::Datagrams("sent")),
            Self::StreamBytesReceived => (
                "stream_bytes_received",
                WebRtcFamily::StreamBytes("received"),
            ),
            Self::StreamBytesSent => ("stream_bytes_sent", WebRtcFamily::StreamBytes("sent")),
            Self::UdpBytesReceived => ("udp_bytes_received", WebRtcFamily::UdpBytes("received")),
            Self::UdpBytesSent => ("udp_bytes_sent", WebRtcFamily::UdpBytes("sent")),
            Self::OffererNanos => ("setup_offerer_nanos", WebRtcFamily::SetupNanos("offerer")),
            Self::AnswererNanos => ("setup_answerer_nanos", WebRtcFamily::SetupNanos("answerer")),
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
