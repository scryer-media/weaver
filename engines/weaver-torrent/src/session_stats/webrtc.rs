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

/// The upper bounds, in seconds, of the setup duration buckets. A last
/// bucket past them holds the slower setups.
pub const SETUP_SECONDS: [f64; 8] = [0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WebRtcMetric {
    Event(&'static str),
    Resource(&'static str),
    /// A counter with its diagnostic key and the series it is exported as.
    Series(&'static str, WebRtcFamily),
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

/// Which side of a setup offered it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum SetupRole {
    Offerer,
    Answerer,
}

impl SetupRole {
    pub const ALL: [Self; 2] = [Self::Offerer, Self::Answerer];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Offerer => "offerer",
            Self::Answerer => "answerer",
        }
    }
}

/// The exported series a counter or gauge belongs to, with its labels.
/// Within one family no two metrics share their labels.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum WebRtcFamily {
    Event(&'static str),
    Resource(&'static str),
    Datagrams(&'static str),
    StreamBytes(&'static str),
    UdpBytes(&'static str),
    Connection(&'static str),
    Candidate(&'static str),
    /// How a setup or channel ended, one end each.
    ConnectionEnd(&'static str),
    /// The stage a setup timed out in.
    SetupTimeout(&'static str),
    /// What an ICE-stage timeout had received.
    IceTimeout(&'static str),
    /// An SCTP end by its cause and how far the channel got.
    SctpEnd {
        cause: &'static str,
        phase: &'static str,
    },
    PacketDrop(&'static str),
    SetupRefusal(&'static str),
    ChannelsOpened(SetupRole),
    StunEvent(&'static str),
    /// The time to an open channel: a bucket of [`SETUP_SECONDS`] by its
    /// index, or with no bucket the sum in nanoseconds.
    SetupDuration {
        role: SetupRole,
        bucket: Option<usize>,
    },
    /// WebSocket tracker socket and message counts of the session.
    TrackerSocket(&'static str),
}

impl WebRtcMetric {
    /// The stable diagnostic key and the labelled series are separate contracts.
    pub fn descriptor(self) -> (&'static str, WebRtcFamily) {
        use WebRtcFamily::{Candidate, Connection};
        let sum = |role| WebRtcFamily::SetupDuration { role, bucket: None };
        match self {
            Self::Event(name) => (name, WebRtcFamily::Event(name)),
            Self::Resource(name) => (name, WebRtcFamily::Resource(name)),
            Self::Series(key, family) => (key, family),
            Self::DatagramsReceived => ("datagrams_received", WebRtcFamily::Datagrams("received")),
            Self::DatagramsSent => ("datagrams_sent", WebRtcFamily::Datagrams("sent")),
            Self::StreamBytesReceived => (
                "stream_bytes_received",
                WebRtcFamily::StreamBytes("received"),
            ),
            Self::StreamBytesSent => ("stream_bytes_sent", WebRtcFamily::StreamBytes("sent")),
            Self::UdpBytesReceived => ("udp_bytes_received", WebRtcFamily::UdpBytes("received")),
            Self::UdpBytesSent => ("udp_bytes_sent", WebRtcFamily::UdpBytes("sent")),
            Self::OffererNanos => ("setup_offerer_nanos", sum(SetupRole::Offerer)),
            Self::AnswererNanos => ("setup_answerer_nanos", sum(SetupRole::Answerer)),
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
