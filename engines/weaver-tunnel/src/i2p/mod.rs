// An I2P leg for the routing layer: a client of an I2P router's SAM v3.1
// bridge, seen through the crate's leg seams (`TunnelProvider` for
// streams out, `Inbound` for streams in).
//
// The bridge is reached through the transport the leg is given, as an SSH
// leg reaches its server. Only `.i2p` names and whole destinations are
// dialled, and names are resolved by the router.
mod codec;
mod leg;
mod options;
mod provider;
mod sam;

#[cfg(any(test, feature = "test-support"))]
pub mod contract;
#[cfg(any(test, feature = "test-support"))]
pub mod fixture;

#[cfg(test)]
mod contract_tests;
#[cfg(test)]
mod tests;

pub(crate) use codec::strip_suffix_ignore_case;
pub use codec::{
    Destination, DestinationError, DestinationHash, base32_decode_hash, base32_encode,
    base64_decode, base64_encode, sha256,
};
pub use leg::I2pLeg;
pub use options::{I2pSessionOptions, LENGTH, LENGTH_VARIANCE, QUANTITY, TunnelShape};
pub use provider::{
    ACCEPT_RETRY_FIRST, FULL_DESTINATION, I2pTunnelProvider, LocalSession, MAX_NAME,
    SESSION_RETRY_FIRST, SamBridge, SessionState,
};
pub(crate) use provider::{
    BRIDGE_UNREACHABLE, SESSION_CREATING, SESSION_FAILED, no_datagrams, shown,
};
pub use sam::{MAX_COMMAND, MAX_LINE, SamResult};
