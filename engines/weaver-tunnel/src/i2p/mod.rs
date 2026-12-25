// I2P legs for the routing layer: the embedded router or a SAM v3.1
// bridge, seen through the crate's leg seams (`TunnelProvider` for
// streams out, `Inbound` for streams in).
//
// The bridge is reached through the transport the leg is given, as an SSH
// leg reaches its server. Only `.i2p` names and whole destinations are
// dialled, and names are resolved by the router.
mod built_in;
mod codec;
pub mod http;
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

pub use built_in::{BuiltInFault, BuiltInLeg, NamesLock, RouterUnavailable};
pub(crate) use codec::strip_suffix_ignore_case;
pub use codec::{
    B32Host, DestHash, Destination, DestinationError, base32_decode_hash, base32_encode,
    base64_decode, base64_encode, hash_of_b32_host, is_i2p_name, sha256,
};
pub use leg::{I2pDatagrams, I2pLeg, Peer, unsupported_datagrams, unsupported_kind};
pub use options::{I2pSessionOptions, LENGTH, LENGTH_VARIANCE, QUANTITY, TunnelShape};
#[cfg(test)]
pub(crate) use provider::DESTINATION_SHOWN;
pub use provider::{
    ACCEPT_RETRY_FIRST, FULL_DESTINATION, I2pTunnelProvider, LocalSession, MAX_NAME,
    SESSION_RETRY_FIRST, SamBridge, SessionState,
};
pub(crate) use provider::{
    BRIDGE_UNREACHABLE, SESSION_CREATING, SESSION_FAILED, no_datagrams, shown,
};
pub use sam::{MAX_COMMAND, MAX_LINE, SamResult};
pub use weaver_i2p_proto::session;
