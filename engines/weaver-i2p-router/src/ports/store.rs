// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a restart needs.

use std::{fmt, net::SocketAddr};

use bytes::Bytes;
use weaver_i2p_proto::{ROUTER_INFO_MAX, RouterHash};
use zeroize::Zeroizing;

use super::{BoxFuture, net::RouteKey};

/// Maximum RouterInfo rows per SQL upsert. The checkpoint reserves scratch space
/// for one statement's bindings inside the transaction.
pub const CHECKPOINT_BATCH: usize = 64;

/// Maximum history rows per SQL upsert, subject to the backend bind limit.
pub const HISTORY_CHECKPOINT_BATCH: usize = 256;

/// The most RouterInfo rows a store holds. The router keeps fewer when it
/// is configured to.
pub const MAX_ROUTERS: usize = 250_000;

/// The most RouterInfo rows, and the most removals, one save carries.
pub const CHECKPOINT_ROUTERS: usize = 5_000;

/// Maximum number of RouterInfo records per recovery read.
pub const ROUTER_PAGE: usize = 64;

/// The smaller history records fit a wider page in the same scratch space.
pub const HISTORY_PAGE: usize = 256;

/// The router's storage.
///
/// Only the router directory is stored. What was learned through an
/// address's tunnels, and the addresses themselves, never reach a store.
pub trait RouterStore: Send + Sync + 'static {
    /// The saved identity, None when there is none.
    fn load_identity(&self) -> BoxFuture<'_, Result<Option<Identity>, IdentityError>>;

    /// Saves `identity` in place of the one before, in a transaction of its
    /// own, encrypted. It is durable once this returns; on an error the one
    /// before is untouched. The router uses no identity before then.
    fn commit_identity<'a>(
        &'a self,
        identity: &'a Identity,
    ) -> BoxFuture<'a, Result<(), StoreFault>>;

    /// Router records past `after`, by hash, at most `limit`.
    fn load_routers(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> BoxFuture<'_, Result<Page<StoredRouter>, StoreFault>>;

    /// The record of one router, by its primary key, None when there is
    /// none. Read again when a record the router let go of is used.
    fn load_router(
        &self,
        hash: RouterHash,
    ) -> BoxFuture<'_, Result<Option<StoredRouter>, StoreFault>>;

    /// Router histories past `after`, by hash, at most `limit`.
    fn load_history(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> BoxFuture<'_, Result<Page<StoredHistory>, StoreFault>>;

    /// Saves the rows that changed, in one transaction. The router calls
    /// this at a bounded rate, and not at all when nothing changed. A save
    /// begun before the operator cleared the rows writes nothing.
    fn save(&self, delta: Delta) -> BoxFuture<'_, Result<(), StoreFault>>;

    /// Removes one bounded batch of what `prune` names, oldest first and
    /// then by hash, and says whether more is left.
    fn prune(&self, prune: Prune) -> BoxFuture<'_, Result<bool, StoreFault>>;
}

/// Seconds since 1970, UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnixSeconds(pub u64);

/// The router's identity as a restart needs it.
///
/// The router hands its keys over in the clear and the store encrypts them
/// with the instance key, which the router never sees.
#[derive(Clone, PartialEq, Eq)]
pub struct Identity {
    /// The route it was made on.
    pub route: RouteKey,
    /// The version of `keys`' encoding, which is the router's own.
    pub format_version: u32,
    pub keys: Zeroizing<Vec<u8>>,
    pub listen_port: u16,
    /// The address last published, if any.
    pub published: Option<SocketAddr>,
    pub created_at: UnixSeconds,
    /// When it last stopped; None when it is running, or did not stop
    /// cleanly.
    pub last_shutdown_at: Option<UnixSeconds>,
}

// Keys and addresses are never written.
impl fmt::Debug for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Identity")
            .field("format_version", &self.format_version)
            .field("created_at", &self.created_at)
            .field("last_shutdown_at", &self.last_shutdown_at)
            .finish_non_exhaustive()
    }
}

/// Why the saved identity was not loaded.
#[derive(Debug, thiserror::Error)]
pub enum IdentityError {
    /// It is there and cannot be decrypted or decoded. The router stops and
    /// says so; it never replaces the identity by itself.
    #[error("the saved identity cannot be read")]
    Unreadable,
    #[error("the store failed")]
    Store(#[from] StoreFault),
}

/// Why the store failed, by cause. What it says names no SQL value, URL or
/// key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, thiserror::Error)]
pub enum StoreFault {
    /// The identity was reset after this view of the store was made.
    #[error("the I2P identity was reset")]
    Reset,
    /// The instance has no persistent key: none, or one that lives only for
    /// this run.
    #[error("the I2P router needs a persistent instance key")]
    EphemeralKey,
    /// A value to save, or a saved row, is not valid router state.
    #[error("the I2P router state is invalid")]
    Invalid,
    /// The database did not answer or refused the statement.
    #[error("the I2P router storage is unavailable")]
    Unavailable,
    /// The identity's keys could not be sealed with the instance key.
    #[error("the I2P identity could not be sealed")]
    Seal,
}

/// Some rows, in order of their hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T> {
    pub rows: Vec<T>,
    /// Whether rows follow the last of these.
    pub more: bool,
}

/// A router record as it is stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRouter {
    pub hash: RouterHash,
    /// The record's own date, by which its age is judged.
    pub published_at: UnixSeconds,
    pub format_version: u32,
    pub info: RouterInfoBytes,
}

/// How a router has served us, as it is stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredHistory {
    pub hash: RouterHash,
    pub last_used_at: UnixSeconds,
    pub format_version: u32,
    pub history: HistoryBytes,
}

/// The rows that changed since the last save.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Delta {
    pub routers: Vec<StoredRouter>,
    pub routers_removed: Vec<RouterHash>,
    pub history: Vec<StoredHistory>,
    pub history_removed: Vec<RouterHash>,
}

impl Delta {
    pub fn is_empty(&self) -> bool {
        let Self {
            routers,
            routers_removed,
            history,
            history_removed,
        } = self;
        routers.is_empty()
            && routers_removed.is_empty()
            && history.is_empty()
            && history_removed.is_empty()
    }
}

/// Which rows have outlived their use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Prune {
    /// Router records published before this go.
    pub routers_before: UnixSeconds,
    /// The most router records kept.
    pub routers_kept: usize,
    /// Histories last used before this go.
    pub history_before: UnixSeconds,
    /// The most histories kept.
    pub history_kept: usize,
}

/// A value past its size limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{len} bytes is past the limit of {limit}")]
pub struct TooLong {
    pub len: usize,
    pub limit: usize,
}

macro_rules! bounded_bytes {
    ($(#[$doc:meta])* $name:ident, $limit:expr) => {
        $(#[$doc])*
        #[derive(Clone, PartialEq, Eq)]
        pub struct $name(Bytes);

        impl $name {
            /// The most bytes one holds.
            pub const LIMIT: usize = $limit;

            pub fn new(bytes: Bytes) -> Result<Self, TooLong> {
                if bytes.len() > Self::LIMIT {
                    return Err(TooLong {
                        len: bytes.len(),
                        limit: Self::LIMIT,
                    });
                }
                Ok(Self(bytes))
            }
            pub fn as_bytes(&self) -> &Bytes {
                &self.0
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($name), "({} bytes)"), self.0.len())
            }
        }
    };
}

bounded_bytes! {
    /// A signed router record, as it came off the wire.
    RouterInfoBytes, ROUTER_INFO_MAX
}
bounded_bytes! {
    /// A router's history in the router's own versioned encoding.
    HistoryBytes, 256
}
