// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! How a client names itself to peers and trackers.

use weaver_torrent::core::Id20;
use weaver_torrent::core::peer_id::{url_random, weaver_prefix as prefix_for};
use weaver_torrent::tracker::AnnounceShape;
use weaver_torrent::{Announcing, Completion, Identity, Leave, TrackerIds};

/// A client's Azureus-style peer-id prefix, the User-Agent of its HTTP
/// announces, the `v` of its extended handshake and the shape of its
/// announces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientIdentity {
    prefix: [u8; 8],
    user_agent: &'static str,
    version: &'static str,
    shape: &'static AnnounceShape,
}

/// The identity of this build: `-WV<major><minor:02><patch>-`, `Weaver/<version>`.
pub const IDENTITY: ClientIdentity = ClientIdentity::new(
    prefix_for(env!("CARGO_PKG_VERSION")),
    concat!("Weaver/", env!("CARGO_PKG_VERSION")),
    concat!("Weaver/", env!("CARGO_PKG_VERSION")),
    &AnnounceShape::WEAVER,
);

impl ClientIdentity {
    pub const fn new(
        prefix: [u8; 8],
        user_agent: &'static str,
        version: &'static str,
        shape: &'static AnnounceShape,
    ) -> Self {
        Self {
            prefix,
            user_agent,
            version,
            shape,
        }
    }

    pub const fn prefix(&self) -> &[u8; 8] {
        &self.prefix
    }

    pub const fn user_agent(&self) -> &'static str {
        self.user_agent
    }

    pub const fn version(&self) -> &'static str {
        self.version
    }

    /// This client under a fresh peer id and tracker key.
    pub fn identity(&self) -> Identity {
        self.identity_of(&TorrentIdentity::fresh())
    }

    /// This client as the torrent `own` is: its peer id carries this
    /// client's prefix before the torrent's own bytes, and it sends each
    /// tracker back the id that tracker gave `own`.
    pub fn identity_of(&self, own: &TorrentIdentity) -> Identity {
        Identity {
            peer_id: self.peer_id_of(own),
            tracker_key: own.tracker_key,
            version: self.version.to_owned(),
            user_agent: self.user_agent.to_owned(),
            tracker_ids: own.tracker_ids.clone(),
            completion: own.completion.clone(),
            announcing: own.announcing.clone(),
            shape: self.shape,
        }
    }

    fn peer_id_of(&self, own: &TorrentIdentity) -> Id20 {
        let mut id = [0u8; 20];
        id[..8].copy_from_slice(&self.prefix);
        id[8..].copy_from_slice(&own.peer_id);
        Id20::new(id)
    }
}

/// Who a torrent is to its peers and trackers for as long as it is kept in
/// this process: the bytes of its peer id after the client's prefix, its
/// tracker key, the `tracker id` each tracker gave it, and whether a tracker
/// was told it completed. A pause, a session reopening or a route change
/// keeps it; a restart or a remove and add again makes another.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentIdentity {
    peer_id: [u8; 12],
    tracker_key: u32,
    tracker_ids: TrackerIds,
    completion: Completion,
    announcing: Announcing,
}

impl TorrentIdentity {
    pub fn fresh() -> Self {
        let mut peer_id = [0u8; 12];
        url_random(&mut peer_id);
        let mut key = [0u8; 4];
        getrandom::fill(&mut key).expect("system randomness");
        Self {
            peer_id,
            tracker_key: u32::from_le_bytes(key),
            tracker_ids: TrackerIds::default(),
            completion: Completion::default(),
            announcing: Announcing::default(),
        }
    }

    /// The torrent begins to leave its session, to go on in another, unless
    /// it is asked to start anew before the session has let it go.
    pub fn leaving(&self) -> Leave {
        self.announcing.leaving()
    }

    /// The torrent's next run is a start to its trackers, not the run that
    /// left its session going on.
    pub fn starts_anew(&self) {
        self.announcing.forget();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_encodes_major_minor_patch() {
        assert_eq!(&prefix_for("0.17.0"), b"-WV0170-");
        assert_eq!(&prefix_for("1.2.3"), b"-WV1023-");
        assert_eq!(&prefix_for("0.16.12"), b"-WV016C-");
        assert_eq!(&prefix_for("0.17.0-rc.1"), b"-WV0170-");
    }

    #[test]
    fn identity_follows_the_package_version() {
        assert_eq!(IDENTITY.prefix(), &prefix_for(env!("CARGO_PKG_VERSION")));
        assert_eq!(
            IDENTITY.user_agent(),
            format!("Weaver/{}", env!("CARGO_PKG_VERSION"))
        );
    }

    #[test]
    fn peer_ids_share_the_prefix_and_differ() {
        let first = IDENTITY.identity().peer_id;
        let second = IDENTITY.identity().peer_id;
        assert_eq!(&first.0[..8], IDENTITY.prefix());
        assert_eq!(&second.0[..8], IDENTITY.prefix());
        assert_ne!(first, second);
        assert!(weaver_torrent::core::peer_id::try_decode_peer_id(first).is_some());
    }
}
