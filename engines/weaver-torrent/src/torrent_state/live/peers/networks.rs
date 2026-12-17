// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The list moving onto another row of the networks table while it runs:
//! a torrent put on I2P by a tracker keeps no peer of a kind its new row
//! does not hold.

use crate::peer_handle::PeerHandle;
use crate::session::Networks;

use super::PeerStates;

impl PeerStates {
    /// The list is on `networks` from now: it takes no peer of a kind the
    /// row does not hold, and each it has leaves, an idle one at once, a
    /// connected one once its connection, asked to close, has closed
    /// ([`Self::off_network_closed`]).
    pub(crate) fn move_to(&self, networks: Networks) {
        let _admission = self.admission.lock();
        *self.networks.lock() = networks;
        let off: Vec<PeerHandle> = self
            .states
            .iter()
            .map(|e| *e.key())
            .filter(|handle| self.off_network(*handle))
            .collect();
        for handle in off {
            self.leave(handle);
        }
        drop(_admission);
        self.candidates_changed.notify_one();
    }

    /// The row of the networks table the list is on.
    pub(crate) fn networks(&self) -> Networks {
        *self.networks.lock()
    }

    /// The connection of the peer at `handle` closed: one of a kind the
    /// list no longer holds leaves it now.
    pub(crate) fn off_network_closed(&self, handle: PeerHandle) {
        let _admission = self.admission.lock();
        if self.off_network(handle) {
            self.leave(handle);
        }
    }

    /// A candidate picked to connect to that is of a kind the list no
    /// longer holds leaves it, and is not dialled: true. Under the
    /// admission lock.
    pub(super) fn left_off_network(&self, handle: PeerHandle) -> bool {
        if !self.off_network(handle) {
            return false;
        }
        self.leave(handle);
        true
    }

    // Whether the peer at `handle` is of a kind the list does not hold.
    fn off_network(&self, handle: PeerHandle) -> bool {
        let networks = *self.networks.lock();
        handle.network().is_some_and(|n| !networks.holds(n))
    }
}
