// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_tunnel::i2p::BuiltInLeg;

use super::*;

// A leg carries a DHT only when it both sends and takes Datagram1 and raw:
// the built-in router's does; one missing any of the four does not, and
// the external router's, which lists none, does not.
#[test]
fn a_leg_carries_a_dht_only_when_it_sends_and_takes_both_kinds() {
    assert!(carries(BuiltInLeg::CAPABILITIES));
    assert!(!carries(Capabilities::default()));
    let both = DatagramKinds::NONE
        .with(DatagramKind::Datagram1)
        .with(DatagramKind::Raw);
    assert!(carries(Capabilities {
        sends: both,
        takes: both
    }));
    for left in [DatagramKind::Datagram1, DatagramKind::Raw] {
        let one = DatagramKinds::NONE.with(left);
        assert!(!carries(Capabilities {
            sends: one,
            takes: both
        }));
        assert!(!carries(Capabilities {
            sends: both,
            takes: one
        }));
    }
    // Datagram2 and Datagram3 stand for neither.
    let signed = DatagramKinds::NONE
        .with(DatagramKind::Datagram2)
        .with(DatagramKind::Datagram3);
    assert!(!carries(Capabilities {
        sends: signed,
        takes: signed
    }));
}

// Each carry travels as its own kind and sender, and only the DHT's two
// kinds are read back as one.
#[test]
fn each_carry_travels_as_its_own_kind() {
    for carry in [Carry::Repliable, Carry::Raw] {
        assert_eq!(Carry::of(carry.kind()), Some(carry));
        assert_eq!(carry.sender().kind(), carry.kind());
    }
    assert_eq!(Carry::Repliable.kind(), DatagramKind::Datagram1);
    assert_eq!(Carry::Raw.kind(), DatagramKind::Raw);
    assert_eq!(Carry::of(DatagramKind::Datagram2), None);
    assert_eq!(Carry::of(DatagramKind::Datagram3), None);
}
