// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use bytes::Bytes;
use zeroize::Zeroizing;

use super::{bootstrap::Bootstrap, net::*, store::*};
use crate::{ROUTER_INFO_MAX, RouterHash};

// The router holds its ports, but for the clock, behind pointers.
#[allow(dead_code)]
struct Ports {
    net: Arc<dyn RouterNet>,
    bootstrap: Arc<dyn Bootstrap>,
    store: Arc<dyn RouterStore>,
}

#[test]
fn a_router_record_past_the_limit_is_refused() {
    let full = Bytes::from(vec![0; ROUTER_INFO_MAX]);
    assert_eq!(
        RouterInfoBytes::new(full.clone()).unwrap().as_bytes(),
        &full
    );
    let past = Bytes::from(vec![0; ROUTER_INFO_MAX + 1]);
    assert_eq!(
        RouterInfoBytes::new(past),
        Err(TooLong {
            len: ROUTER_INFO_MAX + 1,
            limit: ROUTER_INFO_MAX,
        })
    );
}

#[test]
fn an_identity_is_written_without_its_keys_route_or_address() {
    let identity = Identity {
        route: RouteKey([0xab; 32]),
        format_version: 1,
        keys: Zeroizing::new(vec![0xcd; 4]),
        listen_port: 23456,
        published: Some("192.0.2.1:23456".parse().unwrap()),
        created_at: UnixSeconds(1),
        last_shutdown_at: None,
    };
    let written = format!("{identity:?}");
    for secret in ["171", "205", "ab", "cd", "192.0.2.1", "23456"] {
        assert!(!written.contains(secret), "{secret} in {written}");
    }
}

#[test]
fn capabilities_and_datagrams_are_written_without_addresses_or_interfaces() {
    let family = |inbound: &str| FamilyCaps {
        udp_payload_max: Some(1472),
        inbound: Some((inbound.parse().unwrap(), AddressSource::Observed)),
        interface: Some("en7secret".into()),
    };
    let caps = Capabilities {
        generation: Generation(3),
        route: Some(RouteKey([0x5e; 32])),
        ipv4: Some(family("192.0.2.1:23456")),
        ipv6: Some(family("[2001:db8::7]:23457")),
    };
    let payload = [0; 9];
    let outgoing = Outgoing {
        to: "198.51.100.4:45678".parse().unwrap(),
        payload: &payload,
    };
    let received = Received {
        len: 9,
        from: "[2001:db8::8]:45679".parse().unwrap(),
    };
    for written in [
        format!("{caps:?}"),
        format!("{outgoing:?}"),
        format!("{received:?}"),
    ] {
        for secret in [
            "192.0.2.1",
            "2001",
            "db8",
            "198.51.100.4",
            "23456",
            "23457",
            "45678",
            "45679",
            "en7secret",
            "5e",
            "94",
        ] {
            assert!(!written.contains(secret), "{secret} in {written}");
        }
    }
}

#[test]
fn a_delta_with_any_row_is_not_empty() {
    let hash = RouterHash::new([1; 32]);
    assert!(Delta::default().is_empty());
    assert!(
        !Delta {
            routers_removed: vec![hash],
            ..Delta::default()
        }
        .is_empty()
    );
    assert!(
        !Delta {
            history_removed: vec![hash],
            ..Delta::default()
        }
        .is_empty()
    );
}

#[test]
fn a_route_with_one_family_carries_nothing_for_the_other() {
    let v4 = FamilyCaps {
        udp_payload_max: None,
        inbound: None,
        ..Default::default()
    };
    let caps = Capabilities {
        generation: Generation(1),
        route: Some(RouteKey([0; 32])),
        ipv4: Some(v4.clone()),
        ipv6: None,
    };
    assert_eq!(
        caps.family(Family::of(&"192.0.2.1:1".parse().unwrap())),
        Some(&v4)
    );
    assert_eq!(
        caps.family(Family::of(&"[2001:db8::1]:1".parse().unwrap())),
        None
    );
}

#[test]
fn an_accept_failure_keeps_the_listener_only_for_arrival_and_resource_errors() {
    use std::io::{Error, ErrorKind};
    let transient = |e: Error| matches!(AcceptError::classify(e), AcceptError::Transient(_));
    let again = |e: Error| matches!(AcceptError::classify(e), AcceptError::Again(_));
    // One arrival failed: the peer aborted or reset it, or the call was
    // interrupted or found nothing ready. The next is accepted at once.
    for kind in [
        ErrorKind::ConnectionAborted,
        ErrorKind::ConnectionReset,
        ErrorKind::Interrupted,
        ErrorKind::WouldBlock,
    ] {
        assert!(again(kind.into()), "{kind:?}");
    }
    // Out of descriptors, buffers or memory, by kind and by host code.
    assert!(transient(ErrorKind::OutOfMemory.into()));
    #[cfg(unix)]
    for code in [24, 23, 12, if cfg!(target_os = "linux") { 105 } else { 55 }] {
        assert!(transient(Error::from_raw_os_error(code)), "{code}");
    }
    #[cfg(windows)]
    for code in [10024, 10055, 8, 14] {
        assert!(transient(Error::from_raw_os_error(code)), "{code}");
    }
    // Anything else ends the listener, and the router binds another.
    for kind in [
        ErrorKind::NetworkDown,
        ErrorKind::InvalidInput,
        ErrorKind::NotConnected,
        ErrorKind::PermissionDenied,
        ErrorKind::Other,
    ] {
        assert!(!transient(kind.into()) && !again(kind.into()), "{kind:?}");
    }
    #[cfg(unix)]
    assert!(!transient(Error::from_raw_os_error(9)));
}
