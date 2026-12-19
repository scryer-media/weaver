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
