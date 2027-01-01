// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

#[test]
fn every_builtin_provider_has_a_distinct_id_and_declares_its_filters() {
    let registry = VpnProviderRegistry::builtin();
    let mut ids = std::collections::HashSet::new();
    for provider in registry.all() {
        let descriptor = provider.descriptor();
        assert!(ids.insert(descriptor.id), "{:?} twice", descriptor.id);
        assert!(!descriptor.filters.is_empty());
        assert!(descriptor.wireguard.port > 0);
        assert_eq!(
            BuiltinProvider::parse(descriptor.id.as_str()),
            Some(descriptor.id)
        );
    }
    assert_eq!(ids.len(), BuiltinProvider::ALL.len());
    assert_eq!(BuiltinProvider::parse("nonesuch"), None);
}

#[test]
fn a_filter_the_provider_does_not_declare_is_refused() {
    static DESCRIPTOR: ProviderDescriptor = ProviderDescriptor {
        id: BuiltinProvider::Mullvad,
        name: "Test",
        sign_in: SignInKind::None,
        tunnel: TunnelSource::Configuration,
        filters: &[ServerFilterKind::Country],
        wireguard: WireGuardDefaults {
            port: 51820,
            tunnel_addresses: &[],
            dns_servers: &[],
        },
    };
    let ok = ServerFilter {
        country: Some("Sweden".into()),
        ..ServerFilter::default()
    };
    assert_eq!(check_filter(&DESCRIPTOR, &ok), Ok(()));
    let unsupported = ServerFilter {
        tor: Some(true),
        ..ServerFilter::default()
    };
    assert_eq!(
        check_filter(&DESCRIPTOR, &unsupported),
        Err(VpnProviderRefusal::FilterUnsupported)
    );
    let long = ServerFilter {
        country: Some("x".repeat(MAX_VPN_SERVER_TEXT_FILTER + 1)),
        ..ServerFilter::default()
    };
    assert_eq!(
        check_filter(&DESCRIPTOR, &long),
        Err(VpnProviderRefusal::FilterLength)
    );
}

#[test]
fn a_list_keeps_one_server_per_endpoint_and_drops_keyless_ones() {
    let mut a = base_server("a.example", "KEY");
    a.entry_ipv4 = Some("192.0.2.1".parse().unwrap());
    let mut duplicate = a.clone();
    duplicate.name = "dup".into();
    let keyless = base_server("b.example", "");
    let named = base_server("c.example", "KEY");
    let list = finish_list(vec![a.clone(), duplicate, keyless, named.clone()]);
    assert_eq!(list, vec![a, named]);
}
