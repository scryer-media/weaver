// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

const KEY: &str = "yAnz5TF+lXXJte14tji3zlMNq+hd2rYUIgJBgB3fBmk=";
const PEER: &str = "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=";
const PSK: &str = "FpCyhws9cxwWoV4xELtfJvjJN+zQVRPISllRWgeopVE=";

const DNS: [IpAddr; 1] = [IpAddr::V4(Ipv4Addr::new(10, 9, 0, 1))];
const DEFAULTS: WireGuardDefaults = WireGuardDefaults {
    port: 51820,
    tunnel_addresses: &["10.9.0.2/32"],
    dns_servers: &DNS,
};

fn server(port_forward: bool) -> ProviderServer {
    ProviderServer {
        entry_ipv4: Some("185.159.157.1".parse().unwrap()),
        entry_ipv6: Some("2a07:b944::1".parse().unwrap()),
        hostname: "node-ch-01.example.net".into(),
        name: "CH#1".into(),
        country_code: "CH".into(),
        country: "Switzerland".into(),
        region: String::new(),
        city: "Zurich".into(),
        isp: String::new(),
        public_key: PEER.into(),
        categories: vec!["P2P".into()],
        port_forward,
        free: false,
        secure_core: false,
        tor: false,
        stream: true,
        owned: false,
        dedicated: false,
    }
}

fn bare_tunnel(natpmp: bool) -> AccountTunnel {
    AccountTunnel {
        private_key: KEY.into(),
        preshared_key: None,
        tunnel_addresses: Vec::new(),
        dns_servers: Vec::new(),
        mtu: None,
        keepalive_seconds: None,
        natpmp,
    }
}

// A configuration naming none of its tunnel settings takes the provider's
// defaults, and the editor's for the rest; the result is one a save takes.
#[test]
fn a_bare_configuration_takes_the_providers_defaults() {
    let profile = proxy_from_server(
        7,
        "CH#1".into(),
        &server(true),
        &bare_tunnel(true),
        &DEFAULTS,
    );
    assert_eq!(profile.id, 7);
    assert_eq!(profile.name, "CH#1");
    assert_eq!(profile.kind, ProxyKind::WireGuard);
    assert!(profile.enabled);
    assert_eq!(profile.host, "185.159.157.1");
    assert_eq!(profile.port, 51820);
    assert_eq!(profile.peer_public_key.as_deref(), Some(PEER));
    assert_eq!(profile.tunnel_addresses, vec!["10.9.0.2/32".to_owned()]);
    assert_eq!(profile.dns_servers, DNS.to_vec());
    assert_eq!(profile.secrets.private_key.as_deref(), Some(KEY));
    assert_eq!(profile.secrets.preshared_key, None);
    assert_eq!(profile.mtu, 1280);
    assert_eq!(profile.keepalive_seconds, Some(25));
    assert_eq!(profile.timeout_seconds, 30);
    assert_eq!(profile.dns_profile_id, SYSTEM_DNS_PROFILE_ID);
    assert_eq!(profile.forwarded_port, None);
    assert!(profile.natpmp);
    profile.validate().unwrap();
}

// What the pasted configuration names wins over the provider's defaults.
#[test]
fn the_pasted_configuration_wins_over_the_defaults() {
    let tunnel = AccountTunnel {
        preshared_key: Some(PSK.into()),
        tunnel_addresses: vec!["10.2.0.2/32".into(), "2a07:b944::2:2/128".into()],
        dns_servers: vec!["10.2.0.1".parse().unwrap()],
        mtu: Some(1420),
        keepalive_seconds: Some(15),
        ..bare_tunnel(false)
    };
    let profile = proxy_from_server(1, "x".into(), &server(true), &tunnel, &DEFAULTS);
    assert_eq!(
        profile.tunnel_addresses,
        vec!["10.2.0.2/32".to_owned(), "2a07:b944::2:2/128".to_owned()]
    );
    assert_eq!(
        profile.dns_servers,
        vec!["10.2.0.1".parse::<IpAddr>().unwrap()]
    );
    assert_eq!(profile.mtu, 1420);
    assert_eq!(profile.keepalive_seconds, Some(15));
    assert_eq!(profile.secrets.preshared_key.as_deref(), Some(PSK));
    profile.validate().unwrap();
}

// A server the provider gives no address for is dialled by its hostname.
#[test]
fn a_server_without_an_address_is_dialled_by_name() {
    let mut named = server(false);
    named.entry_ipv4 = None;
    assert_eq!(named.endpoint(), "node-ch-01.example.net");
    let profile = proxy_from_server(1, "x".into(), &named, &bare_tunnel(false), &DEFAULTS);
    assert_eq!(profile.host, "node-ch-01.example.net");
    profile.validate().unwrap();
}

// NAT-PMP needs both a server that forwards ports and a configuration that
// asked for it.
#[test]
fn natpmp_needs_a_forwarding_server_and_the_configurations_flag() {
    for (forwards, asked, expected) in [
        (true, true, true),
        (true, false, false),
        (false, true, false),
        (false, false, false),
    ] {
        let profile = proxy_from_server(
            1,
            "x".into(),
            &server(forwards),
            &bare_tunnel(asked),
            &DEFAULTS,
        );
        assert_eq!(
            profile.natpmp, expected,
            "forwards {forwards} asked {asked}"
        );
    }
}

// A registered tunnel replaces the key, the server and the address, and
// leaves what the operator may have set on the proxy.
#[test]
fn a_registered_tunnel_replaces_the_key_and_keeps_the_operators_settings() {
    let registered = |host| registered_at(host, &DNS);
    let mut profile = registered("192.0.2.1").into_proxy(4, "CH".into());
    profile.validate().unwrap();
    // The editor's defaults, as a proxy of an account's tunnel has.
    let pasted = proxy_from_server(
        4,
        "CH".into(),
        &server(false),
        &bare_tunnel(false),
        &DEFAULTS,
    );
    assert_eq!(
        (profile.mtu, profile.keepalive_seconds, profile.enabled),
        (pasted.mtu, pasted.keepalive_seconds, pasted.enabled)
    );
    assert_eq!((profile.host.as_str(), profile.port), ("192.0.2.1", 1337));
    assert_eq!(profile.secrets.private_key.as_deref(), Some(KEY));
    assert_eq!(profile.dns_servers, DNS.to_vec());

    profile.dns_servers = vec!["10.7.7.7".parse().unwrap()];
    profile.mtu = 1400;
    profile.enabled = false;
    registered("192.0.2.2").apply(&mut profile);
    assert_eq!(profile.host, "192.0.2.2");
    assert_eq!(profile.dns_servers, ["10.7.7.7".parse::<IpAddr>().unwrap()]);
    assert_eq!((profile.mtu, profile.enabled), (1400, false));
    assert!(!format!("{:?}", registered("192.0.2.2")).contains(KEY));
}

fn registered_at(host: &str, dns_servers: &[IpAddr]) -> RegisteredTunnel {
    RegisteredTunnel {
        private_key: KEY.into(),
        host: host.into(),
        port: 1337,
        peer_public_key: PEER.into(),
        tunnel_addresses: vec!["10.1.2.3/32".into()],
        dns_servers: dns_servers.to_vec(),
    }
}

// The next key's DNS servers replace the last one's, never the operator's,
// and what each key came with is recorded either way.
#[test]
fn a_registered_tunnel_replaces_only_the_dns_servers_the_last_one_gave() {
    let of = |last: u8| vec![IpAddr::from([10, 0, 0, last])];
    let (old, new, own) = (of(1), of(2), of(9));
    for (case, listed, known, expected) in [
        ("the last key's", &old, Some(&old), &new),
        ("the operator's", &own, Some(&old), &own),
        ("taken away", &vec![], Some(&old), &new),
        ("not known", &old, None, &old),
        ("not known and none", &vec![], None, &new),
    ] {
        let mut profile = registered_at("192.0.2.1", &old).into_proxy(4, "CH".into());
        assert_eq!(profile.registered_dns_servers.as_ref(), Some(&old));
        profile.dns_servers = listed.clone();
        profile.registered_dns_servers = known.cloned();
        registered_at("192.0.2.2", &new).apply(&mut profile);
        assert_eq!(&profile.dns_servers, expected, "{case}");
        assert_eq!(
            profile.registered_dns_servers.as_ref(),
            Some(&new),
            "{case}"
        );
    }
}

#[test]
fn a_tunnel_with_a_bad_key_is_refused() {
    assert!(bare_tunnel(false).validate(&DEFAULTS).is_ok());
    let bad = AccountTunnel {
        private_key: "not a key".into(),
        ..bare_tunnel(false)
    };
    assert!(bad.validate(&DEFAULTS).is_err());
}

#[test]
fn a_sealed_tunnel_reads_back_and_another_format_does_not() {
    let tunnel = AccountTunnel {
        mtu: Some(1400),
        ..bare_tunnel(true)
    };
    let sealed = account_tunnel_to_sealed_json(Some(&tunnel));
    assert_eq!(account_tunnel_from_sealed_json(&sealed), Ok(Some(tunnel)));
    let other = sealed.replace("\"format\":1", "\"format\":99");
    for unreadable in [other.as_str(), "garbage", "{\"format\":1}"] {
        assert_eq!(
            account_tunnel_from_sealed_json(unreadable),
            Err(TunnelUnreadable)
        );
    }
}

// An account that holds no tunnel says so, and holds no key.
#[test]
fn a_sealed_absence_of_a_tunnel_reads_back_as_none() {
    let sealed = account_tunnel_to_sealed_json(None);
    assert_eq!(sealed, "{\"format\":1,\"tunnel\":null}");
    assert_eq!(account_tunnel_from_sealed_json(&sealed), Ok(None));
}

#[test]
fn a_taken_name_gets_a_counter() {
    let taken = ["CH#1", "CH#1 (2)"];
    assert_eq!(unique_proxy_name("CH#2", taken.iter().copied()), "CH#2");
    assert_eq!(unique_proxy_name("CH#1", taken.iter().copied()), "CH#1 (3)");
    assert_eq!(unique_proxy_name("  ", taken.iter().copied()), "VPN server");
}

// Equal lists have equal digests in any order; any change moves it.
#[test]
fn the_digest_ignores_order_and_sees_changes() {
    let a = server(true);
    let mut b = server(false);
    b.entry_ipv4 = Some("185.159.157.2".parse().unwrap());
    let digest = server_list_digest(&[a.clone(), b.clone()]);
    assert_eq!(digest, server_list_digest(&[b.clone(), a.clone()]));
    let mut changed = b.clone();
    changed.public_key = KEY.into();
    assert_ne!(digest, server_list_digest(&[a.clone(), changed]));
    let mut flagged = b;
    flagged.tor = true;
    assert_ne!(digest, server_list_digest(&[a, flagged]));
}

#[test]
fn a_filter_names_the_kinds_it_sets() {
    let filter = ServerFilter {
        country: Some("Switzerland".into()),
        port_forward: Some(true),
        ..ServerFilter::default()
    };
    assert_eq!(
        filter.kinds(),
        vec![ServerFilterKind::Country, ServerFilterKind::PortForward]
    );
}

// No secret reaches a debug print.
#[test]
fn secrets_print_redacted() {
    let session = SessionBlob {
        format: SessionFormat::ProtonVpnV1,
        data: serde_json::json!({ "token": "token-secret" }),
    };
    let tunnel = AccountTunnel {
        preshared_key: Some(PSK.into()),
        ..bare_tunnel(false)
    };
    let printed = format!("{session:?} {tunnel:?}");
    for secret in ["token-secret", KEY, PSK] {
        assert!(!printed.contains(secret), "{printed}");
    }
}

#[test]
fn a_wireguard_key_is_32_bytes_of_base64() {
    assert!(is_wireguard_key(PEER));
    assert!(!is_wireguard_key("not a key"));
    assert!(!is_wireguard_key("AAAA"));
}

// The stored spelling of a session, and a stored one of a format this build
// does not list, which is no session.
#[test]
fn a_stored_session_names_its_format() {
    let session = SessionBlob {
        format: SessionFormat::ProtonVpnV1,
        data: serde_json::json!({}),
    };
    let stored = r#"{"format":"protonvpn-session-v1","data":{}}"#;
    assert_eq!(weaver_json::to_string(&session).unwrap(), stored);
    assert!(weaver_json::from_str::<SessionBlob>(stored).unwrap() == session);
    let unlisted = r#"{"format":"protonvpn-session-v2","data":{}}"#;
    assert!(weaver_json::from_str::<SessionBlob>(unlisted).is_err());
}
