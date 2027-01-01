// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::pipe::{DialError, Dialed, Dialer, DnsServer, Purpose, Target};
use std::{sync::Arc, time::Duration};

fn proxy(system_fallback: bool) -> Names {
    Names::new(
        DnsChoice::Proxy {
            trust: Trust::AsSent,
            system_fallback,
        },
        None,
    )
}

#[test]
fn a_stage_with_no_proxy_is_answered_by_the_host_when_the_profile_falls_back() {
    assert!(matches!(proxy(true).at_egress(false), Naming::Host));
}

#[test]
fn a_stage_with_no_proxy_fails_its_lookups_when_the_profile_does_not_fall_back() {
    let Naming::Refused(reason) = proxy(false).at_egress(false) else {
        panic!("a proxy-less stage was answered");
    };
    assert_eq!(reason, NamesRefused::NoProxy);
}

#[test]
fn a_proxy_endpoint_is_named_by_the_host_whatever_the_fallback() {
    for system_fallback in [false, true] {
        assert!(matches!(
            proxy(system_fallback).at_egress(true),
            Naming::Host
        ));
        assert!(matches!(
            proxy(system_fallback).for_endpoint().at_egress(false),
            Naming::Host
        ));
    }
}

#[test]
fn a_stage_through_a_proxy_hands_it_the_name_whatever_the_fallback() {
    for system_fallback in [false, true] {
        assert!(matches!(
            proxy(system_fallback).at_hop("hop", None),
            Naming::Proxy
        ));
    }
}

#[test]
fn a_wireguard_hop_that_lists_no_dns_servers_fails_the_lookup_when_the_proxy_answers() {
    for system_fallback in [false, true] {
        let Naming::Refused(reason) = proxy(system_fallback).at_hop("hop", Some(&[])) else {
            panic!("a WireGuard hop with no DNS servers was answered");
        };
        assert_eq!(reason, NamesRefused::TunnelListsNone);
    }
}

#[test]
fn a_wireguard_hop_that_lists_several_dns_servers_asks_every_one() {
    let servers = [
        DnsServer::plain("10.64.0.1".parse().unwrap()),
        DnsServer::plain("10.64.0.2".parse().unwrap()),
    ];
    let Naming::ProxyServers { servers: asked, .. } = proxy(false).at_hop("hop", Some(&servers))
    else {
        panic!("a WireGuard hop's servers were not asked");
    };
    assert_eq!(asked, servers);
}

// An inner proxy's own address: listed servers are asked on the path below
// the hop that carries it, and on the host's profile the carrier resolves it:
// a proxy is handed the name, a WireGuard tunnel's servers are asked through
// it, and one with none fails. A first hop's is the host's.
#[test]
fn an_inner_proxys_address_is_asked_below_its_hop_or_of_the_host() {
    let servers = vec![DnsServer::plain("192.0.2.53".parse().unwrap())];
    let weaver = Names::new(
        DnsChoice::Weaver {
            servers: servers.clone(),
            trust: Trust::AsSent,
            transit: DnsTransit::Egress,
        },
        None,
    );
    let Naming::ProxyServers { servers: asked, .. } = weaver.for_endpoint().at_hop("hop", None)
    else {
        panic!("an inner proxy's listed servers were not asked through the hop beneath");
    };
    assert_eq!(asked, servers);
    let system = Names::new(DnsChoice::System, None).for_endpoint();
    assert!(matches!(system.at_hop("hop", None), Naming::Proxy));
    let tunnel = [DnsServer::plain("10.64.0.1".parse().unwrap())];
    let Naming::ProxyServers { servers: asked, .. } = system.at_hop("hop", Some(&tunnel)) else {
        panic!("a WireGuard carrier's servers were not asked");
    };
    assert_eq!(asked, tunnel);
    assert!(matches!(
        system.at_hop("hop", Some(&[])),
        Naming::Refused(_)
    ));
    assert!(matches!(system.at_egress(false), Naming::Host));
}

// What a naming came to, in terms the table below states: the resolver,
// the servers it lists, the trust they are judged by, and the held slot
// (the hop's path, or "egress") whose answers and TLS sessions it uses.
#[derive(Debug, PartialEq)]
enum Named {
    Host,
    Proxy,
    Refused(NamesRefused),
    I2pOnly,
    AtEgress {
        servers: Vec<DnsServer>,
        trust: Trust,
        slot: String,
    },
    ThroughHop {
        servers: Vec<DnsServer>,
        trust: Trust,
        slot: String,
    },
}

const PATH: &str = "hop-path";
const REFUSED: NamesRefused = NamesRefused::ProfileMissing(5);

// What a lookup that nothing may answer says for each cause.
#[test]
fn each_refusal_says_its_cause() {
    let said = [
        (
            NamesRefused::Unscoped,
            "no route's DNS profile is in scope for this lookup",
        ),
        (REFUSED, "DNS profile 5 does not exist"),
        (
            NamesRefused::ListMissing("home".into()),
            "DNS profile home names a server list that does not exist",
        ),
        (
            NamesRefused::ListUnreadable {
                list: 3,
                fault: StoredFault::new(std::io::Error::other("not the stored form")),
            },
            "the stored servers of DNS server list 3 cannot be read (not the stored form)",
        ),
        (NamesRefused::EgressMissing(9), "egress 9 does not exist"),
        (
            NamesRefused::ProxyProfileUnset,
            "the proxy's DNS profile is not set",
        ),
        (
            NamesRefused::PoolLegUnnamed,
            "the pool's leg names by no DNS profile",
        ),
        (
            NamesRefused::NoEgress,
            "the route's DNS servers have no egress to be asked from",
        ),
        (
            NamesRefused::NoProxy,
            "the route's DNS is answered by its proxy, and this stage has no proxy",
        ),
        (
            NamesRefused::CarrierListsNone,
            "the WireGuard proxy carrying this proxy lists no DNS servers",
        ),
        (
            NamesRefused::TunnelListsNone,
            "the WireGuard proxy lists no DNS servers",
        ),
        (
            NamesRefused::OnlyWireGuardValidates,
            "only a WireGuard proxy's answers can be validated here",
        ),
    ];
    for (refused, words) in said {
        assert_eq!(refused.to_string(), words);
    }
}

// The one held slot whose answers and sessions the naming holds.
fn slot_of(
    names: &Names,
    answers: &Arc<ResolutionCache<DialError>>,
    sessions: &Arc<DnsSessions>,
) -> String {
    let held = names.inner.held.lock().expect("held names");
    let slots: Vec<&String> = held
        .iter()
        .filter(|(_, held)| {
            Arc::ptr_eq(&held.answers, answers) && Arc::ptr_eq(&held.sessions, sessions)
        })
        .map(|(path, _)| path)
        .collect();
    assert_eq!(slots.len(), 1, "held in {slots:?}");
    slots[0].clone()
}

fn seen(names: &Names, naming: Naming) -> Named {
    match naming {
        Naming::Host => Named::Host,
        Naming::Proxy => Named::Proxy,
        Naming::Refused(reason) => Named::Refused(reason),
        Naming::I2pOnly => Named::I2pOnly,
        Naming::Servers {
            servers,
            trust,
            egress,
            answers,
            sessions,
        } => {
            let own = names.inner.egress.as_ref().expect("the names' egress");
            assert!(Arc::ptr_eq(own, &egress), "asked from another egress");
            Named::AtEgress {
                servers,
                trust,
                slot: slot_of(names, &answers, &sessions),
            }
        }
        Naming::ProxyServers {
            servers,
            trust,
            answers,
            sessions,
        } => Named::ThroughHop {
            servers,
            trust,
            slot: slot_of(names, &answers, &sessions),
        },
    }
}

#[derive(Clone, Copy, Debug)]
enum HopKind {
    // A WireGuard tunnel that lists DNS servers.
    Lists,
    // A WireGuard tunnel that lists none.
    ListsNone,
    // Any other proxy.
    NotATunnel,
}

#[derive(Clone, Copy, Debug)]
enum Cell {
    // At the egress, with the caller's endpoint flag.
    Egress { caller: bool },
    // Through a hop of the kind given.
    Hop { tunnel: HopKind },
}

fn listed() -> Vec<DnsServer> {
    vec![
        DnsServer::plain("192.0.2.53".parse().unwrap()),
        DnsServer {
            address: "192.0.2.54:853".parse().unwrap(),
            wire: crate::dns::Wire::Tls { name: None },
        },
    ]
}

fn tunnel_servers() -> Vec<DnsServer> {
    vec![
        DnsServer::plain("10.64.0.1".parse().unwrap()),
        DnsServer::plain("10.64.0.2".parse().unwrap()),
    ]
}

// The truth table, row by row: what each choice gives at each cell, with
// `own` the names' own endpoint flag and `has_egress` whether the names
// have an egress to ask listed servers from.
fn expected(choice: &DnsChoice, cell: Cell, own: bool, has_egress: bool) -> Named {
    let refused = Named::Refused;
    let at_egress = |servers: Vec<DnsServer>, trust: Trust| {
        if has_egress {
            Named::AtEgress {
                servers,
                trust,
                slot: "egress".to_owned(),
            }
        } else {
            refused(NamesRefused::NoEgress)
        }
    };
    let through_hop = |servers: Vec<DnsServer>, trust: Trust| Named::ThroughHop {
        servers,
        trust,
        slot: PATH.to_owned(),
    };
    match (choice, cell) {
        (DnsChoice::Refused(reason), _) => refused(reason.clone()),
        // At the egress.
        (DnsChoice::System, Cell::Egress { .. }) => Named::Host,
        (DnsChoice::Proxy { .. }, Cell::Egress { caller }) if caller || own => Named::Host,
        (
            DnsChoice::Proxy {
                system_fallback, ..
            },
            Cell::Egress { .. },
        ) => {
            if *system_fallback {
                Named::Host
            } else {
                refused(NamesRefused::NoProxy)
            }
        }
        (DnsChoice::Weaver { trust, .. }, Cell::Egress { .. }) => at_egress(listed(), *trust),
        // Through a hop.
        (DnsChoice::System, Cell::Hop { .. }) if !own => Named::Host,
        (DnsChoice::System, Cell::Hop { tunnel }) => match tunnel {
            HopKind::Lists => through_hop(tunnel_servers(), Trust::AsSent),
            HopKind::ListsNone => refused(NamesRefused::CarrierListsNone),
            HopKind::NotATunnel => Named::Proxy,
        },
        (DnsChoice::Proxy { trust, .. }, Cell::Hop { tunnel }) => match (tunnel, trust) {
            (HopKind::Lists, trust) => through_hop(tunnel_servers(), *trust),
            (HopKind::ListsNone, _) => refused(NamesRefused::TunnelListsNone),
            (HopKind::NotATunnel, Trust::AsSent) => Named::Proxy,
            (HopKind::NotATunnel, Trust::Validate) => refused(NamesRefused::OnlyWireGuardValidates),
        },
        (DnsChoice::Weaver { trust, .. }, Cell::Hop { .. }) if own => through_hop(listed(), *trust),
        (
            DnsChoice::Weaver {
                trust,
                transit: DnsTransit::Egress,
                ..
            },
            Cell::Hop { .. },
        ) => at_egress(listed(), *trust),
        (
            DnsChoice::Weaver {
                trust,
                transit: DnsTransit::Proxy,
                ..
            },
            Cell::Hop { .. },
        ) => through_hop(listed(), *trust),
    }
}

// Every choice, at every stage, for every endpoint flag, with and without
// an egress: the resolver, its servers, its trust, the slot that holds its
// answers, and each refusal's words.
#[test]
fn the_naming_policy_gives_each_cell_of_its_table() {
    let egress: Arc<dyn Dialer> = Arc::new(crate::test_support::loopback::egress(
        4,
        std::time::Duration::from_secs(30),
    ));
    let mut choices = vec![DnsChoice::Refused(REFUSED), DnsChoice::System];
    for trust in [Trust::AsSent, Trust::Validate] {
        for system_fallback in [false, true] {
            choices.push(DnsChoice::Proxy {
                trust,
                system_fallback,
            });
        }
        for transit in [DnsTransit::Egress, DnsTransit::Proxy] {
            choices.push(DnsChoice::Weaver {
                servers: listed(),
                trust,
                transit,
            });
        }
    }
    let mut cells = vec![
        Cell::Egress { caller: false },
        Cell::Egress { caller: true },
    ];
    for tunnel in [HopKind::Lists, HopKind::ListsNone, HopKind::NotATunnel] {
        cells.push(Cell::Hop { tunnel });
    }
    let tunnel = tunnel_servers();
    let mut checked = 0;
    for choice in &choices {
        for &cell in &cells {
            for own in [false, true] {
                for has_egress in [false, true] {
                    let names = Names::new(choice.clone(), has_egress.then(|| egress.clone()));
                    let names = if own { names.for_endpoint() } else { names };
                    let naming = match cell {
                        Cell::Egress { caller } => names.at_egress(caller),
                        Cell::Hop { tunnel: kind } => names.at_hop(
                            PATH,
                            match kind {
                                HopKind::Lists => Some(tunnel.as_slice()),
                                HopKind::ListsNone => Some(&[]),
                                HopKind::NotATunnel => None,
                            },
                        ),
                    };
                    assert_eq!(
                        seen(&names, naming),
                        expected(choice, cell, own, has_egress),
                        "{choice:?} at {cell:?}, own endpoint {own}, egress {has_egress}"
                    );
                    checked += 1;
                }
            }
        }
    }
    assert_eq!(checked, 200);
}

fn asked_of(host: &str, addresses: Vec<std::net::IpAddr>, purpose: Purpose) -> Target {
    Target {
        host: host.into(),
        port: 80,
        purpose,
        addresses,
    }
}

// The names the canonical test takes for I2P's: a root dot and a bare `i2p`
// included.
const I2P_NAMES: [&str; 4] = ["site.i2p", "SITE.I2P", "site.i2p.", "i2p"];

#[test]
fn an_i2p_naming_takes_i2p_names_and_refuses_the_rest() {
    let naming = Naming::I2pOnly;
    for name in I2P_NAMES {
        assert!(
            naming
                .admit(&asked_of(name, Vec::new(), Purpose::Probe))
                .is_ok(),
            "{name}"
        );
    }
    for refused in [
        asked_of("192.0.2.1", Vec::new(), Purpose::Probe),
        asked_of("2001:db8::1", Vec::new(), Purpose::Probe),
        asked_of("example.com", Vec::new(), Purpose::Probe),
        asked_of("noti2p", Vec::new(), Purpose::Probe),
        asked_of(
            "site.i2p",
            vec!["192.0.2.1".parse().unwrap()],
            Purpose::Probe,
        ),
    ] {
        assert!(
            matches!(naming.admit(&refused), Err(DialError::NotAnI2pName { .. })),
            "{} was let through",
            refused.host
        );
    }
}

// A dialer that counts what it is asked to dial and answers none of it.
#[derive(Default)]
struct Asked(std::sync::atomic::AtomicUsize);
#[async_trait::async_trait]
impl Dialer for Asked {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
        None
    }
    async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(DialError::SessionBudget)
    }
    fn budget(&self) -> Duration {
        Duration::from_secs(300)
    }
    fn describe(&self) -> String {
        "asked".into()
    }
}

// Every naming but I2P's refuses an I2P name, and asks no resolver it holds
// for it: not its servers, not through the hop, not the host.
#[tokio::test]
async fn an_i2p_name_off_i2p_is_refused_before_any_resolver_is_asked() {
    let asked = Arc::new(Asked::default());
    let servers = || vec![DnsServer::plain("192.0.2.53".parse().unwrap())];
    let namings = [
        Naming::Host,
        Naming::Proxy,
        Naming::Refused(NamesRefused::NoProxy),
        Naming::servers_own(servers(), Trust::AsSent, asked.clone()),
        Naming::proxy_servers_own(servers(), Trust::AsSent),
    ];
    for naming in &namings {
        for name in I2P_NAMES {
            let target = asked_of(name, Vec::new(), Purpose::Probe);
            assert!(matches!(
                naming.admit(&target),
                Err(DialError::I2pNameOffI2p { .. })
            ));
            let resolved = naming
                .resolve(asked.as_ref(), 1, name, Duration::from_secs(300))
                .await;
            assert!(matches!(resolved, Err(DialError::I2pNameOffI2p { .. })));
        }
        for name in ["example.com", "192.0.2.1", "noti2p"] {
            assert!(
                naming
                    .admit(&asked_of(name, Vec::new(), Purpose::Probe))
                    .is_ok()
            );
        }
    }
    assert_eq!(asked.0.load(std::sync::atomic::Ordering::SeqCst), 0);
}

// The bare egress is a leg that does not end at an I2P proxy: it dials no
// I2P name, looks none up, and one that is a proxy's own address fails the
// route rather than the destination.
#[tokio::test]
async fn an_egress_dials_and_looks_up_no_i2p_name() {
    let egress = crate::test_support::loopback::egress(0, Duration::from_secs(300));
    let name = "off-the-egress.i2p";
    let dialed = egress
        .dial(&asked_of(name, Vec::new(), Purpose::Probe))
        .await;
    assert!(matches!(dialed, Err(DialError::I2pNameOffI2p { .. })));
    let resolved = egress.resolve(name).await;
    assert!(matches!(resolved, Err(DialError::I2pNameOffI2p { .. })));
    assert!(egress.resolve_blocking(name).is_err());
    let endpoint = Purpose::ProxyEndpoint {
        proxy: 2,
        carrying: None,
    };
    let dialed = egress.dial(&asked_of(name, Vec::new(), endpoint)).await;
    assert!(matches!(dialed, Err(DialError::Egress(_))));
    assert_eq!(crate::resolution::host_asked::count(|host| host == name), 0);
}
