// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where a failed dial is booked: a path failure on the route it happened
// on, the provider's answer against the server.

use super::*;
use crate::recovery::ConnectionHold;
use crate::route_dialer::{AddressPlanned, RouteDialer};

// A client of one server, with a posting route of its own when `own_post`.
// The reconnect delay outlasts any test, so a hold seen is never one that
// lapsed on a slow runner.
fn booking_client(runtime: &tokio::runtime::Runtime, own_post: bool) -> NntpClient {
    let route = || {
        Arc::new(RouteDialer {
            inner: AddressPlanned::loopback_for_tests("booking route", UNREACHED_TIMEOUT),
            plan: None,
            egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
            runtime: runtime.handle().clone(),
            server: 1,
            direction: Default::default(),
        })
    };
    let pool = NntpPool::new(PoolConfig {
        servers: vec![ServerPoolConfig {
            server: ServerConfig {
                host: "news.example.invalid".into(),
                ..ServerConfig::new(route())
            },
            max_connections: 4,
            post_dialer: own_post.then(route),
            ..ServerPoolConfig::default()
        }],
        reconnect_delay: UNREACHED_TIMEOUT,
        ..PoolConfig::default()
    });
    NntpClient {
        pool: Arc::new(pool),
        soft_timeout: Duration::from_secs(15),
    }
}

fn book(client: &NntpClient, role: RouteRole, error: &NntpError) {
    client.record_blocking_connect_failure_on(
        0,
        role,
        crate::pool::FreshConnectAdmission::Open,
        error,
        &crate::pool::BlockingConnectionPermit::for_tests()
            .health_lease
            .0,
    );
}

// What the server's state lets through: its health, the download
// dispatch's hold, its quarantine and holdoff, whether a lane for each role
// gets a permit now, and as the recovery probe or not, and whether a
// posting lane passes the server's posting check.
fn state(client: &NntpClient) -> String {
    let pool = client.pool();
    let mut health = pool.health().blocking_lock();
    let server = health.server(0);
    let (failures, consecutive) = (server.failure_count, server.consecutive_failures);
    let kind = match server.state() {
        ServerState::Healthy => "healthy",
        ServerState::Degraded { .. } => "degraded",
        ServerState::CoolingDown { .. } => "cooling",
        ServerState::Disabled { .. } => "disabled",
    };
    let available = health.is_available(0);
    drop(health);
    let hold = match pool.connection_hold(0, true) {
        None => "none",
        Some(ConnectionHold::Until(_)) => "until",
        Some(ConnectionHold::Probe) => "probe",
        Some(ConnectionHold::Recovery) => "recovery",
    };
    let permit = |role| match pool.try_acquire_blocking_permit_uncontended(ServerId(0), true, role)
    {
        Some(Ok(permit)) if permit.health_lease.0.probing() => "probe".to_string(),
        Some(Ok(_)) => "admitted".to_string(),
        Some(Err(NntpError::ServerRecovering)) => "held".to_string(),
        Some(Err(error)) => format!("{error:?}"),
        None => "contended".to_string(),
    };
    format!(
        "failures={failures} consecutive={consecutive} {kind} available={available} \
         hold={hold} quarantined={} over_limit={} download={} post={} post_check={}",
        pool.recovery_snapshot(0).quarantined,
        pool.is_over_limit(ServerId(0)),
        permit(RouteRole::Download),
        permit(RouteRole::Post),
        match client.post_server_guard(ServerId(0)) {
            Ok(()) => "passes".to_string(),
            Err(error) => error.kind().to_string(),
        },
    )
}

// Every kind of failed dial, path and provider alike, in an order that
// walks the server's health down to its quarantine.
fn every_failure() -> Vec<NntpError> {
    vec![
        NntpError::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
        NntpError::Timeout,
        NntpError::ConnectionClosed,
        NntpError::SoftTimeout {
            reading: crate::SoftRead::ArticleBody,
            seconds: 15,
        },
        NntpError::Route(Arc::new(weaver_tunnel::pipe::DialError::Egress(
            std::io::Error::other("leg down"),
        ))),
        NntpError::ServiceUnavailable,
        NntpError::MalformedResponse(crate::ResponseFault::NoBodyLine),
        NntpError::TooManyConnections,
        NntpError::ServerDisconnectedMidBody,
        NntpError::TruncatedMultilineBody,
        NntpError::MalformedMultilineTerminator,
        NntpError::Timeout,
        NntpError::AuthenticationFailed,
    ]
}

// The state after each failure in `every_failure`; then after the
// reconnect holds lapse and the quarantine reaches its deadline; then after
// one more path failure.
fn states(client: &NntpClient, role: RouteRole) -> Vec<String> {
    let mut states: Vec<String> = every_failure()
        .iter()
        .map(|error| {
            book(client, role, error);
            state(client)
        })
        .collect();
    client.pool().lapse_reconnect_holds_for_test(0);
    client.pool().expire_quarantine_for_test(0);
    states.push(state(client));
    book(client, role, &NntpError::Timeout);
    states.push(state(client));
    states
}

// The states `states` reads, as the pool booked them before path failures
// and provider answers were told apart. A download route, and the one route
// of a server without a posting route of its own, book them so still.
const BOOKED_ON_THE_SERVER: [&str; 15] = [
    "failures=1 consecutive=1 healthy available=true hold=until quarantined=false over_limit=false download=held post=held post_check=passes",
    "failures=2 consecutive=2 healthy available=true hold=until quarantined=false over_limit=false download=held post=held post_check=passes",
    "failures=3 consecutive=3 healthy available=true hold=until quarantined=false over_limit=false download=held post=held post_check=passes",
    "failures=4 consecutive=4 healthy available=true hold=until quarantined=false over_limit=false download=held post=held post_check=passes",
    "failures=4 consecutive=4 healthy available=true hold=until quarantined=false over_limit=false download=held post=held post_check=passes",
    "failures=5 consecutive=5 degraded available=true hold=until quarantined=false over_limit=false download=held post=held post_check=passes",
    "failures=6 consecutive=6 degraded available=true hold=until quarantined=false over_limit=false download=held post=held post_check=passes",
    "failures=6 consecutive=6 degraded available=true hold=until quarantined=false over_limit=true download=held post=held post_check=passes",
    "failures=7 consecutive=7 degraded available=true hold=until quarantined=false over_limit=true download=held post=held post_check=passes",
    "failures=8 consecutive=8 degraded available=true hold=until quarantined=false over_limit=true download=held post=held post_check=passes",
    "failures=9 consecutive=9 degraded available=true hold=until quarantined=false over_limit=true download=held post=held post_check=passes",
    "failures=10 consecutive=10 disabled available=false hold=until quarantined=true over_limit=true download=held post=held post_check=no_eligible_server",
    "failures=11 consecutive=11 disabled available=false hold=until quarantined=true over_limit=true download=held post=held post_check=no_eligible_server",
    "failures=11 consecutive=11 disabled available=false hold=until quarantined=true over_limit=true download=probe post=probe post_check=no_eligible_server",
    "failures=12 consecutive=12 disabled available=false hold=until quarantined=true over_limit=true download=held post=held post_check=no_eligible_server",
];

// The download route books every failure as it did before: the same
// health, holds, quarantine and holdoff after each, whether or not the
// server has a posting route of its own.
#[test]
fn the_download_route_books_failures_as_before() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let client = booking_client(&runtime, false);
    assert_eq!(states(&client, RouteRole::Download), BOOKED_ON_THE_SERVER);

    // With a posting route of its own, everything the download side reads
    // is the same. Only that route's own permit differs: it is held by the
    // provider's answers, not by the download route's path failures.
    let without_post = |state: &str| state.split(" post=").next().unwrap().to_string();
    let client = booking_client(&runtime, true);
    let booked = states(&client, RouteRole::Download);
    assert_eq!(
        booked
            .iter()
            .map(|state| without_post(state))
            .collect::<Vec<_>>(),
        BOOKED_ON_THE_SERVER
            .iter()
            .map(|state| without_post(state))
            .collect::<Vec<_>>()
    );
    let post: Vec<_> = booked
        .iter()
        .map(|state| state.split(" post=").nth(1).unwrap())
        .collect();
    assert_eq!(
        post,
        [
            "admitted post_check=passes",
            "admitted post_check=passes",
            "admitted post_check=passes",
            "admitted post_check=passes",
            "admitted post_check=passes",
            "held post_check=passes",
            "held post_check=passes",
            "held post_check=passes",
            "held post_check=passes",
            "held post_check=passes",
            "held post_check=passes",
            "held post_check=no_eligible_server",
            "held post_check=no_eligible_server",
            "probe post_check=no_eligible_server",
            "probe post_check=no_eligible_server",
        ],
        "the posting route is held from the provider's first answer on, and \
         the quarantine that answer is part of holds it and takes its probe"
    );
}

// A server with one route books a posting dial's failures exactly as a
// download dial's.
#[test]
fn one_route_books_a_posting_failure_as_a_download_failure() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let client = booking_client(&runtime, false);
    assert_eq!(states(&client, RouteRole::Post), BOOKED_ON_THE_SERVER);
}

// A path failure on a posting route of its own holds that route's next
// dial only: the server's health, the download dispatch and a download
// dial do not hear of it.
#[test]
fn a_posting_route_keeps_its_path_failures_to_itself() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for error in [
        NntpError::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
        NntpError::Timeout,
        NntpError::ConnectionClosed,
        NntpError::SoftTimeout {
            reading: crate::SoftRead::ArticleBody,
            seconds: 15,
        },
        NntpError::ServerDisconnectedMidBody,
    ] {
        let client = booking_client(&runtime, true);
        book(&client, RouteRole::Post, &error);
        assert_eq!(
            state(&client),
            "failures=0 consecutive=0 healthy available=true hold=none quarantined=false \
             over_limit=false download=admitted post=held post_check=passes",
            "{error:?}"
        );
    }
}

// A path failure on the download route holds the download route only: a
// posting route of its own still gets a permit at once.
#[test]
fn a_download_path_failure_leaves_a_posting_route_admitted() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let client = booking_client(&runtime, true);
    book(&client, RouteRole::Download, &NntpError::Timeout);
    assert_eq!(
        state(&client),
        "failures=1 consecutive=1 healthy available=true hold=until quarantined=false \
         over_limit=false download=held post=admitted post_check=passes"
    );
}

// The provider's answer holds the server's every route, whichever route
// carried it, and is booked against the server as it is on one route.
#[test]
fn a_provider_answer_on_either_route_holds_both() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for role in [RouteRole::Post, RouteRole::Download] {
        let client = booking_client(&runtime, true);
        book(&client, role, &NntpError::ServiceUnavailable);
        assert_eq!(
            state(&client),
            "failures=1 consecutive=1 healthy available=true hold=until quarantined=false \
             over_limit=false download=held post=held post_check=passes",
            "{role:?}"
        );
        let single = booking_client(&runtime, false);
        book(&single, role, &NntpError::ServiceUnavailable);
        assert_eq!(state(&single), state(&client), "{role:?}");
    }
}

// Book `error` on `role` until the server is quarantined.
fn quarantine_with(client: &NntpClient, role: RouteRole, error: &NntpError) {
    while !client.pool().recovery_snapshot(0).quarantined {
        book(client, role, error);
    }
}

// Path failures on the download route alone quarantine the server for
// downloads only. A posting route of its own still gets a permit and
// passes the posting check, and it is never the quarantine's probe: when
// the quarantine reaches its deadline the download route takes the probe,
// and the posting route is admitted beside it.
#[test]
fn a_download_path_quarantine_leaves_an_own_posting_route_admitted() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let client = booking_client(&runtime, true);
    quarantine_with(&client, RouteRole::Download, &NntpError::Timeout);
    assert_eq!(
        state(&client),
        "failures=10 consecutive=10 disabled available=false hold=until quarantined=true \
         over_limit=false download=held post=admitted post_check=passes"
    );

    client.pool().lapse_reconnect_holds_for_test(0);
    client.pool().expire_quarantine_for_test(0);
    let pool = client.pool();
    let post = pool
        .try_acquire_blocking_permit_uncontended(ServerId(0), true, RouteRole::Post)
        .unwrap()
        .expect("the posting route is admitted");
    assert!(!post.health_lease.0.probing(), "a posting lane is no probe");
    assert_eq!(pool.recovery_snapshot(0).probe_id, None);
    let download = pool
        .try_acquire_blocking_permit_uncontended(ServerId(0), true, RouteRole::Download)
        .unwrap()
        .expect("the download route takes the probe");
    assert!(download.health_lease.0.probing());

    // The posting lane's success says nothing of the download route.
    pool.health().blocking_lock().record_connection_outcome(
        0,
        &post.health_lease.0,
        true,
        false,
        crate::health::FailureSource::Provider,
    );
    assert!(pool.recovery_snapshot(0).quarantined);
    assert!(pool.requires_recovery(0));
    drop((post, download));
}

// Path failures on a posting route of its own, however many, are that
// route's: the server's health, the download dispatch and a download
// permit never hear of them. Each holds the posting route until its hold
// lapses.
#[test]
fn a_posting_route_path_failures_hold_only_that_route() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let client = booking_client(&runtime, true);
    for error in every_failure()
        .iter()
        .filter(|error| crate::pool::path_failure(error))
    {
        for _ in 0..12 {
            book(&client, RouteRole::Post, error);
            assert_eq!(
                state(&client),
                "failures=0 consecutive=0 healthy available=true hold=none quarantined=false \
                 over_limit=false download=admitted post=held post_check=passes",
                "{error:?}"
            );
            client.pool().lapse_reconnect_holds_for_test(0);
            assert!(
                state(&client).ends_with("download=admitted post=admitted post_check=passes"),
                "{error:?}: the posting route is admitted once its hold lapses"
            );
        }
    }
}

// The provider's answers quarantine the server for every route: both
// routes are refused. At the deadline either route may be the probe, and
// its success ends the quarantine for both.
#[test]
fn a_provider_quarantine_holds_both_routes_and_either_ends_it() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for carried_on in [RouteRole::Download, RouteRole::Post] {
        for probe_on in [RouteRole::Download, RouteRole::Post] {
            let client = booking_client(&runtime, true);
            quarantine_with(&client, carried_on, &NntpError::ServiceUnavailable);
            let pool = client.pool();
            pool.lapse_reconnect_holds_for_test(0);
            assert!(
                state(&client).ends_with("download=held post=held post_check=no_eligible_server"),
                "{carried_on:?}"
            );

            pool.expire_quarantine_for_test(0);
            let probe = pool
                .try_acquire_blocking_permit_uncontended(ServerId(0), true, probe_on)
                .unwrap()
                .expect("the lapsed quarantine admits its probe");
            assert!(
                probe.health_lease.0.probing(),
                "{carried_on:?} {probe_on:?}"
            );
            pool.health().blocking_lock().record_connection_outcome(
                0,
                &probe.health_lease.0,
                true,
                false,
                crate::health::FailureSource::Provider,
            );
            drop(probe);
            assert_eq!(
                state(&client),
                "failures=10 consecutive=0 healthy available=true hold=none quarantined=false \
                 over_limit=false download=admitted post=admitted post_check=passes",
                "{carried_on:?} {probe_on:?}"
            );
        }
    }
}

// A provider answer during a quarantine that download path failures began
// makes it the provider's: the posting route is held from then on.
#[test]
fn a_provider_answer_joins_a_download_path_quarantine() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for answered_on in [RouteRole::Download, RouteRole::Post] {
        let client = booking_client(&runtime, true);
        quarantine_with(&client, RouteRole::Download, &NntpError::Timeout);
        book(&client, answered_on, &NntpError::ServiceUnavailable);
        client.pool().lapse_reconnect_holds_for_test(0);
        assert!(
            state(&client).ends_with("download=held post=held post_check=no_eligible_server"),
            "{answered_on:?}"
        );
    }
}

// A lane's failed dial books what a route probe's books, through the same
// rule, for a route refusal that is evidence and for TLS, on each route.
#[test]
fn a_lane_dial_books_what_a_probe_books() {
    use crate::pool::{DialSide, dial_failure_booking};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let route = |error: weaver_tunnel::pipe::DialError| NntpError::Route(Arc::new(error));
    let errors = || {
        vec![
            route(weaver_tunnel::pipe::DialError::Refused(
                std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
            )),
            route(weaver_tunnel::pipe::DialError::Egress(
                std::io::Error::other("leg down"),
            )),
            route(weaver_tunnel::pipe::DialError::Destination(
                std::io::Error::from(std::io::ErrorKind::ConnectionReset),
            )),
            route(weaver_tunnel::pipe::DialError::Timeout {
                stage: weaver_tunnel::pipe::TimedOut::Stage("connect".into()),
            }),
            NntpError::Tls(tokio_rustls::rustls::Error::General("fixture".into())),
            NntpError::ServiceUnavailable,
        ]
    };
    for own_post_route in [false, true] {
        for error in errors() {
            assert_eq!(
                dial_failure_booking(&error, own_post_route, DialSide::Lane),
                dial_failure_booking(&error, own_post_route, DialSide::Probe),
                "{error:?} own_post_route={own_post_route}"
            );
        }
    }

    // A refusal from the route's destination: on a posting route of its
    // own it holds that route alone; on the one route it is booked against
    // the server and holds both roles; on the download route of two it is
    // booked against the server and holds downloads alone.
    let refused = || {
        route(weaver_tunnel::pipe::DialError::Refused(
            std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
        ))
    };
    let cases = [
        (
            true,
            RouteRole::Post,
            "failures=0 consecutive=0 healthy available=true hold=none \
          quarantined=false over_limit=false download=admitted post=held post_check=passes",
        ),
        (
            false,
            RouteRole::Post,
            "failures=1 consecutive=1 healthy available=true hold=until \
          quarantined=false over_limit=false download=held post=held post_check=passes",
        ),
        (
            true,
            RouteRole::Download,
            "failures=1 consecutive=1 healthy available=true \
          hold=until quarantined=false over_limit=false download=held post=admitted \
          post_check=passes",
        ),
    ];
    for (own_post, role, expected) in cases {
        let client = booking_client(&runtime, own_post);
        book(&client, role, &refused());
        assert_eq!(state(&client), expected, "own_post={own_post} {role:?}");
    }

    // TLS is the provider's answer on either route: booked against the
    // server, holding both, as on one route.
    for role in [RouteRole::Post, RouteRole::Download] {
        let tls = || NntpError::Tls(tokio_rustls::rustls::Error::General("fixture".into()));
        let client = booking_client(&runtime, true);
        book(&client, role, &tls());
        let single = booking_client(&runtime, false);
        book(&single, role, &tls());
        assert_eq!(state(&client), state(&single), "{role:?}");
        assert_eq!(
            state(&client),
            "failures=1 consecutive=1 healthy available=true hold=until quarantined=false \
             over_limit=false download=held post=held post_check=passes",
            "{role:?}"
        );
    }
}
