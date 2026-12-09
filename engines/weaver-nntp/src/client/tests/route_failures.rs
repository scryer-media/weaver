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
// dispatch's hold, its quarantine and holdoff, and whether a lane for
// each role gets a permit now.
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
        Some(Ok(_)) => "admitted".to_string(),
        Some(Err(NntpError::ServerRecovering)) => "held".to_string(),
        Some(Err(error)) => format!("{error:?}"),
        None => "contended".to_string(),
    };
    format!(
        "failures={failures} consecutive={consecutive} {kind} available={available} \
         hold={hold} quarantined={} over_limit={} download={} post={}",
        pool.recovery_snapshot(0).quarantined,
        pool.is_over_limit(ServerId(0)),
        permit(RouteRole::Download),
        permit(RouteRole::Post),
    )
}

// Every kind of failed dial, path and provider alike, in an order that
// walks the server's health down to its quarantine.
fn every_failure() -> Vec<NntpError> {
    vec![
        NntpError::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
        NntpError::Timeout,
        NntpError::ConnectionClosed,
        NntpError::SoftTimeout(15),
        NntpError::Route(Arc::new(weaver_tunnel::pipe::DialError::Egress(
            std::io::Error::other("leg down"),
        ))),
        NntpError::ServiceUnavailable,
        NntpError::MalformedResponse("odd".into()),
        NntpError::TooManyConnections,
        NntpError::ServerDisconnectedMidBody,
        NntpError::TruncatedMultilineBody,
        NntpError::MalformedMultilineTerminator,
        NntpError::Timeout,
        NntpError::AuthenticationFailed,
    ]
}

fn states(client: &NntpClient, role: RouteRole) -> Vec<String> {
    every_failure()
        .iter()
        .map(|error| {
            book(client, role, error);
            state(client)
        })
        .collect()
}

// The state each failure in `every_failure` leaves, as the pool booked it
// before a posting route kept its path failures to itself. A download
// route, and the one route of a server without a posting route of its own,
// book it so still.
const BOOKED_ON_THE_SERVER: [&str; 13] = [
    "failures=1 consecutive=1 healthy available=true hold=until quarantined=false over_limit=false download=held post=held",
    "failures=2 consecutive=2 healthy available=true hold=until quarantined=false over_limit=false download=held post=held",
    "failures=3 consecutive=3 healthy available=true hold=until quarantined=false over_limit=false download=held post=held",
    "failures=4 consecutive=4 healthy available=true hold=until quarantined=false over_limit=false download=held post=held",
    "failures=4 consecutive=4 healthy available=true hold=until quarantined=false over_limit=false download=held post=held",
    "failures=5 consecutive=5 degraded available=true hold=until quarantined=false over_limit=false download=held post=held",
    "failures=6 consecutive=6 degraded available=true hold=until quarantined=false over_limit=false download=held post=held",
    "failures=6 consecutive=6 degraded available=true hold=until quarantined=false over_limit=true download=held post=held",
    "failures=7 consecutive=7 degraded available=true hold=until quarantined=false over_limit=true download=held post=held",
    "failures=8 consecutive=8 degraded available=true hold=until quarantined=false over_limit=true download=held post=held",
    "failures=9 consecutive=9 degraded available=true hold=until quarantined=false over_limit=true download=held post=held",
    "failures=10 consecutive=10 disabled available=false hold=until quarantined=true over_limit=true download=held post=held",
    "failures=11 consecutive=11 disabled available=false hold=until quarantined=true over_limit=true download=held post=held",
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
            "admitted", "admitted", "admitted", "admitted", "admitted", "held", "held", "held",
            "held", "held", "held", "held", "held"
        ],
        "the posting route is held from the provider's first answer on"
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
        NntpError::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
        NntpError::Timeout,
        NntpError::ConnectionClosed,
        NntpError::SoftTimeout(15),
        NntpError::ServerDisconnectedMidBody,
    ] {
        let client = booking_client(&runtime, true);
        book(&client, RouteRole::Post, &error);
        assert_eq!(
            state(&client),
            "failures=0 consecutive=0 healthy available=true hold=none quarantined=false \
             over_limit=false download=admitted post=held",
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
         over_limit=false download=held post=admitted"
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
             over_limit=false download=held post=held",
            "{role:?}"
        );
        let single = booking_client(&runtime, false);
        book(&single, role, &NntpError::ServiceUnavailable);
        assert_eq!(state(&single), state(&client), "{role:?}");
    }
}
