// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::proxies::ProxiesDnsPersistenceQueries;
use crate::proxies::ProxiesNetworkPersistenceQueries;
use crate::proxies::{ProxiesPersistenceQueries, ProxyRemoval};
use crate::servers::persistence::ServersPersistenceQueries;
use weaver_server_db::persistence::WriteLabel;
use weaver_tunnel::{TunnelProvider, pipe::Purpose};

fn proxy() -> ProxyProfile {
    ProxyProfile {
        dns_profile_id: 0,
        id: 1,
        name: "fixture".into(),
        kind: ProxyKind::Socks5,
        enabled: true,
        host: "proxy.invalid".into(),
        port: 1080,
        dns_servers: vec![],
        tunnel_addresses: vec![],
        peer_public_key: None,
        mtu: 1420,
        keepalive_seconds: None,
        timeout_seconds: 1,
        host_key_fingerprint: None,
        natpmp: false,
        forwarded_port: None,
        i2p: None,
        i2p_mode: Default::default(),
        revision: 1,
        registered_dns_servers: None,
        secrets: Default::default(),
    }
}

fn pool_policy() -> RoutingPolicy {
    RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Pool { id: 7 }],
                direct_fallback: false,
            },
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn failed_reload_keeps_routes_pools_and_configuration_together() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut initial = runtime.configuration.read().unwrap().clone();
    for id in 1..=3 {
        initial.consumers.insert(Consumer::Server(id));
    }
    initial.profiles.insert(1, proxy());
    initial.pools.insert(
        7,
        ProxyPool {
            id: 7,
            name: "fixture".into(),
            kind: ProxyKind::Socks5,
            member_ids: vec![1],
            enabled: true,
        },
    );
    initial.policies.insert(Consumer::Server(1), pool_policy());
    runtime.apply_configuration(initial.clone()).unwrap();
    let routes: Vec<_> = (1..=3)
        .map(|id| {
            runtime
                .route(Consumer::Server(id), 5, Duration::from_secs(1))
                .unwrap()
        })
        .collect();
    let stages: Vec<_> = routes
        .iter()
        .map(|route| route.legs.read().unwrap()[0].stage.clone())
        .collect();
    let pool = runtime.pools.lock().unwrap()[&POOL_ON_SYSTEM].clone();
    let mut next = initial;
    next.pools.get_mut(&7).unwrap().enabled = false;
    next.consumers.remove(&Consumer::Server(2));
    next.policies.insert(
        Consumer::Server(3),
        RoutingPolicy {
            proxy_ids: vec![999],
            allow_direct: false,
            ..Default::default()
        },
    );
    assert!(runtime.apply_configuration(next.clone()).is_err());
    assert_eq!(pool.snapshot().1.len(), 1);
    assert!(runtime.configuration.read().unwrap().pools[&7].enabled);
    for (index, route) in routes.iter().enumerate() {
        assert!(Arc::ptr_eq(
            &stages[index],
            &route.legs.read().unwrap()[0].stage
        ));
        assert!(Arc::ptr_eq(
            route,
            &runtime
                .route(
                    Consumer::Server(index as u32 + 1),
                    5,
                    Duration::from_secs(1)
                )
                .unwrap()
        ));
    }
    next.policies.remove(&Consumer::Server(3));
    runtime.apply_configuration(next).unwrap();
    assert!(pool.snapshot().1.is_empty());
    assert!(
        runtime
            .route(Consumer::Server(2), 5, Duration::from_secs(1))
            .is_err()
    );
    runtime.shutdown().await;
}

// A configuration whose server 1 routes through pool 7, holding `members`.
fn server_pool(runtime: &NetworkRuntime, members: Vec<u32>) -> Configuration {
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(Consumer::Server(1));
    for id in &members {
        config
            .profiles
            .entry(*id)
            .or_insert(ProxyProfile { id: *id, ..proxy() });
    }
    config.pools.insert(
        7,
        ProxyPool {
            id: 7,
            name: "fixture".into(),
            kind: ProxyKind::Socks5,
            member_ids: members,
            enabled: true,
        },
    );
    config.policies.insert(Consumer::Server(1), pool_policy());
    config
}

fn server_route(runtime: &NetworkRuntime) -> Arc<LiveNetworkRoute> {
    runtime
        .route(Consumer::Server(1), 5, Duration::from_secs(1))
        .unwrap()
}

fn first_stage(route: &LiveNetworkRoute) -> Arc<Revocable> {
    route.legs.read().unwrap()[0].stage.clone()
}

// Pool 7 on the System egress.
const POOL_ON_SYSTEM: PoolKey = PoolKey {
    pool: 7,
    egress: SYSTEM_EGRESS_ID,
    tenant: SessionTenant::Torrents,
};

// Pool 7 running on the System egress.
fn running_pool(runtime: &NetworkRuntime) -> Arc<PoolStage> {
    runtime.pools.lock().unwrap()[&POOL_ON_SYSTEM].clone()
}

fn member_ids(pool: &PoolStage) -> Vec<u32> {
    pool.snapshot().1.iter().map(|member| member.id).collect()
}

fn health(route: &LiveNetworkRoute) -> LegHealthState {
    route.weighted.allocations()[0].health.clone()
}

// An SSH proxy whose host key no longer matches the pinned one: its session
// never prepares, which blocks the pool member it backs.
struct Mismatched;
#[async_trait::async_trait]
impl TunnelProvider for Mismatched {
    async fn prepare(&self) -> Result<(), weaver_tunnel::TunnelError> {
        Err(weaver_tunnel::TunnelError::HostKeyMismatch {
            host: "ssh.invalid".into(),
            port: 22,
            expected: "SHA256:old".into(),
            actual: "SHA256:new".into(),
        })
    }
    async fn dial(
        &self,
        _: &str,
        _: u16,
    ) -> Result<Box<dyn weaver_tunnel::TunnelStream>, weaver_tunnel::TunnelError> {
        self.prepare().await.map(|()| unreachable!())
    }
    fn describe(&self) -> String {
        "mismatched".into()
    }
}

fn mismatched_ssh(id: u32) -> ProxyProfile {
    ProxyProfile {
        id,
        kind: ProxyKind::Ssh,
        port: 22,
        ..proxy()
    }
}

// Dials the route once; every member of its pool blocks on the way.
async fn dial_blocked(route: &LiveNetworkRoute) {
    let dialed = route
        .weighted
        .dial(&Target {
            host: "news.invalid".into(),
            port: 119,
            purpose: weaver_tunnel::pipe::Purpose::Probe,
            addresses: Vec::new(),
        })
        .await;
    assert!(matches!(dialed, Err(DialError::Fatal(_))));
    assert!(matches!(health(route), LegHealthState::Blocked(_)));
}

#[tokio::test]
async fn a_member_edit_lifts_a_pool_legs_block_and_keeps_its_stage() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut config = server_pool(&runtime, vec![1]);
    runtime.apply_configuration(config.clone()).unwrap();
    let route = server_route(&runtime);
    let old: Arc<dyn Dialer> = first_stage(&route);
    route.weighted.report_external(
        0,
        &old,
        Some(&DialError::Fatal(
            weaver_tunnel::HopFault::Above("trust rejected".into()).engine(),
        )),
    );
    assert!(matches!(health(&route), LegHealthState::Blocked(_)));
    config.profiles.get_mut(&1).unwrap().revision += 1;
    runtime.apply_configuration(config).unwrap();
    assert!(matches!(health(&route), LegHealthState::Up));
    let new: Arc<dyn Dialer> = first_stage(&route);
    assert!(Arc::ptr_eq(&old, &new));
    runtime.shutdown().await;
}

// A pool edit keeps every leg on the pool, a torrent scope's and a server's
// alike. The pool disabled takes both down.
#[tokio::test]
async fn pool_legs_stand_through_member_edits_until_the_pool_is_disabled() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let timeout = Duration::from_secs(1);
    let torrent = Consumer::Torrent(TorrentScope::Category(1));
    let server = Consumer::Server(1);
    let mut config = runtime.configuration.read().unwrap().clone();
    config.profiles.insert(1, proxy());
    config.profiles.insert(2, ProxyProfile { id: 2, ..proxy() });
    config.pools.insert(
        7,
        ProxyPool {
            id: 7,
            name: "fixture".into(),
            kind: ProxyKind::Socks5,
            member_ids: vec![1],
            enabled: true,
        },
    );
    for consumer in [torrent, server] {
        config.consumers.insert(consumer);
        config.policies.insert(consumer, pool_policy());
    }
    runtime.apply_configuration(config.clone()).unwrap();
    let stage = |consumer| first_stage(&runtime.route(consumer, 5, timeout).unwrap());
    let torrent_leg = stage(torrent);
    let server_leg = stage(server);

    config.pools.get_mut(&7).unwrap().member_ids = vec![1, 2];
    config.profiles.get_mut(&1).unwrap().revision += 1;
    runtime.apply_configuration(config.clone()).unwrap();
    for (consumer, leg) in [(torrent, &torrent_leg), (server, &server_leg)] {
        assert!(Arc::ptr_eq(&stage(consumer), leg));
        assert!(!leg.is_revoked());
    }

    config.pools.get_mut(&7).unwrap().enabled = false;
    runtime.apply_configuration(config).unwrap();
    assert!(torrent_leg.is_revoked());
    assert!(server_leg.is_revoked());
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_member_added_to_a_server_pool_keeps_the_leg_and_every_member() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    runtime
        .apply_configuration(server_pool(&runtime, vec![1]))
        .unwrap();
    let route = server_route(&runtime);
    let stage = first_stage(&route);
    let pool = running_pool(&runtime);
    let first = pool.pin_member(1).unwrap();

    runtime
        .apply_configuration(server_pool(&runtime, vec![1, 2]))
        .unwrap();
    assert!(Arc::ptr_eq(&first_stage(&route), &stage));
    assert!(!stage.is_revoked());
    assert_eq!(member_ids(&pool), vec![1, 2]);
    assert_eq!(first.stale(), None);
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_member_removed_from_a_server_pool_is_recalled_alone() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    runtime
        .apply_configuration(server_pool(&runtime, vec![1, 2, 3]))
        .unwrap();
    let route = server_route(&runtime);
    let stage = first_stage(&route);
    let pool = running_pool(&runtime);
    let pins = [1, 2, 3].map(|id| pool.pin_member(id).unwrap());

    runtime
        .apply_configuration(server_pool(&runtime, vec![1, 3]))
        .unwrap();
    assert!(Arc::ptr_eq(&first_stage(&route), &stage));
    assert!(!stage.is_revoked());
    assert_eq!(member_ids(&pool), vec![1, 3]);
    assert_eq!(pins[0].stale(), None);
    assert_eq!(
        pins[1].stale(),
        Some(weaver_tunnel::Skip::NotAMember { proxy: 2, pool: 7 })
    );
    assert_eq!(pins[2].stale(), None);
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_member_edited_in_a_server_pool_is_renewed_alone() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut config = server_pool(&runtime, vec![1, 2]);
    runtime.apply_configuration(config.clone()).unwrap();
    let route = server_route(&runtime);
    let stage = first_stage(&route);
    let pool = running_pool(&runtime);
    let first = pool.pin_member(1).unwrap();
    let second = pool.pin_member(2).unwrap();

    config.profiles.get_mut(&2).unwrap().revision += 1;
    runtime.apply_configuration(config).unwrap();
    assert!(Arc::ptr_eq(&first_stage(&route), &stage));
    assert!(!stage.is_revoked());
    assert_eq!(first.stale(), None);
    assert_eq!(
        second.stale(),
        Some(weaver_tunnel::Skip::MemberReplaced { proxy: 2, pool: 7 })
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn reordering_a_server_pool_keeps_the_leg_and_moves_the_plan_order() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    runtime
        .apply_configuration(server_pool(&runtime, vec![1, 2]))
        .unwrap();
    let route = server_route(&runtime);
    let stage = first_stage(&route);
    let pool = running_pool(&runtime);
    let pins = [1, 2].map(|id| pool.pin_member(id).unwrap());
    let order = |pool: &PoolStage| -> Vec<u32> {
        pool.snapshot()
            .0
            .candidates
            .iter()
            .map(|candidate| candidate.candidate)
            .collect()
    };
    assert_eq!(order(&pool), vec![1, 2]);

    runtime
        .apply_configuration(server_pool(&runtime, vec![2, 1]))
        .unwrap();
    assert!(Arc::ptr_eq(&first_stage(&route), &stage));
    assert!(!stage.is_revoked());
    assert_eq!(order(&pool), vec![2, 1]);
    assert!(pins.iter().all(|pin| pin.stale().is_none()));
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_blocked_member_edited_brings_its_server_leg_back_up() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    runtime.install_fixture(1, Arc::new(Mismatched));
    let mut config = server_pool(&runtime, vec![]);
    config.profiles.insert(1, mismatched_ssh(1));
    config.pools.get_mut(&7).unwrap().member_ids = vec![1];
    runtime.apply_configuration(config.clone()).unwrap();
    let route = server_route(&runtime);
    let stage = first_stage(&route);
    dial_blocked(&route).await;
    assert!(running_pool(&runtime).all_blocked());

    config.profiles.get_mut(&1).unwrap().revision += 1;
    runtime.apply_configuration(config).unwrap();
    assert!(matches!(health(&route), LegHealthState::Up));
    assert!(Arc::ptr_eq(&first_stage(&route), &stage));
    assert!(!stage.is_revoked());
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_server_pool_leg_stays_blocked_while_every_remaining_member_is() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    runtime.install_fixture(1, Arc::new(Mismatched));
    runtime.install_fixture(2, Arc::new(Mismatched));
    let mut config = server_pool(&runtime, vec![]);
    config.profiles.insert(1, mismatched_ssh(1));
    config.profiles.insert(2, mismatched_ssh(2));
    config.pools.get_mut(&7).unwrap().member_ids = vec![1, 2];
    runtime.apply_configuration(config.clone()).unwrap();
    let route = server_route(&runtime);
    let stage = first_stage(&route);
    dial_blocked(&route).await;

    config.pools.get_mut(&7).unwrap().member_ids = vec![1];
    runtime.apply_configuration(config).unwrap();
    assert_eq!(member_ids(&running_pool(&runtime)), vec![1]);
    assert!(matches!(health(&route), LegHealthState::Blocked(_)));
    assert!(Arc::ptr_eq(&first_stage(&route), &stage));
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_server_pool_leg_moved_to_another_egress_is_rebuilt() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut config = server_pool(&runtime, vec![1]);
    config.egresses.insert(
        2,
        EgressInterface {
            id: 2,
            name: "second".into(),
            quota: Default::default(),
            ..metered_egress(0)
        },
    );
    runtime.apply_configuration(config.clone()).unwrap();
    let route = server_route(&runtime);
    let stage = first_stage(&route);

    let mut moved = pool_policy();
    moved.legs[0].egress_id = 2;
    config.policies.insert(Consumer::Server(1), moved);
    runtime.apply_configuration(config).unwrap();
    assert!(!Arc::ptr_eq(&first_stage(&route), &stage));
    assert!(stage.is_revoked());
    runtime.shutdown().await;
}

#[tokio::test]
async fn unused_session_is_kept_until_live_streams_allow_retirement() {
    struct Busy(std::sync::Arc<std::sync::atomic::AtomicBool>);
    #[async_trait::async_trait]
    impl Dialer for Busy {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
            unreachable!()
        }
        async fn retire_idle(&self) -> bool {
            self.0.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn budget(&self) -> Duration {
            Duration::ZERO
        }
        fn describe(&self) -> String {
            "busy fixture".into()
        }
    }
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let idle = Arc::new(std::sync::atomic::AtomicBool::new(false));
    runtime
        .sessions
        .lock()
        .unwrap()
        .insert(session_key(1), Arc::new(Busy(idle.clone())));
    runtime.retire_unused_sessions().await;
    assert!(
        runtime
            .sessions
            .lock()
            .unwrap()
            .contains_key(&session_key(1))
    );
    idle.store(true, std::sync::atomic::Ordering::SeqCst);
    runtime.retire_unused_sessions().await;
    assert!(runtime.sessions.lock().unwrap().is_empty());
    runtime.shutdown().await;
}

#[tokio::test]
async fn probe_of_a_saved_profile_shares_the_live_session() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut config = runtime.configuration.read().unwrap().clone();
    config.profiles.insert(1, proxy());
    runtime.apply_configuration(config.clone()).unwrap();
    let bottom = NetworkRuntime::bottom(&config, SYSTEM_EGRESS_ID, Duration::from_secs(1)).unwrap();
    let live = runtime
        .hop(
            &config,
            1,
            bottom.clone(),
            bottom.clone(),
            &[],
            SessionTenant::Torrents,
        )
        .unwrap();

    // The probe reuses the session that already holds the budget.
    let isolated = runtime.isolated_probe_runtime();
    let probed = isolated
        .hop(
            &config,
            1,
            bottom.clone(),
            bottom.clone(),
            &[],
            SessionTenant::Torrents,
        )
        .unwrap();
    assert!(Arc::ptr_eq(&live, &probed));
    isolated.shutdown().await;
    assert!(Arc::ptr_eq(
        runtime.sessions.lock().unwrap().values().next().unwrap(),
        &live
    ));

    // An edited profile is a different session and is built afresh.
    config.profiles.get_mut(&1).unwrap().revision += 1;
    let edited = isolated
        .hop(
            &config,
            1,
            bottom.clone(),
            bottom,
            &[],
            SessionTenant::Torrents,
        )
        .unwrap();
    assert!(!Arc::ptr_eq(&live, &edited));
    runtime.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_feed_leg_holds_its_health_until_its_last_rung_and_fallback_have_failed() {
    let db = Database::open_in_memory().unwrap();
    let runtime = NetworkRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(Consumer::Rss(1));
    for (id, host) in [(1, "first.invalid"), (2, "second.invalid")] {
        let mut profile = proxy();
        profile.id = id;
        profile.name = format!("fixture-{id}");
        profile.host = host.into();
        config.profiles.insert(id, profile);
    }
    config.policies.insert(
        Consumer::Rss(1),
        RoutingPolicy {
            legs: vec![RouteLeg {
                egress_id: 0,
                weight: 100,
                path: LegPath::Ladder {
                    rungs: vec![Rung::Proxy { id: 1 }, Rung::Proxy { id: 2 }],
                    direct_fallback: true,
                },
            }],
            ..Default::default()
        },
    );
    runtime.apply_configuration(config).unwrap();
    let legacy = ProxyRuntime::new(db, tokio::runtime::Handle::current())
        .unwrap()
        .draft_route(RoutingPolicy::default(), Duration::from_secs(1))
        .unwrap();
    let route = runtime
        .route(Consumer::Rss(1), 1, Duration::from_secs(1))
        .unwrap();
    let health = || route.weighted.allocations()[0].health.clone();
    let refused = |proxy| DialError::Hop {
        proxy,
        source: weaver_tunnel::HopFault::Above("refused".into()).engine(),
    };
    let unreachable = || DialError::Egress(std::io::Error::other("no route to host"));

    // Both proxy rungs fail; the direct fallback has not run yet.
    let attempts = runtime
        .fetch_attempts(Consumer::Rss(1), legacy.clone())
        .unwrap();
    assert_eq!(attempts.len(), 3, "two rungs and the direct fallback");
    attempts[0].report(Some(&refused(1)));
    attempts[1].report(Some(&refused(2)));
    assert_eq!(
        health(),
        LegHealthState::Up,
        "two failed rungs must not take the leg down before its fallback runs"
    );
    // The fallback fails too: that is the leg's one failure for this sync.
    attempts[2].report(Some(&unreachable()));
    assert_eq!(health(), LegHealthState::Up);

    // Once the rungs' own cooldowns lapse, the next sync fails the same way;
    // two whole failed syncs cool the leg.
    tokio::time::advance(Duration::from_secs(31)).await;
    let attempts = runtime.fetch_attempts(Consumer::Rss(1), legacy).unwrap();
    assert_eq!(attempts.len(), 3);
    attempts[0].report(Some(&refused(1)));
    attempts[1].report(Some(&refused(2)));
    assert_eq!(health(), LegHealthState::Up);
    attempts[2].report(Some(&unreachable()));
    assert!(
        matches!(health(), LegHealthState::Down(_)),
        "{:?}",
        health()
    );
    runtime.shutdown().await;
}

// A pool member whose session is refused for good, as on a changed host key.
struct FatalMember;
#[async_trait::async_trait]
impl Dialer for FatalMember {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    async fn prepare(&self) -> Result<(), DialError> {
        Err(DialError::Fatal(
            weaver_tunnel::HopFault::Above("host key changed".into()).engine(),
        ))
    }
    async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
        panic!("a blocked member is never dialed")
    }
    fn budget(&self) -> Duration {
        Duration::from_secs(1)
    }
    fn describe(&self) -> String {
        "fatal member".into()
    }
}

// A pool member that cannot be reached right now.
struct UnreachableMember;
#[async_trait::async_trait]
impl Dialer for UnreachableMember {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
        Err(DialError::Egress(std::io::Error::other("no route to host")))
    }
    fn budget(&self) -> Duration {
        Duration::from_secs(1)
    }
    fn describe(&self) -> String {
        "unreachable member".into()
    }
}

// A session of proxy 1 on the system egress, at `revision`.
fn session_key(revision: u64) -> SessionKey {
    SessionKey {
        egress: SYSTEM_EGRESS_ID,
        binding: Default::default(),
        proxies: vec![(1, Some(revision))],
        built_in_epoch: None,
        tenant: SessionTenant::Torrents,
    }
}

// A feed route of one leg, "pool 7, then direct", whose pool members are
// `members` in place of real proxy sessions.
fn feed_pool_runtime(members: Vec<Arc<dyn Dialer>>) -> (Arc<NetworkRuntime>, Arc<ConsumerRoute>) {
    let db = Database::open_in_memory().unwrap();
    let runtime = NetworkRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(Consumer::Rss(1));
    let ids: Vec<u32> = (1..=members.len() as u32).collect();
    let bottom = NetworkRuntime::bottom(&config, 0, Duration::from_secs(1)).unwrap();
    for (id, member) in ids.iter().zip(members) {
        let mut profile = proxy();
        profile.id = *id;
        profile.name = format!("fixture-{id}");
        profile.kind = ProxyKind::Ssh;
        profile.revision = u64::from(*id);
        let key = SessionKey {
            egress: bottom.id(),
            binding: bottom.binding().clone(),
            proxies: vec![(*id, Some(profile.revision))],
            built_in_epoch: None,
            tenant: SessionTenant::Torrents,
        };
        config.profiles.insert(*id, profile);
        runtime.sessions.lock().unwrap().insert(key, member);
    }
    config.pools.insert(
        7,
        ProxyPool {
            id: 7,
            name: "fixture".into(),
            kind: ProxyKind::Ssh,
            member_ids: ids,
            enabled: true,
        },
    );
    config.policies.insert(
        Consumer::Rss(1),
        RoutingPolicy {
            legs: vec![RouteLeg {
                egress_id: 0,
                weight: 100,
                path: LegPath::Ladder {
                    rungs: vec![Rung::Pool { id: 7 }],
                    direct_fallback: true,
                },
            }],
            ..Default::default()
        },
    );
    runtime.apply_configuration(config).unwrap();
    let legacy = ProxyRuntime::new(db, tokio::runtime::Handle::current())
        .unwrap()
        .draft_route(RoutingPolicy::default(), Duration::from_secs(1))
        .unwrap();
    (runtime, legacy)
}

// Dials every member of pool 7 once, so each records what its dial found.
// A fetch builds the pool first.
async fn dial_every_member(runtime: &NetworkRuntime, legacy: &Arc<ConsumerRoute>) {
    runtime
        .fetch_attempts(Consumer::Rss(1), legacy.clone())
        .unwrap();
    let pool = running_pool(runtime);
    let target = Target {
        host: "feed.invalid".into(),
        port: 443,
        purpose: Purpose::Outbound,
        addresses: Vec::new(),
    };
    for (_, lease) in pool.lease_members() {
        assert!(lease.dial(&target).await.is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn a_feed_pool_with_every_member_blocked_fails_its_leg_instead_of_going_direct() {
    let (runtime, legacy) = feed_pool_runtime(vec![Arc::new(FatalMember), Arc::new(FatalMember)]);
    let route = runtime
        .route(Consumer::Rss(1), 1, Duration::from_secs(1))
        .unwrap();
    let health = || route.weighted.allocations()[0].health.clone();

    // Before any member is blocked: both members, then the direct fallback.
    let first = runtime
        .fetch_attempts(Consumer::Rss(1), legacy.clone())
        .unwrap();
    assert_eq!(first.len(), 3, "two members and the direct fallback");
    dial_every_member(&runtime, &legacy).await;

    // The first fetch's last member reports the fatal error, which cools the
    // pool rung; the leg itself waits for its fallback.
    first[1].report(Some(&DialError::Fatal(
        weaver_tunnel::HopFault::Above("all pool members are blocked".into()).engine(),
    )));
    assert_eq!(health(), LegHealthState::Up);

    // Every member blocked, the rung cooling or not: one attempt, which fails
    // with the pool's fatal error, and no direct fallback after it.
    let attempts = runtime
        .fetch_attempts(Consumer::Rss(1), legacy.clone())
        .unwrap();
    assert_eq!(attempts.len(), 1, "the blocked pool and nothing after it");
    let error = FetchPath::resolve(attempts[0].as_ref(), "feed.invalid")
        .await
        .unwrap_err();
    assert!(matches!(error, DialError::Fatal(_)), "{error:?}");
    assert!(
        error.to_string().ends_with("all pool members are blocked"),
        "{error}"
    );
    assert!(
        attempts[0].dial("192.0.2.1", 443).await.is_err(),
        "an address in the URL is not dialed directly either"
    );

    // Reported, it blocks the leg as the same error does on the dial path.
    attempts[0].report(Some(&error));
    assert!(
        matches!(health(), LegHealthState::Blocked(_)),
        "{:?}",
        health()
    );
    assert!(
        runtime
            .fetch_attempts(Consumer::Rss(1), legacy)
            .unwrap()
            .is_empty()
    );
    runtime.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_feed_pool_with_an_unblocked_member_keeps_its_direct_fallback() {
    // One member blocked, the other only unreachable: the pool still has a
    // member to try, so the route behaves as it always has.
    let (runtime, legacy) =
        feed_pool_runtime(vec![Arc::new(FatalMember), Arc::new(UnreachableMember)]);
    dial_every_member(&runtime, &legacy).await;
    let attempts = runtime
        .fetch_attempts(Consumer::Rss(1), legacy.clone())
        .unwrap();
    assert_eq!(attempts.len(), 2, "the unreachable member and direct");
    assert_eq!(attempts[0].describe(), "pool 7 member 2");
    assert_ne!(attempts[1].describe(), attempts[0].describe());
    runtime.shutdown().await;

    // Every member only unreachable: unchanged too.
    let (runtime, legacy) = feed_pool_runtime(vec![
        Arc::new(UnreachableMember),
        Arc::new(UnreachableMember),
    ]);
    dial_every_member(&runtime, &legacy).await;
    let attempts = runtime.fetch_attempts(Consumer::Rss(1), legacy).unwrap();
    assert_eq!(attempts.len(), 3, "two members and the direct fallback");
    runtime.shutdown().await;
}

#[tokio::test]
async fn configured_legs_of_a_dormant_consumer_report_a_missing_egress() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let consumer = Consumer::Server(3);
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(consumer);
    config
        .consumer_labels
        .push((consumer, "news.invalid".into(), 3));
    config.policies.insert(
        consumer,
        RoutingPolicy {
            legs: vec![
                RouteLeg {
                    egress_id: 0,
                    weight: 50,
                    path: LegPath::Direct,
                },
                RouteLeg {
                    egress_id: 99,
                    weight: 50,
                    path: LegPath::Direct,
                },
            ],
            ..Default::default()
        },
    );
    let warning = LegWarnings::from(LegWarning::RestoredEgressMissing(99));
    config.warnings.insert((consumer, 1), warning.clone());
    runtime.apply_configuration(config).unwrap();

    // The consumer never dialed, yet its configured legs and their egress
    // health are reported.
    let dormant = runtime.dormant_legs();
    let legs: Vec<_> = dormant
        .iter()
        .filter(|leg| leg.consumer == consumer)
        .collect();
    assert_eq!(legs.len(), 2);
    assert_eq!((legs[0].position, legs[0].definition.egress_id), (0, 0));
    assert_eq!(legs[0].health, LegHealthState::Up);
    assert_eq!((legs[1].position, legs[1].definition.egress_id), (1, 99));
    assert_eq!(
        legs[1].health,
        LegHealthState::Down(LegDown::EgressMissing {
            egress_id: 99,
            warning: Some(warning.clone()),
        })
    );

    // Once it dials, the live route takes over with the same reason.
    let route = runtime.route(consumer, 3, Duration::from_secs(1)).unwrap();
    assert!(
        runtime
            .dormant_legs()
            .iter()
            .all(|leg| leg.consumer != consumer)
    );
    assert_eq!(
        route.weighted.allocations()[1].health,
        LegHealthState::Down(LegDown::EgressMissing {
            egress_id: 99,
            warning: Some(warning),
        })
    );
    runtime.shutdown().await;
}

fn metered_egress(limit_bytes: u64) -> EgressInterface {
    EgressInterface {
        id: 0,
        name: "Metered link".into(),
        binding: EgressBinding::SourceAddress {
            address: "127.0.0.1".parse().unwrap(),
        },
        enabled: true,
        download_bps: None,
        upload_bps: None,
        quota: crate::proxies::EgressQuota {
            download_bytes: Some(limit_bytes),
            period: crate::servers::ServerDownloadQuotaPeriod::OneTime,
            ..Default::default()
        },
    }
}

// Spend `bytes` of an egress's allowance the way a finished BODY does.
fn spend(runtime: &NetworkRuntime, egress_id: u32, bytes: usize) {
    let mut permit = runtime
        .egress_controls
        .control(weaver_nntp::transfer::StableServerId(egress_id))
        .try_reserve(bytes as u64)
        .unwrap();
    permit.record_blocking(bytes);
    permit.finish();
}

#[tokio::test]
async fn a_used_up_egress_quota_takes_its_leg_down_and_its_share_moves_to_the_other_leg() {
    let db = Database::open_in_memory().unwrap();
    let metered = db
        .create_egress_interface(&metered_egress(1_000_000))
        .unwrap();
    let policy = Arc::new(
        crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(db.clone(), &[])
            .unwrap(),
    );
    let runtime = NetworkRuntime::with_quota_policy(
        db,
        tokio::runtime::Handle::current(),
        Some(policy.clone()),
    )
    .unwrap();
    let consumer = Consumer::Server(3);
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(consumer);
    config.policies.insert(
        consumer,
        RoutingPolicy {
            legs: vec![
                RouteLeg {
                    egress_id: SYSTEM_EGRESS_ID,
                    weight: 50,
                    path: LegPath::Direct,
                },
                RouteLeg {
                    egress_id: metered.id,
                    weight: 50,
                    path: LegPath::Direct,
                },
            ],
            ..Default::default()
        },
    );
    runtime.apply_configuration(config).unwrap();
    let route = runtime.route(consumer, 4, Duration::from_secs(1)).unwrap();
    assert_ne!(
        route.weighted.allocations()[1].health,
        LegHealthState::Down(LegDown::QuotaReached)
    );

    // The allowance is spent and the next body is turned away.
    spend(&runtime, metered.id, 900_000);
    assert!(
        runtime
            .egress_controls
            .control(weaver_nntp::transfer::StableServerId(metered.id))
            .try_reserve(200_000)
            .is_err()
    );
    assert_eq!(
        runtime.quota_blocked_egresses(),
        HashSet::from([metered.id])
    );
    assert_eq!(
        crate::torrents::sessions::leg_unavailable(&runtime, metered.id)
            .unwrap()
            .reason,
        crate::torrents::sessions::TorrentRouteReason::QuotaSilenced,
    );
    runtime.refresh_health();
    let allocations = route.weighted.allocations();
    assert_eq!(
        allocations[1].health,
        LegHealthState::Down(LegDown::QuotaReached)
    );
    assert_eq!(allocations[1].target, 0);
    assert_eq!(allocations[0].health, LegHealthState::Up);
    assert_eq!(allocations[0].target, 4);
    assert!(policy.egress_snapshot(metered.id).unwrap().blocked);

    // A larger allowance gives the leg back.
    let mut raised = metered.clone();
    raised.quota.download_bytes = Some(10_000_000);
    policy.reconfigure_egresses(&[raised]).unwrap();
    runtime.refresh_health();
    assert!(runtime.quota_blocked_egresses().is_empty());
    assert_ne!(
        route.weighted.allocations()[1].health,
        LegHealthState::Down(LegDown::QuotaReached)
    );
    runtime.shutdown().await;
}

// What an egress lets torrent sessions move at follows its caps and its
// upload quota as torrent bytes cross them: its rate caps, then the trickle
// past the soft cap, then nothing past the hard cap, and a reset brings the
// caps back. Each crossing rings. Another egress adds no limit.
#[tokio::test]
async fn torrent_rates_on_an_egress_follow_its_caps_and_upload_quota() {
    use crate::bandwidth::ClassRates;

    let db = Database::open_in_memory().unwrap();
    let mut capped = metered_egress(1_000_000);
    capped.download_bps = Some(80_000);
    capped.upload_bps = Some(50_000);
    capped.quota.upload_soft_bytes = Some(1_000);
    capped.quota.upload_trickle_bps = 512;
    capped.quota.upload_hard_bytes = Some(2_000);
    let capped = db.create_egress_interface(&capped).unwrap();
    let policy = Arc::new(
        crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(db.clone(), &[])
            .unwrap(),
    );
    let runtime = NetworkRuntime::with_quota_policy(
        db,
        tokio::runtime::Handle::current(),
        Some(policy.clone()),
    )
    .unwrap();
    let mut changes = runtime.egress_limit_changes().unwrap();
    let rates = |download, upload| ClassRates { download, upload };
    assert_eq!(
        runtime.torrent_egress_rates(capped.id),
        rates(Some(80_000), Some(50_000))
    );

    runtime.record_torrent_bytes(capped.id, 0, 1_000);
    assert!(changes.changed().await);
    assert_eq!(
        runtime.torrent_egress_rates(capped.id),
        rates(Some(80_000), Some(512))
    );

    runtime.record_torrent_bytes(capped.id, 0, 1_000);
    assert!(changes.changed().await);
    assert_eq!(
        runtime.torrent_egress_rates(capped.id),
        rates(Some(80_000), Some(0))
    );
    assert_eq!(
        runtime.torrent_egress_rates(capped.id + 1),
        ClassRates::default()
    );

    policy.reset_egress_usage(capped.id).unwrap();
    assert!(changes.changed().await);
    assert_eq!(
        runtime.torrent_egress_rates(capped.id),
        rates(Some(80_000), Some(50_000))
    );
    runtime.shutdown().await;
}

// Each state an egress's upload quota comes to raises its quota event once,
// naming the egress, the direction and the state, and the download
// direction, which does not change, raises none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_egress_quota_coming_to_each_state_raises_its_event_once() {
    use crate::bandwidth::QuotaState;
    use crate::post_processing::model::{QueueEvent, vars};
    use crate::post_processing::quota_events::{QuotaEventDirs, spawn_quota_events};

    let root = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    db.enable_queue_scripts_for_test(root.path());
    let mut capped = metered_egress(1_000_000);
    capped.quota.upload_soft_bytes = Some(1_000);
    capped.quota.upload_trickle_bps = 512;
    capped.quota.upload_hard_bytes = Some(2_000);
    let capped = db.create_egress_interface(&capped).unwrap();
    let policy = Arc::new(
        crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(db.clone(), &[])
            .unwrap(),
    );
    let runtime = NetworkRuntime::with_quota_policy(
        db.clone(),
        tokio::runtime::Handle::current(),
        Some(policy.clone()),
    )
    .unwrap();
    let dirs = QuotaEventDirs {
        data: root.path().to_path_buf(),
        ..QuotaEventDirs::default()
    };
    let follower = spawn_quota_events(&policy, db.clone(), dirs);

    let quota_events = |event| db.queued_script_events_once(event, 1);
    runtime.record_torrent_bytes(capped.id, 0, 1_000);
    let trickle = quota_events(QueueEvent::QuotaTrickle).await;
    runtime.record_torrent_bytes(capped.id, 0, 1_000);
    let stopped = quota_events(QueueEvent::QuotaStopped).await;
    policy.reset_egress_usage(capped.id).unwrap();
    let normal = quota_events(QueueEvent::QuotaNormal).await;
    for (queued, state) in [
        (trickle, QuotaState::Trickle),
        (stopped, QuotaState::Stopped),
        (normal, QuotaState::Normal),
    ] {
        assert_eq!(queued.len(), 1);
        let context = &queued[0];
        assert_eq!(context.job_id, None);
        assert_eq!(context.cwd, root.path());
        assert_eq!(
            context.env["NZBNA_EVENT"],
            QueueEvent::quota(state).as_str()
        );
        assert_eq!(context.env[vars::EGRESS_ID], capped.id.to_string());
        assert_eq!(context.env[vars::QUOTA_DIRECTION], "upload");
        assert_eq!(context.env[vars::QUOTA_STATE], state.as_str());
    }
    follower.abort();
    runtime.shutdown().await;
}

// An HTTP CONNECT proxy on loopback that serves one connection and then
// closes, so the next dial through it finds nothing listening.
async fn one_connect_proxy() -> (u16, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        drop(listener);
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            header.push(stream.read_u8().await.unwrap());
        }
        let header = String::from_utf8(header).unwrap();
        // An address, never a name: the test dials loopback through it.
        let destination: std::net::SocketAddr = header.split(' ').nth(1).unwrap().parse().unwrap();
        let mut upstream = tokio::net::TcpStream::connect(destination).await.unwrap();
        stream
            .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
            .await
            .unwrap();
        drop(tokio::io::copy_bidirectional(&mut stream, &mut upstream).await);
    });
    (port, task)
}

// A proxy whose dials worked and then failed raises ROUTE_DOWN once, as
// does an interface seen up and then gone; neither belongs to a job. The
// interface goes down after the proxy's second failed dial, so its event
// coming second shows the proxy raised no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_route_seen_up_and_then_down_raises_route_down_once() {
    use crate::post_processing::model::{QueueEvent, vars};
    use crate::post_processing::quota_events::QuotaEventDirs;
    use crate::post_processing::route_events::spawn_route_events;

    let root = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    db.enable_queue_scripts_for_test(root.path());
    let runtime = NetworkRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let dirs = QuotaEventDirs {
        data: root.path().to_path_buf(),
        ..QuotaEventDirs::default()
    };
    let follower = spawn_route_events(&runtime.route_health().unwrap(), db.clone(), dirs);

    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (proxy_port, proxy_task) = one_connect_proxy().await;
    let mut config = runtime.configuration.read().unwrap().clone();
    config.profiles.insert(
        1,
        ProxyProfile {
            kind: ProxyKind::HttpConnect,
            host: "127.0.0.1".into(),
            port: proxy_port,
            timeout_seconds: 30,
            ..proxy()
        },
    );
    let link = EgressInterface {
        id: 9,
        name: "Test link".into(),
        binding: EgressBinding::Interface {
            name: "weaver-test0".into(),
        },
        enabled: true,
        download_bps: None,
        upload_bps: None,
        quota: Default::default(),
    };
    config.egresses.insert(link.id, link);
    runtime.apply_configuration(config.clone()).unwrap();

    let bottom =
        NetworkRuntime::bottom(&config, SYSTEM_EGRESS_ID, Duration::from_secs(30)).unwrap();
    let hop = runtime
        .hop(
            &config,
            1,
            bottom.clone(),
            bottom,
            &[],
            SessionTenant::Torrents,
        )
        .unwrap();
    let target = Target {
        host: "127.0.0.1".into(),
        port: origin.local_addr().unwrap().port(),
        purpose: weaver_tunnel::pipe::Purpose::Probe,
        addresses: Vec::new(),
    };
    let dialed = hop.dial(&target).await.unwrap();
    let (peer, _) = origin.accept().await.unwrap();
    drop(peer);
    drop(dialed);
    proxy_task.await.unwrap();
    for _ in 0..2 {
        assert!(hop.dial(&target).await.is_err());
    }

    let up = InterfaceSnapshot {
        interfaces: vec![DiscoveredInterface {
            name: "weaver-test0".into(),
            index: Some(90),
            up: true,
            addresses: vec![InterfaceAddress {
                address: "10.20.30.40".parse().unwrap(),
                prefix: Some(24),
                deprecated: false,
                tentative: false,
            }],
        }],
        error: None,
    };
    runtime.refresh_health_from(up, HashSet::new());
    runtime.refresh_health_from(InterfaceSnapshot::default(), HashSet::new());

    let queued = db.queued_script_events_once(QueueEvent::RouteDown, 2).await;
    assert_eq!(queued.len(), 2);
    for context in &queued {
        assert_eq!(context.job_id, None);
        assert_eq!(context.cwd, root.path());
        assert_eq!(context.env["NZBNA_EVENT"], "ROUTE_DOWN");
    }
    let proxy_down = &queued[0].env;
    assert_eq!(proxy_down[vars::EGRESS_ID], SYSTEM_EGRESS_ID.to_string());
    assert_eq!(proxy_down[vars::ROUTE_KIND], "http_connect");
    assert_eq!(proxy_down[vars::ROUTE_NAME], "fixture");
    assert!(!proxy_down[vars::ROUTE_REASON].is_empty());
    let link_down = &queued[1].env;
    assert_eq!(link_down[vars::EGRESS_ID], "9");
    assert_eq!(link_down[vars::ROUTE_KIND], "interface");
    assert_eq!(link_down[vars::ROUTE_NAME], "Test link");
    assert_eq!(link_down[vars::ROUTE_REASON], "Interface is missing");
    follower.abort();
    runtime.shutdown().await;
}

// A route through proxy `id` alone, with no direct fallback.
fn via_proxy(id: u32) -> RoutingPolicy {
    RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Proxy { id }],
                direct_fallback: false,
            },
        }],
        ..Default::default()
    }
}

// An HTTP CONNECT proxy profile on a loopback port.
fn connect_proxy(id: u32, port: u16) -> ProxyProfile {
    ProxyProfile {
        id,
        name: format!("proxy-{id}"),
        kind: ProxyKind::HttpConnect,
        host: "127.0.0.1".into(),
        port,
        timeout_seconds: 30,
        ..proxy()
    }
}

// A loopback listener that is never served: a connection made to it waits
// in its backlog, where `nothing_waits` finds it.
fn idle_listener() -> std::net::TcpListener {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    listener
}

fn nothing_waits(listener: &std::net::TcpListener) -> bool {
    matches!(
        listener.accept(),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
    )
}

fn loopback_target(listener: &std::net::TcpListener) -> Target {
    Target {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        purpose: Purpose::Probe,
        addresses: Vec::new(),
    }
}

// Without a saved posting route a server has no post dialer, and posts on
// its download route; once one is saved it has one, on the posting route,
// whose connections upload. Cleared, the route is revoked with it.
#[tokio::test]
async fn a_server_has_a_post_dialer_only_while_a_posting_route_is_saved() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(Consumer::Server(1));
    config.profiles.insert(2, connect_proxy(2, 9));
    runtime.apply_configuration(config.clone()).unwrap();
    let timeout = Duration::from_secs(1);
    assert!(runtime.nntp_post_dialer(1, 5, timeout).unwrap().is_none());
    assert!(runtime.route(Consumer::Post(1), 5, timeout).is_err());
    let download = runtime.nntp_dialer(1, 5, timeout).unwrap();
    assert_eq!(
        download.direction,
        weaver_tunnel::pipe::NntpDirection::Download
    );

    let mut saved = config.clone();
    saved.consumers.insert(Consumer::Post(1));
    saved.policies.insert(Consumer::Post(1), via_proxy(2));
    runtime.apply_configuration(saved).unwrap();
    let post = runtime.nntp_post_dialer(1, 5, timeout).unwrap().unwrap();
    assert_eq!(post.direction, weaver_tunnel::pipe::NntpDirection::Upload);
    assert_eq!(post.server, 1);
    let route = runtime.route(Consumer::Post(1), 5, timeout).unwrap();
    assert_eq!(
        Arc::as_ptr(&post.inner) as *const (),
        Arc::as_ptr(&route.weighted) as *const ()
    );
    assert_ne!(
        Arc::as_ptr(&post.inner) as *const (),
        Arc::as_ptr(&download.inner) as *const ()
    );

    runtime.apply_configuration(config).unwrap();
    assert!(runtime.nntp_post_dialer(1, 5, timeout).unwrap().is_none());
    assert!(runtime.route(Consumer::Post(1), 5, timeout).is_err());
    runtime.shutdown().await;
}

// The download route goes by proxy A and the posting route by proxy B: a
// post's connection leaves by B, and A is never dialled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_post_leaves_by_the_posting_route_and_not_the_download_route() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let origin = idle_listener();
    let download_proxy = idle_listener();
    let (posting_port, posting_proxy) = one_connect_proxy().await;
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(Consumer::Server(1));
    config.consumers.insert(Consumer::Post(1));
    config.profiles.insert(
        1,
        connect_proxy(1, download_proxy.local_addr().unwrap().port()),
    );
    config.profiles.insert(2, connect_proxy(2, posting_port));
    config.policies.insert(Consumer::Server(1), via_proxy(1));
    config.policies.insert(Consumer::Post(1), via_proxy(2));
    runtime.apply_configuration(config).unwrap();

    let post = runtime
        .nntp_post_dialer(1, 5, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let dialed = post.inner.dial(&loopback_target(&origin)).await.unwrap();
    // The proxy reached the origin before it answered the CONNECT.
    let (peer, _) = origin.accept().unwrap();
    assert!(nothing_waits(&download_proxy), "the download route's proxy");
    drop(peer);
    drop(dialed);
    posting_proxy.await.unwrap();
    runtime.shutdown().await;
}

// Every leg of the posting route down and no direct fallback: the post
// fails, and nothing reaches the server directly or by the download route,
// which would allow it. The posting route's proxy is told down.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_posting_route_that_is_down_fails_closed_and_is_told_down() {
    use crate::proxies::{RouteChange, RouteKind};

    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut events = runtime.route_health().unwrap().subscribe();
    let origin = idle_listener();
    let (posting_port, posting_proxy) = one_connect_proxy().await;
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(Consumer::Server(1));
    config.consumers.insert(Consumer::Post(1));
    config.profiles.insert(2, connect_proxy(2, posting_port));
    config.policies.insert(Consumer::Post(1), via_proxy(2));
    runtime.apply_configuration(config).unwrap();
    let post = runtime
        .nntp_post_dialer(1, 5, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let target = loopback_target(&origin);

    // Seen up once; then the proxy is gone.
    let dialed = post.inner.dial(&target).await.unwrap();
    let (peer, _) = origin.accept().unwrap();
    drop(peer);
    drop(dialed);
    posting_proxy.await.unwrap();

    assert!(post.inner.dial(&target).await.is_err());
    assert!(nothing_waits(&origin), "no post went another way");
    let event = events.recv().await.unwrap();
    assert_eq!(event.change, RouteChange::Down);
    assert_eq!(event.kind, RouteKind::HttpConnect);
    assert_eq!(event.name, "proxy-2");
    assert_eq!(event.egress_id, SYSTEM_EGRESS_ID);
    runtime.shutdown().await;
}

// A download quota that turns work away stops torrent downloads on its
// egress and says so, though the bytes used stay short of the budget, as
// reservations are taken at their estimate. A larger allowance lets them
// move again. Each turn rings.
#[tokio::test]
async fn a_download_quota_that_turns_work_away_stops_torrent_downloads_on_its_egress() {
    let db = Database::open_in_memory().unwrap();
    let metered = db
        .create_egress_interface(&metered_egress(1_000_000))
        .unwrap();
    let policy = Arc::new(
        crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(db.clone(), &[])
            .unwrap(),
    );
    let runtime = NetworkRuntime::with_quota_policy(
        db,
        tokio::runtime::Handle::current(),
        Some(policy.clone()),
    )
    .unwrap();
    spend(&runtime, metered.id, 900_000);
    assert_eq!(runtime.torrent_egress_rates(metered.id).download, None);

    // Only the refusal rings from here: nothing else changes.
    let mut changes = runtime.egress_limit_changes().unwrap();
    assert!(
        runtime
            .egress_controls
            .control(weaver_nntp::transfer::StableServerId(metered.id))
            .try_reserve(200_000)
            .is_err()
    );
    assert!(changes.changed().await);
    assert_eq!(runtime.torrent_egress_rates(metered.id).download, Some(0));
    assert_eq!(
        policy.egress_quota_states(metered.id).unwrap().download,
        crate::bandwidth::QuotaState::Stopped
    );

    let mut raised = metered.clone();
    raised.quota.download_bytes = Some(10_000_000);
    policy.reconfigure_egresses(&[raised]).unwrap();
    while runtime.torrent_egress_rates(metered.id).download.is_some() {
        assert!(changes.changed().await);
    }
    assert_eq!(
        policy.egress_quota_states(metered.id).unwrap().download,
        crate::bandwidth::QuotaState::Normal
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn egress_quota_usage_survives_a_network_recompile_and_a_rebuilt_runtime() {
    let db = Database::open_in_memory().unwrap();
    let metered = db
        .create_egress_interface(&metered_egress(5_000_000))
        .unwrap();
    let policy = Arc::new(
        crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(db.clone(), &[])
            .unwrap(),
    );
    let runtime = NetworkRuntime::with_quota_policy(
        db.clone(),
        tokio::runtime::Handle::current(),
        Some(policy.clone()),
    )
    .unwrap();
    spend(&runtime, metered.id, 1_234_567);
    assert_eq!(
        policy.egress_snapshot(metered.id).unwrap().used_bytes,
        1_234_567
    );

    // An edit to the egress recompiles the network mid-window.
    let mut edited = metered.clone();
    edited.name = "Metered link, renamed".into();
    edited.download_bps = Some(4_096);
    db.update_egress_interface(&edited).unwrap();
    runtime.reload().await.unwrap();
    let after_reload = policy.egress_snapshot(metered.id).unwrap();
    assert_eq!(after_reload.used_bytes, 1_234_567);
    assert_eq!(after_reload.remaining_bytes, Some(5_000_000 - 1_234_567));
    assert_eq!(
        runtime
            .egress_controls
            .snapshot(weaver_nntp::transfer::StableServerId(metered.id))
            .rate_bytes_per_sec,
        4_096
    );

    // A runtime built afresh over the same policies keeps counting from there.
    runtime.shutdown().await;
    drop(runtime);
    let rebuilt = NetworkRuntime::with_quota_policy(
        db.clone(),
        tokio::runtime::Handle::current(),
        Some(policy.clone()),
    )
    .unwrap();
    spend(&rebuilt, metered.id, 1_000);
    assert_eq!(
        policy.egress_snapshot(metered.id).unwrap().used_bytes,
        1_235_567
    );

    // Persisted usage restores into policies built from scratch.
    policy.flush_usage().unwrap();
    rebuilt.shutdown().await;
    drop(rebuilt);
    let restored = Arc::new(
        crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(db.clone(), &[])
            .unwrap(),
    );
    let runtime = NetworkRuntime::with_quota_policy(
        db,
        tokio::runtime::Handle::current(),
        Some(restored.clone()),
    )
    .unwrap();
    assert_eq!(
        restored.egress_snapshot(metered.id).unwrap().used_bytes,
        1_235_567
    );
    runtime.shutdown().await;
}

// A ladder whose chain stacks one WireGuard proxy on another, against two
// real peers: the second is reachable only inside the first, by a name only
// the first resolves.
#[tokio::test]
async fn a_wireguard_chain_rides_one_tunnel_inside_another() {
    use weaver_tunnel::test_support::{
        TEST_CLIENT_ADDRESS, TEST_PEER_ADDRESS, TEST_PEER_HTTP_PORT, WireGuardTestPeer,
        WireGuardTestPeerOptions, test_key,
    };
    const FAR_PORT: u16 = 51820;
    let far = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
        private_key: test_key(31),
        body: "beyond the second tunnel".into(),
        ..WireGuardTestPeerOptions::default()
    })
    .await;
    let near = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
        names: HashMap::from([("far.vpn.test".into(), vec![TEST_PEER_ADDRESS.into()])]),
        udp_forward: Some((FAR_PORT, far.endpoint())),
        ..WireGuardTestPeerOptions::default()
    })
    .await;
    let wireguard = wireguard_profile;

    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let consumer = Consumer::Server(1);
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(consumer);
    config.profiles.insert(
        1,
        wireguard(1, &near, "127.0.0.1".into(), near.endpoint().port()),
    );
    config
        .profiles
        .insert(2, wireguard(2, &far, "far.vpn.test".into(), FAR_PORT));
    store_tunnel_dns(&mut config);
    config.policies.insert(
        consumer,
        RoutingPolicy {
            legs: vec![RouteLeg {
                egress_id: 0,
                weight: 100,
                path: LegPath::Ladder {
                    rungs: vec![Rung::Chain { ids: vec![1, 2] }],
                    direct_fallback: false,
                },
            }],
            dns_profile_id: Some(TUNNEL_DNS),
            ..Default::default()
        },
    );
    runtime.apply_configuration(config.clone()).unwrap();
    let route = runtime
        .route(consumer, 1, Duration::from_secs(300))
        .unwrap();
    let stage = route.legs.read().unwrap()[0].stage.clone();

    let mut dialed = stage
        .dial(&Target {
            host: TEST_PEER_ADDRESS.to_string(),
            port: TEST_PEER_HTTP_PORT,
            purpose: weaver_tunnel::pipe::Purpose::Probe,
            addresses: Vec::new(),
        })
        .await
        .unwrap();
    // The top of the chain is the proxy the connection went out through.
    assert_eq!(dialed.path.proxies, vec![1, 2]);
    assert_eq!(dialed.path.egress, 0);
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    dialed
        .stream
        .write_all(b"GET /chain HTTP/1.1\r\nHost: origin\r\n\r\n")
        .await
        .unwrap();
    let mut answer = Vec::new();
    dialed.stream.read_to_end(&mut answer).await.unwrap();
    assert!(String::from_utf8_lossy(&answer).ends_with("beyond the second tunnel"));
    assert_eq!(far.requests(), vec!["GET /chain HTTP/1.1"]);
    assert!(near.requests().is_empty());
    // The second tunnel's endpoint name was resolved inside the first.
    assert_eq!(near.dns_queries(), vec!["far.vpn.test"]);
    let forwarded = near.udp_forwarded();
    assert!(!forwarded.is_empty());
    for (source, seen) in &forwarded {
        assert_eq!(source.ip(), std::net::IpAddr::V4(TEST_CLIENT_ADDRESS));
        assert_eq!(seen.wireguard_datagrams, seen.datagrams, "{source}");
    }
    // Two tunnels, two sessions.
    assert_eq!(runtime.sessions.lock().unwrap().len(), 2);
    drop(dialed);

    // WireGuard never rides a stream proxy.
    config.profiles.insert(3, proxy_with_id(3));
    let bottom = NetworkRuntime::bottom(&config, SYSTEM_EGRESS_ID, Duration::from_secs(1)).unwrap();
    let socks = runtime
        .hop(
            &config,
            3,
            bottom.clone(),
            bottom.clone(),
            &[],
            SessionTenant::Torrents,
        )
        .unwrap();
    let error = match runtime.hop(&config, 2, socks, bottom, &[3], SessionTenant::Torrents) {
        Ok(_) => panic!("WireGuard over SOCKS5 must be refused"),
        Err(error) => error,
    };
    assert_eq!(
        error.to_string(),
        "WireGuard must be the first hop on an egress or sit directly on another WireGuard hop"
    );
    runtime.shutdown().await;
}

fn proxy_with_id(id: u32) -> ProxyProfile {
    ProxyProfile { id, ..proxy() }
}

// A WireGuard profile for `peer`, reached at `host:port`.
fn wireguard_profile(
    id: u32,
    peer: &weaver_tunnel::test_support::WireGuardTestPeer,
    host: String,
    port: u16,
) -> ProxyProfile {
    use base64::Engine;
    let spec = peer.client_spec("route");
    let key = |bytes: [u8; 32]| base64::engine::general_purpose::STANDARD.encode(bytes);
    ProxyProfile {
        id,
        name: format!("wg-{id}"),
        kind: ProxyKind::WireGuard,
        host,
        port,
        dns_servers: spec.dns_servers.clone(),
        tunnel_addresses: vec![format!(
            "{}/32",
            weaver_tunnel::test_support::TEST_CLIENT_ADDRESS
        )],
        peer_public_key: Some(key(spec.peer_public_key)),
        mtu: spec.mtu,
        timeout_seconds: 300,
        secrets: ProxySecrets {
            private_key: Some(key(spec.private_key)),
            preshared_key: spec.preshared_key.map(key),
            ..Default::default()
        },
        ..proxy()
    }
}

// The port the near peer relays to the far one, inside its tunnel.
const FAR_PORT: u16 = 51820;

// The keys of a client and of the two stacked peers it reaches.
struct StackedKeys {
    client: [u8; 32],
    near: [u8; 32],
    far: [u8; 32],
}

impl StackedKeys {
    // Keys no other test holds. A WireGuard session claims its key pair for
    // the whole process, and a probe is lent the tunnel of a session that
    // holds its pair: a test on keys of its own is never lent another test's
    // tunnel, which leads to that test's peers.
    fn own() -> Self {
        let key = || {
            let mut key = [0; 32];
            getrandom::fill(&mut key).expect("random test key");
            key
        };
        Self {
            client: key(),
            near: key(),
            far: key(),
        }
    }

    // `profile` signed in with this client key.
    fn as_client(&self, mut profile: ProxyProfile) -> ProxyProfile {
        use base64::Engine;
        profile.secrets.private_key =
            Some(base64::engine::general_purpose::STANDARD.encode(self.client));
        profile
    }
}

// Two peers on `keys`, the far one reachable only through the near one,
// which also resolves `far.vpn.test` to it.
async fn stacked_peers_keyed(
    keys: &StackedKeys,
) -> (
    weaver_tunnel::test_support::WireGuardTestPeer,
    weaver_tunnel::test_support::WireGuardTestPeer,
) {
    use base64::Engine;
    use weaver_tunnel::test_support::{
        TEST_PEER_ADDRESS, WireGuardTestPeer, WireGuardTestPeerOptions,
    };
    let client_public_key: [u8; 32] = base64::engine::general_purpose::STANDARD
        .decode(weaver_tunnel::public_key_of(&keys.client))
        .expect("public key")
        .try_into()
        .expect("32-byte public key");
    let far = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
        private_key: keys.far,
        client_public_key,
        body: "beyond the second tunnel".into(),
        ..WireGuardTestPeerOptions::default()
    })
    .await;
    let near = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
        private_key: keys.near,
        client_public_key,
        names: HashMap::from([("far.vpn.test".into(), vec![TEST_PEER_ADDRESS.into()])]),
        udp_forward: Some((FAR_PORT, far.endpoint())),
        body: "the near peer".into(),
        ..WireGuardTestPeerOptions::default()
    })
    .await;
    (near, far)
}

// The DNS profile on which the proxies a route dials through answer its
// names: a WireGuard tunnel answers by its own servers.
const TUNNEL_DNS: u32 = 1;

// `config` with profile `TUNNEL_DNS` stored.
fn store_tunnel_dns(config: &mut Configuration) {
    let mut dns = (*config.dns).clone();
    dns.profiles.insert(
        TUNNEL_DNS,
        crate::proxies::DnsProfile {
            kind: crate::proxies::DnsProfileKind::Route,
            id: TUNNEL_DNS,
            name: "Tunnel".into(),
            who: crate::proxies::DnsWho::Proxy,
            transit: None,
            trust: crate::proxies::DnsTrust::AsSent,
            server_list_id: None,
            system_fallback: false,
        },
    );
    config.dns = Arc::new(dns);
}

// `policy` naming by profile `TUNNEL_DNS`.
fn on_tunnel_dns(policy: RoutingPolicy) -> RoutingPolicy {
    RoutingPolicy {
        dns_profile_id: Some(TUNNEL_DNS),
        ..policy
    }
}

fn wireguard_ladder(rung: Rung) -> RoutingPolicy {
    RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![rung],
                direct_fallback: false,
            },
        }],
        ..Default::default()
    }
}

// The body the test peer's HTTP service at the far end of `stage` answers.
async fn fetch_through(stage: &Arc<dyn Dialer>) -> Result<String, DialError> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut dialed = stage
        .dial(&Target {
            host: weaver_tunnel::test_support::TEST_PEER_ADDRESS.to_string(),
            port: weaver_tunnel::test_support::TEST_PEER_HTTP_PORT,
            purpose: weaver_tunnel::pipe::Purpose::Probe,
            addresses: Vec::new(),
        })
        .await?;
    dialed
        .stream
        .write_all(b"GET / HTTP/1.1\r\nHost: origin\r\n\r\n")
        .await
        .unwrap();
    let mut answer = Vec::new();
    dialed.stream.read_to_end(&mut answer).await.unwrap();
    Ok(String::from_utf8_lossy_owned(answer))
}

// Testing a draft that stacks WireGuard on a live WireGuard session borrows
// that session; ending the draft must leave it running for the live route.
#[tokio::test]
async fn ending_a_draft_that_stacked_on_a_live_session_leaves_that_session_running() {
    let keys = StackedKeys::own();
    let (near, far) = stacked_peers_keyed(&keys).await;
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let consumer = Consumer::Server(1);
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(consumer);
    config.profiles.insert(
        1,
        keys.as_client(wireguard_profile(
            1,
            &near,
            "127.0.0.1".into(),
            near.endpoint().port(),
        )),
    );
    config.profiles.insert(
        2,
        keys.as_client(wireguard_profile(2, &far, "far.vpn.test".into(), FAR_PORT)),
    );
    config
        .policies
        .insert(consumer, wireguard_ladder(Rung::Proxy { id: 1 }));
    runtime.apply_configuration(config).unwrap();
    let route = runtime
        .route(consumer, 1, Duration::from_secs(300))
        .unwrap();
    let live: Arc<dyn Dialer> = route.legs.read().unwrap()[0].stage.clone();
    assert!(
        fetch_through(&live)
            .await
            .unwrap()
            .ends_with("the near peer")
    );

    let draft = runtime
        .draft_route(
            consumer,
            wireguard_ladder(Rung::Chain { ids: vec![1, 2] }),
            Duration::from_secs(300),
        )
        .unwrap();
    draft.revoke().await;

    let answer = fetch_through(&live)
        .await
        .expect("the live session outlives the draft that borrowed it");
    assert!(answer.ends_with("the near peer"));
    runtime.shutdown().await;
}

// Bulk replies must fit a 1280-byte carrier, including when four download
// streams are active and the carried endpoint is resolved inside it.
#[tokio::test]
async fn a_wireguard_chain_downloads_four_concurrent_bulk_streams() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use weaver_tunnel::test_support::{
        TEST_CLIENT_ADDRESS, TEST_PEER_ADDRESS, WireGuardTestPeer, WireGuardTestPeerOptions,
        test_key, test_preshared_key,
    };
    const STREAMS: usize = 4;
    const BYTES: usize = 512 * 1024;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let forward = listener.local_addr().unwrap();
    let ready = Arc::new(tokio::sync::Barrier::new(STREAMS));
    let upstream = tokio::spawn(async move {
        let mut replies = tokio::task::JoinSet::new();
        for _ in 0..STREAMS {
            let (mut socket, _) = listener.accept().await.unwrap();
            let ready = ready.clone();
            replies.spawn(async move {
                let mut request = [0u8; 1];
                socket.read_exact(&mut request).await.unwrap();
                assert!(usize::from(request[0]) < STREAMS);
                let body: Vec<_> = (0..BYTES)
                    .map(|offset| (offset % 251) as u8 ^ request[0])
                    .collect();
                ready.wait().await;
                socket.write_all(&body).await.unwrap();
                socket.shutdown().await.unwrap();
            });
        }
        while let Some(reply) = replies.join_next().await {
            reply.unwrap();
        }
    });
    let far = WireGuardTestPeer::start_for_downloads(
        WireGuardTestPeerOptions {
            private_key: test_key(31),
            preshared_key: Some(test_preshared_key()),
            ..Default::default()
        },
        Some(forward),
        Duration::ZERO,
        false,
    )
    .await;
    let near = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
        names: HashMap::from([("far.vpn.test".into(), vec![TEST_PEER_ADDRESS.into()])]),
        udp_forward: Some((FAR_PORT, far.endpoint())),
        ..Default::default()
    })
    .await;
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let consumer = Consumer::Server(1);
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(consumer);
    config.profiles.insert(
        1,
        wireguard_profile(1, &near, "127.0.0.1".into(), near.endpoint().port()),
    );
    config.profiles.insert(
        2,
        wireguard_profile(2, &far, "far.vpn.test".into(), FAR_PORT),
    );
    assert_eq!(config.profiles[&1].mtu, 1280);
    assert_eq!(config.profiles[&2].mtu, 1280);
    store_tunnel_dns(&mut config);
    config.policies.insert(
        consumer,
        on_tunnel_dns(wireguard_ladder(Rung::Chain { ids: vec![1, 2] })),
    );
    // The server's connections are its share of the far tunnel's sockets.
    config.socket_ledger = config.ledger(&HashMap::from([(1, STREAMS as u16)]));
    runtime.apply_configuration(config).unwrap();
    let route = runtime
        .route(consumer, STREAMS as u16, Duration::from_secs(300))
        .unwrap();
    assert!(route.legs.read().unwrap()[0].warning.is_none());
    let stage = route.legs.read().unwrap()[0].stage.clone();
    let mut downloads = tokio::task::JoinSet::new();
    for index in 0..STREAMS {
        let stage = stage.clone();
        let port = far.http_port();
        downloads.spawn(async move {
            let mut dialed = stage
                .dial(&Target {
                    host: TEST_PEER_ADDRESS.to_string(),
                    port,
                    purpose: weaver_tunnel::pipe::Purpose::Nntp {
                        server: 1,
                        leg: 0,
                        probing: false,
                        direction: weaver_tunnel::pipe::NntpDirection::Download,
                    },
                    addresses: Vec::new(),
                })
                .await
                .unwrap();
            assert_eq!(dialed.path.proxies, vec![1, 2]);
            assert_eq!(dialed.path.egress, SYSTEM_EGRESS_ID);
            dialed.stream.write_all(&[index as u8]).await.unwrap();
            let mut answer = vec![0; BYTES];
            dialed.stream.read_exact(&mut answer).await.unwrap();
            let expected: Vec<_> = (0..BYTES)
                .map(|offset| (offset % 251) as u8 ^ index as u8)
                .collect();
            assert_eq!(answer, expected, "stream {index}");
        });
    }
    while let Some(download) = downloads.join_next().await {
        download.unwrap();
    }
    upstream.await.unwrap();
    assert_eq!(near.dns_queries(), vec!["far.vpn.test"]);
    assert!(near.requests().is_empty());
    let forwarded = near.udp_forwarded();
    assert!(!forwarded.is_empty());
    for (source, seen) in &forwarded {
        assert_eq!(source.ip(), std::net::IpAddr::V4(TEST_CLIENT_ADDRESS));
        assert_eq!(seen.wireguard_datagrams, seen.datagrams, "{source}");
    }
    assert_eq!(runtime.sessions.lock().unwrap().len(), 2);
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_three_hop_wireguard_chain_sizes_each_tunnel_from_its_carrier() {
    use weaver_tunnel::test_support::{
        TEST_PEER_ADDRESS, WireGuardTestPeer, WireGuardTestPeerOptions, test_key,
    };
    let body = "third tunnel payload".repeat(4096);
    let far = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
        private_key: test_key(31),
        body: body.clone(),
        ..Default::default()
    })
    .await;
    let middle = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
        private_key: test_key(33),
        names: HashMap::from([("far.vpn.test".into(), vec![TEST_PEER_ADDRESS.into()])]),
        udp_forward: Some((FAR_PORT, far.endpoint())),
        ..Default::default()
    })
    .await;
    let near = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
        names: HashMap::from([("middle.vpn.test".into(), vec![TEST_PEER_ADDRESS.into()])]),
        udp_forward: Some((FAR_PORT, middle.endpoint())),
        ..Default::default()
    })
    .await;
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let consumer = Consumer::Server(1);
    let mut config = runtime.configuration.read().unwrap().clone();
    config.consumers.insert(consumer);
    config.profiles.insert(
        1,
        wireguard_profile(1, &near, "127.0.0.1".into(), near.endpoint().port()),
    );
    config.profiles.insert(
        2,
        wireguard_profile(2, &middle, "middle.vpn.test".into(), FAR_PORT),
    );
    config.profiles.insert(
        3,
        wireguard_profile(3, &far, "far.vpn.test".into(), FAR_PORT),
    );
    store_tunnel_dns(&mut config);
    config.policies.insert(
        consumer,
        on_tunnel_dns(wireguard_ladder(Rung::Chain { ids: vec![1, 2, 3] })),
    );
    runtime.apply_configuration(config.clone()).unwrap();
    let route = runtime
        .route(consumer, 1, Duration::from_secs(300))
        .unwrap();
    assert!(route.legs.read().unwrap()[0].warning.is_none());
    let stage: Arc<dyn Dialer> = route.legs.read().unwrap()[0].stage.clone();
    let answer = fetch_through(&stage).await.unwrap();
    assert_eq!(answer.split_once("\r\n\r\n").unwrap().1, body);
    assert_eq!(near.dns_queries(), vec!["middle.vpn.test"]);
    assert_eq!(middle.dns_queries(), vec!["far.vpn.test"]);
    let bottom =
        NetworkRuntime::bottom(&config, SYSTEM_EGRESS_ID, Duration::from_secs(300)).unwrap();
    let ids = [1, 2, 3];
    let mut carrier: Arc<dyn Dialer> = bottom.clone();
    for (index, expected) in [1280, 1216, 1152].into_iter().enumerate() {
        assert_eq!(config.profiles[&ids[index]].mtu, 1280);
        carrier = runtime
            .hop(
                &config,
                ids[index],
                carrier,
                bottom.clone(),
                &ids[..index],
                SessionTenant::Torrents,
            )
            .unwrap();
        assert_eq!(tunnel_mtu(carrier.clone()).await, Some(expected));
    }
    runtime.shutdown().await;
}

// The MTU of the WireGuard tunnel `session` runs, as seen by a socket bound
// inside it.
async fn tunnel_mtu(session: Arc<dyn Dialer>) -> Option<u16> {
    session
        .datagrams()
        .expect("a WireGuard session carries datagrams")
        .bind("192.0.2.9:9".parse().unwrap())
        .await
        .expect("a socket inside the tunnel")
        .link_mtu()
}

// Saving and removing a stacked route preserves its live carrier. The
// carried tunnel fits the carrier after resolving its endpoint.
#[tokio::test]
async fn stacking_on_a_wireguard_session_preserves_its_capacity_and_identity() {
    use weaver_tunnel::test_support::TEST_PEER_ADDRESS;
    for (upper_host, lower_mtu, upper_mtu, effective_upper_mtu) in [
        ("far.vpn.test".to_string(), 1280, 1280, 1216),
        (TEST_PEER_ADDRESS.to_string(), 1280, 1280, 1216),
        ("far.vpn.test".to_string(), 1420, 1280, 1280),
        (TEST_PEER_ADDRESS.to_string(), 1420, 1420, 1360),
    ] {
        let keys = StackedKeys::own();
        let (near, far) = stacked_peers_keyed(&keys).await;
        let runtime = NetworkRuntime::new(
            Database::open_in_memory().unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let direct = Consumer::Server(1);
        let stacked = Consumer::Server(2);
        let mut config = runtime.configuration.read().unwrap().clone();
        config.consumers.insert(direct);
        config.profiles.insert(
            1,
            keys.as_client(wireguard_profile(
                1,
                &near,
                "127.0.0.1".into(),
                near.endpoint().port(),
            )),
        );
        config.profiles.insert(
            2,
            keys.as_client(wireguard_profile(2, &far, upper_host.clone(), FAR_PORT)),
        );
        assert_eq!(config.profiles[&1].mtu, 1280);
        config.profiles.get_mut(&1).unwrap().mtu = lower_mtu;
        config.profiles.get_mut(&2).unwrap().mtu = upper_mtu;
        store_tunnel_dns(&mut config);
        config.policies.insert(
            direct,
            on_tunnel_dns(wireguard_ladder(Rung::Proxy { id: 1 })),
        );
        runtime.apply_configuration(config.clone()).unwrap();
        let route = runtime.route(direct, 1, Duration::from_secs(300)).unwrap();
        // The session the live route uses, as the runtime holds it.
        let session = |runtime: &NetworkRuntime, ids: &[u32], inner: Option<Arc<dyn Dialer>>| {
            let config = runtime.configuration.read().unwrap().clone();
            let bottom =
                NetworkRuntime::bottom(&config, SYSTEM_EGRESS_ID, Duration::from_secs(300))
                    .unwrap();
            let (id, prefix) = ids.split_last().unwrap();
            runtime
                .hop(
                    &config,
                    *id,
                    inner.unwrap_or(bottom.clone()),
                    bottom,
                    prefix,
                    SessionTenant::Torrents,
                )
                .unwrap()
        };
        let alone = session(&runtime, &[1], None);
        assert_eq!(tunnel_mtu(alone.clone()).await, Some(lower_mtu));
        let first_stage = route.legs.read().unwrap()[0].stage.clone();

        config.consumers.insert(stacked);
        config.policies.insert(
            stacked,
            on_tunnel_dns(wireguard_ladder(Rung::Chain { ids: vec![1, 2] })),
        );
        runtime.apply_configuration(config.clone()).unwrap();
        runtime.retire_unused_sessions().await;
        let stacked_route = runtime.route(stacked, 1, Duration::from_secs(300)).unwrap();
        assert!(stacked_route.legs.read().unwrap()[0].warning.is_none());
        let carrier = session(&runtime, &[1], None);
        assert!(Arc::ptr_eq(&alone, &carrier), "{upper_host}");
        assert!(Arc::ptr_eq(
            &first_stage,
            &route.legs.read().unwrap()[0].stage
        ));
        assert_eq!(
            tunnel_mtu(carrier.clone()).await,
            Some(lower_mtu),
            "{upper_host}"
        );
        let carried = session(&runtime, &[1, 2], Some(carrier.clone()));
        assert_eq!(
            tunnel_mtu(carried).await,
            Some(effective_upper_mtu),
            "{upper_host}"
        );

        config.policies.remove(&stacked);
        config.consumers.remove(&stacked);
        runtime.apply_configuration(config.clone()).unwrap();
        runtime.retire_unused_sessions().await;
        let again = session(&runtime, &[1], None);
        assert!(Arc::ptr_eq(&carrier, &again), "{upper_host}");
        assert_eq!(
            tunnel_mtu(again.clone()).await,
            Some(lower_mtu),
            "{upper_host}"
        );

        // Editing the carrier itself still rebuilds the session, including
        // an explicit MTU change carried by the profile revision.
        let edited = config.profiles.get_mut(&1).unwrap();
        edited.mtu += 16;
        edited.revision += 1;
        runtime.apply_configuration(config).unwrap();
        let changed = session(&runtime, &[1], None);
        assert!(!Arc::ptr_eq(&again, &changed));
        assert_eq!(tunnel_mtu(changed).await, Some(lower_mtu + 16));
        runtime.shutdown().await;
    }
}

// Two even legs sharing one connection: HOLD keeps the out-of-quota leg's
// share, so the leg with quota is left with none; REDISTRIBUTE hands it on.
#[test]
fn a_held_share_on_an_out_of_quota_leg_leaves_no_leg_in_quota() {
    let route = |failover| Route {
        legs: [1, 2]
            .into_iter()
            .map(|egress_id| RouteLeg {
                egress_id,
                weight: 50,
                path: LegPath::Direct,
            })
            .collect(),
        failover,
    };
    let first_blocked = HashSet::from([1]);
    let second_blocked = HashSet::from([2]);
    assert!(!route_has_leg_in_quota(
        &route(Failover::Hold),
        Some(1),
        &first_blocked
    ));
    assert!(route_has_leg_in_quota(
        &route(Failover::Hold),
        Some(1),
        &second_blocked
    ));
    assert!(route_has_leg_in_quota(
        &route(Failover::Hold),
        Some(2),
        &first_blocked
    ));
    assert!(route_has_leg_in_quota(
        &route(Failover::Redistribute),
        Some(1),
        &first_blocked
    ));
    assert!(route_has_leg_in_quota(
        &route(Failover::Hold),
        None,
        &first_blocked
    ));
    assert!(!route_has_leg_in_quota(
        &route(Failover::Redistribute),
        Some(4),
        &HashSet::from([1, 2])
    ));
}

#[path = "network_test_via_tests.rs"]
mod via;

#[path = "network_i2p_tests.rs"]
mod i2p;

#[path = "i2p_list_tests.rs"]
mod i2p_list;

// Torrent scopes whose routes resolve to one leg share its session, so they
// share its stage: it outlives the removal of one scope and goes with the
// last. Servers on one leg each keep their own.
#[tokio::test]
async fn torrent_scopes_on_one_leg_keep_its_stage_until_the_last_goes() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let timeout = Duration::from_secs(1);
    let tv = TorrentScope::Category(1);
    let film = TorrentScope::Category(2);
    let mut config = runtime.configuration.read().unwrap().clone();
    for consumer in [
        Consumer::Torrent(tv),
        Consumer::Torrent(film),
        Consumer::Server(1),
        Consumer::Server(2),
    ] {
        config.consumers.insert(consumer);
    }
    runtime.apply_configuration(config.clone()).unwrap();
    let tv_leg = runtime.torrent_leg(tv, 0, 1, timeout).unwrap();
    let film_leg = runtime.torrent_leg(film, 0, 1, timeout).unwrap();
    assert!(Arc::ptr_eq(&tv_leg.stage, &film_leg.stage));
    let server_stage = |id| {
        runtime
            .route(Consumer::Server(id), 1, timeout)
            .unwrap()
            .legs
            .read()
            .unwrap()[0]
            .stage
            .clone()
    };
    assert!(!Arc::ptr_eq(&server_stage(1), &server_stage(2)));

    config.consumers.remove(&Consumer::Torrent(tv));
    runtime.apply_configuration(config.clone()).unwrap();
    assert!(!film_leg.stage.is_revoked());
    assert!(Arc::ptr_eq(
        &film_leg.stage,
        &runtime.torrent_leg(film, 0, 1, timeout).unwrap().stage
    ));

    config.consumers.remove(&Consumer::Torrent(film));
    runtime.apply_configuration(config).unwrap();
    assert!(film_leg.stage.is_revoked());
    runtime.shutdown().await;
}

// A WireGuard profile that is never dialled: building its session reaches
// no peer.
fn idle_wireguard_profile(id: u32) -> ProxyProfile {
    use base64::Engine;
    let key = |seed: u8| {
        base64::engine::general_purpose::STANDARD
            .encode(weaver_tunnel::test_support::test_key(seed))
    };
    ProxyProfile {
        id,
        name: format!("wg-{id}"),
        kind: ProxyKind::WireGuard,
        host: "192.0.2.1".into(),
        port: 51820,
        dns_servers: vec!["10.64.0.1".parse().unwrap()],
        tunnel_addresses: vec!["10.64.0.2/32".into()],
        peer_public_key: Some(key(2)),
        secrets: ProxySecrets {
            private_key: Some(key(1)),
            ..Default::default()
        },
        ..proxy()
    }
}

// Each WireGuard session holds its sockets to the tunnel's bytes, the
// reserve kept apart; a SOCKS session holds none. A tunnel its usenet asks
// more of than it holds beside what it keeps, as a lowered profile leaves
// one, holds usenet to what fits, and every leg over it says so.
#[tokio::test]
async fn wireguard_sessions_hold_their_sockets_to_the_tunnels_bytes() {
    use crate::proxies::WIREGUARD_INSTANCE_BYTES;
    use weaver_tunnel::pipe::{SocketBudget, datagram_bytes, stream_bytes};
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let torrent = Consumer::Torrent(TorrentScope::Default);
    let mut config = runtime.configuration.read().unwrap().clone();
    config.profiles.insert(1, idle_wireguard_profile(1));
    config.profiles.insert(2, proxy_with_id(2));
    for (consumer, proxy) in [
        (Consumer::Server(1), 1),
        (Consumer::Server(2), 2),
        (torrent, 1),
    ] {
        config.consumers.insert(consumer);
        config
            .policies
            .insert(consumer, wireguard_ladder(Rung::Proxy { id: proxy }));
    }
    let budget = |config: &mut Configuration, connections: u16| {
        config.socket_ledger = config.ledger(&HashMap::from([(1, connections), (2, 10)]));
        config.warnings.clear();
        config.warn_over_budget();
    };
    budget(&mut config, 100);
    runtime.apply_configuration(config.clone()).unwrap();
    for consumer in [Consumer::Server(1), Consumer::Server(2), torrent] {
        runtime.route(consumer, 5, Duration::from_secs(1)).unwrap();
    }
    {
        let map = runtime.session_sockets.lock().unwrap();
        // The SOCKS session holds no bytes at all.
        assert_eq!(map.len(), 1);
        let (path, sockets, _) = map.values().next().unwrap();
        assert_eq!(*path, (0, vec![1]));
        assert_eq!(
            sockets.budget(),
            Some(SocketBudget {
                bytes: WIREGUARD_INSTANCE_BYTES,
                reserve: 12 * stream_bytes(None) + 3 * datagram_bytes(1420),
                // The one torrent session's listeners and datagram sockets.
                torrent_kept: crate::proxies::socket_ledger::torrent_session_bytes(1420),
                mtu: 1420,
            })
        );
    }
    let warning = |runtime: &NetworkRuntime, consumer| {
        runtime
            .route(consumer, 5, Duration::from_secs(1))
            .unwrap()
            .legs
            .read()
            .unwrap()[0]
            .warning
            .as_ref()
            .map(ToString::to_string)
    };
    assert_eq!(warning(&runtime, torrent), None);

    let kept = || {
        let map = runtime.session_sockets.lock().unwrap();
        let (_, sockets, _) = map.values().next().unwrap();
        sockets.budget().unwrap().torrent_kept
    };
    let base = kept();
    runtime.reserve_webrtc_ports(true);
    assert_eq!(kept(), base + 4 * datagram_bytes(1420));
    runtime.apply_configuration(config.clone()).unwrap();
    assert_eq!(kept(), base + 4 * datagram_bytes(1420));
    runtime.reserve_webrtc_ports(false);
    assert_eq!(kept(), base);

    budget(&mut config, 2000);
    runtime.apply_configuration(config).unwrap();
    let over = "Usenet servers ask 2001 connections of WireGuard proxy 1 on egress 0, 258 MiB, and the tunnel keeps 328 MiB for itself, over the 516 MiB it holds; usenet is held to 1461.";
    assert_eq!(warning(&runtime, torrent).as_deref(), Some(over));
    assert_eq!(
        warning(&runtime, Consumer::Server(1)).as_deref(),
        Some(over)
    );
    runtime.reserve_webrtc_ports(true);
    let adjusted = warning(&runtime, torrent).unwrap();
    assert_ne!(adjusted, over);
    assert_eq!(adjusted.matches("Usenet servers ask").count(), 1);
    runtime.reserve_webrtc_ports(false);
    assert_eq!(warning(&runtime, torrent).as_deref(), Some(over));
    runtime.shutdown().await;
}

// A SOCKS5 proxy on loopback that grants each request and then is the next
// proxy on the connection, so a chain through it is granted hop by hop.
async fn granting_socks_proxy() -> (u16, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    async fn serve(mut stream: tokio::net::TcpStream) -> std::io::Result<()> {
        loop {
            stream.read_u8().await?;
            let methods = stream.read_u8().await?;
            stream
                .read_exact(&mut vec![0; usize::from(methods)])
                .await?;
            stream.write_all(&[5, 0]).await?;
            let mut request = [0; 4];
            stream.read_exact(&mut request).await?;
            let host = match request[3] {
                1 => 4,
                3 => usize::from(stream.read_u8().await?),
                _ => 16,
            };
            stream.read_exact(&mut vec![0; host + 2]).await?;
            stream.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).await?;
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let mut served = tokio::task::JoinSet::new();
        while let Ok((stream, _)) = listener.accept().await {
            served.spawn(serve(stream));
        }
    });
    (port, task)
}

// The reload after a proxy is deleted ends the usenet connections that went
// through it, with no new pool generation: at once where the route names the
// proxy itself or a chain through it, and where it is a pool's member by
// recalling each, which closes an idle one and a busy one after its article.
// A dialer a server already holds then dials the route as saved.
#[tokio::test]
async fn a_deleted_proxys_usenet_connections_end_with_the_reload() {
    use tokio::io::AsyncReadExt;
    let db = Database::open_in_memory().unwrap();
    let (port, proxies) = granting_socks_proxy().await;
    for id in 1..=3 {
        db.save_proxy_profile(&ProxyProfile {
            id,
            name: format!("proxy {id}"),
            host: "127.0.0.1".into(),
            port,
            timeout_seconds: 30,
            ..proxy()
        })
        .unwrap();
        db.insert_server(&crate::servers::ServerConfig {
            id,
            host: "provider.invalid".into(),
            port: 119,
            tls: false,
            username: None,
            password: None,
            connections: 1,
            active: true,
            supports_pipelining: true,
            pipelining_depth: None,
            tls_name_mismatch_certificate_der: None,
            posting_allowed: false,
            priority: 0,
            backfill: false,
            retention_days: 0,
            max_download_speed: 0,
            download_quota: Default::default(),
            tls_ca_cert: None,
        })
        .unwrap();
    }
    let pool = db
        .create_proxy_pool(&ProxyPool {
            id: 0,
            name: "pool".into(),
            kind: ProxyKind::Socks5,
            member_ids: vec![1],
            enabled: true,
        })
        .unwrap();
    let rungs = [
        Rung::Proxy { id: 1 },
        Rung::Chain { ids: vec![3, 1] },
        Rung::Pool { id: pool.id },
    ];
    for (server, rung) in (1..).zip(rungs) {
        let mut policy = pool_policy();
        policy.legs[0].path = LegPath::Ladder {
            rungs: vec![rung],
            direct_fallback: false,
        };
        db.save_proxy_routing_policy(Consumer::Server(server), &policy)
            .unwrap();
    }
    let runtime = NetworkRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let timeout = Duration::from_secs(30);
    let dialers = [1, 2, 3].map(|server| runtime.nntp_dialer(server, 1, timeout).unwrap());
    let target = Target {
        host: "127.0.0.1".into(),
        port: 119,
        purpose: Purpose::Probe,
        addresses: Vec::new(),
    };
    let mut connections = Vec::new();
    for dialer in &dialers {
        connections.push(dialer.inner.dial(&target).await.unwrap());
    }
    let pooled = connections.pop().unwrap();
    let recalled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    pooled.outcome.on_retire({
        let recalled = recalled.clone();
        move || recalled.store(true, std::sync::atomic::Ordering::SeqCst)
    });
    let stages = [1, 2]
        .map(|server| first_stage(&runtime.route(Consumer::Server(server), 1, timeout).unwrap()));
    assert!(stages.iter().all(|stage| !stage.is_revoked()));

    db.remove_proxy_profile(1, ProxyRemoval::Replaced(2))
        .unwrap();
    runtime.reload().await.unwrap();

    assert!(stages.iter().all(|stage| stage.is_revoked()));
    for connection in connections {
        let read = connection.into_observed_stream().read_u8().await;
        assert!(read.is_err());
    }
    assert!(recalled.load(std::sync::atomic::Ordering::SeqCst));
    // The recalled connection holds its server's one place until it closes.
    drop(pooled);
    for dialer in &dialers {
        drop(dialer.inner.dial(&target).await.unwrap());
    }
    runtime.shutdown().await;
    proxies.abort();
}

// Each reload that takes the saved configuration rings.
#[tokio::test]
async fn a_reload_that_takes_the_saved_configuration_rings() {
    let db = Database::open_in_memory().unwrap();
    let runtime = NetworkRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let mut reloads = runtime.reloads();
    assert!(!reloads.has_changed().unwrap());

    db.save_proxy_profile(&proxy()).unwrap();
    runtime.reload().await.unwrap();
    assert!(reloads.has_changed().unwrap());
    assert_eq!(*reloads.borrow_and_update(), 1);
}

// A pool only torrent routes run through opens no member ahead of a dial,
// when it starts or when its members change: each torrent session opens the
// one member it holds. Once a server routes through it too, it opens its
// members ahead, as a pool a consumer dials whole does.
#[tokio::test]
async fn a_pool_only_torrents_run_through_opens_no_member_ahead() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let timeout = Duration::from_secs(1);
    let torrent = Consumer::Torrent(TorrentScope::Category(1));
    let mut config = runtime.configuration.read().unwrap().clone();
    config.profiles.insert(1, proxy());
    config.profiles.insert(2, ProxyProfile { id: 2, ..proxy() });
    config.pools.insert(
        7,
        ProxyPool {
            id: 7,
            name: "fixture".into(),
            kind: ProxyKind::Socks5,
            member_ids: vec![1],
            enabled: true,
        },
    );
    config.consumers.insert(torrent);
    config.policies.insert(torrent, pool_policy());
    runtime.apply_configuration(config.clone()).unwrap();
    runtime.route(torrent, 5, timeout).unwrap();
    assert_eq!(running_pool(&runtime).warmings(), 0);

    config.pools.get_mut(&7).unwrap().member_ids = vec![1, 2];
    runtime.apply_configuration(config.clone()).unwrap();
    assert_eq!(running_pool(&runtime).warmings(), 0);

    config.consumers.insert(Consumer::Server(1));
    config.policies.insert(Consumer::Server(1), pool_policy());
    runtime.apply_configuration(config).unwrap();
    server_route(&runtime);
    assert_eq!(running_pool(&runtime).warmings(), 2);
    runtime.shutdown().await;
}

// A tunnel that records when it is brought up, stopped and dialed through.
struct Recorded {
    name: &'static str,
    events: Arc<Mutex<Vec<String>>>,
}
#[async_trait::async_trait]
impl TunnelProvider for Recorded {
    async fn prepare(&self) -> Result<(), weaver_tunnel::TunnelError> {
        self.record("up");
        Ok(())
    }
    async fn retire(&self) {
        self.record("down");
    }
    async fn dial(
        &self,
        _: &str,
        _: u16,
    ) -> Result<Box<dyn weaver_tunnel::TunnelStream>, weaver_tunnel::TunnelError> {
        self.record("dial");
        Err(weaver_tunnel::HopFault::Above("nothing answers".into()).engine())
    }
    fn describe(&self) -> String {
        self.name.into()
    }
}
impl Recorded {
    fn record(&self, what: &str) {
        self.events
            .lock()
            .unwrap()
            .push(format!("{what} {}", self.name));
    }
}

// Two WireGuard profiles, 1 and 2, with the same key pair: one identity on
// the server, saved twice. Each tunnel is a recorder named for its role.
fn same_identity_runtime() -> (Arc<NetworkRuntime>, Configuration, Arc<Mutex<Vec<String>>>) {
    use base64::Engine;
    let key = |byte: u8| base64::engine::general_purpose::STANDARD.encode([byte; 32]);
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    for (id, name) in [(1, "live"), (2, "probe")] {
        let events = events.clone();
        runtime.install_fixture(id, Arc::new(Recorded { name, events }));
    }
    let mut config = runtime.configuration.read().unwrap().clone();
    for id in [1, 2] {
        config.profiles.insert(
            id,
            ProxyProfile {
                id,
                name: format!("wg-{id}"),
                kind: ProxyKind::WireGuard,
                host: "127.0.0.1".into(),
                port: 9,
                tunnel_addresses: vec!["10.0.0.2/32".into()],
                dns_servers: vec![[10, 0, 0, 1].into()],
                peer_public_key: Some(key(2)),
                secrets: ProxySecrets {
                    private_key: Some(key(1)),
                    ..Default::default()
                },
                ..proxy()
            },
        );
    }
    runtime.apply_configuration(config.clone()).unwrap();
    (runtime, config, events)
}

fn probe_target() -> Target {
    Target {
        host: "127.0.0.1".into(),
        port: 9,
        purpose: weaver_tunnel::pipe::Purpose::Probe,
        addresses: Vec::new(),
    }
}

// A live session with the identity, up.
async fn live_session(runtime: &NetworkRuntime, config: &Configuration) -> Arc<dyn Dialer> {
    let bottom = NetworkRuntime::bottom(config, SYSTEM_EGRESS_ID, Duration::from_secs(1)).unwrap();
    let live = runtime
        .hop(
            config,
            1,
            bottom.clone(),
            bottom,
            &[],
            SessionTenant::Torrents,
        )
        .unwrap();
    live.prepare().await.unwrap();
    live
}

fn taken(events: &Mutex<Vec<String>>) -> Vec<String> {
    std::mem::take(&mut *events.lock().unwrap())
}

// The test button's probe of a profile whose identity a live session holds
// asks through that session's tunnel: it brings up no tunnel of its own,
// and the live session stays up and stays the runtime's.
#[tokio::test]
async fn a_test_button_probe_asks_through_the_live_session_with_its_identity() {
    let (runtime, config, events) = same_identity_runtime();
    let live = live_session(&runtime, &config).await;
    assert_eq!(taken(&events), ["up live"]);

    let route = Route {
        legs: vec![RouteLeg {
            egress_id: SYSTEM_EGRESS_ID,
            weight: 100,
            path: LegPath::Direct,
        }],
        failover: Failover::default(),
    };
    let tests = runtime
        .test_via(
            &route,
            SYSTEM_DNS_PROFILE_ID,
            TestSubject::Proxy(2),
            Some(("127.0.0.1".into(), 9)),
        )
        .await
        .unwrap();
    assert_eq!(tests.len(), 1);
    let events = taken(&events);
    assert!(events.contains(&"dial live".to_owned()), "{events:?}");
    for never in ["up probe", "dial probe", "down live"] {
        assert!(!events.contains(&never.to_owned()), "{events:?}");
    }
    let sessions = runtime
        .sessions
        .lock()
        .unwrap()
        .values()
        .cloned()
        .collect::<Vec<_>>();
    assert!(sessions.len() == 1 && Arc::ptr_eq(&sessions[0], &live));
    runtime.shutdown().await;
}

// A drafted route's probe through a profile whose identity a live session
// holds dials through that session, and leaves it up.
#[tokio::test]
async fn a_draft_route_probe_asks_through_the_live_session_with_its_identity() {
    let (runtime, config, events) = same_identity_runtime();
    let live = live_session(&runtime, &config).await;
    assert_eq!(taken(&events), ["up live"]);

    let draft = runtime
        .draft_route(
            Consumer::Rss(1),
            RoutingPolicy {
                legs: vec![RouteLeg {
                    egress_id: SYSTEM_EGRESS_ID,
                    weight: 100,
                    path: LegPath::Ladder {
                        rungs: vec![Rung::Proxy { id: 2 }],
                        direct_fallback: false,
                    },
                }],
                ..Default::default()
            },
            Duration::from_secs(1),
        )
        .unwrap();
    assert!(
        draft
            .leg_stage(0)
            .unwrap()
            .dial(&probe_target())
            .await
            .is_err()
    );
    drop(draft);
    let events = taken(&events);
    assert!(events.contains(&"dial live".to_owned()), "{events:?}");
    for never in ["up probe", "dial probe", "down live"] {
        assert!(!events.contains(&never.to_owned()), "{events:?}");
    }
    let sessions = runtime
        .sessions
        .lock()
        .unwrap()
        .values()
        .cloned()
        .collect::<Vec<_>>();
    assert!(sessions.len() == 1 && Arc::ptr_eq(&sessions[0], &live));
    runtime.shutdown().await;
}

// A probe of a profile whose identity no session holds brings up its own
// tunnel, as before.
#[tokio::test]
async fn a_probe_with_no_live_session_dials_through_its_own_tunnel() {
    let (runtime, _, events) = same_identity_runtime();
    let draft = runtime
        .draft_route(
            Consumer::Rss(1),
            RoutingPolicy {
                legs: vec![RouteLeg {
                    egress_id: SYSTEM_EGRESS_ID,
                    weight: 100,
                    path: LegPath::Ladder {
                        rungs: vec![Rung::Proxy { id: 2 }],
                        direct_fallback: false,
                    },
                }],
                ..Default::default()
            },
            Duration::from_secs(1),
        )
        .unwrap();
    assert!(
        draft
            .leg_stage(0)
            .unwrap()
            .dial(&probe_target())
            .await
            .is_err()
    );
    let events = taken(&events);
    assert!(events.contains(&"dial probe".to_owned()), "{events:?}");
    assert!(
        !events.iter().any(|event| event.ends_with(" live")),
        "{events:?}"
    );
    assert!(runtime.sessions.lock().unwrap().is_empty());
    runtime.shutdown().await;
}

// WireGuard proxy 1, its tunnel a recorder; SOCKS5 proxy 3 on loopback; and
// pool 7 of proxy 1. With `active`, server 1 is on with that many
// connections, routed through proxy 1.
fn server_test_runtime(active: Option<u16>) -> (Arc<NetworkRuntime>, Arc<Mutex<Vec<String>>>) {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    runtime.install_fixture(
        1,
        Arc::new(Recorded {
            name: "tunnel",
            events: events.clone(),
        }),
    );
    let mut config = runtime.configuration.read().unwrap().clone();
    config.profiles.insert(1, idle_wireguard_profile(1));
    config.profiles.insert(
        3,
        ProxyProfile {
            host: "127.0.0.1".into(),
            ..proxy_with_id(3)
        },
    );
    config.pools.insert(
        7,
        ProxyPool {
            id: 7,
            name: "wg-pool".into(),
            kind: ProxyKind::WireGuard,
            member_ids: vec![1],
            enabled: true,
        },
    );
    if let Some(connections) = active {
        let server = Consumer::Server(1);
        config.consumers.insert(server);
        config
            .policies
            .insert(server, wireguard_ladder(Rung::Proxy { id: 1 }));
        config.socket_ledger = config.ledger(&HashMap::from([(1, connections)]));
    }
    runtime.apply_configuration(config).unwrap();
    (runtime, events)
}

// A connection test of `server` over a draft of `rung`, as saving or
// testing the server runs it. It returns the route's error, since the
// recorded tunnel answers nothing.
async fn server_test(runtime: &NetworkRuntime, server: u32, rung: Rung) -> Arc<DialError> {
    let draft = runtime
        .draft_route(
            Consumer::Server(server),
            wireguard_ladder(rung),
            Duration::from_secs(1),
        )
        .unwrap();
    let dialer = draft.nntp_dialer_for_leg(0, server).unwrap();
    let config = weaver_nntp::ServerConfig {
        host: "127.0.0.1".into(),
        port: 119,
        ..weaver_nntp::ServerConfig::new(dialer.clone())
    };
    match dialer.dial(&config).await {
        Err(weaver_nntp::NntpError::Route(error)) => error,
        Err(other) => panic!("not a route error: {other}"),
        Ok(_) => panic!("the recorded tunnel answers nothing"),
    }
}

// A server not on yet counts no connection on any tunnel, so a tunnel its
// route reaches gives usenet nothing for it. Its connection test, the one
// saving it on runs, still reaches the tunnel over a proxy, a pool of it,
// and a chain with a SOCKS5 proxy above it.
#[tokio::test]
async fn a_server_not_on_yet_tests_through_a_tunnel_that_counts_none_of_its_connections() {
    for rung in [
        Rung::Proxy { id: 1 },
        Rung::Pool { id: 7 },
        Rung::Chain { ids: vec![1, 3] },
    ] {
        let (runtime, events) = server_test_runtime(None);
        let error = server_test(&runtime, 1, rung.clone()).await;
        assert!(
            !matches!(*error, DialError::AtCapacity(_)),
            "{rung:?}: {error}"
        );
        let events = taken(&events);
        assert!(
            events.contains(&"dial tunnel".to_owned()),
            "{rung:?}: {events:?}"
        );
        runtime.shutdown().await;
    }
}

// The servers already on may hold every usenet socket of the tunnel. A new
// server's test takes the room the tunnel keeps for probes instead, and
// never a usenet socket. With that room full too it waits like any probe:
// the test never takes a socket past the tunnel's shares, and the shares
// never add up past its cap.
#[tokio::test]
async fn a_server_test_takes_probe_room_beside_servers_holding_all_of_usenet() {
    use weaver_tunnel::pipe::SocketClass;
    let (runtime, events) = server_test_runtime(Some(20));
    runtime
        .route(Consumer::Server(1), 20, Duration::from_secs(1))
        .unwrap();
    let sockets = {
        let map = runtime.session_sockets.lock().unwrap();
        assert_eq!(map.len(), 1);
        map.values().next().unwrap().1.clone()
    };
    let stream = weaver_tunnel::pipe::stream_bytes(None);
    let take_all = |class| {
        std::iter::from_fn(|| sockets.take(class, stream).ok().flatten()).collect::<Vec<_>>()
    };
    let usenet = take_all(SocketClass::Nntp);
    assert!(!usenet.is_empty());

    let error = server_test(&runtime, 2, Rung::Proxy { id: 1 }).await;
    assert!(!matches!(*error, DialError::AtCapacity(_)), "{error}");
    assert!(taken(&events).contains(&"dial tunnel".to_owned()));
    assert_eq!(
        sockets.held(SocketClass::Nntp),
        usenet.len() as u64 * stream
    );

    let probes = take_all(SocketClass::Reserve);
    assert_eq!(
        probes.len() as u64,
        sockets.budget().unwrap().reserve / stream
    );
    let error = server_test(&runtime, 2, Rung::Proxy { id: 1 }).await;
    assert!(matches!(*error, DialError::AtCapacity(_)), "{error}");
    assert!(!taken(&events).contains(&"dial tunnel".to_owned()));
    drop((usenet, probes));
    runtime.shutdown().await;
}

// A DNS server list whose stored servers cannot be read answers nothing:
// each leg of a route on a profile that asks it says why, and nothing the
// route dials by name is resolved, by the host or anyone else. A read of
// the list itself gives it no servers, so the fault is not hidden.
#[tokio::test]
async fn a_list_whose_stored_servers_cannot_be_read_resolves_nothing_and_says_why() {
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let db = Database::open_in_memory().unwrap();
    let list = db
        .save_dns_server_list(
            DnsServerList {
                id: 0,
                name: "Listed".into(),
                servers: vec![ListedServer {
                    address: "192.0.2.53:53".parse().unwrap(),
                    wire: ListedWire::Plain,
                }],
            },
            true,
        )
        .unwrap();
    let profile = db
        .save_dns_profile(
            DnsProfile {
                kind: crate::proxies::DnsProfileKind::Route,
                id: 0,
                name: "Listed".into(),
                who: DnsWho::Weaver,
                transit: Some(DnsTransit::Egress),
                trust: DnsTrust::AsSent,
                server_list_id: Some(list.id),
                system_fallback: false,
            },
            true,
        )
        .unwrap();
    let consumer = Consumer::Outbound;
    db.save_proxy_routing_policy(
        consumer,
        &RoutingPolicy {
            legs: vec![RouteLeg {
                egress_id: SYSTEM_EGRESS_ID,
                weight: 100,
                path: LegPath::Direct,
            }],
            dns_profile_id: Some(profile.id),
            ..Default::default()
        },
    )
    .unwrap();
    let store = db.datastore();
    let id = list.id;
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&store, WriteLabel::Test, |tx| {
            Box::pin(async move {
                tx.execute(
                    "UPDATE dns_server_lists SET servers = {} WHERE id = {}",
                    &[SqlArg::Text("{\"v\":1".into()), SqlArg::I64(i64::from(id))],
                )
                .await?;
                Ok(())
            })
        })
        .await
    })
    .unwrap();

    assert!(db.list_dns_server_lists().unwrap()[0].servers.is_empty());
    let runtime = NetworkRuntime::new(db, tokio::runtime::Handle::current()).unwrap();
    {
        let config = runtime.configuration.read().unwrap();
        let warning = config.warnings.get(&(consumer, 0)).unwrap();
        assert!(
            warning.to_string().contains(&format!(
                "the stored servers of DNS server list {id} cannot be read ("
            )),
            "{warning}"
        );
    }
    let route = runtime.route(consumer, 1, Duration::from_secs(1)).unwrap();
    let stage = first_stage(&route);
    let dialed = stage
        .dial(&Target {
            host: "localhost".into(),
            port: 9,
            purpose: Purpose::Probe,
            addresses: Vec::new(),
        })
        .await;
    let error = match dialed {
        Ok(_) => panic!("a name was resolved on a list that cannot be read"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains("cannot be read"), "{error}");
    runtime.shutdown().await;
}

// A WireGuard proxy whose endpoint is a name, never dialled here.
fn named_wireguard(id: u32) -> ProxyProfile {
    ProxyProfile {
        host: "vpn.example".into(),
        ..idle_wireguard_profile(id)
    }
}

// `config` with profile `LISTED` stored: Weaver asks one listed server from
// the egress.
const LISTED: u32 = 2;
fn store_listed_dns(config: &mut Configuration) {
    let mut dns = (*config.dns).clone();
    dns.lists.insert(
        4,
        crate::proxies::DnsServerList {
            id: 4,
            name: "Listed".into(),
            servers: vec![crate::proxies::ListedServer {
                address: "192.0.2.53:53".parse().unwrap(),
                wire: crate::proxies::ListedWire::Plain,
            }],
        },
    );
    dns.profiles.insert(
        LISTED,
        crate::proxies::DnsProfile {
            kind: crate::proxies::DnsProfileKind::Route,
            id: LISTED,
            name: "Listed".into(),
            who: crate::proxies::DnsWho::Weaver,
            transit: Some(crate::proxies::DnsTransit::Egress),
            trust: crate::proxies::DnsTrust::AsSent,
            server_list_id: Some(4),
            system_fallback: false,
        },
    );
    config.dns = Arc::new(dns);
}

// `config` with profile `NAME` stored: a proxy name profile on which Weaver
// asks one listed server, apart from `LISTED`'s, from the egress.
const NAME: u32 = 3;
fn store_name_dns(config: &mut Configuration) {
    let mut dns = (*config.dns).clone();
    dns.lists.insert(
        5,
        crate::proxies::DnsServerList {
            id: 5,
            name: "Proxy address".into(),
            servers: vec![crate::proxies::ListedServer {
                address: "192.0.2.99:53".parse().unwrap(),
                wire: crate::proxies::ListedWire::Plain,
            }],
        },
    );
    dns.profiles.insert(
        NAME,
        crate::proxies::DnsProfile {
            kind: crate::proxies::DnsProfileKind::ProxyName,
            id: NAME,
            name: "Proxy address".into(),
            who: crate::proxies::DnsWho::Weaver,
            transit: Some(crate::proxies::DnsTransit::Egress),
            trust: crate::proxies::DnsTrust::AsSent,
            server_list_id: Some(5),
            system_fallback: false,
        },
    );
    config.dns = Arc::new(dns);
}

// The servers a names slot's Weaver choice asks, or None for any other.
fn listed_servers(slot: &NamesSlot) -> Option<Vec<std::net::SocketAddr>> {
    match slot.get()?.choice() {
        weaver_tunnel::pipe::DnsChoice::Weaver { servers, .. } => {
            Some(servers.iter().map(|server| server.address).collect())
        }
        _ => None,
    }
}

// The names slot proxy `proxy`'s own address is looked up with.
fn proxy_name_slots(runtime: &NetworkRuntime, proxy: u32) -> Vec<Arc<NamesSlot>> {
    runtime
        .route_names
        .lock()
        .unwrap()
        .slots
        .iter()
        .filter(|((owner, _), _)| *owner == NamesOwner::Proxy(proxy))
        .map(|(_, slot)| slot.clone())
        .collect()
}

// Two routes on different route profiles through one WireGuard proxy whose
// endpoint is a name ride one session, and the endpoint is looked up by the
// proxy's own name profile, not by either route's.
#[tokio::test]
async fn routes_on_different_profiles_share_a_session_named_by_the_proxys_profile() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut config = runtime.configuration.read().unwrap().clone();
    config.profiles.insert(
        1,
        ProxyProfile {
            dns_profile_id: NAME,
            ..named_wireguard(1)
        },
    );
    store_listed_dns(&mut config);
    store_name_dns(&mut config);
    let mut listed = wireguard_ladder(Rung::Proxy { id: 1 });
    listed.dns_profile_id = Some(LISTED);
    for (server, policy) in [(1, wireguard_ladder(Rung::Proxy { id: 1 })), (2, listed)] {
        config.consumers.insert(Consumer::Server(server));
        config.policies.insert(Consumer::Server(server), policy);
    }
    runtime.apply_configuration(config).unwrap();
    for server in [1, 2] {
        runtime
            .route(Consumer::Server(server), 5, Duration::from_secs(1))
            .unwrap();
    }
    assert_eq!(runtime.sessions.lock().unwrap().len(), 1);
    let slots = proxy_name_slots(&runtime, 1);
    assert_eq!(slots.len(), 1);
    assert_eq!(
        listed_servers(&slots[0]),
        Some(vec!["192.0.2.99:53".parse().unwrap()])
    );
    runtime.shutdown().await;
}

// A proxy pointed from System at a proxy name profile keeps its session and
// every leg on it: only the slot its address is looked up with is swapped,
// so its next endpoint lookup asks the listed servers, not the host.
#[tokio::test]
async fn a_proxy_moved_to_a_name_profile_keeps_its_session_and_stops_asking_the_host() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut config = runtime.configuration.read().unwrap().clone();
    config.profiles.insert(1, named_wireguard(1));
    store_name_dns(&mut config);
    config.consumers.insert(Consumer::Server(1));
    config
        .policies
        .insert(Consumer::Server(1), wireguard_ladder(Rung::Proxy { id: 1 }));
    runtime.apply_configuration(config.clone()).unwrap();
    let route = server_route(&runtime);
    let stage = first_stage(&route);
    let session = runtime
        .sessions
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    let slot = proxy_name_slots(&runtime, 1).pop().unwrap();
    assert_eq!(
        *slot.get().unwrap().choice(),
        weaver_tunnel::pipe::DnsChoice::System
    );

    config.profiles.get_mut(&1).unwrap().dns_profile_id = NAME;
    runtime.apply_configuration(config).unwrap();

    assert!(!stage.is_revoked());
    assert!(Arc::ptr_eq(&stage, &first_stage(&server_route(&runtime))));
    let sessions = runtime.sessions.lock().unwrap().clone();
    assert_eq!(sessions.len(), 1);
    assert!(Arc::ptr_eq(&session, sessions.values().next().unwrap()));
    // The same slot, now holding the name profile's servers.
    let held = proxy_name_slots(&runtime, 1);
    assert_eq!(held.len(), 1);
    assert!(Arc::ptr_eq(&slot, &held[0]));
    assert_eq!(
        listed_servers(&slot),
        Some(vec!["192.0.2.99:53".parse().unwrap()])
    );
    runtime.shutdown().await;
}

// Each hop of a chain looks its own address up with its own proxy's name
// profile: the second hop's slot holds its profile, the first's System.
#[tokio::test]
async fn each_hop_of_a_chain_names_its_address_by_its_own_proxy() {
    let runtime = NetworkRuntime::new(
        Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut config = runtime.configuration.read().unwrap().clone();
    config.profiles.insert(1, named_wireguard(1));
    config.profiles.insert(
        2,
        ProxyProfile {
            dns_profile_id: NAME,
            ..named_wireguard(2)
        },
    );
    store_name_dns(&mut config);
    config.consumers.insert(Consumer::Server(1));
    config.policies.insert(
        Consumer::Server(1),
        wireguard_ladder(Rung::Chain { ids: vec![1, 2] }),
    );
    runtime.apply_configuration(config).unwrap();
    runtime
        .route(Consumer::Server(1), 5, Duration::from_secs(1))
        .unwrap();
    let first = proxy_name_slots(&runtime, 1);
    assert_eq!(first.len(), 1);
    assert_eq!(
        *first[0].get().unwrap().choice(),
        weaver_tunnel::pipe::DnsChoice::System
    );
    let second = proxy_name_slots(&runtime, 2);
    assert_eq!(second.len(), 1);
    assert_eq!(
        listed_servers(&second[0]),
        Some(vec!["192.0.2.99:53".parse().unwrap()])
    );
    runtime.shutdown().await;
}

// Two sessions on one path, as an edited WireGuard profile's old session and
// its new one while the old drains, are one tunnel in the figures: their
// bytes and limits summed under the path's labels, never two series of the
// same labels.
#[tokio::test]
async fn two_sessions_on_one_path_are_one_tunnels_bytes() {
    use weaver_tunnel::pipe::{SocketClass, stream_bytes};
    let runtime = NetworkRuntime::new(
        crate::Database::open_in_memory().unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let budget = SocketBudget {
        bytes: WIREGUARD_INSTANCE_BYTES,
        reserve: 4 * stream_bytes(None),
        torrent_kept: 0,
        mtu: 1420,
    };
    let path: SessionPath = (0, vec![1]);
    let mut held = Vec::new();
    for (key, streams) in [(session_key(1), 2), (session_key(2), 3)] {
        let sockets = Arc::new(SessionSockets::new(
            budget,
            Arc::new(super::SplitDivider::InForce),
        ));
        for _ in 0..streams {
            held.push(
                sockets
                    .take(SocketClass::Reserve, stream_bytes(None))
                    .unwrap(),
            );
        }
        let task = GiveBackTask::spawn(
            &tokio::runtime::Handle::current(),
            &sockets,
            path.clone(),
            runtime.give_backs.clone(),
        );
        runtime
            .session_sockets
            .lock()
            .unwrap()
            .insert(key, (path.clone(), sockets, task));
    }
    let sessions: Vec<_> = runtime
        .session_sockets
        .lock()
        .unwrap()
        .values()
        .map(|(_, sockets, _)| (sockets.reserved(), sockets.limit()))
        .collect();
    let (reserved, limit) = sessions.iter().fold((0, 0), |(r, l), &(reserved, limit)| {
        (r + reserved, l + limit)
    });
    assert!(reserved > 0 && limit > 0);
    assert_eq!(runtime.tunnel_bytes(), vec![(path, reserved, limit)]);
    let metrics = super::super::network_metrics::snapshot(&runtime);
    assert_eq!(metrics.tunnels.len(), 1);
    assert_eq!(
        (
            metrics.tunnels[0].reserved_bytes,
            metrics.tunnels[0].limit_bytes
        ),
        (reserved, limit)
    );
    drop(held);
    runtime.shutdown().await;
}
