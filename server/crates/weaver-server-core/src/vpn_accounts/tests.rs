// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The account service against test-only providers registered through the
// same seam the shipped ones use: no shipped provider's code runs, and
// nothing leaves the process.

use super::*;
use crate::persistence::encryption::EncryptionKey;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot;

const KEY: &str = "yAnz5TF+lXXJte14tji3zlMNq+hd2rYUIgJBgB3fBmk=";
const PEER: &str = "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=";
const OTHER_PEER: &str = "FpCyhws9cxwWoV4xELtfJvjJN+zQVRPISllRWgeopVE=";

static CANNED: ProviderDescriptor = ProviderDescriptor {
    id: BuiltinProvider::Mullvad,
    name: "Canned VPN",
    sign_in: SignInKind::None,
    tunnel: TunnelSource::Configuration,
    filters: &[ServerFilterKind::Country, ServerFilterKind::PortForward],
    wireguard: WireGuardDefaults {
        port: 51999,
        tunnel_addresses: &["10.77.0.2/32"],
        dns_servers: &[],
    },
};

static SIGNED: ProviderDescriptor = ProviderDescriptor {
    id: BuiltinProvider::ProtonVpn,
    name: "Signed VPN",
    sign_in: SignInKind::EmailPassword,
    tunnel: TunnelSource::Configuration,
    filters: &[ServerFilterKind::Country],
    wireguard: WireGuardDefaults {
        port: 51820,
        tunnel_addresses: &["10.78.0.2/32"],
        dns_servers: &[],
    },
};

// A provider whose list is whatever the test sets, and whose fetches are
// counted.
struct Canned {
    descriptor: &'static ProviderDescriptor,
    list: Mutex<Result<Vec<ProviderServer>, VpnProviderRefusal>>,
    fetches: AtomicUsize,
    held: Mutex<Option<Held>>,
    signing_in: Mutex<Option<oneshot::Sender<()>>>,
}

// A fetch the test holds: it says it began, waits to be let go, and then
// answers that its session was rejected.
struct Held {
    began: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl Canned {
    fn new(descriptor: &'static ProviderDescriptor, list: Vec<ProviderServer>) -> Arc<Self> {
        Arc::new(Self {
            descriptor,
            list: Mutex::new(Ok(list)),
            fetches: AtomicUsize::new(0),
            held: Mutex::new(None),
            signing_in: Mutex::new(None),
        })
    }
    // Holds the next fetch: the first end fires when it begins, the second
    // lets it go.
    fn hold_next_fetch(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (began, has_begun) = oneshot::channel();
        let (let_go, release) = oneshot::channel();
        *self.held.lock().unwrap() = Some(Held { began, release });
        (has_begun, let_go)
    }
    // Fires when the next sign-in is answered.
    fn next_sign_in(&self) -> oneshot::Receiver<()> {
        let (signing_in, signed_in) = oneshot::channel();
        *self.signing_in.lock().unwrap() = Some(signing_in);
        signed_in
    }
    fn set(&self, list: Result<Vec<ProviderServer>, VpnProviderRefusal>) {
        *self.list.lock().unwrap() = list;
    }
    fn fetches(&self) -> usize {
        self.fetches.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl VpnProvider for Canned {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        self.descriptor
    }

    async fn sign_in(
        &self,
        _http: &dyn ProviderHttp,
        request: SignInRequest,
    ) -> Result<SignInOutcome, VpnProviderRefusal> {
        if self.descriptor.sign_in == SignInKind::None {
            return Err(VpnProviderRefusal::SignInNotSupported);
        }
        let signing_in = self.signing_in.lock().unwrap().take();
        if let Some(signing_in) = signing_in {
            let _ = signing_in.send(());
        }
        match (request.password.as_str(), request.totp.as_deref()) {
            ("right", Some("123456")) => Ok(SignInOutcome::Session(SessionBlob {
                format: SessionFormat::ProtonVpnV1,
                data: serde_json::json!({ "token": "fresh" }),
            })),
            ("right", None) => Ok(SignInOutcome::TotpRequired),
            _ => Err(VpnProviderRefusal::SignInRefused),
        }
    }

    async fn fetch_servers(
        &self,
        _http: &dyn ProviderHttp,
        session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        let held = self.held.lock().unwrap().take();
        if let Some(held) = held {
            let _ = held.began.send(());
            let _ = held.release.await;
            return Err(VpnProviderRefusal::SessionRejected);
        }
        if self.descriptor.sign_in != SignInKind::None && session.is_none() {
            return Err(VpnProviderRefusal::SessionRejected);
        }
        self.list.lock().unwrap().clone()
    }
}

// Nothing may be sent: the test providers answer from memory.
struct NoNetwork;

#[async_trait]
impl ProviderHttp for NoNetwork {
    async fn send(&self, request: ProviderRequest) -> Result<ProviderResponse, VpnProviderRefusal> {
        panic!("a request was sent: {request:?}");
    }
}

#[derive(Default)]
struct Recorded(Mutex<Vec<Vec<u32>>>);

impl ProxiesChanged for Recorded {
    fn proxies_changed(
        &self,
        ids: Vec<u32>,
    ) -> Pin<Box<dyn Future<Output = Result<(), RoutesNotReloaded>> + Send + '_>> {
        self.0.lock().unwrap().push(ids);
        Box::pin(async { Ok(()) })
    }
}

fn server(ip: &str, name: &str) -> ProviderServer {
    ProviderServer {
        entry_ipv4: Some(ip.parse().unwrap()),
        entry_ipv6: None,
        hostname: format!("{}.canned.example", name.to_lowercase()),
        name: name.into(),
        country_code: "SE".into(),
        country: "Sweden".into(),
        region: String::new(),
        city: "Stockholm".into(),
        isp: String::new(),
        public_key: PEER.into(),
        categories: Vec::new(),
        port_forward: true,
        free: false,
        secure_core: false,
        tor: false,
        stream: false,
        owned: false,
        dedicated: false,
    }
}

fn tunnel() -> AccountTunnel {
    AccountTunnel {
        private_key: KEY.into(),
        preshared_key: None,
        tunnel_addresses: Vec::new(),
        dns_servers: Vec::new(),
        mtu: None,
        keepalive_seconds: None,
        natpmp: true,
    }
}

struct Fixture {
    service: VpnAccountsService,
    canned: Arc<Canned>,
    signed: Arc<Canned>,
    changed: Arc<Recorded>,
}

fn fixture() -> Fixture {
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    let proxies = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let canned = Canned::new(
        &CANNED,
        vec![server("192.0.2.1", "A1"), server("192.0.2.2", "A2")],
    );
    let signed = Canned::new(&SIGNED, vec![server("198.51.100.1", "B1")]);
    let changed = Arc::new(Recorded::default());
    let registry = VpnProviderRegistry::new(vec![canned.clone(), signed.clone()]);
    let service =
        VpnAccountsService::new(db, proxies, registry, Arc::new(NoNetwork), changed.clone());
    Fixture {
        service,
        canned,
        signed,
        changed,
    }
}

fn linked(step: SignInStep) -> VpnAccount {
    match step {
        SignInStep::Done(account) => account,
        other => panic!("not linked: {other:?}"),
    }
}

async fn read<T: Send + 'static>(
    service: &VpnAccountsService,
    task: impl FnOnce(&Database) -> T + Send + 'static,
) -> T {
    let db = service.db().clone();
    tokio::task::spawn_blocking(move || task(&db))
        .await
        .unwrap()
}

// Link, list, pick, proxy: the whole path for a provider with no sign-in,
// with nothing but the seam between it and the service.
#[tokio::test(flavor = "multi_thread")]
async fn a_linked_account_lists_servers_that_become_proxies() {
    let f = fixture();
    let account = linked(
        f.service
            .link(BuiltinProvider::Mullvad, "", tunnel(), None)
            .await
            .unwrap(),
    );
    assert_eq!(account.label, "Canned VPN");
    assert_eq!(account.provider, BuiltinProvider::Mullvad);
    assert_eq!(f.canned.fetches(), 1);

    let page = read(&f.service, move |db| {
        db.list_vpn_servers(account.id, &ServerFilter::default(), 50, 0)
            .unwrap()
    })
    .await;
    assert_eq!(page.len(), 2);

    let made = f
        .service
        .create_proxies(account.id, vec![page[1].endpoint(), page[0].endpoint()])
        .await
        .unwrap();
    assert_eq!(
        made.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        vec!["A2", "A1"]
    );
    let a2 = &made[0];
    assert_eq!(a2.host, "192.0.2.2");
    assert_eq!(a2.port, 51999);
    assert_eq!(a2.peer_public_key.as_deref(), Some(PEER));
    assert_eq!(a2.tunnel_addresses, vec!["10.77.0.2/32".to_owned()]);
    assert_eq!(a2.mtu, 1280);
    assert_eq!(a2.keepalive_seconds, Some(25));
    assert_eq!(a2.timeout_seconds, 30);
    assert_eq!(a2.revision, 1);
    assert!(a2.enabled && a2.natpmp);
    assert_eq!(
        f.changed.0.lock().unwrap().clone(),
        vec![vec![made[0].id, made[1].id]]
    );

    // The same server again makes a second proxy under a new name.
    let again = f
        .service
        .create_proxies(account.id, vec![page[0].endpoint()])
        .await
        .unwrap();
    assert_eq!(again[0].name, "A1 (2)");
    let links = read(&f.service, |db| db.vpn_proxy_links(None).unwrap()).await;
    assert_eq!(links.len(), 3);
    assert!(links.iter().all(|link| link.server_name.is_some()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_selection_is_bounded_and_must_be_listed() {
    let f = fixture();
    let account = linked(
        f.service
            .link(BuiltinProvider::Mullvad, "x", tunnel(), None)
            .await
            .unwrap(),
    );
    for endpoints in [
        Vec::new(),
        vec!["192.0.2.1".to_owned(), "192.0.2.1".to_owned()],
        (0..=MAX_VPN_SERVERS_PER_CREATE)
            .map(|n| format!("192.0.2.{n}"))
            .collect(),
    ] {
        assert!(
            f.service
                .create_proxies(account.id, endpoints)
                .await
                .is_err()
        );
    }
    let unlisted = f
        .service
        .create_proxies(account.id, vec!["203.0.113.9".into()])
        .await
        .unwrap_err();
    assert_eq!(
        unlisted.refusal().map(|r| r.code.as_str()),
        Some("VPN_SERVER_NOT_FOUND")
    );
    assert!(
        read(&f.service, |db| db.list_proxy_profiles().unwrap())
            .await
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn linking_checks_the_tunnel_and_the_providers_sign_in() {
    let f = fixture();
    let bad = AccountTunnel {
        private_key: "nope".into(),
        ..tunnel()
    };
    assert!(
        f.service
            .link(BuiltinProvider::Mullvad, "", bad, None)
            .await
            .is_err()
    );
    let unknown = f
        .service
        .link(BuiltinProvider::Ivpn, "", tunnel(), None)
        .await
        .unwrap_err();
    assert_eq!(
        unknown.refusal().map(|r| r.code.as_str()),
        Some("VPN_PROVIDER_UNKNOWN")
    );
    let unasked = f
        .service
        .link(
            BuiltinProvider::Mullvad,
            "",
            tunnel(),
            Some(SignInRequest::default()),
        )
        .await
        .unwrap_err();
    assert_eq!(
        unasked.refusal().map(|r| r.code.as_str()),
        Some("VPN_SIGN_IN_NOT_SUPPORTED")
    );
    let missing = f
        .service
        .link(BuiltinProvider::ProtonVpn, "", tunnel(), None)
        .await
        .unwrap_err();
    assert_eq!(
        missing.refusal().map(|r| r.code.as_str()),
        Some("VPN_SIGN_IN_CREDENTIALS_MISSING")
    );
    let long = "x".repeat(MAX_VPN_ACCOUNT_LABEL + 1);
    assert!(
        f.service
            .link(BuiltinProvider::Mullvad, &long, tunnel(), None)
            .await
            .is_err()
    );
    // A list that cannot be read keeps nothing.
    f.canned.set(Err(VpnProviderRefusal::Unreachable {
        host: "vpn-api.example.test".into(),
    }));
    assert!(
        f.service
            .link(BuiltinProvider::Mullvad, "", tunnel(), None)
            .await
            .is_err()
    );
    assert!(
        read(&f.service, |db| db.list_vpn_accounts().unwrap())
            .await
            .is_empty()
    );
    assert_eq!(f.signed.fetches(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sign_in_asks_for_its_second_factor_then_links() {
    let f = fixture();
    let request = |totp: Option<&str>| SignInRequest {
        username: "a@example.com".into(),
        password: "right".into(),
        totp: totp.map(Into::into),
        verification: None,
    };
    let step = f
        .service
        .link(
            BuiltinProvider::ProtonVpn,
            "",
            tunnel(),
            Some(request(None)),
        )
        .await
        .unwrap();
    assert_eq!(step, SignInStep::TotpRequired);
    assert!(
        read(&f.service, |db| db.list_vpn_accounts().unwrap())
            .await
            .is_empty()
    );
    let account = linked(
        f.service
            .link(
                BuiltinProvider::ProtonVpn,
                "",
                tunnel(),
                Some(request(Some("123456"))),
            )
            .await
            .unwrap(),
    );
    let session = read(&f.service, move |db| {
        db.vpn_account_session(account.id).unwrap()
    })
    .await;
    let signed = session.expect("the sign-in's session is stored");
    assert_eq!(signed.format, SessionFormat::ProtonVpnV1);
    assert_eq!(signed.data, serde_json::json!({ "token": "fresh" }));
}

// A refresh that finds the same list writes nothing; one where a server
// moved updates its proxy with a new revision; one where a server left
// flags its proxy and keeps it.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_follows_moved_servers_and_keeps_vanished_ones() {
    let f = fixture();
    let account = linked(
        f.service
            .link(BuiltinProvider::Mullvad, "", tunnel(), None)
            .await
            .unwrap(),
    );
    let made = f
        .service
        .create_proxies(account.id, vec!["192.0.2.1".into(), "192.0.2.2".into()])
        .await
        .unwrap();
    f.changed.0.lock().unwrap().clear();

    let writes = f.service.db().writes_taken();
    let same = f.service.refresh(account.id).await.unwrap();
    assert!(!same.changed);
    assert!(same.updated_proxies.is_empty());
    assert_eq!(f.service.db().writes_taken(), writes);
    assert!(f.changed.0.lock().unwrap().is_empty());

    // A1 moved address (found by its hostname) and A2 changed key.
    let mut moved = server("192.0.2.11", "A1");
    moved.port_forward = false;
    let mut rekeyed = server("192.0.2.2", "A2");
    rekeyed.public_key = OTHER_PEER.into();
    f.canned.set(Ok(vec![moved, rekeyed]));
    let report = f.service.refresh(account.id).await.unwrap();
    assert!(report.changed);
    assert_eq!(report.updated_proxies, vec![made[0].id, made[1].id]);
    let proxies = read(&f.service, |db| db.list_proxy_profiles().unwrap()).await;
    let a1 = proxies.iter().find(|p| p.id == made[0].id).unwrap();
    assert_eq!(a1.host, "192.0.2.11");
    assert_eq!(a1.revision, made[0].revision + 1);
    let a2 = proxies.iter().find(|p| p.id == made[1].id).unwrap();
    assert_eq!(a2.peer_public_key.as_deref(), Some(OTHER_PEER));
    assert_eq!(a2.revision, made[1].revision + 1);
    assert_eq!(
        f.changed.0.lock().unwrap().clone(),
        vec![vec![made[0].id, made[1].id]]
    );

    // A2 is gone: its proxy stays, flagged by the read; nothing is written
    // to it.
    f.canned.set(Ok(vec![server("192.0.2.11", "A1")]));
    f.service.refresh(account.id).await.unwrap();
    let links = read(&f.service, |db| db.vpn_proxy_links(None).unwrap()).await;
    let a2_link = links
        .iter()
        .find(|link| link.proxy_id == made[1].id)
        .unwrap();
    assert_eq!(a2_link.server_name, None);
    let after = read(&f.service, |db| db.list_proxy_profiles().unwrap()).await;
    assert_eq!(after.len(), 2);
    assert_eq!(
        after.iter().find(|p| p.id == made[1].id).unwrap().revision,
        a2.revision
    );
}

// A rejected session makes the account "needs sign-in": its list stops
// refreshing and its proxies are left as they are, until it signs in again.
#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_session_needs_signing_in_again() {
    let f = fixture();
    let request = SignInRequest {
        username: "a@example.com".into(),
        password: "right".into(),
        totp: Some("123456".into()),
        verification: None,
    };
    let account = linked(
        f.service
            .link(
                BuiltinProvider::ProtonVpn,
                "",
                tunnel(),
                Some(request.clone()),
            )
            .await
            .unwrap(),
    );
    let made = f
        .service
        .create_proxies(account.id, vec!["198.51.100.1".into()])
        .await
        .unwrap();
    f.signed.set(Err(VpnProviderRefusal::SessionRejected));
    let rejected = f.service.refresh(account.id).await.unwrap_err();
    assert_eq!(
        rejected.refusal().map(|r| r.code.as_str()),
        Some("VPN_SESSION_REJECTED")
    );
    let state = read(&f.service, move |db| {
        db.vpn_account(account.id).unwrap().unwrap().state
    })
    .await;
    assert_eq!(state, VpnAccountState::NeedsSignIn);
    let fetches = f.signed.fetches();
    let blocked = f.service.refresh(account.id).await.unwrap_err();
    assert_eq!(
        blocked.refusal().map(|r| r.code.as_str()),
        Some("VPN_ACCOUNT_NEEDS_SIGN_IN")
    );
    assert_eq!(f.signed.fetches(), fetches);
    // The daily refresh passes it by.
    assert_eq!(f.service.refresh_due().await, None);
    assert_eq!(f.signed.fetches(), fetches);
    let proxies = read(&f.service, |db| db.list_proxy_profiles().unwrap()).await;
    assert_eq!(proxies.len(), 1);
    assert_eq!(proxies[0].revision, made[0].revision);
    assert_eq!(proxies[0].host, made[0].host);

    f.signed.set(Ok(vec![server("198.51.100.1", "B1")]));
    let again = linked(f.service.sign_in_again(account.id, request).await.unwrap());
    assert_eq!(again.state, VpnAccountState::Linked);
}

// A refresh still out on the old session when the account signs in again
// may be rejected; the account that just signed in stays linked.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_on_the_old_session_does_not_undo_a_new_sign_in() {
    let f = fixture();
    let request = SignInRequest {
        username: "a@example.com".into(),
        password: "right".into(),
        totp: Some("123456".into()),
        verification: None,
    };
    let account = linked(
        f.service
            .link(
                BuiltinProvider::ProtonVpn,
                "",
                tunnel(),
                Some(request.clone()),
            )
            .await
            .unwrap(),
    );
    let (has_begun, let_go) = f.signed.hold_next_fetch();
    let service = f.service.clone();
    let refresh = tokio::spawn(async move { service.refresh(account.id).await });
    has_begun.await.unwrap();
    let signed_in = f.signed.next_sign_in();
    let service = f.service.clone();
    let again = tokio::spawn(async move { service.sign_in_again(account.id, request).await });
    signed_in.await.unwrap();
    let_go.send(()).unwrap();

    let rejected = refresh.await.unwrap().unwrap_err();
    assert_eq!(
        rejected.refusal().map(|r| r.code.as_str()),
        Some("VPN_SESSION_REJECTED")
    );
    let again = linked(again.await.unwrap().unwrap());
    assert_eq!(again.state, VpnAccountState::Linked);
    let state = read(&f.service, move |db| {
        db.vpn_account(account.id).unwrap().unwrap().state
    })
    .await;
    assert_eq!(state, VpnAccountState::Linked);
}

// With no linked account the daily refresh contacts nothing and has
// nothing due; an account linked in this run waits its full day.
#[tokio::test(flavor = "multi_thread")]
async fn the_daily_refresh_contacts_nothing_without_an_account() {
    let f = fixture();
    assert_eq!(f.service.refresh_due().await, None);
    assert_eq!(f.canned.fetches(), 0);
    // Taken before the link stamps its check time, so the day counts from
    // no earlier than this.
    let before = tokio::time::Instant::now();
    let account = linked(
        f.service
            .link(BuiltinProvider::Mullvad, "", tunnel(), None)
            .await
            .unwrap(),
    );
    let next = f.service.refresh_due().await.expect("an account is linked");
    assert!(next >= before + REFRESH_INTERVAL);
    assert_eq!(f.canned.fetches(), 1);
    f.service.unlink(account.id).await.unwrap();
    assert_eq!(f.service.refresh_due().await, None);
}

// The day is counted on the clock: once it passes, the account is read
// again.
#[tokio::test(start_paused = true)]
async fn a_linked_account_is_read_again_after_a_day() {
    let f = fixture();
    linked(
        f.service
            .link(BuiltinProvider::Mullvad, "", tunnel(), None)
            .await
            .unwrap(),
    );
    assert_eq!(f.canned.fetches(), 1);
    tokio::time::advance(REFRESH_INTERVAL + Duration::from_secs(1)).await;
    f.service.refresh_due().await;
    assert_eq!(f.canned.fetches(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn unlinking_keeps_the_proxies() {
    let f = fixture();
    let account = linked(
        f.service
            .link(BuiltinProvider::Mullvad, "", tunnel(), None)
            .await
            .unwrap(),
    );
    f.service
        .create_proxies(account.id, vec!["192.0.2.1".into()])
        .await
        .unwrap();
    f.service.unlink(account.id).await.unwrap();
    assert_eq!(
        read(&f.service, |db| db.list_proxy_profiles().unwrap())
            .await
            .len(),
        1
    );
    assert!(
        read(&f.service, |db| db.vpn_proxy_links(None).unwrap())
            .await
            .is_empty()
    );
    let gone = f.service.refresh(account.id).await.unwrap_err();
    assert_eq!(
        gone.refusal().map(|r| r.code.as_str()),
        Some("VPN_ACCOUNT_NOT_FOUND")
    );
}

// An account linked after another was unlinked takes a new id, so work
// still under way for the one that went cannot land on it.
#[tokio::test(flavor = "multi_thread")]
async fn an_unlinked_accounts_id_is_not_given_again() {
    let f = fixture();
    let first = linked(
        f.service
            .link(BuiltinProvider::Mullvad, "", tunnel(), None)
            .await
            .unwrap(),
    );
    f.service.unlink(first.id).await.unwrap();
    let second = linked(
        f.service
            .link(BuiltinProvider::Mullvad, "", tunnel(), None)
            .await
            .unwrap(),
    );
    assert!(second.id > first.id, "{} then {}", first.id, second.id);
    let gone = f.service.refresh(first.id).await.unwrap_err();
    assert_eq!(
        gone.refusal().map(|r| r.code.as_str()),
        Some("VPN_ACCOUNT_NOT_FOUND")
    );
}

static REGISTERING: ProviderDescriptor = ProviderDescriptor {
    id: BuiltinProvider::Pia,
    name: "Registering VPN",
    sign_in: SignInKind::UsernamePassword,
    tunnel: TunnelSource::Registered,
    filters: &[ServerFilterKind::Country],
    wireguard: WireGuardDefaults {
        port: 1337,
        tunnel_addresses: &[],
        dns_servers: &[],
    },
};

// The `n`th key a test registers: 32 bytes of `n`, in base64.
fn nth_key(n: usize) -> String {
    let [group, tail] = [
        ["AQEB", "AQE="],
        ["AgIC", "AgI="],
        ["AwMD", "AwM="],
        ["BAQE", "BAQ="],
        ["BQUF", "BQU="],
        ["BgYG", "BgY="],
    ][n - 1];
    group.repeat(10) + tail
}

fn region(id: &str) -> ProviderServer {
    ProviderServer {
        entry_ipv4: None,
        hostname: id.into(),
        public_key: String::new(),
        ..server("192.0.2.1", id)
    }
}

// A provider whose servers are given keys: the `n`th registration answers
// with the `n`th key, on a server and an address of its own.
struct Registering {
    regions: Mutex<Vec<ProviderServer>>,
    // What the next session is, once, when one is due.
    renewal: Mutex<Option<Renewal>>,
    // Regions whose servers are down.
    down: Mutex<HashSet<String>>,
    rejecting: std::sync::atomic::AtomicBool,
    registered: AtomicUsize,
    // Tunnels to answer with before the numbered ones.
    tunnels: Mutex<std::collections::VecDeque<RegisteredTunnel>>,
    // Run once, when a key is next asked for.
    on_register: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    // Each call's token and requests.
    asked: Mutex<Vec<(String, Vec<TunnelRequest>)>>,
}

fn token(token: &str) -> SessionBlob {
    SessionBlob {
        format: SessionFormat::PiaV1,
        data: serde_json::json!({ "token": token }),
    }
}

#[async_trait]
impl VpnProvider for Registering {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        &REGISTERING
    }
    async fn sign_in(
        &self,
        _http: &dyn ProviderHttp,
        _request: SignInRequest,
    ) -> Result<SignInOutcome, VpnProviderRefusal> {
        self.rejecting.store(false, Ordering::SeqCst);
        Ok(SignInOutcome::Session(token("signed-in")))
    }
    async fn renew_session(&self, _http: &dyn ProviderHttp, _session: &SessionBlob) -> Renewal {
        let renewal = self.renewal.lock().unwrap().take();
        renewal.unwrap_or(Renewal::Serves)
    }
    async fn fetch_servers(
        &self,
        _http: &dyn ProviderHttp,
        _session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        Ok(self.regions.lock().unwrap().clone())
    }
    async fn register_tunnels(
        &self,
        _http: &dyn ProviderHttp,
        session: Option<&SessionBlob>,
        requests: &[TunnelRequest],
    ) -> Result<Vec<Result<RegisteredTunnel, VpnProviderRefusal>>, VpnProviderRefusal> {
        let token = session.unwrap().data["token"].as_str().unwrap().to_owned();
        self.asked.lock().unwrap().push((token, requests.to_vec()));
        let on_register = self.on_register.lock().unwrap().take();
        if let Some(on_register) = on_register {
            tokio::task::spawn_blocking(on_register).await.unwrap();
        }
        if self.rejecting.load(Ordering::SeqCst) {
            return Err(VpnProviderRefusal::SessionRejected);
        }
        Ok(requests
            .iter()
            .map(|request| {
                if self.down.lock().unwrap().contains(&request.endpoint) {
                    return Err(VpnProviderRefusal::TimedOut {
                        host: "192.0.2.200".into(),
                    });
                }
                let n = self.registered.fetch_add(1, Ordering::SeqCst) + 1;
                if let Some(tunnel) = self.tunnels.lock().unwrap().pop_front() {
                    return Ok(tunnel);
                }
                Ok(RegisteredTunnel {
                    private_key: nth_key((n - 1) % 6 + 1),
                    host: format!("192.0.2.{n}"),
                    port: 1337,
                    peer_public_key: PEER.into(),
                    tunnel_addresses: vec![format!("10.1.0.{n}/32")],
                    dns_servers: vec!["10.0.0.242".parse().unwrap()],
                })
            })
            .collect())
    }
}

struct Registered {
    service: VpnAccountsService,
    provider: Arc<Registering>,
    changed: Arc<Recorded>,
    account: VpnAccount,
}

fn registering() -> Arc<Registering> {
    Arc::new(Registering {
        regions: Mutex::new(vec![region("se"), region("uk")]),
        renewal: Mutex::default(),
        down: Mutex::default(),
        rejecting: Default::default(),
        registered: AtomicUsize::new(0),
        tunnels: Mutex::default(),
        on_register: Mutex::default(),
        asked: Mutex::default(),
    })
}

// A linked account listing the regions "se" and "uk".
async fn registered() -> Registered {
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    let proxies = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let provider = registering();
    let changed = Arc::new(Recorded::default());
    let registry = VpnProviderRegistry::new(vec![provider.clone()]);
    let service =
        VpnAccountsService::new(db, proxies, registry, Arc::new(NoNetwork), changed.clone());
    let account = linked(
        service
            .link(
                BuiltinProvider::Pia,
                "",
                None,
                Some(SignInRequest::default()),
            )
            .await
            .unwrap(),
    );
    Registered {
        service,
        provider,
        changed,
        account,
    }
}

impl Registered {
    async fn create(&self, regions: &[&str]) -> Result<Vec<ProxyProfile>, StateError> {
        let regions = regions.iter().map(|id| (*id).to_owned()).collect();
        self.service.create_proxies(self.account.id, regions).await
    }
    async fn proxies(&self) -> Vec<ProxyProfile> {
        read(&self.service, |db| db.list_proxy_profiles().unwrap()).await
    }
    async fn state(&self) -> VpnAccountState {
        let id = self.account.id;
        read(&self.service, move |db| {
            db.vpn_account(id).unwrap().unwrap().state
        })
        .await
    }
    fn asked(&self) -> usize {
        self.provider.asked.lock().unwrap().len()
    }
}

fn code<T>(result: Result<T, StateError>) -> &'static str {
    let error = result.err().expect("refused");
    error.refusal().expect("a refusal").code.as_str()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_configuration_is_taken_where_it_is_used_and_only_there() {
    let f = fixture();
    assert_eq!(
        code(
            f.service
                .link(BuiltinProvider::Mullvad, "", None, None)
                .await
        ),
        "VPN_CONFIGURATION_MISSING"
    );
    let r = registered().await;
    assert_eq!(
        code(
            r.service
                .link(
                    BuiltinProvider::Pia,
                    "",
                    tunnel(),
                    Some(SignInRequest::default())
                )
                .await
        ),
        "VPN_CONFIGURATION_NOT_TAKEN"
    );
    assert_eq!(
        code(r.service.link(BuiltinProvider::Pia, "", None, None).await),
        "VPN_SIGN_IN_CREDENTIALS_MISSING"
    );
}

// Each proxy holds a key of its own, on the server that took it.
#[tokio::test(flavor = "multi_thread")]
async fn chosen_regions_become_proxies_with_keys_of_their_own() {
    let r = registered().await;
    let made = r.create(&["uk", "se"]).await.unwrap();
    assert_eq!(
        made.iter()
            .map(|proxy| (
                proxy.name.as_str(),
                proxy.host.as_str(),
                proxy.port,
                proxy.tunnel_addresses[0].as_str(),
                proxy.secrets.private_key.clone().unwrap(),
            ))
            .collect::<Vec<_>>(),
        [
            ("uk", "192.0.2.1", 1337, "10.1.0.1/32", nth_key(1)),
            ("se", "192.0.2.2", 1337, "10.1.0.2/32", nth_key(2)),
        ]
    );
    let links = read(&r.service, |db| db.vpn_proxy_links(None).unwrap()).await;
    assert_eq!(
        links
            .iter()
            .map(|link| (link.endpoint.as_str(), link.server_name.as_deref()))
            .collect::<Vec<_>>(),
        [("uk", Some("uk")), ("se", Some("se"))]
    );

    // An unlisted region asks the provider nothing; a region that is down
    // fails the whole choice.
    let asked = r.asked();
    assert_eq!(
        code(r.create(&["se", "nowhere"]).await),
        "VPN_SERVER_NOT_FOUND"
    );
    assert_eq!(r.asked(), asked);
    r.provider.down.lock().unwrap().insert("uk".into());
    assert_eq!(
        code(r.create(&["se", "uk"]).await),
        "VPN_PROVIDER_TIMED_OUT"
    );
    assert_eq!(r.proxies().await.len(), 2);
}

// The server forgot a proxy's key: a refresh gives the proxy a new one, on
// its own server and address, and keeps what the operator set.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_replaces_a_forgotten_key() {
    let r = registered().await;
    let made = r.create(&["se", "uk"]).await.unwrap();
    let mut edited = made[0].clone();
    edited.name = "Renamed".into();
    edited.dns_servers = vec!["10.9.9.9".parse().unwrap()];
    edited.revision += 1;
    let edited = read(&r.service, move |db| {
        db.save_proxy_profile(&edited).unwrap()
    })
    .await;
    r.changed.0.lock().unwrap().clear();

    let report = r.service.refresh(r.account.id).await.unwrap();
    assert_eq!(report.updated_proxies, [made[0].id, made[1].id]);
    let proxies = r.proxies().await;
    let first = &proxies[0];
    assert_eq!(first.secrets.private_key, Some(nth_key(3)));
    assert_eq!(
        (first.host.as_str(), first.tunnel_addresses[0].as_str()),
        ("192.0.2.3", "10.1.0.3/32")
    );
    assert_eq!(first.revision, edited.revision + 1);
    assert_eq!(
        (first.name.as_str(), &first.dns_servers),
        ("Renamed", &edited.dns_servers)
    );
    assert_eq!(
        r.changed.0.lock().unwrap().clone(),
        [vec![made[0].id, made[1].id]]
    );
    // The provider was told where each proxy is, to keep it there.
    let (_, requests) = r.provider.asked.lock().unwrap().last().cloned().unwrap();
    assert_eq!(
        requests[0],
        TunnelRequest {
            endpoint: "se".into(),
            current_host: Some("192.0.2.1".into()),
        }
    );
    // The link follows the region, so the next refresh finds the proxy too.
    let again = r.service.refresh(r.account.id).await.unwrap();
    assert_eq!(again.updated_proxies.len(), 2);
}

// A refresh's keys bring their DNS servers, which replace the ones the last
// keys brought; those the operator chose stay, through every refresh.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_replaces_the_dns_servers_only_where_the_operator_left_them() {
    let r = registered().await;
    let made = r.create(&["se", "uk"]).await.unwrap();
    let own = vec!["10.9.9.9".parse().unwrap()];
    let mut edited = made[0].clone();
    edited.dns_servers.clone_from(&own);
    edited.revision += 1;
    read(&r.service, move |db| {
        db.save_proxy_profile(&edited).unwrap()
    })
    .await;
    for last in [3_u8, 4] {
        let given: Vec<std::net::IpAddr> = vec![[10, 0, 0, last].into()];
        *r.provider.tunnels.lock().unwrap() = [1_u8, 2]
            .map(|n| RegisteredTunnel {
                private_key: nth_key(usize::from(last)),
                host: format!("192.0.2.{last}{n}"),
                port: 1337,
                peer_public_key: PEER.into(),
                tunnel_addresses: vec![format!("10.1.{last}.{n}/32")],
                dns_servers: given.clone(),
            })
            .into();
        r.service.refresh(r.account.id).await.unwrap();
        let proxies = r.proxies().await;
        assert_eq!(proxies[0].dns_servers, own);
        assert_eq!(proxies[1].dns_servers, given);
        for proxy in &proxies {
            assert_eq!(proxy.registered_dns_servers.as_ref(), Some(&given));
        }
    }
}

// One region down and one gone from the list: the others' keys are saved,
// and the refresh says one was not renewed.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_that_cannot_renew_a_key_saves_the_rest_and_says_so() {
    let r = registered().await;
    let made = r.create(&["se", "uk"]).await.unwrap();
    r.provider.down.lock().unwrap().insert("se".into());
    assert_eq!(
        code(r.service.refresh(r.account.id).await),
        "VPN_PROVIDER_TIMED_OUT"
    );
    let proxies = r.proxies().await;
    assert_eq!(proxies[0].secrets, made[0].secrets);
    assert_eq!(proxies[0].revision, made[0].revision);
    assert_eq!(proxies[1].secrets.private_key, Some(nth_key(3)));

    *r.provider.regions.lock().unwrap() = vec![region("uk")];
    let report = r.service.refresh(r.account.id).await.unwrap();
    assert_eq!(report.updated_proxies, [made[1].id]);
    assert_eq!(r.proxies().await[0].secrets, made[0].secrets);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_renewed_session_is_kept_and_a_rejected_one_needs_signing_in() {
    let r = registered().await;
    let made = r.create(&["se"]).await.unwrap();
    *r.provider.renewal.lock().unwrap() = Some(Renewal::Replaced(token("renewed")));
    r.service.refresh(r.account.id).await.unwrap();
    // Kept: the refresh after it uses it too.
    r.service.refresh(r.account.id).await.unwrap();
    let tokens: Vec<String> = r
        .provider
        .asked
        .lock()
        .unwrap()
        .iter()
        .map(|(token, _)| token.clone())
        .collect();
    assert_eq!(tokens, ["signed-in", "renewed", "renewed"]);

    r.provider.rejecting.store(true, Ordering::SeqCst);
    assert_eq!(
        code(r.service.refresh(r.account.id).await),
        "VPN_SESSION_REJECTED"
    );
    assert_eq!(r.state().await, VpnAccountState::NeedsSignIn);
    assert_eq!(code(r.create(&["uk"]).await), "VPN_ACCOUNT_NEEDS_SIGN_IN");
    let before = r.proxies().await;
    assert_eq!(before.len(), 1);

    // Signing in again gives the proxy its new key at once.
    linked(
        r.service
            .sign_in_again(r.account.id, SignInRequest::default())
            .await
            .unwrap(),
    );
    assert_eq!(r.state().await, VpnAccountState::Linked);
    let after = r.proxies().await;
    assert_eq!(after[0].id, made[0].id);
    assert_ne!(after[0].secrets, before[0].secrets);
}

// A renewal that replaced part of the session and was then refused: the
// refusal is told, and what was replaced is kept for the next try.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_renewal_keeps_what_was_replaced() {
    let r = registered().await;
    let id = r.account.id;
    for (refusal, code_told, state) in [
        (
            VpnProviderRefusal::TimedOut {
                host: "192.0.2.200".into(),
            },
            "VPN_PROVIDER_TIMED_OUT",
            VpnAccountState::Linked,
        ),
        (
            VpnProviderRefusal::SessionRejected,
            "VPN_SESSION_REJECTED",
            VpnAccountState::NeedsSignIn,
        ),
    ] {
        *r.provider.renewal.lock().unwrap() = Some(Renewal::Refused {
            replaced: Some(token(code_told)),
            refusal,
        });
        assert_eq!(code(r.service.refresh(id).await), code_told);
        let kept = read(&r.service, move |db| db.vpn_account_session(id).unwrap()).await;
        assert_eq!(kept, Some(token(code_told)));
        assert_eq!(r.state().await, state);
    }
}

// The daily refresh reads the list and renews the session, and gives no proxy
// a key: not one that works, and not one nothing has dialled since it was
// made. The operator's refresh gives both a new one.
#[tokio::test(start_paused = true)]
async fn the_daily_refresh_registers_no_key() {
    let r = registered().await;
    let made = r.create(&["se", "uk"]).await.unwrap();
    r.hop(made[0].id).await.working();
    let asked = r.asked();
    *r.provider.renewal.lock().unwrap() = Some(Renewal::Replaced(token("renewed")));
    *r.provider.regions.lock().unwrap() = vec![region("se"), region("uk"), region("fr")];

    tokio::time::advance(REFRESH_INTERVAL + Duration::from_secs(1)).await;
    r.service.refresh_due().await;
    assert_eq!(r.asked(), asked);
    for (proxy, made) in r.proxies().await.iter().zip(&made) {
        assert_eq!(proxy.secrets, made.secrets);
        assert_eq!(proxy.revision, made.revision);
    }
    let id = r.account.id;
    let (session, listed) = read(&r.service, move |db| {
        (
            db.vpn_account_session(id).unwrap(),
            db.vpn_servers_at(id, &["fr".to_owned()]).unwrap().len(),
        )
    })
    .await;
    assert_eq!(session, Some(token("renewed")));
    assert_eq!(listed, 1);

    let report = r.service.refresh(r.account.id).await.unwrap();
    assert_eq!(report.updated_proxies, [made[0].id, made[1].id]);
}

impl Registered {
    // What a dial through the proxy, as it is saved now, tells of it.
    async fn hop(&self, id: u32) -> Arc<dyn weaver_tunnel::pipe::HopWatcher> {
        let proxies = &self.service.inner.proxies;
        proxies.reload().await.unwrap();
        let profiles = self.proxies().await;
        let revision = profiles
            .iter()
            .find(|proxy| proxy.id == id)
            .unwrap()
            .revision;
        proxies.network.route_health().unwrap().watcher(
            crate::proxies::SYSTEM_EGRESS_ID,
            &[],
            id,
            revision,
        )
    }
}

fn no_handshake() -> weaver_tunnel::fault::ProxyFault {
    weaver_tunnel::fault::ProxyFault::WireGuardNoHandshake {
        seconds: 30,
        public_key: PEER.into(),
    }
}

// A proxy that fails is given a new key at once, and another only after
// waits that double to an hour while none mends it: a day of failing asks a
// bounded number of times. One that worked again starts over.
#[tokio::test(start_paused = true)]
async fn a_failing_proxy_is_given_new_keys_with_growing_waits() {
    let r = registered().await;
    let made = r.create(&["se", "uk"]).await.unwrap();
    let first = made[0].id;
    let created = r.asked();
    let asked = || r.asked() - created;
    let now = tokio::time::Instant::now;

    // Nothing fails, so nothing is asked.
    assert_eq!(r.service.mend_failing().await, None);
    r.hop(first).await.working();
    assert_eq!(r.service.mend_failing().await, None);
    assert_eq!(asked(), 0);

    let start = now();
    for minutes in [5, 10, 20, 40, 60, 60] {
        r.hop(first).await.failing(&no_handshake());
        let before = r.proxies().await;
        let next = r.service.mend_failing().await.unwrap();
        assert_eq!(next, now() + Duration::from_secs(minutes * 60));
        let after = r.proxies().await;
        assert_ne!(after[0].secrets, before[0].secrets);
        assert_eq!(
            after[1].secrets, before[1].secrets,
            "the other proxy is fine"
        );
        // The new key does not mend it either: nothing more is asked until
        // the wait is over.
        r.hop(first).await.failing(&no_handshake());
        let asked_by_now = asked();
        assert_eq!(r.service.mend_failing().await, Some(next));
        assert_eq!(asked(), asked_by_now);
        tokio::time::advance(next - now()).await;
    }
    assert_eq!(asked(), 6);
    let day = Duration::from_secs(24 * 60 * 60);
    while now() - start < day {
        r.hop(first).await.failing(&no_handshake());
        let next = r.service.mend_failing().await.unwrap();
        tokio::time::advance(next - now()).await;
    }
    assert!(asked() <= 28, "{} times in a day", asked());

    // It works on the last key, and fails again later: that is a new fault.
    let hop = r.hop(first).await;
    hop.working();
    assert_eq!(r.service.mend_failing().await, None);
    hop.failing(&no_handshake());
    let next = r.service.mend_failing().await.unwrap();
    assert_eq!(next, now() + MEND_AGAIN_FIRST);
}

// What a WireGuard hop's failure to come up is told as.
fn wireguard_fault(cause: weaver_tunnel::WireGuardCause) -> weaver_tunnel::fault::ProxyFault {
    weaver_tunnel::fault::classify(&wireguard_error(cause), Duration::from_secs(30))
}

fn wireguard_error(cause: weaver_tunnel::WireGuardCause) -> weaver_tunnel::TunnelError {
    weaver_tunnel::TunnelError::WireGuardConnect {
        host: "wg.example".into(),
        port: 51820,
        cause,
    }
}

// A key is registered only for one that went unanswered: a name that does
// not resolve, a refused connection and a fault of the tunnel beneath are
// not mended by another.
#[tokio::test(start_paused = true)]
async fn only_an_unanswered_key_is_replaced() {
    use weaver_tunnel::WireGuardCause;
    let r = registered().await;
    let made = r.create(&["se"]).await.unwrap();
    let id = made[0].id;
    let created = r.asked();
    let no_handshake = || WireGuardCause::NoHandshake {
        seconds: 30,
        public_key: PEER.into(),
    };
    for cause in [
        WireGuardCause::EndpointNoAddress,
        WireGuardCause::Bind(std::io::ErrorKind::ConnectionRefused),
        WireGuardCause::Carrier(Box::new(wireguard_error(no_handshake()))),
    ] {
        let fault = wireguard_fault(cause);
        r.hop(id).await.failing(&fault);
        assert_eq!(r.service.mend_failing().await, None, "{fault:?}");
        assert_eq!(r.asked(), created, "{fault:?}");
    }
    assert_eq!(r.proxies().await[0].secrets, made[0].secrets);

    for (cause, tries) in [
        (WireGuardCause::PeerSilent { seconds: 30 }, 1),
        (no_handshake(), 2),
    ] {
        r.hop(id).await.failing(&wireguard_fault(cause));
        let next = r.service.mend_failing().await.unwrap();
        assert_eq!(r.asked(), created + tries);
        tokio::time::advance(next - tokio::time::Instant::now()).await;
    }
    assert_ne!(r.proxies().await[0].secrets, made[0].secrets);
}

// A provider that cannot be reached is asked no more often, and one that
// rejects the session is not asked again until the account signs in.
#[tokio::test(start_paused = true)]
async fn a_key_that_cannot_be_had_is_asked_for_with_the_same_waits() {
    let r = registered().await;
    let made = r.create(&["se"]).await.unwrap();
    let hop = r.hop(made[0].id).await;
    hop.working();
    hop.failing(&no_handshake());
    r.provider.down.lock().unwrap().insert("se".into());
    for minutes in [5, 10, 20] {
        let next = r.service.mend_failing().await.unwrap();
        assert_eq!(
            next,
            tokio::time::Instant::now() + Duration::from_secs(minutes * 60)
        );
        tokio::time::advance(Duration::from_secs(minutes * 60)).await;
    }
    assert_eq!(r.proxies().await[0].secrets, made[0].secrets);

    r.provider.rejecting.store(true, Ordering::SeqCst);
    r.service.mend_failing().await;
    assert_eq!(r.state().await, VpnAccountState::NeedsSignIn);
    let asked = r.asked();
    tokio::time::advance(REFRESH_INTERVAL).await;
    assert_eq!(r.service.mend_failing().await, None);
    assert_eq!(r.service.refresh_due().await, None);
    assert_eq!(r.asked(), asked);
}

// A proxy that says again and again that it fails asks the database nothing
// more: who gives it its keys is read once, and again when a try is due or a
// link changes. One no account gives keys costs one read as well.
#[tokio::test(start_paused = true)]
async fn a_failing_proxy_is_looked_up_once_until_a_try_is_due() {
    let r = registered().await;
    let made = r.create(&["se"]).await.unwrap();
    r.provider.down.lock().unwrap().insert("se".into());
    let reads = || r.service.inner.registering_reads.load(Ordering::SeqCst);
    assert_eq!(r.service.mend_failing().await, None);
    assert_eq!(reads(), 0);

    let hop = r.hop(made[0].id).await;
    hop.failing(&no_handshake());
    let next = r.service.mend_failing().await.unwrap();
    assert_eq!(reads(), 1);
    for _ in 0..50 {
        hop.failing(&no_handshake());
        assert_eq!(r.service.mend_failing().await, Some(next));
    }
    assert_eq!(reads(), 1);
    tokio::time::advance(next - tokio::time::Instant::now()).await;
    let next = r.service.mend_failing().await.unwrap();
    assert_eq!(reads(), 2);

    // A new link is seen, and so is an account that went.
    r.create(&["uk"]).await.unwrap();
    assert_eq!(r.service.mend_failing().await, Some(next));
    assert_eq!(r.service.mend_failing().await, Some(next));
    assert_eq!(reads(), 3);
    r.service.unlink(r.account.id).await.unwrap();
    for _ in 0..50 {
        hop.failing(&no_handshake());
        assert_eq!(r.service.mend_failing().await, None);
    }
    assert_eq!(reads(), 4);
}

// Reloads the routes as the server does, then says so.
struct Reloading {
    proxies: Arc<ProxyRuntime>,
    reloaded: tokio::sync::mpsc::UnboundedSender<Vec<u32>>,
}

impl ProxiesChanged for Reloading {
    fn proxies_changed(
        &self,
        ids: Vec<u32>,
    ) -> Pin<Box<dyn Future<Output = Result<(), RoutesNotReloaded>> + Send + '_>> {
        Box::pin(async move {
            self.proxies
                .reload()
                .await
                .map_err(RoutesNotReloaded::Routes)?;
            let _ = self.reloaded.send(ids);
            Ok(())
        })
    }
}

async fn fetch(proxies: &ProxyRuntime, url: &str) -> Result<Vec<u8>, String> {
    let options = crate::proxies::FetchOptions {
        label: "TEST",
        timeout: Duration::from_secs(300),
        redirects: 0,
        user_agent: "weaver-test",
        https_only: false,
        allow_private_network: true,
    };
    let response = crate::proxies::routed_fetch(
        proxies,
        crate::proxies::Consumer::Outbound,
        &url.parse().unwrap(),
        &options,
        |request, _, _| request,
    )
    .await
    .map_err(|failure| failure.to_string())?;
    crate::proxies::read_body(response, 1 << 20)
        .await
        .map_err(|error| error.to_string())
}

// The whole path against a real WireGuard peer. The proxy holds a key the
// server does not know, so its tunnel gets no handshake; the route has no
// fallback, so nothing leaves by another way. The failure alone gives the
// proxy a new key, the route works on it, and it still does after a restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_proxy_whose_server_forgot_its_key_recovers_by_itself() {
    use crate::proxies::{Consumer, LegPath, RouteLeg, RoutingPolicy, Rung};
    use weaver_tunnel::test_support::{
        TEST_CLIENT_ADDRESS, TEST_PEER_ADDRESS, TEST_PEER_HTTP_PORT, WireGuardTestPeer,
        WireGuardTestPeerOptions, test_peer_private_key,
    };
    // The server knows the second key registered and not the first.
    let known = weaver_tunnel::parse_key(&weaver_tunnel::public_key_of(&[2; 32])).unwrap();
    let peer = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
        client_public_key: known,
        body: "through the tunnel".into(),
        ..WireGuardTestPeerOptions::default()
    })
    .await;
    let to_peer = |private_key: String| RegisteredTunnel {
        private_key,
        host: "127.0.0.1".into(),
        port: peer.endpoint().port(),
        peer_public_key: weaver_tunnel::public_key_of(&test_peer_private_key()),
        tunnel_addresses: vec![format!("{TEST_CLIENT_ADDRESS}/32")],
        dns_servers: vec![TEST_PEER_ADDRESS.into()],
    };

    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    let proxies = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let provider = registering();
    *provider.tunnels.lock().unwrap() = [to_peer(nth_key(1)), to_peer(nth_key(2))].into();
    let (reloaded, mut reloads) = tokio::sync::mpsc::unbounded_channel();
    let service = VpnAccountsService::new(
        db.clone(),
        proxies.clone(),
        VpnProviderRegistry::new(vec![provider.clone()]),
        Arc::new(NoNetwork),
        Arc::new(Reloading {
            proxies: proxies.clone(),
            reloaded,
        }),
    );
    let account = linked(
        service
            .link(
                BuiltinProvider::Pia,
                "",
                None,
                Some(SignInRequest::default()),
            )
            .await
            .unwrap(),
    );
    let made = service
        .create_proxies(account.id, vec!["se".into()])
        .await
        .unwrap();
    let id = made[0].id;
    assert_eq!(reloads.recv().await, Some(vec![id]));

    // The tunnel that cannot come up gives up soon; the one that can is
    // given all the time it takes.
    let with_timeout = |db: &Database, seconds: u32| {
        let mut proxy = db.list_proxy_profiles().unwrap().remove(0);
        proxy.timeout_seconds = seconds;
        proxy.revision += 1;
        db.save_proxy_profile(&proxy).unwrap();
    };
    let route = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: crate::proxies::SYSTEM_EGRESS_ID,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Proxy { id }],
                direct_fallback: false,
            },
        }],
        ..RoutingPolicy::default()
    };
    let route = read(&service, move |db| {
        with_timeout(db, 1);
        db.save_proxy_routing_policy(Consumer::Outbound, &route)
            .unwrap();
        db.proxy_routing_policy(Consumer::Outbound).unwrap()
    })
    .await;
    assert!(!route.allow_direct);
    proxies.reload().await.unwrap();
    let edited = db.clone();
    *provider.on_register.lock().unwrap() = Some(Box::new(move || with_timeout(&edited, 300)));

    // Reachable from this host and not through the tunnel.
    let outside = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    outside.set_nonblocking(true).unwrap();
    let outside_url = format!("http://{}/", outside.local_addr().unwrap());
    let inside_url = format!("http://{TEST_PEER_ADDRESS}:{TEST_PEER_HTTP_PORT}/");

    let watching = service.start_background_loop();
    fetch(&proxies, &outside_url)
        .await
        .expect_err("the tunnel is down and the route has no fallback");
    assert_eq!(reloads.recv().await, Some(vec![id]));
    assert_eq!(
        String::from_utf8(fetch(&proxies, &inside_url).await.unwrap()).unwrap(),
        "through the tunnel"
    );
    watching.abort();
    assert_eq!(provider.registered.load(Ordering::SeqCst), 2);
    assert_eq!(
        outside.accept().map(drop).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "nothing left outside the tunnel"
    );
    let (kept, links) = read(&service, |db| {
        (
            db.proxy_routing_policy(Consumer::Outbound).unwrap(),
            db.vpn_proxy_links(None).unwrap(),
        )
    })
    .await;
    assert_eq!(kept, route);
    assert_eq!((links[0].proxy_id, links[0].endpoint.as_str()), (id, "se"));

    // A restart reads the renewed key back and asks for no other.
    proxies.stop_all().await;
    let restarted = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    assert_eq!(
        String::from_utf8(fetch(&restarted, &inside_url).await.unwrap()).unwrap(),
        "through the tunnel"
    );
    assert_eq!(provider.registered.load(Ordering::SeqCst), 2);
    restarted.stop_all().await;
}
