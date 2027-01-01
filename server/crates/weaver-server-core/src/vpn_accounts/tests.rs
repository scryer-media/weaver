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
        email: "a@example.com".into(),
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
        email: "a@example.com".into(),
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
        email: "a@example.com".into(),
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
