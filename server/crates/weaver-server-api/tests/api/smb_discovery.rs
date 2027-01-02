// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::future::{Future, pending, ready};
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use graphql_turbo::{Request, Response};
use serde_json::json;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::proxies::{
    Consumer, DiscoveredInterface, InterfaceAddress, InterfaceSnapshot, ProxyRuntime,
};
use weaver_server_core::shares::discovery::{
    DiscoverySocket, FetchRefused, MetadataFetch, MetadataRequest, SEARCH_LISTENS, SearchHost,
    SearchState, ServerSearches, SocketKind, SocketRefused,
};
use weaver_server_core::shares::{ShareError, ShareHost, ShareLister};
use weaver_server_core::speed_test::HandClock;
use weaver_tunnel::pipe::Dialer;

use crate::common::{TestHarness, assert_no_errors, response_data};

const PASSWORD: &str = "correct-horse-battery";
const SEARCH: &str =
    "state outcome dropped servers { id addresses port name workgroup domain via }";

type Answer<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// A server's shares, and what it was asked with.
struct Lister {
    answers: fn() -> Result<Vec<String>, ShareError>,
    asked: Mutex<Vec<ShareHost>>,
}

impl Lister {
    fn new(answers: fn() -> Result<Vec<String>, ShareError>) -> Arc<Self> {
        Arc::new(Self {
            answers,
            asked: Mutex::default(),
        })
    }
}

impl ShareLister for Lister {
    fn list<'a, 'b, 'c>(
        &'a self,
        host: &'b ShareHost,
    ) -> Answer<'c, Result<Vec<String>, ShareError>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        self.asked.lock().unwrap().push(host.clone());
        Box::pin(ready((self.answers)()))
    }
}

async fn list(h: &TestHarness, lister: &Arc<Lister>, input: &str) -> Response {
    let query = format!("mutation {{ smbHostShares(input: {{ {input} }}) {{ outcome shares }} }}");
    let lister: Arc<dyn ShareLister> = Arc::clone(lister) as _;
    let response = h
        .schema
        .execute(Request::new(query).data(CallerScope::Local).data(lister))
        .await;
    assert!(!format!("{response:?}").contains(PASSWORD));
    response
}

fn code(response: &Response) -> String {
    let error = serde_json::to_value(response.errors.first().expect("an error")).unwrap();
    error["extensions"]["code"].as_str().unwrap().to_owned()
}

async fn harness() -> TestHarness {
    let h = TestHarness::new().await;
    h.handle.set_proxy_runtime(
        ProxyRuntime::new(h.db.clone(), tokio::runtime::Handle::current()).unwrap(),
    );
    h
}

#[tokio::test]
async fn an_unsaved_host_is_asked_for_its_shares_on_the_searchs_route() {
    let h = TestHarness::new().await;
    let lister = Lister::new(|| Ok(vec!["tv".into(), "films".into()]));
    let input = format!(
        r#"host: " nas.home ", username: "weaver", domain: "HOME", password: "{PASSWORD}""#
    );
    let response = list(&h, &lister, &input).await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["smbHostShares"],
        json!({ "outcome": "OK", "shares": ["films", "tv"] })
    );
    let asked = lister.asked.lock().unwrap().remove(0);
    assert_eq!(
        asked,
        ShareHost {
            consumer: Consumer::ShareDiscovery,
            host: "nas.home".into(),
            port: 445,
            username: "weaver".into(),
            domain: "HOME".into(),
            password: PASSWORD.into(),
            require_encryption: false,
        }
    );
    assert!(!format!("{asked:?}").contains(PASSWORD));
    // Nothing of it is kept.
    let shares = h.execute("{ smbShares { id } }").await;
    assert_eq!(response_data(&shares)["smbShares"], json!([]));
}

#[tokio::test]
async fn a_saved_shares_server_is_asked_with_its_saved_account_on_its_route() {
    let h = TestHarness::new().await;
    let added = h
        .execute(&format!(
            r#"mutation {{ addSmbShare(input: {{
                name: "Attic", host: "nas.home", port: 1445, share: "media", username: "weaver",
                password: "{PASSWORD}"
            }}) {{ id }} }}"#
        ))
        .await;
    assert_no_errors(&added);
    let id = u32::try_from(response_data(&added)["addSmbShare"]["id"].as_u64().unwrap()).unwrap();
    let lister = Lister::new(|| Err(ShareError::SignInRefused));
    let response = list(&h, &lister, &format!("shareId: {id}")).await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["smbHostShares"],
        json!({ "outcome": "SIGN_IN_REFUSED", "shares": [] })
    );
    let asked = lister.asked.lock().unwrap().remove(0);
    assert_eq!(
        (asked.consumer, asked.host.as_str(), asked.port),
        (Consumer::Share(id), "nas.home", 1445)
    );
    assert_eq!(asked.password, PASSWORD);

    // As are the other ways a server turns the account away.
    type Answers = fn() -> Result<Vec<String>, ShareError>;
    let refusals: [(Answers, &str); 2] = [
        (|| Err(ShareError::SessionRefused), "SESSION_REFUSED"),
        (
            || Err(ShareError::EncryptionRequired),
            "ENCRYPTION_REQUIRED",
        ),
    ];
    for (answers, outcome) in refusals {
        let response = list(&h, &Lister::new(answers), &format!("shareId: {id}")).await;
        assert_no_errors(&response);
        assert_eq!(
            response_data(&response)["smbHostShares"],
            json!({ "outcome": outcome, "shares": [] })
        );
    }

    // The saved password goes to no other server.
    for (input, refused) in [
        (
            format!(r#"shareId: {id}, host: "other.home""#),
            "SMB_SHARE_HOST_AMBIGUOUS",
        ),
        ("shareId: 99".to_owned(), "SMB_SHARE_NOT_FOUND"),
        (
            r#"host: "smb://h", username: "u""#.to_owned(),
            "SMB_SHARE_HOST_INVALID",
        ),
        (
            r#"host: "h", username: " ""#.to_owned(),
            "SMB_SHARE_USERNAME_REQUIRED",
        ),
    ] {
        assert_eq!(code(&list(&h, &lister, &input).await), refused);
    }
    // Nor is a server asked without one, or past required encryption.
    assert_no_errors(
        &h.execute(&format!(
            r#"mutation {{ updateSmbShare(id: {id}, input: {{
                name: "Attic", host: "nas.home", share: "media", username: "weaver",
                requireEncryption: true
            }}) {{ id }} }}"#
        ))
        .await,
    );
    for (input, outcome) in [
        (format!("shareId: {id}"), "ENCRYPTION_UNAVAILABLE"),
        (
            r#"host: "nas.home", username: "weaver""#.to_owned(),
            "SIGN_IN_REFUSED",
        ),
    ] {
        let response = list(&h, &lister, &input).await;
        assert_eq!(
            response_data(&response)["smbHostShares"]["outcome"],
            outcome
        );
    }
    assert!(lister.asked.lock().unwrap().is_empty());
}

#[tokio::test]
async fn finding_servers_and_shares_is_the_administrators_alone() {
    let h = TestHarness::new().await;
    for query in [
        "{ smbServerSearch { state } }",
        "mutation { findSmbServers { state } }",
        r#"mutation { smbHostShares(input: { host: "h", username: "u" }) { outcome } }"#,
    ] {
        for scope in [CallerScope::Read, CallerScope::Control] {
            let response = h.execute_as(query, scope).await;
            assert!(!response.errors.is_empty(), "{query}");
        }
    }
}

#[tokio::test]
async fn the_route_of_the_search_is_listed_and_saved() {
    let h = harness().await;
    let added = h
        .execute(
            r#"mutation { addSmbShare(input: {
                name: "Attic", host: "nas.home", share: "media", username: "weaver"
            }) { id } }"#,
        )
        .await;
    assert_no_errors(&added);
    let id = response_data(&added)["addSmbShare"]["id"].clone();
    let flow = h
        .execute("{ networkFlow { consumers { key id name kind cap } } }")
        .await;
    assert_no_errors(&flow);
    let listed = response_data(&flow)["networkFlow"]["consumers"].clone();
    let listed = listed.as_array().unwrap();
    for consumer in [
        json!({ "key": format!("share:{id}"), "id": id, "name": "Attic", "kind": "SHARE", "cap": 4 }),
        json!({ "key": "share-discovery", "id": 0, "name": "SMB server search",
                "kind": "SHARE_DISCOVERY", "cap": 4 }),
    ] {
        assert!(listed.contains(&consumer), "{listed:?}");
    }

    let proxy = h
        .execute(
            r#"mutation { saveProxyProfile(input: {
                name: "Gateway", kind: SOCKS5, enabled: true, host: "127.0.0.1", port: 1080
            }) { id } }"#,
        )
        .await;
    assert_no_errors(&proxy);
    let proxy = response_data(&proxy)["saveProxyProfile"]["id"].clone();
    for (kind, id, key) in [
        ("SHARE", id.clone(), format!("share:{id}")),
        ("SHARE_DISCOVERY", json!(0), "share-discovery".to_owned()),
    ] {
        let saved = h
            .execute(&format!(
                "mutation {{ saveNetworkRoute(kind: {kind}, id: {id}, input: {{ legs: [{{
                    egressId: 0, weight: 100,
                    path: {{ ladder: {{ rungs: [{{ proxy: {proxy} }}], directFallback: false }} }}
                }}] }}) {{ consumer }} }}"
            ))
            .await;
        assert_no_errors(&saved);
        assert_eq!(response_data(&saved)["saveNetworkRoute"]["consumer"], key);
    }

    // The saved route reaches no server by asking the local network.
    let runtime = h.handle.proxy_runtime().unwrap();
    let searches = ServerSearches::new(Arc::clone(&runtime));
    let started = search(&h, &searches, "mutation { findSmbServers").await;
    assert_eq!(started["findSmbServers"]["state"], "RUNNING");
    searches
        .until(|search| search.state == SearchState::Done)
        .await;
    assert_eq!(
        search(&h, &searches, "{ smbServerSearch").await["smbServerSearch"],
        json!({ "state": "DONE", "outcome": "ROUTE_CANNOT_DISCOVER", "dropped": 0, "servers": [] })
    );
    assert_eq!(runtime.network.search_sockets().count().opened, 0);
    runtime.stop_all().await;
}

async fn search(h: &TestHarness, searches: &ServerSearches, field: &str) -> serde_json::Value {
    let response = h
        .schema
        .execute(
            Request::new(format!("{field} {{ {SEARCH} }} }}"))
                .data(CallerScope::Local)
                .data(searches.clone()),
        )
        .await;
    assert_no_errors(&response);
    response_data(&response)
}

// Hands over one answer, then hears nothing more.
struct AnswersOnce(Option<Vec<u8>>);

impl DiscoverySocket for AnswersOnce {
    fn send_to<'a, 'b, 'c>(
        &'a mut self,
        _: &'b [u8],
        _: SocketAddr,
    ) -> Answer<'c, Result<(), SocketRefused>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        Box::pin(ready(Ok(())))
    }

    fn recv_from<'a, 'b, 'c>(
        &'a mut self,
        buf: &'b mut [u8],
    ) -> Answer<'c, Result<(usize, SocketAddr), SocketRefused>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        let Some(answer) = self.0.take() else {
            return Box::pin(pending());
        };
        buf[..answer.len()].copy_from_slice(&answer);
        let from = SocketAddr::from(([192, 168, 1, 20], 5353));
        Box::pin(ready(Ok((answer.len(), from))))
    }
}

struct Host;

impl SearchHost for Host {
    fn interfaces(&self) -> InterfaceSnapshot {
        InterfaceSnapshot {
            interfaces: vec![DiscoveredInterface {
                name: "lan0".into(),
                index: Some(1),
                up: true,
                addresses: vec![InterfaceAddress {
                    address: [192, 168, 1, 2].into(),
                    prefix: Some(24),
                    deprecated: false,
                    tentative: false,
                }],
            }],
            error: None,
        }
    }

    fn bind(
        &self,
        _: &dyn Dialer,
        kind: SocketKind,
        _: Ipv4Addr,
    ) -> Result<Box<dyn DiscoverySocket>, SocketRefused> {
        Ok(Box::new(AnswersOnce(
            (kind == SocketKind::MdnsV4).then(mdns_answer),
        )))
    }
}

struct NoMetadata;

impl MetadataFetch for NoMetadata {
    fn post<'a, 'b, 'c>(
        &'a self,
        _: &'b MetadataRequest,
    ) -> Answer<'c, Result<Vec<u8>, FetchRefused>>
    where
        'a: 'c,
        'b: 'c,
        Self: 'c,
    {
        Box::pin(ready(Err(FetchRefused::Unreachable)))
    }
}

// "nas" offers SMB on port 445 of 192.168.1.20.
fn mdns_answer() -> Vec<u8> {
    const SERVICE: &[u8] = b"\x04_smb\x04_tcp\x05local\0";
    const INSTANCE: &[u8] = b"\x03nas\x04_smb\x04_tcp\x05local\0";
    const HOST: &[u8] = b"\x03nas\x05local\0";
    let record = |name: &[u8], kind: u8, data: &[u8]| {
        let length = u8::try_from(data.len()).unwrap();
        [name, &[0, kind, 0, 1, 0, 0, 0, 120, 0, length], data].concat()
    };
    [
        vec![0, 0, 0x84, 0, 0, 0, 0, 1, 0, 0, 0, 2],
        record(SERVICE, 12, INSTANCE),
        record(INSTANCE, 33, &[&[0, 0, 0, 0, 1, 189], HOST].concat()),
        record(HOST, 1, &[192, 168, 1, 20]),
    ]
    .concat()
}

#[tokio::test]
async fn a_search_shows_what_it_finds_as_it_runs() {
    let h = harness().await;
    let runtime = h.handle.proxy_runtime().unwrap();
    runtime.network.reload().await.unwrap();
    let clock = HandClock::new();
    let searches = ServerSearches::over(
        Arc::clone(&runtime.network),
        Arc::new(Host),
        Arc::new(NoMetadata),
        clock.clock(),
    );
    let idle = json!({ "state": "IDLE", "outcome": null, "dropped": 0, "servers": [] });
    assert_eq!(
        search(&h, &searches, "{ smbServerSearch").await["smbServerSearch"],
        idle
    );
    search(&h, &searches, "mutation { findSmbServers").await;
    searches.until(|search| search.servers.len() == 1).await;
    let servers = json!([{
        "id": 1, "addresses": ["192.168.1.20"], "port": 445, "name": "nas",
        "workgroup": null, "domain": null, "via": ["MDNS"],
    }]);
    assert_eq!(
        search(&h, &searches, "{ smbServerSearch").await["smbServerSearch"],
        json!({ "state": "RUNNING", "outcome": null, "dropped": 0, "servers": servers })
    );
    clock.advance(SEARCH_LISTENS);
    searches
        .until(|search| search.state == SearchState::Done)
        .await;
    assert_eq!(
        search(&h, &searches, "{ smbServerSearch").await["smbServerSearch"],
        json!({ "state": "DONE", "outcome": "OK", "dropped": 0, "servers": servers })
    );
    runtime.stop_all().await;
}
