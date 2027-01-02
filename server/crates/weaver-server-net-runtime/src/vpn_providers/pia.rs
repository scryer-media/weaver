// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Private Internet Access: a username and password sign-in, the public
// region list, and a WireGuard key registered at a server for each proxy.
// The sign-in is kept as tokens, which are replaced before they run out, so
// a refresh needs no password.
//
// A region's servers come and go from the list, and a server forgets the
// keys it was given, so an account lists regions, and registering a key
// picks one of the region's servers.
//
// PIA forwards ports over an API of its own, not NAT-PMP. Weaver does not
// speak it, so no region is listed as forwarding ports.

use super::{
    BuiltinProvider, PROVIDER_REQUEST_TIMEOUT, PinnedCertificate, ProviderDescriptor, ProviderHttp,
    ProviderMethod, ProviderRequest, ProviderServer, RegisteredTunnel, Renewal, ServerFilterKind,
    SessionBlob, SessionFormat, SignInKind, SignInOutcome, SignInRequest, TunnelRequest,
    TunnelSource, VpnProvider, VpnProviderRefusal, WireGuardDefaults, base_server, bounded,
    country_name, decode_json, expect_ok, fetch_list, is_wireguard_key, parse_off_runtime,
};
use aws_lc_rs::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures::StreamExt as _;
use jiff::SignedDuration;
use serde::Deserialize;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use weaver_server_base::clock::{Clock, SystemClock};
use weaver_server_base::date_text::{parse_rfc3339, unix_millis};

pub static DESCRIPTOR: ProviderDescriptor = ProviderDescriptor {
    id: BuiltinProvider::Pia,
    name: "PIA (Private Internet Access)",
    sign_in: SignInKind::UsernamePassword,
    tunnel: TunnelSource::Registered,
    filters: &[ServerFilterKind::Country, ServerFilterKind::Name],
    wireguard: WireGuardDefaults {
        port: 1337,
        tunnel_addresses: &[],
        dns_servers: &[],
    },
};

const LABEL: &str = "Private Internet Access";
const API: &str = "https://apiv5.privateinternetaccess.com/api/client/v5";
const REGIONS_URL: &str = "https://serverlist.piaservers.net/vpninfo/servers/v6";
// The authority PIA certifies its servers with, as it publishes it.
const AUTHORITY: &[u8] = include_bytes!("pia_ca.crt");
// The key PIA signs its region list with, as its own client holds it.
const REGIONS_KEY: &str = include_str!("pia_regions.pub");
// Where a server takes keys.
const KEY_PORT: u16 = 1337;
// The DNS server inside the tunnel, for an answer that names none.
const DNS: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 242));

// Tokens and key answers are a few hundred bytes.
const ANSWER_BODY_LIMIT: u64 = 64 * 1024;
// The list weighs about 180 KiB.
const REGIONS_BODY_LIMIT: u64 = 8 * 1024 * 1024;
// What may follow the list: an RSA signature in base64, about 350 bytes.
const SIGNATURE_LIMIT: usize = 1024;
// A server that is up answers at once, and another in its region is tried
// when one does not.
const KEY_TIMEOUT: Duration = Duration::from_secs(10);
// The most servers of a region asked to take one key.
const SERVERS_TRIED: usize = 3;
// The most keys being registered at once.
const REGISTERED_AT_ONCE: usize = 8;
// How long the servers read with the list serve a registration.
const REGIONS_TTL: Duration = Duration::from_secs(10 * 60);
// A token is replaced once it has less than this left.
const RENEW_WITHIN: SignedDuration = SignedDuration::from_hours(21 * 24);

type Regions = HashMap<String, Vec<KeyServer>>;

// A server that takes keys, and the name its certificate carries.
#[derive(Debug, Clone, PartialEq, Eq)]
struct KeyServer {
    ip: Ipv4Addr,
    name: String,
}

// Fills a key with the system's random bytes.
type RandomSource = fn(&mut [u8]) -> Result<(), getrandom::Error>;

pub struct Pia {
    // Each region's servers as the list was last read, and when. A failed
    // read is never kept.
    regions: Mutex<Option<(Arc<Regions>, Instant)>>,
    // The key the list must be signed with, as `public_key_der` gives it.
    regions_key: Arc<[u8]>,
    random: RandomSource,
    clock: Arc<dyn Clock>,
}

impl Default for Pia {
    fn default() -> Self {
        Self {
            regions: Mutex::default(),
            // A key that could not be read verifies nothing.
            regions_key: public_key_der(REGIONS_KEY).unwrap_or_default().into(),
            random: getrandom::fill,
            clock: Arc::new(SystemClock),
        }
    }
}

// A token and when it runs out, as PIA wrote it.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Token {
    token: String,
    expires_at: String,
}

impl Token {
    fn data(&self) -> serde_json::Value {
        serde_json::Value::from_iter([
            ("token", self.token.as_str()),
            ("expiresAt", self.expires_at.as_str()),
        ])
    }
    // Whether the token runs out within `span`. One whose date cannot be
    // read does.
    fn runs_out_within(&self, span: SignedDuration, clock: &dyn Clock) -> bool {
        parse_rfc3339(&self.expires_at).map_or(true, |at| {
            i128::from(unix_millis(at).saturating_sub(clock.unix_ms())) < span.as_millis()
        })
    }
}

#[derive(Clone, Deserialize)]
struct Session {
    // Opens the account, and is exchanged for the next one.
    api: Token,
    // What a server takes with a key.
    vpn: Token,
}

impl Session {
    fn blob(&self) -> SessionBlob {
        SessionBlob {
            format: SessionFormat::PiaV1,
            data: serde_json::Value::from_iter([
                ("api", self.api.data()),
                ("vpn", self.vpn.data()),
            ]),
        }
    }
    fn from_blob(blob: &SessionBlob) -> Option<Self> {
        match blob.format {
            SessionFormat::PiaV1 => serde_json::from_value(blob.data.clone()).ok(),
            SessionFormat::ProtonVpnV1 => None,
        }
    }
}

#[derive(Deserialize)]
struct ApiToken {
    api_token: String,
    #[serde(default)]
    expires_at: String,
}

#[derive(Deserialize)]
struct VpnToken {
    vpn_secret1: String,
    vpn_secret2: String,
    #[serde(default)]
    expires_at: String,
}

fn api_request(
    path: &str,
    method: ProviderMethod,
    authorization: Option<String>,
) -> ProviderRequest {
    ProviderRequest {
        label: LABEL,
        url: format!("{API}/{path}"),
        method,
        headers: authorization
            .map(|value| ("authorization", value))
            .into_iter()
            .collect(),
        limit: ANSWER_BODY_LIMIT,
        timeout: PROVIDER_REQUEST_TIMEOUT,
        certificate: None,
    }
}

// The body of an answer, or `rejected` when PIA refused what the request
// signed in with.
fn authorized(
    response: super::ProviderResponse,
    rejected: VpnProviderRefusal,
) -> Result<Vec<u8>, VpnProviderRefusal> {
    match response.status {
        401 | 403 => Err(rejected),
        _ => expect_ok(response),
    }
}

fn api_token(body: &[u8]) -> Result<Token, VpnProviderRefusal> {
    let answer: ApiToken = decode_json(body)?;
    if answer.api_token.is_empty() {
        return Err(VpnProviderRefusal::BadResponse);
    }
    Ok(Token {
        token: answer.api_token,
        expires_at: answer.expires_at,
    })
}

// The token servers take, opened with the account's.
async fn vpn_token(
    http: &dyn ProviderHttp,
    api: &Token,
    rejected: VpnProviderRefusal,
) -> Result<Token, VpnProviderRefusal> {
    let request = api_request(
        "vpn_token",
        ProviderMethod::PostForm(Vec::new()),
        Some(format!("Token {}", api.token)),
    );
    let answer: VpnToken = decode_json(&authorized(http.send(request).await?, rejected)?)?;
    if answer.vpn_secret1.is_empty() || answer.vpn_secret2.is_empty() {
        return Err(VpnProviderRefusal::BadResponse);
    }
    Ok(Token {
        token: format!("vpn_token_{}:{}", answer.vpn_secret1, answer.vpn_secret2),
        expires_at: answer.expires_at,
    })
}

// Replaces the tokens of `session` that are running out. Each one replaced
// is kept even when the next fails: PIA may have ended the old one.
async fn renew(
    http: &dyn ProviderHttp,
    session: &mut Session,
    clock: &dyn Clock,
) -> Result<(), VpnProviderRefusal> {
    if session.api.runs_out_within(RENEW_WITHIN, clock) {
        let request = api_request(
            "refresh",
            ProviderMethod::PostForm(Vec::new()),
            Some(format!("Token {}", session.api.token)),
        );
        let response = http.send(request).await?;
        session.api = api_token(&authorized(response, VpnProviderRefusal::SessionRejected)?)?;
    }
    if session.vpn.runs_out_within(RENEW_WITHIN, clock) {
        session.vpn = vpn_token(http, &session.api, VpnProviderRefusal::SessionRejected).await?;
    }
    Ok(())
}

#[async_trait::async_trait]
impl VpnProvider for Pia {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        &DESCRIPTOR
    }

    async fn sign_in(
        &self,
        http: &dyn ProviderHttp,
        request: SignInRequest,
    ) -> Result<SignInOutcome, VpnProviderRefusal> {
        let username = request.username.trim();
        if username.is_empty() || request.password.is_empty() {
            return Err(VpnProviderRefusal::CredentialsMissing);
        }
        let body = weaver_json::json!({
            "username": username,
            "password": request.password,
        });
        let response = http
            .send(api_request(
                "api_token",
                ProviderMethod::PostJson(body.to_string().into_bytes()),
                None,
            ))
            .await?;
        let api = api_token(&authorized(response, VpnProviderRefusal::SignInRefused)?)?;
        let vpn = vpn_token(http, &api, VpnProviderRefusal::VpnScopeMissing).await?;
        Ok(SignInOutcome::Session(Session { api, vpn }.blob()))
    }

    async fn renew_session(&self, http: &dyn ProviderHttp, session: &SessionBlob) -> Renewal {
        let Some(mut renewed) = Session::from_blob(session) else {
            return Renewal::Refused {
                replaced: None,
                refusal: VpnProviderRefusal::SessionRejected,
            };
        };
        let outcome = renew(http, &mut renewed, self.clock.as_ref()).await;
        let spent = renewed
            .vpn
            .runs_out_within(SignedDuration::ZERO, self.clock.as_ref());
        let renewed = renewed.blob();
        let replaced = (renewed != *session).then_some(renewed);
        match outcome {
            Err(refusal) if spent || refusal == VpnProviderRefusal::SessionRejected => {
                return Renewal::Refused { replaced, refusal };
            }
            // Tokens with time left still serve; the next refresh asks again.
            Err(refusal) => tracing::warn!(%refusal, "could not renew the PIA session yet"),
            Ok(()) => {}
        }
        replaced.map_or(Renewal::Serves, Renewal::Replaced)
    }

    async fn fetch_servers(
        &self,
        http: &dyn ProviderHttp,
        _session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        Ok(self.read_regions(http).await?.0)
    }

    async fn register_tunnels(
        &self,
        http: &dyn ProviderHttp,
        session: Option<&SessionBlob>,
        requests: &[TunnelRequest],
    ) -> Result<Vec<Result<RegisteredTunnel, VpnProviderRefusal>>, VpnProviderRefusal> {
        let token = session
            .and_then(Session::from_blob)
            .ok_or(VpnProviderRefusal::SessionRejected)?
            .vpn
            .token;
        let known = self.known_regions();
        let regions = match known {
            Some(regions) => regions,
            None => self.read_regions(http).await?.1,
        };
        let calls: Vec<_> = requests
            .iter()
            .map(|request| register(http, &token, &regions, request, self.random))
            .collect();
        let answers: Vec<_> = futures::stream::iter(calls)
            .buffered(REGISTERED_AT_ONCE)
            .collect()
            .await;
        // A token one server took is good, whatever another says of it.
        if answers.iter().all(Result::is_err)
            && answers.contains(&Err(VpnProviderRefusal::SessionRejected))
        {
            return Err(VpnProviderRefusal::SessionRejected);
        }
        Ok(answers)
    }
}

impl Pia {
    fn known_regions(&self) -> Option<Arc<Regions>> {
        self.regions
            .lock()
            .expect("PIA regions")
            .as_ref()
            .filter(|(_, read)| self.clock.now().saturating_duration_since(*read) < REGIONS_TTL)
            .map(|(regions, _)| regions.clone())
    }

    async fn read_regions(
        &self,
        http: &dyn ProviderHttp,
    ) -> Result<(Vec<ProviderServer>, Arc<Regions>), VpnProviderRefusal> {
        let body = fetch_list(http, LABEL, REGIONS_URL, REGIONS_BODY_LIMIT).await?;
        let key = self.regions_key.clone();
        let (rows, regions) = parse_off_runtime(move || parse(&body, &key)).await?;
        let regions = Arc::new(regions);
        *self.regions.lock().expect("PIA regions") = Some((regions.clone(), self.clock.now()));
        Ok((rows, regions))
    }
}

#[derive(Deserialize)]
struct List {
    regions: Vec<Region>,
}

#[derive(Deserialize)]
struct Region {
    #[serde(default)]
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    country: String,
    #[serde(default)]
    offline: bool,
    #[serde(default)]
    servers: Servers,
}

#[derive(Deserialize, Default)]
struct Servers {
    #[serde(default)]
    wg: Vec<Server>,
}

#[derive(Deserialize)]
struct Server {
    #[serde(default)]
    ip: String,
    #[serde(default)]
    cn: String,
}

// The SubjectPublicKeyInfo inside a PEM public key, which is what the
// verifier takes.
fn public_key_der(pem: &str) -> Option<Vec<u8>> {
    let body = pem
        .trim()
        .strip_prefix("-----BEGIN PUBLIC KEY-----")?
        .strip_suffix("-----END PUBLIC KEY-----")?;
    STANDARD
        .decode(body.split_ascii_whitespace().collect::<String>())
        .ok()
}

// The bytes of `body` that PIA signed: the JSON, up to and with its last
// brace. Its signature follows in base64, broken into lines. A list without
// one, or with one `key` did not make, is refused unread.
fn signed_list<'a>(body: &'a [u8], key: &[u8]) -> Result<&'a [u8], VpnProviderRefusal> {
    let unverified = VpnProviderRefusal::ServerListUnverified;
    let Some(last) = body.iter().rposition(|byte| *byte == b'}') else {
        return Err(unverified);
    };
    let (list, tail) = body.split_at(last + 1);
    if tail.len() > SIGNATURE_LIMIT {
        return Err(unverified);
    }
    let signature: Vec<u8> = tail
        .iter()
        .copied()
        .filter(|byte| !byte.is_ascii_whitespace())
        .collect();
    let Ok(signature) = STANDARD.decode(signature) else {
        return Err(unverified);
    };
    UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, key)
        .verify(list, &signature)
        .map(|()| list)
        .map_err(|_| unverified)
}

// The regions with a WireGuard server up, as rows and with their servers,
// from a list signed with `key`.
fn parse(body: &[u8], key: &[u8]) -> Result<(Vec<ProviderServer>, Regions), VpnProviderRefusal> {
    let list: List = decode_json(signed_list(body, key)?)?;
    let mut rows = Vec::with_capacity(list.regions.len());
    let mut regions = Regions::with_capacity(list.regions.len());
    for region in list.regions {
        let servers: Vec<KeyServer> = region
            .servers
            .wg
            .into_iter()
            .filter(|server| !server.cn.is_empty())
            .filter_map(|server| {
                Some(KeyServer {
                    ip: server.ip.parse().ok()?,
                    name: server.cn,
                })
            })
            .collect();
        let mut row = base_server(&region.id, "");
        if region.offline
            || servers.is_empty()
            || row.hostname.is_empty()
            || regions.contains_key(&row.hostname)
        {
            continue;
        }
        row.name = bounded(&region.name);
        row.country_code = bounded(&region.country).to_ascii_uppercase();
        row.country = country_name(&row.country_code);
        regions.insert(row.hostname.clone(), servers);
        rows.push(row);
    }
    rows.truncate(super::MAX_SERVERS_PER_ACCOUNT);
    Ok((rows, regions))
}

// Registers a new key in the request's region: at the server the proxy is on
// while the region has it, so its exit address stays, then at the others.
async fn register(
    http: &dyn ProviderHttp,
    token: &str,
    regions: &Regions,
    request: &TunnelRequest,
    random: RandomSource,
) -> Result<RegisteredTunnel, VpnProviderRefusal> {
    let servers = regions
        .get(&request.endpoint)
        .ok_or(VpnProviderRefusal::ServerNotFound)?;
    let current = request
        .current_host
        .as_deref()
        .and_then(|host| host.parse::<Ipv4Addr>().ok());
    let mut order: Vec<&KeyServer> = servers.iter().collect();
    order.sort_by_key(|server| Some(server.ip) != current);
    let mut refusal = VpnProviderRefusal::ServerNotFound;
    for server in order.into_iter().take(SERVERS_TRIED) {
        match register_at(http, token, server, random).await {
            Ok(tunnel) => return Ok(tunnel),
            // No other server would answer it otherwise.
            Err(
                ends
                @ (VpnProviderRefusal::SessionRejected | VpnProviderRefusal::RandomUnavailable),
            ) => return Err(ends),
            Err(failed) => refusal = failed,
        }
    }
    Err(refusal)
}

super::provider_words! { KeyStatus { Ok => "OK", } }

#[derive(Deserialize)]
struct KeyAnswer {
    #[serde(default)]
    status: KeyStatus,
    #[serde(default)]
    server_key: String,
    #[serde(default)]
    server_port: u16,
    #[serde(default)]
    peer_ip: String,
    #[serde(default)]
    dns_servers: Vec<String>,
}

async fn register_at(
    http: &dyn ProviderHttp,
    token: &str,
    server: &KeyServer,
    random: RandomSource,
) -> Result<RegisteredTunnel, VpnProviderRefusal> {
    let key = new_private_key(random)?;
    let mut url = reqwest::Url::parse(&format!("https://{}:{KEY_PORT}/addKey", server.ip))
        .map_err(|_| VpnProviderRefusal::BadResponse)?;
    url.query_pairs_mut()
        .append_pair("pt", token)
        .append_pair("pubkey", &weaver_tunnel::public_key_of(&key));
    let response = http
        .send(ProviderRequest {
            label: LABEL,
            url: url.into(),
            method: ProviderMethod::Get,
            headers: Vec::new(),
            limit: ANSWER_BODY_LIMIT,
            timeout: KEY_TIMEOUT,
            certificate: Some(PinnedCertificate {
                authority: AUTHORITY,
                name: server.name.clone(),
            }),
        })
        .await?;
    let status = response.status;
    let body = authorized(response, VpnProviderRefusal::SessionRejected)?;
    let answer: KeyAnswer = decode_json(&body)?;
    if answer.status != KeyStatus::Ok {
        return Err(VpnProviderRefusal::ProviderError { status, code: None });
    }
    let address = tunnel_address(&answer.peer_ip).ok_or(VpnProviderRefusal::BadResponse)?;
    if !is_wireguard_key(&answer.server_key) || answer.server_port == 0 {
        return Err(VpnProviderRefusal::BadResponse);
    }
    let mut dns_servers: Vec<IpAddr> = Vec::new();
    for server in answer.dns_servers {
        if let Ok(ip) = server.parse()
            && !dns_servers.contains(&ip)
            && dns_servers.len() < crate::proxies::MAX_DNS_SERVERS
        {
            dns_servers.push(ip);
        }
    }
    if dns_servers.is_empty() {
        dns_servers.push(DNS);
    }
    Ok(RegisteredTunnel {
        private_key: STANDARD.encode(key),
        host: server.ip.to_string(),
        port: answer.server_port,
        peer_public_key: answer.server_key,
        tunnel_addresses: vec![address],
        dns_servers,
    })
}

// A new X25519 private key, clamped as WireGuard's own tools write one.
fn new_private_key(random: RandomSource) -> Result<[u8; 32], VpnProviderRefusal> {
    let mut key = [0u8; 32];
    random(&mut key).map_err(|_| VpnProviderRefusal::RandomUnavailable)?;
    key[0] &= 248;
    key[31] = (key[31] & 127) | 64;
    Ok(key)
}

// The address a server gave the tunnel, as a proxy's settings write one.
fn tunnel_address(text: &str) -> Option<String> {
    let text = text.trim();
    match text.parse::<IpAddr>() {
        Ok(ip @ IpAddr::V4(_)) => Some(format!("{ip}/32")),
        Ok(ip @ IpAddr::V6(_)) => Some(format!("{ip}/128")),
        Err(_) => text
            .parse::<weaver_tunnel::IpCidr>()
            .ok()
            .map(|_| text.to_owned()),
    }
}

#[cfg(test)]
#[path = "pia_tests.rs"]
mod tests;
