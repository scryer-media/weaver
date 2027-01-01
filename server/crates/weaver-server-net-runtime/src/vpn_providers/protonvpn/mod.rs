// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Proton VPN: an SRP sign-in, then the logical server list. A human
// verification is handed to the operator rather than waited out, and the
// session is kept so a refresh needs no password.

mod bcrypt;
pub mod identity;
mod modulus;
mod srp;

use super::{
    BuiltinProvider, ProviderDescriptor, ProviderHttp, ProviderMethod, ProviderRequest,
    ProviderResponse, ProviderServer, ServerFilterKind, SessionBlob, SignInKind, SignInOutcome,
    SignInRequest, VerificationKind, VerificationMethod, VpnProvider, VpnProviderRefusal,
    WireGuardDefaults, base_server, bounded, country_name, finish_list, parse_off_runtime,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const DNS: [IpAddr; 1] = [IpAddr::V4(Ipv4Addr::new(10, 2, 0, 1))];

pub static DESCRIPTOR: ProviderDescriptor = ProviderDescriptor {
    id: BuiltinProvider::ProtonVpn,
    name: "Proton VPN",
    sign_in: SignInKind::EmailPassword,
    filters: &[
        ServerFilterKind::Country,
        ServerFilterKind::Region,
        ServerFilterKind::City,
        ServerFilterKind::Name,
        ServerFilterKind::PortForward,
        ServerFilterKind::Free,
        ServerFilterKind::SecureCore,
        ServerFilterKind::Tor,
        ServerFilterKind::Stream,
    ],
    // The addresses and DNS server Proton's configurations name.
    wireguard: WireGuardDefaults {
        port: 51820,
        tunnel_addresses: &["10.2.0.2/32", "2a07:b944::2:2/128"],
        dns_servers: &DNS,
    },
};

const SESSION_FORMAT: &str = "protonvpn-session-v1";
// Answers to the sign-in steps are small.
const AUTH_BODY_LIMIT: u64 = 256 * 1024;
const LOGICALS_BODY_LIMIT: u64 = 64 * 1024 * 1024;
const APT_INDEX_BODY_LIMIT: u64 = 32 * 1024 * 1024;
// How long a client version read from the repository is announced before
// it is read again.
const VERSION_TTL: Duration = Duration::from_secs(24 * 60 * 60);

const SUCCESS: i64 = 1000;
const HUMAN_VERIFICATION: i64 = 9001;
const OUTDATED_CLIENT: i64 = 5003;
const WRONG_CREDENTIALS: i64 = 8002;
const TWO_FACTOR_TOTP: u64 = 1;
const TWO_FACTOR_FIDO2: u64 = 2;

#[derive(Default)]
pub struct ProtonVpn {
    // The client version read from the repository, and when. A failed read
    // is never kept.
    version: Mutex<Option<(String, Instant)>>,
    // The SRP client secret, fixed so a test's proofs are known answers.
    #[cfg(test)]
    client_secret: Option<Vec<u8>>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Session {
    uid: String,
    access_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refresh_token: Option<String>,
}

impl Session {
    fn blob(&self) -> SessionBlob {
        SessionBlob {
            format: SESSION_FORMAT.to_owned(),
            data: serde_json::to_value(self).expect("a session serializes"),
        }
    }
    fn from_blob(blob: &SessionBlob) -> Option<Self> {
        (blob.format == SESSION_FORMAT)
            .then(|| serde_json::from_value(blob.data.clone()).ok())
            .flatten()
    }
}

// The code and details of an error answer.
#[derive(Deserialize, Default)]
struct ErrorBody {
    #[serde(rename = "Code", default)]
    code: Option<i64>,
    #[serde(rename = "Details", default)]
    details: Option<Verification>,
}

#[derive(Deserialize, Default)]
struct Verification {
    #[serde(rename = "HumanVerificationToken", default)]
    token: String,
    #[serde(rename = "HumanVerificationMethods", default)]
    methods: Vec<VerificationWord>,
    #[serde(rename = "WebUrl", default)]
    url: String,
}

// One verification method as Proton names it.
#[derive(Deserialize)]
#[serde(from = "String")]
struct VerificationWord(VerificationMethod);

impl From<String> for VerificationWord {
    fn from(word: String) -> Self {
        Self(match word.as_str() {
            "captcha" => VerificationMethod::Known(VerificationKind::Captcha),
            "email" => VerificationMethod::Known(VerificationKind::Email),
            "sms" => VerificationMethod::Known(VerificationKind::Sms),
            "ownership-email" => VerificationMethod::Known(VerificationKind::OwnershipEmail),
            "ownership-sms" => VerificationMethod::Known(VerificationKind::OwnershipSms),
            _ => VerificationMethod::Unknown,
        })
    }
}

// The word Proton takes back for the kind of check that was answered.
fn verification_word(kind: VerificationKind) -> &'static str {
    match kind {
        VerificationKind::Captcha => "captcha",
        VerificationKind::Email => "email",
        VerificationKind::Sms => "sms",
        VerificationKind::OwnershipEmail => "ownership-email",
        VerificationKind::OwnershipSms => "ownership-sms",
    }
}

fn error_body(response: &ProviderResponse) -> ErrorBody {
    weaver_json::from_slice(&response.body).unwrap_or_default()
}

// The verification an answer asks for, if it asks for one.
fn verification(response: &ProviderResponse) -> Option<SignInOutcome> {
    if response.status != 422 {
        return None;
    }
    let body = error_body(response);
    let details = body.details?;
    (body.code == Some(HUMAN_VERIFICATION) && !details.token.is_empty()).then_some(
        SignInOutcome::VerificationRequired {
            url: details.url,
            token: details.token,
            methods: details.methods.into_iter().map(|word| word.0).collect(),
        },
    )
}

// The refusal for an answer that is not a success.
fn refusal(response: &ProviderResponse) -> VpnProviderRefusal {
    let code = error_body(response).code;
    match code {
        Some(OUTDATED_CLIENT) => VpnProviderRefusal::ClientOutdated,
        _ => VpnProviderRefusal::ProviderError {
            status: response.status,
            code,
        },
    }
}

fn json<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T, VpnProviderRefusal> {
    weaver_json::from_slice(body).map_err(|_| VpnProviderRefusal::BadResponse)
}

fn normalized_totp(code: &str) -> Result<String, VpnProviderRefusal> {
    let code: String = code.split_whitespace().collect();
    if code.len() == 6 && code.bytes().all(|b| b.is_ascii_digit()) {
        Ok(code)
    } else {
        Err(VpnProviderRefusal::TotpCodeInvalid)
    }
}

impl ProtonVpn {
    async fn client_version(&self, http: &dyn ProviderHttp) -> String {
        if let Some((version, read)) = self.version.lock().expect("version lock").clone()
            && read.elapsed() < VERSION_TTL
        {
            return version;
        }
        let index = http
            .send(ProviderRequest::get(
                "Proton VPN client version",
                identity::APT_INDEX_URL,
                APT_INDEX_BODY_LIMIT,
            ))
            .await
            .ok()
            .filter(|response| response.status == 200);
        // The index can be megabytes: it is read off the async runtime.
        let read = match index {
            Some(response) => super::parse_off_runtime(move || {
                Ok(identity::latest_client_version(&String::from_utf8_lossy(
                    &response.body,
                )))
            })
            .await
            .ok()
            .flatten(),
            None => None,
        };
        match read {
            Some(version) => {
                *self.version.lock().expect("version lock") =
                    Some((version.clone(), Instant::now()));
                version
            }
            None => identity::FALLBACK_CLIENT_VERSION.to_owned(),
        }
    }

    fn request(
        &self,
        version: &str,
        path: &str,
        method: ProviderMethod,
        limit: u64,
        verification: Option<&super::VerificationAnswer>,
    ) -> ProviderRequest {
        let mut headers = identity::headers(version);
        if let Some(answer) = verification {
            headers.push(("x-pm-human-verification-token", answer.token.clone()));
            headers.push((
                "x-pm-human-verification-token-type",
                verification_word(answer.kind).to_owned(),
            ));
        }
        ProviderRequest {
            label: "Proton VPN",
            url: format!("{}{path}", identity::API_BASE),
            method,
            headers,
            limit,
            timeout: super::PROVIDER_REQUEST_TIMEOUT,
        }
    }
}

#[derive(Deserialize)]
struct AuthInfo {
    #[serde(rename = "Code")]
    code: i64,
    #[serde(rename = "Modulus")]
    modulus: String,
    #[serde(rename = "ServerEphemeral")]
    server_ephemeral: String,
    #[serde(rename = "Version", default)]
    version: Option<u8>,
    #[serde(rename = "Salt")]
    salt: String,
    #[serde(rename = "SRPSession")]
    srp_session: String,
}

#[derive(Deserialize, Default)]
struct TwoFactorInfo {
    #[serde(rename = "Enabled", default)]
    enabled: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct AuthInfoRequest<'a> {
    username: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct AuthRequest<'a> {
    client_ephemeral: &'a str,
    client_proof: &'a str,
    #[serde(rename = "SRPSession")]
    srp_session: &'a str,
    username: &'a str,
}

#[derive(Serialize)]
struct TwoFactorRequest<'a> {
    #[serde(rename = "TwoFactorCode")]
    code: &'a str,
}

#[derive(Deserialize)]
struct Auth {
    #[serde(rename = "Code")]
    code: i64,
    #[serde(rename = "UID", default)]
    uid: String,
    #[serde(rename = "AccessToken", default)]
    access_token: String,
    #[serde(rename = "RefreshToken", default)]
    refresh_token: Option<String>,
    #[serde(rename = "Scopes", default)]
    scopes: Vec<String>,
    #[serde(rename = "ServerProof", default)]
    server_proof: String,
    #[serde(rename = "TwoFactor", default)]
    two_factor: u64,
    #[serde(rename = "2FA", default)]
    two_fa: TwoFactorInfo,
}

#[derive(Deserialize)]
struct TwoFactorAnswer {
    #[serde(rename = "Code")]
    code: i64,
    #[serde(rename = "AccessToken", default)]
    access_token: String,
    #[serde(rename = "Scopes", default)]
    scopes: Vec<String>,
}

// The SRP proofs for one sign-in: the client's ephemeral and proof, base64
// as the API takes them, and the server proof the provider must answer
// with. The modulus must carry Proton's signature.
struct SrpAnswer {
    client_ephemeral: String,
    client_proof: String,
    proofs: srp::Proofs,
}

impl SrpAnswer {
    fn server_proof_matches(&self, server_proof: &str) -> bool {
        if server_proof.len() > MAX_SRP_FIELD_LEN {
            return false;
        }
        STANDARD
            .decode(server_proof)
            .is_ok_and(|proof| self.proofs.server_proof_matches(&proof))
    }
}

// The longest base64 a 256-byte SRP value or a salt is sent as.
const MAX_SRP_FIELD_LEN: usize = 512;

fn decode_fixed<const N: usize>(value: &str) -> Result<[u8; N], VpnProviderRefusal> {
    let value = value.trim();
    if value.len() > MAX_SRP_FIELD_LEN {
        return Err(VpnProviderRefusal::BadResponse);
    }
    STANDARD
        .decode(value)
        .ok()
        .and_then(|bytes| <[u8; N]>::try_from(bytes).ok())
        .ok_or(VpnProviderRefusal::BadResponse)
}

fn srp_proofs(
    password: &[u8],
    info: &AuthInfo,
    secret: srp::ClientSecret,
) -> Result<SrpAnswer, VpnProviderRefusal> {
    let version = info.version.unwrap_or(4);
    if version < 3 {
        return Err(VpnProviderRefusal::PasswordVersionUnsupported);
    }
    let modulus = modulus::verify_signed_modulus(&info.modulus)
        .map_err(|_| VpnProviderRefusal::BadResponse)?;
    let modulus: [u8; srp::SRP_LEN] = decode_fixed(&modulus)?;
    let salt: [u8; srp::SALT_LEN] = decode_fixed(&info.salt)?;
    let server_ephemeral: [u8; srp::SRP_LEN] = decode_fixed(&info.server_ephemeral)?;
    let proofs = srp::client_proofs(
        version,
        password,
        &salt,
        &modulus,
        &server_ephemeral,
        secret,
    )
    .map_err(|refusal| match refusal {
        srp::SrpRefusal::VersionUnsupported => VpnProviderRefusal::PasswordVersionUnsupported,
        _ => VpnProviderRefusal::BadResponse,
    })?;
    Ok(SrpAnswer {
        client_ephemeral: STANDARD.encode(proofs.client_ephemeral),
        client_proof: STANDARD.encode(proofs.client_proof),
        proofs,
    })
}

impl ProtonVpn {
    fn client_secret(&self) -> srp::ClientSecret {
        #[cfg(test)]
        if let Some(secret) = &self.client_secret {
            return srp::ClientSecret::Fixed(secret.clone());
        }
        srp::ClientSecret::Random
    }
}

#[async_trait::async_trait]
impl VpnProvider for ProtonVpn {
    fn descriptor(&self) -> &'static ProviderDescriptor {
        &DESCRIPTOR
    }

    async fn sign_in(
        &self,
        http: &dyn ProviderHttp,
        request: SignInRequest,
    ) -> Result<SignInOutcome, VpnProviderRefusal> {
        if request.email.trim().is_empty() || request.password.is_empty() {
            return Err(VpnProviderRefusal::CredentialsMissing);
        }
        let totp = request.totp.as_deref().map(normalized_totp).transpose()?;
        let answer = request.verification.as_ref();
        let version = self.client_version(http).await;
        let email = request.email.trim().to_owned();

        let body = weaver_json::to_vec(&AuthInfoRequest { username: &email })
            .expect("a request serializes");
        let response = http
            .send(self.request(
                &version,
                "/auth/info",
                ProviderMethod::PostJson(body),
                AUTH_BODY_LIMIT,
                answer,
            ))
            .await?;
        if let Some(outcome) = verification(&response) {
            return Ok(outcome);
        }
        if response.status != 200 {
            return Err(refusal(&response));
        }
        let info: AuthInfo = json(&response.body)?;
        if info.code != SUCCESS {
            return Err(VpnProviderRefusal::BadResponse);
        }
        let proofs = parse_off_runtime({
            let password = zeroize::Zeroizing::new(request.password.as_bytes().to_vec());
            let secret = self.client_secret();
            move || srp_proofs(&password, &info, secret).map(|proofs| (proofs, info))
        })
        .await;
        let (proofs, info) = proofs?;

        let body = weaver_json::to_vec(&AuthRequest {
            client_ephemeral: &proofs.client_ephemeral,
            client_proof: &proofs.client_proof,
            srp_session: &info.srp_session,
            username: &email,
        })
        .expect("a request serializes");
        let response = http
            .send(self.request(
                &version,
                "/auth",
                ProviderMethod::PostJson(body),
                AUTH_BODY_LIMIT,
                answer,
            ))
            .await?;
        if let Some(outcome) = verification(&response) {
            return Ok(outcome);
        }
        if response.status != 200 {
            return Err(match error_body(&response).code {
                Some(WRONG_CREDENTIALS) => VpnProviderRefusal::SignInRefused,
                _ if response.status == 401 => VpnProviderRefusal::SignInRefused,
                _ => refusal(&response),
            });
        }
        let auth: Auth = json(&response.body)?;
        if auth.server_proof.is_empty() || !proofs.server_proof_matches(&auth.server_proof) {
            return Err(VpnProviderRefusal::ServerProofMismatch);
        }
        if auth.code != SUCCESS || auth.uid.is_empty() || auth.access_token.is_empty() {
            return Err(VpnProviderRefusal::BadResponse);
        }
        let mut session = Session {
            uid: auth.uid,
            access_token: auth.access_token,
            refresh_token: auth.refresh_token.filter(|token| !token.is_empty()),
        };
        let factors = auth.two_factor | auth.two_fa.enabled;
        if factors == 0 {
            if !auth.scopes.iter().any(|scope| scope == "vpn") {
                return Err(VpnProviderRefusal::VpnScopeMissing);
            }
            return Ok(SignInOutcome::Session(session.blob()));
        }
        if factors & TWO_FACTOR_TOTP == 0 {
            return Err(if factors & TWO_FACTOR_FIDO2 != 0 {
                VpnProviderRefusal::Fido2Unsupported
            } else {
                VpnProviderRefusal::BadResponse
            });
        }
        let Some(totp) = totp else {
            return Ok(SignInOutcome::TotpRequired);
        };
        let body =
            weaver_json::to_vec(&TwoFactorRequest { code: &totp }).expect("a request serializes");
        let mut second = self.request(
            &version,
            "/auth/2fa",
            ProviderMethod::PostJson(body),
            AUTH_BODY_LIMIT,
            answer,
        );
        second.headers.push(("x-pm-uid", session.uid.clone()));
        second
            .headers
            .push(("authorization", format!("Bearer {}", session.access_token)));
        let response = http.send(second).await?;
        if let Some(outcome) = verification(&response) {
            return Ok(outcome);
        }
        if response.status != 200 {
            return Err(if (400..500).contains(&response.status) {
                VpnProviderRefusal::TotpRefused
            } else {
                refusal(&response)
            });
        }
        let answer: TwoFactorAnswer = json(&response.body)?;
        if answer.code != SUCCESS {
            return Err(VpnProviderRefusal::TotpRefused);
        }
        if !answer.scopes.iter().any(|scope| scope == "vpn") {
            return Err(VpnProviderRefusal::VpnScopeMissing);
        }
        if !answer.access_token.is_empty() {
            session.access_token = answer.access_token;
        }
        Ok(SignInOutcome::Session(session.blob()))
    }

    async fn fetch_servers(
        &self,
        http: &dyn ProviderHttp,
        session: Option<&SessionBlob>,
    ) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
        let session = session
            .and_then(Session::from_blob)
            .ok_or(VpnProviderRefusal::SessionRejected)?;
        let version = self.client_version(http).await;
        let mut request = self.request(
            &version,
            "/vpn/v1/logicals?WithIpV6=1",
            ProviderMethod::Get,
            LOGICALS_BODY_LIMIT,
            None,
        );
        request.headers.push(("x-pm-uid", session.uid.clone()));
        request
            .headers
            .push(("authorization", format!("Bearer {}", session.access_token)));
        let response = http.send(request).await?;
        // A rejected token, or a verification Weaver cannot answer without
        // the operator, both mean signing in again.
        if response.status == 401 || response.status == 403 || verification(&response).is_some() {
            return Err(VpnProviderRefusal::SessionRejected);
        }
        if response.status != 200 {
            return Err(refusal(&response));
        }
        let body = response.body;
        parse_off_runtime(move || servers_from_logicals(&body)).await
    }
}

#[derive(Deserialize)]
struct Logicals {
    #[serde(rename = "LogicalServers", default)]
    logical_servers: Vec<Logical>,
}

#[derive(Deserialize)]
struct Logical {
    #[serde(rename = "Name", default)]
    name: String,
    #[serde(rename = "ExitCountry", default)]
    exit_country: String,
    #[serde(rename = "Region", default)]
    region: Option<String>,
    #[serde(rename = "City", default)]
    city: Option<String>,
    #[serde(rename = "Features", default)]
    features: u16,
    #[serde(rename = "Tier", default)]
    tier: Option<u8>,
    #[serde(rename = "Servers", default)]
    servers: Vec<Physical>,
}

#[derive(Deserialize)]
struct Physical {
    #[serde(rename = "EntryIP", default)]
    entry_ip: Option<String>,
    #[serde(rename = "EntryIPv6", default)]
    entry_ipv6: Option<String>,
    #[serde(rename = "Domain", default)]
    domain: String,
    #[serde(rename = "Status", default)]
    status: u8,
    #[serde(rename = "X25519PublicKey", default)]
    public_key: String,
}

// The logical server list as rows: one per physical server that is up,
// keyed by entry address, with the logical server's features: secure core
// (bit 1), Tor (2), peer-to-peer (4, the port forwarding servers) and
// streaming (8). Tier 0 is the free tier.
pub fn servers_from_logicals(body: &[u8]) -> Result<Vec<ProviderServer>, VpnProviderRefusal> {
    let logicals: Logicals = json(body)?;
    let mut servers = Vec::new();
    for logical in logicals.logical_servers {
        let country_code = bounded(&logical.exit_country).to_ascii_uppercase();
        let country = bounded(&country_name(&country_code));
        for physical in logical.servers {
            if physical.status == 0 {
                continue;
            }
            let mut server = base_server(&physical.domain, &physical.public_key);
            server.entry_ipv4 = physical.entry_ip.as_deref().and_then(|ip| ip.parse().ok());
            server.entry_ipv6 = physical
                .entry_ipv6
                .as_deref()
                .and_then(|ip| ip.parse().ok());
            if server.entry_ipv4.is_none() && server.hostname.is_empty() {
                continue;
            }
            server.name = bounded(&logical.name);
            server.country_code = country_code.clone();
            server.country = country.clone();
            server.region = bounded(logical.region.as_deref().unwrap_or(""));
            server.city = bounded(logical.city.as_deref().unwrap_or(""));
            server.secure_core = logical.features & 1 != 0;
            server.tor = logical.features & 2 != 0;
            server.port_forward = logical.features & 4 != 0;
            server.stream = logical.features & 8 != 0;
            server.free = logical.tier == Some(0);
            servers.push(server);
        }
    }
    Ok(finish_list(servers))
}

#[cfg(test)]
mod tests;
