// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::env;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use http::uri::Authority;
use http::{HeaderMap, HeaderName};
use ipnet::IpNet;
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallerScope {
    Local,
    Read,
    Control,
    Admin,
    // A running script calling with its run's token. The API limits its
    // queries to an explicit allowlist and its changes to its own run.
    // It is neither control nor admin anywhere.
    ScriptRun,
}

impl CallerScope {
    pub fn can_read(&self) -> bool {
        true
    }

    pub fn can_control(&self) -> bool {
        matches!(
            self,
            CallerScope::Local | CallerScope::Control | CallerScope::Admin
        )
    }

    pub fn is_admin(&self) -> bool {
        matches!(self, CallerScope::Local | CallerScope::Admin)
    }
}

pub const ENV_HTTP_BIND_ADDRESS: &str = "WEAVER_HTTP_BIND_ADDRESS";
pub const ENV_HTTP_ALLOWED_HOSTS: &str = "WEAVER_HTTP_ALLOWED_HOSTS";
pub const ENV_METRICS_AUTH_REQUIRED: &str = "WEAVER_METRICS_AUTH_REQUIRED";
pub const ENV_CORS_ALLOWED_ORIGINS: &str = "WEAVER_CORS_ALLOWED_ORIGINS";
pub const ENV_SECURE_COOKIES: &str = "WEAVER_SECURE_COOKIES";
pub const ENV_BACKUP_UPLOAD_LIMIT_BYTES: &str = "WEAVER_BACKUP_UPLOAD_LIMIT_BYTES";
pub const ENV_NZB_UPLOAD_LIMIT_BYTES: &str = "WEAVER_NZB_UPLOAD_LIMIT_BYTES";
pub const ENV_NZB_DECOMPRESSED_LIMIT_BYTES: &str = "WEAVER_NZB_DECOMPRESSED_LIMIT_BYTES";
pub const ENV_RSS_ALLOW_PRIVATE_NETWORK: &str = "WEAVER_RSS_ALLOW_PRIVATE_NETWORK";
pub const ENV_STRICT_SECURITY: &str = "WEAVER_STRICT_SECURITY";
pub const ENV_TRUSTED_CIDRS: &str = "WEAVER_TRUSTED_CIDRS";
pub const ENV_TRUSTED_PROXIES: &str = "WEAVER_TRUSTED_PROXIES";
// Names the request header a trusted reverse proxy sets to the user it signed
// in (`Remote-User`, `X-authentik-username`, ...). See
// [`RuntimeSecurityConfig::proxy_authenticated_user`].
pub const ENV_TRUSTED_AUTH_HEADER: &str = "WEAVER_TRUSTED_AUTH_HEADER";
// The socket peers whose user header is believed. Separate from
// `WEAVER_TRUSTED_PROXIES`: a box trusted to report a client's address is not
// thereby trusted to sign users in, and the reverse.
pub const ENV_TRUSTED_AUTH_PROXIES: &str = "WEAVER_TRUSTED_AUTH_PROXIES";
// The longest user name a proxy may report, in bytes.
pub const PROXY_USER_MAX_BYTES: usize = 256;
// How often a refused user header is logged.
const PROXY_USER_REFUSAL_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
// Pins browser access to authenticated sessions. The legacy CIDR bypass is
// retained only for installations that have not opted into this policy.
pub const ENV_ACCESS_MODE: &str = "WEAVER_ACCESS_MODE";
// Forces the MCP endpoint on or off while set, over the stored switch.
pub const ENV_MCP_ENABLED: &str = "WEAVER_MCP_ENABLED";

pub const DEFAULT_HTTP_BIND_ADDRESS: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

// Settings-table key holding the operator's chosen bind address.
//
// The address has to be editable somewhere the operator can always reach,
// which the environment is not: a desktop install is launched by a shortcut
// and a service by a unit file, neither of which a user edits to answer "let
// my other machine see this". The loopback default makes the UI itself that
// place — it is always reachable from the machine Weaver runs on, so the
// setting that widens the binding can be changed from inside the thing it
// configures.
pub const SETTING_HTTP_BIND_ADDRESS: &str = "http_bind_address";

// Where the running bind address came from, so the UI can explain itself
// rather than silently ignoring an edit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindAddressSource {
    // `WEAVER_HTTP_BIND_ADDRESS` was set. It wins outright: a container image
    // or a service unit that pins the address is describing its deployment,
    // and a stored setting must not quietly override the environment the
    // operator handed to the process.
    Environment,
    // Persisted in the settings table, editable in the UI.
    Setting,
    // Nothing configured anywhere; loopback.
    Default,
}

impl BindAddressSource {
    // Whether the UI may offer this as an editable field.
    pub fn is_editable(self) -> bool {
        !matches!(self, BindAddressSource::Environment)
    }
}

// Settings-table key holding the access mode the operator chose at setup.
pub const SETTING_ACCESS_MODE: &str = "access_mode";
// Marks an install that has completed the authenticated browser-policy
// migration. Absence means the stored access mode retains legacy semantics.
pub const SETTING_SECURITY_POLICY_REVISION: &str = "security_policy_revision";
pub const AUTHENTICATED_POLICY_REVISION: &str = "authenticated-v1";
// Settings-table key stamped when a database is created, naming the access
// model that release introduced. Absent on an install that predates it.
pub const SETTING_INSTALL_GENERATION: &str = "auth.installation_generation";
pub const AUTHENTICATED_INSTALL_GENERATION: &str = "authenticated-v1";
// Settings-table key holding the trusted-network list (JSON array of CIDRs)
// backing [`AccessMode::LoginExceptLocal`].
pub const SETTING_TRUSTED_NETWORKS: &str = "trusted_networks";
pub const SETTING_TRUSTED_PROXIES: &str = "trusted_proxies";
// Settings-table key holding the operator's MCP switch, `true` or `false`.
// Absent means on.
pub const SETTING_MCP_ENABLED: &str = "mcp_enabled";
type NetworkPolicySnapshot = (Vec<IpNet>, Vec<IpNet>);

// How browsers are admitted, chosen in the first-run wizard and editable in
// Settings → Security afterwards.
//
// The mode is sugar over one mechanism: a trusted-CIDR list consulted by
// [`RuntimeSecurityConfig::is_trusted_peer`]. `LoginRequired` trusts nothing,
// `LoginExceptLocal` trusts the stored network list, and `NoLogin` trusts
// loopback — which is what makes a credential-less install reach its own UI
// while remaining unreachable from anywhere else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessMode {
    LoginRequired,
    LoginExceptLocal,
    NoLogin,
}

impl AccessMode {
    pub fn as_setting_value(self) -> &'static str {
        match self {
            AccessMode::LoginRequired => "login_required",
            AccessMode::LoginExceptLocal => "login_except_local",
            AccessMode::NoLogin => "no_login",
        }
    }

    pub fn parse_setting_value(value: &str) -> Option<Self> {
        match value.trim() {
            "login_required" => Some(AccessMode::LoginRequired),
            "login_except_local" => Some(AccessMode::LoginExceptLocal),
            "no_login" => Some(AccessMode::NoLogin),
            _ => None,
        }
    }
}

// The private-network preset offered by the wizard for
// [`AccessMode::LoginExceptLocal`]: loopback, RFC 1918, link-local, and ULA.
// A preset rather than "everything", so trusting the local network never
// quietly extends to a routable address.
pub const LOCAL_NETWORK_PRESETS: [&str; 8] = [
    "127.0.0.0/8",
    "::1/128",
    "10.0.0.0/8",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "169.254.0.0/16",
    "fe80::/10",
    "fc00::/7",
];

// The trust list [`AccessMode::NoLogin`] resolves to.
pub const LOOPBACK_NETWORKS: [&str; 2] = ["127.0.0.0/8", "::1/128"];

fn parse_cidr_list(values: &[&str]) -> Vec<IpNet> {
    values
        .iter()
        .filter_map(|value| value.parse::<IpNet>().ok())
        .collect()
}

// Parse one trust entry written either as a CIDR (`10.0.0.0/8`) or as a bare
// address (`10.0.0.1`), which widens to its single-host network.
//
// The bare form exists because a reverse proxy is one machine, not a network,
// and that is what an operator reaches for first. Bare addresses are stored
// canonically so `::ffff:10.0.0.1` and `10.0.0.1` name the same host.
pub fn parse_ip_or_cidr(value: &str) -> Option<IpNet> {
    let value = value.trim();
    if let Ok(network) = value.parse::<IpNet>() {
        return Some(network);
    }
    let ip = canonical_ip(value.parse::<IpAddr>().ok()?);
    let prefix = if ip.is_ipv4() { 32 } else { 128 };
    IpNet::new(ip, prefix).ok()
}

// Parse the stored trusted-network list: a JSON array of CIDR strings.
// All-or-nothing — one bad entry rejects the list, because trust is the one
// place a partial parse must not quietly admit less (or more) than intended.
pub fn parse_trusted_networks_json(json: &str) -> Result<Vec<IpNet>, SecurityConfigError> {
    let entries: Vec<String> = serde_json::from_str(json).map_err(|error| {
        SecurityConfigError::new(format!(
            "{SETTING_TRUSTED_NETWORKS} must be a JSON array of CIDR strings: {error}"
        ))
    })?;
    entries
        .iter()
        .map(|entry| {
            let trimmed = entry.trim();
            if trimmed.is_empty() {
                return Err(SecurityConfigError::new(format!(
                    "{SETTING_TRUSTED_NETWORKS} must not contain empty entries"
                )));
            }
            trimmed.parse::<IpNet>().map_err(|_| {
                SecurityConfigError::new(format!(
                    "{SETTING_TRUSTED_NETWORKS} contains invalid CIDR {trimmed:?}"
                ))
            })
        })
        .collect()
}

// Collapse an IPv4-mapped IPv6 address (`::ffff:a.b.c.d`) to the IPv4 address
// it carries; every other address is returned unchanged.
//
// A dual-stack listener reports IPv4 peers in the mapped form, and the mapped
// form answers `false` to every IPv4 classification predicate on `IpAddr` —
// `::ffff:127.0.0.1` is not `is_loopback()`. Classification must therefore
// happen on the canonical form, or the same host reads as loopback on one
// socket and as exposed on another.
pub fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(ip)),
        ip => ip,
    }
}

// Loopback test that sees through the IPv4-mapped form. Use this everywhere a
// decision turns on "is this address only reachable from this machine".
pub fn ip_is_loopback(ip: IpAddr) -> bool {
    canonical_ip(ip).is_loopback()
}

// Resolve the bind address from the environment value and the stored setting.
//
// Pure so the precedence can be tested without touching process environment
// or a database. Precedence is environment, then setting, then loopback; an
// empty or whitespace-only value at either layer means "not configured"
// rather than an error, matching how the rest of the environment parsing
// treats blanks.
pub fn resolve_bind_address(
    env_value: Option<&str>,
    setting_value: Option<&str>,
) -> Result<(IpAddr, BindAddressSource), SecurityConfigError> {
    if let Some(value) = env_value.map(str::trim).filter(|value| !value.is_empty()) {
        let address = value.parse::<IpAddr>().map_err(|_| {
            SecurityConfigError::new(format!(
                "{ENV_HTTP_BIND_ADDRESS} must be an IPv4 or IPv6 address"
            ))
        })?;
        return Ok((address, BindAddressSource::Environment));
    }

    if let Some(value) = setting_value
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let address = value.parse::<IpAddr>().map_err(|_| {
            SecurityConfigError::new(format!(
                "stored {SETTING_HTTP_BIND_ADDRESS} setting {value:?} is not an IPv4 or IPv6 address"
            ))
        })?;
        return Ok((address, BindAddressSource::Setting));
    }

    Ok((DEFAULT_HTTP_BIND_ADDRESS, BindAddressSource::Default))
}
pub const DEFAULT_BACKUP_UPLOAD_LIMIT_BYTES: u64 = 2_147_483_648;
pub const DEFAULT_NZB_UPLOAD_LIMIT_BYTES: u64 = 268_435_456;
pub const DEFAULT_NZB_DECOMPRESSED_LIMIT_BYTES: u64 = 536_870_912;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpAuthority {
    host: String,
    port: Option<u16>,
    ip_literal: bool,
}

impl HttpAuthority {
    pub fn parse(value: &str) -> Result<Self, HttpAuthorityError> {
        let value = value.trim();
        if value.is_empty()
            || value.contains(['/', '@', '*', '?', '#'])
            || value.contains("://")
            || (value.contains(':') && !value.starts_with('[') && value.matches(':').count() > 1)
        {
            return Err(HttpAuthorityError);
        }

        let port = if value.starts_with('[') {
            let closing_bracket = value.find(']').ok_or(HttpAuthorityError)?;
            match &value[closing_bracket + 1..] {
                "" => None,
                suffix => Some(
                    suffix
                        .strip_prefix(':')
                        .filter(|port| !port.is_empty())
                        .ok_or(HttpAuthorityError)?
                        .parse::<u16>()
                        .map_err(|_| HttpAuthorityError)?,
                ),
            }
        } else {
            value
                .rsplit_once(':')
                .map(|(_, port)| {
                    if port.is_empty() {
                        return Err(HttpAuthorityError);
                    }
                    port.parse::<u16>().map_err(|_| HttpAuthorityError)
                })
                .transpose()?
        };

        let authority = value.parse::<Authority>().map_err(|_| HttpAuthorityError)?;
        let raw_host = authority.host();
        let unbracketed = raw_host.strip_circumfix('[', ']').unwrap_or(raw_host);
        let ip = unbracketed.parse::<IpAddr>().ok();
        if unbracketed.contains(':') && ip.is_none() {
            return Err(HttpAuthorityError);
        }

        let host = if let Some(ip) = ip {
            ip.to_string()
        } else {
            if !unbracketed.is_ascii()
                || unbracketed
                    .chars()
                    .any(|ch| ch.is_ascii_control() || ch.is_ascii_whitespace())
            {
                return Err(HttpAuthorityError);
            }
            unbracketed.trim_suffix('.').to_ascii_lowercase()
        };
        if host.is_empty() || host.ends_with('.') {
            return Err(HttpAuthorityError);
        }

        Ok(Self {
            host,
            port,
            ip_literal: ip.is_some(),
        })
    }

    pub fn matches(&self, other: &Self) -> bool {
        self.host == other.host && self.port == other.port
    }

    // The host alone, lowercased, with an IPv6 literal's brackets removed.
    pub fn host(&self) -> &str {
        &self.host
    }

    // The port the authority names, if it names one.
    pub fn port(&self) -> Option<u16> {
        self.port
    }

    // Whether the host is a literal address rather than a name, which is the
    // part a DNS answer cannot repoint at a different machine.
    pub fn is_ip_literal(&self) -> bool {
        self.ip_literal
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpAuthorityError;

impl fmt::Display for HttpAuthorityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid HTTP authority")
    }
}

impl std::error::Error for HttpAuthorityError {}

// No PartialEq: the trusted-network list lives behind a shared lock, and no
// caller compared configs anyway (verified before dropping the derive).
#[derive(Debug, Clone)]
pub struct RuntimeSecurityConfig {
    pub http_bind_address: IpAddr,
    // Which layer supplied [`Self::http_bind_address`]. Starts as the
    // environment's answer and is settled by [`Self::apply_stored_bind_address`]
    // once the database is open.
    pub bind_address_source: BindAddressSource,
    pub http_allowed_hosts: Vec<HttpAuthority>,
    pub metrics_auth_required: bool,
    pub cors_allowed_origins: Vec<String>,
    pub secure_cookies: bool,
    pub backup_upload_limit_bytes: u64,
    pub nzb_upload_limit_bytes: u64,
    pub nzb_decompressed_limit_bytes: u64,
    pub rss_allow_private_network: bool,
    pub strict_security: bool,
    // An explicit authenticated policy disables the legacy CIDR browser
    // administrator bypass. CIDRs may constrain remembered sessions, but do
    // not create authority on their own.
    authenticated_access_mode: Arc<AtomicBool>,
    remembered_policy_valid: Arc<AtomicBool>,
    access_mode_env_pinned: bool,
    // Behind a shared lock so a setup or policy change grants (or revokes)
    // trust immediately in every clone spread through the router layers — a
    // wizard that picks "no login" must be able to admit the very next
    // request, not the next restart.
    trusted_cidrs: Arc<RwLock<Vec<IpNet>>>,
    authenticated_network_policy: Arc<RwLock<Option<NetworkPolicySnapshot>>>,
    pub network_policy_update_lock: Arc<tokio::sync::Mutex<()>>,
    // Wakes open browser sockets admitted through the trust list, so a
    // narrowed policy reaches them as well as the next request.
    trust_changes: Arc<tokio::sync::watch::Sender<()>>,
    // True once the operator's browser-access policy is settled, shared across
    // clones for the same reason the trust list is: the answer decides whether
    // a credential-less visitor is shown the first-run wizard, and a wizard
    // that just finished must stop being offered on the very next request.
    //
    // It is deliberately NOT "has trust" or "has credentials": a configured
    // no-login instance has neither from an outside browser's point of view,
    // and that is exactly the install that would otherwise be handed an
    // uncompletable wizard forever.
    security_configured: Arc<AtomicBool>,
    // True when `WEAVER_TRUSTED_CIDRS` supplied the list, which pins it: the
    // stored access mode is ignored and the UI shows the policy read-only.
    pub trust_env_pinned: bool,
    // Socket peers whose forwarding headers are believed, from
    // `WEAVER_TRUSTED_PROXIES`.
    //
    // Empty by default, and that default is the whole safety argument: a
    // forwarded address is judged only where an operator named the box that
    // sends it, so a direct deployment behaves exactly as it did before this
    // list existed. Unlike the trust list it needs no lock — a reverse proxy
    // belongs to the deployment, not to something a wizard edits at runtime.
    pub trusted_proxies: Vec<IpNet>,
    // The header a trusted proxy names its signed-in user in, from
    // `WEAVER_TRUSTED_AUTH_HEADER`. Unset by default, and believed only from a
    // socket peer in `trusted_auth_proxies`, so a deployment that names no
    // header signs in exactly as before.
    pub trusted_auth_header: Option<HeaderName>,
    // The socket peers allowed to name a signed-in user, from
    // `WEAVER_TRUSTED_AUTH_PROXIES`. Set exactly when the header is set.
    pub trusted_auth_proxies: Vec<IpNet>,
    // When a refused user header was last logged.
    proxy_user_refusal_logged: Arc<Mutex<Option<std::time::Instant>>>,
    // Set when the process could not honor the configured bind address and
    // fell back to loopback instead of refusing to start. Shown as a banner
    // so the deviation is impossible to miss from the UI that still works.
    pub bind_fallback: Option<String>,
    // The value `WEAVER_MCP_ENABLED` forces, which wins over the stored
    // switch; `None` while the variable is unset.
    pub mcp_enabled_env: Option<bool>,
    // The stored MCP switch, shared across clones so a change applies to the
    // next request.
    mcp_enabled_stored: Arc<AtomicBool>,
    // Held across a save of the switch and its publication, so the value in
    // memory is always the one saved last.
    mcp_enabled_save: Arc<Mutex<()>>,
}

impl RuntimeSecurityConfig {
    pub fn from_env() -> Result<Self, SecurityConfigError> {
        let strict_security = parse_bool_env(ENV_STRICT_SECURITY, false)?;
        let authenticated_access_mode = parse_authenticated_access_mode_env()?;
        let trusted_cidrs = parse_trusted_cidrs_env()?;
        let trust_env_pinned = !trusted_cidrs.is_empty();
        // Stored policy resolution happens after the database opens. Strict
        // validation therefore belongs in `strict_security_violation`, where
        // authenticated CIDR restrictions are distinguishable from the legacy
        // browser-admin bypass.

        // Resolved against the environment alone here, because the database is
        // not open yet. `apply_stored_bind_address` settles it afterwards.
        let (http_bind_address, bind_address_source) =
            resolve_bind_address(env::var(ENV_HTTP_BIND_ADDRESS).ok().as_deref(), None)?;
        let http_allowed_hosts = parse_http_allowed_hosts_env()?;
        let trusted_auth_header =
            parse_trusted_auth_header(env::var(ENV_TRUSTED_AUTH_HEADER).ok().as_deref())?;
        let trusted_auth_proxies = parse_ip_list(
            ENV_TRUSTED_AUTH_PROXIES,
            env::var(ENV_TRUSTED_AUTH_PROXIES).ok().as_deref(),
        )?;
        check_proxy_sign_in(
            trusted_auth_header.as_ref(),
            &trusted_auth_proxies,
            &http_allowed_hosts,
        )?;

        Ok(Self {
            http_bind_address,
            bind_address_source,
            http_allowed_hosts,
            metrics_auth_required: parse_bool_env(ENV_METRICS_AUTH_REQUIRED, true)?,
            cors_allowed_origins: parse_origin_list_env(ENV_CORS_ALLOWED_ORIGINS)?,
            secure_cookies: parse_bool_env(ENV_SECURE_COOKIES, false)?,
            backup_upload_limit_bytes: parse_u64_env(
                ENV_BACKUP_UPLOAD_LIMIT_BYTES,
                DEFAULT_BACKUP_UPLOAD_LIMIT_BYTES,
            )?,
            nzb_upload_limit_bytes: parse_u64_env(
                ENV_NZB_UPLOAD_LIMIT_BYTES,
                DEFAULT_NZB_UPLOAD_LIMIT_BYTES,
            )?,
            nzb_decompressed_limit_bytes: parse_u64_env(
                ENV_NZB_DECOMPRESSED_LIMIT_BYTES,
                DEFAULT_NZB_DECOMPRESSED_LIMIT_BYTES,
            )?,
            rss_allow_private_network: parse_bool_env(ENV_RSS_ALLOW_PRIVATE_NETWORK, true)?,
            strict_security,
            authenticated_access_mode: Arc::new(AtomicBool::new(authenticated_access_mode)),
            remembered_policy_valid: Arc::new(AtomicBool::new(true)),
            access_mode_env_pinned: authenticated_access_mode,
            trusted_cidrs: Arc::new(RwLock::new(trusted_cidrs)),
            authenticated_network_policy: Arc::new(RwLock::new(None)),
            network_policy_update_lock: Arc::new(tokio::sync::Mutex::new(())),
            trust_changes: Arc::new(tokio::sync::watch::Sender::new(())),
            trusted_proxies: parse_trusted_proxies_env()?,
            trusted_auth_header,
            trusted_auth_proxies,
            proxy_user_refusal_logged: Arc::new(Mutex::new(None)),
            // An env-pinned deployment has already declared its policy, so it
            // is configured before the database is even open. Everything else
            // waits for `apply_stored_trust` to read the stored mode.
            security_configured: Arc::new(AtomicBool::new(trust_env_pinned)),
            trust_env_pinned,
            bind_fallback: None,
            mcp_enabled_env: parse_optional_bool(
                ENV_MCP_ENABLED,
                env::var(ENV_MCP_ENABLED).ok().as_deref(),
            )?,
            mcp_enabled_stored: Arc::new(AtomicBool::new(true)),
            mcp_enabled_save: Arc::new(Mutex::new(())),
        })
    }

    pub fn from_env_or_default_for_tests() -> Self {
        Self::from_env().unwrap_or_default()
    }

    // Settle the bind address against the stored setting, now that the
    // database is readable.
    //
    // A no-op when the environment supplied an address: that layer wins, and
    // the stored value is left untouched rather than reconciled, so removing
    // the environment variable later restores whatever the operator last
    // chose in the UI instead of silently inheriting the deployment's value.
    //
    // Infallible by design: an unparsable stored value — a hand-edited
    // database, a restore from a different version — must never cost the
    // operator their process, because the process is the only thing that can
    // fix the value. It falls back to loopback and records the deviation in
    // [`Self::bind_fallback`] for the UI banner.
    pub fn apply_stored_bind_address(&mut self, stored: Option<&str>) {
        if matches!(self.bind_address_source, BindAddressSource::Environment) {
            return;
        }
        match resolve_bind_address(None, stored) {
            Ok((address, source)) => {
                self.http_bind_address = address;
                self.bind_address_source = source;
            }
            Err(error) => {
                self.http_bind_address = DEFAULT_HTTP_BIND_ADDRESS;
                self.bind_address_source = BindAddressSource::Default;
                self.bind_fallback = Some(format!(
                    "{error}; listening on {DEFAULT_HTTP_BIND_ADDRESS} instead — \
                     fix or clear the address in Settings → Security"
                ));
            }
        }
    }

    // Settle the trusted networks against the stored access mode, now that
    // the database is readable.
    //
    // `WEAVER_TRUSTED_CIDRS` pins the list exactly like the bind variable
    // pins the address. Otherwise the mode is sugar over the list: trust
    // nothing, trust the stored networks, or trust loopback. Trust fails
    // CLOSED — an unparsable mode or network list yields an empty list plus a
    // warning, never accidental admission — the deliberate opposite of the
    // bind address's fail-open-to-loopback, because a bad bind value costs
    // reachability while a bad trust value would cost authentication.
    pub fn apply_stored_trust(&self, mode: Option<&str>, stored_networks: Option<&str>) {
        if self.trust_env_pinned {
            // An environment-managed deployment declared its policy in the
            // deployment itself; its outside visitors must never be offered a
            // wizard they could not submit anyway.
            self.mark_security_configured();
            return;
        }
        if self.authenticated_access_mode() {
            match parse_trusted_networks_json(stored_networks.unwrap_or("[]")) {
                Ok(networks) => self.set_trusted_cidrs(networks),
                Err(error) => {
                    self.set_trusted_cidrs(Vec::new());
                    self.remembered_policy_valid.store(false, Ordering::Relaxed);
                    tracing::warn!(%error, "stored remembered-browser networks are invalid; password login is required");
                }
            }
            if mode.is_some() {
                self.mark_security_configured();
            }
            return;
        }
        let mode = mode.and_then(AccessMode::parse_setting_value);
        // An unparsable stored mode leaves the install unconfigured on purpose:
        // trust already failed closed above, and re-asking is the only way the
        // operator gets to answer again.
        if mode.is_some() {
            self.mark_security_configured();
        }
        let networks: Vec<IpNet> = match mode {
            None | Some(AccessMode::LoginRequired) => Vec::new(),
            Some(AccessMode::NoLogin) => parse_cidr_list(&LOOPBACK_NETWORKS),
            Some(AccessMode::LoginExceptLocal) => match stored_networks {
                None => parse_cidr_list(&LOCAL_NETWORK_PRESETS),
                Some(json) => match parse_trusted_networks_json(json) {
                    Ok(networks) => networks,
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            "stored {SETTING_TRUSTED_NETWORKS} is invalid; trusting nothing"
                        );
                        Vec::new()
                    }
                },
            },
        };
        self.set_trusted_cidrs(networks);
    }

    // Replace the live trusted-network list, visible to every clone of this
    // config immediately.
    pub fn set_trusted_cidrs(&self, networks: Vec<IpNet>) {
        if let Some(policy) = self
            .authenticated_network_policy
            .write()
            .expect("network policy lock poisoned")
            .as_mut()
        {
            policy.0 = networks.clone();
        }
        *self
            .trusted_cidrs
            .write()
            .expect("trusted-network lock poisoned") = networks;
        self.remembered_policy_valid.store(true, Ordering::Relaxed);
        self.trust_changes.send_replace(());
    }

    pub fn remembered_policy_valid(&self) -> bool {
        self.remembered_policy_valid.load(Ordering::Relaxed)
    }

    pub fn remembered_client_allowed(&self, peer: Option<SocketAddr>, headers: &HeaderMap) -> bool {
        let (networks, proxies) = self.network_policy_snapshot();
        self.remembered_policy_valid()
            && self
                .resolve_client_ip_with_proxies(peer, headers, &proxies)
                .is_some_and(|ip| {
                    networks.is_empty() || networks.iter().any(|network| network.contains(&ip))
                })
    }

    pub fn subscribe_trust_changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.trust_changes.subscribe()
    }

    pub fn trusted_cidrs(&self) -> Vec<IpNet> {
        if let Some(policy) = self
            .authenticated_network_policy
            .read()
            .expect("network policy lock poisoned")
            .as_ref()
        {
            return policy.0.clone();
        }
        self.trusted_cidrs
            .read()
            .expect("trusted-network lock poisoned")
            .clone()
    }

    pub fn trusted_proxies(&self) -> Vec<IpNet> {
        self.network_policy_snapshot().1
    }

    pub fn proxies_env_pinned(&self) -> bool {
        !self.trusted_proxies.is_empty()
    }

    pub fn network_policy_snapshot(&self) -> (Vec<IpNet>, Vec<IpNet>) {
        self.authenticated_network_policy
            .read()
            .expect("network policy lock poisoned")
            .clone()
            .unwrap_or_else(|| {
                (
                    self.trusted_cidrs
                        .read()
                        .expect("trusted-network lock poisoned")
                        .clone(),
                    self.trusted_proxies.clone(),
                )
            })
    }

    pub fn set_authenticated_network_policy(&self, networks: Vec<IpNet>, proxies: Vec<IpNet>) {
        *self
            .authenticated_network_policy
            .write()
            .expect("network policy lock poisoned") = Some((networks, proxies));
        self.remembered_policy_valid.store(true, Ordering::Relaxed);
    }

    pub fn apply_stored_proxies(&self, stored: Option<&str>) {
        if !self.authenticated_access_mode() || self.proxies_env_pinned() {
            return;
        }
        let parsed = stored.map(parse_trusted_networks_json).transpose();
        let valid = parsed.is_ok() && self.remembered_policy_valid();
        self.set_authenticated_network_policy(
            self.trusted_cidrs(),
            parsed.ok().flatten().unwrap_or_default(),
        );
        self.remembered_policy_valid.store(valid, Ordering::Relaxed);
    }

    // Whether the operator's browser-access policy has been settled — by a
    // stored access mode, or by an environment that pins the trust list.
    //
    // The gate that keeps a configured install from re-offering the first-run
    // wizard to browsers it does not trust. Without it, "no credentials and
    // not a trusted peer" reads identically for a never-configured instance
    // and for a configured no-login one, and the second is then stuck: the
    // wizard renders on every visit and its endpoint refuses every submit.
    pub fn security_configured(&self) -> bool {
        self.security_configured.load(Ordering::Relaxed)
    }

    // Record that the browser-access policy is settled, visible to every clone
    // of this config immediately. Called by the two writers that can settle it
    // at runtime: the first-run wizard and the access-policy mutation.
    pub fn mark_security_configured(&self) {
        self.security_configured.store(true, Ordering::Relaxed);
    }

    // Whether the MCP endpoint answers: `WEAVER_MCP_ENABLED` while set,
    // otherwise the stored switch, which is on unless the operator turned it
    // off. A read of in-memory state, cheap enough for every request.
    pub fn mcp_enabled(&self) -> bool {
        self.mcp_enabled_env
            .unwrap_or_else(|| self.stored_mcp_enabled())
    }

    // The stored switch, whatever the environment forces.
    pub fn stored_mcp_enabled(&self) -> bool {
        self.mcp_enabled_stored.load(Ordering::Relaxed)
    }

    // Record a stored switch the operator just saved, visible to every clone.
    pub fn set_stored_mcp_enabled(&self, enabled: bool) {
        self.mcp_enabled_stored.store(enabled, Ordering::Relaxed);
    }

    // Save the switch with `write` and publish it, as one step: two saves
    // never interleave, so the value in memory is the one written last, and
    // a failed write leaves the endpoint as it was. `write` blocks; call
    // this off the async runtime.
    pub fn save_stored_mcp_enabled<E>(
        &self,
        enabled: bool,
        write: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        let _saving = self
            .mcp_enabled_save
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        write()?;
        self.set_stored_mcp_enabled(enabled);
        Ok(())
    }

    // Settle the stored switch once the database is readable. Absent is on.
    // A value other than `true` or `false` turns the endpoint off with a
    // warning: only the switch's own mutation writes it, so anything else is
    // damage, and the endpoint fails closed until the operator saves again.
    pub fn apply_stored_mcp_enabled(&self, stored: Option<&str>) {
        let enabled = match stored.map(str::trim) {
            None => true,
            Some("true") => true,
            Some("false") => false,
            Some(_) => {
                tracing::warn!(
                    "stored {SETTING_MCP_ENABLED} is not true or false; the MCP endpoint is off"
                );
                false
            }
        };
        self.set_stored_mcp_enabled(enabled);
    }

    pub fn has_trusted_cidrs(&self) -> bool {
        !self.trusted_cidrs().is_empty()
    }

    // Whether this process requires credentials for every browser
    // administrator session.
    pub fn authenticated_access_mode(&self) -> bool {
        self.authenticated_access_mode.load(Ordering::Relaxed)
    }

    // Whether the operator explicitly requested authenticated access at startup.
    pub fn access_mode_env_pinned(&self) -> bool {
        self.access_mode_env_pinned
    }

    // Resolve the authenticated policy after the settings table is readable.
    // Environment has precedence; otherwise a missing legacy access setting
    // is a fresh authenticated install and an explicit revision preserves a
    // completed migration. Existing explicit access modes retain legacy
    // semantics until the operator migrates them.
    pub fn apply_stored_access_policy_revision(
        &self,
        legacy_access_mode: Option<&str>,
        policy_revision: Option<&str>,
        existing_install: bool,
    ) {
        if self.access_mode_env_pinned {
            return;
        }
        self.authenticated_access_mode.store(
            (!existing_install && legacy_access_mode.is_none())
                || policy_revision == Some(AUTHENTICATED_POLICY_REVISION),
            Ordering::Relaxed,
        );
    }

    // Record that the configured address could not be bound and the process
    // is serving on loopback instead.
    pub fn note_bind_fallback(&mut self, reason: String) {
        self.http_bind_address = DEFAULT_HTTP_BIND_ADDRESS;
        self.bind_fallback = Some(reason);
    }

    pub fn exposes_admin_without_login(&self, login_enabled: bool) -> bool {
        !self.authenticated_access_mode()
            && !login_enabled
            && !ip_is_loopback(self.http_bind_address)
    }

    pub fn is_http_authority_allowed(&self, authority: &HttpAuthority) -> bool {
        if self.authenticated_access_mode() && self.http_allowed_hosts.is_empty() {
            return true;
        }
        if authority.ip_literal || authority.host == "localhost" {
            return true;
        }

        self.http_allowed_hosts.iter().any(|allowed| {
            allowed.host == authority.host
                && allowed.port.is_none_or(|port| authority.port == Some(port))
        })
    }

    pub fn strict_security_violation(&self, login_enabled: bool) -> Option<String> {
        if self.strict_security && self.has_trusted_cidrs() && !self.authenticated_access_mode() {
            // Names the layer the trust actually came from, so the operator
            // debugs the thing they touched rather than a variable they never
            // set.
            let origin = if self.trust_env_pinned {
                format!("non-empty {ENV_TRUSTED_CIDRS}")
            } else {
                format!("a trusting stored {SETTING_ACCESS_MODE} setting")
            };
            return Some(format!("{ENV_STRICT_SECURITY}=1 refuses {origin}"));
        }
        if self.strict_security && self.exposes_admin_without_login(login_enabled) {
            let origin = match self.bind_address_source {
                BindAddressSource::Environment => format!("{ENV_HTTP_BIND_ADDRESS}="),
                BindAddressSource::Setting => {
                    format!("the stored {SETTING_HTTP_BIND_ADDRESS} setting ")
                }
                BindAddressSource::Default => String::new(),
            };
            return Some(format!(
                "{ENV_STRICT_SECURITY}=1 refuses binding {origin}{} without login auth enabled",
                self.http_bind_address
            ));
        }
        None
    }

    // Returns whether the immediate socket peer is inside an explicitly
    // trusted network, ignoring forwarding headers entirely.
    //
    // The raw socket test. Browser admission goes through
    // [`Self::is_trusted_client`] instead, which asks the same question about
    // the address the request is actually attributed to.
    pub fn is_trusted_peer(&self, peer: Option<SocketAddr>) -> bool {
        let Some(peer) = peer else {
            return false;
        };
        self.trusts_ip(canonical_ip(peer.ip()))
    }

    // Returns whether the address this request is attributed to is inside an
    // explicitly trusted network.
    //
    // This is what an operator means when they configure a trusted CIDR: the
    // machine the browser is on. Behind no proxy the answer is identical to
    // [`Self::is_trusted_peer`], because resolution falls back to the socket
    // peer whenever there is nothing trustworthy to prefer over it.
    pub fn is_trusted_client(&self, peer: Option<SocketAddr>, headers: &HeaderMap) -> bool {
        let Some(ip) = self.resolve_client_ip(peer, headers) else {
            return false;
        };
        self.trusts_ip(ip)
    }

    fn trusts_ip(&self, ip: IpAddr) -> bool {
        self.trusted_cidrs()
            .iter()
            .any(|network| network.contains(&ip))
    }

    // Whether a browser page at `origin` may open this server's GraphQL socket.
    //
    // Cookies ride along on a socket upgrade from any page on the same site,
    // so the initiating page has to be this application, which only ever
    // serves its own bundled UI: the host the request was addressed to, the
    // host a configured proxy says it was addressed to, or a host the operator
    // named for this server.
    pub fn is_websocket_origin_allowed(
        &self,
        origin: &str,
        request_host: Option<&HttpAuthority>,
        peer: Option<SocketAddr>,
        headers: &HeaderMap,
    ) -> bool {
        let Some(page) = PageOrigin::parse(origin) else {
            return false;
        };
        if request_host.is_some_and(|host| page.is_served_at(host)) {
            return true;
        }
        if peer.is_some_and(|peer| self.is_trusted_proxy(peer.ip()))
            && forwarded_host(headers).is_some_and(|host| page.is_served_at(&host))
        {
            return true;
        }
        self.http_allowed_hosts.iter().any(|allowed| {
            allowed.host == page.authority.host
                && allowed
                    .port
                    .is_none_or(|port| page.authority.port == Some(port))
        })
    }

    // The user a trusted reverse proxy says it signed in, read from the header
    // `WEAVER_TRUSTED_AUTH_HEADER` names.
    //
    // Believed only under the authenticated access policy and only from an
    // immediate socket peer in `WEAVER_TRUSTED_AUTH_PROXIES`. From any other
    // peer the header is ignored, so a browser cannot vouch for itself by
    // sending it, and forwarding headers never make a peer an auth proxy. The
    // proxy must replace or strip the header on every request it forwards.
    // The request's host has passed the host check before this is asked.
    //
    // A value from an auth proxy that is not one clean name vouches for
    // nobody, and is logged, without the value, at most once a minute.
    pub fn proxy_authenticated_user(
        &self,
        peer: Option<SocketAddr>,
        headers: &HeaderMap,
    ) -> Option<String> {
        let name = self.trusted_auth_header.as_ref()?;
        if !self.authenticated_access_mode() || !self.is_auth_proxy(peer?.ip()) {
            return None;
        }
        match proxy_user_from(headers.get_all(name).iter()) {
            Ok(user) => Some(user),
            Err(ProxyUserRefusal::Missing) => None,
            Err(refusal) => {
                if self.take_refusal_log_slot(std::time::Instant::now()) {
                    tracing::warn!(
                        header = %name,
                        reason = refusal.reason(),
                        "the trusted auth proxy sent a user header that names nobody"
                    );
                }
                None
            }
        }
    }

    // Whether a refused user header may be logged at `now`, at most once per
    // interval.
    fn take_refusal_log_slot(&self, now: std::time::Instant) -> bool {
        let mut last = self
            .proxy_user_refusal_logged
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if last.is_some_and(|last| now.duration_since(last) < PROXY_USER_REFUSAL_LOG_INTERVAL) {
            return false;
        }
        *last = Some(now);
        true
    }

    // Whether proxy sign-in is configured and the access policy lets it open
    // sessions.
    pub fn proxy_sign_in_enabled(&self) -> bool {
        self.trusted_auth_header.is_some()
            && !self.trusted_auth_proxies.is_empty()
            && self.authenticated_access_mode()
    }

    // Returns whether this address is a peer named in
    // `WEAVER_TRUSTED_AUTH_PROXIES`.
    pub fn is_auth_proxy(&self, ip: IpAddr) -> bool {
        let ip = canonical_ip(ip);
        self.trusted_auth_proxies
            .iter()
            .any(|network| network.contains(&ip))
    }

    // Returns whether this address is a proxy the operator named in
    // `WEAVER_TRUSTED_PROXIES`.
    pub fn is_trusted_proxy(&self, ip: IpAddr) -> bool {
        let ip = canonical_ip(ip);
        self.trusted_proxies()
            .iter()
            .any(|network| network.contains(&ip))
    }

    // The address a request is attributed to: the socket peer, unless that
    // peer is a configured proxy, in which case the client its forwarding
    // headers name.
    //
    // Trusted hops are peeled off the RIGHT of `X-Forwarded-For` — the end a
    // proxy appends to — so a browser that sends its own header cannot name
    // itself: whatever it invents sits to the left of the entry the proxy
    // recorded, and the rightmost untrusted hop wins. A chain that is
    // missing, malformed, or entirely trusted falls back to the socket peer
    // rather than guessing, which is the same answer this returned before
    // proxies were configurable at all.
    pub fn resolve_client_ip(
        &self,
        peer: Option<SocketAddr>,
        headers: &HeaderMap,
    ) -> Option<IpAddr> {
        self.resolve_client_ip_with_proxies(peer, headers, &self.trusted_proxies())
    }

    pub fn resolve_client_ip_with_proxies(
        &self,
        peer: Option<SocketAddr>,
        headers: &HeaderMap,
        proxies: &[IpNet],
    ) -> Option<IpAddr> {
        let is_proxy = |ip| proxies.iter().any(|network| network.contains(&ip));
        let peer_ip = canonical_ip(peer?.ip());
        if !is_proxy(peer_ip) {
            return Some(peer_ip);
        }

        let Ok(mut chain) = forwarded_for_chain(headers) else {
            return (!self.authenticated_access_mode()).then_some(peer_ip);
        };
        if chain.is_empty() {
            if self.authenticated_access_mode() {
                return None;
            }
            // No `X-Forwarded-For` at all: honor what some proxies send
            // instead. `X-Real-IP` is one address with no chain to verify, but
            // this is only ever reached from a box the operator named, so
            // believing it is the same trust decision they already made.
            // `Forwarded` is a chain, peeled from the right like
            // `X-Forwarded-For`.
            if let Some(ip) = real_ip(headers) {
                return Some(ip);
            }
            return Some(forwarded_client(headers, peer_ip, is_proxy).unwrap_or(peer_ip));
        }
        chain.push(peer_ip);
        while chain.last().is_some_and(|hop| is_proxy(*hop)) {
            chain.pop();
        }
        match chain.last().copied() {
            Some(client) => Some(client),
            None if self.authenticated_access_mode() => None,
            None => Some(peer_ip),
        }
    }

    // Returns whether this request carried forwarding headers that were
    // deliberately not believed, because its socket peer is not a configured
    // proxy.
    //
    // The one signal that separates "your proxy is not configured" from "your
    // address is genuinely outside the trust list". Both look like the same
    // refusal from the browser's side, and only the first has a fix the
    // operator can act on.
    pub fn forwarding_headers_ignored(
        &self,
        peer: Option<SocketAddr>,
        headers: &HeaderMap,
    ) -> bool {
        has_forwarding_headers(headers)
            && !peer.is_some_and(|peer| self.is_trusted_proxy(peer.ip()))
    }
}

const FORWARDED_FOR_HEADER: &str = "x-forwarded-for";
const REAL_IP_HEADER: &str = "x-real-ip";

// Ceiling on hops read from one request's chain. Real deployments stack a
// handful; anything past this is a client behind a trusted proxy trying to
// make Weaver allocate on its behalf, and is discarded as malformed.
const MAX_FORWARDED_HOPS: usize = 32;

// Every hop named by every `X-Forwarded-For` header, left to right.
//
// `Err` means the chain is malformed. Callers fall back to the socket peer on
// that, rather than using the entries they could parse: half a chain cannot
// be peeled from the right, and pretending otherwise is how a forged prefix
// would be believed.
fn forwarded_for_chain(headers: &HeaderMap) -> Result<Vec<IpAddr>, ()> {
    let mut hops = Vec::new();
    for value in headers.get_all(FORWARDED_FOR_HEADER) {
        let value = value.to_str().map_err(|_| ())?;
        for token in value.split(',') {
            if token.trim().is_empty() {
                return Err(());
            }
            if hops.len() == MAX_FORWARDED_HOPS {
                return Err(());
            }
            hops.push(parse_forwarded_token(token).ok_or(())?);
        }
    }
    Ok(hops)
}

// The client address from `X-Real-IP`, for proxies that send it and no
// `X-Forwarded-For`.
fn real_ip(headers: &HeaderMap) -> Option<IpAddr> {
    headers
        .get(REAL_IP_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_forwarded_token)
}

// The client an RFC 7239 `Forwarded` chain names, for proxies that send it
// and no `X-Forwarded-For`.
//
// Every element of every `Forwarded` header is one hop, left to right, and
// trusted hops are peeled off the right, the end a proxy appends to. The
// rightmost untrusted hop decides. When that hop names no usable address (no
// `for=`, `unknown`, an obfuscated identifier), or the chain is malformed or
// too long, the answer is `None` and the caller keeps the socket peer: an
// entry further left was written by someone no trusted proxy vouched for.
fn forwarded_client(
    headers: &HeaderMap,
    peer_ip: IpAddr,
    is_proxy: impl Fn(IpAddr) -> bool,
) -> Option<IpAddr> {
    let mut hops: Vec<Option<IpAddr>> = Vec::new();
    for value in headers.get_all(http::header::FORWARDED) {
        let value = value.to_str().ok()?;
        for element in value.split(',') {
            if hops.len() == MAX_FORWARDED_HOPS {
                return None;
            }
            hops.push(element.split(';').find_map(|pair| {
                let (name, raw) = pair.split_once('=')?;
                name.trim()
                    .eq_ignore_ascii_case("for")
                    .then(|| parse_forwarded_token(raw))
                    .flatten()
            }));
        }
    }
    hops.push(Some(peer_ip));
    while hops.last().is_some_and(|hop| hop.is_some_and(&is_proxy)) {
        hops.pop();
    }
    hops.last().copied().flatten()
}

// A browser `Origin`, reduced to the authority it was served from.
struct PageOrigin {
    // Always carries a port: the explicit one, or the scheme's default.
    authority: HttpAuthority,
    default_port: u16,
}

impl PageOrigin {
    fn parse(origin: &str) -> Option<Self> {
        let url = Url::parse(origin).ok()?;
        let default_port = match url.scheme() {
            "http" => 80,
            "https" => 443,
            _ => return None,
        };
        if url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
            return None;
        }
        let port = url.port().unwrap_or(default_port);
        let authority = HttpAuthority::parse(&format!("{}:{port}", url.host_str()?)).ok()?;
        Some(Self {
            authority,
            default_port,
        })
    }

    // Whether a request addressed to `host` reached the server this page came
    // from. Browsers leave the scheme's default port out of `Host`.
    fn is_served_at(&self, host: &HttpAuthority) -> bool {
        self.authority.host == host.host
            && self.authority.port == Some(host.port.unwrap_or(self.default_port))
    }
}

// The host the client addressed, as the nearest proxy reported it: the first
// entry of the first `X-Forwarded-Host`.
fn forwarded_host(headers: &HeaderMap) -> Option<HttpAuthority> {
    let mut values = headers.get_all("x-forwarded-host").iter();
    let value = values.next()?.to_str().ok()?;
    let first = value.split(',').next()?;
    HttpAuthority::parse(first).ok()
}

// Whether anything in this request looks like it came through a proxy.
//
// Wider than the headers resolution actually reads, because this only decides
// whether to tell an operator that a proxy is in the path — a proxy that sets
// nothing but `X-Forwarded-Proto` still leaves them stuck on the same page.
fn has_forwarding_headers(headers: &HeaderMap) -> bool {
    headers.contains_key(FORWARDED_FOR_HEADER)
        || headers.contains_key(REAL_IP_HEADER)
        || headers.contains_key(http::header::FORWARDED)
        || headers.contains_key("x-forwarded-host")
        || headers.contains_key("x-forwarded-proto")
}

// One forwarding-header address: bare, `host:port`, or bracketed IPv6, which
// are the three shapes RFC 7239 and the `X-` headers put in the field.
// Returned canonical so an IPv4-mapped hop compares equal to the same address
// written plainly.
fn parse_forwarded_token(raw: &str) -> Option<IpAddr> {
    let token = raw.trim().trim_matches('"');
    if token.is_empty() || token.eq_ignore_ascii_case("unknown") {
        return None;
    }
    let ip = token
        .parse::<IpAddr>()
        .ok()
        .or_else(|| token.parse::<SocketAddr>().ok().map(|addr| addr.ip()))
        .or_else(|| {
            let bracketed = token.strip_prefix('[')?;
            let end = bracketed.find(']')?;
            bracketed[..end].parse::<IpAddr>().ok()
        })?;
    Some(canonical_ip(ip))
}

impl Default for RuntimeSecurityConfig {
    fn default() -> Self {
        Self {
            http_bind_address: DEFAULT_HTTP_BIND_ADDRESS,
            bind_address_source: BindAddressSource::Default,
            http_allowed_hosts: Vec::new(),
            metrics_auth_required: true,
            cors_allowed_origins: Vec::new(),
            secure_cookies: false,
            backup_upload_limit_bytes: DEFAULT_BACKUP_UPLOAD_LIMIT_BYTES,
            nzb_upload_limit_bytes: DEFAULT_NZB_UPLOAD_LIMIT_BYTES,
            nzb_decompressed_limit_bytes: DEFAULT_NZB_DECOMPRESSED_LIMIT_BYTES,
            rss_allow_private_network: true,
            strict_security: false,
            authenticated_access_mode: Arc::new(AtomicBool::new(false)),
            remembered_policy_valid: Arc::new(AtomicBool::new(true)),
            access_mode_env_pinned: false,
            trusted_cidrs: Arc::new(RwLock::new(Vec::new())),
            authenticated_network_policy: Arc::new(RwLock::new(None)),
            network_policy_update_lock: Arc::new(tokio::sync::Mutex::new(())),
            trust_changes: Arc::new(tokio::sync::watch::Sender::new(())),
            trusted_proxies: Vec::new(),
            trusted_auth_header: None,
            trusted_auth_proxies: Vec::new(),
            proxy_user_refusal_logged: Arc::new(Mutex::new(None)),
            security_configured: Arc::new(AtomicBool::new(false)),
            trust_env_pinned: false,
            bind_fallback: None,
            mcp_enabled_env: None,
            mcp_enabled_stored: Arc::new(AtomicBool::new(true)),
            mcp_enabled_save: Arc::new(Mutex::new(())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurityConfigError {
    message: String,
}

impl SecurityConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for SecurityConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SecurityConfigError {}

pub fn parse_bool_env(name: &str, default: bool) -> Result<bool, SecurityConfigError> {
    let Ok(value) = env::var(name) else {
        return Ok(default);
    };
    match value.trim().to_ascii_lowercase().as_str() {
        "" => Ok(default),
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(SecurityConfigError::new(format!(
            "{name} must be a boolean value (true/false, 1/0, yes/no, on/off)"
        ))),
    }
}

// A boolean variable that, while set, overrides a stored setting. Unset or
// blank is `None`; any other value that is not a boolean is refused, as
// `parse_bool_env` refuses it. Takes the raw value so tests never touch the
// process environment.
pub fn parse_optional_bool(
    name: &str,
    raw: Option<&str>,
) -> Result<Option<bool>, SecurityConfigError> {
    let Some(value) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(Some(true)),
        "0" | "false" | "no" | "off" => Ok(Some(false)),
        _ => Err(SecurityConfigError::new(format!(
            "{name} must be a boolean value (true/false, 1/0, yes/no, on/off)"
        ))),
    }
}

fn parse_http_allowed_hosts_env() -> Result<Vec<HttpAuthority>, SecurityConfigError> {
    let Ok(value) = env::var(ENV_HTTP_ALLOWED_HOSTS) else {
        return Ok(Vec::new());
    };
    if value.trim().is_empty() {
        return Ok(Vec::new());
    }

    value
        .split(',')
        .map(|entry| {
            let entry = entry.trim();
            if entry.is_empty() {
                return Err(SecurityConfigError::new(format!(
                    "{ENV_HTTP_ALLOWED_HOSTS} must not contain empty entries"
                )));
            }
            HttpAuthority::parse(entry).map_err(|_| {
                SecurityConfigError::new(format!(
                    "{ENV_HTTP_ALLOWED_HOSTS} contains invalid authority {entry:?}; use exact hostnames or host:port entries"
                ))
            })
        })
        .collect()
}

fn parse_authenticated_access_mode_env() -> Result<bool, SecurityConfigError> {
    let Ok(value) = env::var(ENV_ACCESS_MODE) else {
        return Ok(false);
    };
    if value.trim().is_empty() {
        return Ok(false);
    }
    if value == "authenticated" {
        Ok(true)
    } else {
        Err(SecurityConfigError::new(format!(
            "{ENV_ACCESS_MODE} must be exactly authenticated"
        )))
    }
}

fn parse_trusted_cidrs_env() -> Result<Vec<IpNet>, SecurityConfigError> {
    let Ok(value) = env::var(ENV_TRUSTED_CIDRS) else {
        return Ok(Vec::new());
    };
    if value.trim().is_empty() {
        return Ok(Vec::new());
    }

    value
        .split(',')
        .map(|entry| {
            let entry = entry.trim();
            if entry.is_empty() {
                return Err(SecurityConfigError::new(format!(
                    "{ENV_TRUSTED_CIDRS} must not contain empty entries"
                )));
            }
            entry.parse::<IpNet>().map_err(|_| {
                SecurityConfigError::new(format!(
                    "{ENV_TRUSTED_CIDRS} contains invalid CIDR {entry:?}"
                ))
            })
        })
        .collect()
}

// Parse `WEAVER_TRUSTED_PROXIES`: a comma-separated list of addresses or
// CIDRs naming the proxies whose forwarding headers may be believed.
//
// All-or-nothing like the trust list, and for a louder reason: a typo that
// was quietly skipped would leave the operator staring at the same refusal
// page with no sign that the variable they set was ignored. Refusing to start
// puts the bad entry in front of them instead.
fn parse_trusted_proxies_env() -> Result<Vec<IpNet>, SecurityConfigError> {
    parse_ip_list(
        ENV_TRUSTED_PROXIES,
        env::var(ENV_TRUSTED_PROXIES).ok().as_deref(),
    )
}

// Parse a comma-separated list of addresses and CIDRs named by the variable
// `name`. Takes the raw value so tests never touch the process environment.
pub fn parse_ip_list(name: &str, raw: Option<&str>) -> Result<Vec<IpNet>, SecurityConfigError> {
    let Some(value) = raw.filter(|value| !value.trim().is_empty()) else {
        return Ok(Vec::new());
    };
    value
        .split(',')
        .map(|entry| {
            let entry = entry.trim();
            if entry.is_empty() {
                return Err(SecurityConfigError::new(format!(
                    "{name} must not contain empty entries"
                )));
            }
            parse_ip_or_cidr(entry).ok_or_else(|| {
                SecurityConfigError::new(format!(
                    "{name} contains invalid address or CIDR {entry:?}"
                ))
            })
        })
        .collect()
}

// Proxy sign-in needs both the header and the peers that may send it. A list
// that reaches loopback also needs the allowed hosts: any page a browser
// loads under another name could otherwise reach a loopback proxy through
// DNS rebinding.
pub fn check_proxy_sign_in(
    header: Option<&HeaderName>,
    auth_proxies: &[IpNet],
    allowed_hosts: &[HttpAuthority],
) -> Result<(), SecurityConfigError> {
    match (header, auth_proxies.is_empty()) {
        (Some(_), true) => {
            return Err(SecurityConfigError::new(format!(
                "{ENV_TRUSTED_AUTH_HEADER} is set but {ENV_TRUSTED_AUTH_PROXIES} is not; name the proxies that may send the header, or unset both"
            )));
        }
        (None, false) => {
            return Err(SecurityConfigError::new(format!(
                "{ENV_TRUSTED_AUTH_PROXIES} is set but {ENV_TRUSTED_AUTH_HEADER} is not; name the header the proxy sets, or unset both"
            )));
        }
        _ => {}
    }
    let reaches_loopback = auth_proxies.iter().any(|network| {
        network.contains(&IpAddr::V4(Ipv4Addr::LOCALHOST))
            || network.contains(&IpAddr::V6(std::net::Ipv6Addr::LOCALHOST))
            || ip_is_loopback(network.network())
    });
    if reaches_loopback && allowed_hosts.is_empty() {
        return Err(SecurityConfigError::new(format!(
            "{ENV_TRUSTED_AUTH_PROXIES} includes a loopback address, which needs {ENV_HTTP_ALLOWED_HOSTS} to name the hosts this server answers to"
        )));
    }
    Ok(())
}

// Why a user header from an auth proxy names nobody.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyUserRefusal {
    Missing,
    Repeated,
    Empty,
    TooLong,
    NotUtf8,
    ControlCharacter,
    CommaJoined,
}

impl ProxyUserRefusal {
    pub fn reason(self) -> &'static str {
        match self {
            Self::Missing => "the header is missing",
            Self::Repeated => "the header was sent more than once",
            Self::Empty => "the value is empty",
            Self::TooLong => "the value is longer than 256 bytes",
            Self::NotUtf8 => "the value is not UTF-8",
            Self::ControlCharacter => "the value holds a control character",
            Self::CommaJoined => "the value holds a comma, as a joined header does",
        }
    }
}

// The one user name the header's values carry: a single value, UTF-8, at
// most `PROXY_USER_MAX_BYTES` after trimming, with no control character and
// no comma.
pub fn proxy_user_from<'a>(
    mut values: impl Iterator<Item = &'a http::HeaderValue>,
) -> Result<String, ProxyUserRefusal> {
    let value = values.next().ok_or(ProxyUserRefusal::Missing)?;
    if values.next().is_some() {
        return Err(ProxyUserRefusal::Repeated);
    }
    let user = std::str::from_utf8(value.as_bytes())
        .map_err(|_| ProxyUserRefusal::NotUtf8)?
        .trim();
    if user.is_empty() {
        return Err(ProxyUserRefusal::Empty);
    }
    if user.len() > PROXY_USER_MAX_BYTES {
        return Err(ProxyUserRefusal::TooLong);
    }
    if user.chars().any(char::is_control) {
        return Err(ProxyUserRefusal::ControlCharacter);
    }
    if user.contains(',') {
        return Err(ProxyUserRefusal::CommaJoined);
    }
    Ok(user.to_owned())
}

// Request headers that Weaver or its HTTP stack reads, and those a browser
// sets itself. Naming one as the proxy's user header would let a request
// vouch for itself, so they are refused, as is every name under a prefix
// only browsers or proxies send.
const RESERVED_AUTH_HEADERS: [&str; 43] = [
    // Read by Weaver.
    "accept",
    "accept-encoding",
    "authorization",
    "content-encoding",
    "content-length",
    "content-type",
    "cookie",
    "forwarded",
    "host",
    "origin",
    "referer",
    "x-api-key",
    "x-authorization",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
    "x-real-ip",
    "x-weaver-backup-token",
    "x-weaver-csrf",
    // Read by the HTTP stack.
    "connection",
    "expect",
    "keep-alive",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    // Set by browsers.
    "accept-charset",
    "accept-language",
    "cache-control",
    "date",
    "dnt",
    "if-match",
    "if-modified-since",
    "if-none-match",
    "if-range",
    "if-unmodified-since",
    "pragma",
    "priority",
    "range",
    "upgrade-insecure-requests",
    "user-agent",
    "via",
    "x-requested-with",
];

const RESERVED_AUTH_HEADER_PREFIXES: [&str; 3] = ["sec-", "proxy-", "access-control-"];

// Parse `WEAVER_TRUSTED_AUTH_HEADER`. Takes the raw value so tests never touch
// the process environment.
pub fn parse_trusted_auth_header(
    raw: Option<&str>,
) -> Result<Option<HeaderName>, SecurityConfigError> {
    let Some(value) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    let name = HeaderName::from_bytes(value.as_bytes()).map_err(|_| {
        SecurityConfigError::new(format!(
            "{ENV_TRUSTED_AUTH_HEADER} must be a header name, not {value:?}"
        ))
    })?;
    if RESERVED_AUTH_HEADERS.contains(&name.as_str())
        || RESERVED_AUTH_HEADER_PREFIXES
            .iter()
            .any(|prefix| name.as_str().starts_with(prefix))
    {
        return Err(SecurityConfigError::new(format!(
            "{ENV_TRUSTED_AUTH_HEADER} must not name {name}, which Weaver or the browser already uses"
        )));
    }
    Ok(Some(name))
}

fn parse_u64_env(name: &str, default: u64) -> Result<u64, SecurityConfigError> {
    let Ok(value) = env::var(name) else {
        return Ok(default);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(default);
    }
    trimmed
        .parse::<u64>()
        .map_err(|_| SecurityConfigError::new(format!("{name} must be an unsigned integer")))
}

fn parse_origin_list_env(name: &str) -> Result<Vec<String>, SecurityConfigError> {
    let Ok(value) = env::var(name) else {
        return Ok(Vec::new());
    };

    value
        .split(',')
        .map(str::trim)
        .filter(|origin| !origin.is_empty())
        .map(validate_exact_origin)
        .collect()
}

fn validate_exact_origin(origin: &str) -> Result<String, SecurityConfigError> {
    let url = Url::parse(origin).map_err(|_| {
        SecurityConfigError::new(format!(
            "{ENV_CORS_ALLOWED_ORIGINS} contains invalid origin {origin:?}"
        ))
    })?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || origin.ends_with('/')
    {
        return Err(SecurityConfigError::new(format!(
            "{ENV_CORS_ALLOWED_ORIGINS} entries must be exact http(s) origins like http://localhost:5173"
        )));
    }
    Ok(origin.to_string())
}

pub fn is_blocked_egress_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_loopback()
                || ip.is_private()
                || ip.is_link_local()
                || ip.is_multicast()
                || ip.is_unspecified()
        }
        IpAddr::V6(ip) => {
            if let Some(ipv4) = ip.to_ipv4_mapped() {
                return is_blocked_egress_ip(IpAddr::V4(ipv4));
            }
            ip.is_loopback()
                || ip.is_unique_local()
                || ip.is_unicast_link_local()
                || ip.is_multicast()
                || ip.is_unspecified()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, OnceLock};

    #[test]
    fn the_mcp_variable_is_unset_blank_or_a_boolean() {
        assert_eq!(parse_optional_bool(ENV_MCP_ENABLED, None), Ok(None));
        assert_eq!(parse_optional_bool(ENV_MCP_ENABLED, Some("  ")), Ok(None));
        for on in ["1", "true", "TRUE", " yes ", "on"] {
            assert_eq!(
                parse_optional_bool(ENV_MCP_ENABLED, Some(on)),
                Ok(Some(true))
            );
        }
        for off in ["0", "false", "False", "no", "off"] {
            assert_eq!(
                parse_optional_bool(ENV_MCP_ENABLED, Some(off)),
                Ok(Some(false))
            );
        }
        assert!(parse_optional_bool(ENV_MCP_ENABLED, Some("disabled")).is_err());
    }

    #[test]
    fn the_mcp_variable_wins_over_the_stored_switch() {
        let mut security = RuntimeSecurityConfig::default();
        assert!(security.mcp_enabled(), "on by default");
        security.apply_stored_mcp_enabled(Some("false"));
        assert!(!security.mcp_enabled());
        security.mcp_enabled_env = Some(true);
        assert!(security.mcp_enabled(), "forced on over a stored off");
        assert!(!security.stored_mcp_enabled());
        security.mcp_enabled_env = Some(false);
        security.apply_stored_mcp_enabled(Some("true"));
        assert!(!security.mcp_enabled(), "forced off over a stored on");
        security.mcp_enabled_env = None;
        assert!(security.mcp_enabled());
    }

    #[test]
    fn a_stored_mcp_switch_is_shared_and_fails_closed() {
        let security = RuntimeSecurityConfig::default();
        let clone = security.clone();
        security.set_stored_mcp_enabled(false);
        assert!(!clone.mcp_enabled(), "every clone sees a saved change");
        security.apply_stored_mcp_enabled(None);
        assert!(clone.mcp_enabled(), "absent is on");
        security.apply_stored_mcp_enabled(Some("maybe"));
        assert!(!clone.mcp_enabled(), "damage turns it off");
    }

    #[test]
    fn a_failed_save_of_the_mcp_switch_leaves_it_as_it_was() {
        let security = RuntimeSecurityConfig::default();
        assert_eq!(
            security.save_stored_mcp_enabled(false, || Err("no disk")),
            Err("no disk")
        );
        assert!(security.stored_mcp_enabled());
        assert_eq!(
            security.save_stored_mcp_enabled(false, || Ok::<(), ()>(())),
            Ok(())
        );
        assert!(!security.stored_mcp_enabled());
    }

    #[test]
    fn the_mcp_switch_in_memory_is_the_one_saved_last() {
        // A second save begun while the first is between its write and its
        // publication writes, and publishes, only after the first has
        // published.
        let security = RuntimeSecurityConfig::default();
        security.set_stored_mcp_enabled(false);
        let written = Arc::new(Mutex::new(Vec::new()));
        let second = Mutex::new(None);
        security
            .save_stored_mcp_enabled(true, || {
                written.lock().unwrap().push(true);
                let (security, written) = (security.clone(), written.clone());
                *second.lock().unwrap() = Some(std::thread::spawn(move || {
                    security.save_stored_mcp_enabled(false, || {
                        written.lock().unwrap().push(false);
                        Ok::<(), ()>(())
                    })
                }));
                Ok::<(), ()>(())
            })
            .unwrap();
        second
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .join()
            .unwrap()
            .unwrap();
        assert_eq!(*written.lock().unwrap(), [true, false]);
        assert!(
            !security.stored_mcp_enabled(),
            "the last save is the one held"
        );
    }

    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

    fn clear_env() {
        for name in [
            ENV_HTTP_BIND_ADDRESS,
            ENV_HTTP_ALLOWED_HOSTS,
            ENV_METRICS_AUTH_REQUIRED,
            ENV_CORS_ALLOWED_ORIGINS,
            ENV_SECURE_COOKIES,
            ENV_BACKUP_UPLOAD_LIMIT_BYTES,
            ENV_NZB_UPLOAD_LIMIT_BYTES,
            ENV_NZB_DECOMPRESSED_LIMIT_BYTES,
            ENV_RSS_ALLOW_PRIVATE_NETWORK,
            ENV_STRICT_SECURITY,
            ENV_TRUSTED_CIDRS,
            ENV_TRUSTED_PROXIES,
            ENV_TRUSTED_AUTH_HEADER,
            ENV_ACCESS_MODE,
            ENV_MCP_ENABLED,
        ] {
            unsafe { env::remove_var(name) };
        }
    }

    #[test]
    fn bind_address_precedence_is_environment_then_setting_then_loopback() {
        // No environment, no setting: the safe default, and the UI may offer it.
        let (address, source) = resolve_bind_address(None, None).unwrap();
        assert_eq!(address, DEFAULT_HTTP_BIND_ADDRESS);
        assert_eq!(source, BindAddressSource::Default);
        assert!(source.is_editable());

        // A stored setting widens the binding without any environment help —
        // this is the path a desktop or Windows operator takes through the UI.
        let (address, source) = resolve_bind_address(None, Some("0.0.0.0")).unwrap();
        assert_eq!(address, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!(source, BindAddressSource::Setting);
        assert!(source.is_editable());

        // The environment wins over a stored setting, and the field goes
        // read-only: a container image pinning the address is describing its
        // deployment, and a stale stored value must not override it.
        let (address, source) = resolve_bind_address(Some("0.0.0.0"), Some("127.0.0.1")).unwrap();
        assert_eq!(address, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!(source, BindAddressSource::Environment);
        assert!(!source.is_editable());

        // Blank at either layer means "not configured", never an error.
        let (address, source) = resolve_bind_address(Some("   "), Some("")).unwrap();
        assert_eq!(address, DEFAULT_HTTP_BIND_ADDRESS);
        assert_eq!(source, BindAddressSource::Default);
    }

    #[test]
    fn an_unparsable_bind_address_names_the_layer_it_came_from() {
        let env_error = resolve_bind_address(Some("not-an-ip"), None).unwrap_err();
        assert!(
            env_error.to_string().contains(ENV_HTTP_BIND_ADDRESS),
            "an environment failure must name the variable: {env_error}"
        );

        let setting_error = resolve_bind_address(None, Some("not-an-ip")).unwrap_err();
        assert!(
            setting_error
                .to_string()
                .contains(SETTING_HTTP_BIND_ADDRESS),
            "a stored-setting failure must name the setting, not the variable \
             the operator never touched: {setting_error}"
        );
    }

    #[test]
    fn a_pinned_environment_address_ignores_the_stored_setting() {
        let mut config = RuntimeSecurityConfig {
            http_bind_address: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            bind_address_source: BindAddressSource::Environment,
            ..RuntimeSecurityConfig::default()
        };

        config.apply_stored_bind_address(Some("127.0.0.1"));

        assert_eq!(config.http_bind_address, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!(config.bind_address_source, BindAddressSource::Environment);

        // And a stored value only takes effect where the environment is silent.
        let mut config = RuntimeSecurityConfig::default();
        config.apply_stored_bind_address(Some("0.0.0.0"));
        assert_eq!(config.http_bind_address, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!(config.bind_address_source, BindAddressSource::Setting);
    }

    #[test]
    fn access_modes_resolve_to_their_trust_lists() {
        let config = RuntimeSecurityConfig::default();

        // Unset and login_required trust nothing.
        config.apply_stored_trust(None, None);
        assert!(config.trusted_cidrs().is_empty());
        config.apply_stored_trust(Some("login_required"), None);
        assert!(config.trusted_cidrs().is_empty());

        // no_login trusts loopback only — the credential-less install can
        // reach itself and nothing else can reach it.
        config.apply_stored_trust(Some("no_login"), None);
        let loopback_peer = "127.0.0.1:1".parse().unwrap();
        let lan_peer = "192.168.1.20:1".parse().unwrap();
        assert!(config.is_trusted_peer(Some(loopback_peer)));
        assert!(!config.is_trusted_peer(Some(lan_peer)));

        // except-local with no stored list gets the private-network preset.
        config.apply_stored_trust(Some("login_except_local"), None);
        assert!(config.is_trusted_peer(Some(lan_peer)));
        assert!(!config.is_trusted_peer(Some("203.0.113.9:1".parse().unwrap())));

        // A stored list narrows the preset.
        config.apply_stored_trust(Some("login_except_local"), Some(r#"["10.1.0.0/16"]"#));
        assert!(config.is_trusted_peer(Some("10.1.4.4:1".parse().unwrap())));
        assert!(!config.is_trusted_peer(Some(lan_peer)));

        // Trust fails CLOSED: garbage mode or garbage list trusts nothing.
        config.apply_stored_trust(Some("everyone"), None);
        assert!(config.trusted_cidrs().is_empty());
        config.apply_stored_trust(Some("login_except_local"), Some("not json"));
        assert!(config.trusted_cidrs().is_empty());
    }

    #[test]
    fn env_pinned_trust_ignores_stored_policy() {
        let config = RuntimeSecurityConfig {
            trust_env_pinned: true,
            ..RuntimeSecurityConfig::default()
        };
        config.set_trusted_cidrs(vec!["198.51.100.0/24".parse().unwrap()]);

        config.apply_stored_trust(Some("no_login"), None);

        // The env list survives; the stored mode changed nothing.
        assert!(config.is_trusted_peer(Some("198.51.100.7:1".parse().unwrap())));
        assert!(!config.is_trusted_peer(Some("127.0.0.1:1".parse().unwrap())));
    }

    #[test]
    fn a_parsed_stored_mode_marks_the_install_configured() {
        // The Loop-1 signal: "configured" must be answerable without asking
        // whether credentials exist or whether THIS peer is trusted, because a
        // no-login instance answers no to both from every outside browser.
        let config = RuntimeSecurityConfig::default();
        assert!(!config.security_configured());

        config.apply_stored_trust(None, None);
        assert!(
            !config.security_configured(),
            "a fresh install with no stored mode is not configured"
        );

        config.apply_stored_trust(Some("no_login"), None);
        assert!(config.security_configured());

        // An unparsable mode stays unconfigured, so the operator gets to
        // answer again instead of being locked out of the question.
        let config = RuntimeSecurityConfig::default();
        config.apply_stored_trust(Some("everyone"), None);
        assert!(!config.security_configured());
        assert!(config.trusted_cidrs().is_empty());
    }

    #[test]
    fn env_pinned_trust_counts_as_configured() {
        // `apply_stored_trust` early-returns for an env pin, and that path must
        // still settle the question: an environment-managed deployment declared
        // its policy in the deployment, so its visitors must never be offered a
        // wizard the endpoint would refuse.
        let config = RuntimeSecurityConfig {
            trust_env_pinned: true,
            ..RuntimeSecurityConfig::default()
        };
        assert!(!config.security_configured(), "premise: not yet settled");

        config.apply_stored_trust(None, None);

        assert!(config.security_configured());
    }

    #[test]
    fn configured_state_is_live_across_clones() {
        // Same requirement as the trust list: the wizard writes through one
        // clone and the next request arrives through another.
        let config = RuntimeSecurityConfig::default();
        let clone = config.clone();
        assert!(!clone.security_configured());

        config.mark_security_configured();

        assert!(clone.security_configured());
    }

    #[test]
    fn trust_changes_are_live_across_clones() {
        // The wizard's whole mechanism: a policy write in one clone must admit
        // the very next request arriving through another clone.
        let config = RuntimeSecurityConfig::default();
        let clone = config.clone();
        let peer = "127.0.0.1:1".parse().unwrap();
        assert!(!clone.is_trusted_peer(Some(peer)));

        config.apply_stored_trust(Some("no_login"), None);

        assert!(clone.is_trusted_peer(Some(peer)));
    }

    #[test]
    fn an_unbindable_stored_address_falls_back_instead_of_failing() {
        // The never-brick rule for the settlement half: an unparsable stored
        // value (hand-edited database, restore from another version) yields
        // loopback plus a recorded reason, never an error.
        let mut config = RuntimeSecurityConfig::default();
        config.apply_stored_bind_address(Some("not-an-address"));

        assert_eq!(config.http_bind_address, DEFAULT_HTTP_BIND_ADDRESS);
        assert_eq!(config.bind_address_source, BindAddressSource::Default);
        let reason = config.bind_fallback.as_deref().expect("fallback recorded");
        assert!(reason.contains(SETTING_HTTP_BIND_ADDRESS));
    }

    #[test]
    fn strict_security_messages_name_the_layer_that_caused_them() {
        // The S4 shape: a stored setting tripping strict security must not
        // blame an environment variable the operator never touched.
        let mut config = RuntimeSecurityConfig {
            strict_security: true,
            http_bind_address: "0.0.0.0".parse().unwrap(),
            bind_address_source: BindAddressSource::Setting,
            ..RuntimeSecurityConfig::default()
        };
        let message = config.strict_security_violation(false).expect("violation");
        assert!(
            message.contains(SETTING_HTTP_BIND_ADDRESS) && !message.contains("WEAVER_HTTP_BIND"),
            "stored-setting violation must name the setting: {message}"
        );

        config.bind_address_source = BindAddressSource::Environment;
        let message = config.strict_security_violation(false).expect("violation");
        assert!(
            message.contains(ENV_HTTP_BIND_ADDRESS),
            "environment violation must name the variable: {message}"
        );

        // And a trusting stored mode is named as such.
        config.bind_address_source = BindAddressSource::Default;
        config.http_bind_address = DEFAULT_HTTP_BIND_ADDRESS;
        config.set_trusted_cidrs(vec!["127.0.0.0/8".parse().unwrap()]);
        let message = config.strict_security_violation(true).expect("violation");
        assert!(
            message.contains(SETTING_ACCESS_MODE),
            "stored-trust violation must name the access-mode setting: {message}"
        );
    }

    #[test]
    fn security_env_defaults_match_plan() {
        let _guard = env_lock();
        clear_env();

        let config = RuntimeSecurityConfig::from_env().unwrap();

        assert_eq!(config.http_bind_address, DEFAULT_HTTP_BIND_ADDRESS);
        assert_eq!(config.http_bind_address, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert!(config.http_allowed_hosts.is_empty());
        assert!(config.trusted_cidrs().is_empty());
        assert!(config.metrics_auth_required);
        assert!(config.cors_allowed_origins.is_empty());
        assert!(!config.secure_cookies);
        assert_eq!(
            config.backup_upload_limit_bytes,
            DEFAULT_BACKUP_UPLOAD_LIMIT_BYTES
        );
        assert_eq!(
            config.nzb_upload_limit_bytes,
            DEFAULT_NZB_UPLOAD_LIMIT_BYTES
        );
        assert_eq!(
            config.nzb_decompressed_limit_bytes,
            DEFAULT_NZB_DECOMPRESSED_LIMIT_BYTES
        );
        assert!(config.rss_allow_private_network);
        assert!(!config.strict_security);
        assert!(!config.authenticated_access_mode());
        assert!(!config.security_configured());
    }

    #[test]
    fn authenticated_access_mode_is_an_explicit_single_value_opt_in() {
        let _guard = env_lock();
        clear_env();
        unsafe { env::set_var(ENV_ACCESS_MODE, "authenticated") };
        assert!(
            RuntimeSecurityConfig::from_env()
                .unwrap()
                .authenticated_access_mode()
        );

        unsafe { env::set_var(ENV_ACCESS_MODE, "") };
        assert!(
            !RuntimeSecurityConfig::from_env()
                .unwrap()
                .authenticated_access_mode()
        );
        unsafe { env::set_var(ENV_ACCESS_MODE, "login_required") };
        assert!(RuntimeSecurityConfig::from_env().is_err());
        clear_env();
    }

    #[test]
    fn security_env_can_disable_private_rss_fetching() {
        let _guard = env_lock();
        clear_env();
        unsafe {
            env::set_var(ENV_RSS_ALLOW_PRIVATE_NETWORK, "false");
        }

        let config = RuntimeSecurityConfig::from_env().unwrap();

        assert!(!config.rss_allow_private_network);
        clear_env();
    }

    #[test]
    fn security_env_accepts_bool_aliases_and_origins() {
        let _guard = env_lock();
        clear_env();
        unsafe {
            env::set_var(ENV_HTTP_BIND_ADDRESS, "127.0.0.1");
            env::set_var(
                ENV_HTTP_ALLOWED_HOSTS,
                "Weaver.Example.Test.,proxy.internal:8443",
            );
            env::set_var(ENV_METRICS_AUTH_REQUIRED, "off");
            env::set_var(
                ENV_CORS_ALLOWED_ORIGINS,
                "http://localhost:5173,https://dev.example.test",
            );
            env::set_var(ENV_SECURE_COOKIES, "yes");
            env::set_var(ENV_BACKUP_UPLOAD_LIMIT_BYTES, "10");
            env::set_var(ENV_NZB_UPLOAD_LIMIT_BYTES, "11");
            env::set_var(ENV_NZB_DECOMPRESSED_LIMIT_BYTES, "12");
            env::set_var(ENV_RSS_ALLOW_PRIVATE_NETWORK, "1");
            env::set_var(ENV_STRICT_SECURITY, "on");
        }

        let config = RuntimeSecurityConfig::from_env().unwrap();

        assert_eq!(config.http_bind_address, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(
            config.http_allowed_hosts,
            vec![
                HttpAuthority::parse("weaver.example.test").unwrap(),
                HttpAuthority::parse("proxy.internal:8443").unwrap(),
            ]
        );
        assert!(!config.metrics_auth_required);
        assert_eq!(
            config.cors_allowed_origins,
            vec!["http://localhost:5173", "https://dev.example.test"]
        );
        assert!(config.secure_cookies);
        assert_eq!(config.backup_upload_limit_bytes, 10);
        assert_eq!(config.nzb_upload_limit_bytes, 11);
        assert_eq!(config.nzb_decompressed_limit_bytes, 12);
        assert!(config.rss_allow_private_network);
        assert!(config.strict_security);

        clear_env();
    }

    #[test]
    fn security_env_allows_explicit_all_interfaces_bind() {
        let _guard = env_lock();
        clear_env();
        unsafe {
            env::set_var(ENV_HTTP_BIND_ADDRESS, "0.0.0.0");
        }

        let config = RuntimeSecurityConfig::from_env().unwrap();

        assert_eq!(config.http_bind_address, IpAddr::V4(Ipv4Addr::UNSPECIFIED));

        clear_env();
    }

    #[test]
    fn open_admin_warning_predicate_tracks_bind_and_login() {
        let default = RuntimeSecurityConfig::default();
        assert!(!default.exposes_admin_without_login(false));
        assert!(!default.exposes_admin_without_login(true));

        let exposed = RuntimeSecurityConfig {
            http_bind_address: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            ..RuntimeSecurityConfig::default()
        };
        assert!(exposed.exposes_admin_without_login(false));
    }

    #[test]
    fn ipv4_mapped_loopback_classifies_as_this_machine() {
        // The S7 shape: a dual-stack listener reports the machine's own
        // browser as ::ffff:127.0.0.1, which IpAddr::is_loopback() denies.
        let mapped_loopback: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        assert!(!mapped_loopback.is_loopback(), "premise of this test");
        assert_eq!(
            canonical_ip(mapped_loopback),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
        assert!(ip_is_loopback(mapped_loopback));

        // Everything else passes through untouched.
        for value in ["127.0.0.1", "::1", "2001:db8::1", "192.168.1.5"] {
            let ip: IpAddr = value.parse().unwrap();
            assert_eq!(canonical_ip(ip), ip, "rewrote {value}");
        }
        assert!(ip_is_loopback("::1".parse().unwrap()));
        assert!(!ip_is_loopback("::ffff:192.168.1.5".parse().unwrap()));

        // A mapped loopback bind is neither exposed nor a strict violation…
        let mapped = RuntimeSecurityConfig {
            http_bind_address: mapped_loopback,
            strict_security: true,
            ..RuntimeSecurityConfig::default()
        };
        assert!(!mapped.exposes_admin_without_login(false));
        assert!(mapped.strict_security_violation(false).is_none());

        // …while a mapped ROUTABLE address is still both.
        let mapped_lan = RuntimeSecurityConfig {
            http_bind_address: "::ffff:192.168.1.5".parse().unwrap(),
            strict_security: true,
            ..RuntimeSecurityConfig::default()
        };
        assert!(mapped_lan.exposes_admin_without_login(false));
        assert!(mapped_lan.strict_security_violation(false).is_some());
    }

    #[test]
    fn strict_security_refuses_exposed_admin_without_login() {
        let exposed = RuntimeSecurityConfig {
            http_bind_address: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            strict_security: true,
            ..RuntimeSecurityConfig::default()
        };

        assert!(exposed.strict_security_violation(false).is_some());
        assert!(exposed.strict_security_violation(true).is_none());

        let loopback = RuntimeSecurityConfig {
            http_bind_address: IpAddr::V4(Ipv4Addr::LOCALHOST),
            strict_security: true,
            ..RuntimeSecurityConfig::default()
        };
        assert!(loopback.strict_security_violation(false).is_none());
    }

    #[test]
    fn trusted_cidrs_parse_and_match_immediate_peer_only() {
        let _guard = env_lock();
        clear_env();
        unsafe {
            env::set_var(
                ENV_TRUSTED_CIDRS,
                " 10.0.0.0/8 , 2001:db8::/32 , 192.168.0.0/16 ",
            );
        }

        let config = RuntimeSecurityConfig::from_env().unwrap();
        assert_eq!(config.trusted_cidrs().len(), 3);
        // An env pin is a declared policy from the first instant, before the
        // database is even open.
        assert!(config.trust_env_pinned && config.security_configured());
        assert!(config.is_trusted_peer(Some("10.42.0.1:1234".parse().unwrap())));
        assert!(config.is_trusted_peer(Some("[2001:db8::42]:1234".parse().unwrap())));
        assert!(config.is_trusted_peer(Some("[::ffff:192.168.3.4]:1234".parse().unwrap())));
        assert!(!config.is_trusted_peer(Some("172.16.0.1:1234".parse().unwrap())));
        assert!(!config.is_trusted_peer(None));

        clear_env();
    }

    #[test]
    fn trusted_cidrs_reject_empty_invalid_and_non_cidr_entries() {
        let _guard = env_lock();
        clear_env();

        for value in ["10.0.0.0/8,,192.168.0.0/16", "not-a-cidr", "10.0.0.1"] {
            unsafe { env::set_var(ENV_TRUSTED_CIDRS, value) };
            assert!(
                RuntimeSecurityConfig::from_env().is_err(),
                "accepted {value}"
            );
            clear_env();
        }
    }

    #[test]
    fn strict_security_rejects_legacy_cidr_authority_after_policy_resolution() {
        let _guard = env_lock();
        clear_env();
        unsafe {
            env::set_var(ENV_STRICT_SECURITY, "1");
            env::set_var(ENV_TRUSTED_CIDRS, "127.0.0.0/8");
        }
        let security = RuntimeSecurityConfig::from_env().unwrap();
        security.apply_stored_access_policy_revision(Some("login_except_local"), None, true);
        assert!(security.strict_security_violation(true).is_some());
        security.apply_stored_access_policy_revision(
            Some("login_required"),
            Some(AUTHENTICATED_POLICY_REVISION),
            true,
        );
        assert!(security.strict_security_violation(true).is_none());
        clear_env();
    }

    #[test]
    fn security_env_rejects_invalid_values() {
        let _guard = env_lock();
        clear_env();

        unsafe { env::set_var(ENV_METRICS_AUTH_REQUIRED, "maybe") };
        assert!(RuntimeSecurityConfig::from_env().is_err());
        clear_env();

        unsafe { env::set_var(ENV_BACKUP_UPLOAD_LIMIT_BYTES, "-1") };
        assert!(RuntimeSecurityConfig::from_env().is_err());
        clear_env();

        unsafe { env::set_var(ENV_HTTP_BIND_ADDRESS, "localhost") };
        assert!(RuntimeSecurityConfig::from_env().is_err());
        clear_env();

        unsafe { env::set_var(ENV_CORS_ALLOWED_ORIGINS, "http://localhost:5173/path") };
        assert!(RuntimeSecurityConfig::from_env().is_err());
        clear_env();

        for value in [
            "example.test,,proxy.test",
            "https://example.test",
            "*.example.test",
            "user@example.test",
            "[::1",
            "example.test:not-a-port",
            "example.test:65536",
            "[::1]:not-a-port",
        ] {
            unsafe { env::set_var(ENV_HTTP_ALLOWED_HOSTS, value) };
            assert!(
                RuntimeSecurityConfig::from_env().is_err(),
                "accepted {value}"
            );
            clear_env();
        }
    }

    #[test]
    fn http_authority_policy_is_exact_and_port_aware() {
        let config = RuntimeSecurityConfig {
            http_allowed_hosts: vec![
                HttpAuthority::parse("weaver.example.test").unwrap(),
                HttpAuthority::parse("proxy.example.test:8443").unwrap(),
            ],
            ..RuntimeSecurityConfig::default()
        };

        for allowed in [
            "localhost",
            "LOCALHOST.:9090",
            "127.0.0.1:9090",
            "[::1]:9090",
            "weaver.example.test:9090",
            "WEAVER.EXAMPLE.TEST.",
            "proxy.example.test:8443",
        ] {
            let authority = HttpAuthority::parse(allowed).unwrap();
            assert!(
                config.is_http_authority_allowed(&authority),
                "denied {allowed}"
            );
        }

        for denied in [
            "localhost.example.test",
            "127.0.0.1.example.test",
            "attacker.example.test",
            "proxy.example.test",
            "proxy.example.test:9090",
        ] {
            let authority = HttpAuthority::parse(denied).unwrap();
            assert!(
                !config.is_http_authority_allowed(&authority),
                "allowed {denied}"
            );
        }

        assert!(HttpAuthority::parse("2001:db8::1").is_err());
        assert!(HttpAuthority::parse("[2001:db8::1]:9090").is_ok());
    }

    #[test]
    fn egress_ip_blocklist_covers_local_networks() {
        assert!(is_blocked_egress_ip("127.0.0.1".parse().unwrap()));
        assert!(is_blocked_egress_ip("10.0.0.1".parse().unwrap()));
        assert!(is_blocked_egress_ip("172.16.0.1".parse().unwrap()));
        assert!(is_blocked_egress_ip("192.168.1.2".parse().unwrap()));
        assert!(is_blocked_egress_ip("169.254.1.1".parse().unwrap()));
        assert!(is_blocked_egress_ip("::1".parse().unwrap()));
        assert!(is_blocked_egress_ip("fd00::1".parse().unwrap()));
        assert!(is_blocked_egress_ip("::ffff:127.0.0.1".parse().unwrap()));
        assert!(is_blocked_egress_ip("::ffff:10.0.0.1".parse().unwrap()));
        assert!(is_blocked_egress_ip("::ffff:169.254.1.1".parse().unwrap()));
        assert!(!is_blocked_egress_ip("1.1.1.1".parse().unwrap()));
        assert!(!is_blocked_egress_ip(
            "2606:4700:4700::1111".parse().unwrap()
        ));
    }

    fn proxied(trusted_cidrs: &[&str], proxies: &[&str]) -> RuntimeSecurityConfig {
        let mut config = RuntimeSecurityConfig::default();
        config.set_trusted_cidrs(parse_cidr_list(trusted_cidrs));
        config.trusted_proxies = proxies
            .iter()
            .map(|entry| parse_ip_or_cidr(entry).expect("valid proxy entry"))
            .collect();
        config
    }

    fn headers_with(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.append(
                http::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                value.parse().unwrap(),
            );
        }
        headers
    }

    fn peer(value: &str) -> Option<SocketAddr> {
        Some(value.parse().unwrap())
    }

    // The default state, and the one that must not change: with no proxy
    // configured, a forwarding header is a string an attacker chose.
    #[test]
    fn forwarding_headers_are_ignored_without_a_configured_proxy() {
        let config = proxied(&["192.168.1.0/24"], &[]);
        let headers = headers_with(&[("x-forwarded-for", "192.168.1.50")]);

        assert_eq!(
            config.resolve_client_ip(peer("203.0.113.9:4000"), &headers),
            Some("203.0.113.9".parse().unwrap())
        );
        assert!(!config.is_trusted_client(peer("203.0.113.9:4000"), &headers));
        assert!(config.forwarding_headers_ignored(peer("203.0.113.9:4000"), &headers));
    }

    // The case this exists for: an operator names their reverse proxy, and a
    // trusted CIDR then means the browser's machine rather than the proxy's.
    #[test]
    fn a_configured_proxy_resolves_the_browser_address() {
        let config = proxied(&["192.168.1.0/24"], &["172.20.0.5"]);
        let headers = headers_with(&[("x-forwarded-for", "192.168.1.50")]);
        let proxy = peer("172.20.0.5:41000");

        assert_eq!(
            config.resolve_client_ip(proxy, &headers),
            Some("192.168.1.50".parse().unwrap())
        );
        assert!(config.is_trusted_client(proxy, &headers));
        // The proxy's own address is not the client's, so the socket-level
        // test still refuses it. Only the resolved answer admits the browser.
        assert!(!config.is_trusted_peer(proxy));
        assert!(!config.forwarding_headers_ignored(proxy, &headers));
    }

    // Hops are peeled from the right, so a client that forges the header is
    // judged on the entry the proxy appended, never on the one it invented.
    #[test]
    fn a_forged_prefix_cannot_name_the_client() {
        let config = proxied(&["192.168.1.0/24"], &["172.20.0.5"]);
        let headers = headers_with(&[("x-forwarded-for", "192.168.1.50, 203.0.113.9")]);
        let proxy = peer("172.20.0.5:41000");

        assert_eq!(
            config.resolve_client_ip(proxy, &headers),
            Some("203.0.113.9".parse().unwrap())
        );
        assert!(!config.is_trusted_client(proxy, &headers));
    }

    // A chain of configured proxies peels down to the first hop none of them
    // vouched for, across repeated headers as well as one comma list.
    #[test]
    fn chained_proxies_peel_to_the_first_untrusted_hop() {
        let config = proxied(&["10.0.0.0/8"], &["172.20.0.0/16"]);
        let headers = headers_with(&[
            ("x-forwarded-for", "10.4.4.4"),
            ("x-forwarded-for", "172.20.9.9, 172.20.0.5"),
        ]);

        assert_eq!(
            config.resolve_client_ip(peer("172.20.0.6:41000"), &headers),
            Some("10.4.4.4".parse().unwrap())
        );
    }

    // Missing, malformed, and all-trusted chains all fall back to the socket
    // peer — the answer this gave before proxies were configurable.
    #[test]
    fn unusable_chains_fall_back_to_the_socket_peer() {
        let config = proxied(&[], &["172.20.0.5"]);
        let proxy = peer("172.20.0.5:41000");
        let expected: Option<IpAddr> = Some("172.20.0.5".parse().unwrap());

        assert_eq!(config.resolve_client_ip(proxy, &HeaderMap::new()), expected);
        assert_eq!(
            config.resolve_client_ip(proxy, &headers_with(&[("x-forwarded-for", "not-an-ip")])),
            expected
        );
        assert_eq!(
            config.resolve_client_ip(proxy, &headers_with(&[("x-forwarded-for", "172.20.0.5")])),
            expected
        );
        // A chain long enough to be an allocation lever is malformed, not deep.
        let long_chain = (0..MAX_FORWARDED_HOPS + 1)
            .map(|_| "203.0.113.9")
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(
            config.resolve_client_ip(proxy, &headers_with(&[("x-forwarded-for", &long_chain)])),
            expected
        );
        assert_eq!(config.resolve_client_ip(None, &HeaderMap::new()), None);
    }

    // Proxies that send one address instead of a chain are believed too, but
    // only in the absence of `X-Forwarded-For`, which stays authoritative.
    #[test]
    fn single_address_headers_serve_proxies_that_send_no_chain() {
        let config = proxied(&["192.168.1.0/24"], &["172.20.0.5"]);
        let proxy = peer("172.20.0.5:41000");

        assert_eq!(
            config.resolve_client_ip(proxy, &headers_with(&[("x-real-ip", "192.168.1.50")])),
            Some("192.168.1.50".parse().unwrap())
        );
        assert_eq!(
            config.resolve_client_ip(
                proxy,
                &headers_with(&[("forwarded", "for=\"[2001:db8::1]:5000\";proto=https")])
            ),
            Some("2001:db8::1".parse().unwrap())
        );
        assert_eq!(
            config.resolve_client_ip(
                proxy,
                &headers_with(&[
                    ("x-forwarded-for", "192.168.1.50"),
                    ("x-real-ip", "203.0.113.9"),
                ])
            ),
            Some("192.168.1.50".parse().unwrap())
        );
    }

    // `Forwarded` is peeled from the right like `X-Forwarded-For`, so a
    // client that writes its own element is judged on the one the proxy
    // appended.
    #[test]
    fn forwarded_is_peeled_from_the_right() {
        let config = proxied(&["192.168.1.0/24"], &["172.20.0.0/16"]);
        let proxy = peer("172.20.0.5:41000");
        let resolve =
            |pairs: &[(&str, &str)]| config.resolve_client_ip(proxy, &headers_with(pairs));
        let ip = |value: &str| Some(value.parse::<IpAddr>().unwrap());

        // One honest proxy writing one element: the same answer as before.
        assert_eq!(
            resolve(&[("forwarded", "for=192.168.1.50")]),
            ip("192.168.1.50")
        );
        // A forged first element sits left of the proxy's own.
        assert_eq!(
            resolve(&[("forwarded", "for=192.168.1.10, for=203.0.113.9;proto=https")]),
            ip("203.0.113.9")
        );
        assert!(!config.is_trusted_client(
            proxy,
            &headers_with(&[("forwarded", "for=192.168.1.10, for=203.0.113.9")])
        ));
        // Trusted hops peel across repeated headers.
        assert_eq!(
            resolve(&[
                ("forwarded", "for=203.0.113.7"),
                (
                    "forwarded",
                    "for=192.168.1.50;by=172.20.0.9, for=172.20.0.9"
                ),
            ]),
            ip("192.168.1.50")
        );
        // A proxy element without a usable `for=` leaves the socket peer,
        // not an address further left.
        assert_eq!(
            resolve(&[("forwarded", "for=192.168.1.10, proto=https")]),
            ip("172.20.0.5")
        );
        assert_eq!(
            resolve(&[("forwarded", "for=192.168.1.10, for=unknown")]),
            ip("172.20.0.5")
        );
        // All trusted, or too long, falls back to the socket peer.
        assert_eq!(
            resolve(&[("forwarded", "for=172.20.0.9")]),
            ip("172.20.0.5")
        );
        let long_chain = (0..MAX_FORWARDED_HOPS + 1)
            .map(|_| "for=192.168.1.50")
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(resolve(&[("forwarded", &long_chain)]), ip("172.20.0.5"));
        // `X-Forwarded-For` stays authoritative over `Forwarded`.
        assert_eq!(
            resolve(&[
                ("x-forwarded-for", "192.168.1.50"),
                ("forwarded", "for=203.0.113.9"),
            ]),
            ip("192.168.1.50")
        );
    }

    // Both sides of a comparison are canonicalised, so the dual-stack mapped
    // form of an address matches the plain form in either position.
    #[test]
    fn proxy_and_client_matching_see_through_the_ipv4_mapped_form() {
        let config = proxied(&["192.168.1.0/24"], &["172.20.0.5"]);
        let headers = headers_with(&[("x-forwarded-for", "::ffff:192.168.1.50")]);

        assert!(config.is_trusted_client(peer("[::ffff:172.20.0.5]:41000"), &headers));
    }

    #[test]
    fn trusted_proxies_env_accepts_addresses_and_cidrs_and_refuses_typos() {
        let _guard = env_lock();
        clear_env();

        unsafe { env::set_var(ENV_TRUSTED_PROXIES, " 172.20.0.5 , 10.8.0.0/16 ") };
        let config = RuntimeSecurityConfig::from_env().unwrap();
        assert!(config.is_trusted_proxy("172.20.0.5".parse().unwrap()));
        assert!(config.is_trusted_proxy("10.8.4.4".parse().unwrap()));
        assert!(!config.is_trusted_proxy("172.20.0.6".parse().unwrap()));

        unsafe { env::set_var(ENV_TRUSTED_PROXIES, "172.20.0.5, 10.8.0.0/44") };
        let error = RuntimeSecurityConfig::from_env().unwrap_err().to_string();
        assert!(error.contains(ENV_TRUSTED_PROXIES), "{error}");
        assert!(error.contains("10.8.0.0/44"), "{error}");

        clear_env();
        let config = RuntimeSecurityConfig::from_env().unwrap();
        assert!(config.trusted_proxies.is_empty());
    }

    fn proxy_sign_in(header: &str, auth_proxies: &[&str]) -> RuntimeSecurityConfig {
        let mut config = proxied(&[], &[]);
        config.trusted_auth_proxies = auth_proxies
            .iter()
            .map(|entry| parse_ip_or_cidr(entry).expect("valid proxy entry"))
            .collect();
        config.trusted_auth_header = parse_trusted_auth_header(Some(header)).unwrap();
        config.apply_stored_access_policy_revision(None, None, false);
        config
    }

    // The header is the proxy's word, so it counts only from the proxy.
    #[test]
    fn proxy_user_is_believed_only_from_a_trusted_proxy() {
        let config = proxy_sign_in("Remote-User", &["172.20.0.5"]);
        let headers = headers_with(&[("remote-user", " alice ")]);

        assert_eq!(
            config.proxy_authenticated_user(peer("172.20.0.5:41000"), &headers),
            Some("alice".to_string())
        );
        assert_eq!(
            config.proxy_authenticated_user(peer("[::ffff:172.20.0.5]:41000"), &headers),
            Some("alice".to_string())
        );
        // A browser that sends the header itself names nobody.
        assert_eq!(
            config.proxy_authenticated_user(peer("192.168.1.50:41000"), &headers),
            None
        );
        assert_eq!(config.proxy_authenticated_user(None, &headers), None);
        // Nor does a forwarded chain promote a browser to the proxy.
        let forwarded =
            headers_with(&[("remote-user", "alice"), ("x-forwarded-for", "172.20.0.5")]);
        assert_eq!(
            config.proxy_authenticated_user(peer("192.168.1.50:41000"), &forwarded),
            None
        );
    }

    #[test]
    fn proxy_user_needs_one_value_a_header_and_a_proxy() {
        let config = proxy_sign_in("Remote-User", &["172.20.0.5"]);
        let proxy = peer("172.20.0.5:41000");

        assert_eq!(
            config.proxy_authenticated_user(proxy, &HeaderMap::new()),
            None
        );
        assert_eq!(
            config.proxy_authenticated_user(proxy, &headers_with(&[("remote-user", "  ")])),
            None
        );
        let repeated = headers_with(&[("remote-user", "alice"), ("remote-user", "mallory")]);
        assert_eq!(config.proxy_authenticated_user(proxy, &repeated), None);

        // No header configured, or no proxy configured: nothing is believed.
        let headers = headers_with(&[("remote-user", "alice")]);
        let mut unnamed = proxy_sign_in("Remote-User", &["172.20.0.5"]);
        unnamed.trusted_auth_header = None;
        assert_eq!(unnamed.proxy_authenticated_user(proxy, &headers), None);
        let no_proxy = proxy_sign_in("Remote-User", &[]);
        assert_eq!(no_proxy.proxy_authenticated_user(proxy, &headers), None);
    }

    // The legacy policy has no browser sessions to open, so the header means
    // nothing there.
    #[test]
    fn proxy_user_requires_the_authenticated_policy() {
        let mut config = proxied(&[], &[]);
        config.trusted_auth_proxies = vec![parse_ip_or_cidr("172.20.0.5").unwrap()];
        config.trusted_auth_header = parse_trusted_auth_header(Some("Remote-User")).unwrap();
        let headers = headers_with(&[("remote-user", "alice")]);

        assert!(!config.authenticated_access_mode());
        assert_eq!(
            config.proxy_authenticated_user(peer("172.20.0.5:41000"), &headers),
            None
        );
    }

    #[test]
    fn trusted_auth_header_refuses_names_a_request_could_set_for_itself() {
        assert_eq!(parse_trusted_auth_header(None).unwrap(), None);
        assert_eq!(parse_trusted_auth_header(Some("  ")).unwrap(), None);
        assert_eq!(
            parse_trusted_auth_header(Some(" X-authentik-username "))
                .unwrap()
                .unwrap()
                .as_str(),
            "x-authentik-username"
        );
        for reserved in ["Cookie", "authorization", "X-Forwarded-For", "X-Api-Key"] {
            let error = parse_trusted_auth_header(Some(reserved))
                .unwrap_err()
                .to_string();
            assert!(error.contains(ENV_TRUSTED_AUTH_HEADER), "{error}");
        }
        let error = parse_trusted_auth_header(Some("Remote User"))
            .unwrap_err()
            .to_string();
        assert!(error.contains(ENV_TRUSTED_AUTH_HEADER), "{error}");
    }

    // Every request header Weaver reads, and those a browser sets, is
    // refused; the headers forward-auth proxies use are not.
    #[test]
    fn trusted_auth_header_refuses_every_header_weaver_or_a_browser_sets() {
        for reserved in [
            "x-authorization",
            "x-weaver-backup-token",
            "sec-websocket-protocol",
            "sec-fetch-mode",
            "sec-ch-ua",
            "user-agent",
            "accept-language",
            "content-type",
            "content-encoding",
            "accept-encoding",
            "proxy-authorization",
            "access-control-request-headers",
            "upgrade",
        ] {
            assert!(
                parse_trusted_auth_header(Some(reserved)).is_err(),
                "{reserved} must be refused"
            );
        }
        for allowed in [
            "Remote-User",
            "X-authentik-username",
            "X-Forwarded-User",
            "X-Forwarded-Preferred-Username",
            "X-Forwarded-Port",
        ] {
            assert!(
                parse_trusted_auth_header(Some(allowed)).unwrap().is_some(),
                "{allowed} must be accepted"
            );
        }
    }

    // A forwarding proxy, env or stored, never vouches; only the auth list
    // does, and being on it does not make a peer a forwarding proxy.
    #[test]
    fn only_the_auth_proxy_list_vouches() {
        let headers = headers_with(&[("remote-user", "alice")]);
        let mut forwarding = proxy_sign_in("Remote-User", &["172.21.0.5"]);
        forwarding.trusted_proxies = vec![parse_ip_or_cidr("172.20.0.0/16").unwrap()];
        assert_eq!(
            forwarding.proxy_authenticated_user(peer("172.20.0.77:41000"), &headers),
            None
        );
        let stored = proxy_sign_in("Remote-User", &["172.21.0.5"]);
        stored.apply_stored_proxies(Some(r#"["10.9.0.0/16"]"#));
        assert!(stored.is_trusted_proxy("10.9.3.4".parse().unwrap()));
        assert_eq!(
            stored.proxy_authenticated_user(peer("10.9.3.4:41000"), &headers),
            None
        );

        let config = proxy_sign_in("Remote-User", &["172.21.0.5"]);
        assert_eq!(
            config.proxy_authenticated_user(peer("172.21.0.5:41000"), &headers),
            Some("alice".to_string())
        );
        assert!(!config.is_trusted_proxy("172.21.0.5".parse().unwrap()));
        let forwarded = headers_with(&[("x-forwarded-for", "192.168.1.9")]);
        assert_eq!(
            config.resolve_client_ip(peer("172.21.0.5:41000"), &forwarded),
            Some("172.21.0.5".parse().unwrap())
        );
    }

    // A loopback peer that is not listed, such as a desktop tray's web view
    // or another local program, names nobody whatever it sends.
    #[test]
    fn a_loopback_peer_that_is_not_listed_names_nobody() {
        let config = proxy_sign_in("Remote-User", &["172.21.0.5"]);
        let headers = headers_with(&[("remote-user", "alice")]);
        for loopback in ["127.0.0.1:41000", "[::1]:41000", "[::ffff:127.0.0.1]:41000"] {
            assert_eq!(
                config.proxy_authenticated_user(peer(loopback), &headers),
                None
            );
        }
        let listed = proxy_sign_in("Remote-User", &["127.0.0.1"]);
        assert_eq!(
            listed.proxy_authenticated_user(peer("127.0.0.1:41000"), &HeaderMap::new()),
            None
        );
    }

    #[test]
    fn proxy_sign_in_needs_both_variables_and_hosts_for_loopback() {
        let header = parse_trusted_auth_header(Some("Remote-User")).unwrap();
        let proxy = vec![parse_ip_or_cidr("172.21.0.5").unwrap()];
        let hosts = vec![HttpAuthority::parse("weaver.example.test").unwrap()];

        assert!(check_proxy_sign_in(None, &[], &[]).is_ok());
        assert!(check_proxy_sign_in(header.as_ref(), &proxy, &[]).is_ok());
        for error in [
            check_proxy_sign_in(header.as_ref(), &[], &[]),
            check_proxy_sign_in(None, &proxy, &[]),
        ] {
            let error = error.unwrap_err().to_string();
            assert!(error.contains(ENV_TRUSTED_AUTH_HEADER), "{error}");
            assert!(error.contains(ENV_TRUSTED_AUTH_PROXIES), "{error}");
        }
        for loopback in ["127.0.0.1", "127.5.0.0/16", "::1", "0.0.0.0/0", "::/0"] {
            let list = vec![parse_ip_or_cidr(loopback).unwrap()];
            let error = check_proxy_sign_in(header.as_ref(), &list, &[])
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(ENV_HTTP_ALLOWED_HOSTS),
                "{loopback}: {error}"
            );
            assert!(check_proxy_sign_in(header.as_ref(), &list, &hosts).is_ok());
        }
        assert_eq!(
            parse_ip_list(ENV_TRUSTED_AUTH_PROXIES, Some("172.21.0.5, 10.0.0.0/8")).unwrap(),
            vec![
                parse_ip_or_cidr("172.21.0.5").unwrap(),
                parse_ip_or_cidr("10.0.0.0/8").unwrap()
            ]
        );
        let error = parse_ip_list(ENV_TRUSTED_AUTH_PROXIES, Some("172.21.0.5,nope"))
            .unwrap_err()
            .to_string();
        assert!(error.contains(ENV_TRUSTED_AUTH_PROXIES), "{error}");
    }

    #[test]
    fn a_proxy_user_is_one_clean_name() {
        let value = |raw: &[u8]| http::HeaderValue::from_bytes(raw).unwrap();
        let one = |raw: &[u8]| proxy_user_from([value(raw)].iter());

        assert_eq!(one(b" alice ").unwrap(), "alice");
        assert_eq!(one("josé".as_bytes()).unwrap(), "josé");
        assert_eq!(one(b"bob user=admin").unwrap(), "bob user=admin");
        assert_eq!(one(&[b'a'; PROXY_USER_MAX_BYTES]).unwrap().len(), 256);
        assert_eq!(
            one(&[b'a'; PROXY_USER_MAX_BYTES + 1]),
            Err(ProxyUserRefusal::TooLong)
        );
        assert_eq!(one(b"alice, mallory"), Err(ProxyUserRefusal::CommaJoined));
        assert_eq!(one(b"   "), Err(ProxyUserRefusal::Empty));
        assert_eq!(one(b"ali\tce"), Err(ProxyUserRefusal::ControlCharacter));
        assert_eq!(one(&[0xff, 0xfe]), Err(ProxyUserRefusal::NotUtf8));
        assert_eq!(
            proxy_user_from([value(b"alice"), value(b"bob")].iter()),
            Err(ProxyUserRefusal::Repeated)
        );
        assert_eq!(
            proxy_user_from(std::iter::empty()),
            Err(ProxyUserRefusal::Missing)
        );
    }

    #[test]
    fn a_refused_user_header_is_logged_once_a_minute() {
        let config = proxy_sign_in("Remote-User", &["172.21.0.5"]);
        let start = std::time::Instant::now();
        assert!(config.take_refusal_log_slot(start));
        assert!(!config.take_refusal_log_slot(start + std::time::Duration::from_secs(59)));
        assert!(config.take_refusal_log_slot(start + std::time::Duration::from_secs(60)));
        // Clones share the slot, as every router layer holds one.
        let clone = config.clone();
        assert!(!clone.take_refusal_log_slot(start + std::time::Duration::from_secs(61)));
    }

    #[test]
    fn websocket_origin_must_be_the_application_the_request_addressed() {
        let config = RuntimeSecurityConfig::default();
        let host = HttpAuthority::parse("weaver.example.test").unwrap();
        let none = HeaderMap::new();
        let allowed =
            |origin: &str| config.is_websocket_origin_allowed(origin, Some(&host), None, &none);

        // A browser leaves the scheme's default port out of Host.
        assert!(allowed("https://weaver.example.test"));
        assert!(allowed("http://WEAVER.example.test"));
        assert!(!allowed("https://weaver.example.test:8443"));
        // A hostile sibling on the same site still sends its own cookies' site.
        assert!(!allowed("https://sibling.example.test"));
        assert!(!allowed("null"));
        assert!(!allowed("file:///weaver.example.test"));

        let direct = HttpAuthority::parse("192.168.1.20:9090").unwrap();
        assert!(config.is_websocket_origin_allowed(
            "http://192.168.1.20:9090",
            Some(&direct),
            None,
            &none
        ));
        assert!(!config.is_websocket_origin_allowed(
            "http://192.168.1.20:9091",
            Some(&direct),
            None,
            &none
        ));
    }

    #[test]
    fn websocket_origin_accepts_configured_names_and_trusted_forwarded_hosts() {
        let rewritten = HttpAuthority::parse("127.0.0.1:9090").unwrap();
        let forwarded = headers_with(&[("x-forwarded-host", "weaver.example.test")]);

        // A proxy that rewrites Host is believed about the original host only
        // when the operator named it.
        let config = proxied(&[], &["10.0.0.2"]);
        assert!(config.is_websocket_origin_allowed(
            "https://weaver.example.test",
            Some(&rewritten),
            peer("10.0.0.2:40000"),
            &forwarded
        ));
        assert!(!config.is_websocket_origin_allowed(
            "https://weaver.example.test",
            Some(&rewritten),
            peer("10.0.0.3:40000"),
            &forwarded
        ));

        let config = RuntimeSecurityConfig {
            http_allowed_hosts: vec![HttpAuthority::parse("weaver.example.test").unwrap()],
            ..RuntimeSecurityConfig::default()
        };
        let none = HeaderMap::new();
        assert!(config.is_websocket_origin_allowed(
            "https://weaver.example.test",
            Some(&rewritten),
            None,
            &none
        ));
        assert!(!config.is_websocket_origin_allowed(
            "https://sibling.example.test",
            Some(&rewritten),
            None,
            &none
        ));
    }
}
