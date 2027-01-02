// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The codes a refusal goes by: an HTTP answer sends one as `code` beside
// `error`, a GraphQL error in `extensions.code`. Machine clients match the
// code, never the sentence or the HTTP status alone. A released code is API:
// the sentence may be reworded, but a code is never renamed, reused or
// repurposed.
//
// Every code there is stands here, so a `Refusal` can carry any of them. The
// type that refuses is its own domain's, and says which of these it is.

use weaver_server_disk::operations::disk::Unanswered;

use crate::persistence::cross_seeding::CrossSeedingRefusal;
use crate::persistence::search_sources::{SearchSourcesLeftOut, SearchingRefusal};

macro_rules! codes {
    ($(#[$doc:meta])* $type:ident: $($(#[$meta:meta])* $name:ident => $code:expr,)+) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $type {
            $($(#[$meta])* $name,)+
        }

        impl $type {
            pub const ALL: &'static [Self] = &[$(Self::$name,)+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$name => $code,)+
                }
            }
        }
    };
}

macro_rules! refusal_codes {
    ($($(#[$meta:meta])* $name:ident => $code:literal,)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum RefusalCode {
            $($(#[$meta])* $name,)+
            // Those of one domain each.
            Network(NetworkRefusalCode),
            Vpn(VpnProviderRefusalCode),
            Webhook(WebhookRefusalCode),
            Share(ShareRefusalCode),
            Passkey(PasskeyCode),
            OneTimeCodes(OneTimeCodesCode),
            SignIn(SignInCode),
            Provider(ProviderRefusalCode),
            Oidc(OidcCode),
            Pairing(PairingErrorCode),
            Posting(PostingRefusalCode),
            Torrent(TorrentCode),
            ClientConfig(ClientConfigCode),
            Rule(RuleErrorCode),
            Disabled(DisabledCode),
        }

        impl RefusalCode {
            // Every code that is not a domain's.
            pub const OWN: &'static [Self] = &[$(Self::$name,)+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$name => $code,)+
                    Self::Network(code) => code.as_str(),
                    Self::Vpn(code) => code.as_str(),
                    Self::Webhook(code) => code.as_str(),
                    Self::Share(code) => code.as_str(),
                    Self::Passkey(code) => code.as_str(),
                    Self::OneTimeCodes(code) => code.as_str(),
                    Self::SignIn(code) => code.as_str(),
                    Self::Provider(code) => code.as_str(),
                    Self::Oidc(code) => code.as_str(),
                    Self::Pairing(code) => code.as_str(),
                    Self::Posting(code) => code.as_str(),
                    Self::Torrent(code) => code.as_str(),
                    Self::ClientConfig(code) => code.as_str(),
                    Self::Rule(code) => code.as_str(),
                    Self::Disabled(code) => code.as_str(),
                }
            }
        }
    };
}

refusal_codes! {
    // 401: an API key was presented (`Authorization: Bearer` or `X-API-Key`)
    // and refused: malformed, conflicting between the two headers, unknown,
    // or revoked.
    InvalidApiKey => "INVALID_API_KEY",
    // 401: no API key was presented and no login or browser session the
    // endpoint accepts came with the request.
    AuthenticationRequired => "AUTHENTICATION_REQUIRED",
    // 403: a browser session came with the request but failed its origin or
    // CSRF binding.
    BrowserVerificationRequired => "BROWSER_VERIFICATION_REQUIRED",
    // 403: the caller is known, and its scope does not allow the request.
    // Sent by the `/api` handlers; the same code GraphQL's scope guards
    // put in `extensions.code`.
    Forbidden => "FORBIDDEN",
    // 413: an authenticated request's body is larger than the endpoint takes,
    // by its declared length or by the bytes that arrived.
    RequestTooLarge => "REQUEST_TOO_LARGE",

    // The MCP endpoint's, sent before rmcp sees the request.
    //
    // 403: the endpoint is turned off, by the stored switch or by
    // `WEAVER_MCP_ENABLED`. Sent before any other check.
    McpDisabled => "MCP_DISABLED",
    // 403: the request came from a browser page on an origin the GraphQL
    // socket would refuse.
    McpOriginNotAllowed => "MCP_ORIGIN_NOT_ALLOWED",
    // 401: no API key came with the request; a browser session or local
    // access is not one.
    McpApiKeyRequired => "MCP_API_KEY_REQUIRED",
    // 401: an API key was presented and refused.
    McpApiKeyInvalid => "MCP_API_KEY_INVALID",
    // 413: the body is larger than the endpoint takes.
    McpRequestTooLarge => "MCP_REQUEST_TOO_LARGE",
    // 400: the body could not be read.
    McpRequestBodyUnreadable => "MCP_REQUEST_BODY_UNREADABLE",

    // What a status means, for a refusal that names no code of its own.
    NotFound => "NOT_FOUND",
    InvalidInput => "INVALID_INPUT",
    Conflict => "CONFLICT",
    UploadTooLarge => "UPLOAD_TOO_LARGE",
    RateLimited => "RATE_LIMITED",
    ReauthRequired => "REAUTH_REQUIRED",
    Internal => "INTERNAL",

    // Signing in and out.
    InvalidBrowserRequest => "INVALID_BROWSER_REQUEST",
    InvalidProxyProtocol => "INVALID_PROXY_PROTOCOL",
    LoginNotEnabled => "LOGIN_NOT_ENABLED",
    PasswordLoginDisabled => "PASSWORD_LOGIN_DISABLED",
    InvalidPassword => "INVALID_PASSWORD",
    OneTimeCodeRequired => "ONE_TIME_CODE_REQUIRED",
    PasskeyRequestInvalid => "PASSKEY_REQUEST_INVALID",
    SessionRevocationFailed => "SESSION_REVOCATION_FAILED",

    // First-time setup.
    SetupUnavailable => "SETUP_UNAVAILABLE",
    SetupRateLimited => "SETUP_RATE_LIMITED",
    SetupComplete => "SETUP_COMPLETE",
    SetupCodeRequired => "SETUP_CODE_REQUIRED",
    SetupLocalOnly => "SETUP_LOCAL_ONLY",
    InvalidSetup => "INVALID_SETUP",
    InvalidBindAddress => "INVALID_BIND_ADDRESS",
    InvalidTrustedNetworks => "INVALID_TRUSTED_NETWORKS",
    EnvPinned => "ENV_PINNED",
    SetupHashFailed => "SETUP_HASH_FAILED",
    SetupSaveFailed => "SETUP_SAVE_FAILED",

    // The MCP tools' errors, as `code` beside a `ToolReason`.
    //
    // A result past the tool's byte cap.
    PayloadTooLarge => "PAYLOAD_TOO_LARGE",
    // A value the tool cannot use, other than an argument's shape.
    BadUserInput => "BAD_USER_INPUT",
    // A GraphQL error that carries no code of its own.
    McpGraphqlError => "MCP_GRAPHQL_ERROR",

    // A script run's token asked for more than its run may read.
    NotAllowedForScriptRun => "NOT_ALLOWED_FOR_SCRIPT_RUN",

    // As many announces wait as are taken at once.
    AnnouncesFull => "ANNOUNCES_FULL",

    // What the database has no room for.
    StorageFull => "STORAGE_FULL",
    // A list's cursor that is no cursor, or whose place is gone.
    CursorInvalid => "CURSOR_INVALID",
    CursorExpired => "CURSOR_EXPIRED",
    // 503: the storage gave a read no answer in time. It says nothing of what
    // is there.
    StorageNotAnswering => "STORAGE_NOT_ANSWERING",
    // More ids than one batch may name.
    BatchTooLarge => "BATCH_TOO_LARGE",
    // A name another of its kind has.
    NameTaken => "NAME_TAKEN",
    // The server is starting and cannot answer yet.
    TorrentsLoading => "TORRENTS_LOADING",
    TorrentsUnavailable => "TORRENTS_UNAVAILABLE",

    // Adding a job.
    //
    // A pipeline or torrent client that does not take the add.
    Refused => "REFUSED",
    Duplicate => "DUPLICATE",
    DuplicateBlocked => "DUPLICATE_BLOCKED",
    IdempotencyConflict => "IDEMPOTENCY_CONFLICT",
    NoNetwork => "NO_NETWORK",
    Parked => "PARKED",
    // The URL an add names could not be fetched.
    FetchFailed => "FETCH_FAILED",
    FeedUnreadable => "FEED_UNREADABLE",
    SchedulerError => "SCHEDULER_ERROR",

    // Renaming a torrent's files.
    InvalidName => "INVALID_NAME",
    NoSuchPath => "NO_SUCH_PATH",
    PaddingFile => "PADDING_FILE",
    LinkedPath => "LINKED_PATH",
    NoRootFolder => "NO_ROOT_FOLDER",
    SharedFile => "SHARED_FILE",
    RenameFailed => "RENAME_FAILED",

    // As many news servers as Weaver takes are kept.
    ServerLimit => "SERVER_LIMIT",
    // A news server's probe.
    TlsNameMismatch => "TLS_NAME_MISMATCH",
    ServerTestFailed => "SERVER_TEST_FAILED",

    // Access and network settings.
    AuthBusy => "AUTH_BUSY",
    StrictSecurity => "STRICT_SECURITY",
    LegacyNetworkAccess => "LEGACY_NETWORK_ACCESS",
    AuthenticatedNetworkAccess => "AUTHENTICATED_NETWORK_ACCESS",
    InvalidNetworkPolicy => "INVALID_NETWORK_POLICY",
    InvalidTrustedProxies => "INVALID_TRUSTED_PROXIES",
    DuplicateTrustedProxy => "DUPLICATE_TRUSTED_PROXY",
    DuplicateTrustedNetwork => "DUPLICATE_TRUSTED_NETWORK",
    OauthClientUnknown => "OAUTH_CLIENT_UNKNOWN",
    OauthRedirectMismatch => "OAUTH_REDIRECT_MISMATCH",

    // Scripts, their secrets and their runs.
    ScriptsNotOffered => "SCRIPTS_NOT_OFFERED",
    ScriptHeaderInvalid => "SCRIPT_HEADER_INVALID",
    ScriptFolderInsideState => "SCRIPT_FOLDER_INSIDE_STATE",
    ScriptTestBusy => "SCRIPT_TEST_BUSY",
    SecretInUse => "SECRET_IN_USE",
    SandboxRequiredButOff => "SANDBOX_REQUIRED_BUT_OFF",
    NotAllowedForTrigger => "NOT_ALLOWED_FOR_TRIGGER",
    NotAScriptRun => "NOT_A_SCRIPT_RUN",
    ScriptRunEnded => "SCRIPT_RUN_ENDED",

    // The toolchains scripts run with.
    ScriptRuntimeUnsupported => "SCRIPT_RUNTIME_UNSUPPORTED",
    ScriptRuntimeNotInContainer => "SCRIPT_RUNTIME_NOT_IN_CONTAINER",
    ScriptRuntimeUnavailable => "SCRIPT_RUNTIME_UNAVAILABLE",
    ScriptRuntimeBusy => "SCRIPT_RUNTIME_BUSY",
    ScriptRuntimeAlreadyInstalled => "SCRIPT_RUNTIME_ALREADY_INSTALLED",
    ScriptRuntimeNotInstalled => "SCRIPT_RUNTIME_NOT_INSTALLED",
    ScriptRuntimeVersionInvalid => "SCRIPT_RUNTIME_VERSION_INVALID",
    ScriptRuntimeVersionNotReported => "SCRIPT_RUNTIME_VERSION_NOT_REPORTED",
    ScriptRuntimeLineNotOffered => "SCRIPT_RUNTIME_LINE_NOT_OFFERED",
    ScriptRuntimeDiskFailed => "SCRIPT_RUNTIME_DISK_FAILED",

    // The I2P starter list and what the router stores.
    I2pStorage => "I2P_STORAGE",

    // The confirmations kept dismissed.
    //
    // An id that is empty, too long, or holds a character other than `a-z`,
    // `0-9`, `.` and `-`.
    ConfirmationIdInvalid => "CONFIRMATION_ID_INVALID",
    // A new id past the most kept.
    ConfirmationsFull => "CONFIRMATIONS_FULL",

    // This build was made without what was asked for.
    NotInBuild => "NOT_IN_BUILD",
    // The operator has cross-seeding off.
    CrossSeedingOff => "CROSS_SEEDING_OFF",
}

// What a refused network setting answers with.
codes! { NetworkRefusalCode:
    EgressNameLength => "EGRESS_NAME_LENGTH",
    EgressSystemImmutable => "EGRESS_SYSTEM_IMMUTABLE",
    EgressSystemBindingReserved => "EGRESS_SYSTEM_BINDING_RESERVED",
    EgressInterfaceNameInvalid => "EGRESS_INTERFACE_NAME_INVALID",
    EgressInterfaceNameRequired => "EGRESS_INTERFACE_NAME_REQUIRED",
    EgressInterfaceBindingUnsupported => "EGRESS_INTERFACE_BINDING_UNSUPPORTED",
    EgressSourceAddressRequired => "EGRESS_SOURCE_ADDRESS_REQUIRED",
    EgressSourceAddressInvalid => "EGRESS_SOURCE_ADDRESS_INVALID",
    EgressSourceAddressNotUnicast => "EGRESS_SOURCE_ADDRESS_NOT_UNICAST",
    EgressSpeedLimitTooLarge => "EGRESS_SPEED_LIMIT_TOO_LARGE",
    EgressQuotaLimitTooLarge => "EGRESS_QUOTA_LIMIT_TOO_LARGE",
    EgressQuotaResetTimeRange => "EGRESS_QUOTA_RESET_TIME_RANGE",
    EgressQuotaResetDayRange => "EGRESS_QUOTA_RESET_DAY_RANGE",
    EgressQuotaSoftAboveHard => "EGRESS_QUOTA_SOFT_ABOVE_HARD",
    BandwidthLimitTooLarge => "BANDWIDTH_LIMIT_TOO_LARGE",
    BandwidthSplitRange => "BANDWIDTH_SPLIT_RANGE",
    EgressNotFound => "EGRESS_NOT_FOUND",
    EgressSystemUndeletable => "EGRESS_SYSTEM_UNDELETABLE",
    EgressInUse => "EGRESS_IN_USE",
    PoolNameLength => "POOL_NAME_LENGTH",
    PoolMemberCount => "POOL_MEMBER_COUNT",
    PoolProxyRepeated => "POOL_PROXY_REPEATED",
    PoolProxyMissing => "POOL_PROXY_MISSING",
    PoolMemberKindMismatch => "POOL_MEMBER_KIND_MISMATCH",
    PoolNotFound => "POOL_NOT_FOUND",
    PoolInUse => "POOL_IN_USE",
    PoolEditRepeatsProxy => "POOL_EDIT_REPEATS_PROXY",
    PoolInUseEmpty => "POOL_IN_USE_EMPTY",
    RouteLegCount => "ROUTE_LEG_COUNT",
    RouteLegWeightRange => "ROUTE_LEG_WEIGHT_RANGE",
    RouteLegWeightSum => "ROUTE_LEG_WEIGHT_SUM",
    RouteLadderRungCount => "ROUTE_LADDER_RUNG_COUNT",
    RouteChainLength => "ROUTE_CHAIN_LENGTH",
    RouteDirectPathFalse => "ROUTE_DIRECT_PATH_FALSE",
    RouteAndRoutingBoth => "ROUTE_AND_ROUTING_BOTH",
    RouteEgressMissing => "ROUTE_EGRESS_MISSING",
    RouteEgressDisabled => "ROUTE_EGRESS_DISABLED",
    RoutePoolMissing => "ROUTE_POOL_MISSING",
    RoutePoolEmpty => "ROUTE_POOL_EMPTY",
    RouteProxyMissing => "ROUTE_PROXY_MISSING",
    RouteProxyRepeated => "ROUTE_PROXY_REPEATED",
    RouteProxyCount => "ROUTE_PROXY_COUNT",
    RouteChainTransport => "ROUTE_CHAIN_TRANSPORT",
    RouteI2pLastHop => "ROUTE_I2P_LAST_HOP",
    RouteI2pTorrentOnly => "ROUTE_I2P_TORRENT_ONLY",
    RouteI2pNotMixed => "ROUTE_I2P_NOT_MIXED",
    RouteHasAdvancedLegs => "ROUTE_HAS_ADVANCED_LEGS",
    RouteConsumerNotFound => "ROUTE_CONSUMER_NOT_FOUND",
    WireguardProxyPathConflict => "WIREGUARD_PROXY_PATH_CONFLICT",
    WireguardInstanceLimit => "WIREGUARD_INSTANCE_LIMIT",
    ProxyNameLength => "PROXY_NAME_LENGTH",
    ProxyEndpointInvalid => "PROXY_ENDPOINT_INVALID",
    ProxyTimeoutRange => "PROXY_TIMEOUT_RANGE",
    ProxyAddressCount => "PROXY_ADDRESS_COUNT",
    ProxyDnsServerCount => "PROXY_DNS_SERVER_COUNT",
    ProxyDnsServerInvalid => "PROXY_DNS_SERVER_INVALID",
    ProxyDnsServersRequired => "PROXY_DNS_SERVERS_REQUIRED",
    ProxyDnsTlsNameInvalid => "PROXY_DNS_TLS_NAME_INVALID",
    ProxyDnsUrlInvalid => "PROXY_DNS_URL_INVALID",
    ProxyDnsUrlHostname => "PROXY_DNS_URL_HOSTNAME",
    ProxyDnsUrlSecretMisplaced => "PROXY_DNS_URL_SECRET_MISPLACED",
    ProxyDnsUrlSecretUnknown => "PROXY_DNS_URL_SECRET_UNKNOWN",
    ProxyDnsUrlSecretInvalid => "PROXY_DNS_URL_SECRET_INVALID",
    ProxyDnsPlainAfterEncrypted => "PROXY_DNS_PLAIN_AFTER_ENCRYPTED",
    ProxyDnsServerDuplicate => "PROXY_DNS_SERVER_DUPLICATE",
    ProxyCredentialTooLarge => "PROXY_CREDENTIAL_TOO_LARGE",
    ProxySshUsernameRequired => "PROXY_SSH_USERNAME_REQUIRED",
    ProxySshKeyRequired => "PROXY_SSH_KEY_REQUIRED",
    ProxySshPasswordUnsupported => "PROXY_SSH_PASSWORD_UNSUPPORTED",
    ProxySocks5PasswordNeedsUsername => "PROXY_SOCKS5_PASSWORD_NEEDS_USERNAME",
    ProxySocks5CredentialLength => "PROXY_SOCKS5_CREDENTIAL_LENGTH",
    ProxyHttpUsernameColon => "PROXY_HTTP_USERNAME_COLON",
    ProxyHttp3PasswordNeedsUsername => "PROXY_HTTP3_PASSWORD_NEEDS_USERNAME",
    ProxyI2pCredentialUnsupported => "PROXY_I2P_CREDENTIAL_UNSUPPORTED",
    ProxyI2pQuantityRange => "PROXY_I2P_QUANTITY_RANGE",
    ProxyI2pLengthRange => "PROXY_I2P_LENGTH_RANGE",
    ProxyI2pVarianceRange => "PROXY_I2P_VARIANCE_RANGE",
    I2pBuiltinUnavailable => "I2P_BUILTIN_UNAVAILABLE",
    I2pBuiltinPathConflict => "I2P_BUILTIN_PATH_CONFLICT",
    I2pRouteAndDnsUnconfirmed => "I2P_ROUTE_AND_DNS_UNCONFIRMED",
    ProxyTunnelConfiguration => "PROXY_TUNNEL_CONFIGURATION",
    ProxyKindImmutable => "PROXY_KIND_IMMUTABLE",
    ProxyKindLockedByPool => "PROXY_KIND_LOCKED_BY_POOL",
    ProxyLimitReached => "PROXY_LIMIT_REACHED",
    ProxyRevisionChanged => "PROXY_REVISION_CHANGED",
    ProxyNotFound => "PROXY_NOT_FOUND",
    ProxyInPool => "PROXY_IN_POOL",
    ProxyInUse => "PROXY_IN_USE",
    ProxyLastOnRoute => "PROXY_LAST_ON_ROUTE",
    FeedRouteInUse => "FEED_ROUTE_IN_USE",
    ProxyHostKeyNotSsh => "PROXY_HOST_KEY_NOT_SSH",
    DnsListNameLength => "DNS_LIST_NAME_LENGTH",
    DnsListNotFound => "DNS_LIST_NOT_FOUND",
    DnsListLimitReached => "DNS_LIST_LIMIT_REACHED",
    DnsListInUse => "DNS_LIST_IN_USE",
    DnsProfileNameLength => "DNS_PROFILE_NAME_LENGTH",
    DnsProfileNotFound => "DNS_PROFILE_NOT_FOUND",
    DnsProfileLimitReached => "DNS_PROFILE_LIMIT_REACHED",
    DnsProfileBuiltIn => "DNS_PROFILE_BUILT_IN",
    DnsProfileInUse => "DNS_PROFILE_IN_USE",
    DnsProfileListRequired => "DNS_PROFILE_LIST_REQUIRED",
    DnsProfileTrustInvalid => "DNS_PROFILE_TRUST_INVALID",
    DnsProfileNeedsProxy => "DNS_PROFILE_NEEDS_PROXY",
    DnsProfileNeedsWireguard => "DNS_PROFILE_NEEDS_WIREGUARD",
    DnsProfileNeedsTunnelDns => "DNS_PROFILE_NEEDS_TUNNEL_DNS",
    DnsProfileKind => "DNS_PROFILE_KIND",
    DnsProfileProxyNameInvalid => "DNS_PROFILE_PROXY_NAME_INVALID",
    DnsProfileKindImmutable => "DNS_PROFILE_KIND_IMMUTABLE",
    DnsProfileKindRequired => "DNS_PROFILE_KIND_REQUIRED",
    SpeedTestAlreadyRunning => "SPEED_TEST_ALREADY_RUNNING",
    SpeedTestQueueBusy => "SPEED_TEST_QUEUE_BUSY",
    SpeedTestUsenetNeedsServer => "SPEED_TEST_USENET_NEEDS_SERVER",
    SpeedTestTorrentNeedsTorrentRoute => "SPEED_TEST_TORRENT_NEEDS_TORRENT_ROUTE",
    SpeedTestTorrentsOff => "SPEED_TEST_TORRENTS_OFF",
    SpeedTestOverI2p => "SPEED_TEST_OVER_I2P",
    SpeedTestLegDownAll => "SPEED_TEST_LEG_DOWN_ALL",
    SpeedTestQuotaBlocked => "SPEED_TEST_QUOTA_BLOCKED",
    SpeedTestLeaseRefused => "SPEED_TEST_LEASE_REFUSED",
    TestNeedsRoute => "TEST_NEEDS_ROUTE",
    TestTargetRequired => "TEST_TARGET_REQUIRED",
    TestSubjectInRoute => "TEST_SUBJECT_IN_ROUTE",
    TestPathCount => "TEST_PATH_COUNT",
    TorrentRouteLegs => "TORRENT_ROUTE_LEGS",
    TorrentRouteExits => "TORRENT_ROUTE_EXITS",
}

// What a refused VPN account call answers with.
codes! { VpnProviderRefusalCode:
    AccountNotFound => "VPN_ACCOUNT_NOT_FOUND",
    AccountLimitReached => "VPN_ACCOUNT_LIMIT_REACHED",
    AccountLabelLength => "VPN_ACCOUNT_LABEL_LENGTH",
    AccountNeedsSignIn => "VPN_ACCOUNT_NEEDS_SIGN_IN",
    SignInCredentialsMissing => "VPN_SIGN_IN_CREDENTIALS_MISSING",
    SignInNameConflict => "VPN_SIGN_IN_NAME_CONFLICT",
    ConfigurationMissing => "VPN_CONFIGURATION_MISSING",
    ConfigurationNotTaken => "VPN_CONFIGURATION_NOT_TAKEN",
    ProviderUnknown => "VPN_PROVIDER_UNKNOWN",
    SignInNotSupported => "VPN_SIGN_IN_NOT_SUPPORTED",
    ServerFilterUnsupported => "VPN_SERVER_FILTER_UNSUPPORTED",
    ServerFilterLength => "VPN_SERVER_FILTER_LENGTH",
    SignInRefused => "VPN_SIGN_IN_REFUSED",
    TotpRefused => "VPN_TOTP_REFUSED",
    TotpCodeInvalid => "VPN_TOTP_CODE_INVALID",
    Fido2Unsupported => "VPN_FIDO2_UNSUPPORTED",
    ScopeMissing => "VPN_SCOPE_MISSING",
    ServerProofMismatch => "VPN_SERVER_PROOF_MISMATCH",
    PasswordVersionUnsupported => "VPN_PASSWORD_VERSION_UNSUPPORTED",
    ClientOutdated => "VPN_CLIENT_OUTDATED",
    SessionRejected => "VPN_SESSION_REJECTED",
    ProviderUnreachable => "VPN_PROVIDER_UNREACHABLE",
    ProviderDnsFailed => "VPN_PROVIDER_DNS_FAILED",
    ProviderAddressRefused => "VPN_PROVIDER_ADDRESS_REFUSED",
    ProviderTlsFailed => "VPN_PROVIDER_TLS_FAILED",
    ProviderTimedOut => "VPN_PROVIDER_TIMED_OUT",
    ProviderConnectionRefused => "VPN_PROVIDER_CONNECTION_REFUSED",
    ProviderConnectionFailed => "VPN_PROVIDER_CONNECTION_FAILED",
    ProviderRedirected => "VPN_PROVIDER_REDIRECTED",
    ProviderBadResponse => "VPN_PROVIDER_BAD_RESPONSE",
    ProviderError => "VPN_PROVIDER_ERROR",
    VerificationInvalid => "VPN_VERIFICATION_INVALID",
    ServerNotFound => "VPN_SERVER_NOT_FOUND",
    ServerSelectionInvalid => "VPN_SERVER_SELECTION_INVALID",
    RandomUnavailable => "VPN_RANDOM_UNAVAILABLE",
    ServerListUnverified => "VPN_SERVER_LIST_UNVERIFIED",
}

// What a refused webhook call answers with.
codes! { WebhookRefusalCode:
    NotFound => "WEBHOOK_NOT_FOUND",
    LimitReached => "WEBHOOK_LIMIT_REACHED",
    NameRequired => "WEBHOOK_NAME_REQUIRED",
    NameLength => "WEBHOOK_NAME_LENGTH",
    NoEvents => "WEBHOOK_NO_EVENTS",
    EventNotOffered => "WEBHOOK_EVENT_NOT_OFFERED",
    RouteUnknown => "WEBHOOK_ROUTE_UNKNOWN",
    TemplateInvalid => "WEBHOOK_TEMPLATE_INVALID",
    AddressInvalid => "WEBHOOK_ADDRESS_INVALID",
    HeaderInvalid => "WEBHOOK_HEADER_INVALID",
    UsernameInvalid => "WEBHOOK_USERNAME_INVALID",
    BasicLength => "WEBHOOK_BASIC_LENGTH",
    SecretLength => "WEBHOOK_SECRET_LENGTH",
    SecretNotBase64 => "WEBHOOK_SECRET_NOT_BASE64",
    KeyNotKept => "WEBHOOK_KEY_NOT_KEPT",
    SecretUnknown => "WEBHOOK_SECRET_UNKNOWN",
    SecretUnusable => "WEBHOOK_SECRET_UNUSABLE",
}

// What a refused SMB share, or a folder on one, answers with.
codes! { ShareRefusalCode:
    NameRequired => "SMB_SHARE_NAME_REQUIRED",
    HostRequired => "SMB_SHARE_HOST_REQUIRED",
    HostInvalid => "SMB_SHARE_HOST_INVALID",
    PortInvalid => "SMB_SHARE_PORT_INVALID",
    ShareRequired => "SMB_SHARE_SHARE_REQUIRED",
    ShareInvalid => "SMB_SHARE_SHARE_INVALID",
    UsernameRequired => "SMB_SHARE_USERNAME_REQUIRED",
    NotFound => "SMB_SHARE_NOT_FOUND",
    InUse => "SMB_SHARE_IN_USE",
    PasswordNotSaved => "SMB_SHARE_PASSWORD_NOT_SAVED",
    PasswordUnreadable => "SMB_SHARE_PASSWORD_UNREADABLE",
    FolderInvalid => "SMB_SHARE_FOLDER_INVALID",
    HostAmbiguous => "SMB_SHARE_HOST_AMBIGUOUS",
}

// What a refused passkey ceremony or change answers with.
codes! { PasskeyCode:
    OriginUnsupported => "PASSKEY_ORIGIN_UNSUPPORTED",
    CeremonyExpired => "PASSKEY_CEREMONY_EXPIRED",
    Rejected => "PASSKEY_REFUSED",
    NotAvailable => "PASSKEY_NOT_AVAILABLE",
    NameInvalid => "PASSKEY_NAME_INVALID",
    AlreadyAdded => "PASSKEY_ALREADY_ADDED",
    TooMany => "PASSKEY_LIMIT_REACHED",
    NotFound => "PASSKEY_NOT_FOUND",
}

// What a refused change to one-time codes answers with.
codes! { OneTimeCodesCode:
    AlreadyOn => "ONE_TIME_CODES_ALREADY_ON",
    NotStarted => "ONE_TIME_CODES_NOT_STARTED",
    NotOn => "ONE_TIME_CODES_NOT_ON",
    CodeInvalid => "ONE_TIME_CODE_INVALID",
    LoginNotSet => "ONE_TIME_CODES_LOGIN_NOT_SET",
}

// What a provider sign-in that did not finish answers with. The provider's own
// reasons go by an `OidcCode`.
codes! { SignInCode:
    NotAvailable => "SIGN_IN_NOT_AVAILABLE",
    RequestRefused => "SIGN_IN_REQUEST_REFUSED",
    Expired => "SIGN_IN_EXPIRED",
    ProviderChanged => "SIGN_IN_PROVIDER_CHANGED",
    AccountNotAllowed => "SIGN_IN_ACCOUNT_NOT_ALLOWED",
    GroupRequired => "SIGN_IN_GROUP_REQUIRED",
    GroupsMissing => "SIGN_IN_GROUPS_MISSING",
    GroupsMalformed => "SIGN_IN_GROUPS_MALFORMED",
    GroupsTooMany => "SIGN_IN_GROUPS_TOO_MANY",
    ReauthRequired => "SIGN_IN_REAUTH_REQUIRED",
    SessionEnded => "SIGN_IN_SESSION_ENDED",
    RateLimited => "SIGN_IN_RATE_LIMITED",
    Failed => "SIGN_IN_FAILED",
}

// What refused provider settings answer with. The provider's own reasons go by
// an `OidcCode`.
codes! { ProviderRefusalCode:
    NameInvalid => "OIDC_NAME_INVALID",
    SettingTooLong => "OIDC_SETTING_TOO_LONG",
    GateRequired => "OIDC_GATE_REQUIRED",
    SessionRequired => "OIDC_SESSION_REQUIRED",
}

// What the provider's side of a sign-in was refused for.
codes! { OidcCode:
    IssuerInvalid => "OIDC_ISSUER_INVALID",
    ClientIdInvalid => "OAUTH_CLIENT_ID_INVALID",
    ClientSecretInvalid => "OAUTH_CLIENT_SECRET_INVALID",
    RedirectUriInvalid => "OAUTH_REDIRECT_URI_INVALID",
    ScopeInvalid => "OAUTH_SCOPE_INVALID",
    GroupsClaimNameInvalid => "OIDC_GROUPS_CLAIM_NAME_INVALID",
    CaCertificateInvalid => "OAUTH_CA_CERTIFICATE_INVALID",
    ProviderUnreachable => "OAUTH_PROVIDER_UNREACHABLE",
    ProviderTimeout => "OAUTH_PROVIDER_TIMEOUT",
    ProviderTls => "OAUTH_PROVIDER_TLS",
    ProviderAddressRefused => "OAUTH_PROVIDER_ADDRESS_REFUSED",
    ProviderUnavailable => "OAUTH_PROVIDER_UNAVAILABLE",
    ProviderHttpStatus => "OAUTH_PROVIDER_HTTP_STATUS",
    ResponseTooLarge => "OAUTH_RESPONSE_TOO_LARGE",
    ResponseMalformed => "OAUTH_RESPONSE_MALFORMED",
    DiscoveryInvalid => "OIDC_DISCOVERY_INVALID",
    DiscoveryIssuerMismatch => "OIDC_DISCOVERY_ISSUER_MISMATCH",
    DiscoveryUnsupported => "OIDC_DISCOVERY_UNSUPPORTED",
    JwksInvalid => "OIDC_JWKS_INVALID",
    KeyUnknown => "OIDC_KEY_UNKNOWN",
    CallbackMalformed => "OAUTH_CALLBACK_MALFORMED",
    StateMismatch => "OAUTH_STATE_MISMATCH",
    IssuerParameterMissing => "OAUTH_ISS_PARAMETER_MISSING",
    IssuerParameterMismatch => "OAUTH_ISS_PARAMETER_MISMATCH",
    AuthorizationRefused => "OAUTH_AUTHORIZATION_REFUSED",
    TokenRequestRefused => "OAUTH_TOKEN_REQUEST_REFUSED",
    TokenResponseInvalid => "OAUTH_TOKEN_RESPONSE_INVALID",
    TokenMalformed => "OIDC_TOKEN_MALFORMED",
    TokenHeaderUnsupported => "OIDC_TOKEN_HEADER_UNSUPPORTED",
    TokenTypeRejected => "OIDC_TOKEN_TYPE_REJECTED",
    TokenAlgorithmRejected => "OIDC_TOKEN_ALGORITHM_REJECTED",
    TokenSignatureInvalid => "OIDC_TOKEN_SIGNATURE_INVALID",
    TokenIssuerMismatch => "OIDC_TOKEN_ISSUER_MISMATCH",
    TokenAudienceMismatch => "OIDC_TOKEN_AUDIENCE_MISMATCH",
    TokenAzpMismatch => "OIDC_TOKEN_AZP_MISMATCH",
    TokenExpired => "OIDC_TOKEN_EXPIRED",
    TokenNotYetValid => "OIDC_TOKEN_NOT_YET_VALID",
    TokenTooOld => "OIDC_TOKEN_TOO_OLD",
    TokenClaimMissing => "OIDC_TOKEN_CLAIM_MISSING",
    TokenClaimInvalid => "OIDC_TOKEN_CLAIM_INVALID",
    NonceMismatch => "OIDC_NONCE_MISMATCH",
    AtHashMismatch => "OIDC_AT_HASH_MISMATCH",
    UserInfoSubjectMismatch => "OIDC_USERINFO_SUBJECT_MISMATCH",
    UserInfoFormatUnsupported => "OIDC_USERINFO_FORMAT_UNSUPPORTED",
    LogoutTokenEventMissing => "OIDC_LOGOUT_TOKEN_EVENT_MISSING",
    LogoutTokenNoncePresent => "OIDC_LOGOUT_TOKEN_NONCE_PRESENT",
    LogoutTokenSubjectMissing => "OIDC_LOGOUT_TOKEN_SUBJECT_MISSING",
    LogoutTokenSessionOnly => "OIDC_LOGOUT_TOKEN_SESSION_ONLY",
    LogoutTokenRepeated => "OIDC_LOGOUT_TOKEN_REPEATED",
    RandomUnavailable => "OAUTH_RANDOM_UNAVAILABLE",
}

// What a refusal of another device answers with, over HTTP and GraphQL alike.
codes! { PairingErrorCode:
    // There is no app around this server to show a code.
    Unavailable => "OTHER_DEVICES_UNAVAILABLE",
    OtherDevicesOff => "OTHER_DEVICES_OFF",
    WrongCode => "PAIR_CODE_WRONG",
    Paused => "PAIRING_PAUSED",
    Closed => "PAIRING_CLOSED",
    TooManyDevices => "PAIRED_DEVICES_FULL",
    RandomUnavailable => "RANDOM_UNAVAILABLE",
    Internal => "INTERNAL",
}

// The code every upload refused by a server that has none carries.
pub const UPLOADS_UNAVAILABLE: &str = "UPLOADS_UNAVAILABLE";

// What a refused posting request answers with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PostingRefusalCode {
    Job(PostingCode),
    // The server has no uploads.
    UploadsUnavailable,
}

impl PostingRefusalCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Job(code) => code.as_str(),
            Self::UploadsUnavailable => UPLOADS_UNAVAILABLE,
        }
    }
}

// A posting job refused, held or failed. A caller decides on the code, never
// on the words beside it.
codes! { PostingCode:
    // The `posting.enabled` setting is off. Posting is not a download class,
    // so it has no `ClassNames` of its own.
    Disabled => "POSTING_DISABLED",
    // A setting is outside what can be posted with.
    SettingsInvalid => "POSTING_SETTINGS_INVALID",
    // The job's inputs cannot be planned: none, unreadable, not plain names,
    // too many, or nothing with bytes.
    PlanInvalid => "POSTING_PLAN_INVALID",
    // A job held: no server may be posted to.
    NoServer => "POSTING_NO_SERVER",
    // A job held: every server it may post to refused the account or its
    // login (481, 482, 452, or a 480 or 502 at login). The text names the
    // last refusal.
    ServerRefused => "POSTING_SERVER_REFUSED",
    // A job held: every server it may post to does not allow posting (440,
    // 500, or 483 to POST). The text names the last refusal.
    NotPermitted => "POSTING_NOT_PERMITTED",
    // An input changed between the plan and the post; the text names it.
    InputChanged => "POSTING_INPUT_CHANGED",
    // An input could not be read during the post.
    InputUnreadable => "POSTING_INPUT_UNREADABLE",
    // The staging folder or a file in it could not be written.
    StagingFailed => "POSTING_STAGING_FAILED",
    // The recovery set could not be made.
    RecoveryFailed => "POSTING_RECOVERY_FAILED",
    // A 7z job's archive could not be made.
    ArchiveFailed => "POSTING_ARCHIVE_FAILED",
    // A 7z job's rebuilt archive differs from the one its posted articles came
    // from, so it cannot be posted on.
    ArchiveChanged => "POSTING_ARCHIVE_CHANGED",
    // The servers did not take the job's articles. The job's failure reason
    // says why (`REJECTED`, `SERVER_ERRORS_EXHAUSTED`, `LOST_SENDS_EXHAUSTED`,
    // `CHECK_NEVER_FOUND`, ...),
    // and a part that was not delivered keeps its last try.
    PostFailed => "POSTING_POST_FAILED",
    // The job's saved state could not be read back.
    StateUnreadable => "POSTING_STATE_UNREADABLE",
    // The NZB could not be written.
    NzbFailed => "POSTING_NZB_FAILED",
    // The job's state could not be saved during its run; the job is paused.
    SaveFailed => "POSTING_SAVE_FAILED",
    // A 7z job's archive password cannot be used. The error's reason says why:
    // `EMPTY`, `TOO_LONG`, `CONTROL_CHARACTER`, or `NEEDS_7Z` for a job that
    // posts its files as they are.
    PasswordInvalid => "POSTING_PASSWORD_INVALID",
    // An archive password is not stored while the instance's encryption key is
    // held in memory only.
    PasswordNeedsKey => "POSTING_PASSWORD_NEEDS_KEY",
    // A job's archive is encrypted and its password is gone.
    PasswordMissing => "POSTING_PASSWORD_MISSING",
    // No posting job has that id.
    JobNotFound => "POSTING_JOB_NOT_FOUND",
    // The job is not in a state the request applies to.
    JobState => "POSTING_JOB_STATE",
    // No posting profile has that name.
    ProfileNotFound => "POSTING_PROFILE_NOT_FOUND",
    // The most posting profiles there may be exist already.
    TooManyProfiles => "POSTING_TOO_MANY_PROFILES",
    // A job's or profile's chosen servers cannot be used: a server listed
    // twice, a server that does not exist, or too many. The error's reason
    // says which, and names the server.
    ServersInvalid => "POSTING_SERVERS_INVALID",
}

// A torrent made of files refused, or its job failed.
codes! { TorrentCode:
    // Torrents are off: nothing is made, resumed or added.
    TorrentsDisabled => DisabledCode::Torrents.as_str(),
    // The server has no uploads.
    UploadsUnavailable => UPLOADS_UNAVAILABLE,
    // The .torrent was made, but its seeding could not be added.
    SeedFailed => "TORRENT_SEED_FAILED",
    // The made .torrent could not be written.
    WriteFailed => "TORRENT_WRITE_FAILED",
    // A request's options are out of bounds or malformed.
    OptionsInvalid => "TORRENT_OPTIONS_INVALID",
    // The source lists more files than a job's saved state holds.
    SourceTooLarge => "TORRENT_SOURCE_TOO_LARGE",
    // No torrent job has that id.
    JobNotFound => "TORRENT_JOB_NOT_FOUND",
    // The job's status does not allow the action.
    JobState => "TORRENT_JOB_STATE",
    // A tracker's copy that is not a torrent, or is too large.
    CopyInvalid => "TORRENT_COPY_INVALID",
    // The torrent client refused a tracker's copy.
    CopyNotAdded => "TORRENT_COPY_NOT_ADDED",
    // A tracker's copy that does not describe the same data as the torrent
    // the job made: nothing is added.
    CopyDifferent => "TORRENT_COPY_DIFFERENT",
    // The job's saved listing of its source could not be read back.
    StateUnreadable => "TORRENT_STATE_UNREADABLE",
    // The made .torrent is gone or changed on disk.
    FileUnreadable => "TORRENT_FILE_UNREADABLE",

    // The engine's.
    //
    // The source does not exist or cannot be read.
    SourceUnreadable => "TORRENT_SOURCE_UNREADABLE",
    SourceNotAFile => "TORRENT_SOURCE_NOT_A_FILE",
    NameNotUtf8 => "TORRENT_NAME_NOT_UTF8",
    LinkOutsideSource => "TORRENT_LINK_OUTSIDE_SOURCE",
    LinkLoop => "TORRENT_LINK_LOOP",
    NoFiles => "TORRENT_NO_FILES",
    AllFilesFiltered => "TORRENT_ALL_FILES_FILTERED",
    ZeroSize => "TORRENT_ZERO_SIZE",
    InvalidPieceSize => "TORRENT_INVALID_PIECE_SIZE",
    NameClash => "TORRENT_NAME_CLASH",
    TooManyPieces => "TORRENT_TOO_MANY_PIECES",
    TooLarge => "TORRENT_TOO_LARGE",
    SourceChanged => "TORRENT_SOURCE_CHANGED",
    Stopped => "TORRENT_STOPPED",
    HashingFailed => "TORRENT_HASHING_FAILED",
    Unloadable => "TORRENT_UNLOADABLE",
}

macro_rules! read_from_a_row {
    ($($type:ident,)+) => {
        $(impl $type {
            // The code a job's row holds. `None` for one this version does
            // not know.
            pub fn from_stored(stored: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|code| code.as_str() == stored)
            }
        })+
    };
}

read_from_a_row! {
    PostingCode,
    TorrentCode,
}

// What a refused client config answers with.
codes! { ClientConfigCode:
    TooLarge => "CLIENT_CONFIG_TOO_LARGE",
    NotRecognised => "CLIENT_CONFIG_NOT_RECOGNISED",
    WrongClient => "CLIENT_CONFIG_WRONG_CLIENT",
    Invalid => "CLIENT_CONFIG_INVALID",
    PathMapInvalid => "CLIENT_CONFIG_PATH_MAP_INVALID",
}

// Why the API of rules refuses a request.
codes! { RuleErrorCode:
    Unavailable => "RULES_UNAVAILABLE",
    Refused => "RULE_REFUSED",
    FormRefused => "RULE_FORM_REFUSED",
    FormTooLarge => "RULE_FORM_TOO_LARGE",
    FieldUnknown => "RULE_FIELD_UNKNOWN",
    RevisionMoved => "RULE_REVISION_MOVED",
    MatchesMoved => "RULE_MATCHES_MOVED",
    NameTaken => "RULE_NAME_TAKEN",
    NameInvalid => "RULE_NAME_INVALID",
    LimitReached => "RULE_LIMIT_REACHED",
    TextTooLarge => "RULE_TEXT_TOO_LARGE",
    RevisionsExhausted => "RULE_REVISIONS_EXHAUSTED",
    PositionInvalid => "RULE_POSITION_INVALID",
}

// What an add a class of job cannot take answers with, because the class is
// not running or is turned off.
codes! { DisabledCode:
    Nzb => "NZB_DISABLED",
    Torrents => "TORRENTS_DISABLED",
}

impl From<Unanswered> for RefusalCode {
    fn from(unanswered: Unanswered) -> Self {
        match unanswered {
            Unanswered::TimedOut | Unanswered::Held => Self::StorageNotAnswering,
            Unanswered::Stopping => Self::Internal,
        }
    }
}

impl From<CrossSeedingRefusal> for RefusalCode {
    fn from(refused: CrossSeedingRefusal) -> Self {
        match refused {
            CrossSeedingRefusal::Off => Self::CrossSeedingOff,
            CrossSeedingRefusal::LeftOut => Self::NotInBuild,
        }
    }
}

impl From<SearchingRefusal> for RefusalCode {
    fn from(refused: SearchingRefusal) -> Self {
        match refused {
            SearchingRefusal::CrossSeeding(refused) => refused.into(),
            SearchingRefusal::SearchSources(SearchSourcesLeftOut) => Self::NotInBuild,
        }
    }
}

#[cfg(test)]
mod tests;
