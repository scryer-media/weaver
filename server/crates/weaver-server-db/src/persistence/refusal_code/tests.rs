// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;

use super::*;

// Every code of `RefusalCode`'s own, as released. A code is only ever added: a
// released one is never changed or taken out.
const RELEASED: &[&str] = &[
    "INVALID_API_KEY",
    "AUTHENTICATION_REQUIRED",
    "BROWSER_VERIFICATION_REQUIRED",
    "FORBIDDEN",
    "REQUEST_TOO_LARGE",
    "MCP_DISABLED",
    "MCP_ORIGIN_NOT_ALLOWED",
    "MCP_API_KEY_REQUIRED",
    "MCP_API_KEY_INVALID",
    "MCP_REQUEST_TOO_LARGE",
    "MCP_REQUEST_BODY_UNREADABLE",
    "NOT_FOUND",
    "INVALID_INPUT",
    "CONFLICT",
    "UPLOAD_TOO_LARGE",
    "RATE_LIMITED",
    "REAUTH_REQUIRED",
    "INTERNAL",
    "INVALID_BROWSER_REQUEST",
    "INVALID_PROXY_PROTOCOL",
    "LOGIN_NOT_ENABLED",
    "PASSWORD_LOGIN_DISABLED",
    "INVALID_PASSWORD",
    "ONE_TIME_CODE_REQUIRED",
    "PASSKEY_REQUEST_INVALID",
    "SESSION_REVOCATION_FAILED",
    "SETUP_UNAVAILABLE",
    "SETUP_RATE_LIMITED",
    "SETUP_COMPLETE",
    "SETUP_CODE_REQUIRED",
    "SETUP_LOCAL_ONLY",
    "INVALID_SETUP",
    "INVALID_BIND_ADDRESS",
    "INVALID_TRUSTED_NETWORKS",
    "ENV_PINNED",
    "SETUP_HASH_FAILED",
    "SETUP_SAVE_FAILED",
    "PAYLOAD_TOO_LARGE",
    "BAD_USER_INPUT",
    "MCP_GRAPHQL_ERROR",
    "NOT_ALLOWED_FOR_SCRIPT_RUN",
    "ANNOUNCES_FULL",
    "STORAGE_FULL",
    "CURSOR_INVALID",
    "CURSOR_EXPIRED",
    "STORAGE_NOT_ANSWERING",
    "BATCH_TOO_LARGE",
    "NAME_TAKEN",
    "TORRENTS_LOADING",
    "TORRENTS_UNAVAILABLE",
    "REFUSED",
    "DUPLICATE",
    "DUPLICATE_BLOCKED",
    "IDEMPOTENCY_CONFLICT",
    "NO_NETWORK",
    "PARKED",
    "FETCH_FAILED",
    "FEED_UNREADABLE",
    "SCHEDULER_ERROR",
    "INVALID_NAME",
    "NO_SUCH_PATH",
    "PADDING_FILE",
    "LINKED_PATH",
    "NO_ROOT_FOLDER",
    "SHARED_FILE",
    "RENAME_FAILED",
    "SERVER_LIMIT",
    "TLS_NAME_MISMATCH",
    "SERVER_TEST_FAILED",
    "AUTH_BUSY",
    "STRICT_SECURITY",
    "LEGACY_NETWORK_ACCESS",
    "AUTHENTICATED_NETWORK_ACCESS",
    "INVALID_NETWORK_POLICY",
    "INVALID_TRUSTED_PROXIES",
    "DUPLICATE_TRUSTED_PROXY",
    "DUPLICATE_TRUSTED_NETWORK",
    "OAUTH_CLIENT_UNKNOWN",
    "OAUTH_REDIRECT_MISMATCH",
    "SCRIPTS_NOT_OFFERED",
    "SCRIPT_HEADER_INVALID",
    "SCRIPT_FOLDER_INSIDE_STATE",
    "SCRIPT_TEST_BUSY",
    "SECRET_IN_USE",
    "SANDBOX_REQUIRED_BUT_OFF",
    "NOT_ALLOWED_FOR_TRIGGER",
    "NOT_A_SCRIPT_RUN",
    "SCRIPT_RUN_ENDED",
    "SCRIPT_RUNTIME_UNSUPPORTED",
    "SCRIPT_RUNTIME_NOT_IN_CONTAINER",
    "SCRIPT_RUNTIME_UNAVAILABLE",
    "SCRIPT_RUNTIME_BUSY",
    "SCRIPT_RUNTIME_ALREADY_INSTALLED",
    "SCRIPT_RUNTIME_NOT_INSTALLED",
    "SCRIPT_RUNTIME_VERSION_INVALID",
    "SCRIPT_RUNTIME_VERSION_NOT_REPORTED",
    "SCRIPT_RUNTIME_LINE_NOT_OFFERED",
    "SCRIPT_RUNTIME_DISK_FAILED",
    "I2P_STORAGE",
    "CONFIRMATION_ID_INVALID",
    "CONFIRMATIONS_FULL",
    "NOT_IN_BUILD",
    "CROSS_SEEDING_OFF",
];

fn words<T: Copy>(codes: &[T], word: impl Fn(T) -> &'static str) -> Vec<&'static str> {
    codes.iter().copied().map(word).collect()
}

#[test]
fn every_code_is_unique_and_as_released() {
    let codes = words(RefusalCode::OWN, RefusalCode::as_str);
    assert_eq!(codes, RELEASED);
    assert_eq!(codes.iter().collect::<BTreeSet<_>>().len(), codes.len());
}

// Each domain's codes, as released, and as a `RefusalCode` sends them. The
// posting codes are pinned beside the rows that hold them.
#[test]
fn every_domains_codes_are_as_released() {
    assert_eq!(
        words(NetworkRefusalCode::ALL, |code| RefusalCode::Network(code)
            .as_str()),
        [
            "EGRESS_NAME_LENGTH",
            "EGRESS_SYSTEM_IMMUTABLE",
            "EGRESS_SYSTEM_BINDING_RESERVED",
            "EGRESS_INTERFACE_NAME_INVALID",
            "EGRESS_INTERFACE_NAME_REQUIRED",
            "EGRESS_INTERFACE_BINDING_UNSUPPORTED",
            "EGRESS_SOURCE_ADDRESS_REQUIRED",
            "EGRESS_SOURCE_ADDRESS_INVALID",
            "EGRESS_SOURCE_ADDRESS_NOT_UNICAST",
            "EGRESS_SPEED_LIMIT_TOO_LARGE",
            "EGRESS_QUOTA_LIMIT_TOO_LARGE",
            "EGRESS_QUOTA_RESET_TIME_RANGE",
            "EGRESS_QUOTA_RESET_DAY_RANGE",
            "EGRESS_QUOTA_SOFT_ABOVE_HARD",
            "BANDWIDTH_LIMIT_TOO_LARGE",
            "BANDWIDTH_SPLIT_RANGE",
            "EGRESS_NOT_FOUND",
            "EGRESS_SYSTEM_UNDELETABLE",
            "EGRESS_IN_USE",
            "POOL_NAME_LENGTH",
            "POOL_MEMBER_COUNT",
            "POOL_PROXY_REPEATED",
            "POOL_PROXY_MISSING",
            "POOL_MEMBER_KIND_MISMATCH",
            "POOL_NOT_FOUND",
            "POOL_IN_USE",
            "POOL_EDIT_REPEATS_PROXY",
            "POOL_IN_USE_EMPTY",
            "ROUTE_LEG_COUNT",
            "ROUTE_LEG_WEIGHT_RANGE",
            "ROUTE_LEG_WEIGHT_SUM",
            "ROUTE_LADDER_RUNG_COUNT",
            "ROUTE_CHAIN_LENGTH",
            "ROUTE_DIRECT_PATH_FALSE",
            "ROUTE_AND_ROUTING_BOTH",
            "ROUTE_EGRESS_MISSING",
            "ROUTE_EGRESS_DISABLED",
            "ROUTE_POOL_MISSING",
            "ROUTE_POOL_EMPTY",
            "ROUTE_PROXY_MISSING",
            "ROUTE_PROXY_REPEATED",
            "ROUTE_PROXY_COUNT",
            "ROUTE_CHAIN_TRANSPORT",
            "ROUTE_I2P_LAST_HOP",
            "ROUTE_I2P_TORRENT_ONLY",
            "ROUTE_I2P_NOT_MIXED",
            "ROUTE_HAS_ADVANCED_LEGS",
            "ROUTE_CONSUMER_NOT_FOUND",
            "WIREGUARD_PROXY_PATH_CONFLICT",
            "WIREGUARD_INSTANCE_LIMIT",
            "PROXY_NAME_LENGTH",
            "PROXY_ENDPOINT_INVALID",
            "PROXY_TIMEOUT_RANGE",
            "PROXY_ADDRESS_COUNT",
            "PROXY_DNS_SERVER_COUNT",
            "PROXY_DNS_SERVER_INVALID",
            "PROXY_DNS_SERVERS_REQUIRED",
            "PROXY_DNS_TLS_NAME_INVALID",
            "PROXY_DNS_URL_INVALID",
            "PROXY_DNS_URL_HOSTNAME",
            "PROXY_DNS_URL_SECRET_MISPLACED",
            "PROXY_DNS_URL_SECRET_UNKNOWN",
            "PROXY_DNS_URL_SECRET_INVALID",
            "PROXY_DNS_PLAIN_AFTER_ENCRYPTED",
            "PROXY_DNS_SERVER_DUPLICATE",
            "PROXY_CREDENTIAL_TOO_LARGE",
            "PROXY_SSH_USERNAME_REQUIRED",
            "PROXY_SSH_KEY_REQUIRED",
            "PROXY_SSH_PASSWORD_UNSUPPORTED",
            "PROXY_SOCKS5_PASSWORD_NEEDS_USERNAME",
            "PROXY_SOCKS5_CREDENTIAL_LENGTH",
            "PROXY_HTTP_USERNAME_COLON",
            "PROXY_HTTP3_PASSWORD_NEEDS_USERNAME",
            "PROXY_I2P_CREDENTIAL_UNSUPPORTED",
            "PROXY_I2P_QUANTITY_RANGE",
            "PROXY_I2P_LENGTH_RANGE",
            "PROXY_I2P_VARIANCE_RANGE",
            "I2P_BUILTIN_UNAVAILABLE",
            "I2P_BUILTIN_PATH_CONFLICT",
            "I2P_ROUTE_AND_DNS_UNCONFIRMED",
            "PROXY_TUNNEL_CONFIGURATION",
            "PROXY_KIND_IMMUTABLE",
            "PROXY_KIND_LOCKED_BY_POOL",
            "PROXY_LIMIT_REACHED",
            "PROXY_REVISION_CHANGED",
            "PROXY_NOT_FOUND",
            "PROXY_IN_POOL",
            "PROXY_IN_USE",
            "PROXY_LAST_ON_ROUTE",
            "FEED_ROUTE_IN_USE",
            "PROXY_HOST_KEY_NOT_SSH",
            "DNS_LIST_NAME_LENGTH",
            "DNS_LIST_NOT_FOUND",
            "DNS_LIST_LIMIT_REACHED",
            "DNS_LIST_IN_USE",
            "DNS_PROFILE_NAME_LENGTH",
            "DNS_PROFILE_NOT_FOUND",
            "DNS_PROFILE_LIMIT_REACHED",
            "DNS_PROFILE_BUILT_IN",
            "DNS_PROFILE_IN_USE",
            "DNS_PROFILE_LIST_REQUIRED",
            "DNS_PROFILE_TRUST_INVALID",
            "DNS_PROFILE_NEEDS_PROXY",
            "DNS_PROFILE_NEEDS_WIREGUARD",
            "DNS_PROFILE_NEEDS_TUNNEL_DNS",
            "DNS_PROFILE_KIND",
            "DNS_PROFILE_PROXY_NAME_INVALID",
            "DNS_PROFILE_KIND_IMMUTABLE",
            "DNS_PROFILE_KIND_REQUIRED",
            "SPEED_TEST_ALREADY_RUNNING",
            "SPEED_TEST_QUEUE_BUSY",
            "SPEED_TEST_USENET_NEEDS_SERVER",
            "SPEED_TEST_TORRENT_NEEDS_TORRENT_ROUTE",
            "SPEED_TEST_TORRENTS_OFF",
            "SPEED_TEST_OVER_I2P",
            "SPEED_TEST_LEG_DOWN_ALL",
            "SPEED_TEST_QUOTA_BLOCKED",
            "SPEED_TEST_LEASE_REFUSED",
            "TEST_NEEDS_ROUTE",
            "TEST_TARGET_REQUIRED",
            "TEST_SUBJECT_IN_ROUTE",
            "TEST_PATH_COUNT",
            "TORRENT_ROUTE_LEGS",
            "TORRENT_ROUTE_EXITS",
        ]
    );
    assert_eq!(
        words(VpnProviderRefusalCode::ALL, |code| RefusalCode::Vpn(code)
            .as_str()),
        [
            "VPN_ACCOUNT_NOT_FOUND",
            "VPN_ACCOUNT_LIMIT_REACHED",
            "VPN_ACCOUNT_LABEL_LENGTH",
            "VPN_ACCOUNT_NEEDS_SIGN_IN",
            "VPN_SIGN_IN_CREDENTIALS_MISSING",
            "VPN_SIGN_IN_NAME_CONFLICT",
            "VPN_CONFIGURATION_MISSING",
            "VPN_CONFIGURATION_NOT_TAKEN",
            "VPN_PROVIDER_UNKNOWN",
            "VPN_SIGN_IN_NOT_SUPPORTED",
            "VPN_SERVER_FILTER_UNSUPPORTED",
            "VPN_SERVER_FILTER_LENGTH",
            "VPN_SIGN_IN_REFUSED",
            "VPN_TOTP_REFUSED",
            "VPN_TOTP_CODE_INVALID",
            "VPN_FIDO2_UNSUPPORTED",
            "VPN_SCOPE_MISSING",
            "VPN_SERVER_PROOF_MISMATCH",
            "VPN_PASSWORD_VERSION_UNSUPPORTED",
            "VPN_CLIENT_OUTDATED",
            "VPN_SESSION_REJECTED",
            "VPN_PROVIDER_UNREACHABLE",
            "VPN_PROVIDER_DNS_FAILED",
            "VPN_PROVIDER_ADDRESS_REFUSED",
            "VPN_PROVIDER_TLS_FAILED",
            "VPN_PROVIDER_TIMED_OUT",
            "VPN_PROVIDER_CONNECTION_REFUSED",
            "VPN_PROVIDER_CONNECTION_FAILED",
            "VPN_PROVIDER_REDIRECTED",
            "VPN_PROVIDER_BAD_RESPONSE",
            "VPN_PROVIDER_ERROR",
            "VPN_VERIFICATION_INVALID",
            "VPN_SERVER_NOT_FOUND",
            "VPN_SERVER_SELECTION_INVALID",
            "VPN_RANDOM_UNAVAILABLE",
            "VPN_SERVER_LIST_UNVERIFIED",
        ]
    );
    assert_eq!(
        words(WebhookRefusalCode::ALL, |code| RefusalCode::Webhook(code)
            .as_str()),
        [
            "WEBHOOK_NOT_FOUND",
            "WEBHOOK_LIMIT_REACHED",
            "WEBHOOK_NAME_REQUIRED",
            "WEBHOOK_NAME_LENGTH",
            "WEBHOOK_NO_EVENTS",
            "WEBHOOK_EVENT_NOT_OFFERED",
            "WEBHOOK_ROUTE_UNKNOWN",
            "WEBHOOK_TEMPLATE_INVALID",
            "WEBHOOK_ADDRESS_INVALID",
            "WEBHOOK_HEADER_INVALID",
            "WEBHOOK_USERNAME_INVALID",
            "WEBHOOK_BASIC_LENGTH",
            "WEBHOOK_SECRET_LENGTH",
            "WEBHOOK_SECRET_NOT_BASE64",
            "WEBHOOK_KEY_NOT_KEPT",
            "WEBHOOK_SECRET_UNKNOWN",
            "WEBHOOK_SECRET_UNUSABLE",
        ]
    );
    assert_eq!(
        words(ShareRefusalCode::ALL, |code| RefusalCode::Share(code)
            .as_str()),
        [
            "SMB_SHARE_NAME_REQUIRED",
            "SMB_SHARE_HOST_REQUIRED",
            "SMB_SHARE_HOST_INVALID",
            "SMB_SHARE_PORT_INVALID",
            "SMB_SHARE_SHARE_REQUIRED",
            "SMB_SHARE_SHARE_INVALID",
            "SMB_SHARE_USERNAME_REQUIRED",
            "SMB_SHARE_NOT_FOUND",
            "SMB_SHARE_IN_USE",
            "SMB_SHARE_PASSWORD_NOT_SAVED",
            "SMB_SHARE_PASSWORD_UNREADABLE",
            "SMB_SHARE_FOLDER_INVALID",
            "SMB_SHARE_HOST_AMBIGUOUS",
        ]
    );
    assert_eq!(
        words(PasskeyCode::ALL, |code| RefusalCode::Passkey(code).as_str()),
        [
            "PASSKEY_ORIGIN_UNSUPPORTED",
            "PASSKEY_CEREMONY_EXPIRED",
            "PASSKEY_REFUSED",
            "PASSKEY_NOT_AVAILABLE",
            "PASSKEY_NAME_INVALID",
            "PASSKEY_ALREADY_ADDED",
            "PASSKEY_LIMIT_REACHED",
            "PASSKEY_NOT_FOUND",
        ]
    );
    assert_eq!(
        words(OneTimeCodesCode::ALL, |code| RefusalCode::OneTimeCodes(
            code
        )
        .as_str()),
        [
            "ONE_TIME_CODES_ALREADY_ON",
            "ONE_TIME_CODES_NOT_STARTED",
            "ONE_TIME_CODES_NOT_ON",
            "ONE_TIME_CODE_INVALID",
            "ONE_TIME_CODES_LOGIN_NOT_SET",
        ]
    );
    assert_eq!(
        words(SignInCode::ALL, |code| RefusalCode::SignIn(code).as_str()),
        [
            "SIGN_IN_NOT_AVAILABLE",
            "SIGN_IN_REQUEST_REFUSED",
            "SIGN_IN_EXPIRED",
            "SIGN_IN_PROVIDER_CHANGED",
            "SIGN_IN_ACCOUNT_NOT_ALLOWED",
            "SIGN_IN_GROUP_REQUIRED",
            "SIGN_IN_GROUPS_MISSING",
            "SIGN_IN_GROUPS_MALFORMED",
            "SIGN_IN_GROUPS_TOO_MANY",
            "SIGN_IN_REAUTH_REQUIRED",
            "SIGN_IN_SESSION_ENDED",
            "SIGN_IN_RATE_LIMITED",
            "SIGN_IN_FAILED",
        ]
    );
    assert_eq!(
        words(ProviderRefusalCode::ALL, |code| RefusalCode::Provider(code)
            .as_str()),
        [
            "OIDC_NAME_INVALID",
            "OIDC_SETTING_TOO_LONG",
            "OIDC_GATE_REQUIRED",
            "OIDC_SESSION_REQUIRED",
        ]
    );
    assert_eq!(
        words(OidcCode::ALL, |code| RefusalCode::Oidc(code).as_str()),
        [
            "OIDC_ISSUER_INVALID",
            "OAUTH_CLIENT_ID_INVALID",
            "OAUTH_CLIENT_SECRET_INVALID",
            "OAUTH_REDIRECT_URI_INVALID",
            "OAUTH_SCOPE_INVALID",
            "OIDC_GROUPS_CLAIM_NAME_INVALID",
            "OAUTH_CA_CERTIFICATE_INVALID",
            "OAUTH_PROVIDER_UNREACHABLE",
            "OAUTH_PROVIDER_TIMEOUT",
            "OAUTH_PROVIDER_TLS",
            "OAUTH_PROVIDER_ADDRESS_REFUSED",
            "OAUTH_PROVIDER_UNAVAILABLE",
            "OAUTH_PROVIDER_HTTP_STATUS",
            "OAUTH_RESPONSE_TOO_LARGE",
            "OAUTH_RESPONSE_MALFORMED",
            "OIDC_DISCOVERY_INVALID",
            "OIDC_DISCOVERY_ISSUER_MISMATCH",
            "OIDC_DISCOVERY_UNSUPPORTED",
            "OIDC_JWKS_INVALID",
            "OIDC_KEY_UNKNOWN",
            "OAUTH_CALLBACK_MALFORMED",
            "OAUTH_STATE_MISMATCH",
            "OAUTH_ISS_PARAMETER_MISSING",
            "OAUTH_ISS_PARAMETER_MISMATCH",
            "OAUTH_AUTHORIZATION_REFUSED",
            "OAUTH_TOKEN_REQUEST_REFUSED",
            "OAUTH_TOKEN_RESPONSE_INVALID",
            "OIDC_TOKEN_MALFORMED",
            "OIDC_TOKEN_HEADER_UNSUPPORTED",
            "OIDC_TOKEN_TYPE_REJECTED",
            "OIDC_TOKEN_ALGORITHM_REJECTED",
            "OIDC_TOKEN_SIGNATURE_INVALID",
            "OIDC_TOKEN_ISSUER_MISMATCH",
            "OIDC_TOKEN_AUDIENCE_MISMATCH",
            "OIDC_TOKEN_AZP_MISMATCH",
            "OIDC_TOKEN_EXPIRED",
            "OIDC_TOKEN_NOT_YET_VALID",
            "OIDC_TOKEN_TOO_OLD",
            "OIDC_TOKEN_CLAIM_MISSING",
            "OIDC_TOKEN_CLAIM_INVALID",
            "OIDC_NONCE_MISMATCH",
            "OIDC_AT_HASH_MISMATCH",
            "OIDC_USERINFO_SUBJECT_MISMATCH",
            "OIDC_USERINFO_FORMAT_UNSUPPORTED",
            "OIDC_LOGOUT_TOKEN_EVENT_MISSING",
            "OIDC_LOGOUT_TOKEN_NONCE_PRESENT",
            "OIDC_LOGOUT_TOKEN_SUBJECT_MISSING",
            "OIDC_LOGOUT_TOKEN_SESSION_ONLY",
            "OIDC_LOGOUT_TOKEN_REPEATED",
            "OAUTH_RANDOM_UNAVAILABLE",
        ]
    );
    assert_eq!(
        words(PairingErrorCode::ALL, |code| RefusalCode::Pairing(code)
            .as_str()),
        [
            "OTHER_DEVICES_UNAVAILABLE",
            "OTHER_DEVICES_OFF",
            "PAIR_CODE_WRONG",
            "PAIRING_PAUSED",
            "PAIRING_CLOSED",
            "PAIRED_DEVICES_FULL",
            "RANDOM_UNAVAILABLE",
            "INTERNAL",
        ]
    );
    assert_eq!(
        words(TorrentCode::ALL, |code| RefusalCode::Torrent(code).as_str()),
        [
            "TORRENTS_DISABLED",
            "UPLOADS_UNAVAILABLE",
            "TORRENT_SEED_FAILED",
            "TORRENT_WRITE_FAILED",
            "TORRENT_OPTIONS_INVALID",
            "TORRENT_SOURCE_TOO_LARGE",
            "TORRENT_JOB_NOT_FOUND",
            "TORRENT_JOB_STATE",
            "TORRENT_COPY_INVALID",
            "TORRENT_COPY_NOT_ADDED",
            "TORRENT_COPY_DIFFERENT",
            "TORRENT_STATE_UNREADABLE",
            "TORRENT_FILE_UNREADABLE",
            "TORRENT_SOURCE_UNREADABLE",
            "TORRENT_SOURCE_NOT_A_FILE",
            "TORRENT_NAME_NOT_UTF8",
            "TORRENT_LINK_OUTSIDE_SOURCE",
            "TORRENT_LINK_LOOP",
            "TORRENT_NO_FILES",
            "TORRENT_ALL_FILES_FILTERED",
            "TORRENT_ZERO_SIZE",
            "TORRENT_INVALID_PIECE_SIZE",
            "TORRENT_NAME_CLASH",
            "TORRENT_TOO_MANY_PIECES",
            "TORRENT_TOO_LARGE",
            "TORRENT_SOURCE_CHANGED",
            "TORRENT_STOPPED",
            "TORRENT_HASHING_FAILED",
            "TORRENT_UNLOADABLE",
        ]
    );
    assert_eq!(
        words(ClientConfigCode::ALL, |code| RefusalCode::ClientConfig(
            code
        )
        .as_str()),
        [
            "CLIENT_CONFIG_TOO_LARGE",
            "CLIENT_CONFIG_NOT_RECOGNISED",
            "CLIENT_CONFIG_WRONG_CLIENT",
            "CLIENT_CONFIG_INVALID",
            "CLIENT_CONFIG_PATH_MAP_INVALID",
        ]
    );
    assert_eq!(
        words(RuleErrorCode::ALL, |code| RefusalCode::Rule(code).as_str()),
        [
            "RULES_UNAVAILABLE",
            "RULE_REFUSED",
            "RULE_FORM_REFUSED",
            "RULE_FORM_TOO_LARGE",
            "RULE_FIELD_UNKNOWN",
            "RULE_REVISION_MOVED",
            "RULE_MATCHES_MOVED",
            "RULE_NAME_TAKEN",
            "RULE_NAME_INVALID",
            "RULE_LIMIT_REACHED",
            "RULE_TEXT_TOO_LARGE",
            "RULE_REVISIONS_EXHAUSTED",
            "RULE_POSITION_INVALID",
        ]
    );
    assert_eq!(
        words(DisabledCode::ALL, |code| RefusalCode::Disabled(code)
            .as_str()),
        ["NZB_DISABLED", "TORRENTS_DISABLED",]
    );
    let uploads = RefusalCode::Posting(PostingRefusalCode::UploadsUnavailable);
    assert_eq!(uploads.as_str(), "UPLOADS_UNAVAILABLE");
}

// A domain's code is its own: none repeats another's, but `INTERNAL`, which
// means a fault everywhere, and the two a torrent job shares with the adds and
// the posts refused for the same thing.
#[test]
fn no_domain_repeats_a_code() {
    let posting = PostingCode::ALL
        .iter()
        .map(|code| RefusalCode::Posting(PostingRefusalCode::Job(*code)))
        .chain([RefusalCode::Posting(PostingRefusalCode::UploadsUnavailable)]);
    let domains = posting
        .chain(
            NetworkRefusalCode::ALL
                .iter()
                .copied()
                .map(RefusalCode::Network),
        )
        .chain(
            VpnProviderRefusalCode::ALL
                .iter()
                .copied()
                .map(RefusalCode::Vpn),
        )
        .chain(
            WebhookRefusalCode::ALL
                .iter()
                .copied()
                .map(RefusalCode::Webhook),
        )
        .chain(
            ShareRefusalCode::ALL
                .iter()
                .copied()
                .map(RefusalCode::Share),
        )
        .chain(PasskeyCode::ALL.iter().copied().map(RefusalCode::Passkey))
        .chain(
            OneTimeCodesCode::ALL
                .iter()
                .copied()
                .map(RefusalCode::OneTimeCodes),
        )
        .chain(SignInCode::ALL.iter().copied().map(RefusalCode::SignIn))
        .chain(
            ProviderRefusalCode::ALL
                .iter()
                .copied()
                .map(RefusalCode::Provider),
        )
        .chain(OidcCode::ALL.iter().copied().map(RefusalCode::Oidc))
        .chain(
            PairingErrorCode::ALL
                .iter()
                .copied()
                .map(RefusalCode::Pairing),
        )
        .chain(TorrentCode::ALL.iter().copied().map(RefusalCode::Torrent))
        .chain(
            ClientConfigCode::ALL
                .iter()
                .copied()
                .map(RefusalCode::ClientConfig),
        )
        .chain(RuleErrorCode::ALL.iter().copied().map(RefusalCode::Rule))
        .chain(DisabledCode::ALL.iter().copied().map(RefusalCode::Disabled));
    let shared = [
        RefusalCode::Pairing(PairingErrorCode::Internal),
        RefusalCode::Torrent(TorrentCode::TorrentsDisabled),
        RefusalCode::Torrent(TorrentCode::UploadsUnavailable),
    ];
    let mut seen: BTreeSet<&str> = RELEASED.iter().copied().collect();
    for code in domains.filter(|code| !shared.contains(code)) {
        assert!(
            seen.insert(code.as_str()),
            "{} is given twice",
            code.as_str()
        );
    }
    for code in shared {
        assert!(seen.contains(code.as_str()), "{}", code.as_str());
    }
}

#[test]
fn a_rows_code_is_read_back_and_an_unknown_one_is_none() {
    for code in PostingCode::ALL.iter().copied() {
        assert_eq!(PostingCode::from_stored(code.as_str()), Some(code));
    }
    for code in TorrentCode::ALL.iter().copied() {
        assert_eq!(TorrentCode::from_stored(code.as_str()), Some(code));
    }
    assert_eq!(PostingCode::from_stored("POSTING_LATER"), None);
    assert_eq!(TorrentCode::from_stored("POSTING_DISABLED"), None);
}

// A read storage gave no answer to is told from one Weaver stopped.
#[test]
fn a_read_with_no_answer_has_its_own_code() {
    for (unanswered, code) in [
        (Unanswered::TimedOut, "STORAGE_NOT_ANSWERING"),
        (Unanswered::Held, "STORAGE_NOT_ANSWERING"),
        (Unanswered::Stopping, "INTERNAL"),
    ] {
        assert_eq!(RefusalCode::from(unanswered).as_str(), code);
    }
}

// Off is told from left out: one the operator can turn on.
#[test]
fn what_keeps_cross_seeding_from_being_done_has_a_code_each() {
    use crate::persistence::cross_seeding::{CrossSeeding, CrossSeedingState};
    for (build, enabled, code) in [
        (CrossSeeding::Built, true, None),
        (CrossSeeding::Built, false, Some("CROSS_SEEDING_OFF")),
        (CrossSeeding::LeftOut, true, Some("NOT_IN_BUILD")),
        (CrossSeeding::LeftOut, false, Some("NOT_IN_BUILD")),
    ] {
        let refused = CrossSeedingState::of(build, enabled).required().err();
        let told = refused.map(|refused| RefusalCode::from(refused).as_str());
        assert_eq!(told, code, "{build:?} {enabled}");
        let searching = refused.map(|refused| RefusalCode::from(SearchingRefusal::from(refused)));
        assert_eq!(searching.map(RefusalCode::as_str), code);
    }
    let sources = SearchingRefusal::from(SearchSourcesLeftOut);
    assert_eq!(RefusalCode::from(sources).as_str(), "NOT_IN_BUILD");
}
