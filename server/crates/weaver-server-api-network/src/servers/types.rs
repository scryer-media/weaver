// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use base64::Engine;
use graphql_turbo::SimpleObject;
use weaver_server_api_types::resolve::servers::certificate_fingerprint;

use weaver_server_api_types::servers::types::{
    AdoptableTlsNameMismatchCertificate, LegConnectionTest,
};

#[derive(Debug, Clone, SimpleObject)]
pub struct TestConnectionResult {
    pub legs: Vec<LegConnectionTest>,
    pub success: bool,
    pub message: String,
    pub latency_ms: Option<u64>,
    /// Command-to-status-line round trip on the open session. `latencyMs` is
    /// the whole connect (TCP, TLS, authentication); this is the distance the
    /// download lanes have to work against.
    pub first_byte_latency_ms: Option<u64>,
    /// "good", "moderate" or "slow" for `firstByteLatencyMs`. Descriptive: the
    /// download depth is chosen automatically and needs no operator input.
    pub first_byte_latency_band: Option<String>,
    pub supports_pipelining: bool,
    pub adoptable_tls_name_mismatch_certificate: Option<AdoptableTlsNameMismatchCertificate>,
    /// IANA name of the negotiated TLS suite with weaver's CPU-preferred family offered first.
    pub tls_cipher_suite: Option<String>,
    /// Whether the server followed the client's cipher order (null when not determined).
    pub tls_honors_client_cipher_order: Option<bool>,
}

impl From<weaver_server_core::servers::ServerConnectivityResult> for TestConnectionResult {
    fn from(result: weaver_server_core::servers::ServerConnectivityResult) -> Self {
        Self {
            legs: Vec::new(),
            success: result.success(),
            message: result.message(),
            latency_ms: result.latency_ms,
            first_byte_latency_ms: result.first_byte_latency_ms,
            first_byte_latency_band: result
                .first_byte_latency_band
                .map(|band| band.label().to_owned()),
            supports_pipelining: result.supports_pipelining,
            adoptable_tls_name_mismatch_certificate: result
                .adoptable_tls_name_mismatch_certificate_der
                .map(|der| AdoptableTlsNameMismatchCertificate {
                    names: weaver_nntp::tls::certificate_names(&der),
                    sha256_fingerprint: certificate_fingerprint(Some(&der))
                        .expect("certificate fingerprint exists for DER"),
                    der_base64: base64::engine::general_purpose::STANDARD.encode(der),
                }),
            tls_cipher_suite: result.tls_cipher_suite,
            tls_honors_client_cipher_order: result.tls_honors_client_cipher_order,
        }
    }
}
