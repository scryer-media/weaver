// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// TLS to a server a provider lists by address and certifies itself: the
// certificate chains to the provider's own authority and names the server as
// the provider's list does. The address is dialled as listed, so no name is
// looked up, and the public roots are not trusted.

use super::VpnProviderRefusal;
use std::sync::Arc;
use tokio_rustls::rustls::client::{
    WebPkiServerVerifier,
    danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
};
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject as _};
use tokio_rustls::rustls::{
    ClientConfig, DigitallySignedStruct, Error, RootCertStore, SignatureScheme,
    crypto::aws_lc_rs::default_provider,
};

// What a server's certificate must be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedCertificate {
    // The authority it chains to, in PEM. No other is trusted.
    pub authority: &'static [u8],
    // The name it is issued to, whatever address the request dials.
    pub name: String,
}

// Full WebPKI verification, against `name` in place of the address dialled.
#[derive(Debug)]
struct NamedServer {
    inner: Arc<WebPkiServerVerifier>,
    name: ServerName<'static>,
}

impl ServerCertVerifier for NamedServer {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _dialled: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        self.inner
            .verify_server_cert(end_entity, intermediates, &self.name, ocsp_response, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

// A client configuration that trusts only `pin`. `BadResponse` when the name
// the provider listed is not one a certificate can carry.
pub fn client_config(pin: &PinnedCertificate) -> Result<ClientConfig, VpnProviderRefusal> {
    let unusable = |_| VpnProviderRefusal::BadResponse;
    let name =
        ServerName::try_from(pin.name.clone()).map_err(|_| VpnProviderRefusal::BadResponse)?;
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(pin.authority) {
        let certificate = certificate.map_err(|_| VpnProviderRefusal::BadResponse)?;
        roots.add(certificate).map_err(unusable)?;
    }
    let provider = Arc::new(default_provider());
    let inner = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone())
        .build()
        .map_err(|_| VpnProviderRefusal::BadResponse)?;
    Ok(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(unusable)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(NamedServer { inner, name }))
        .with_no_client_auth())
}
