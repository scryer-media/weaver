// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::route_stream::RouteStream;
use std::io::{self, Cursor, Read, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};

#[cfg(not(rustls_tls))]
use bytes::BufMut;
use bytes::BytesMut;
use rustls_pki_types::{CertificateDer, UnixTime, pem::PemObject};
#[cfg(not(rustls_tls))]
use s2n_tls::{config::Config as S2nConfig, security};
#[cfg(not(rustls_tls))]
use s2n_tls_tokio::{TlsConnector as S2nTlsConnector, TlsStream as S2nTlsStream};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio_rustls::client::TlsStream as RustlsTlsStream;
use tokio_rustls::rustls::client::{
    WebPkiServerVerifier,
    danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
};
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{
    CertificateError, CipherSuite, ClientConfig, ClientConnection, DigitallySignedStruct,
    Error as RustlsError, RootCertStore, SignatureScheme, SupportedCipherSuite,
};

use crate::error::NntpError;
#[cfg(rustls_tls)]
use crate::response_fault::S2nLess;
#[cfg(not(rustls_tls))]
use crate::response_fault::S2nStep;
use crate::response_fault::{ResponseFault, TlsFault};

// Keeps normal WebPKI verification intact while allowing one explicitly
// adopted leaf certificate to bypass only a hostname mismatch.
#[derive(Debug)]
enum NameMismatchCertificatePolicy {
    Adopted(Vec<u8>),
    Capture(Arc<Mutex<Option<Vec<u8>>>>),
}

#[derive(Debug)]
struct AdoptedNameMismatchCertificateVerifier {
    inner: Arc<WebPkiServerVerifier>,
    policy: NameMismatchCertificatePolicy,
}

impl ServerCertVerifier for AdoptedNameMismatchCertificateVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(verified) => Ok(verified),
            Err(error) if is_name_mismatch(&error) => match &self.policy {
                NameMismatchCertificatePolicy::Adopted(adopted_leaf_der)
                    if end_entity.as_ref() == adopted_leaf_der.as_slice() =>
                {
                    Ok(ServerCertVerified::assertion())
                }
                NameMismatchCertificatePolicy::Capture(captured_leaf_der) => {
                    let mut captured = captured_leaf_der
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    *captured = Some(end_entity.as_ref().to_vec());
                    Err(error)
                }
                NameMismatchCertificatePolicy::Adopted(_) => Err(error),
            },
            Err(error) => Err(error),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

fn is_name_mismatch(error: &RustlsError) -> bool {
    matches!(
        error,
        RustlsError::InvalidCertificate(
            CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. }
        )
    )
}

// Stream type behind the `S2nTls` variant. Where s2n-tls is not built
// (`rustls_tls`: Windows and 32-bit Android), this aliases an uninhabited placeholder: the variant still
// typechecks (pin-project-lite cannot cfg-gate variants) but can never be
// constructed because backend selection rejects s2n there.
#[cfg(not(rustls_tls))]
type S2nTransportStream = S2nTlsStream<RouteStream>;
#[cfg(rustls_tls)]
type S2nTransportStream = UnsupportedTlsStream;

#[cfg(rustls_tls)]
pub enum UnsupportedTlsStream {}

#[cfg(rustls_tls)]
impl AsyncRead for UnsupportedTlsStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match *self.get_mut() {}
    }
}

#[cfg(rustls_tls)]
impl AsyncWrite for UnsupportedTlsStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        _buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        match *self.get_mut() {}
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match *self.get_mut() {}
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match *self.get_mut() {}
    }
}

pin_project_lite::pin_project! {
    // A transport that is either a plain TCP connection or a TLS-wrapped one.
    //
    // `ManualTls` is the production TLS path. `Tls` keeps the tokio-rustls
    // stream available for diagnostics that compare read batching behavior.
    #[project = NntpTransportProj]
    pub enum NntpTransport {
        // Unencrypted TCP.
        Plain { #[pin] inner: RouteStream, remote_addr: Option<SocketAddr> },
        // TLS-encrypted TCP through tokio-rustls.
        Tls { #[pin] inner: RustlsTlsStream<RouteStream>, remote_addr: Option<SocketAddr> },
        // TLS-encrypted TCP driven directly through rustls.
        ManualTls { inner: ManualTlsStream, remote_addr: Option<SocketAddr> },
        // TLS-encrypted TCP through s2n-tls (not built under `rustls_tls`).
        S2nTls { #[pin] inner: S2nTransportStream, remote_addr: Option<SocketAddr> },
    }
}

pub(crate) const TLS_READ_TURN_LIMIT: usize = 1024 * 1024;
// The most plaintext one TLS record carries.
pub(crate) const TLS_RECORD_PLAINTEXT: usize = 16 * 1024;
const TLS_PLAINTEXT_DRAIN_CHUNK: usize = TLS_RECORD_PLAINTEXT;
pub(crate) const TLS_BACKEND_ENV: &str = "WEAVER_NNTP_TLS_BACKEND";

#[inline]
fn read_turn_exhausted_without_plaintext(ciphertext: usize, plaintext: usize) -> bool {
    ciphertext >= TLS_READ_TURN_LIMIT && plaintext == 0
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransportReadStats {
    pub readiness_waits: u64,
    pub empty_readiness_wakes: u64,
    pub try_read_calls: u64,
    pub try_read_would_block: u64,
    pub try_read_bytes: u64,
    pub tls_read_calls: u64,
    pub tls_process_packets_calls: u64,
    pub plaintext_drain_calls: u64,
    pub plaintext_reader_calls: u64,
    pub plaintext_reader_would_block: u64,
    pub plaintext_bytes: u64,
    pub cached_plaintext_returns: u64,
    pub backend_recv_calls: u64,
    pub backend_recv_bytes: u64,
    pub backend_target_full_returns: u64,
    pub backend_pending_empty_returns: u64,
    pub backend_pending_after_bytes_returns: u64,
    pub backend_zero_returns: u64,
}

impl TransportReadStats {
    pub fn add(&mut self, other: Self) {
        self.readiness_waits += other.readiness_waits;
        self.empty_readiness_wakes += other.empty_readiness_wakes;
        self.try_read_calls += other.try_read_calls;
        self.try_read_would_block += other.try_read_would_block;
        self.try_read_bytes += other.try_read_bytes;
        self.tls_read_calls += other.tls_read_calls;
        self.tls_process_packets_calls += other.tls_process_packets_calls;
        self.plaintext_drain_calls += other.plaintext_drain_calls;
        self.plaintext_reader_calls += other.plaintext_reader_calls;
        self.plaintext_reader_would_block += other.plaintext_reader_would_block;
        self.plaintext_bytes += other.plaintext_bytes;
        self.cached_plaintext_returns += other.cached_plaintext_returns;
        self.backend_recv_calls += other.backend_recv_calls;
        self.backend_recv_bytes += other.backend_recv_bytes;
        self.backend_target_full_returns += other.backend_target_full_returns;
        self.backend_pending_empty_returns += other.backend_pending_empty_returns;
        self.backend_pending_after_bytes_returns += other.backend_pending_after_bytes_returns;
        self.backend_zero_returns += other.backend_zero_returns;
    }
}

pub struct TransportRead {
    pub bytes: usize,
    pub stats: TransportReadStats,
}

#[cfg(not(rustls_tls))]
async fn read_s2n_available_into(
    inner: &mut S2nTransportStream,
    dst: &mut BytesMut,
    target_read_size: usize,
) -> io::Result<TransportRead> {
    let started_len = dst.len();
    // The ceiling mirrors the manual-rustls lane's turn budget. Production
    // targets are built as `per_connection.min(256 KiB)` (or the 64 KiB
    // default), so the clamp is the identity on the whole tuned range — it
    // exists because `dst.reserve(target_read_size - total)` below reserves
    // the full remaining target, and an unbounded caller-supplied target
    // would turn that into a capacity-overflow abort.
    let target_read_size = target_read_size.clamp(1, TLS_READ_TURN_LIMIT);
    let mut stats = TransportReadStats::default();
    let bytes = std::future::poll_fn(|cx| {
        loop {
            let total = dst.len().saturating_sub(started_len);
            if total >= target_read_size {
                stats.backend_target_full_returns += 1;
                return std::task::Poll::Ready(Ok(total));
            }

            dst.reserve(target_read_size - total);
            let mut read_buf = ReadBuf::uninit(dst.spare_capacity_mut());
            match std::pin::Pin::new(&mut *inner).poll_read(cx, &mut read_buf) {
                std::task::Poll::Ready(Ok(())) => {
                    let n = read_buf.filled().len();
                    if n == 0 {
                        stats.backend_zero_returns += 1;
                        return std::task::Poll::Ready(Ok(total));
                    }
                    unsafe {
                        dst.advance_mut(n);
                    }
                    stats.backend_recv_calls += 1;
                    stats.backend_recv_bytes += n as u64;
                    stats.plaintext_bytes += n as u64;
                }
                std::task::Poll::Ready(Err(error)) => {
                    return std::task::Poll::Ready(Err(error));
                }
                std::task::Poll::Pending if total > 0 => {
                    stats.backend_pending_after_bytes_returns += 1;
                    return std::task::Poll::Ready(Ok(total));
                }
                std::task::Poll::Pending => {
                    stats.backend_pending_empty_returns += 1;
                    return std::task::Poll::Pending;
                }
            }
        }
    })
    .await?;

    Ok(TransportRead { bytes, stats })
}

#[cfg(rustls_tls)]
async fn read_s2n_available_into(
    inner: &mut S2nTransportStream,
    _dst: &mut BytesMut,
    _target_read_size: usize,
) -> io::Result<TransportRead> {
    match *inner {}
}

#[cfg(not(rustls_tls))]
fn s2n_negotiated_cipher_suite(inner: &S2nTransportStream) -> Option<String> {
    inner.as_ref().cipher_suite().ok().map(str::to_string)
}

#[cfg(rustls_tls)]
fn s2n_negotiated_cipher_suite(inner: &S2nTransportStream) -> Option<String> {
    match *inner {}
}

pub struct ManualTlsStream {
    tcp: RouteStream,
    session: RustlsSession,
    read_buffer: Vec<u8>,
}

// Sync rustls record engine shared by the async `ManualTls` transport and the
// blocking owned-lane transport: turns ciphertext slices into plaintext
// appended to a `BytesMut` and surfaces pending outbound TLS bytes for the
// caller's IO flavor to write.
pub(crate) struct RustlsSession {
    tls: ClientConnection,
}

impl RustlsSession {
    // Idle NNTP has no application data. EOF, plaintext, and fatal TLS
    // errors all mean the cached transport must not serve another command.
    pub(crate) fn idle_terminal(&mut self) -> bool {
        !matches!(self.tls.reader().read(&mut [0; 1]), Err(error) if error.kind() == io::ErrorKind::WouldBlock)
    }

    pub(crate) fn new(
        config: Arc<ClientConfig>,
        server_name: ServerName<'static>,
    ) -> Result<Self, NntpError> {
        Ok(Self {
            tls: ClientConnection::new(config, server_name)?,
        })
    }

    pub(crate) fn negotiated_cipher_suite(&self) -> Option<String> {
        self.tls
            .negotiated_cipher_suite()
            .map(|suite| iana_cipher_suite_name(suite.suite()))
    }

    pub(crate) fn is_handshaking(&self) -> bool {
        self.tls.is_handshaking()
    }

    // Queue plaintext for encryption: as much of `bytes` as the session's outbound limit takes and
    // return how much that was. Zero means the queue is full: drain it with
    // `next_outbound` and offer the rest again.
    pub(crate) fn buffer_plaintext_partial(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.tls.writer().write(bytes)
    }

    // Whether encrypted bytes are waiting for `next_outbound`.
    pub(crate) fn has_outbound(&self) -> bool {
        self.tls.wants_write()
    }

    // Next chunk of pending outbound TLS bytes, or `None` once drained.
    pub(crate) fn next_outbound(&mut self) -> io::Result<Option<Vec<u8>>> {
        if !self.tls.wants_write() {
            return Ok(None);
        }
        let mut outbound = Vec::new();
        self.tls.write_tls(&mut outbound)?;
        if outbound.is_empty() {
            return Ok(None);
        }
        Ok(Some(outbound))
    }
}

impl NntpTransport {
    // Returns `true` if this transport is TLS-encrypted.
    pub fn is_tls(&self) -> bool {
        matches!(
            self,
            NntpTransport::Tls { .. }
                | NntpTransport::ManualTls { .. }
                | NntpTransport::S2nTls { .. }
        )
    }

    pub fn remote_addr(&self) -> Option<SocketAddr> {
        match self {
            NntpTransport::Plain { remote_addr, .. }
            | NntpTransport::Tls { remote_addr, .. }
            | NntpTransport::ManualTls { remote_addr, .. }
            | NntpTransport::S2nTls { remote_addr, .. } => *remote_addr,
        }
    }

    // IANA name of the negotiated TLS cipher suite, when this transport is
    // TLS and the handshake has completed.
    pub fn negotiated_cipher_suite(&self) -> Option<String> {
        match self {
            NntpTransport::Plain { .. } => None,
            NntpTransport::Tls { inner, .. } => inner
                .get_ref()
                .1
                .negotiated_cipher_suite()
                .map(|suite| iana_cipher_suite_name(suite.suite())),
            NntpTransport::ManualTls { inner, .. } => inner.session.negotiated_cipher_suite(),
            NntpTransport::S2nTls { inner, .. } => s2n_negotiated_cipher_suite(inner),
        }
    }

    pub async fn read_into_buf(
        &mut self,
        dst: &mut BytesMut,
        target_read_size: usize,
    ) -> io::Result<usize> {
        match self {
            NntpTransport::Plain { inner, .. } => inner.read_buf(dst).await,
            NntpTransport::Tls { inner, .. } => inner.read_buf(dst).await,
            NntpTransport::S2nTls { inner, .. } => inner.read_buf(dst).await,
            NntpTransport::ManualTls { inner, .. } => {
                inner.read_plaintext_into(dst, target_read_size).await
            }
        }
    }

    pub async fn read_into_buf_with_stats(
        &mut self,
        dst: &mut BytesMut,
        target_read_size: usize,
    ) -> io::Result<TransportRead> {
        match self {
            NntpTransport::Plain { inner, .. } => {
                let bytes = inner.read_buf(dst).await?;
                Ok(TransportRead {
                    bytes,
                    stats: TransportReadStats {
                        try_read_calls: 1,
                        try_read_bytes: bytes as u64,
                        plaintext_bytes: bytes as u64,
                        ..TransportReadStats::default()
                    },
                })
            }
            NntpTransport::Tls { inner, .. } => {
                let bytes = inner.read_buf(dst).await?;
                Ok(TransportRead {
                    bytes,
                    stats: TransportReadStats {
                        try_read_calls: 1,
                        try_read_bytes: bytes as u64,
                        plaintext_bytes: bytes as u64,
                        ..TransportReadStats::default()
                    },
                })
            }
            NntpTransport::S2nTls { inner, .. } => {
                read_s2n_available_into(inner, dst, target_read_size).await
            }
            NntpTransport::ManualTls { inner, .. } => {
                inner
                    .read_plaintext_into_with_stats(dst, target_read_size)
                    .await
            }
        }
    }

    pub async fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        match self {
            NntpTransport::Plain { inner, .. } => inner.write_all(bytes).await,
            NntpTransport::Tls { inner, .. } => inner.write_all(bytes).await,
            NntpTransport::ManualTls { inner, .. } => inner.write_all(bytes).await,
            NntpTransport::S2nTls { inner, .. } => inner.write_all(bytes).await,
        }
    }

    pub async fn flush(&mut self) -> io::Result<()> {
        match self {
            NntpTransport::Plain { inner, .. } => inner.flush().await,
            NntpTransport::Tls { inner, .. } => inner.flush().await,
            NntpTransport::ManualTls { inner, .. } => inner.flush().await,
            NntpTransport::S2nTls { inner, .. } => inner.flush().await,
        }
    }
}

impl ManualTlsStream {
    pub(crate) async fn connect(
        tcp: impl Into<RouteStream>,
        config: Arc<ClientConfig>,
        server_name: ServerName<'static>,
    ) -> Result<Self, NntpError> {
        let session = RustlsSession::new(config, server_name)?;
        let mut stream = Self {
            tcp: tcp.into(),
            session,
            // One record's worth for the handshake; the first read sizes it
            // to the connection's profile.
            read_buffer: vec![0u8; TLS_RECORD_PLAINTEXT],
        };
        stream.complete_handshake().await.map_err(NntpError::from)?;
        Ok(stream)
    }

    async fn complete_handshake(&mut self) -> io::Result<()> {
        let mut discarded = BytesMut::new();

        while self.session.is_handshaking() {
            self.flush_tls().await?;

            if self.session.is_handshaking() {
                let n = self.tcp.read(&mut self.read_buffer).await?;
                if n == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "server closed during TLS handshake",
                    ));
                }
                self.feed_ciphertext(n, &mut discarded, None)?;
            }
        }

        self.flush_tls().await
    }

    async fn read_plaintext_into(
        &mut self,
        dst: &mut BytesMut,
        target_read_size: usize,
    ) -> io::Result<usize> {
        self.read_plaintext_into_inner(dst, target_read_size, None)
            .await
    }

    async fn read_plaintext_into_with_stats(
        &mut self,
        dst: &mut BytesMut,
        target_read_size: usize,
    ) -> io::Result<TransportRead> {
        let mut stats = TransportReadStats::default();
        let bytes = self
            .read_plaintext_into_inner(dst, target_read_size, Some(&mut stats))
            .await?;
        Ok(TransportRead { bytes, stats })
    }

    async fn read_plaintext_into_inner(
        &mut self,
        dst: &mut BytesMut,
        target_read_size: usize,
        mut stats: Option<&mut TransportReadStats>,
    ) -> io::Result<usize> {
        let drained =
            self.session
                .drain_plaintext_up_to(dst, TLS_READ_TURN_LIMIT, stats.as_deref_mut())?;
        if drained > 0 {
            if let Some(stats) = stats.as_deref_mut() {
                stats.cached_plaintext_returns += 1;
            }
            return Ok(drained);
        }

        let read_size = target_read_size.clamp(1, TLS_READ_TURN_LIMIT);
        if self.read_buffer.len() < read_size {
            self.read_buffer.resize(read_size, 0);
        }
        let mut ciphertext_read_this_turn = 0usize;
        let mut plaintext_read_this_turn = 0usize;

        loop {
            if let Some(stats) = stats.as_deref_mut() {
                stats.readiness_waits += 1;
            }
            self.tcp.readable().await?;
            let mut saw_eof = false;
            let plaintext_before_ready = plaintext_read_this_turn;

            loop {
                let remaining_ciphertext = TLS_READ_TURN_LIMIT - ciphertext_read_this_turn;
                if remaining_ciphertext == 0 {
                    if let Some(stats) = stats.as_deref_mut() {
                        stats.backend_target_full_returns += 1;
                    }
                    break;
                }
                if let Some(stats) = stats.as_deref_mut() {
                    stats.try_read_calls += 1;
                }
                let attempt_size = read_size.min(remaining_ciphertext);
                match self.tcp.try_read(&mut self.read_buffer[..attempt_size]) {
                    Ok(0) => {
                        saw_eof = true;
                        break;
                    }
                    Ok(n) => {
                        ciphertext_read_this_turn += n;
                        if let Some(stats) = stats.as_deref_mut() {
                            stats.try_read_bytes += n as u64;
                        }
                        let remaining_plaintext = TLS_READ_TURN_LIMIT - plaintext_read_this_turn;
                        plaintext_read_this_turn += self.feed_ciphertext_up_to(
                            n,
                            dst,
                            remaining_plaintext,
                            stats.as_deref_mut(),
                        )?;
                    }
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        if let Some(stats) = stats.as_deref_mut() {
                            stats.try_read_would_block += 1;
                        }
                        break;
                    }
                    Err(err) => return Err(err),
                }
            }

            if plaintext_read_this_turn > 0 {
                return Ok(plaintext_read_this_turn);
            }
            if saw_eof {
                return Ok(0);
            }
            if read_turn_exhausted_without_plaintext(
                ciphertext_read_this_turn,
                plaintext_read_this_turn,
            ) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "TLS read turn reached its limit without application plaintext",
                ));
            }
            if plaintext_read_this_turn == plaintext_before_ready
                && let Some(stats) = stats.as_deref_mut()
            {
                stats.empty_readiness_wakes += 1;
            }
        }
    }

    // rustls queues a bounded amount of plaintext, so a large write is fed
    // in the pieces the queue takes, each drained to the socket before the
    // next.
    async fn write_all(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        loop {
            let taken = self.session.buffer_plaintext_partial(bytes)?;
            let queued = self.session.has_outbound();
            bytes = &bytes[taken..];
            self.flush_tls().await?;
            if bytes.is_empty() {
                return Ok(());
            }
            if taken == 0 && !queued {
                // Nothing was waiting to make room for, so another try
                // would take nothing either.
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "TLS session took no plaintext",
                ));
            }
        }
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.flush_tls().await
    }

    async fn flush_tls(&mut self) -> io::Result<()> {
        while let Some(outbound) = self.session.next_outbound()? {
            self.tcp.write_all(&outbound).await?;
        }
        self.tcp.flush().await
    }

    fn feed_ciphertext(
        &mut self,
        bytes: usize,
        dst: &mut BytesMut,
        stats: Option<&mut TransportReadStats>,
    ) -> io::Result<usize> {
        self.session
            .feed_ciphertext_slice(&self.read_buffer[..bytes], dst, stats)
    }

    fn feed_ciphertext_up_to(
        &mut self,
        bytes: usize,
        dst: &mut BytesMut,
        max_plaintext: usize,
        stats: Option<&mut TransportReadStats>,
    ) -> io::Result<usize> {
        self.session.feed_ciphertext_slice_up_to(
            &self.read_buffer[..bytes],
            dst,
            max_plaintext,
            stats,
        )
    }
}

impl RustlsSession {
    pub(crate) fn feed_ciphertext_slice(
        &mut self,
        ciphertext: &[u8],
        dst: &mut BytesMut,
        stats: Option<&mut TransportReadStats>,
    ) -> io::Result<usize> {
        self.feed_ciphertext_slice_up_to(ciphertext, dst, usize::MAX, stats)
    }

    fn feed_ciphertext_slice_up_to(
        &mut self,
        ciphertext: &[u8],
        dst: &mut BytesMut,
        max_plaintext: usize,
        mut stats: Option<&mut TransportReadStats>,
    ) -> io::Result<usize> {
        let mut cursor = Cursor::new(ciphertext);
        let mut plaintext_bytes = 0usize;
        let mut remaining_plaintext = max_plaintext;

        while (cursor.position() as usize) < ciphertext.len() {
            if let Some(stats) = stats.as_deref_mut() {
                stats.tls_read_calls += 1;
            }
            match self.tls.read_tls(&mut cursor) {
                Ok(0) => break,
                Ok(_) => {
                    if let Some(stats) = stats.as_deref_mut() {
                        stats.tls_process_packets_calls += 1;
                    }
                    self.tls
                        .process_new_packets()
                        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
                    let drained =
                        self.drain_plaintext_up_to(dst, remaining_plaintext, stats.as_deref_mut())?;
                    plaintext_bytes += drained;
                    remaining_plaintext -= drained;
                }
                Err(err) if err.kind() == io::ErrorKind::Other => {
                    let drained =
                        self.drain_plaintext_up_to(dst, remaining_plaintext, stats.as_deref_mut())?;
                    if drained == 0 {
                        return Err(err);
                    }
                    plaintext_bytes += drained;
                    remaining_plaintext -= drained;
                }
                Err(err) => return Err(err),
            }
        }

        Ok(plaintext_bytes)
    }

    pub(crate) fn drain_plaintext(
        &mut self,
        dst: &mut BytesMut,
        stats: Option<&mut TransportReadStats>,
    ) -> io::Result<usize> {
        self.drain_plaintext_up_to(dst, usize::MAX, stats)
    }

    fn drain_plaintext_up_to(
        &mut self,
        dst: &mut BytesMut,
        max_plaintext: usize,
        mut stats: Option<&mut TransportReadStats>,
    ) -> io::Result<usize> {
        if let Some(stats) = stats.as_deref_mut() {
            stats.plaintext_drain_calls += 1;
        }
        let mut plaintext_bytes = 0usize;
        let mut remaining_plaintext = max_plaintext;

        loop {
            if remaining_plaintext == 0 {
                break;
            }
            let requested = TLS_PLAINTEXT_DRAIN_CHUNK.min(remaining_plaintext);
            dst.reserve(requested);
            let old_len = dst.len();
            let spare = dst.spare_capacity_mut();
            let writable = spare.len().min(requested);
            if writable == 0 {
                break;
            }

            // SAFETY: rustls initializes at most `writable` bytes and reports
            // the exact byte count, after which we extend the BytesMut length.
            let target = unsafe {
                std::slice::from_raw_parts_mut(spare.as_mut_ptr().cast::<u8>(), writable)
            };

            if let Some(stats) = stats.as_deref_mut() {
                stats.plaintext_reader_calls += 1;
            }
            match self.tls.reader().read(target) {
                Ok(0) => break,
                Ok(n) => unsafe {
                    if let Some(stats) = stats.as_deref_mut() {
                        stats.plaintext_bytes += n as u64;
                    }
                    dst.set_len(old_len + n);
                    plaintext_bytes += n;
                    remaining_plaintext -= n;
                },
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    if let Some(stats) = stats.as_deref_mut() {
                        stats.plaintext_reader_would_block += 1;
                    }
                    break;
                }
                Err(err) => return Err(err),
            }
        }

        Ok(plaintext_bytes)
    }
}

impl AsyncRead for NntpTransport {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.project() {
            NntpTransportProj::Plain { inner, .. } => inner.poll_read(cx, buf),
            NntpTransportProj::Tls { inner, .. } => inner.poll_read(cx, buf),
            NntpTransportProj::S2nTls { inner, .. } => inner.poll_read(cx, buf),
            NntpTransportProj::ManualTls { .. } => std::task::Poll::Ready(Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "manual TLS transport requires read_into_buf",
            ))),
        }
    }
}

impl AsyncWrite for NntpTransport {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.project() {
            NntpTransportProj::Plain { inner, .. } => inner.poll_write(cx, buf),
            NntpTransportProj::Tls { inner, .. } => inner.poll_write(cx, buf),
            NntpTransportProj::S2nTls { inner, .. } => inner.poll_write(cx, buf),
            NntpTransportProj::ManualTls { .. } => std::task::Poll::Ready(Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "manual TLS transport requires NntpTransport::write_all",
            ))),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.project() {
            NntpTransportProj::Plain { inner, .. } => inner.poll_flush(cx),
            NntpTransportProj::Tls { inner, .. } => inner.poll_flush(cx),
            NntpTransportProj::S2nTls { inner, .. } => inner.poll_flush(cx),
            NntpTransportProj::ManualTls { .. } => std::task::Poll::Ready(Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "manual TLS transport requires NntpTransport::flush",
            ))),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.project() {
            NntpTransportProj::Plain { inner, .. } => inner.poll_shutdown(cx),
            NntpTransportProj::Tls { inner, .. } => inner.poll_shutdown(cx),
            NntpTransportProj::S2nTls { inner, .. } => inner.poll_shutdown(cx),
            NntpTransportProj::ManualTls { .. } => std::task::Poll::Ready(Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "manual TLS transport shutdown is handled by dropping the connection",
            ))),
        }
    }
}

// Build a `rustls` `ClientConfig` using Mozilla root certificates,
// optionally augmented with a custom CA certificate from a PEM file.
// Which AEAD family the TLS ClientHello offers first.
//
// The fastest suite is a property of the local CPU, not of the upstream.
// With hardware AES (AES-NI/VAES, ARMv8 crypto extensions) AES-128-GCM beats
// AES-256-GCM by four rounds and both beat ChaCha20-Poly1305 several times
// over; without it ChaCha20 wins. Servers may still impose their own order,
// which the save-time probe records per server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TlsCipherPreference {
    // Resolve from the local CPU once per process.
    #[default]
    Auto,
    // AES-128-GCM, AES-256-GCM, ChaCha20-Poly1305.
    AesFirst,
    // ChaCha20-Poly1305, AES-128-GCM, AES-256-GCM.
    ChaChaFirst,
}

impl TlsCipherPreference {
    // The concrete order this preference produces on this machine.
    pub fn resolve(self) -> Self {
        match self {
            Self::Auto => {
                if cpu_has_aes_acceleration() {
                    Self::AesFirst
                } else {
                    Self::ChaChaFirst
                }
            }
            explicit => explicit,
        }
    }

    // Whether a negotiated suite is the family this preference offers
    // first. A server that answers with anything else did not follow the
    // client's order; one that answers with the first offer is taken to.
    pub fn leads_with(self, negotiated_suite: &str) -> bool {
        match self.resolve() {
            Self::ChaChaFirst => negotiated_suite.contains("CHACHA20"),
            _ => negotiated_suite.contains("AES_128_GCM"),
        }
    }

    fn family_rank(self, family: CipherFamily) -> u8 {
        match (self.resolve(), family) {
            (Self::ChaChaFirst, CipherFamily::ChaCha20) => 0,
            (Self::ChaChaFirst, CipherFamily::Aes128Gcm) => 1,
            (Self::ChaChaFirst, CipherFamily::Aes256Gcm) => 2,
            (_, CipherFamily::Aes128Gcm) => 0,
            (_, CipherFamily::Aes256Gcm) => 1,
            (_, CipherFamily::ChaCha20) => 2,
            (_, CipherFamily::Other) => 3,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CipherFamily {
    Aes128Gcm,
    Aes256Gcm,
    ChaCha20,
    Other,
}

fn cipher_family(suite: CipherSuite) -> CipherFamily {
    let name = format!("{suite:?}");
    if name.contains("AES_128_GCM") {
        CipherFamily::Aes128Gcm
    } else if name.contains("AES_256_GCM") {
        CipherFamily::Aes256Gcm
    } else if name.contains("CHACHA20") {
        CipherFamily::ChaCha20
    } else {
        CipherFamily::Other
    }
}

// IANA-style suite name shared by both TLS backends (`TLS_AES_128_GCM_SHA256`).
pub(crate) fn iana_cipher_suite_name(suite: CipherSuite) -> String {
    let name = format!("{suite:?}");
    match name.strip_prefix("TLS13_") {
        Some(rest) => format!("TLS_{rest}"),
        None => name,
    }
}

// Whether this CPU accelerates AES (detected once per process).
pub fn cpu_has_aes_acceleration() -> bool {
    static DETECTED: OnceLock<bool> = OnceLock::new();
    *DETECTED.get_or_init(detect_cpu_aes_acceleration)
}

fn detect_cpu_aes_acceleration() -> bool {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        std::arch::is_x86_feature_detected!("aes")
    }
    #[cfg(target_arch = "aarch64")]
    {
        std::arch::is_aarch64_feature_detected!("aes")
    }
    // A 64-bit core running a 32-bit Android system reports its cipher
    // instructions here. std's detection for this architecture is unstable.
    // AES-GCM is only the faster choice with both, so both are asked for.
    #[cfg(all(target_arch = "arm", target_os = "android"))]
    {
        const HWCAP2_AES: libc::c_ulong = 1 << 0;
        const HWCAP2_PMULL: libc::c_ulong = 1 << 1;
        const BOTH: libc::c_ulong = HWCAP2_AES | HWCAP2_PMULL;
        // SAFETY: `getauxval` takes a plain number and reads no caller memory.
        let features = unsafe { libc::getauxval(libc::AT_HWCAP2) };
        features & BOTH == BOTH
    }
    #[cfg(not(any(
        target_arch = "x86",
        target_arch = "x86_64",
        target_arch = "aarch64",
        all(target_arch = "arm", target_os = "android")
    )))]
    {
        false
    }
}

// Stable-sort the provider's suites so the ClientHello leads with the
// preferred family. TLS 1.3 suites stay ahead of TLS 1.2 suites; rustls only
// ever considers the suites of the negotiated protocol version.
fn order_cipher_suites(suites: &mut [SupportedCipherSuite], preference: TlsCipherPreference) {
    suites.sort_by_key(|suite| {
        let version_rank = u8::from(suite.tls13().is_none());
        (
            version_rank,
            preference.family_rank(cipher_family(suite.suite())),
        )
    });
}

// s2n security policies carry a fixed suite order (AES-128-GCM first), so a
// preference that resolves to anything else runs on rustls, which orders its
// ClientHello freely.
pub(crate) fn tls_backend_for_preference(
    backend: NntpTlsBackend,
    preference: TlsCipherPreference,
) -> NntpTlsBackend {
    #[cfg(not(rustls_tls))]
    if backend == NntpTlsBackend::S2n && preference.resolve() != TlsCipherPreference::AesFirst {
        return NntpTlsBackend::ManualRustls;
    }
    let _ = preference;
    backend
}

pub fn build_tls_config(
    ca_cert_path: Option<&Path>,
    cipher_preference: TlsCipherPreference,
) -> Result<Arc<ClientConfig>, NntpError> {
    build_tls_config_with_name_mismatch_policy(ca_cert_path, None, cipher_preference)
}

// Build a TLS config that may accept one explicitly adopted leaf certificate
// when, and only when, normal verification reached a hostname mismatch.
pub fn build_tls_config_with_name_mismatch_certificate(
    ca_cert_path: Option<&Path>,
    adopted_name_mismatch_certificate_der: Option<&[u8]>,
    cipher_preference: TlsCipherPreference,
) -> Result<Arc<ClientConfig>, NntpError> {
    build_tls_config_with_name_mismatch_policy(
        ca_cert_path,
        adopted_name_mismatch_certificate_der
            .map(|der| NameMismatchCertificatePolicy::Adopted(der.to_vec())),
        cipher_preference,
    )
}

fn build_tls_config_with_name_mismatch_capture(
    ca_cert_path: Option<&Path>,
    captured_leaf_der: Arc<Mutex<Option<Vec<u8>>>>,
) -> Result<Arc<ClientConfig>, NntpError> {
    build_tls_config_with_name_mismatch_policy(
        ca_cert_path,
        Some(NameMismatchCertificatePolicy::Capture(captured_leaf_der)),
        TlsCipherPreference::Auto,
    )
}

fn build_tls_config_with_name_mismatch_policy(
    ca_cert_path: Option<&Path>,
    policy: Option<NameMismatchCertificatePolicy>,
    cipher_preference: TlsCipherPreference,
) -> Result<Arc<ClientConfig>, NntpError> {
    let mut root_store = RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    // Load additional CA certificate if provided
    if let Some(path) = ca_cert_path {
        let pem_data = std::fs::read(path).map_err(|e| {
            NntpError::from(TlsFault::CaUnreadable {
                path: path.to_owned(),
                error: Arc::new(e),
            })
        })?;
        let certs: Vec<_> = CertificateDer::pem_slice_iter(&pem_data)
            .filter_map(|r| r.ok())
            .collect();
        if certs.is_empty() {
            return Err(TlsFault::CaEmpty {
                path: path.to_owned(),
            }
            .into());
        }
        for cert in certs {
            root_store.add(cert).map_err(TlsFault::CaRefused)?;
        }
    }

    let mut provider = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider();
    order_cipher_suites(&mut provider.cipher_suites, cipher_preference);
    let provider = Arc::new(provider);
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .expect("aws-lc-rs supports Rustls safe default protocol versions");
    let config = match policy {
        Some(policy) => {
            let verifier =
                WebPkiServerVerifier::builder_with_provider(Arc::new(root_store), provider)
                    .build()
                    .map_err(TlsFault::Verifier)?;
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(
                    AdoptedNameMismatchCertificateVerifier {
                        inner: verifier,
                        policy,
                    },
                ))
                .with_no_client_auth()
        }
        None => builder
            .with_root_certificates(root_store)
            .with_no_client_auth(),
    };

    Ok(Arc::new(config))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NntpTlsBackend {
    ManualRustls,
    #[cfg(not(rustls_tls))]
    S2n,
}

impl NntpTlsBackend {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::ManualRustls => "rustls",
            #[cfg(not(rustls_tls))]
            Self::S2n => "s2n",
        }
    }
}

// Name of the TLS backend that carries article bodies, for `weaver_build_info`.
//
// Reports the **owned blocking BODY lane's** choice, because that is the lane
// the bulk of the traffic goes through and the only one whose default differs
// by platform: unix defaults to s2n, and Windows and 32-bit Android are
// always the rustls engine.
// `WEAVER_NNTP_TLS_BACKEND` overrides both lanes at once, so whenever an
// operator has made a choice this reports exactly that choice.
//
// An unparseable override falls back to the rustls engine rather than
// failing: this exists to label a build, and a label must not be able to take
// the exporter down. The connection path still rejects the bad value loudly.
pub fn selected_tls_backend_name() -> &'static str {
    selected_blocking_tls_backend()
        .unwrap_or(NntpTlsBackend::ManualRustls)
        .as_str()
}

// Parse an explicit `WEAVER_NNTP_TLS_BACKEND` value.
fn parse_tls_backend(value: &str) -> Result<NntpTlsBackend, NntpError> {
    if value.eq_ignore_ascii_case("s2n") {
        #[cfg(not(rustls_tls))]
        return Ok(NntpTlsBackend::S2n);
        #[cfg(windows)]
        return Err(TlsFault::NoS2n(S2nLess::Windows).into());
        #[cfg(all(rustls_tls, not(windows)))]
        return Err(TlsFault::NoS2n(S2nLess::Android32).into());
    }
    if value.eq_ignore_ascii_case("rustls")
        || value.eq_ignore_ascii_case("manual-rustls")
        || value.eq_ignore_ascii_case("manual_rustls")
    {
        return Ok(NntpTlsBackend::ManualRustls);
    }
    Err(TlsFault::UnknownBackend {
        value: value.to_owned(),
    }
    .into())
}

fn env_tls_backend() -> Result<Option<NntpTlsBackend>, NntpError> {
    match std::env::var(TLS_BACKEND_ENV) {
        Ok(value) => parse_tls_backend(&value).map(Some),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(TlsFault::BackendUnreadable(error).into()),
    }
}

fn selected_tls_backend() -> Result<NntpTlsBackend, NntpError> {
    Ok(env_tls_backend()?.unwrap_or(NntpTlsBackend::ManualRustls))
}

// Backend for the blocking owned BODY lane. Unlike the async default
// (manual rustls), unix defaults to s2n to preserve the tuned hot path;
// Windows and 32-bit Android always use the rustls engine.
pub(crate) fn selected_blocking_tls_backend() -> Result<NntpTlsBackend, NntpError> {
    if let Some(backend) = env_tls_backend()? {
        return Ok(backend);
    }
    #[cfg(not(rustls_tls))]
    {
        Ok(NntpTlsBackend::S2n)
    }
    #[cfg(rustls_tls)]
    {
        Ok(NntpTlsBackend::ManualRustls)
    }
}

#[cfg(not(rustls_tls))]
pub(crate) fn build_s2n_tls_config(ca_cert_path: Option<&Path>) -> Result<S2nConfig, NntpError> {
    let ca_cert_path = ca_cert_path.ok_or(TlsFault::S2nNeedsCa)?;
    let pem_data = std::fs::read(ca_cert_path).map_err(|error| TlsFault::S2nCaUnreadable {
        path: ca_cert_path.to_owned(),
        error: Arc::new(error),
    })?;

    let mut builder = S2nConfig::builder();
    builder
        .with_system_certs(false)
        .map_err(|error| s2n_config_error(S2nStep::DisableSystemCerts, error))?;
    builder
        .set_security_policy(&security::DEFAULT_TLS13)
        .map_err(|error| s2n_config_error(S2nStep::SetPolicy, error))?;
    builder
        .trust_pem(&pem_data)
        .map_err(|error| s2n_config_error(S2nStep::LoadCa, error))?;
    let mut config = builder
        .build()
        .map_err(|error| s2n_config_error(S2nStep::BuildConfig, error))?;
    enable_s2n_recv_multi_record(&mut config)?;
    Ok(config)
}

#[cfg(not(rustls_tls))]
fn enable_s2n_recv_multi_record(config: &mut S2nConfig) -> Result<(), NntpError> {
    let config_ptr =
        unsafe { *(std::ptr::from_mut(config) as *mut std::ptr::NonNull<s2n_tls_sys::s2n_config>) };
    let result =
        unsafe { s2n_tls_sys::s2n_config_set_recv_multi_record(config_ptr.as_ptr(), true) };
    if result < 0 {
        return Err(TlsFault::S2nMultiRecord.into());
    }
    Ok(())
}

#[cfg(not(rustls_tls))]
fn s2n_config_error(step: S2nStep, error: s2n_tls::error::Error) -> NntpError {
    TlsFault::S2nConfig {
        step,
        error: Arc::new(error),
    }
    .into()
}

#[cfg(not(rustls_tls))]
fn s2n_handshake_error(error: s2n_tls::error::Error) -> NntpError {
    TlsFault::S2nHandshake(Arc::new(error)).into()
}

#[cfg(not(rustls_tls))]
async fn connect_s2n_tls(
    tcp: impl Into<RouteStream>,
    tls_config: S2nConfig,
    host: &str,
) -> Result<S2nTlsStream<RouteStream>, NntpError> {
    let builder = s2n_tls::connection::ModifiedBuilder::new(
        tls_config,
        |conn: &mut s2n_tls::connection::Connection| {
            conn.prefer_throughput()?;
            conn.set_receive_buffering(true)
        },
    );
    S2nTlsConnector::new(builder)
        .connect(host, tcp.into())
        .await
        .map_err(s2n_handshake_error)
}

// Create a `ServerName` from a hostname string.
pub(crate) fn make_server_name(host: &str) -> Result<ServerName<'static>, NntpError> {
    ServerName::try_from(host.to_string()).map_err(|_| {
        TlsFault::HostName {
            host: host.to_owned(),
        }
        .into()
    })
}

// The hostnames a certificate is issued for, for showing to a person.
//
// Returns the certificate's DNS subject alternative names, or its subject
// common name when it has none. Empty when the certificate cannot be parsed.
pub fn certificate_names(der: &[u8]) -> Vec<String> {
    let der = CertificateDer::from(der);
    let Ok(cert) = webpki::EndEntityCert::try_from(&der) else {
        return Vec::new();
    };
    let mut names: Vec<String> = Vec::new();
    for name in cert.valid_dns_names() {
        if !names.iter().any(|seen| seen.eq_ignore_ascii_case(name)) {
            names.push(name.to_string());
        }
    }
    if names.is_empty()
        && let Some(common_name) = subject_common_name(cert.subject())
    {
        names.push(common_name);
    }
    names
}

// The first common name in a DER subject whose outer `SEQUENCE` is removed.
fn subject_common_name(mut subject: &[u8]) -> Option<String> {
    const COMMON_NAME_OID: &[u8] = &[0x55, 0x04, 0x03];
    while !subject.is_empty() {
        let (tag, mut set, rest) = der_element(subject)?;
        subject = rest;
        if tag != 0x31 {
            continue;
        }
        while !set.is_empty() {
            let (tag, attribute, rest) = der_element(set)?;
            set = rest;
            if tag != 0x30 {
                continue;
            }
            let (oid_tag, oid, value) = der_element(attribute)?;
            if oid_tag != 0x06 || oid != COMMON_NAME_OID {
                continue;
            }
            let (value_tag, value, _) = der_element(value)?;
            // UTF8String, PrintableString, T61String, IA5String.
            if !matches!(value_tag, 0x0c | 0x13 | 0x14 | 0x16) {
                return None;
            }
            let name = std::str::from_utf8(value).ok()?.trim();
            return (!name.is_empty()).then(|| name.to_string());
        }
    }
    None
}

// Split one DER element into its tag, contents and the bytes after it.
fn der_element(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&first, mut rest) = rest.split_first()?;
    let len = if first & 0x80 == 0 {
        usize::from(first)
    } else {
        let count = usize::from(first & 0x7f);
        if count == 0 || count > std::mem::size_of::<usize>() || rest.len() < count {
            return None;
        }
        let (bytes, tail) = rest.split_at(count);
        rest = tail;
        bytes
            .iter()
            .fold(0usize, |len, &byte| (len << 8) | usize::from(byte))
    };
    if rest.len() < len {
        return None;
    }
    let (contents, after) = rest.split_at(len);
    Some((tag, contents, after))
}

// Inspect, over `dialer`'s route, a certificate that failed only normal
// hostname validation.
//
// This performs a TLS handshake only: it never reads the NNTP greeting or
// sends `MODE READER`, authentication, or any other NNTP command.
pub async fn inspect_tls_name_mismatch_certificate_via(
    host: &str,
    port: u16,
    ca_cert_path: Option<&Path>,
    dialer: &Arc<crate::route_dialer::RouteDialer>,
) -> Result<Option<Vec<u8>>, NntpError> {
    tokio::time::timeout(
        dialer.inner.budget(),
        inspect_certificate_inner(host, port, ca_cert_path, dialer),
    )
    .await
    .map_err(|_| NntpError::Timeout)?
}

async fn inspect_certificate_inner(
    host: &str,
    port: u16,
    ca_cert_path: Option<&Path>,
    dialer: &Arc<crate::route_dialer::RouteDialer>,
) -> Result<Option<Vec<u8>>, NntpError> {
    let captured_leaf_der = Arc::new(Mutex::new(None));
    let tls_config =
        build_tls_config_with_name_mismatch_capture(ca_cert_path, captured_leaf_der.clone())?;
    let server_name = make_server_name(host)?;
    let dialed = dialer
        .dial(&crate::ServerConfig {
            host: host.into(),
            port,
            ..crate::ServerConfig::new(dialer.clone())
        })
        .await?;
    let tcp: RouteStream = dialed.stream.into();

    let _ = ManualTlsStream::connect(tcp, tls_config, server_name).await;
    if let Some(setup) = dialed.setup {
        setup.complete(true);
    }
    dialed.outcome.closed();
    Ok(captured_leaf_der
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take())
}

// Detect destination TLS errors without treating them as proxy establishment failures.
pub fn is_tls_error(error: &(dyn std::error::Error + 'static)) -> bool {
    rustls_error(error).is_some()
}

// What a connection's TLS session failed of, when that is what its setup
// failed of.
pub fn handshake_error(error: &NntpError) -> Option<&tokio_rustls::rustls::Error> {
    match error {
        NntpError::MalformedResponse(ResponseFault::Tls(TlsFault::Session(error))) => Some(error),
        _ => rustls_error(error),
    }
}

// Whether the TLS peer's certificate or name was refused: the same whichever
// path reached the peer. Any other TLS failure, such as a record that does
// not decrypt or an alert, can be a path's doing.
pub fn is_certificate_error(error: &(dyn std::error::Error + 'static)) -> bool {
    use tokio_rustls::rustls::Error;
    matches!(
        rustls_error(error),
        Some(
            Error::InvalidCertificate(_)
                | Error::NoCertificatesPresented
                | Error::UnsupportedNameType
        )
    )
}

// The rustls error in `error`'s source chain, if there is one.
fn rustls_error<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a tokio_rustls::rustls::Error> {
    let mut source = Some(error);
    while let Some(error) = source {
        if let Some(found) = error.downcast_ref::<tokio_rustls::rustls::Error>() {
            return Some(found);
        }
        // tokio-rustls hands the rustls error over inside an io::Error, whose
        // `source` is the wrapped error's source, skipping the error itself.
        source = match error
            .downcast_ref::<std::io::Error>()
            // An `NntpError` shares its transport's error.
            .or_else(|| {
                error
                    .downcast_ref::<std::sync::Arc<std::io::Error>>()
                    .map(AsRef::as_ref)
            })
            .and_then(std::io::Error::get_ref)
        {
            Some(inner) => Some(inner as &(dyn std::error::Error + 'static)),
            None => error.source(),
        };
    }
    None
}

// Upgrade an existing plain TCP connection to TLS (STARTTLS).
//
// The caller should already have sent the STARTTLS command and received
// a 382 response before calling this function.
pub async fn upgrade_starttls(
    transport: NntpTransport,
    host: &str,
    ca_cert_path: Option<&Path>,
    adopted_name_mismatch_certificate_der: Option<&[u8]>,
    cipher_preference: TlsCipherPreference,
) -> Result<NntpTransport, NntpError> {
    let (tcp, remote_addr) = match transport {
        NntpTransport::Plain { inner, remote_addr } => (inner, remote_addr),
        NntpTransport::Tls { .. }
        | NntpTransport::ManualTls { .. }
        | NntpTransport::S2nTls { .. } => {
            return Err(TlsFault::AlreadyTls.into());
        }
    };

    let backend = if adopted_name_mismatch_certificate_der.is_some() {
        NntpTlsBackend::ManualRustls
    } else {
        tls_backend_for_preference(selected_tls_backend()?, cipher_preference)
    };
    match backend {
        NntpTlsBackend::ManualRustls => {
            let tls_config = build_tls_config_with_name_mismatch_certificate(
                ca_cert_path,
                adopted_name_mismatch_certificate_der,
                cipher_preference,
            )?;
            let server_name = make_server_name(host)?;
            let manual_tls = ManualTlsStream::connect(tcp, tls_config, server_name).await?;
            Ok(NntpTransport::ManualTls {
                inner: manual_tls,
                remote_addr,
            })
        }
        #[cfg(not(rustls_tls))]
        NntpTlsBackend::S2n => {
            let tls_config = build_s2n_tls_config(ca_cert_path)?;
            let s2n_tls = connect_s2n_tls(tcp, tls_config, host).await?;
            Ok(NntpTransport::S2nTls {
                inner: s2n_tls,
                remote_addr,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn family_order(preference: TlsCipherPreference) -> Vec<CipherFamily> {
        let mut suites = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().cipher_suites;
        order_cipher_suites(&mut suites, preference);
        suites
            .iter()
            .map(|suite| cipher_family(suite.suite()))
            .collect()
    }

    #[test]
    fn aes_first_preference_offers_aes_128_gcm_before_chacha() {
        let order = family_order(TlsCipherPreference::AesFirst);
        let aes128 = order
            .iter()
            .position(|family| matches!(family, CipherFamily::Aes128Gcm))
            .unwrap();
        let aes256 = order
            .iter()
            .position(|family| matches!(family, CipherFamily::Aes256Gcm))
            .unwrap();
        let chacha = order
            .iter()
            .position(|family| matches!(family, CipherFamily::ChaCha20))
            .unwrap();
        assert!(aes128 < aes256, "{order:?}");
        assert!(aes256 < chacha, "{order:?}");
    }

    #[test]
    fn chacha_first_preference_offers_chacha_before_aes() {
        let order = family_order(TlsCipherPreference::ChaChaFirst);
        let chacha = order
            .iter()
            .position(|family| matches!(family, CipherFamily::ChaCha20))
            .unwrap();
        let aes128 = order
            .iter()
            .position(|family| matches!(family, CipherFamily::Aes128Gcm))
            .unwrap();
        assert!(chacha < aes128, "{order:?}");
    }

    #[test]
    fn cipher_ordering_keeps_tls13_suites_ahead_of_tls12() {
        for preference in [
            TlsCipherPreference::AesFirst,
            TlsCipherPreference::ChaChaFirst,
        ] {
            let mut suites =
                tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().cipher_suites;
            order_cipher_suites(&mut suites, preference);
            let first_tls12 = suites
                .iter()
                .position(|suite| suite.tls13().is_none())
                .unwrap_or(suites.len());
            assert!(
                suites[first_tls12..]
                    .iter()
                    .all(|suite| suite.tls13().is_none()),
                "TLS 1.2 suites interleaved with TLS 1.3 under {preference:?}"
            );
        }
    }

    #[test]
    fn auto_preference_resolves_to_a_concrete_order() {
        assert_ne!(
            TlsCipherPreference::Auto.resolve(),
            TlsCipherPreference::Auto
        );
        assert_eq!(
            TlsCipherPreference::AesFirst.resolve(),
            TlsCipherPreference::AesFirst
        );
    }

    #[test]
    fn a_preference_leads_with_its_first_family_only() {
        assert!(TlsCipherPreference::AesFirst.leads_with("TLS_AES_128_GCM_SHA256"));
        assert!(TlsCipherPreference::AesFirst.leads_with("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"));
        assert!(!TlsCipherPreference::AesFirst.leads_with("TLS_AES_256_GCM_SHA384"));
        assert!(!TlsCipherPreference::AesFirst.leads_with("TLS_CHACHA20_POLY1305_SHA256"));
        assert!(TlsCipherPreference::ChaChaFirst.leads_with("TLS_CHACHA20_POLY1305_SHA256"));
        assert!(!TlsCipherPreference::ChaChaFirst.leads_with("TLS_AES_128_GCM_SHA256"));
    }

    #[test]
    fn iana_names_drop_the_rustls_tls13_prefix() {
        assert_eq!(
            iana_cipher_suite_name(CipherSuite::TLS13_AES_128_GCM_SHA256),
            "TLS_AES_128_GCM_SHA256"
        );
        assert_eq!(
            iana_cipher_suite_name(CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384),
            "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"
        );
    }
    use std::sync::Arc;
    #[cfg(not(rustls_tls))]
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    #[cfg(not(rustls_tls))]
    use tokio::io::AsyncWriteExt;
    #[cfg(not(rustls_tls))]
    use tokio::net::TcpListener;
    #[cfg(not(rustls_tls))]
    use tokio::sync::oneshot;
    #[cfg(not(rustls_tls))]
    use tokio_rustls::TlsAcceptor;
    use tokio_rustls::rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
    use tokio_rustls::rustls::{ServerConfig as RustlsServerConfig, ServerConnection};

    #[cfg(not(rustls_tls))]
    const TLS_DRAIN_RECORD_BYTES: usize = 16 * 1024;
    #[cfg(not(rustls_tls))]
    const TLS_DRAIN_RECORDS: usize = 8;
    #[cfg(not(rustls_tls))]
    const TLS_DRAIN_PAYLOAD_BYTES: usize = TLS_DRAIN_RECORD_BYTES * TLS_DRAIN_RECORDS;
    #[cfg(not(rustls_tls))]
    const TLS_TEST_BUFFER_BYTES: usize = 256 * 1024;

    fn test_verifier(certs: &[CertificateDer<'static>]) -> Arc<WebPkiServerVerifier> {
        let mut roots = RootCertStore::empty();
        for cert in certs {
            roots.add(cert.clone()).expect("test root");
        }
        let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
        WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .expect("test verifier")
    }

    #[test]
    fn adopted_certificate_only_falls_back_for_its_exact_hostname_mismatch() {
        let adopted = rcgen::generate_simple_self_signed(vec!["dangerous.example".to_string()])
            .expect("adopted certificate");
        let safe = rcgen::generate_simple_self_signed(vec!["configured.example".to_string()])
            .expect("safe certificate");
        let adopted_der = adopted.cert.der().clone();
        let safe_der = safe.cert.der().clone();
        let verifier = AdoptedNameMismatchCertificateVerifier {
            inner: test_verifier(&[adopted_der.clone(), safe_der.clone()]),
            policy: NameMismatchCertificatePolicy::Adopted(adopted_der.as_ref().to_vec()),
        };
        let configured_name = ServerName::try_from("configured.example").expect("server name");
        let now = UnixTime::since_unix_epoch(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after unix epoch"),
        );

        let adopted_result =
            verifier.verify_server_cert(&adopted_der, &[], &configured_name, &[], now);
        assert!(adopted_result.is_ok(), "{adopted_result:?}");
        assert!(
            verifier
                .verify_server_cert(&safe_der, &[], &configured_name, &[], now)
                .is_ok()
        );
        assert!(
            verifier
                .verify_server_cert(
                    &safe_der,
                    &[],
                    &ServerName::try_from("other.example").unwrap(),
                    &[],
                    now
                )
                .is_err()
        );
    }

    #[test]
    fn certificate_names_lists_the_hosts_a_certificate_is_issued_for() {
        let certificate = rcgen::generate_simple_self_signed(vec![
            "news.example".to_string(),
            "*.news.example".to_string(),
            "NEWS.example".to_string(),
        ])
        .expect("certificate");

        assert_eq!(
            certificate_names(certificate.cert.der()),
            vec!["news.example".to_string(), "*.news.example".to_string()]
        );
    }

    #[test]
    fn certificate_names_falls_back_to_the_common_name() {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("params");
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "legacy.example");
        let key = rcgen::KeyPair::generate().expect("key");
        let certificate = params.self_signed(&key).expect("certificate");

        assert_eq!(
            certificate_names(certificate.der()),
            vec!["legacy.example".to_string()]
        );
        assert!(certificate_names(b"not a certificate").is_empty());
    }

    #[test]
    fn capture_policy_records_only_a_trusted_hostname_mismatch() {
        let certificate = rcgen::generate_simple_self_signed(vec!["dangerous.example".to_string()])
            .expect("certificate");
        let certificate_der = certificate.cert.der().clone();
        let captured = Arc::new(Mutex::new(None));
        let verifier = AdoptedNameMismatchCertificateVerifier {
            inner: test_verifier(std::slice::from_ref(&certificate_der)),
            policy: NameMismatchCertificatePolicy::Capture(captured.clone()),
        };
        let now = UnixTime::since_unix_epoch(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after unix epoch"),
        );

        assert!(
            verifier
                .verify_server_cert(
                    &certificate_der,
                    &[],
                    &ServerName::try_from("configured.example").unwrap(),
                    &[],
                    now,
                )
                .is_err()
        );
        assert_eq!(
            *captured
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            Some(certificate_der.as_ref().to_vec())
        );
    }

    fn rustls_test_configs() -> (Arc<ClientConfig>, Arc<RustlsServerConfig>) {
        let certified_key = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
            .expect("generate test certificate");
        let cert_der = certified_key.cert.der().clone();
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            certified_key.signing_key.serialize_der(),
        ));

        let server_provider = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider();
        let server_config = RustlsServerConfig::builder_with_provider(Arc::new(server_provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], key_der)
            .expect("server TLS config");

        let mut roots = RootCertStore::empty();
        roots.add(cert_der).expect("client root store");
        let client_provider = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider();
        let client_config = ClientConfig::builder_with_provider(Arc::new(client_provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();

        (Arc::new(client_config), Arc::new(server_config))
    }

    fn transfer_client_to_server(client: &mut ClientConnection, server: &mut ServerConnection) {
        let mut wire = Vec::new();
        while client.wants_write() {
            client.write_tls(&mut wire).expect("client TLS write");
        }
        if wire.is_empty() {
            return;
        }
        let mut cursor = Cursor::new(wire.as_slice());
        while (cursor.position() as usize) < wire.len() {
            let read = server.read_tls(&mut cursor).expect("server TLS read");
            assert_ne!(read, 0, "server stopped before consuming TLS bytes");
            server
                .process_new_packets()
                .expect("server process packets");
        }
    }

    fn transfer_server_to_client(
        server: &mut ServerConnection,
        client: &mut ClientConnection,
    ) -> usize {
        let mut wire = Vec::new();
        while server.wants_write() {
            server.write_tls(&mut wire).expect("server TLS write");
        }
        if wire.is_empty() {
            return 0;
        }
        let wire_len = wire.len();
        let mut cursor = Cursor::new(wire.as_slice());
        while (cursor.position() as usize) < wire.len() {
            let read = client.read_tls(&mut cursor).expect("client TLS read");
            assert_ne!(read, 0, "client stopped before consuming TLS bytes");
            client
                .process_new_packets()
                .expect("client process packets");
        }
        wire_len
    }

    fn handshake_rustls_pair(client: &mut ClientConnection, server: &mut ServerConnection) {
        for _ in 0..16 {
            transfer_client_to_server(client, server);
            let _ = transfer_server_to_client(server, client);
            if !client.is_handshaking() && !server.is_handshaking() {
                transfer_client_to_server(client, server);
                let _ = transfer_server_to_client(server, client);
                return;
            }
        }
        panic!("in-memory TLS handshake did not complete");
    }

    #[test]
    fn cached_plaintext_drain_respects_read_turn_limit() {
        let (client_config, server_config) = rustls_test_configs();
        let server_name = ServerName::try_from("localhost").unwrap();
        let mut client = ClientConnection::new(client_config, server_name).unwrap();
        let mut server = ServerConnection::new(server_config).unwrap();
        client.set_buffer_limit(None);
        server.set_buffer_limit(None);
        handshake_rustls_pair(&mut client, &mut server);

        let drain_limit = TLS_PLAINTEXT_DRAIN_CHUNK / 2;
        let payload_len = TLS_PLAINTEXT_DRAIN_CHUNK;
        let record = vec![0x5Au8; TLS_PLAINTEXT_DRAIN_CHUNK];
        server
            .writer()
            .write_all(&record)
            .expect("queue server plaintext");
        let wire_len = transfer_server_to_client(&mut server, &mut client);
        assert!(
            wire_len > payload_len,
            "server emitted no application record"
        );

        let mut session = RustlsSession { tls: client };
        let mut dst = BytesMut::new();
        let first = session
            .drain_plaintext_up_to(&mut dst, drain_limit, None)
            .unwrap();
        assert_eq!(first, drain_limit);
        assert_eq!(dst.len(), drain_limit);

        let second = session
            .drain_plaintext_up_to(&mut dst, drain_limit, None)
            .unwrap();
        assert_eq!(second, drain_limit);
        assert_eq!(dst.len(), payload_len);
        assert_eq!(session.drain_plaintext(&mut dst, None).unwrap(), 0);
        assert!(dst.iter().all(|byte| *byte == 0x5A));
    }

    #[test]
    fn partial_tls_record_is_preserved_across_feeds() {
        let (client_config, server_config) = rustls_test_configs();
        let server_name = ServerName::try_from("localhost").unwrap();
        let mut client = ClientConnection::new(client_config, server_name).unwrap();
        let mut server = ServerConnection::new(server_config).unwrap();
        handshake_rustls_pair(&mut client, &mut server);

        let payload = vec![0xA5; TLS_PLAINTEXT_DRAIN_CHUNK / 2];
        server
            .writer()
            .write_all(&payload)
            .expect("queue server plaintext");
        let mut wire = Vec::new();
        while server.wants_write() {
            server.write_tls(&mut wire).expect("server TLS write");
        }
        assert!(wire.len() > payload.len());

        let split = wire.len() - 1;
        let mut session = RustlsSession { tls: client };
        let mut dst = BytesMut::new();
        let first = session
            .feed_ciphertext_slice_up_to(&wire[..split], &mut dst, TLS_READ_TURN_LIMIT, None)
            .unwrap();
        assert_eq!(first, 0);
        assert!(dst.is_empty());

        let second = session
            .feed_ciphertext_slice_up_to(&wire[split..], &mut dst, TLS_READ_TURN_LIMIT, None)
            .unwrap();
        assert_eq!(second, payload.len());
        assert_eq!(dst.as_ref(), payload.as_slice());
    }

    #[test]
    fn full_read_turn_without_plaintext_is_rejected() {
        assert!(!read_turn_exhausted_without_plaintext(
            TLS_READ_TURN_LIMIT - 1,
            0
        ));
        assert!(!read_turn_exhausted_without_plaintext(
            TLS_READ_TURN_LIMIT,
            1
        ));
        assert!(read_turn_exhausted_without_plaintext(
            TLS_READ_TURN_LIMIT,
            0
        ));
    }

    #[test]
    fn parse_tls_backend_accepts_rustls_aliases() {
        for value in ["rustls", "RUSTLS", "manual-rustls", "Manual_Rustls"] {
            assert_eq!(
                parse_tls_backend(value).unwrap(),
                NntpTlsBackend::ManualRustls,
                "value {value:?} should select the manual rustls backend"
            );
        }
    }

    #[test]
    fn parse_tls_backend_rejects_unknown_values() {
        assert!(parse_tls_backend("openssl").is_err());
        assert!(parse_tls_backend("").is_err());
    }

    #[cfg(not(rustls_tls))]
    #[test]
    fn parse_tls_backend_accepts_s2n_off_windows() {
        assert_eq!(parse_tls_backend("s2n").unwrap(), NntpTlsBackend::S2n);
        assert_eq!(parse_tls_backend("S2N").unwrap(), NntpTlsBackend::S2n);
    }

    #[cfg(rustls_tls)]
    #[test]
    fn parse_tls_backend_rejects_s2n_where_it_is_not_built() {
        let error = parse_tls_backend("s2n").unwrap_err();
        let platform = if cfg!(windows) {
            "Windows"
        } else {
            "32-bit Android"
        };
        assert!(
            error
                .to_string()
                .contains(&format!("unavailable on {platform}")),
            "unexpected error: {error}"
        );
    }

    #[cfg(not(rustls_tls))]
    fn s2n_probe_tls_config() -> (Arc<RustlsServerConfig>, std::path::PathBuf) {
        let certified_key = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
            .expect("generate test cert");
        let cert_der = certified_key.cert.der().clone();
        let cert_pem = certified_key.cert.pem();
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            certified_key.signing_key.serialize_der(),
        ));

        let server_provider = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider();
        let server_config = RustlsServerConfig::builder_with_provider(Arc::new(server_provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der)
            .expect("server TLS config");

        static CA_SERIAL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let serial = CA_SERIAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let ca_path = std::env::temp_dir().join(format!(
            "weaver-nntp-s2n-probe-ca-{}-{serial}-{nonce}.pem",
            std::process::id()
        ));
        std::fs::write(&ca_path, cert_pem).expect("write s2n probe CA PEM");

        (Arc::new(server_config), ca_path)
    }

    // More plaintext than rustls queues at once (64 KiB) goes out whole.
    #[cfg(not(rustls_tls))]
    #[tokio::test]
    async fn manual_tls_writes_past_the_plaintext_queue() {
        use tokio::io::AsyncReadExt;

        const PAYLOAD_BYTES: usize = 1_200_000;
        let payload: Vec<u8> = (0..PAYLOAD_BYTES)
            .map(|i| (i * 7 + i / 251) as u8)
            .collect();
        let (client_config, server_config) = rustls_test_configs();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (received_tx, received_rx) = oneshot::channel();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut tls = TlsAcceptor::from(server_config)
                .accept(socket)
                .await
                .unwrap();
            let mut received = vec![0u8; PAYLOAD_BYTES];
            tls.read_exact(&mut received).await.unwrap();
            let _ = received_tx.send(received);
        });

        let tcp = weaver_tunnel::test_support::loopback::connect(addr)
            .await
            .unwrap();
        let server_name = ServerName::try_from("localhost").unwrap();
        let mut stream = ManualTlsStream::connect(tcp, client_config, server_name)
            .await
            .unwrap();
        stream.write_all(&payload).await.unwrap();
        stream.flush().await.unwrap();

        assert!(received_rx.await.unwrap() == payload);
    }

    #[cfg(not(rustls_tls))]
    async fn spawn_tls_drain_server(
        server_config: Arc<RustlsServerConfig>,
    ) -> (SocketAddr, oneshot::Receiver<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (flushed_tx, flushed_rx) = oneshot::channel();

        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let acceptor = TlsAcceptor::from(server_config);
            let mut tls = acceptor.accept(socket).await.unwrap();
            let record = vec![0x5Au8; TLS_DRAIN_RECORD_BYTES];

            for _ in 0..TLS_DRAIN_RECORDS {
                tls.write_all(&record).await.unwrap();
                tls.flush().await.unwrap();
            }

            let _ = flushed_tx.send(());
            tokio::time::sleep(Duration::from_millis(250)).await;
        });

        (addr, flushed_rx)
    }

    #[cfg(not(rustls_tls))]
    #[tokio::test]
    #[ignore = "diagnostic read-shape probe; run explicitly with --ignored --nocapture"]
    async fn s2n_tls_drain_probe() {
        let (server_config, ca_path) = s2n_probe_tls_config();
        let (addr, flushed_rx) = spawn_tls_drain_server(server_config).await;
        let tcp = weaver_tunnel::test_support::loopback::connect(addr)
            .await
            .unwrap();
        let tls_config = build_s2n_tls_config(Some(&ca_path)).expect("s2n TLS config");
        let s2n_tls = connect_s2n_tls(tcp, tls_config, "localhost")
            .await
            .expect("s2n TLS connect");
        let mut transport = NntpTransport::S2nTls {
            inner: s2n_tls,
            remote_addr: Some(addr),
        };
        let mut read_buf = BytesMut::with_capacity(TLS_TEST_BUFFER_BYTES);
        let mut total = 0usize;
        let mut aggregate = TransportReadStats::default();
        let mut first_read_bytes = 0usize;

        while total < TLS_DRAIN_PAYLOAD_BYTES {
            let read = transport
                .read_into_buf_with_stats(&mut read_buf, TLS_TEST_BUFFER_BYTES)
                .await
                .expect("s2n read");
            assert_ne!(read.bytes, 0, "s2n TLS stream closed before probe payload");
            if first_read_bytes == 0 {
                first_read_bytes = read.bytes;
            }
            total += read.bytes;
            aggregate.add(read.stats);
        }

        flushed_rx.await.expect("server flushed probe records");
        let _ = std::fs::remove_file(&ca_path);
        let bytes_per_read_call = aggregate
            .backend_recv_bytes
            .checked_div(aggregate.backend_recv_calls)
            .unwrap_or(0);

        println!(
            "s2n_tls_drain_probe first_read_bytes={first_read_bytes} total_bytes={total} records={TLS_DRAIN_RECORDS} backend_recv_calls={} bytes_per_read_call={bytes_per_read_call}",
            aggregate.backend_recv_calls
        );
        assert_eq!(total, TLS_DRAIN_PAYLOAD_BYTES);
        assert_eq!(aggregate.backend_recv_bytes as usize, total);
        assert!(
            aggregate.backend_recv_calls < TLS_DRAIN_RECORDS as u64,
            "multi-record s2n recv should consume more than one TLS record per s2n_recv"
        );
    }

    // A transport error shared by an `NntpError` and its copies still shows
    // the rustls error it holds.
    #[test]
    fn a_shared_transport_error_still_shows_its_rustls_error() {
        let refused = tokio_rustls::rustls::Error::HandshakeNotComplete;
        let error = NntpError::from(std::io::Error::other(refused.clone()));
        assert_eq!(rustls_error(&error), Some(&refused));
    }
}
