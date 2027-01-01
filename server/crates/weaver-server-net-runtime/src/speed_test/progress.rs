// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use weaver_tunnel::bridge::ConnectionOutcome;
use weaver_tunnel::pipe::{DialError, DialPath, Dialed, Dialer, Purpose, Resolution, Target};
use weaver_tunnel::resolution::Replicate as _;
use weaver_tunnel::{TunnelError, TunnelProvider, TunnelStream};

use super::failure::SpeedTestFailure;
use super::model::{
    ConnectionResult, LegResult, Sample, SpeedTestDialPath, SpeedTestResult, UsenetResult,
};

// Why a connection of a run ended, where the run's failure has no variant
// for it.
#[derive(Debug)]
pub enum ConnectionFault {
    // The dialed socket failed.
    Broken,
    Dial(DialError),
}

impl std::fmt::Display for ConnectionFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Broken => f.write_str("connection failed"),
            Self::Dial(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ConnectionFault {}

impl From<ConnectionFault> for SpeedTestFailure {
    fn from(fault: ConnectionFault) -> Self {
        Self::other(fault)
    }
}

// One connection a run opened, or failed to open.
pub struct ConnectionRecord {
    leg: usize,
    connect_ms: u64,
    path: SpeedTestDialPath,
    source: Option<SocketAddr>,
    bytes: AtomicU64,
    // The bytes counted when the last sample bin closed, and the rate the
    // connection moved them at over that bin.
    sampled: AtomicU64,
    rate: AtomicU64,
    error: Mutex<Option<SpeedTestFailure>>,
}

impl ConnectionRecord {
    pub fn add_bytes(&self, bytes: u64) {
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }
    // The first error ends the connection; later ones are its consequence.
    pub(crate) fn fail(&self, error: impl Into<SpeedTestFailure>) {
        let mut slot = self.error.lock().expect("connection error");
        if slot.is_none() {
            *slot = Some(error.into());
        }
    }
    fn has_error(&self) -> bool {
        self.error.lock().expect("connection error").is_some()
    }
    fn failure(&self) -> Option<SpeedTestFailure> {
        self.error.lock().expect("connection error").clone()
    }
    fn result(&self) -> ConnectionResult {
        ConnectionResult {
            leg: self.leg,
            connect_ms: self.connect_ms,
            path: self.path.clone(),
            source_address: self.source.map(|source| source.to_string()),
            bytes: self.bytes.load(Ordering::Relaxed),
            bytes_per_second: self.rate.load(Ordering::Relaxed),
            error: self.failure(),
        }
    }
}

#[derive(Default)]
struct LegCounters {
    bytes: AtomicU64,
    sampled: AtomicU64,
    decoded: AtomicU64,
    decoded_sampled: AtomicU64,
}

#[derive(Default)]
pub struct UsenetCounters {
    pub requested: AtomicU64,
    pub delivered: AtomicU64,
    pub missing: AtomicU64,
    pub failed: AtomicU64,
    pub declared: AtomicU64,
    pub decoded: AtomicU64,
}

// Facts about the Usenet connection that do not change during a run.
#[derive(Debug, Clone, Default)]
pub struct UsenetFacts {
    pub pipelining: bool,
    pub tls: bool,
    pub tls_cipher_suite: Option<String>,
}

// The closed sample bins of a run: one sample per leg per bin, each with
// its rate over the bin's exact width.
#[derive(Default)]
struct Bins {
    closed_at: Duration,
    samples: Vec<Sample>,
    rates: Vec<f64>,
}

// The live counters of one run. The resolvers read a partial result off
// them while the run measures.
pub struct Progress {
    pub started: OnceLock<Instant>,
    pub finished: OnceLock<Instant>,
    legs: Vec<LegCounters>,
    connections: Mutex<Vec<Arc<ConnectionRecord>>>,
    bins: Mutex<Bins>,
    pub usenet: UsenetCounters,
    usenet_facts: OnceLock<UsenetFacts>,
    // When a bandwidth run's warm-up ended and the bytes moved by then.
    warm_up: OnceLock<(Duration, u64)>,
    // Told when an article or a GET is counted, so a reader can wait on the
    // counts instead of on time.
    notify: OnceLock<tokio::sync::watch::Sender<u64>>,
}

impl Progress {
    pub fn new(legs: usize) -> Arc<Self> {
        Arc::new(Self {
            started: OnceLock::new(),
            finished: OnceLock::new(),
            legs: (0..legs).map(|_| LegCounters::default()).collect(),
            connections: Mutex::new(Vec::new()),
            bins: Mutex::new(Bins::default()),
            usenet: UsenetCounters::default(),
            usenet_facts: OnceLock::new(),
            warm_up: OnceLock::new(),
            notify: OnceLock::new(),
        })
    }

    pub fn notify_with(&self, notify: tokio::sync::watch::Sender<u64>) {
        let _ = self.notify.set(notify);
    }

    // An article or a GET was counted.
    pub fn counted(&self) {
        if let Some(notify) = self.notify.get() {
            notify.send_modify(|revision| *revision = revision.wrapping_add(1));
        }
    }

    // The clock starts when the run passes the gate.
    pub fn start(&self) {
        let _ = self.started.set(Instant::now());
    }

    pub fn finish(&self) {
        if self.started.get().is_some() {
            let _ = self.finished.set(Instant::now());
        }
    }

    pub(crate) fn measuring(&self) -> bool {
        self.started.get().is_some()
    }

    pub fn set_usenet_facts(&self, facts: UsenetFacts) {
        let _ = self.usenet_facts.set(facts);
    }

    pub fn add_leg_bytes(&self, leg: usize, bytes: u64) {
        if let Some(counters) = self.legs.get(leg) {
            counters.bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    // Decoded bytes a leg produced, counted for the run and for the leg.
    pub fn add_decoded(&self, leg: usize, bytes: u64) {
        self.usenet.decoded.fetch_add(bytes, Ordering::Relaxed);
        if let Some(counters) = self.legs.get(leg) {
            counters.decoded.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub fn mark_warm_up(&self, at: Duration, bytes: u64) {
        let _ = self.warm_up.set((at, bytes));
    }

    pub fn elapsed(&self) -> Duration {
        match (self.started.get(), self.finished.get()) {
            (Some(started), Some(finished)) => finished.saturating_duration_since(*started),
            (Some(started), None) => started.elapsed(),
            _ => Duration::ZERO,
        }
    }

    // Close one sample bin per leg: the bytes each leg moved, and decoded,
    // since the last. Each connection keeps its own rate over the bin, so a
    // reader can tell which path carries what.
    pub fn sample(&self) {
        if !self.measuring() {
            return;
        }
        self.sample_at(self.elapsed());
    }

    // Close the bin that ends `at` into the run. A bin with no width is
    // left open, so its bytes land in the next.
    pub fn sample_at(&self, at: Duration) {
        let mut bins = self.bins.lock().expect("speed test samples");
        if at <= bins.closed_at {
            return;
        }
        let width = at.saturating_sub(bins.closed_at).as_secs_f64();
        bins.closed_at = at;
        for record in self
            .connections
            .lock()
            .expect("speed test connections")
            .iter()
        {
            let total = record.bytes.load(Ordering::Relaxed);
            let moved = total.saturating_sub(record.sampled.swap(total, Ordering::Relaxed));
            record
                .rate
                .store((moved as f64 / width) as u64, Ordering::Relaxed);
        }
        for (leg, counters) in self.legs.iter().enumerate() {
            let total = counters.bytes.load(Ordering::Relaxed);
            let previous = counters.sampled.swap(total, Ordering::Relaxed);
            let decoded = counters.decoded.load(Ordering::Relaxed);
            let decoded_previous = counters.decoded_sampled.swap(decoded, Ordering::Relaxed);
            let bytes = total.saturating_sub(previous);
            bins.samples.push(Sample {
                at_ms: at.as_millis() as u64,
                leg,
                bytes,
                decoded_bytes: decoded.saturating_sub(decoded_previous),
            });
            bins.rates.push(bytes as f64 / width);
        }
    }

    pub fn record(
        &self,
        leg: usize,
        connect: Duration,
        path: SpeedTestDialPath,
        source: Option<SocketAddr>,
        error: Option<SpeedTestFailure>,
    ) -> Arc<ConnectionRecord> {
        let record = Arc::new(ConnectionRecord {
            leg,
            connect_ms: connect.as_millis() as u64,
            path,
            source,
            bytes: AtomicU64::new(0),
            sampled: AtomicU64::new(0),
            rate: AtomicU64::new(0),
            error: Mutex::new(error),
        });
        self.connections
            .lock()
            .expect("speed test connections")
            .push(record.clone());
        record
    }

    // Attach the error that ended a leg's work to the leg's newest
    // connection still without one, or record it on its own.
    pub fn end_leg_connection(&self, leg: usize, egress: u32, error: impl Into<SpeedTestFailure>) {
        let connections = self.connections.lock().expect("speed test connections");
        if let Some(record) = connections
            .iter()
            .rev()
            .find(|record| record.leg == leg && !record.has_error())
        {
            record.fail(error);
            return;
        }
        drop(connections);
        self.record(
            leg,
            Duration::ZERO,
            SpeedTestDialPath {
                egress_id: egress,
                ..Default::default()
            },
            None,
            Some(error.into()),
        );
    }

    // What ended the first connection that ended on an error, once the run
    // has measured.
    pub fn first_failure(&self) -> Option<SpeedTestFailure> {
        if !self.measuring() {
            return None;
        }
        self.connections
            .lock()
            .expect("speed test connections")
            .iter()
            .find_map(|record| record.failure())
    }

    // Connections recorded on each leg.
    pub fn connections_per_leg(&self) -> Vec<u16> {
        let mut counts = vec![0u16; self.legs.len()];
        for record in self
            .connections
            .lock()
            .expect("speed test connections")
            .iter()
        {
            if let Some(count) = counts.get_mut(record.leg) {
                *count = count.saturating_add(1);
            }
        }
        counts
    }

    pub fn bytes(&self) -> u64 {
        self.legs
            .iter()
            .map(|counters| counters.bytes.load(Ordering::Relaxed))
            .sum()
    }

    // The result so far, or the final one once the run has finished.
    pub fn result(
        &self,
        usenet: bool,
        bandwidth: Option<super::model::BandwidthResult>,
    ) -> Option<SpeedTestResult> {
        if !self.measuring() {
            return None;
        }
        let elapsed = self.elapsed();
        let seconds = elapsed.as_secs_f64();
        let rate = |bytes: u64| {
            if seconds > 0.0 {
                bytes as f64 / seconds
            } else {
                0.0
            }
        };
        let (samples, bin_rates) = {
            let bins = self.bins.lock().expect("speed test samples");
            (bins.samples.clone(), bins.rates.clone())
        };
        let connections: Vec<ConnectionResult> = self
            .connections
            .lock()
            .expect("speed test connections")
            .iter()
            .map(|record| record.result())
            .collect();
        let legs: Vec<LegResult> = self
            .legs
            .iter()
            .enumerate()
            .map(|(position, counters)| {
                let bytes = counters.bytes.load(Ordering::Relaxed);
                let mine: Vec<&ConnectionResult> = connections
                    .iter()
                    .filter(|connection| connection.leg == position)
                    .collect();
                let mut sources: Vec<String> = mine
                    .iter()
                    .filter_map(|connection| connection.source_address.clone())
                    .map(|source| {
                        source
                            .parse::<SocketAddr>()
                            .map(|addr| addr.ip().to_string())
                            .unwrap_or(source)
                    })
                    .collect();
                sources.sort();
                sources.dedup();
                LegResult {
                    position,
                    bytes,
                    average_bps: rate(bytes),
                    peak_bps: samples
                        .iter()
                        .zip(&bin_rates)
                        .filter(|(sample, _)| sample.leg == position)
                        .map(|(_, rate)| *rate)
                        .fold(0.0, f64::max),
                    connections: mine
                        .iter()
                        .filter(|c| c.error.is_none() || c.bytes > 0)
                        .count() as u32,
                    source_addresses: sources,
                }
            })
            .collect();
        let bytes = self.bytes();
        // The run's peak: its fastest bin, every leg's bytes together. The
        // bins tile the run from its start to the last one closed, the
        // final partial one included, so a finished run peaks at no less
        // than its average.
        let peak = bin_rates
            .chunks(self.legs.len().max(1))
            .map(|bin| bin.iter().sum::<f64>())
            .fold(0.0, f64::max);
        let usenet = usenet.then(|| {
            let facts = self.usenet_facts.get().cloned().unwrap_or_default();
            UsenetResult {
                articles_requested: self.usenet.requested.load(Ordering::Relaxed),
                delivered: self.usenet.delivered.load(Ordering::Relaxed),
                missing: self.usenet.missing.load(Ordering::Relaxed),
                failed: self.usenet.failed.load(Ordering::Relaxed),
                declared_bytes: self.usenet.declared.load(Ordering::Relaxed),
                decoded_bytes: self.usenet.decoded.load(Ordering::Relaxed),
                pipelining: facts.pipelining,
                tls: facts.tls,
                tls_cipher_suite: facts.tls_cipher_suite,
            }
        });
        // A bandwidth run's speed leaves its warm-up out; with no warm-up
        // end, or nothing moved after it, the whole run stands in.
        let average_bps = match (&bandwidth, self.warm_up.get()) {
            (Some(_), Some((at, moved))) if elapsed > *at && bytes > *moved => {
                bytes.saturating_sub(*moved) as f64 / (elapsed - *at).as_secs_f64()
            }
            _ => rate(bytes),
        };
        let bandwidth = bandwidth.map(|bandwidth| super::model::BandwidthResult {
            connections: connections.len() as u32,
            ..bandwidth
        });
        Some(SpeedTestResult {
            bytes,
            elapsed_ms: elapsed.as_millis() as u64,
            average_bps,
            peak_bps: peak,
            legs,
            connections,
            usenet,
            bandwidth,
            upload: None,
            samples,
        })
    }
}

fn dial_path(path: &DialPath, rung_map: &[usize]) -> SpeedTestDialPath {
    SpeedTestDialPath {
        egress_id: path.egress,
        rung: path.rung.and_then(|rung| rung_map.get(rung).copied()),
        pool_id: path.pool,
        member_id: path.member,
        proxy_ids: path.proxies.clone(),
    }
}

// Where a run's dials go and how they are recorded.
#[derive(Clone)]
pub struct LegRecorder {
    pub progress: Arc<Progress>,
    pub leg: usize,
    pub egress: u32,
    pub rung_map: Arc<[usize]>,
}

impl LegRecorder {
    fn dialed(&self, connect: Duration, dialed: &mut Dialed) -> Arc<ConnectionRecord> {
        let record = self.progress.record(
            self.leg,
            connect,
            dial_path(&dialed.path, &self.rung_map),
            dialed.source,
            None,
        );
        self.watch(&record, dialed);
        record
    }

    // A failure of the dialed socket ends `record`.
    fn watch(&self, record: &Arc<ConnectionRecord>, dialed: &mut Dialed) {
        dialed.path.leg = Some(self.leg);
        let failed = record.clone();
        dialed
            .outcome
            .on_failure(move || failed.fail(ConnectionFault::Broken));
    }

    fn failed(&self, connect: Duration, error: &DialError) -> Arc<ConnectionRecord> {
        self.progress.record(
            self.leg,
            connect,
            SpeedTestDialPath {
                egress_id: self.egress,
                ..Default::default()
            },
            None,
            Some(ConnectionFault::Dial(error.replicate()).into()),
        )
    }

    // A connection that ended before it dialed anything.
    pub fn error_row(&self, error: SpeedTestFailure) -> Arc<ConnectionRecord> {
        self.progress.record(
            self.leg,
            Duration::ZERO,
            SpeedTestDialPath {
                egress_id: self.egress,
                ..Default::default()
            },
            None,
            Some(error),
        )
    }
}

// A leg's dialing stage for NNTP. Every dial is a probe of this leg, so the
// draft's health inputs never reach the live route's evidence, and every
// connection is recorded with the path it took.
pub struct RecordingDialer {
    pub inner: Arc<dyn Dialer>,
    pub recorder: LegRecorder,
}

#[async_trait::async_trait]
impl Dialer for RecordingDialer {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        Arc::clone(&self.inner).i2p()
    }
    async fn prepare(&self) -> Result<(), DialError> {
        self.inner.prepare().await
    }
    fn has_capacity(&self) -> bool {
        self.inner.has_capacity()
    }
    fn report_request(&self, error: Option<&DialError>) {
        self.inner.report_request(error);
    }
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
        let mut target = target.clone();
        if let Purpose::Nntp { server, .. } | Purpose::NntpProbe { server, .. } = target.purpose {
            target.purpose = Purpose::NntpProbe {
                server,
                leg: self.recorder.leg,
            };
        }
        let started = Instant::now();
        match self.inner.dial(&target).await {
            Ok(mut dialed) => {
                let record = self.recorder.dialed(started.elapsed(), &mut dialed);
                dialed
                    .outcome
                    .on_read(move |bytes| record.add_bytes(bytes as u64));
                Ok(dialed)
            }
            Err(error) => {
                self.recorder.failed(started.elapsed(), &error);
                Err(error)
            }
        }
    }
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        self.inner.resolve(host).await
    }
    fn budget(&self) -> Duration {
        self.inner.budget()
    }
    async fn shutdown(&self) {}
    fn describe(&self) -> String {
        format!(
            "speed test leg {}: {}",
            self.recorder.leg,
            self.inner.describe()
        )
    }
}

// A leg's dialing stage for HTTP, fronted by a bridge for reqwest. It dials
// only the addresses the run checked for the host. With a recorder it is one
// connection of a run: every socket it dials, the first and any reopened
// after the server closed one, is recorded on the same row.
pub struct StreamProvider {
    stage: Arc<dyn Dialer>,
    pins: Mutex<Option<(String, Vec<IpAddr>)>>,
    recorder: Option<LegRecorder>,
    current: Mutex<Option<Arc<ConnectionRecord>>>,
}

impl StreamProvider {
    pub fn new(stage: Arc<dyn Dialer>, recorder: Option<LegRecorder>) -> Arc<Self> {
        Arc::new(Self {
            stage,
            pins: Mutex::new(None),
            recorder,
            current: Mutex::new(None),
        })
    }
    pub fn add_bytes(&self, bytes: u64) {
        if let Some(record) = &*self.current.lock().expect("stream connection") {
            record.add_bytes(bytes);
        }
    }
    // Record the error that ended the connection on its row, opening the
    // row when nothing was dialed yet.
    pub fn fail(&self, error: impl Into<SpeedTestFailure>) {
        let error = error.into();
        let Some(recorder) = &self.recorder else {
            return;
        };
        let mut current = self.current.lock().expect("stream connection");
        match &*current {
            Some(record) => record.fail(error),
            None => *current = Some(recorder.error_row(error)),
        }
    }
}

#[async_trait::async_trait]
impl crate::proxies::FetchPath for StreamProvider {
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        self.stage.resolve(host).await
    }
    fn pin(&self, host: &str, addresses: Vec<IpAddr>) {
        *self.pins.lock().expect("stream pins") = Some((host.to_owned(), addresses));
    }
    fn budget(&self) -> Duration {
        self.stage.budget()
    }
}

#[async_trait::async_trait]
impl TunnelProvider for StreamProvider {
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        self.dial_observed(host, port, Arc::default()).await
    }
    async fn dial_observed(
        &self,
        host: &str,
        port: u16,
        observed: Arc<ConnectionOutcome>,
    ) -> Result<Box<dyn TunnelStream>, TunnelError> {
        let host = host.trim_matches(['[', ']']);
        let addresses = self
            .pins
            .lock()
            .expect("stream pins")
            .as_ref()
            .filter(|(pinned, _)| pinned == host)
            .map_or_default(|(_, addresses)| addresses.clone());
        let target = Target {
            host: host.into(),
            port,
            purpose: Purpose::Probe,
            addresses,
        };
        let started = Instant::now();
        let mut dialed = match self.stage.dial(&target).await {
            Ok(dialed) => dialed,
            Err(error) => {
                if let Some(recorder) = &self.recorder {
                    let mut current = self.current.lock().expect("stream connection");
                    match &*current {
                        Some(record) => record.fail(ConnectionFault::Dial(error.replicate())),
                        None => *current = Some(recorder.failed(started.elapsed(), &error)),
                    }
                }
                return Err(match error {
                    DialError::Fatal(error) => error,
                    error => weaver_tunnel::HopFault::from(error).engine(),
                });
            }
        };
        if let Some(recorder) = &self.recorder {
            let mut current = self.current.lock().expect("stream connection");
            match &*current {
                Some(record) => recorder.watch(record, &mut dialed),
                None => *current = Some(recorder.dialed(started.elapsed(), &mut dialed)),
            }
        }
        let upstream = dialed.outcome.clone();
        observed.on_failure(move || upstream.failed());
        let upstream = dialed.outcome.clone();
        observed.on_close(move || upstream.closed());
        Ok(dialed.into_observed_stream())
    }
    fn describe(&self) -> String {
        format!("speed test stream: {}", self.stage.describe())
    }
}
