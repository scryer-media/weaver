// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Generation-local totals shared by sockets even when the caller owns
//! the hub. Dropping a pending handshake never counts as a live link.
use crate::{BootstrapError, SourceId, bootstrap};
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
};

#[derive(Default)]
pub(crate) struct Gauge(Arc<AtomicUsize>);
pub(crate) struct Live(Arc<AtomicUsize>);
impl Drop for Live {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}
impl Gauge {
    pub(crate) fn open(&self) -> Live {
        self.0.fetch_add(1, Relaxed);
        Live(self.0.clone())
    }
    pub(crate) fn count(&self) -> usize {
        self.0.load(Relaxed)
    }
}

#[derive(Default)]
pub(crate) struct Links {
    pub(crate) tcp: Gauge,
    pub(crate) udp: Gauge,
    discarded: AtomicU64,
    resends: AtomicU64,
    resend_bytes: AtomicU64,
    handshake_resends: AtomicU64,
    handshake_resend_bytes: AtomicU64,
    tcp_framing: AtomicU64,
    udp_framing: AtomicU64,
    pub(crate) direct_directory: Totals,
    pub(crate) unclassified: Unclassified,
    pub(crate) transit: Arc<Totals>,
}
impl Links {
    pub(crate) fn discard(&self, bytes: usize) {
        self.discarded.fetch_add(bytes as u64, Relaxed);
    }
    pub(crate) fn resend(&self, packets: usize, bytes: usize) {
        self.resends.fetch_add(packets as u64, Relaxed);
        self.resend_bytes.fetch_add(bytes as u64, Relaxed);
    }
    pub(crate) fn resend_bytes(&self) -> u64 {
        self.resend_bytes.load(Relaxed)
    }
    /// A resend of handshake packets. It is also in [`Self::resend`]'s
    /// totals.
    pub(crate) fn resend_handshake(&self, packets: usize, bytes: usize) {
        self.resend(packets, bytes);
        self.handshake_resends.fetch_add(packets as u64, Relaxed);
        self.handshake_resend_bytes.fetch_add(bytes as u64, Relaxed);
    }
    pub(crate) fn handshake_resends(&self) -> (u64, u64) {
        (
            self.handshake_resends.load(Relaxed),
            self.handshake_resend_bytes.load(Relaxed),
        )
    }
    // Count bytes added by sealing at the frame boundary, even when a
    // later write fails. Never infer overhead from unrelated wire totals.
    pub(crate) fn framed_tcp(&self, bytes: usize) {
        self.tcp_framing.fetch_add(bytes as u64, Relaxed);
    }
    pub(crate) fn framed_udp(&self, bytes: usize) {
        self.udp_framing.fetch_add(bytes as u64, Relaxed);
    }
    pub(crate) fn framing(&self) -> (u64, u64) {
        (
            self.tcp_framing.load(Relaxed),
            self.udp_framing.load(Relaxed),
        )
    }
    pub(crate) fn discarded(&self) -> u64 {
        self.discarded.load(Relaxed)
    }
    pub(crate) fn resends(&self) -> u64 {
        self.resends.load(Relaxed)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Reason {
    NeedsSources,
    InvalidSources,
    BootstrapFailed,
    UnreadableIdentity,
    NoTransport,
    Storage,
    /// The operating system's random source failed a draw. The source is
    /// the process's and a failed one stays failed: nothing clears it, so
    /// every later start is refused until the process restarts.
    RandomUnavailable,
    /// The router's own record cannot be built or signed from the saved
    /// identity. The identity itself is sound and is kept.
    LocalRecord,
}

#[derive(Clone, Copy, Default, Debug)]
pub struct BootstrapTotals {
    pub succeeded: u64,
    pub failed: u64,
    pub source_failures: u64,
    pub imported: u64,
    pub single_source: u64,
    /// Reseed records not imported, by reason, over every finished pass.
    pub skipped: bootstrap::Skipped,
}

/// The most recent finished reseed pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeedPass {
    pub succeeded: bool,
    pub imported: u64,
    pub report: bootstrap::Report,
}

/// Reseed passes kept for the log, so passes finished between two reads
/// of the report are each still written.
pub const RECENT_SEED_PASSES: usize = 8;

/// A finished reseed pass and its number in this generation, from 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NumberedPass {
    pub number: u64,
    pub pass: SeedPass,
}

/// The reseed passes that gave a result in this generation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SeedPasses {
    /// The number of the newest pass; every pass before it was numbered.
    pub count: u64,
    /// The last `RECENT_SEED_PASSES` passes, oldest first.
    pub recent: Arc<[NumberedPass]>,
}

impl SeedPasses {
    pub fn last(&self) -> Option<SeedPass> {
        self.recent.last().map(|p| p.pass)
    }
    fn record(&mut self, pass: SeedPass) {
        self.count += 1;
        let keep = self.recent.len().min(RECENT_SEED_PASSES - 1);
        let number = self.count;
        self.recent = self.recent[self.recent.len() - keep..]
            .iter()
            .copied()
            .chain([NumberedPass { number, pass }])
            .collect();
    }
}

/// Why one accepted source failed its last pass. Carries no authority,
/// path, storage id or nested transport error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IssueReason {
    UnknownSource,
    RouteDown,
    /// A lookup failure not named below.
    Name,
    NoSuchName,
    NoAddress,
    LookupTimedOut,
    NotValidated,
    AddressRefused,
    AddressFamily,
    Connect,
    Certificate,
    Status,
    Redirected,
    TooLarge,
    Read,
    Expired,
    /// Every router record the source gave was out of date.
    Stale,
    WrongSigner,
    InvalidEnvelope,
    InvalidArchive,
    Limit,
    Empty,
    Duplicate,
}

impl IssueReason {
    fn of(failure: &bootstrap::Failure) -> Self {
        use bootstrap::Failure;
        use weaver_i2p_proto::su3::Error as Su3;
        match failure {
            Failure::Fetch(error) => match error {
                BootstrapError::UnknownSource => Self::UnknownSource,
                BootstrapError::RouteDown => Self::RouteDown,
                BootstrapError::Name => Self::Name,
                BootstrapError::NoSuchName => Self::NoSuchName,
                BootstrapError::NoAddress => Self::NoAddress,
                BootstrapError::LookupTimedOut => Self::LookupTimedOut,
                BootstrapError::NotValidated => Self::NotValidated,
                BootstrapError::AddressRefused => Self::AddressRefused,
                BootstrapError::AddressFamily => Self::AddressFamily,
                BootstrapError::Connect(_) => Self::Connect,
                BootstrapError::Certificate => Self::Certificate,
                BootstrapError::Status(_) => Self::Status,
                BootstrapError::Redirected => Self::Redirected,
                BootstrapError::TooLarge => Self::TooLarge,
                BootstrapError::Read(_) => Self::Read,
            },
            Failure::Envelope(Su3::Expired) => Self::Expired,
            Failure::Envelope(Su3::WrongSigner) => Self::WrongSigner,
            Failure::Envelope(
                Su3::TooLarge
                | Su3::InvalidHeader
                | Su3::InvalidLength
                | Su3::InvalidSignature
                | Su3::InvalidTimestamp,
            ) => Self::InvalidEnvelope,
            Failure::Archive => Self::InvalidArchive,
            Failure::Limit => Self::Limit,
            Failure::Empty => Self::Empty,
            Failure::Stale => Self::Stale,
            Failure::Duplicate => Self::Duplicate,
        }
    }
}

/// One-based position in the accepted list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceIssue {
    pub position: u8,
    pub reason: IssueReason,
}

fn source_issues(
    order: Vec<SourceId>,
    failures: &[(SourceId, bootstrap::Failure)],
) -> Arc<[SourceIssue]> {
    let positions: std::collections::HashMap<_, _> = order
        .into_iter()
        .take(32)
        .enumerate()
        .map(|(i, id)| (id, i as u8 + 1))
        .collect();
    failures
        .iter()
        .filter_map(|(id, failure)| {
            let position = *positions.get(id)?;
            Some(SourceIssue {
                position,
                reason: IssueReason::of(failure),
            })
        })
        .collect()
}

/// Destinations opened, closed and first published, over this generation.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct AddressEvents {
    pub created: u64,
    pub retired: u64,
    /// An address whose lease set became published.
    pub published: u64,
}

/// The transports this router has up.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Transports {
    /// Accepting NTCP2 connections.
    pub ntcp2: bool,
    /// An SSU2 socket is bound.
    pub ssu2: bool,
}

/// Why the router dropped a message it held, inbound before it was whole
/// or outbound before it reached a link.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropReason {
    /// A partial inbound message was not completed within its age.
    FragmentExpired,
    /// A partial or joined inbound message did not fit the reassembly
    /// memory class.
    FragmentMemory,
    /// One inbound tunnel had too many partial messages at once.
    FragmentTunnelLimit,
    /// A fragment conflicted with the others of its message or overran it.
    FragmentInvalid,
    /// The inbound tunnel ended with partial messages on it.
    TunnelClosed,
    /// An outbound message was planned for paths that have since changed.
    StalePath,
    /// No outbound tunnel or lease could carry an outbound message.
    NoRoute,
    /// The first hop's queue had no room for an outbound message.
    LaneFull,
    /// No link to the first hop came up before its retry.
    NoLink,
    /// The outbound message could not be split into tunnel packets.
    SealFailed,
    /// The link to the first hop refused the batch, and the retry did
    /// not fit.
    SendFailed,
}

impl DropReason {
    pub const ALL: [Self; 11] = [
        Self::FragmentExpired,
        Self::FragmentMemory,
        Self::FragmentTunnelLimit,
        Self::FragmentInvalid,
        Self::TunnelClosed,
        Self::StalePath,
        Self::NoRoute,
        Self::LaneFull,
        Self::NoLink,
        Self::SealFailed,
        Self::SendFailed,
    ];
}

/// Dropped messages counted by reason.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Drops([u64; DropReason::ALL.len()]);

impl From<[u64; DropReason::ALL.len()]> for Drops {
    /// Counts in the order of [`DropReason::ALL`].
    fn from(counts: [u64; DropReason::ALL.len()]) -> Self {
        Self(counts)
    }
}

impl Drops {
    pub(crate) fn add(&mut self, reason: DropReason) {
        let n = &mut self.0[reason as usize];
        *n = n.saturating_add(1);
    }
    pub fn get(&self, reason: DropReason) -> u64 {
        self.0[reason as usize]
    }
    pub fn total(&self) -> u64 {
        self.0.iter().fold(0, |sum, n| sum.saturating_add(*n))
    }
    pub(crate) fn merged(mut self, other: &Self) -> Self {
        for (n, m) in self.0.iter_mut().zip(other.0) {
            *n = n.saturating_add(m);
        }
        self
    }
}

/// Why an SSU2 message that arrived in fragments was dropped before it was
/// whole, or a fragment of one to send before it was acknowledged. Those
/// to send are counted a fragment at a time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ssu2Discard {
    /// Its fragments did not all arrive within the reassembly age.
    Expired,
    /// Its session had too many partial messages, and it was the oldest.
    Displaced,
    /// The shared reassembly memory was full, and it was the oldest.
    Memory,
    /// A fragment conflicted with the others, or the joined message was
    /// not a valid one.
    Invalid,
    /// Relayed traffic queued to send, given up for want of relay share.
    SendShed,
    /// Its message expired while it waited to be sent.
    SendExpired,
    /// It was lost, and its message had expired by then.
    RetryExpired,
    /// It was lost as often as one is sent.
    RetriesExhausted,
}

impl Ssu2Discard {
    pub const ALL: [Self; 8] = [
        Self::Expired,
        Self::Displaced,
        Self::Memory,
        Self::Invalid,
        Self::SendShed,
        Self::SendExpired,
        Self::RetryExpired,
        Self::RetriesExhausted,
    ];
}

/// Dropped SSU2 messages and fragments, by [`Ssu2Discard`].
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Ssu2Discards([u64; Ssu2Discard::ALL.len()]);

impl From<[u64; Ssu2Discard::ALL.len()]> for Ssu2Discards {
    /// Counts in the order of [`Ssu2Discard::ALL`].
    fn from(counts: [u64; Ssu2Discard::ALL.len()]) -> Self {
        Self(counts)
    }
}

impl Ssu2Discards {
    pub fn get(&self, reason: Ssu2Discard) -> u64 {
        self.0[reason as usize]
    }
}

/// The I2NP type of an expired partial message's first fragment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FirstFragment {
    /// The first fragment never arrived.
    Missing,
    Garlic,
    Data,
    DeliveryStatus,
    DatabaseStore,
    DatabaseLookup,
    DatabaseSearchReply,
    /// A tunnel build request or reply of any form.
    TunnelBuild,
    TunnelData,
    TunnelGateway,
    Other,
}

impl FirstFragment {
    pub const ALL: [Self; 11] = [
        Self::Missing,
        Self::Garlic,
        Self::Data,
        Self::DeliveryStatus,
        Self::DatabaseStore,
        Self::DatabaseLookup,
        Self::DatabaseSearchReply,
        Self::TunnelBuild,
        Self::TunnelData,
        Self::TunnelGateway,
        Self::Other,
    ];

    /// From the first byte of the fragment: the I2NP type.
    pub(crate) fn of(kind: Option<u8>) -> Self {
        match kind {
            Some(1) => Self::DatabaseStore,
            Some(2) => Self::DatabaseLookup,
            Some(3) => Self::DatabaseSearchReply,
            Some(10) => Self::DeliveryStatus,
            Some(11) => Self::Garlic,
            Some(18) => Self::TunnelData,
            Some(19) => Self::TunnelGateway,
            Some(20) => Self::Data,
            Some(21..=26) => Self::TunnelBuild,
            Some(_) | None => Self::Other,
        }
    }
}

/// Inbound tunnel indexes with their own label; the rest count in the last.
pub const EXPIRY_SLOTS: usize = crate::tunnels::SLOTS as usize + 1;

/// Partial inbound messages that expired, by the type of their first
/// fragment and by inbound tunnel index.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct FragmentExpiries {
    by_first: [u64; FirstFragment::ALL.len()],
    by_slot: [u64; EXPIRY_SLOTS],
}

impl From<([u64; FirstFragment::ALL.len()], [u64; EXPIRY_SLOTS])> for FragmentExpiries {
    /// Counts in the order of [`FirstFragment::ALL`], then by index.
    fn from((by_first, by_slot): ([u64; FirstFragment::ALL.len()], [u64; EXPIRY_SLOTS])) -> Self {
        Self { by_first, by_slot }
    }
}

impl FragmentExpiries {
    pub(crate) fn add(&mut self, first: FirstFragment, slot: u8) {
        let n = &mut self.by_first[first as usize];
        *n = n.saturating_add(1);
        let n = &mut self.by_slot[usize::from(slot).min(EXPIRY_SLOTS - 1)];
        *n = n.saturating_add(1);
    }
    pub fn first(&self, first: FirstFragment) -> u64 {
        self.by_first[first as usize]
    }
    /// Index `EXPIRY_SLOTS - 1` holds every tunnel past the labelled ones.
    pub fn slot(&self, slot: usize) -> u64 {
        self.by_slot[slot]
    }
}

/// Why an inbound message that no other purpose claimed was discarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Discard {
    /// It could not be parsed at the layer that received it.
    Malformed,
    /// The message, or a clove inside it, was past its expiry.
    Expired,
    /// Tunnel data for a tunnel this router neither ends nor relays.
    UnknownTunnel,
    /// It came through one of this router's inbound tunnels after the
    /// tunnel, or its address's use of it, had ended.
    EndedTunnel,
    /// It belonged to another address, carried a clove for another
    /// destination, or named this destination as its sender.
    NotForUs,
    /// Garlic for a session this address does not hold: its tag is no
    /// session's, and no new-session key opens it.
    NoSession,
    /// The answer to a lookup, a verification or a router's record this
    /// address asked for, after the query ended.
    LateAnswer,
    /// A further reply to an opening of ours that was already answered,
    /// under a tag that was used or whose handshake is no longer kept.
    LaterReply,
    /// Garlic whose tag a session holds, that the session could not open.
    SessionFailed,
    /// A repeated tunnel packet or new-session message.
    Replayed,
    /// No session or lease set named the sender.
    UnknownSender,
    /// A lease set it carried failed verification or did not match its
    /// session.
    LeaseSet,
    /// A message or clove type this router does not take there.
    Unexpected,
    /// A lookup, verification or publication reply that fits no request.
    Reply,
    /// Garlic sent over a link that was not a build request this router
    /// could take.
    Build,
    /// A capacity or rate limit.
    Busy,
    /// The router or the address was stopping.
    Stopped,
}

impl Discard {
    pub const ALL: [Self; 17] = [
        Self::Malformed,
        Self::Expired,
        Self::UnknownTunnel,
        Self::EndedTunnel,
        Self::NotForUs,
        Self::NoSession,
        Self::LateAnswer,
        Self::LaterReply,
        Self::SessionFailed,
        Self::Replayed,
        Self::UnknownSender,
        Self::LeaseSet,
        Self::Unexpected,
        Self::Reply,
        Self::Build,
        Self::Busy,
        Self::Stopped,
    ];
}

/// Discarded messages and their bytes, by reason.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Discards {
    messages: [u64; Discard::ALL.len()],
    bytes: [u64; Discard::ALL.len()],
}

impl From<[[u64; Discard::ALL.len()]; 2]> for Discards {
    /// Message counts, then byte counts, in the order of [`Discard::ALL`].
    fn from([messages, bytes]: [[u64; Discard::ALL.len()]; 2]) -> Self {
        Self { messages, bytes }
    }
}

impl Discards {
    pub fn messages(&self, reason: Discard) -> u64 {
        self.messages[reason as usize]
    }
    pub fn bytes(&self, reason: Discard) -> u64 {
        self.bytes[reason as usize]
    }
    pub(crate) fn merged(mut self, other: &Self) -> Self {
        for (n, m) in self.messages.iter_mut().zip(other.messages) {
            *n = n.saturating_add(m);
        }
        for (n, m) in self.bytes.iter_mut().zip(other.bytes) {
            *n = n.saturating_add(m);
        }
        self
    }
}

/// Totals for messages no other purpose claimed. Each discard names why.
#[derive(Default)]
pub(crate) struct Unclassified {
    totals: Totals,
    messages: [AtomicU64; Discard::ALL.len()],
    bytes: [AtomicU64; Discard::ALL.len()],
}

impl Unclassified {
    pub(crate) fn received(&self, n: usize) {
        self.totals.received(n);
    }
    pub(crate) fn discarded(&self, reason: Discard, n: usize) {
        self.totals.discarded(n);
        self.messages[reason as usize].fetch_add(1, Relaxed);
        self.bytes[reason as usize].fetch_add(n as u64, Relaxed);
    }
    pub(crate) fn read(&self) -> MessageBytes {
        self.totals.read()
    }
    pub(crate) fn discards(&self) -> Discards {
        Discards {
            messages: std::array::from_fn(|i| self.messages[i].load(Relaxed)),
            bytes: std::array::from_fn(|i| self.bytes[i].load(Relaxed)),
        }
    }
}

/// Hops that refused a tunnel build, by the class of their refusal.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct BuildRefusals {
    pub probabilistic: u64,
    pub transient: u64,
    pub bandwidth: u64,
    pub critical: u64,
}

impl BuildRefusals {
    pub(crate) fn add(&mut self, class: crate::recovery::Decline) {
        use crate::recovery::Decline;
        let n = match class {
            Decline::Probabilistic => &mut self.probabilistic,
            Decline::Transient => &mut self.transient,
            Decline::Bandwidth => &mut self.bandwidth,
            Decline::Critical => &mut self.critical,
        };
        *n = n.saturating_add(1);
    }
}

/// What a destination's lease set lookups and publications came to.
/// Lookups count each floodfill query; publications count each round of
/// stores, which one acknowledgement confirms.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct LeaseSets {
    pub queries_sent: u64,
    pub found: u64,
    /// A floodfill answered that it holds no such lease set.
    pub not_found: u64,
    /// A floodfill sent a lease set that failed verification.
    pub invalid: u64,
    /// A floodfill sent a lease set of a type or with keys this router
    /// does not support.
    pub unsupported: u64,
    /// Queries still unanswered when their round ended.
    pub timed_out: u64,
    /// Lookups given up after their last round.
    pub lookups_failed: u64,
    /// Lookups answered at once from recent misses, without a query.
    pub cached_misses: u64,
    pub publishes_sent: u64,
    pub publishes_confirmed: u64,
    /// Publication rounds that ended without an acknowledgement.
    pub publishes_unconfirmed: u64,
    /// Lookups after an acknowledgement that found the published record
    /// on a floodfill that was not sent it.
    pub verified: u64,
    /// Such lookups that failed, by cause; each sends the record again.
    pub verify_failed: VerifyFailures,
}

/// Verification lookups of our lease set that failed, by
/// [`VerifyMiss`](crate::events::VerifyMiss).
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct VerifyFailures {
    pub not_found: u64,
    pub unanswered: u64,
    pub different: u64,
}

impl VerifyFailures {
    pub fn total(&self) -> u64 {
        self.not_found
            .saturating_add(self.unanswered)
            .saturating_add(self.different)
    }
}

#[derive(Default)]
pub(super) struct Progress {
    pub blocked: Option<Reason>,
    pub addresses: AddressEvents,
    pub seeds: BootstrapTotals,
    pub issues: Arc<[SourceIssue]>,
    pub passes: SeedPasses,
    pub wakeups: u64,
    pub selection_misses: u64,
    pub refusals: BuildRefusals,
    /// Hops a refusal sent on leave, or whose leave it lengthened.
    pub leaves: u64,
    pub deltas: super::deltas::Deltas,
}

impl Progress {
    pub fn failed(&mut self, error: &bootstrap::Error, order: Vec<SourceId>) {
        use bootstrap::Error;
        self.blocked = match error {
            Error::NoSources => {
                self.issues = Arc::default();
                Some(Reason::NeedsSources)
            }
            Error::InvalidManifest => {
                self.issues = Arc::default();
                Some(Reason::InvalidSources)
            }
            Error::Failed(rejected) => {
                self.issues = source_issues(order, &rejected.failures);
                self.seeds.source_failures += rejected.failures.len() as u64;
                self.seeds.skipped.merge(rejected.report.skipped);
                self.passes.record(SeedPass {
                    succeeded: false,
                    imported: 0,
                    report: rejected.report,
                });
                Some(Reason::BootstrapFailed)
            }
            // An interrupted pass gives no new verdict on the sources and
            // is not a failed bootstrap.
            Error::Route | Error::Budget(_) | Error::Worker(_) => return,
        };
        self.seeds.failed += 1;
    }
    pub fn imported(
        &mut self,
        added: usize,
        report: bootstrap::Report,
        failures: &[(SourceId, bootstrap::Failure)],
        single: bool,
        order: Vec<SourceId>,
    ) {
        self.issues = source_issues(order, failures);
        self.blocked = None;
        self.seeds.succeeded += 1;
        self.seeds.imported += added as u64;
        self.seeds.skipped.merge(report.skipped);
        self.passes.record(SeedPass {
            succeeded: true,
            imported: added as u64,
            report,
        });
        self.seeds.source_failures += failures.len() as u64;
        self.seeds.single_source += u64::from(single);
    }
}

#[test]
fn reseed_passes_are_numbered_and_only_the_last_few_are_kept() {
    let mut progress = Progress::default();
    for n in 0..20 {
        progress.imported(n, bootstrap::Report::default(), &[], false, Vec::new());
    }
    let passes = &progress.passes;
    assert_eq!(passes.count, 20);
    assert_eq!(passes.recent.len(), RECENT_SEED_PASSES);
    let numbers: Vec<u64> = passes.recent.iter().map(|p| p.number).collect();
    assert_eq!(numbers, (13..=20).collect::<Vec<_>>());
    assert_eq!(passes.last().map(|p| p.imported), Some(19));
}

#[test]
fn a_pass_whose_only_source_was_out_of_date_is_a_failed_source_with_its_skips() {
    let mut progress = Progress::default();
    let report = bootstrap::Report {
        tried: 1,
        productive: 0,
        skipped: bootstrap::Skipped {
            age: 75,
            ..Default::default()
        },
    };
    progress.failed(
        &bootstrap::Error::Failed(bootstrap::Rejected {
            failures: vec![(SourceId(7), bootstrap::Failure::Stale)],
            report,
        }),
        vec![SourceId(7)],
    );
    assert_eq!(
        &*progress.issues,
        &[SourceIssue {
            position: 1,
            reason: IssueReason::Stale
        }]
    );
    assert_eq!(progress.blocked, Some(Reason::BootstrapFailed));
    let seeds = progress.seeds;
    assert_eq!(
        (seeds.failed, seeds.source_failures, seeds.imported),
        (1, 1, 0)
    );
    assert_eq!(seeds.skipped.age, 75);
    assert_eq!(
        progress.passes.last(),
        Some(SeedPass {
            succeeded: false,
            imported: 0,
            report,
        })
    );
}

#[test]
fn bootstrap_issues_hide_transport_details_and_expire_on_success() {
    let mut progress = Progress::default();
    let order = vec![SourceId(55), SourceId(7)];
    let problem = bootstrap::Failure::Fetch(BootstrapError::Connect(crate::ConnectFault::Sent));
    progress.failed(
        &bootstrap::Error::Failed(bootstrap::Rejected {
            failures: vec![(SourceId(7), problem)],
            report: bootstrap::Report::default(),
        }),
        order.clone(),
    );
    assert_eq!(
        &*progress.issues,
        &[SourceIssue {
            position: 2,
            reason: IssueReason::Connect
        }]
    );
    let previous = progress.issues.clone();
    progress.failed(
        &bootstrap::Error::Budget(crate::budget::Error::Exhausted(
            crate::budget::Class::Control,
        )),
        order.clone(),
    );
    assert_eq!(progress.issues, previous);
    assert_eq!(progress.blocked, Some(Reason::BootstrapFailed));
    // Only a verdict on the sources counts as a failed bootstrap.
    assert_eq!(progress.seeds.failed, 1);
    progress.failed(&bootstrap::Error::Route, order.clone());
    assert_eq!(progress.seeds.failed, 1);
    progress.failed(&bootstrap::Error::NoSources, order.clone());
    progress.failed(&bootstrap::Error::InvalidManifest, order.clone());
    assert_eq!(progress.seeds.failed, 3);
    assert_eq!(progress.blocked, Some(Reason::InvalidSources));
    progress.imported(
        4,
        bootstrap::Report::default(),
        &[(SourceId(55), bootstrap::Failure::Empty)],
        false,
        order.clone(),
    );
    assert_eq!(progress.issues[0].position, 1);
    progress.imported(4, bootstrap::Report::default(), &[], false, order);
    assert!(progress.issues.is_empty());
    assert_eq!(progress.seeds.source_failures, 2);
}

/// Logical message and router record lengths. These include stream
/// control, encryption and headers within the message. They do not measure
/// torrent payload, transport padding, retransmissions or socket bytes.
#[derive(Clone, Copy, Default, Debug)]
pub struct MessageBytes {
    pub queued: u64,
    pub received: u64,
    /// Known rejections before or after queueing. This can overlap
    /// received or queued bytes and must not be subtracted from either.
    pub discarded: u64,
}

#[derive(Default)]
pub(crate) struct Totals {
    queued: AtomicU64,
    received: AtomicU64,
    discarded: AtomicU64,
}
impl Totals {
    pub(crate) fn queued(&self, n: usize) {
        self.queued.fetch_add(n as u64, Relaxed);
    }
    pub(crate) fn received(&self, n: usize) {
        self.received.fetch_add(n as u64, Relaxed);
    }
    pub(crate) fn discarded(&self, n: usize) {
        self.discarded.fetch_add(n as u64, Relaxed);
    }
    pub(crate) fn read(&self) -> MessageBytes {
        MessageBytes {
            queued: self.queued.load(Relaxed),
            received: self.received.load(Relaxed),
            discarded: self.discarded.load(Relaxed),
        }
    }
}

/// One step of a lease set lookup or publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LeaseEvent {
    QuerySent,
    Found,
    NotFound,
    Invalid,
    Unsupported,
    TimedOut,
    LookupFailed,
    PublishSent,
    PublishConfirmed,
    PublishUnconfirmed,
    Verified,
    CachedMiss,
}

/// One step in the life of a stream, counted without its peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StreamEvent {
    Opened,
    Answered,
    IncomingAccepted,
    IncomingRefused,
    SynResent,
    OpenTimedOut,
    ResetSent,
    ResetReceived,
    ClosedAtZero,
    AbandonedBeforeSyn,
    AbandonedAfterSyn,
    AckRequested,
    TimeoutUndone,
    StandaloneAck,
}

/// Upper bounds, in seconds, of the buckets of
/// [`StreamEvents::first_answer`]; its last bucket has no bound.
pub const FIRST_ANSWER_BOUNDS: [f64; 7] = [0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0];

/// What became of the streams of this generation's addresses.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct StreamEvents {
    /// Streams we opened whose first SYN went out.
    pub opened: u64,
    /// Streams we opened that the peer answered.
    pub answered: u64,
    /// Streams a peer opened that were queued for the listener.
    pub incoming_accepted: u64,
    /// Streams a peer opened that were reset at once.
    pub incoming_refused: u64,
    /// Repeats of our SYN before the peer answered.
    pub syn_resends: u64,
    /// Streams we opened whose SYN ran out of repeats.
    pub open_timeouts: u64,
    pub resets_sent: u64,
    pub resets_received: u64,
    /// Streams we opened that the peer answered with a CLOSE numbered 0.
    pub closes_at_zero: u64,
    /// Opens given up by their caller before the peer answered, before or
    /// after our SYN went out.
    pub abandoned_before_syn: u64,
    pub abandoned_after_syn: u64,
    /// Data packets that asked the peer to acknowledge at once.
    pub ack_requests: u64,
    /// Retransmission timeouts the next ACK showed to be early, whose
    /// window was restored.
    pub timeouts_undone: u64,
    /// Packets that carried only an acknowledgement.
    pub standalone_acks: u64,
    /// Time from our first SYN to the peer's answer, counted per bucket
    /// of [`FIRST_ANSWER_BOUNDS`] and then above the last bound.
    pub first_answer: [u64; FIRST_ANSWER_BOUNDS.len() + 1],
    pub first_answer_ms: u64,
}

#[derive(Default)]
pub(crate) struct AddressBytes {
    pub(crate) streams: Totals,
    pub(crate) directory: Totals,
    pub(crate) unclassified: Unclassified,
    stream_resend_bytes: AtomicU64,
    drained_bytes: AtomicU64,
    // Paced packets held before sealing: the driver no longer offered
    // their path, so they spent no tag.
    held_unoffered: AtomicU64,
    // Indexed by `LeaseEvent`.
    lease_sets: [AtomicU64; 12],
    // Indexed by `VerifyMiss`.
    verify_failures: [AtomicU64; <crate::events::VerifyMiss as crate::events::Label>::VALUES.len()],
    // Indexed by `StreamEvent`.
    stream_events: [AtomicU64; 14],
    first_answer: [AtomicU64; FIRST_ANSWER_BOUNDS.len() + 1],
    first_answer_ms: AtomicU64,
}
impl AddressBytes {
    pub(crate) fn stream(&self, event: StreamEvent) {
        self.stream_events[event as usize].fetch_add(1, Relaxed);
    }
    pub(crate) fn answered_after(&self, wait: std::time::Duration) {
        let seconds = wait.as_secs_f64();
        let bucket = FIRST_ANSWER_BOUNDS
            .iter()
            .position(|&bound| seconds <= bound)
            .unwrap_or(FIRST_ANSWER_BOUNDS.len());
        self.first_answer[bucket].fetch_add(1, Relaxed);
        self.first_answer_ms
            .fetch_add(wait.as_millis() as u64, Relaxed);
    }
    pub(crate) fn stream_events(&self) -> StreamEvents {
        let at = |event: StreamEvent| self.stream_events[event as usize].load(Relaxed);
        StreamEvents {
            opened: at(StreamEvent::Opened),
            answered: at(StreamEvent::Answered),
            incoming_accepted: at(StreamEvent::IncomingAccepted),
            incoming_refused: at(StreamEvent::IncomingRefused),
            syn_resends: at(StreamEvent::SynResent),
            open_timeouts: at(StreamEvent::OpenTimedOut),
            resets_sent: at(StreamEvent::ResetSent),
            resets_received: at(StreamEvent::ResetReceived),
            closes_at_zero: at(StreamEvent::ClosedAtZero),
            abandoned_before_syn: at(StreamEvent::AbandonedBeforeSyn),
            abandoned_after_syn: at(StreamEvent::AbandonedAfterSyn),
            ack_requests: at(StreamEvent::AckRequested),
            timeouts_undone: at(StreamEvent::TimeoutUndone),
            standalone_acks: at(StreamEvent::StandaloneAck),
            first_answer: std::array::from_fn(|i| self.first_answer[i].load(Relaxed)),
            first_answer_ms: self.first_answer_ms.load(Relaxed),
        }
    }
    pub(crate) fn lease(&self, event: LeaseEvent, n: usize) {
        self.lease_sets[event as usize].fetch_add(n as u64, Relaxed);
    }
    pub(crate) fn verify_failed(&self, cause: crate::events::VerifyMiss) {
        use crate::events::Label;
        self.verify_failures[cause.id()].fetch_add(1, Relaxed);
    }
    pub(crate) fn lease_sets(&self) -> LeaseSets {
        use crate::events::{Label, VerifyMiss};
        let at = |event: LeaseEvent| self.lease_sets[event as usize].load(Relaxed);
        let missed = |cause: VerifyMiss| self.verify_failures[cause.id()].load(Relaxed);
        LeaseSets {
            queries_sent: at(LeaseEvent::QuerySent),
            found: at(LeaseEvent::Found),
            not_found: at(LeaseEvent::NotFound),
            invalid: at(LeaseEvent::Invalid),
            unsupported: at(LeaseEvent::Unsupported),
            timed_out: at(LeaseEvent::TimedOut),
            lookups_failed: at(LeaseEvent::LookupFailed),
            cached_misses: at(LeaseEvent::CachedMiss),
            publishes_sent: at(LeaseEvent::PublishSent),
            publishes_confirmed: at(LeaseEvent::PublishConfirmed),
            publishes_unconfirmed: at(LeaseEvent::PublishUnconfirmed),
            verified: at(LeaseEvent::Verified),
            verify_failed: VerifyFailures {
                not_found: missed(VerifyMiss::NotFound),
                unanswered: missed(VerifyMiss::Unanswered),
                different: missed(VerifyMiss::Different),
            },
        }
    }
    /// A paced packet held before sealing because its path is no longer
    /// offered.
    pub(crate) fn held_unoffered(&self) {
        self.held_unoffered.fetch_add(1, Relaxed);
    }
    #[cfg(test)]
    pub(crate) fn held_unoffered_count(&self) -> u64 {
        self.held_unoffered.load(Relaxed)
    }
    pub(crate) fn stream_resend(&self, bytes: usize) {
        self.stream_resend_bytes.fetch_add(bytes as u64, Relaxed);
    }
    /// A message that arrived on an inbound tunnel kept only to drain.
    pub(crate) fn drained(&self, bytes: usize) {
        self.drained_bytes.fetch_add(bytes as u64, Relaxed);
    }
    pub(crate) fn drained_bytes(&self) -> u64 {
        self.drained_bytes.load(Relaxed)
    }
    pub(crate) fn stream_resend_bytes(&self) -> u64 {
        self.stream_resend_bytes.load(Relaxed)
    }
}
