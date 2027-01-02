// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Adopting already-downloaded files from an existing directory for an NZB job.
//
// When a job is submitted with an `existing_dir`, the activation worker scans
// that directory off the async runtime (confirming the canonicalized path still
// resolves to itself and recording regular files only). Check files found on
// disk are never trusted as a reference for the job. Instead, before any other
// payload articles are fetched:
//
//   1. If the NZB carries a PAR2 or PAR3 index, fetch those index files first
//      over NNTP and adopt a disk file only when its exact length and full hash
//      (MD5 for PAR2, BLAKE3 fingerprint for PAR3) match the NZB's index.
//   2. Otherwise, if the NZB carries an `.sfv`, fetch it over NNTP and adopt a
//      disk file only when its CRC32 matches the NZB's `.sfv`.
//   3. Otherwise, fetch each matched file's last article and one other at
//      random over NNTP, decode them, and compare the decoded bytes against the
//      file on disk at each article's stated offset (and exact end for the last
//      article). Sampled articles are used only for this comparison and never
//      enter assembly or the graph.
//
// All other articles are held until verification finishes. Verified files are
// streamed read-only from disk into `Pipeline::graph_article_decoded` through a
// bounded channel; files that fail verification are fetched whole over NNTP.
//
// Each file comes wholly from disk or wholly from NNTP: whenever any adopted
// article of a file must be fetched again (read failure, refuted placement,
// recovery read-back), every article of that file the graph holds is sent back
// via `GraphJob::send_back` and the whole file is queued for NNTP. The files
// whose articles in hand are disk slices ride the job's checkpoint, so a
// restore after a pause, an eviction, a full-disk hold, a shutdown or a crash
// fetches again, whole, every one of them that is not whole.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;

use bytes::Bytes;
use par2_rs::packet::{HEADER_SIZE, MAGIC, PacketHeader, PacketType};
use par2_rs::{FileHashState, Packet as Par2Packet, Par2FileSet, parse_packet};
use par3_rs::Fingerprint;
use par3_rs::hash::FingerprintHasher;
use par3_rs::layout::BlockLayout;
use par3_rs::runtime::ExecutionOptions;
use par3_rs::{Par3Set, ScanLimits};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use weaver_graph::VolumeIndex;

use super::graph::metadata::RecoveryFormat;
use super::{DecodeResult, DecodedChunk, Pipeline};
use crate::jobs::model::JobArticles;
use weaver_server_base::jobs::ids::{JobId, NzbFileId, SegmentId};
use weaver_server_disk::store::{Disk, DiskError, DiskFile, Location, OpenMode};

// Bound directory scanning and check-file buffering so a hostile or huge
// directory or check file cannot exhaust memory or stall activation.
const MAX_SCAN_ENTRIES: usize = 50_000;
const MAX_CHECK_FILE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_SFV_FILE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_PAR2_METADATA_BODY: u64 = 16 * 1024 * 1024;
const MAX_PAR3_SETS: usize = 64;
const HASH_BUFFER_BYTES: usize = 64 * 1024;
const PAR2_PREFIX_BYTES: usize = 16 * 1024;
// The largest slice a file is streamed in: one per NZB article, so a file
// whose length over its article count passes this is fetched instead.
pub(crate) const MAX_ADOPTED_SLICE_BYTES: u64 = 8 * 1024 * 1024;

// Deterministic gate for pausing the adopted reader between chunks in tests.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
#[derive(Default)]
pub struct AdoptionGate {
    state: std::sync::Mutex<(bool, bool)>,
    changed: std::sync::Condvar,
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
impl AdoptionGate {
    pub fn pass(&self) {
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        self.changed.notify_all();
        while !state.1 {
            state = self.changed.wait(state).unwrap();
        }
    }

    pub fn open(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }

    pub async fn reached(self: &Arc<Self>) {
        let gate = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let mut state = gate.state.lock().unwrap();
            while !state.0 {
                state = gate.changed.wait(state).unwrap();
            }
        })
        .await
        .unwrap();
    }
}

// A test callback given a file's index and its path on disk.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub type AdoptionFileHook = Arc<dyn Fn(u32, &Location) + Send + Sync>;

// Deterministic test hook for observing adopted disk reads and gating the
// reader between chunks without sleeps.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
#[derive(Clone, Default)]
pub struct AdoptionTestHook {
    pub chunks_read: Arc<std::sync::atomic::AtomicUsize>,
    pub pause_after_chunk: Option<(usize, Arc<AdoptionGate>)>,
    pub fail_after_chunk: Option<(u32, usize)>,
    // Runs on the reader's thread with the file's index and path once its
    // last slice is read and before that slice is checked and sent.
    pub before_last_slice: Option<AdoptionFileHook>,
}

// Regular files found in `existing_dir` during activation.
#[derive(Debug, Clone)]
pub(crate) struct DiskEntry {
    pub(crate) path: Location,
    pub(crate) name: String,
    pub(crate) len: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct DiskInventory {
    pub(crate) dir: Location,
    pub(crate) entries: Vec<DiskEntry>,
    exact: HashMap<String, usize>,
    lower: HashMap<String, Option<usize>>,
}

impl DiskInventory {
    pub(crate) fn from_entries(dir: Location, entries: Vec<DiskEntry>) -> Self {
        let mut exact = HashMap::with_capacity(entries.len());
        let mut lower: HashMap<String, Option<usize>> = HashMap::with_capacity(entries.len());
        for (idx, entry) in entries.iter().enumerate() {
            exact.insert(entry.name.clone(), idx);
            let key = entry.name.to_ascii_lowercase();
            lower
                .entry(key)
                .and_modify(|slot| *slot = None)
                .or_insert(Some(idx));
        }
        Self {
            dir,
            entries,
            exact,
            lower,
        }
    }

    // Match exact filename first, falling back to a case-insensitive match
    // only when it is unambiguous.
    pub(crate) fn find_by_name(&self, name: &str) -> Option<&DiskEntry> {
        self.entries.get(self.index_by_name(name)?)
    }

    // Where in `entries` the file `find_by_name` finds is.
    fn index_by_name(&self, name: &str) -> Option<usize> {
        if let Some(&idx) = self.exact.get(name) {
            return Some(idx);
        }
        let key = name.to_ascii_lowercase();
        self.lower.get(&key).copied().flatten()
    }
}

// A verified file on disk in `existing_dir` that will be streamed into the
// job's graph instead of fetched over NNTP.
#[derive(Debug, Clone)]
pub(crate) struct AdoptedFile {
    pub(crate) file_index: u32,
    pub(crate) path: Location,
    pub(crate) filename: String,
    pub(crate) length: u64,
    // When the verified file was last modified, as its open handle said
    // before and after it was hashed; with `length`, what the reader checks
    // its own handle against.
    pub(crate) modified: SystemTime,
    pub(crate) ordinals: Vec<u32>,
}

pub(crate) struct AdoptedChunk {
    pub(crate) job_id: JobId,
    pub(crate) activation: u64,
    pub(crate) segment_id: SegmentId,
    pub(crate) offset: u64,
    pub(crate) data: DecodedChunk,
    pub(crate) declared_end: u64,
    pub(crate) segment: weaver_yenc::Segment,
    pub(crate) filename: String,
}

pub(crate) enum AdoptedMessage {
    VerifyDone {
        job_id: JobId,
        activation: u64,
        adopted: Vec<AdoptedFile>,
    },
    Chunk(AdoptedChunk),
    ReadFailed {
        job_id: JobId,
        activation: u64,
        file_index: u32,
        fault: AdoptedReadFault,
    },
    Finished {
        job_id: JobId,
        activation: u64,
    },
}

// Why an existing file was not streamed whole.
#[derive(Debug, thiserror::Error)]
pub(crate) enum AdoptedReadFault {
    #[error("existing file changed after it was verified")]
    ChangedSinceVerified,
    #[error("existing file changed while it was streamed")]
    ChangedWhileStreamed,
    #[error("{0}")]
    Disk(#[from] DiskError),
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    #[error("injected adoption read failure")]
    Injected,
}

// Why an existing file was not hashed whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum HashedFileFault {
    #[error("existing file was truncated while hashing")]
    Truncated,
    #[error("existing file grew past expected length while hashing")]
    Grew,
}

// Accumulated chunks of a check file (PAR2/PAR3 index or `.sfv`) fetched over
// NNTP before disk verification runs. A clone shares the chunks' bytes.
#[derive(Clone)]
struct CheckFileBuffer {
    format: CheckFileFormat,
    chunks: BTreeMap<u64, Bytes>,
    total_bytes: u64,
    failed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CheckFileFormat {
    Par2,
    Par3,
    Sfv,
}

impl CheckFileBuffer {
    fn new(format: CheckFileFormat) -> Self {
        Self {
            format,
            chunks: BTreeMap::new(),
            total_bytes: 0,
            failed: false,
        }
    }

    fn max_bytes(&self) -> u64 {
        match self.format {
            CheckFileFormat::Par2 | CheckFileFormat::Par3 => MAX_CHECK_FILE_BYTES,
            CheckFileFormat::Sfv => MAX_SFV_FILE_BYTES,
        }
    }

    fn push(&mut self, offset: u64, bytes: Bytes) {
        if self.failed {
            return;
        }
        let end = offset.saturating_add(bytes.len() as u64);
        if end > self.max_bytes()
            || self.total_bytes.saturating_add(bytes.len() as u64) > self.max_bytes()
        {
            self.failed = true;
            self.chunks.clear();
            return;
        }
        self.total_bytes = self.total_bytes.saturating_add(bytes.len() as u64);
        self.chunks.insert(offset, bytes);
    }

    fn assemble(&self) -> Option<Vec<u8>> {
        if self.failed || self.chunks.is_empty() {
            return None;
        }
        let end = self
            .chunks
            .iter()
            .map(|(&off, bytes)| off.saturating_add(bytes.len() as u64))
            .max()?;
        if end == 0 || end > self.max_bytes() {
            return None;
        }
        let mut out = vec![0u8; end as usize];
        let mut covered = 0u64;
        for (&off, bytes) in &self.chunks {
            if off > covered {
                // Gap in check file: incomplete.
                return None;
            }
            let start = off as usize;
            let stop = start + bytes.len();
            out[start..stop].copy_from_slice(bytes);
            covered = covered.max(stop as u64);
        }
        Some(out)
    }
}

#[derive(Debug, Clone)]
struct SampledArticle {
    offset: u64,
    bytes: Bytes,
    is_last: bool,
}

struct SampleCandidate {
    file_index: u32,
    filename: String,
    disk_path: Location,
    disk_len: u64,
    ordinals: Vec<u32>,
    required: usize,
    samples: Vec<SampledArticle>,
    failed: bool,
}

enum PendingMode {
    ParIndex {
        files: HashMap<u32, CheckFileBuffer>,
    },
    Sfv {
        files: HashMap<u32, CheckFileBuffer>,
    },
    ArticleSample {
        // Maps each sampled SegmentId to (candidate_index, is_last).
        sample_targets: HashMap<SegmentId, (usize, bool)>,
        candidates: Vec<SampleCandidate>,
    },
}

// Per-job state while waiting for the NZB's check files or sampled articles to
// finish downloading and for the blocking disk verification task to complete.
pub(crate) struct AdoptionPending {
    activation: u64,
    cancel: Arc<AtomicBool>,
    inventory: DiskInventory,
    // Segments still awaited over NNTP before verification starts.
    waiting_segments: HashSet<SegmentId>,
    // All segments withheld from NNTP until verification completes.
    held_segments: Vec<SegmentId>,
    // Sampled segments (ArticleSample mode) that were never delivered to the
    // graph and must be queued for NNTP if their file fails verification.
    sampled_segments: Vec<SegmentId>,
    mode: PendingMode,
    verifying: bool,
}

// Per-job state while adopted files are streaming. Which files' articles in
// hand are disk slices is `Pipeline::adopted_files`, read with the graph.
pub(crate) struct AdoptedReaderState {
    activation: u64,
    cancel: Arc<AtomicBool>,
    streaming: bool,
    // Files verified for this reader whose articles are held from NNTP until
    // they stream or are reverted, whether or not a slice has arrived.
    adopted_files: HashSet<u32>,
    // Files already reverted to NNTP so any late in-flight chunks are dropped.
    reverted_files: HashSet<u32>,
}

enum VerifyInput {
    ParIndex {
        par2_buffers: Vec<Vec<u8>>,
        par3_buffers: Vec<Vec<u8>>,
        skip_file_indices: HashSet<u32>,
    },
    Sfv {
        sfv_buffers: Vec<Vec<u8>>,
        skip_file_indices: HashSet<u32>,
    },
    ArticleSample {
        candidates: Vec<SampleVerifyCandidate>,
    },
}

// What a verification starts from, as the pipeline hands it over: the check
// files still in the chunks they were fetched in. Putting each together is a
// copy of up to `MAX_CHECK_FILE_BYTES`, so it is done by `assemble`, on the
// blocking thread that verifies.
enum GatheredInput {
    ParIndex {
        files: Vec<CheckFileBuffer>,
        skip_file_indices: HashSet<u32>,
    },
    Sfv {
        files: Vec<CheckFileBuffer>,
        skip_file_indices: HashSet<u32>,
    },
    ArticleSample {
        candidates: Vec<SampleVerifyCandidate>,
    },
}

impl GatheredInput {
    fn assemble(self) -> VerifyInput {
        match self {
            Self::ParIndex {
                files,
                skip_file_indices,
            } => {
                let mut par2_buffers = Vec::new();
                let mut par3_buffers = Vec::new();
                for buf in &files {
                    if let Some(bytes) = buf.assemble() {
                        match buf.format {
                            CheckFileFormat::Par2 => par2_buffers.push(bytes),
                            CheckFileFormat::Par3 => par3_buffers.push(bytes),
                            CheckFileFormat::Sfv => {}
                        }
                    }
                }
                VerifyInput::ParIndex {
                    par2_buffers,
                    par3_buffers,
                    skip_file_indices,
                }
            }
            Self::Sfv {
                files,
                skip_file_indices,
            } => VerifyInput::Sfv {
                sfv_buffers: files.iter().filter_map(CheckFileBuffer::assemble).collect(),
                skip_file_indices,
            },
            Self::ArticleSample { candidates } => VerifyInput::ArticleSample { candidates },
        }
    }
}

struct SampleVerifyCandidate {
    file_index: u32,
    filename: String,
    disk_path: Location,
    disk_len: u64,
    ordinals: Vec<u32>,
    samples: Vec<SampledArticle>,
}

// Verify `dir` still resolves to itself (no symlink swap or deletion) and list
// regular files directly inside it. Runs on a blocking thread.
pub(crate) fn scan_disk_inventory(dir: &Location) -> Option<DiskInventory> {
    if !dir_resolves_to_itself(dir) {
        return None;
    }
    let entries = match Disk::local().list_blocking(dir) {
        Ok(entries) => entries,
        Err(error) => {
            warn!(dir = %dir, %error, "could not read existing directory for NZB adoption");
            return None;
        }
    };

    let mut files = Vec::new();
    for (count, entry) in entries.enumerate() {
        if count >= MAX_SCAN_ENTRIES {
            warn!(dir = %dir, limit = MAX_SCAN_ENTRIES, "existing directory exceeded scan entry limit");
            break;
        }
        let Ok(entry) = entry else {
            continue;
        };
        let Ok(look) = entry.stat_blocking() else {
            continue;
        };
        if !look.is_plain_file() {
            continue;
        }
        let Some(name) = entry.name().to_str().map(str::to_owned) else {
            continue;
        };
        files.push(DiskEntry {
            path: entry.at().into_owned(),
            name,
            len: look.len,
        });
    }

    if files.is_empty() {
        return None;
    }
    Some(DiskInventory::from_entries(dir.clone(), files))
}

fn dir_resolves_to_itself(dir: &Location) -> bool {
    let Ok(resolved) = Disk::local().canonicalize_blocking(dir) else {
        warn!(dir = %dir, "existing directory no longer exists or cannot be resolved");
        return false;
    };
    if resolved != *dir {
        warn!(
            dir = %dir,
            resolved = %resolved,
            "refusing existing directory: folder no longer resolves to stored path"
        );
        return false;
    }
    if !Disk::local()
        .stat_blocking(&resolved)
        .is_ok_and(|look| look.is_folder())
    {
        warn!(dir = %dir, "refusing existing directory: path is not a directory");
        return false;
    }
    true
}

fn is_safe_filename(name: &str) -> bool {
    !name.is_empty()
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains('\0')
        && name != "."
        && name != ".."
}

fn is_sfv_filename(name: &str) -> bool {
    name.to_ascii_lowercase().ends_with(".sfv")
}

fn last_component(path: &str) -> &str {
    path.rsplit(['/', '\\']).next().unwrap_or(path)
}

// Pick a random index in `0..upper` using OS randomness.
fn random_index(upper: usize) -> usize {
    if upper <= 1 {
        return 0;
    }
    let mut buf = [0u8; 8];
    if getrandom::fill(&mut buf).is_err() {
        return 0;
    }
    (u64::from_le_bytes(buf) as usize) % upper
}

// Lookup map that prefers exact filename matches and falls back to an
// unambiguous case-insensitive match.
struct NameLookup<V> {
    exact: HashMap<String, V>,
    lower: HashMap<String, Option<V>>,
}

impl<V: Clone> NameLookup<V> {
    fn new() -> Self {
        Self {
            exact: HashMap::new(),
            lower: HashMap::new(),
        }
    }

    fn insert(&mut self, name: &str, value: V) {
        self.exact.insert(name.to_owned(), value.clone());
        let key = name.to_ascii_lowercase();
        self.lower
            .entry(key)
            .and_modify(|slot| *slot = None)
            .or_insert(Some(value));
    }

    fn get(&self, name: &str) -> Option<&V> {
        if let Some(val) = self.exact.get(name) {
            return Some(val);
        }
        let key = name.to_ascii_lowercase();
        self.lower.get(&key).and_then(Option::as_ref)
    }
}

#[derive(Clone, Copy)]
struct Par2Expectation {
    length: u64,
    hash_16k: [u8; 16],
    hash_full: [u8; 16],
}

#[derive(Clone, Copy)]
struct Par3Expectation {
    length: u64,
    fingerprint: Fingerprint,
}

fn parse_par2_expectations(buffers: &[Vec<u8>]) -> NameLookup<Par2Expectation> {
    let mut packets: Vec<Par2Packet> = Vec::new();
    for buf in buffers {
        collect_par2_metadata_packets(buf, &mut packets);
    }
    let mut lookup = NameLookup::new();
    if packets.is_empty() {
        return lookup;
    }
    let Ok(set) = Par2FileSet::from_packets(packets) else {
        return lookup;
    };
    for desc in set.files.values() {
        let base = last_component(&desc.filename);
        if is_safe_filename(base) {
            lookup.insert(
                base,
                Par2Expectation {
                    length: desc.length,
                    hash_16k: desc.hash_16k,
                    hash_full: desc.hash_full,
                },
            );
        }
    }
    lookup
}

fn parse_par3_expectations(buffers: &[Vec<u8>]) -> NameLookup<Par3Expectation> {
    let mut packets = Vec::new();
    let limits = ScanLimits::default();
    for buf in buffers {
        if let Ok(found) = par3_rs::scan_packets_with_limits(buf, &limits) {
            packets.extend(found.into_iter().map(|(_, packet)| packet));
        }
    }
    let mut lookup = NameLookup::new();
    if packets.is_empty() {
        return lookup;
    }
    let Ok(sets) = Par3Set::from_packets(packets) else {
        return lookup;
    };
    if sets.len() > MAX_PAR3_SETS {
        return lookup;
    }
    let options = ExecutionOptions::default();
    for set in &sets {
        let Ok(layout) = BlockLayout::new(set, &options) else {
            continue;
        };
        for file in layout.files() {
            let base = last_component(&file.path);
            if is_safe_filename(base) {
                lookup.insert(
                    base,
                    Par3Expectation {
                        length: file.len,
                        fingerprint: file.fingerprint,
                    },
                );
            }
        }
    }
    lookup
}

fn parse_sfv_expectations(buffers: &[Vec<u8>]) -> NameLookup<u32> {
    let mut exact: HashMap<String, u32> = HashMap::new();
    let mut exact_conflict: HashSet<String> = HashSet::new();
    let mut lower: HashMap<String, u32> = HashMap::new();
    let mut lower_conflict: BTreeSet<String> = BTreeSet::new();

    for buf in buffers {
        let text = String::from_utf8_lossy(buf);
        let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
        for raw_line in text.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with(';') {
                continue;
            }
            let Some((name, checksum)) = line.rsplit_once(char::is_whitespace) else {
                continue;
            };
            let name = name.trim_end();
            if name.is_empty()
                || checksum.is_empty()
                || checksum.len() > 8
                || !checksum.bytes().all(|byte| byte.is_ascii_hexdigit())
            {
                continue;
            }
            let Ok(crc32) = u32::from_str_radix(checksum, 16) else {
                continue;
            };
            let base = last_component(name);
            if !is_safe_filename(base) {
                continue;
            }
            if !exact_conflict.contains(base) {
                match exact.get(base) {
                    Some(&existing) if existing != crc32 => {
                        exact.remove(base);
                        exact_conflict.insert(base.to_owned());
                    }
                    Some(_) => {}
                    None => {
                        exact.insert(base.to_owned(), crc32);
                    }
                }
            }
            let key = base.to_ascii_lowercase();
            if !lower_conflict.contains(&key) {
                match lower.get(&key) {
                    Some(&existing) if existing != crc32 => {
                        lower.remove(&key);
                        lower_conflict.insert(key);
                    }
                    Some(_) => {}
                    None => {
                        lower.insert(key, crc32);
                    }
                }
            }
        }
    }

    NameLookup {
        exact,
        lower: lower.into_iter().map(|(k, v)| (k, Some(v))).collect(),
    }
}

// Scan a `.par2` buffer for valid metadata packets (skipping recovery slice
// payloads so we don't allocate megabytes of recovery data).
fn collect_par2_metadata_packets(bytes: &[u8], out: &mut Vec<Par2Packet>) {
    let mut pos = 0usize;
    while pos + HEADER_SIZE <= bytes.len() {
        if &bytes[pos..pos + 8] != MAGIC {
            if let Some(next) = bytes[pos + 1..].windows(8).position(|w| w == MAGIC) {
                pos += 1 + next;
                continue;
            }
            break;
        }
        let Ok(header) = PacketHeader::parse(&bytes[pos..], pos as u64) else {
            pos += 1;
            continue;
        };
        let pkt_len = usize::try_from(header.length).unwrap_or(usize::MAX);
        if pkt_len < HEADER_SIZE || pos.saturating_add(pkt_len) > bytes.len() {
            pos += 1;
            continue;
        }
        if header.packet_type == PacketType::RecoverySlice
            || header.body_length() > MAX_PAR2_METADATA_BODY
        {
            pos += pkt_len;
            continue;
        }
        match parse_packet(&bytes[pos..pos + pkt_len], pos as u64) {
            Ok((packet, _)) => {
                out.push(packet);
                pos += pkt_len;
            }
            Err(_) => {
                pos += 1;
            }
        }
    }
}

fn is_unchanged_regular_file(path: &Location, expected_len: u64) -> bool {
    Disk::local()
        .stat_entry_blocking(path)
        .is_ok_and(|look| look.is_plain_file() && look.len == expected_len)
}

// Whether a file of `length` bytes streams as one slice per article within
// `MAX_ADOPTED_SLICE_BYTES`. Decided before anything of the file is read.
fn slice_fits(length: u64, articles: usize) -> bool {
    articles > 0 && length.div_ceil(articles as u64) <= MAX_ADOPTED_SLICE_BYTES
}

// Length and modification time of an open regular file, from its handle.
fn handle_stamp(file: &DiskFile) -> Option<(u64, SystemTime)> {
    let look = file.stat().ok()?;
    if !look.is_plain_file() {
        return None;
    }
    Some((look.len, look.modified?))
}

// Open a candidate once and run `check` on that handle. The candidate is
// verified when it is a regular file of `expected_len`, `check` passes, and
// the handle's length and modification time after the check are those
// before it; then its modification time is returned, for the reader.
fn verify_on_one_handle(
    path: &Location,
    expected_len: u64,
    check: impl FnOnce(&DiskFile) -> bool,
) -> Option<SystemTime> {
    if !is_unchanged_regular_file(path, expected_len) {
        return None;
    }
    let file = Disk::local().open_blocking(path, OpenMode::Read).ok()?;
    let before = handle_stamp(&file)?;
    if before.0 != expected_len || !check(&file) {
        return None;
    }
    (handle_stamp(&file)? == before).then_some(before.1)
}

// Feed exactly `expected_len` bytes of `file` from its start to
// `update`, failing when it ends early or holds more.
fn read_whole(
    file: &DiskFile,
    expected_len: u64,
    mut update: impl FnMut(&[u8]),
) -> std::io::Result<()> {
    let mut buf = vec![0u8; HASH_BUFFER_BYTES];
    let mut remaining = expected_len;
    while remaining > 0 {
        let want = usize::try_from(remaining)
            .unwrap_or(usize::MAX)
            .min(buf.len());
        let read = file.read_at(expected_len - remaining, &mut buf[..want])?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                HashedFileFault::Truncated,
            ));
        }
        update(&buf[..read]);
        remaining -= read as u64;
    }
    if file.read_at(expected_len, &mut buf[..1])? != 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            HashedFileFault::Grew,
        ));
    }
    Ok(())
}

fn hash_md5_16k(file: &DiskFile, expected_len: u64) -> std::io::Result<[u8; 16]> {
    let want = usize::try_from(expected_len)
        .unwrap_or(usize::MAX)
        .min(PAR2_PREFIX_BYTES);
    let mut buf = vec![0u8; want];
    file.read_exact_at(0, &mut buf)?;
    Ok(par2_rs::checksum::md5(&buf))
}

// The 16 KiB hash of a file by path: a prefilter among same-length
// candidates only, never what verifies one.
fn hash_path_md5_16k(path: &Location, expected_len: u64) -> std::io::Result<[u8; 16]> {
    hash_md5_16k(
        &Disk::local().open_blocking(path, OpenMode::Read)?,
        expected_len,
    )
}

fn hash_md5(file: &DiskFile, expected_len: u64) -> std::io::Result<[u8; 16]> {
    let mut hasher = FileHashState::new();
    read_whole(file, expected_len, |bytes| hasher.update(bytes))?;
    Ok(hasher.finalize())
}

// A PAR2 file description's hashes, both read on the one handle.
fn par2_hashes_match(file: &DiskFile, exp: &Par2Expectation) -> bool {
    hash_md5_16k(file, exp.length).is_ok_and(|h| h == exp.hash_16k)
        && hash_md5(file, exp.length).is_ok_and(|h| h == exp.hash_full)
}

// The PAR2 hashes of the files on disk, for matching a file whose name the
// folder does not have. A file's first 16 KiB is hashed at most once, and
// only a file whose 16 KiB hash was asked for is read whole, once, and kept
// with the modification time its handle had before and after the read,
// which the reader checks its own handle against. One that could not be
// read whole and unchanged matches nothing.
#[derive(Default)]
struct DiskPar2Hashes {
    full: HashMap<usize, Option<([u8; 16], SystemTime)>>,
    by_length: HashMap<u64, LengthPar2Hashes>,
}

// The entries of one length, in their order: how many have their 16 KiB
// hash taken, those of each 16 KiB hash with how many of them were read
// whole, and the first entry found for each pair of hashes.
#[derive(Default)]
struct LengthPar2Hashes {
    next: usize,
    by_prefix: HashMap<[u8; 16], PrefixPar2Hashes>,
    first: HashMap<([u8; 16], [u8; 16]), usize>,
}

#[derive(Default)]
struct PrefixPar2Hashes {
    entries: Vec<usize>,
    read: usize,
}

impl DiskPar2Hashes {
    fn full_of(&mut self, inventory: &DiskInventory, idx: usize) -> Option<([u8; 16], SystemTime)> {
        *self.full.entry(idx).or_insert_with(|| {
            let entry = &inventory.entries[idx];
            let mut hash = None;
            let modified = verify_on_one_handle(&entry.path, entry.len, |file| {
                hash = hash_md5(file, entry.len).ok();
                hash.is_some()
            })?;
            Some((hash?, modified))
        })
    }

    // The first of `same_length`, the entries of the wanted length in their
    // order, with both of the wanted hashes, and when it was modified. None
    // when there is none, or `cancel` was set on the way.
    fn first_of_length(
        &mut self,
        inventory: &DiskInventory,
        same_length: &[usize],
        wanted: &Par2Expectation,
        cancel: &AtomicBool,
    ) -> Option<(usize, SystemTime)> {
        let pair = (wanted.hash_16k, wanted.hash_full);
        loop {
            let seen = self.by_length.entry(wanted.length).or_default();
            if let Some(&idx) = seen.first.get(&pair) {
                let (_, modified) = self.full.get(&idx).copied().flatten()?;
                return Some((idx, modified));
            }
            if cancel.load(Ordering::Acquire) {
                return None;
            }
            // An entry with the 16 KiB hash not read whole yet comes before
            // any whose 16 KiB hash is not taken.
            let unread = seen.by_prefix.get_mut(&wanted.hash_16k).and_then(|found| {
                let idx = *found.entries.get(found.read)?;
                found.read += 1;
                Some(idx)
            });
            if let Some(idx) = unread {
                if let Some((full, _)) = self.full_of(inventory, idx) {
                    self.by_length
                        .entry(wanted.length)
                        .or_default()
                        .first
                        .entry((wanted.hash_16k, full))
                        .or_insert(idx);
                }
                continue;
            }
            let &idx = same_length.get(seen.next)?;
            seen.next += 1;
            let entry = &inventory.entries[idx];
            if is_unchanged_regular_file(&entry.path, entry.len)
                && let Ok(prefix) = hash_path_md5_16k(&entry.path, entry.len)
            {
                seen.by_prefix.entry(prefix).or_default().entries.push(idx);
            }
        }
    }
}

fn hash_par3_fingerprint(file: &DiskFile, expected_len: u64) -> std::io::Result<Fingerprint> {
    let mut hasher = FingerprintHasher::new();
    read_whole(file, expected_len, |bytes| hasher.update(bytes))?;
    Ok(hasher.finalize())
}

// The PAR3 fingerprints of the files on disk, each file read at most once
// however many of the NZB's files it is tried against. A file is hashed
// when a name or a length first points at it, and kept with the
// modification time its handle had before and after the read, which the
// reader checks its own handle against; one that could not be read whole
// and unchanged is kept as none.
#[derive(Default)]
struct DiskFingerprints {
    hashed: HashMap<usize, Option<(Fingerprint, SystemTime)>>,
    // By length: how far into the entries of that length the hashing has
    // come, and the first entry found for each fingerprint.
    by_length: HashMap<u64, LengthFingerprints>,
}

#[derive(Default)]
struct LengthFingerprints {
    next: usize,
    first: HashMap<Fingerprint, usize>,
}

impl DiskFingerprints {
    fn of(&mut self, inventory: &DiskInventory, idx: usize) -> Option<(Fingerprint, SystemTime)> {
        *self.hashed.entry(idx).or_insert_with(|| {
            let entry = &inventory.entries[idx];
            let mut fingerprint = None;
            let modified = verify_on_one_handle(&entry.path, entry.len, |file| {
                fingerprint = hash_par3_fingerprint(file, entry.len).ok();
                fingerprint.is_some()
            })?;
            Some((fingerprint?, modified))
        })
    }

    // The first of `same_length`, the entries of `length` in their order,
    // whose fingerprint is `wanted`, and when it was modified. None when
    // there is none, or `cancel` was set on the way.
    fn first_of_length(
        &mut self,
        inventory: &DiskInventory,
        length: u64,
        same_length: &[usize],
        wanted: &Fingerprint,
        cancel: &AtomicBool,
    ) -> Option<(usize, SystemTime)> {
        loop {
            let seen = self.by_length.entry(length).or_default();
            if let Some(&idx) = seen.first.get(wanted) {
                let (_, modified) = self.hashed.get(&idx).copied().flatten()?;
                return Some((idx, modified));
            }
            let &idx = same_length.get(seen.next)?;
            if cancel.load(Ordering::Acquire) {
                return None;
            }
            seen.next += 1;
            if let Some((fingerprint, _)) = self.of(inventory, idx) {
                self.by_length
                    .entry(length)
                    .or_default()
                    .first
                    .entry(fingerprint)
                    .or_insert(idx);
            }
        }
    }
}

fn hash_crc32(file: &DiskFile, expected_len: u64) -> std::io::Result<u32> {
    let mut hasher = crc_turbo::Digest::new(crc_turbo::CrcAlgorithm::Crc32IsoHdlc);
    read_whole(file, expected_len, |bytes| hasher.update(bytes))?;
    Ok(hasher.finalize() as u32)
}

// The file's modification time when every sampled article matches its bytes
// on disk, read on one handle that did not change meanwhile.
fn verify_samples_on_disk(candidate: &SampleVerifyCandidate) -> Option<SystemTime> {
    if candidate.disk_len == 0 || candidate.samples.is_empty() {
        return None;
    }
    verify_on_one_handle(&candidate.disk_path, candidate.disk_len, |file| {
        samples_match(file, candidate)
    })
}

fn samples_match(file: &DiskFile, candidate: &SampleVerifyCandidate) -> bool {
    for sample in &candidate.samples {
        let Some(end) = sample.offset.checked_add(sample.bytes.len() as u64) else {
            return false;
        };
        if end > candidate.disk_len {
            return false;
        }
        if sample.is_last && end != candidate.disk_len {
            return false;
        }
        let mut buf = vec![0u8; sample.bytes.len()];
        if file.read_exact_at(sample.offset, &mut buf).is_err() {
            return false;
        }
        if buf != sample.bytes.as_ref() {
            return false;
        }
    }
    true
}

fn verify_candidates_blocking(
    inventory: &DiskInventory,
    file_specs: &[(u32, String, Vec<u32>)],
    input: VerifyInput,
    cancel: &AtomicBool,
) -> Vec<AdoptedFile> {
    if cancel.load(Ordering::Acquire) || !dir_resolves_to_itself(&inventory.dir) {
        return Vec::new();
    }

    let mut adopted = Vec::new();
    match input {
        VerifyInput::ParIndex {
            par2_buffers,
            par3_buffers,
            skip_file_indices,
        } => {
            let par2 = parse_par2_expectations(&par2_buffers);
            let par3 = parse_par3_expectations(&par3_buffers);

            // Group disk entries by length for optional obfuscated-name lookup.
            let mut by_length: HashMap<u64, Vec<usize>> = HashMap::new();
            for (idx, entry) in inventory.entries.iter().enumerate() {
                if entry.len > 0 {
                    by_length.entry(entry.len).or_default().push(idx);
                }
            }
            let mut par2_hashes = DiskPar2Hashes::default();
            let mut fingerprints = DiskFingerprints::default();

            for (file_index, filename, ordinals) in file_specs {
                if cancel.load(Ordering::Acquire) {
                    return Vec::new();
                }
                if skip_file_indices.contains(file_index)
                    || ordinals.is_empty()
                    || !is_safe_filename(filename)
                {
                    continue;
                }

                if let Some(&exp) = par2.get(filename) {
                    if exp.length == 0 || !slice_fits(exp.length, ordinals.len()) {
                        continue;
                    }
                    let mut matched: Option<(Location, SystemTime)> = None;

                    // 1. Try matching by name first (exact, then unambiguous case-insensitive).
                    if let Some(entry) = inventory.find_by_name(filename)
                        && entry.len == exp.length
                        && let Some(modified) =
                            verify_on_one_handle(&entry.path, exp.length, |file| {
                                par2_hashes_match(file, &exp)
                            })
                    {
                        matched = Some((entry.path.clone(), modified));
                    }

                    // 2. Else the first file of that length with both hashes
                    //    (handles obfuscated names).
                    if matched.is_none()
                        && let Some(indices) = by_length.get(&exp.length)
                    {
                        let found = par2_hashes.first_of_length(inventory, indices, &exp, cancel);
                        if cancel.load(Ordering::Acquire) {
                            return Vec::new();
                        }
                        if let Some((idx, modified)) = found {
                            matched = Some((inventory.entries[idx].path.clone(), modified));
                        }
                    }

                    if let Some((path, modified)) = matched {
                        adopted.push(AdoptedFile {
                            file_index: *file_index,
                            path,
                            filename: filename.clone(),
                            length: exp.length,
                            modified,
                            ordinals: ordinals.clone(),
                        });
                    }
                    continue;
                }

                if let Some(&exp) = par3.get(filename) {
                    if exp.length == 0 || !slice_fits(exp.length, ordinals.len()) {
                        continue;
                    }
                    let mut matched: Option<(Location, SystemTime)> = None;

                    // 1. The file of that name, when its fingerprint is the one.
                    if let Some(idx) = inventory.index_by_name(filename)
                        && inventory.entries[idx].len == exp.length
                        && let Some((fingerprint, modified)) = fingerprints.of(inventory, idx)
                        && fingerprint == exp.fingerprint
                    {
                        matched = Some((inventory.entries[idx].path.clone(), modified));
                    }

                    // 2. Else the first file of that length with the
                    //    fingerprint (handles obfuscated names).
                    if matched.is_none()
                        && let Some(indices) = by_length.get(&exp.length)
                    {
                        let found = fingerprints.first_of_length(
                            inventory,
                            exp.length,
                            indices,
                            &exp.fingerprint,
                            cancel,
                        );
                        if cancel.load(Ordering::Acquire) {
                            return Vec::new();
                        }
                        if let Some((idx, modified)) = found {
                            matched = Some((inventory.entries[idx].path.clone(), modified));
                        }
                    }

                    if let Some((path, modified)) = matched {
                        adopted.push(AdoptedFile {
                            file_index: *file_index,
                            path,
                            filename: filename.clone(),
                            length: exp.length,
                            modified,
                            ordinals: ordinals.clone(),
                        });
                    }
                }
            }
        }
        VerifyInput::Sfv {
            sfv_buffers,
            skip_file_indices,
        } => {
            let sfv = parse_sfv_expectations(&sfv_buffers);
            for (file_index, filename, ordinals) in file_specs {
                if cancel.load(Ordering::Acquire) {
                    return Vec::new();
                }
                if skip_file_indices.contains(file_index)
                    || ordinals.is_empty()
                    || !is_safe_filename(filename)
                {
                    continue;
                }
                let Some(&expected_crc) = sfv.get(filename) else {
                    continue;
                };
                let Some(entry) = inventory.find_by_name(filename) else {
                    continue;
                };
                if entry.len == 0 || !slice_fits(entry.len, ordinals.len()) {
                    continue;
                }
                let modified = verify_on_one_handle(
                    &entry.path,
                    entry.len,
                    |file| match hash_crc32(file, entry.len) {
                        Ok(actual_crc) if actual_crc == expected_crc => true,
                        Ok(_) => {
                            debug!(
                                filename = %filename,
                                "skipping existing file: CRC32 does not match NZB SFV"
                            );
                            false
                        }
                        Err(error) => {
                            warn!(path = %entry.path, %error, "failed to hash existing file for SFV verification");
                            false
                        }
                    },
                );
                if let Some(modified) = modified {
                    adopted.push(AdoptedFile {
                        file_index: *file_index,
                        path: entry.path.clone(),
                        filename: filename.clone(),
                        length: entry.len,
                        modified,
                        ordinals: ordinals.clone(),
                    });
                }
            }
        }
        VerifyInput::ArticleSample { candidates } => {
            for candidate in candidates {
                if cancel.load(Ordering::Acquire) {
                    return Vec::new();
                }
                if !slice_fits(candidate.disk_len, candidate.ordinals.len()) {
                    debug!(
                        filename = %candidate.filename,
                        "skipping existing file: its slices would pass the adopted slice bound"
                    );
                    continue;
                }
                if let Some(modified) = verify_samples_on_disk(&candidate) {
                    adopted.push(AdoptedFile {
                        file_index: candidate.file_index,
                        path: candidate.disk_path,
                        filename: candidate.filename,
                        length: candidate.disk_len,
                        modified,
                        ordinals: candidate.ordinals,
                    });
                } else {
                    debug!(
                        filename = %candidate.filename,
                        "skipping existing file: sampled NNTP articles did not match bytes on disk"
                    );
                }
            }
        }
    }

    if !adopted.is_empty() {
        let total_bytes: u64 = adopted.iter().map(|file| file.length).sum();
        info!(
            dir = %inventory.dir,
            adopted_files = adopted.len(),
            total_files = file_specs.len(),
            adopted_bytes = total_bytes,
            "verified and adopted existing files for NZB job"
        );
    }

    adopted
}

// Stream all adopted files from disk into `tx` on a blocking thread, sliced
// across each file's NZB segment ordinals. Stops between chunks when `cancel`
// is set.
pub(crate) fn spawn_adopted_reader(
    job_id: JobId,
    activation: u64,
    cancel: Arc<AtomicBool>,
    adopted: Vec<AdoptedFile>,
    tx: mpsc::Sender<AdoptedMessage>,
    #[cfg(any(test, feature = "pipeline-test-fixtures"))] hook: Option<AdoptionTestHook>,
) {
    tokio::task::spawn_blocking(move || {
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        let mut total_chunks_sent = 0usize;

        for file in adopted {
            if cancel.load(Ordering::Acquire) {
                return;
            }
            let n = file.ordinals.len() as u64;
            if n == 0 {
                continue;
            }
            let verified = Some((file.length, file.modified));
            let reader = match Disk::local().open_blocking(&file.path, OpenMode::Read) {
                Ok(reader) if handle_stamp(&reader) == verified => reader,
                Ok(_) => {
                    let _ = tx.blocking_send(AdoptedMessage::ReadFailed {
                        job_id,
                        activation,
                        file_index: file.file_index,
                        fault: AdoptedReadFault::ChangedSinceVerified,
                    });
                    continue;
                }
                Err(error) => {
                    let _ = tx.blocking_send(AdoptedMessage::ReadFailed {
                        job_id,
                        activation,
                        file_index: file.file_index,
                        fault: error.into(),
                    });
                    continue;
                }
            };
            let base = file.length / n;
            let rem = file.length % n;
            let mut offset = 0u64;
            for (idx, &ordinal) in file.ordinals.iter().enumerate() {
                if cancel.load(Ordering::Acquire) {
                    return;
                }
                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                if let Some(ref hook) = hook
                    && hook.fail_after_chunk == Some((file.file_index, idx))
                {
                    let _ = tx.blocking_send(AdoptedMessage::ReadFailed {
                        job_id,
                        activation,
                        file_index: file.file_index,
                        fault: AdoptedReadFault::Injected,
                    });
                    break;
                }
                let chunk_len = base + u64::from((idx as u64) < rem);
                let mut buf = vec![0u8; chunk_len as usize];
                if chunk_len > 0
                    && let Err(error) = reader.read_exact_at(offset, &mut buf)
                {
                    let _ = tx.blocking_send(AdoptedMessage::ReadFailed {
                        job_id,
                        activation,
                        file_index: file.file_index,
                        fault: error.into(),
                    });
                    break;
                }
                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                if let Some(ref hook) = hook {
                    hook.chunks_read.fetch_add(1, Ordering::AcqRel);
                }
                // The last slice goes only from the file that was verified:
                // one changed since, through this handle, is fetched whole.
                if idx + 1 == file.ordinals.len() {
                    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                    if let Some(ref hook) = hook
                        && let Some(ref before_last_slice) = hook.before_last_slice
                    {
                        before_last_slice(file.file_index, &file.path);
                    }
                    if handle_stamp(&reader) != verified {
                        let _ = tx.blocking_send(AdoptedMessage::ReadFailed {
                            job_id,
                            activation,
                            file_index: file.file_index,
                            fault: AdoptedReadFault::ChangedWhileStreamed,
                        });
                        break;
                    }
                }
                let crc32 = crc_turbo::checksum(crc_turbo::CrcAlgorithm::Crc32IsoHdlc, &buf) as u32;
                let declared_end = offset + chunk_len;
                let segment = weaver_yenc::Segment {
                    file_offset: offset,
                    len: chunk_len,
                    crc32,
                };
                let msg = AdoptedMessage::Chunk(AdoptedChunk {
                    job_id,
                    activation,
                    segment_id: SegmentId {
                        file_id: NzbFileId {
                            job_id,
                            file_index: file.file_index,
                        },
                        segment_number: ordinal,
                    },
                    offset,
                    data: DecodedChunk::Contiguous(Bytes::from(buf)),
                    declared_end,
                    segment,
                    filename: file.filename.clone(),
                });
                if tx.blocking_send(msg).is_err() {
                    return;
                }
                offset = declared_end;

                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                {
                    total_chunks_sent += 1;
                    if let Some(ref hook) = hook
                        && let Some((after, ref gate)) = hook.pause_after_chunk
                        && total_chunks_sent == after
                    {
                        gate.pass();
                    }
                }
            }
        }

        if !cancel.load(Ordering::Acquire) {
            let _ = tx.blocking_send(AdoptedMessage::Finished { job_id, activation });
        }
    });
}

impl Pipeline {
    // Prepare the verification phase for a newly activated job that has a
    // valid `existing_dir` inventory. Returns the set of segments that must be
    // withheld from NNTP until the check finishes.
    pub(crate) fn begin_adoption_check(
        &mut self,
        job_id: JobId,
        activation: u64,
        inventory: DiskInventory,
        skip: &HashSet<SegmentId>,
    ) -> HashSet<SegmentId> {
        let Some(state) = self.jobs.get(&job_id) else {
            return HashSet::new();
        };
        let files = &state.spec.files;
        // Only what the job's queue would itself take is held from it or
        // fetched for the check, so what the queue leaves out stays out.
        let parts = Self::held_parts(&self.uu_files, &self.unanchored_parked, job_id);
        let leaves_out = |seg_id: &SegmentId| !Self::queues_article(seg_id, skip, &parts);

        // 1. Prefer PAR2 / PAR3 index files declared in the NZB.
        let mut par_indices: Vec<(u32, CheckFileFormat)> = Vec::new();
        for (idx, file) in files.iter().enumerate() {
            if file.segments.is_empty() {
                continue;
            }
            if let Some(fmt) = RecoveryFormat::declared_index(&file.role) {
                let cf = match fmt {
                    RecoveryFormat::Par2 => CheckFileFormat::Par2,
                    RecoveryFormat::Par3 => CheckFileFormat::Par3,
                };
                par_indices.push((idx as u32, cf));
            }
        }

        let mut waiting_segments = HashSet::new();
        let mut held_segments = Vec::new();
        let mut sampled_segments = Vec::new();

        let mode = if !par_indices.is_empty() {
            let par_set: HashSet<u32> = par_indices.iter().map(|(idx, _)| *idx).collect();
            let mut buffers = HashMap::with_capacity(par_indices.len());
            for (idx, fmt) in par_indices {
                buffers.insert(idx, CheckFileBuffer::new(fmt));
            }
            for (idx, file) in files.iter().enumerate() {
                let file_index = idx as u32;
                let file_id = NzbFileId { job_id, file_index };
                for seg in &file.segments {
                    let seg_id = SegmentId {
                        file_id,
                        segment_number: seg.ordinal,
                    };
                    if leaves_out(&seg_id) {
                        continue;
                    }
                    if par_set.contains(&file_index) {
                        waiting_segments.insert(seg_id);
                    } else {
                        held_segments.push(seg_id);
                    }
                }
            }
            PendingMode::ParIndex { files: buffers }
        } else {
            // 2. Otherwise, prefer `.sfv` files in the NZB.
            let sfv_indices: Vec<u32> = files
                .iter()
                .enumerate()
                .filter(|(_, file)| !file.segments.is_empty() && is_sfv_filename(&file.filename))
                .map(|(idx, _)| idx as u32)
                .collect();

            if !sfv_indices.is_empty() {
                let sfv_set: HashSet<u32> = sfv_indices.iter().copied().collect();
                let mut buffers = HashMap::with_capacity(sfv_indices.len());
                for idx in sfv_indices {
                    buffers.insert(idx, CheckFileBuffer::new(CheckFileFormat::Sfv));
                }
                for (idx, file) in files.iter().enumerate() {
                    let file_index = idx as u32;
                    let file_id = NzbFileId { job_id, file_index };
                    for seg in &file.segments {
                        let seg_id = SegmentId {
                            file_id,
                            segment_number: seg.ordinal,
                        };
                        if leaves_out(&seg_id) {
                            continue;
                        }
                        if sfv_set.contains(&file_index) {
                            waiting_segments.insert(seg_id);
                        } else {
                            held_segments.push(seg_id);
                        }
                    }
                }
                PendingMode::Sfv { files: buffers }
            } else {
                // 3. Otherwise, sample the last article and one random other
                //    article of each name-matched file.
                let mut sample_targets: HashMap<SegmentId, (usize, bool)> = HashMap::new();
                let mut candidates: Vec<SampleCandidate> = Vec::new();

                for (idx, file) in files.iter().enumerate() {
                    let file_index = idx as u32;
                    let file_id = NzbFileId { job_id, file_index };
                    let matched = (!file.segments.is_empty() && is_safe_filename(&file.filename))
                        .then(|| inventory.find_by_name(&file.filename))
                        .flatten()
                        .filter(|entry| entry.len > 0);

                    if let Some(entry) = matched {
                        let last_idx = file.segments.len() - 1;
                        let last_ord = file.segments[last_idx].ordinal;
                        let other_ord = (file.segments.len() > 1)
                            .then(|| file.segments[random_index(last_idx)].ordinal);

                        let cand_idx = candidates.len();
                        let mut required = 0usize;
                        let last_seg = SegmentId {
                            file_id,
                            segment_number: last_ord,
                        };
                        if !leaves_out(&last_seg) {
                            waiting_segments.insert(last_seg);
                            sampled_segments.push(last_seg);
                            sample_targets.insert(last_seg, (cand_idx, true));
                            required += 1;
                        }
                        if let Some(other_ord) = other_ord {
                            let other_seg = SegmentId {
                                file_id,
                                segment_number: other_ord,
                            };
                            if !leaves_out(&other_seg) {
                                waiting_segments.insert(other_seg);
                                sampled_segments.push(other_seg);
                                sample_targets.insert(other_seg, (cand_idx, false));
                                required += 1;
                            }
                        }

                        if required > 0 {
                            candidates.push(SampleCandidate {
                                file_index,
                                filename: file.filename.clone(),
                                disk_path: entry.path.clone(),
                                disk_len: entry.len,
                                ordinals: file.segments.iter().map(|s| s.ordinal).collect(),
                                required,
                                samples: Vec::with_capacity(required),
                                failed: false,
                            });
                        }
                    }

                    for seg in &file.segments {
                        let seg_id = SegmentId {
                            file_id,
                            segment_number: seg.ordinal,
                        };
                        if leaves_out(&seg_id) || waiting_segments.contains(&seg_id) {
                            continue;
                        }
                        held_segments.push(seg_id);
                    }
                }

                if candidates.is_empty() {
                    // Nothing in `existing_dir` matched any file in the NZB.
                    return HashSet::new();
                }

                PendingMode::ArticleSample {
                    sample_targets,
                    candidates,
                }
            }
        };

        if waiting_segments.is_empty() {
            return HashSet::new();
        }

        let held_set: HashSet<SegmentId> = held_segments.iter().copied().collect();
        self.adoption_pending.insert(
            job_id,
            AdoptionPending {
                activation,
                cancel: Arc::new(AtomicBool::new(false)),
                inventory,
                waiting_segments,
                held_segments,
                sampled_segments,
                mode,
                verifying: false,
            },
        );
        held_set
    }

    // Whether the adoption check or reader prevents finishing the download pass.
    pub(crate) fn adoption_blocks_pass_finish(&self, job_id: JobId) -> bool {
        self.adoption_pending.contains_key(&job_id)
            || self
                .adopted_readers
                .get(&job_id)
                .is_some_and(|reader| reader.streaming)
    }

    // Cancel any active adoption verification task or disk reader when the job
    // leaves the pipeline, pauses, is removed, or is held for a full disk.
    pub(crate) fn cancel_adoption(&mut self, job_id: JobId) {
        if let Some(pending) = self.adoption_pending.remove(&job_id) {
            pending.cancel.store(true, Ordering::Release);
        }
        if let Some(reader) = self.adopted_readers.remove(&job_id) {
            reader.cancel.store(true, Ordering::Release);
        }
    }

    // Intercept a decoded article in `ArticleSample` mode: sampled articles
    // are used only for byte comparison against disk and never enter assembly
    // or the graph. Returns true when the result was consumed.
    pub(crate) fn try_handle_adoption_sample_success(&mut self, result: &DecodeResult) -> bool {
        let segment_id = result.segment_id;
        let job_id = segment_id.file_id.job_id;
        let Some(pending) = self.adoption_pending.get_mut(&job_id) else {
            return false;
        };
        let PendingMode::ArticleSample {
            sample_targets,
            candidates,
        } = &mut pending.mode
        else {
            return false;
        };
        let Some(&(cand_idx, is_last)) = sample_targets.get(&segment_id) else {
            return false;
        };
        if !pending.waiting_segments.remove(&segment_id) {
            return true;
        }

        let candidate = &mut candidates[cand_idx];
        let offset = if result.encoding.is_uu() || !result.crc_valid || result.truncation_suspected
        {
            None
        } else if let Some(begin) = result.yenc_layout.begin {
            begin.checked_sub(1)
        } else if result.yenc_layout.part.is_none() {
            Some(0)
        } else {
            None
        };

        if let Some(offset) = offset {
            candidate.samples.push(SampledArticle {
                offset,
                bytes: result.data.to_bytes(),
                is_last,
            });
        } else {
            candidate.failed = true;
        }

        if pending.waiting_segments.is_empty() && !pending.verifying {
            self.start_adoption_verify(job_id);
        }
        true
    }

    // Intercept a permanent download failure (e.g. 430 on all servers) for a
    // sampled article in `ArticleSample` mode so it does not mark the segment
    // terminal before the whole file is fetched over NNTP.
    pub(crate) fn try_handle_adoption_sample_failed(&mut self, segment_id: SegmentId) -> bool {
        let job_id = segment_id.file_id.job_id;
        let Some(pending) = self.adoption_pending.get_mut(&job_id) else {
            return false;
        };
        let PendingMode::ArticleSample {
            sample_targets,
            candidates,
        } = &mut pending.mode
        else {
            return false;
        };
        let Some(&(cand_idx, _)) = sample_targets.get(&segment_id) else {
            return false;
        };
        pending.waiting_segments.remove(&segment_id);
        candidates[cand_idx].failed = true;
        if pending.waiting_segments.is_empty() && !pending.verifying {
            self.start_adoption_verify(job_id);
        }
        true
    }

    // Whether `place_decoded` should copy this chunk's bytes for a pending
    // PAR2/PAR3 index or `.sfv` check file.
    pub(crate) fn needs_adoption_check_chunk(&self, segment_id: SegmentId) -> bool {
        let Some(pending) = self.adoption_pending.get(&segment_id.file_id.job_id) else {
            return false;
        };
        matches!(
            pending.mode,
            PendingMode::ParIndex { .. } | PendingMode::Sfv { .. }
        ) && pending.waiting_segments.contains(&segment_id)
    }

    // Record a decoded chunk of a PAR2/PAR3 index or `.sfv` check file.
    pub(crate) fn note_adoption_check_chunk(
        &mut self,
        segment_id: SegmentId,
        offset: u64,
        bytes: Bytes,
        intact: bool,
    ) {
        let job_id = segment_id.file_id.job_id;
        let ready = {
            let Some(pending) = self.adoption_pending.get_mut(&job_id) else {
                return;
            };
            if !pending.waiting_segments.remove(&segment_id) {
                return;
            }
            let files = match &mut pending.mode {
                PendingMode::ParIndex { files } | PendingMode::Sfv { files } => files,
                PendingMode::ArticleSample { .. } => return,
            };
            if let Some(buf) = files.get_mut(&segment_id.file_id.file_index) {
                if intact {
                    buf.push(offset, bytes);
                } else {
                    buf.failed = true;
                }
            }
            pending.waiting_segments.is_empty() && !pending.verifying
        };
        if ready {
            self.start_adoption_verify(job_id);
        }
    }

    // Record a permanent failure of a PAR2/PAR3 index or `.sfv` check-file
    // segment so verification can still proceed once all check files settle.
    pub(crate) fn note_adoption_check_segment_failed(&mut self, segment_id: SegmentId) {
        let job_id = segment_id.file_id.job_id;
        let ready = {
            let Some(pending) = self.adoption_pending.get_mut(&job_id) else {
                return;
            };
            if !pending.waiting_segments.remove(&segment_id) {
                return;
            }
            let files = match &mut pending.mode {
                PendingMode::ParIndex { files } | PendingMode::Sfv { files } => files,
                PendingMode::ArticleSample { .. } => return,
            };
            if let Some(buf) = files.get_mut(&segment_id.file_id.file_index) {
                buf.failed = true;
            }
            pending.waiting_segments.is_empty() && !pending.verifying
        };
        if ready {
            self.start_adoption_verify(job_id);
        }
    }

    fn start_adoption_verify(&mut self, job_id: JobId) {
        let Some(state) = self.jobs.get(&job_id) else {
            return;
        };
        let file_specs: Vec<(u32, String, Vec<u32>)> = state
            .spec
            .files
            .iter()
            .enumerate()
            .map(|(idx, file)| {
                (
                    idx as u32,
                    file.filename.clone(),
                    file.segments.iter().map(|s| s.ordinal).collect(),
                )
            })
            .collect();

        let Some(pending) = self.adoption_pending.get_mut(&job_id) else {
            return;
        };
        pending.verifying = true;
        let activation = pending.activation;
        let cancel = Arc::clone(&pending.cancel);
        let inventory = pending.inventory.clone();

        // The check files go over as they are held; the blocking task puts
        // each together.
        let gathered = match &mut pending.mode {
            PendingMode::ParIndex { files } => GatheredInput::ParIndex {
                skip_file_indices: files.keys().copied().collect(),
                files: files.values().cloned().collect(),
            },
            PendingMode::Sfv { files } => GatheredInput::Sfv {
                skip_file_indices: files.keys().copied().collect(),
                files: files.values().cloned().collect(),
            },
            PendingMode::ArticleSample { candidates, .. } => {
                let ready = candidates
                    .drain(..)
                    .filter(|c| !c.failed && c.samples.len() == c.required)
                    .map(|c| SampleVerifyCandidate {
                        file_index: c.file_index,
                        filename: c.filename,
                        disk_path: c.disk_path,
                        disk_len: c.disk_len,
                        ordinals: c.ordinals,
                        samples: c.samples,
                    })
                    .collect();
                GatheredInput::ArticleSample { candidates: ready }
            }
        };

        let tx = self.adopted_tx.clone();
        tokio::task::spawn_blocking(move || {
            let adopted =
                verify_candidates_blocking(&inventory, &file_specs, gathered.assemble(), &cancel);
            if !cancel.load(Ordering::Acquire) {
                let _ = tx.blocking_send(AdoptedMessage::VerifyDone {
                    job_id,
                    activation,
                    adopted,
                });
            }
        });
    }

    // Revert an adopted file completely back to NNTP, with or without a live
    // reader: withdraw every placement in assembly, send back every article
    // the graph holds of the file via `GraphJob::send_back`, and queue every
    // ordinal of the file for NNTP once. Returns true if `file_index` was an
    // adopted file: one with a slice in the graph (`Pipeline::adopted_files`)
    // or one a live reader still plans to stream, its articles held.
    pub(crate) fn revert_adopted_file_to_nntp(&mut self, job_id: JobId, file_index: u32) -> bool {
        let in_set = self
            .adopted_files
            .get_mut(&job_id)
            .is_some_and(|files| files.remove(&file_index));
        let planned = match self.adopted_readers.get_mut(&job_id) {
            Some(reader) => {
                let planned = reader.adopted_files.remove(&file_index);
                if in_set || planned {
                    reader.reverted_files.insert(file_index);
                }
                planned
            }
            None => false,
        };
        if !in_set && !planned {
            return false;
        }

        let file_id = NzbFileId { job_id, file_index };
        let all_ordinals: Vec<u32> = match self
            .jobs
            .get(&job_id)
            .and_then(|state| state.spec.files.get(file_index as usize))
        {
            Some(spec) => spec.segments.iter().map(|seg| seg.ordinal).collect(),
            None => return true,
        };

        if let Some(file) = self
            .jobs
            .get_mut(&job_id)
            .and_then(|state| state.articles.assembly_mut()?.file_mut(file_id))
        {
            for &ordinal in &all_ordinals {
                file.withdraw_placement(ordinal);
            }
        }

        let volume = VolumeIndex(file_index);
        let in_hand: Vec<u32> = self
            .graph_jobs
            .get(&job_id)
            .map(|graph| {
                graph
                    .arrived_ranges(volume)
                    .into_iter()
                    .map(|(ordinal, _)| ordinal)
                    .collect()
            })
            .unwrap_or_default();
        let limit = self.graph_job_slot_limit(job_id);
        for ordinal in in_hand {
            if let Some(graph) = self.graph_jobs.get_mut(&job_id)
                && let Err(error) = graph.send_back(volume, ordinal, limit)
            {
                self.after_graph_result(job_id, Err(error));
            }
        }

        // An ordinal already queued (a restore queues what it did not hold)
        // is taken out first, so each ordinal is queued exactly once.
        let segments = || {
            all_ordinals.iter().map(move |&ordinal| SegmentId {
                file_id,
                segment_number: ordinal,
            })
        };
        if let Some(active) = self
            .jobs
            .get_mut(&job_id)
            .and_then(|state| state.articles.active_mut())
        {
            active.download_queue.extract_segments(segments());
            active.recovery_queue.extract_segments(segments());
        }
        for segment_id in segments() {
            self.push_requeued_segment(segment_id);
        }
        self.download_dispatch_wake = true;
        true
    }

    // A restored graph holds disk slices of the files in `adopted`. The set
    // is installed, and each file of it the graph does not hold whole is
    // fetched again, whole, from NNTP. Runs once the assembly, the queue and
    // the graph are in place and before anything of the job is dispatched,
    // so the restore's queue never sends a real article into a file of
    // slices.
    pub(crate) fn restore_adopted_files(&mut self, job_id: JobId, adopted: BTreeSet<u32>) {
        if adopted.is_empty() {
            return;
        }
        let partial: Vec<u32> = {
            let (Some(graph), Some(state)) = (self.graph_jobs.get(&job_id), self.jobs.get(&job_id))
            else {
                return;
            };
            adopted
                .iter()
                .copied()
                .filter(|&file_index| {
                    let expected = state
                        .spec
                        .files
                        .get(file_index as usize)
                        .map_or(0, |file| file.segments.len());
                    graph.arrived_ranges(VolumeIndex(file_index)).len() != expected
                })
                .collect()
        };
        self.adopted_files.insert(job_id, adopted);
        for file_index in partial {
            self.revert_adopted_file_to_nntp(job_id, file_index);
        }
    }

    pub(crate) fn handle_adopted_message(&mut self, msg: AdoptedMessage) {
        match msg {
            AdoptedMessage::VerifyDone {
                job_id,
                activation,
                adopted,
            } => self.handle_adoption_verify_done(job_id, activation, adopted),
            AdoptedMessage::Chunk(chunk) => self.handle_adopted_chunk(chunk),
            AdoptedMessage::ReadFailed {
                job_id,
                activation,
                file_index,
                fault,
            } => {
                if self
                    .adopted_readers
                    .get(&job_id)
                    .is_none_or(|reader| reader.activation != activation)
                {
                    return;
                }
                warn!(
                    job_id = job_id.0,
                    file_index,
                    error = %fault,
                    "failed to read adopted file from disk; sending back adopted slices and re-queuing whole file for NNTP"
                );
                self.revert_adopted_file_to_nntp(job_id, file_index);
            }
            AdoptedMessage::Finished { job_id, activation } => {
                if let Some(reader) = self.adopted_readers.get_mut(&job_id)
                    && reader.activation == activation
                {
                    reader.streaming = false;
                }
                self.maybe_finish_download_pass(job_id);
            }
        }
    }

    fn handle_adoption_verify_done(
        &mut self,
        job_id: JobId,
        activation: u64,
        adopted: Vec<AdoptedFile>,
    ) {
        let Some(pending) = self.adoption_pending.get(&job_id) else {
            return;
        };
        if pending.activation != activation {
            return;
        }
        let pending = self.adoption_pending.remove(&job_id).unwrap();

        if self
            .jobs
            .get(&job_id)
            .is_none_or(|state| !matches!(state.articles, JobArticles::Active(_)))
            || !self.graph_jobs.contains_key(&job_id)
        {
            return;
        }

        let adopted_files: HashSet<u32> = adopted.iter().map(|f| f.file_index).collect();

        // Release every held segment and every sampled segment belonging to
        // files that were NOT adopted so they are fetched whole over NNTP.
        for seg_id in pending
            .sampled_segments
            .into_iter()
            .chain(pending.held_segments)
        {
            if adopted_files.contains(&seg_id.file_id.file_index) {
                continue;
            }
            self.push_requeued_segment(seg_id);
        }

        if !adopted.is_empty() {
            let cancel = Arc::new(AtomicBool::new(false));
            self.adopted_readers.insert(
                job_id,
                AdoptedReaderState {
                    activation,
                    cancel: Arc::clone(&cancel),
                    streaming: true,
                    adopted_files,
                    reverted_files: HashSet::new(),
                },
            );
            spawn_adopted_reader(
                job_id,
                activation,
                cancel,
                adopted,
                self.adopted_tx.clone(),
                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                self.adoption_test_hook.clone(),
            );
        }

        self.download_dispatch_wake = true;
        self.report_job_soon(job_id);
        self.maybe_finish_download_pass(job_id);
    }

    fn handle_adopted_chunk(&mut self, chunk: AdoptedChunk) {
        let AdoptedChunk {
            job_id,
            activation,
            segment_id,
            offset,
            data,
            declared_end,
            segment,
            filename,
        } = chunk;

        {
            let Some(reader) = self.adopted_readers.get(&job_id) else {
                return;
            };
            if reader.activation != activation
                || reader
                    .reverted_files
                    .contains(&segment_id.file_id.file_index)
            {
                return;
            }
        }
        let Some(state) = self.jobs.get_mut(&job_id) else {
            return;
        };
        if !matches!(state.articles, JobArticles::Active(_))
            || !self.graph_jobs.contains_key(&job_id)
        {
            return;
        }
        let decoded_size = data.len_bytes() as u32;
        // The file is known as adopted before any slice of it reaches the
        // graph, so no checkpoint holds a slice of a file outside the set.
        self.adopted_files
            .entry(job_id)
            .or_default()
            .insert(segment_id.file_id.file_index);
        if let Some(file) = state
            .articles
            .assembly_mut()
            .and_then(|assembly| assembly.file_mut(segment_id.file_id))
        {
            file.record_placement(segment_id.segment_number, offset, decoded_size);
        }

        // Do not pass `length` from the size on disk (pass 0 so Decoded.length is None).
        self.graph_article_decoded(
            segment_id,
            offset,
            data,
            true,
            true,
            0,
            Some(declared_end),
            vec![segment],
            &filename,
            None,
        );
        if self.held_for_full_disk(job_id) {
            return;
        }
        // Count adopted bytes in `downloaded_bytes` (matching checkpoint-restored
        // bytes), but not in the per-category download counter.
        if let Some(state) = self.jobs.get_mut(&job_id) {
            state.downloaded_bytes += u64::from(decoded_size);
        }
        self.report_job_soon(job_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn make_par2_index(files: &[(&str, &[u8])]) -> Vec<u8> {
        let slice_size = 4096u64;
        let mut file_ids = Vec::new();
        let mut file_descs = Vec::new();
        for &(name, data) in files {
            let hash_full = par2_rs::checksum::md5(data);
            let hash_16k = par2_rs::checksum::md5(&data[..data.len().min(16384)]);
            let mut id_input = Vec::new();
            id_input.extend_from_slice(&hash_16k);
            id_input.extend_from_slice(&(data.len() as u64).to_le_bytes());
            id_input.extend_from_slice(name.as_bytes());
            let file_id = par2_rs::checksum::md5(&id_input);
            file_ids.push(file_id);
            file_descs.push((file_id, hash_full, hash_16k, data.len() as u64, name));
        }
        file_ids.sort();

        let mut main_body = Vec::new();
        main_body.extend_from_slice(&slice_size.to_le_bytes());
        main_body.extend_from_slice(&(file_ids.len() as u32).to_le_bytes());
        for id in &file_ids {
            main_body.extend_from_slice(id);
        }
        let set_id = par2_rs::checksum::md5(&main_body);

        let build_packet = |pkt_type: &[u8; 16], body: &[u8]| -> Vec<u8> {
            let length = (HEADER_SIZE + body.len()) as u64;
            let mut pkt = Vec::with_capacity(length as usize);
            pkt.extend_from_slice(MAGIC);
            pkt.extend_from_slice(&length.to_le_bytes());
            pkt.extend_from_slice(&[0u8; 16]);
            pkt.extend_from_slice(&set_id);
            pkt.extend_from_slice(pkt_type);
            pkt.extend_from_slice(body);
            let hash = par2_rs::checksum::md5(&pkt[32..]);
            pkt[16..32].copy_from_slice(&hash);
            pkt
        };

        let mut out = build_packet(b"PAR 2.0\0Main\0\0\0\0", &main_body);
        for (file_id, hash_full, hash_16k, length, name) in file_descs {
            let mut body = Vec::new();
            body.extend_from_slice(&file_id);
            body.extend_from_slice(&hash_full);
            body.extend_from_slice(&hash_16k);
            body.extend_from_slice(&length.to_le_bytes());
            body.extend_from_slice(name.as_bytes());
            while !body.len().is_multiple_of(4) {
                body.push(0);
            }
            out.extend_from_slice(&build_packet(b"PAR 2.0\0FileDesc", &body));
        }
        out
    }

    fn open(at: &Location) -> DiskFile {
        Disk::local().open_blocking(at, OpenMode::Read).unwrap()
    }

    #[test]
    fn exact_name_match_prefers_exact_and_rejects_ambiguous_case() {
        let dir = PathBuf::from("/tmp/test");
        let inv = DiskInventory::from_entries(
            Location::local(dir),
            vec![
                DiskEntry {
                    path: Location::local("/tmp/test/File.rar"),
                    name: "File.rar".to_string(),
                    len: 100,
                },
                DiskEntry {
                    path: Location::local("/tmp/test/file.rar"),
                    name: "file.rar".to_string(),
                    len: 200,
                },
                DiskEntry {
                    path: Location::local("/tmp/test/Unique.RAR"),
                    name: "Unique.RAR".to_string(),
                    len: 300,
                },
            ],
        );

        assert_eq!(inv.find_by_name("File.rar").unwrap().len, 100);
        assert_eq!(inv.find_by_name("file.rar").unwrap().len, 200);
        // Ambiguous case-insensitive lookup returns None.
        assert!(inv.find_by_name("FILE.RAR").is_none());
        // Unambiguous case-insensitive lookup succeeds.
        assert_eq!(inv.find_by_name("unique.rar").unwrap().len, 300);
    }

    #[test]
    fn par2_verify_matches_by_name_and_by_length_and_16k_hash() {
        let dir = tempfile::tempdir().unwrap();
        let canonical = std::fs::canonicalize(dir.path()).unwrap();
        let good_data = vec![0x42u8; 20_000];
        let obf_data = vec![0x77u8; 20_000];
        let mut bad_data = vec![0x99u8; 20_000];
        let par2 = make_par2_index(&[
            ("part01.rar", &good_data),
            ("part02.rar", &bad_data),
            ("part03.rar", &obf_data),
        ]);
        bad_data[500] ^= 0xFF;

        std::fs::write(canonical.join("part01.rar"), &good_data).unwrap();
        std::fs::write(canonical.join("part02.rar"), &bad_data).unwrap();
        // Obfuscated filename on disk for part03.rar:
        std::fs::write(canonical.join("a8f3b29c.bin"), &obf_data).unwrap();

        let inv = scan_disk_inventory(&Location::local(&canonical)).unwrap();
        let specs = vec![
            (0, "part01.rar".to_string(), vec![0, 1]),
            (1, "part02.rar".to_string(), vec![0, 1]),
            (2, "part03.rar".to_string(), vec![0, 1]),
        ];
        let adopted = verify_candidates_blocking(
            &inv,
            &specs,
            VerifyInput::ParIndex {
                par2_buffers: vec![par2],
                par3_buffers: Vec::new(),
                skip_file_indices: HashSet::new(),
            },
            &AtomicBool::new(false),
        );
        assert_eq!(adopted.len(), 2);
        assert_eq!(adopted[0].file_index, 0);
        assert_eq!(adopted[1].file_index, 2);
        assert_eq!(
            adopted[1].path,
            Location::local(canonical.join("a8f3b29c.bin"))
        );
    }

    // Files of one length under names the set does not know: each file's
    // first 16 KiB is hashed once however many of the set's files are
    // tried against it, a file is read whole only when its 16 KiB hash was
    // asked for, and once, and what was read is kept, here with the files
    // gone from the folder.
    #[test]
    fn a_disk_file_is_hashed_once_for_par2() {
        let dir = tempfile::tempdir().unwrap();
        let canonical = std::fs::canonicalize(dir.path()).unwrap();
        // The last two share their first 16 KiB.
        let mut contents: Vec<Vec<u8>> = (1..=4u8).map(|byte| vec![byte; 20_000]).collect();
        contents[3] = contents[2].clone();
        contents[3][19_000] ^= 0xFF;
        for (n, bytes) in contents.iter().enumerate() {
            std::fs::write(canonical.join(format!("f{n}")), bytes).unwrap();
        }
        let inv = scan_disk_inventory(&Location::local(&canonical)).unwrap();
        let same_length: Vec<usize> = (0..inv.entries.len()).collect();
        // What each entry holds, in the inventory's order, and the two that
        // share their 16 KiB there.
        let wanted: Vec<Par2Expectation> = inv
            .entries
            .iter()
            .map(|entry| {
                let bytes = std::fs::read(entry.path.local_path().unwrap()).unwrap();
                Par2Expectation {
                    length: 20_000,
                    hash_16k: par2_rs::checksum::md5(&bytes[..PAR2_PREFIX_BYTES]),
                    hash_full: par2_rs::checksum::md5(&bytes),
                }
            })
            .collect();
        let pair: Vec<usize> = same_length
            .iter()
            .copied()
            .filter(|&idx| ["f2", "f3"].contains(&inv.entries[idx].name.as_str()))
            .collect();
        let (earlier, later) = (pair[0], pair[1]);
        let go = AtomicBool::new(false);
        let mut hashes = DiskPar2Hashes::default();

        // Nothing is read once the run is cancelled.
        let stopped = AtomicBool::new(true);
        assert_eq!(
            hashes.first_of_length(&inv, &same_length, &wanted[later], &stopped),
            None
        );
        assert!(hashes.by_length[&20_000].by_prefix.is_empty());

        // The later of the two is found past the one that shares its
        // 16 KiB: those two are read whole and no other, and no entry past
        // it has its 16 KiB hashed.
        let (idx, modified) = hashes
            .first_of_length(&inv, &same_length, &wanted[later], &go)
            .unwrap();
        assert_eq!(idx, later);
        assert_eq!(
            Some((20_000, modified)),
            handle_stamp(&open(&inv.entries[later].path))
        );
        assert_eq!(hashes.by_length[&20_000].next, later + 1);
        let mut read: Vec<usize> = hashes.full.keys().copied().collect();
        read.sort_unstable();
        assert_eq!(read, [earlier, later]);

        // The others are read whole when asked for; nothing is hashed
        // twice, so the two already read are found with their files gone.
        std::fs::remove_file(inv.entries[earlier].path.local_path().unwrap()).unwrap();
        std::fs::remove_file(inv.entries[later].path.local_path().unwrap()).unwrap();
        for (idx, exp) in wanted.iter().enumerate() {
            let found = hashes.first_of_length(&inv, &same_length, exp, &go);
            assert_eq!(found.map(|(idx, _)| idx), Some(idx));
        }
        assert_eq!(hashes.full.len(), 4);

        // A 16 KiB hash on disk with another whole hash matches nothing.
        let other = Par2Expectation {
            hash_full: [0; 16],
            ..wanted[0]
        };
        assert_eq!(
            hashes.first_of_length(&inv, &same_length, &other, &go),
            None
        );
    }

    #[test]
    fn par3_verify_adopts_only_matching_fingerprint() {
        let dir = tempfile::tempdir().unwrap();
        let canonical = std::fs::canonicalize(dir.path()).unwrap();
        let src_dir = tempfile::tempdir().unwrap();
        let good_data = vec![0x33u8; 12_000];
        let bad_expected = vec![0x55u8; 12_000];
        let mut bad_disk = bad_expected.clone();
        bad_disk[100] ^= 0xFF;

        std::fs::write(src_dir.path().join("a.bin"), &good_data).unwrap();
        std::fs::write(src_dir.path().join("b.bin"), &bad_expected).unwrap();
        let names = vec![PathBuf::from("a.bin"), PathBuf::from("b.bin")];
        let out_dir = tempfile::tempdir().unwrap();
        let out_base = out_dir.path().join("set.par3");
        let _report = par3_rs::create(
            &par3_rs::InputSpec::new(src_dir.path(), &names),
            &out_base,
            &par3_rs::CreateOptions::default().with_recovery(par3_rs::RecoveryAmount::Blocks(0)),
        )
        .unwrap();
        let par3_bytes = std::fs::read(&out_base).unwrap();

        std::fs::write(canonical.join("a.bin"), &good_data).unwrap();
        std::fs::write(canonical.join("b.bin"), &bad_disk).unwrap();

        let inv = scan_disk_inventory(&Location::local(&canonical)).unwrap();
        let specs = vec![
            (0, "a.bin".to_string(), vec![0, 1]),
            (1, "b.bin".to_string(), vec![0, 1]),
        ];
        let adopted = verify_candidates_blocking(
            &inv,
            &specs,
            VerifyInput::ParIndex {
                par2_buffers: Vec::new(),
                par3_buffers: vec![par3_bytes],
                skip_file_indices: HashSet::new(),
            },
            &AtomicBool::new(false),
        );
        assert_eq!(adopted.len(), 1);
        assert_eq!(adopted[0].file_index, 0);
        assert_eq!(adopted[0].filename, "a.bin");
    }

    // Files of one length under names the set does not know are matched by
    // fingerprint: each of the set's files takes the first file on disk
    // with its bytes, a file of its own name first, and a damaged file is
    // taken by none.
    #[test]
    fn par3_verify_matches_same_length_files_by_fingerprint() {
        let dir = tempfile::tempdir().unwrap();
        let canonical = std::fs::canonicalize(dir.path()).unwrap();
        let src_dir = tempfile::tempdir().unwrap();
        let data = |byte: u8| vec![byte; 12_000];
        // `e.bin` holds what `a.bin` holds.
        let set = [
            ("a.bin", data(1)),
            ("b.bin", data(2)),
            ("c.bin", data(3)),
            ("d.bin", data(4)),
            ("e.bin", data(1)),
        ];
        for (name, bytes) in &set {
            std::fs::write(src_dir.path().join(name), bytes).unwrap();
        }
        let names: Vec<PathBuf> = set.iter().map(|(name, _)| PathBuf::from(name)).collect();
        let out_dir = tempfile::tempdir().unwrap();
        let out_base = out_dir.path().join("set.par3");
        par3_rs::create(
            &par3_rs::InputSpec::new(src_dir.path(), &names),
            &out_base,
            &par3_rs::CreateOptions::default().with_recovery(par3_rs::RecoveryAmount::Blocks(0)),
        )
        .unwrap();
        let par3_bytes = std::fs::read(&out_base).unwrap();

        let mut damaged = data(3);
        damaged[100] ^= 0xFF;
        for (name, bytes) in [
            ("x1", data(4)),
            ("x2", damaged),
            ("x3", data(2)),
            ("x4", data(1)),
            ("x5", data(2)),
            ("x6", data(1)),
            // `b.bin` is here under its own name too.
            ("b.bin", data(2)),
            ("short", vec![1; 11_999]),
        ] {
            std::fs::write(canonical.join(name), bytes).unwrap();
        }

        let inv = scan_disk_inventory(&Location::local(&canonical)).unwrap();
        let specs: Vec<(u32, String, Vec<u32>)> = set
            .iter()
            .enumerate()
            .map(|(index, (name, _))| (index as u32, (*name).to_owned(), vec![0, 1]))
            .collect();
        let adopted = verify_candidates_blocking(
            &inv,
            &specs,
            VerifyInput::ParIndex {
                par2_buffers: Vec::new(),
                par3_buffers: vec![par3_bytes],
                skip_file_indices: HashSet::new(),
            },
            &AtomicBool::new(false),
        );

        // What each file is expected to take, found by reading the folder:
        // its own name when that holds its bytes, else the first entry, in
        // the inventory's order, that does.
        let holds = |entry: &DiskEntry, bytes: &[u8]| {
            std::fs::read(entry.path.local_path().unwrap()).unwrap() == bytes
        };
        let expected: Vec<(u32, Location)> = set
            .iter()
            .enumerate()
            .filter_map(|(index, (name, bytes))| {
                inv.find_by_name(name)
                    .filter(|entry| holds(entry, bytes))
                    .or_else(|| inv.entries.iter().find(|entry| holds(entry, bytes)))
                    .map(|entry| (index as u32, entry.path.clone()))
            })
            .collect();
        let got: Vec<(u32, Location)> = adopted
            .iter()
            .map(|file| (file.file_index, file.path.clone()))
            .collect();
        assert_eq!(got, expected);
        // Every file but `c.bin`, whose only copy is damaged.
        assert_eq!(
            got.iter().map(|(index, _)| *index).collect::<Vec<_>>(),
            [0, 1, 3, 4]
        );
        assert_eq!(got[1].1, Location::local(canonical.join("b.bin")));
        assert_eq!(got[0].1, got[3].1);
        for file in &adopted {
            assert_eq!(file.length, 12_000);
            assert_eq!(
                Some((file.length, file.modified)),
                handle_stamp(&open(&file.path))
            );
        }
    }

    // A file on disk is read for its fingerprint once: asked for again,
    // under another fingerprint or the same, it is answered from what was
    // kept, here with the files gone from the folder.
    #[test]
    fn a_disk_file_is_fingerprinted_once() {
        let dir = tempfile::tempdir().unwrap();
        let canonical = std::fs::canonicalize(dir.path()).unwrap();
        let contents: Vec<Vec<u8>> = (1..=4u8).map(|byte| vec![byte; 5_000]).collect();
        for (n, bytes) in contents.iter().enumerate() {
            std::fs::write(canonical.join(format!("f{n}")), bytes).unwrap();
        }
        let inv = scan_disk_inventory(&Location::local(&canonical)).unwrap();
        let same_length: Vec<usize> = (0..inv.entries.len()).collect();
        let fingerprint_at = |idx: usize| {
            let file = open(&inv.entries[idx].path);
            hash_par3_fingerprint(&file, 5_000).unwrap()
        };
        let wanted: Vec<Fingerprint> = same_length.iter().map(|&idx| fingerprint_at(idx)).collect();
        let go = AtomicBool::new(false);
        let mut fingerprints = DiskFingerprints::default();

        // Nothing is read once the run is cancelled.
        let found = fingerprints.first_of_length(
            &inv,
            5_000,
            &same_length,
            &wanted[3],
            &AtomicBool::new(true),
        );
        assert_eq!(found, None);
        assert!(fingerprints.hashed.is_empty());

        // The last entry is found by reading each one before it.
        let (idx, modified) = fingerprints
            .first_of_length(&inv, 5_000, &same_length, &wanted[3], &go)
            .unwrap();
        assert_eq!(idx, 3);
        assert_eq!(
            Some((5_000, modified)),
            handle_stamp(&open(&inv.entries[3].path))
        );
        assert_eq!(fingerprints.hashed.len(), 4);

        for entry in &inv.entries {
            std::fs::remove_file(entry.path.local_path().unwrap()).unwrap();
        }
        for (idx, fingerprint) in wanted.iter().enumerate() {
            let found = fingerprints.first_of_length(&inv, 5_000, &same_length, fingerprint, &go);
            assert_eq!(found.map(|(idx, _)| idx), Some(idx));
            assert_eq!(
                fingerprints.of(&inv, idx).map(|(kept, _)| kept),
                Some(*fingerprint)
            );
        }
        assert_eq!(
            fingerprints.first_of_length(&inv, 5_000, &same_length, &[0; 16], &go),
            None
        );
    }

    // Check files go to the verifying thread in the chunks they came in,
    // and are put together there: each whole one under its format, in
    // whatever order its chunks came, and one with a hole left out.
    #[test]
    fn gathered_check_files_are_put_together_by_format() {
        let buffer = |format, chunks: &[(u64, &[u8])]| {
            let mut buffer = CheckFileBuffer::new(format);
            for &(offset, bytes) in chunks {
                buffer.push(offset, Bytes::copy_from_slice(bytes));
            }
            buffer
        };
        let files = vec![
            buffer(CheckFileFormat::Par2, &[(3, b"def"), (0, b"abc")]),
            buffer(CheckFileFormat::Par3, &[(0, b"par3")]),
            buffer(CheckFileFormat::Par2, &[(0, b"ab"), (3, b"d")]),
            buffer(CheckFileFormat::Par2, &[]),
        ];
        let VerifyInput::ParIndex {
            par2_buffers,
            par3_buffers,
            skip_file_indices,
        } = (GatheredInput::ParIndex {
            files: files.clone(),
            skip_file_indices: HashSet::from([7]),
        })
        .assemble()
        else {
            panic!("a PAR index stays a PAR index");
        };
        assert_eq!(par2_buffers, [b"abcdef".to_vec()]);
        assert_eq!(par3_buffers, [b"par3".to_vec()]);
        assert_eq!(skip_file_indices, HashSet::from([7]));
        // What the pipeline held is as it was.
        assert_eq!(files[0].assemble(), Some(b"abcdef".to_vec()));

        let VerifyInput::Sfv {
            sfv_buffers,
            skip_file_indices,
        } = (GatheredInput::Sfv {
            files: vec![
                buffer(CheckFileFormat::Sfv, &[(4, b"line"), (0, b"sfv ")]),
                buffer(CheckFileFormat::Sfv, &[(1, b"hole")]),
            ],
            skip_file_indices: HashSet::from([2]),
        })
        .assemble()
        else {
            panic!("an SFV stays an SFV");
        };
        assert_eq!(sfv_buffers, [b"sfv line".to_vec()]);
        assert_eq!(skip_file_indices, HashSet::from([2]));
    }

    #[test]
    fn sfv_verify_adopts_only_matching_crc32() {
        let dir = tempfile::tempdir().unwrap();
        let canonical = std::fs::canonicalize(dir.path()).unwrap();
        let good = vec![0x11u8; 9_000];
        let bad = vec![0x22u8; 9_000];
        let good_crc = crc_turbo::checksum(crc_turbo::CrcAlgorithm::Crc32IsoHdlc, &good) as u32;
        let bad_expected_crc =
            crc_turbo::checksum(crc_turbo::CrcAlgorithm::Crc32IsoHdlc, &bad) as u32 ^ 0xFFFF_FFFF;
        let sfv = format!("good.bin {good_crc:08x}\r\nbad.bin {bad_expected_crc:08x}\r\n");

        std::fs::write(canonical.join("good.bin"), &good).unwrap();
        std::fs::write(canonical.join("bad.bin"), &bad).unwrap();

        let inv = scan_disk_inventory(&Location::local(&canonical)).unwrap();
        let specs = vec![
            (0, "good.bin".to_string(), vec![0]),
            (1, "bad.bin".to_string(), vec![0]),
        ];
        let adopted = verify_candidates_blocking(
            &inv,
            &specs,
            VerifyInput::Sfv {
                sfv_buffers: vec![sfv.into_bytes()],
                skip_file_indices: HashSet::new(),
            },
            &AtomicBool::new(false),
        );
        assert_eq!(adopted.len(), 1);
        assert_eq!(adopted[0].file_index, 0);
    }

    // The stored path must name the folder itself. One that reaches it
    // through a link is refused: the link can be pointed elsewhere later.
    #[cfg(unix)]
    #[test]
    fn scan_refuses_folder_that_does_not_resolve_to_stored_path() {
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let folder = root.join("folder");
        std::fs::create_dir(&folder).unwrap();
        std::fs::write(folder.join("file.bin"), b"hello").unwrap();
        let link = root.join("link");
        std::os::unix::fs::symlink(&folder, &link).unwrap();
        assert!(scan_disk_inventory(&Location::local(&link)).is_none());
        assert!(scan_disk_inventory(&Location::local(&folder)).is_some());
    }
}
