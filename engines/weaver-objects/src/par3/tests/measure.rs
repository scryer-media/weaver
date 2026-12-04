// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What verifying a clean PAR3 set of members on disk costs, one way of
// reading at a time: wall time, user and system CPU, the process's peak
// resident size and the reads made. Each way runs in a process of its own,
// so the peak is that way's. `prepare` writes the set once; the others read
// it, warm in the page cache after the first.
//
//   cargo nextest run -p weaver-objects --run-ignored only -E 'test(par3::tests::measure::prepare)'
//   cargo nextest run -p weaver-objects --run-ignored only -E 'test(par3::tests::measure::)' --no-capture

use std::collections::BTreeMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use weaver_graph::recovery::{MemberAccess, RepairOutcome, SharedRead};
use weaver_graph::{Budget, ByteRange, MemberId, Provenance, Recovery, Storage, VolumeIndex};

use super::{bind, job};

const MIB: u64 = 1 << 20;
const FILES: usize = 8;
const FILE_BYTES: u64 = 64 * MIB;
const BLOCK: u64 = 256 << 10;

fn dir() -> PathBuf {
    std::env::var_os("PAR3_MEASURE_DIR").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/par3-measure"),
        PathBuf::from,
    )
}

fn name(file: usize) -> String {
    format!("m{file}.bin")
}

#[test]
#[ignore = "bench: writes a 512 MiB PAR3 set for the measurements"]
fn prepare() {
    use par3_rs::create::{CreateOptions, InputSpec, RecoveryAmount, create};
    let dir = dir();
    std::fs::create_dir_all(&dir).unwrap();
    let mut inputs = Vec::new();
    for file in 0..FILES {
        let bytes = crate::testing::payload(40 + file as u64, FILE_BYTES as usize);
        std::fs::write(dir.join(name(file)), bytes).unwrap();
        inputs.push(PathBuf::from(name(file)));
    }
    create(
        &InputSpec::new(&dir, &inputs),
        &dir.join("set.par3"),
        &CreateOptions::default()
            .with_block_size(BLOCK)
            .with_recovery(RecoveryAmount::Blocks(8)),
    )
    .unwrap();
}

// The members, read from their files with positioned reads.
struct OnDisk {
    files: BTreeMap<MemberId, (Arc<File>, u64)>,
    volumes: BTreeMap<VolumeIndex, Vec<u8>>,
    reads: u64,
    shared: Arc<AtomicU64>,
}

struct Handle(Arc<File>, Arc<AtomicU64>);

impl SharedRead for Handle {
    fn read_at(&self, offset: u64, into: &mut [u8]) -> bool {
        self.1.fetch_add(1, Ordering::Relaxed);
        self.0.read_exact_at(into, offset).is_ok()
    }
}

impl MemberAccess for OnDisk {
    fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.reads += 1;
        let Some((file, _)) = self.files.get(&member) else {
            return false;
        };
        let start = into.len();
        into.resize(start + range.len() as usize, 0);
        let read = file.read_exact_at(&mut into[start..], range.start).is_ok();
        if !read {
            into.truncate(start);
        }
        read
    }

    fn shared(&mut self, member: MemberId, _ranges: &[ByteRange]) -> Option<Box<dyn SharedRead>> {
        let (file, _) = self.files.get(&member)?;
        Some(Box::new(Handle(Arc::clone(file), Arc::clone(&self.shared))))
    }

    fn write_repaired(&mut self, _member: MemberId, _offset: u64, _bytes: &[u8]) {}

    fn length(&self, member: MemberId) -> Option<u64> {
        self.files.get(&member).map(|(_, len)| *len)
    }

    fn arrived(&self, _member: MemberId, range: ByteRange, out: &mut Vec<ByteRange>) {
        out.push(range);
    }

    fn read_volume(&mut self, volume: VolumeIndex, range: ByteRange, into: &mut Vec<u8>) -> bool {
        let Some(bytes) = self.volumes.get(&volume) else {
            return false;
        };
        let end = range.end.min(bytes.len() as u64) as usize;
        match bytes.get(range.start as usize..end) {
            Some(piece) => {
                into.extend_from_slice(piece);
                true
            }
            None => false,
        }
    }
}

struct Usage {
    cpu_us: u64,
    peak_bytes: u64,
}

fn usage() -> Usage {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `ru` is a valid, writable rusage.
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    let micros = |tv: libc::timeval| tv.tv_sec as u64 * 1_000_000 + tv.tv_usec as u64;
    Usage {
        cpu_us: micros(ru.ru_utime) + micros(ru.ru_stime),
        // Bytes on macOS, kibibytes elsewhere.
        peak_bytes: if cfg!(target_os = "macos") {
            ru.ru_maxrss as u64
        } else {
            ru.ru_maxrss as u64 * 1024
        },
    }
}

// Verify the set `pool` threads wide, or on the test's own thread for
// `None`, its members on `storage`, and say what it cost.
fn measure(label: &str, pool: Option<usize>, storage: Storage) {
    let dir = dir();
    let mut volumes = Vec::new();
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "par3") {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            volumes.push((name, std::fs::read(&path).unwrap()));
        }
    }
    volumes.sort();
    let mut job = job(&volumes);
    let mut access = OnDisk {
        files: BTreeMap::new(),
        volumes: job.store.volumes.clone(),
        reads: 0,
        shared: Arc::default(),
    };
    for file in 0..FILES {
        let path = dir.join(name(file));
        let opened = File::open(&path).unwrap();
        let len = opened.metadata().unwrap().len();
        let mut head = vec![0; 64 << 10];
        opened.read_exact_at(&mut head, 0).unwrap();
        let member = job.namespace.announce(&name(file), Some(len));
        job.arrive(member, 0, &head, Provenance::Fresh);
        if let Some(record) = job.namespace.get_mut(member) {
            record
                .coverage
                .write(ByteRange::new(0, len), Provenance::Fresh);
        }
        access.files.insert(member, (Arc::new(opened), len));
    }
    bind(&mut job);
    let budget = Budget {
        threads: pool.unwrap_or(1),
        storage,
        ..Budget::default()
    };
    let pool = pool.map(|threads| {
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .unwrap()
    });
    let before = usage();
    let began = Instant::now();
    let outcome = match &pool {
        Some(pool) => pool.install(|| job.object.repair(&mut access, budget)),
        None => job.object.repair(&mut access, budget),
    };
    let wall = began.elapsed();
    let after = usage();
    assert_eq!(outcome, RepairOutcome::Clean);
    let cpu = after.cpu_us - before.cpu_us;
    println!(
        "{label}: wall {:.1} ms, cpu {:.1} ms (cpu/wall {:.2}), peak rss {:.1} MiB \
         (before {:.1} MiB), reads {} + shared {}",
        wall.as_secs_f64() * 1e3,
        cpu as f64 / 1e3,
        cpu as f64 / 1e6 / wall.as_secs_f64(),
        after.peak_bytes as f64 / MIB as f64,
        before.peak_bytes as f64 / MIB as f64,
        access.reads,
        access.shared.load(Ordering::Relaxed),
    );
}

fn wide() -> usize {
    std::thread::available_parallelism().map_or(2, |threads| threads.get().saturating_sub(1).max(2))
}

#[test]
#[ignore = "bench: verifies the prepared set one member at a time, 1 MiB reads, no pool"]
fn serial_1mib() {
    measure("serial 1 MiB", None, Storage::Unknown);
}

#[test]
#[ignore = "bench: verifies the prepared set one member at a time inside a pool of 4"]
fn pool_4_one_at_a_time() {
    measure("pool 4, one at a time", Some(4), Storage::Rotating);
}

#[test]
#[ignore = "bench: verifies the prepared set side by side inside a pool of 4"]
fn pool_4_side_by_side() {
    measure("pool 4, side by side", Some(4), Storage::Flash);
}

#[test]
#[ignore = "bench: verifies the prepared set one member at a time inside the default repair pool"]
fn pool_default_one_at_a_time() {
    let threads = wide();
    measure(
        &format!("pool {threads}, one at a time"),
        Some(threads),
        Storage::Rotating,
    );
}

#[test]
#[ignore = "bench: verifies the prepared set side by side inside the default repair pool"]
fn pool_default_side_by_side() {
    let threads = wide();
    measure(
        &format!("pool {threads}, side by side"),
        Some(threads),
        Storage::Flash,
    );
}
