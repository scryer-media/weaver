// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What verifying a clean recovery set of members on disk costs, one way of
// reading at a time: wall time, user and system CPU, the process's peak
// resident size and the reads made. Each way runs in a process of its own,
// so the peak is that way's. Each format's `prepare` writes its set once;
// its other benches read it, warm in the page cache after the first.

use std::collections::BTreeMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use weaver_graph::recovery::{MemberAccess, RepairOutcome, SharedRead};
use weaver_graph::{
    Budget, ByteRange, MemberId, Object, Provenance, Recovery, Storage, VolumeIndex,
};

use super::Job;

pub(crate) const MIB: u64 = 1 << 20;
const FILES: usize = 8;
const FILE_BYTES: u64 = 64 * MIB;

// Where `format`'s set lives: `<FORMAT>_MEASURE_DIR`, or under the
// workspace's target directory.
pub(crate) fn dir(format: &str) -> PathBuf {
    std::env::var_os(format!("{}_MEASURE_DIR", format.to_uppercase())).map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("../../target/{format}-measure")),
        PathBuf::from,
    )
}

fn name(file: usize) -> String {
    format!("m{file}.bin")
}

// Write the members into `dir` and name them, relative to it.
pub(crate) fn write_members(dir: &Path) -> Vec<PathBuf> {
    std::fs::create_dir_all(dir).unwrap();
    (0..FILES)
        .map(|file| {
            let bytes = super::payload(40 + file as u64, FILE_BYTES as usize);
            std::fs::write(dir.join(name(file)), bytes).unwrap();
            PathBuf::from(name(file))
        })
        .collect()
}

// The recovery files in `dir` with extension `ext`, in name order.
pub(crate) fn volumes(dir: &Path, ext: &str) -> Vec<(String, Vec<u8>)> {
    let mut volumes = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|found| found == ext) {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            volumes.push((name, std::fs::read(&path).unwrap()));
        }
    }
    volumes.sort();
    volumes
}

// The members, read from their files with positioned reads.
struct OnDisk {
    files: BTreeMap<MemberId, (Arc<File>, u64)>,
    volumes: BTreeMap<VolumeIndex, Vec<u8>>,
    reads: u64,
    read_bytes: u64,
    shared: Arc<AtomicU64>,
    shared_bytes: Arc<AtomicU64>,
    advised: Arc<AtomicU64>,
    // The range of each damaged member that never arrived.
    holes: BTreeMap<MemberId, ByteRange>,
    writes: u64,
    write_bytes: u64,
}

impl OnDisk {
    fn reaches_hole(&self, member: MemberId, range: ByteRange) -> bool {
        self.holes
            .get(&member)
            .is_some_and(|hole| hole.intersect(range).is_some())
    }
}

// Where a repair bench (`MEASURE_REPAIR` set) loses bytes: 300,000 of
// members 1 and 5, from 10 MiB on, as articles that never came.
fn hole(file: usize) -> Option<ByteRange> {
    let start = 10 * MIB + 123;
    (std::env::var_os("MEASURE_REPAIR").is_some() && (file == 1 || file == 5))
        .then(|| ByteRange::new(start, start + 300_000))
}

// Whether the repair bench is held to whole slices or blocks.
fn whole_only() -> bool {
    std::env::var("MEASURE_REPAIR").is_ok_and(|mode| mode == "whole")
}

// The test switch of a format: hold its repairs to whole slices or blocks,
// and whether its last repair went by columns.
pub(crate) struct Switches {
    pub(crate) whole: fn(bool),
    pub(crate) columns: fn() -> bool,
}

struct Handle(Arc<File>, Arc<AtomicU64>, Arc<AtomicU64>, Arc<AtomicU64>);

impl SharedRead for Handle {
    fn read_at(&self, offset: u64, into: &mut [u8]) -> bool {
        self.1.fetch_add(1, Ordering::Relaxed);
        self.2.fetch_add(into.len() as u64, Ordering::Relaxed);
        self.0.read_exact_at(into, offset).is_ok()
    }

    fn advise(&self, offset: u64, len: u64) -> bool {
        self.3.fetch_add(1, Ordering::Relaxed);
        advise(&self.0, offset, len)
    }
}

// Readahead advice, as the server gives it: on macOS only, where these
// benches run; elsewhere none.
fn advise(file: &File, offset: u64, len: u64) -> bool {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        let advice = libc::radvisory {
            ra_offset: offset as libc::off_t,
            ra_count: len.min(i32::MAX as u64) as libc::c_int,
        };
        // SAFETY: the descriptor is open while `file` is borrowed, and
        // `advice` outlives the call, which only reads it.
        unsafe { libc::fcntl(file.as_raw_fd(), libc::F_RDADVISE, &advice) != -1 }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (file, offset, len);
        false
    }
}

impl MemberAccess for OnDisk {
    fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.reads += 1;
        self.read_bytes += range.len();
        if self.reaches_hole(member, range) {
            return false;
        }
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

    fn shared(&mut self, member: MemberId, ranges: &[ByteRange]) -> Option<Box<dyn SharedRead>> {
        if ranges.iter().any(|range| self.reaches_hole(member, *range)) {
            return None;
        }
        let (file, _) = self.files.get(&member)?;
        Some(Box::new(Handle(
            Arc::clone(file),
            Arc::clone(&self.shared),
            Arc::clone(&self.shared_bytes),
            Arc::clone(&self.advised),
        )))
    }

    fn advise(&self, member: MemberId, range: ByteRange) -> bool {
        self.advised.fetch_add(1, Ordering::Relaxed);
        self.files
            .get(&member)
            .is_some_and(|(file, _)| advise(file, range.start, range.len()))
    }

    fn write_repaired(&mut self, _member: MemberId, _offset: u64, bytes: &[u8]) {
        self.writes += 1;
        self.write_bytes += bytes.len() as u64;
    }

    fn length(&self, member: MemberId) -> Option<u64> {
        self.files.get(&member).map(|(_, len)| *len)
    }

    fn arrived(&self, member: MemberId, range: ByteRange, out: &mut Vec<ByteRange>) {
        match self
            .holes
            .get(&member)
            .and_then(|hole| hole.intersect(range))
        {
            Some(gone) => {
                for run in [
                    ByteRange::new(range.start, gone.start),
                    ByteRange::new(gone.end, range.end),
                ] {
                    if !run.is_empty() {
                        out.push(run);
                    }
                }
            }
            None => out.push(range),
        }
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
    user_us: u64,
    sys_us: u64,
    peak_bytes: u64,
}

fn usage() -> Usage {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `ru` is a valid, writable rusage.
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    let micros = |tv: libc::timeval| tv.tv_sec as u64 * 1_000_000 + tv.tv_usec as u64;
    Usage {
        user_us: micros(ru.ru_utime),
        sys_us: micros(ru.ru_stime),
        // Bytes on macOS, kibibytes elsewhere.
        peak_bytes: if cfg!(target_os = "macos") {
            ru.ru_maxrss as u64
        } else {
            ru.ru_maxrss as u64 * 1024
        },
    }
}

// Verify the members in `dir` with `job`, which holds their set's recovery
// files, `pool` threads wide or on the test's own thread for `None`, the
// members on `storage`, and say what it cost.
pub(crate) fn measure<O: Object + Recovery>(
    label: &str,
    dir: &Path,
    mut job: Job<O>,
    pool: Option<usize>,
    storage: Storage,
    switches: Switches,
) {
    let mut access = OnDisk {
        files: BTreeMap::new(),
        volumes: job.store.volumes.clone(),
        reads: 0,
        read_bytes: 0,
        shared: Arc::default(),
        shared_bytes: Arc::default(),
        advised: Arc::default(),
        holes: BTreeMap::new(),
        writes: 0,
        write_bytes: 0,
    };
    for file in 0..FILES {
        let path = dir.join(name(file));
        let opened = File::open(&path).unwrap();
        let len = opened.metadata().unwrap().len();
        let mut head = vec![0; 64 << 10];
        opened.read_exact_at(&mut head, 0).unwrap();
        let member = job.namespace.announce(&name(file), Some(len));
        job.arrive(member, 0, &head, Provenance::Fresh);
        let came: Vec<ByteRange> = match hole(file) {
            Some(gone) => {
                access.holes.insert(member, gone);
                vec![ByteRange::new(0, gone.start), ByteRange::new(gone.end, len)]
            }
            None => vec![ByteRange::new(0, len)],
        };
        if let Some(record) = job.namespace.get_mut(member) {
            for range in came {
                record.coverage.write(range, Provenance::Fresh);
            }
        }
        access.files.insert(member, (Arc::new(opened), len));
    }
    job.object.bind(&mut job.namespace, &mut Vec::new());
    // The repair grant: `MEASURE_GRANT_MIB`, or the Balanced profile's cap.
    let grant = std::env::var("MEASURE_GRANT_MIB")
        .ok()
        .and_then(|mib| mib.parse::<u64>().ok())
        .unwrap_or(512);
    let budget = Budget {
        memory_bytes: Some(grant * MIB),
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
    let whole = whole_only();
    let run = || {
        (switches.whole)(whole);
        let outcome = job.object.repair(&mut access, budget);
        (outcome, (switches.columns)())
    };
    let (outcome, columns) = match &pool {
        Some(pool) => pool.install(run),
        None => run(),
    };
    let wall = began.elapsed();
    let after = usage();
    let label = if std::env::var_os("MEASURE_REPAIR").is_some() {
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{outcome:?}"
        );
        // Held to whole slices, a repair never goes by columns; otherwise
        // the plan picks columns only where it estimates them cheaper.
        assert!(!(whole && columns), "repaired by columns");
        format!(
            "{label}, repair by {}, {} writes of {} B",
            if columns { "columns" } else { "whole slices" },
            access.writes,
            access.write_bytes
        )
    } else {
        assert_eq!(outcome, RepairOutcome::Clean);
        label.to_owned()
    };
    let user = after.user_us - before.user_us;
    let sys = after.sys_us - before.sys_us;
    println!(
        "{label}, grant {grant} MiB: wall {:.1} ms, user {:.1} ms, sys {:.1} ms (cpu/wall {:.2}), \
         peak rss {:.1} MiB (before {:.1} MiB), reads {} of {:.1} MiB + shared {} of {:.1} MiB, advised {}",
        wall.as_secs_f64() * 1e3,
        user as f64 / 1e3,
        sys as f64 / 1e3,
        (user + sys) as f64 / 1e6 / wall.as_secs_f64(),
        after.peak_bytes as f64 / MIB as f64,
        before.peak_bytes as f64 / MIB as f64,
        access.reads,
        access.read_bytes as f64 / MIB as f64,
        access.shared.load(Ordering::Relaxed),
        access.shared_bytes.load(Ordering::Relaxed) as f64 / MIB as f64,
        access.advised.load(Ordering::Relaxed),
    );
}

// The default repair pool's width on this machine.
pub(crate) fn wide() -> usize {
    std::thread::available_parallelism().map_or(2, |threads| threads.get().saturating_sub(1).max(2))
}

// The four ways each format's benches run: one member at a time on the
// test's own thread, and one at a time or side by side inside a pool of
// four and of the default width.
macro_rules! measure_benches {
    ($run:expr) => {
        #[test]
        #[ignore = "bench: verifies the prepared set one member at a time, no pool"]
        fn serial() {
            $run("serial", None, weaver_graph::Storage::Unknown);
        }

        #[test]
        #[ignore = "bench: verifies the prepared set one member at a time inside a pool of 4"]
        fn pool_4_one_at_a_time() {
            $run(
                "pool 4, one at a time",
                Some(4),
                weaver_graph::Storage::Rotating,
            );
        }

        #[test]
        #[ignore = "bench: verifies the prepared set side by side inside a pool of 4"]
        fn pool_4_side_by_side() {
            $run(
                "pool 4, side by side",
                Some(4),
                weaver_graph::Storage::Flash,
            );
        }

        #[test]
        #[ignore = "bench: verifies the prepared set one member at a time inside the default pool"]
        fn pool_default_one_at_a_time() {
            let threads = $crate::testing::measure::wide();
            $run(
                &format!("pool {threads}, one at a time"),
                Some(threads),
                weaver_graph::Storage::Rotating,
            );
        }

        #[test]
        #[ignore = "bench: verifies the prepared set side by side inside the default pool"]
        fn pool_default_side_by_side() {
            let threads = $crate::testing::measure::wide();
            $run(
                &format!("pool {threads}, side by side"),
                Some(threads),
                weaver_graph::Storage::Flash,
            );
        }
    };
}

pub(crate) use measure_benches;
