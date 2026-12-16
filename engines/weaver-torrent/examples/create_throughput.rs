// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Throughput of making a torrent, and the ceilings it is held against.
//
//   cargo run --release --example create_throughput -- hash [threads]
//   cargo run --release --example create_throughput -- leaf
//   cargo run --release --example create_throughput -- read <path> <slice bytes> [nocache]
//   cargo run --release --example create_throughput -- read-par <path> <threads>
//   cargo run --release --example create_throughput -- make <path> <v1|v2|hybrid> <piece|auto> <threads> [nohints] [inorder]
//   cargo run --release --example create_throughput -- gen-file <path> <GiB>
//   cargo run --release --example create_throughput -- gen-tree <dir> <files>
//   cargo run --release --example create_throughput -- torrent <path> <v1|v2|hybrid> <piece|0> <out>
//       [-p] [-t TIER URL]... [-w URL]... [-c COMMENT] [-C CREATOR] [-s SOURCE] [-d DATE]

use std::hint::black_box;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use weaver_torrent::core::merkle::{self, BLOCK_SIZE};
use weaver_torrent::create::{
    HashRun, NoHints, ReadHints, SourceReads, Stop, TorrentFormat, TorrentMeta, finish, hash,
    list_source, plan,
};
use weaver_torrent::sha1w::{ISha1, ISha256, Sha1, Sha256};
use weaver_torrent::storage::ReadTurns;

const GB: f64 = 1e9;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("hash") => hash_ceiling(args.get(1).map_or(1, |t| t.parse().unwrap())),
        Some("leaf") => leaf_cost(),
        Some("read") => read_ceiling(
            Path::new(&args[1]),
            args[2].parse().unwrap(),
            args.get(3).is_some_and(|a| a == "nocache"),
        ),
        Some("read-par") => read_parallel(Path::new(&args[1]), args[2].parse().unwrap()),
        Some("make") => make(
            Path::new(&args[1]),
            &args[2],
            &args[3],
            args[4].parse().unwrap(),
            args.get(5).is_some_and(|a| a == "nohints"),
        ),
        Some("gen-file") => gen_file(Path::new(&args[1]), args[2].parse().unwrap(), false),
        // Written past the cache, so a read of it reaches the disk.
        Some("gen-cold") => gen_file(Path::new(&args[1]), args[2].parse().unwrap(), true),
        Some("gen-tree") => gen_tree(Path::new(&args[1]), args[2].parse().unwrap()),
        Some("torrent") => torrent(&args[1..]),
        _ => eprintln!("see the header for the commands"),
    }
}

// Best GB/s of `f` over a 256 KiB buffer (the check's slice), per thread,
// and summed over `threads` threads each hashing its own buffer.
fn lane(threads: usize, f: fn(&[u8])) -> (f64, f64) {
    let rates: Vec<f64> = std::thread::scope(|s| {
        let all: Vec<_> = (0..threads)
            .map(|t| {
                s.spawn(move || {
                    let buf: Vec<u8> = (0..256 << 10).map(|i| (i * 31 + t) as u8).collect();
                    for _ in 0..64 {
                        f(black_box(&buf));
                    }
                    let mut best = 0f64;
                    for _ in 0..5 {
                        let t = Instant::now();
                        let mut bytes = 0usize;
                        while t.elapsed() < Duration::from_millis(400) {
                            for _ in 0..16 {
                                f(black_box(&buf));
                            }
                            bytes += 16 * buf.len();
                        }
                        best = best.max(bytes as f64 / t.elapsed().as_secs_f64() / GB);
                    }
                    best
                })
            })
            .collect();
        all.into_iter().map(|h| h.join().unwrap()).collect()
    });
    (rates[0], rates.iter().sum())
}

fn sha1(buf: &[u8]) {
    let mut h = Sha1::new();
    h.update(buf);
    black_box(h.finish());
}

fn sha256(buf: &[u8]) {
    let mut h = Sha256::new();
    h.update(buf);
    black_box(h.finish());
}

// What a hybrid piece costs: SHA-1 over the slice, then SHA-256 per block.
fn hybrid(buf: &[u8]) {
    sha1(buf);
    for block in buf.chunks(BLOCK_SIZE as usize) {
        black_box(merkle::hash_block(block));
    }
}

fn v2_blocks(buf: &[u8]) {
    for block in buf.chunks(BLOCK_SIZE as usize) {
        black_box(merkle::hash_block(block));
    }
}

fn hash_ceiling(threads: usize) {
    for (name, f) in [
        ("sha1", sha1 as fn(&[u8])),
        ("sha256-whole", sha256),
        ("sha256-16k-blocks", v2_blocks),
        ("sha1+sha256-blocks", hybrid),
    ] {
        let (one, sum) = lane(threads, f);
        println!("{name}\tthreads={threads}\tfirst={one:.3}\tsum={sum:.3} GB/s");
    }
}

// The cost of a 16 KiB leaf, and of the piece roots above them.
fn leaf_cost() {
    let block = vec![7u8; BLOCK_SIZE as usize];
    let n = 200_000;
    let t = Instant::now();
    let mut leaves = Vec::with_capacity(1024);
    for i in 0..n {
        let h = merkle::hash_block(black_box(&block));
        if i < 1024 {
            leaves.push(h);
        }
    }
    let per_leaf = t.elapsed().as_nanos() as f64 / n as f64;
    println!(
        "leaf\t{per_leaf:.0} ns per 16 KiB block ({:.3} GB/s)",
        BLOCK_SIZE as f64 / per_leaf
    );
    for piece in [16u64 << 10, 1 << 20, 16 << 20] {
        let blocks = (piece / BLOCK_SIZE) as usize;
        let layer = &leaves[..blocks.min(1024)];
        let reps = (4_000_000 / blocks).max(1);
        let t = Instant::now();
        for _ in 0..reps {
            if blocks <= 1024 {
                black_box(merkle::piece_root(black_box(layer), piece * 4, piece));
            }
        }
        let per_piece = t.elapsed().as_nanos() as f64 / reps as f64;
        println!(
            "root\tpiece={piece}\t{per_piece:.0} ns per piece, {:.1} ns per block ({:.2}% of a leaf)",
            per_piece / blocks as f64,
            100.0 * per_piece / blocks as f64 / per_leaf
        );
    }
}

#[cfg(target_os = "macos")]
mod cache {
    use std::fs::File;
    use std::os::fd::AsRawFd;

    unsafe extern "C" {
        fn fcntl(fd: i32, cmd: i32, ...) -> i32;
    }
    const F_NOCACHE: i32 = 48;
    const F_RDADVISE: i32 = 44;

    #[repr(C)]
    struct Radvisory {
        offset: i64,
        count: i32,
    }

    pub fn skip(file: &File) {
        unsafe { fcntl(file.as_raw_fd(), F_NOCACHE, 1) };
    }

    pub fn will_read(file: &File, offset: u64, len: u64) {
        let advice = Radvisory {
            offset: offset as i64,
            count: len.min(i32::MAX as u64) as i32,
        };
        unsafe { fcntl(file.as_raw_fd(), F_RDADVISE, &advice as *const Radvisory) };
    }
}

// Elsewhere the cache is used as it comes: `nocache` and the hints do
// nothing.
#[cfg(not(target_os = "macos"))]
mod cache {
    use std::fs::File;

    pub fn skip(_: &File) {}

    pub fn will_read(_: &File, _: u64, _: u64) {}
}

#[cfg(not(windows))]
fn read_exact_at(file: &std::fs::File, buf: &mut [u8], at: u64) {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, at).unwrap();
}

#[cfg(windows)]
fn read_exact_at(file: &std::fs::File, mut buf: &mut [u8], mut at: u64) {
    while !buf.is_empty() {
        let read = std::os::windows::fs::FileExt::seek_read(file, buf, at).unwrap();
        assert!(read > 0, "the file ended early");
        buf = &mut buf[read..];
        at += read as u64;
    }
}

// The read-ahead hint the server gives, as macOS takes it.
struct Advise;

impl ReadHints for Advise {
    fn will_read(&self, file: &std::fs::File, offset: u64, len: u64) {
        cache::will_read(file, offset, len);
    }
}

// The files of `path`, in the order a torrent lays them out, read front to
// back in `slice`-byte reads at offsets, as the check reads them; no hash.
fn read_ceiling(path: &Path, slice: usize, nocache: bool) {
    let listing = list_source(path, false).unwrap();
    let p = plan(&listing, TorrentFormat::V1, Some(1 << 20)).unwrap();
    let mut buf = vec![0u8; slice];
    let t = Instant::now();
    let mut bytes = 0u64;
    for entry in p.files() {
        let disk = &listing.files[entry.source.unwrap()].disk;
        let file = std::fs::File::open(disk).unwrap();
        if nocache {
            cache::skip(&file);
        }
        let mut at = 0u64;
        while at < entry.length {
            let take = (entry.length - at).min(slice as u64) as usize;
            read_exact_at(&file, &mut buf[..take], at);
            black_box(&buf[..take]);
            at += take as u64;
        }
        bytes += entry.length;
    }
    let s = t.elapsed().as_secs_f64();
    println!(
        "read\tslice={slice}\tnocache={nocache}\t{:.2} GiB in {s:.2} s\t{:.3} GB/s",
        bytes as f64 / (1u64 << 30) as f64,
        bytes as f64 / s / GB
    );
}

// A bare read of every file on `threads` threads, each claiming the next
// 256 KiB of the payload from one cursor and reading it with its own
// handle: the read ceiling of reading in parallel.
fn read_parallel(path: &Path, threads: usize) {
    const SLICE: u64 = 256 << 10;
    let listing = list_source(path, false).unwrap();
    let p = plan(&listing, TorrentFormat::V1, Some(1 << 20)).unwrap();
    // Each file's chunks, in order: (file, offset, length).
    let mut chunks = Vec::new();
    for entry in p.files() {
        let disk = listing.files[entry.source.unwrap()].disk.clone();
        let mut at = 0;
        while at < entry.length {
            chunks.push((
                chunks.len(),
                disk.clone(),
                at,
                (entry.length - at).min(SLICE),
            ));
            at += SLICE;
        }
    }
    let cursor = std::sync::atomic::AtomicUsize::new(0);
    let t = Instant::now();
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                let mut buf = vec![0u8; SLICE as usize];
                let mut open: Option<(std::path::PathBuf, std::fs::File)> = None;
                loop {
                    let i = cursor.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some((_, disk, at, len)) = chunks.get(i) else {
                        break;
                    };
                    if open.as_ref().is_none_or(|(d, _)| d != disk) {
                        open = Some((disk.clone(), std::fs::File::open(disk).unwrap()));
                    }
                    let file = &open.as_ref().unwrap().1;
                    read_exact_at(file, &mut buf[..*len as usize], *at);
                    black_box(&buf[..*len as usize]);
                }
            });
        }
    });
    let s = t.elapsed().as_secs_f64();
    let bytes = listing.total();
    println!(
        "read-par\tthreads={threads}\t{:.2} GiB in {s:.2} s\t{:.3} GB/s",
        bytes as f64 / (1u64 << 30) as f64,
        bytes as f64 / s / GB
    );
}

fn make(path: &Path, format: &str, piece: &str, threads: usize, nohints: bool) {
    let format = match format {
        "v1" => TorrentFormat::V1,
        "v2" => TorrentFormat::V2,
        _ => TorrentFormat::Hybrid,
    };
    let piece = (piece != "auto").then(|| piece.parse::<u32>().unwrap());
    let progress = AtomicU64::new(0);
    let stop = Stop::new();
    let t = Instant::now();
    let listing = list_source(path, false).unwrap();
    let listed = t.elapsed();
    let p = match plan(&listing, format, piece) {
        Ok(p) => p,
        Err(e) => {
            println!("make\trefused: {e}");
            return;
        }
    };
    let h = Instant::now();
    let run = HashRun {
        threads,
        reads: match std::env::args().any(|a| a == "inorder") {
            true => SourceReads::InOrder,
            false => SourceReads::AtOnce,
        },
        read_turns: ReadTurns::private(),
        progress: &progress,
        stop: &stop,
        hints: match nohints {
            true => &NoHints,
            false => &Advise,
        },
    };
    let hashes = hash(&listing, &p, &run).unwrap();
    let hashed = h.elapsed();
    let f = Instant::now();
    let made = finish(&listing, &p, &TorrentMeta::default(), &hashes).unwrap();
    let finished = f.elapsed();
    let all = t.elapsed().as_secs_f64();
    println!(
        "make\t{format:?}\tpiece={}\tthreads={threads}\tpayload={}\twall={all:.3}s\tlist={:.3}s\thash={:.3}s\tfinish={:.3}s\t{:.3} GB/s\ttorrent={} B\thashed={}\thints={}",
        p.piece_length,
        listing.total(),
        listed.as_secs_f64(),
        hashed.as_secs_f64(),
        finished.as_secs_f64(),
        listing.total() as f64 / all / GB,
        made.torrent_bytes().len(),
        p.total,
        !nohints
    );
}

// Bytes that do not compress: a xorshift stream.
fn fill(buf: &mut [u8], seed: &mut u64) {
    for chunk in buf.chunks_mut(8) {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        chunk.copy_from_slice(&seed.to_le_bytes()[..chunk.len()]);
    }
}

fn write_file(path: &Path, len: u64, seed: &mut u64, buf: &mut [u8], nocache: bool) {
    let raw = std::fs::File::create(path).unwrap();
    if nocache {
        cache::skip(&raw);
    }
    let mut file = std::io::BufWriter::with_capacity(8 << 20, raw);
    let mut left = len;
    while left > 0 {
        let take = left.min(buf.len() as u64) as usize;
        fill(&mut buf[..take], seed);
        file.write_all(&buf[..take]).unwrap();
        left -= take as u64;
    }
    file.flush().unwrap();
}

fn gen_file(path: &Path, gib: u64, nocache: bool) {
    let mut buf = vec![0u8; 8 << 20];
    write_file(
        path,
        gib << 30,
        &mut 0x9e37_79b9_7f4a_7c15,
        &mut buf,
        nocache,
    );
}

// `files` files in 100 folders: 60% 1-64 KiB, 30% 64 KiB-1 MiB, 10%
// 1-4 MiB, sizes not block aligned.
fn gen_tree(dir: &Path, files: usize) {
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut buf = vec![0u8; 4 << 20];
    let mut total = 0u64;
    for i in 0..files {
        let folder = dir.join(format!("d{:03}", i % 100));
        std::fs::create_dir_all(&folder).unwrap();
        let mut r = [0u8; 8];
        fill(&mut r, &mut seed);
        let r = u64::from_le_bytes(r);
        let len = match r % 10 {
            0..=5 => 1024 + r % (63 << 10),
            6..=8 => (64 << 10) + r % (960 << 10),
            _ => (1 << 20) + r % (3 << 20),
        };
        write_file(
            &folder.join(format!("f{i:06}.bin")),
            len,
            &mut seed,
            &mut buf,
            false,
        );
        total += len;
    }
    println!(
        "tree\t{files} files\t{:.2} GiB",
        total as f64 / (1u64 << 30) as f64
    );
}

// Writes the torrent of `path` with the fields given, to set beside one
// another client made from the same inputs.
fn torrent(args: &[String]) {
    let format = match args[1].as_str() {
        "v1" => TorrentFormat::V1,
        "v2" => TorrentFormat::V2,
        _ => TorrentFormat::Hybrid,
    };
    let piece = Some(args[2].parse::<u32>().unwrap()).filter(|p| *p != 0);
    let mut meta = TorrentMeta {
        created_by: Some("libtorrent".into()),
        ..Default::default()
    };
    let mut i = 4;
    while i < args.len() {
        let next = |n: usize| args[i + n].clone();
        match args[i].as_str() {
            "-p" => meta.private = true,
            "-t" => {
                let tier: usize = next(1).parse().unwrap();
                if meta.trackers.len() <= tier {
                    meta.trackers.resize(tier + 1, Vec::new());
                }
                meta.trackers[tier].push(next(2));
                i += 2;
            }
            "-w" => {
                meta.web_seeds.push(next(1));
                i += 1;
            }
            "-c" => {
                meta.comment = Some(next(1));
                i += 1;
            }
            "-C" => {
                meta.created_by = Some(next(1)).filter(|c| !c.is_empty());
                i += 1;
            }
            "-s" => {
                meta.source = Some(next(1));
                i += 1;
            }
            "-d" => {
                meta.creation_date = Some(next(1).parse().unwrap()).filter(|d| *d != 0);
                i += 1;
            }
            other => panic!("unknown option {other}"),
        }
        i += 1;
    }
    let listing = list_source(Path::new(&args[0]), false).unwrap();
    let p = plan(&listing, format, piece).unwrap();
    let (progress, stop) = (AtomicU64::new(0), Stop::new());
    let run = HashRun {
        threads: 8,
        reads: SourceReads::AtOnce,
        read_turns: ReadTurns::private(),
        progress: &progress,
        stop: &stop,
        hints: &NoHints,
    };
    let hashes = hash(&listing, &p, &run).unwrap();
    let made = finish(&listing, &p, &meta, &hashes).unwrap();
    std::fs::write(&args[3], made.torrent_bytes()).unwrap();
    println!(
        "piece={} bytes={}",
        p.piece_length,
        made.torrent_bytes().len()
    );
}
