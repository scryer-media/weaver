// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::pipeline::graph::job::GraphError;
use crate::pipeline::graph::limits::Device;
use crate::pipeline::graph::namespace::WriteError;
use bytes::Bytes;
use std::sync::atomic::Ordering;
use weaver_graph::holds::Location;
use weaver_graph::recovery::MemberAccess;
use weaver_graph::{ByteRange, Coverage, Provenance};
use weaver_server_disk::store::Location as Place;

// A loan with nothing taken, working in `dir`.
fn bare(dir: &std::path::Path) -> Lent {
    Lent {
        namespace: NodeId(1),
        set: NodeId(2),
        recovery: Some(NodeId(2)),
        defer_holds: false,
        scratch_read: None,
        held_scratch: BTreeMap::new(),
        settled: None,
        scratch_later: BTreeMap::new(),
        unwritten: false,
        internal: Place::local(dir),
        gone: std::cell::Cell::new(false),
        members: BTreeMap::new(),
        homes: BTreeMap::new(),
        usage: RefCell::default(),
        postings: BTreeMap::new(),
        shelves: BTreeMap::new(),
        volumes: BTreeMap::new(),
        window: None,
        open: RefCell::new(None),
        reads: 0,
        shared_reads: Default::default(),
        repaired: Repaired::again(&Place::local(dir), NodeId(2)).expect("an output"),
        found: Vec::new(),
        diagnostics: Vec::new(),
        shutdown: Shutdown::default(),
        withheld: BTreeSet::new(),
        vouched: BTreeSet::new(),
        working: None,
        reading: RefCell::default(),
        stop: Arc::default(),
        timing: RefCell::default(),
    }
}

// A repair or replay waiting for a read turn that the volume's other
// readers hold ends when its job stops the loan: the read is not made,
// and the loan reads as stopped, so nothing it came to stands. On solid
// state and on a spinning volume alike.
#[test]
fn a_loan_waiting_for_a_turn_ends_when_its_job_stops_it() {
    use weaver_server_disk::operations::disk::StorageKind;
    for kind in [StorageKind::Solid, StorageKind::Rotational] {
        let dir = tempfile::tempdir().expect("a working directory");
        let volume = Arc::new(Volume::new(None, "test".to_owned()));
        let reads = volume.reads(|| kind);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let every = runtime
            .block_on(Arc::clone(reads.turns()).acquire_many_owned(reads.readers() as u32))
            .unwrap();
        let lent = bare(dir.path());
        assert!(!lent.stopped());
        let stop = lent.stop();
        let waiting = {
            let volume = Arc::clone(&volume);
            std::thread::spawn(move || {
                let read = lent.in_turn(Some(&volume), || "stopped", || "read");
                (read, lent.stopped())
            })
        };
        stop.await_waiters(1);
        stop.raise();
        assert_eq!(waiting.join().unwrap(), ("stopped", true), "{kind:?}");
        drop(every);
        assert_eq!(
            reads.turns().available_permits(),
            reads.readers(),
            "{kind:?}"
        );
    }
}

// The working directory going under a loan is found when the disk refuses it
// something: a file held open reads on until then, and the write refused
// for it is no failure of the repair's.
#[cfg(unix)]
#[test]
fn a_loan_finds_its_directory_gone_when_the_disk_refuses_it() {
    let dir = tempfile::tempdir().expect("a working directory");
    let working = dir.path().join("job");
    std::fs::create_dir(&working).unwrap();
    let path = working.join("member.bin");
    std::fs::write(&path, [7u8; 64]).unwrap();
    let mut lent = bare(&working);
    let member = MemberId(0);
    let mut coverage = Coverage::default();
    coverage.write(ByteRange::new(0, 64), Provenance::Fresh);
    lent.members.insert(
        (NodeId(1), member),
        Taken::in_file(Place::local(&path), 64, coverage, Vec::new()),
    );
    let mut read = Vec::new();
    assert!(lent.read(member, ByteRange::new(0, 8), &mut read));
    std::fs::remove_dir_all(&working).unwrap();
    assert!(lent.read(member, ByteRange::new(8, 16), &mut read));
    assert!(!lent.stopped());
    lent.write_repaired(member, 0, b"rebuilt");
    assert!(lent.stopped());
    assert!(lent.gone.get());
    assert!(lent.repaired.failed().is_none());
    assert_eq!(lent.repaired.gave_back(), 0);
    assert!(!lent.read(member, ByteRange::new(16, 24), &mut read));
    assert!(!working.exists());
}

// A member that lies whole in its file is lent as a handle that reads the
// ranges asked for from any thread, counted as the loan's reads and noted
// as read; it reads nothing outside them, nor once the loan is stopped. A
// range that did not all arrive, or that bytes still held reach, is read
// through the loan instead: no handle.
#[test]
fn a_member_whole_in_its_file_is_lent_as_a_shared_handle() {
    let dir = tempfile::tempdir().expect("a working directory");
    let path = dir.path().join("member.bin");
    let bytes: Vec<u8> = (0..4096u32).map(|at| (at % 251) as u8).collect();
    std::fs::write(&path, &bytes).unwrap();
    let mut lent = bare(dir.path());
    let member = MemberId(0);
    let mut coverage = Coverage::default();
    coverage.write(ByteRange::new(0, 3000), Provenance::Fresh);
    let taken = |held: Vec<(ByteRange, Location)>| {
        Taken::in_file(Place::local(&path), 4096, coverage.clone(), held)
    };
    lent.members.insert((NodeId(1), member), taken(Vec::new()));
    assert!(
        lent.shared(member, &[ByteRange::new(0, 4000)]).is_none(),
        "a range that did not all arrive"
    );
    let handle = lent
        .shared(
            member,
            &[ByteRange::new(0, 1000), ByteRange::new(2000, 3000)],
        )
        .expect("a handle");
    let read = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let mut into = vec![0; 50];
                (handle.read_at(2100, &mut into), into)
            })
            .join()
            .unwrap()
    });
    assert_eq!(read, (true, bytes[2100..2150].to_vec()));
    let mut outside = vec![0; 20];
    assert!(!handle.read_at(990, &mut outside), "it spans a range's end");
    assert_eq!(lent.shared_reads.load(Ordering::Relaxed), 1);
    assert!(
        lent.usage
            .borrow()
            .read_of((NodeId(1), member))
            .is_some_and(|read| read.covered(ByteRange::new(2000, 3000)))
    );
    lent.stop().raise();
    let mut into = vec![0; 10];
    assert!(!handle.read_at(0, &mut into), "the loan was stopped");

    let mut lent = bare(dir.path());
    lent.members.insert(
        (NodeId(1), member),
        taken(vec![(
            ByteRange::new(500, 600),
            Location::Ram(Bytes::from_static(&[0; 100])),
        )]),
    );
    assert!(
        lent.shared(member, &[ByteRange::new(0, 1000)]).is_none(),
        "bytes still held"
    );
    assert!(lent.shared(member, &[ByteRange::new(600, 1000)]).is_some());
}

// A repair whose output finds the disk full part-way comes back as a
// write the working disk had no room for, which holds the job, whatever
// kind of recovery wrote it: every kind writes what it rebuilt here.
#[test]
fn a_repair_whose_output_finds_the_disk_full_comes_back_out_of_space() {
    use crate::pipeline::graph::leaf::counting::fill_after;
    let dir = tempfile::tempdir().expect("a working directory");
    let mut repaired = Repaired::again(&Place::local(dir.path()), NodeId(4)).expect("an output");
    // A repair that writes 500 MB finds the disk full 14 bytes in.
    repaired.will_write(500 << 20);
    fill_after(Some(10));
    repaired.write(MemberId(0), 0, b"rebuilt");
    repaired.write(MemberId(0), 7, b"rebuilt");
    fill_after(None);
    assert!(!repaired.output.location().exists());
    // What it needs free to run again: all it writes, not the 14 bytes
    // it had written when it failed.
    assert_eq!(repaired.gave_back(), 500 << 20);

    // One that did not say what it writes names no figure.
    let mut unsaid = Repaired::again(&Place::local(dir.path()), NodeId(5)).expect("an output");
    fill_after(Some(0));
    unsaid.write(MemberId(0), 0, b"rebuilt");
    fill_after(None);
    assert_eq!(unsaid.gave_back(), 0);

    let error = repaired.failed().expect("the repair failed");
    let error = GraphError::from(WriteError::from(error));
    assert_eq!(error.out_of_space(), Some(Device::Working));
}

// Regions set aside lie side by side on the output, each bounded by its
// length and read back as it was written, and a run goes past them all.
#[test]
fn regions_set_aside_lie_apart_on_the_output() {
    let dir = tempfile::tempdir().expect("a working directory");
    let mut repaired = Repaired::again(&Place::local(dir.path()), NodeId(3)).expect("an output");
    let kept = repaired.set_aside(9).expect("room");
    let left = repaired.set_aside(4).expect("room");
    assert!(!repaired.output.location().exists(), "no byte written yet");
    assert!(repaired.write_aside(&kept, 0, b"reb"));
    assert!(repaired.write_aside(&left, 0, b"left"));
    assert!(repaired.write_aside(&kept, 3, b"uilt.."));
    repaired.write(MemberId(1), 5, b"patch");
    assert!(!repaired.write_aside(&left, 3, b"xx"), "past its end");
    assert!(repaired.failed().is_none());
    let mut read = b"-".to_vec();
    assert!(repaired.read_aside(&kept, ByteRange::new(1, 7), &mut read));
    assert_eq!(read, b"-ebuilt");
    assert!(!repaired.read_aside(&kept, ByteRange::new(1, 10), &mut read));
    assert_eq!(read, b"-ebuilt");
    assert_eq!(
        std::fs::read(repaired.output.location()).expect("the output"),
        b"rebuilt..leftpatch"
    );
}

// A region set aside that finds the disk full part-way comes back as a write
// the working disk had no room for, which holds the job: nothing kept or
// written after it is applied, and its output is gone.
#[test]
fn a_repair_whose_region_finds_the_disk_full_comes_back_out_of_space() {
    use crate::pipeline::graph::leaf::counting::fill_after;
    let dir = tempfile::tempdir().expect("a working directory");
    let mut repaired = Repaired::again(&Place::local(dir.path()), NodeId(3)).expect("an output");
    // A restore that rebuilds 200 MB, which its member then takes.
    let whole = 2 * (200 << 20);
    repaired.will_write(whole);
    let region = repaired.set_aside(200 << 20).expect("room");
    fill_after(Some(10));
    assert!(repaired.write_aside(&region, 0, b"rebuilt"));
    assert!(!repaired.write_aside(&region, 7, b"rebuilt"));
    fill_after(None);
    assert!(!repaired.output.location().exists());
    // A later write is not made, there or for a member.
    assert!(!repaired.write_aside(&region, 14, b"more"));
    repaired.write(MemberId(0), 7, b"more");
    assert!(!repaired.read_aside(&region, ByteRange::new(0, 7), &mut Vec::new()));
    assert!(!repaired.output.location().exists());
    // What it needs free to run again: all it rebuilds and its member
    // takes, not what it had written when it failed.
    assert_eq!(repaired.gave_back(), whole);

    let error = repaired.failed().expect("the repair failed");
    let error = GraphError::from(WriteError::from(error));
    assert_eq!(error.out_of_space(), Some(Device::Working));
}
