// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_graph::recovery::RepairOutcome;
use weaver_graph::{ByteRange, Recovery};

use super::super::Par3;
use super::{BLOCK, OWN};
use crate::testing::{Job, par3_set, payload};

// Files announced one at a time are weighed once each as they come, not
// once per bind each; a bind with nothing changed since weighs none.
#[test]
fn members_announced_one_at_a_time_are_weighed_once_each() {
    const FILES: usize = 48;
    let bodies: Vec<(String, Vec<u8>)> = (0..FILES)
        .map(|at| (format!("file{at:02}.bin"), payload(200 + at as u64, 300)))
        .collect();
    let named: Vec<(&str, &[u8])> = bodies
        .iter()
        .map(|(name, body)| (name.as_str(), body.as_slice()))
        .collect();
    let sets = par3_set("set", &named, BLOCK, 2);
    let mut job = Job::new(Par3::new(OWN), OWN);
    for (name, bytes) in &sets {
        job.volume(name, bytes, 700, false);
    }
    let mut renamed = Vec::new();
    job.object.bind(&mut job.namespace, &mut renamed);
    let start = job.object.binding.weighed;
    for (name, body) in &bodies {
        let member = job.member(name, body);
        let before = job.object.binding.weighed;
        job.object.bind(&mut job.namespace, &mut renamed);
        assert!(job.object.covers(member), "{name}");
        assert!(
            job.object.binding.weighed - before <= 2,
            "{name}: {} weighed",
            job.object.binding.weighed - before
        );
        let before = job.object.binding.weighed;
        job.object.bind(&mut job.namespace, &mut renamed);
        assert_eq!(
            job.object.binding.weighed, before,
            "{name}: nothing changed"
        );
    }
    assert!(renamed.is_empty(), "{renamed:?}");
    assert!(job.object.binding.weighed - start <= 2 * FILES as u64);
}

// The set over one file, beside that file at the root and a tar holding
// another of its name; when `share`, the tar's is given the id of the
// root's.
fn moving(share: bool) -> crate::testing::Moving {
    let body = payload(311, 3 * BLOCK as usize);
    let sets = par3_set("set", &[("payload.bin", &body)], BLOCK, 2);
    let fillers = if share { sets.len() } else { 0 };
    crate::testing::set_beside_tar(&sets, "payload.bin", &body, fillers)
}

// A set moved into another namespace binds that namespace's members, even
// when its generation is the one the set last saw where it was posted.
#[test]
fn a_set_moved_into_a_namespace_at_the_same_generation_binds_its_members() {
    let mut job = moving(false);
    assert_ne!(job.posted, job.moved);
    job.bind_then_move(false);
    assert_eq!(job.covered(), vec![job.moved]);
}

// A set moved while it is out on loan hears it as it is taken back, and
// its next bind reads the new namespace whole.
#[test]
fn a_set_moved_while_lent_binds_its_new_namespace_whole_once_back() {
    let mut job = moving(false);
    assert_ne!(job.posted, job.moved);
    job.bind_then_move(true);
    assert_eq!(job.covered(), vec![job.moved]);
}

// A set whose namespace goes is homed where it was posted again, and binds
// that namespace's members, even at the generation it last saw.
#[test]
fn a_set_whose_namespace_goes_binds_where_it_was_posted_again() {
    let mut job = moving(false);
    assert_ne!(job.posted, job.moved);
    let at = job.tree.namespace(job.store).expect("the tar").generation();
    let seen = job.bind_at(at, job.posted);
    job.tree.move_recovery(job.set, job.store);
    let moved = job.moved;
    let seen = job.bind_at(seen + 100, moved);
    assert_eq!(job.covered(), vec![job.moved]);
    job.retract_tar();
    let posted = job.posted;
    assert_eq!(job.bind_at(seen, posted), seen, "the generations meet");
    assert_eq!(job.covered(), vec![job.posted]);
}

// A refusal of a member where the set was posted does not count against
// the member of the same id where it moved.
#[test]
fn a_refusal_where_the_set_was_posted_does_not_count_where_it_moved() {
    let mut job = moving(true);
    assert_eq!(job.posted, job.moved, "the two files share an id");
    let posted = job.posted;
    job.bind_at(0, posted);
    job.tree
        .refuse(job.set, posted, ByteRange::new(0, 3 * BLOCK));
    let outcome = |job: &crate::testing::Moving| {
        job.tree
            .recovery(job.set)
            .expect("a recovery object")
            .outcome()
    };
    assert!(
        matches!(outcome(&job), Some(RepairOutcome::Impossible { .. })),
        "{:?}",
        outcome(&job)
    );
    job.tree.move_recovery(job.set, job.store);
    let moved = job.moved;
    job.bind_at(0, moved);
    assert_eq!(job.covered(), vec![job.moved]);
    assert!(
        !matches!(outcome(&job), Some(RepairOutcome::Impossible { .. })),
        "{:?}",
        outcome(&job)
    );
}
