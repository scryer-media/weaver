// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_graph::Recovery;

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
