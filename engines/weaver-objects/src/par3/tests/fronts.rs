// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What is kept of each volume's front: the bytes that came, wherever they
// landed, and nothing once the volume closed with no packet in them.

use weaver_graph::{Emit, Object, Provenance, VolumeIndex};

use super::super::{FRONT_CAP, Front, Par3};
use super::{ByteRange, OWN, bind, deliver, job};
use crate::testing::{Job, par3_set, payload};

fn held(object: &Par3) -> (usize, usize) {
    object
        .volumes
        .iter()
        .map(|volume| match &volume.front {
            Front::Held(front) => front.held(),
            Front::Released(_) => (0, 0),
        })
        .fold((0, 0), |all, one| (all.0 + one.0, all.1 + one.1))
}

// Every order of `count` things.
fn orders(count: usize) -> Vec<Vec<usize>> {
    if count == 0 {
        return vec![Vec::new()];
    }
    orders(count - 1)
        .into_iter()
        .flat_map(|order| {
            (0..count).map(move |at| {
                let mut order = order.clone();
                order.insert(at, count - 1);
                order
            })
        })
        .collect()
}

// One index delivered in every order of its articles describes the same
// sets as it does whole, holds each byte once, and binds the same members.
#[test]
fn an_index_reads_the_same_whatever_order_its_articles_come_in() {
    let one = payload(311, 9_000);
    let files = par3_set("set", &[("one.bin", &one)], super::BLOCK, 1);
    let (name, bytes) = &files[0];
    let whole = {
        let job = job(&files[..1]);
        format!("{:?}", job.object.front_sets())
    };
    assert!(whole.contains("one.bin"));
    let article = bytes.len().div_ceil(5);
    for order in orders(bytes.len().div_ceil(article)) {
        let mut job = Job::new(Par3::new(OWN), OWN);
        let volume = job.name(name, bytes);
        for at in &order {
            let start = (at * article) as u64;
            let end = (start + article as u64).min(bytes.len() as u64);
            deliver(&mut job, volume, bytes, ByteRange::new(start, end));
        }
        assert_eq!(held(&job.object).0, bytes.len(), "{order:?}");
        assert_eq!(format!("{:?}", job.object.front_sets()), whole, "{order:?}");
        let member = job.member("one.bin", &one);
        bind(&mut job);
        assert!(weaver_graph::Recovery::covers(&job.object, member));
    }
}

// Volumes whose articles say one opens the volume and the other lies at the
// end of the front: each holds those bytes, not the megabyte between.
#[test]
fn a_front_with_a_hole_holds_only_the_bytes_that_came() {
    const VOLUMES: u32 = 64;
    let mut object = Par3::new(OWN);
    let mut opening = par3_rs::MAGIC.to_vec();
    opening.extend(payload(312, 263 - par3_rs::MAGIC.len()));
    for volume in 0..VOLUMES {
        for (offset, bytes) in [(0, opening.clone()), (FRONT_CAP as u64 - 1, vec![1])] {
            object.deliver(
                weaver_graph::Delivery {
                    volume: VolumeIndex(volume),
                    offset,
                    bytes: &weaver_graph::Evidenced::from(bytes),
                    provenance: Provenance::Fresh,
                },
                &mut |_, _| false,
                &mut Vec::new(),
            );
        }
    }
    let (bytes, allocated) = held(&object);
    assert_eq!(bytes, VOLUMES as usize * 264);
    assert!(allocated < VOLUMES as usize * 1024, "{allocated}");

    // Closed with no packet in them, they hold nothing.
    for volume in 0..VOLUMES {
        object.volume_closed(VolumeIndex(volume), &mut Vec::new());
    }
    assert_eq!(held(&object), (0, 0));
}

// A volume that closed with its bytes damaged is let go, and says of its
// recovery blocks what it did. When some of it comes again repaired, the
// rest is asked for again, and the index then reads as it does whole.
#[test]
fn a_released_front_is_asked_for_again_when_bytes_of_it_come() {
    let one = payload(313, 9_000);
    let files = par3_set("set", &[("one.bin", &one)], super::BLOCK, 1);
    let (name, bytes) = &files[0];
    let len = bytes.len() as u64;
    let whole = format!("{:?}", job(&files[..1]).object.front_sets());
    // Every packet's hash is wrong: no packet reads.
    let mut wrong = bytes.clone();
    for (at, _) in par3_rs::scan_packets(bytes).unwrap() {
        wrong[at as usize + 16] ^= 1;
    }
    let mut job = Job::new(Par3::new(OWN), OWN);
    let volume = job.name(name, bytes);
    deliver(&mut job, volume, &wrong, ByteRange::new(0, len));
    let shows = job.object.volumes[0].shows_recovery();
    job.object.volume_closed(volume, &mut Vec::new());
    assert!(matches!(job.object.volumes[0].front, Front::Released(_)));
    assert_eq!(job.object.volumes[0].shows_recovery(), shows);

    let half = ByteRange::new(0, len / 2);
    job.object.unposted(volume, half);
    let mut out = Vec::new();
    job.object.deliver(
        weaver_graph::Delivery {
            volume,
            offset: 0,
            bytes: &weaver_graph::Evidenced::from(bytes[..half.end as usize].to_vec()),
            provenance: Provenance::Repaired,
        },
        &mut |_, _| false,
        &mut out,
    );
    let rest = ByteRange::new(half.end, len);
    assert!(
        matches!(out.as_slice(), [Emit::Again { volume: of, range }] if *of == volume && *range == rest),
        "{out:?}"
    );
    job.object.unposted(volume, rest);
    deliver(&mut job, volume, bytes, rest);
    assert_eq!(format!("{:?}", job.object.front_sets()), whole);
}
