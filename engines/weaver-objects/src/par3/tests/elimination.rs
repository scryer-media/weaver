// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_graph::MemberId;

use super::super::{Unnamed, by_elimination};

// The free files as the repair hands them to elimination: longest first,
// files of one length in the sets' order, a path repeated next to itself
// once.
fn ordered(mut free: Vec<(String, u64)>) -> Vec<(String, u64)> {
    free.sort_by_key(|(_, long)| std::cmp::Reverse(*long));
    free.dedup();
    free
}

fn blank(length: u64) -> Unnamed {
    Unnamed {
        length,
        intact: false,
        complete: true,
    }
}

type Shape = (Vec<(String, u64)>, Vec<(MemberId, Unnamed)>);

// The finding's shape: n distinct descriptions, half short and half long,
// with n - 1 members bounded by the short length and one by the long.
// `spread` gives every description a length of its own.
fn half_short_half_long(n: u32, spread: bool) -> Shape {
    let (short, long) = (1_000u64, 1_000_000u64);
    let step = |at: u32| if spread { u64::from(at) } else { 0 };
    let mut free = Vec::new();
    for at in 0..n / 2 {
        free.push((format!("short-{at}.bin"), short + step(at)));
        free.push((format!("long-{at}.bin"), long + step(at)));
    }
    let mut members: Vec<(MemberId, Unnamed)> = (0..n - 1)
        .map(|at| (MemberId(at), blank(short + step(n))))
        .collect();
    members.push((MemberId(n - 1), blank(long + step(n))));
    (ordered(free), members)
}

// Elimination by margins binds a member to a file only when no more files
// could be its members than fit it, the tightest member first, and leaves
// the rest unbound.
#[test]
fn par3_elimination_binds_what_only_its_files_can_be() {
    let named = |lengths: &[u64]| -> Vec<(String, u64)> {
        let free = lengths
            .iter()
            .enumerate()
            .map(|(at, long)| (format!("{at}.bin"), *long))
            .collect();
        ordered(free)
    };
    let ids = |members: &[Unnamed]| -> Vec<(MemberId, Unnamed)> {
        members
            .iter()
            .enumerate()
            .map(|(at, unnamed)| (MemberId(at as u32), *unnamed))
            .collect()
    };
    // Two files of one length and one member that fits both; a bound
    // between two lengths; members tied on their bound; nothing to match.
    let bound = |pairs: &[(&str, u32)]| -> Vec<(String, MemberId)> {
        pairs
            .iter()
            .map(|(path, member)| ((*path).to_owned(), MemberId(*member)))
            .collect()
    };
    let shapes: [(Shape, Vec<(String, MemberId)>); 6] = [
        ((named(&[100, 100]), ids(&[blank(100)])), Vec::new()),
        (
            (
                named(&[500, 400, 400, 100]),
                ids(&[blank(450), blank(600), blank(400)]),
            ),
            Vec::new(),
        ),
        (
            (
                named(&[300, 200]),
                ids(&[blank(300), blank(300), blank(250)]),
            ),
            bound(&[("0.bin", 0), ("1.bin", 2)]),
        ),
        ((named(&[100, 200]), ids(&[blank(50)])), Vec::new()),
        ((named(&[]), ids(&[blank(50)])), Vec::new()),
        ((named(&[100]), ids(&[])), Vec::new()),
    ];
    for ((free, members), expected) in &shapes {
        let mut work = 0;
        let margins = by_elimination(free, members, &mut work);
        assert_eq!(&margins, expected, "free {free:?} members {members:?}");
    }
}

// In the finding's shape the margins take a number of steps that grows
// with the files times their logarithm, not their cube.
#[test]
fn par3_elimination_grows_with_the_files_not_their_cube() {
    let case = |n: u32| {
        let (free, members) = half_short_half_long(n, true);
        let mut work = 0;
        let margins = by_elimination(&free, &members, &mut work);
        assert!(!margins.is_empty());
        work
    };
    let small_work = case(32);
    let large_work = case(128);
    // Four times the files: the margins take less than eight times the
    // steps.
    assert!(large_work < 8 * small_work, "{small_work} -> {large_work}");
    // At the finding's size the margins stay a bounded number of steps per
    // file for each doubling of the files.
    for spread in [false, true] {
        let n = 8_192u32;
        let (free, members) = half_short_half_long(n, spread);
        let mut work = 0;
        let margins = by_elimination(&free, &members, &mut work);
        assert!(!margins.is_empty());
        assert!(work < 16 * u64::from(n) * 14, "{work} steps for {n} files");
    }
}
