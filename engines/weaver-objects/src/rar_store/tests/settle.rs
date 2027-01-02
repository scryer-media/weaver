// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What one event costs the store in a large set: it looks again only at the
// volume the event was about, extends the layout it keeps past its tail,
// and reads each bound name once, when it is bound.

use weaver_graph::{ByteRange, Delivery, Object, Provenance, VolumeIndex};

use super::super::counts;
use super::super::walk::behind;
use super::owner::Owner;
use super::writer::{Item, Options, Version, write};
use super::{PASSWORD, find, no_trouble, posted_whole, store};
use crate::testing::payload;

const VOLUMES: usize = 50;

// One file split across fifty volumes.
fn fifty(version: Version) -> (Vec<u8>, Vec<Vec<u8>>) {
    let bytes = payload(7, VOLUMES * 1_000);
    let mut options = Options::new(version);
    options.split = Some(1_000);
    let volumes = write(&[Item::File("alpha.bin", bytes.clone())], &options);
    assert_eq!(volumes.len(), VOLUMES);
    (bytes, volumes)
}

#[test]
fn settle_walks_only_the_volumes_whose_bytes_came() {
    let (bytes, volumes) = fifty(Version::Rar5);
    let last = VOLUMES - 1;
    let length = volumes[last].len() as u64;
    let mut owner = Owner::named(store(), volumes);
    for volume in 0..VOLUMES {
        owner.bind(volume);
    }
    for volume in 0..last {
        owner.frames(volume, usize::MAX >> 1);
        owner.close(volume);
    }
    counts::take();
    // One article of the last volume: its headers. The delivery is taken
    // again as each header names how far the next reaches, and every time
    // only that volume is walked.
    owner.deliver(last, ByteRange::new(0, 256));
    let counted = counts::take();
    assert_eq!(counted.walked, [last as u32].into(), "{counted:?}");
    assert_eq!(counted.layouts, 0, "{counted:?}");
    // The rest of it, and its close: the layout takes the set's last
    // volume past its tail.
    owner.deliver(last, ByteRange::new(256, length));
    owner.close(last);
    let counted = counts::take();
    assert_eq!(counted.layouts, 0, "{counted:?}");
    let layout = owner.object.layout.as_ref().expect("a layout");
    assert!(layout.has_volume(last as u32));
    no_trouble(&owner);
    let got = owner.member("alpha.bin");
    assert!(got.closed);
    assert_eq!(got.bytes, bytes);
    assert_eq!(owner.held(), 0);
    posted_whole(&owner);
}

// A store judges a claim's format by the volumes it holds now: a stray
// volume of another format it walked and gave back refuses nothing after.
#[test]
fn a_volume_given_back_takes_its_format_with_it() {
    let stray = fifty(Version::Rar4).1.swap_remove(1);
    let (_, volumes) = fifty(Version::Rar5);
    let mut object = store();
    let front = &stray[..stray.len().min(4096)];
    let at = *object
        .claim("stray.part2.rar", (front).into(), None)
        .first()
        .expect("the stray is claimed by its name");
    object.bound(at, "stray.part2.rar", &[], None);
    object.sized(at, stray.len() as u64, &mut Vec::new());
    object.deliver(
        Delivery {
            volume: at,
            offset: 0,
            bytes: &weaver_graph::Evidenced::from(stray.clone()),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut Vec::new(),
    );
    assert!(
        object.volumes[&at].walk.facts.is_some(),
        "the stray is walked"
    );
    assert!(object.give_back(at).is_some(), "the stray goes back");
    let mut placements = Vec::new();
    for (index, bytes) in volumes.iter().enumerate() {
        let name = format!("alpha.part{}.rar", index + 1);
        let front = &bytes[..bytes.len().min(4096)];
        let placed = object.claim(&name, (front).into(), None);
        let Some(&at) = placed.first() else {
            break;
        };
        placements.push(placed);
        object.bound(at, &name, &[], None);
        object.sized(at, bytes.len() as u64, &mut Vec::new());
    }
    let listed: Vec<Vec<VolumeIndex>> = (0..VOLUMES as u32)
        .map(|index| vec![VolumeIndex(index)])
        .collect();
    assert_eq!(placements, listed);
}

#[test]
fn a_claim_parses_the_set_numbering_once() {
    let part = |index: usize| format!("alpha.part{}.rar", index + 1);
    let old = |index: usize| match index {
        0 => "alpha.rar".to_owned(),
        _ => format!("alpha.r{:02}", index - 1),
    };
    let shapes: [(Version, &dyn Fn(usize) -> String); 2] =
        [(Version::Rar5, &part), (Version::Rar4, &old)];
    for (version, name) in shapes {
        let (_, volumes) = fifty(version);
        let mut object = store();
        counts::take();
        let mut placements = Vec::new();
        for (index, bytes) in volumes.iter().enumerate() {
            let name = name(index);
            let front = &bytes[..bytes.len().min(4096)];
            let placed = object.claim(&name, (front).into(), None);
            let at = *placed.first().expect("claimed");
            placements.push(placed);
            object.bound(at, &name, &[], None);
            object.sized(at, bytes.len() as u64, &mut Vec::new());
        }
        // Each volume where its name numbers it, as before.
        let listed: Vec<Vec<VolumeIndex>> = (0..VOLUMES as u32)
            .map(|index| vec![VolumeIndex(index)])
            .collect();
        assert_eq!(placements, listed, "{version:?}");
        assert_eq!(counts::take().names, VOLUMES, "{version:?}");
    }
}

// A stored RAR5 set of `members` files of `size` bytes each, split at
// `split` data bytes a volume or in one, streamed in articles of `article`
// bytes and closed: what the store counted doing it.
fn streamed_many(members: usize, size: usize, split: Option<usize>) -> counts::Counts {
    const ARTICLE: usize = 16 * 1024;
    let items: Vec<Item> = (0..members)
        .map(|at| {
            let name: &'static str = Box::leak(format!("m{at:05}.bin").into_boxed_str());
            Item::File(name, payload(at as u64, size))
        })
        .collect();
    let mut options = Options::new(Version::Rar5);
    options.split = split;
    let volumes = write(&items, &options);
    let count = volumes.len();
    eprintln!("{members} members of {size} bytes in {count} volumes");
    let mut owner = Owner::named(store(), volumes);
    counts::take();
    for volume in 0..count {
        owner.bind(volume);
        owner.frames(volume, ARTICLE);
        owner.close(volume);
    }
    let counted = counts::take();
    no_trouble(&owner);
    assert_eq!(owner.members.len(), members);
    assert_eq!(owner.held(), 0);
    counted
}

#[test]
fn many_small_members_one_volume_count() {
    many_members_count("small, one volume", 200, None);
}

#[test]
fn many_large_members_one_volume_count() {
    many_members_count("large, one volume", 20_000, None);
}

#[test]
fn many_small_members_many_volumes_count() {
    many_members_count("small, many volumes", 200, Some(50_000));
}

#[test]
fn many_large_members_many_volumes_count() {
    many_members_count("large, many volumes", 20_000, Some(1_000_000));
}

// Four times the members costs about four times the work in every count
// that grows with the set alone. What still grows with its square is what
// the layouts laid afresh as the volume being read lists another member:
// each is compared again from the first member, and no more than that.
// The two set sizes the counts are compared at.
const SIZES: [usize; 2] = [100, 400];

fn many_members_count(shape: &str, size: usize, split: Option<usize>) {
    let linear = |small: usize, large: usize, what: &str| {
        assert!(
            large <= 5 * small.max(1),
            "{shape}: {what} {small} -> {large} grows faster than the set"
        );
    };
    let mut runs = Vec::new();
    {
        for members in SIZES {
            let c = streamed_many(members, size, split);
            assert!(c.compared <= c.laid_members, "{shape} M={members}: {c:?}");
            assert!(
                c.visited <= c.laid_members + members,
                "{shape} M={members}: {c:?}"
            );
            eprintln!(
                "{shape} M={members}: syncs {} layouts {} compared {} visited {} remaps {} \
                 keyed {} walks {} read_members {} laid_members {} recovery_looked {} known {}",
                c.syncs,
                c.layouts,
                c.compared,
                c.visited,
                c.remaps,
                c.keyed,
                c.walks,
                c.read_members,
                c.laid_members,
                c.recovery_looked,
                c.known,
            );
            runs.push(c);
        }
    }
    let [small, large] = &runs[..] else {
        unreachable!("two sizes")
    };
    linear(small.syncs, large.syncs, "syncs");
    linear(small.walks, large.walks, "walks");
    linear(small.keyed, large.keyed, "keyed");
    linear(small.remaps, large.remaps, "remaps");
    linear(
        small.recovery_looked,
        large.recovery_looked,
        "recovery_looked",
    );
}

// Streaming a set of stored members, the volume being read takes each new
// header into the layout it keeps, which is never laid afresh: each member
// costs a few walks and looks, and is compared and visited about once.
// What the layout is handed still grows with the square of one volume's
// members: unrar-rs is handed the volume's whole headers each time, as many
// times as it lists another member.
#[test]
fn many_members_cost_grows_with_the_set() {
    const WALKS_PER_MEMBER: usize = 3;
    const VISITS_PER_MEMBER: usize = 2;
    for (shape, size, split) in [
        ("small, one volume", 200, None),
        ("large, one volume", 20_000, None),
        ("small, many volumes", 200, Some(50_000)),
        ("large, many volumes", 20_000, Some(1_000_000)),
    ] {
        for members in [200, 800] {
            let c = streamed_many(members, size, split);
            eprintln!(
                "{shape} M={members}: syncs {} walks {} layouts {} asked {} laid_members {} \
                 compared {} visited {} read_members {}",
                c.syncs,
                c.walks,
                c.layouts,
                c.asked.len(),
                c.laid_members,
                c.compared,
                c.visited,
                c.read_members,
            );
            let at = format!("{shape} M={members}: {c:?}");
            assert!(c.walks <= WALKS_PER_MEMBER * members, "{at}");
            assert!(c.syncs <= WALKS_PER_MEMBER * members, "{at}");
            assert_eq!(c.layouts, 1, "{at}");
            assert!(c.asked.len() <= 2 * members, "{at}");
            assert!(c.compared <= members, "{at}");
            assert!(c.visited <= VISITS_PER_MEMBER * members, "{at}");
            assert!(c.laid_members <= members * (members + 1) / 2, "{at}");
            assert!(c.read_members <= WALKS_PER_MEMBER * members, "{at}");
            assert!(c.filed <= WALKS_PER_MEMBER * members, "{at}");
        }
    }
}

// One delivery that holds the headers of thousands of members is looked at a
// bounded number of times, whatever it holds, and nothing it looked through
// of the members' data stays in the store.
#[test]
fn a_delivery_packed_with_headers_is_read_in_a_few_looks() {
    const MEMBERS: usize = 2_000;
    const SIZE: usize = 40;
    for version in [Version::Rar5, Version::Rar4] {
        let items: Vec<Item> = (0..MEMBERS)
            .map(|at| {
                let name: &'static str = Box::leak(format!("m{at:05}.bin").into_boxed_str());
                Item::File(name, payload(at as u64, SIZE))
            })
            .collect();
        let volumes = write(&items, &Options::new(version));
        let length = volumes[0].len() as u64;
        let mut owner = Owner::named(store(), volumes);
        owner.bind(0);
        counts::take();
        behind::take();
        // Cut inside a header, so the second delivery reads on from the
        // first's last bytes.
        owner.deliver(0, ByteRange::new(0, length / 2));
        owner.deliver(0, ByteRange::new(length / 2, length));
        let counted = counts::take();
        assert!(counted.walks <= 64, "{version:?}: {} walks", counted.walks);
        assert!(counted.syncs <= 64, "{version:?}: {} syncs", counted.syncs);
        // Collected from the start on each look, a RAR4 volume's headers would
        // be read again and again: many times what is kept of them. Each look
        // reads on from the last.
        let behind = behind::take();
        let held: u64 = behind.iter().map(|walk| walk.held).sum();
        let read: u64 = behind.iter().map(|walk| walk.read).sum();
        println!("{version:?}: {held} bytes before the cursor, {read} of them read again");
        assert!(held > length, "{version:?}: {held} of {length}");
        assert_eq!(read, 0, "{version:?}");
        let kept = &owner.object.volumes[&VolumeIndex(0)].kept;
        let data = (MEMBERS * SIZE) as u64;
        assert!(
            kept.len() < length - data + 64 * SIZE as u64,
            "{version:?}: {} of {length} bytes kept",
            kept.len()
        );
        owner.close(0);
        no_trouble(&owner);
        owner.object.assert_laid_as_in_one_go();
        assert_eq!(owner.members.len(), MEMBERS);
        for at in 0..MEMBERS {
            let got = owner.member(&format!("m{at:05}.bin"));
            assert!(got.closed, "{version:?}: m{at:05}.bin");
            assert_eq!(got.bytes, payload(at as u64, SIZE), "{version:?}");
        }
        assert_eq!(owner.held(), 0, "{version:?}");
        posted_whole(&owner);
    }
}

// Which way a set's articles arrive.
#[derive(Clone, Copy, Debug)]
enum Order {
    Forward,
    Backward,
    Shuffled,
}

// Every article of a set, `article` bytes each, in `order`: from the first
// volume's front, from the last volume's tail, or shuffled the same way
// every run.
fn articles(volumes: &[Vec<u8>], article: u64, order: Order) -> Vec<(usize, ByteRange)> {
    let mut all: Vec<(usize, ByteRange)> = volumes
        .iter()
        .enumerate()
        .flat_map(|(volume, bytes)| {
            let length = bytes.len() as u64;
            (0..length.div_ceil(article)).map(move |at| {
                let start = at * article;
                (volume, ByteRange::new(start, (start + article).min(length)))
            })
        })
        .collect();
    match order {
        Order::Forward => {}
        Order::Backward => all.reverse(),
        Order::Shuffled => {
            let mut state = 0x9E37_79B9_7F4A_7C15_u64;
            for at in (1..all.len()).rev() {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                all.swap(at, (state >> 33) as usize % (at + 1));
            }
        }
    }
    all
}

// A set delivered article by article in `order`, then closed.
fn grown(volumes: &[Vec<u8>], article: u64, order: Order, password: Option<&str>) -> Owner {
    let mut owner = Owner::named(store(), volumes.to_vec());
    if let Some(password) = password {
        owner.offer(password);
    }
    for (volume, range) in articles(volumes, article, order) {
        owner.deliver(volume, range);
    }
    for volume in 0..volumes.len() {
        owner.close(volume);
    }
    owner
}

// A set's volumes growing header by header, in every order, make the same
// members, each closed, and the layout kept answers as one laid in one go
// on the final headers.
fn grows_as_laid_in_one_go(name: &str, volumes: &[Vec<u8>], article: u64, password: Option<&str>) {
    let mut first: Option<Owner> = None;
    for order in [Order::Forward, Order::Backward, Order::Shuffled] {
        counts::take();
        let new = grown(volumes, article, order, password);
        let counted = counts::take();
        let at = format!("{name}, {order:?}");
        no_trouble(&new);
        assert!(!new.log.is_empty(), "{at}");
        assert!(!new.members.is_empty(), "{at}");
        for (id, got) in &new.members {
            assert!(got.closed, "{at}: member {id}");
        }
        if let Some(first) = &first {
            assert_eq!(
                first.members.keys().collect::<Vec<_>>(),
                new.members.keys().collect::<Vec<_>>(),
                "{at}"
            );
            for (id, got) in &new.members {
                let was = &first.members[id];
                assert_eq!(
                    (&was.name, was.length, &was.bytes),
                    (&got.name, got.length, &got.bytes),
                    "{at}: member {id}"
                );
            }
        }
        assert_eq!(new.held(), 0, "{at}");
        assert!(counted.layouts <= 1, "{at}: {counted:?}");
        new.object.assert_laid_as_in_one_go();
        first.get_or_insert(new);
    }
}

// A set by name: its volumes, the article size it arrives in, and the
// password it is offered.
type Set = (&'static str, Vec<Vec<u8>>, u64, Option<&'static str>);

#[test]
fn growing_volumes_lay_as_in_one_go_fixtures() {
    let sets: [Set; 6] = [
        (
            "one volume",
            write(&many_items(40, 300, None), &options(None, None)),
            97,
            None,
        ),
        (
            "members spanning volumes",
            write(&many_items(30, 3_000, None), &options(Some(7_000), None)),
            1_000,
            None,
        ),
        (
            "encrypted",
            write(
                &many_items(20, 2_000, None),
                &options(Some(9_000), Some(PASSWORD)),
            ),
            700,
            Some(PASSWORD),
        ),
        (
            "out of order",
            write(&many_items(30, 2_500, None), &options(Some(8_000), None)),
            900,
            None,
        ),
        ("fifty RAR5", fifty(Version::Rar5).1, 300, None),
        ("fifty RAR4", fifty(Version::Rar4).1, 300, None),
    ];
    for (name, volumes, article, password) in &sets {
        grows_as_laid_in_one_go(name, volumes, *article, *password);
    }
}

// The sets the counting tests stream, at the sizes they compare.
fn many_grow(size: usize, split: Option<usize>) {
    for members in SIZES {
        let items: Vec<Item> = (0..members)
            .map(|at| {
                let name: &'static str = Box::leak(format!("m{at:05}.bin").into_boxed_str());
                Item::File(name, payload(at as u64, size))
            })
            .collect();
        let volumes = write(&items, &options(split, None));
        grows_as_laid_in_one_go(&format!("{members} of {size}"), &volumes, 16 * 1024, None);
    }
}

#[test]
fn growing_volumes_lay_as_in_one_go_small_one_volume() {
    many_grow(200, None);
}

#[test]
fn growing_volumes_lay_as_in_one_go_large_one_volume() {
    many_grow(20_000, None);
}

#[test]
fn growing_volumes_lay_as_in_one_go_small_many_volumes() {
    many_grow(200, Some(50_000));
}

#[test]
fn growing_volumes_lay_as_in_one_go_large_many_volumes() {
    many_grow(20_000, Some(1_000_000));
}

// A layout is asked to take a volume again only on facts it was not asked
// on before: once on the very facts it took a volume on, its answer is
// known, and every such answer is the one it gives when asked.
#[test]
fn a_layout_is_asked_to_take_a_volume_only_on_facts_it_was_not_asked_on() {
    for version in [Version::Rar5, Version::Rar4] {
        let (bytes, volumes) = fifty(version);
        let mut owner = Owner::named(store(), volumes);
        counts::take();
        for volume in 0..VOLUMES {
            owner.bind(volume);
            owner.frames(volume, 64);
            owner.close(volume);
        }
        let counted = counts::take();
        let mut asked = counted.asked.clone();
        asked.sort_unstable();
        asked.dedup();
        assert_eq!(asked.len(), counted.asked.len(), "{version:?} {counted:?}");
        assert!(counted.known > 0, "{version:?} {counted:?}");
        no_trouble(&owner);
        let got = owner.member("alpha.bin");
        assert!(got.closed);
        assert_eq!(got.bytes, bytes);
        posted_whole(&owner);
    }
}

// `count` stored files of `size` bytes each, the one at `renamed` under a
// name of the same length when it is given.
fn many_items(count: usize, size: usize, renamed: Option<usize>) -> Vec<Item> {
    (0..count)
        .map(|at| {
            let name = match renamed == Some(at) {
                true => format!("m{at:04}z.bin"),
                false => format!("m{at:05}.bin"),
            };
            let name: &'static str = Box::leak(name.into_boxed_str());
            Item::File(name, payload(at as u64, size))
        })
        .collect()
}

fn options(split: Option<usize>, password: Option<&'static str>) -> Options {
    let mut options = Options::new(Version::Rar5);
    options.split = split;
    options.password = password;
    options
}

// Sets that grow, span volumes, are enciphered, arrive out of order, or
// have headers renamed or retracted by a repair, settle when the store
// looks only at what changed.
#[test]
fn looking_only_at_what_changed_settles_every_set() {
    let one_volume = || {
        let volumes = write(&many_items(40, 300, None), &options(None, None));
        let mut owner = Owner::named(store(), volumes);
        owner.whole(97);
        no_trouble(&owner);
        owner
    };
    let spanning = || {
        let volumes = write(&many_items(30, 3_000, None), &options(Some(7_000), None));
        assert!(volumes.len() > 5);
        let mut owner = Owner::named(store(), volumes);
        owner.whole(1_000);
        no_trouble(&owner);
        owner
    };
    let encrypted = || {
        let volumes = write(
            &many_items(20, 2_000, None),
            &options(Some(9_000), Some(PASSWORD)),
        );
        let count = volumes.len();
        let mut owner = Owner::named(store(), volumes);
        owner.frames(0, 700);
        owner.frames(1, 700);
        owner.offer(PASSWORD);
        for volume in 2..count {
            owner.frames(volume, 700);
        }
        for volume in 0..count {
            owner.close(volume);
        }
        owner
    };
    let out_of_order = || {
        let volumes = write(&many_items(30, 2_500, None), &options(Some(8_000), None));
        let count = volumes.len();
        let mut owner = Owner::named(store(), volumes);
        // The odd volumes from the last, then the even ones from the first.
        let order: Vec<usize> = (0..count)
            .rev()
            .filter(|at| at % 2 == 1)
            .chain((0..count).filter(|at| at.is_multiple_of(2)))
            .collect();
        for volume in order {
            owner.backwards(volume, 900);
        }
        for volume in (0..count).rev() {
            owner.close(volume);
        }
        no_trouble(&owner);
        assert_eq!(owner.members.len(), 30);
        owner
    };
    // A volume whose headers change: its first copy names a file otherwise,
    // and a repair brings the real headers, which rename it where it stands.
    let renamed = || {
        let real = write(&many_items(25, 400, None), &options(None, None)).remove(0);
        let wrong = write(&many_items(25, 400, Some(9)), &options(None, None)).remove(0);
        assert_eq!(real.len(), wrong.len());
        let length = real.len() as u64;
        let mut owner = Owner::named(store(), vec![real.clone()]);
        owner.deliver_as(
            0,
            ByteRange::new(0, length),
            Provenance::Damaged,
            Some(&wrong),
        );
        owner.close(0);
        let at = find(&real, b"m00009.bin") as u64;
        owner.deliver_as(
            0,
            ByteRange::new(at - 40, at + 10),
            Provenance::Repaired,
            None,
        );
        owner.deliver_as(0, ByteRange::new(0, length), Provenance::Repaired, None);
        owner.close(0);
        assert_eq!(
            owner.renamed,
            [(9, "m0009z.bin".to_owned(), "m00009.bin".to_owned())],
            "the file the wrong headers named is renamed"
        );
        owner
    };
    // The same in a set of many volumes: a middle one comes wrong first.
    let retracted_in_a_set = || {
        let split = Some(6_000);
        let real = write(&many_items(24, 1_500, None), &options(split, None));
        let wrong = write(&many_items(24, 1_500, Some(12)), &options(split, None));
        let count = real.len();
        let at = (0..count)
            .find(|&volume| real[volume] != wrong[volume])
            .expect("a volume differs");
        let mut owner = Owner::named(store(), real.clone());
        for volume in 0..count {
            let length = real[volume].len() as u64;
            match volume == at {
                true => owner.deliver_as(
                    volume,
                    ByteRange::new(0, length),
                    Provenance::Damaged,
                    Some(&wrong[volume]),
                ),
                false => owner.frames(volume, 1_100),
            }
        }
        for volume in 0..count {
            owner.close(volume);
        }
        let length = real[at].len() as u64;
        owner.deliver_as(at, ByteRange::new(0, length), Provenance::Repaired, None);
        owner.close(at);
        owner
    };
    let scenarios: [(&str, &dyn Fn() -> Owner); 6] = [
        ("one volume", &one_volume),
        ("members spanning volumes", &spanning),
        ("encrypted", &encrypted),
        ("out of order", &out_of_order),
        ("renamed", &renamed),
        ("retracted in a set", &retracted_in_a_set),
    ];
    for (name, scenario) in scenarios {
        let owner = scenario();
        assert!(!owner.log.is_empty(), "{name}");
        assert!(!owner.members.is_empty(), "{name}");
    }
}

// A volume's parts in a range are found from where the range starts, among
// its pieces filed in data order: a volume of a few thousand stored members
// settles whole, and enciphered members kept until a repaired header
// reaches them are each given back with its record's padding.
#[test]
fn a_volume_range_finds_its_parts_from_where_it_starts() {
    let plain = || {
        let volumes = write(&many_items(2_000, 40, None), &options(None, None));
        assert_eq!(volumes.len(), 1);
        let mut owner = Owner::named(store(), volumes);
        owner.whole(16_384);
        no_trouble(&owner);
        assert_eq!(owner.members.len(), 2_000);
        owner
    };
    // RAR4 with enciphered headers, posted with one header damaged and
    // then repaired: the members after it were kept unplaced, and once the
    // repaired headers reach them each is given back with its record's
    // cipher padding.
    let mut enciphered = Options::new(Version::Rar4);
    enciphered.password = Some(PASSWORD);
    enciphered.encrypt_headers = true;
    let real = write(&many_items(300, 997, None), &enciphered).remove(0);
    let wrong = write(&many_items(300, 997, Some(150)), &enciphered).remove(0);
    assert_eq!(real.len(), wrong.len());
    let first = real.iter().zip(&wrong).position(|(a, b)| a != b).unwrap() as u64;
    let length = real.len() as u64;
    let padded = || {
        let mut owner = Owner::named(store(), vec![real.clone()]);
        owner.offer(PASSWORD);
        let whole = ByteRange::new(0, length);
        owner.deliver_as(0, whole, Provenance::Damaged, Some(&wrong));
        owner.close(0);
        let header = ByteRange::new(first.saturating_sub(64), first + 64);
        owner.deliver_as(0, header, Provenance::Repaired, None);
        owner.deliver_as(0, whole, Provenance::Repaired, None);
        owner.close(0);
        assert_eq!(owner.members.len(), 300);
        assert!(owner.members.values().all(|got| got.closed));
        owner
    };
    plain();
    // Keys derived by a first run are cached for every later one, and a
    // run under cached keys reads its headers sooner: the run asserted on
    // starts warm.
    padded();
    // A record's padding, short of a cipher block, goes back on its own
    // after the member's bytes.
    assert!(
        padded().log.iter().any(|emit| matches!(
            emit,
            weaver_graph::Emit::Unkept { range, .. } if range.len() < 16
        )),
        "no padding went back"
    );
}
