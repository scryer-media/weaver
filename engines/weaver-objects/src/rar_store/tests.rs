// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod chase;
mod contested;
mod contradicted;
mod facts;
mod literal;
mod mixed;
mod nested;
mod owner;
mod placement;
mod recovery_contracts;
mod reports;
mod settle;
mod stray;
mod wants;

use std::io::Cursor;
use std::path::PathBuf;
use std::sync::Arc;

use weaver_graph::{
    ByteRange, Claim, Emit, Located, MemberId, Object, Placement, Provenance, RecoveryKind,
    VolumeIndex, Weight, Why,
};

pub(crate) use super::writer;
use super::{RarStore, walk};
use crate::keys::{CAPACITY, Keys};
use crate::testing::payload;
use owner::Owner;
use writer::unrar;
use writer::{Item, Options, Version, write};

const PASSWORD: &str = "a-test-passphrase";

fn files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("alpha.bin", payload(1, 10_000)),
        ("beta.bin", payload(2, 5_003)),
        ("gamma.bin", payload(3, 300)),
    ]
}

fn items() -> Vec<Item> {
    files()
        .into_iter()
        .map(|(name, bytes)| Item::File(name, bytes))
        .collect()
}

fn store() -> RarStore {
    RarStore::new()
}

fn no_trouble(owner: &Owner) {
    for emit in &owner.said {
        assert!(
            !matches!(
                emit,
                Emit::Damaged { .. }
                    | Emit::Gap { .. }
                    | Emit::NeedsEngine(_)
                    | Emit::Refuse(_)
                    | Emit::Retract(_)
                    | Emit::NeedsPassword
            ),
            "unexpected {emit:?}"
        );
    }
}

// Every file whole, closed once, with nothing held back.
fn streamed(owner: &Owner) {
    let files = files();
    assert_eq!(owner.members.len(), files.len());
    for (name, bytes) in &files {
        let got = owner.member(name);
        assert_eq!(got.length, Some(bytes.len() as u64), "{name}");
        assert!(got.closed, "{name} closed");
        assert!(
            got.coverage.verified(ByteRange::new(0, bytes.len() as u64)),
            "{name} verified"
        );
        assert_eq!(&got.bytes, bytes, "{name}");
    }
    assert_eq!(owner.held(), 0);
}

fn posted_whole(owner: &Owner) {
    for volume in 0..owner.volumes.len() {
        let bytes = owner.volumes[volume].1.clone();
        assert_eq!(
            owner.posted(volume).as_deref(),
            Some(bytes.as_slice()),
            "volume {volume} posted"
        );
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> usize {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
        .expect("needle present")
}

// The emits a run makes, with bytes folded into one per member so a run in
// frames compares to one whole.
fn shape(owner: &Owner) -> Vec<String> {
    owner.said.iter().map(|emit| format!("{emit:?}")).collect()
}

fn in_frames(version: Version, frame: usize) -> Owner {
    let volumes = write(&items(), &Options::new(version));
    let mut owner = Owner::named(store(), volumes);
    owner.whole(frame);
    no_trouble(&owner);
    streamed(&owner);
    posted_whole(&owner);
    owner
}

#[test]
fn rar5_one_volume_streams_whole_in_frames_and_bytewise() {
    let whole = in_frames(Version::Rar5, usize::MAX >> 1);
    let frames = in_frames(Version::Rar5, 4096);
    let bytes = in_frames(Version::Rar5, 1);
    assert_eq!(shape(&whole), shape(&frames));
    assert_eq!(shape(&whole), shape(&bytes));
}

#[test]
fn rar4_one_volume_streams_whole_in_frames_and_bytewise() {
    let whole = in_frames(Version::Rar4, usize::MAX >> 1);
    let frames = in_frames(Version::Rar4, 4096);
    let bytes = in_frames(Version::Rar4, 1);
    assert_eq!(shape(&whole), shape(&frames));
    assert_eq!(shape(&whole), shape(&bytes));
}

#[test]
fn a_volume_delivered_backwards_streams() {
    let volumes = write(&items(), &Options::new(Version::Rar5));
    let mut owner = Owner::named(store(), volumes);
    owner.backwards(0, 777);
    owner.close(0);
    no_trouble(&owner);
    streamed(&owner);
    posted_whole(&owner);
}

fn split(version: Version) -> Options {
    let mut options = Options::new(version);
    options.split = Some(6_000);
    options
}

#[test]
fn a_file_split_across_three_volumes_arriving_out_of_order() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split(version));
        assert_eq!(volumes.len(), 3, "{version:?}");
        let mut owner = Owner::named(store(), volumes);
        for volume in [2, 0, 1] {
            owner.frames(volume, 1000);
        }
        for volume in [2, 0, 1] {
            owner.close(volume);
        }
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
    }
}

#[test]
fn rar4_old_numbering_names_its_volumes() {
    let volumes = write(&items(), &split(Version::Rar4));
    let names = ["alpha.rar", "alpha.r00", "alpha.r01"];
    let named = names
        .iter()
        .map(|name| name.to_string())
        .zip(volumes)
        .collect();
    let mut owner = Owner::new(store(), named);
    for volume in [1, 2, 0] {
        owner.frames(volume, 4096);
    }
    for volume in 0..3 {
        owner.close(volume);
    }
    no_trouble(&owner);
    streamed(&owner);
    posted_whole(&owner);
}

// The store is built on the set's last volume, and every earlier one
// arrives after it; each is placed where the set puts it, by its name, or
// by the number a RAR5 volume's headers state. A nameless RAR4 volume
// states its number only in its end record, past any front.
#[test]
fn a_set_arriving_last_volume_first_places_each_volume_where_the_set_puts_it() {
    let rar4_old = |index: usize| match index {
        0 => "alpha.rar".to_owned(),
        _ => format!("alpha.r{:02}", index - 1),
    };
    let nameless = |index: usize| format!("{:x}3c9e1f", index * 7 + 11);
    let shapes: [(Version, &dyn Fn(usize) -> String); 4] = [
        (Version::Rar5, &|index| {
            format!("alpha.part{}.rar", index + 1)
        }),
        (Version::Rar4, &|index| {
            format!("alpha.part{}.rar", index + 1)
        }),
        (Version::Rar4, &rar4_old),
        (Version::Rar5, &nameless),
    ];
    for (version, name) in shapes {
        let volumes = write(&items(), &split(version));
        let last = volumes.len() - 1;
        let named = volumes
            .into_iter()
            .enumerate()
            .map(|(index, bytes)| (name(index), bytes))
            .collect();
        let mut owner = Owner::founded(store(), named, last);
        for volume in (0..=last).rev() {
            owner.frames(volume, 4096);
        }
        for volume in (0..=last).rev() {
            owner.close(volume);
        }
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
    }
}

#[test]
fn nameless_volumes_are_grouped_by_their_headers() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split(version));
        let named = volumes
            .into_iter()
            .enumerate()
            .map(|(index, bytes)| (format!("{:x}3c9e1f", index * 7 + 11), bytes))
            .collect();
        let mut owner = Owner::new(store(), named);
        // A nameless volume is placed by what its front says about the one
        // before it, so each arrives after its predecessor's headers.
        owner.whole(4096);
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
    }
}

#[test]
fn a_nameless_volume_without_its_predecessor_is_placed_where_it_states() {
    let volumes = write(&items(), &split(Version::Rar5));
    let mut object = store();
    object.bound(VolumeIndex(0), "c0ffee", &[], None);
    // Volume 2 of the set states its number; volume 1, which nobody holds
    // yet, does not decide where it goes.
    let front = &volumes[2][..4096.min(volumes[2].len())];
    assert_eq!(
        object.claim("d00d", (front).into(), None),
        vec![VolumeIndex(2)]
    );
}

// A store holding only a set's second volume takes the first volume that
// carries on into it, never another set's first, which states the same
// number but ends on a member the second volume does not open on.
#[test]
fn a_first_volume_joins_only_the_set_it_carries_on_into() {
    let ours = write(&items(), &split(Version::Rar5));
    let theirs = write(
        &[Item::File("delta.bin", payload(4, 10_000))],
        &split(Version::Rar5),
    );
    let front = |volume: &Vec<u8>| volume[..4096.min(volume.len())].to_vec();
    let mut object = store();
    object.bound(VolumeIndex(1), "c0ffee", &front(&ours[1]), None);
    assert_eq!(
        object.claim("d00d", (&front(&theirs[0])).into(), None),
        Vec::<VolumeIndex>::new()
    );
    assert_eq!(
        object.claim("beef", (&front(&ours[0])).into(), None),
        vec![VolumeIndex(0)]
    );
}

// A one-volume set beside a numbered set of the same kind: every volume of
// either states a number, and the sets stay apart. A far volume of the
// numbered set never joins the one-volume set by its number alone: not
// where the names are two sets', and not past the volume whose end record
// says no volume follows. Held past that volume, as the one-volume set's
// first was claimed beside the other set's second, it goes back at its
// close.
#[test]
fn a_one_volume_set_and_a_numbered_set_keep_apart() {
    let mut whole = Options::new(Version::Rar5);
    whole.split = Some(1 << 20);
    let sample = write(
        &[Item::File("lantern.sample.bin", payload(6, 3_000))],
        &whole,
    )
    .remove(0);
    let set = write(&items(), &split(Version::Rar5));
    let front = |volume: &Vec<u8>| volume[..4096.min(volume.len())].to_vec();

    let mut named = store();
    named.bound(VolumeIndex(0), "lantern.sample.rar", &sample, None);
    assert_eq!(
        named.claim("alpha.part3.rar", (&front(&set[2])).into(), None),
        Vec::<VolumeIndex>::new()
    );

    let mut ended = Owner::new(store(), vec![("c0ffee".to_owned(), sample.clone())]);
    ended.frames(0, 4096);
    ended.close(0);
    assert_eq!(
        ended.object.claim("d00d", (&front(&set[2])).into(), None),
        Vec::<VolumeIndex>::new()
    );

    let posted = vec![
        ("c0ffee".to_owned(), sample),
        ("d00d".to_owned(), set[1].clone()),
    ];
    let mut beside = Owner::founded(store(), posted, 1);
    beside.frames(1, 4096);
    beside.close(1);
    beside.frames(0, 4096);
    beside.close(0);
    assert!(
        beside.said.contains(&Emit::GiveBack(VolumeIndex(1))),
        "{:?}",
        beside.said
    );
    assert_eq!(beside.member("lantern.sample.bin").bytes, payload(6, 3_000));
}

// Two numbered sets of one kind, posted together. A far volume of one never
// joins the other by the number its headers state when no held volume
// beside that number judges it and its name is the other set's; a far
// volume of the held set still joins by its name.
#[test]
fn a_far_volume_joins_only_the_set_its_name_numbers() {
    let ours = write(&items(), &split(Version::Rar5));
    let theirs = write(
        &[Item::File("delta.bin", payload(4, 20_000))],
        &split(Version::Rar5),
    );
    assert_eq!(theirs.len(), 4);
    let front = |volume: &Vec<u8>| volume[..4096.min(volume.len())].to_vec();

    let mut first = store();
    first.bound(VolumeIndex(0), "alpha.part1.rar", &front(&ours[0]), None);
    assert_eq!(
        first.claim("delta.part4.rar", (&front(&theirs[3])).into(), None),
        Vec::<VolumeIndex>::new()
    );
    assert_eq!(
        first.claim("alpha.part3.rar", (&front(&ours[2])).into(), None),
        vec![VolumeIndex(2)]
    );

    let mut last = store();
    last.bound(VolumeIndex(2), "alpha.part3.rar", &front(&ours[2]), None);
    assert_eq!(
        last.claim("delta.part1.rar", (&front(&theirs[0])).into(), None),
        Vec::<VolumeIndex>::new()
    );
    assert_eq!(
        last.claim("alpha.part1.rar", (&front(&ours[0])).into(), None),
        vec![VolumeIndex(0)]
    );
}

// A volume a store gave back is claimed by an engine by its name and front,
// as one offered fresh: another posting of a volume the engine holds is
// answered at that volume's place, so it folds into the one there.
#[test]
fn an_engine_claims_a_volume_a_store_gave_back_as_one_offered_fresh() {
    let set = write(&items(), &split(Version::Rar5));
    let front = |volume: &Vec<u8>| volume[..4096.min(volume.len())].to_vec();
    let mut engine = crate::rar_engine::RarEngine::new();
    engine.bound(VolumeIndex(0), "alpha.part1.rar", &front(&set[0]), None);
    engine.bound(VolumeIndex(1), "alpha.part2.rar", &front(&set[1]), None);
    let name = "0000000000000000000000000000beef";
    let mut giver = store();
    giver.bound(VolumeIndex(0), name, &front(&set[1]), None);
    let given = giver.give_back(VolumeIndex(0)).expect("an unmapped volume");
    let fresh = engine.claim(name, (&front(&set[1])).into(), None);
    assert_eq!(fresh, vec![VolumeIndex(1)]);
    assert_eq!(engine.reclaim(name, &front(&set[1]), None, &*given), fresh);
}

// An engine that adopts a volume a store gave back knows its front as a
// fresh bind would: a later name that numbers it elsewhere moves it no more
// than it moves one the engine bound.
#[test]
fn an_engine_adopts_a_volume_a_store_gave_back_knowing_what_a_fresh_bind_knows() {
    let set = write(&items(), &split(Version::Rar5));
    let front = |volume: &Vec<u8>| volume[..4096.min(volume.len())].to_vec();
    let name = "0000000000000000000000000000beef";
    let renamed = |engine: &mut crate::rar_engine::RarEngine| {
        let mut out = Vec::new();
        engine.renamed(VolumeIndex(1), "alpha.part3.rar", &mut out);
        out
    };
    let mut fresh = crate::rar_engine::RarEngine::new();
    fresh.bound(VolumeIndex(0), "alpha.part1.rar", &front(&set[0]), None);
    fresh.bound(VolumeIndex(1), name, &front(&set[1]), None);
    let mut adopting = crate::rar_engine::RarEngine::new();
    adopting.bound(VolumeIndex(0), "alpha.part1.rar", &front(&set[0]), None);
    let mut giver = store();
    giver.bound(VolumeIndex(0), name, &front(&set[1]), None);
    let given = giver.give_back(VolumeIndex(0)).expect("an unmapped volume");
    adopting.adopt(VolumeIndex(1), name, &front(&set[1]), None, given);
    assert_eq!(renamed(&mut adopting), renamed(&mut fresh));
    assert!(renamed(&mut fresh).is_empty());
}

// A volume posted again under another set's name, its front so far only
// the main header that states its number: the store cannot judge it yet.
// It answers the same whether the volume is offered fresh or given back
// with what was parsed of it, by a store or to an engine, and whether the
// store holds the set's volume before it or the one after, as a set
// arrives in order or backwards.
#[test]
fn a_volume_given_back_is_answered_as_one_offered_fresh() {
    let set = write(&items(), &split(Version::Rar5));
    let kdf = Arc::new(unrar_rs::KdfCache::new());
    let stated = |front: &[u8]| super::claim::front_facts(front, None, Arc::clone(&kdf));
    let front = |volume: &Vec<u8>| volume[..4096.min(volume.len())].to_vec();
    // The shortest front that states the volume's number: its main header.
    let short = (1..set[1].len())
        .map(|len| &set[1][..len])
        .find(|front| stated(front).is_some())
        .expect("a front that states its number");
    let name = "ashen.part2.rar";
    for held in [0u32, 2] {
        let case = format!("holding volume {held}");
        let mut object = store();
        let own = format!("alpha.part{}.rar", held + 1);
        object.bound(VolumeIndex(held), &own, &front(&set[held as usize]), None);
        let fresh = object.claim(name, (short).into(), None);
        assert!(matches!(fresh, Claim::NotYet(_)), "{case}: {fresh:?}");
        let mut giver = store();
        giver.bound(VolumeIndex(1), name, short, None);
        let given = giver.give_back(VolumeIndex(1)).expect(&case);
        assert_eq!(object.reclaim(name, short, None, &*given), fresh, "{case}");
        let engine = crate::engine::CarriedVolume {
            front: stated(short),
            ended: false,
            length: None,
            window: None,
        };
        assert_eq!(object.reclaim(name, short, None, &engine), fresh, "{case}");
    }
}

// A nameless RAR4 volume posted again goes where no free place takes it:
// the one held place its neighbours link it to.
#[test]
fn a_nameless_volume_posted_again_is_the_held_volume_its_neighbours_link_it_to() {
    // Each front is the whole volume, so it states the member it ends on.
    let volumes = write(&items(), &split(Version::Rar4));
    let mut object = store();
    for (index, volume) in volumes.iter().enumerate() {
        object.bound(
            VolumeIndex(index as u32),
            &format!("{:x}3c9e1f", index * 7 + 11),
            volume,
            None,
        );
    }
    assert_eq!(
        object.claim("d00d", (&volumes[1]).into(), None),
        vec![VolumeIndex(1)]
    );
}

// One member spans every volume of a nameless RAR4 set, so a middle
// volume's front links it to every free place beside the first and the
// last and states no number. It takes the lower, by links alone, and once
// its walk reads its end record, which numbers it elsewhere, it is given
// back.
#[test]
fn a_nameless_middle_volume_fitting_two_places_takes_the_lower_and_moves_when_its_end_says_otherwise()
 {
    let volumes = write(
        &[Item::File("feature.bin", payload(5, 23_000))],
        &split(Version::Rar4),
    );
    assert_eq!(volumes.len(), 4);
    // Each volume's end record states its number: more volumes follow
    // (0x0001), the number is present (0x0008).
    let numbered = |index: usize| {
        let mut bytes = volumes[index].clone();
        bytes.truncate(bytes.len() - 7);
        let flags = u16::from(index + 1 < volumes.len()) | 0x0008;
        let mut rest = vec![0x7b];
        rest.extend(flags.to_le_bytes());
        rest.extend(9u16.to_le_bytes());
        rest.extend((index as u16).to_le_bytes());
        bytes.extend((crate::grid::crc32(&rest) as u16).to_le_bytes());
        bytes.extend(rest);
        bytes
    };
    let name = |index: usize| format!("{:x}3c9e1f", index * 7 + 11);
    // The third volume arrives where the second would go.
    let posted = [0, 2, 1, 3]
        .map(|index| (name(index), numbered(index)))
        .into();
    let mut owner = Owner::new(store(), posted);
    owner
        .object
        .bound(VolumeIndex(3), &name(3), &numbered(3), None);
    owner.frames(0, 4096);
    owner.close(0);
    owner.frames(1, 4096);
    owner.close(1);
    assert!(
        owner.said.contains(&Emit::GiveBack(VolumeIndex(1))),
        "{:?}",
        owner.said
    );
}

// One stored member spans every volume of a nameless RAR4 set, so the last
// volume, arriving before the third, links to the free place after the
// second and is held there. Only its end record states its number: until
// it is read, the set is never judged by a chain that volume closes.
#[test]
fn a_nameless_volume_its_links_misplace_never_refuses_the_set() {
    let volumes = write(
        &[Item::File("feature.bin", payload(5, 23_000))],
        &split(Version::Rar4),
    );
    assert_eq!(volumes.len(), 4);
    // Each volume's end record states its number, as RAR 3.4 and later
    // write it: more volumes follow (0x0001), the number is present
    // (0x0008).
    let numbered = |index: usize| {
        let mut bytes = volumes[index].clone();
        bytes.truncate(bytes.len() - 7);
        let flags = u16::from(index + 1 < volumes.len()) | 0x0008;
        let mut rest = vec![0x7b];
        rest.extend(flags.to_le_bytes());
        rest.extend(9u16.to_le_bytes());
        rest.extend((index as u16).to_le_bytes());
        bytes.extend((crate::grid::crc32(&rest) as u16).to_le_bytes());
        bytes.extend(rest);
        bytes
    };
    let named = [0, 1, 3]
        .map(|index| (format!("{:x}3c9e1f", index * 7 + 11), numbered(index)))
        .into();
    let mut owner = Owner::new(store(), named);
    for volume in 0..2 {
        owner.frames(volume, 4096);
        owner.close(volume);
    }
    owner.frames(2, 4096);
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::NeedsEngine(_) | Emit::Refuse(_))),
        "{:?}",
        owner.said
    );
}

// A nameless RAR4 volume a founding put first holds that place by links
// alone: a claim whose front states the place, the set's real first
// volume, takes it. A claim that only links, or a holder its own headers
// place, moves nothing.
#[test]
fn a_volume_links_alone_hold_yields_to_a_claim_that_states_its_place() {
    let volumes = write(
        &[Item::File("feature.bin", payload(5, 23_000))],
        &split(Version::Rar4),
    );
    let front = |index: usize| volumes[index][..4096].to_vec();
    let mut held = store();
    held.bound(VolumeIndex(0), "c0ffee", &front(2), None);
    assert!(held.provisional(VolumeIndex(0), "beef", &front(0), None));
    assert!(!held.provisional(VolumeIndex(0), "beef", &front(1), None));
    let mut first = store();
    first.bound(VolumeIndex(0), "d00d", &front(0), None);
    assert!(!first.provisional(VolumeIndex(0), "beef", &front(0), None));
}

// A nameless RAR4 middle volume held beside the set's first by links alone
// yields its place to the volume whose name numbers it there, as a recovery
// set's rename gives it; a claimant with no such name, its front stating no
// place either, moves nothing.
#[test]
fn a_volume_links_alone_hold_yields_to_a_claim_whose_name_states_its_place() {
    let volumes = write(
        &[Item::File("feature.bin", payload(5, 23_000))],
        &split(Version::Rar4),
    );
    assert!(volumes.len() > 2);
    let front = |index: usize| volumes[index][..4096].to_vec();
    let mut held = store();
    held.bound(VolumeIndex(0), "set.part01.rar", &front(0), None);
    held.bound(VolumeIndex(1), "c0ffee", &front(2), None);
    assert!(held.provisional(VolumeIndex(1), "set.part02.rar", &front(1), None));
    assert!(!held.provisional(VolumeIndex(1), "d00d", &front(1), None));
}

#[test]
fn directories_and_empty_files_are_announced_and_closed() {
    for version in [Version::Rar5, Version::Rar4] {
        let items = vec![
            Item::Dir("docs"),
            Item::File("docs/empty.bin", Vec::new()),
            Item::File("docs/alpha.bin", payload(4, 900)),
        ];
        let volumes = write(&items, &Options::new(version));
        let mut owner = Owner::named(store(), volumes);
        owner.whole(4096);
        no_trouble(&owner);
        let dir = owner.member("docs/");
        assert_eq!(dir.length, Some(0));
        assert!(dir.closed);
        let empty = owner.member("docs/empty.bin");
        assert_eq!(empty.length, Some(0));
        assert!(empty.closed);
        assert_eq!(owner.member("docs/alpha.bin").bytes, payload(4, 900));
        posted_whole(&owner);
    }
}

// A set posted with its `.rar` and `.r00` names swapped: the real second
// volume, named as the first, founds the store at 0, where its own front
// says it is not, since it opens on a member begun before it. Its name
// settles it nowhere its headers rule out, so when the real first volume
// states position 0 the holder yields the place, solid or not.
#[test]
fn a_volume_named_first_yields_the_place_its_own_front_rules_out() {
    for solid in [false, true] {
        let mut options = split(Version::Rar4);
        options.solid = solid;
        let volumes = write(&items(), &options);
        let front = |volume: &Vec<u8>| volume[..4096.min(volume.len())].to_vec();
        let mut object = store();
        object.bound(VolumeIndex(0), "3c9e1f.rar", &front(&volumes[1]), None);
        assert!(
            object.provisional(VolumeIndex(0), "3c9e1f.r00", &front(&volumes[0]), None),
            "solid={solid}: a holder its front misplaces yields"
        );
        assert_eq!(
            object.claim("3c9e1f.r00", (&front(&volumes[0])).into(), None),
            vec![VolumeIndex(0)],
            "solid={solid}"
        );
    }
}

#[test]
fn a_volume_held_by_its_name_goes_back_when_a_rename_places_it_elsewhere() {
    let volumes = write(&items(), &split_encrypted(Version::Rar5, true));
    let front = |volume: &Vec<u8>| volume[..4096.min(volume.len())].to_vec();
    let mut object = store();
    object.bound(VolumeIndex(0), "3c9e1f.rar", &front(&volumes[1]), None);
    object.bound(VolumeIndex(1), "3c9e1f.r00", &front(&volumes[0]), None);
    let mut out = Vec::new();
    object.renamed(VolumeIndex(1), "3c9e1f.r00", &mut out);
    assert!(out.is_empty());
    object.renamed(VolumeIndex(0), "alpha.part2.rar", &mut out);
    assert!(out.contains(&Emit::GiveBack(VolumeIndex(0))), "{out:?}");
    let carried = object.give_back(VolumeIndex(0)).unwrap();
    let mut receiver = store();
    receiver.bound(VolumeIndex(0), "alpha.part1.rar", &front(&volumes[0]), None);
    assert_eq!(
        receiver.reclaim(
            "alpha.part2.rar",
            &front(&volumes[1]),
            None,
            carried.as_ref()
        ),
        vec![VolumeIndex(1)]
    );
}

#[test]
fn a_volume_contributing_output_cannot_transfer_its_parse() {
    let volumes = write(&items(), &split(Version::Rar5));
    let mut owner = Owner::named(store(), volumes);
    owner.whole(4096);
    no_trouble(&owner);
    assert!(!owner.members.is_empty());
    assert!(owner.object.carried(VolumeIndex(0)).is_none());
    let mut carriable = Vec::new();
    owner.object.carriable(&mut carriable);
    assert_eq!(carriable, Vec::new(), "every volume routes output");
    assert!(owner.object.give_back(VolumeIndex(0)).is_none());
    posted_whole(&owner);
}

#[test]
fn a_solid_set_asks_for_an_engine_before_any_member() {
    for version in [Version::Rar5, Version::Rar4] {
        let mut options = Options::new(version);
        options.solid = true;
        let volumes = write(&items(), &options);
        let mut owner = Owner::named(store(), volumes);
        owner.whole(4096);
        assert!(owner.members.is_empty(), "{version:?}");
        assert!(owner.said.contains(&Emit::NeedsEngine(Why::Compressed)));
    }
}

// A file compressed after a stored one: the store streams the stored
// files and leaves the compressed one to its run, handing nothing to an
// engine and taking nothing back.
#[test]
fn a_compressed_file_after_a_stored_one_is_left_to_the_run() {
    for version in [Version::Rar5, Version::Rar4] {
        let mut options = Options::new(version);
        options.compressed = Some(1);
        let volumes = write(&items(), &options);
        let mut owner = Owner::named(store(), volumes);
        owner.whole(4096);
        no_trouble(&owner);
        assert_eq!(owner.members.len(), 3, "{version:?}");
        for (name, bytes) in files() {
            let got = owner.member(name);
            match name {
                "beta.bin" => assert!(!got.closed && got.bytes.is_empty(), "{version:?}"),
                _ => assert!(got.closed && got.bytes == bytes, "{version:?} {name}"),
            }
        }
        let face = owner.object.engine().expect("a mixed set runs");
        assert!(face.makes(member_id(&owner, "beta.bin")));
        assert!(!face.makes(member_id(&owner, "alpha.bin")));
    }
}

// The member a file was announced as, by its name.
fn member_id(owner: &Owner, name: &str) -> MemberId {
    owner
        .members
        .iter()
        .find(|(_, got)| got.name == name)
        .map(|(id, _)| MemberId(*id))
        .unwrap_or_else(|| panic!("no member {name}"))
}

// A stored file's bytes in a volume whose headers the store has not read
// are not located yet, never unseekable: every byte of the file is a raw
// byte of some volume. Once that volume's headers are read, the same range
// answers where it lies.
#[test]
fn a_seek_into_a_volume_not_walked_yet_is_located_once_its_headers_are_read() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split(version));
        let mut owner = Owner::named(store(), volumes);
        owner.frames(0, 1000);
        owner.close(0);
        let alpha = member_id(&owner, "alpha.bin");
        let bytes = &files()[0].1;
        let length = bytes.len() as u64;
        let tail = ByteRange::new(length - 100, length);
        let whole = ByteRange::new(0, length);

        let mut extents = Vec::new();
        assert_eq!(
            owner.object.extent(alpha, tail, &mut extents),
            Located::NotYet,
            "{version:?}"
        );
        assert!(extents.is_empty(), "{version:?}");
        // What the first volume places is located; the rest is not yet.
        assert_eq!(
            owner.object.extent(alpha, whole, &mut extents),
            Located::NotYet,
            "{version:?}"
        );
        assert!(!extents.is_empty(), "{version:?}");
        assert!(
            extents.iter().all(|extent| extent.volume == VolumeIndex(0)),
            "{version:?}"
        );

        owner.frames(1, 1000);
        extents.clear();
        assert_eq!(
            owner.object.extent(alpha, tail, &mut extents),
            Located::Whole,
            "{version:?}"
        );
        assert_eq!(extents.len(), 1, "{version:?}");
        assert_eq!(extents[0].volume, VolumeIndex(1), "{version:?}");
        let at = extents[0].range;
        assert_eq!(
            &owner.volumes[1].1[at.start as usize..at.end as usize],
            &bytes[(length - 100) as usize..],
            "{version:?}"
        );
        extents.clear();
        assert_eq!(
            owner.object.extent(alpha, whole, &mut extents),
            Located::Whole,
            "{version:?}"
        );
        assert_eq!(
            extents.iter().map(|extent| extent.range.len()).sum::<u64>(),
            length,
            "{version:?}"
        );
    }
}

// Under a compressed set there is nothing to seek into: the store gives the
// set to an engine, whose members are no run of the volumes' raw bytes, so
// a seek into any of them is unseekable.
#[test]
fn a_seek_under_a_compressed_set_is_unseekable() {
    for version in [Version::Rar5, Version::Rar4] {
        let mut options = Options::new(version);
        options.solid = true;
        let volumes = write(&items(), &options);
        let mut owner = Owner::named(store(), volumes);
        owner.whole(4096);
        assert!(owner.said.contains(&Emit::NeedsEngine(Why::Compressed)));
        let engine = crate::rar_engine::RarEngine::new();
        let mut extents = Vec::new();
        assert_eq!(
            engine.extent(MemberId(0), ByteRange::new(0, 100), &mut extents),
            Located::Never,
            "{version:?}"
        );
        assert!(extents.is_empty(), "{version:?}");
    }
}

fn encrypted(version: Version, headers: bool) -> Options {
    let mut options = Options::new(version);
    options.password = Some(PASSWORD);
    options.encrypt_headers = headers;
    options
}

fn split_encrypted(version: Version, headers: bool) -> Options {
    let mut options = encrypted(version, headers);
    options.split = split(version).split;
    options
}

#[test]
fn encrypted_files_open_after_a_password_out_of_order() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split_encrypted(version, false));
        let mut owner = Owner::named(store(), volumes);
        for volume in [1, 2, 0] {
            owner.backwards(volume, 1500);
        }
        assert!(owner.said.contains(&Emit::NeedsPassword), "{version:?}");
        owner.offer(PASSWORD);
        for volume in 0..3 {
            owner.close(volume);
        }
        owner.said.retain(|emit| *emit != Emit::NeedsPassword);
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
    }
}

#[test]
fn rar5_files_without_a_check_value_open_and_verify() {
    let mut options = encrypted(Version::Rar5, false);
    options.check = false;
    options.hash_key = true;
    let volumes = write(&items(), &options);
    let mut owner = Owner::named(store(), volumes);
    owner.offer(PASSWORD);
    owner.whole(4096);
    owner.said.retain(|emit| *emit != Emit::NeedsPassword);
    no_trouble(&owner);
    streamed(&owner);
    posted_whole(&owner);
}

#[test]
fn a_wrong_password_then_the_right_one() {
    let volumes = write(&items(), &encrypted(Version::Rar5, false));
    let mut owner = Owner::named(store(), volumes);
    owner.frames(0, 4096);
    owner.offer("not-the-passphrase");
    assert!(owner.members.values().all(|got| got.bytes.is_empty()));
    owner.offer(PASSWORD);
    owner.close(0);
    owner.said.retain(|emit| *emit != Emit::NeedsPassword);
    no_trouble(&owner);
    streamed(&owner);
    posted_whole(&owner);
}

// A RAR4 file key has no check of its own, so a candidate that did not open
// the headers keys the files on trial: a whole-file checksum that fails on
// bytes as they were posted condemns it, the store asks for every part it
// read again, and the next candidate opens the same bytes.
#[test]
fn a_wrong_rar4_key_on_verified_bytes_is_condemned_and_the_right_one_opens_the_same_bytes() {
    let volumes = write(&items(), &encrypted(Version::Rar4, false));
    let mut owner = Owner::named(store(), volumes);
    owner.frames(0, 4096);
    owner.offer("not-the-passphrase");
    let asked_again = owner
        .said
        .iter()
        .filter(|emit| matches!(emit, Emit::Again { .. }))
        .count();
    assert_eq!(asked_again, files().len(), "one part of each file, once");
    assert!(owner.members.values().all(|got| !got.closed));
    owner.offer(PASSWORD);
    owner.close(0);
    owner
        .said
        .retain(|emit| !matches!(emit, Emit::NeedsPassword | Emit::Again { .. }));
    no_trouble(&owner);
    streamed(&owner);
    posted_whole(&owner);
}

// A wrong RAR4 key condemned over a file larger than a cipher stride: its
// part, read back as it was posted, is re-enciphered from its plaintext no
// more than a piece at a time, however long the part, and the right key then
// opens the same bytes.
#[test]
fn a_condemned_rar4_part_is_read_back_a_bounded_piece_at_a_time() {
    let large = payload(4, 2 * crate::crypt::STRIDE as usize + 12_345);
    let items = vec![Item::File("large.bin", large.clone())];
    let volumes = write(&items, &encrypted(Version::Rar4, false));
    let mut owner = Owner::named(store(), volumes);
    owner.frames(0, 1 << 16);
    owner.offer("not-the-passphrase");
    let again: Vec<ByteRange> = owner
        .said
        .iter()
        .filter_map(|emit| match emit {
            Emit::Again { range, .. } => Some(*range),
            _ => None,
        })
        .collect();
    assert_eq!(again.len(), 1, "one part, once");
    assert!(again[0].len() > large.len() as u64, "the whole part");
    assert!(owner.again_read_most > 0, "read back");
    assert!(
        owner.again_read_most <= weaver_graph::AGAIN_PIECE,
        "one read of {}",
        owner.again_read_most
    );

    owner.offer(PASSWORD);
    owner.close(0);
    owner
        .said
        .retain(|emit| !matches!(emit, Emit::NeedsPassword | Emit::Again { .. }));
    no_trouble(&owner);
    let got = owner.member("large.bin");
    assert!(got.closed);
    assert!(got.coverage.verified(ByteRange::new(0, large.len() as u64)));
    assert!(got.bytes == large, "byte-identical");
    assert_eq!(owner.held(), 0);
    posted_whole(&owner);
}

// The same failure on bytes not verified is damage: nothing is condemned
// while the files' bytes stand as they came, and once a repair verifies
// them and they fail again, the candidate is condemned and the next opens
// them. Only file data comes damaged; where it lies is what the store
// places at members once it has walked the volume.
#[test]
fn a_wrong_rar4_key_on_unverified_bytes_is_damage_until_repaired() {
    let volumes = write(&items(), &encrypted(Version::Rar4, false));
    let length = volumes[0].len() as u64;
    let whole = ByteRange::new(0, length);
    let mut walked = Owner::named(store(), volumes.clone());
    walked.offer(PASSWORD);
    walked.deliver(0, whole);
    let mut placements = Vec::new();
    walked.object.locate(VolumeIndex(0), whole, &mut placements);
    let mut at = 0;
    let mut data = Vec::new();
    for placement in &placements {
        let range = ByteRange::at(at, placement.len());
        data.push((range, matches!(placement, Placement::Member { .. })));
        at = range.end;
    }
    assert!(data.iter().filter(|(_, member)| *member).count() >= files().len());

    let mut owner = Owner::named(store(), volumes);
    owner.offer("not-the-passphrase");
    owner.offer(PASSWORD);
    for (range, member) in &data {
        let provenance = match member {
            true => Provenance::Damaged,
            false => Provenance::Fresh,
        };
        owner.deliver_as(0, *range, provenance, None);
    }
    let asked_again = |owner: &Owner| {
        owner
            .said
            .iter()
            .filter(|emit| matches!(emit, Emit::Again { .. }))
            .count()
    };
    assert_eq!(asked_again(&owner), 0, "{:?}", owner.said);
    assert_eq!(owner.members.len(), files().len());
    assert!(owner.members.values().all(|got| {
        got.coverage
            .runs()
            .all(|run| run.provenance == Provenance::Damaged)
    }));
    for (range, member) in &data {
        if *member {
            owner.deliver_as(0, *range, Provenance::Repaired, None);
        }
    }
    owner.close(0);
    assert_eq!(asked_again(&owner), files().len(), "one part of each file");
    owner
        .said
        .retain(|emit| !matches!(emit, Emit::NeedsPassword | Emit::Again { .. }));
    no_trouble(&owner);
    streamed(&owner);
    posted_whole(&owner);
}

// Where a single RAR4 volume's bytes go: each range in volume order, with
// whether it is a file's data.
fn rar4_data(volumes: &[Vec<u8>]) -> Vec<(ByteRange, bool)> {
    let whole = ByteRange::new(0, volumes[0].len() as u64);
    let mut walked = Owner::named(store(), volumes.to_vec());
    walked.offer(PASSWORD);
    walked.deliver(0, whole);
    let mut placements = Vec::new();
    walked.object.locate(VolumeIndex(0), whole, &mut placements);
    let mut at = 0;
    let mut data = Vec::new();
    for placement in &placements {
        let range = ByteRange::at(at, placement.len());
        data.push((range, matches!(placement, Placement::Member { .. })));
        at = range.end;
    }
    data
}

// A RAR4 volume posted with a byte of the first file's data wrong, its
// checksums passing as a post made after the recovery set was: the file's
// own checksum fails on bytes as they were posted, condemning the one
// candidate on trial, until a repair rewrites them. Returns the owner and
// the range the repair rewrites.
fn rar4_posted_wrong(secret: &str) -> (Owner, ByteRange) {
    let volumes = write(&items(), &encrypted(Version::Rar4, false));
    let data = rar4_data(&volumes);
    let (wrong, _) = *data.iter().find(|(_, member)| *member).expect("file data");
    let mut posted = volumes[0][wrong.start as usize..wrong.end as usize].to_vec();
    posted[0] ^= 0x5a;
    let mut owner = Owner::named(store(), volumes);
    owner.offer(secret);
    for (range, _) in &data {
        let bytes = (*range == wrong).then_some(posted.as_slice());
        owner.deliver_as(0, *range, Provenance::Fresh, bytes);
    }
    owner.close(0);
    assert!(
        owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Again { .. })),
        "condemned: {:?}",
        owner.said
    );
    assert!(owner.members.values().all(|got| !got.closed));
    (owner, wrong)
}

// The one candidate was condemned over bytes posted wrong. Once a repair
// rewrites them and the job is quiet, it is tried again on them, and opens
// every file.
#[test]
fn a_rar4_key_condemned_over_bytes_posted_wrong_opens_them_once_repaired() {
    let (mut owner, wrong) = rar4_posted_wrong(PASSWORD);
    owner.deliver_as(0, wrong, Provenance::Repaired, None);
    // The tree hands held bytes back to a store that places them anew.
    owner.quiet();
    owner.settle();
    assert!(
        !owner.said.contains(&Emit::Refuse(Why::Encrypted)),
        "{:?}",
        owner.said
    );
    owner.said.retain(|emit| {
        !matches!(
            emit,
            Emit::NeedsPassword | Emit::Again { .. } | Emit::Damaged { .. }
        )
    });
    no_trouble(&owner);
    streamed(&owner);
}

// A wrong candidate condemned over bytes posted wrong is tried again once
// they are repaired, condemned again by the same checksum, and the set
// needs a password.
#[test]
fn a_wrong_rar4_key_condemned_over_bytes_posted_wrong_is_condemned_again_once_repaired() {
    let (mut owner, wrong) = rar4_posted_wrong("not-the-passphrase");
    owner.deliver_as(0, wrong, Provenance::Repaired, None);
    owner.said.clear();
    owner.quiet();
    owner.settle();
    assert!(
        owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Again { .. })),
        "tried again: {:?}",
        owner.said
    );
    assert!(!owner.said.contains(&Emit::Refuse(Why::Encrypted)));
    assert!(owner.members.values().all(|got| !got.closed));
    owner.said.clear();
    owner.quiet();
    assert!(
        owner.said.contains(&Emit::Refuse(Why::Encrypted)),
        "{:?}",
        owner.said
    );
}

#[test]
fn every_rar4_candidate_wrong_on_verified_bytes_needs_a_password() {
    let volumes = write(&items(), &encrypted(Version::Rar4, false));
    let mut owner = Owner::named(store(), volumes);
    owner.frames(0, 4096);
    owner.offer("not-the-passphrase");
    owner.offer("not-that-either");
    owner.close(0);
    assert!(owner.members.values().all(|got| !got.closed));
    assert!(!owner.said.contains(&Emit::Refuse(Why::Encrypted)));
    owner.quiet();
    assert!(owner.said.contains(&Emit::Refuse(Why::Encrypted)));
}

// RAR5 proves a candidate by its password check; RAR4 lets it through to
// the walk, whose first header refutes a wrong one by its CRC.
#[test]
fn encrypted_headers_open_with_the_password() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split_encrypted(version, true));
        let mut owner = Owner::new(
            store(),
            volumes
                .into_iter()
                .enumerate()
                .map(|(index, bytes)| (format!("alpha.part{}.rar", index + 1), bytes))
                .collect(),
        );
        owner.frames(0, 4096);
        assert!(owner.said.contains(&Emit::NeedsPassword), "{version:?}");
        assert!(owner.members.is_empty());
        owner.offer("not-the-passphrase");
        assert!(owner.members.is_empty(), "{version:?}");
        owner.offer(PASSWORD);
        owner.whole(4096);
        owner.said.retain(|emit| *emit != Emit::NeedsPassword);
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
    }
}

#[test]
fn encrypted_headers_without_the_password_are_refused_at_quiet() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &encrypted(version, true));
        let mut owner = Owner::named(store(), volumes);
        owner.frames(0, 4096);
        owner.offer("not-the-passphrase");
        owner.close(0);
        // The question is still open: a candidate may yet answer it.
        assert!(
            !owner.said.contains(&Emit::Refuse(Why::EncryptedHeader)),
            "{version:?}"
        );
        assert!(owner.members.is_empty(), "{version:?}");
        owner.quiet();
        assert!(
            owner.said.contains(&Emit::Refuse(Why::EncryptedHeader)),
            "{version:?} {:?}",
            owner.said
        );
    }
}

// A volume whose walk stopped at its enciphered headers has stated nothing
// yet: the engine it is handed to holds no front for it, so a store it is
// given back to places it by its name, not by a verdict nothing read.
#[test]
fn an_unread_encrypted_volume_hands_its_engine_no_front() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split_encrypted(version, true));
        let front = volumes[0][..volumes[0].len().min(4096)].to_vec();
        let mut owner = Owner::named(store(), volumes);
        owner.frames(0, 4096);
        assert!(owner.said.contains(&Emit::NeedsPassword), "{version:?}");
        let carried = owner
            .object
            .engine_volume(VolumeIndex(0))
            .expect("the store holds the volume")
            .downcast::<crate::engine::CarriedVolume<unrar_rs::RarVolumeFacts>>()
            .expect("a store hands its engine a carried volume");
        assert!(carried.front.is_none(), "{version:?} {:?}", carried.front);
        assert_eq!(
            store().reclaim("other.part02.rar", &front, None, &*carried),
            vec![VolumeIndex(1)],
            "{version:?}"
        );
    }
}

#[test]
fn encrypted_files_without_the_password_are_refused_at_quiet() {
    let volumes = write(&items(), &encrypted(Version::Rar5, false));
    let mut owner = Owner::named(store(), volumes);
    owner.frames(0, 4096);
    owner.offer("not-the-passphrase");
    owner.close(0);
    assert!(!owner.said.contains(&Emit::Refuse(Why::Encrypted)));
    owner.quiet();
    assert!(owner.said.contains(&Emit::Refuse(Why::Encrypted)));
}

// A file key is derived away from the loop: the offer that names the
// password derives nothing and says nothing of the files, the store holds
// the derivation as work, and the files open once it comes back.
#[test]
fn a_file_key_is_derived_on_the_loan_not_in_the_offer() {
    for version in [Version::Rar5, Version::Rar4] {
        let keys = Arc::new(Keys::new(CAPACITY));
        let volumes = write(&items(), &encrypted(version, false));
        let mut owner = Owner::named(RarStore::with_keys(Arc::clone(&keys)), volumes);
        owner.frames(0, 4096);
        assert!(!owner.object.work_due(), "{version:?}");
        let mut out = Vec::new();
        owner.object.offer_password(PASSWORD, &mut out);
        assert_eq!(keys.derivations(), 0, "{version:?}");
        assert!(owner.object.work_due(), "{version:?}");
        assert!(
            !out.iter().any(|emit| matches!(emit, Emit::Bytes { .. })),
            "{version:?} {out:?}"
        );
        owner.settle();
        owner.close(0);
        owner.said.retain(|emit| *emit != Emit::NeedsPassword);
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
        assert!(keys.derivations() > 0, "{version:?}");
        assert!(!owner.object.work_due(), "{version:?}");
    }
}

// The cache answers a file key's lookup, then other jobs push every entry
// out: the store takes the answer it was given, and a key the cache no
// longer holds is derived on the loan, never in the offer.
#[test]
fn a_file_key_the_cache_drops_after_answering_is_not_derived_in_the_offer() {
    for version in [Version::Rar5, Version::Rar4] {
        let keys = Arc::new(Keys::new(CAPACITY));
        let volumes = write(&items(), &encrypted(version, false));
        let mut first = Owner::named(RarStore::with_keys(Arc::clone(&keys)), volumes.clone());
        first.offer(PASSWORD);
        first.whole(4096);
        let derived = keys.derivations();
        assert!(derived > 0, "{version:?}");

        let mut owner = Owner::named(RarStore::with_keys(Arc::clone(&keys)), volumes);
        owner.frames(0, 4096);
        keys.evict_after_next_get();
        owner.offer_unworked(PASSWORD);
        assert_eq!(
            keys.derivations(),
            derived,
            "{version:?} derived in the offer"
        );
        assert!(owner.object.work_due(), "{version:?}");
        owner.settle();
        owner.close(0);
        owner.said.retain(|emit| *emit != Emit::NeedsPassword);
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
        assert!(
            keys.derivations() > derived,
            "{version:?} derived on the loan"
        );
        assert!(!owner.object.work_due(), "{version:?}");
    }
}

// Enciphered headers are checked away from the loop: neither the delivery
// that finds them nor the offer that names a candidate runs a key
// derivation; the check is the store's work, and a wrong candidate then the
// right one end as they did inline.
fn header_check_on_the_loan(version: Version) {
    let keys = Arc::new(Keys::new(CAPACITY));
    let derivations = |keys: &Keys| {
        let kdf = keys.kdf();
        kdf.rar5_derivation_count() + kdf.rar4_derivation_count() + keys.derivations()
    };
    let volumes = write(&items(), &encrypted(version, true));
    let length = volumes[0].len() as u64;
    let mut owner = Owner::named(RarStore::with_keys(Arc::clone(&keys)), volumes);
    owner.offer_unworked("not-the-passphrase");
    assert!(!owner.object.work_due(), "{version:?}");

    owner.deliver_unworked(0, ByteRange::new(0, length));
    assert_eq!(derivations(&keys), 0, "{version:?} derived in the delivery");
    assert!(owner.object.work_due(), "{version:?}");
    assert!(owner.object.headers_open.is_none(), "{version:?}");
    assert!(!owner.said.contains(&Emit::NeedsPassword), "{version:?}");
    owner.settle();
    assert!(derivations(&keys) > 0, "{version:?}");
    assert!(owner.said.contains(&Emit::NeedsPassword), "{version:?}");
    assert!(owner.object.headers_open.is_none(), "{version:?}");
    assert!(owner.members.is_empty(), "{version:?}");
    assert!(!owner.object.work_due(), "{version:?}");

    let before = derivations(&keys);
    owner.offer_unworked(PASSWORD);
    assert_eq!(
        derivations(&keys),
        before,
        "{version:?} derived in the offer"
    );
    assert!(owner.object.work_due(), "{version:?}");
    assert!(owner.object.headers_open.is_none(), "{version:?}");
    owner.settle();
    assert_eq!(owner.object.headers_open, Some(1), "{version:?}");
    owner.close(0);
    owner.said.retain(|emit| *emit != Emit::NeedsPassword);
    no_trouble(&owner);
    streamed(&owner);
    posted_whole(&owner);
    assert!(!owner.object.work_due(), "{version:?}");
}

#[test]
fn a_rar5_header_check_runs_on_the_loan_not_in_the_delivery_or_the_offer() {
    header_check_on_the_loan(Version::Rar5);
}

#[test]
fn a_rar4_header_check_runs_on_the_loan_not_in_the_delivery_or_the_offer() {
    header_check_on_the_loan(Version::Rar4);
}

// Only wrong candidates: the check on the loan refutes each, the store asks,
// and at quiet the headers are refused, as inline.
#[test]
fn wrong_header_candidates_are_refuted_on_the_loan_and_refused_at_quiet() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &encrypted(version, true));
        let length = volumes[0].len() as u64;
        let mut owner = Owner::named(RarStore::with_keys(Arc::new(Keys::new(CAPACITY))), volumes);
        owner.offer_unworked("not-the-passphrase");
        owner.offer_unworked("not-that-either");
        owner.deliver_unworked(0, ByteRange::new(0, length));
        assert!(owner.object.work_due(), "{version:?}");
        assert!(!owner.said.contains(&Emit::NeedsPassword), "{version:?}");
        owner.settle();
        assert!(owner.said.contains(&Emit::NeedsPassword), "{version:?}");
        assert!(
            owner
                .object
                .candidates
                .iter()
                .all(|candidate| candidate.headers_wrong),
            "{version:?}"
        );
        owner.close(0);
        assert!(owner.members.is_empty(), "{version:?}");
        owner.quiet();
        assert!(
            owner.said.contains(&Emit::Refuse(Why::EncryptedHeader)),
            "{version:?} {:?}",
            owner.said
        );
    }
}

// One key cache per process: a second store offered the same password over
// the same salts derives nothing, neither a file key nor a header check.
#[test]
fn two_stores_with_one_password_and_salt_derive_once() {
    for (version, headers) in [
        (Version::Rar5, false),
        (Version::Rar4, false),
        (Version::Rar5, true),
    ] {
        let keys = Arc::new(Keys::new(CAPACITY));
        let volumes = write(&items(), &encrypted(version, headers));
        let mut counts = Vec::new();
        for _ in 0..2 {
            let object = RarStore::with_keys(Arc::clone(&keys));
            let mut owner = Owner::named(object, volumes.clone());
            owner.offer(PASSWORD);
            owner.whole(4096);
            owner.said.retain(|emit| *emit != Emit::NeedsPassword);
            no_trouble(&owner);
            streamed(&owner);
            let kdf = keys.kdf();
            let derived = kdf.rar5_derivation_count() + kdf.rar4_derivation_count();
            counts.push((keys.derivations(), derived));
        }
        assert!(counts[0].1 > 0, "{version:?} {headers}");
        assert_eq!(counts[0], counts[1], "{version:?} {headers}");
    }
}

// A later volume's first two articles trade places: the second's bytes stand
// at the volume's front, and the first's, with the volume's signature, sit
// in a range that was lost. Nothing of a lost range is read, whatever bytes
// a copy left there, so no member header is taken from it and no member is
// said to run past the volume's end.
#[test]
fn a_lost_range_is_never_read_for_headers() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split(version));
        let real = volumes[1].clone();
        let length = real.len() as u64;
        let mut owner = Owner::named(store(), volumes);
        for volume in [0, 2] {
            owner.frames(volume, 1000);
            owner.close(volume);
        }
        let front = ByteRange::new(0, 768);
        let lost = ByteRange::new(768, 1536);
        owner.deliver_as(1, front, Provenance::Fresh, Some(&real[768..1536]));
        owner.deliver_as(1, lost, Provenance::Lost, Some(&real[..768]));
        owner.deliver(1, ByteRange::new(lost.end, length));
        owner.close(1);
        let past = owner.said.iter().any(|emit| {
            matches!(emit, Emit::Damaged { volume: VolumeIndex(1), range } if range.end > length)
        });
        assert!(!past, "{version:?} {:?}", owner.said);
    }
}

#[test]
fn a_damaged_file_header_waits_for_repair() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &Options::new(version));
        let real = volumes[0].clone();
        let at = find(&real, b"beta.bin");
        let mut bad = real.clone();
        bad[at] ^= 0x20;
        let mut owner = Owner::named(store(), volumes);
        let length = real.len() as u64;
        let header = ByteRange::new(at as u64 - 40, at as u64 + 8);
        owner.deliver(0, ByteRange::new(0, header.start));
        owner.deliver_as(
            0,
            header,
            Provenance::Damaged,
            Some(&bad[header.start as usize..header.end as usize]),
        );
        owner.deliver(0, ByteRange::new(header.end, length));
        let damaged = owner.said.iter().any(|emit| {
            matches!(emit, Emit::Damaged { volume: VolumeIndex(0), range } if range.contains(at as u64))
        });
        assert!(damaged, "{version:?} {:?}", owner.said);
        assert_eq!(owner.members.len(), 1, "only the file before it");
        owner.deliver_as(0, header, Provenance::Repaired, None);
        owner.close(0);
        streamed(&owner);
        posted_whole(&owner);
    }
}

// The flags of the end record the writer closes a volume with: where it
// says whether a volume follows.
fn end_flags(version: Version, volume: &[u8]) -> ByteRange {
    let length = volume.len() as u64;
    match version {
        Version::Rar5 => ByteRange::new(length - 2, length),
        Version::Rar4 => ByteRange::new(length - 4, length - 2),
    }
}

// A volume's end record arrives damaged, its flags zeroes, so read as it
// stands it says no volume follows. The set does not end there: the volumes
// after it stay held, and the repair that brings the real bytes reads the
// set whole.
#[test]
fn a_damaged_end_record_never_ends_the_set() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split(version));
        let flags = end_flags(version, &volumes[0]);
        let length = volumes[0].len() as u64;
        let mut owner = Owner::named(store(), volumes);
        for volume in [1, 2] {
            owner.frames(volume, 1000);
            owner.close(volume);
        }
        owner.deliver(0, ByteRange::new(0, flags.start));
        owner.deliver_as(
            0,
            flags,
            Provenance::Damaged,
            Some(&vec![0; flags.len() as usize]),
        );
        owner.deliver(0, ByteRange::new(flags.end, length));
        owner.close(0);
        assert!(
            !owner
                .said
                .iter()
                .any(|emit| matches!(emit, Emit::GiveBack(_))),
            "{version:?} {:?}",
            owner.said
        );
        owner.deliver_as(0, flags, Provenance::Repaired, None);
        owner.close(0);
        streamed(&owner);
        posted_whole(&owner);
    }
}

// Every volume comes whole and the set is laid end to end; then, before any
// volume closes, the middle volume's end record comes again damaged. The
// walk stops trusting that record, so the layout reaches no further than
// the middle volume. The last volume's parts were placed already: they stay
// where they went, its bytes are still posted whole, and the repair that
// brings the real record reads the set whole.
#[test]
fn a_volume_unlinked_after_its_parts_were_placed_keeps_them() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split(version));
        assert_eq!(volumes.len(), 3, "{version:?}");
        let flags = end_flags(version, &volumes[1]);
        let last = volumes[2].len() as u64;
        let mut owner = Owner::named(store(), volumes);
        for volume in 0..owner.volumes.len() {
            owner.frames(volume, 1000);
        }
        posted_whole(&owner);
        owner.deliver_as(
            1,
            flags,
            Provenance::Damaged,
            Some(&vec![0; flags.len() as usize]),
        );
        let mut placements = Vec::new();
        owner
            .object
            .locate(VolumeIndex(2), ByteRange::new(0, last), &mut placements);
        assert!(
            !placements
                .iter()
                .any(|placement| matches!(placement, Placement::Held { .. })),
            "{version:?} {placements:?}"
        );
        assert_eq!(
            owner.posted(2).as_deref(),
            Some(owner.volumes[2].1.as_slice()),
            "{version:?} last volume posted"
        );
        owner.deliver_as(1, flags, Provenance::Repaired, None);
        for volume in 0..owner.volumes.len() {
            owner.close(volume);
        }
        streamed(&owner);
        posted_whole(&owner);
    }
}

#[test]
fn a_repair_behind_an_announced_stored_member_renames_it_where_it_stands() {
    for version in [Version::Rar5, Version::Rar4] {
        let real = write(&items(), &Options::new(version)).remove(0);
        // Wrong bytes whose header checksums hold: the same set with its
        // first file under another name, so only a repair can tell.
        let mut other = items();
        other[0] = Item::File("alphz.bin", files()[0].1.clone());
        let wrong = write(&other, &Options::new(version)).remove(0);
        assert_eq!(real.len(), wrong.len());
        let length = real.len() as u64;
        let mut owner = Owner::named(store(), vec![real.clone()]);
        owner.deliver_as(
            0,
            ByteRange::new(0, length),
            Provenance::Damaged,
            Some(&wrong),
        );
        // Damaged bytes stay out of the walk until their volume closes.
        owner.close(0);
        owner.member("alphz.bin");
        let at = find(&real, b"alpha.bin") as u64;
        let header = ByteRange::new(at.saturating_sub(40), at + 9);
        owner.deliver_as(0, header, Provenance::Repaired, None);
        // The repaired header names the member otherwise over the same
        // pieces: it is renamed where it stands, not retracted.
        assert_eq!(
            owner.renamed,
            [(0, "alphz.bin".to_owned(), "alpha.bin".to_owned())],
            "{version:?}"
        );
        assert!(
            !owner
                .said
                .iter()
                .any(|emit| matches!(emit, Emit::Retract(_))),
            "{version:?} {:?}",
            owner.said
        );
        // The rest of the volume comes again from a second source.
        owner.deliver_as(0, ByteRange::new(0, length), Provenance::Repaired, None);
        owner.close(0);
        streamed(&owner);
        posted_whole(&owner);
    }
}

// A set posted with its first file under another name, every byte passing
// its checksums, streams each file under the name posted. A repair
// of the first file's header names it as it should be over the same pieces:
// the store renames it where it stands, retracts nothing, and writes no byte
// again, neither of it nor of the files after it.
#[test]
fn a_repaired_header_renaming_a_stored_member_writes_nothing_again() {
    for version in [Version::Rar5, Version::Rar4] {
        let real = write(&items(), &Options::new(version));
        let mut other = items();
        other[0] = Item::File("alphz.bin", files()[0].1.clone());
        let wrong = write(&other, &Options::new(version));
        assert_eq!(real.len(), wrong.len(), "{version:?}");
        let mut owner = Owner::named(store(), real.clone());
        for (volume, bytes) in wrong.iter().enumerate() {
            assert_eq!(bytes.len(), real[volume].len(), "{version:?}");
            owner.deliver_as(
                volume,
                ByteRange::new(0, bytes.len() as u64),
                Provenance::Fresh,
                Some(bytes),
            );
            owner.close(volume);
        }
        assert!(owner.member("alphz.bin").closed, "{version:?}");
        let before = owner.log.len();
        let at = find(&real[0], b"alpha.bin") as u64;
        let header = ByteRange::new(at.saturating_sub(40), at + 9);
        owner.deliver_as(0, header, Provenance::Repaired, None);
        assert_eq!(
            owner.renamed,
            [(0, "alphz.bin".to_owned(), "alpha.bin".to_owned())],
            "{version:?}"
        );
        let since = &owner.log[before..];
        assert!(
            !since
                .iter()
                .any(|emit| matches!(emit, Emit::Retract(_) | Emit::Bytes { .. })),
            "{version:?} {since:?}"
        );
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
    }
}

// The first volume is said shorter than it is and closes on what came; then
// it is said at its real length while the headers at that end are not in
// yet. Until they come the layout reaches no further than that volume, and
// the files it placed past it stand: none is started over, and each comes
// out whole once the rest of the volume comes.
#[test]
fn a_volume_said_longer_before_its_end_is_in_keeps_the_files_it_placed() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split(version));
        let length = volumes[0].len() as u64;
        let cut = length / 2;
        let mut owner = Owner::named(store(), volumes);
        owner.sized_as(0, cut);
        for volume in [1, 2] {
            owner.frames(volume, 1000);
            owner.close(volume);
        }
        owner.deliver(0, ByteRange::new(0, cut));
        owner.close(0);
        owner.sized_as(0, length);
        owner.deliver_as(0, ByteRange::new(cut, length), Provenance::Repaired, None);
        assert!(
            !owner
                .said
                .iter()
                .any(|emit| matches!(emit, Emit::Retract(_))),
            "{version:?} {:?}",
            owner.said
        );
        streamed(&owner);
        posted_whole(&owner);
    }
}

// An article delivered damaged runs from the first file's data over the
// next file's header, intact, into that file's data. The walk reads damaged
// bytes only once the volume closes, so until then the store keeps the
// article from that header on as its own. The close names the file whose
// first bytes it kept, with no byte arriving: the store says they are no
// longer its own, and the file gets them, as they came, from where the
// owner kept them.
#[test]
fn bytes_kept_behind_a_header_read_at_close_reach_the_file_it_names() {
    for version in [Version::Rar5, Version::Rar4] {
        let real = write(&items(), &Options::new(version)).remove(0);
        let [(_, alpha), (_, beta), _] = &files()[..] else {
            unreachable!("three files")
        };
        let alpha_end = (find(&real, &alpha[..64]) + alpha.len()) as u64;
        let beta_at = find(&real, &beta[..64]) as u64;
        let article = ByteRange::new(alpha_end - 100, beta_at + 100);
        let length = real.len() as u64;
        let mut owner = Owner::named(store(), vec![real]);
        owner.deliver(0, ByteRange::new(0, article.start));
        owner.deliver_as(0, article, Provenance::Damaged, None);
        owner.deliver(0, ByteRange::new(article.end, length));
        assert_eq!(
            owner.members.len(),
            1,
            "{version:?} only the file before it"
        );
        owner.close(0);
        let got = owner.member("beta.bin");
        assert!(got.bytes == *beta, "{version:?}");
        assert!(
            got.coverage.covered(ByteRange::new(0, beta.len() as u64)),
            "{version:?}"
        );
        assert!(
            got.coverage.damaged(ByteRange::new(0, 100)),
            "{version:?} the kept bytes came damaged"
        );
        assert!(
            got.coverage
                .verified(ByteRange::new(100, beta.len() as u64)),
            "{version:?}"
        );
        assert!(
            owner.said.iter().any(|emit| matches!(
                emit,
                Emit::Unkept { volume: VolumeIndex(0), range, .. } if range.start == beta_at
            )),
            "{version:?} {:?}",
            owner.said
        );
    }
}

// A damaged article inside the first part of a split file: the namespace
// already marks it where it lies, so neither the part's own CRC nor the
// file's blames anything, and the repair is what they judge.
#[test]
fn bytes_that_came_damaged_are_never_blamed_on_their_part() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split(version));
        let real = volumes[0].clone();
        let at = (find(&real, &files()[0].1[..64]) + 1000) as u64;
        let article = ByteRange::new(at, at + 200);
        let mut bad = real[article.start as usize..article.end as usize].to_vec();
        bad[17] ^= 0xff;
        let mut owner = Owner::named(store(), volumes);
        let length = real.len() as u64;
        owner.deliver(0, ByteRange::new(0, article.start));
        owner.deliver_as(0, article, Provenance::Damaged, Some(&bad));
        owner.deliver(0, ByteRange::new(article.end, length));
        for volume in 1..owner.volumes.len() {
            owner.deliver(
                volume,
                ByteRange::new(0, owner.volumes[volume].1.len() as u64),
            );
        }
        for volume in 0..owner.volumes.len() {
            owner.close(volume);
        }
        no_trouble(&owner);
        owner.deliver_as(0, article, Provenance::Repaired, None);
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
    }
}

#[test]
fn the_recovery_record_is_announced() {
    for version in [Version::Rar5, Version::Rar4] {
        let mut options = split(version);
        options.recovery = true;
        let volumes = write(&items(), &options);
        let count = volumes.len();
        let mut owner = Owner::named(store(), volumes);
        owner.whole(4096);
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
        for volume in 0..count {
            let record = vec![0xa5; 40 + volume];
            let at = find(&owner.volumes[volume].1, &record) as u64;
            let announced = owner.said.iter().any(|emit| {
                matches!(
                    emit,
                    Emit::RecoveryAt { volume: found, range, kind: RecoveryKind::Rar, .. }
                        if found.0 as usize == volume && range.contains(at)
                )
            });
            assert!(announced, "{version:?} volume {volume} {:?}", owner.said);
        }
    }
}

// A volume carries one record, so however many recovery headers it holds,
// one record is said for it and one entry kept: what is kept grows with the
// volumes, not with the headers. The first header is the one said.
#[test]
fn many_recovery_headers_in_a_volume_say_one_record() {
    for version in [Version::Rar5, Version::Rar4] {
        for headers in [1, 4, 64] {
            let mut options = split(version);
            options.recovery = true;
            options.recovery_headers = headers;
            let volumes = write(&items(), &options);
            let count = volumes.len();
            let mut owner = Owner::named(store(), volumes);
            owner.whole(4096);
            no_trouble(&owner);
            posted_whole(&owner);
            let said: Vec<(usize, ByteRange)> = owner
                .said
                .iter()
                .filter_map(|emit| match emit {
                    Emit::RecoveryAt {
                        volume,
                        range,
                        kind: RecoveryKind::Rar,
                        ..
                    } => Some((volume.0 as usize, *range)),
                    _ => None,
                })
                .collect();
            assert_eq!(said.len(), count, "{version:?} {headers} headers");
            assert_eq!(owner.object.recovery_said.len(), count);
            for (volume, (_, bytes)) in owner.volumes[..count].iter().enumerate() {
                let record = vec![0xa5; 40 + volume];
                let first = find(bytes, &record) as u64;
                assert!(
                    said.iter()
                        .any(|(found, range)| *found == volume && range.start == first),
                    "{version:?} {headers} headers, volume {volume}: {said:?}"
                );
            }
        }
    }
}

#[test]
fn unlock_bids_run_ahead_of_the_volume_being_read() {
    let mut options = Options::new(Version::Rar5);
    options.split = Some(1_500);
    let volumes = write(&items(), &options);
    assert!(volumes.len() > 9);
    let mut owner = Owner::named(store(), volumes);
    for volume in 1..owner.volumes.len() {
        owner.bind(volume);
    }
    let first: Vec<_> = owner
        .seeks
        .iter()
        .map(|seek| (seek.volume.0, seek.weight))
        .collect();
    let expected: Vec<_> = (1..=8).map(|index| (index, Weight(index))).collect();
    assert_eq!(first, expected);
    // Reading on moves the window: the bids are restated from where the
    // read stands, the volume being read and those in hand never.
    owner.frames(0, 4096);
    owner.close(0);
    owner.frames(1, 4096);
    owner.close(1);
    let later: Vec<_> = owner
        .seeks
        .iter()
        .map(|seek| (seek.volume.0, seek.weight))
        .collect();
    let expected: Vec<_> = (3..=10).map(|index| (index, Weight(index - 2))).collect();
    assert_eq!(later, expected);
}

// The store is built on the second volume, and the first never comes: it
// is a volume missing like any other, damaged whole once the rest are in,
// and nothing is announced without the headers that name the members.
#[test]
fn a_set_without_its_first_volume_says_it_damaged_whole() {
    let volumes = write(&items(), &split(Version::Rar5));
    let length = volumes[1].len() as u64;
    let named = volumes
        .into_iter()
        .enumerate()
        .map(|(index, bytes)| (format!("alpha.part{}.rar", index + 1), bytes))
        .collect();
    let mut owner = Owner::founded(store(), named, 1);
    for volume in [1, 2] {
        owner.frames(volume, 4096);
    }
    for volume in [1, 2] {
        owner.close(volume);
    }
    assert!(owner.said.contains(&Emit::Gap {
        first: VolumeIndex(0),
        end: VolumeIndex(1),
        range: ByteRange::new(0, length),
    }));
    assert!(owner.members.is_empty());
}

#[test]
fn a_lost_first_header_is_first_bytes_lost() {
    let volumes = write(&items(), &Options::new(Version::Rar5));
    let mut owner = Owner::named(store(), volumes);
    let mut out = Vec::new();
    owner
        .object
        .volume_lost(VolumeIndex(0), ByteRange::new(0, 64), &mut out);
    assert_eq!(out, vec![Emit::Refuse(Why::FirstBytesLost)]);
}

#[test]
fn a_missing_middle_volume_is_damaged_whole() {
    let volumes = write(&items(), &split(Version::Rar5));
    let length = volumes[0].len() as u64;
    let mut owner = Owner::named(store(), volumes);
    owner.frames(0, 4096);
    owner.frames(2, 4096);
    owner.close(0);
    owner.close(2);
    assert!(owner.said.contains(&Emit::Gap {
        first: VolumeIndex(1),
        end: VolumeIndex(2),
        range: ByteRange::new(0, length),
    }));
    // Nothing past the gap was announced: the file crossing it waits.
    assert!(!owner.member("alpha.bin").closed);
}

#[test]
fn a_short_volume_is_damaged_for_its_missing_tail() {
    let mut volumes = write(&items(), &Options::new(Version::Rar5));
    let real = volumes[0].len() as u64;
    let cut = find(&volumes[0], &files()[1].1[..64]) + 200;
    volumes[0].truncate(cut);
    let mut owner = Owner::named(store(), volumes);
    owner.whole(4096);
    let damaged = owner.said.iter().any(|emit| {
        matches!(emit, Emit::Damaged { volume: VolumeIndex(0), range }
            if range.start == cut as u64 && range.end <= real)
    });
    assert!(damaged, "{:?}", owner.said);
    assert!(owner.member("alpha.bin").closed);
}

fn fixture(name: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../server/crates/weaver-server-core/tests/fixtures")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

#[test]
fn a_volume_numbered_last_of_all_numbers_is_placed_nowhere() {
    use super::claim::place;
    let mut facts = unrar_rs::RarArchive::parse_volume_facts_walk_with_shared_kdf_cache(
        Cursor::new(fixture("rar5/rar5_store.rar")),
        None,
        Arc::new(unrar_rs::KdfCache::new()),
    )
    .unwrap()
    .facts;
    facts.is_volume = true;
    let held = std::collections::BTreeMap::new();
    facts.volume_number = Some(5);
    assert_eq!(place(&facts, &held), Some(VolumeIndex(5)));
    facts.volume_number = Some(u32::MAX);
    assert_eq!(place(&facts, &held), None);
}

// The store holds each volume where it is bound, under a name, every one
// whole and closed, and says what their close says.
fn held_at(at: &[(VolumeIndex, &Vec<u8>)]) -> (RarStore, Vec<Emit>) {
    use weaver_graph::{Delivery, Evidenced};
    let mut object = store();
    let mut out = Vec::new();
    let mut read = |_: &Placement, _: &mut Vec<u8>| false;
    for &(volume, bytes) in at {
        object.bound(volume, &format!("alpha.part{}.rar", volume.0), &[], None);
        object.sized(volume, bytes.len() as u64, &mut out);
        object.deliver(
            Delivery {
                volume,
                offset: 0,
                bytes: &Evidenced::from(bytes.clone()),
                provenance: Provenance::Fresh,
            },
            &mut read,
            &mut out,
        );
    }
    for &(volume, _) in at {
        object.volume_closed(volume, &mut out);
    }
    (object, out)
}

fn gaps(out: &[Emit]) -> Vec<&Emit> {
    out.iter()
        .filter(|emit| matches!(emit, Emit::Damaged { .. } | Emit::Gap { .. }))
        .collect()
}

// A last volume held far past every number before it says the volumes
// before it missing as one gap, not one report for every number, and is
// not refused for its number.
#[test]
fn a_last_volume_numbered_far_out_says_one_gap() {
    let volumes = write(&items(), &split(Version::Rar4));
    assert_eq!(volumes.len(), 3);
    let length = volumes[0].len() as u64;
    let far = VolumeIndex(u32::MAX - 1);
    let (object, out) = held_at(&[(VolumeIndex(0), &volumes[0]), (far, &volumes[2])]);
    assert_eq!(
        gaps(&out),
        vec![&Emit::Gap {
            first: VolumeIndex(1),
            end: far,
            range: ByteRange::new(0, length),
        }],
        "{out:?}"
    );
    assert!(!out.iter().any(|emit| matches!(emit, Emit::Refuse(_))));
    assert!(!object.gone);
    assert_eq!(object.gaps_said.runs().count(), 1);
    // The same set held where its numbers are kept says its one gap.
    let mut owner = Owner::named(store(), volumes);
    owner.frames(0, 4096);
    owner.frames(2, 4096);
    owner.close(0);
    owner.close(2);
    assert_eq!(
        gaps(&owner.said),
        vec![&Emit::Gap {
            first: VolumeIndex(1),
            end: VolumeIndex(2),
            range: ByteRange::new(0, length),
        }]
    );
}

// Two volumes posted as numbers 65,533 and 65,534, the second the set's
// last: the 65,533 volumes before them are one gap, said once, however often
// the closes are told again.
#[test]
fn two_volumes_numbered_65533_and_65534_say_one_gap() {
    let volumes = write(&items(), &split(Version::Rar4));
    assert_eq!(volumes.len(), 3);
    let length = volumes[1].len() as u64;
    let (mut object, out) = held_at(&[
        (VolumeIndex(65_533), &volumes[1]),
        (VolumeIndex(65_534), &volumes[2]),
    ]);
    assert_eq!(
        gaps(&out),
        vec![&Emit::Gap {
            first: VolumeIndex(0),
            end: VolumeIndex(65_533),
            range: ByteRange::new(0, length),
        }],
        "{out:?}"
    );
    assert!(!out.iter().any(|emit| matches!(emit, Emit::Refuse(_))));
    assert_eq!(object.gaps_said.runs().count(), 1);
    let mut again = Vec::new();
    object.volume_closed(VolumeIndex(65_533), &mut again);
    object.volume_closed(VolumeIndex(65_534), &mut again);
    assert!(gaps(&again).is_empty(), "{again:?}");
    // A store restored from its facts keeps the gap said: a restore tells
    // every close again, and nothing is said twice.
    let mut restored = super::facts::restore(&object.facts()).expect("restores");
    let mut told = Vec::new();
    restored.volume_closed(VolumeIndex(65_533), &mut told);
    restored.volume_closed(VolumeIndex(65_534), &mut told);
    assert!(gaps(&told).is_empty(), "{told:?}");
}

// A set of 70,000 volumes, every one held and closed, the last saying it is
// last: nothing is missing and nothing refuses it for its count. With two
// volumes of it gone, each is one gap and nothing else is said.
#[test]
fn a_set_numbered_past_65536_volumes_is_whole() {
    const COUNT: u32 = 70_000;
    let numbered = |missing: &[u32]| {
        let mut object = store();
        for index in (0..COUNT).filter(|index| !missing.contains(index)) {
            let mut volume = super::Volume::new();
            volume.name = Some(format!("alpha.part{}.rar", index + 1));
            volume.length = Some(100);
            volume.closed = true;
            object.volumes.insert(VolumeIndex(index), volume);
        }
        object.lasts.insert(VolumeIndex(COUNT - 1));
        let mut out = Vec::new();
        object.say_gaps(&mut out);
        (object, out)
    };
    let (object, out) = numbered(&[]);
    assert!(out.is_empty(), "{out:?}");
    assert!(!object.gone);
    assert_eq!(object.gaps_said.runs().count(), 0);
    let (object, out) = numbered(&[10, 40_000]);
    let range = ByteRange::new(0, 100);
    assert_eq!(
        out,
        vec![
            Emit::Gap {
                first: VolumeIndex(10),
                end: VolumeIndex(11),
                range,
            },
            Emit::Gap {
                first: VolumeIndex(40_000),
                end: VolumeIndex(40_001),
                range,
            },
        ]
    );
    assert!(!object.gone);
}

// A volume held with no name may place bytes, so it is said missing alone,
// as before, and the volumes around it held nowhere are gaps.
#[test]
fn a_volume_held_without_a_name_is_said_alone() {
    let mut object = store();
    for index in [0u32, 5] {
        let mut volume = super::Volume::new();
        volume.name = Some(format!("alpha.part{}.rar", index + 1));
        volume.length = Some(100);
        volume.closed = true;
        object.volumes.insert(VolumeIndex(index), volume);
    }
    object.volumes.insert(VolumeIndex(2), super::Volume::new());
    object.lasts.insert(VolumeIndex(5));
    let mut out = Vec::new();
    object.say_gaps(&mut out);
    let range = ByteRange::new(0, 100);
    assert_eq!(
        out,
        vec![
            Emit::Gap {
                first: VolumeIndex(1),
                end: VolumeIndex(2),
                range,
            },
            Emit::Damaged {
                volume: VolumeIndex(2),
                range,
            },
            Emit::Gap {
                first: VolumeIndex(3),
                end: VolumeIndex(5),
                range,
            },
        ]
    );
    let mut again = Vec::new();
    object.say_gaps(&mut again);
    assert!(again.is_empty(), "{again:?}");
}

// A volume said to be given back arrived and is only moving: until the tree
// takes it, it is held for the gaps, and one with no name is not said
// missing alone. Once taken, its place is a gap like any held nowhere.
#[test]
fn a_volume_being_given_back_is_no_gap() {
    let mut object = store();
    for index in [0u32, 3] {
        let mut volume = super::Volume::new();
        volume.name = Some(format!("alpha.part{}.rar", index + 1));
        volume.length = Some(100);
        volume.closed = true;
        object.volumes.insert(VolumeIndex(index), volume);
    }
    let mut named = super::Volume::new();
    named.name = Some("alpha.part2.rar".to_owned());
    object.giving.insert(VolumeIndex(1), named);
    object.giving.insert(VolumeIndex(2), super::Volume::new());
    object.lasts.insert(VolumeIndex(3));
    let mut out = Vec::new();
    object.say_gaps(&mut out);
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(object.gaps_said.runs().count(), 0);
    object.giving.clear();
    let mut taken = Vec::new();
    object.say_gaps(&mut taken);
    assert_eq!(
        taken,
        vec![Emit::Gap {
            first: VolumeIndex(1),
            end: VolumeIndex(3),
            range: ByteRange::new(0, 100),
        }]
    );
}

// A fixture written by RAR itself streams to what unrar-rs extracts from it.
fn real_fixture(name: &str, password: &str) -> Owner {
    let bytes = fixture(&format!("rar5/{name}"));
    let expected = unrar(std::slice::from_ref(&bytes), Some(password));
    assert!(!expected.is_empty());
    let mut owner = Owner::new(store(), vec![(name.to_owned(), bytes)]);
    owner.frames(0, 333);
    owner.offer(password);
    owner.close(0);
    owner.said.retain(|emit| *emit != Emit::NeedsPassword);
    no_trouble(&owner);
    for (name, bytes) in &expected {
        let got = owner.member(name);
        assert!(got.closed, "{name}");
        assert_eq!(&got.bytes, bytes, "{name}");
        assert!(
            got.coverage.verified(ByteRange::new(0, bytes.len() as u64)),
            "{name} verified"
        );
    }
    posted_whole(&owner);
    owner
}

#[test]
fn a_real_rar5_stored() {
    real_fixture("rar5_store.rar", "unused");
}

#[test]
fn a_real_rar5_with_encrypted_files() {
    let owner = real_fixture("rar5_enc_store.rar", "testpass123");
    let original = fixture("originals/small.txt");
    assert!(owner.members.values().any(|got| got.bytes == original));
}

#[test]
fn a_real_rar5_with_encrypted_headers() {
    real_fixture("rar5_hp_store.rar", "secretpass");
}

// The writer's archives are what unrar-rs reads: the cross-check that the
// store and its writer do not share one misreading of the format.
#[test]
fn unrar_reads_what_the_writer_writes() {
    let expected: Vec<_> = files()
        .into_iter()
        .map(|(name, bytes)| (name.to_owned(), bytes))
        .collect();
    for version in [Version::Rar5, Version::Rar4] {
        for (options, password) in [
            (Options::new(version), None),
            (split(version), None),
            (encrypted(version, false), Some(PASSWORD)),
            (encrypted(version, true), Some(PASSWORD)),
        ] {
            let volumes = write(&items(), &options);
            assert_eq!(unrar(&volumes, password), expected, "{options:?}");
        }
    }
}

// The verdicts the runs give a file whole and each of its parts that
// carries its own checksum.
fn gates(owner: &Owner, id: usize) -> Vec<weaver_graph::SliceVerdict> {
    let entry = &owner.object.entries[id];
    let key = entry.hash_key.as_deref();
    let length = entry.plain_len().unwrap();
    let whole = crate::runs::gate(
        &entry.plain_runs,
        length,
        entry.crc.unwrap(),
        entry.uses_mac,
        key,
    );
    let mut verdicts = vec![whole.0];
    for (index, piece) in entry.pieces.iter().enumerate() {
        let Some(crc) = piece.crc else {
            continue;
        };
        let runs = entry.parts.get(&index).cloned().unwrap_or_default();
        verdicts.push(crate::runs::gate(&runs, piece.data.len(), crc, piece.uses_mac, key).0);
    }
    verdicts
}

// A split set with a recovery record, in articles of 1000 bytes, every
// volume in and closed.
fn in_articles(version: Version) -> Owner {
    let mut options = split(version);
    options.recovery = true;
    let mut owner = Owner::named(store(), write(&items(), &options));
    for volume in 0..owner.volumes.len() {
        owner.frames(volume, 1000);
    }
    for volume in 0..owner.volumes.len() {
        owner.close(volume);
    }
    owner
}

fn intact(owner: &Owner, id: usize) -> bool {
    gates(owner, id)
        .iter()
        .all(|verdict| *verdict == weaver_graph::SliceVerdict::Intact)
}

// The first copy of an article stands: the same bytes posted again across
// other boundaries are a duplicate of what the runs hold, the file's and its
// part's checksums still compose, and nothing is asked for again.
#[test]
fn an_identical_repost_with_other_boundaries_keeps_the_record_gate_intact() {
    for version in [Version::Rar5, Version::Rar4] {
        let mut owner = in_articles(version);
        let alpha = find(&owner.volumes[0].1, &files()[0].1[..64]) as u64;
        assert!(alpha < 900, "{version:?} the repost lies in alpha");
        assert!(intact(&owner, 0), "{version:?}");
        owner.deliver(0, ByteRange::new(900, 2100));
        assert!(intact(&owner, 0), "{version:?} {:?}", gates(&owner, 0));
        assert!(
            !owner
                .seeks
                .iter()
                .any(|seek| seek.volume == VolumeIndex(0) && seek.range.start < 900),
            "{version:?} {:?}",
            owner.seeks
        );
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
    }
}

// A repair across other boundaries than the articles it mends rewrites the
// runs it overlaps; what it cut from them and did not cover is read back
// from the file's own bytes, so the checksums compose again with nothing
// fetched twice.
#[test]
fn a_repair_with_other_boundaries_refeeds_only_what_it_cut() {
    for version in [Version::Rar5, Version::Rar4] {
        let mut options = split(version);
        options.recovery = true;
        let volumes = write(&items(), &options);
        let mut bad = volumes[0][1000..2000].to_vec();
        bad[17] ^= 0xff;
        let mut owner = Owner::named(store(), volumes);
        for start in (0..owner.volumes[0].1.len() as u64).step_by(1000) {
            let end = (start + 1000).min(owner.volumes[0].1.len() as u64);
            match start {
                1000 => owner.deliver_as(
                    0,
                    ByteRange::new(start, end),
                    Provenance::Damaged,
                    Some(&bad),
                ),
                _ => owner.deliver(0, ByteRange::new(start, end)),
            }
        }
        for volume in 1..owner.volumes.len() {
            owner.frames(volume, 1000);
        }
        for volume in 0..owner.volumes.len() {
            owner.close(volume);
        }
        assert!(!intact(&owner, 0), "{version:?} the damage holds the gate");
        owner.deliver_as(0, ByteRange::new(900, 2100), Provenance::Repaired, None);
        assert!(intact(&owner, 0), "{version:?} {:?}", gates(&owner, 0));
        assert!(owner.seeks.is_empty(), "{version:?} {:?}", owner.seeks);
        no_trouble(&owner);
        streamed(&owner);
        posted_whole(&owner);
    }
}

// A stored file split across volumes, its data handed with the CRC32 of
// each article as a decoder hands it: every part's checksum and the file's
// fold from what came with the bytes, and none of its data is hashed. The
// same data handed bare is hashed once, and the verdicts are the same.
#[test]
fn a_stored_split_file_handed_its_evidence_is_judged_without_hashing_its_data() {
    use weaver_graph::evidence::counting;

    let volumes = write(&items(), &split(Version::Rar5));
    let mut plan = Owner::named(store(), volumes.clone());
    plan.whole(usize::MAX >> 1);
    let mut data: Vec<(usize, ByteRange)> = plan
        .object
        .entries
        .iter()
        .flat_map(|entry| entry.pieces.iter())
        .map(|piece| (piece.volume.0 as usize, piece.data))
        .collect();
    data.sort_by_key(|(volume, range)| (*volume, range.start));
    assert!(
        plan.object.entries[0].pieces.len() > 1,
        "alpha spans volumes"
    );
    // Every volume holds pieces of the entries.
    for volume in 0..plan.volumes.len() {
        let whole = ByteRange::new(0, u64::MAX);
        let volume = VolumeIndex(volume as u32);
        assert!(!plan.object.parts_in(volume, whole).is_empty());
    }
    let total: u64 = data.iter().map(|(_, range)| range.len()).sum();
    let run = |articles: Option<u64>| {
        let mut owner = Owner::named(store(), volumes.clone());
        owner.articles = articles;
        // The headers first, so the data lands where they place it.
        for volume in 0..owner.volumes.len() {
            let mut at = 0;
            for (_, range) in data.iter().filter(|(found, _)| *found == volume) {
                owner.deliver(volume, ByteRange::new(at, range.start));
                at = range.end;
            }
            let length = owner.volumes[volume].1.len() as u64;
            owner.deliver(volume, ByteRange::new(at, length));
        }
        let before = counting::hashed();
        for (volume, range) in &data {
            owner.deliver(*volume, *range);
        }
        let hashed = counting::hashed() - before;
        for volume in 0..owner.volumes.len() {
            owner.close(volume);
        }
        no_trouble(&owner);
        streamed(&owner);
        let verdicts: Vec<_> = (0..owner.object.entries.len())
            .map(|id| gates(&owner, id))
            .collect();
        (hashed, verdicts)
    };
    let (handed, with) = run(Some(1000));
    let (bare, without) = run(None);
    assert_eq!(handed, 0, "no data byte hashed under evidence");
    assert_eq!(bare, total, "bare data hashed once");
    assert_eq!(with, without);
    assert!(
        with.iter()
            .flatten()
            .all(|verdict| *verdict == weaver_graph::SliceVerdict::Intact),
        "{with:?}"
    );
}

// A namespace asks a store where its held bytes go only once the store's
// placement number has moved since it last asked. Each kind of change that
// places held bytes moves it: the walk reaching them, the layout linking
// their volume from another, a password opening their file, a close reading
// the header that names them, and a volume bound. The owner checks at every
// pass that no hold is placed while the number stands, and notes each one
// placed after a pass the number would have let skip.
#[test]
fn every_change_that_places_held_bytes_moves_the_placement_number() {
    for version in [Version::Rar5, Version::Rar4] {
        let mut owner = Owner::named(store(), write(&items(), &Options::new(version)));
        owner.backwards(0, 777);
        owner.close(0);
        streamed(&owner);
        assert!(
            owner.gated.contains(&("deliver", 0, VolumeIndex(0))),
            "{version:?} walk: {:?}",
            owner.gated
        );

        let mut owner = Owner::named(store(), write(&items(), &split(version)));
        for volume in [2, 0, 1] {
            owner.frames(volume, 1000);
        }
        for volume in [2, 0, 1] {
            owner.close(volume);
        }
        streamed(&owner);
        assert!(
            owner.gated.contains(&("deliver", 1, VolumeIndex(2))),
            "{version:?} layout: {:?}",
            owner.gated
        );

        let mut owner = Owner::named(store(), write(&items(), &split_encrypted(version, false)));
        for volume in [1, 2, 0] {
            owner.backwards(volume, 1500);
        }
        owner.offer(PASSWORD);
        for volume in 0..3 {
            owner.close(volume);
        }
        owner.said.retain(|emit| *emit != Emit::NeedsPassword);
        streamed(&owner);
        assert!(
            owner.gated.iter().any(|(doing, ..)| *doing == "password"),
            "{version:?} password: {:?}",
            owner.gated
        );

        let real = write(&items(), &Options::new(version)).remove(0);
        let [(_, alpha), (_, beta), _] = &files()[..] else {
            unreachable!("three files")
        };
        let alpha_end = (find(&real, &alpha[..64]) + alpha.len()) as u64;
        let beta_at = find(&real, &beta[..64]) as u64;
        let article = ByteRange::new(alpha_end - 100, beta_at + 100);
        let length = real.len() as u64;
        let mut owner = Owner::named(store(), vec![real]);
        owner.deliver(0, ByteRange::new(0, article.start));
        owner.deliver_as(0, article, Provenance::Damaged, None);
        owner.deliver(0, ByteRange::new(article.end, length));
        assert_eq!(owner.held(), 1, "{version:?}");
        owner.close(0);
        assert_eq!(owner.held(), 0, "{version:?}");
        assert_eq!(owner.member("beta.bin").bytes, *beta, "{version:?}");
        assert_eq!(
            owner.gated,
            [("close", 0, VolumeIndex(0))],
            "{version:?} close"
        );

        // A volume bound or adopted changes what the store places of it:
        // the number moves with it. The namespace hands a member's holds to
        // its object as it binds it, past any pass.
        let volumes = write(&items(), &split(version));
        let mut owner = Owner::named(store(), volumes);
        let number = owner.object.placement();
        owner
            .object
            .bound(VolumeIndex(1), "alpha.part2.rar", &[], None);
        assert_ne!(owner.object.placement(), number, "{version:?} bind");
    }
}

// Bytes that only pass through, data past every header, move nothing: a
// namespace holding bytes of the volume asks the store nothing more.
#[test]
fn data_that_only_passes_through_leaves_the_placement_number_standing() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &split(version));
        let mut owner = Owner::named(store(), volumes);
        owner.frames(0, 1000);
        owner.close(0);
        let first = find(&owner.volumes[2].1, &files()[1].1[3_000..3_064]) as u64;
        owner.deliver(2, ByteRange::new(first, first + 100));
        let number = owner.object.placement();
        assert!(owner.held() > 0, "{version:?}");
        for at in (first + 100..first + 1_000).step_by(100) {
            owner.deliver(2, ByteRange::new(at, at + 100));
            assert_eq!(owner.object.placement(), number, "{version:?} at {at}");
        }
        owner.frames(1, 1000);
        owner.frames(2, 1000);
        for volume in 1..3 {
            owner.close(volume);
        }
        streamed(&owner);
    }
}

// Where the volume's walk reads on from, and where its headers reach.
fn cursor(owner: &Owner) -> (Option<u64>, Option<u64>) {
    let found = &owner.object.volumes[&VolumeIndex(0)];
    (found.walk.cursor.resumes_at(), found.walk.reach())
}

// A volume arriving front to back is walked from its signature once: every
// later walk reads on from the header the last one stopped at, at or past
// where the headers reached, and reads no header before it. Each walk is
// checked against one from the signature as it runs.
#[test]
fn a_volume_arriving_in_order_is_walked_from_its_signature_once() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &Options::new(version));
        let length = volumes[0].len() as u64;
        let mut owner = Owner::named(store(), volumes);
        walk::began::take();
        let mut start = 0;
        let mut walks = 0;
        while start < length {
            let end = (start + 500).min(length);
            let (_, reach) = cursor(&owner);
            owner.deliver(0, ByteRange::new(start, end));
            for began in walk::began::take() {
                walks += 1;
                if let Some(reach) = reach {
                    assert!(
                        began >= reach,
                        "{version:?} began at {began}, reach {reach}"
                    );
                }
            }
            start = end;
        }
        owner.close(0);
        let began = walk::began::take();
        assert!(walks > 3, "{version:?} {walks}");
        assert!(
            began.iter().all(|at| *at > 0),
            "{version:?} close {began:?}"
        );
        streamed(&owner);
    }
}

// A RAR5 walk reading on from its cursor is handed only the runs past it;
// a RAR4 one every run in hand, each walk. Every walk is checked against
// one from the signature over every run as it runs.
#[test]
fn a_resumed_rar5_walk_images_only_the_runs_past_its_cursor() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &Options::new(version));
        let length = volumes[0].len() as u64;
        let mut owner = Owner::named(store(), volumes);
        walk::began::take();
        walk::imaged::take();
        let mut start = 0;
        while start < length {
            let end = (start + 500).min(length);
            owner.deliver(0, ByteRange::new(start, end));
            start = end;
        }
        owner.close(0);
        let began = walk::began::take();
        let imaged = walk::imaged::take();
        assert_eq!(began.len(), imaged.len(), "{version:?}");
        assert!(
            began
                .iter()
                .zip(&imaged)
                .all(|(began, imaged)| *imaged == 0 || imaged == began),
            "{version:?} {began:?} {imaged:?}"
        );
        match version {
            Version::Rar5 => assert!(imaged.iter().any(|at| *at > 0), "{imaged:?}"),
            _ => assert!(imaged.iter().all(|at| *at == 0), "{imaged:?}"),
        }
        streamed(&owner);
    }
}

// Each of the four things that make a step begin at the signature images
// every run in hand: no resume, another password than the cursor last
// stepped with, a Quick Open locator, a volume not read as RAR5.
#[test]
fn a_walk_images_every_run_unless_it_truly_reads_on_from_a_rar5_cursor() {
    let volumes = write(&items(), &Options::new(Version::Rar5));
    let mut owner = Owner::named(store(), volumes);
    owner.frames(0, 500);
    let walk = &mut owner.object.volumes.get_mut(&VolumeIndex(0)).unwrap().walk;
    let resumes = walk.cursor.resumes_at().expect("a cursor");
    assert!(resumes > 0);
    assert_eq!(walk.image_from(None), resumes);
    // (b) another password than the last step's
    assert_eq!(walk.image_from(Some(PASSWORD)), 0);
    // (c) a Quick Open locator, either way the headers state one
    let facts = walk.facts.clone().unwrap();
    walk.facts.as_mut().unwrap().has_locator = true;
    assert_eq!(walk.image_from(None), 0);
    walk.facts = Some(facts.clone());
    walk.facts.as_mut().unwrap().quick_open_offset = Some(resumes + 1);
    assert_eq!(walk.image_from(None), 0);
    // (d) a volume read as RAR4, or not read at all
    walk.facts = Some(facts.clone());
    walk.facts.as_mut().unwrap().format = 4;
    assert_eq!(walk.image_from(None), 0);
    walk.facts = None;
    assert_eq!(walk.image_from(None), 0);
    walk.facts = Some(facts);
    assert_eq!(walk.image_from(None), resumes);
    // (a) no resume
    walk.cursor.restart();
    assert_eq!(walk.image_from(None), 0);
}

// Headers enciphered: the walks before the password stop at the
// encryption header with a resume keyed with no password, and the first
// walk under the password reads from the signature over every run.
#[test]
fn a_walk_under_a_new_password_images_every_run() {
    let volumes = write(&items(), &encrypted(Version::Rar5, true));
    let mut owner = Owner::named(store(), volumes);
    owner.frames(0, 500);
    assert!(cursor(&owner).0.is_some());
    walk::began::take();
    walk::imaged::take();
    owner.offer(PASSWORD);
    let began = walk::began::take();
    let imaged = walk::imaged::take();
    // The walk the offer schedules still steps with no password and reads
    // on; the one the opened headers schedule steps under it, and its
    // cursor's resume does not hold.
    assert_eq!(began.first(), imaged.first(), "{began:?} {imaged:?}");
    let keyed = began
        .iter()
        .zip(&imaged)
        .position(|(began, imaged)| *began > 0 && *imaged == 0);
    assert_eq!(keyed, Some(1), "{began:?} {imaged:?}");
    owner.close(0);
    owner.said.retain(|emit| *emit != Emit::NeedsPassword);
    no_trouble(&owner);
    streamed(&owner);
}

// A repair whose first changed byte lies before the cursor walks the volume
// again from its signature: here wrong file headers, read once the volume
// closed, are repaired, and the walk reads the set as a fresh one does, the
// header bytes now verified.
#[test]
fn a_header_repaired_behind_the_cursor_walks_again_from_the_signature() {
    for version in [Version::Rar5, Version::Rar4] {
        let real = write(&items(), &Options::new(version)).remove(0);
        let mut other = items();
        other[0] = Item::File("alphz.bin", files()[0].1.clone());
        let wrong = write(&other, &Options::new(version)).remove(0);
        let length = real.len() as u64;
        let mut owner = Owner::named(store(), vec![real.clone()]);
        owner.deliver_as(
            0,
            ByteRange::new(0, length),
            Provenance::Damaged,
            Some(&wrong),
        );
        owner.close(0);
        let at = find(&real, b"alpha.bin") as u64;
        let header = ByteRange::new(at.saturating_sub(40), at + 9);
        let (resumes, _) = cursor(&owner);
        assert!(
            resumes.is_some_and(|resumes| resumes > header.end),
            "{version:?}"
        );
        walk::began::take();
        walk::imaged::take();
        owner.deliver_as(0, header, Provenance::Repaired, None);
        assert_eq!(walk::began::take().first(), Some(&0), "{version:?}");
        assert_eq!(walk::imaged::take().first(), Some(&0), "{version:?}");
        let found = &owner.object.volumes[&VolumeIndex(0)];
        assert!(
            found.kept.verified(ByteRange::new(at, at + 9)),
            "{version:?}"
        );
        owner.deliver_as(0, ByteRange::new(0, length), Provenance::Repaired, None);
        owner.close(0);
        streamed(&owner);
    }
}

// A header the walk stopped at, kept out of it as damaged, is repaired: the
// walk reads on from it and from nothing before.
#[test]
fn a_header_repaired_at_the_cursor_reads_on_from_it() {
    for version in [Version::Rar5, Version::Rar4] {
        let volumes = write(&items(), &Options::new(version));
        let real = volumes[0].clone();
        let at = find(&real, b"beta.bin");
        let mut bad = real.clone();
        bad[at] ^= 0x20;
        let length = real.len() as u64;
        let mut owner = Owner::named(store(), volumes);
        let header = ByteRange::new(at as u64 - 40, at as u64 + 8);
        owner.deliver(0, ByteRange::new(0, header.start));
        owner.deliver_as(
            0,
            header,
            Provenance::Damaged,
            Some(&bad[header.start as usize..header.end as usize]),
        );
        owner.deliver(0, ByteRange::new(header.end, length));
        let (resumes, reach) = cursor(&owner);
        let resumes = resumes.expect("a cursor");
        assert!(resumes > 0 && resumes <= at as u64, "{version:?} {resumes}");
        assert_eq!(reach, Some(resumes), "{version:?} stopped at the header");
        walk::began::take();
        owner.deliver_as(0, header, Provenance::Repaired, None);
        let began = walk::began::take();
        assert_eq!(began.first(), Some(&resumes), "{version:?} {began:?}");
        owner.close(0);
        streamed(&owner);
    }
}

// The same bytes again, as a repair: only how far they are trusted changes,
// before the cursor, and the walk reads from the signature again, so what
// it says of damage and verification is a fresh walk's.
#[test]
fn a_repair_behind_the_cursor_that_changes_only_trust_walks_again_from_the_signature() {
    for version in [Version::Rar5, Version::Rar4] {
        let real = write(&items(), &Options::new(version)).remove(0);
        let length = real.len() as u64;
        let mut owner = Owner::named(store(), vec![real.clone()]);
        owner.deliver_as(0, ByteRange::new(0, length), Provenance::Damaged, None);
        owner.close(0);
        let at = find(&real, b"beta.bin") as u64;
        let header = ByteRange::new(at - 40, at + 8);
        let (resumes, _) = cursor(&owner);
        assert!(
            resumes.is_some_and(|resumes| resumes > header.end),
            "{version:?}"
        );
        let found = &owner.object.volumes[&VolumeIndex(0)];
        assert!(
            !found.kept.verified(ByteRange::new(at, at + 8)),
            "{version:?}"
        );
        walk::began::take();
        owner.deliver_as(0, header, Provenance::Repaired, None);
        assert_eq!(walk::began::take().first(), Some(&0), "{version:?}");
        let found = &owner.object.volumes[&VolumeIndex(0)];
        assert!(
            found.kept.verified(ByteRange::new(at, at + 8)),
            "{version:?}"
        );
        owner.deliver_as(0, ByteRange::new(0, length), Provenance::Repaired, None);
        owner.close(0);
        streamed(&owner);
    }
}

// The set of bound, open volumes agrees with a walk of every volume held,
// through binds, closes, a give-back and a restore.
#[test]
fn the_open_volumes_filed_agree_with_a_walk_of_every_volume() {
    fn walked(store: &RarStore) -> bool {
        store
            .volumes
            .values()
            .filter(|volume| volume.name.is_some())
            .all(|volume| volume.closed)
    }
    let mut store = RarStore::new();
    let mut out = Vec::new();
    assert_eq!(store.finished(), walked(&store));
    for index in 0..6 {
        store.bound(
            VolumeIndex(index),
            &format!("set.part{:02}.rar", index + 1),
            &[],
            None,
        );
        assert!(!store.finished());
        assert_eq!(store.finished(), walked(&store));
    }
    for index in [4, 1, 3] {
        store.volume_closed(VolumeIndex(index), &mut out);
        assert_eq!(store.finished(), walked(&store));
    }
    store.give_back_held(vec![VolumeIndex(0), VolumeIndex(3)], &mut out);
    assert_eq!(store.finished(), walked(&store));
    let restored = super::facts::restored(&store.facts()).expect("restores");
    assert_eq!(restored.open, store.open);
    assert_eq!(restored.finished(), walked(&restored));
    for index in [2, 5] {
        store.volume_closed(VolumeIndex(index), &mut out);
        assert_eq!(store.finished(), walked(&store));
    }
    assert!(store.finished());
}

// Every give-back goes through one gate: a volume the layout placed pieces
// in stays, whichever path asks, since its bytes went to the store's members
// and the tree could only refuse it. A volume no piece lies in still goes,
// and the tree is handed it.
#[test]
fn a_volume_the_layout_placed_is_never_given_back() {
    let volumes = write(&items(), &split(Version::Rar5));
    assert!(volumes.len() >= 3, "{}", volumes.len());
    let mut owner = Owner::named(store(), volumes);
    owner.whole(usize::MAX >> 1);
    streamed(&owner);
    let mapped = VolumeIndex(1);
    assert!(!owner.object.unmapped.contains(&mapped));
    let mut out = Vec::new();
    owner.object.give_back_held(vec![mapped], &mut out);
    assert!(!out.contains(&Emit::GiveBack(mapped)), "{out:?}");
    assert!(owner.object.volumes.contains_key(&mapped));
    assert!(owner.object.give_back(mapped).is_none());

    let mut unplaced = store();
    unplaced.bound(VolumeIndex(0), "alpha.part1.rar", &[], None);
    let mut out = Vec::new();
    unplaced.give_back_held(vec![VolumeIndex(0)], &mut out);
    assert_eq!(out, vec![Emit::GiveBack(VolumeIndex(0))]);
    assert!(unplaced.give_back(VolumeIndex(0)).is_some());
}

// A repair inside a run of several MiB cuts it, and what it cut and
// did not cover is read back from the member past READ_BACK, a MiB at a
// time. Once with runs as fed, once with runs a restore joined.
#[test]
fn a_repair_inside_a_run_past_read_back_refeeds_it_in_pieces() {
    const MIB: u64 = 1 << 20;
    for restore in [false, true] {
        for version in [Version::Rar5, Version::Rar4] {
            let data = payload(201, 7 * MIB as usize + 13);
            let mut options = Options::new(version);
            options.split = Some(3 * MIB as usize);
            let volumes = write(&[Item::File("alpha.bin", data.clone())], &options);
            assert_eq!(volumes.len(), 3, "{version:?}");
            let mut owner = Owner::named(store(), volumes);
            let length = owner.volumes[0].1.len() as u64;
            let cut = length / 2;
            let mut bad = owner.volumes[0].1[cut as usize..cut as usize + 1000].to_vec();
            bad[17] ^= 0xff;
            let frame = if restore { 64 * 1024 } else { length };
            for (start, end) in [(0, cut), (cut + 1000, length)] {
                let mut at = start;
                while at < end {
                    let next = (at + frame).min(end);
                    owner.deliver(0, ByteRange::new(at, next));
                    at = next;
                }
            }
            owner.deliver_as(
                0,
                ByteRange::new(cut, cut + 1000),
                Provenance::Damaged,
                Some(&bad),
            );
            for volume in 1..owner.volumes.len() {
                owner.frames(volume, MIB as usize);
            }
            for volume in 0..owner.volumes.len() {
                owner.close(volume);
            }
            assert!(!intact(&owner, 0), "{version:?} the damage holds the gate");
            if restore {
                owner.object = super::facts::restored(&owner.object.facts()).expect("restores");
            }
            owner.deliver_as(
                0,
                ByteRange::new(cut - 500, cut + 1500),
                Provenance::Repaired,
                None,
            );
            assert!(
                intact(&owner, 0),
                "{version:?} restore={restore} {:?}",
                gates(&owner, 0)
            );
            assert!(owner.member("alpha.bin").bytes == data, "{version:?} bytes");
            for emit in &owner.said {
                assert!(
                    !matches!(emit, Emit::Gap { .. } | Emit::Refuse(_) | Emit::Retract(_)),
                    "{version:?} restore={restore} unexpected {emit:?}"
                );
            }
        }
    }
}

// A volume rar 6.24 wrote (`rar a -ma4 -m3 -ep1 -v11k`, the first of the
// fixture set `rar4_lz_four`): its walk says its headers moved when the
// bytes reach its file header, at most once per settle, and says nothing
// for bytes inside that file's data, which move no header.
#[test]
fn a_header_move_is_said_and_a_delivery_that_moves_no_header_says_none() {
    let volumes: Vec<(String, Vec<u8>)> = (1..=4)
        .map(|part| {
            let name = format!("rar4_lz_four.part0{part}.rar");
            let bytes = fixture(&format!("extraction_profiles/{name}"));
            (name, bytes)
        })
        .collect();
    let mut owner = Owner::new(store(), volumes);
    owner.said.clear();
    let moved = |owner: &Owner| {
        owner
            .said
            .iter()
            .filter(|emit| matches!(emit, Emit::HeadersMoved(_)))
            .cloned()
            .collect::<Vec<_>>()
    };
    owner.deliver(0, ByteRange::new(0, 200));
    let heard = moved(&owner);
    assert!(
        !heard.is_empty()
            && heard
                .iter()
                .all(|emit| *emit == Emit::HeadersMoved(VolumeIndex(0))),
        "{:?}",
        owner.said
    );
    owner.said.clear();
    owner.deliver(0, ByteRange::new(2_000, 3_000));
    assert_eq!(moved(&owner), Vec::new(), "{:?}", owner.said);
}

// Where a member's bytes lie in the volumes, read off a store that walked
// them all.
fn member_extents(volumes: &[Vec<u8>], name: &str) -> Vec<weaver_graph::Extent> {
    let mut walked = Owner::named(store(), volumes.to_vec());
    walked.whole(4096);
    let member = member_id(&walked, name);
    let length = walked.member(name).length.expect("a length");
    let mut extents = Vec::new();
    walked
        .object
        .member_extent(member, ByteRange::new(0, length), &mut extents);
    extents
}

fn damage_said(owner: &Owner) -> Vec<(VolumeIndex, ByteRange)> {
    owner
        .said
        .iter()
        .filter_map(|emit| match emit {
            Emit::Damaged { volume, range } => Some((*volume, *range)),
            _ => None,
        })
        .collect()
}

// A stored file split over volumes, every byte posted as `posted` says
// with good article checksums, its every volume delivered and closed.
fn delivered_split(volumes: &[Vec<u8>], posted: &[Vec<u8>]) -> (Owner, MemberId) {
    let mut owner = Owner::named(store(), volumes.to_vec());
    for (volume, bytes) in posted.iter().enumerate() {
        let whole = ByteRange::new(0, bytes.len() as u64);
        owner.deliver_as(volume, whole, Provenance::Fresh, Some(bytes));
    }
    for volume in 0..volumes.len() {
        owner.close(volume);
    }
    let member = member_id(&owner, "alpha.bin");
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.said.contains(&Emit::Checksum {
        member,
        crc32: crate::grid::crc32(&files()[0].1),
    }));
    (owner, member)
}

fn no_retry(owner: &Owner) {
    for emit in &owner.said {
        assert!(
            !matches!(
                emit,
                Emit::Again { .. } | Emit::NeedsPassword | Emit::Refuse(_)
            ),
            "unexpected {emit:?}"
        );
    }
}

// A stored file split over volumes, a byte of its last part posted wrong
// with good article checksums: every part before the last passes its own
// CRC, and the last carries the file's in place of its own, which the store
// states below and leaves to the namespace. The namespace's failed check is
// heard as damage on the last part alone, the one no part CRC vouches for,
// once.
#[test]
fn a_member_refuted_by_the_namespace_blames_the_part_no_crc_vouches_for() {
    let volumes = write(&items(), &split(Version::Rar5));
    let extents = member_extents(&volumes, "alpha.bin");
    assert!(extents.len() > 1, "{extents:?}");
    let last = extents.last().unwrap();
    let mut posted = volumes.clone();
    posted[last.volume.0 as usize][last.range.start as usize + 10] ^= 0x5a;
    let (mut owner, member) = delivered_split(&volumes, &posted);
    no_trouble(&owner);

    owner.refuted(member);
    assert_eq!(damage_said(&owner), vec![(last.volume, last.range)]);
    no_retry(&owner);
    let before = owner.said.len();
    owner.refuted(member);
    assert_eq!(owner.said.len(), before, "{:?}", owner.said);
}

// The same file, a byte of its first part posted wrong: the part's own CRC
// fails and says its damage as the part arrives. That failure accounts for
// the whole's, so the namespace's failed check adds nothing, and no part
// whose own CRC passed is said damaged.
#[test]
fn a_member_refuted_after_a_part_failed_its_own_crc_says_nothing_more() {
    let volumes = write(&items(), &split(Version::Rar5));
    let extents = member_extents(&volumes, "alpha.bin");
    assert!(extents.len() > 1, "{extents:?}");
    let first = &extents[0];
    let mut posted = volumes.clone();
    posted[first.volume.0 as usize][first.range.start as usize + 10] ^= 0x5a;
    let (mut owner, member) = delivered_split(&volumes, &posted);
    assert_eq!(damage_said(&owner), vec![(first.volume, first.range)]);

    let before = owner.said.len();
    owner.refuted(member);
    assert_eq!(owner.said.len(), before, "{:?}", owner.said);
    assert_eq!(damage_said(&owner), vec![(first.volume, first.range)]);
    no_retry(&owner);
}

// The same file posted whole, restored from facts written before the store
// kept its runs: no part's CRC has anything to vouch with, so a failed check
// of the namespace is blamed on every part, once.
#[test]
fn a_member_refuted_with_no_runs_kept_blames_every_part() {
    let volumes = write(&items(), &split(Version::Rar5));
    let extents = member_extents(&volumes, "alpha.bin");
    assert!(extents.len() > 1, "{extents:?}");
    let (mut owner, member) = delivered_split(&volumes, &volumes);
    no_trouble(&owner);
    let entry = &mut owner.object.entries[member.0 as usize];
    entry.plain_runs = Default::default();
    entry.parts = Default::default();

    owner.refuted(member);
    let said: Vec<_> = extents
        .iter()
        .map(|extent| (extent.volume, extent.range))
        .collect();
    assert_eq!(damage_said(&owner), said);
    no_retry(&owner);
    let before = owner.said.len();
    owner.refuted(member);
    assert_eq!(owner.said.len(), before, "{:?}", owner.said);
}

// A member the store proves, by the CRC32 it states below or by the keyed
// checksum it judges itself, is not touched by the namespace's word.
#[test]
fn a_member_refuted_that_the_store_ruled_changes_nothing() {
    let volumes = write(&items(), &split(Version::Rar5));
    let mut plain = Owner::named(store(), volumes);
    plain.whole(4096);
    let mut keyed = encrypted(Version::Rar5, false);
    keyed.hash_key = true;
    let mut keyed = Owner::named(store(), write(&items(), &keyed));
    keyed.offer(PASSWORD);
    keyed.whole(4096);
    keyed.said.retain(|emit| *emit != Emit::NeedsPassword);
    for owner in [&mut plain, &mut keyed] {
        no_trouble(owner);
        streamed(owner);
        let before = owner.said.len();
        for (name, _) in files() {
            let member = member_id(owner, name);
            owner.refuted(member);
        }
        assert_eq!(owner.said.len(), before, "{:?}", owner.said);
        streamed(owner);
    }
}

// A RAR4 file keyed on trial by a wrong candidate, closed with no runs of
// the bytes said before them, as a checkpoint written before the store kept
// them leaves it: the store has no verdict of its own. The namespace's
// failed check condemns the candidate, as a failed whole does, and the next
// one reads the file again and opens it; a second word changes nothing.
#[test]
fn a_member_refuted_under_a_key_on_trial_condemns_it_and_opens_under_the_next() {
    let plain = payload(1, 10_000);
    let items = vec![Item::File("alpha.bin", plain.clone())];
    let volumes = write(&items, &encrypted(Version::Rar4, false));
    let length = volumes[0].len() as u64;
    let mut owner = Owner::named(store(), volumes);
    owner.offer("not-the-passphrase");
    owner.deliver(0, ByteRange::new(0, length / 2));
    let member = member_id(&owner, "alpha.bin");
    assert!(owner.object.entries[member.0 as usize].trial.is_some());
    owner.object.entries[member.0 as usize].plain_runs = Default::default();
    owner.deliver(0, ByteRange::new(length / 2, length));
    owner.close(0);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.member("alpha.bin").bytes != plain, "the wrong key's");
    owner.offer(PASSWORD);
    let again = |owner: &Owner| {
        owner
            .said
            .iter()
            .filter(|emit| matches!(emit, Emit::Again { .. }))
            .count()
    };
    assert_eq!(again(&owner), 0, "nothing ruled the file: {:?}", owner.said);

    owner.refuted(member);
    assert_eq!(again(&owner), 1, "its one part, once: {:?}", owner.said);
    assert!(damage_said(&owner).is_empty(), "{:?}", owner.said);
    let got = owner.member("alpha.bin");
    assert!(got.closed);
    assert!(got.bytes == plain);
    assert!(got.coverage.verified(ByteRange::new(0, plain.len() as u64)));
    posted_whole(&owner);
    let before = owner.said.len();
    owner.refuted(member_id(&owner, "alpha.bin"));
    assert_eq!(owner.said.len(), before, "{:?}", owner.said);
}

// A range of an enciphered member running to the last position there is
// still reads as the blocks its parts hold.
#[test]
fn a_range_to_the_last_position_of_an_enciphered_member_is_its_parts() {
    let mut options = Options::new(Version::Rar5);
    options.password = Some(PASSWORD);
    let mut owner = Owner::named(store(), write(&items(), &options));
    owner.offer(PASSWORD);
    owner.whole(4096);
    let member = member_id(&owner, "alpha.bin");
    let mut whole = Vec::new();
    let length = owner.member("alpha.bin").bytes.len() as u64;
    let range = ByteRange::new(0, length);
    assert_eq!(
        owner.object.member_extent(member, range, &mut whole),
        Located::Whole
    );
    let mut all = Vec::new();
    let range = ByteRange::new(0, u64::MAX);
    assert_eq!(
        owner.object.member_extent(member, range, &mut all),
        Located::Whole
    );
    assert!(!all.is_empty());
    assert_eq!(all, whole);
}
