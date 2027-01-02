// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod crypto;
mod facts;
mod owner;

use std::io::{Cursor, Write};

use ::zip::write::SimpleFileOptions;
use ::zip::{CompressionMethod, ZipWriter};
use weaver_graph::{
    ByteRange, Emit, Kind, Located, MemberId, Object, ObjectId, Provenance, Pull, VolumeIndex, Why,
};

use super::Zip;
use super::records::{self, LOCAL_LEN};
use crate::testing::{cloak, payload, zip64_end};
use owner::Owner;

fn files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("alpha.bin", payload(1, 10_000)),
        ("beta.bin", payload(2, 5_003)),
        ("gamma.bin", payload(3, 300)),
    ]
}

fn stored() -> SimpleFileOptions {
    SimpleFileOptions::default().compression_method(CompressionMethod::Stored)
}

enum Entry<'a> {
    File(&'a str, &'a [u8], SimpleFileOptions),
    Dir(&'a str),
    Link(&'a str, &'a str),
}

fn write(entries: &[Entry<'_>]) -> Vec<u8> {
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    for entry in entries {
        match entry {
            Entry::File(name, bytes, options) => {
                writer.start_file(*name, *options).unwrap();
                writer.write_all(bytes).unwrap();
            }
            Entry::Dir(name) => writer.add_directory(*name, stored()).unwrap(),
            Entry::Link(name, target) => writer.add_symlink(*name, *target, stored()).unwrap(),
        }
    }
    writer.finish().unwrap().into_inner()
}

fn archive() -> Vec<u8> {
    let files = files();
    let entries: Vec<_> = files
        .iter()
        .map(|(name, bytes)| Entry::File(name, bytes, stored()))
        .collect();
    write(&entries)
}

fn oversized_directory() -> Vec<u8> {
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    for index in 0..129 {
        writer.start_file(format!("f{index:03}"), stored()).unwrap();
    }
    let original = writer.finish().unwrap().into_inner();
    let end = records::find_end(&original).unwrap();
    let offset = end.offset as usize;
    let directory = &original[offset..offset + end.size as usize];
    let centrals = records::directory(directory, end.entries).unwrap();
    let comment = vec![b'x'; u16::MAX as usize];
    let mut archive = original[..offset].to_vec();
    for central in centrals {
        let mut record = directory[central.span].to_vec();
        record[32..34].copy_from_slice(&u16::MAX.to_le_bytes());
        archive.extend(record);
        archive.extend(&comment);
    }
    let mut ending = original[offset + end.size as usize..].to_vec();
    ending[12..16].copy_from_slice(&u32::try_from(archive.len() - offset).unwrap().to_le_bytes());
    archive.extend(ending);
    archive
}

fn has(owner: &Owner, wanted: &Emit) -> bool {
    owner.said.contains(wanted)
}

fn no_trouble(owner: &Owner) {
    for emit in &owner.said {
        assert!(
            !matches!(
                emit,
                Emit::Damaged { .. } | Emit::NeedsEngine(_) | Emit::Refuse(_) | Emit::Retract(_)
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
        assert_eq!(got.length, Some(bytes.len() as u64));
        assert!(got.closed, "{name} closed");
        assert!(got.coverage.verified(ByteRange::new(0, bytes.len() as u64)));
        assert_eq!(&got.bytes, bytes, "{name}");
    }
    assert_eq!(owner.held(), 0);
}

// A member as it ended: name, stated length, bytes, and whether it closed.
type Ended = (String, Option<u64>, Vec<u8>, bool);

// What one framing of a delivery made of the archive: every member as it
// ended, in id order, and everything else said.
fn transcript(frame: usize) -> (Vec<Ended>, Vec<Emit>) {
    let bytes = archive();
    let mut owner = Owner::single(Zip::new(), bytes.clone());
    owner.whole(frame);
    no_trouble(&owner);
    streamed(&owner);
    assert_eq!(owner.posted(0).as_deref(), Some(bytes.as_slice()));
    let members = owner
        .members
        .values()
        .map(|got| (got.name.clone(), got.length, got.bytes.clone(), got.closed))
        .collect();
    (members, owner.said)
}

#[test]
fn a_stored_archive_says_the_same_whole_in_four_kib_frames_and_a_byte_at_a_time() {
    let whole = transcript(usize::MAX >> 1);
    assert_eq!(transcript(4096), whole);
    assert_eq!(transcript(1), whole);
}

#[test]
fn a_directory_of_more_than_eight_mib_is_read_by_the_store() {
    let archive = oversized_directory();
    assert!(records::find_end(&archive).unwrap().size > 8 << 20);
    let mut owner = Owner::single(Zip::new(), archive);
    owner.whole(usize::MAX >> 1);
    no_trouble(&owner);
    assert_eq!(owner.members.len(), 129);
    for index in 0..129 {
        let got = owner.member(&format!("f{index:03}"));
        assert_eq!(got.length, Some(0));
        assert!(got.closed);
    }
}

// A directory may be as long as its entries can make it, each with the
// longest name, extra field and comment, and no longer.
#[test]
fn a_directory_is_as_long_as_its_entries_can_make_it() {
    let end = |entries, size| records::End {
        at: 0,
        this_disk: 0,
        directory_disk: 0,
        entries,
        size,
        offset: 0,
        wide: false,
    };
    let longest = records::LONGEST_ENTRY as u64;
    assert!(end(0, 0).filled());
    assert!(!end(0, 1).filled());
    assert!(end(3, 3 * longest).filled());
    assert!(!end(3, 3 * longest + 1).filled());
    assert!(end(u64::MAX, u64::MAX).filled());
    // The longest directory here whose entries are real has each comment as
    // long as one can be, and is a third of what its entries could make it.
    let real = records::find_end(&oversized_directory()).unwrap();
    assert!(real.size * 2 < real.entries * longest);
}

// A directory longer than its entries can fill is said damaged, and is not
// held for it. A walk from the front says the same, over what it keeps of the
// envelope.
#[test]
fn a_directory_longer_than_its_entries_can_fill_is_not_held() {
    let original = archive();
    let end = records::find_end(&original).unwrap();
    let offset = end.offset as usize;
    let (body, ending) = original.split_at(offset + end.size as usize);
    let size = end.entries as usize * records::LONGEST_ENTRY + 1;
    let mut bytes = body.to_vec();
    bytes.resize(offset + size, 0);
    bytes.extend(ending);
    let at = bytes.len() - ending.len();
    bytes[at + 12..at + 16].copy_from_slice(&u32::try_from(size).unwrap().to_le_bytes());
    for pull in [None, Some(Pull::Unseekable)] {
        let mut owner = Owner::single(Zip::new(), bytes.clone());
        if let Some(pull) = pull {
            owner.pull = pull;
        }
        owner.frames(0, 4096);
        owner.close(0);
        assert_eq!(
            owner.said,
            vec![Emit::Damaged {
                volume: VolumeIndex(0),
                range: ByteRange::at(end.offset, size as u64)
            }]
        );
        let (held, _) = owner.object.kept.held();
        assert!(
            owner.object.walking || held < 2 * records::TAIL as usize,
            "{held} of {size} bytes held"
        );
        assert_eq!(owner.object.walking, pull.is_some());
    }
}

#[test]
fn bytes_ahead_of_the_tail_are_held_until_it_arrives() {
    let mut owner = Owner::single(Zip::new(), archive());
    // Nothing moves: the tail arrives in the normal order, last.
    owner.pull = Pull::Moved(0);
    owner.frames(0, 4096);
    owner.close(0);
    no_trouble(&owner);
    streamed(&owner);
}

// Bytes ahead of the tail are held a piece per delivery, and the placement
// number stands over them until the directory moves it: an owner that asks
// only once it moves places every held piece as one that asks after every
// delivery, and asks nothing while the body comes.
#[test]
fn held_pieces_place_the_same_asked_only_once_the_placement_number_moves() {
    let big = payload(7, 300_000);
    let bytes = write(&[Entry::File("big.bin", &big, stored())]);
    let total = bytes.len() as u64;
    // Short of the bytes the store reads for its tail: held, every one.
    let body = total - records::TAIL - 4096;
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.pull = Pull::Moved(0);
    let mut asked = crate::testing::Asked::default();
    let (mut pieces, mut saved) = (0, 0);
    let mut standing = None;
    for start in (0..body).step_by(1024) {
        let range = ByteRange::new(start, (start + 1024).min(body));
        owner.deliver(0, range);
        asked.hold(&owner.object, VolumeIndex(0), range);
        saved += asked.compare(&owner.object);
        pieces += 1;
        let number = owner.object.placement();
        assert!(number.is_some(), "at {start}");
        assert_eq!(*standing.get_or_insert(number), number, "at {start}");
    }
    assert!(asked.unplaced());
    assert_eq!(owner.held(), pieces);
    assert_eq!(saved, pieces * (pieces + 1) / 2);
    assert!(owner.skipped > 0);

    owner.deliver(0, ByteRange::new(body, total));
    assert_eq!(asked.compare(&owner.object), 0, "the directory moved it");
    assert!(!asked.unplaced());
    owner.close(0);
    no_trouble(&owner);
    let got = owner.member("big.bin");
    assert!(got.closed);
    assert_eq!(got.bytes, big);
    assert_eq!(owner.held(), 0);
}

#[test]
fn a_parent_that_cannot_seek_has_the_local_headers_walked_from_the_front() {
    let mut owner = Owner::single(Zip::new(), archive());
    owner.pull = Pull::Unseekable;
    owner.frames(0, 4096);
    owner.close(0);
    no_trouble(&owner);
    streamed(&owner);
}

// A single archive as a spanned set: a marker ahead of it, cut into
// `parts` volumes, its directory naming each entry's disk and the offset
// within that disk.
fn spanned(single: &[u8], parts: usize) -> Vec<(String, Vec<u8>)> {
    const MARKER: [u8; 4] = [0x50, 0x4b, 0x07, 0x08];
    let end = records::find_end(single).unwrap();
    let mut directory = single[end.offset as usize..(end.offset + end.size) as usize].to_vec();
    let entries = records::directory(&directory, end.entries).unwrap();
    let start = end.offset + MARKER.len() as u64;
    let total = start + end.size + 22;
    let part = total.div_ceil(parts as u64);
    let locate = |at: u64| ((at / part) as u16, (at % part) as u32);
    for entry in &entries {
        let (disk, offset) = locate(entry.offset + MARKER.len() as u64);
        let (at, _) = entry.disk_at;
        directory[at..at + 2].copy_from_slice(&disk.to_le_bytes());
        let (at, _) = entry.offset_at;
        directory[at..at + 4].copy_from_slice(&offset.to_le_bytes());
    }
    let (disk, offset) = locate(start);
    let mut joined = MARKER.to_vec();
    joined.extend_from_slice(&single[..end.offset as usize]);
    joined.extend_from_slice(&directory);
    joined.extend(records::END.to_le_bytes());
    joined.extend((parts as u16 - 1).to_le_bytes());
    joined.extend(disk.to_le_bytes());
    joined.extend((end.entries as u16).to_le_bytes());
    joined.extend((end.entries as u16).to_le_bytes());
    joined.extend((end.size as u32).to_le_bytes());
    joined.extend(offset.to_le_bytes());
    joined.extend(0u16.to_le_bytes());
    let volumes: Vec<_> = joined
        .chunks(part as usize)
        .enumerate()
        .map(|(index, chunk)| {
            let name = if index + 1 == parts {
                "alpha.zip".to_owned()
            } else {
                format!("alpha.z{:02}", index + 1)
            };
            (name, chunk.to_vec())
        })
        .collect();
    assert_eq!(volumes.len(), parts);
    volumes
}

#[test]
fn a_spanned_set_streams_with_its_volumes_out_of_order() {
    let volumes = spanned(&archive(), 3);
    let mut owner = Owner::new(Zip::new(), volumes.clone());
    for volume in [2, 0, 1] {
        owner.frames(volume, 4096);
    }
    for volume in [2, 0, 1] {
        owner.close(volume);
    }
    // The `.zip` said it is disk 2: nothing numbered follows it.
    assert_eq!(
        weaver_graph::Object::claim(&mut owner.object, "alpha.z03", b"".into(), None),
        Vec::<VolumeIndex>::new()
    );
    no_trouble(&owner);
    streamed(&owner);
    for (volume, (_, bytes)) in volumes.iter().enumerate() {
        assert_eq!(
            owner.posted(volume).as_ref(),
            Some(bytes),
            "volume {volume}"
        );
    }
}

#[test]
fn the_last_volume_follows_every_numbered_one_and_takes_nothing_of_another_set() {
    let mut zip = Zip::new();
    zip.bound(VolumeIndex(0), "Alpha.Z01", &[], None);
    use weaver_graph::Object;
    assert_eq!(
        zip.claim("alpha.z02", (b"").into(), None),
        vec![VolumeIndex(1)]
    );
    zip.bound(VolumeIndex(1), "alpha.z02", &[], None);
    assert_eq!(
        zip.claim("alpha.zip", (b"").into(), None),
        vec![VolumeIndex(u32::MAX)]
    );
    zip.bound(VolumeIndex(u32::MAX), "alpha.zip", &[], None);
    assert_eq!(
        zip.claim("alpha.z03", (b"").into(), None),
        vec![VolumeIndex(2)],
        "a numbered volume takes its number until the last says its disk"
    );
    assert_eq!(
        zip.claim("beta.z03", (b"").into(), None),
        Vec::<VolumeIndex>::new()
    );
    assert_eq!(
        zip.claim("alpha.z02", (b"").into(), None),
        vec![VolumeIndex(1)],
        "a volume posted again is that volume"
    );

    let mut lone = Zip::new();
    lone.bound(VolumeIndex(0), "alpha.zip", &[], None);
    assert_eq!(
        lone.claim("alpha.z01", (b"").into(), None),
        Vec::<VolumeIndex>::new(),
        "a lone zip has no siblings"
    );
}

#[test]
fn directories_and_empty_entries_are_members_that_close_at_once_and_links_are_skipped() {
    let alpha = payload(4, 700);
    let bytes = write(&[
        Entry::Dir("deep/"),
        Entry::File("deep/alpha.bin", &alpha, stored()),
        Entry::File("empty.bin", &[], stored()),
        Entry::Link("deep/link", "alpha.bin"),
        Entry::Dir("deep/inner/"),
    ]);
    let mut owner = Owner::single(Zip::new(), bytes.clone());
    owner.whole(4096);
    no_trouble(&owner);
    assert_eq!(owner.members.len(), 4);
    for name in ["deep/", "deep/inner/", "empty.bin"] {
        let got = owner.member(name);
        assert_eq!(got.length, Some(0), "{name}");
        assert!(got.closed, "{name}");
    }
    let got = owner.member("deep/alpha.bin");
    assert!(got.closed);
    assert_eq!(got.bytes, alpha);
    assert_eq!(owner.posted(0).as_deref(), Some(bytes.as_slice()));
}

#[test]
fn a_deflated_entry_sends_the_whole_container_to_an_engine_before_any_member() {
    let alpha = payload(5, 2_000);
    let beta = payload(6, 2_000).repeat(4);
    let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    let bytes = write(&[
        Entry::File("alpha.bin", &alpha, stored()),
        Entry::File("beta.bin", &beta, deflated),
    ]);
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.whole(4096);
    assert_eq!(owner.said, vec![Emit::NeedsEngine(Why::Compressed)]);
    assert!(owner.members.is_empty());
}

#[test]
fn an_aes_entry_explicitly_requires_an_unsupported_cipher_engine() {
    let alpha = payload(7, 2_000);
    let options = stored().with_aes_encryption(::zip::AesMode::Aes256, "a-test-passphrase");
    let bytes = write(&[Entry::File("alpha.bin", &alpha, options)]);
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.whole(4096);
    assert_eq!(owner.said, vec![Emit::NeedsEngine(Why::Unsupported)]);
    assert!(owner.members.is_empty());
}

#[test]
fn an_entry_sized_after_its_data_cannot_be_walked() {
    let mut writer = ZipWriter::new_stream(Vec::new());
    for (name, bytes) in files() {
        writer.start_file(name, stored()).unwrap();
        writer.write_all(&bytes).unwrap();
    }
    let bytes = writer.finish().unwrap().into_inner();
    let flags = u16::from_le_bytes([bytes[6], bytes[7]]);
    assert_ne!(
        flags & 1 << 3,
        0,
        "the fixture sizes its entries after their data"
    );

    let mut owner = Owner::single(Zip::new(), bytes.clone());
    owner.pull = Pull::Unseekable;
    owner.frames(0, 4096);
    assert_eq!(owner.said, vec![Emit::NeedsEngine(Why::UnboundedEntry)]);
    assert!(owner.members.is_empty());

    // The directory says what the local headers cannot.
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.whole(4096);
    no_trouble(&owner);
    streamed(&owner);
}

#[test]
fn an_archive_ended_by_zip64_records_streams_and_one_placing_them_past_its_bytes_goes_to_an_engine()
{
    let mut bytes = archive();
    zip64_end(&mut bytes, 1, |_| {});
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.whole(4096);
    no_trouble(&owner);
    streamed(&owner);

    let mut bytes = archive();
    zip64_end(&mut bytes, 1, |said| said.record = u64::MAX - 8);
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.whole(4096);
    assert_eq!(owner.said, vec![Emit::NeedsEngine(Why::Unsupported)]);
    assert!(owner.members.is_empty());
}

#[test]
fn an_entry_whose_local_header_names_another_file_goes_to_an_engine_unstreamed() {
    let mut bytes = archive();
    cloak(&mut bytes, "beta.bin", "bet4.bin");
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.whole(4096);
    assert!(has(&owner, &Emit::NeedsEngine(Why::Unsupported)));
    assert!(owner.member("bet4.bin").bytes.is_empty());
    assert!(!owner.members.values().any(|got| got.name == "beta.bin"));
}

#[test]
fn a_walk_whose_headers_the_directory_contradicts_goes_to_an_engine() {
    let mut bytes = archive();
    cloak(&mut bytes, "gamma.bin", "gamm4.bin");
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.pull = Pull::Unseekable;
    owner.frames(0, 4096);
    owner.close(0);
    assert!(has(&owner, &Emit::NeedsEngine(Why::Unsupported)));
}

// The archive with its end record saying a directory of one byte.
fn one_byte_directory() -> Vec<u8> {
    let mut bytes = archive();
    let end = records::find_end(&bytes).unwrap().at as usize;
    bytes[end + 12..end + 16].copy_from_slice(&1u32.to_le_bytes());
    bytes
}

// A directory size that lies is the store's to read, not an engine's: the
// one byte it names does not parse, so it is said damaged, and the members
// the walk said stand.
#[test]
fn a_directory_said_one_byte_long_is_damaged_and_the_walked_members_stand() {
    let bytes = one_byte_directory();
    let end = records::find_end(&bytes).unwrap();
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.pull = Pull::Unseekable;
    owner.frames(0, 4096);
    owner.close(0);
    assert_eq!(owner.members.len(), files().len());
    assert_eq!(
        owner.said,
        vec![Emit::Damaged {
            volume: VolumeIndex(0),
            range: ByteRange::at(end.offset, 1)
        }]
    );
    assert!(!owner.object.gone);
}

#[test]
fn two_entries_of_one_name_are_rejected_before_any_member() {
    let mut bytes = archive();
    cloak(&mut bytes, "gamma.bin", "alpha.bin");
    // Both headers of the second entry say the first's name.
    let local = bytes
        .array_windows::<9>()
        .position(|window| window == b"gamma.bin")
        .unwrap();
    bytes[local..local + 9].copy_from_slice(b"alpha.bin");
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.whole(4096);
    assert_eq!(owner.said, vec![Emit::Refuse(Why::InvalidArchive)]);
    assert!(owner.members.is_empty());
}

#[test]
fn a_damaged_directory_is_said_and_a_repair_brings_the_members() {
    let real = archive();
    let end = records::find_end(&real).unwrap();
    let directory = ByteRange::at(end.offset, end.size);
    let mut damaged = real.clone();
    // The first entry's signature.
    damaged[directory.start as usize + 1] ^= 0xff;
    let mut owner = Owner::single(Zip::new(), damaged);
    owner.whole(4096);
    assert!(owner.members.is_empty());
    assert!(has(
        &owner,
        &Emit::Damaged {
            volume: VolumeIndex(0),
            range: directory
        }
    ));

    let repair = &real[directory.start as usize..directory.end as usize];
    owner.deliver_as(0, directory, Provenance::Repaired, Some(repair));
    streamed(&owner);
}

#[test]
fn a_local_header_longer_than_its_directory_entry_still_places_the_data() {
    let real = archive();
    let grown = grow_first_local_header(&real, 8);
    let mut owner = Owner::single(Zip::new(), grown.clone());
    owner.whole(4096);
    no_trouble(&owner);
    streamed(&owner);
    assert_eq!(owner.posted(0).as_deref(), Some(grown.as_slice()));
}

// The first entry's local header with `by` more bytes of empty extra
// fields, and every later offset moved along.
fn grow_first_local_header(single: &[u8], by: usize) -> Vec<u8> {
    let end = records::find_end(single).unwrap();
    let start = end.offset as usize;
    let mut directory = single[start..start + end.size as usize].to_vec();
    let entries = records::directory(&directory, end.entries).unwrap();
    for entry in entries.iter().filter(|entry| entry.offset > 0) {
        let (at, _) = entry.offset_at;
        let moved = (entry.offset as u32 + by as u32).to_le_bytes();
        directory[at..at + 4].copy_from_slice(&moved);
    }
    let name = u16::from_le_bytes([single[26], single[27]]) as usize;
    let extra = u16::from_le_bytes([single[28], single[29]]) as usize;
    let mut out = single[..LOCAL_LEN as usize + name + extra].to_vec();
    out[28..30].copy_from_slice(&((extra + by) as u16).to_le_bytes());
    out.extend(std::iter::repeat_n(0u8, by));
    out.extend_from_slice(&single[LOCAL_LEN as usize + name + extra..start]);
    out.extend_from_slice(&directory);
    let mut record = single[start + end.size as usize..].to_vec();
    record[16..20].copy_from_slice(&((start + by) as u32).to_le_bytes());
    out.extend_from_slice(&record);
    out
}

#[test]
fn a_member_whose_checksum_fails_is_damaged_at_its_extent() {
    let real = archive();
    let alpha = &files()[0].1;
    let data = real
        .array_windows::<64>()
        .position(|window| window == &alpha[..64])
        .unwrap() as u64;
    let mut damaged = real.clone();
    damaged[data as usize + 100] ^= 0x01;
    let mut owner = Owner::single(Zip::new(), damaged);
    owner.whole(4096);
    assert!(owner.member("alpha.bin").closed);
    assert_eq!(
        owner.said,
        vec![Emit::Damaged {
            volume: VolumeIndex(0),
            range: ByteRange::at(data, alpha.len() as u64)
        }]
    );
}

#[test]
fn the_store_is_built_for_its_kind() {
    let object = crate::build(Kind::Zip, ObjectId(1), weaver_graph::Budget::default()).unwrap();
    assert_eq!(object.kind(), Kind::Zip);
    assert!(!object.reads_in_order());
}

// A stored local header for an empty entry named by `name`'s raw bytes, with
// `extra` as its extra field.
fn local_named(name: &[u8], flags: u16, extra: &[u8]) -> Vec<u8> {
    let mut header = records::LOCAL.to_le_bytes().to_vec();
    header.extend(20u16.to_le_bytes());
    header.extend(flags.to_le_bytes());
    header.extend([0u8; 18]);
    header.extend((name.len() as u16).to_le_bytes());
    header.extend((extra.len() as u16).to_le_bytes());
    header.extend(name);
    header.extend(extra);
    header
}

// A Unicode path field naming `path` for a header whose name bytes have
// `checksum`.
fn unicode_path(checksum: u32, path: &str) -> Vec<u8> {
    let mut field = 0x7075u16.to_le_bytes().to_vec();
    field.extend((5 + path.len() as u16).to_le_bytes());
    field.push(1);
    field.extend(checksum.to_le_bytes());
    field.extend(path.as_bytes());
    field
}

#[test]
fn a_name_that_is_not_utf8_reads_as_code_page_437_whatever_its_flag() {
    let name = |bytes: &[u8], flags, extra: &[u8]| {
        records::local(&local_named(bytes, flags, extra))
            .unwrap()
            .name
    };
    assert_eq!(name(b"caf\x82.txt", 0, &[]), "café.txt");
    assert_eq!(name(b"\x80\x9b\xe1\xff", 0, &[]), "Ç¢ß\u{a0}");
    assert_eq!(
        name("café.txt".as_bytes(), 0, &[]),
        "café.txt",
        "valid UTF-8 without the flag stays UTF-8"
    );
    assert_eq!(
        name(b"caf\x82.txt", 1 << 11, &[]),
        "café.txt",
        "the UTF-8 flag does not change how a name reads"
    );
    let checksum = crate::grid::crc32(b"cafe.txt");
    assert_eq!(
        name(b"cafe.txt", 0, &unicode_path(checksum, "café.txt")),
        "café.txt",
        "a Unicode path whose checksum matches the name stands in for it"
    );
    assert_eq!(
        name(b"cafe.txt", 0, &unicode_path(!checksum, "café.txt")),
        "cafe.txt",
        "a Unicode path whose checksum does not match is ignored"
    );
}

fn member_id(owner: &Owner, name: &str) -> MemberId {
    owner
        .members
        .iter()
        .find(|(_, got)| got.name == name)
        .map(|(id, _)| MemberId(*id))
        .unwrap()
}

// A stored entry's bytes are raw runs of the container, so a seek before the
// central directory and the local header are read is not located yet, the
// same seek after them lies where the map puts it, and only a range the map
// rules out is never located.
#[test]
fn a_seek_before_the_central_directory_is_read_is_located_once_it_is() {
    let bytes = archive();
    let mut owner = Owner::single(Zip::new(), bytes.clone());
    let mut extents = Vec::new();
    assert_eq!(
        owner
            .object
            .extent(MemberId(0), ByteRange::new(100, 200), &mut extents),
        Located::NotYet
    );
    assert!(extents.is_empty());
    owner.whole(4096);
    no_trouble(&owner);
    let alpha = member_id(&owner, "alpha.bin");
    assert_eq!(
        owner
            .object
            .extent(alpha, ByteRange::new(100, 200), &mut extents),
        Located::Whole
    );
    let read: Vec<u8> = extents
        .iter()
        .flat_map(|extent| bytes[extent.range.start as usize..extent.range.end as usize].to_vec())
        .collect();
    assert_eq!(read, payload(1, 10_000)[100..200]);
    extents.clear();
    assert_eq!(
        owner
            .object
            .extent(alpha, ByteRange::new(10_000, 10_100), &mut extents),
        Located::Never
    );
    assert!(extents.is_empty());
}

// A deflated entry sends the whole container to an engine, whose members
// are decoded and never lie in the volumes.
#[test]
fn a_seek_under_a_deflated_entry_is_unseekable() {
    let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    let beta = payload(6, 2_000).repeat(4);
    let mut owner = Owner::single(
        Zip::new(),
        write(&[Entry::File("beta.bin", &beta, deflated)]),
    );
    owner.whole(4096);
    assert_eq!(owner.said, vec![Emit::NeedsEngine(Why::Compressed)]);
    let engine = crate::zip_engine::ZipEngine::new();
    let mut extents = Vec::new();
    assert_eq!(
        engine.extent(MemberId(0), ByteRange::new(0, 100), &mut extents),
        Located::Never
    );
    assert!(extents.is_empty());
}

// Each file's checksum as the central directory states it, said as the
// file is announced.
#[test]
fn a_file_carries_its_directory_checksum() {
    let mut owner = Owner::single(Zip::new(), archive());
    owner.whole(4096);
    for (name, bytes) in files() {
        assert_eq!(
            owner.member(name).crc32,
            Some(crate::grid::crc32(&bytes)),
            "{name}"
        );
    }
}

// Three entries ahead of one longer than the tail the store reads first, so
// the directory can be read while the payload ahead of it has yet to come.
fn ahead_of_the_tail() -> Vec<(&'static str, Vec<u8>)> {
    let mut files = files();
    files.push(("delta.bin", payload(4, records::TAIL as usize)));
    files
}

// An archive with its directory's records for two entries swapped: the same
// bytes, the members numbered the other way.
fn swapped_directory(single: &[u8], first: usize, second: usize) -> Vec<u8> {
    let end = records::find_end(single).unwrap();
    let start = end.offset as usize;
    let directory = &single[start..start + end.size as usize];
    let mut centrals: Vec<Vec<u8>> = records::directory(directory, end.entries)
        .unwrap()
        .into_iter()
        .map(|central| directory[central.span].to_vec())
        .collect();
    centrals.swap(first, second);
    let mut swapped = single.to_vec();
    swapped[start..start + end.size as usize].copy_from_slice(&centrals.concat());
    swapped
}

// A directory repaired into another order over bytes the store already
// routed: the store moves them to the members the new directory gives, from
// the bytes it routed, and asks for nothing twice.
#[test]
fn a_repaired_zip_directory_remaps_routed_payload_without_an_engine() {
    let files = ahead_of_the_tail();
    let entries: Vec<_> = files
        .iter()
        .map(|(name, bytes)| Entry::File(name, bytes, stored()))
        .collect();
    let before = write(&entries);
    let after = swapped_directory(&before, 1, 2);
    let end = records::find_end(&before).unwrap();
    let directory = ByteRange::at(end.offset, end.size);
    let beta = &files[1].1;
    let beta_at = before
        .windows(beta.len())
        .position(|bytes| bytes == beta.as_slice())
        .unwrap() as u64;
    let cut = beta_at + 2_000;
    let total = before.len() as u64;
    let tail = total - records::TAIL;
    assert!(cut < tail, "beta lies ahead of the tail");
    let mut owner = Owner::single(Zip::new(), before.clone());
    // Nothing is brought forward: what the store asks for is only recorded.
    owner.pull = Pull::Moved(0);
    // The tail with the directory, then alpha whole and beta in part.
    owner.deliver(0, ByteRange::new(tail, total));
    owner.deliver(0, ByteRange::new(0, cut));
    assert!(owner.member("alpha.bin").closed);
    assert_eq!(member_id(&owner, "beta.bin"), MemberId(1));
    // The repair writes the directory in its other order.
    owner.deliver_as(
        0,
        directory,
        Provenance::Repaired,
        Some(&after[directory.start as usize..directory.end as usize]),
    );
    assert!(owner.replays > 0, "routed bytes come again");
    assert!(has(&owner, &Emit::Retract(MemberId(1))));
    assert!(has(&owner, &Emit::Retract(MemberId(2))));
    assert!(!has(&owner, &Emit::Retract(MemberId(0))), "alpha stays");
    assert!(!has(&owner, &Emit::Retract(MemberId(3))), "delta stays");
    // The rest of the payload.
    owner.deliver(0, ByteRange::new(cut, tail));
    owner.close(0);
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::NeedsEngine(_) | Emit::Refuse(_))),
        "{:?}",
        owner.said
    );
    assert_eq!(member_id(&owner, "gamma.bin"), MemberId(1));
    assert_eq!(member_id(&owner, "beta.bin"), MemberId(2));
    assert_eq!(owner.members.len(), files.len());
    for (name, bytes) in &files {
        let got = owner.member(name);
        assert_eq!(got.length, Some(bytes.len() as u64), "{name}");
        assert!(got.closed, "{name} closed");
        assert!(got.coverage.verified(ByteRange::new(0, bytes.len() as u64)));
        assert_eq!(&got.bytes, bytes, "{name}");
    }
    assert_eq!(owner.held(), 0);
    assert!(owner.refetched.is_empty(), "{:?}", owner.refetched);
    assert_eq!(owner.posted(0).as_deref(), Some(after.as_slice()));
}

// The 13,000-entry shape: stored entries, the directory read first, the
// body in 64 KiB deliveries. The pass over local headers looks only at the
// entries with a byte of their header in hand, and the pass over keys at
// none. Every member still streams whole.
#[test]
fn a_delivery_looks_at_the_local_headers_it_brings_not_every_waiting_one() {
    const ENTRIES: usize = 13_000;
    let files: Vec<(String, Vec<u8>)> = (0..ENTRIES)
        .map(|index| (format!("f{index:05}"), payload(index as u64, 64)))
        .collect();
    let entries: Vec<_> = files
        .iter()
        .map(|(name, bytes)| Entry::File(name, bytes, stored()))
        .collect();
    let archive = write(&entries);
    let before = super::looked::counts();
    let mut owner = Owner::single(Zip::new(), archive);
    owner.whole(64 * 1024);
    let looked = super::looked::counts().since(before);
    no_trouble(&owner);
    assert_eq!(owner.members.len(), ENTRIES);
    for (name, bytes) in &files {
        let got = owner.member(name);
        assert!(got.closed, "{name} closed");
        assert_eq!(&got.bytes, bytes, "{name}");
    }
    assert_eq!(looked.opened, 0);
    assert!(looked.locals < 3 * ENTRIES as u64, "{looked:?}");
}

// One stored member too long for its fold to survive one-byte pieces apart,
// as posted and with one byte of it flipped, and where its data lies.
fn over_budget_member() -> (Vec<u8>, Vec<u8>, ByteRange) {
    let file = payload(62, 2 * crate::grid::MAX_PENDING_RUNS_PER_FILE + 16);
    // A member after it puts its data before the window the end record is
    // looked for in, so the directory is read before the data arrives.
    let after = payload(63, 80_000);
    let bytes = write(&[
        Entry::File("large.bin", &file, stored()),
        Entry::File("after.bin", &after, stored()),
    ]);
    let data = records::local_len(&bytes).unwrap();
    let body = ByteRange::at(data, file.len() as u64);
    assert_eq!(bytes[data as usize + 100], file[100]);
    let mut bad = bytes.clone();
    bad[data as usize + 100] ^= 0x01;
    (bytes, bad, body)
}

fn damage(owner: &Owner) -> Vec<Emit> {
    owner
        .said
        .iter()
        .filter(|emit| matches!(emit, Emit::Damaged { .. }))
        .cloned()
        .collect()
}

// The volume's tail and its local header, then the member's bytes in
// `order`, one delivery per range, each with the bytes `posted` holds.
fn scattered(owner: &mut Owner, posted: &[u8], body: ByteRange, order: &[ByteRange]) {
    owner.pull = Pull::Moved(0);
    let length = posted.len() as u64;
    for range in [
        ByteRange::new(body.end, length),
        ByteRange::new(0, body.start),
    ] {
        let at = range.start as usize..range.end as usize;
        owner.deliver_as(0, range, Provenance::Fresh, Some(&posted[at]));
    }
    for range in order {
        let at = range.start as usize..range.end as usize;
        owner.deliver_as(0, *range, Provenance::Fresh, Some(&posted[at]));
    }
}

// Every other `step` bytes of `body` from its start, then the rest.
fn every_other(body: ByteRange, step: u64) -> Vec<ByteRange> {
    let piece = |at: u64| ByteRange::new(at, (at + step).min(body.end));
    let starts: Vec<u64> = (body.start..body.end).step_by(step as usize).collect();
    let (first, second): (Vec<_>, Vec<_>) = starts
        .into_iter()
        .enumerate()
        .partition(|(index, _)| index.is_multiple_of(2));
    first
        .into_iter()
        .chain(second)
        .map(|(_, at)| piece(at))
        .collect()
}

// A member closed with no fold of its own, whose file the namespace finds
// failing its CRC, is damaged over its volume extent as its own fold would
// have said it, once: a second word changes nothing.
#[test]
fn a_member_refuted_with_its_fold_dropped_says_its_damage_once() {
    use crate::grid::WHOLE;
    let (_, bad, body) = over_budget_member();
    let whole = ByteRange::new(0, body.len());
    let mut folded = Owner::alone(Zip::new(), bad.clone());
    scattered(&mut folded, &bad, body, &[body]);
    let said = damage(&folded);
    assert_eq!(
        said,
        vec![Emit::Damaged {
            volume: VolumeIndex(crate::zip_engine::naming::LAST),
            range: body
        }],
        "the fold rules the member damaged"
    );

    let mut owner = Owner::alone(Zip::new(), bad.clone());
    scattered(&mut owner, &bad, body, &every_other(body, 1));
    let member = member_id(&owner, "large.bin");
    assert!(owner.member("large.bin").closed);
    assert!(owner.object.grid.dropped(member, WHOLE));
    assert_eq!(owner.object.grid.fold(member, WHOLE, 0, whole), None);
    assert_eq!(damage(&owner), Vec::new(), "nothing ruled the member");

    owner.refuted(member);
    assert_eq!(damage(&owner), said, "said as its fold says it");
    let before = owner.said.len();
    owner.refuted(member);
    assert_eq!(owner.said.len(), before, "said once");
    assert!(!owner.said.contains(&Emit::NeedsPassword));
}

// A member whose fold ruled has nothing more to say when the namespace's
// check of its file fails: damaged, it stays as its fold said it; whole,
// nothing is said.
#[test]
fn a_member_refuted_with_its_fold_in_hand_changes_nothing() {
    use crate::grid::WHOLE;
    let (bytes, bad, body) = over_budget_member();
    for posted in [bad, bytes] {
        let mut owner = Owner::alone(Zip::new(), posted.clone());
        scattered(&mut owner, &posted, body, &[body]);
        let member = member_id(&owner, "large.bin");
        assert!(
            owner
                .object
                .grid
                .fold(member, WHOLE, 0, ByteRange::new(0, body.len()))
                .is_some()
        );
        let said = owner.said.clone();
        let got = owner.member("large.bin");
        let (bytes, closed) = (got.bytes.clone(), got.closed);
        owner.refuted(member);
        assert_eq!(owner.said, said);
        let got = owner.member("large.bin");
        assert_eq!((&got.bytes, got.closed), (&bytes, closed));
        assert!(closed);
    }
}

// The zip64 field stating both sizes.
fn wide_sizes(length: u64, compressed: u64) -> Vec<u8> {
    let mut field = 1u16.to_le_bytes().to_vec();
    field.extend(16u16.to_le_bytes());
    field.extend(length.to_le_bytes());
    field.extend(compressed.to_le_bytes());
    field
}

// A local header stating its sizes in a zip64 field.
fn local_wide(name: &[u8], flags: u16, length: u64, compressed: u64) -> Vec<u8> {
    let mut header = local_named(name, flags, &wide_sizes(length, compressed));
    header[14..18].copy_from_slice(&1u32.to_le_bytes());
    header[18..26].fill(0xff);
    header
}

// An entry the walk reads whose data ends past what a position can say goes
// to an engine before anything is said of it, whatever kind it is, and one
// whose data ends too near the last position for a header after it goes there
// at that header.
#[test]
fn a_walked_entry_ending_past_any_position_goes_to_an_engine() {
    const MAX: u64 = u64::MAX;
    for (name, flags, length, compressed, said) in [
        (&b"vast.bin"[..], 0, MAX, MAX, false),
        (b"locked.bin", 1, MAX - 12, MAX, false),
        (b"empty.bin", 0, 0, MAX, false),
        (b"deep/", 0, 0, MAX, false),
        // The local header takes 58 bytes, so these end in reach.
        (b"vast.bin", 0, MAX - 60, MAX - 60, true),
        (b"vast.bin", 0, MAX - 70, MAX - 70, true),
        (b"late.bin", 1 | 1 << 3, MAX - 72, MAX - 60, true),
    ] {
        let mut bytes = local_wide(name, flags, length, compressed);
        assert_eq!(bytes.len(), 50 + name.len());
        bytes.extend(payload(1, 200));
        let mut owner = Owner::single(Zip::new(), bytes);
        owner.pull = Pull::Unseekable;
        owner.frames(0, 64);
        let refused = owner.said.contains(&Emit::NeedsEngine(Why::Unsupported));
        match (name, compressed) {
            // A signature fits after it, and is waited for.
            (b"vast.bin", compressed) if compressed == MAX - 70 => assert!(!refused),
            _ => assert!(refused, "{name:?} {compressed}: {:?}", owner.said),
        }
        assert_eq!(!owner.members.is_empty(), said, "{name:?} {compressed}");
    }
}

// An entry of no length that declares more data than the envelope may hold
// goes to an engine before anything is said of it; one at the limit is read.
#[test]
fn a_walked_entry_of_no_length_is_held_to_the_envelope_limit() {
    const LIMIT: u64 = 1 << 20;
    for (name, compressed, said) in [
        (&b"empty.bin"[..], LIMIT + 1, false),
        (b"deep/", LIMIT + 1, false),
        (b"empty.bin", LIMIT, true),
        (b"deep/", LIMIT, true),
    ] {
        let mut bytes = local_wide(name, 0, 0, compressed);
        bytes.extend(payload(1, 200));
        let mut owner = Owner::single(Zip::new(), bytes);
        owner.pull = Pull::Unseekable;
        owner.frames(0, 64);
        let refused = owner.said.contains(&Emit::NeedsEngine(Why::Unsupported));
        assert_eq!(refused, !said, "{name:?} {compressed}: {:?}", owner.said);
        assert_eq!(!owner.members.is_empty(), said, "{name:?} {compressed}");
    }
}

// An entry its directory says is longer than any position goes to an engine
// once its local header says where its data starts.
#[test]
fn a_directory_entry_ending_past_any_position_goes_to_an_engine() {
    let name = b"vast.bin";
    let mut bytes = local_wide(name, 0, u64::MAX, u64::MAX);
    bytes.extend(payload(1, 200));
    let directory = bytes.len() as u32;
    let extra = wide_sizes(u64::MAX, u64::MAX);
    bytes.extend(0x0201_4b50u32.to_le_bytes());
    bytes.extend([20, 0, 20, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    bytes.extend(1u32.to_le_bytes());
    bytes.extend([0xff; 8]);
    bytes.extend((name.len() as u16).to_le_bytes());
    bytes.extend((extra.len() as u16).to_le_bytes());
    bytes.extend([0; 14]);
    bytes.extend(name);
    bytes.extend(extra);
    let size = bytes.len() as u32 - directory;
    bytes.extend(0x0605_4b50u32.to_le_bytes());
    bytes.extend([0, 0, 0, 0, 1, 0, 1, 0]);
    bytes.extend(size.to_le_bytes());
    bytes.extend(directory.to_le_bytes());
    bytes.extend([0, 0]);
    let mut owner = Owner::single(Zip::new(), bytes);
    owner.whole(4096);
    assert_eq!(
        owner.said.last(),
        Some(&Emit::NeedsEngine(Why::Unsupported))
    );
    assert_eq!(owner.members.len(), 1, "the directory was read");
}

// Volumes whose lengths do not add up to a position go to an engine as the
// length that does it is heard.
#[test]
fn volumes_longer_together_than_any_position_go_to_an_engine() {
    for (first, second) in [(u64::MAX, 1), (1, u64::MAX), (1 << 63, 1)] {
        let mut object = Zip::new();
        let mut out = Vec::new();
        object.bound(VolumeIndex(0), "alpha.z01", &[], None);
        object.bound(VolumeIndex(1), "alpha.z02", &[], None);
        object.sized(VolumeIndex(0), first, &mut out);
        assert!(out.is_empty(), "{first}: {out:?}");
        object.sized(VolumeIndex(1), second, &mut out);
        assert_eq!(
            out,
            [Emit::NeedsEngine(Why::Unsupported)],
            "{first} {second}"
        );
    }
}

// An archive of links alone, which are no members, and what a store granted
// `budget` says of it read from its directory or from the front.
fn links_read(walked: bool, budget: weaver_graph::Budget) -> Owner {
    let names: Vec<String> = (0..6).map(|index| format!("link{index}")).collect();
    let links: Vec<Entry<'_>> = names
        .iter()
        .map(|name| Entry::Link(name, "alpha.bin"))
        .collect();
    let mut owner = Owner::single(Zip::new().within(budget), write(&links));
    if walked {
        owner.pull = Pull::Unseekable;
        owner.frames(0, 4096);
        owner.close(0);
    } else {
        owner.whole(4096);
    }
    owner
}

#[test]
fn a_zip_that_lists_more_entries_than_allowed_is_refused() {
    for walked in [false, true] {
        let allowed = |limit| weaver_graph::Budget {
            entries: Some(limit),
            ..Default::default()
        };
        no_trouble(&links_read(walked, allowed(6)));
        let refused = links_read(walked, allowed(5));
        assert!(
            has(
                &refused,
                &Emit::Refuse(Why::TooMany {
                    entries: 6,
                    limit: 5
                })
            ),
            "walked {walked}: {:?}",
            refused.said
        );
    }
}

// What its directory and headers take is no part of the memory granted to
// decode with.
#[test]
fn a_zip_is_read_whatever_memory_is_granted() {
    for walked in [false, true] {
        let granted = weaver_graph::Budget {
            memory_bytes: Some(1),
            ..Default::default()
        };
        let owner = links_read(walked, granted);
        no_trouble(&owner);
        assert!(owner.object.map.as_ref().is_some_and(|map| map.checked));
    }
}

// An entry read whole stands as one stretch of header that came one way and
// one run of its member: nothing but bytes that come apart makes a map.
#[test]
fn an_entry_read_whole_is_held_without_a_map() {
    let names: Vec<String> = (0..40).map(|index| format!("ember{index}.bin")).collect();
    let entries: Vec<Entry<'_>> = names
        .iter()
        .map(|name| Entry::File(name, b"ember", stored()))
        .collect();
    let bytes = write(&entries);
    let maps = |owner: &Owner| {
        let members = owner.object.members.iter();
        let mapped = members.filter(|member| member.coverage.mapped()).count();
        (owner.object.kept.mapped(), mapped)
    };
    for walked in [false, true] {
        let mut owner = Owner::single(Zip::new(), bytes.clone());
        if walked {
            owner.pull = Pull::Unseekable;
        }
        owner.whole(bytes.len());
        no_trouble(&owner);
        assert!(owner.object.members.iter().all(|member| member.closed));
        assert_eq!(maps(&owner), (0, 0), "walked {walked}");
    }
    // The first member's bytes with their middle last.
    let data = LOCAL_LEN + names[0].len() as u64;
    let mut owner = Owner::single(Zip::new(), bytes.clone());
    owner.pull = Pull::Unseekable;
    for part in [
        0..data + 1,
        data + 2..bytes.len() as u64,
        data + 1..data + 2,
    ] {
        owner.deliver(0, ByteRange::new(part.start, part.end));
    }
    owner.close(0);
    no_trouble(&owner);
    assert_eq!(maps(&owner).1, 1);
}

// Stored entries of a few bytes each, and some of none.
fn small_files(count: usize) -> Vec<(String, Vec<u8>)> {
    (0..count)
        .map(|index| {
            let length = if index % 7 == 3 { 0 } else { 1 + index % 5 };
            (format!("f{index:05}"), payload(index as u64, length))
        })
        .collect()
}

fn stored_archive(files: &[(String, Vec<u8>)]) -> Vec<u8> {
    let entries: Vec<_> = files
        .iter()
        .map(|(name, bytes)| Entry::File(name, bytes, stored()))
        .collect();
    write(&entries)
}

// The same archive ended by zip64 records and the longest comment, so the
// locator, the record it points at and the directory all lie ahead of the
// window the end record is looked for in, and each is wanted in turn.
fn ended_far_ahead(mut archive: Vec<u8>) -> Vec<u8> {
    zip64_end(&mut archive, 1, |_| {});
    let comment = archive.len() - 2;
    archive[comment..].copy_from_slice(&u16::MAX.to_le_bytes());
    archive.extend(vec![b'x'; usize::from(u16::MAX)]);
    archive
}

// What walking an archive that comes in one delivery looked at, and how
// many kept bytes the delivery was held against.
fn walked_in_one_delivery(archive: Vec<u8>) -> (super::looked::Counts, u64) {
    let length = archive.len() as u64;
    let mut owner = Owner::single(Zip::new(), archive);
    owner.pull = Pull::Unseekable;
    owner.settle();
    assert!(owner.object.walking);
    let looked = super::looked::counts();
    let compared = crate::kept::compared::count();
    owner.deliver(0, ByteRange::new(0, length));
    let compared = crate::kept::compared::count() - compared;
    let looked = super::looked::counts().since(looked);
    owner.close(0);
    no_trouble(&owner);
    assert!(owner.members.values().all(|got| got.closed));
    (looked, compared)
}

// Twice the members cost no more than twice as much, and a tenth.
fn no_faster_than_members(small: u64, large: u64) {
    assert!(large * 10 <= small * 22, "{small}, then {large}");
}

// Every header of a walked archive is wanted after the delivery that brings
// it: what each round holds against what is kept, and reads again of what
// the map stands on, is what that round wanted and not the whole delivery.
#[test]
fn walked_headers_in_one_delivery_cost_their_own_bytes() {
    // Enough that the directory starts ahead of the window the end record
    // is looked for in at both sizes, and is wanted on its own.
    const SMALL: usize = 2_000;
    for far in [false, true] {
        let walked = |count: usize| {
            let archive = stored_archive(&small_files(count));
            let archive = if far {
                ended_far_ahead(archive)
            } else {
                archive
            };
            let length = archive.len() as u64;
            let (looked, compared) = walked_in_one_delivery(archive);
            // A few rounds span the delivery, whatever it holds.
            assert!(looked.spanned < 8 * length, "{looked:?} of {length}");
            assert!(compared < 8 * length, "{compared} of {length}");
            assert!(looked.rechecked <= 4 * count as u64, "{looked:?}");
            assert_eq!(looked.opened, 0);
            assert!(looked.searched < 8, "{looked:?}");
            (looked, compared)
        };
        let (small, large) = (walked(SMALL), walked(2 * SMALL));
        no_faster_than_members(small.0.spanned, large.0.spanned);
        no_faster_than_members(small.1, large.1);
    }
}

// Everything an archive's members are, however it comes.
fn ended(owner: &Owner, archive: &[u8]) -> Vec<Ended> {
    assert_eq!(owner.posted(0).as_deref(), Some(archive));
    owner
        .members
        .values()
        .map(|got| (got.name.clone(), got.length, got.bytes.clone(), got.closed))
        .collect()
}

#[test]
fn a_zip_walked_in_one_delivery_in_many_and_read_from_its_directory_is_the_same() {
    let files = small_files(60);
    for archive in [
        stored_archive(&files),
        ended_far_ahead(stored_archive(&files)),
    ] {
        let read = |pull: Pull, frame: usize| {
            let mut owner = Owner::single(Zip::new(), archive.clone());
            owner.pull = pull;
            owner.settle();
            assert_eq!(owner.object.walking, pull == Pull::Unseekable);
            owner.whole(frame);
            no_trouble(&owner);
            ended(&owner, &archive)
        };
        let directory = read(Pull::Moved(1), 4096);
        let wanted: Vec<Ended> = files
            .iter()
            .map(|(name, bytes)| (name.clone(), Some(bytes.len() as u64), bytes.clone(), true))
            .collect();
        assert!(directory == wanted);
        assert!(read(Pull::Unseekable, archive.len()) == wanted);
        for frame in [4096, 101, 37] {
            assert!(read(Pull::Unseekable, frame) == wanted, "{frame}");
        }
    }
}
