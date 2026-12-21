// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod facts;
mod map;
mod mixed;
mod owner;

use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use sevenz_turbo::encoder_options::{AesEncoderOptions, Lzma2Options};
use sevenz_turbo::{ArchiveEntry, ArchiveWriter, EncoderConfiguration, EncoderMethod, Password};
use weaver_graph::{
    ByteRange, Emit, Located, MemberId, Object, Provenance, Pull, RecoveryKind, VolumeIndex, Why,
};

use super::SevenZipStore;
use crate::grid::WHOLE;
use crate::keys::Keys;
use crate::testing::payload;
use owner::Owner;

const PASSWORD: &str = "a-test-passphrase";

fn files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("alpha.bin", payload(1, 10_000)),
        ("beta.bin", payload(2, 5_003)),
        ("gamma.bin", payload(3, 300)),
    ]
}

fn copy() -> Vec<EncoderConfiguration> {
    vec![EncoderConfiguration::new(EncoderMethod::COPY)]
}

// A cheap key derivation, so a test derives in microseconds.
fn aes() -> Vec<EncoderConfiguration> {
    vec![
        EncoderConfiguration::from(
            AesEncoderOptions::new(Password::new(PASSWORD)).with_num_cycles_power(4),
        ),
        EncoderConfiguration::new(EncoderMethod::COPY),
    ]
}

fn lzma2() -> Vec<EncoderConfiguration> {
    let mut options = Lzma2Options::from_level(1);
    options.set_dictionary_size(64 << 10);
    vec![EncoderConfiguration::from(options)]
}

enum Entry<'a> {
    File(&'a str, &'a [u8]),
    Dir(&'a str),
}

fn write(
    methods: Vec<EncoderConfiguration>,
    encrypt_header: bool,
    entries: &[(Option<Vec<EncoderConfiguration>>, Entry<'_>)],
) -> Vec<u8> {
    let mut writer = ArchiveWriter::new(Cursor::new(Vec::new())).unwrap();
    writer.set_content_methods(methods);
    writer.set_encrypt_header(encrypt_header);
    for (methods, entry) in entries {
        if let Some(methods) = methods {
            writer.set_content_methods(methods.clone());
        }
        match entry {
            Entry::File(name, bytes) => writer
                .push_archive_entry(
                    ArchiveEntry::new_file(name),
                    Some(Cursor::new(bytes.to_vec())),
                )
                .unwrap(),
            Entry::Dir(name) => writer
                .push_archive_entry::<Cursor<Vec<u8>>>(ArchiveEntry::new_directory(name), None)
                .unwrap(),
        };
    }
    writer.finish().unwrap().into_inner()
}

fn archive(methods: Vec<EncoderConfiguration>, encrypt_header: bool) -> Vec<u8> {
    let files = files();
    let entries: Vec<_> = files
        .iter()
        .map(|(name, bytes)| (None, Entry::File(name, bytes)))
        .collect();
    write(methods, encrypt_header, &entries)
}

fn store() -> SevenZipStore {
    SevenZipStore::with_keys(Arc::new(Keys::new(16)))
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

fn copy_in_frames(frame: usize) {
    let bytes = archive(copy(), false);
    let mut owner = Owner::single(store(), bytes.clone());
    owner.whole(frame);
    no_trouble(&owner);
    streamed(&owner);
    assert_eq!(owner.posted(0).as_deref(), Some(bytes.as_slice()));
}

#[test]
fn stored_files_stream_from_one_whole_delivery() {
    copy_in_frames(usize::MAX >> 1);
}

#[test]
fn stored_files_stream_in_four_kib_frames() {
    copy_in_frames(4096);
}

#[test]
fn stored_files_stream_a_byte_at_a_time() {
    copy_in_frames(1);
}

#[test]
fn bytes_ahead_of_the_tail_are_held_until_it_arrives() {
    let bytes = archive(copy(), false);
    let mut owner = Owner::single(store(), bytes);
    // Nothing moves: the tail arrives in the normal order, last.
    owner.pull = Pull::Moved(0);
    owner.frames(0, 4096);
    owner.close(0);
    no_trouble(&owner);
    streamed(&owner);
}

// Bytes ahead of the tail are held a piece per delivery, and the placement
// number stands over them until the end header moves it: an owner that asks
// only once it moves places every held piece as one that asks after every
// delivery, and asks nothing while the body comes.
#[test]
fn held_pieces_place_the_same_asked_only_once_the_placement_number_moves() {
    let bytes = archive(copy(), false);
    let tail = end_header(&bytes);
    let mut owner = Owner::single(store(), bytes);
    owner.pull = Pull::Moved(0);
    let mut asked = crate::testing::Asked::default();
    let (mut pieces, mut saved) = (0, 0);
    let mut standing = None;
    for start in (0..tail.start).step_by(64) {
        let range = ByteRange::new(start, (start + 64).min(tail.start));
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

    owner.deliver(0, tail);
    assert_ne!(owner.object.placement(), standing.flatten());
    assert_eq!(asked.compare(&owner.object), 0, "the end header moved it");
    assert!(!asked.unplaced());
    owner.close(0);
    no_trouble(&owner);
    streamed(&owner);
}

// A 7z posted again is the file when its signature header measures the same
// container; a name, a piece with no signature, or another container's
// front is nothing of it.
#[test]
fn a_copy_of_the_file_with_its_signature_is_claimed_as_the_file() {
    let bytes = archive(copy(), false);
    let other = archive(aes(), false);
    let mut object = store();
    let length = Some(bytes.len() as u64);
    object.bound(VolumeIndex(0), "alpha.7z", &bytes[..32], length);
    assert_eq!(
        object.claim("alpha.7z", (&bytes[..32]).into(), length),
        vec![VolumeIndex(0)]
    );
    assert_eq!(
        object.claim(
            "e93a07c1d25b4f68a0c3e1f7b9d24c85",
            (&bytes[..32]).into(),
            length
        ),
        vec![VolumeIndex(0)]
    );
    assert!(
        object
            .claim("alpha.7z.002", (&bytes[100..132]).into(), None)
            .is_empty()
    );
    assert!(
        object
            .claim("alpha.7z", (&other[..32]).into(), None)
            .is_empty()
    );
}

#[test]
fn directories_and_empty_files_are_members_that_close_at_once() {
    let alpha = payload(4, 700);
    let bytes = write(
        copy(),
        false,
        &[
            (None, Entry::Dir("deep")),
            (None, Entry::File("deep/alpha.bin", &alpha)),
            (None, Entry::File("empty.bin", &[])),
            (None, Entry::Dir("deep/inner")),
        ],
    );
    let mut owner = Owner::single(store(), bytes);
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
}

#[test]
fn a_compressed_folder_goes_to_an_engine_before_any_member() {
    let bytes = archive(lzma2(), false);
    let mut owner = Owner::single(store(), bytes);
    owner.whole(4096);
    assert!(has(&owner, &Emit::NeedsEngine(Why::Compressed)));
    assert!(owner.members.is_empty());
}

// A compressed folder beside a stored one is coded: the stored member
// streams, and the coded one waits for the store's run.
#[test]
fn one_compressed_folder_beside_a_stored_one_is_coded_and_the_stored_one_streams() {
    let alpha = payload(5, 2_000);
    let beta = payload(6, 2_000);
    let bytes = write(
        copy(),
        false,
        &[
            (None, Entry::File("alpha.bin", &alpha)),
            (Some(lzma2()), Entry::File("beta.bin", &beta)),
        ],
    );
    let mut owner = Owner::single(store(), bytes);
    owner.whole(4096);
    no_trouble(&owner);
    assert_eq!(owner.member("alpha.bin").bytes, alpha);
    assert!(owner.member("alpha.bin").closed);
    assert!(!owner.member("beta.bin").closed);
    assert!(owner.object.engine().is_some());
}

// A folder that compresses under AES is coded as a plain compressed one
// is: the stored member streams with no password asked, and the coded one
// waits for the store's run, which deciphers it.
#[test]
fn a_compressed_folder_under_aes_beside_a_stored_one_is_coded_and_the_stored_one_streams() {
    let alpha = payload(5, 2_000);
    let beta = payload(6, 2_000);
    let bytes = write(
        copy(),
        false,
        &[
            (None, Entry::File("alpha.bin", &alpha)),
            (Some(aes_lzma2()), Entry::File("beta.bin", &beta)),
        ],
    );
    let mut owner = Owner::single(store(), bytes);
    owner.whole(4096);
    no_trouble(&owner);
    assert!(!has(&owner, &Emit::NeedsPassword), "the store asks nothing");
    assert_eq!(owner.member("alpha.bin").bytes, alpha);
    assert!(owner.member("alpha.bin").closed);
    assert!(!owner.member("beta.bin").closed);
    let engine = owner.object.engine().expect("the coded folder runs");
    assert!(!engine.makes(MemberId(0)));
    assert!(engine.makes(MemberId(1)));
}

// A compression chain under AES: AES first, then LZMA2.
fn aes_lzma2() -> Vec<EncoderConfiguration> {
    let mut sealed = aes();
    sealed.truncate(1);
    sealed.extend(lzma2());
    sealed
}

// Beside a folder stored under AES: the store proves the password on the
// stored member and streams it, and the coded folder waits for the run.
#[test]
fn a_compressed_folder_under_aes_beside_an_aes_stored_one_is_coded() {
    let alpha = payload(5, 2_000);
    let beta = payload(6, 2_000);
    let bytes = write(
        aes(),
        false,
        &[
            (None, Entry::File("alpha.bin", &alpha)),
            (Some(aes_lzma2()), Entry::File("beta.bin", &beta)),
        ],
    );
    let mut owner = Owner::single(store(), bytes);
    owner.whole(4096);
    assert!(has(&owner, &Emit::NeedsPassword));
    owner.offer(PASSWORD);
    owner.close(0);
    no_trouble(&owner);
    assert_eq!(owner.member("alpha.bin").bytes, alpha);
    assert!(owner.member("alpha.bin").closed);
    assert!(!owner.member("beta.bin").closed);
    let engine = owner.object.engine().expect("the coded folder runs");
    assert!(!engine.makes(MemberId(0)));
    assert!(engine.makes(MemberId(1)));
}

// With the end header enciphered too: the store opens it, streams the
// stored member and leaves the coded one to its run.
#[test]
fn a_compressed_folder_under_aes_under_an_encrypted_header_is_coded() {
    let alpha = payload(5, 2_000);
    let beta = payload(6, 2_000);
    let bytes = write(
        copy(),
        true,
        &[
            (None, Entry::File("alpha.bin", &alpha)),
            (Some(aes_lzma2()), Entry::File("beta.bin", &beta)),
        ],
    );
    let mut owner = Owner::single(store(), bytes);
    owner.whole(4096);
    assert!(has(&owner, &Emit::NeedsPassword));
    owner.offer(PASSWORD);
    owner.close(0);
    no_trouble(&owner);
    assert_eq!(owner.member("alpha.bin").bytes, alpha);
    assert!(owner.member("alpha.bin").closed);
    assert!(!owner.member("beta.bin").closed);
    let engine = owner.object.engine().expect("the coded folder runs");
    assert!(engine.makes(MemberId(1)) && !engine.makes(MemberId(0)));
}

// Every folder compressed under AES: nothing streams, and the whole set
// goes to an engine for the password, as before a set could be mixed.
#[test]
fn a_set_compressed_under_aes_alone_goes_to_an_engine_for_its_password() {
    let mut owner = Owner::single(store(), archive(aes_lzma2(), false));
    owner.whole(4096);
    assert!(has(&owner, &Emit::NeedsEngine(Why::Encrypted)));
    assert!(owner.members.is_empty());
}

// A folder stored under AES beside a compressed one: the store deciphers
// and streams the stored member once the password proves, and the coded
// one waits for the store's run.
#[test]
fn an_aes_stored_folder_beside_a_compressed_one_is_deciphered_and_streams() {
    let alpha = payload(5, 2_000);
    let beta = payload(6, 2_000);
    let bytes = write(
        aes(),
        false,
        &[
            (None, Entry::File("alpha.bin", &alpha)),
            (Some(lzma2()), Entry::File("beta.bin", &beta)),
        ],
    );
    let mut owner = Owner::single(store(), bytes);
    owner.whole(4096);
    assert!(has(&owner, &Emit::NeedsPassword));
    owner.offer(PASSWORD);
    owner.close(0);
    no_trouble(&owner);
    assert_eq!(owner.member("alpha.bin").bytes, alpha);
    assert!(owner.member("alpha.bin").closed);
    assert!(!owner.member("beta.bin").closed);
    let engine = owner.object.engine().expect("the coded folder runs");
    assert!(!engine.makes(MemberId(0)));
    assert!(engine.makes(MemberId(1)));
}

#[test]
fn a_tail_that_cannot_be_pulled_forward_goes_to_an_engine() {
    let bytes = archive(copy(), false);
    let mut owner = Owner::single(store(), bytes);
    owner.pull = Pull::Unseekable;
    owner.frames(0, 4096);
    assert!(has(&owner, &Emit::NeedsEngine(Why::TailUnreachable)));
    assert!(owner.members.is_empty());
}

// Every frame, last first.
fn reversed(owner: &mut Owner, frame: u64) {
    let length = owner.volumes[0].1.len() as u64;
    let mut starts: Vec<u64> = (0..length).step_by(frame as usize).collect();
    starts.reverse();
    for start in starts {
        owner.deliver(0, ByteRange::new(start, (start + frame).min(length)));
    }
}

#[test]
fn an_encrypted_folder_streams_out_of_order_once_its_password_proves() {
    let bytes = archive(aes(), false);
    let mut owner = Owner::single(store(), bytes.clone());
    reversed(&mut owner, 1000);
    assert!(has(&owner, &Emit::NeedsPassword));
    assert!(
        owner
            .members
            .values()
            .all(|got| got.bytes.is_empty() || got.length == Some(0))
    );
    owner.offer(PASSWORD);
    owner.close(0);
    no_trouble(&owner);
    streamed(&owner);
    // Re-enciphering the members gives back the bytes as posted.
    assert_eq!(owner.posted(0).as_deref(), Some(bytes.as_slice()));
}

// The arrival that completes the proof opens the folder in the same call:
// the proof's bytes reach the member once, through the cipher once, so the
// member comes out whole and enciphers back to the bytes as posted.
#[test]
fn the_arrival_that_proves_the_password_goes_through_the_cipher_once() {
    let lone = payload(4, 40_000);
    let bytes = write(aes(), false, &[(None, Entry::File("alpha.bin", &lone))]);
    let mut owner = Owner::single(store(), bytes.clone());
    // Bytes come in the order sent, never pulled ahead.
    owner.pull = Pull::Moved(0);
    owner.offer(PASSWORD);
    // The end header first, so the proof is chosen before the folder comes;
    // its last piece lies mid-folder, off the cipher's blocks.
    let tail = end_header(&bytes).start;
    let last = ByteRange::new(tail / 2 + 5, tail / 2 + 1005);
    owner.deliver(0, ByteRange::new(0, 32));
    owner.deliver(0, ByteRange::new(tail, bytes.len() as u64));
    owner.deliver(0, ByteRange::new(32, last.start));
    owner.deliver(0, ByteRange::new(last.end, tail));
    owner.deliver(0, last);
    owner.close(0);
    no_trouble(&owner);
    let got = owner.member("alpha.bin");
    assert!(got.closed);
    assert_eq!(got.bytes, lone);
    assert_eq!(owner.posted(0).as_deref(), Some(bytes.as_slice()));
}

#[test]
fn a_wrong_password_opens_nothing_and_the_right_one_after_it_does() {
    let bytes = archive(aes(), false);
    let mut owner = Owner::single(store(), bytes);
    owner.frames(0, 4096);
    owner.offer("not-the-passphrase");
    assert!(
        owner
            .members
            .values()
            .all(|got| got.coverage.bytes_covered() == 0)
    );
    owner.offer(PASSWORD);
    owner.close(0);
    no_trouble(&owner);
    streamed(&owner);
}

fn asks(owner: &Owner) -> usize {
    owner
        .said
        .iter()
        .filter(|emit| **emit == Emit::NeedsPassword)
        .count()
}

// An offer answers the store's question: a candidate that opens nothing
// leaves it asking for the next one, folders and header alike.
#[test]
fn a_wrong_candidate_leaves_the_store_asking_for_the_next() {
    for encrypt_header in [false, true] {
        let mut owner = Owner::single(store(), archive(aes(), encrypt_header));
        owner.frames(0, 4096);
        assert_eq!(asks(&owner), 1, "header encrypted: {encrypt_header}");
        owner.offer("not-the-passphrase");
        assert_eq!(asks(&owner), 2, "header encrypted: {encrypt_header}");
        owner.offer("not-the-passphrase");
        assert_eq!(asks(&owner), 3, "the same wrong answer, asked again");
        owner.offer(PASSWORD);
        assert_eq!(asks(&owner), 3, "the right one is not asked past");
        owner.close(0);
        no_trouble(&owner);
        streamed(&owner);
    }
}

#[test]
fn an_encrypted_header_asks_and_opens_by_the_second_candidate() {
    let bytes = archive(aes(), true);
    let mut owner = Owner::single(store(), bytes.clone());
    owner.frames(0, 4096);
    assert!(has(&owner, &Emit::NeedsPassword));
    assert!(owner.members.is_empty());
    owner.offer("not-the-passphrase");
    assert!(owner.members.is_empty());
    owner.offer(PASSWORD);
    owner.close(0);
    no_trouble(&owner);
    streamed(&owner);
    assert_eq!(owner.posted(0).as_deref(), Some(bytes.as_slice()));
}

#[test]
fn an_encrypted_header_no_candidate_opens_is_refused_at_quiet() {
    let bytes = archive(aes(), true);
    let mut owner = Owner::single(store(), bytes);
    owner.frames(0, 4096);
    owner.offer("not-the-passphrase");
    owner.close(0);
    // The question is still open: a candidate may yet answer it.
    assert!(!has(&owner, &Emit::Refuse(Why::EncryptedHeader)));
    owner.quiet();
    assert!(has(&owner, &Emit::Refuse(Why::EncryptedHeader)));
    assert!(owner.members.is_empty());
}

// Worked under a stop already set, a store begins no folder key, says
// nothing, and keeps its keys due. Worked again unstopped, it derives the
// same keys and says the same as a twin that was never stopped.
#[test]
fn a_stopped_derivation_keeps_its_keys_due_and_then_derives_as_an_unstopped_one() {
    let bytes = archive(aes(), false);
    let mut stopped = Owner::single(store(), bytes.clone());
    let mut plain = Owner::single(store(), bytes);
    for owner in [&mut stopped, &mut plain] {
        owner.frames(0, 4096);
        owner.object.offer_password(PASSWORD, &mut Vec::new());
        assert!(owner.object.work_due(), "a folder key is due");
    }
    let mut said = Vec::new();
    stopped.object.work_until(&AtomicBool::new(true), &mut said);
    assert!(said.is_empty(), "{said:?}");
    assert!(stopped.object.work_due(), "the keys stay due");
    assert!(stopped.object.derived.is_empty(), "no key was begun");
    stopped
        .object
        .work_until(&AtomicBool::new(false), &mut said);
    let mut unstopped = Vec::new();
    plain.object.work(&mut unstopped);
    assert!(!said.is_empty());
    assert!(said == unstopped, "{said:?} {unstopped:?}");
    assert!(!stopped.object.work_due());
    assert!(!stopped.object.derived.is_empty());
    assert!(stopped.object.derived == plain.object.derived);
}

// An encrypted header read on bytes that came whole but are not the posted
// ones, its end header untouched, does not open under the right password.
// That rules the password wrong for those bytes only: another store sharing
// the key cache reads the same container as posted and opens it under the
// same password.
#[test]
fn an_encrypted_header_read_on_other_bytes_condemns_the_password_for_those_bytes_only() {
    let keys = Arc::new(Keys::new(16));
    let bytes = archive(aes(), true);
    let end = end_header(&bytes);
    let mut other = bytes.clone();
    for byte in &mut other[end.start as usize - 16..end.start as usize] {
        *byte ^= 0x5a;
    }
    let mut first = Owner::single(SevenZipStore::with_keys(keys.clone()), other);
    first.frames(0, 4096);
    first.offer(PASSWORD);
    first.close(0);
    assert!(first.members.is_empty());
    let mut second = Owner::single(SevenZipStore::with_keys(keys), bytes);
    second.frames(0, 4096);
    second.offer(PASSWORD);
    second.close(0);
    no_trouble(&second);
    streamed(&second);
}

// The end header: the last bytes of a container with nothing after it.
fn end_header(bytes: &[u8]) -> ByteRange {
    let offset = u64::from_le_bytes(*bytes[12..20].as_array().unwrap());
    let length = u64::from_le_bytes(*bytes[20..28].as_array().unwrap());
    ByteRange::at(32 + offset, length)
}

// A signature header alone, declaring an end header right after it.
fn signature_only(end_header_length: u64) -> Vec<u8> {
    let mut tail = Vec::new();
    tail.extend_from_slice(&0u64.to_le_bytes());
    tail.extend_from_slice(&end_header_length.to_le_bytes());
    tail.extend_from_slice(&0u32.to_le_bytes());
    let mut bytes = super::header::MAGIC.to_vec();
    bytes.extend_from_slice(&[0, 4]);
    bytes.extend_from_slice(&crate::grid::crc32(&tail).to_le_bytes());
    bytes.extend_from_slice(&tail);
    bytes
}

#[test]
fn an_end_header_declared_past_any_byte_holds_nothing_until_bytes_arrive() {
    let bytes = signature_only(1 << 62);
    let mut lone = store();
    let mut out = Vec::new();
    lone.deliver(
        weaver_graph::Delivery {
            volume: VolumeIndex(0),
            offset: 0,
            bytes: &weaver_graph::Evidenced::from(bytes.to_vec()),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut out,
    );
    assert_eq!(lone.kept.from(32), &[] as &[u8]);
    // The end header never comes, so the store names no member and says
    // nothing of the format: what it named is unmapped on quiet.
    let mut owner = Owner::single(store(), bytes);
    owner.whole(4096);
    owner.quiet();
    assert!(owner.members.is_empty(), "{:?}", owner.members);
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::NeedsEngine(_) | Emit::Damaged { .. })),
        "{:?}",
        owner.said
    );
}

// A container whose signature header states its end header at `offset`
// and `length`, with the signature's own checksum written again over them.
fn restated(bytes: &[u8], offset: u64, length: u64) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    bytes[12..20].copy_from_slice(&offset.to_le_bytes());
    bytes[20..28].copy_from_slice(&length.to_le_bytes());
    let crc = crate::grid::crc32(&bytes[12..32]);
    bytes[8..12].copy_from_slice(&crc.to_le_bytes());
    bytes
}

// A container whose bytes run out before the end header its signature
// states: what the store held of it, what it last asked for, and what it
// said once nothing more came.
fn short_of_its_end_header(bytes: Vec<u8>) -> (usize, usize, Vec<weaver_graph::Seek>, Owner) {
    let mut owner = Owner::single(store(), bytes);
    owner.whole(4096);
    owner.quiet();
    let (held, allocated) = owner.object.kept.held();
    let seeks = owner.seeks.clone();
    (held, allocated, seeks, owner)
}

// The end of a container cut one byte short of its end header, as a
// truncated post ends: no member, nothing refused or handed on.
fn ends_as_truncated(owner: &Owner, truncated: &Owner) {
    assert!(owner.members.is_empty(), "{:?}", owner.members);
    assert_eq!(owner.said, truncated.said);
    assert!(
        !owner.said.iter().any(|emit| matches!(
            emit,
            Emit::NeedsEngine(_) | Emit::Refuse(_) | Emit::Damaged { .. }
        )),
        "{:?}",
        owner.said
    );
}

// An end header stated at 2^63 bytes holds only the bytes posted: the store
// keeps what arrives in the stated range and asks for nothing past the
// file, and the container ends as one cut short of its end header does.
#[test]
fn an_end_header_stated_at_two_to_the_sixty_third_holds_only_the_bytes_posted() {
    let posted = archive(copy(), false);
    let length = posted.len();
    let (_, _, _, truncated) = short_of_its_end_header(posted[..length - 1].to_vec());
    let forged = restated(&posted, 0, 1 << 63);
    assert!(matches!(
        super::header::signature(&forged),
        super::header::Signature::Start(_)
    ));
    let (held, allocated, seeks, owner) = short_of_its_end_header(forged);
    assert!(held <= length, "{held} of {length}");
    assert!(allocated <= 2 * held, "{allocated} for {held}");
    assert!(!seeks.is_empty());
    assert!(
        seeks.iter().all(|seek| seek.range.end <= length as u64),
        "{seeks:?}"
    );
    ends_as_truncated(&owner, &truncated);
}

// An end header stated one byte past the end of the file never completes:
// the store holds no more than the bytes posted, asks for nothing past
// them, and ends as the container cut one byte short does.
#[test]
fn an_end_header_stated_one_byte_past_the_file_ends_as_a_truncated_container() {
    let posted = archive(copy(), false);
    let length = posted.len();
    let end = end_header(&posted);
    let (_, _, _, truncated) = short_of_its_end_header(posted[..length - 1].to_vec());
    let forged = restated(&posted, end.start - 32, end.len() + 1);
    let (held, allocated, seeks, owner) = short_of_its_end_header(forged);
    assert!(
        held <= 32 + length - end.start as usize,
        "{held} of {length}"
    );
    assert!(allocated <= 2 * held, "{allocated} for {held}");
    assert!(
        seeks.iter().all(|seek| seek.range.end <= length as u64),
        "{seeks:?}"
    );
    ends_as_truncated(&owner, &truncated);
}

// Before the file's length is known nothing is asked for, and a stated end
// header of 2^63 bytes holds only the bytes that arrived in it.
#[test]
fn an_end_header_stated_at_two_to_the_sixty_third_before_any_length_holds_what_arrived() {
    let posted = archive(copy(), false);
    let forged = restated(&posted, 0, 1 << 63);
    let mut lone = store();
    let mut out = Vec::new();
    let mut delivered = 0;
    for start in (0..forged.len()).step_by(4096) {
        let end = (start + 4096).min(forged.len());
        lone.deliver(
            weaver_graph::Delivery {
                volume: VolumeIndex(0),
                offset: start as u64,
                bytes: &weaver_graph::Evidenced::from(forged[start..end].to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            &mut out,
        );
        delivered += end - start;
        let (held, allocated) = lone.kept.held();
        assert!(held <= delivered, "{held} of {delivered}");
        assert!(allocated <= 2 * held, "{allocated} for {held}");
        let mut seeks = Vec::new();
        lone.wants(&mut seeks);
        assert!(seeks.is_empty(), "{seeks:?}");
    }
    assert!(
        !out.iter()
            .any(|emit| matches!(emit, Emit::Member { .. } | Emit::NeedsEngine(_))),
        "{out:?}"
    );
}

// An honest container with thousands of members opens to the entries its
// end header lists, and the store keeps no more than the header's bytes.
#[test]
fn a_container_with_thousands_of_members_opens_to_every_entry() {
    let payloads: Vec<(String, Vec<u8>)> = (0..6_000u32)
        .map(|index| {
            (
                format!("season-{:02}/episode-{index:05}.bin", index % 40),
                payload(u64::from(index), 16 + index as usize % 48),
            )
        })
        .collect();
    let entries: Vec<_> = payloads
        .iter()
        .map(|(name, bytes)| (None, Entry::File(name, bytes)))
        .collect();
    let bytes = write(copy(), false, &entries);
    let listed: Vec<String> =
        sevenz_turbo::Archive::read(&mut Cursor::new(&bytes), &Password::empty())
            .unwrap()
            .files
            .iter()
            .map(|entry| entry.name().to_owned())
            .collect();
    assert_eq!(listed.len(), payloads.len());
    let end = end_header(&bytes);
    // The writer packs a header this size, as 7z writers do: the end header
    // only says where the packed one lies.
    assert_eq!(bytes[end.start as usize], 0x17);
    let mut owner = Owner::single(store(), bytes.clone());
    owner.whole(4096);
    no_trouble(&owner);
    let names: Vec<String> = owner.members.values().map(|got| got.name.clone()).collect();
    assert_eq!(names, listed);
    for (name, payload) in &payloads {
        let got = owner.member(name);
        assert!(got.closed, "{name}");
        assert_eq!(&got.bytes, payload, "{name}");
    }
    let content: usize = payloads.iter().map(|(_, bytes)| bytes.len()).sum();
    let (held, allocated) = owner.object.kept.held();
    assert!(held <= bytes.len() - content, "{held} of {}", bytes.len());
    assert!(held as u64 >= end.len());
    assert!(allocated <= 2 * held, "{allocated} for {held}");
}

// A 7z of a major version this store cannot read is refused for that, not
// handed to an engine as bytes no format names: it stays the container it
// is.
#[test]
fn a_major_version_the_store_cannot_read_is_refused_unsupported() {
    let mut bytes = archive(copy(), false);
    bytes[6] = 1;
    let mut owner = Owner::single(store(), bytes);
    owner.whole(4096);
    assert!(has(&owner, &Emit::Refuse(Why::Unsupported)));
    assert!(!has(&owner, &Emit::NeedsEngine(Why::Unsupported)));
}

#[test]
fn a_damaged_end_header_is_said_and_a_repair_gives_the_map() {
    let bytes = archive(copy(), false);
    let end = end_header(&bytes);
    let mut bad = bytes.clone();
    bad[end.start as usize + 1] ^= 0x5a;
    let mut owner = Owner::single(store(), bytes.clone());
    // A seek brings nothing new: only the repair does.
    owner.pull = Pull::Moved(0);
    owner.deliver_as(
        0,
        ByteRange::new(0, bytes.len() as u64),
        Provenance::Damaged,
        Some(&bad),
    );
    assert!(has(
        &owner,
        &Emit::Damaged {
            volume: VolumeIndex(0),
            range: end
        }
    ));
    assert!(owner.members.is_empty());
    owner.deliver_as(0, end, Provenance::Repaired, None);
    owner.close(0);
    // The damaged delivery carried every member's bytes, held until the
    // repaired header placed them; their checksums pass.
    let files = files();
    assert_eq!(owner.members.len(), files.len());
    for (name, bytes) in &files {
        let got = owner.member(name);
        assert!(got.closed);
        assert_eq!(&got.bytes, bytes);
    }
}

#[test]
fn a_damaged_member_byte_is_said_at_its_volume_range() {
    let bytes = archive(copy(), false);
    let mut bad = bytes.clone();
    // The first file's bytes start right after the signature header.
    bad[32 + 100] ^= 0x01;
    let mut owner = Owner::single(store(), bytes.clone());
    owner.deliver_as(
        0,
        ByteRange::new(0, bytes.len() as u64),
        Provenance::Fresh,
        Some(&bad),
    );
    owner.close(0);
    assert!(owner.said.iter().any(|emit| matches!(
        emit,
        Emit::Damaged { volume: VolumeIndex(0), range } if range.contains(132)
    )));
}

// As many one-byte files as the job's pending run budget before a last
// one: a byte of the last file wrong, delivered in order, is still said as
// damage at its volume range.
#[test]
fn a_member_past_the_job_run_budget_still_says_its_damage() {
    const MEMBERS: usize = 16_384;
    let names: Vec<String> = (0..MEMBERS).map(|at| format!("m{at:05}.bin")).collect();
    let small: Vec<[u8; 1]> = (0..MEMBERS).map(|at| [at as u8]).collect();
    let last = payload(12, 4096);
    let mut entries: Vec<_> = names
        .iter()
        .zip(&small)
        .map(|(name, bytes)| (None, Entry::File(name, bytes)))
        .collect();
    entries.push((None, Entry::File("last.bin", &last)));
    let bytes = write(copy(), false, &entries);
    // The files' bytes lie in order right after the signature header.
    let flipped = 32 + MEMBERS + 100;
    assert_eq!(bytes[flipped], last[100]);
    let mut bad = bytes.clone();
    bad[flipped] ^= 0x01;
    let mut owner = Owner::single(store(), bytes.clone());
    let length = bytes.len() as u64;
    let mut start = 0;
    while start < length {
        let end = (start + 4096).min(length);
        owner.deliver_as(
            0,
            ByteRange::new(start, end),
            Provenance::Fresh,
            Some(&bad[start as usize..end as usize]),
        );
        start = end;
    }
    owner.close(0);
    assert!(owner.said.iter().any(|emit| matches!(
        emit,
        Emit::Damaged { volume: VolumeIndex(0), range } if range.contains(flipped as u64)
    )));
}

// One stored member of more than twice the file run budget, a byte of it
// wrong: in order, its fold rules it damaged; delivered every other byte
// first, its fold goes over the budget and is dropped, so the member closes
// with no ruling of its own.
fn over_budget_member() -> (Vec<u8>, Vec<u8>, u64) {
    let file = payload(61, 2 * crate::grid::MAX_PENDING_RUNS_PER_FILE + 16);
    let bytes = write(copy(), false, &[(None, Entry::File("large.bin", &file))]);
    // The member's bytes lie right after the signature header.
    let flipped = 32 + 100;
    assert_eq!(bytes[flipped], file[100]);
    let mut bad = bytes.clone();
    bad[flipped] ^= 0x01;
    (bytes, bad, file.len() as u64)
}

fn damage(owner: &Owner) -> Vec<Emit> {
    owner
        .said
        .iter()
        .filter(|emit| matches!(emit, Emit::Damaged { .. }))
        .cloned()
        .collect()
}

// The volume's signature header and end header, then the member's bytes in
// `order`, one delivery per range, each with the bytes `posted` holds.
fn scattered(owner: &mut Owner, posted: &[u8], body: ByteRange, order: &[ByteRange]) {
    owner.pull = Pull::Moved(0);
    let length = posted.len() as u64;
    for range in [
        ByteRange::new(0, body.start),
        ByteRange::new(body.end, length),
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
    let (_, bad, length) = over_budget_member();
    let body = ByteRange::at(32, length);
    let mut folded = Owner::single(store(), bad.clone());
    scattered(&mut folded, &bad, body, &[body]);
    let said = damage(&folded);
    assert!(!said.is_empty(), "the fold rules the member damaged");

    let mut owner = Owner::single(store(), bad.clone());
    scattered(&mut owner, &bad, body, &every_other(body, 1));
    let member = member_id(&owner, "large.bin");
    assert!(owner.member("large.bin").closed);
    assert!(owner.object.grid.dropped(member, WHOLE));
    assert_eq!(
        owner
            .object
            .grid
            .fold(member, WHOLE, 0, ByteRange::new(0, length)),
        None
    );
    assert_eq!(damage(&owner), Vec::new(), "nothing ruled the member");

    owner.refuted(member);
    assert_eq!(damage(&owner), said, "said as its fold says it");
    let before = owner.said.len();
    owner.refuted(member);
    assert_eq!(owner.said.len(), before, "said once");
    assert_eq!(condemned(&owner), 0);
}

// A member whose fold ruled has nothing more to say when the namespace's
// check of its file fails or passes: damaged, it stays as its fold said it;
// whole, nothing is said.
#[test]
fn a_member_refuted_with_its_fold_in_hand_changes_nothing() {
    let (bytes, bad, length) = over_budget_member();
    let body = ByteRange::at(32, length);
    for posted in [bad, bytes] {
        let mut owner = Owner::single(store(), posted.clone());
        scattered(&mut owner, &posted, body, &[body]);
        let member = member_id(&owner, "large.bin");
        assert!(
            owner
                .object
                .grid
                .fold(member, WHOLE, 0, ByteRange::new(0, length))
                .is_some()
        );
        let said = owner.said.clone();
        owner.refuted(member);
        assert_eq!(owner.said, said);
    }
}

// An enciphered member too large to prove its candidate by, delivered so its
// fold goes over the budget: closed under a wrong first candidate with no
// ruling of its own, the namespace's failed check condemns the candidate,
// the folder comes again, and the next candidate opens the member clean.
#[test]
fn a_member_refuted_with_its_fold_dropped_condemns_a_key_on_trial() {
    let (bytes, file) = unprovable();
    let length = file.len() as u64;
    let mut owner = Owner::single(store(), bytes.clone());
    owner.offer("not-the-passphrase");
    owner.offer(PASSWORD);
    owner.pull = Pull::Moved(0);
    let tail = end_header(&bytes);
    owner.deliver(0, ByteRange::new(0, 32));
    owner.deliver(0, ByteRange::new(tail.start, bytes.len() as u64));
    let pack = owner.object.map.as_ref().expect("the map").folders[0].pack;
    // Two cipher blocks of every three first: each lets out one block of
    // plaintext alone, too many runs for the fold to keep.
    let block = crate::crypt::BLOCK;
    let runs = crate::grid::MAX_PENDING_RUNS_PER_FILE as u64 + 64;
    let scattered = ByteRange::new(pack.start, pack.start + runs * 3 * block);
    let mut order = Vec::new();
    for at in (scattered.start..scattered.end).step_by(3 * block as usize) {
        order.push(ByteRange::at(at, 2 * block));
    }
    for at in (scattered.start..scattered.end).step_by(3 * block as usize) {
        order.push(ByteRange::at(at + 2 * block, block));
    }
    for start in (scattered.end..tail.start).step_by(256 << 10) {
        order.push(ByteRange::new(start, (start + (256 << 10)).min(tail.start)));
    }
    for range in order {
        owner.deliver(0, range);
    }
    let member = member_id(&owner, "large.bin");
    let got = owner.member("large.bin");
    assert!(got.closed);
    assert_ne!(got.bytes, file, "opened under the wrong candidate");
    assert!(owner.object.grid.dropped(member, WHOLE));
    assert_eq!(condemned(&owner), 0, "nothing ruled the member");

    owner.refuted(member);
    no_trouble(&owner);
    assert_eq!(condemned(&owner), 1);
    let got = owner.member("large.bin");
    assert!(got.closed);
    assert_eq!(got.bytes, file);
    assert!(got.coverage.verified(ByteRange::new(0, length)));
    assert!(
        owner
            .object
            .grid
            .fold(member, WHOLE, 0, ByteRange::new(0, length))
            .is_some()
    );
    // The right candidate's fold rules now: a second word changes nothing.
    let said = owner.said.len();
    owner.refuted(member);
    assert_eq!(owner.said.len(), said);
}

#[test]
fn recovery_data_after_the_container_is_said() {
    let mut bytes = archive(copy(), false);
    let total = bytes.len() as u64;
    bytes.extend_from_slice(b"PAR3\0PKT");
    bytes.extend_from_slice(&payload(7, 200));
    let length = bytes.len() as u64;
    let mut owner = Owner::single(store(), bytes);
    owner.whole(4096);
    assert!(has(
        &owner,
        &Emit::RecoveryAt {
            volume: VolumeIndex(0),
            range: ByteRange::new(total, length),
            kind: RecoveryKind::Par3,
            handed: weaver_graph::Handed::default(),
        }
    ));
    no_trouble(&owner);
    streamed(&owner);
}

#[test]
fn the_key_cache_derives_each_tuple_once_across_objects() {
    let keys = Arc::new(Keys::new(16));
    let bytes = archive(aes(), false);
    let mut first = Owner::single(SevenZipStore::with_keys(keys.clone()), bytes.clone());
    first.frames(0, 4096);
    first.offer("not-the-passphrase");
    first.offer(PASSWORD);
    first.close(0);
    streamed(&first);
    let derived = keys.derivations();
    // One wrong derivation and one right at least; one per tuple.
    assert!(derived >= 2);
    let mut second = Owner::single(SevenZipStore::with_keys(keys.clone()), bytes);
    second.frames(0, 4096);
    second.offer("not-the-passphrase");
    second.offer(PASSWORD);
    second.close(0);
    streamed(&second);
    assert_eq!(keys.derivations(), derived);
}

// A folder key is derived away from the loop: the offer that names the
// password derives nothing and says nothing of the files, the store holds
// the derivation as work, and the folders open once it comes back.
#[test]
fn a_folder_key_is_derived_on_the_loan_not_in_the_offer() {
    let keys = Arc::new(Keys::new(16));
    let mut owner = Owner::single(
        SevenZipStore::with_keys(keys.clone()),
        archive(aes(), false),
    );
    owner.frames(0, 4096);
    assert!(!owner.object.work_due());
    let mut out = Vec::new();
    owner.object.offer_password(PASSWORD, &mut out);
    assert_eq!(keys.derivations(), 0);
    assert!(owner.object.work_due());
    assert!(
        !out.iter().any(|emit| matches!(emit, Emit::Bytes { .. })),
        "{out:?}"
    );
    owner.settle();
    owner.close(0);
    no_trouble(&owner);
    streamed(&owner);
    assert!(keys.derivations() > 0);
    assert!(!owner.object.work_due());
}

// A stretch of cipher posted wrong, its articles said damaged or not
// noticed at all, then its repair: every member comes out whole and marked
// nowhere damaged, and the container reads back as posted, whether the
// password came before the bytes or after them. A repair that changes a
// block whose cipher was let go deciphers it from its plaintext enciphered
// again, and a block that changes re-chains the one after it. The second set
// is the pipeline row's shape: two small members, 64-byte articles that are
// also the PAR2 slices.
#[test]
fn a_repaired_cipher_stretch_gives_the_members_whole() {
    let small = vec![
        ("ember.bin", payload(41, 5 * 64 + 11)),
        ("quill.bin", payload(42, 3 * 64 - 3)),
    ];
    let small_entries: Vec<_> = small
        .iter()
        .map(|(name, bytes)| (None, Entry::File(name, bytes)))
        .collect();
    let (large, smaller) = (archive(aes(), false), write(aes(), false, &small_entries));
    // Each set's articles, and the stretches posted wrong in them.
    let mut cases = Vec::new();
    for article in [384u64, 700, 1000, 4096] {
        for ordinal in [1, 2] {
            let stretch = ByteRange::new(ordinal * article, (ordinal + 1) * article);
            cases.push((&large, files(), article, stretch));
        }
    }
    for stretch in [ByteRange::new(1032, 1732), ByteRange::new(10_022, 10_132)] {
        cases.push((&large, files(), 700, stretch));
    }
    for ordinal in [1, 2] {
        cases.push((
            &smaller,
            small.clone(),
            64,
            ByteRange::new(ordinal * 64, (ordinal + 1) * 64),
        ));
    }
    let mut failed = Vec::new();
    for (bytes, members, article, stretch) in cases {
        let length = bytes.len() as u64;
        let stretch = ByteRange::new(stretch.start, stretch.end.min(length));
        let mut wrong = bytes.clone();
        let ends = [
            stretch.start,
            stretch.end.saturating_sub(8).max(stretch.start),
        ];
        for at in ends
            .into_iter()
            .flat_map(|at| at..(at + 8).min(stretch.end))
        {
            wrong[at as usize] ^= 0x5a;
        }
        let articles: Vec<ByteRange> = (0..length)
            .step_by(article as usize)
            .map(|start| ByteRange::new(start, (start + article).min(length)))
            .collect();
        let hit: Vec<ByteRange> = articles
            .iter()
            .copied()
            .filter(|range| {
                range
                    .intersect(stretch)
                    .is_some_and(|part| !part.is_empty())
            })
            .collect();
        let repair = ByteRange::new(hit[0].start, hit[hit.len() - 1].end);
        for said in [Provenance::Damaged, Provenance::Fresh] {
            for early in [true, false] {
                let mut owner = Owner::single(store(), bytes.clone());
                if early {
                    owner.offer(PASSWORD);
                }
                for range in &articles {
                    let posted = &wrong[range.start as usize..range.end as usize];
                    match hit.contains(range) {
                        true => owner.deliver_as(0, *range, said, Some(posted)),
                        false => owner.deliver(0, *range),
                    }
                }
                if !early {
                    owner.offer(PASSWORD);
                }
                owner.deliver_as(0, repair, Provenance::Repaired, None);
                owner.close(0);
                let whole = owner.members.len() == members.len()
                    && members.iter().all(|(name, bytes)| {
                        let got = owner.member(name);
                        let range = ByteRange::new(0, bytes.len() as u64);
                        got.bytes == *bytes
                            && got.closed
                            && got
                                .coverage
                                .overlapping(range)
                                .all(|run| run.provenance != Provenance::Damaged)
                    });
                if !whole || owner.posted(0).as_deref() != Some(bytes.as_slice()) {
                    failed.push((members.len(), article, stretch, said, early, whole));
                }
            }
        }
    }
    assert!(failed.is_empty(), "{failed:?}");
}

// Verified bytes of the file that proves the password, posted wrong, rule
// the right password wrong for those bytes only: their repair proves it
// again, and every member comes out whole.
#[test]
fn a_password_ruled_wrong_on_its_proof_bytes_proves_again_on_their_repair() {
    let small = [
        ("ember.bin", payload(41, 5 * 64 + 11)),
        ("quill.bin", payload(42, 3 * 64 - 3)),
    ];
    let entries: Vec<_> = small
        .iter()
        .map(|(name, bytes)| (None, Entry::File(name, bytes)))
        .collect();
    let bytes = write(aes(), false, &entries);
    let length = bytes.len() as u64;
    let mut mapped = Owner::single(store(), bytes.clone());
    mapped.frames(0, 4096);
    let proof = mapped
        .object
        .proof
        .expect("a file proves the password")
        .range;
    let mut wrong = bytes.clone();
    wrong[proof.start as usize + 20] ^= 0x5a;
    let mut owner = Owner::single(store(), bytes.clone());
    owner.offer(PASSWORD);
    owner.deliver_as(
        0,
        ByteRange::new(0, length),
        Provenance::Fresh,
        Some(&wrong),
    );
    assert!(owner.members.values().all(|got| got.bytes.is_empty()));
    owner.deliver_as(0, proof, Provenance::Repaired, None);
    owner.close(0);
    for (name, bytes) in &small {
        let got = owner.member(name);
        assert!(got.closed, "{name}");
        assert_eq!(&got.bytes, bytes, "{name}");
    }
    assert_eq!(owner.posted(0).as_deref(), Some(bytes.as_slice()));
}

// One file past the largest a password is proved against: the store has
// nothing to prove a candidate by, so the first one left opens on trial.
fn unprovable() -> (Vec<u8>, Vec<u8>) {
    let file = payload(51, (super::open::PROOF_CAP + 1) as usize);
    let bytes = write(aes(), false, &[(None, Entry::File("large.bin", &file))]);
    (bytes, file)
}

fn condemned(owner: &Owner) -> usize {
    owner
        .said
        .iter()
        .filter(|emit| matches!(emit, Emit::Again { .. }))
        .count()
}

// Verified bytes that fail their checksum under a candidate nothing proved
// condemn it: its folder's bytes come again and open under the next one.
#[test]
fn a_wrong_unproven_candidate_on_verified_bytes_gives_way_to_the_next() {
    let (bytes, file) = unprovable();
    let mut owner = Owner::single(store(), bytes.clone());
    owner.offer("not-the-passphrase");
    owner.offer(PASSWORD);
    owner.frames(0, 256 << 10);
    owner.close(0);
    no_trouble(&owner);
    assert_eq!(condemned(&owner), 1);
    let got = owner.member("large.bin");
    assert!(got.closed);
    assert_eq!(got.bytes, file);
    assert!(got.coverage.verified(ByteRange::new(0, file.len() as u64)));
    assert_eq!(owner.posted(0).as_deref(), Some(bytes.as_slice()));
}

// The same failure on bytes not verified is damage: nothing is condemned
// until a repair verifies them, and then the next candidate opens them.
#[test]
fn a_wrong_unproven_candidate_on_unverified_bytes_is_damage_until_repaired() {
    let (bytes, file) = unprovable();
    let length = bytes.len() as u64;
    let mut owner = Owner::single(store(), bytes.clone());
    owner.offer("not-the-passphrase");
    owner.offer(PASSWORD);
    let frame = 256 << 10;
    for start in (0..length).step_by(frame) {
        let range = ByteRange::new(start, (start + frame as u64).min(length));
        owner.deliver_as(0, range, Provenance::Damaged, None);
    }
    assert!(
        owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::Damaged { .. }))
    );
    assert_eq!(condemned(&owner), 0);
    owner.deliver_as(0, ByteRange::new(0, length), Provenance::Repaired, None);
    owner.close(0);
    assert_eq!(condemned(&owner), 1);
    let got = owner.member("large.bin");
    assert!(got.closed);
    assert_eq!(got.bytes, file);
    assert!(got.coverage.verified(ByteRange::new(0, file.len() as u64)));
}

// Every candidate condemned leaves the store asking, and quiet refuses it
// as one that needs a password.
#[test]
fn every_unproven_candidate_wrong_needs_a_password() {
    let (bytes, _) = unprovable();
    let mut owner = Owner::single(store(), bytes);
    owner.offer("not-the-passphrase");
    owner.offer("nor-this-one");
    owner.frames(0, 256 << 10);
    owner.close(0);
    assert_eq!(condemned(&owner), 2);
    assert!(has(&owner, &Emit::NeedsPassword));
    owner.quiet();
    assert!(has(&owner, &Emit::Refuse(Why::EncryptedHeader)));
}

// A wrong candidate condemned over a folder two cipher strides long: the
// folder, asked for again whole, is read back as the tree reads it, a piece
// at a time, and no piece reads more than a piece of plaintext at once,
// gives back more than a piece, or enciphers more than the stride behind it
// and itself, however long the folder. The right candidate then opens the
// same bytes.
#[test]
fn a_condemned_folder_is_read_back_a_bounded_piece_at_a_time() {
    use crate::crypt::{BLOCK, STRIDE};
    use weaver_graph::AGAIN_PIECE;

    let file = payload(52, 2 * STRIDE as usize + 12_345);
    let bytes = write(aes(), false, &[(None, Entry::File("large.bin", &file))]);
    let mut owner = Owner::single(store(), bytes.clone());
    owner.offer("not-the-passphrase");
    owner.offer(PASSWORD);
    owner.frames(0, 256 << 10);
    owner.close(0);
    no_trouble(&owner);
    let again: Vec<ByteRange> = owner
        .said
        .iter()
        .filter_map(|emit| match emit {
            Emit::Again { range, .. } => Some(*range),
            _ => None,
        })
        .collect();
    assert_eq!(again.len(), 1, "one folder, once");
    assert!(again[0].len() > file.len() as u64, "the whole folder");
    assert!(
        owner.again_pieces as u64 > 2 * STRIDE / AGAIN_PIECE,
        "{} pieces",
        owner.again_pieces
    );
    assert!(owner.again_read_most > 0, "read back");
    assert!(
        owner.again_read_most <= AGAIN_PIECE,
        "one read of {}",
        owner.again_read_most
    );
    assert!(
        owner.again_piece_most <= AGAIN_PIECE,
        "one piece of {}",
        owner.again_piece_most
    );
    assert!(
        owner.again_sealed_most > AGAIN_PIECE,
        "a seed lies behind a piece"
    );
    assert!(
        owner.again_sealed_most <= STRIDE + AGAIN_PIECE + 2 * BLOCK,
        "one piece enciphered {}",
        owner.again_sealed_most
    );
    let got = owner.member("large.bin");
    assert!(got.closed);
    assert!(got.bytes == file, "byte-identical");
    assert!(got.coverage.verified(ByteRange::new(0, file.len() as u64)));
    assert_eq!(owner.held(), 0);
    assert!(owner.posted(0).as_deref() == Some(bytes.as_slice()));
}

fn member_id(owner: &Owner, name: &str) -> MemberId {
    owner
        .members
        .iter()
        .find(|(_, got)| got.name == name)
        .map(|(id, _)| MemberId(*id))
        .unwrap()
}

// An article of `alpha.bin` starting inside a cipher block, `seam`, and
// ending inside another comes again, as a restart's lost article does: the
// store forgets what it said of it, the articles either side stay where they
// are and do not come again, and the article comes again whole. The member
// comes out whole again, and enciphers back to the bytes as posted.
fn unsaid_from_inside_a_block(methods: Vec<EncoderConfiguration>, password: Option<&str>) {
    let bytes = archive(methods, false);
    let length = bytes.len() as u64;
    let mut owner = Owner::single(store(), bytes.clone());
    if let Some(password) = password {
        owner.offer(password);
    }
    // 32 for the signature header, then 5005 bytes into `alpha.bin`, 13
    // into its cipher block.
    let seam = 32 + 5005;
    let lost = ByteRange::new(seam, seam + 1000);
    for range in [
        ByteRange::new(0, seam),
        lost,
        ByteRange::new(lost.end, length),
    ] {
        owner.deliver(0, range);
    }
    owner.close(0);
    no_trouble(&owner);
    streamed(&owner);
    owner.uncover(0, lost);
    assert!(!owner.member("alpha.bin").closed);
    owner.deliver(0, lost);
    no_trouble(&owner);
    streamed(&owner);
    assert_eq!(owner.posted(0).as_deref(), Some(bytes.as_slice()));
}

#[test]
fn a_stored_member_unsaid_from_inside_it_comes_out_again_whole() {
    unsaid_from_inside_a_block(copy(), None);
}

#[test]
fn an_enciphered_member_unsaid_from_inside_a_cipher_block_comes_out_again_whole() {
    unsaid_from_inside_a_block(aes(), Some(PASSWORD));
}

// A stored member's bytes are raw runs of the container, so a seek before the
// end header is read is not located yet, the same seek after it lies where
// the map puts it, and only a range the map rules out is never located.
#[test]
fn a_seek_before_the_end_header_is_read_is_located_once_it_is() {
    let bytes = archive(copy(), false);
    let mut owner = Owner::single(store(), bytes.clone());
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

// A compressed folder sends the whole container to an engine, whose members
// are decoded and never lie in the volumes.
#[test]
fn a_seek_under_a_compressed_folder_is_unseekable() {
    let mut owner = Owner::single(store(), archive(lzma2(), false));
    owner.whole(4096);
    assert!(has(&owner, &Emit::NeedsEngine(Why::Compressed)));
    let engine = crate::sevenz_engine::SevenZipEngine::new();
    let mut extents = Vec::new();
    assert_eq!(
        engine.extent(MemberId(0), ByteRange::new(0, 100), &mut extents),
        Located::Never
    );
    assert!(extents.is_empty());
}

#[test]
fn an_oversize_header_refuses_the_job_without_asking_for_a_key() {
    for encrypted in [false, true] {
        let bytes = archive(if encrypted { aes() } else { copy() }, encrypted);
        let limited = store().within(weaver_graph::Budget {
            memory_bytes: Some(1),
            threads: 1,
            ..Default::default()
        });
        let mut owner = Owner::single(limited, bytes);
        owner.frames(0, 4096);
        owner.close(0);
        assert_eq!(asks(&owner), 0);
        assert!(
            owner.said.iter().any(|said| matches!(
                said,
                Emit::Refuse(Why::TooLarge {
                    allowed: Some(1),
                    ..
                })
            )),
            "{:?}",
            owner.said
        );
    }
}

// A 7z decode holds to the memory it was granted, and to the decoder's own
// limits only when it was granted none.
#[test]
fn a_decode_holds_to_the_memory_it_was_granted() {
    let granted = super::limits(&weaver_graph::Budget {
        memory_bytes: Some(64 << 20),
        threads: 1,
        ..Default::default()
    });
    assert_eq!(granted.memory_limit_bytes, 64 << 20);
    let own = sevenz_turbo::ArchiveLimits::default();
    let none = super::limits(&weaver_graph::Budget::default());
    assert_eq!(none.memory_limit_bytes, own.memory_limit_bytes);
    assert_eq!(
        granted.max_header_unpacked_bytes,
        own.max_header_unpacked_bytes
    );
}

type Files = Vec<(&'static str, Vec<u8>)>;

// The same payload under two directories: the second moves the boundary
// between the first two files.
fn moved_boundary() -> (Vec<u8>, Vec<u8>, Files) {
    let bytes = payload(1, 15_303);
    let layout = |cut: usize| {
        vec![
            ("alpha.bin", bytes[..cut].to_vec()),
            ("beta.bin", bytes[cut..10_000].to_vec()),
            ("gamma.bin", bytes[10_000..].to_vec()),
        ]
    };
    let write_layout = |files: &[(&'static str, Vec<u8>)]| {
        let entries: Vec<_> = files
            .iter()
            .map(|(name, bytes)| (None, Entry::File(name, bytes)))
            .collect();
        write(copy(), false, &entries)
    };
    let (before, after) = (layout(5_000), layout(4_000));
    (write_layout(&before), write_layout(&after), after)
}

// A header repaired into another directory over bytes the store already
// routed: the store moves them to the members the new map gives, from the
// bytes it routed, and asks for nothing twice.
#[test]
fn a_repaired_7z_header_remaps_routed_payload_without_an_engine() {
    let (before, after, files) = moved_boundary();
    assert_eq!(before.len(), after.len());
    assert_eq!(end_header(&before), end_header(&after));
    // The header stream the writer packs, and the end header naming it,
    // follow the payload.
    let payload: u64 = files.iter().map(|(_, bytes)| bytes.len() as u64).sum();
    let header = ByteRange::new(32 + payload, before.len() as u64);
    assert!(
        (0..before.len())
            .filter(|at| before[*at] != after[*at])
            .all(|at| at < 32 || header.contains(at as u64)),
        "only the headers differ"
    );
    let cut = before.len() / 2;
    assert!(header.start >= cut as u64, "the headers lie past the cut");
    let mut owner = Owner::single(store(), before.clone());
    // The file up to the cut, then the old header: alpha whole, beta in part.
    for at in (0..cut).step_by(4096) {
        owner.deliver(0, ByteRange::new(at as u64, (at + 4096).min(cut) as u64));
    }
    owner.deliver(0, header);
    assert!(owner.member("alpha.bin").closed);
    assert!(owner.replays == 0);
    // The repair writes the new signature header, then the new headers.
    owner.deliver_as(
        0,
        ByteRange::new(0, 32),
        Provenance::Repaired,
        Some(&after[..32]),
    );
    owner.deliver_as(
        0,
        header,
        Provenance::Repaired,
        Some(&after[header.start as usize..header.end as usize]),
    );
    assert!(owner.replays > 0, "routed bytes come again");
    assert!(has(&owner, &Emit::Retract(MemberId(0))));
    assert!(has(&owner, &Emit::Retract(MemberId(1))));
    assert!(!has(&owner, &Emit::Retract(MemberId(2))), "gamma stays");
    // The rest of the payload, then the file closes.
    owner.deliver_as(
        0,
        ByteRange::new(cut as u64, header.start),
        Provenance::Fresh,
        Some(&after[cut..header.start as usize]),
    );
    owner.close(0);
    owner.quiet();
    assert!(
        !owner
            .said
            .iter()
            .any(|emit| matches!(emit, Emit::NeedsEngine(_) | Emit::Refuse(_))),
        "{:?}",
        owner.said
    );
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
    assert_eq!(owner.posted(0).unwrap(), after);
}

#[test]
fn a_file_longer_than_its_container_does_not_restart_the_store() {
    let bytes = archive(copy(), false);
    let mut owner = Owner::single(store(), bytes.clone());
    owner.whole(4096);
    let mut out = Vec::new();
    owner
        .object
        .sized(VolumeIndex(0), bytes.len() as u64, &mut out);
    assert!(out.is_empty());
    // More bytes after the container do not move any member.
    owner
        .object
        .sized(VolumeIndex(0), bytes.len() as u64 + 17, &mut out);
    assert!(
        !out.iter()
            .any(|emit| matches!(emit, Emit::NeedsEngine(_) | Emit::Refuse(_)))
    );
    assert_eq!(owner.object.length, Some(bytes.len() as u64 + 17));
    streamed(&owner);
}

// A 7z of one LZMA2 folder whose coder names the widest dictionary, 4 GiB
// less a byte (property 40), over one uncompressed LZMA2 chunk of 100
// bytes. The header is plain, so only the property says how wide the
// dictionary is: no writer sizes it so.
fn wide_dictionary_small_folder() -> Vec<u8> {
    let file: Vec<u8> = (0..100u8).collect();
    let mut packed = vec![0x01, 0x00, (file.len() - 1) as u8];
    packed.extend_from_slice(&file);
    packed.push(0x00);
    let name: Vec<u8> = "small.bin"
        .encode_utf16()
        .chain([0])
        .flat_map(u16::to_le_bytes)
        .collect();
    let mut header = vec![
        0x01, // Header
        0x04, // MainStreamsInfo
        0x06,
        0x00,
        0x01, // PackInfo: at 0, one stream
        0x09,
        packed.len() as u8, // its size
        0x00,
        0x07, // UnpackInfo
        0x0B,
        0x01,
        0x00, // one folder, inline
        0x01,
        0x21,
        0x21,
        0x01,
        40, // one coder: LZMA2, property 40
        0x0C,
        file.len() as u8, // its unpacked size
        0x0A,
        0x01, // every folder's CRC
    ];
    header.extend_from_slice(&crate::grid::crc32(&file).to_le_bytes());
    header.extend_from_slice(&[0x00, 0x00]); // end UnpackInfo, MainStreamsInfo
    header.extend_from_slice(&[0x05, 0x01, 0x11, (name.len() + 1) as u8, 0x00]);
    header.extend_from_slice(&name);
    header.extend_from_slice(&[0x00, 0x00]); // end FilesInfo, Header

    let mut start = Vec::new();
    start.extend_from_slice(&(packed.len() as u64).to_le_bytes());
    start.extend_from_slice(&(header.len() as u64).to_le_bytes());
    start.extend_from_slice(&crate::grid::crc32(&header).to_le_bytes());
    let mut bytes = vec![b'7', b'z', 0xBC, 0xAF, 0x27, 0x1C, 0, 4];
    bytes.extend_from_slice(&crate::grid::crc32(&start).to_le_bytes());
    bytes.extend_from_slice(&start);
    bytes.extend_from_slice(&packed);
    bytes.extend_from_slice(&header);
    bytes
}

// A folder reserves what its decode holds: the coder's dictionary cut to
// what the folder unpacks, no less than the 4 KiB the decoder keeps, and
// the decoder's own state beside it. The engine the store gives the file
// up to reserves the same.
#[test]
fn a_small_folder_of_a_wide_dictionary_reserves_its_own_size() {
    // The decoder's estimate counts the whole dictionary, rounded up to
    // sixteen, and its state beside it.
    const DICTIONARY: u64 = 1 << 32;
    let bytes = wide_dictionary_small_folder();
    let archive =
        sevenz_turbo::Archive::read(&mut Cursor::new(bytes.clone()), &Password::empty()).unwrap();
    let estimate = sevenz_turbo::coder_memory_estimate(&archive.blocks[0].coders[0]).unwrap();
    let window = estimate - DICTIONARY + (4 << 10);
    assert!(window < 2 << 20, "{window}");

    let mut owner = Owner::single(store(), bytes.clone());
    owner.whole(4096);
    assert!(has(&owner, &Emit::NeedsEngine(Why::Compressed)));
    assert_eq!(owner.object.window, Some(window));

    let carried = owner
        .object
        .engine_volume(VolumeIndex(0))
        .expect("the store hands its file on");
    let mut engine = crate::sevenz_engine::SevenZipEngine::new();
    engine.adopt(
        VolumeIndex(0),
        "lantern.7z",
        &bytes[..32],
        Some(bytes.len() as u64),
        carried,
    );
    assert_eq!(weaver_graph::Engine::reserve(&engine), Some(window));
}
