// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub(super) use weaver_server_pipeline::pipeline::tests::engines::zip::{
    SPANNING_MARKER, archive, assert_members, deflated, delivered, members, spanned, spanned_at,
    stored, u32_at,
};

// Zip containers: stored whole, spanned over `.z01`,
// `.z02`, `.zip`, deflated, and enciphered under the job's password.

use std::io::{Cursor, Write};

use ::zip::write::SimpleFileOptions;
use ::zip::{AesMode, CompressionMethod, ZipWriter};

use weaver_server_pipeline::jobs::model::JobStatus;

use super::harness::{
    ARTICLE, Claim, Outcome, Post, Scenario, assert_fetched_once, kinds, par2_set, payload, run,
};

const SECRET: &str = "beacon-lantern-secret";

#[tokio::test]
async fn a_stored_zip_delivers_its_members() {
    let scenario = Scenario::new(vec![Post::plain("lantern.zip", archive(stored()))]);
    let graph = run(&scenario).await;
    assert_fetched_once(&graph);
}

#[tokio::test]
async fn a_zip_named_as_recovery_delivers_its_members() {
    for name in ["lantern.par2", "lantern.par3", "lantern.rev"] {
        let scenario = Scenario::new(vec![Post::plain(name, archive(stored()))]);
        let graph = run(&scenario).await;
        assert_members(&graph);
        assert_fetched_once(&graph);
    }
}

#[tokio::test]
async fn overlapping_zip_headers_keep_only_the_verified_first_member() {
    let body = b"weaver-adversarial-sentinel overlap\n";
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer.start_file("overlap-a.txt", stored()).unwrap();
    writer.write_all(body).unwrap();
    let mut bytes = writer.finish().unwrap().into_inner();
    let tail = bytes.len() - 22;
    let start = u32_at(&bytes, tail + 16) as usize;
    let mut alias = bytes[start..tail].to_vec();
    alias[46..46 + "overlap-b.txt".len()].copy_from_slice(b"overlap-b.txt");
    bytes.splice(tail..tail, alias.iter().copied());
    let end = bytes.len() - 22;
    bytes[end + 8..end + 10].copy_from_slice(&2u16.to_le_bytes());
    bytes[end + 10..end + 12].copy_from_slice(&2u16.to_le_bytes());
    bytes[end + 12..end + 16].copy_from_slice(&(2 * alias.len() as u32).to_le_bytes());
    for name in ["overlap.zip", "overlap.par2"] {
        let graph = run(&Scenario::new(vec![Post::plain(name, bytes.clone())])).await;
        assert_eq!(
            graph.status,
            Some(JobStatus::Partial),
            "{:?}",
            graph.failure
        );
        assert_eq!(graph.files[&delivered("overlap-a.txt")], body);
        assert!(!graph.files.contains_key(&delivered("overlap-b.txt")));
        assert_eq!(graph.graph().whole_files(), vec!["overlap-a.txt"]);
    }
}

#[tokio::test]
async fn a_stored_zip_spanned_over_z01_z02_zip_delivers_its_members() {
    let scenario = Scenario::new(spanned(&archive(stored()), 3));
    let graph = run(&scenario).await;
    assert_members(&graph);
    assert!(
        graph.refetched().is_empty(),
        "graph: {:?}",
        graph.refetched()
    );
}

#[tokio::test]
async fn a_deflate_zip_is_extracted() {
    let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    let scenario = Scenario::new(vec![Post::plain("lantern.zip", archive(deflated))]);
    let graph = run(&scenario).await;
    assert_fetched_once(&graph);
}

#[tokio::test]
async fn an_aes_zip_with_the_job_password_is_extracted() {
    let enciphered = stored().with_aes_encryption(AesMode::Aes256, SECRET);
    let scenario =
        Scenario::new(vec![Post::plain("lantern.zip", archive(enciphered))]).password(SECRET);
    let graph = run(&scenario).await;
    assert_fetched_once(&graph);
}

// The deflated zip cut into articles of every size from the whole file down
// to a byte (4 KiB is the whole file again): one outcome and one set of files,
// and nothing is refetched.
#[tokio::test]
async fn a_deflate_zip_delivers_alike_in_every_frame_size() {
    let mut seen = None;
    for size in [usize::MAX, 4096, 64, 1] {
        let scenario = Scenario::new(vec![Post::plain("lantern.zip", deflated())]).framed(size);
        let graph = run(&scenario).await;
        assert_members(&graph);
        assert!(kinds(&graph).contains(&"zip_engine"), "{:?}", kinds(&graph));
        assert_fetched_once(&graph);
        let files = seen.get_or_insert_with(|| graph.files.clone());
        assert_eq!(*files, graph.files, "frames of {size} bytes");
    }
}

// The zip library checks a deflated member's bytes against its stated CRC32
// as it inflates them, so the member's own check takes that CRC32 as what
// its file holds, hashes none of its bytes as they are written, and reads
// nothing of it back at the close: the run hashes fewer bytes than its
// members hold.
#[tokio::test]
async fn a_deflated_member_closes_with_no_check_read() {
    use weaver_server_pipeline::pipeline::tests::engines::restart_fixtures::member_check_bytes;
    let hashed = weaver_graph::evidence::counting::hashed;
    let read_before = member_check_bytes();
    let hashed_before = hashed();
    let graph = run(&Scenario::new(vec![Post::plain("lantern.zip", deflated())])).await;
    let hashed = hashed() - hashed_before;
    assert_members(&graph);
    assert!(kinds(&graph).contains(&"zip_engine"), "{:?}", kinds(&graph));
    assert_eq!(
        member_check_bytes() - read_before,
        0,
        "bytes a member check read back"
    );
    let members: u64 = graph.files.values().map(|bytes| bytes.len() as u64).sum();
    assert!(
        hashed < members,
        "the run hashed {hashed} bytes; its members hold {members}"
    );
}

// A zip posted under an index's name, stored and deflated: the name
// proposes a recovery index, the bytes say zip, and the bytes decide. The
// members are delivered and the posted file is not.
#[tokio::test]
async fn a_zip_posted_under_a_par2_name_is_extracted() {
    for archive in [archive(stored()), deflated()] {
        let scenario = Scenario::new(vec![Post::plain("lantern.par2", archive)]);
        let graph = run(&scenario).await;
        assert_members(&graph);
        assert_fetched_once(&graph);
    }
}

// A wrong candidate and then the right one. The store hands the enciphered
// entries to the engine, whose run asks for a password, fails the wrong one
// and asks again; each candidate is offered once.
#[tokio::test]
async fn an_aes_zip_tries_a_wrong_candidate_once_then_the_right_one() {
    let enciphered = stored().with_aes_encryption(AesMode::Aes256, SECRET);
    let scenario = Scenario::new(vec![Post::plain("lantern.zip", archive(enciphered))])
        .global_password("cinder-wrong-guess")
        .global_password(SECRET);
    let graph = run(&scenario).await;
    assert_members(&graph);
    assert_eq!(kinds(&graph), ["zip", "zip_engine"]);
    let offered: Vec<_> = graph.graph().offered.values().copied().collect();
    assert_eq!(offered, [2], "one try for each of the two candidates");
    assert_fetched_once(&graph);
}

// Every candidate wrong for an AES zip: each run under a wrong one writes
// until the MAC refutes it, and none of what a refused run wrote stays. The
// job fails for the password, and its working directory never holds more
// than the posted archive.
#[tokio::test]
async fn an_aes_zip_no_candidate_opens_keeps_no_more_than_was_posted() {
    let enciphered = stored().with_aes_encryption(AesMode::Aes256, SECRET);
    let archive = archive(enciphered);
    let posted = archive.len() as u64;
    let scenario = Scenario::new(vec![Post::plain("lantern.zip", archive)])
        .global_password("cinder-wrong-guess")
        .global_password("cinder-wrong-again");
    let graph = run(&scenario).await;
    assert!(
        matches!(graph.status, Some(JobStatus::Failed { .. })),
        "{:?}",
        graph.status
    );
    assert!(
        graph.graph().scratch <= posted,
        "the working directory held {} bytes, {posted} were posted",
        graph.graph().scratch
    );
}

// The second entry's local header.
fn second_local(bytes: &[u8]) -> usize {
    const LOCAL: [u8; 4] = [0x50, 0x4b, 0x03, 0x04];
    bytes
        .array_windows::<4>()
        .enumerate()
        .filter(|(_, window)| **window == LOCAL)
        .nth(1)
        .map(|(at, _)| at)
        .unwrap()
}

// quill.mkv's deflated stream damaged with no PAR2, in 16-byte articles: the
// fifth article past its local header's, inside its data. The engine opens
// the archive from its records alone, closes ember.mkv whole, then fails on
// quill.mkv's lost bytes: ember.mkv is delivered as written, quill.mkv left
// out, the container as posted put in its place, and the job ends Partial.
#[tokio::test]
async fn a_deflate_zip_with_a_damaged_member_and_no_par2_delivers_the_members_it_closed() {
    let bytes = deflated();
    let damaged = (second_local(&bytes) / 16 + 4) as u32;
    let scenario = Scenario::new(vec![Post::plain("lantern.zip", bytes.clone())])
        .framed(16)
        .damaged(0, damaged);
    let graph = run(&scenario).await;

    assert_eq!(
        graph.status,
        Some(JobStatus::Partial),
        "graph: {:?}",
        graph.failure
    );
    assert!(
        graph.refetched().is_empty(),
        "graph: {:?}",
        graph.refetched()
    );
    assert!(kinds(&graph).contains(&"zip_engine"), "{:?}", kinds(&graph));
    assert_eq!(
        graph.files.keys().cloned().collect::<Vec<_>>(),
        [delivered("ember.mkv"), delivered("lantern.zip")]
    );
    assert!(
        graph.files[&delivered("ember.mkv")] == members()[0].1,
        "ember.mkv closed before the failure, delivered whole"
    );
    assert_eq!(
        graph.files[&delivered("lantern.zip")].len(),
        bytes.len(),
        "the container as posted"
    );
    assert_eq!(
        graph.graph().claims.get("lantern.zip"),
        Some(&Claim::Damaged)
    );
}

// The spanned set posted out of order: the `.zip`, which ends the set and
// holds the directory, first. It carries no signature of its own, so it is
// a leaf until `.z01` binds the store, which is then offered it. Its name
// gives no number, so it binds as the symbolic last volume and `.z02` still
// takes its own; the store learns the `.zip`'s disk from the end record in
// its tail and maps.
async fn spanned_out_of_order(scenario: Scenario) -> Outcome {
    let graph = run(&scenario).await;
    assert_members(&graph);
    assert!(
        graph.refetched().is_empty(),
        "graph: {:?}",
        graph.refetched()
    );
    graph
}

#[tokio::test]
async fn a_stored_zip_spanned_and_posted_last_volume_first_delivers_its_members() {
    let mut volumes = spanned(&archive(stored()), 3);
    volumes.rotate_right(1);
    assert_eq!(volumes[0].name, "lantern.zip");
    spanned_out_of_order(Scenario::new(volumes)).await;
}

#[tokio::test]
async fn a_stored_zip_spanned_and_posted_backwards_delivers_its_members() {
    let mut volumes = spanned(&archive(stored()), 3);
    volumes.reverse();
    spanned_out_of_order(Scenario::new(volumes)).await;
}

// Deflated entries are the engine's: the store gives the set up with the
// `.zip` bound as the symbolic last volume, and the engine's run walks the
// bound volumes in their order, the `.zip` after `.z02`.
#[tokio::test]
async fn a_deflate_zip_spanned_and_posted_last_volume_first_delivers_its_members() {
    let mut volumes = spanned(&deflated(), 3);
    volumes.rotate_right(1);
    assert_eq!(volumes[0].name, "lantern.zip");
    let graph = spanned_out_of_order(Scenario::new(volumes)).await;
    assert!(kinds(&graph).contains(&"zip_engine"), "{:?}", kinds(&graph));
}

#[tokio::test]
async fn an_aes_zip_spanned_and_posted_last_volume_first_delivers_its_members() {
    let enciphered = stored().with_aes_encryption(AesMode::Aes256, SECRET);
    let mut volumes = spanned(&archive(enciphered), 3);
    volumes.rotate_right(1);
    assert_eq!(volumes[0].name, "lantern.zip");
    let graph = spanned_out_of_order(Scenario::new(volumes).password(SECRET)).await;
    assert!(kinds(&graph).contains(&"zip_engine"), "{:?}", kinds(&graph));
}

// The last disk starts exactly at an entry's local header, so the `.zip`
// opens like a whole archive and founds the store alone, as disk 0. `.z01`
// binding after it is the conflict: the store gives the set up to the
// engine, which walks `.z01`, `.z02` and the `.zip` in their order.
#[tokio::test]
async fn a_zip_whose_last_disk_starts_at_an_entry_posted_last_volume_first_delivers_through_the_engine()
 {
    let single = archive(stored());
    let boundary = SPANNING_MARKER.len() + second_local(&single);
    let mut volumes = spanned_at(&single, &[boundary / 2, boundary]);
    volumes.rotate_right(1);
    assert_eq!(volumes[0].name, "lantern.zip");
    assert_eq!(&volumes[0].bytes[..4], b"PK\x03\x04");
    let graph = spanned_out_of_order(Scenario::new(volumes)).await;
    assert!(kinds(&graph).contains(&"zip_engine"), "{:?}", kinds(&graph));
}

// One article of ember.mkv's deflated stream damaged beside PAR2: graph
// repairs it in the stream and the engine reads it whole, with no refetch.
// The engine waits at the damaged article until the PAR2 set has ruled on
// the archive, which it does only once its index is in and it covers it.
#[tokio::test]
async fn a_deflate_zip_damaged_beside_par2_is_repaired_with_no_refetch() {
    let bytes = deflated();
    let mut posts = vec![Post::plain("lantern.zip", bytes.clone())];
    posts.extend(par2_set("lantern", &[("lantern.zip", &bytes)], 2));
    let scenario = Scenario::new(posts).damaged(0, 1);
    let graph = run(&scenario).await;
    assert_members(&graph);
    assert!(kinds(&graph).contains(&"par2"), "{:?}", kinds(&graph));
    assert!(graph.reads > 0, "the repair read its slices");
    assert!(
        graph.refetched().is_empty(),
        "graph: {:?}",
        graph.refetched()
    );
}

// One article of a ZipCrypto member damaged beside PAR2: the repair writes
// the ciphertext back and its keys run over it, with no refetch, whether the
// damaged article came while the zip was lent out for its keys or not.
#[tokio::test]
async fn a_zipcrypto_zip_damaged_beside_par2_is_repaired_with_no_refetch() {
    use ::zip::unstable::write::FileOptionsExt;
    let secret = "lantern-zipcrypto-secret";
    let bytes = archive(
        stored()
            .with_deprecated_encryption(secret.as_bytes())
            .unwrap(),
    );
    for damaged in [1, 3] {
        let mut posts = vec![Post::plain("lantern.zip", bytes.clone())];
        posts.extend(par2_set("lantern", &[("lantern.zip", &bytes)], 2));
        let scenario = Scenario::new(posts).damaged(0, damaged).password(secret);
        let graph = run(&scenario).await;
        assert_members(&graph);
        assert!(kinds(&graph).contains(&"par2"), "{:?}", kinds(&graph));
        assert!(graph.reads > 0, "the repair read its slices");
        assert!(
            graph.refetched().is_empty(),
            "graph: {:?}",
            graph.refetched()
        );
    }
}

// A zip from before names could be flagged UTF-8: its entry named in code
// page 437, where 0x82 is é. The name is written as ASCII and its bytes are
// then swapped in the local header and the directory, so no flag is set.
fn code_page_437(options: SimpleFileOptions) -> Vec<u8> {
    const PLACEHOLDER: &[u8] = b"cafX.bin";
    const NAME: &[u8] = b"caf\x82.bin";
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .start_file(std::str::from_utf8(PLACEHOLDER).unwrap(), options)
        .unwrap();
    writer.write_all(&members()[0].1).unwrap();
    let mut bytes = writer.finish().unwrap().into_inner();
    let places: Vec<usize> = bytes
        .windows(PLACEHOLDER.len())
        .enumerate()
        .filter(|(_, window)| *window == PLACEHOLDER)
        .map(|(at, _)| at)
        .collect();
    assert_eq!(
        places.len(),
        2,
        "the local header's name and the directory's"
    );
    for at in places {
        bytes[at..at + NAME.len()].copy_from_slice(NAME);
    }
    bytes
}

#[tokio::test]
async fn a_zip_naming_its_entry_in_code_page_437_delivers_it_decoded() {
    let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    for options in [stored(), deflated] {
        let scenario = Scenario::new(vec![Post::plain("lantern.zip", code_page_437(options))]);
        let graph = run(&scenario).await;
        assert!(graph.completed(), "graph: {:?}", graph.failure);
        assert_eq!(
            graph.files.keys().cloned().collect::<Vec<_>>(),
            [delivered("café.bin")],
            "graph: delivered names"
        );
        assert!(graph.files[&delivered("café.bin")] == members()[0].1);
        assert_fetched_once(&graph);
    }
}

// A zip holding an empty directory beside a member.
fn with_empty_directory(options: SimpleFileOptions) -> Vec<u8> {
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer.add_directory("hollow/", stored()).unwrap();
    writer.start_file("ember.mkv", options).unwrap();
    writer.write_all(&members()[0].1).unwrap();
    writer.finish().unwrap().into_inner()
}

// The empty directory is delivered as a directory, stored
// through the store and deflated through the engine.
#[tokio::test]
async fn a_zip_holding_an_empty_directory_delivers_it() {
    let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    for options in [stored(), deflated] {
        let scenario = Scenario::new(vec![Post::plain(
            "lantern.zip",
            with_empty_directory(options),
        )]);
        let graph = run(&scenario).await;
        assert!(graph.completed(), "{:?}", graph.failure);
        assert_eq!(
            graph.empty.iter().collect::<Vec<_>>(),
            [&delivered("hollow/")],
            "empty directories"
        );
        assert_fetched_once(&graph);
    }
}

// A single stored zip, with no recovery, whose every entry's data arrived
// wrong under a good article checksum behind a whole directory: the store
// opens it and every entry fails its CRC, so nothing in it is usable and the
// job fails, never Partial and never Complete.
#[tokio::test]
async fn a_single_zip_whose_every_entry_fails_its_crc_fails() {
    let mut bytes = archive(stored());
    for (_, member) in members() {
        let at = bytes
            .array_windows::<32>()
            .position(|window| window == &member[..32])
            .expect("the entry's data");
        for byte in &mut bytes[at + member.len() / 2..][..16] {
            *byte ^= 0x5a;
        }
    }
    let graph = run(&Scenario::new(vec![Post::plain("lantern.zip", bytes)])).await;
    assert!(
        matches!(graph.status, Some(JobStatus::Failed { .. })),
        "graph: {:?} {:?} {:?}",
        graph.status,
        graph.failure,
        graph.files.keys().collect::<Vec<_>>()
    );
}

// A stored zip whose `ember.mkv` arrives wrong under a good article
// checksum, beside a whole `lantern.par2` that opens as a PAR1 file (so it
// is recovery data by its bytes, and nothing reads it), all under
// `gallery/` when `directory` says so. Neither the directory nor the
// recovery file is a usable file.
fn nothing_usable(directory: bool) -> Vec<u8> {
    let prefix = if directory { "gallery/" } else { "" };
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    if directory {
        writer.add_directory("gallery/", stored()).unwrap();
    }
    writer
        .start_file(format!("{prefix}lantern.par2"), stored())
        .unwrap();
    writer.write_all(b"PAR\0\0\0\0\0\0\0\x01\0").unwrap();
    writer.write_all(&payload(2 * ARTICLE, 53)).unwrap();
    let ember = &members()[0].1;
    writer
        .start_file(format!("{prefix}ember.mkv"), stored())
        .unwrap();
    writer.write_all(ember).unwrap();
    let mut bytes = writer.finish().unwrap().into_inner();
    let at = bytes
        .array_windows::<32>()
        .position(|window| window == &ember[..32])
        .expect("the entry's data");
    for byte in &mut bytes[at + ember.len() / 2..][..16] {
        *byte ^= 0x5a;
    }
    bytes
}

// An explicit directory is no usable file: with its only real file short,
// the job delivered nothing whole and fails, never counting the directory.
#[tokio::test]
async fn a_zip_whose_only_whole_member_is_a_directory_fails_with_nothing_whole() {
    let scenario = Scenario::new(vec![Post::plain("lantern.zip", nothing_usable(true))]);
    let graph = run(&scenario).await;
    assert!(
        graph.graph().whole_files().is_empty(),
        "{:?}",
        graph.graph()
    );
    assert!(
        matches!(
            &graph.status,
            Some(JobStatus::Failed { error }) if error.to_string().starts_with("no file was delivered whole")
        ),
        "{:?}",
        graph.status
    );
}

// A recovery file an archive unpacked whole, whose packets nothing reads
// as recovery, is no usable file either: beside a short payload the job
// fails.
#[tokio::test]
async fn a_zip_whose_only_whole_member_is_an_unread_par2_fails() {
    let scenario = Scenario::new(vec![Post::plain("lantern.zip", nothing_usable(false))]);
    let graph = run(&scenario).await;
    assert!(
        graph.graph().whole_files().is_empty(),
        "{:?}",
        graph.graph()
    );
    assert!(
        matches!(graph.status, Some(JobStatus::Failed { .. })),
        "{:?}",
        graph.status
    );
}

// Lost articles in a zip with no recovery beside it. Every post is cut into
// 4 KiB articles, and an article is lost when no server has it.
const LOST_FRAME: usize = 4096;

// A stored zip of the named members, one after another.
fn stored_of(members: &[(&str, &[u8], SimpleFileOptions)]) -> Vec<u8> {
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    for (name, bytes, options) in members {
        writer.start_file(*name, *options).unwrap();
        writer.write_all(bytes).unwrap();
    }
    writer.finish().unwrap().into_inner()
}

// Where `bytes` begin in the archive, as the member's data.
fn data_at(archive: &[u8], bytes: &[u8]) -> usize {
    archive
        .array_windows::<64>()
        .position(|window| window == &bytes[..64])
        .expect("the member's data is in the archive")
}

// The articles lying wholly inside `range` of the archive.
fn articles_inside(range: std::ops::Range<usize>) -> std::ops::Range<u32> {
    (range.start.div_ceil(LOST_FRAME) as u32)..((range.end / LOST_FRAME) as u32)
}

fn lose(posts: Vec<Post>, articles: impl IntoIterator<Item = u32>) -> Scenario {
    articles.into_iter().fold(
        Scenario::new(posts).framed(LOST_FRAME),
        |scenario, ordinal| scenario.lost(0, ordinal),
    )
}

// The field post's shape: one stored member whose last two thirds are
// zeros, and the articles lost all fall in them. Read as zeros, the lost
// bytes are the member's own, its CRC-32 says so, and it is delivered
// whole: the job completes.
#[tokio::test]
async fn a_stored_zip_member_whose_lost_bytes_were_zeros_is_delivered_by_its_crc() {
    let mut member = payload(10 * LOST_FRAME, 61);
    member.resize(30 * LOST_FRAME, 0);
    let archive = stored_of(&[("ember.mkv", &member, stored())]);
    let start = data_at(&archive, &member);
    let lost = articles_inside(start + 12 * LOST_FRAME..start + member.len());
    assert!(lost.len() >= 2, "{lost:?}");
    let scenario = lose(vec![Post::plain("lantern.zip", archive)], lost.take(2));
    let graph = run(&scenario).await;
    assert_eq!(
        graph.status,
        Some(JobStatus::Complete),
        "{:?} {:?}",
        graph.failure,
        kinds(&graph)
    );
    assert_eq!(
        graph.files.keys().cloned().collect::<Vec<_>>(),
        [delivered("ember.mkv")]
    );
    assert!(graph.files[&delivered("ember.mkv")] == member);
}

// The same lost articles over bytes that were not zeros: read as zeros, the
// member fails its CRC-32 and is not delivered. Nothing usable came, so the
// job fails.
#[tokio::test]
async fn a_stored_zip_member_whose_lost_bytes_were_not_zeros_fails_its_crc() {
    let member = payload(30 * LOST_FRAME, 62);
    let archive = stored_of(&[("ember.mkv", &member, stored())]);
    let start = data_at(&archive, &member);
    let lost = articles_inside(start + 12 * LOST_FRAME..start + member.len());
    let scenario = lose(vec![Post::plain("lantern.zip", archive)], lost.take(2));
    let graph = run(&scenario).await;
    assert!(
        matches!(graph.status, Some(JobStatus::Failed { .. })),
        "{:?}",
        graph.status
    );
    assert!(!graph.files.contains_key(&delivered("ember.mkv")));
}

// Three stored members, an article lost inside the middle one's data, whose
// bytes were not zeros: the middle one fails its CRC-32, and the walk goes on
// past it, so the first and the third are delivered. Two usable files
// came: the job is Partial.
#[tokio::test]
async fn a_lost_article_in_the_middle_member_of_three_fails_that_member_only() {
    let (ember, quill, cinder) = (
        payload(8 * LOST_FRAME + 7, 63),
        payload(8 * LOST_FRAME + 9, 64),
        payload(8 * LOST_FRAME + 11, 65),
    );
    let archive = stored_of(&[
        ("ember.mkv", &ember, stored()),
        ("quill.mkv", &quill, stored()),
        ("cinder.mkv", &cinder, stored()),
    ]);
    let start = data_at(&archive, &quill);
    let lost = articles_inside(start..start + quill.len());
    let scenario = lose(vec![Post::plain("lantern.zip", archive)], lost.take(1));
    let graph = run(&scenario).await;
    assert_eq!(
        graph.status,
        Some(JobStatus::Partial),
        "{:?} {:?}",
        graph.failure,
        kinds(&graph)
    );
    assert!(graph.files.get(&delivered("ember.mkv")) == Some(&ember));
    assert!(graph.files.get(&delivered("cinder.mkv")) == Some(&cinder));
    assert!(!graph.files.contains_key(&delivered("quill.mkv")));
}

// A deflated or enciphered first member with an article lost inside it: no
// read of it as zeros is tried, as the bytes it stores are not its own, and
// it fails. The stored member after it is delivered, and the job is Partial.
#[tokio::test]
async fn a_deflated_or_enciphered_member_across_a_lost_article_fails_and_the_next_is_delivered() {
    use ::zip::unstable::write::FileOptionsExt;
    let mut ember = payload(3 * LOST_FRAME, 66);
    ember.resize(8 * LOST_FRAME, 0);
    let quill = payload(20 * LOST_FRAME + 5, 67);
    let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    let zipcrypto = stored()
        .with_deprecated_encryption(SECRET.as_bytes())
        .unwrap();
    let aes = stored().with_aes_encryption(AesMode::Aes256, SECRET);
    for (kind, options) in [
        ("deflated", deflated),
        ("zipcrypto", zipcrypto),
        ("aes", aes),
    ] {
        let archive = stored_of(&[
            ("ember.mkv", &ember, options),
            ("quill.mkv", &quill, stored()),
        ]);
        // The first member's data runs from its local header to the second's.
        let lost = articles_inside(LOST_FRAME..second_local(&archive));
        assert!(!lost.is_empty(), "{kind}: {lost:?}");
        let scenario =
            lose(vec![Post::plain("lantern.zip", archive)], lost.take(1)).password(SECRET);
        let graph = run(&scenario).await;
        assert_eq!(
            graph.status,
            Some(JobStatus::Partial),
            "{kind}: {:?}",
            graph.failure
        );
        assert!(
            !graph.files.contains_key(&delivered("ember.mkv")),
            "{kind}: ember.mkv"
        );
        assert!(
            graph.files.get(&delivered("quill.mkv")) == Some(&quill),
            "{kind}: quill.mkv"
        );
    }
}

// The article holding the directory and the end record is lost: the
// archive cannot be read at all, and is refused. No member is delivered.
#[tokio::test]
async fn a_zip_whose_directory_is_lost_is_refused() {
    let ember = payload(4 * LOST_FRAME + 3, 68);
    let archive = stored_of(&[("ember.mkv", &ember, stored())]);
    let last = (archive.len().div_ceil(LOST_FRAME) - 1) as u32;
    let tail = archive.len() - 22;
    assert!(
        last as usize * LOST_FRAME <= u32_at(&archive, tail + 16) as usize,
        "the last article holds the whole directory"
    );
    let scenario = lose(vec![Post::plain("lantern.zip", archive)], [last]);
    let graph = run(&scenario).await;
    assert!(
        matches!(graph.status, Some(JobStatus::Failed { .. })),
        "{:?}",
        graph.status
    );
    assert!(!graph.files.contains_key(&delivered("ember.mkv")));
}
