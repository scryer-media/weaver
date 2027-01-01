// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The extraction caps: one budget per job, held where the namespace
// writes. A breach fails the job with the refusal's rendering and reason
// word, at the extraction stage; a name the operator's policy refuses fails
// it with the policy's sentence. The depth limit is no breach: the tree
// never builds an object past it, the member is delivered as the container
// it is, and the job goes on. The deadline has no row: it counts the time
// decoders execute, which a row here cannot hold still, so it is pinned
// beside the clock and the namespace instead.

use super::harness::{ARTICLE, Post, Scenario, assert_fetched_once, payload, run, run_then};
use super::restart::run_restarting;
use super::streams::{gzip, tar, xz};
use crate::jobs::job_failure::JobFailureCode;
use crate::pipeline::tests::direct_store::{multi_member_store_set, single_member_store_set};
use weaver_server_composition::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_disk::pipeline::extraction::safety::ExtractionLimits;
use weaver_server_pipeline::jobs::model::JobStatus;
use weaver_server_pipeline::settings::persistence::SettingsPersistenceQueries;
use weaver_server_pipeline::settings::queries::SettingsQueries;

use weaver_server_pipeline::pipeline::tests::engines::caps::{
    FLOOR, SETTINGS_KEY, assert_refused, before_first_move, limits, refresh_admission_hint,
    zeros_zstd,
};
use weaver_server_pipeline::pipeline::tests::history_fixture::database;
use weaver_server_pipeline::pipeline::tests::{new_direct_pipeline, retire_pipeline_database};

const GIB: u64 = 1024 * 1024 * 1024;
const DEPTH_LIMIT: usize = super::harness::NESTING as usize;

#[tokio::test]
async fn a_member_inflating_past_the_ratio_fails_the_job_naming_ratio() {
    // Half a MiB from a few dozen bytes, against a ratio of four: the job's
    // limit is the floor a ratio never goes under.
    let scenario =
        Scenario::new(vec![Post::plain("ember.bin.zst", zeros_zstd(4))]).limits(limits(|limits| {
            limits.max_ratio = 4;
            limits.ratio_floor_bytes = FLOOR;
        }));
    let graph = run(&scenario).await;
    assert_refused(&graph, "ratio");
    assert!(
        graph
            .failure
            .as_deref()
            .is_some_and(|failure| failure.ends_with(&format!("effective job limit is {FLOOR}"))),
        "{:?}",
        graph.failure
    );
}

#[tokio::test]
async fn a_job_writing_past_its_byte_cap_fails_naming_job_bytes() {
    let scenario = Scenario::new(vec![Post::plain(
        "ember.bin.xz",
        xz(&payload(40 * ARTICLE, 71)),
    )])
    .limits(limits(|limits| limits.max_job_bytes = 1000));
    let graph = run(&scenario).await;
    assert_refused(&graph, "job_bytes");
}

#[tokio::test]
async fn a_member_past_its_byte_cap_fails_naming_member_bytes() {
    let scenario = Scenario::new(vec![Post::plain(
        "ember.bin.xz",
        xz(&payload(40 * ARTICLE, 72)),
    )])
    .limits(limits(|limits| limits.max_member_bytes = 1000));
    let graph = run(&scenario).await;
    assert_refused(&graph, "member_bytes");
    // Counted once, under its reason.
    assert_eq!(graph.rejections, [1, 0, 0, 0, 0, 0, 0]);
}

// A stored member whose header declares more than the cap, of which only
// the first article arrives: its file takes the declared length when it
// opens, so the cap is breached there, whatever the bytes reach.
#[tokio::test]
async fn a_member_declaring_past_its_byte_cap_fails_naming_member_bytes() {
    let body = payload(3 * ARTICLE + 5, 79);
    let (name, bytes) = single_member_store_set("beacon.bin", &body, 1).remove(0);
    let articles = bytes.len().div_ceil(ARTICLE) as u32;
    let mut scenario = Scenario::new(vec![Post::plain(&name, bytes)]).limits(limits(|limits| {
        limits.max_member_bytes = 2 * ARTICLE as u64
    }));
    for ordinal in 1..articles {
        scenario = scenario.lost(0, ordinal);
    }
    let graph = run(&scenario).await;
    assert_refused(&graph, "member_bytes");
    let declared = format!("member output would reach {} bytes", body.len());
    assert!(
        graph
            .failure
            .as_deref()
            .is_some_and(|failure| failure.contains(&declared)),
        "{:?}",
        graph.failure
    );
}

#[tokio::test]
async fn a_stored_member_split_over_volumes_bound_one_by_one_stays_under_the_ratio() {
    // The member's file takes its whole length at its first write, while
    // only the first of the eight volumes is bound. The ratio is taken over
    // every volume posted, not only the ones bound so far: twice one volume
    // is under the member, twice the eight is over it. Each article holds a
    // whole front, as a 750 KB article of a 100 MiB volume does, so the
    // first volume is founded, and its member written, on its first article.
    let front = weaver_graph::member::FIRST_BYTES;
    let body = payload(8 * 2 * front, 81);
    let posts = single_member_store_set("beacon.bin", &body, 8)
        .into_iter()
        .map(|(name, bytes)| Post::plain(&name, bytes))
        .collect();
    let scenario = Scenario::new(posts).framed(front).limits(limits(|limits| {
        limits.max_ratio = 2;
        limits.ratio_floor_bytes = 1024;
    }));
    let graph = run(&scenario).await;
    assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
    let delivered = graph
        .files
        .iter()
        .find(|(path, _)| path.rsplit('/').next() == Some("beacon.bin"));
    assert!(
        delivered.is_some_and(|(_, delivered)| *delivered == body),
        "{:?}",
        graph.files.keys()
    );
}

#[tokio::test]
async fn an_archive_past_the_entry_cap_fails_naming_entries() {
    let members: Vec<(String, Vec<u8>)> = (0..5)
        .map(|index| (format!("ember{index}.bin"), payload(ARTICLE + index, 73)))
        .collect();
    let borrowed: Vec<(&str, Vec<u8>)> = members
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.clone()))
        .collect();
    let scenario = Scenario::new(vec![Post::plain("lantern.tar", tar(&borrowed))])
        .limits(limits(|limits| limits.max_entries = 3));
    let graph = run(&scenario).await;
    assert_refused(&graph, "entries");
}

// A link's body is written nowhere, and is decoded all the same: it counts
// toward what the job may write.
#[tokio::test]
async fn a_7z_decoding_past_the_ratio_into_no_member_fails_naming_ratio() {
    use sevenz_turbo::{ArchiveEntry, ArchiveWriter};
    use std::io::Cursor;
    let mut writer = ArchiveWriter::new(Cursor::new(Vec::new())).unwrap();
    let mut link = ArchiveEntry::new_file("ember");
    link.has_windows_attributes = true;
    link.windows_attributes = (0o120_777 << 16) | 0x8000;
    let body = vec![0; 4 * FLOOR as usize];
    writer
        .push_archive_entry(link, Some(Cursor::new(body)))
        .unwrap();
    writer
        .push_archive_entry(
            ArchiveEntry::new_file("quill.bin"),
            Some(Cursor::new(payload(ARTICLE, 79))),
        )
        .unwrap();
    let archive = writer.finish().unwrap().into_inner();
    let scenario =
        Scenario::new(vec![Post::plain("lantern.7z", archive)]).limits(limits(|limits| {
            limits.max_ratio = 4;
            limits.ratio_floor_bytes = FLOOR;
        }));
    let graph = run(&scenario).await;
    assert_refused(&graph, "ratio");
}

// Links are no members, so nothing of them is announced: the archive that
// lists them is still held to the job's entry limit.
#[tokio::test]
async fn an_archive_of_links_past_the_entry_cap_fails_naming_entries() {
    let mut writer = ::zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = ::zip::write::SimpleFileOptions::default();
    for index in 0..5 {
        writer
            .add_symlink(format!("ember{index}"), "ember.bin", options)
            .unwrap();
    }
    let archive = writer.finish().unwrap().into_inner();
    let scenario = Scenario::new(vec![Post::plain("lantern.zip", archive)])
        .limits(limits(|limits| limits.max_entries = 3));
    let graph = run(&scenario).await;
    assert_refused(&graph, "entries");
    assert!(
        graph
            .failure
            .as_deref()
            .is_some_and(|failure| failure.ends_with("archive contains 5 entries, limit is 3")),
        "{:?}",
        graph.failure
    );
}

// One member in `lantern.tar`, named `levels` directories deep.
fn deep_scenario(levels: usize, edit: impl FnOnce(&mut ExtractionLimits)) -> Scenario {
    let name = format!("{}beacon.bin", "a/".repeat(levels));
    let archive = tar(&[(name.as_str(), payload(ARTICLE + 1, 76))]);
    Scenario::new(vec![Post::plain("lantern.tar", archive)]).limits(limits(edit))
}

// A name two thousand directories deep keeps about eight KiB of text in its
// record, far under the limit; the part of the name ledger each directory
// takes passes it, so the job is refused naming memory. A name eight
// directories deep under the same limit completes.
#[tokio::test]
async fn a_name_whose_path_parts_pass_the_memory_limit_fails_naming_memory() {
    const LIMIT: u64 = 128 * 1024;
    let refused = run(&deep_scenario(2_000, |limits| {
        limits.max_memory_bytes = LIMIT
    }))
    .await;
    assert_refused(&refused, "memory");
    let shallow = run(&deep_scenario(8, |limits| limits.max_memory_bytes = LIMIT)).await;
    assert!(
        shallow.completed(),
        "{:?} {:?}",
        shallow.status,
        shallow.failure
    );
    assert!(
        shallow
            .files
            .keys()
            .any(|path| path.ends_with("a/a/a/a/a/a/a/a/beacon.bin")),
        "{:?}",
        shallow.files.keys()
    );
}

// `beacon.bin` inside `levels` stored RARs, each the only member of the one
// around it, the outermost posted as `lantern.rar`; with the bytes of
// `beacon.bin` and of the innermost RAR, `level0.rar`.
fn chain(levels: usize) -> (Post, Vec<u8>, Vec<u8>) {
    let body = payload(3 * ARTICLE + 5, 74);
    let mut inner = ("beacon.bin".to_string(), body.clone());
    let mut innermost = Vec::new();
    for level in 0..levels {
        let (_, bytes) = single_member_store_set(&inner.0, &inner.1, 1).remove(0);
        if level == 0 {
            innermost = bytes.clone();
        }
        inner = (format!("level{level}.rar"), bytes);
    }
    (Post::plain("lantern.rar", inner.1), body, innermost)
}

#[tokio::test]
async fn a_chain_past_the_depth_limit_is_refused_at_the_limit() {
    // Every RAR above the innermost opens; that one would open a namespace
    // past the limit, so it is never opened. No budget is breached: it is
    // handed over as the file it is, and the job completes.
    let (post, _, innermost) = chain(DEPTH_LIMIT + 1);
    let graph = run(&Scenario::new(vec![post])).await;
    assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
    assert!(
        graph.graph().delivery.withheld.is_empty(),
        "{:?}",
        graph.graph().delivery
    );
    let delivered: Vec<_> = graph
        .files
        .iter()
        .filter(|(name, _)| name.ends_with("/level0.rar"))
        .collect();
    assert_eq!(delivered.len(), 1, "{:?}", graph.files.keys());
    assert!(*delivered[0].1 == innermost, "level0.rar bytes");
    assert!(!graph.files.keys().any(|name| name.ends_with("beacon.bin")));
    assert!(
        graph.graph().kinds.contains("rar_store"),
        "{:?}",
        graph.graph().kinds
    );
}

#[tokio::test]
async fn a_chain_at_the_depth_limit_delivers() {
    let (post, body, _) = chain(DEPTH_LIMIT);
    let graph = run(&Scenario::new(vec![post])).await;
    assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
    let delivered: Vec<_> = graph
        .files
        .iter()
        .filter(|(name, _)| name.ends_with("beacon.bin"))
        .collect();
    assert_eq!(delivered.len(), 1, "{:?}", graph.files.keys());
    assert!(*delivered[0].1 == body, "beacon.bin bytes");
}

// A stream inside a stream: the inner stream's bytes are output of the
// outer one, though only the innermost member is delivered, so the job
// counts them, but once: the inner stream and the member it holds are one
// output at two levels, each held to the limit alone. The payload does not
// compress, so the inner stream is the larger. A job limit of exactly the
// inner stream delivers, though it is less than both together; a byte less
// fails the job.
#[tokio::test]
async fn a_stream_inside_a_stream_counts_once_against_the_job_limit() {
    let body = payload(40 * ARTICLE, 83);
    let inner = xz(&body);
    assert!(inner.len() > body.len());
    let largest = inner.len() as u64;
    for (limit, delivers) in [(largest, true), (largest - 1, false)] {
        let scenario = Scenario::new(vec![Post::plain("ember.bin.xz.gz", gzip(&inner))])
            .limits(limits(|limits| limits.max_job_bytes = limit));
        let graph = run(&scenario).await;
        if delivers {
            assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
            let delivered: Vec<_> = graph
                .files
                .iter()
                .filter(|(name, _)| name.ends_with("ember.bin"))
                .collect();
            assert_eq!(delivered.len(), 1, "{:?}", graph.files.keys());
            assert!(*delivered[0].1 == body, "ember.bin bytes");
        } else {
            assert_refused(&graph, "job_bytes");
        }
    }
}

// `ember.bin.xz` inside `lantern.tar.gz`, with the bytes of `ember.bin`: a
// body of text that compresses well, so each level below the post expands
// far past it.
fn text_nest() -> (Post, Vec<u8>, u64) {
    let body: Vec<u8> = b"the lantern burns low over the harbour\n"
        .iter()
        .copied()
        .cycle()
        .take(64 * 1024)
        .collect();
    let inner = xz(&body);
    let archive = tar(&[("ember.bin.xz", inner.clone())]);
    let post = gzip(&archive);
    // What the three levels below the post hold, together.
    let levels = (archive.len() + inner.len() + body.len()) as u64;
    (Post::plain("lantern.tar.gz", post), body, levels)
}

// The ratio that lets exactly `body` through over what `post` declared, and
// the job limit it sets.
fn ratio_for(declared: u64, body: u64) -> (u64, u64) {
    let ratio = body.div_ceil(declared);
    (ratio, ratio * declared)
}

// Three levels of honest nesting, a tar in a gzip holding an xz: the ratio
// admits the largest level, the delivered text, though the three together
// are far past it. The job delivers, as it did when only the delivered file
// counted, and does across restarts too.
#[tokio::test]
async fn a_text_nest_three_levels_deep_under_the_ratio_delivers() {
    let (post, body, levels) = text_nest();
    let declared = post.bytes.len() as u64;
    let (ratio, limit) = ratio_for(declared, body.len() as u64);
    assert!(levels > limit, "the levels together pass the limit");
    let scenario = Scenario::new(vec![post]).limits(limits(|limits| {
        limits.max_ratio = ratio;
        limits.ratio_floor_bytes = 1024;
    }));
    let delivered = |files: &std::collections::BTreeMap<String, Vec<u8>>| {
        let found: Vec<_> = files
            .iter()
            .filter(|(name, _)| name.ends_with("ember.bin"))
            .collect();
        found.len() == 1 && *found[0].1 == body
    };
    let graph = run(&scenario).await;
    assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
    assert!(delivered(&graph.files), "{:?}", graph.files.keys());

    let restarted = run_restarting(&scenario).await;
    assert!(restarted.restarts > 0, "the run restarted");
    assert_eq!(restarted.status, Some(JobStatus::Complete));
    assert!(delivered(&restarted.files), "{:?}", restarted.files.keys());
}

// A tar whose few bytes of content are followed by a long run of zeros: the
// tar is output another object reads, never delivered, and it alone expands
// far past the ratio, so it is refused as it passes the limit, though the
// file it holds is tiny.
#[tokio::test]
async fn an_inner_archive_alone_past_the_ratio_fails_the_job_naming_ratio() {
    let mut archive = tar(&[("ember.bin", b"ember".to_vec())]);
    archive.resize(archive.len() + 4 * 1024 * 1024, 0);
    let scenario =
        Scenario::new(vec![Post::plain("lantern.tar.xz", xz(&archive))]).limits(limits(|limits| {
            limits.max_ratio = 100;
            limits.ratio_floor_bytes = FLOOR;
        }));
    let graph = run(&scenario).await;
    assert_refused(&graph, "ratio");
}

// `lantern.tar.xz`: a tar of two files of `each` bytes, and the files.
fn two_file_tar_xz(each: usize) -> (Post, Vec<(&'static str, Vec<u8>)>) {
    let files = vec![
        ("ember.bin", payload(each, 84)),
        ("cinder.bin", payload(each, 85)),
    ];
    let post = Post::plain("lantern.tar.xz", xz(&tar(&files)));
    (post, files)
}

// The tar out of a tar.xz is read by the tar, never delivered, so the
// member limit is not its to meet: past the limit, with each file it holds
// under it, the job delivers both.
#[tokio::test]
async fn an_inner_archive_past_the_member_limit_with_files_under_it_delivers() {
    let each = 30 * ARTICLE;
    let (post, files) = two_file_tar_xz(each);
    let limit = (each + ARTICLE) as u64;
    assert!(tar(&files).len() as u64 > limit);
    let scenario =
        Scenario::new(vec![post]).limits(limits(|limits| limits.max_member_bytes = limit));
    let graph = run(&scenario).await;
    assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
    for (name, bytes) in &files {
        let delivered: Vec<_> = graph
            .files
            .iter()
            .filter(|(path, _)| path.rsplit('/').next() == Some(*name))
            .collect();
        assert_eq!(delivered.len(), 1, "{name}: {:?}", graph.files.keys());
        assert!(delivered[0].1 == bytes, "{name} bytes");
    }
}

// A file the tar out of a tar.xz delivers past the member limit fails the
// job naming the member limit, as a file anywhere does.
#[tokio::test]
async fn a_file_inside_an_inner_archive_past_the_member_limit_fails_naming_member_bytes() {
    let each = 30 * ARTICLE;
    let (post, _) = two_file_tar_xz(each);
    let scenario = Scenario::new(vec![post])
        .limits(limits(|limits| limits.max_member_bytes = each as u64 - 1));
    let graph = run(&scenario).await;
    assert_refused(&graph, "member_bytes");
}

#[tokio::test]
async fn caps_at_their_defaults_touch_nothing() {
    let members = super::streams::members();
    let scenario = Scenario::new(vec![Post::plain("lantern.tar.gz", gzip(&tar(&members)))]);
    let graph = run(&scenario).await;
    assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
    assert_fetched_once(&graph);
}

#[tokio::test]
async fn a_member_the_extension_policy_rejects_fails_the_job_at_any_depth() {
    let rejected = |posts: Vec<Post>| Scenario::new(posts).unacceptable(&["exe"]).failing_job();
    let member = || vec![("beacon.exe", payload(2 * ARTICLE + 3, 75))];
    let cases = [
        // A posted file, refused at the root before any of it is fetched.
        (
            vec![Post::plain("beacon.exe", payload(ARTICLE, 75))],
            "beacon.exe",
        ),
        // A member of an archive posted at the root.
        (
            vec![Post::plain("lantern.tar", tar(&member()))],
            "beacon.exe",
        ),
        // The same member two deep, inside a tar inside a gzip.
        (
            vec![Post::plain("lantern.tar.gz", gzip(&tar(&member())))],
            "beacon.exe",
        ),
    ];
    for (posts, name) in cases {
        let graph = run(&rejected(posts)).await;
        assert_eq!(
            graph.failure.as_deref(),
            Some(format!("unwanted extension '.exe' in '{name}'").as_str()),
            "{:?}",
            graph.status
        );
        assert_eq!(graph.failure_cause, Some(JobFailureCode::UnwantedContent));
        // Counted once, under its own reason.
        assert_eq!(graph.rejections, [0, 0, 0, 0, 0, 0, 1]);
        assert!(graph.files.is_empty(), "{:?}", graph.files.keys());
    }
}

#[tokio::test]
async fn a_member_the_policy_allows_is_untouched() {
    let members = vec![
        ("exe.bin", payload(2 * ARTICLE + 3, 76)),
        ("beacon.exe.bin", payload(ARTICLE + 1, 77)),
    ];
    let scenario = Scenario::new(vec![Post::plain("lantern.tar.gz", gzip(&tar(&members)))])
        .unacceptable(&["exe"]);
    let graph = run(&scenario).await;
    assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
    for (name, bytes) in &members {
        let delivered = graph
            .files
            .iter()
            .find(|(path, _)| path.rsplit('/').next() == Some(*name));
        assert!(
            delivered.is_some_and(|(_, delivered)| delivered == bytes),
            "{name}: {:?}",
            graph.files.keys()
        );
    }
}

// A stored policy that does not parse is no reason to hold a job: the job is
// judged by the default unacceptable extensions and the default action,
// which deletes only the unwanted files, not the operator's list, and the
// stored value is left as it is.
#[tokio::test]
async fn a_job_whose_policy_does_not_parse_is_judged_by_the_default() {
    let refused = vec![
        vec![Post::plain("beacon.exe", payload(ARTICLE, 75))],
        vec![Post::plain(
            "lantern.tar",
            tar(&[("beacon.exe", payload(2 * ARTICLE + 3, 75))]),
        )],
    ];
    for posts in refused {
        let scenario = Scenario::new(posts).unacceptable(&["iso"]).policy_corrupt();
        let graph = run(&scenario).await;
        assert!(
            graph
                .failure
                .as_deref()
                .is_some_and(|why| why.ends_with("removed for an unwanted extension: beacon.exe")),
            "{:?}",
            graph.status
        );
        assert!(graph.files.is_empty(), "{:?}", graph.files.keys());
    }

    // The operator's list would refuse it; the default does not.
    let body = payload(2 * ARTICLE + 3, 76);
    let scenario = Scenario::new(vec![Post::plain(
        "lantern.tar",
        tar(&[("disc.iso", body.clone())]),
    )])
    .unacceptable(&["iso"])
    .policy_corrupt();
    let mut stored = None;
    let graph = run_then(&scenario, async |pipeline, _| {
        stored = database(pipeline).get_setting(SETTINGS_KEY).unwrap();
    })
    .await;
    assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
    assert!(
        graph
            .files
            .iter()
            .any(|(path, bytes)| path.ends_with("disc.iso") && *bytes == body),
        "{:?}",
        graph.files.keys()
    );
    assert_eq!(stored.as_deref(), Some(super::harness::CORRUPT_POLICY));
}

// A restored job is judged as one built fresh: a stored policy that does not
// parse is the default there too. The refused name comes out of the archive
// only after the run has restarted.
#[tokio::test]
async fn a_restored_job_whose_policy_does_not_parse_is_judged_by_the_default() {
    let scenario = Scenario::new(vec![Post::plain(
        "lantern.tar",
        tar(&[
            ("lantern.bin", payload(4 * ARTICLE, 74)),
            ("beacon.exe", payload(ARTICLE, 75)),
        ]),
    )])
    .unacceptable(&["iso"])
    .policy_corrupt();
    let restarted = run_restarting(&scenario).await;
    assert!(restarted.restarts > 0, "the run restarted");
    assert_eq!(
        restarted.status,
        Some(JobStatus::Failed {
            error: crate::jobs::job_failure::JobFailure::unwanted_content(
                "no usable file was delivered whole; removed for an unwanted extension: beacon.exe"
            )
        })
    );
    assert!(restarted.files.is_empty(), "{:?}", restarted.files.keys());
}

// A pipeline starts on stored settings that do not parse, and its scripts are
// admitted as under the defaults. The value stays as stored.
#[tokio::test]
async fn a_pipeline_starts_on_stored_settings_that_do_not_parse() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (pipeline, _, _) = new_direct_pipeline(&temp_dir).await;
    let refused_by_default = refresh_admission_hint(database(&pipeline)).unwrap();
    database(&pipeline)
        .set_setting(SETTINGS_KEY, super::harness::CORRUPT_POLICY)
        .unwrap();
    retire_pipeline_database(pipeline).await;

    let (pipeline, _, _) = new_direct_pipeline(&temp_dir).await;
    assert_eq!(
        refresh_admission_hint(database(&pipeline)).unwrap(),
        refused_by_default
    );
    assert_eq!(
        database(&pipeline).post_processing_settings().unwrap(),
        Default::default()
    );
    assert_eq!(
        database(&pipeline)
            .get_setting(SETTINGS_KEY)
            .unwrap()
            .as_deref(),
        Some(super::harness::CORRUPT_POLICY)
    );
    retire_pipeline_database(pipeline).await;
}

#[tokio::test]
async fn a_job_restarted_mid_extraction_keeps_counting_its_bytes() {
    let body = payload(40 * ARTICLE, 78);
    let scenario =
        Scenario::new(vec![Post::plain("ember.bin.xz", xz(&body))]).limits(limits(|limits| {
            limits.max_job_bytes = body.len() as u64 - 1
        }));
    let whole = run(&scenario).await;
    assert_refused(&whole, "job_bytes");
    let restarted = run_restarting(&scenario).await;
    assert!(restarted.restarts > 0, "the run restarted");
    assert!(
        matches!(
            &restarted.status,
            Some(JobStatus::Failed { error })
                if error.to_string().starts_with("WEAVER_EXTRACTION_REJECTED[job_bytes]: ")
        ),
        "{:?}",
        restarted.status
    );
    assert!(restarted.files.is_empty(), "{:?}", restarted.files.keys());
}

const MIB: u64 = 1024 * 1024;
// The article a breadth post is cut into: a few dozen of them carry it.
const FRAME: usize = 64 * 1024;
// The breadth a restarted row runs, and the article it is cut into: the run
// restarts after every one.
const BREADTH_RESTARTED: usize = 3;
const RESTARTED_FRAME: usize = 1024;

// A breadth post, `lantern.rar`: `width` stored RARs, each holding `width`
// more, `levels` deep, and each innermost one holding one leaf of one byte.
// Every name is the only one of it in the tree, so every leaf is delivered
// under its own.
struct Breadth {
    post: Vec<u8>,
    leaves: Vec<(String, Vec<u8>)>,
    // Every RAR below the post and every leaf.
    entries: u64,
}

fn breadth(width: usize, levels: usize) -> Breadth {
    fn level(
        path: &str,
        depth: usize,
        shape: (usize, usize),
        leaves: &mut Vec<(String, Vec<u8>)>,
    ) -> Vec<u8> {
        let (width, levels) = shape;
        let (names, bodies): (Vec<String>, Vec<Vec<u8>>) = if depth == levels {
            let leaf = (format!("e{path}.bin"), vec![leaves.len() as u8]);
            leaves.push(leaf.clone());
            (vec![leaf.0], vec![leaf.1])
        } else {
            (0..width)
                .map(|index| {
                    let path = format!("{path}{index}");
                    let bytes = level(&path, depth + 1, shape, leaves);
                    (format!("a{path}.rar"), bytes)
                })
                .unzip()
        };
        let members: Vec<(&str, Vec<u8>)> = names.iter().map(String::as_str).zip(bodies).collect();
        multi_member_store_set(&members, 1).remove(0).1
    }
    let mut leaves = Vec::new();
    let post = level("", 0, (width, levels), &mut leaves);
    let rars: u64 = (1..=levels as u32)
        .map(|depth| (width as u64).pow(depth))
        .sum();
    Breadth {
        post,
        entries: rars + leaves.len() as u64,
        leaves,
    }
}

fn breadth_scenario(post: &[u8], edit: impl FnOnce(&mut ExtractionLimits)) -> Scenario {
    Scenario::new(vec![Post::plain("lantern.rar", post.to_vec())])
        .framed(FRAME)
        .limits(limits(edit))
}

fn assert_leaves(files: &std::collections::BTreeMap<String, Vec<u8>>, breadth: &Breadth) {
    assert_eq!(files.len(), breadth.leaves.len(), "delivered files");
    for (name, bytes) in &breadth.leaves {
        assert!(
            files.get(&format!("lantern beacon/{name}")) == Some(bytes),
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_breadth_post_past_the_memory_limit_fails_naming_memory() {
    // Ten RARs a level, four deep: far fewer entries than the limit, and
    // what their namespaces keep resident passes a MiB long before the
    // last is announced.
    let breadth = breadth(10, 4);
    assert!(breadth.entries < 100_000, "{}", breadth.entries);
    let scenario = breadth_scenario(&breadth.post, |limits| limits.max_memory_bytes = MIB);
    let graph = run(&scenario).await;
    assert_refused(&graph, "memory");
    let failure = graph.failure.as_deref().unwrap_or_default();
    assert!(
        failure.starts_with("WEAVER_EXTRACTION_REJECTED[memory]: members hold ")
            && failure.ends_with(&format!(" bytes resident, limit is {MIB}")),
        "{failure}"
    );
}

#[tokio::test]
async fn a_breadth_post_one_entry_past_the_entry_limit_fails_naming_entries() {
    let breadth = breadth(5, 4);
    let limit = breadth.entries - 1;
    let scenario = breadth_scenario(&breadth.post, |limits| limits.max_entries = limit);
    let graph = run(&scenario).await;
    assert_refused(&graph, "entries");
    assert!(
        graph
            .failure
            .as_deref()
            .is_some_and(|failure| failure.ends_with(&format!(
                "archive contains {} entries, limit is {limit}",
                breadth.entries
            ))),
        "{:?}",
        graph.failure
    );
}

#[tokio::test]
async fn a_breadth_post_under_its_limits_delivers_every_leaf() {
    let breadth = breadth(5, 4);
    let graph = run(&breadth_scenario(&breadth.post, |_| {})).await;
    assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
    assert_leaves(&graph.files, &breadth);
}

#[tokio::test]
async fn a_breadth_post_restarted_counts_its_entries_and_resident_bytes_as_before() {
    let breadth = breadth(BREADTH_RESTARTED, 4);
    let at = |entries: u64, resident: u64| {
        breadth_scenario(&breadth.post, |limits| {
            limits.max_entries = entries;
            limits.max_memory_bytes = resident;
        })
        .framed(RESTARTED_FRAME)
    };
    let whole = run(&at(breadth.entries, 4 * GIB)).await;
    assert!(whole.completed(), "{:?} {:?}", whole.status, whole.failure);
    // What the namespaces kept, summed from the tree: the job is held to it
    // exactly, uninterrupted and restarted.
    let resident = whole.graph().resident;
    let exact = run(&at(breadth.entries, resident)).await;
    assert!(exact.completed(), "{:?} {:?}", exact.status, exact.failure);
    let restarted = run_restarting(&at(breadth.entries, resident)).await;
    assert!(restarted.restarts > 0, "the run restarted");
    assert_eq!(restarted.status, Some(JobStatus::Complete));
    assert_leaves(&restarted.files, &breadth);
    for (scenario, reason) in [
        (at(breadth.entries - 1, resident), "entries"),
        (at(breadth.entries, resident - 1), "memory"),
    ] {
        let restarted = run_restarting(&scenario).await;
        assert!(restarted.restarts > 0, "the run restarted");
        assert!(
            matches!(
                &restarted.status,
                Some(JobStatus::Failed { error })
                    if error.to_string().starts_with(&format!("WEAVER_EXTRACTION_REJECTED[{reason}]: "))
            ),
            "{reason}: {:?}",
            restarted.status
        );
        assert!(restarted.files.is_empty(), "{:?}", restarted.files.keys());
    }
}

// A TAR holding one stored 7z `copies` times, each under a name of its own,
// posted as `lantern.tar`. Every copy after the first is another posting of
// the first, folded into it; its record is still an entry the TAR holds.
fn copies_scenario(copies: usize, edit: impl FnOnce(&mut ExtractionLimits)) -> Scenario {
    let archive = super::sevenz::container(
        sevenz_turbo::EncoderConfiguration::new(sevenz_turbo::EncoderMethod::COPY),
        None,
    );
    let names: Vec<String> = (0..copies)
        .map(|index| format!("ember{index}.7z"))
        .collect();
    let members: Vec<(&str, Vec<u8>)> = names
        .iter()
        .map(|name| (name.as_str(), archive.clone()))
        .collect();
    Scenario::new(vec![Post::plain("lantern.tar", tar(&members))]).limits(limits(edit))
}

// The 7z's members, once each, every byte as written.
fn assert_sevenz_members(graph: &super::harness::Outcome) {
    assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
    let expected = super::sevenz::members();
    assert_eq!(
        graph.files.len(),
        expected.len(),
        "{:?}",
        graph.files.keys()
    );
    for (name, bytes) in expected {
        assert!(
            graph.files.get(&super::sevenz::delivered(name)) == Some(&bytes),
            "{name}: {:?}",
            graph.files.keys()
        );
    }
}

// Six copies are six entries of the TAR, beside the 7z's two members: eight
// entries, as six distinct files and two members would be. One entry under
// that the job is refused; at it the copies fold and the members come out.
#[tokio::test]
async fn copies_of_one_archive_count_as_the_entries_they_are() {
    let entries = 6 + super::sevenz::members().len() as u64;
    let refused = run(&copies_scenario(6, |limits| {
        limits.max_entries = entries - 1
    }))
    .await;
    assert_refused(&refused, "entries");
    assert!(
        refused
            .failure
            .as_deref()
            .is_some_and(|failure| failure.ends_with(&format!(
                "archive contains {entries} entries, limit is {}",
                entries - 1
            ))),
        "{:?}",
        refused.failure
    );
    let at = run(&copies_scenario(6, |limits| limits.max_entries = entries)).await;
    assert_sevenz_members(&at);
}

// Fifty copies of one archive in a TAR, under the default limits: they fold
// into the first and its members come out once.
#[tokio::test]
async fn fifty_copies_of_one_archive_complete_under_the_default_limits() {
    let graph = run(&copies_scenario(50, |_| {})).await;
    assert_sevenz_members(&graph);
    assert_fetched_once(&graph);
}

// The unwanted extension action. Under "delete only unwanted files" a file
// with a listed extension, posted or unpacked, is left out of the delivery
// and the rest is delivered: the job ends partial, failed when nothing
// usable is left. A member whose name is listed is never opened as an
// archive, whatever its bytes, under either action.
mod unwanted {
    use super::super::harness::{Outcome, kinds};
    use super::*;
    use std::collections::BTreeSet;
    use weaver_server_composition::post_processing::model::UnwantedExtensionAction;

    const FOLDER: &str = "lantern beacon";

    fn delivered(name: &str) -> String {
        format!("{FOLDER}/{name}")
    }

    fn rar(entries: &[(&str, Vec<u8>)]) -> Vec<u8> {
        multi_member_store_set(entries, 1).remove(0).1
    }

    fn deleting(posts: Vec<Post>) -> Scenario {
        Scenario::new(posts)
            .unacceptable(&["exe"])
            .setup(|pipeline| {
                database(pipeline)
                    .save_unwanted_extension_action(UnwantedExtensionAction::DeleteFiles)
                    .unwrap();
                // As after the list's save: the runtime works the scripts gate
                // out at startup, so the job does not wait on it.
                refresh_admission_hint(database(pipeline)).unwrap();
            })
    }

    fn failing(posts: Vec<Post>) -> Scenario {
        Scenario::new(posts).unacceptable(&["exe"]).failing_job()
    }

    fn names(graph: &Outcome) -> BTreeSet<String> {
        graph.files.keys().cloned().collect()
    }

    fn reason(graph: &Outcome) -> Option<String> {
        graph
            .history
            .as_ref()
            .and_then(|row| row.error_message.clone())
    }

    fn candle() -> Vec<u8> {
        payload(2 * ARTICLE + 3, 81)
    }

    fn lantern() -> Vec<u8> {
        payload(2 * ARTICLE + 5, 82)
    }

    // `setup.exe` whose bytes are a stored RAR holding `candle.mkv`.
    fn setup() -> Vec<u8> {
        rar(&[("candle.mkv", candle())])
    }

    #[tokio::test]
    async fn delete_leaves_out_unwanted_files_posted_and_unpacked_and_ends_partial() {
        let posts = vec![
            Post::plain("lantern.mkv", lantern()),
            Post::plain("beacon.exe", payload(ARTICLE + 7, 83)),
            Post::plain(
                "ember.rar",
                rar(&[
                    ("ember.mkv", payload(2 * ARTICLE + 1, 84)),
                    ("cinder.exe", payload(ARTICLE + 9, 85)),
                ]),
            ),
        ];
        let graph = run(&deleting(posts)).await;
        assert_eq!(
            graph.status,
            Some(JobStatus::Partial),
            "{:?} {:?}",
            graph.failure,
            graph.graph().delivery
        );
        assert_eq!(
            names(&graph),
            BTreeSet::from([delivered("ember.mkv"), delivered("lantern.mkv")])
        );
        assert_eq!(graph.files[&delivered("lantern.mkv")], lantern());
        assert_eq!(
            reason(&graph).as_deref(),
            Some("delivered in part; removed for an unwanted extension: beacon.exe, cinder.exe")
        );
    }

    // A job ends by the action it started with. Saved as "fail job" once
    // the job was ruled under "delete only unwanted files", just before its
    // move, the change does not fail the job at the move: the unwanted file
    // is removed, the rest delivered, and the job ends partial.
    #[tokio::test]
    async fn an_action_saved_while_the_job_runs_leaves_it_on_the_one_it_started_with() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let saved = std::sync::Arc::new(AtomicBool::new(false));
        let hooked = std::sync::Arc::clone(&saved);
        let scenario = Scenario::new(vec![
            Post::plain("lantern.mkv", lantern()),
            Post::plain("beacon.exe", payload(ARTICLE + 7, 83)),
        ])
        .unacceptable(&["exe"])
        .setup(move |pipeline| {
            database(pipeline)
                .save_unwanted_extension_action(UnwantedExtensionAction::DeleteFiles)
                .unwrap();
            refresh_admission_hint(database(pipeline)).unwrap();
            let (db, saved) = (database(pipeline).clone(), std::sync::Arc::clone(&hooked));
            before_first_move(pipeline, move || {
                db.save_unwanted_extension_action(UnwantedExtensionAction::FailJob)
                    .unwrap();
                saved.store(true, Ordering::SeqCst);
            });
        });
        let graph = run(&scenario).await;
        assert!(
            saved.load(Ordering::SeqCst),
            "the action changed before the move"
        );
        assert_eq!(
            graph.status,
            Some(JobStatus::Partial),
            "{:?} {:?}",
            graph.failure,
            graph.graph().delivery
        );
        assert_eq!(names(&graph), BTreeSet::from([delivered("lantern.mkv")]));
        assert_eq!(
            reason(&graph).as_deref(),
            Some("delivered in part; removed for an unwanted extension: beacon.exe")
        );
    }

    #[tokio::test]
    async fn delete_with_nothing_but_unwanted_files_fails() {
        let graph = run(&deleting(vec![Post::plain(
            "beacon.exe",
            payload(ARTICLE + 7, 83),
        )]))
        .await;
        assert_eq!(
            graph.status,
            Some(JobStatus::Failed {
                error: crate::jobs::job_failure::JobFailure::unwanted_content(
                    "no file was delivered whole; removed for an unwanted extension: beacon.exe"
                )
            })
        );
        assert!(graph.files.is_empty(), "{:?}", graph.files.keys());
    }

    #[tokio::test]
    async fn delete_with_no_unwanted_file_completes() {
        let graph = run(&deleting(vec![Post::plain("lantern.mkv", lantern())])).await;
        assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
        assert_eq!(names(&graph), BTreeSet::from([delivered("lantern.mkv")]));
        assert_eq!(reason(&graph), None);
    }

    // `setup.exe` holds a RAR's bytes. Listed, it is never opened: the fail
    // action fails the job by its name, and the delete action removes it
    // whole, at the root and inside an outer RAR. Off the list it is
    // unpacked at the root as any RAR is, and kept packed inside, where its
    // name says no archive and a file of the release's own sits beside it.
    #[tokio::test]
    async fn a_listed_name_with_archive_bytes_is_never_opened() {
        let at_root = || {
            vec![
                Post::plain("lantern.mkv", lantern()),
                Post::plain("setup.exe", setup()),
            ]
        };
        let inside = || {
            vec![Post::plain(
                "ember.rar",
                rar(&[("lantern.mkv", lantern()), ("setup.exe", setup())]),
            )]
        };
        for posts in [at_root(), inside()] {
            let graph = run(&failing(posts)).await;
            assert_eq!(
                graph.failure.as_deref(),
                Some("unwanted extension '.exe' in 'setup.exe'"),
                "{:?}",
                graph.status
            );
            assert!(graph.files.is_empty(), "{:?}", graph.files.keys());
        }
        for (posts, outer) in [(at_root(), false), (inside(), true)] {
            let graph = run(&deleting(posts)).await;
            assert_eq!(
                graph.status,
                Some(JobStatus::Partial),
                "{:?} {:?}",
                graph.failure,
                graph.graph().delivery
            );
            assert_eq!(names(&graph), BTreeSet::from([delivered("lantern.mkv")]));
            assert_eq!(
                reason(&graph).as_deref(),
                Some("delivered in part; removed for an unwanted extension: setup.exe")
            );
            // No RAR was opened at the root; inside, only the outer one:
            // `candle.mkv`, which `setup.exe` holds, never came out.
            assert_eq!(
                kinds(&graph).contains(&"rar_store"),
                outer,
                "{:?}",
                kinds(&graph)
            );
        }
        // Off the list, at the root it is unpacked as any RAR is. Inside the
        // outer RAR, beside a file of the release's own under a name that
        // says no archive, it is no layer of the release: it is delivered as
        // posted, still packed.
        for (posts, opened) in [(at_root(), true), (inside(), false)] {
            let graph = run(&Scenario::new(posts).unacceptable(&["iso"])).await;
            assert!(graph.completed(), "{:?} {:?}", graph.status, graph.failure);
            let (name, held) = if opened {
                ("/candle.mkv", candle())
            } else {
                ("/setup.exe", setup())
            };
            assert!(
                graph
                    .files
                    .iter()
                    .any(|(path, bytes)| path.ends_with(name) && *bytes == held),
                "{:?}",
                graph.files.keys()
            );
        }
    }

    // The list changes across a restart: the run before it saves `first`,
    // every run after it `then`, each with `action`. The job goes down once,
    // after the first article of `setup.exe`, whose bytes are a RAR holding
    // `candle.mkv`, so its front has said what it is under `first`.
    async fn relisted(
        first: &'static [&'static str],
        then: &'static [&'static str],
        action: UnwantedExtensionAction,
    ) -> super::super::restart::Restarted {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let runs = std::sync::Arc::new(AtomicUsize::new(0));
        let scenario = Scenario::new(vec![
            Post::plain("setup.exe", setup()),
            Post::plain("lantern.mkv", lantern()),
        ])
        .setup(move |pipeline| {
            let list = if runs.fetch_add(1, Ordering::SeqCst) == 0 {
                first
            } else {
                then
            };
            database(pipeline)
                .save_unacceptable_extensions(list.iter().map(|ext| ext.to_string()).collect())
                .unwrap();
            database(pipeline)
                .save_unwanted_extension_action(action)
                .unwrap();
            refresh_admission_hint(database(pipeline)).unwrap();
        });
        super::super::restart::run_restarting_at(
            &scenario,
            &mut |_| {},
            super::super::restart::Down::Crash,
            &|nth| nth == 1,
        )
        .await
    }

    fn file_names(files: &std::collections::BTreeMap<String, Vec<u8>>) -> BTreeSet<String> {
        files.keys().cloned().collect()
    }

    // What a restored job does today when the list changed while it was
    // down, recorded as it stands for a ruling, not as a rule. The tree is
    // rebuilt with the objects its checkpoint holds and the restored writer
    // and tree read the new list; every restored name waits to be judged
    // again at the first completion check.
    #[tokio::test]
    async fn a_list_changed_across_a_restart_as_it_stands_today() {
        let both = BTreeSet::from([delivered("candle.mkv"), delivered("lantern.mkv")]);

        // Opened before the restart, listed after it. The restored RAR stays
        // open: what it holds is delivered and the job completes.
        let restarted = relisted(&[], &["exe"], UnwantedExtensionAction::DeleteFiles).await;
        assert_eq!(restarted.restarts, 1);
        assert_eq!(restarted.status, Some(JobStatus::Complete));
        assert_eq!(file_names(&restarted.files), both);
        assert!(restarted.graph.kinds.contains("rar_store"));
        // Under the fail action the restored name is judged again by the new
        // list, and fails the job, though it was opened.
        let restarted = relisted(&[], &["exe"], UnwantedExtensionAction::FailJob).await;
        assert_eq!(restarted.restarts, 1);
        assert_eq!(
            restarted.status,
            Some(JobStatus::Failed {
                error: crate::jobs::job_failure::JobFailure::unwanted_content(
                    "unwanted extension '.exe' in 'setup.exe'"
                )
            })
        );
        assert!(restarted.files.is_empty());

        // A leaf before the restart, off the list after it. The restore reads
        // its front again and, unlisted now, it opens.
        let restarted = relisted(&["exe"], &[], UnwantedExtensionAction::DeleteFiles).await;
        assert_eq!(restarted.restarts, 1);
        assert_eq!(restarted.status, Some(JobStatus::Complete));
        assert_eq!(file_names(&restarted.files), both);
        assert!(restarted.graph.kinds.contains("rar_store"));
        // Under the fail action the job fails on the name before anything
        // is fetched, so it never restarts.
        let restarted = relisted(&["exe"], &[], UnwantedExtensionAction::FailJob).await;
        assert_eq!(restarted.restarts, 0);
        assert_eq!(
            restarted.status,
            Some(JobStatus::Failed {
                error: crate::jobs::job_failure::JobFailure::unwanted_content(
                    "unwanted extension '.exe' in 'setup.exe'"
                )
            })
        );
    }
}
