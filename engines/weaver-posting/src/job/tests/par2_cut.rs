// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How the PAR2 files a job makes are cut into articles: at their recovery
// packets, or, for a job recorded so, at the fixed article size; and that a
// resumed job cuts them as it did before.

use std::ops::Range;

use super::resume::{Settle, resumable, stopped_at_reply};
use super::*;
use crate::geometry::FileParts;
use crate::resume::{decode_plan, encode_plan};

const RECOVERY_EXTRA: u64 = 68;

// A job over the 14.2 set with as many recovery blocks as input blocks, so
// its volumes hold one block and several, its slice `articles` articles.
fn planned(root: &Path, articles: u64, cut: CutStyle) -> JobPlan {
    let files = make_set(root);
    let mut job_settings = settings(Obfuscation::None);
    job_settings.recovery = Recovery::Par2;
    job_settings.recovery_percent = 100;
    job_settings.par2_cut = cut;
    job_settings.lane_count = 1;
    job_settings.check = false;
    job_settings.keep_staging = true;
    let mut plan = plan_job("set", root, &[PathBuf::from("set")], job_settings).unwrap();
    let shape = plan.par2.as_mut().unwrap();
    shape.slice_bytes = articles * MIN_ARTICLE_BYTES;
    shape.input_blocks = files
        .iter()
        .map(|(_, data)| (data.len() as u64).div_ceil(shape.slice_bytes) as u32)
        .sum();
    assert!(shape.volumes.iter().any(|&blocks| blocks > 1), "{shape:?}");
    plan
}

// The bytes of its file each article of each PAR2 file carries, by the
// file's name, as the NZB lists them and the articles state them.
fn par2_ranges(nzb: &[u8], state: &ServerState) -> Vec<(String, u64, Vec<Range<u64>>)> {
    let parsed = parse_nzb(nzb).unwrap();
    let mut files = Vec::new();
    for file in &parsed.files {
        let name = file.filename().unwrap().to_owned();
        if !name.ends_with(".par2") {
            continue;
        }
        let count = file.segments.len() as u32;
        let mut size = 0;
        let mut ranges = Vec::new();
        for (at, segment) in file.segments.iter().enumerate() {
            assert_eq!(segment.number, at as u32 + 1);
            let (body, _) = &state.store[segment.message_id()];
            let mut decoded = vec![0; weaver_yenc::max_decoded_len(body.len())];
            let result = weaver_yenc::decode(body, &mut decoded).unwrap();
            let stated = &result.metadata;
            size = stated.size;
            let range = match (stated.begin, stated.end) {
                (Some(begin), Some(end)) => {
                    assert_eq!(
                        (stated.part, stated.total),
                        (Some(at as u32 + 1), Some(count))
                    );
                    begin - 1..end
                }
                _ => {
                    assert_eq!(count, 1);
                    0..size
                }
            };
            assert_eq!(range.end - range.start, result.bytes_written as u64);
            ranges.push(range);
        }
        files.push((name, size, ranges));
    }
    files
}

// The recovery packets of the rebuilt PAR2 file `path`.
fn recovery_packets(path: &Path, slice: u64) -> Vec<Range<u64>> {
    let size = std::fs::metadata(path).unwrap().len();
    recovery_starts(&LocalFiles::anywhere(), path, size)
        .unwrap()
        .into_iter()
        .map(|start| start..start + slice + RECOVERY_EXTRA)
        .collect()
}

#[test]
fn a_lost_article_of_a_par2_file_touches_one_recovery_packet() {
    for articles in [1, 2] {
        let root = dir("par2-cut");
        let staging = dir("par2-cut-staging");
        let out = dir("par2-cut-out");
        let plan = planned(&root.0, articles, CutStyle::Par2PacketAligned);
        let shape = plan.par2.clone().unwrap();
        let harness = Harness::new(Script::default(), 1);
        let posted = run(&harness, &plan, &options(&staging.0))
            .outcome
            .expect("the job is posted");
        let state = harness.server.lock();
        rebuild(&posted.nzb, &state, &out.0, false);
        let files = par2_ranges(&posted.nzb, &state);
        assert_eq!(files.len(), 1 + shape.volumes.len());
        let mut blocks = 0;
        for (name, size, ranges) in files {
            assert_eq!(ranges[0].start, 0, "{name}");
            assert_eq!(ranges.last().unwrap().end, size, "{name}");
            assert!(ranges.windows(2).all(|pair| pair[0].end == pair[1].start));
            let packets = recovery_packets(&out.0.join(&name), shape.slice_bytes);
            blocks += packets.len();
            for packet in &packets {
                assert!(
                    ranges.iter().any(|range| range.start == packet.start),
                    "{name}: a recovery packet at {} starts no article",
                    packet.start
                );
            }
            for range in &ranges {
                let touched = packets
                    .iter()
                    .filter(|packet| packet.start < range.end && range.start < packet.end)
                    .count();
                assert!(touched <= 1, "{name}: {range:?} touches {touched}");
            }
            if !packets.is_empty() {
                assert_eq!(
                    ranges.len() as u64,
                    packets.len() as u64 * articles,
                    "{name}"
                );
            }
        }
        assert_eq!(blocks, shape.recovery_blocks as usize);
        drop(state);

        // The set, rebuilt from those articles, verifies the files.
        place(&out.0, ["sub/multi.bin"]);
        let outcome = Par2Repairer::new(Par2RepairerOptions::new(
            out.0.clone(),
            vec![out.0.join("set.par2")],
        ))
        .verify_or_repair()
        .unwrap();
        assert_eq!(outcome.status, Par2RepairStatus::Verified);
    }
}

// The cuts of a file's articles under `cut`, from the rebuilt file.
fn expected_ranges(path: &Path, cut: CutStyle) -> Vec<Range<u64>> {
    let size = std::fs::metadata(path).unwrap().len();
    let parts = match cut {
        CutStyle::Fixed => FileParts::new(size, MIN_ARTICLE_BYTES),
        CutStyle::Par2PacketAligned => FileParts::par2_aligned(
            size,
            MIN_ARTICLE_BYTES,
            &recovery_starts(&LocalFiles::anywhere(), path, size).unwrap(),
        ),
    }
    .unwrap();
    (0..parts.count()).map(|part| parts.range(part)).collect()
}

// Stop a run of `plan` once some of its PAR2 articles are delivered, with
// one still to be answered. Returns the server and the last checkpoint.
fn stopped_in_recovery(
    plan: &JobPlan,
    staging: &Path,
    articles: usize,
) -> (crate::driver::tests::Server, PostCheckpoint) {
    let payload = plan.files.len();
    stopped_at_reply(
        plan,
        staging,
        articles - 1,
        Settle::Interval,
        move |state| {
            state.files[payload..]
                .iter()
                .any(|file| file.delivered.count() > 0)
        },
    )
}

// A job resumed from its saved plan and checkpoint cuts its PAR2 files as it
// did before the stop, whichever cut it was made with, and ends with the NZB
// an uninterrupted run writes, no article sent twice.
#[test]
fn a_resumed_job_cuts_its_par2_files_as_it_did() {
    for cut in [CutStyle::Fixed, CutStyle::Par2PacketAligned] {
        let root = dir("par2-cut-resume");
        let plan = planned(&root.0, 1, cut);
        let whole_staging = dir("par2-cut-whole");
        let whole = Harness::new(Script::default(), 1);
        let expected = run(&whole, &plan, &options(&whole_staging.0))
            .outcome
            .expect("the uninterrupted job is posted")
            .nzb;
        let articles = whole.server.lock().articles;

        let staging = dir("par2-cut-staging");
        let (server, state) = stopped_in_recovery(&plan, &staging.0, articles);
        let loaded = decode_plan(&encode_plan(&plan).unwrap()).unwrap();
        assert_eq!(loaded.settings.par2_cut, cut);
        let second = Harness::on(server, 1);
        let saved = Arc::default();
        let mut resumed = resumable(&staging.0, &saved);
        resumed.resume_from = Some(state);
        let posted = run(&second, &loaded, &resumed)
            .outcome
            .expect("the resumed job is posted");
        assert_eq!(
            String::from_utf8_lossy(&posted.nzb),
            String::from_utf8_lossy(&expected)
        );
        let state = second.server.lock();
        assert_eq!(state.articles, articles, "every part went out once");
        let out = dir("par2-cut-out");
        rebuild(&posted.nzb, &state, &out.0, false);
        for (name, _, ranges) in par2_ranges(&posted.nzb, &state) {
            assert_eq!(ranges, expected_ranges(&out.0.join(&name), cut), "{name}");
        }
    }
}

// A checkpoint taken under one cut is refused under the other: its parts are
// not the parts it recorded.
#[test]
fn a_checkpoint_of_another_cut_is_refused() {
    let root = dir("par2-cut-other");
    let mut plan = planned(&root.0, 1, CutStyle::Par2PacketAligned);
    let whole_staging = dir("par2-cut-whole");
    let whole = Harness::new(Script::default(), 1);
    run(&whole, &plan, &options(&whole_staging.0))
        .outcome
        .expect("the uninterrupted job is posted");
    let articles = whole.server.lock().articles;
    let staging = dir("par2-cut-staging");
    let (server, state) = stopped_in_recovery(&plan, &staging.0, articles);

    plan.settings.par2_cut = CutStyle::Fixed;
    let second = Harness::on(server, 1);
    let saved = Arc::default();
    let mut resumed = resumable(&staging.0, &saved);
    resumed.resume_from = Some(state);
    let outcome = run(&second, &plan, &resumed).outcome;
    assert!(
        matches!(&outcome, Err(JobError::Post(PostJobError::Checkpoint(_)))),
        "{outcome:?}"
    );
}

// A PAR2 file that does not read as whole packets takes the fixed cut, as do
// a job's PAR3 files and every file of a job recorded `Fixed`. One that
// cannot be read fails.
#[test]
fn only_a_par2_file_that_reads_as_packets_is_cut_at_them() {
    let root = dir("par2-cut-scan");
    let plan = planned(&root.0, 1, CutStyle::Par2PacketAligned);
    let staging = dir("par2-cut-scan-staging");
    let files = LocalFiles::new(&staging.0);
    let staged = create_par2(
        &plan.files,
        &Par2Request {
            source: &source_of(&plan),
            staging: &files,
            stem: "set",
            shape: plan.par2.as_ref().unwrap(),
            memory_limit: 16 * 1024 * 1024,
            progress: None,
        },
        &PostCancel::new(),
        &mut |_| {},
    )
    .unwrap();
    let mut volume = staged.last().unwrap().clone();
    let aligned = CutStyle::Par2PacketAligned;
    let starts = aligned_starts(&files, SetKind::Par2, aligned, &volume).unwrap();
    assert!(starts.is_some_and(|starts| starts.len() > 1));
    for (kind, cut) in [
        (SetKind::Par2, CutStyle::Fixed),
        (SetKind::Par3, CutStyle::Fixed),
        (SetKind::Par3, aligned),
    ] {
        assert_eq!(aligned_starts(&files, kind, cut, &volume).unwrap(), None);
    }

    let path = staging.0.join(&volume.name);
    let data = std::fs::read(&path).unwrap();
    let mut wrong_magic = data.clone();
    wrong_magic[0] ^= 0xff;
    let mut bad_length = data.clone();
    bad_length[8] ^= 0x01;
    for bad in [&data[..data.len() - 4], &wrong_magic, &bad_length] {
        std::fs::write(&path, bad).unwrap();
        volume.size = bad.len() as u64;
        assert_eq!(
            aligned_starts(&files, SetKind::Par2, aligned, &volume).unwrap(),
            None
        );
    }
    std::fs::remove_file(&path).unwrap();
    assert!(matches!(
        aligned_starts(&files, SetKind::Par2, aligned, &volume),
        Err(JobError::Recovery(RecoveryError::Read { .. }))
    ));
}
