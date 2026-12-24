// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::fixtures::{TRACKER, parse_single, parse_with, single_file_info, v1_resume};
use super::writer::{Ben, ints, text, texts};
use crate::{ContentLayout, ResumeKey, SkipReason, SkippedKey, SkippedName, TorrentState};

/// Every key that fills a field, with a value of another type.
fn settings() -> Vec<(&'static str, ResumeKey, Ben)> {
    let one = || Ben::Int(1);
    let of_text = |name, key| (name, key, text("1"));
    vec![
        of_text("active_time", ResumeKey::ActiveTime),
        of_text("added_time", ResumeKey::AddedTime),
        of_text("auto_managed", ResumeKey::AutoManaged),
        of_text("completed_time", ResumeKey::CompletedTime),
        of_text("download_rate_limit", ResumeKey::DownloadRateLimit),
        of_text("paused", ResumeKey::Paused),
        of_text(
            "qBt-firstLastPiecePriority",
            ResumeKey::QbtFirstLastPiecePriority,
        ),
        of_text("qBt-hasRootFolder", ResumeKey::QbtHasRootFolder),
        of_text(
            "qBt-inactiveSeedingTimeLimit",
            ResumeKey::QbtInactiveSeedingTimeLimit,
        ),
        of_text("qBt-seedingTimeLimit", ResumeKey::QbtSeedingTimeLimit),
        of_text("seed_mode", ResumeKey::SeedMode),
        of_text("seeding_time", ResumeKey::SeedingTime),
        of_text("sequential_download", ResumeKey::SequentialDownload),
        of_text("super_seeding", ResumeKey::SuperSeeding),
        of_text("total_downloaded", ResumeKey::TotalDownloaded),
        of_text("total_uploaded", ResumeKey::TotalUploaded),
        of_text("upload_rate_limit", ResumeKey::UploadRateLimit),
        ("qBt-category", ResumeKey::QbtCategory, one()),
        ("qBt-contentLayout", ResumeKey::QbtContentLayout, one()),
        ("qBt-downloadPath", ResumeKey::QbtDownloadPath, one()),
        ("qBt-name", ResumeKey::QbtName, one()),
        ("qBt-savePath", ResumeKey::QbtSavePath, one()),
        (
            "qBt-shareLimitAction",
            ResumeKey::QbtShareLimitAction,
            one(),
        ),
        ("qBt-shareLimitsMode", ResumeKey::QbtShareLimitsMode, one()),
        ("qBt-ratioLimit", ResumeKey::QbtRatioLimit, ints(&[1])),
        ("file_priority", ResumeKey::FilePriority, texts(&["0"])),
        ("mapped_files", ResumeKey::MappedFiles, ints(&[1])),
        ("qBt-tags", ResumeKey::QbtTags, text("a")),
        ("url-list", ResumeKey::UrlList, text(TRACKER)),
        ("trackers", ResumeKey::Trackers, texts(&[TRACKER])),
        ("trees", ResumeKey::Trees, ints(&[1])),
    ]
}

#[test]
fn a_setting_of_the_wrong_type_reads_as_if_absent_and_is_listed() {
    let plain = parse_single(&v1_resume(&single_file_info())).unwrap();
    assert!(plain.skipped.is_empty());
    for (name, key, value) in settings() {
        let mut read = parse_with(name, value).unwrap();
        let skipped = std::mem::take(&mut read.skipped);
        assert_eq!(
            skipped,
            [SkippedKey {
                key: SkippedName::Known(key),
                reason: SkipReason::WrongType,
            }]
        );
        assert_eq!(read, plain, "{name}");
    }
}

#[test]
fn one_wrong_item_leaves_out_the_whole_list() {
    let mixed = Ben::List(vec![texts(&[TRACKER]), ints(&[1])]);
    let read = parse_with("trackers", mixed).unwrap();
    assert!(read.trackers.is_empty());
    assert_eq!(read.skipped[0].reason, SkipReason::WrongType);
}

#[test]
fn a_layout_of_the_wrong_type_gives_way_to_the_older_flag() {
    let saved = v1_resume(&single_file_info())
        .with("qBt-contentLayout", Ben::Int(1))
        .with("qBt-hasRootFolder", Ben::Int(1));
    let read = parse_single(&saved).unwrap();
    assert_eq!(read.content_layout, ContentLayout::Original);
}

#[test]
fn the_other_settings_are_read_all_the_same() {
    let saved = v1_resume(&single_file_info())
        .with("paused", text("1"))
        .with("auto_managed", Ben::Int(0))
        .with("qBt-category", text("isos"));
    let read = parse_single(&saved).unwrap();
    // An absent `paused` is a set one.
    assert_eq!(read.state, TorrentState::Stopped);
    assert_eq!(read.category.as_deref(), Some("isos"));
}

#[test]
fn piece_state_of_the_wrong_type_is_listed_as_piece_state() {
    let read = parse_with("pieces", Ben::Int(1)).unwrap();
    assert!(!read.have_all);
    assert_eq!(read.skipped[0].reason, SkipReason::PieceState);
}
