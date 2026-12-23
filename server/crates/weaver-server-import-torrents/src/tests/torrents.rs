// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::fixtures::{
    PIECE_LENGTH, TRACKER, WEB_SEED, hybrid_info, multi_file_info, parse_single, parse_with,
    resume, single_file_info, torrent, tree_file, v1_hash, v1_resume, v2_hash, v2_info,
};
use super::writer::{Ben, ints, text, texts};
use crate::{
    ContentLayout, FilePriority, Metadata, Ratio, ResumeKey, ShareLimit, ShareLimitAction,
    SkipReason, SkippedKey, SkippedName, TorrentState, parse,
};

fn known(key: ResumeKey, reason: SkipReason) -> SkippedKey {
    SkippedKey {
        key: SkippedName::Known(key),
        reason,
    }
}

fn urls(tiers: &[Vec<crate::TrackerUrl>]) -> Vec<Vec<&str>> {
    tiers
        .iter()
        .map(|tier| tier.iter().map(crate::TrackerUrl::full_url).collect())
        .collect()
}

#[test]
fn a_finished_single_file_torrent() {
    let info = single_file_info();
    let saved = v1_resume(&info)
        .with("active_time", Ben::Int(500))
        .with("added_time", Ben::Int(1_700_000_000))
        .with("auto_managed", Ben::Int(1))
        .with("completed_time", Ben::Int(1_700_000_100))
        .with("download_rate_limit", Ben::Int(-1))
        .with("finished_time", Ben::Int(400))
        .with("paused", Ben::Int(0))
        .with("pieces", Ben::Bytes(vec![0b1110_0000]))
        .with("qBt-category", text(""))
        .with("qBt-contentLayout", text("Original"))
        .with("qBt-firstLastPiecePriority", Ben::Int(1))
        .with("qBt-name", text("My disc"))
        .with("seeding_time", Ben::Int(300))
        .with("sequential_download", Ben::Int(1))
        .with("super_seeding", Ben::Int(1))
        .with("total_downloaded", Ben::Int(32769))
        .with("total_uploaded", Ben::Int(65538))
        .with(
            "trackers",
            Ben::List(vec![
                texts(&[TRACKER, "udp://second.example.test:6969/announce"]),
                texts(&[]),
                texts(&["http://third.example.test/announce"]),
            ]),
        )
        .with("upload_rate_limit", Ben::Int(2048))
        .with("url-list", texts(&[WEB_SEED]));
    let read = parse_single(&saved).unwrap();

    assert_eq!(read.info_hash_v1, Some(v1_hash(&info)));
    assert_eq!(read.info_hash_v2, None);
    assert_eq!(read.metadata, Metadata::Present);
    assert_eq!(read.private, Some(false));
    assert_eq!(read.name.as_deref(), Some("My disc"));
    assert_eq!(read.current_path, "/downloads");
    assert!(read.auto_managed);
    assert_eq!(read.save_path, None);
    assert_eq!(read.download_path, None);
    assert_eq!(read.category, None);
    assert!(read.tags.is_empty());
    assert_eq!(read.content_layout, ContentLayout::Original);
    assert_eq!(read.state, TorrentState::Running);
    assert!(read.sequential && read.first_last_piece_priority && read.super_seeding);
    assert_eq!(read.upload_limit, Some(2048));
    assert_eq!(read.download_limit, None);
    assert_eq!(read.total_uploaded, 65538);
    assert_eq!(read.total_downloaded, 32769);
    assert_eq!(read.active_time, 500);
    assert_eq!(read.seeding_time, 300);
    assert_eq!(read.added_time, Some(1_700_000_000));
    assert_eq!(read.completed_time, Some(1_700_000_100));
    assert!(read.have_all);
    assert_eq!(read.piece_count, Some(3));
    assert_eq!(
        urls(&read.trackers),
        [
            vec![TRACKER, "udp://second.example.test:6969/announce"],
            vec!["http://third.example.test/announce"],
        ]
    );
    assert_eq!(read.url_seeds.len(), 1);
    assert_eq!(read.url_seeds[0].full_url(), WEB_SEED);
    assert_eq!(
        read.skipped,
        [
            known(ResumeKey::FinishedTime, SkipReason::TransientStatistic),
            known(ResumeKey::Pieces, SkipReason::PieceState),
        ]
    );
}

#[test]
fn a_multi_file_torrent_with_renamed_files_and_mixed_priorities() {
    let info = multi_file_info();
    let saved = v1_resume(&info)
        .with("file_priority", ints(&[1, 0, 6, 7, 4, 3]))
        .with("mapped_files", texts(&["", "folder/renamed.mkv.!qB"]))
        .with("pieces", Ben::Bytes(vec![0xff, 0b1000_0000]));
    let read = parse(&saved.write(), Some(&torrent(&info))).unwrap();

    assert_eq!(read.piece_count, Some(10));
    assert!(!read.have_all);
    assert_eq!(
        read.file_priorities,
        [
            FilePriority::Normal,
            FilePriority::DoNotDownload,
            FilePriority::High,
            FilePriority::Maximum,
            FilePriority::Normal,
            FilePriority::Unknown(3),
        ]
    );
    assert_eq!(
        read.renamed_files,
        [None, Some("folder/renamed.mkv.!qB".to_owned())]
    );
}

#[test]
fn a_stopped_torrent_with_its_own_paths_category_and_tags() {
    let saved = v1_resume(&single_file_info())
        .with("auto_managed", Ben::Int(0))
        .with("paused", Ben::Int(1))
        .with("qBt-category", text("linux/isos"))
        .with("qBt-downloadPath", text("/incomplete"))
        .with("qBt-inactiveSeedingTimeLimit", Ben::Int(-1))
        .with("qBt-ratioLimit", Ben::Int(1500))
        .with("qBt-savePath", text("/library"))
        .with("qBt-seedingTimeLimit", Ben::Int(-2))
        .with("qBt-shareLimitAction", text("RemoveWithContent"))
        .with("qBt-tags", texts(&["keep", "", "caf\u{e9}"]))
        .with("save_path", text("/incomplete"));
    let read = parse_single(&saved).unwrap();

    assert_eq!(read.state, TorrentState::Stopped);
    assert!(!read.auto_managed);
    assert_eq!(read.current_path, "/incomplete");
    assert_eq!(read.save_path.as_deref(), Some("/library"));
    assert_eq!(read.download_path.as_deref(), Some("/incomplete"));
    assert_eq!(read.category.as_deref(), Some("linux/isos"));
    assert_eq!(read.tags, ["keep", "caf\u{e9}"]);
    assert_eq!(
        read.ratio_limit,
        ShareLimit::Value(Ratio { thousandths: 1500 })
    );
    assert_eq!(read.seeding_time_limit, ShareLimit::UseGlobal);
    assert_eq!(read.inactive_seeding_time_limit, ShareLimit::Unlimited);
    assert_eq!(read.share_limit_action, ShareLimitAction::RemoveWithContent);
}

#[test]
fn a_download_path_without_a_save_path_is_not_read() {
    let read = parse_with("qBt-downloadPath", text("/incomplete")).unwrap();
    assert!(read.auto_managed);
    assert_eq!(read.download_path, None);
}

#[test]
fn a_v2_torrent() {
    let info = v2_info();
    let saved = resume([0; 20], v2_hash(&info)).with("pieces", Ben::Bytes(vec![0b1111_0000]));
    let read = parse(&saved.write(), Some(&torrent(&info))).unwrap();
    assert_eq!(read.info_hash_v1, None);
    assert_eq!(read.info_hash_v2, Some(v2_hash(&info)));
    // Three pieces of the first file and one of the second.
    assert_eq!(read.piece_count, Some(4));
    assert!(read.have_all);
}

#[test]
fn a_v2_file_without_a_length_has_no_pieces() {
    let link = Ben::Dict(vec![("", Ben::Dict(vec![("attr", text("l"))]))]);
    let tree = Ben::Dict(vec![("file", tree_file(PIECE_LENGTH)), ("link", link)]);
    let info = v2_info().with("file tree", tree);
    let saved = resume([0; 20], v2_hash(&info));
    let read = parse(&saved.write(), Some(&torrent(&info))).unwrap();
    assert_eq!(read.piece_count, Some(1));
}

#[test]
fn a_hybrid_torrent_has_both_hashes_even_when_one_was_saved() {
    let info = hybrid_info();
    for saved in [
        resume(v1_hash(&info), v2_hash(&info)),
        resume(v1_hash(&info), [0; 32]),
        resume(v1_hash(&info), [0; 32]).without("info-hash2"),
    ] {
        let read = parse(&saved.write(), Some(&torrent(&info))).unwrap();
        assert_eq!(read.info_hash_v1, Some(v1_hash(&info)));
        assert_eq!(read.info_hash_v2, Some(v2_hash(&info)));
        assert_eq!(read.piece_count, Some(3));
    }
}

#[test]
fn a_magnet_that_never_got_its_metadata() {
    let saved = resume([5; 20], [0; 32])
        .with("name", text("from the magnet"))
        .with("seed_mode", Ben::Int(1));
    for blob in [None, Some(&b""[..])] {
        let read = parse(&saved.write(), blob).unwrap();
        assert_eq!(read.metadata, Metadata::Missing);
        assert_eq!(read.info_hash_v1, Some([5; 20]));
        assert_eq!(read.info_hash_v2, None);
        assert_eq!(read.private, None);
        assert_eq!(read.piece_count, None);
        assert!(!read.have_all);
    }
}

#[test]
fn metadata_kept_in_the_resume_data_is_read() {
    let info = single_file_info();
    let saved = v1_resume(&info).with("info", info.clone());
    let read = parse(&saved.write(), None).unwrap();
    assert_eq!(read.metadata, Metadata::Present);
    assert_eq!(read.piece_count, Some(3));
}

#[test]
fn a_private_torrent_leaves_its_saved_peers_behind() {
    let info = single_file_info().with("private", Ben::Int(1));
    let saved = v1_resume(&info)
        .with("banned_peers", Ben::Bytes(vec![1; 6]))
        .with("banned_peers6", Ben::Bytes(vec![1; 18]))
        .with("peers", Ben::Bytes(vec![192, 0, 2, 77, 0x1a, 0xe1]))
        .with("peers6", Ben::Bytes(vec![2; 18]));
    let read = parse(&saved.write(), Some(&torrent(&info))).unwrap();
    assert_eq!(read.private, Some(true));
    assert_eq!(
        read.skipped,
        [
            known(ResumeKey::BannedPeers, SkipReason::PeerList),
            known(ResumeKey::BannedPeers6, SkipReason::PeerList),
            known(ResumeKey::Peers, SkipReason::PeerList),
            known(ResumeKey::Peers6, SkipReason::PeerList),
        ]
    );
    assert!(!format!("{read:?}").contains("192, 0, 2, 77"));
}

#[test]
fn every_key_left_out_is_listed_once_in_the_order_written() {
    let saved = v1_resume(&single_file_info())
        .with("unfinished", Ben::List(vec![]))
        .with("qBt-stopCondition", text("None"))
        .with("some new key", Ben::Int(1))
        .with("num_complete", Ben::Int(9));
    let mut blob = saved.write();
    // The same key again, before the end of the dictionary.
    blob.pop();
    blob.extend(b"12:some new keyi2ee");
    let read = parse(&blob, Some(&torrent(&single_file_info()))).unwrap();

    let [unfinished, stop, other, complete] = &read.skipped[..] else {
        panic!("four keys, not {}", read.skipped.len());
    };
    assert_eq!(
        *unfinished,
        known(ResumeKey::Unfinished, SkipReason::PieceState)
    );
    assert_eq!(
        *stop,
        known(ResumeKey::QbtStopCondition, SkipReason::NoField)
    );
    assert_eq!(other.reason, SkipReason::UnknownKey);
    let SkippedName::Other(name) = &other.key else {
        panic!("a name of its own");
    };
    assert_eq!(name.text(), "some new key");
    assert_eq!(
        *complete,
        known(ResumeKey::NumComplete, SkipReason::TransientStatistic)
    );
}

#[test]
fn the_state_follows_both_flags() {
    let states = [
        (Some(1), Some(0), TorrentState::Stopped),
        (Some(0), Some(0), TorrentState::ForcedRunning),
        (Some(0), Some(1), TorrentState::Running),
        (Some(1), Some(1), TorrentState::Running),
        // Absent flags are set ones.
        (None, None, TorrentState::Running),
        (None, Some(0), TorrentState::Stopped),
    ];
    for (paused, queued, state) in states {
        let mut saved = v1_resume(&single_file_info());
        if let Some(paused) = paused {
            saved = saved.with("paused", Ben::Int(paused));
        }
        if let Some(queued) = queued {
            saved = saved.with("auto_managed", Ben::Int(queued));
        }
        assert_eq!(parse_single(&saved).unwrap().state, state);
    }
}

#[test]
fn a_layout_comes_from_its_name_or_the_older_flag() {
    let layouts = [
        (
            "qBt-contentLayout",
            text("Original"),
            ContentLayout::Original,
        ),
        (
            "qBt-contentLayout",
            text("Subfolder"),
            ContentLayout::Subfolder,
        ),
        (
            "qBt-contentLayout",
            text("NoSubfolder"),
            ContentLayout::NoSubfolder,
        ),
        (
            "qBt-contentLayout",
            text("Sideways"),
            ContentLayout::Unknown,
        ),
        ("qBt-hasRootFolder", Ben::Int(1), ContentLayout::Original),
        ("qBt-hasRootFolder", Ben::Int(0), ContentLayout::NoSubfolder),
        ("qBt-name", text("neither"), ContentLayout::NoSubfolder),
    ];
    for (key, value, layout) in layouts {
        assert_eq!(parse_with(key, value).unwrap().content_layout, layout);
    }
}

#[test]
fn every_piece_must_be_held() {
    let of_three = |version: i64, pieces: Vec<u8>| {
        let saved = v1_resume(&single_file_info())
            .with("file-version", Ben::Int(version))
            .with("pieces", Ben::Bytes(pieces))
            // Piece state outweighs the claim of seed mode.
            .with("seed_mode", Ben::Int(1));
        parse_single(&saved).unwrap().have_all
    };
    assert!(of_three(2, vec![0b1110_0000]));
    assert!(!of_three(2, vec![0b1100_0000]));
    assert!(!of_three(2, vec![0b0111_1111]));
    assert!(!of_three(2, vec![]));
    assert!(of_three(1, vec![1, 3, 1]));
    assert!(!of_three(1, vec![1, 2, 1]));
    assert!(!of_three(1, vec![1, 1]));
}

#[test]
fn seed_mode_without_piece_state_claims_every_piece() {
    let saved = v1_resume(&single_file_info());
    assert!(!parse_single(&saved).unwrap().have_all);
    let saved = saved.with("seed_mode", Ben::Int(1));
    assert!(parse_single(&saved).unwrap().have_all);
    let saved = saved.with("file_priority", ints(&[0]));
    assert!(!parse_single(&saved).unwrap().have_all);
}

#[test]
fn a_known_key_without_a_field_is_told_from_an_unknown_one() {
    let keys = [
        ("allocation", ResumeKey::Allocation),
        ("apply_ip_filter", ResumeKey::ApplyIpFilter),
        ("comment", ResumeKey::Comment),
        ("created by", ResumeKey::CreatedBy),
        ("creation date", ResumeKey::CreationDate),
        ("disable_dht", ResumeKey::DisableDht),
        ("disable_lsd", ResumeKey::DisableLsd),
        ("disable_pex", ResumeKey::DisablePex),
        ("disable_v1_hashes", ResumeKey::DisableV1Hashes),
        ("i2p", ResumeKey::I2p),
        ("libtorrent-version", ResumeKey::LibtorrentVersion),
        ("max_connections", ResumeKey::MaxConnections),
        ("max_uploads", ResumeKey::MaxUploads),
        ("name", ResumeKey::Name),
        ("part_file_dir", ResumeKey::PartFileDir),
        ("qBt-comment", ResumeKey::QbtComment),
        ("qBt-seedStatus", ResumeKey::QbtSeedStatus),
        ("qBt-shareLimitsMode", ResumeKey::QbtShareLimitsMode),
        ("qBt-sslCertificate", ResumeKey::QbtSslCertificate),
        ("qBt-sslDhParams", ResumeKey::QbtSslDhParams),
        ("qBt-sslPrivateKey", ResumeKey::QbtSslPrivateKey),
        ("qBt-stopCondition", ResumeKey::QbtStopCondition),
        ("root_certificate", ResumeKey::RootCertificate),
        ("share_mode", ResumeKey::ShareMode),
        ("stop_when_ready", ResumeKey::StopWhenReady),
        ("upload_mode", ResumeKey::UploadMode),
        ("url", ResumeKey::Url),
    ];
    for (name, key) in keys {
        let read = parse_with(name, Ben::Int(1)).unwrap();
        assert_eq!(read.skipped, [known(key, SkipReason::NoField)]);
    }
    let read = parse_with("qBt-paused", Ben::Int(1)).unwrap();
    assert_eq!(read.skipped.len(), 1);
    assert_eq!(read.skipped[0].reason, SkipReason::UnknownKey);
    assert!(matches!(read.skipped[0].key, SkippedName::Other(_)));
}
