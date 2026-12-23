// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::fixtures::{
    PIECE_LENGTH, parse_single, parse_with, resume, single_file_info, torrent, tree_file,
    v1_resume, v2_hash, v2_info,
};
use super::writer::{Ben, repeated, text, texts};
use crate::{
    Blob, Bound, MAX_BENCODE_TOKENS, MAX_DEPTH, MAX_FILES, MAX_PIECES, MAX_QUEUE_BYTES,
    MAX_QUEUED_TORRENTS, MAX_RESUME_BYTES, MAX_RESUME_KEYS, MAX_TAGS, MAX_TORRENT_BYTES,
    MAX_TRACKER_TIERS, MAX_TRACKERS, MAX_URL_SEEDS, TorrentImportError as Error, parse,
    parse_queue,
};

fn with_info(info: &Ben) -> Result<crate::ImportedTorrent, Error> {
    // The bound is met before the hashes are compared, so these need not
    // match.
    parse(&resume([1; 20], [0; 32]).write(), Some(&torrent(info)))
}

#[test]
fn a_blob_over_its_size_is_refused_before_it_is_read() {
    assert_eq!(
        parse(&vec![0; MAX_RESUME_BYTES + 1], None).unwrap_err(),
        Error::TooLarge {
            blob: Blob::ResumeData,
            limit: MAX_RESUME_BYTES,
        }
    );
    // At the bound it is read, and is no bencode.
    assert_eq!(
        parse(&vec![0; MAX_RESUME_BYTES], None).unwrap_err(),
        Error::NotBencode {
            blob: Blob::ResumeData,
        }
    );
    let saved = v1_resume(&single_file_info()).write();
    assert_eq!(
        parse(&saved, Some(&vec![0; MAX_TORRENT_BYTES + 1])).unwrap_err(),
        Error::TooLarge {
            blob: Blob::Torrent,
            limit: MAX_TORRENT_BYTES,
        }
    );
}

#[test]
fn either_blob_nests_only_so_deep() {
    let nested = |depth: usize| Ben::Raw([b"l".repeat(depth), b"e".repeat(depth)].concat());
    // The dictionary around the list is a level too.
    assert!(parse_with("deep", nested(MAX_DEPTH - 1)).is_ok());
    assert_eq!(
        parse_with("deep", nested(MAX_DEPTH)).unwrap_err(),
        Error::TooDeep {
            blob: Blob::ResumeData,
        }
    );
    assert_eq!(
        with_info(&single_file_info().with("deep", nested(MAX_DEPTH))).unwrap_err(),
        Error::TooDeep {
            blob: Blob::Torrent,
        }
    );
}

#[test]
fn bencode_tokens_are_bounded() {
    // Each empty list is two tokens.
    let many = repeated(b"le", MAX_BENCODE_TOKENS / 2);
    assert_eq!(
        parse(&many.write(), None).unwrap_err(),
        Error::TooMany(Bound::BencodeTokens)
    );
}

#[test]
fn resume_keys_are_bounded() {
    let mut blob = v1_resume(&single_file_info()).write();
    blob.pop();
    for number in 0..MAX_RESUME_KEYS {
        blob.extend(format!("8:{number:08}i0e").bytes());
    }
    blob.push(b'e');
    assert_eq!(
        parse(&blob, None).unwrap_err(),
        Error::TooMany(Bound::ResumeKeys)
    );
}

#[test]
fn files_are_bounded_wherever_they_are_listed() {
    let over = Error::TooMany(Bound::Files);
    let names = |count| parse_with("mapped_files", repeated(b"0:", count));
    assert_eq!(names(MAX_FILES).unwrap().renamed_files.len(), MAX_FILES);
    assert_eq!(names(MAX_FILES + 1).unwrap_err(), over);

    let priorities = repeated(b"i1e", MAX_FILES + 1);
    assert_eq!(parse_with("file_priority", priorities).unwrap_err(), over);

    let files = single_file_info()
        .without("length")
        .with("files", repeated(b"de", MAX_FILES + 1));
    assert_eq!(with_info(&files).unwrap_err(), over);

    let mut tree = vec![b'd'];
    tree.extend(b"1:ad0:d6:lengthi0eee".repeat(MAX_FILES + 1));
    tree.push(b'e');
    let tree = v2_info().with("file tree", Ben::Raw(tree));
    assert_eq!(with_info(&tree).unwrap_err(), over);
}

#[test]
fn pieces_are_bounded() {
    let of = |pieces: i64| {
        let tree = Ben::Dict(vec![(
            "file",
            tree_file(pieces.saturating_mul(PIECE_LENGTH)),
        )]);
        let info = v2_info().with("file tree", tree);
        parse(
            &resume([0; 20], v2_hash(&info)).write(),
            Some(&torrent(&info)),
        )
    };
    let most = i64::from(MAX_PIECES);
    assert_eq!(of(most).unwrap().piece_count, Some(MAX_PIECES));
    assert_eq!(of(most + 1).unwrap_err(), Error::TooMany(Bound::Pieces));
    assert_eq!(of(i64::MAX).unwrap_err(), Error::TooMany(Bound::Pieces));
}

#[test]
fn tracker_tiers_are_bounded() {
    let tiers = |count| {
        let tier = texts(&["udp://tracker.example.test:1/"]).write();
        parse_with("trackers", repeated(&tier, count))
    };
    let read = tiers(MAX_TRACKER_TIERS).unwrap();
    assert_eq!(read.trackers.len(), MAX_TRACKER_TIERS);
    assert_eq!(
        tiers(MAX_TRACKER_TIERS + 1).unwrap_err(),
        Error::TooMany(Bound::TrackerTiers)
    );
}

#[test]
fn trackers_are_bounded_over_all_tiers() {
    let trackers = |first, second| {
        let tier = |count| repeated(&text("udp://tracker.example.test:1/").write(), count);
        let saved = v1_resume(&single_file_info())
            .with("trackers", Ben::List(vec![tier(first), tier(second)]));
        parse_single(&saved)
    };
    let read = trackers(1, MAX_TRACKERS - 1).unwrap();
    assert_eq!(read.trackers[1].len(), MAX_TRACKERS - 1);
    assert_eq!(
        trackers(1, MAX_TRACKERS).unwrap_err(),
        Error::TooMany(Bound::Trackers)
    );
}

#[test]
fn web_seeds_and_tags_are_bounded() {
    assert_eq!(
        parse_with("url-list", repeated(b"1:a", MAX_URL_SEEDS + 1)).unwrap_err(),
        Error::TooMany(Bound::UrlSeeds)
    );
    assert_eq!(
        parse_with("qBt-tags", repeated(b"1:a", MAX_TAGS + 1)).unwrap_err(),
        Error::TooMany(Bound::Tags)
    );
}

#[test]
fn the_depth_and_tier_bounds_are_those_of_the_other_client() {
    assert_eq!(MAX_DEPTH, 100);
    assert_eq!(MAX_TRACKER_TIERS, 1024);
}

#[test]
fn the_queue_is_bounded() {
    let queue = |count: usize| {
        (0..count)
            .flat_map(|number| format!("{number:040x}\n").into_bytes())
            .collect::<Vec<u8>>()
    };
    let read = parse_queue(&queue(MAX_QUEUED_TORRENTS)).unwrap();
    assert_eq!(read.len(), MAX_QUEUED_TORRENTS);
    assert_eq!(
        parse_queue(&queue(MAX_QUEUED_TORRENTS + 1)).unwrap_err(),
        Error::TooMany(Bound::QueuedTorrents)
    );
    assert_eq!(
        parse_queue(&vec![b'\n'; MAX_QUEUE_BYTES + 1]).unwrap_err(),
        Error::TooLarge {
            blob: Blob::Queue,
            limit: MAX_QUEUE_BYTES,
        }
    );
}
