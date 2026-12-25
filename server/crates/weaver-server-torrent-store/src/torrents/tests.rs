// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::model::{FilePriority, KeptIntent, TorrentIntent, TorrentSource};
use weaver_torrent::NamedBy;

#[test]
fn a_stored_file_level_reads_back_as_the_level_it_was() {
    use crate::torrents::model::{file_priorities_str, parse_file_priorities};
    use FilePriority::*;
    assert_eq!(file_priorities_str(&[]), None);
    assert_eq!(file_priorities_str(&[Normal, Normal]), None);
    assert_eq!(
        file_priorities_str(&[Ignored, Normal, High, Maximum, Normal]).as_deref(),
        Some("0167")
    );
    assert_eq!(
        parse_file_priorities("0167"),
        Some(vec![Ignored, Normal, High, Maximum])
    );
    // A number qBittorrent does not define is no level.
    for value in ["2", "4", "x", "1-"] {
        assert_eq!(parse_file_priorities(value), None, "{value}");
    }
}

// Which files are linked reads back as it was stored, and nothing else reads
// at all: not another format, a file short or over, or a bit of no file.
#[test]
fn the_linked_files_of_a_torrent_read_back_or_not_at_all() {
    use crate::torrents::model::LinkedFiles;

    let some = LinkedFiles::of(11, [0, 7, 9, 11]);
    let named: Vec<_> = (0..11).filter(|file| some.links(*file)).collect();
    assert_eq!(named, [0, 7, 9]);
    // One it does not know of may be another torrent's.
    assert!(some.links(11));
    let encoded = some.encode();
    assert_eq!(encoded, [1, 11, 0, 0, 0, 0b1000_0001, 0b10]);
    assert_eq!(LinkedFiles::decode(&encoded), Some(some));
    let whole = LinkedFiles::of(8, 0..8);
    assert_eq!(LinkedFiles::decode(&whole.encode()), Some(whole));

    for wrong in [
        &[][..],
        &[1, 11, 0, 0],
        &[2, 11, 0, 0, 0, 1, 2],
        &[1, 11, 0, 0, 0, 1],
        &[1, 11, 0, 0, 0, 1, 2, 0],
        &[1, 11, 0, 0, 0, 1, 0b1000],
        &[1, 0xff, 0xff, 0xff, 0xff, 1],
    ] {
        assert_eq!(LinkedFiles::decode(wrong), None, "{wrong:?}");
    }
}

// Every stored word of a torrent's row reads back as what wrote it, and
// stays the word rows already hold: a rename here would strand them.
#[test]
fn each_stored_word_of_a_torrent_reads_back_and_keeps_its_text() {
    use crate::torrents::model::{ContentLayout, HistoryEnd, parse_named_by};
    use crate::torrents::model::{TorrentState, named_by_str};
    use crate::torrents::persistence::RetiringMark;

    let sources = [TorrentSource::Magnet, TorrentSource::Metainfo];
    for source in sources {
        assert_eq!(TorrentSource::parse(source.as_str()), Some(source));
    }
    assert_eq!(sources.map(TorrentSource::as_str), ["magnet", "metainfo"]);

    let layouts = [
        ContentLayout::Original,
        ContentLayout::Subfolder,
        ContentLayout::NoSubfolder,
    ];
    for layout in layouts {
        assert_eq!(ContentLayout::parse(layout.as_str()), Some(layout));
    }
    assert_eq!(
        layouts.map(ContentLayout::as_str),
        ["Original", "Subfolder", "NoSubfolder"]
    );

    let states = [
        TorrentState::Queued,
        TorrentState::CheckingResumeData,
        TorrentState::FetchingMetadata,
        TorrentState::CheckingFiles,
        TorrentState::Downloading,
        TorrentState::Stalled,
        TorrentState::Seeding,
        TorrentState::Paused,
        TorrentState::Stopped,
        TorrentState::Moving,
        TorrentState::NeedsCertificate,
        TorrentState::FilesMissing,
    ];
    for state in states {
        assert_eq!(TorrentState::parse(state.as_str()), Some(state));
    }
    assert_eq!(
        states.map(TorrentState::as_str),
        [
            "queued",
            "checking_resume_data",
            "fetching_metadata",
            "checking_files",
            "downloading",
            "stalled",
            "seeding",
            "paused",
            "stopped",
            "moving",
            "needs_certificate",
            "files_missing",
        ]
    );

    let kept = [
        KeptIntent::Intent(TorrentIntent::Resumed),
        KeptIntent::Intent(TorrentIntent::Paused),
        KeptIntent::Intent(TorrentIntent::Stopped),
        KeptIntent::WoundDown,
        KeptIntent::AwaitingCheck,
        KeptIntent::CopyFailed,
    ];
    for kept in kept {
        assert_eq!(KeptIntent::parse(kept.as_str()), Some(kept));
        if let KeptIntent::Intent(intent) = kept {
            assert_eq!(TorrentIntent::parse(intent.as_str()), Some(intent));
        }
    }
    assert_eq!(
        kept.map(KeptIntent::as_str),
        [
            "resumed",
            "paused",
            "stopped",
            "wound_down",
            "awaiting_check",
            "copy_failed"
        ]
    );
    // A wind-down's stop is a stop; it is no intent of the operator's.
    assert_eq!(KeptIntent::WoundDown.intent(), TorrentIntent::Stopped);
    assert_eq!(TorrentIntent::parse("wound_down"), None);
    // One that waits on its check does not run.
    assert_eq!(KeptIntent::AwaitingCheck.intent(), TorrentIntent::Paused);
    // One whose copy failed is stopped, for a reason of its own.
    assert_eq!(KeptIntent::CopyFailed.intent(), TorrentIntent::Stopped);
    assert_eq!(TorrentIntent::parse("copy_failed"), None);
    assert_eq!(KeptIntent::parse("Stopped"), None);
    assert_eq!(KeptIntent::parse("copy failed"), None);

    for named_by in [NamedBy::Torrent, NamedBy::Operator] {
        assert_eq!(parse_named_by(named_by_str(named_by)), Some(named_by));
    }
    assert_eq!(
        [NamedBy::Torrent, NamedBy::Operator].map(named_by_str),
        ["torrent", "operator"]
    );

    for mark in RetiringMark::ALL {
        assert_eq!(RetiringMark::parse(mark.as_str()), Some(mark));
    }
    assert_eq!(
        RetiringMark::ALL.map(RetiringMark::as_str),
        ["kept", "deleted"]
    );
    assert_eq!(RetiringMark::of(true), RetiringMark::Deleted);
    assert_eq!(RetiringMark::of(false), RetiringMark::Kept);
    assert_eq!(RetiringMark::parse("delete"), None);

    for end in HistoryEnd::ALL {
        assert_eq!(HistoryEnd::parse(end.as_str()), Some(end));
    }
    assert_eq!(
        HistoryEnd::ALL.map(HistoryEnd::as_str),
        ["complete", "failed", "cancelled"]
    );

    // A cause this build does not know reads as no cause, not as an error.
    use crate::torrents::model::UnpackCause;
    for cause in UnpackCause::ALL {
        assert_eq!(UnpackCause::parse(cause.as_str()), Some(cause));
    }
    assert_eq!(
        UnpackCause::ALL.map(UnpackCause::as_str),
        [
            "refused",
            "nothing_delivered",
            "not_placed",
            "delivered_in_part",
            "unwanted_removed",
            "unwanted_not_removed",
        ]
    );
    assert_eq!(UnpackCause::parse("Refused"), None);
    assert_eq!(UnpackCause::parse("later_cause"), None);
}

// A metainfo of one file, its root keys `before` and `after` its info dict
// written as given.
fn metainfo_around(before: &str, after: &str) -> bytes::Bytes {
    let mut out = format!("d{before}4:infod6:lengthi3e4:name1:a12:piece lengthi16384e6:pieces20:")
        .into_bytes();
    out.extend_from_slice(&[7; 20]);
    out.extend_from_slice(format!("e{after}e").as_bytes());
    bytes::Bytes::from(out)
}

fn operators(urls: &[&str]) -> Vec<weaver_torrent::WebSeed> {
    urls.iter()
        .map(|url| weaver_torrent::WebSeed {
            url: (*url).to_owned(),
            kind: weaver_torrent::WebSeedKind::Url,
            named_by: NamedBy::Operator,
        })
        .collect()
}

fn listed(metainfo: &[u8]) -> Vec<String> {
    super::metainfo::url_list(metainfo)
        .unwrap()
        .0
        .into_iter()
        .map(|url| String::from_utf8(url.to_vec()).unwrap())
        .collect()
}

fn info_hash(metainfo: &[u8]) -> weaver_torrent::core::Id20 {
    weaver_torrent::torrent_from_bytes(metainfo)
        .unwrap()
        .info_hash
}

// Web seeds added and then removed give back the metainfo's own bytes,
// whether it had no `url-list` or one written as a list; one written as a
// string comes back a list of that string. Every other root key, one the
// client does not read among them, stays where it was, byte for byte.
#[test]
fn web_seeds_added_then_removed_give_back_the_metainfos_bytes() {
    use super::metainfo::with_web_seeds_edited as edited;

    let a = "http://a.example/";
    let b = "http://b.example/";
    for original in [
        metainfo_around("7:comment2:hi", "5:nodesle"),
        metainfo_around("", &format!("8:url-listl{}:{a}e", a.len())),
        metainfo_around("", &format!("8:url-list{}:{a}", a.len())),
    ] {
        let had = listed(&original);
        let given_back = if had.is_empty() {
            original.clone()
        } else {
            metainfo_around("", &format!("8:url-listl{}:{a}e", a.len()))
        };
        let added = edited(original.clone(), &[], &operators(&[b]));
        assert_ne!(added, original);
        assert_eq!(listed(&added), [had.clone(), vec![b.to_owned()]].concat());
        assert_eq!(info_hash(&added), info_hash(&original));
        let removed = edited(added, &[b.to_owned()], &[]);
        assert_eq!(removed, given_back);
    }
}

// One of several is taken out, the rest stay in order, and the info hash
// is the torrent's. A URL that reads as a listed one removes it; one not
// listed leaves the bytes as they were.
#[test]
fn a_web_seed_removed_from_several_leaves_the_others_in_order() {
    use super::metainfo::with_web_seeds_edited as edited;

    let urls = [
        "http://a.example/",
        "http://b.example/x",
        "http://c.example/",
    ];
    let list: String = urls
        .iter()
        .map(|url| format!("{}:{url}", url.len()))
        .collect();
    let original = metainfo_around("", &format!("8:url-listl{list}e"));
    let removed = edited(original.clone(), &["HTTP://B.example/x".to_owned()], &[]);
    assert_eq!(listed(&removed), [urls[0], urls[2]]);
    assert_eq!(info_hash(&removed), info_hash(&original));
    assert_eq!(
        edited(original.clone(), &["http://d.example/".to_owned()], &[]),
        original
    );
    // Every one taken out takes the key out.
    let none = edited(original, &urls.map(str::to_owned), &[]);
    assert_eq!(none, metainfo_around("", ""));
}

// An edit takes one out and puts one in by one rewrite; the string a
// metainfo wrote one URL as is a list once it holds two.
#[test]
fn a_web_seed_edited_is_replaced_in_one_rewrite() {
    use super::metainfo::with_web_seeds_edited as edited;

    let a = "http://a.example/";
    let b = "http://b.example/";
    let c = "http://c.example/";
    let original = metainfo_around("", &format!("8:url-list{}:{a}", a.len()));
    let replaced = edited(original.clone(), &[a.to_owned()], &operators(&[b]));
    assert_eq!(listed(&replaced), [b]);
    assert_eq!(
        replaced,
        metainfo_around("", &format!("8:url-list{}:{b}", b.len()))
    );
    let both = edited(original.clone(), &[], &operators(&[c]));
    assert_eq!(
        both,
        metainfo_around("", &format!("8:url-listl{}:{a}{}:{c}e", a.len(), c.len()))
    );
    assert_eq!(info_hash(&both), info_hash(&original));
}

// A rewrite that would pass what any torrent file may hold is told as
// such, not given back as the metainfo unchanged: a metainfo just inside
// `MAX_TORRENT_FILE_BYTES` takes no added seed that carries it past.
#[test]
fn a_web_seed_the_metainfo_would_not_hold_is_told() {
    use super::metainfo::{WouldNotHold, try_web_seeds_edited};
    use weaver_torrent::core::torrent_metainfo::MAX_TORRENT_FILE_BYTES;

    let bare = metainfo_around("", "8:url-list0:").len();
    // The one seed the metainfo lists fills it to 50 bytes short of the
    // bound, its length's digits counted.
    let mut seed = MAX_TORRENT_FILE_BYTES - 50 - bare;
    while bare + seed + seed.to_string().len() > MAX_TORRENT_FILE_BYTES - 50 {
        seed -= 1;
    }
    let url = format!("http://a.example/{}", "a".repeat(seed - 17));
    let original = metainfo_around("", &format!("8:url-list{}:{url}", url.len()));
    assert!(original.len() <= MAX_TORRENT_FILE_BYTES - 50);
    assert!(weaver_torrent::torrent_from_bytes(&original).is_ok());
    let long = format!("http://b.example/{}", "b".repeat(100));
    assert_eq!(
        try_web_seeds_edited(&original, &[], &operators(&[&long])),
        Err(WouldNotHold)
    );
    let small = metainfo_around("", "");
    assert!(matches!(
        try_web_seeds_edited(&small, &[], &operators(&[&long])),
        Ok(Some(_))
    ));
}

// The metainfo of a torrent of `files`, a byte each.
#[cfg(not(windows))]
fn listing(files: &[&str]) -> Vec<u8> {
    let mut out = b"d4:infod5:filesl".to_vec();
    for name in files {
        out.extend(b"d6:lengthi1e4:pathl");
        for part in name.split('/') {
            out.extend(format!("{}:{part}", part.len()).into_bytes());
        }
        out.extend(b"ee");
    }
    out.extend(b"e4:name3:set12:piece lengthi16384e6:pieces20:aaaaaaaaaaaaaaaaaaaaee");
    out
}

// A folder that takes Windows' names has each file it would not keep under
// another, two that become one name under two, and no other file is named; a
// folder that takes any name has them as the metainfo writes them.
#[cfg(not(windows))]
#[test]
fn a_torrents_files_are_named_for_the_folder_they_go_in() {
    use crate::torrents::metainfo::{names_under, parse, takes_name};
    use crate::torrents::model::Renamed;
    use weaver_server_disk::operations::disk::NameRules;

    let metainfo = listing(&["a:b?.mkv", "plain/x.bin", "extras./x.bin", "a*b?.mkv"]);
    let layout = parse(&metainfo).unwrap().layout;
    let under = |rules| names_under(&metainfo, &layout, rules).unwrap();
    assert_eq!(under(NameRules::Portable), Renamed::new());
    let named = [
        (0, "a_b_.mkv".to_owned()),
        (2, "extras/x.bin".to_owned()),
        (3, "a_b_.1.mkv".to_owned()),
    ];
    assert_eq!(under(NameRules::Windows), Renamed::from(named));

    for name in ["a:b", "sub/end.", "con.txt"] {
        assert!(!takes_name(NameRules::Windows, name), "{name}");
        assert!(takes_name(NameRules::Portable, name), "{name}");
    }
    assert!(takes_name(NameRules::Windows, "sub/a b.txt"));
}

// A move to a folder that takes Windows' names gives a file its metainfo
// named the name it would have had there, one the operator named that name
// cleaned, and leaves one it keeps.
#[cfg(not(windows))]
#[test]
fn a_move_names_the_files_its_new_folder_would_not_keep() {
    use crate::torrents::metainfo::{names_moved, parse};
    use std::path::PathBuf;
    use weaver_server_disk::operations::disk::NameRules;

    let metainfo = listing(&["a:b", "b?", "c?", "a*b", "e"]);
    let layout = parse(&metainfo).unwrap().layout;
    let now = ["a:b", "mine/2:1", "kept", "a*b", "e"].map(|name| Some(PathBuf::from(name)));
    let moved = |rules| names_moved(&metainfo, &layout, &now, rules).unwrap();
    assert_eq!(moved(NameRules::Portable), []);
    assert_eq!(
        moved(NameRules::Windows),
        [
            (0, "a_b".to_owned()),
            (1, "mine/2_1".to_owned()),
            (3, "a_b.1".to_owned()),
        ]
    );
}

// Files there under the names the metainfo writes, on a mount that keeps
// them its own way, are the torrent's: it is given no others.
#[cfg(not(windows))]
#[test]
fn files_there_already_keep_the_names_they_have() {
    use crate::torrents::metainfo::{names_in, parse};
    use crate::torrents::model::Renamed;
    use weaver_server_disk::store::Location;

    let metainfo = listing(&["a:b", "c"]);
    let layout = parse(&metainfo).unwrap().layout;
    let dir = tempfile::tempdir().unwrap();
    let base = Location::local(dir.path());
    let then = Location::from_text("/smb/nas.test/media/tv");
    let names = || names_in(&metainfo, &layout, &base, Some(&then)).unwrap();
    let named = Renamed::from([(0, "a_b".to_owned())]);
    assert_eq!(names(), named);
    std::fs::write(dir.path().join("a:b"), b"x").unwrap();
    assert_eq!(names(), Renamed::new());
    // Both there: those a folder takes.
    std::fs::write(dir.path().join("a_b"), b"x").unwrap();
    assert_eq!(names(), named);
}
