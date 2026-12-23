// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::fixtures::{
    PASSKEY, TRACKER, WEB_SEED, parse_single, single_file_info, torrent, v1_resume,
};
use super::writer::{Ben, repeated, text, texts};
use crate::{Blob, Bound, ResumeKey, TorrentImportError as Error, TorrentKey, TrackerUrl, parse};

#[test]
fn debug_of_a_url_is_its_scheme_host_and_port() {
    let shown = [
        (TRACKER, "TrackerUrl(https://tracker.example.test:8443)"),
        (WEB_SEED, "TrackerUrl(http://seed.example.test)"),
        (
            "udp://[2001:db8::1]:6969/0invented0passkey0",
            "TrackerUrl(udp://[2001:db8::1]:6969)",
        ),
        (
            "http://user:0invented0passkey0@tracker.example.test/announce?k=0invented0passkey0",
            "TrackerUrl(http://tracker.example.test)",
        ),
        // Where a parser would take the passkey for the host.
        (
            "http:///0invented0passkey0/announce",
            "TrackerUrl(unreadable)",
        ),
        ("http:0invented0passkey0/announce", "TrackerUrl(unreadable)"),
        ("http:0invented0passkey0?u=a://b", "TrackerUrl(unreadable)"),
        ("0invented0passkey0", "TrackerUrl(unreadable)"),
        ("", "TrackerUrl(unreadable)"),
    ];
    for (url, debug) in shown {
        assert_eq!(format!("{:?}", TrackerUrl::new(url)), debug);
    }
}

#[test]
fn debug_of_a_torrent_holds_no_passkey() {
    let saved = v1_resume(&single_file_info())
        .with("trackers", Ben::List(vec![texts(&[TRACKER])]))
        .with("url", text(TRACKER))
        .with("url-list", texts(&[WEB_SEED]))
        .with(TRACKER, Ben::Int(1));
    let read = parse_single(&saved).unwrap();
    assert_eq!(read.trackers[0][0].full_url(), TRACKER);
    for debug in [format!("{read:?}"), format!("{read:#?}")] {
        assert!(debug.contains("https://tracker.example.test:8443"));
        assert!(!debug.contains(PASSKEY));
        assert!(!debug.contains("/announce"));
    }
}

#[test]
fn an_error_met_with_trackers_present_holds_no_url_or_path() {
    let info = single_file_info();
    let base = v1_resume(&info)
        .with("save_path", text("/secret/folder"))
        .with("trackers", Ben::List(vec![texts(&[TRACKER])]));
    let blobs = [
        base.clone().with("trackers", texts(&[TRACKER])),
        base.clone()
            .with("trackers", repeated(&texts(&[TRACKER]).write(), 65)),
        base.clone().with("qBt-ratioLimit", text(TRACKER)),
        base.clone().with("file-format", text(TRACKER)),
        base.clone().with("info-hash", text(TRACKER)),
        base.clone().with("qBt-tags", text(TRACKER)),
        base.clone().with("info-hash", Ben::Bytes(vec![1; 20])),
        base.with(TRACKER, Ben::Raw(b"x".to_vec())),
    ];
    for saved in blobs {
        assert_clean(parse(&saved.write(), Some(&torrent(&info))).unwrap_err());
    }
}

#[test]
fn every_error_reads_as_text_of_its_own() {
    let blob = Blob::Torrent;
    let resume_key = ResumeKey::Trackers.into();
    let torrent_key = TorrentKey::Info.into();
    let errors = [
        Error::TooLarge { blob, limit: 5 },
        Error::NotBencode { blob },
        Error::NotADictionary { blob },
        Error::TooDeep { blob },
        Error::TooMany(Bound::Trackers),
        Error::MissingKey(torrent_key),
        Error::WrongType(resume_key),
        Error::NotUtf8(resume_key),
        Error::InvalidValue(resume_key),
        Error::InfoHashMismatch,
    ];
    let texts: std::collections::HashSet<String> =
        errors.iter().map(|error| error.to_string()).collect();
    assert_eq!(texts.len(), errors.len());
    errors.into_iter().for_each(assert_clean);
    assert_eq!(
        Error::WrongType(resume_key).to_string(),
        "`trackers` in the resume data is of the wrong type"
    );
}

fn assert_clean(error: Error) {
    for text in [format!("{error}"), format!("{error:?}")] {
        assert!(!text.contains(PASSKEY), "{text}");
        assert!(!text.contains("://"), "{text}");
        assert!(!text.contains("secret"), "{text}");
    }
}
