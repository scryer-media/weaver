// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::fixtures::{hybrid_info, resume, torrent, v1_hash, v2_hash, v2_info};
use crate::{TorrentId, parse, parse_queue};

fn hex(id: u8) -> String {
    format!("{id:02x}").repeat(20)
}

fn ids(queue: &str) -> Vec<TorrentId> {
    parse_queue(queue.as_bytes()).unwrap()
}

#[test]
fn ids_come_in_the_order_written() {
    let queue = format!("{}\n{}\n{}\n", hex(0xc3), hex(0x0a), hex(0xb2));
    let order = [
        TorrentId([0xc3; 20]),
        TorrentId([0x0a; 20]),
        TorrentId([0xb2; 20]),
    ];
    assert_eq!(ids(&queue), order);
    assert_eq!(ids(&queue.replace('\n', "\r\n")), order);
    assert_eq!(ids(&queue.to_uppercase()), order);
    assert_eq!(ids(queue.trim_end()), order);
}

#[test]
fn a_line_that_is_no_id_is_passed_over() {
    let (first, second) = (hex(1), hex(2));
    let queue = format!(
        "{first}\nnot an id\n{}\n{first}0\n{}\n{second}\n",
        &first[1..],
        "g".repeat(40)
    );
    assert_eq!(ids(&queue), [TorrentId([1; 20]), TorrentId([2; 20])]);
}

#[test]
fn an_id_keeps_its_first_place_and_an_empty_line_ends_the_list() {
    let (first, second, third) = (hex(1), hex(2), hex(3));
    let queue = format!("{first}\n{second}\n{first}\n\n{third}\n");
    assert_eq!(ids(&queue), [TorrentId([1; 20]), TorrentId([2; 20])]);
    assert!(ids("").is_empty());
}

#[test]
fn a_torrent_is_queued_by_its_v1_hash_or_the_start_of_its_v2_hash() {
    let info = hybrid_info();
    let saved = resume(v1_hash(&info), v2_hash(&info)).write();
    let read = parse(&saved, Some(&torrent(&info))).unwrap();
    assert_eq!(read.id(), Some(TorrentId(v1_hash(&info))));

    let info = v2_info();
    let saved = resume([0; 20], v2_hash(&info)).write();
    let read = parse(&saved, Some(&torrent(&info))).unwrap();
    assert_eq!(read.id().unwrap().0[..], v2_hash(&info)[..20]);
}
