// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use weaver_server_disk::store::Location;

use super::{place_outputs, walk};

// Of a job's work with thousands of files, the outputs are those that are
// neither the torrent's own, nor spent, nor the job's records: in the order
// the work's walk lists them, each placed under its own name where nothing
// holds it.
#[test]
fn outputs_are_placed_in_the_order_the_walk_lists_them() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let dir = root.path().join("dir");
    let mut listed = Vec::new();
    let mut spent = Vec::new();
    for index in 0..3_000 {
        let relative = match index % 5 {
            2 => Path::new(weaver_graph::names::INTERNAL_DIR).join(format!("state{index:04}")),
            _ => PathBuf::from(format!("set/part{index:04}.bin")),
        };
        let path = work.join(&relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"x").unwrap();
        match index % 5 {
            0 => listed.push(relative),
            1 => spent.push(Location::local(path)),
            _ => {}
        }
    }
    let wanted: HashSet<String> = (0..3_000)
        .filter(|index| index % 5 > 2)
        .map(|index| {
            Path::new("set")
                .join(format!("part{index:04}.bin"))
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    let mut walked = Vec::new();
    walk(&Location::local(&work), Path::new(""), &mut walked);
    let expected: Vec<String> = walked
        .into_iter()
        .map(|relative| relative.to_string_lossy().into_owned())
        .filter(|name| wanted.contains(name))
        .collect();

    let placed = place_outputs(
        &Location::local(&work),
        &Location::local(&dir),
        &listed.iter().cloned().collect(),
        &spent.iter().cloned().collect(),
        &[],
        |from, to| weaver_server_disk::runtime::fs::JobMoves::of(1).move_file(from, to),
    );
    assert!(placed.failed.is_none());
    assert_eq!(expected.len(), 1_200);
    assert_eq!(placed.names, expected);
    let mut there = Vec::new();
    walk(&Location::local(&dir), Path::new(""), &mut there);
    assert_eq!(there.len(), 1_200, "one file for each, and no other");
}
