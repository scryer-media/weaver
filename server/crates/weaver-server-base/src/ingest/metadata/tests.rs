// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{
    FULL_FILE_NAMES_MAX_BYTES, FULL_FILE_NAMES_METADATA_KEY, FileRename, FullFileName,
    ORIGINAL_TITLE_METADATA_KEY, SharedAttributes, append_full_file_names_metadata,
    append_original_title_metadata, edit_shared, full_file_names, full_file_names_record,
    original_release_title, record_file_renames,
};

// A shared list serializes to the bytes the list it replaced did, and reads
// back from them.
#[test]
fn a_shared_list_serializes_as_the_list_it_replaced() {
    let list = vec![
        ("tier".to_string(), "1".to_string()),
        ("rss.feed_name".to_string(), "feed".to_string()),
        ("tier".to_string(), "2".to_string()),
    ];
    let shared: SharedAttributes = list.clone().into();
    let bytes = weaver_json::to_vec(&list).unwrap();
    assert_eq!(weaver_json::to_vec(&shared).unwrap(), bytes);
    let read: SharedAttributes = weaver_json::from_slice(&bytes).unwrap();
    assert_eq!(*read, *list);
    let empty: SharedAttributes = Default::default();
    assert_eq!(weaver_json::to_vec(&empty).unwrap(), b"[]");
}

// An edit gives its holder a new list and leaves every other holder's as it
// was.
#[test]
fn an_edit_builds_a_new_list_and_leaves_the_old_one() {
    let mut held: SharedAttributes = vec![("tier".to_string(), "1".to_string())].into();
    let other = held.clone();
    assert!(std::sync::Arc::ptr_eq(&held, &other));
    let length = edit_shared(&mut held, |list| {
        list.push(("drone".to_string(), "x".to_string()));
        list.len()
    });
    assert_eq!(length, 2);
    assert!(!std::sync::Arc::ptr_eq(&held, &other));
    assert_eq!(*other, [("tier".to_string(), "1".to_string())]);
    assert_eq!(
        *held,
        [
            ("tier".to_string(), "1".to_string()),
            ("drone".to_string(), "x".to_string()),
        ]
    );
}

#[test]
fn appends_original_title_metadata_once() {
    let metadata = append_original_title_metadata(
        vec![("priority".to_string(), "HIGH".to_string())],
        Some("Glass Harbor.2021.1080p.BluRay.x264.nzb"),
        None,
    );

    assert_eq!(metadata.len(), 2);
    assert_eq!(
        metadata[1],
        (
            ORIGINAL_TITLE_METADATA_KEY.to_string(),
            "Glass Harbor.2021.1080p.BluRay.x264".to_string()
        )
    );
}

#[test]
fn original_title_prefers_metadata() {
    let title = original_release_title(
        "Glass Harbor",
        &[(
            ORIGINAL_TITLE_METADATA_KEY.to_string(),
            "Glass Harbor.2021.1080p.BluRay.x264".to_string(),
        )],
    );

    assert_eq!(title, "Glass Harbor.2021.1080p.BluRay.x264");
}

#[test]
fn full_file_names_record_only_renamed_files() {
    let metadata = append_full_file_names_metadata(
        Vec::new(),
        [
            ("Glass Harbor - 07.mkv", "Glass Harbor - 07.mkv"),
            ("Glass Harbor: Part 2.mkv", "Glass Harbor_ Part 2.mkv"),
            ("  ", "unknown"),
        ],
    );

    assert_eq!(
        full_file_names(&metadata),
        vec![FullFileName {
            name: "Glass Harbor_ Part 2.mkv".to_string(),
            full_name: "Glass Harbor: Part 2.mkv".to_string(),
        }]
    );
}

#[test]
fn full_file_names_skip_the_record_when_nothing_was_renamed() {
    let metadata = append_full_file_names_metadata(Vec::new(), [("a.mkv", "a.mkv")]);

    assert!(metadata.is_empty());
    assert!(full_file_names(&metadata).is_empty());
}

#[test]
fn full_file_names_keep_an_existing_record() {
    let first = append_full_file_names_metadata(Vec::new(), [("a:b.mkv", "a_b.mkv")]);

    let rebuilt = append_full_file_names_metadata(first.clone(), [("c:d.mkv", "c_d.mkv")]);

    assert_eq!(rebuilt, first);
}

#[test]
fn a_rename_replaces_the_posted_name_with_the_full_name_it_gave() {
    let mut metadata = append_full_file_names_metadata(
        Vec::new(),
        [("Glass Harbor: Part 2.bin", "Glass Harbor_ Part 2.bin")],
    );
    let full_name = format!("{}.mkv", "Glass Harbor ".repeat(30));
    let disk_name = format!("{}.mkv", "Glass Harbor ".repeat(15));

    let changed = record_file_renames(
        &mut metadata,
        &[FileRename {
            from: "Glass Harbor_ Part 2.bin".to_string(),
            to: disk_name.clone(),
            full_name: full_name.clone(),
        }],
    );

    assert!(changed);
    assert_eq!(
        full_file_names(&metadata),
        vec![FullFileName {
            name: disk_name,
            full_name,
        }]
    );
}

#[test]
fn a_rename_to_the_full_name_clears_the_entry() {
    let mut metadata = append_full_file_names_metadata(Vec::new(), [("a:b.bin", "a_b.bin")]);

    let changed = record_file_renames(
        &mut metadata,
        &[FileRename {
            from: "a_b.bin".to_string(),
            to: "Glass Harbor.mkv".to_string(),
            full_name: "Glass Harbor.mkv".to_string(),
        }],
    );

    assert!(changed);
    assert!(full_file_names_record(&metadata).is_none());
}

#[test]
fn a_rename_of_a_file_the_record_does_not_hold_leaves_it_alone() {
    let mut metadata = append_full_file_names_metadata(Vec::new(), [("a:b.mkv", "a_b.mkv")]);
    let before = metadata.clone();

    let changed = record_file_renames(
        &mut metadata,
        &[FileRename {
            from: "c.bin".to_string(),
            to: "c.mkv".to_string(),
            full_name: "c.mkv".to_string(),
        }],
    );

    assert!(!changed);
    assert_eq!(metadata, before);
}

#[test]
fn full_file_names_keep_the_stored_record_under_the_byte_cap() {
    // Every quote and backslash doubles in the stored JSON, so the cap must
    // count what is stored rather than the names themselves.
    let full_name = "\\\"".repeat(400);
    let names = (0..200)
        .map(|index| format!("{index}.mkv"))
        .collect::<Vec<_>>();

    let metadata = append_full_file_names_metadata(
        Vec::new(),
        names.iter().map(|name| (full_name.as_str(), name.as_str())),
    );

    let recorded = full_file_names(&metadata);
    assert!(!recorded.is_empty());
    assert!(recorded.len() < names.len());
    let stored = full_file_names_record(&metadata).unwrap();
    assert!(stored.len() <= FULL_FILE_NAMES_MAX_BYTES);
    assert!(recorded.iter().all(|entry| entry.full_name == full_name));
}

fn rename(from: &str, to: &str, full_name: &str) -> FileRename {
    FileRename {
        from: from.to_string(),
        to: to.to_string(),
        full_name: full_name.to_string(),
    }
}

fn entries(metadata: &[(String, String)]) -> Vec<(String, String)> {
    full_file_names(metadata)
        .into_iter()
        .map(|entry| (entry.name, entry.full_name))
        .collect()
}

fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
    list.iter()
        .map(|(name, full)| (name.to_string(), full.to_string()))
        .collect()
}

// Each rename drops the entries naming its source or destination, then adds
// its own: untouched entries keep their order, chained renames leave the
// last name, a rename undone by a later one leaves the later entry, and a
// full name that is empty or the name itself records nothing.
#[test]
fn renames_bring_the_record_up_to_date() {
    let record = |files: &[(&str, &str)]| {
        append_full_file_names_metadata(
            vec![("priority".to_string(), "HIGH".to_string())],
            files.iter().map(|(name, full)| (*full, *name)),
        )
    };

    let mut metadata = record(&[
        ("a.mkv", "Full A"),
        ("b.mkv", "Full B"),
        ("c.mkv", "Full C"),
    ]);
    assert!(record_file_renames(
        &mut metadata,
        &[rename("b.mkv", "q.mkv", "Full Q")]
    ));
    assert_eq!(
        entries(&metadata),
        pairs(&[
            ("a.mkv", "Full A"),
            ("c.mkv", "Full C"),
            ("q.mkv", "Full Q")
        ])
    );
    assert_eq!(metadata[0], ("priority".to_string(), "HIGH".to_string()));

    let mut metadata = record(&[("a.mkv", "Full A"), ("b.mkv", "Full B")]);
    assert!(record_file_renames(
        &mut metadata,
        &[
            rename("c.bin", "c.mkv", "Long C"),
            rename("a.mkv", "d.mkv", ""),
            rename("x", "b.mkv", "New B"),
        ],
    ));
    assert_eq!(
        entries(&metadata),
        pairs(&[("c.mkv", "Long C"), ("b.mkv", "New B")])
    );

    let mut metadata = record(&[]);
    assert!(record_file_renames(
        &mut metadata,
        &[
            rename("e.bin", "e.mkv", "Full E"),
            rename("e.mkv", "f.mkv", "Full F"),
        ],
    ));
    assert_eq!(entries(&metadata), pairs(&[("f.mkv", "Full F")]));

    let mut metadata = record(&[("g.mkv", "Old G")]);
    assert!(record_file_renames(
        &mut metadata,
        &[
            rename("g.mkv", "h.mkv", "Full H"),
            rename("h.mkv", "g.mkv", "Full G"),
        ],
    ));
    assert_eq!(entries(&metadata), pairs(&[("g.mkv", "Full G")]));

    let mut metadata = record(&[]);
    assert!(!record_file_renames(
        &mut metadata,
        &[
            rename("i.bin", "i.mkv", "i.mkv"),
            rename("j.bin", "j.mkv", "   "),
        ],
    ));
    assert!(full_file_names_record(&metadata).is_none());

    let mut metadata = record(&[("a.mkv", "Full A")]);
    let before = metadata.clone();
    assert!(!record_file_renames(
        &mut metadata,
        &[rename("z.bin", "z.mkv", "")]
    ));
    assert!(!record_file_renames(&mut metadata, &[]));
    assert_eq!(metadata, before);
}

thread_local! {
    // Record entries and renames the update looked at.
    pub(super) static ENTRIES_EXAMINED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Many renames over a full record examine each entry and each rename once.
#[test]
fn many_renames_examine_each_entry_and_rename_once() {
    let existing = (0..1_000)
        .map(|index| (format!("Full {index}.mkv"), format!("{index}.mkv")))
        .collect::<Vec<_>>();
    let metadata = append_full_file_names_metadata(
        Vec::new(),
        existing
            .iter()
            .map(|(full, name)| (full.as_str(), name.as_str())),
    );
    let held = full_file_names(&metadata).len();
    assert_eq!(held, 1_000);
    let renames = (0..1_000)
        .map(|index| FileRename {
            from: format!("{}.bin", index),
            to: format!("{}.mkv", index * 7),
            full_name: format!("Renamed {index}.mkv"),
        })
        .collect::<Vec<_>>();
    let mut actual = metadata.clone();
    ENTRIES_EXAMINED.with(|n| n.set(0));
    record_file_renames(&mut actual, &renames);
    assert_eq!(
        ENTRIES_EXAMINED.with(std::cell::Cell::get),
        held + renames.len()
    );

    // The entries no rename names, in order, then each rename's own, cut
    // where the record reaches its bound.
    let kept = existing
        .iter()
        .enumerate()
        .filter(|(index, _)| !index.is_multiple_of(7))
        .map(|(_, (full, name))| (full.clone(), name.clone()));
    let added = renames
        .iter()
        .map(|rename| (rename.full_name.clone(), rename.to.clone()));
    let all: Vec<(String, String)> = kept.chain(added).collect();
    let expected = append_full_file_names_metadata(
        Vec::new(),
        all.iter()
            .map(|(full, name)| (full.as_str(), name.as_str())),
    );
    assert_eq!(actual, expected);
}

#[test]
fn a_full_name_longer_than_the_record_is_never_kept() {
    let over = "Silver Horizon ".repeat(FULL_FILE_NAMES_MAX_BYTES / 15 + 1);
    assert!(super::full_file_name_never_kept(&over));
    assert!(!super::full_file_name_never_kept("Silver Horizon"));
    // The stored form is no shorter than the name, so an entry carrying a
    // name over the cap is dropped together with every entry after it.
    let mut metadata = Vec::new();
    record_file_renames(
        &mut metadata,
        &[
            FileRename {
                from: "a.bin".to_string(),
                to: "a.mkv".to_string(),
                full_name: format!("{over}.mkv"),
            },
            FileRename {
                from: "b".to_string(),
                to: "b (2).mkv".to_string(),
                full_name: "b.mkv".to_string(),
            },
        ],
    );
    assert!(full_file_names_record(&metadata).is_none());
}

#[test]
fn full_file_names_read_nothing_from_a_malformed_record() {
    let metadata = vec![(FULL_FILE_NAMES_METADATA_KEY.to_string(), "{".to_string())];

    assert!(full_file_names(&metadata).is_empty());
}
