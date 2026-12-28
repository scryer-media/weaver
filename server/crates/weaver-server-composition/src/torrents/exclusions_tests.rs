// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;

use weaver_server_base::jobs::ids::JobId;

use super::exclusions::{CrossSeedExclusions, ExclusionFault, Exclusions, MAX_EXCLUDED};
use super::file_index::{FilesOf, SizeLeeway, TorrentFileIndexQueries};
use super::file_index_tests::{execute, on_each_engine, v1};
use super::model::CrossSeedSourceKind;
use super::persistence::TorrentsPersistenceInsertTorrentQueries;
use super::search_sources::{
    AddedSource, CrossSeedSearchSources, DueOn, SearchAgain, SearchMethod, SearchSourceEdit,
    SecretEdit,
};
use super::test_fixture::torrent;
use super::title_key::{TorrentTitleQueries, title_args};
use super::usenet_sources::UsenetSourceQueries;
use crate::persistence::Database;
use crate::persistence::sql_runtime::SqlArg;
use crate::tags::TagsQueries;
use weaver_server_settings::categories::CategoryConfig;
use weaver_server_settings::categories::service::CategoriesServiceInternalQueries;

const TORRENT: CrossSeedSourceKind = CrossSeedSourceKind::Torrent;
const USENET: CrossSeedSourceKind = CrossSeedSourceKind::Usenet;
// Everything is due.
const AGAIN: SearchAgain = SearchAgain {
    last_by: 50,
    first_from: 0,
};

fn category(id: u32, name: &str) -> CategoryConfig {
    CategoryConfig {
        id,
        name: name.to_owned(),
        dest_dir: None,
        aliases: String::new(),
        unpack: None,
        share_dest: None,
        incomplete: Default::default(),
        content_layout: None,
        upload_cap: Default::default(),
        seeding: None,
        torrent_route: false,
    }
}

// A torrent of one file of `700 + job_id` bytes whose download ended, in
// `category` when that is one.
fn add(db: &Database, job_id: u64, category: Option<u32>) {
    let mut hash = [0; 20];
    hash[..8].copy_from_slice(&job_id.to_be_bytes());
    let mut record = torrent(job_id, Some(hash), None);
    record.name = format!("tool-{job_id}.iso");
    record.metainfo = Some(v1(&[(&record.name, 700 + job_id, false)]));
    record.category_id = category;
    record.completed_at_ms = Some(1);
    db.insert_torrent(&record, &[]).unwrap();
}

// A finished Usenet job the history has in a category of this name.
fn add_job(db: &Database, job_id: i64, category: &str) {
    execute(
        db,
        "INSERT INTO job_history (job_id, name, status, category, created_at, completed_at) \
         VALUES ({}, {}, 'complete', {}, 1, 2)",
        vec![
            SqlArg::I64(job_id),
            SqlArg::Text(format!("tool-{job_id}")),
            SqlArg::Text(category.to_owned()),
        ],
    );
    let [whole, bare] = title_args(&format!("tool-{job_id}"), None);
    execute(
        db,
        "INSERT INTO cross_seed_usenet_jobs (job_id, title_key, title_key_bare, total_length) \
         VALUES ({}, {}, {}, 9000)",
        vec![SqlArg::I64(job_id), whole, bare],
    );
    execute(
        db,
        "INSERT INTO cross_seed_usenet_files (job_id, file_index, rel_path, length) \
         VALUES ({}, 0, 'one.bin', 9000)",
        vec![SqlArg::I64(job_id)],
    );
}

fn add_source(db: &Database) -> u32 {
    let source = SearchSourceEdit {
        name: "A source".to_owned(),
        enabled: true,
        method: SearchMethod::Get,
        url: "https://files.test/".to_owned(),
        headers: vec![],
        body: None,
        secret: SecretEdit::Clear,
        needs_secret: false,
        linked: Vec::new(),
    };
    match db.add_cross_seed_search_source(source).unwrap() {
        AddedSource::Added(id) => id,
        AddedSource::Full | AddedSource::NoSecret | AddedSource::LinkedGone => {
            panic!("it is added")
        }
    }
}

fn left_out(categories: &[u32], tags: &[&str]) -> Exclusions {
    Exclusions {
        categories: categories.iter().copied().collect(),
        tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
    }
}

fn set(db: &Database, categories: &[u32], tags: &[&str]) {
    let set = db.set_cross_seed_exclusions(left_out(categories, tags));
    assert_eq!(set.unwrap(), Ok(()));
}

// Whether torrent `id` is a source of a cross-seed, by each way one is
// looked for; every way says the same.
fn is_source(db: &Database, id: u64) -> bool {
    let size = SizeLeeway::ROUNDED.about(700 + id);
    let title = format!("tool {id}");
    let titled = !db.torrents_titled(&title, None, 9).unwrap().is_empty();
    assert_eq!(
        !db.torrents_titled(&title, Some(size), 9)
            .unwrap()
            .is_empty(),
        titled
    );
    let of_length = db
        .torrent_files_of_length(FilesOf::Ended, 700 + id, None, None)
        .unwrap();
    assert_eq!(!of_length.is_empty(), titled);
    titled
}

fn searched_for(db: &Database, source: u32, kind: CrossSeedSourceKind) -> Vec<u64> {
    let page = db
        .cross_seed_never_searched(source, true, None, 99)
        .unwrap();
    let never: Vec<_> = page
        .into_iter()
        .filter(|searchee| searchee.kind == kind)
        .map(|searchee| searchee.job_id.0)
        .collect();
    for id in 1..=9 {
        let found = db.cross_seed_searchee(source, kind, JobId(id), AGAIN);
        assert_eq!(found.unwrap().is_some(), never.contains(&id), "{id}");
        let due = db.cross_seed_search_due_on(JobId(id), AGAIN).unwrap();
        let due = due.filter(|due| due.kind == kind);
        let on = never.contains(&id).then(|| DueOn {
            kind,
            sources: [source].into(),
        });
        assert_eq!(due, on, "{id}");
    }
    never
}

// A torrent in a category left out, or with a tag left out, is no source and
// is not searched for; nor is a finished Usenet job of such a category, by
// the name the history has of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_left_out_is_no_source_and_is_not_searched_for() {
    on_each_engine("cross_seed_exclusions", |db| {
        let kept = [category(1, "Images"), category(2, "Books")];
        db.replace_categories(&kept).unwrap();
        db.create_tags(["keep", "other"]).unwrap();
        add(db, 1, Some(1));
        add(db, 2, Some(2));
        add(db, 3, None);
        db.set_job_tags(&[JobId(3)], ["other", "keep"]).unwrap();
        add(db, 4, None);
        add_job(db, 7, "IMAGES");
        add_job(db, 8, "Books");
        let source = add_source(db);
        let sources =
            |db: &Database| -> Vec<u64> { (1..=4).filter(|id| is_source(db, *id)).collect() };
        let jobs = |db: &Database| -> Vec<u64> {
            (7..=8)
                .filter(|id| db.usenet_job_titled(&format!("tool {id}"), None).unwrap())
                .collect()
        };
        assert_eq!(db.cross_seed_exclusions().unwrap(), Exclusions::default());
        for (categories, tags, torrents, usenet) in [
            (&[][..], &[][..], &[1, 2, 3, 4][..], &[7, 8][..]),
            (&[1], &[], &[2, 3, 4], &[8]),
            (&[], &["keep"], &[1, 2, 4], &[7, 8]),
            (&[1, 2], &["keep"], &[4], &[]),
            (&[], &[], &[1, 2, 3, 4], &[7, 8]),
        ] {
            set(db, categories, tags);
            assert_eq!(
                db.cross_seed_exclusions().unwrap(),
                left_out(categories, tags)
            );
            assert_eq!(sources(db), torrents, "{categories:?} {tags:?}");
            assert_eq!(jobs(db), usenet, "{categories:?} {tags:?}");
            assert_eq!(
                db.holds_usenet_job_of_about(SizeLeeway::ROUNDED.about(9_000))
                    .unwrap(),
                !usenet.is_empty()
            );
            assert_eq!(searched_for(db, source, TORRENT), torrents);
            assert_eq!(searched_for(db, source, USENET), usenet);
        }

        // One searched for before is not read to be searched for again.
        let asked = db
            .cross_seed_search_source(source)
            .unwrap()
            .unwrap()
            .asked();
        for (kind, id) in [(TORRENT, 1), (TORRENT, 4), (USENET, 7), (USENET, 8)] {
            db.note_cross_seed_search(asked, kind, JobId(id), 10)
                .unwrap();
        }
        set(db, &[1], &[]);
        let again = db
            .cross_seed_search_again(source, true, AGAIN, None, 9)
            .unwrap();
        let again: Vec<_> = again.iter().map(|(place, _)| place.job_id.0).collect();
        assert_eq!(again, [4, 8]);
    })
    .await;
}

// A category or a tag that goes is left out no more; one that stays is, with
// another name too, whatever else of the categories is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_left_out_goes_with_its_category_or_tag() {
    on_each_engine("cross_seed_exclusions_go", |db| {
        let kept = [category(1, "Images"), category(2, "Books")];
        db.replace_categories(&kept).unwrap();
        db.create_tags(["keep", "other"]).unwrap();
        set(db, &[1, 2], &["keep", "other"]);
        let swapped = [category(1, "Books"), category(2, "Images")];
        db.replace_categories(&swapped).unwrap();
        db.delete_tags(["other"]).unwrap();
        assert_eq!(
            db.cross_seed_exclusions().unwrap(),
            left_out(&[1, 2], &["keep"])
        );
        db.replace_categories(&swapped[1..]).unwrap();
        db.delete_tags(["keep"]).unwrap();
        assert_eq!(db.cross_seed_exclusions().unwrap(), left_out(&[2], &[]));
    })
    .await;
}

// What names no category or tag, or more than there may be of either, is
// refused, and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_cannot_be_left_out_is_refused() {
    on_each_engine("cross_seed_exclusions_refused", |db| {
        db.replace_categories(&[category(1, "Images")]).unwrap();
        let tags: BTreeSet<_> = (0..=MAX_EXCLUDED)
            .map(|tag| format!("tag {tag:04}"))
            .collect();
        db.create_tags(tags.iter().map(String::as_str)).unwrap();
        let most = Exclusions {
            categories: [1].into(),
            tags: tags.iter().take(MAX_EXCLUDED).cloned().collect(),
        };
        assert_eq!(db.set_cross_seed_exclusions(most.clone()).unwrap(), Ok(()));
        let over = Exclusions {
            tags,
            ..Exclusions::default()
        };
        for (refused, fault) in [
            (over, ExclusionFault::TooMany),
            (left_out(&[1, 5], &[]), ExclusionFault::UnknownCategory),
            (left_out(&[1], &["gone"]), ExclusionFault::UnknownTag),
        ] {
            let set = db.set_cross_seed_exclusions(refused);
            assert_eq!(set.unwrap(), Err(fault));
            assert_eq!(db.cross_seed_exclusions().unwrap(), most);
        }
    })
    .await;
}
