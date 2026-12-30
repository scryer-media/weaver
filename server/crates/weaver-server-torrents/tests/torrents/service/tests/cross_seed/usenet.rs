// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Cross-seeds of a finished Usenet job's files: checked whole before
// anything is said of them, never where the files are, and only while the
// operator has it on.

use weaver_server_torrents::torrents::service::cross_seed::CrossSeedStart;

use super::super::completion::{archive, history_row};
use super::*;
use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::history::queries::HistoryQueries;
use crate::torrents::cross_seed::CrossSeedQueries;
use crate::torrents::title_key::title_args;

const JOB: JobId = JobId(9_000);
const NAME: &str = "tool-1.2";

// The files the job delivered, like none of the torrent held.
fn delivered() -> [(&'static str, Vec<u8>); 2] {
    [
        ("tool-1.2.iso", bytes(50_000, 13)),
        ("doc/read.txt", bytes(30_000, 17)),
    ]
}

// A torrent of what the job delivered, under other names.
fn of_job(tracker: Option<&str>) -> Vec<u8> {
    let [(_, iso), (_, text)] = delivered();
    let plain = metainfo(
        "Tool",
        &[("x/two.bin", &text), ("one.bin", &iso)],
        PIECE,
        false,
    );
    match tracker {
        Some(url) => announcing(&plain, url),
        None => plain,
    }
}

async fn execute(db: &Database, sql: &str, args: Vec<SqlArg>) {
    SqlRuntime::execute(db.datastore().write_exec(), sql, &args)
        .await
        .unwrap();
}

async fn count(db: &Database, table: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) AS n FROM {table}");
    let rows = SqlRuntime::fetch_all(db.datastore().read_exec(), &sql, &[]).await;
    rows.unwrap()[0].i64("n").unwrap()
}

// The torrent held, and beside it the finished job with its files, listed as
// they were when it finished.
async fn finished(on: bool) -> (Held, PathBuf) {
    let held = Held::with(|settings| settings.torrent.cross_seed_usenet_jobs = on).await;
    let dir = held.rig.dir.path().join("jobs").join(NAME);
    let db = &held.rig.db;
    std::fs::create_dir_all(dir.join("doc")).unwrap();
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&dir), JOB).unwrap();
    db.insert_job_history(&crate::JobHistoryRow {
        name: NAME.to_owned(),
        category: Some("tv".to_owned()),
        ..history_row(JOB, &dir, crate::jobs::Protocol::Nzb)
    })
    .unwrap();
    let id = SqlArg::I64(JOB.0 as i64);
    let [whole, bare] = title_args(NAME, None);
    execute(
        db,
        "INSERT INTO cross_seed_usenet_jobs (job_id, title_key, title_key_bare, total_length) \
         VALUES ({}, {}, {}, 80000)",
        vec![id.clone(), whole, bare],
    )
    .await;
    for (index, (name, content)) in (0i64..).zip(delivered()) {
        std::fs::write(dir.join(name), &content).unwrap();
        execute(
            db,
            "INSERT INTO cross_seed_usenet_files (job_id, file_index, rel_path, length) \
             VALUES ({}, {}, {}, {})",
            vec![
                id.clone(),
                SqlArg::I64(index),
                SqlArg::Text(name.to_owned()),
                SqlArg::I64(content.len() as i64),
            ],
        )
        .await;
    }
    (held, dir)
}

fn assert_job_whole(dir: &Path) {
    for (name, content) in delivered() {
        assert_eq!(std::fs::read(dir.join(name)).unwrap(), content, "{name}");
    }
}

// The full check is made whatever its setting says: no seed before it, and
// its tracker hears it start only then, whole and with nothing moved. The
// job may then leave with its files, and the hard links keep theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finished_job_is_cross_seeded_once_checked_and_may_then_leave() {
    let (held, dir) = finished(true).await;
    let service = &held.rig.service;
    let db = &held.rig.db;
    let (url, mut heard) = hearing_tracker().await;
    service.publish_to(queue());
    let added = service
        .cross_seed_by(of_job(None), Mode::default(), Arc::new(HARD_LINKS))
        .await
        .unwrap();
    let job_id = added.job_id;
    assert_eq!(
        (added.source_kind, added.source, added.start, added.link),
        (
            CrossSeedSourceKind::Usenet,
            JOB,
            CrossSeedStart::Checks,
            LinkKind::HardLinked
        )
    );
    assert_eq!(added.proof, CrossSeedProof::ByFullCheck);
    let stored = db.get_torrent(job_id).unwrap().unwrap();
    assert!(!stored.seed_mode);
    assert_eq!(
        stored.cross_seed,
        Some(CrossSeed {
            source_kind: Some(CrossSeedSourceKind::Usenet),
            source: None,
            usenet_source: Some(JOB),
            link: Some(LinkKind::HardLinked),
            origin: Some(CrossSeedOrigin::Operator),
            origin_id: None,
            linked_files: None,
        })
    );
    assert_eq!(
        db.cross_seed_sources(&[job_id]).unwrap()[&job_id],
        (CrossSeedSourceKind::Usenet, JOB)
    );
    let view = view_once(service, job_id, |view| {
        view.state == TorrentState::Seeding && view.have_bytes == 80_000
    })
    .await;
    assert_eq!((view.downloaded_bytes, view.uploaded_bytes), (0, 0));
    // In the job's category, in a folder of its own.
    assert_eq!(view.category.as_deref(), Some("tv"));
    let own = PathBuf::from(view.storage_dir.unwrap());
    assert_eq!(own, held.place().join("no-tracker").join("Tool"));
    tracked(service, job_id, &url).await;
    let started = heard_past(&mut heard, 0).await;
    assert_eq!(
        (
            event(&started),
            ["uploaded", "downloaded", "left"].map(|name| said(&started, name))
        ),
        (Told::Started, [Some("0"); 3]),
        "{started}"
    );
    announces_answered(service, job_id).await;
    assert_job_whole(&dir);

    assert!(held.delete_entry_of(JOB).await.is_none());
    assert!(!dir.exists());
    let [(_, iso), (_, text)] = delivered();
    assert_eq!(std::fs::read(own.join("one.bin")).unwrap(), iso);
    assert_eq!(std::fs::read(own.join("x/two.bin")).unwrap(), text);
    let left = db.get_torrent(job_id).unwrap().unwrap().cross_seed.unwrap();
    assert_eq!(
        (left.source_kind, left.usenet_source),
        (Some(CrossSeedSourceKind::Usenet), None)
    );
    assert!(db.cross_seed_sources(&[job_id]).unwrap().is_empty());
    for table in ["cross_seed_usenet_jobs", "cross_seed_usenet_files"] {
        assert_eq!(count(db, table).await, 0, "{table}");
    }
    service.stop().await;
    assert_eq!(events(&heard), [Told::Started, Told::Stopped]);
}

// One whose bytes are not the torrent's never seeds: the check finds it, and
// the job's files are as they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_of_other_bytes_never_seeds() {
    let (held, dir) = finished(true).await;
    let service = &held.rig.service;
    let (url, heard) = hearing_tracker().await;
    let mut other = delivered()[0].1.clone();
    other[40_000] ^= 0xff;
    std::fs::write(dir.join("tool-1.2.iso"), &other).unwrap();
    let added = service
        .cross_seed_by(of_job(None), Mode::default(), Arc::new(HARD_LINKS))
        .await
        .unwrap();
    tracked(service, added.job_id, &url).await;
    let view = view_once(service, added.job_id, |view| {
        matches!(
            view.stated,
            Some(Stated::Linked(LinkedFault::Changed { .. }))
        )
    })
    .await;
    assert_eq!(view.state, TorrentState::Stopped);
    service.stop().await;
    assert!(heard.borrow().is_empty());
    assert_eq!(std::fs::read(dir.join("tool-1.2.iso")).unwrap(), other);
}

// Where the disk makes no link, a job's files are not seeded where they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_jobs_files_are_never_seeded_in_place() {
    let (held, dir) = finished(true).await;
    let refused = held.refused(of_job(None), NO_LINKS).await;
    assert!(
        matches!(
            refused,
            CrossSeedRefusal::NotPlaced {
                source_job: JOB,
                refusal: cross_place::Refusal::NoLink,
                ..
            }
        ),
        "{refused:?}"
    );
    held.assert_nothing_added().await;
    assert_job_whole(&dir);
}

// A file that is gone, of another length, or a link out of the job's folder:
// the job is no source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_whose_files_are_not_as_it_left_them_is_no_source() {
    let [(iso, content), _] = delivered();
    type Change = fn(&Path, &[u8]);
    let changes: Vec<Change> = vec![
        |file, _| std::fs::remove_file(file).unwrap(),
        |file, content| std::fs::write(file, &content[1..]).unwrap(),
        // Making a link needs a right a Windows account may lack.
        #[cfg(unix)]
        |file, content| {
            let outside = file.parent().unwrap().parent().unwrap().join("outside");
            std::fs::write(&outside, content).unwrap();
            std::fs::remove_file(file).unwrap();
            std::os::unix::fs::symlink(&outside, file).unwrap();
        },
    ];
    for change in changes {
        let (held, dir) = finished(true).await;
        change(&dir.join(iso), &content);
        let refused = held.refused(of_job(None), HARD_LINKS).await;
        assert!(
            matches!(refused, CrossSeedRefusal::NothingAlike { .. }),
            "{refused:?}"
        );
        held.assert_nothing_added().await;
    }
}

// Off, none is looked for: with no table to read, a candidate is refused as
// one nothing is like, and nothing fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_job_is_looked_for_while_that_is_off() {
    let (held, dir) = finished(false).await;
    let refused = |held: Held| async move {
        let refused = held.refused(of_job(None), HARD_LINKS).await;
        held.assert_nothing_added().await;
        (held, refused)
    };
    let (held, by_rows) = refused(held).await;
    for table in ["cross_seed_usenet_files", "cross_seed_usenet_jobs"] {
        execute(&held.rig.db, &format!("DROP TABLE {table}"), vec![]).await;
    }
    let (_held, by_none) = refused(held).await;
    for refused in [by_rows, by_none] {
        assert!(
            matches!(refused, CrossSeedRefusal::NothingAlike { more: false }),
            "{refused:?}"
        );
    }
    assert_job_whole(&dir);
}

// A torrent that has the files is the source, and no job is looked for: with
// no table to read, nothing fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_with_the_files_comes_before_any_job() {
    let (held, _) = finished(true).await;
    for table in ["cross_seed_usenet_files", "cross_seed_usenet_jobs"] {
        execute(&held.rig.db, &format!("DROP TABLE {table}"), vec![]).await;
    }
    let [a, b] = content();
    let service = &held.rig.service;
    let added = service
        .cross_seed_by(
            renamed(&a, &b, false, None),
            Mode::default(),
            Arc::new(HARD_LINKS),
        )
        .await
        .unwrap();
    assert_eq!(
        (added.source_kind, added.source),
        (CrossSeedSourceKind::Torrent, held.source)
    );
    service.stop().await;
}

// An archive of the job's entry takes its files, and with them what was kept
// of it for a cross-seed; the entry stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archived_job_is_no_source() {
    let (held, dir) = finished(true).await;
    let db = &held.rig.db;
    let archived = archive(&held.rig, JOB).await;
    assert_eq!(
        archived.outcome,
        crate::ArchiveHistoryOutcome::Archived,
        "{:?}",
        archived.message
    );
    assert!(!dir.exists());
    assert!(db.get_job_history(JOB.0).unwrap().is_some());
    for table in ["cross_seed_usenet_jobs", "cross_seed_usenet_files"] {
        assert_eq!(count(db, table).await, 0, "{table}");
    }
}

// In a dry run a finished job's files are matched, and nothing is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dry_run_makes_nothing_of_a_finished_job() {
    let (held, dir) = finished(true).await;
    let service = &held.rig.service;
    let mut settings = service.settings();
    settings.torrent.cross_seed_dry_run = true;
    service.set_settings(settings).await;
    let came = asked_for(service, of_job(None), CrossSeedAsker::OPERATOR).await;
    let Ok(CrossSeedOutcome::WouldAdd(would)) = came else {
        panic!("it would be added: {came:?}");
    };
    assert_eq!(
        (would.source_kind, would.source, would.start),
        (CrossSeedSourceKind::Usenet, JOB, CrossSeedStart::Checks)
    );
    held.assert_nothing_added().await;
    let jobs = dir.parent().unwrap();
    assert_eq!(std::fs::read_dir(jobs).unwrap().count(), 1);
    assert_job_whole(&dir);
    service.stop().await;
}

// A finished job of a category left out is no source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_of_a_category_left_out_is_no_source() {
    use crate::torrents::exclusions::{CrossSeedExclusions, Exclusions};
    use weaver_server_settings::categories::persistence::CategoriesPersistenceQueries;

    let (held, dir) = finished(true).await;
    let db = &held.rig.db;
    let category = held.rig.service.settings().categories[0].clone();
    db.insert_category(&category).unwrap();
    let out = Exclusions {
        categories: [category.id].into(),
        ..Exclusions::default()
    };
    assert_eq!(db.set_cross_seed_exclusions(out).unwrap(), Ok(()));
    let refused = held.refused(of_job(None), HARD_LINKS).await;
    assert!(
        matches!(refused, CrossSeedRefusal::NothingAlike { .. }),
        "{refused:?}"
    );
    held.assert_nothing_added().await;
    assert_job_whole(&dir);
}
