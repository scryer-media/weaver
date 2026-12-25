// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The folders a torrent's files leave empty go with them, but for one that
// is there for something else: a folder the settings name, or one another
// torrent's row names.

use super::*;
use weaver_server_composition::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use weaver_server_settings::categories::IncompleteFolder;
use weaver_server_settings::categories::persistence::CategoriesPersistenceQueries;
use weaver_server_settings::settings::persistence::SettingsPersistenceQueries;

// How a torrent's files leave the folder they are in.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Leaves {
    Removed,
    Entry,
    Archived,
    Start,
    Renamed,
    Moved,
}

const WAYS: [Leaves; 6] = [
    Leaves::Removed,
    Leaves::Entry,
    Leaves::Archived,
    Leaves::Start,
    Leaves::Renamed,
    Leaves::Moved,
];

// What else `downloads/movies` is.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Other {
    Nothing,
    CategoryDir,
    CategoryIncomplete,
    // A category's folder by its name, under the stored complete folder.
    CategoryNamed,
    Setting(&'static str),
    // The complete folder no setting is stored for.
    DefaultComplete,
    // The folder a torrent has its files in.
    TorrentIn,
    // The folder a torrent goes to once whole.
    TorrentMovesTo,
}

fn text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn category(name: &str) -> CategoryConfig {
    CategoryConfig {
        incomplete: Default::default(),
        content_layout: None,
        upload_cap: Default::default(),
        id: 7,
        name: name.into(),
        dest_dir: None,
        aliases: String::new(),
        seeding: None,
        torrent_route: false,
        unpack: None,
        share_dest: None,
    }
}

async fn add(rig: &Rig, metainfo: Vec<u8>, placement: Placement) -> JobId {
    let added = rig.service.add_opened(AddRequest {
        unpack: Some(false),
        placement,
        ..request(AddSource::Metainfo(metainfo))
    });
    added.await.unwrap()
}

// `movies` made what `other` says it is.
async fn make(rig: &Rig, movies: &Path, other: Other) {
    match other {
        Other::Nothing => {}
        Other::CategoryDir => rig
            .db
            .insert_category(&CategoryConfig {
                dest_dir: Some(text(movies)),
                ..category("films")
            })
            .unwrap(),
        Other::CategoryIncomplete => rig
            .db
            .insert_category(&CategoryConfig {
                incomplete: IncompleteFolder::Folder(text(movies)),
                ..category("films")
            })
            .unwrap(),
        Other::CategoryNamed => {
            let complete = text(movies.parent().unwrap());
            rig.db.set_setting("complete_dir", &complete).unwrap();
            rig.db.insert_category(&category("movies")).unwrap();
        }
        Other::Setting(key) => rig.db.set_setting(key, &text(movies)).unwrap(),
        Other::DefaultComplete => {
            let mut settings = rig.service.settings();
            settings.complete_dir = movies.to_path_buf();
            rig.service.set_settings(settings).await;
        }
        // Neither has a byte yet, nor anything on disk.
        Other::TorrentIn => {
            let placement = Placement {
                save_path: Some(text(movies)),
                layout: Some(ContentLayout::NoSubfolder),
                ..Placement::default()
            };
            add(
                rig,
                metainfo("later.bin", &[("later.bin", &[9; 3000])], 1000, true),
                placement,
            )
            .await;
        }
        Other::TorrentMovesTo => {
            let placement = Placement {
                save_path: Some(text(movies)),
                download_path: Some(text(&rig.dir.path().join("coming"))),
                ..Placement::default()
            };
            add(
                rig,
                metainfo("later.bin", &[("later.bin", &[9; 3000])], 1000, true),
                placement,
            )
            .await;
        }
    }
}

// The files of `job_id` leave where they are.
async fn leave(rig: &Rig, job_id: JobId, way: Leaves) {
    let work = Location::local(rig.dir.path().join("work"));
    let roots = [rig.service.settings().complete_root()];
    let ids = std::collections::BTreeSet::from([job_id]);
    match way {
        Leaves::Removed => rig.service.remove(job_id, true).await.unwrap(),
        Leaves::Entry => {
            rig.service.remove(job_id, false).await.unwrap();
            let forget = weaver_server_composition::DuplicateIdentityOnDelete::Forget;
            let (_, outcome) = crate::history::delete_files::delete_history_rows(
                &rig.db, &work, &roots, ids, true, forget,
            )
            .await;
            outcome.unwrap();
        }
        Leaves::Archived => {
            rig.service.remove(job_id, false).await.unwrap();
            crate::history::delete_files::archive_history(&rig.db, &work, &roots, ids, 5, 50)
                .await
                .unwrap();
        }
        Leaves::Start => {
            rig.service.stop().await;
            rig.db.mark_torrent_retiring(job_id, true).unwrap();
            let (db, complete) = (rig.db.clone(), roots[0].clone());
            let finished = tokio::task::spawn_blocking(move || {
                let roots = weaver_server_torrent_store::torrents::protected::Roots {
                    complete: &complete,
                    work: &work,
                };
                weaver_server_torrent_store::torrents::service::finish_retiring(&db, roots)
            });
            assert_eq!(finished.await.unwrap().unwrap().len(), 1);
        }
        Leaves::Renamed => {
            rig.service.rename_file(job_id, 1, "x.bin").await.unwrap();
        }
        Leaves::Moved => {
            let to = text(&rig.dir.path().join("elsewhere"));
            rig.service.set_location(job_id, to).await.unwrap();
        }
    }
}

// A torrent whose files are directly in the downloads folder, one of them
// under `movies`, gone, renamed or moved whichever way: the folder it leaves
// empty goes only when it is nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_emptied_folder_that_is_something_else_stays() {
    let others = [
        Other::Nothing,
        Other::CategoryDir,
        Other::CategoryIncomplete,
        Other::CategoryNamed,
        Other::Setting("complete_dir"),
        Other::Setting("output_dir"),
        Other::Setting("torrent.incomplete_dir"),
        Other::Setting("torrent.session_dir"),
        Other::Setting("intermediate_dir"),
        Other::Setting("watch_folder.path"),
        Other::DefaultComplete,
        Other::TorrentIn,
        Other::TorrentMovesTo,
    ];
    let (a, x) = ([1_u8; 3000], [2_u8; 3000]);
    for (way, other) in WAYS
        .into_iter()
        .flat_map(|way| others.map(|other| (way, other)))
    {
        let rig = rig(set_clock());
        on_loopback(&rig.routes);
        rig.service.open().await.unwrap();
        let downloads = rig.dir.path().join("downloads");
        let movies = downloads.join("movies");
        std::fs::create_dir_all(&movies).unwrap();
        std::fs::write(downloads.join("a.bin"), a).unwrap();
        std::fs::write(movies.join("x.bin"), x).unwrap();
        make(&rig, &movies, other).await;
        let files: [(&str, &[u8]); 2] = [("a.bin", &a), ("movies/x.bin", &x)];
        let placement = Placement {
            save_path: Some(text(&downloads)),
            layout: Some(ContentLayout::NoSubfolder),
            seed_mode: true,
            ..Placement::default()
        };
        let job_id = add(&rig, metainfo("set", &files, 1000, false), placement).await;
        leave(&rig, job_id, way).await;
        assert!(!movies.join("x.bin").exists(), "{way:?} {other:?}");
        assert_eq!(
            movies.exists(),
            other != Other::Nothing,
            "{way:?} {other:?}"
        );
        assert!(downloads.is_dir());
        rig.service.stop().await;
    }
}

// A torrent named like a category's folder, its own folder that one: its
// files go, and the folder stays with no mark of the torrent's left on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_category_folder_that_was_a_torrents_own_stays() {
    let a = [1_u8; 3000];
    let ways = WAYS.into_iter().filter(|way| *way != Leaves::Renamed);
    for (way, category_in) in ways.flat_map(|way| [None, Some(""), Some("sub")].map(|at| (way, at)))
    {
        let is_category = category_in.is_some();
        let rig = rig(set_clock());
        on_loopback(&rig.routes);
        rig.service.open().await.unwrap();
        let downloads = rig.dir.path().join("downloads");
        let movies = downloads.join("movies");
        std::fs::create_dir_all(&downloads).unwrap();
        // The folder itself, or one in it.
        if let Some(at) = category_in {
            let of_category = movies.join(at);
            std::fs::create_dir_all(&of_category).unwrap();
            make(&rig, &of_category, Other::CategoryDir).await;
        }
        let files: [(&str, &[u8]); 1] = [("in/a.bin", &a)];
        let placement = Placement {
            save_path: Some(text(&downloads)),
            ..Placement::default()
        };
        let job_id = add(&rig, metainfo("movies", &files, 1000, false), placement).await;
        fetch_every_piece(&rig.service, job_id, &a).await;
        assert!(movies.join("in/a.bin").exists());
        leave(&rig, job_id, way).await;
        assert_eq!(movies.exists(), is_category, "{way:?} {category_in:?}");
        if let Some(at) = category_in {
            let of_category = movies.join(at);
            let left: Vec<_> = std::fs::read_dir(&of_category).unwrap().flatten().collect();
            assert!(left.is_empty(), "{way:?} {at:?}: {left:?}");
        }
        rig.service.stop().await;
    }
}
