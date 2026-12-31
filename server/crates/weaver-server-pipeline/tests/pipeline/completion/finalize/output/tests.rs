// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::jobs::queries::JobsInternalQueries;
use weaver_server_disk::runtime::fs::{
    FirstStep, NameCalls, Placement, Placing, StepsRefused, place_for_delivery,
};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use weaver_server_disk::runtime::fs::{Refusal, RefusalCause};
use weaver_server_disk::store::{Disk, Location};

fn at(path: impl Into<PathBuf>) -> Location {
    Location::local(path)
}

#[test]
fn safe_move_uses_rename_without_copy_on_the_same_filesystem() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("source.bin");
    let dst = temp.path().join("dest.bin");
    std::fs::write(&src, b"renamed payload").unwrap();
    let counters = Arc::new(PhaseCounters::default());
    let rename_calls = std::cell::Cell::new(0usize);
    let copy_calls = std::cell::Cell::new(0usize);

    move_path_with_safe_rename_or_copy_fallback_using(
        &at(&src),
        &at(&dst),
        b"renamed payload".len() as u64,
        Arc::clone(&counters),
        |src, dst| {
            rename_calls.set(rename_calls.get() + 1);
            weaver_server_disk::runtime::fs::place_no_overwrite(
                &Location::local(src.on_this_machine()?),
                &Location::local(dst.on_this_machine()?),
            )
        },
        |_, _, _| {
            copy_calls.set(copy_calls.get() + 1);
            Ok(1)
        },
    )
    .unwrap();

    assert_eq!(rename_calls.get(), 1);
    assert_eq!(copy_calls.get(), 0);
    assert!(!src.exists());
    assert_eq!(std::fs::read(&dst).unwrap(), b"renamed payload");
    assert_eq!(
        counters.completed_bytes.load(Ordering::Relaxed),
        b"renamed payload".len() as u64
    );
}

#[test]
fn same_filesystem_directory_publication_renames_without_copy() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("source");
    let dst = temp.path().join("dest");
    std::fs::create_dir(&src).unwrap();
    std::fs::write(src.join("payload.bin"), b"renamed payload").unwrap();
    let copy_calls = std::cell::Cell::new(0usize);

    move_path_with_safe_rename_or_copy_fallback_using(
        &at(&src),
        &at(&dst),
        b"renamed payload".len() as u64,
        Arc::new(PhaseCounters::default()),
        |src, dst| {
            Ok(place_for_delivery(
                Disk::local(),
                src,
                dst,
                Placing::ByName,
            )?)
        },
        |_, _, _| {
            copy_calls.set(copy_calls.get() + 1);
            Ok(1)
        },
    )
    .unwrap();

    assert_eq!(copy_calls.get(), 0);
    assert!(!src.exists());
    assert_eq!(
        std::fs::read(dst.join("payload.bin")).unwrap(),
        b"renamed payload"
    );
}

#[test]
fn safe_move_uses_exactly_one_copy_after_cross_device_rename_failure() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("source.bin");
    let dst = temp.path().join("dest.bin");
    std::fs::write(&src, b"copied payload").unwrap();
    let counters = Arc::new(PhaseCounters::default());
    let rename_calls = std::cell::Cell::new(0usize);
    let copy_calls = std::cell::Cell::new(0usize);

    move_path_with_safe_rename_or_copy_fallback_using(
        &at(&src),
        &at(&dst),
        b"copied payload".len() as u64,
        Arc::clone(&counters),
        |_, _| {
            rename_calls.set(rename_calls.get() + 1);
            Ok(Placement::Copy {
                why: StepsRefused::default(),
                error: std::io::Error::new(std::io::ErrorKind::CrossesDevices, "simulated EXDEV"),
            })
        },
        |src, dst, counters| {
            copy_calls.set(copy_calls.get() + 1);
            move_path_with_copy_fallback(src, dst, counters)
        },
    )
    .unwrap();

    assert_eq!(rename_calls.get(), 1);
    assert_eq!(copy_calls.get(), 1);
    assert!(!src.exists());
    assert_eq!(std::fs::read(&dst).unwrap(), b"copied payload");
    assert_eq!(
        counters.completed_bytes.load(Ordering::Relaxed),
        b"copied payload".len() as u64
    );
}

#[test]
fn safe_move_does_not_copy_after_an_unrelated_rename_failure() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("source.bin");
    let dst = temp.path().join("dest.bin");
    std::fs::write(&src, b"unmoved payload").unwrap();
    let counters = Arc::new(PhaseCounters::default());
    let copy_calls = std::cell::Cell::new(0usize);

    let error = move_path_with_safe_rename_or_copy_fallback_using(
        &at(&src),
        &at(&dst),
        b"unmoved payload".len() as u64,
        counters,
        |_, _| {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "simulated",
            ))
        },
        |_, _, _| {
            copy_calls.set(copy_calls.get() + 1);
            Ok(1)
        },
    )
    .unwrap_err();

    assert!(
        matches!(&error, EntryNotMoved::Step(step) if step.kind() == std::io::ErrorKind::PermissionDenied),
        "{error:?}"
    );
    assert_eq!(copy_calls.get(), 0);
    assert_eq!(std::fs::read(&src).unwrap(), b"unmoved payload");
    assert!(!dst.exists());
}

#[test]
fn copy_fallback_copies_file_then_removes_source() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("source.bin");
    let dst = temp.path().join("dest").join("source.bin");
    std::fs::write(&src, b"copied payload").unwrap();

    let counters = PhaseCounters::default();
    move_path_with_copy_fallback(&at(&src), &at(&dst), &counters).unwrap();

    assert!(!src.exists());
    assert_eq!(std::fs::read(&dst).unwrap(), b"copied payload");
    assert_eq!(
        counters.completed_bytes.load(Ordering::Relaxed),
        b"copied payload".len() as u64
    );
}

#[test]
fn copy_fallback_does_not_overwrite_destination() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("source.bin");
    let dst = temp.path().join("dest.bin");
    std::fs::write(&src, b"source payload").unwrap();
    std::fs::write(&dst, b"existing payload").unwrap();

    let counters = PhaseCounters::default();
    let error = move_path_with_copy_fallback(&at(&src), &at(&dst), &counters).unwrap_err();

    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&src).unwrap(), b"source payload");
    assert_eq!(std::fs::read(&dst).unwrap(), b"existing payload");
}

#[test]
fn copy_cleanup_does_not_remove_replaced_parent_destination() {
    let temp = tempfile::tempdir().unwrap();
    let parent = temp.path().join("dest");
    let replaced_parent = temp.path().join("dest-replaced");
    let dst = parent.join("payload.bin");
    std::fs::create_dir(&parent).unwrap();
    let created = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&dst)
        .unwrap();
    std::fs::write(&dst, b"copied payload").unwrap();

    // Windows cannot rename a directory containing an open file. Reopen
    // the original file after moving it to preserve the identity mismatch.
    drop(created);
    std::fs::rename(&parent, &replaced_parent).unwrap();
    let created = std::fs::File::open(replaced_parent.join("payload.bin")).unwrap();
    std::fs::create_dir(&parent).unwrap();
    std::fs::write(&dst, b"new occupant").unwrap();

    file_cache::discard_created_file(created, &Location::local(&dst));

    assert_eq!(std::fs::read(&dst).unwrap(), b"new occupant");
    assert_eq!(
        std::fs::read(replaced_parent.join("payload.bin")).unwrap(),
        b"copied payload"
    );
}

#[tokio::test]
async fn destination_claim_skips_a_directory_populated_by_another_process() {
    let temp = tempfile::tempdir().unwrap();
    let parent = temp.path().join("complete");
    let occupied = parent.join("release");
    std::fs::create_dir_all(&occupied).unwrap();
    std::fs::write(occupied.join("blocked.exe"), b"existing payload").unwrap();

    let claimed = claim_complete_destination_path(
        &Location::local(&parent),
        "release",
        JobId(42),
        &HashSet::new(),
    )
    .await
    .unwrap();

    assert_eq!(claimed, parent.join("release.#42"));
    assert_eq!(
        std::fs::read(occupied.join("blocked.exe")).unwrap(),
        b"existing payload"
    );
    assert!(std::fs::read_dir(claimed).unwrap().next().is_none());
}

fn original_title(title: &str) -> Vec<(String, String)> {
    vec![(
        crate::ingest::ORIGINAL_TITLE_METADATA_KEY.to_string(),
        title.to_string(),
    )]
}

#[tokio::test]
async fn completed_output_folder_is_named_after_the_original_release_title() {
    let temp = tempfile::tempdir().unwrap();
    let parent = temp.path().join("complete");
    let cases = [
        // A season pack keeps its season.
        (
            "Copper Meadow",
            original_title("Copper.Meadow.S06.1080p.WEB.h264-GRP"),
            "Copper.Meadow.S06.1080p.WEB.h264-GRP",
        ),
        // A multi-episode release keeps every episode.
        (
            "Copper Meadow — S11E42",
            original_title("Copper.Meadow.S11E42-E43.720p.HDTV.x264-GRP"),
            "Copper.Meadow.S11E42-E43.720p.HDTV.x264-GRP",
        ),
        // A movie keeps its year.
        (
            "Lantern Field",
            original_title("Lantern.Field.2019.2160p.BluRay.x265-GRP"),
            "Lantern.Field.2019.2160p.BluRay.x265-GRP",
        ),
        // A path separator cannot escape the category folder, and a trailing
        // dot is dropped.
        (
            "Lantern Field",
            original_title("../Lantern/Field.2019.1080p-GRP."),
            "_Lantern_Field.2019.1080p-GRP",
        ),
        // No original title: the display name, as before.
        ("Copper Meadow", Vec::new(), "Copper Meadow"),
    ];

    for (job, (display, metadata, expected)) in cases.into_iter().enumerate() {
        let folder = crate::ingest::completed_folder_name(display, &metadata);
        assert_eq!(folder, expected);
        let claimed = claim_complete_destination_path(
            &Location::local(&parent),
            &folder,
            JobId(job as u64),
            &HashSet::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            claimed.parent(),
            Some(Location::local(&parent)),
            "{expected}"
        );
        assert_eq!(claimed.file_name().unwrap(), expected);
    }
}

#[tokio::test]
async fn a_second_job_with_the_same_release_title_gets_its_own_folder() {
    let temp = tempfile::tempdir().unwrap();
    let parent = temp.path().join("complete");
    let metadata = original_title("Copper.Meadow.S06.1080p.WEB.h264-GRP");
    let folder = crate::ingest::completed_folder_name("Copper Meadow", &metadata);

    let first = claim_complete_destination_path(
        &Location::local(&parent),
        &folder,
        JobId(41),
        &HashSet::new(),
    )
    .await
    .unwrap();
    let second = claim_complete_destination_path(
        &Location::local(&parent),
        &folder,
        JobId(42),
        &HashSet::new(),
    )
    .await
    .unwrap();

    assert_eq!(first, parent.join("Copper.Meadow.S06.1080p.WEB.h264-GRP"));
    assert_eq!(
        second,
        parent.join("Copper.Meadow.S06.1080p.WEB.h264-GRP.#42")
    );
}

#[tokio::test]
async fn final_move_does_not_overwrite_existing_destination_file() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let staging = temp.path().join("staging");
    let dest = temp.path().join("complete");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::create_dir_all(&dest).unwrap();
    let src = staging.join("payload.bin");
    let dst = dest.join("payload.bin");
    std::fs::write(&src, b"new payload").unwrap();
    std::fs::write(&dst, b"existing payload").unwrap();

    let error = match run_move_to_complete(
        JobId(1),
        at(working),
        Some(at(staging)),
        at(dest),
        Arc::new(PhaseCounters::default()),
        None,
        DeliveryPolicySource::Job(Arc::new(PostProcessingSettings::default())),
        HashSet::new(),
        None,
    )
    .await
    {
        Ok(_) => panic!("final move should reject an occupied destination"),
        Err(error) => error,
    };

    assert!(error.to_string().contains("populated before publication"));
    assert_eq!(std::fs::read(&src).unwrap(), b"new payload");
    assert_eq!(std::fs::read(&dst).unwrap(), b"existing payload");
}

#[test]
fn copy_fallback_moves_nested_directory_contents() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("source-dir");
    let nested = src.join("nested");
    let dst = temp.path().join("dest-dir");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::write(nested.join("payload.bin"), b"nested payload").unwrap();

    let counters = PhaseCounters::default();
    move_path_with_copy_fallback(&at(&src), &at(&dst), &counters).unwrap();

    assert!(!src.exists());
    assert_eq!(
        std::fs::read(dst.join("nested").join("payload.bin")).unwrap(),
        b"nested payload"
    );
}

#[test]
fn copy_fallback_does_not_overwrite_destination_directory() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("source-dir");
    let dst = temp.path().join("dest-dir");
    std::fs::create_dir(&src).unwrap();
    std::fs::write(src.join("source.bin"), b"source payload").unwrap();
    std::fs::create_dir(&dst).unwrap();
    std::fs::write(dst.join("existing.bin"), b"existing payload").unwrap();

    let counters = PhaseCounters::default();
    let error = move_path_with_copy_fallback(&at(&src), &at(&dst), &counters).unwrap_err();

    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(
        std::fs::read(src.join("source.bin")).unwrap(),
        b"source payload"
    );
    assert_eq!(
        std::fs::read(dst.join("existing.bin")).unwrap(),
        b"existing payload"
    );
}

#[cfg(unix)]
#[test]
fn copy_fallback_preserves_nested_symlink_entries() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("source-dir");
    let nested = src.join("nested");
    let dst = temp.path().join("dest-dir");
    let target = temp.path().join("target.bin");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::write(&target, b"target payload").unwrap();
    std::os::unix::fs::symlink(&target, nested.join("linked.bin")).unwrap();

    let counters = PhaseCounters::default();
    move_path_with_copy_fallback(&at(&src), &at(&dst), &counters).unwrap();

    assert!(!src.exists());
    let placed = dst.join("nested").join("linked.bin");
    assert!(
        std::fs::symlink_metadata(&placed)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(std::fs::read_link(placed).unwrap(), target);
}

#[cfg(unix)]
#[tokio::test]
async fn final_move_refuses_symlink_entries_and_releases_its_empty_destination_claim() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let staging = temp.path().join("staging");
    let dest = temp.path().join("complete");
    let target = temp.path().join("target.bin");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::create_dir(&dest).unwrap();
    std::fs::write(&target, b"target payload").unwrap();
    std::os::unix::fs::symlink(&target, staging.join("linked.bin")).unwrap();

    let result = run_move_to_complete(
        JobId(1),
        at(working),
        Some(at(staging)),
        at(&dest),
        Arc::new(PhaseCounters::default()),
        None,
        DeliveryPolicySource::Job(Arc::new(PostProcessingSettings::default())),
        HashSet::new(),
        None,
    )
    .await
    .unwrap_err();

    assert!(result.to_string().contains("link or reparse point"));
    assert!(!dest.exists());
}

// The seam the rename pass runs at has to see both delivery routes as one set.
// Extraction writes members into the working root and direct-store commits
// them into staging; only after this move do they share a directory, and the
// dominance test that picks the payload is meaningless before then.
#[tokio::test]
async fn the_rename_pass_sees_staging_and_working_output_as_one_delivery() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let staging = temp.path().join("staging");
    let dest = temp.path().join("complete");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::create_dir(&dest).unwrap();

    // The payload arrives by the direct-store route...
    let payload = std::fs::File::create(staging.join("Yb5drZSkNi20UCMkb.mkv")).unwrap();
    payload.set_len(64 * 1024 * 1024).unwrap();
    // ...and its subtitle by the extraction route.
    std::fs::write(working.join("Yb5drZSkNi20UCMkb.eng.srt"), b"1\n").unwrap();

    let result = run_move_to_complete(
        JobId(1),
        at(working),
        Some(at(staging)),
        at(&dest),
        Arc::new(PhaseCounters::default()),
        Some(DeliveryNamingPlan {
            job_display_name: "Silver Horizon 2024".to_string(),
            srrdb: None,
            recovery: Default::default(),
        }),
        DeliveryPolicySource::Job(Arc::new(PostProcessingSettings::default())),
        HashSet::new(),
        None,
    )
    .await
    .unwrap();

    assert_eq!(result.moved_entries, 2);
    // Each entry was placed by one step, and none was copied.
    let placed = result.tally.link + result.tally.exclusive_rename + result.tally.folder_rename;
    assert_eq!((placed, result.tally.copied), (2, 0), "{:?}", result.tally);
    assert_eq!(result.renamed_members.len(), 2);
    assert!(dest.join("Silver Horizon 2024.mkv").is_file());
    assert!(dest.join("Silver Horizon 2024.eng.srt").is_file());
    assert!(!dest.join("Yb5drZSkNi20UCMkb.mkv").exists());
}

// The pass is a policy, not a stage: with it off the move places exactly what
// it was given.
#[tokio::test]
async fn a_disabled_rename_pass_places_the_obfuscated_names_untouched() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let dest = temp.path().join("complete");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::create_dir(&dest).unwrap();
    let payload = std::fs::File::create(working.join("Yb5drZSkNi20UCMkb.mkv")).unwrap();
    payload.set_len(64 * 1024 * 1024).unwrap();

    let result = run_move_to_complete(
        JobId(1),
        at(working),
        None,
        at(&dest),
        Arc::new(PhaseCounters::default()),
        None,
        DeliveryPolicySource::Job(Arc::new(PostProcessingSettings::default())),
        HashSet::new(),
        None,
    )
    .await
    .unwrap();

    assert!(result.renamed_members.is_empty());
    assert!(dest.join("Yb5drZSkNi20UCMkb.mkv").is_file());
}

// The chunk workspace is scratch the job wrote beside its output; once the
// output is published, the working directory goes, the workspace with it.
#[tokio::test]
async fn final_move_removes_the_working_directory_with_its_chunk_workspace() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let dest = temp.path().join("complete");
    std::fs::create_dir_all(working.join(".weaver-chunks")).unwrap();
    std::fs::create_dir(&dest).unwrap();
    std::fs::write(working.join("payload.bin"), b"payload").unwrap();
    std::fs::write(working.join(".weaver-chunks/scratch-0"), b"scratch").unwrap();

    run_move_to_complete(
        JobId(1),
        at(&working),
        None,
        at(&dest),
        Arc::new(PhaseCounters::default()),
        None,
        DeliveryPolicySource::Job(Arc::new(PostProcessingSettings::default())),
        HashSet::new(),
        None,
    )
    .await
    .unwrap();

    assert_eq!(std::fs::read(dest.join("payload.bin")).unwrap(), b"payload");
    assert!(!dest.join(".weaver-chunks").exists());
    assert!(!working.exists());
}

#[test]
fn prepublication_scan_checks_both_delivery_roots() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let staging = temp.path().join("staging");
    std::fs::create_dir_all(working.join("nested")).unwrap();
    std::fs::create_dir_all(staging.join("extras")).unwrap();
    std::fs::write(working.join("safe.mkv"), b"safe").unwrap();
    std::fs::write(staging.join("extras/Payload.EXE"), b"rejected").unwrap();

    let settings = PostProcessingSettings {
        unacceptable_extensions: vec!["EXE".into()],
        unwanted_extension_action: crate::post_processing::model::UnwantedExtensionAction::FailJob,
        ..PostProcessingSettings::default()
    }
    .normalized()
    .unwrap();
    let error = validate_delivery_sources(
        &at(&working),
        Some(&at(&staging)),
        &settings,
        &HashSet::new(),
    )
    .unwrap_err();

    assert_eq!(
        error.to_string(),
        "unwanted extension '.exe' in 'extras/Payload.EXE'"
    );
    assert!(working.join("safe.mkv").exists());
    assert!(staging.join("extras/Payload.EXE").exists());
}

// The delete action removes each file with an unwanted extension from both
// delivery roots and passes the rest: exactly the wanted files are left.
#[test]
fn prepublication_scan_removes_unwanted_files_under_the_delete_action() {
    use crate::post_processing::model::UnwantedExtensionAction;

    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let staging = temp.path().join("staging");
    std::fs::create_dir_all(working.join("nested")).unwrap();
    std::fs::create_dir_all(staging.join("extras")).unwrap();
    std::fs::write(working.join("safe.mkv"), b"safe").unwrap();
    std::fs::write(working.join("nested/setup.exe"), b"removed").unwrap();
    std::fs::write(staging.join("extras/Payload.EXE"), b"removed").unwrap();
    std::fs::write(staging.join("extras/notes.nfo"), b"kept").unwrap();

    let settings = PostProcessingSettings {
        unacceptable_extensions: vec!["EXE".into()],
        unwanted_extension_action: UnwantedExtensionAction::DeleteFiles,
        ..PostProcessingSettings::default()
    }
    .normalized()
    .unwrap();
    let validation = validate_delivery_sources(
        &at(&working),
        Some(&at(&staging)),
        &settings,
        &HashSet::new(),
    )
    .unwrap();

    assert_eq!(validation.total_bytes, 8);
    let mut left: Vec<PathBuf> = walkdir_files(temp.path());
    left.sort();
    assert_eq!(
        left,
        vec![staging.join("extras/notes.nfo"), working.join("safe.mkv"),]
    );
}

// A folder the delete action leaves empty goes with the files, and so does a
// parent it leaves empty in turn; a folder still holding a wanted file stays,
// as do one that was empty before and the delivery root itself.
#[test]
fn prepublication_scan_removes_folders_the_delete_action_empties() {
    use crate::post_processing::model::UnwantedExtensionAction;

    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let staging = temp.path().join("staging");
    std::fs::create_dir_all(working.join("show/extras/tools")).unwrap();
    std::fs::create_dir_all(working.join("show/season 1")).unwrap();
    std::fs::create_dir_all(working.join("show/empty before")).unwrap();
    std::fs::create_dir_all(working.join("bundle/inner")).unwrap();
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::write(working.join("show/extras/tools/setup.exe"), b"removed").unwrap();
    std::fs::write(working.join("show/extras/run.exe"), b"removed").unwrap();
    std::fs::write(working.join("show/season 1/episode.mkv"), b"kept").unwrap();
    std::fs::write(working.join("show/season 1/patch.exe"), b"removed").unwrap();
    std::fs::write(working.join("bundle/inner/a.exe"), b"removed").unwrap();
    std::fs::write(staging.join("only.exe"), b"removed").unwrap();

    let settings = PostProcessingSettings {
        unacceptable_extensions: vec!["exe".into()],
        unwanted_extension_action: UnwantedExtensionAction::DeleteFiles,
        ..PostProcessingSettings::default()
    }
    .normalized()
    .unwrap();
    let validation = validate_delivery_sources(
        &at(&working),
        Some(&at(&staging)),
        &settings,
        &HashSet::new(),
    )
    .unwrap();

    assert_eq!(validation.total_bytes, 4);
    assert!(!working.join("show/extras").exists());
    assert!(!working.join("bundle").exists());
    assert!(working.join("show/season 1/episode.mkv").is_file());
    assert!(working.join("show/empty before").is_dir());
    assert!(working.is_dir());
    assert!(staging.is_dir());
    assert_eq!(std::fs::read_dir(&staging).unwrap().count(), 0);
}

// A folder left empty is kept under the fail action, which deletes nothing.
#[test]
fn prepublication_scan_keeps_folders_under_the_fail_action() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    std::fs::create_dir_all(working.join("show/empty before")).unwrap();
    std::fs::write(working.join("show/episode.mkv"), b"kept").unwrap();

    let validation = validate_delivery_sources(
        &at(&working),
        None,
        &PostProcessingSettings::default(),
        &HashSet::new(),
    )
    .unwrap();

    assert_eq!(validation.total_bytes, 4);
    assert!(working.join("show/empty before").is_dir());
}

fn walkdir_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}

// The Windows arm of the guard reads a raw attribute bit rather than asking
// `FileType`, so an inverted or mistyped mask would reject every ordinary
// delivery instead of just the redirecting ones. The Unix symlink tests
// cannot see that: this one runs on every platform.
#[test]
fn ordinary_files_and_directories_are_not_treated_as_links() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("payload.mkv");
    let directory = temp.path().join("season one");
    std::fs::write(&file, b"payload").unwrap();
    std::fs::create_dir(&directory).unwrap();

    for path in [&file, &directory] {
        let look = Disk::local().stat_entry_blocking(&at(path)).unwrap();
        assert!(
            !look.redirects,
            "{} was refused as a link or reparse point",
            path.display()
        );
    }
}

#[cfg(unix)]
#[test]
fn prepublication_scan_refuses_symlinked_directories() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let outside = temp.path().join("outside");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("payload.exe"), b"rejected if followed").unwrap();
    symlink(&outside, working.join("linked")).unwrap();

    let settings = PostProcessingSettings {
        unacceptable_extensions: vec!["exe".into()],
        ..PostProcessingSettings::default()
    };

    let error =
        validate_delivery_sources(&at(&working), None, &settings, &HashSet::new()).unwrap_err();
    assert!(matches!(
        error,
        ScanFailure::Refused(DeliverySourceFault::Link { .. })
    ));
}

#[test]
fn prepublication_scan_handles_deep_output_trees_iteratively() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let mut nested = working.clone();
    for _ in 0..128 {
        nested.push("nested");
    }
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::write(nested.join("payload.mkv"), b"safe").unwrap();

    let validation = validate_delivery_sources(
        &at(&working),
        None,
        &PostProcessingSettings::default(),
        &HashSet::new(),
    )
    .unwrap();

    assert_eq!(validation.total_bytes, 4);
}

// A job on two devices delivers from its staging directory first: the
// staging directory's marker and chunk directory are its own and are never
// published, and a directory both roots hold is joined.
#[tokio::test]
async fn final_move_publishes_the_staged_delivery_without_its_marker_and_joins_shared_directories()
{
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let staging = temp.path().join("staging");
    let dest = temp.path().join("complete");
    std::fs::create_dir_all(working.join("Sample")).unwrap();
    std::fs::create_dir_all(staging.join("Sample")).unwrap();
    std::fs::create_dir_all(staging.join(".weaver-chunks")).unwrap();
    std::fs::create_dir(&dest).unwrap();
    std::fs::write(staging.join(WORKING_DIR_MARKER), b"marker").unwrap();
    std::fs::write(staging.join("movie.mkv"), b"movie").unwrap();
    std::fs::write(staging.join("Sample/sample.mkv"), b"sample").unwrap();
    std::fs::write(working.join("Sample/sample.srt"), b"subs").unwrap();

    run_move_to_complete(
        JobId(1),
        at(&working),
        Some(at(&staging)),
        at(&dest),
        Arc::new(PhaseCounters::default()),
        None,
        DeliveryPolicySource::Job(Arc::new(PostProcessingSettings::default())),
        HashSet::new(),
        None,
    )
    .await
    .unwrap();

    assert_eq!(std::fs::read(dest.join("movie.mkv")).unwrap(), b"movie");
    assert_eq!(
        std::fs::read(dest.join("Sample/sample.mkv")).unwrap(),
        b"sample"
    );
    assert_eq!(
        std::fs::read(dest.join("Sample/sample.srt")).unwrap(),
        b"subs"
    );
    assert!(!dest.join(WORKING_DIR_MARKER).exists());
    assert!(!dest.join(".weaver-chunks").exists());
    assert!(!staging.exists());
}

// A failed job keeps what it delivered in its working directory, so what its
// staging directory holds goes back there, and the staging directory goes.
#[test]
fn a_failed_job_s_staged_delivery_returns_to_its_working_directory() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let staging = temp.path().join("staging");
    std::fs::create_dir_all(working.join("Sample")).unwrap();
    std::fs::create_dir_all(staging.join("Sample")).unwrap();
    std::fs::write(working.join(WORKING_DIR_MARKER), b"working marker").unwrap();
    std::fs::write(staging.join(WORKING_DIR_MARKER), b"staging marker").unwrap();
    std::fs::write(staging.join("movie.mkv"), b"movie").unwrap();
    std::fs::write(staging.join("Sample/sample.mkv"), b"sample").unwrap();
    std::fs::write(working.join("Sample/sample.srt"), b"subs").unwrap();

    return_staged_delivery_using(
        &at(&staging),
        &at(&working),
        move_path_with_safe_rename_or_copy_fallback,
    )
    .unwrap();

    assert_eq!(std::fs::read(working.join("movie.mkv")).unwrap(), b"movie");
    assert_eq!(
        std::fs::read(working.join("Sample/sample.mkv")).unwrap(),
        b"sample"
    );
    assert_eq!(
        std::fs::read(working.join("Sample/sample.srt")).unwrap(),
        b"subs"
    );
    assert_eq!(
        std::fs::read(working.join(WORKING_DIR_MARKER)).unwrap(),
        b"working marker"
    );
    assert!(!staging.exists());
}

// Every file under `dir` with what it holds.
fn files_under(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return found;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files_under(&path));
        } else {
            let bytes = std::fs::read(&path).unwrap();
            found.push((path, bytes));
        }
    }
    found
}

fn held_somewhere(root: &Path, bytes: &[u8]) -> bool {
    files_under(root).iter().any(|(_, held)| held == bytes)
}

// A working directory and a staging directory, each with its marker.
fn failed_delivery(root: &Path) -> (PathBuf, PathBuf) {
    let working = root.join("working");
    let staging = root.join("staging");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::write(working.join(WORKING_DIR_MARKER), b"working marker").unwrap();
    std::fs::write(staging.join(WORKING_DIR_MARKER), b"staging marker").unwrap();
    (working, staging)
}

// The way back was cut short part way through a copy: the whole file is the
// staged one, and it takes its name back from the copy.
#[test]
fn a_whole_staged_file_replaces_its_copy_cut_short_in_the_working_directory() {
    let temp = tempfile::tempdir().unwrap();
    let (working, staging) = failed_delivery(temp.path());
    std::fs::write(staging.join("movie.mkv"), b"the whole movie").unwrap();
    std::fs::write(working.join("movie.mkv"), b"the whole").unwrap();

    let returned = return_staged_delivery_using(
        &at(&staging),
        &at(&working),
        move_path_with_safe_rename_or_copy_fallback,
    );

    assert!(
        held_somewhere(temp.path(), b"the whole movie"),
        "{returned:?}"
    );
    assert_eq!(returned.unwrap(), StagedReturn::Whole);
    assert_eq!(
        std::fs::read(working.join("movie.mkv")).unwrap(),
        b"the whole movie"
    );
    assert!(!staging.exists());
}

#[test]
fn a_folder_both_hold_loses_no_staged_file_whose_name_is_taken() {
    let temp = tempfile::tempdir().unwrap();
    let (working, staging) = failed_delivery(temp.path());
    std::fs::create_dir_all(working.join("Sample")).unwrap();
    std::fs::create_dir_all(staging.join("Sample")).unwrap();
    std::fs::write(staging.join("Sample/cut.mkv"), b"the whole sample").unwrap();
    std::fs::write(working.join("Sample/cut.mkv"), b"the").unwrap();
    std::fs::write(staging.join("Sample/other.mkv"), b"staged").unwrap();
    std::fs::write(working.join("Sample/other.mkv"), b"worked").unwrap();
    std::fs::write(staging.join("Sample/free.srt"), b"subs").unwrap();

    let returned = return_staged_delivery_using(
        &at(&staging),
        &at(&working),
        move_path_with_safe_rename_or_copy_fallback,
    );

    for bytes in [&b"the whole sample"[..], b"staged", b"worked", b"subs"] {
        assert!(held_somewhere(temp.path(), bytes), "{returned:?}");
    }
    assert_eq!(returned.unwrap(), StagedReturn::Left { entries: 1 });
    assert_eq!(
        std::fs::read(working.join("Sample/cut.mkv")).unwrap(),
        b"the whole sample"
    );
    assert_eq!(
        std::fs::read(working.join("Sample/free.srt")).unwrap(),
        b"subs"
    );
    // Only the file whose name is taken is left, beside the marker.
    let left = files_under(&staging);
    assert_eq!(left.len(), 2, "{left:?}");
    assert_eq!(
        std::fs::read(staging.join("Sample/other.mkv")).unwrap(),
        b"staged"
    );
}

#[test]
fn a_staged_file_whose_name_another_file_took_stays_staged() {
    let temp = tempfile::tempdir().unwrap();
    let (working, staging) = failed_delivery(temp.path());
    std::fs::write(staging.join("movie.mkv"), b"staged").unwrap();
    std::fs::write(working.join("movie.mkv"), b"worked").unwrap();

    let returned = return_staged_delivery_using(
        &at(&staging),
        &at(&working),
        move_path_with_safe_rename_or_copy_fallback,
    );

    assert!(held_somewhere(temp.path(), b"worked"), "{returned:?}");
    assert!(held_somewhere(temp.path(), b"staged"), "{returned:?}");
    assert_eq!(returned.unwrap(), StagedReturn::Left { entries: 1 });
    assert_eq!(
        std::fs::read(staging.join(WORKING_DIR_MARKER)).unwrap(),
        b"staging marker"
    );

    // Tried again once the name is free, it goes back.
    std::fs::rename(working.join("movie.mkv"), working.join("other.mkv")).unwrap();
    let returned = return_staged_delivery_using(
        &at(&staging),
        &at(&working),
        move_path_with_safe_rename_or_copy_fallback,
    );
    assert_eq!(returned.unwrap(), StagedReturn::Whole);
    assert_eq!(std::fs::read(working.join("movie.mkv")).unwrap(), b"staged");
    assert_eq!(std::fs::read(working.join("other.mkv")).unwrap(), b"worked");
    assert!(!staging.exists());
}

// A copy stopped after its last byte and before its source was removed.
#[test]
fn a_staged_file_already_copied_whole_goes() {
    let temp = tempfile::tempdir().unwrap();
    let (working, staging) = failed_delivery(temp.path());
    std::fs::write(staging.join("movie.mkv"), b"movie").unwrap();
    std::fs::write(working.join("movie.mkv"), b"movie").unwrap();

    let returned = return_staged_delivery_using(
        &at(&staging),
        &at(&working),
        move_path_with_safe_rename_or_copy_fallback,
    );

    assert_eq!(returned.unwrap(), StagedReturn::Whole);
    assert_eq!(std::fs::read(working.join("movie.mkv")).unwrap(), b"movie");
    assert!(!staging.exists());
}

// The staging directory goes with its marker and its chunk directory, and
// never with anything else.
#[test]
fn a_staging_directory_goes_only_with_what_is_its_own() {
    let temp = tempfile::tempdir().unwrap();
    let (_, staging) = failed_delivery(temp.path());
    std::fs::create_dir_all(staging.join(".weaver-chunks/movie")).unwrap();
    std::fs::write(staging.join("movie.mkv"), b"movie").unwrap();

    assert_eq!(remove_emptied_staging(&at(&staging)).unwrap(), 1);
    assert_eq!(std::fs::read(staging.join("movie.mkv")).unwrap(), b"movie");
    assert!(staging.join(WORKING_DIR_MARKER).is_file());

    std::fs::remove_file(staging.join("movie.mkv")).unwrap();
    assert_eq!(remove_emptied_staging(&at(&staging)).unwrap(), 0);
    assert!(!staging.exists());
    assert_eq!(remove_emptied_staging(&at(&staging)).unwrap(), 0);
}

// A staged delivery that cannot all go back still releases the working
// directory: the graph's internals go, what came back stays, and what could
// not move stays in the staging directory, the job's for as long as its
// record stands.
#[test]
fn a_failed_return_still_releases_the_working_directory_and_keeps_the_rest_staged() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("intermediate");
    let working = root.join("Silver Horizon");
    let staging = temp.path().join("complete/.weaver-staging/31");
    std::fs::create_dir_all(working.join(weaver_graph::names::INTERNAL_DIR)).unwrap();
    std::fs::create_dir_all(working.join(weaver_graph::names::CACHE_DIR)).unwrap();
    std::fs::create_dir_all(&staging).unwrap();
    crate::jobs::working_dir::mark_weaver_owned_working_dir(
        &Location::local(&root),
        &Location::local(&working),
        JobId(31),
    )
    .unwrap();
    std::fs::write(
        working.join(weaver_graph::names::INTERNAL_DIR).join("0"),
        b"chunk",
    )
    .unwrap();
    std::fs::write(staging.join(WORKING_DIR_MARKER), b"staging marker").unwrap();
    std::fs::write(staging.join("a.mkv"), b"first").unwrap();
    std::fs::write(staging.join("b.mkv"), b"second").unwrap();

    // The first entry moves; the second finds the disk full.
    let moved = std::cell::RefCell::new(Vec::new());
    let released = release_failed_delivery_using(
        &Location::local(&root),
        &Location::local(&working),
        Some(&at(&staging)),
        JobId(31),
        |src: &Location, dst: &Location, bytes: u64, counters: Arc<PhaseCounters>| {
            if !moved.borrow().is_empty() {
                return Err(EntryNotMoved::Copy {
                    step: std::io::Error::from(std::io::ErrorKind::CrossesDevices),
                    copy: std::io::Error::from(std::io::ErrorKind::StorageFull),
                });
            }
            moved.borrow_mut().push(src.file_name().unwrap().to_owned());
            move_path_with_safe_rename_or_copy_fallback(src, dst, bytes, counters)
        },
    );

    assert_eq!(
        released.returned.unwrap_err().kind(),
        std::io::ErrorKind::StorageFull
    );
    released.freed.unwrap();
    let returned = moved.into_inner().pop().unwrap();
    let kept = if returned == "a.mkv" {
        "b.mkv"
    } else {
        "a.mkv"
    };
    assert!(working.join(&returned).is_file());
    assert!(!staging.join(&returned).exists());
    assert!(staging.join(kept).is_file());
    assert!(!working.join(kept).exists());
    assert!(!working.join(weaver_graph::names::INTERNAL_DIR).exists());
    assert!(!working.join(weaver_graph::names::CACHE_DIR).exists());
    assert!(crate::jobs::working_dir::is_weaver_owned_working_dir(
        &Location::local(&working)
    ));
}

fn staging_category(
    name: &str,
    dest_dir: Option<&Path>,
) -> weaver_server_settings::categories::CategoryConfig {
    weaver_server_settings::categories::CategoryConfig {
        share_dest: None,
        incomplete: Default::default(),
        content_layout: None,
        id: 0,
        name: name.to_string(),
        dest_dir: dest_dir.map(|dir| dir.display().to_string()),
        aliases: String::new(),
        upload_cap: Default::default(),
        seeding: None,
        torrent_route: false,
        unpack: None,
    }
}

// Add a job in a category and start it, so it chooses where it stages.
async fn add_and_start(pipeline: &mut Pipeline, job_id: JobId, category: Option<&str>) {
    let mut spec = crate::pipeline::tests::segmented_job_spec(
        &format!("staged {}", job_id.0),
        "payload.bin",
        &[100],
    );
    spec.category = category.map(str::to_string);
    let nzb_zstd = crate::pipeline::tests::nzb_zstd_for(&spec);
    pipeline
        .add_job(
            job_id,
            spec,
            PathBuf::from(format!("staged-{}.nzb", job_id.0)),
            nzb_zstd,
            crate::jobs::AddJobOptions::default(),
        )
        .await
        .unwrap();
    crate::pipeline::tests::activate_job(pipeline, job_id).await;
}

// Deliver one file from where the job delivers into the destination it
// claims for the category, and return that destination.
async fn deliver_one_file(pipeline: &Pipeline, job_id: JobId, category: Option<&str>) -> PathBuf {
    let state = pipeline.jobs.get(&job_id).unwrap();
    let working = state.working_dir.clone();
    let staging = state.staging_dir.clone();
    let source = staging.clone().unwrap_or_else(|| working.clone());
    tokio::fs::create_dir_all(&source).await.unwrap();
    std::fs::write(source.join("movie.mkv"), b"movie").unwrap();
    let dest = pipeline
        .claim_complete_destination(job_id, &format!("Staged {}", job_id.0), category)
        .await
        .unwrap();
    run_move_to_complete(
        job_id,
        working,
        staging.clone(),
        dest.clone(),
        Arc::new(PhaseCounters::default()),
        None,
        DeliveryPolicySource::Job(Arc::new(PostProcessingSettings::default())),
        HashSet::new(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(std::fs::read(dest.join("movie.mkv")).unwrap(), b"movie");
    if let Some(staging) = staging {
        assert!(!staging.exists(), "{job_id:?}");
    }
    dest.into_local().unwrap()
}

// A job stages on the device of the folder it delivers to: its category's
// folder when the category has one, else the complete folder. Its staging
// directory is recorded for a restart, and its final move is on one device.
// Devices: intermediate 1, complete 2, the movies folder 3, the beside
// folder 1.
#[tokio::test]
async fn a_job_stages_on_the_device_its_category_delivers_to() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate, complete) =
        crate::pipeline::tests::new_direct_pipeline(&temp).await;
    let movies = temp.path().join("movies");
    let beside = temp.path().join("beside");
    weaver_server_disk::runtime::fs::test_devices::assign(&intermediate, 1);
    weaver_server_disk::runtime::fs::test_devices::assign(&complete, 2);
    weaver_server_disk::runtime::fs::test_devices::assign(&movies, 3);
    weaver_server_disk::runtime::fs::test_devices::assign(&beside, 1);
    // The roots read their devices at each look; the pipeline's first looks
    // came before the devices above were assigned.
    pipeline.storage_capacity.reread_roots();
    pipeline.config.write().await.categories = vec![
        staging_category("movies", Some(&movies)),
        staging_category("beside", Some(&beside)),
        staging_category("tv", None),
    ];

    let cases = [
        (
            JobId(41001),
            Some("movies"),
            Some(movies.clone()),
            movies.clone(),
        ),
        (
            JobId(41002),
            Some("tv"),
            Some(complete.join("tv")),
            complete.join("tv"),
        ),
        (JobId(41003), None, Some(complete.clone()), complete.clone()),
        // On the intermediate folder's device the job stages nothing and
        // delivers from its working directory.
        (JobId(41004), Some("beside"), None, beside.clone()),
    ];
    for (job_id, category, staging_root, dest_parent) in cases {
        add_and_start(&mut pipeline, job_id, category).await;
        let expected = staging_root
            .as_deref()
            .map(|root| crate::pipeline::queue::staging_dir_for(&Location::local(root), job_id));
        let staging = pipeline.jobs.get(&job_id).unwrap().staging_dir.clone();
        assert_eq!(staging, expected, "{job_id:?}");
        pipeline.db.flush_write_queue().await.unwrap();
        assert_eq!(
            pipeline.db.load_active_job_staging_dir(job_id).unwrap(),
            expected,
            "{job_id:?}"
        );
        let source = staging
            .clone()
            .unwrap_or_else(|| pipeline.jobs.get(&job_id).unwrap().working_dir.clone());
        assert!(
            weaver_server_disk::runtime::fs::same_device(&source, &Location::local(&dest_parent)),
            "{job_id:?}"
        );
        let dest = deliver_one_file(&pipeline, job_id, category).await;
        assert_eq!(dest.parent(), Some(dest_parent.as_path()), "{job_id:?}");
    }
    // The movies folder is on another device from the complete folder, so a
    // job staged under the complete folder would have been copied there.
    assert!(!weaver_server_disk::runtime::fs::same_device(
        &Location::local(&complete),
        &Location::local(&movies)
    ));
}

// A job whose category's folder takes only Windows' names is given such
// names as it is admitted, although it writes nothing there: its staging
// directory could not be made, so it works and delivers from a volume that
// takes any name. A job of a category on a plain volume keeps its names.
// Devices: intermediate 1, movies 3, shows 4.
#[tokio::test]
async fn a_job_takes_the_names_the_folder_it_delivers_to_does() {
    use weaver_server_disk::operations::disk::NameRules;
    use weaver_server_disk::runtime::fs::test_devices;

    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate, _) = crate::pipeline::tests::new_direct_pipeline(&temp).await;
    let (movies, shows) = (temp.path().join("movies"), temp.path().join("shows"));
    test_devices::assign(&intermediate, 1);
    test_devices::assign(&movies, 3);
    test_devices::assign(&shows, 4);
    test_devices::assign_names(temp.path(), NameRules::Portable);
    test_devices::assign_names(&movies, NameRules::Windows);
    for folder in [&movies, &shows] {
        std::fs::create_dir_all(folder).unwrap();
        // No staging directory can be made under a file.
        std::fs::write(folder.join(".weaver-staging"), b"").unwrap();
    }
    pipeline.storage_capacity.reread_roots();
    pipeline.config.write().await.categories = vec![
        staging_category("movies", Some(&movies)),
        staging_category("shows", Some(&shows)),
    ];

    let plain = if cfg!(windows) { "a_b.bin" } else { "a:b.bin" };
    for (job_id, category, expected) in [
        (JobId(41021), "movies", "a_b.bin"),
        (JobId(41022), "shows", plain),
    ] {
        let mut spec = crate::pipeline::tests::segmented_job_spec(category, "a:b.bin", &[100]);
        spec.category = Some(category.to_string());
        let nzb_zstd = crate::pipeline::tests::nzb_zstd_for(&spec);
        pipeline
            .add_job(
                job_id,
                spec,
                PathBuf::from(format!("{category}.nzb")),
                nzb_zstd,
                crate::jobs::AddJobOptions::default(),
            )
            .await
            .unwrap();
        crate::pipeline::tests::activate_job(&mut pipeline, job_id).await;
        assert_eq!(pipeline.jobs.get(&job_id).unwrap().staging_dir, None);
        let job = pipeline.graph_jobs.get(&job_id).unwrap();
        let names: Vec<_> = job
            .tree()
            .namespace(weaver_graph::NodeId::ROOT)
            .unwrap()
            .members()
            .map(|member| member.output_name.clone())
            .collect();
        assert_eq!(names, [expected], "{category}");
        // Where it works takes any name, as this test has it.
        assert_eq!(
            job.disk().unwrap().working().volume().name_rules(),
            NameRules::Portable
        );
    }
}

// An entry is refused for its name when the destination says so itself, or
// answers that an argument was wrong while a name left in the entry is none
// it takes. Any other failure is not about the name.
#[tokio::test]
async fn a_destination_that_does_not_take_a_name_is_told_from_other_failures() {
    use weaver_server_disk::operations::disk::NameRules;
    use weaver_server_disk::runtime::fs::test_devices;

    let temp = tempfile::tempdir().unwrap();
    let (strict, plain) = (temp.path().join("strict"), temp.path().join("plain"));
    test_devices::assign_names(&strict, NameRules::Windows);
    test_devices::assign_names(&plain, NameRules::HOST);
    let (unfit, fit) = (temp.path().join("unfit"), temp.path().join("fit"));
    for (folder, name) in [(&unfit, "aux.txt"), (&fit, "movie.mkv")] {
        std::fs::create_dir_all(folder.join("sub")).unwrap();
        // Not a name a Windows host can hold itself.
        if cfg!(not(windows)) {
            std::fs::write(folder.join("sub").join(name), b"x").unwrap();
        }
    }
    let wrong_argument = || std::io::Error::from_raw_os_error(if cfg!(windows) { 87 } else { 22 });
    let said = std::io::Error::from(std::io::ErrorKind::InvalidFilename);
    assert!(name_refused(&at(&fit), &at(&plain), &said).await);
    assert_eq!(
        name_refused(&at(&unfit), &at(&strict), &wrong_argument()).await,
        cfg!(not(windows))
    );
    assert!(!name_refused(&at(&fit), &at(&strict), &wrong_argument()).await);
    let full = std::io::Error::from(std::io::ErrorKind::StorageFull);
    assert!(!name_refused(&at(&unfit), &at(&strict), &full).await);
    if cfg!(not(windows)) {
        assert!(!name_refused(&at(&unfit), &at(&plain), &wrong_argument()).await);
    }
}

// A whole copy whose name the destination does not take fails with what
// making a file of that name was answered, not with the refused link, which
// a filesystem without links answers whatever the name.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_copy_not_given_its_name_tells_what_making_the_name_answered() {
    let refused = |errno| Refusal {
        cause: RefusalCause::Failed,
        errno: Some(errno),
    };
    let link = || std::io::Error::from_raw_os_error(libc::EPERM);
    let why = StepsRefused {
        link: Some(refused(libc::EPERM)),
        ..StepsRefused::default()
    };
    assert_eq!(
        name_not_given(why, link()).raw_os_error(),
        Some(libc::EPERM)
    );
    let why = StepsRefused {
        reserved_rename: Some(refused(libc::EINVAL)),
        ..why
    };
    assert_eq!(
        name_not_given(why, link()).raw_os_error(),
        Some(libc::EINVAL)
    );
}

// The job says its destination refused a name, and which entry had it.
#[test]
fn a_refused_name_is_its_own_failure_cause() {
    use crate::jobs::job_failure::JobFailureCode;

    let refused = NameRefused {
        dest: at("/complete/job"),
        entry: UnmovedEntry {
            name: "lantern:1.mkv".to_string(),
            fault: EntryFault::NotMoved(EntryNotMoved::Step(
                std::io::ErrorKind::InvalidFilename.into(),
            )),
        },
    };
    let failure = refused.failure();
    assert_eq!(failure.code(), JobFailureCode::NameRefused);
    assert_eq!(failure.code().as_str(), "name_refused");
    assert_eq!(failure.to_string(), refused.to_string());
    assert!(failure.to_string().contains("lantern:1.mkv"));
}

// A category changed while the job waits stages the job on the new folder's
// device. One changed after the job began staging keeps its staging
// directory, and the final move still delivers into the new folder, by a
// copy when the devices differ. Devices: intermediate 1, complete 2, movies
// 3, shows 4.
#[tokio::test]
async fn a_category_change_still_delivers_into_the_new_folder() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate, complete) =
        crate::pipeline::tests::new_direct_pipeline(&temp).await;
    let movies = temp.path().join("movies");
    let shows = temp.path().join("shows");
    weaver_server_disk::runtime::fs::test_devices::assign(&intermediate, 1);
    weaver_server_disk::runtime::fs::test_devices::assign(&complete, 2);
    weaver_server_disk::runtime::fs::test_devices::assign(&movies, 3);
    weaver_server_disk::runtime::fs::test_devices::assign(&shows, 4);
    // The roots read their devices at each look; the pipeline's first looks
    // came before the devices above were assigned.
    pipeline.storage_capacity.reread_roots();
    pipeline.config.write().await.categories = vec![
        staging_category("movies", Some(&movies)),
        staging_category("shows", Some(&shows)),
    ];
    let to_shows = || crate::jobs::model::JobUpdate {
        category: crate::jobs::model::FieldUpdate::Set("shows".to_string()),
        ..Default::default()
    };

    // Changed while queued: it stages on the shows device.
    let queued = JobId(41011);
    let mut spec = crate::pipeline::tests::segmented_job_spec("queued", "payload.bin", &[100]);
    spec.category = Some("movies".to_string());
    let nzb_zstd = crate::pipeline::tests::nzb_zstd_for(&spec);
    pipeline
        .add_job(
            queued,
            spec,
            PathBuf::from("queued.nzb"),
            nzb_zstd,
            crate::jobs::AddJobOptions::default(),
        )
        .await
        .unwrap();
    pipeline
        .shared_state
        .queue
        .update_job(queued, to_shows())
        .unwrap();
    pipeline.apply_queue_intents().await;
    crate::pipeline::tests::activate_job(&mut pipeline, queued).await;
    assert_eq!(
        pipeline.jobs.get(&queued).unwrap().staging_dir,
        Some(crate::pipeline::queue::staging_dir_for(
            &Location::local(&shows),
            queued
        ))
    );
    let dest = deliver_one_file(&pipeline, queued, Some("shows")).await;
    assert_eq!(dest.parent(), Some(shows.as_path()));

    // Changed after it began staging: it keeps its staging directory and
    // still delivers into the shows folder.
    let started = JobId(41012);
    add_and_start(&mut pipeline, started, Some("movies")).await;
    let staging = crate::pipeline::queue::staging_dir_for(&Location::local(&movies), started);
    assert_eq!(
        pipeline.jobs.get(&started).unwrap().staging_dir,
        Some(staging.clone())
    );
    pipeline
        .shared_state
        .queue
        .update_job(started, to_shows())
        .unwrap();
    pipeline.apply_queue_intents().await;
    assert_eq!(
        pipeline
            .jobs
            .get(&started)
            .unwrap()
            .spec
            .category
            .as_deref(),
        Some("shows")
    );
    assert!(!weaver_server_disk::runtime::fs::same_device(
        &staging,
        &Location::local(&shows)
    ));
    let dest = deliver_one_file(&pipeline, started, Some("shows")).await;
    assert_eq!(dest.parent(), Some(shows.as_path()));
    assert!(!staging.exists());
}

// A directory whose copy found no room after part of it had moved: the move
// needs room for what is still under it, not for what already left. An
// entry refused for any other reason, or with nothing removed by a copy,
// names no figure.
#[tokio::test]
async fn a_part_moved_directory_needs_room_for_what_is_left_of_it() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("season");
    std::fs::create_dir_all(dir.join("extras")).unwrap();
    std::fs::write(dir.join("one.bin"), vec![1u8; 700]).unwrap();
    std::fs::write(dir.join("two.bin"), vec![2u8; 200]).unwrap();
    std::fs::write(dir.join("extras").join("three.bin"), vec![3u8; 50]).unwrap();
    let full = std::io::Error::from(std::io::ErrorKind::StorageFull);
    assert_eq!(left_to_copy(&at(&dir), &full).await.unwrap(), 950);

    // The first file moved before the disk filled.
    std::fs::remove_file(dir.join("one.bin")).unwrap();
    assert_eq!(left_to_copy(&at(&dir), &full).await.unwrap(), 250);
    assert_eq!(
        left_to_copy(&at(dir.join("two.bin")), &full).await.unwrap(),
        200
    );

    let denied = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
    assert_eq!(left_to_copy(&at(&dir), &denied).await.unwrap(), 0);
}

// A mount that refuses every call a file is placed by: only a copy can
// place it.
const LINKS_REFUSED: Placing = Placing::By(NameCalls {
    first: FirstStep::Link,
    exclusive_rename: denied,
    rename: denied,
    link: denied,
});

fn denied(_: &Disk, _: &Location, _: &Location) -> weaver_server_disk::store::Result<()> {
    Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into())
}

// An app's shared storage on Android: links denied and no exclusive rename.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn shared_storage() -> Placing {
    Placing::By(NameCalls {
        first: FirstStep::ExclusiveRename,
        exclusive_rename: |_, _, _| Err(std::io::Error::from_raw_os_error(libc::EINVAL).into()),
        link: |_, _, _| Err(std::io::Error::from_raw_os_error(libc::EACCES).into()),
        ..NameCalls::system()
    })
}

// Each entry of a delivery tells the step that placed it: on a mount with
// neither links nor the exclusive rename a file goes by a reserved rename
// and a folder by its own, and a copy tells what refused every other step
// and how many files it copied.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_move_tells_by_which_step_each_entry_went() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let complete = temp.path().join("complete");
    std::fs::create_dir_all(working.join("extras")).unwrap();
    std::fs::create_dir_all(&complete).unwrap();
    std::fs::write(working.join("lantern.mkv"), b"film").unwrap();
    std::fs::write(working.join("extras/one.mkv"), b"one").unwrap();
    std::fs::write(working.join("extras/two.mkv"), b"two").unwrap();
    let moved = |name: &str, placing: Placing| {
        move_path_through_using(
            None,
            &at(working.join(name)),
            &at(complete.join(name)),
            0,
            Arc::new(PhaseCounters::default()),
            placing,
            move_path_with_copy_fallback,
        )
        .unwrap()
    };

    assert_eq!(
        moved("lantern.mkv", shared_storage()),
        MoveTally {
            reserved_rename: 1,
            reserved_why: Some(Refusal {
                cause: RefusalCause::Unsupported,
                errno: Some(libc::EINVAL),
            }),
            ..MoveTally::default()
        }
    );
    assert_eq!(
        moved("extras", shared_storage()),
        MoveTally {
            folder_rename: 1,
            ..MoveTally::default()
        }
    );
    assert_eq!(
        std::fs::read(complete.join("lantern.mkv")).unwrap(),
        b"film"
    );
    assert_eq!(
        std::fs::read(complete.join("extras/two.mkv")).unwrap(),
        b"two"
    );

    // The same folder on another filesystem.
    std::fs::rename(complete.join("extras"), working.join("extras")).unwrap();
    let other_filesystem = Placing::By(NameCalls {
        rename: |_, _, _| Err(std::io::Error::from_raw_os_error(libc::EXDEV).into()),
        ..NameCalls::system()
    });
    assert_eq!(
        moved("extras", other_filesystem),
        MoveTally {
            copied: 2,
            copied_why: Some(StepsRefused {
                folder_rename: Some(Refusal {
                    cause: RefusalCause::OtherFilesystem,
                    errno: Some(libc::EXDEV),
                }),
                ..StepsRefused::default()
            }),
            ..MoveTally::default()
        }
    );
    assert_eq!(
        std::fs::read(complete.join("extras/one.mkv")).unwrap(),
        b"one"
    );
}

// The destination volume's writer, on its own thread as outside tests, and
// a second caller of it.
fn destination_writer() -> (
    weaver_server_disk::operations::disk::writer::VolumeWriters,
    Arc<weaver_server_disk::operations::disk::volume::Volume>,
    Renames,
    Arc<weaver_server_disk::operations::disk::writer::Submitter>,
) {
    let writers = weaver_server_disk::operations::disk::writer::VolumeWriters::reporting(|_| {});
    let volume = Arc::new(weaver_server_disk::operations::disk::volume::Volume::new(
        None,
        "complete".into(),
    ));
    let renames = Renames::through(writers.test_submitter(&volume, 1));
    let other = writers.test_submitter(&volume, 2);
    (writers, volume, renames, other)
}

// What the writer runs for `other` has run.
fn writer_runs(other: &weaver_server_disk::operations::disk::writer::Submitter) {
    let (ran, heard) = std::sync::mpsc::channel();
    other.after_writes(move || {
        let _ = ran.send(());
    });
    heard.recv().expect("the volume's writer ran the operation");
}

// A delivery that only a copy can place is copied by the mover on its own
// thread: the destination volume's writer goes on with what else is queued
// for it while the copy is held, and the move's progress grows as the copy
// lands, not in one step at its end.
#[test]
fn a_delivery_only_a_copy_can_place_is_copied_off_the_volumes_thread() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let complete = temp.path().join("complete");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::create_dir_all(&complete).unwrap();
    let (src, dst) = (working.join("lantern.mkv"), complete.join("lantern.mkv"));
    let payload: Vec<u8> = (0..3 * 1024 * 1024 + 17)
        .map(|at| (at % 251) as u8)
        .collect();
    std::fs::write(&src, &payload).unwrap();
    let total = payload.len() as u64;
    let (writers, volume, renames, other) = destination_writer();
    let counters = Arc::new(PhaseCounters::default());

    let (started, held_at) = std::sync::mpsc::channel::<u64>();
    let (gate, gate_heard) = std::sync::mpsc::channel::<()>();
    let mover = std::thread::spawn({
        let (src, dst, counters) = (src.clone(), dst.clone(), Arc::clone(&counters));
        move || {
            move_path_through_using(
                Some(&renames),
                &at(&src),
                &at(&dst),
                total,
                counters,
                LINKS_REFUSED,
                move |src, dst, counters| {
                    let mut hold = Some((started, gate_heard));
                    move_path_by_copy(src, dst, &mut |copied| {
                        counters
                            .completed_bytes
                            .fetch_add(copied, Ordering::Relaxed);
                        if let Some((started, gate)) = hold.take() {
                            let _ = started.send(counters.completed_bytes.load(Ordering::Relaxed));
                            let _ = gate.recv();
                        }
                        Ok(())
                    })
                },
            )
        }
    });

    // Without a copy of the mover's own the move ends without reaching the
    // hold, and the channel closes unanswered.
    let at_hold = held_at
        .recv()
        .expect("the mover copied the file on its own thread");
    assert!(at_hold > 0 && at_hold < total, "{at_hold} of {total}");
    writer_runs(&other);
    assert_eq!(counters.completed_bytes.load(Ordering::Relaxed), at_hold);
    assert_eq!(std::fs::read(&src).unwrap(), payload);

    gate.send(()).unwrap();
    mover.join().unwrap().unwrap();
    assert!(!src.exists());
    assert_eq!(std::fs::read(&dst).unwrap(), payload);
    assert_eq!(counters.completed_bytes.load(Ordering::Relaxed), total);
    drop(other);
    writers.wait_ended(&volume);
}

// Through the split, a destination already there is never written over:
// the move is refused before any copy.
#[test]
fn a_delivery_only_a_copy_can_place_never_overwrites_its_destination() {
    let temp = tempfile::tempdir().unwrap();
    let (src, dst) = (temp.path().join("source.bin"), temp.path().join("dest.bin"));
    std::fs::write(&src, b"source payload").unwrap();
    std::fs::write(&dst, b"existing payload").unwrap();
    let (writers, volume, renames, other) = destination_writer();
    let copies = std::cell::Cell::new(0usize);

    let error = move_path_through_using(
        Some(&renames),
        &at(&src),
        &at(&dst),
        14,
        Arc::new(PhaseCounters::default()),
        LINKS_REFUSED,
        |src, dst, counters| {
            copies.set(copies.get() + 1);
            move_path_with_copy_fallback(src, dst, counters)
        },
    )
    .unwrap_err();

    assert!(
        matches!(&error, EntryNotMoved::Step(step) if step.kind() == std::io::ErrorKind::AlreadyExists),
        "{error:?}"
    );
    assert_eq!(copies.get(), 0);
    assert_eq!(std::fs::read(&src).unwrap(), b"source payload");
    assert_eq!(std::fs::read(&dst).unwrap(), b"existing payload");
    drop((renames, other));
    writers.wait_ended(&volume);
}

// Another spelling of the source's own entry is no destination to copy
// into: nothing is copied, and its only name stays.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_delivery_to_another_spelling_of_its_source_copies_nothing_and_keeps_its_name() {
    let temp = tempfile::tempdir().unwrap();
    let real = temp.path().join("real");
    let alias = temp.path().join("alias");
    std::fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, &alias).unwrap();
    let (src, dst) = (real.join("payload.bin"), alias.join("payload.bin"));
    std::fs::write(&src, b"only copy").unwrap();
    let (writers, volume, renames, other) = destination_writer();
    let copies = std::cell::Cell::new(0usize);

    move_path_through_using(
        Some(&renames),
        &at(&src),
        &at(&dst),
        9,
        Arc::new(PhaseCounters::default()),
        LINKS_REFUSED,
        |_, _, _| {
            copies.set(copies.get() + 1);
            Ok(1)
        },
    )
    .unwrap();

    assert_eq!(copies.get(), 0);
    assert_eq!(std::fs::read(&src).unwrap(), b"only copy");
    drop((renames, other));
    writers.wait_ended(&volume);
}

// A move cut off between its link and its unlink finishes through the
// split: the source's extra name goes, the destination keeps the file, and
// nothing is copied.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_delivery_cut_off_between_link_and_unlink_finishes_without_a_copy() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let complete = temp.path().join("complete");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::create_dir_all(&complete).unwrap();
    let (src, dst) = (working.join("payload.bin"), complete.join("payload.bin"));
    std::fs::write(&src, b"linked payload").unwrap();
    std::fs::hard_link(&src, &dst).unwrap();
    let (writers, volume, renames, other) = destination_writer();
    let copies = std::cell::Cell::new(0usize);

    move_path_through_using(
        Some(&renames),
        &at(&src),
        &at(&dst),
        14,
        Arc::new(PhaseCounters::default()),
        LINKS_REFUSED,
        |_, _, _| {
            copies.set(copies.get() + 1);
            Ok(1)
        },
    )
    .unwrap();

    assert_eq!(copies.get(), 0);
    assert!(!src.exists());
    assert_eq!(std::fs::read(&dst).unwrap(), b"linked payload");
    drop((renames, other));
    writers.wait_ended(&volume);
}

// A copy that fails part way removes the file it created and nothing else:
// the destination's other entries and the source stay.
#[test]
fn a_delivery_copy_that_fails_removes_only_the_file_it_created() {
    let temp = tempfile::tempdir().unwrap();
    let working = temp.path().join("working");
    let complete = temp.path().join("complete");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::create_dir_all(&complete).unwrap();
    let (src, dst) = (working.join("lantern.mkv"), complete.join("lantern.mkv"));
    let neighbour = complete.join("neighbour.mkv");
    let payload = vec![7u8; 2 * 1024 * 1024 + 3];
    std::fs::write(&src, &payload).unwrap();
    std::fs::write(&neighbour, b"another job's file").unwrap();
    let (writers, volume, renames, other) = destination_writer();

    let error = move_path_through_using(
        Some(&renames),
        &at(&src),
        &at(&dst),
        payload.len() as u64,
        Arc::new(PhaseCounters::default()),
        LINKS_REFUSED,
        |src, dst, _| {
            // The disk fills once the first piece has landed.
            move_path_by_copy(src, dst, &mut |_| {
                Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
            })
        },
    )
    .unwrap_err();

    assert!(matches!(error, EntryNotMoved::Copy { .. }), "{error:?}");
    assert_eq!(error.cause().kind(), std::io::ErrorKind::StorageFull);
    assert!(!dst.exists(), "the copy's own file was removed");
    assert_eq!(std::fs::read(&neighbour).unwrap(), b"another job's file");
    assert_eq!(std::fs::read(&src).unwrap(), payload);
    drop((renames, other));
    writers.wait_ended(&volume);
}

// The names in `folder`, sorted.
fn names_in(folder: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

// A copy takes the file's name in the destination only once it holds every
// byte. One stopped dead part way, as a kill stops it, leaves what it wrote
// under a name of its own, and the copy made again delivers the whole file
// and leaves nothing of the first behind.
#[test]
fn a_delivery_copy_takes_the_name_whole_and_clears_the_one_a_kill_left() {
    let temp = tempfile::tempdir().unwrap();
    let (src, complete) = (
        temp.path().join("lantern.mkv"),
        temp.path().join("complete"),
    );
    std::fs::create_dir(&complete).unwrap();
    let dst = complete.join("lantern.mkv");
    let payload: Vec<u8> = (0..2 * 1024 * 1024 + 3).map(|n| (n % 251) as u8).collect();
    std::fs::write(&src, &payload).unwrap();

    let killed = std::panic::catch_unwind(|| {
        move_path_by_copy(&at(&src), &at(&dst), &mut |_| panic!("killed part way"))
    });
    assert!(killed.is_err());
    assert!(!dst.exists(), "a part of the file took its name");
    assert_eq!(names_in(&complete).len(), 1, "what the copy wrote is left");

    let mut copied = 0;
    move_path_by_copy(&at(&src), &at(&dst), &mut |bytes| {
        assert!(
            !dst.exists(),
            "the name was taken before the copy was whole"
        );
        copied += bytes;
        Ok(())
    })
    .unwrap();
    assert_eq!(copied, payload.len() as u64, "each byte is written once");
    assert_eq!(std::fs::read(&dst).unwrap(), payload);
    assert_eq!(names_in(&complete), ["lantern.mkv"]);
    assert!(!src.exists());
}

// A file that takes the name while the copy is written is not replaced: it
// stays, the source stays, and the copy goes.
#[test]
fn a_delivery_copy_never_replaces_a_file_that_took_its_name_meanwhile() {
    let temp = tempfile::tempdir().unwrap();
    let (src, complete) = (
        temp.path().join("lantern.mkv"),
        temp.path().join("complete"),
    );
    std::fs::create_dir(&complete).unwrap();
    let dst = complete.join("lantern.mkv");
    std::fs::write(&src, b"the job's file").unwrap();

    let error = move_path_by_copy(&at(&src), &at(&dst), &mut |_| {
        std::fs::write(&dst, b"somebody else's")
    })
    .unwrap_err();

    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&dst).unwrap(), b"somebody else's");
    assert_eq!(std::fs::read(&src).unwrap(), b"the job's file");
    assert_eq!(names_in(&complete), ["lantern.mkv"]);
}

// On a share a copy is flushed before it takes its name. One whose server
// gives no flush, or refuses it for a copy made read-only, is delivered
// without one: whole, under its own name, and once.
#[test]
fn a_delivery_copy_onto_a_share_is_flushed_where_the_server_can() {
    use weaver_server_disk::store::test_shares::TestShare;
    use weaver_server_disk::store::{NamePolicy, ShareError, SharePath};

    let share = TestShare::installed(1 << 20);
    let temp = tempfile::tempdir().unwrap();
    let body = b"the job's file";
    for (name, flushes, read_only) in [
        ("flushed.mkv", true, false),
        ("unflushed.mkv", false, false),
        ("shut.mkv", true, true),
    ] {
        let src = temp.path().join(name);
        std::fs::write(&src, body).unwrap();
        let mut permissions = std::fs::metadata(&src).unwrap().permissions();
        permissions.set_readonly(read_only);
        std::fs::set_permissions(&src, permissions).unwrap();
        if !flushes {
            share.memory().fail_next_flush(ShareError::FlushUnsupported);
        }

        move_path_by_copy(&at(&src), &share.root().join(name), &mut |_| Ok(())).unwrap();

        assert!(!src.exists(), "{name}");
        let on_the_disk = if flushes && !read_only {
            body.len() as u64
        } else {
            0
        };
        let placed = SharePath::parse(name, NamePolicy::Refuse).unwrap();
        assert_eq!(
            share.memory().durable_bytes(&placed),
            Some(on_the_disk),
            "{name}"
        );
    }
    let held = share.everything();
    assert_eq!(
        held.keys().collect::<Vec<_>>(),
        ["flushed.mkv", "shut.mkv", "unflushed.mkv"]
    );
    assert!(held.values().all(|bytes| bytes.as_deref() == Some(body)));
}

// A job's two delivery folders, each holding two files, and its claim.
fn two_folders(root: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let (working, staging, dest) = (
        root.join("working"),
        root.join("staging"),
        root.join("complete"),
    );
    for folder in [&working, &staging, &dest] {
        std::fs::create_dir(folder).unwrap();
    }
    std::fs::write(working.join("harbor.nfo"), b"notes").unwrap();
    std::fs::write(working.join("harbor.srt"), b"subs").unwrap();
    std::fs::write(staging.join("harbor.mkv"), b"feature").unwrap();
    std::fs::write(staging.join("sample.mkv"), b"sample").unwrap();
    (working, staging, dest)
}

async fn move_two_folders(
    working: &Path,
    staging: &Path,
    dest: &Path,
) -> Result<MoveToCompleteResult, MoveToCompleteFailure> {
    run_move_to_complete(
        JobId(1),
        at(working),
        Some(at(staging)),
        at(dest),
        Arc::new(PhaseCounters::default()),
        None,
        DeliveryPolicySource::Job(Arc::new(PostProcessingSettings::default())),
        HashSet::new(),
        None,
    )
    .await
}

// Either delivery folder read part way, or not at all, fails the move with
// the folder and the system's error, before anything leaves either.
#[tokio::test]
async fn a_delivery_folder_not_read_to_its_end_fails_the_move_with_its_error() {
    const EIO: i32 = 5;
    for (folder, after) in [
        ("staging", 0),
        ("staging", 1),
        ("working", 0),
        ("working", 1),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (working, staging, dest) = two_folders(temp.path());
        let held = files_under(temp.path());
        let folder = temp.path().join(folder);
        SOURCE_LISTING_FAILS
            .lock()
            .unwrap()
            .insert(at(&folder), (after, EIO));

        let error = move_two_folders(&working, &staging, &dest)
            .await
            .expect_err("a move that did not see every file finished");

        assert!(
            matches!(
                &error,
                MoveToCompleteFailure::Unread(unread)
                    if unread.path == at(&folder) && unread.error.raw_os_error() == Some(EIO)
            ),
            "{error:?}"
        );
        assert_eq!(files_under(temp.path()), held, "everything stays");
        std::fs::create_dir_all(&dest).unwrap();
        move_two_folders(&working, &staging, &dest).await.unwrap();
        for name in ["harbor.mkv", "sample.mkv", "harbor.nfo", "harbor.srt"] {
            assert!(dest.join(name).is_file(), "{name}");
        }
    }
}

// A folder inside the delivery that cannot be read as the move scans it: the
// move fails with that folder and the system's error, and nothing moves.
#[cfg(unix)]
#[tokio::test]
async fn a_folder_the_scan_cannot_read_fails_the_move_with_its_error() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let (working, staging, dest) = two_folders(temp.path());
    let shut = working.join("Extras");
    std::fs::create_dir(&shut).unwrap();
    std::fs::write(shut.join("cover.jpg"), b"cover").unwrap();
    let held = files_under(temp.path());
    std::fs::set_permissions(&shut, std::fs::Permissions::from_mode(0o000)).unwrap();

    let error = move_two_folders(&working, &staging, &dest)
        .await
        .unwrap_err();
    std::fs::set_permissions(&shut, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        matches!(
            &error,
            MoveToCompleteFailure::Unscanned(unread)
                if unread.path == at(&shut)
                    && unread.error.kind() == std::io::ErrorKind::PermissionDenied
                    && unread.error.raw_os_error().is_some()
        ),
        "{error:?}"
    );
    assert_eq!(files_under(temp.path()), held);
}

// A staged folder that may not be renamed out: what the return passes on is
// that refusal, not that no copy was tried after it.
#[cfg(unix)]
#[test]
fn a_return_that_could_not_rename_says_the_refusal() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let (working, staging) = (temp.path().join("working"), temp.path().join("staging"));
    std::fs::create_dir(&working).unwrap();
    std::fs::create_dir_all(staging.join("Sample")).unwrap();
    std::fs::write(staging.join("Sample/sample.mkv"), b"sample").unwrap();
    std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o555)).unwrap();

    let error = return_staged_delivery_using(
        &at(&staging),
        &at(&working),
        move_path_with_safe_rename_or_copy_fallback,
    )
    .unwrap_err();
    std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    assert!(error.raw_os_error().is_some());
    assert!(staging.join("Sample/sample.mkv").is_file());
}
