// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::queries::SettingsQueries;
use weaver_server_disk::store::Location;

#[test]
fn working_directory_ownership_is_bound_to_job_and_directory() {
    let temp = tempfile::tempdir().unwrap();
    let owned = temp.path().join("owned");
    let other = temp.path().join("other");
    std::fs::create_dir(&owned).unwrap();
    std::fs::create_dir(&other).unwrap();
    mark_weaver_owned_working_dir(
        &Location::local(temp.path()),
        &Location::local(&owned),
        JobId(7),
    )
    .unwrap();
    assert!(is_weaver_owned_working_dir(&Location::local(&owned)));
    assert!(
        mark_weaver_owned_working_dir(
            &Location::local(temp.path()),
            &Location::local(&owned),
            JobId(8)
        )
        .is_err()
    );
    std::fs::copy(
        working_dir_marker_path(&Location::local(&owned)),
        working_dir_marker_path(&Location::local(&other)),
    )
    .unwrap();
    assert!(!is_weaver_owned_working_dir(&Location::local(&other)));
    assert!(
        remove_weaver_owned_working_dir(&Location::local(temp.path()), &Location::local(&other))
            .is_err()
    );
    assert!(other.exists());
    remove_weaver_owned_working_dir(&Location::local(temp.path()), &Location::local(&owned))
        .unwrap();
    assert!(!owned.exists());
}

#[tokio::test]
async fn history_cleanup_rejects_a_valid_marker_for_a_replacement_job() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("job");
    std::fs::create_dir(&path).unwrap();
    mark_weaver_owned_working_dir(
        &Location::local(temp.path()),
        &Location::local(&path),
        JobId(7),
    )
    .unwrap();
    assert_eq!(
        prepare_history_working_dir(
            &Location::local(temp.path()),
            &Location::local(&path),
            JobId(7)
        )
        .await
        .unwrap(),
        HistoryWorkingDir::Owned
    );
    std::fs::rename(&path, temp.path().join("previous")).unwrap();
    std::fs::create_dir(&path).unwrap();
    mark_weaver_owned_working_dir(
        &Location::local(temp.path()),
        &Location::local(&path),
        JobId(8),
    )
    .unwrap();
    std::fs::write(path.join("payload"), b"replacement").unwrap();
    assert!(
        remove_job_working_dir(
            &Location::local(temp.path()),
            &Location::local(&path),
            JobId(7)
        )
        .is_err()
    );
    assert_eq!(std::fs::read(path.join("payload")).unwrap(), b"replacement");
    remove_job_working_dir(
        &Location::local(temp.path()),
        &Location::local(&path),
        JobId(8),
    )
    .unwrap();
    assert!(!path.exists());
}

// Writes the marker an older version left: one for `job_id`, its hash of
// numbers this folder no longer has.
fn write_older_marker(path: &Path, version: &str, job_id: JobId) {
    std::fs::write(
        working_dir_marker_path(&Location::local(path)),
        format!("{version}{}:{}\n", job_id.0, "0".repeat(64)),
    )
    .unwrap();
}

fn stored_marker(path: &Path) -> String {
    std::fs::read_to_string(working_dir_marker_path(&Location::local(path))).unwrap()
}

#[tokio::test]
async fn an_older_marker_for_the_job_is_accepted_and_rewritten() {
    let temp = tempfile::tempdir().unwrap();
    let root = Location::local(temp.path());
    // As a new folder of the same path and job is marked.
    let path = temp.path().join("job");
    let at = Location::local(&path);
    std::fs::create_dir(&path).unwrap();
    mark_weaver_owned_working_dir(&root, &at, JobId(21)).unwrap();
    let current = stored_marker(&path);
    assert!(current.starts_with(MARKER_V3_PREFIX), "{current:?}");

    for version in [MARKER_V1_PREFIX, MARKER_V2_PREFIX] {
        write_older_marker(&path, version, JobId(21));
        assert!(is_job_working_dir(&root, &at, JobId(21)).unwrap());
        assert_eq!(
            prepare_history_working_dir(&root, &at, JobId(21))
                .await
                .unwrap(),
            HistoryWorkingDir::Owned
        );
        assert_eq!(stored_marker(&path), current);
        assert!(is_weaver_owned_working_dir(&at));

        write_older_marker(&path, version, JobId(21));
        mark_weaver_owned_working_dir(&root, &at, JobId(21)).unwrap();
        assert_eq!(stored_marker(&path), current);
    }
    assert_eq!(
        remove_job_working_dir(&root, &at, JobId(21)).unwrap(),
        HistoryWorkingDir::Owned
    );
    assert!(!path.exists());
}

#[tokio::test]
async fn a_temporary_left_by_an_interrupted_upgrade_does_not_block_the_next_one() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("interrupted");
    std::fs::create_dir(&path).unwrap();
    write_older_marker(&path, MARKER_V1_PREFIX, JobId(25));
    std::fs::write(path.join(WORKING_DIR_MARKER_UPGRADE), b"partial").unwrap();

    assert_eq!(
        prepare_history_working_dir(
            &Location::local(temp.path()),
            &Location::local(&path),
            JobId(25)
        )
        .await
        .unwrap(),
        HistoryWorkingDir::Owned
    );
    let rewritten = stored_marker(&path);
    assert!(
        rewritten.starts_with(MARKER_V3_PREFIX),
        "the upgrade completes over the stale temporary, got {rewritten:?}"
    );
    assert!(
        !path.join(WORKING_DIR_MARKER_UPGRADE).exists(),
        "the temporary is consumed by the upgrade"
    );
}

#[tokio::test]
async fn an_upgrade_that_cannot_write_keeps_the_older_marker() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("unwritable");
    std::fs::create_dir(&path).unwrap();
    write_older_marker(&path, MARKER_V1_PREFIX, JobId(26));
    let original = stored_marker(&path);
    // A directory where the temporary goes cannot be removed as a file,
    // so the upgrade fails before it has written anything.
    std::fs::create_dir(path.join(WORKING_DIR_MARKER_UPGRADE)).unwrap();

    assert!(
        prepare_history_working_dir(
            &Location::local(temp.path()),
            &Location::local(&path),
            JobId(26)
        )
        .await
        .is_err()
    );
    assert_eq!(
        stored_marker(&path),
        original,
        "a failed upgrade leaves the older marker as it was"
    );
    assert_eq!(
        match_marker(&Location::local(&path), &original, JobId(26)),
        MarkerMatch::Legacy
    );
}

#[tokio::test]
async fn a_marker_for_this_job_at_another_path_leaves_the_directory_in_place() {
    let temp = tempfile::tempdir().unwrap();
    let root = Location::local(temp.path());
    let (first, copy) = (temp.path().join("job"), temp.path().join("copy"));
    let at = Location::local(&copy);
    std::fs::create_dir(&first).unwrap();
    std::fs::create_dir(&copy).unwrap();
    mark_weaver_owned_working_dir(&root, &Location::local(&first), JobId(22)).unwrap();
    std::fs::write(
        working_dir_marker_path(&Location::local(&copy)),
        stored_marker(&first),
    )
    .unwrap();
    std::fs::write(copy.join("payload"), b"kept").unwrap();

    assert_eq!(
        prepare_history_working_dir(&root, &at, JobId(22))
            .await
            .unwrap(),
        HistoryWorkingDir::LeftInPlace
    );
    assert_eq!(
        remove_job_working_dir(&root, &at, JobId(22)).unwrap(),
        HistoryWorkingDir::LeftInPlace
    );
    assert_eq!(std::fs::read(copy.join("payload")).unwrap(), b"kept");
}

#[tokio::test]
async fn a_marker_naming_another_job_is_still_refused() {
    let temp = tempfile::tempdir().unwrap();
    let root = Location::local(temp.path());
    let path = temp.path().join("foreign");
    let at = Location::local(&path);
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("payload"), b"not yours").unwrap();

    for version in [MARKER_V1_PREFIX, MARKER_V2_PREFIX, MARKER_V3_PREFIX] {
        write_older_marker(&path, version, JobId(23));
        assert!(
            prepare_history_working_dir(&root, &at, JobId(24))
                .await
                .is_err()
        );
        assert!(remove_job_working_dir(&root, &at, JobId(24)).is_err());
        assert!(!is_job_working_dir(&root, &at, JobId(24)).unwrap());
    }
    assert_eq!(std::fs::read(path.join("payload")).unwrap(), b"not yours");
}

fn staging_under(destination: &Path, job_id: JobId) -> PathBuf {
    destination
        .join(STAGING_DIR_NAME)
        .join(job_id.0.to_string())
}

#[test]
fn a_job_s_staging_directory_is_removed_with_what_it_holds() {
    let temp = tempfile::tempdir().unwrap();
    let staging = staging_under(temp.path(), JobId(31));
    make_job_staging_dir(&Location::local(&staging), JobId(31)).unwrap();
    // The marker alone is not a delivered file.
    assert!(!job_staging_dir_holds_files(&Location::local(&staging), JobId(31)).unwrap());
    std::fs::write(staging.join("payload"), b"staged").unwrap();
    assert!(job_staging_dir_holds_files(&Location::local(&staging), JobId(31)).unwrap());

    assert_eq!(
        remove_job_staging_dir(&Location::local(&staging), JobId(31)).unwrap(),
        HistoryWorkingDir::Owned
    );
    assert!(!staging.exists());
    // One already gone is removed.
    assert_eq!(
        remove_job_staging_dir(&Location::local(&staging), JobId(31)).unwrap(),
        HistoryWorkingDir::Owned
    );
}

#[test]
fn a_staging_directory_that_is_not_the_job_s_keeps_its_files() {
    let temp = tempfile::tempdir().unwrap();
    // Never marked, and holding a file.
    let unmarked = staging_under(temp.path(), JobId(32));
    std::fs::create_dir_all(&unmarked).unwrap();
    std::fs::write(unmarked.join("payload"), b"not yours").unwrap();
    assert_eq!(
        remove_job_staging_dir(&Location::local(&unmarked), JobId(32)).unwrap(),
        HistoryWorkingDir::LeftInPlace
    );
    assert_eq!(
        std::fs::read(unmarked.join("payload")).unwrap(),
        b"not yours"
    );

    // Never marked and empty: nothing is lost by taking it.
    let empty = staging_under(temp.path(), JobId(33));
    std::fs::create_dir_all(&empty).unwrap();
    assert_eq!(
        remove_job_staging_dir(&Location::local(&empty), JobId(33)).unwrap(),
        HistoryWorkingDir::Owned
    );
    assert!(!empty.exists());

    // A path that is not `<destination>/.weaver-staging/<job id>`.
    let elsewhere = temp.path().join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    assert!(remove_job_staging_dir(&Location::local(&elsewhere), JobId(34)).is_err());
    assert!(make_job_staging_dir(&Location::local(&elsewhere), JobId(34)).is_err());
    assert!(elsewhere.exists());
}

#[cfg(unix)]
#[test]
fn a_staging_parent_that_is_a_symbolic_link_is_never_followed() {
    let temp = tempfile::tempdir().unwrap();
    let job_id = JobId(35);
    // Another location holds a directory named for the job, with this
    // job's own valid marker inside it, and the staging parent is swapped
    // for a link to that location.
    let victim = temp.path().join("victim");
    let victim_job = staging_under(&victim, job_id);
    make_job_staging_dir(&Location::local(&victim_job), job_id).unwrap();
    std::fs::write(victim_job.join("payload"), b"keep").unwrap();
    let destination = temp.path().join("complete");
    std::fs::create_dir_all(&destination).unwrap();
    std::os::unix::fs::symlink(
        victim.join(STAGING_DIR_NAME),
        destination.join(STAGING_DIR_NAME),
    )
    .unwrap();
    let staging = staging_under(&destination, job_id);

    let error = remove_job_staging_dir(&Location::local(&staging), job_id).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(std::fs::read(victim_job.join("payload")).unwrap(), b"keep");
    // Nor is what the link points at taken for the job's delivered files.
    assert!(job_staging_dir_holds_files(&Location::local(&victim_job), job_id).unwrap());
    assert!(job_staging_dir_holds_files(&Location::local(&staging), job_id).is_err());
    assert!(make_job_staging_dir(&Location::local(&staging), job_id).is_err());
}

#[cfg(unix)]
#[test]
fn a_staging_directory_that_is_a_symbolic_link_is_never_followed() {
    let temp = tempfile::tempdir().unwrap();
    let job_id = JobId(36);
    let victim = temp.path().join("victim");
    std::fs::create_dir_all(&victim).unwrap();
    std::fs::write(victim.join("payload"), b"keep").unwrap();
    let staging = staging_under(temp.path(), job_id);
    std::fs::create_dir_all(staging.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&victim, &staging).unwrap();

    let error = remove_job_staging_dir(&Location::local(&staging), job_id).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(job_staging_dir_holds_files(&Location::local(&staging), job_id).is_err());
    assert!(make_job_staging_dir(&Location::local(&staging), job_id).is_err());
    assert_eq!(std::fs::read(victim.join("payload")).unwrap(), b"keep");
    assert!(!victim.join(WORKING_DIR_MARKER).exists());
}

#[test]
fn sanitize_dirname_bounds_long_names() {
    let sanitized = sanitize_dirname(&"a".repeat(400));

    assert!(sanitized.len() <= weaver_model::files::DOWNLOAD_FILENAME_MAX_BYTES);
}

#[test]
fn sanitize_dirname_disarms_windows_device_names() {
    assert_eq!(sanitize_dirname("CON"), "_CON");
}

#[test]
fn compute_working_dir_bounds_collision_suffix() {
    let temp = tempfile::tempdir().unwrap();
    let long_name = "a".repeat(400);
    let original = compute_working_dir(&Location::local(temp.path()), JobId(42), &long_name);
    std::fs::create_dir(&original).unwrap();

    let suffixed = compute_working_dir(&Location::local(temp.path()), JobId(42), &long_name);
    let file_name = suffixed.file_name().unwrap().to_string_lossy();

    assert!(file_name.ends_with(".#42"));
    assert!(file_name.len() <= weaver_model::files::DOWNLOAD_FILENAME_MAX_BYTES);
}

#[test]
fn a_claim_takes_the_plain_name_once_and_the_jobs_own_name_after() {
    let temp = tempfile::tempdir().unwrap();
    let first = claim_working_dir(&Location::local(temp.path()), JobId(1), "same name").unwrap();
    let second = claim_working_dir(&Location::local(temp.path()), JobId(2), "same name").unwrap();
    let again = claim_working_dir(&Location::local(temp.path()), JobId(2), "same name").unwrap();

    assert_eq!(first.path, temp.path().join("same name"));
    assert!(!first.existed);
    assert_eq!(second.path, temp.path().join("same name.#2"));
    assert!(!second.existed);
    assert_eq!(again.path, second.path);
    assert!(again.existed);
    mark_weaver_owned_working_dir(&Location::local(temp.path()), &first.path, JobId(1)).unwrap();
    mark_weaver_owned_working_dir(&Location::local(temp.path()), &second.path, JobId(2)).unwrap();
}

#[test]
fn concurrent_claims_of_one_name_never_share_a_directory() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().to_path_buf();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let claims = [JobId(7), JobId(8)].map(|job_id| {
        let root = root.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            barrier.wait();
            let claimed = claim_working_dir(&Location::local(&root), job_id, "same name").unwrap();
            mark_weaver_owned_working_dir(&Location::local(&root), &claimed.path, job_id).unwrap();
            claimed
        })
    });
    let [first, second] = claims.map(|claim| claim.join().unwrap());

    assert_ne!(first.path, second.path);
    assert!(!first.existed);
    assert!(!second.existed);
    assert!(is_weaver_owned_working_dir(&first.path));
    assert!(is_weaver_owned_working_dir(&second.path));
}

#[test]
fn output_ownership_marker_is_bound_to_its_directory() {
    let temp = tempfile::tempdir().unwrap();
    let owned = temp.path().join("owned");
    let copied = temp.path().join("copied");
    std::fs::create_dir(&owned).unwrap();
    std::fs::create_dir(&copied).unwrap();
    mark_weaver_owned_output_dir(&Location::local(&owned), JobId(7)).unwrap();

    assert!(is_weaver_owned_output_dir(&Location::local(&owned)));
    assert_eq!(
        output_dir_owner(&Location::local(&owned)),
        Some(OutputDirOwner::Job(JobId(7)))
    );
    std::fs::copy(
        owned.join(OUTPUT_DIR_MARKER),
        copied.join(OUTPUT_DIR_MARKER),
    )
    .unwrap();
    assert!(!is_weaver_owned_output_dir(&Location::local(&copied)));
}

#[test]
fn a_marker_names_its_job_and_a_legacy_one_names_none() {
    let temp = tempfile::tempdir().unwrap();
    let legacy = temp.path().join("legacy");
    std::fs::create_dir(&legacy).unwrap();
    mark_legacy_output_dir(&Location::local(&legacy)).unwrap();
    assert_eq!(
        output_dir_owner(&Location::local(&legacy)),
        Some(OutputDirOwner::Legacy)
    );

    let owner = OutputDirOwner::Job(JobId(7));
    assert!(owner.admits(JobId(7), false));
    assert!(!owner.admits(JobId(8), true));
    assert!(OutputDirOwner::Legacy.admits(JobId(8), true));
    assert!(!OutputDirOwner::Legacy.admits(JobId(8), false));
}

// The one count that is not zero, for a root with one marked directory.
fn one_working(count: impl FnOnce(&mut WorkingMarkersMoved) -> &mut u64) -> WorkingMarkersMoved {
    let mut moved = WorkingMarkersMoved::default();
    *count(&mut moved) = 1;
    moved
}

#[test]
fn a_working_marker_follows_its_root_to_a_new_path() {
    let temp = tempfile::tempdir().unwrap();
    let (old, new) = (temp.path().join("old"), temp.path().join("new"));
    let (old_root, root) = (Location::local(&old), Location::local(&new));
    std::fs::create_dir_all(old.join("job")).unwrap();
    mark_weaver_owned_working_dir(&old_root, &old_root.join("job"), JobId(7)).unwrap();
    // Neither is a working directory.
    std::fs::create_dir(old.join("unmarked")).unwrap();
    std::fs::write(old.join("file"), b"").unwrap();
    std::fs::rename(&old, &new).unwrap();
    let job = root.join("job");
    assert!(owned_working_directory(&root, &job).is_err());

    assert_eq!(
        move_working_markers(&root, &old_root).unwrap(),
        one_working(|moved| &mut moved.rewritten)
    );
    assert!(owned_working_directory(&root, &job).is_ok());
    assert_eq!(working_dir_owner(&root, &job).unwrap(), Some(JobId(7)));
    assert!(!new.join("job").join(WORKING_DIR_MARKER_UPGRADE).exists());

    // A second run changes nothing.
    let written = stored_marker(&new.join("job"));
    assert_eq!(
        move_working_markers(&root, &old_root).unwrap(),
        one_working(|moved| &mut moved.current)
    );
    assert_eq!(stored_marker(&new.join("job")), written);
}

// An older marker holds where it sits, so its root's move leaves it as it is
// and the job's next use of the directory brings it up to date.
#[test]
fn an_older_working_marker_needs_nothing_to_follow_its_root() {
    for version in [MARKER_V1_PREFIX, MARKER_V2_PREFIX] {
        let temp = tempfile::tempdir().unwrap();
        let (old, new) = (temp.path().join("old"), temp.path().join("new"));
        let (old_root, root) = (Location::local(&old), Location::local(&new));
        std::fs::create_dir_all(old.join("job")).unwrap();
        write_older_marker(&old.join("job"), version, JobId(7));
        std::fs::rename(&old, &new).unwrap();
        let before = stored_marker(&new.join("job"));

        assert_eq!(
            move_working_markers(&root, &old_root).unwrap(),
            one_working(|moved| &mut moved.current),
            "{version}"
        );
        assert_eq!(stored_marker(&new.join("job")), before);
        let job = root.join("job");
        assert_eq!(working_dir_owner(&root, &job).unwrap(), Some(JobId(7)));
        assert!(owned_working_directory(&root, &job).is_ok());
        assert!(stored_marker(&new.join("job")).starts_with(MARKER_V3_PREFIX));
    }
}

#[test]
fn a_working_marker_for_another_path_or_job_stays_and_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    let (old, new) = (temp.path().join("old"), temp.path().join("new"));
    let elsewhere = temp.path().join("elsewhere");
    let (old_root, root) = (Location::local(&old), Location::local(&new));
    let other_root = Location::local(&elsewhere);
    for dir in [old.join("path"), old.join("job"), elsewhere.join("path")] {
        std::fs::create_dir_all(dir).unwrap();
    }
    // The directory's own name and job, under a root it was never in.
    mark_weaver_owned_working_dir(&other_root, &other_root.join("path"), JobId(7)).unwrap();
    std::fs::copy(
        working_dir_marker_path(&other_root.join("path")),
        working_dir_marker_path(&old_root.join("path")),
    )
    .unwrap();
    // The directory's own path, hashed for another job than the one named.
    mark_weaver_owned_working_dir(&old_root, &old_root.join("job"), JobId(8)).unwrap();
    let hashed_for_8 = stored_marker(&old.join("job"));
    let hash = hashed_for_8
        .strip_prefix(&format!("{MARKER_V3_PREFIX}8:"))
        .unwrap();
    std::fs::write(
        working_dir_marker_path(&old_root.join("job")),
        format!("{MARKER_V3_PREFIX}7:{hash}"),
    )
    .unwrap();
    std::fs::rename(&old, &new).unwrap();
    let read = || ["path", "job"].map(|name| stored_marker(&new.join(name)));
    let before = read();

    assert_eq!(
        move_working_markers(&root, &old_root).unwrap(),
        WorkingMarkersMoved {
            left: 2,
            ..WorkingMarkersMoved::default()
        }
    );
    assert_eq!(read(), before);
    for name in ["path", "job"] {
        assert!(owned_working_directory(&root, &root.join(name)).is_err());
    }
    // A root that is not there holds no marker.
    assert_eq!(
        move_working_markers(&Location::local(temp.path().join("gone")), &old_root).unwrap(),
        WorkingMarkersMoved::default()
    );
}

#[test]
fn an_output_marker_follows_its_folder_and_keeps_its_owner() {
    type Mark = fn(&Location);
    let marks: [(OutputDirOwner, Mark); 2] = [
        (OutputDirOwner::Job(JobId(7)), |dir| {
            mark_weaver_owned_output_dir(dir, JobId(7)).unwrap();
        }),
        (OutputDirOwner::Legacy, |dir| {
            mark_legacy_output_dir(dir).unwrap();
        }),
    ];
    for (owner, mark) in marks {
        let temp = tempfile::tempdir().unwrap();
        let old = temp.path().join("old/complete/job");
        let new = temp.path().join("new/complete/job");
        let (was, at) = (Location::local(&old), Location::local(&new));
        std::fs::create_dir_all(&old).unwrap();
        mark(&was);
        std::fs::rename(temp.path().join("old"), temp.path().join("new")).unwrap();
        assert_eq!(output_dir_owner(&at), None);

        assert_eq!(
            move_output_marker(&at, &was).unwrap(),
            OutputMarkerMove::Rewritten
        );
        assert_eq!(output_dir_owner(&at), Some(owner));
        assert!(!new.join(WORKING_DIR_MARKER_UPGRADE).exists());
        let written = std::fs::read(new.join(OUTPUT_DIR_MARKER)).unwrap();
        assert_eq!(
            move_output_marker(&at, &was).unwrap(),
            OutputMarkerMove::Current
        );
        assert_eq!(std::fs::read(new.join(OUTPUT_DIR_MARKER)).unwrap(), written);
    }
}

#[test]
fn an_output_marker_for_another_folder_stays() {
    let temp = tempfile::tempdir().unwrap();
    let new = temp.path().join("new");
    let other = temp.path().join("other");
    let (was, at) = (
        Location::local(temp.path().join("old")),
        Location::local(&new),
    );
    std::fs::create_dir(&other).unwrap();
    std::fs::create_dir(&new).unwrap();
    assert_eq!(
        move_output_marker(&at, &was).unwrap(),
        OutputMarkerMove::NothingToDo
    );
    mark_weaver_owned_output_dir(&Location::local(&other), JobId(7)).unwrap();
    std::fs::copy(other.join(OUTPUT_DIR_MARKER), new.join(OUTPUT_DIR_MARKER)).unwrap();
    let before = std::fs::read(new.join(OUTPUT_DIR_MARKER)).unwrap();

    assert_eq!(
        move_output_marker(&at, &was).unwrap(),
        OutputMarkerMove::Left
    );
    assert_eq!(std::fs::read(new.join(OUTPUT_DIR_MARKER)).unwrap(), before);
    assert_eq!(output_dir_owner(&at), None);
    assert_eq!(
        move_output_marker(&Location::local(temp.path().join("gone")), &was).unwrap(),
        OutputMarkerMove::NothingToDo
    );
}

#[test]
fn rename_journal_recovers_before_and_after_the_directory_move() {
    for moved in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let old = root.join("original");
        let new = root.join("renamed");
        let id = JobId(9010);
        let db = crate::Database::open_in_memory().unwrap();
        std::fs::create_dir(&old).unwrap();
        mark_weaver_owned_working_dir(&Location::local(root), &Location::local(&old), id).unwrap();
        std::fs::write(old.join("payload"), b"kept").unwrap();
        db.set_setting(
            &rename_journal_key(id),
            &serde_json::to_string(&(&old, &new)).unwrap(),
        )
        .unwrap();
        if moved {
            weaver_server_disk::runtime::fs::rename_path_exclusive(
                &Location::local(&old),
                &Location::local(&new),
            )
            .unwrap();
        }
        assert_eq!(
            recover_working_dir_rename(&db, &Location::local(root), &Location::local(&old), id)
                .unwrap(),
            new
        );
        assert!(!old.exists());
        assert_eq!(std::fs::read(new.join("payload")).unwrap(), b"kept");
        assert!(is_weaver_owned_working_dir(&Location::local(&new)));
        assert!(db.get_setting(&rename_journal_key(id)).unwrap().is_none());
        assert_eq!(
            recover_working_dir_rename(&db, &Location::local(root), &Location::local(&new), id)
                .unwrap(),
            new
        );
    }
}

// Each way a rename finds something that is not the job's, by its cause and
// in its words.
#[test]
fn a_rename_that_meets_what_is_not_the_jobs_says_which() {
    use weaver_server_jobs::jobs::error::{InternalFault, SchedulerError, WorkingDirRenameFault};

    let temp = tempfile::tempdir().unwrap();
    let root = Location::local(temp.path());
    let (id, other) = (JobId(9011), JobId(9012));
    let db = crate::Database::open_in_memory().unwrap();
    let owned = |name: &str, id| {
        let dir = root.join(name);
        std::fs::create_dir(dir.local_path().unwrap()).unwrap();
        mark_weaver_owned_working_dir(&root, &dir, id).unwrap();
        dir
    };
    let journal = |old: &Location, new: &Location| {
        let named = (old.exact_text().unwrap(), new.exact_text().unwrap());
        let journal = serde_json::to_string(&named).unwrap();
        db.set_setting(&rename_journal_key(id), &journal).unwrap();
    };
    let (mine, theirs, gone, new) = (
        owned("mine", id),
        owned("theirs", other),
        root.join("gone"),
        root.join("new"),
    );

    let directory = rename_job_working_dir(&db, &root, &theirs, &new, id);
    journal(&mine, &new);
    let stray = recover_working_dir_rename(&db, &root, &gone, id);
    journal(&theirs, &new);
    let source = recover_working_dir_rename(&db, &root, &theirs, id);
    journal(&gone, &theirs);
    let destination = recover_working_dir_rename(&db, &root, &gone, id);

    for (met, fault, words) in [
        (
            directory,
            WorkingDirRenameFault::ForeignDirectory,
            "I/O error: rename directory belongs to another job or root",
        ),
        (
            stray,
            WorkingDirRenameFault::ForeignJournal,
            "I/O error: rename journal does not belong to this working directory",
        ),
        (
            source,
            WorkingDirRenameFault::ForeignSource,
            "I/O error: rename source belongs to another job",
        ),
        (
            destination,
            WorkingDirRenameFault::ForeignDestination,
            "I/O error: rename destination has a foreign ownership marker",
        ),
    ] {
        let error = met.unwrap_err();
        assert_eq!(error.to_string(), words);
        assert!(
            matches!(
                error,
                SchedulerError::Internal(InternalFault::WorkingDirRename(met)) if met == fault
            ),
            "{fault:?}"
        );
    }
}

fn a_working_directory_is_renamed_beside_itself(root: Location) {
    let disk = weaver_server_disk::store::Disk::local();
    let db = crate::Database::open_in_memory().unwrap();
    let id = JobId(9011);
    let (old, new) = (root.join("original"), root.join("renamed"));
    disk.create_dir_blocking(&old).unwrap();
    mark_weaver_owned_working_dir(&root, &old, id).unwrap();
    disk.write_blocking(&old.join("payload"), b"kept").unwrap();

    // Anywhere but beside itself is refused, and another job's never moves.
    let below = old.join("renamed");
    assert!(rename_job_working_dir(&db, &root, &old, &below, id).is_err());
    assert!(rename_job_working_dir(&db, &root, &old, &new, JobId(1)).is_err());

    assert_eq!(
        rename_job_working_dir(&db, &root, &old, &new, id).unwrap(),
        new
    );
    assert!(!disk.exists_blocking(&old).unwrap());
    assert_eq!(disk.read_blocking(&new.join("payload")).unwrap(), b"kept");
    assert!(is_weaver_owned_working_dir(&new));
    assert!(db.get_setting(&rename_journal_key(id)).unwrap().is_none());
}

#[test]
fn a_working_directory_here_is_renamed_beside_itself() {
    let temp = tempfile::tempdir().unwrap();
    a_working_directory_is_renamed_beside_itself(Location::local(temp.path()));
}

// On its own share it is a rename as here, and to other storage it is
// refused as across volumes.
#[test]
fn a_working_directory_on_a_share_is_renamed_beside_itself() {
    let share = weaver_server_disk::store::test_shares::TestShare::installed(1 << 20);
    a_working_directory_is_renamed_beside_itself(share.root().clone());

    let temp = tempfile::tempdir().unwrap();
    let old = share.root().join("renamed");
    let db = crate::Database::open_in_memory().unwrap();
    let away = Location::local(temp.path().join("renamed"));
    assert!(rename_job_working_dir(&db, share.root(), &old, &away, JobId(9011)).is_err());
    assert!(is_weaver_owned_working_dir(&old));
    assert!(!temp.path().join("renamed").exists());
}

// A missing directory under a root that is not there, as under a mount
// that is not up yet, is not claimed again: nothing makes the root.
// With the root there, it is.
#[test]
fn a_reclaim_under_the_same_root_never_makes_the_root() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("mount");
    let current = root.join("job");

    assert!(
        follow_intermediate_dir(
            &Location::local(&root),
            &Location::local(&current),
            JobId(3),
            "job"
        )
        .unwrap()
        .is_none()
    );
    assert!(!root.exists());

    std::fs::create_dir(&root).unwrap();
    let followed = follow_intermediate_dir(
        &Location::local(&root),
        &Location::local(&current),
        JobId(3),
        "job",
    )
    .unwrap()
    .unwrap();
    assert!(is_job_working_dir(&Location::local(&root), &followed.path, JobId(3)).unwrap());
}

// A claim given up removes what it made, and spares a directory that
// was there before it under the job's own suffixed name.
#[test]
fn a_claim_given_up_spares_a_directory_that_was_there() {
    let temp = tempfile::tempdir().unwrap();
    let (old_root, root) = (temp.path().join("old"), temp.path().join("new"));
    let made = follow_intermediate_dir(
        &Location::local(&root),
        &Location::local(old_root.join("job")),
        JobId(4),
        "job",
    )
    .unwrap()
    .unwrap();
    let made_path = made.path.clone();
    made.abandon();
    assert!(!made_path.exists());

    std::fs::create_dir(root.join("job")).unwrap();
    let earlier = suffixed_working_dir(&Location::local(&root), "job", JobId(4));
    std::fs::create_dir(&earlier).unwrap();
    std::fs::write(earlier.join("kept.bin"), b"kept").unwrap();
    let found = follow_intermediate_dir(
        &Location::local(&root),
        &Location::local(old_root.join("job")),
        JobId(4),
        "job",
    )
    .unwrap()
    .unwrap();
    assert_eq!(found.path, earlier);
    found.abandon();
    assert!(earlier.join("kept.bin").exists());
}

// A claim given up after a removal of what it made was cut short, its
// marker gone and the folder left, still leaves no folder; one that
// holds anything but its marker is not the claim's to remove.
#[test]
fn a_claim_given_up_removes_its_folder_with_or_without_its_marker() {
    let temp = tempfile::tempdir().unwrap();
    let (old_root, root) = (temp.path().join("old"), temp.path().join("new"));
    let old = claim_working_dir(&Location::local(&old_root), JobId(6), "job")
        .unwrap()
        .path;

    let unmarked = follow_intermediate_dir(&Location::local(&root), &old, JobId(6), "job")
        .unwrap()
        .unwrap();
    let path = unmarked.path.clone();
    std::fs::remove_file(working_dir_marker_path(&path)).unwrap();
    unmarked.abandon();
    assert!(!path.exists(), "the unmarked folder the claim made is left");

    let marked = follow_intermediate_dir(&Location::local(&root), &old, JobId(6), "job")
        .unwrap()
        .unwrap();
    let path = marked.path.clone();
    marked.abandon();
    assert!(!path.exists(), "the marked folder the claim made is left");

    let filled = follow_intermediate_dir(&Location::local(&root), &old, JobId(6), "job")
        .unwrap()
        .unwrap();
    let path = filled.path.clone();
    std::fs::write(path.join("other.bin"), b"other").unwrap();
    filled.abandon();
    assert!(path.join("other.bin").exists());
}

// While a move is out, the directory the job had is removed whole by
// whoever removes it, as a cancel does: the move holds no handle to it.
// Given up, the move leaves nothing of it; a move that keeps going and
// finds it gone removes nothing, and finds a directory made there since
// with another's marker not its to remove.
#[test]
fn a_move_that_is_out_holds_nothing_open_of_the_directory_it_leaves() {
    let temp = tempfile::tempdir().unwrap();
    let (old_root, root) = (temp.path().join("old"), temp.path().join("new"));
    let old = claim_working_dir(&Location::local(&old_root), JobId(9), "job")
        .unwrap()
        .path;

    let followed = follow_intermediate_dir(&Location::local(&root), &old, JobId(9), "job")
        .unwrap()
        .unwrap();
    std::fs::remove_dir_all(&old).unwrap();
    assert!(!old.exists());
    followed.abandon();
    assert!(!old.exists());

    let old = claim_working_dir(&Location::local(&old_root), JobId(9), "job")
        .unwrap()
        .path;
    let followed = follow_intermediate_dir(&Location::local(&root), &old, JobId(9), "job")
        .unwrap()
        .unwrap();
    std::fs::remove_dir_all(&old).unwrap();
    followed.leave_old();
    assert!(!old.exists());

    let old = claim_working_dir(&Location::local(&old_root), JobId(9), "job")
        .unwrap()
        .path;
    let followed = follow_intermediate_dir(&Location::local(&root), &old, JobId(9), "job")
        .unwrap()
        .unwrap();
    std::fs::remove_dir_all(&old).unwrap();
    let other = claim_working_dir(&Location::local(&old_root), JobId(10), "job")
        .unwrap()
        .path;
    assert_eq!(other, old);
    followed.leave_old();
    assert!(is_job_working_dir(&Location::local(&old_root), &other, JobId(10)).unwrap());
}

// A root that is not there cannot be read, and says so; a root that is
// names each marked directory by its job and passes what is no
// directory.
#[test]
fn a_scan_of_a_missing_root_is_an_error_not_an_empty_reading() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("intermediate");
    assert!(scan_working_dirs(&Location::local(&root)).is_err());

    let claimed = claim_working_dir(&Location::local(&root), JobId(5), "job").unwrap();
    std::fs::create_dir(root.join("unmarked")).unwrap();
    std::fs::write(root.join("a-file"), b"x").unwrap();
    let scan = scan_working_dirs(&Location::local(&root)).unwrap();
    assert_eq!(scan.marked, vec![(JobId(5), claimed.path)]);
    assert_eq!(scan.unreadable, 0);
}

// A folder the service may not open, and a marker that is no regular
// file, are no working directory of ours: a reading passes them and is
// still whole. Any other failure counts against the reading.
#[test]
fn an_entry_that_is_not_ours_to_judge_does_not_count_against_a_reading() {
    use std::io::ErrorKind;
    assert!(not_ours_to_judge(ErrorKind::PermissionDenied));
    assert!(not_ours_to_judge(ErrorKind::InvalidData));
    for kind in [
        ErrorKind::Other,
        ErrorKind::TimedOut,
        ErrorKind::Interrupted,
        ErrorKind::UnexpectedEof,
        ErrorKind::NotFound,
    ] {
        assert!(!not_ours_to_judge(kind), "{kind:?}");
    }

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("intermediate");
    let claimed = claim_working_dir(&Location::local(&root), JobId(6), "job").unwrap();
    std::fs::create_dir_all(root.join("system-folder").join(WORKING_DIR_MARKER)).unwrap();
    let scan = scan_working_dirs(&Location::local(&root)).unwrap();
    assert_eq!(scan.marked, vec![(JobId(6), claimed.path)]);
    assert_eq!(scan.unreadable, 0);
}

// A directory found unclaimed goes only while its marker still names
// the job it was judged by: one replaced since by another job's stays.
#[test]
fn an_unclaimed_directory_that_changed_hands_is_left() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("intermediate");
    let orphan = claim_working_dir(&Location::local(&root), JobId(7), "job")
        .unwrap()
        .path;
    // Between the reading and the removal the orphan goes and another
    // job claims the name.
    std::fs::remove_dir_all(&orphan).unwrap();
    let taken = claim_working_dir(&Location::local(&root), JobId(8), "job")
        .unwrap()
        .path;
    assert_eq!(taken, orphan);
    std::fs::write(taken.join("payload.bin"), b"kept").unwrap();

    assert!(!remove_unclaimed_working_dir(
        &Location::local(&root),
        &orphan,
        JobId(7)
    ));
    assert!(taken.join("payload.bin").exists());
    assert!(remove_unclaimed_working_dir(
        &Location::local(&root),
        &taken,
        JobId(8)
    ));
    assert!(!taken.exists());
}

// A job added to work in a directory it names has it made and marked in
// one step, and is told whether it was there.
#[test]
fn a_named_claim_makes_and_marks_the_directory() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("intermediate");
    let path = root.join("named");
    assert!(
        !claim_named_working_dir(&Location::local(&root), &Location::local(&path), JobId(6))
            .unwrap()
    );
    assert!(
        is_job_working_dir(&Location::local(&root), &Location::local(&path), JobId(6)).unwrap()
    );
    assert!(
        claim_named_working_dir(&Location::local(&root), &Location::local(&path), JobId(6))
            .unwrap()
    );
}

// An NZB job named "torrent-7" and torrent 7's unpacking each keep a
// folder of their own, whichever claims first, and neither's removal
// takes the other's.
#[test]
fn an_nzb_job_named_as_a_torrents_unpacking_and_the_torrent_keep_their_own_folders() {
    let (nzb, torrent) = (JobId(9), JobId(7));
    for nzb_first in [true, false] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("intermediate");
        let (nzb_dir, torrent_dir) = if nzb_first {
            let nzb_dir = claim_working_dir(&Location::local(&root), nzb, "torrent-7")
                .unwrap()
                .path;
            let torrent_dir = own_named_dir(&Location::local(&root), "torrent-7", torrent);
            claim_named_working_dir(&Location::local(&root), &torrent_dir, torrent).unwrap();
            (nzb_dir, torrent_dir)
        } else {
            let torrent_dir = own_named_dir(&Location::local(&root), "torrent-7", torrent);
            claim_named_working_dir(&Location::local(&root), &torrent_dir, torrent).unwrap();
            let nzb_dir = claim_working_dir(&Location::local(&root), nzb, "torrent-7")
                .unwrap()
                .path;
            (nzb_dir, torrent_dir)
        };
        assert_ne!(nzb_dir, torrent_dir, "nzb first: {nzb_first}");
        assert_eq!(
            own_named_dir(&Location::local(&root), "torrent-7", torrent),
            torrent_dir,
            "asked again, the torrent names the same folder"
        );
        assert!(is_job_working_dir(&Location::local(&root), &nzb_dir, nzb).unwrap());
        assert!(is_job_working_dir(&Location::local(&root), &torrent_dir, torrent).unwrap());
        std::fs::write(nzb_dir.join("nzb.bin"), b"n").unwrap();
        std::fs::write(torrent_dir.join("torrent.bin"), b"t").unwrap();

        assert!(remove_job_working_dir(&Location::local(&root), &nzb_dir, torrent).is_err());
        assert!(remove_job_working_dir(&Location::local(&root), &torrent_dir, nzb).is_err());
        assert_eq!(
            remove_job_working_dir(&Location::local(&root), &torrent_dir, torrent).unwrap(),
            HistoryWorkingDir::Owned
        );
        assert!(!torrent_dir.exists());
        assert!(nzb_dir.join("nzb.bin").exists(), "the NZB job's stays");
    }
}

// A torrent's unpacking that took its suffixed folder because an NZB
// job held the plain name keeps naming that folder once the NZB job's
// is gone: the name is the one its marker is in, never recomputed back.
#[test]
fn a_torrents_suffixed_unpacking_folder_keeps_its_name_once_the_plain_one_is_free() {
    let (nzb, torrent) = (JobId(9), JobId(7));
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("intermediate");
    let nzb_dir = claim_working_dir(&Location::local(&root), nzb, "torrent-7")
        .unwrap()
        .path;
    let torrent_dir = own_named_dir(&Location::local(&root), "torrent-7", torrent);
    assert_ne!(torrent_dir, nzb_dir);
    claim_named_working_dir(&Location::local(&root), &torrent_dir, torrent).unwrap();
    remove_job_working_dir(&Location::local(&root), &nzb_dir, nzb).unwrap();
    assert!(!nzb_dir.exists());
    assert_eq!(
        own_named_dir(&Location::local(&root), "torrent-7", torrent),
        torrent_dir
    );
}

// The shared folders above a job's folder are made with it and go with the
// last one in them; a folder someone else made, or put something in, stays.
#[test]
fn a_shared_folder_goes_with_the_last_folder_in_it() {
    let temp = tempfile::tempdir().unwrap();
    let root = Location::local(temp.path().join("complete"));
    let one = make_under_shared_dirs(&root, &["shared", "one"], "a", JobId(1)).unwrap();
    let two = make_under_shared_dirs(&root, &["shared", "one"], "b", JobId(2)).unwrap();
    assert_eq!(output_dir_owner(&one), Some(OutputDirOwner::Job(JobId(1))));
    assert!(is_shared_output_dir(&root.join("shared")));
    assert!(!is_weaver_owned_output_dir(&root.join("shared/one")));

    assert!(remove_emptied_output_dir(&one, JobId(1)).unwrap());
    assert!(two.exists());
    std::fs::write(root.join("shared/theirs"), b"x").unwrap();
    assert!(remove_emptied_output_dir(&two, JobId(2)).unwrap());
    assert!(!root.join("shared/one").exists());
    assert!(root.join("shared/theirs").exists());

    // Made by someone else: used, never taken.
    std::fs::create_dir(root.join("theirs")).unwrap();
    let three = make_under_shared_dirs(&root, &["theirs", "one"], "a", JobId(3)).unwrap();
    assert!(remove_emptied_output_dir(&three, JobId(3)).unwrap());
    assert!(root.join("theirs").exists());
    assert!(!root.join("theirs/one").exists());
}

#[test]
fn a_folder_taken_under_shared_ones_is_refused_and_leaves_nothing_made() {
    let temp = tempfile::tempdir().unwrap();
    let root = Location::local(temp.path().join("complete"));
    std::fs::create_dir_all(root.join("shared/a")).unwrap();
    let taken = make_under_shared_dirs(&root, &["shared"], "a", JobId(1)).unwrap_err();
    assert_eq!(taken.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(output_dir_owner(&root.join("shared/a")), None);

    std::fs::write(root.join("file"), b"x").unwrap();
    let blocked = make_under_shared_dirs(&root, &["new", "file"], "a", JobId(1)).unwrap();
    assert!(remove_emptied_output_dir(&blocked, JobId(1)).unwrap());
    let blocked = make_under_shared_dirs(&root, &["file"], "a", JobId(1)).unwrap_err();
    assert_eq!(blocked.kind(), std::io::ErrorKind::NotADirectory);
    assert!(!root.join("new").exists());
}

// The mark of a folder unfinished goes with its marker, and comes off only
// for the job the marker names; alone, it says nothing of whose it is.
#[test]
fn the_mark_of_an_unfinished_folder_is_its_jobs() {
    let temp = tempfile::tempdir().unwrap();
    let dir =
        make_under_shared_dirs(&Location::local(temp.path()), &["shared"], "a", JobId(1)).unwrap();
    assert!(!is_unfinished_output_dir(&dir).unwrap());
    finish_output_dir(&dir, JobId(1)).unwrap();
    mark_unfinished_output_dir(&dir).unwrap();
    assert!(mark_unfinished_output_dir(&dir).is_err());
    finish_output_dir(&dir, JobId(2)).unwrap();
    assert!(is_unfinished_output_dir(&dir).unwrap());
    finish_output_dir(&dir, JobId(1)).unwrap();
    assert!(!is_unfinished_output_dir(&dir).unwrap());
    assert_eq!(output_dir_owner(&dir), Some(OutputDirOwner::Job(JobId(1))));

    mark_unfinished_output_dir(&dir).unwrap();
    std::fs::write(dir.join("theirs"), b"x").unwrap();
    assert!(!remove_emptied_output_dir(&dir, JobId(1)).unwrap());
    assert!(is_unfinished_output_dir(&dir).unwrap());
    std::fs::remove_file(dir.join("theirs")).unwrap();
    assert!(!remove_emptied_output_dir(&dir, JobId(2)).unwrap());
    assert!(is_unfinished_output_dir(&dir).unwrap());
    assert!(remove_emptied_output_dir(&dir, JobId(1)).unwrap());
    assert!(!dir.exists());

    let alone = Location::local(temp.path().join("alone"));
    std::fs::create_dir(&alone).unwrap();
    mark_unfinished_output_dir(&alone).unwrap();
    assert!(!remove_emptied_output_dir(&alone, JobId(1)).unwrap());
    assert!(is_unfinished_output_dir(&alone).unwrap());
}
