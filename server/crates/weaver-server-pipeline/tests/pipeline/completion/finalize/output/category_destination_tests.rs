// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::jobs::working_dir::DirectoryOwnerFault;
use crate::post_processing::effects::ScriptDirectoryFault;
use weaver_server_disk::store::Location;

fn category(
    name: &str,
    dest_dir: Option<&str>,
) -> weaver_server_settings::categories::CategoryConfig {
    weaver_server_settings::categories::CategoryConfig {
        share_dest: None,
        incomplete: Default::default(),
        content_layout: None,
        upload_cap: Default::default(),
        seeding: None,
        torrent_route: false,
        unpack: None,
        id: 1,
        name: name.to_string(),
        dest_dir: dest_dir.map(str::to_string),
        aliases: String::new(),
    }
}

#[test]
fn safe_categories_and_collision_suffixes_remain_beneath_complete_dir() {
    let complete = std::path::Path::new("/downloads/complete");
    let parent =
        complete_parent_for_category(&Location::local(complete), &[], Some("tv-hd")).unwrap();
    assert_eq!(parent, complete.join("tv-hd"));

    let collision = parent.join(weaver_model::files::path_component_with_suffix(
        "release", ".#42.1",
    ));
    assert!(collision.starts_with(complete));
}

#[tokio::test]
async fn script_destination_worker_refuses_foreign_ownership_and_path_changes() {
    use crate::post_processing::model::PipelineOutcome;
    use crate::post_processing::runner::{CompatibilityFacts, JobExecutionContext};

    let temp = tempfile::tempdir().unwrap();
    let complete = temp.path().canonicalize().unwrap();
    let source = complete.join("source");
    let destination = complete.join("destination");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&destination).unwrap();
    std::fs::write(source.join("payload.bin"), b"payload").unwrap();
    let db = crate::Database::open_in_memory().unwrap();
    let context = JobExecutionContext {
        job_id: 1,
        name: "destination-check".into(),
        nzb_filename: "destination-check.nzb".into(),
        category: None,
        group: None,
        source_url: None,
        working_directory: source.clone(),
        final_directory: destination.clone(),
        pipeline_outcome: PipelineOutcome::Succeeded,
        par_status: 0,
        unpack_status: 0,
        compatibility: CompatibilityFacts {
            complete_dir: Some(complete.clone()),
            ..Default::default()
        },
    };
    validate_script_move_destination(db.clone(), context.clone(), &Location::local(&destination))
        .await
        .unwrap();
    let missing = complete.join("missing");
    let error =
        validate_script_move_destination(db.clone(), context.clone(), &Location::local(&missing))
            .await
            .unwrap_err();
    assert!(
        matches!(error, MoveToCompleteFailure::Operational(MoveFault::ScriptDirectoryMissing(path)) if path == missing)
    );
    crate::jobs::working_dir::mark_weaver_owned_working_dir(
        &Location::local(&complete),
        &Location::local(&destination),
        JobId(2),
    )
    .unwrap();
    std::fs::write(destination.join("foreign.bin"), b"foreign").unwrap();
    let error = validate_script_move_destination(
        db.clone(),
        context.clone(),
        &Location::local(&destination),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error,
        MoveToCompleteFailure::Security(UnsafeDelivery::ScriptDirectory(
            ScriptDirectoryFault::OwnerUnread(DirectoryOwnerFault::Foreign)
        ))
    ));
    assert_eq!(
        std::fs::read(source.join("payload.bin")).unwrap(),
        b"payload"
    );
    assert_eq!(
        std::fs::read(destination.join("foreign.bin")).unwrap(),
        b"foreign"
    );
    assert!(!destination.join("payload.bin").exists());

    #[cfg(unix)]
    {
        let actual = complete.join("actual");
        let alias = complete.join("alias");
        std::fs::create_dir(&actual).unwrap();
        std::os::unix::fs::symlink(&actual, &alias).unwrap();
        let error = validate_script_move_destination(db, context, &Location::local(&alias))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            MoveToCompleteFailure::Security(UnsafeDelivery::ScriptDirectoryChanged)
        ));
        assert!(actual.exists());
        assert!(
            std::fs::symlink_metadata(alias)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }
}

// The roots and who holds what are judged by location, so a folder on a share
// is held to them as one on this machine is.
#[tokio::test]
async fn a_destination_on_a_share_is_held_to_the_same_roots_and_owners() {
    use crate::post_processing::model::PipelineOutcome;
    use crate::post_processing::runner::{CompatibilityFacts, JobExecutionContext};
    use weaver_server_disk::store::Disk;
    use weaver_server_disk::store::test_shares::TestShare;

    let share = TestShare::installed(1 << 20);
    let complete = share.root().join("complete");
    let [source, destination, elsewhere] = [
        complete.join("source"),
        complete.join("destination"),
        share.root().join("elsewhere"),
    ];
    for folder in [&source, &destination, &elsewhere] {
        Disk::local().create_dir_all_blocking(folder).unwrap();
    }
    let db = crate::Database::open_in_memory().unwrap();
    let context = JobExecutionContext {
        job_id: 1,
        name: "destination-check".into(),
        nzb_filename: "destination-check.nzb".into(),
        category: None,
        group: None,
        source_url: None,
        working_directory: source.to_string().into(),
        final_directory: destination.to_string().into(),
        pipeline_outcome: PipelineOutcome::Succeeded,
        par_status: 0,
        unpack_status: 0,
        compatibility: CompatibilityFacts {
            complete_dir: Some(complete.to_string().into()),
            ..Default::default()
        },
    };
    let judged = |at: &Location| {
        let (db, context, at) = (db.clone(), context.clone(), at.clone());
        async move { validate_script_move_destination(db, context, &at).await }
    };
    judged(&destination).await.unwrap();
    assert!(matches!(
        judged(&elsewhere).await.unwrap_err(),
        MoveToCompleteFailure::Security(UnsafeDelivery::ScriptDirectory(
            ScriptDirectoryFault::OutsideRoots
        ))
    ));
    assert!(matches!(
        judged(&complete).await.unwrap_err(),
        MoveToCompleteFailure::Security(UnsafeDelivery::ScriptDirectory(
            ScriptDirectoryFault::HoldsRoot
        ))
    ));
    crate::jobs::working_dir::mark_weaver_owned_working_dir(&complete, &destination, JobId(2))
        .unwrap();
    let error = judged(&destination).await.unwrap_err();
    assert!(
        matches!(
            error,
            MoveToCompleteFailure::Security(UnsafeDelivery::ScriptDirectory(
                ScriptDirectoryFault::OwnerUnread(DirectoryOwnerFault::Foreign)
            ))
        ),
        "{error:?}"
    );
}

#[test]
fn configured_destination_override_remains_trusted_admin_input() {
    let complete = std::path::Path::new("/downloads/complete");
    let categories = vec![category("custom/name", Some("/mnt/admin-selected"))];

    assert_eq!(
        complete_parent_for_category(&Location::local(complete), &categories, Some("custom/name"))
            .unwrap(),
        PathBuf::from("/mnt/admin-selected")
    );
}

#[test]
fn malicious_or_legacy_unsafe_categories_fail_before_a_destination_is_returned() {
    let complete = std::path::Path::new("/downloads/complete");
    for unsafe_category in ["/tmp", "../../outside", "nested/path", "C:\\outside"] {
        assert!(
            complete_parent_for_category(&Location::local(complete), &[], Some(unsafe_category))
                .is_err(),
            "accepted {unsafe_category:?}"
        );
    }

    let legacy = vec![category("legacy/unsafe", None)];
    assert!(
        complete_parent_for_category(&Location::local(complete), &legacy, Some("legacy/unsafe"))
            .is_err()
    );
}
