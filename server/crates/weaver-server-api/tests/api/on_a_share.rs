// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a client reads of a finished job, and does with it, is the same
// whether its folder is on this machine or on a share.

use serde_json::{Value, json};
use weaver_server_core::jobs::working_dir::mark_weaver_owned_output_dir;
use weaver_server_core::{JobHistoryRow, JobId};
use weaver_server_disk::store::test_shares::TestShare;
use weaver_server_disk::store::{Disk, Location};

use crate::common::{TestHarness, assert_no_errors, response_data};

fn finished(job_id: u64, name: &str, output_dir: &Location) -> JobHistoryRow {
    JobHistoryRow {
        protocol: weaver_server_core::Protocol::Nzb,
        job_id,
        job_hash: None,
        name: name.to_owned(),
        status: weaver_server_core::jobs::model::HistoryStatus::Complete,
        error_message: None,
        total_bytes: 6,
        downloaded_bytes: 6,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_share: None,
        failure: None,
        failure_cause: None,
        output_dir: Some(output_dir.to_string()),
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at: 1_700_000_060,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    }
}

async fn asked(h: &TestHarness, request: &str) -> Value {
    let response = h.execute(request).await;
    assert_no_errors(&response);
    response_data(&response)
}

fn code(response: &graphql_turbo::Response) -> String {
    let [error] = &response.errors[..] else {
        panic!("one error, not {:?}", response.errors);
    };
    let extensions = error.extensions();
    match extensions.get("code") {
        Some(graphql_turbo::Value::String(code)) => code.clone(),
        other => panic!("a code, not {other:?}"),
    }
}

fn literal(at: &Location) -> String {
    serde_json::to_string(&at.to_string()).unwrap()
}

async fn put(at: Location, bytes: &'static [u8]) {
    Disk::local()
        .run(move |disk| {
            disk.create_dir_all_blocking(&at.parent().unwrap()).unwrap();
            disk.write_blocking(&at, bytes)
        })
        .await
        .unwrap();
}

async fn there(at: &Location) -> bool {
    Disk::local().stat(at.clone()).await.is_ok()
}

async fn a_finished_job_reads_and_is_deleted(root: Location) {
    let h = TestHarness::new().await;
    let job = root.join("Job");
    put(job.join("b.mkv"), b"four").await;
    put(job.join("Sub").join("a.srt"), b"22").await;
    h.insert_history_row(&finished(1, "Job", &job));

    let listed = asked(
        &h,
        "{ jobOutputFiles(jobId: 1) { outputDir totalBytes totalCount archived files { name path sizeBytes } } \
           completedFiles(jobId: 1) { outputDir outcome files { name relativePath path sizeBytes } } \
           historyItems { id outputDir } }",
    )
    .await;
    let video = job.join("b.mkv").to_string();
    let subtitle = job.join("Sub").join("a.srt").to_string();
    assert_eq!(
        listed,
        json!({
            "jobOutputFiles": {
                "outputDir": job.to_string(),
                "totalBytes": 6,
                "totalCount": 2,
                "archived": false,
                "files": [
                    { "name": "a.srt", "path": &subtitle, "sizeBytes": 2 },
                    { "name": "b.mkv", "path": &video, "sizeBytes": 4 },
                ],
            },
            "completedFiles": {
                "outputDir": job.to_string(),
                "outcome": "COMPLETE",
                "files": [
                    { "name": "a.srt", "relativePath": "Sub/a.srt", "path": &subtitle, "sizeBytes": 2 },
                    { "name": "b.mkv", "relativePath": "b.mkv", "path": &video, "sizeBytes": 4 },
                ],
            },
            "historyItems": [{ "id": 1, "outputDir": job.to_string() }],
        })
    );

    // Its folder is browsed as any other.
    let browsed = asked(
        &h,
        &format!(
            "{{ browseDirectories(path: {}, includeFiles: true) {{ currentPath parentPath entries {{ name path }} files {{ name path }} }} }}",
            literal(&job)
        ),
    )
    .await;
    assert_eq!(
        browsed["browseDirectories"],
        json!({
            "currentPath": job.to_string(),
            "parentPath": root.to_string(),
            "entries": [{ "name": "Sub", "path": job.join("Sub").to_string() }],
            "files": [{ "name": "b.mkv", "path": &video }],
        })
    );

    // A folder no job owns stays, and so does one another job owns.
    asked(
        &h,
        "mutation { deleteHistory(id: 1, deleteFiles: true) { id } }",
    )
    .await;
    assert!(there(&job.join("b.mkv")).await);
    let owned = root.join("Owned");
    put(owned.join("c.mkv"), b"c").await;
    let marked = owned.clone();
    Disk::local()
        .run(move |_| {
            mark_weaver_owned_output_dir(&marked, JobId(3)).unwrap();
            Ok(())
        })
        .await
        .unwrap();
    for (id, stays) in [(2, true), (3, false)] {
        h.insert_history_row(&finished(id, "Owned", &owned));
        asked(
            &h,
            &format!("mutation {{ deleteHistory(id: {id}, deleteFiles: true) {{ id }} }}"),
        )
        .await;
        assert_eq!(there(&owned.join("c.mkv")).await, stays, "job {id}");
    }
    assert!(!there(&owned).await);
}

#[tokio::test]
async fn a_finished_job_here_reads_and_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    a_finished_job_reads_and_is_deleted(Location::local(dir.path())).await;
}

#[tokio::test]
async fn a_finished_job_on_a_share_reads_and_is_deleted() {
    let share = TestShare::installed(1 << 20);
    a_finished_job_reads_and_is_deleted(share.root().clone()).await;
}

// A share that does not answer is an error and never an empty job.
#[tokio::test]
async fn a_job_on_a_share_nobody_set_up_is_not_an_empty_one() {
    let h = TestHarness::new().await;
    let away = Location::from_text("/smb/other/Media/Job");
    h.insert_history_row(&finished(1, "Job", &away));
    for request in [
        "{ jobOutputFiles(jobId: 1) { totalCount } }",
        "{ completedFiles(jobId: 1) { files { name } } }",
    ] {
        assert_eq!(code(&h.execute(request).await), "INTERNAL", "{request}");
    }
}

// The folders jobs work in and are delivered to may be on a share that
// answers. The refused ones leave what was saved.
#[tokio::test]
async fn the_job_folders_may_be_on_a_share() {
    let share = TestShare::installed(1 << 20);
    let h = TestHarness::new().await;
    let (work, done) = (share.root().join("work"), share.root().join("done"));
    let saved = asked(
        &h,
        &format!(
            "mutation {{ updateSettings(input: {{ intermediateDir: {}, completeDir: {} }}) {{ intermediateDir completeDir }} \
               addCategory(input: {{ name: \"tv\", destDir: {} }}) {{ id destDir }} }}",
            literal(&work),
            literal(&done),
            literal(&done.join("tv")),
        ),
    )
    .await;
    assert_eq!(
        saved["updateSettings"],
        json!({ "intermediateDir": work.to_string(), "completeDir": done.to_string() })
    );
    assert_eq!(saved["addCategory"]["destDir"], done.join("tv").to_string());
    let id = &saved["addCategory"]["id"];

    // No share set up under that name, and a text naming none.
    for text in ["/smb/other/Media", "/smb/nas"] {
        for request in [
            format!(
                "mutation {{ updateSettings(input: {{ intermediateDir: \"{text}\" }}) {{ intermediateDir }} }}"
            ),
            format!(
                "mutation {{ updateSettings(input: {{ completeDir: \"{text}\" }}) {{ completeDir }} }}"
            ),
            format!(
                "mutation {{ addCategory(input: {{ name: \"films\", destDir: \"{text}\" }}) {{ id }} }}"
            ),
            format!(
                "mutation {{ updateCategory(id: {id}, input: {{ name: \"tv\", destDir: \"{text}\", aliases: \"\" }}) {{ id }} }}"
            ),
        ] {
            assert_eq!(
                code(&h.execute(&request).await),
                "INVALID_INPUT",
                "{request}"
            );
        }
    }
    let kept = asked(
        &h,
        "{ settings { intermediateDir completeDir } categories { name destDir } }",
    )
    .await;
    assert_eq!(kept["settings"], saved["updateSettings"]);
    assert_eq!(
        kept["categories"],
        json!([{ "name": "tv", "destDir": done.join("tv").to_string() }])
    );

    // The share going away holds up no save that leaves the folders as they
    // are, and refuses a new one.
    share.memory().drop_after(0, 0);
    let at = share.root().join("probe");
    Disk::local()
        .run(move |disk| disk.write_blocking(&at, b"x"))
        .await
        .unwrap_err();
    asked(
        &h,
        &format!(
            "mutation {{ updateSettings(input: {{ completeDir: {}, maxRetries: 4 }}) {{ maxRetries }} }}",
            literal(&done)
        ),
    )
    .await;
    let refused = h
        .execute(&format!(
            "mutation {{ updateSettings(input: {{ completeDir: {} }}) {{ completeDir }} }}",
            literal(&work)
        ))
        .await;
    assert_eq!(code(&refused), "INVALID_INPUT");
}

// Every other folder is on this machine, whether or not the share is there.
#[tokio::test]
async fn every_other_folder_refuses_a_share() {
    let share = TestShare::installed(1 << 20);
    let h = TestHarness::new().await;
    let at = literal(&share.root().join("folder"));
    for request in [
        format!(
            "mutation {{ updateSettings(input: {{ watchFolder: {{ path: {at} }} }}) {{ maxRetries }} }}"
        ),
        format!(
            "mutation {{ updateSettings(input: {{ torrent: {{ sessionDir: {at} }} }}) {{ maxRetries }} }}"
        ),
        format!(
            "mutation {{ updateSettings(input: {{ torrent: {{ incompleteDir: {at} }} }}) {{ maxRetries }} }}"
        ),
        format!(
            "mutation {{ addCategory(input: {{ name: \"films\", incompleteDir: {at} }}) {{ id }} }}"
        ),
        format!(
            "mutation {{ setPostProcessingScriptDirectory(directory: {at}) {{ scriptDirectory }} }}"
        ),
        format!("mutation {{ updateBackupSettings(customBackupPath: {at}) {{ backupPath }} }}"),
    ] {
        assert_eq!(
            code(&h.execute(&request).await),
            "INVALID_INPUT",
            "{request}"
        );
    }
    assert!(share.everything().is_empty(), "nothing was made there");
}

// Scripts run again over a finished job, of either client's style, are told
// where its output is, as they were when it finished.
#[cfg(unix)]
#[tokio::test]
async fn a_rerun_tells_its_scripts_where_the_output_is() {
    use std::os::unix::fs::PermissionsExt;

    use weaver_server_api_core::auth::CallerIdentity;
    use weaver_server_core::auth::CallerScope;
    use weaver_server_core::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
    use weaver_server_core::post_processing::executor::PostProcessingExecutor;
    use weaver_server_core::post_processing::instances::{
        InstanceTrigger, PostProcessingInstancesQueries, ScriptInstanceDraft,
    };
    use weaver_server_core::post_processing::model::{PostProcessingSettings, ScriptName};
    use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;

    let share = TestShare::installed(1 << 26);
    let h = TestHarness::new().await;
    let data = std::path::PathBuf::from(h.config.read().await.data_dir.clone());
    let scripts =
        h.db.initialize_post_processing_script_directory(&data, None)
            .unwrap();
    h.db.save_post_processing_settings(&PostProcessingSettings {
        execution_enabled: true,
        ..Default::default()
    })
    .unwrap();
    let supervisor =
        h.db.tag_reporting_queue_script_for_test(&data.join("supervised"));
    let executor = PostProcessingExecutor::new(h.db.clone(), scripts.clone())
        .with_supervisor_executable(supervisor);

    // The script writes to a pipe, so reading it waits for the script. It is
    // in the folder a confined script may write.
    let told = data.join("supervised").join("told");
    let made = std::process::Command::new("mkfifo")
        .arg(&told)
        .status()
        .unwrap();
    assert!(made.success());
    let script = scripts.join("told.sh");
    std::fs::write(&script, "#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    h.db.create_script_instance(ScriptInstanceDraft::new(
        ScriptName::new("told.sh").unwrap(),
        InstanceTrigger::PostProcessing,
    ))
    .unwrap();

    let here = Location::local(data.join("complete/lantern"));
    let away = share.root().join("complete/lantern");
    let nzbget = "### NZBGET POST-PROCESSING SCRIPT ###\n";
    let mut job_id = 0;
    for (output, kind) in [(&here, "local"), (&away, "share")] {
        put(output.join("lantern.bin"), b"lit").await;
        for (header, folder) in [("", "$SAB_COMPLETE_DIR"), (nzbget, "$NZBPP_DIRECTORY")] {
            job_id += 1;
            h.insert_history_row(&finished(job_id, "lantern", output));
            std::fs::write(
                &script,
                format!(
                    "#!/bin/sh\n{header}printf '%s\\n' \"$WEAVER_DIRECTORY_KIND\" \"{folder}\" > '{}'\n",
                    told.display()
                ),
            )
            .unwrap();
            let response = h
                .schema
                .execute(
                    graphql_turbo::Request::new(format!(
                        "mutation {{ rerunPostProcessing(jobId: {job_id}) }}"
                    ))
                    .data(CallerScope::Local)
                    .data(CallerIdentity::Local([7; 32]))
                    .data(executor.clone()),
                )
                .await;
            assert_no_errors(&response);
            let told = told.clone();
            let reported = tokio::task::spawn_blocking(move || std::fs::read_to_string(told))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(reported, format!("{kind}\n{output}\n"), "{header}");
        }
    }
}
