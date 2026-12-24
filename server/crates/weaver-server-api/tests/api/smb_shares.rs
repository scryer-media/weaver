// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use async_graphql::{Request, Response, Value};
use serde_json::json;
use weaver_server_api::auth::CallerScope;
use weaver_server_core::JobHistoryRow;
use weaver_server_core::categories::ShareDestination;
use weaver_server_core::categories::queries::CategoriesQueries;
use weaver_server_core::jobs::share_send::{OutputShare, ShareSendFailure, ShareSendFailureCode};
use weaver_server_core::shares::{
    MemoryShare, Share, ShareConfig, ShareConnector, ShareError, SharesPersistenceQueries,
};

use crate::common::{TestHarness, assert_no_errors, response_data};

const PASSWORD: &str = "correct-horse-battery";

const FIELDS: &str = "id name host port share username domain hasPassword requireEncryption \
                      verifyUploads";

fn assert_code(response: &Response, code: &str) {
    let error = response.errors.first().expect("an error");
    let answered = error
        .extensions
        .as_ref()
        .and_then(|extensions| extensions.get("code"));
    assert_eq!(
        answered,
        Some(&Value::String(code.to_string())),
        "{}",
        error.message
    );
}

async fn add_share(h: &TestHarness, name: &str) -> u64 {
    let response = h
        .execute(&format!(
            r#"mutation {{ addSmbShare(input: {{
                name: "{name}", host: "nas.home", share: "media", username: "weaver",
                password: "{PASSWORD}"
            }}) {{ {FIELDS} }} }}"#
        ))
        .await;
    assert_no_errors(&response);
    assert!(!format!("{response:?}").contains(PASSWORD));
    response_data(&response)["addSmbShare"]["id"]
        .as_u64()
        .unwrap()
}

#[tokio::test]
async fn a_share_is_saved_changed_and_deleted_and_never_shows_its_password() {
    let h = TestHarness::new().await;
    let id = add_share(&h, "Attic").await;

    let listed = h.execute(&format!("{{ smbShares {{ {FIELDS} }} }}")).await;
    assert_no_errors(&listed);
    assert!(!format!("{listed:?}").contains(PASSWORD));
    assert_eq!(
        response_data(&listed)["smbShares"],
        json!([{
            "id": id, "name": "Attic", "host": "nas.home", "port": 445, "share": "media",
            "username": "weaver", "domain": "", "hasPassword": true,
            "requireEncryption": false, "verifyUploads": true,
        }])
    );
    // Nor can it be asked for.
    let asked = h.execute("{ smbShares { password } }").await;
    assert!(!asked.errors.is_empty());

    // A password left out keeps the saved one, as do the optional settings.
    let changed = h
        .execute(&format!(
            r#"mutation {{ updateSmbShare(id: {id}, input: {{
                name: "Cellar", host: "nas.home", port: 1445, share: "media",
                username: "weaver", verifyUploads: false
            }}) {{ {FIELDS} }} }}"#
        ))
        .await;
    assert_no_errors(&changed);
    assert!(!format!("{changed:?}").contains(PASSWORD));
    let share = &response_data(&changed)["updateSmbShare"];
    assert_eq!(share["name"], "Cellar");
    assert_eq!(share["port"], 1445);
    assert_eq!(share["verifyUploads"], false);
    assert_eq!(share["hasPassword"], true);
    let stored = h.db.share(id as u32).unwrap().unwrap();
    assert_eq!(stored.password.as_deref(), Some(PASSWORD));

    let deleted = h
        .execute(&format!("mutation {{ deleteSmbShare(id: {id}) }}"))
        .await;
    assert_no_errors(&deleted);
    let listed = h.execute("{ smbShares { id } }").await;
    assert_eq!(response_data(&listed)["smbShares"], json!([]));
}

#[tokio::test]
async fn saving_and_deleting_a_share_reloads_the_routes() {
    let h = TestHarness::new().await;
    let mut reloads = h.handle.proxy_runtime().unwrap().network.reloads();
    let id = add_share(&h, "Attic").await;
    assert!(reloads.has_changed().unwrap());
    reloads.mark_unchanged();
    assert_no_errors(
        &h.execute(&format!(
            r#"mutation {{ updateSmbShare(id: {id}, input: {{
                name: "Attic", host: "nas.home", share: "tv", username: "weaver"
            }}) {{ id }} }}"#
        ))
        .await,
    );
    assert!(reloads.has_changed().unwrap());
    reloads.mark_unchanged();
    assert_no_errors(
        &h.execute(&format!("mutation {{ deleteSmbShare(id: {id}) }}"))
            .await,
    );
    assert!(reloads.has_changed().unwrap());
}

#[tokio::test]
async fn shares_are_the_administrators_alone() {
    let h = TestHarness::new().await;
    let id = add_share(&h, "Attic").await;
    for query in [
        "{ smbShares { id } }".to_string(),
        r#"mutation { addSmbShare(input: { name: "b", host: "h", share: "s", username: "u" }) { id } }"#
            .to_string(),
        format!(
            r#"mutation {{ updateSmbShare(id: {id}, input: {{ name: "b", host: "h", share: "s", username: "u" }}) {{ id }} }}"#
        ),
        format!("mutation {{ deleteSmbShare(id: {id}) }}"),
        format!("mutation {{ testSmbShare(id: {id}) {{ outcome }} }}"),
    ] {
        for scope in [CallerScope::Read, CallerScope::Control] {
            let response = h.execute_as(&query, scope).await;
            assert!(!response.errors.is_empty(), "{query}");
        }
    }
    let stored = h.db.share(id as u32).unwrap().unwrap();
    assert_eq!(stored.name, "Attic");
}

#[tokio::test]
async fn a_share_that_cannot_be_saved_says_why_by_code() {
    let h = TestHarness::new().await;
    add_share(&h, "Attic").await;
    for (name, host, port, share, username, code) in [
        ("", "h", 445, "s", "u", "SMB_SHARE_NAME_REQUIRED"),
        ("Attic", "h", 445, "s", "u", "NAME_TAKEN"),
        ("b", "", 445, "s", "u", "SMB_SHARE_HOST_REQUIRED"),
        ("b", "smb://h", 445, "s", "u", "SMB_SHARE_HOST_INVALID"),
        ("b", "h", 0, "s", "u", "SMB_SHARE_PORT_INVALID"),
        ("b", "h", 445, "", "u", "SMB_SHARE_SHARE_REQUIRED"),
        ("b", "h", 445, "s/t", "u", "SMB_SHARE_SHARE_INVALID"),
        ("b", "h", 445, "s", "", "SMB_SHARE_USERNAME_REQUIRED"),
    ] {
        let response = h
            .execute(&format!(
                r#"mutation {{ addSmbShare(input: {{
                    name: "{name}", host: "{host}", port: {port}, share: "{share}",
                    username: "{username}"
                }}) {{ id }} }}"#
            ))
            .await;
        assert_code(&response, code);
    }
    for query in [
        r#"mutation { updateSmbShare(id: 99, input: { name: "b", host: "h", share: "s", username: "u" }) { id } }"#,
        "mutation { deleteSmbShare(id: 99) }",
        "mutation { testSmbShare(id: 99) { outcome } }",
    ] {
        assert_code(&h.execute(query).await, "SMB_SHARE_NOT_FOUND");
    }
}

#[tokio::test]
async fn a_test_without_a_password_answers_that_the_sign_in_is_refused() {
    let h = TestHarness::new().await;
    let added = h
        .execute(
            r#"mutation { addSmbShare(input: {
                name: "Attic", host: "nas.home", share: "media", username: "weaver"
            }) { id hasPassword } }"#,
        )
        .await;
    assert_no_errors(&added);
    let added = response_data(&added)["addSmbShare"].clone();
    assert_eq!(added["hasPassword"], false);
    let tested = h
        .execute(&format!(
            "mutation {{ testSmbShare(id: {}) {{ outcome freeBytes totalBytes }} }}",
            added["id"]
        ))
        .await;
    assert_no_errors(&tested);
    assert_eq!(
        response_data(&tested)["testSmbShare"],
        json!({ "outcome": "SIGN_IN_REFUSED", "freeBytes": null, "totalBytes": null })
    );
}

// Every share is this one.
struct Connector(Arc<MemoryShare>);

#[async_trait::async_trait]
impl ShareConnector for Connector {
    async fn connect(&self, _share: &ShareConfig) -> Result<Share, ShareError> {
        Ok(self.0.share())
    }
}

#[tokio::test]
async fn a_refused_test_names_the_folder_the_jobs_go_to() {
    let h = TestHarness::new().await;
    let share = add_share(&h, "Attic").await;
    let test = async |memory: &Arc<MemoryShare>| {
        let connector: Arc<dyn ShareConnector> = Arc::new(Connector(Arc::clone(memory)));
        let query = format!(
            "mutation {{ testSmbShare(id: {share}) {{ outcome freeBytes totalBytes folder }} }}"
        );
        let response = h
            .schema
            .execute(Request::new(query).data(CallerScope::Local).data(connector))
            .await;
        assert_no_errors(&response);
        response_data(&response)["testSmbShare"].clone()
    };
    let refused = |folder| {
        json!({
            "outcome": "WRITE_REFUSED", "freeBytes": null, "totalBytes": null, "folder": folder
        })
    };
    let memory = Arc::new(MemoryShare::new(1 << 20));

    // No category sends here yet: the root is what is tried.
    memory.fail_next_write(ShareError::AccessDenied);
    assert_eq!(test(&memory).await, refused(""));

    assert_no_errors(
        &h.execute(&format!(
            r#"mutation {{ addCategory(input: {{
                name: "tv", shareDest: {{ shareId: {share}, folder: "library/tv" }}
            }}) {{ id }} }}"#
        ))
        .await,
    );
    memory.fail_next_write(ShareError::AccessDenied);
    assert_eq!(test(&memory).await, refused("library/tv"));

    // Only a refused write names one.
    let passed = test(&memory).await;
    assert_eq!(passed["outcome"], "OK");
    assert_eq!(passed["folder"], json!(null));
    memory.fail_next_write(ShareError::NoRoom);
    let full = test(&memory).await;
    assert_ne!(full["outcome"], "WRITE_REFUSED");
    assert_eq!(full["folder"], json!(null));
}

#[tokio::test]
async fn a_category_keeps_changes_and_drops_its_share_destination() {
    let h = TestHarness::new().await;
    let share = add_share(&h, "Attic").await;
    let added = h
        .execute(&format!(
            r#"mutation {{ addCategory(input: {{
                name: "tv", shareDest: {{ shareId: {share}, folder: " library/tv " }}
            }}) {{ id shareDest {{ shareId folder }} }} }}"#
        ))
        .await;
    assert_no_errors(&added);
    let added = response_data(&added)["addCategory"].clone();
    assert_eq!(
        added["shareDest"],
        json!({ "shareId": share, "folder": "library/tv" })
    );
    let id = added["id"].as_u64().unwrap();
    let saved = || {
        h.db.list_categories()
            .unwrap()
            .into_iter()
            .find(|category| u64::from(category.id) == id)
            .unwrap()
            .share_dest
    };
    let kept = ShareDestination {
        share_id: share as u32,
        folder: "library/tv".to_string(),
    };
    assert_eq!(saved(), Some(kept.clone()));

    // Left out, as a client that does not know the field sends it.
    assert_no_errors(
        &h.execute(&format!(
            r#"mutation {{ updateCategory(id: {id}, input: {{ name: "tv", destDir: "/media/tv" }}) {{ id }} }}"#
        ))
        .await,
    );
    assert_eq!(saved(), Some(kept));
    assert_eq!(
        h.config.read().await.categories[0].share_dest,
        saved(),
        "the settings in memory hold what was saved"
    );

    // A share a category names is not deleted.
    let refused = h
        .execute(&format!("mutation {{ deleteSmbShare(id: {share}) }}"))
        .await;
    assert_code(&refused, "SMB_SHARE_IN_USE");
    assert!(h.db.share_exists(share as u32).unwrap());

    assert_no_errors(
        &h.execute(&format!(
            r#"mutation {{ updateCategory(id: {id}, input: {{ name: "tv", shareDest: null }}) {{ id }} }}"#
        ))
        .await,
    );
    assert_eq!(saved(), None);
    assert_no_errors(
        &h.execute(&format!("mutation {{ deleteSmbShare(id: {share}) }}"))
            .await,
    );
}

#[tokio::test]
async fn a_category_is_refused_a_missing_share_and_a_folder_no_share_holds() {
    let h = TestHarness::new().await;
    let share = add_share(&h, "Attic").await;
    let missing = h
        .execute(
            r#"mutation { addCategory(input: { name: "tv", shareDest: { shareId: 99 } }) { id } }"#,
        )
        .await;
    assert_code(&missing, "SMB_SHARE_NOT_FOUND");
    for folder in ["/tv", "../tv", "a:b", "tv\\\\hd"] {
        let refused = h
            .execute(&format!(
                r#"mutation {{ addCategory(input: {{
                    name: "tv", shareDest: {{ shareId: {share}, folder: "{folder}" }}
                }}) {{ id }} }}"#
            ))
            .await;
        assert_code(&refused, "SMB_SHARE_FOLDER_INVALID");
    }
    assert!(h.db.list_categories().unwrap().is_empty());
}

fn history_row(job_id: u64, output_share: Option<OutputShare>) -> JobHistoryRow {
    JobHistoryRow {
        output_share,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id,
        job_hash: None,
        name: format!("Sent.{job_id}"),
        status: "complete".to_string(),
        error_message: None,
        total_bytes: 100,
        downloaded_bytes: 100,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: Some("tv".to_string()),
        output_dir: Some(format!("/nowhere/complete/Sent.{job_id}")),
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at: 1_700_000_100 + job_id as i64,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    }
}

#[tokio::test]
async fn a_failed_send_says_why_and_which_file() {
    let h = TestHarness::new().await;
    let text = "could not send the files to the share: a/b.mkv differs on the share";
    let failed = |id, failure| JobHistoryRow {
        status: "failed".to_string(),
        error_message: Some(text.to_string()),
        failure,
        ..history_row(id, None)
    };
    h.insert_history_row(&failed(
        11,
        Some(ShareSendFailure {
            code: ShareSendFailureCode::VerifyFailed,
            file: Some("a/b.mkv".to_string()),
        }),
    ));
    h.insert_history_row(&failed(
        12,
        Some(ShareSendFailure {
            code: ShareSendFailureCode::SignInRefused,
            file: None,
        }),
    ));
    // One from before the cause was kept.
    h.insert_history_row(&failed(13, None));

    for (id, failure) in [
        (11, json!({ "code": "VERIFY_FAILED", "file": "a/b.mkv" })),
        (12, json!({ "code": "SIGN_IN_REFUSED", "file": null })),
        (13, json!(null)),
    ] {
        let one = h
            .execute(&format!(
                "{{ historyItem(id: {id}) {{ error failure {{ code file }} }} }}"
            ))
            .await;
        assert_no_errors(&one);
        let item = response_data(&one)["historyItem"].clone();
        assert_eq!(item["failure"], failure);
        assert_eq!(item["error"], text);
    }
}

#[tokio::test]
async fn a_sent_job_says_where_on_its_share_it_is() {
    let h = TestHarness::new().await;
    // The share is not saved: where the job went is still told.
    h.insert_history_row(&history_row(
        11,
        Some(OutputShare {
            share_id: 7,
            host: "nas.home".to_string(),
            port: Some(1445),
            share: "media".to_string(),
            path: "library/tv/Sent.11".to_string(),
        }),
    ));
    // Sent before the port was kept.
    h.insert_history_row(&history_row(
        13,
        Some(OutputShare {
            share_id: 7,
            host: "nas.home".to_string(),
            port: None,
            share: "media".to_string(),
            path: "Sent.13".to_string(),
        }),
    ));
    h.insert_history_row(&history_row(12, None));
    let sent = json!({
        "shareId": 7, "host": "nas.home", "port": 1445, "share": "media",
        "path": "library/tv/Sent.11"
    });

    let listed = h
        .execute("{ historyItems { id outputDir outputShare { shareId host port share path } } }")
        .await;
    assert_no_errors(&listed);
    let items = response_data(&listed)["historyItems"].clone();
    let of = |id: u64| {
        items
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["id"] == id)
            .unwrap()
            .clone()
    };
    assert_eq!(of(11)["outputShare"], sent);
    assert_eq!(of(11)["outputDir"], "/nowhere/complete/Sent.11");
    assert_eq!(of(12)["outputShare"], json!(null));
    assert_eq!(of(13)["outputShare"]["port"], json!(null));

    let one = h
        .execute("{ historyItem(id: 11) { outputShare { shareId host port share path } } }")
        .await;
    assert_no_errors(&one);
    assert_eq!(response_data(&one)["historyItem"]["outputShare"], sent);

    // Its files are no longer here, and nothing asks the share for them.
    let files = h
        .execute("{ jobOutputFiles(jobId: 11) { totalCount files { path } } }")
        .await;
    assert_no_errors(&files);
    let files = response_data(&files)["jobOutputFiles"].clone();
    assert!(
        files.is_null() || files["totalCount"] == 0,
        "no file is listed: {files}"
    );
}
