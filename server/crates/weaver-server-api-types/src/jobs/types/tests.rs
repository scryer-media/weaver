// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_server_core::JobStatus;

// The text of the `DateTime` scalar for every precision a field can have.
#[test]
fn a_time_field_is_written_to_the_fraction_it_holds() {
    use graphql_turbo::{JsonWriter, ScalarType, Value};

    for (nanos, expected) in [
        (0, "2026-01-02T03:04:05Z"),
        (678_000_000, "2026-01-02T03:04:05.678Z"),
        (678_901_000, "2026-01-02T03:04:05.678901Z"),
        (678_901_234, "2026-01-02T03:04:05.678901234Z"),
    ] {
        let at = Timestamp::new(1_767_323_045, nanos).unwrap();
        assert_eq!(at.to_value(), Value::from(expected));
        let mut json = JsonWriter::default();
        at.write_json(&mut json);
        assert_eq!(json.finish(), Value::from(expected));
    }
    assert_eq!(
        ms_to_datetime(-1).to_value(),
        Value::from("1969-12-31T23:59:59.999Z")
    );
}

#[test]
fn submission_rejects_internal_attribute_keys() {
    for key in [
        "weaver.post_processing.script_override",
        "WEAVER.submission.add_to_top",
        CLIENT_REQUEST_ID_ATTRIBUTE_KEY,
    ] {
        assert!(
            submit_metadata(
                Some(vec![AttributeInput {
                    key: key.into(),
                    value: "disabled.sh".into(),
                }]),
                None,
            )
            .is_err()
        );
    }
}

#[test]
fn submission_attributes_are_bounded_whole() {
    use weaver_server_core::history::attributes::{
        AttributeLimit, MAX_ATTRIBUTE_BYTES, MAX_ATTRIBUTE_KEY_BYTES, MAX_ATTRIBUTES,
    };
    let pairs = |count: usize, key_len: usize, value_len: usize| {
        Some(
            (0..count)
                .map(|at| AttributeInput {
                    key: format!("{at:0key_len$}"),
                    value: "v".repeat(value_len),
                })
                .collect::<Vec<_>>(),
        )
    };
    let refused = |attributes| match submit_metadata(attributes, Some("request".into())) {
        Err(SubmitMetadataError::Limit(limit)) => Some(limit),
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(_) => None,
    };
    // At each bound the list is taken whole, with the request id after it.
    let at_bounds = submit_metadata(pairs(MAX_ATTRIBUTES, 8, 0), Some("request".into())).unwrap();
    assert_eq!(at_bounds.len(), MAX_ATTRIBUTES + 1);
    assert_eq!(refused(pairs(1, MAX_ATTRIBUTE_KEY_BYTES, 0)), None);
    assert_eq!(refused(pairs(1, 8, MAX_ATTRIBUTE_BYTES - 8)), None);
    // One past any bound refuses the whole list, naming the bound.
    assert_eq!(
        refused(pairs(MAX_ATTRIBUTES + 1, 8, 0)),
        Some(AttributeLimit::Count)
    );
    assert_eq!(
        refused(pairs(1, MAX_ATTRIBUTE_KEY_BYTES + 1, 0)),
        Some(AttributeLimit::KeyBytes)
    );
    assert_eq!(
        refused(pairs(1, 8, MAX_ATTRIBUTE_BYTES - 7)),
        Some(AttributeLimit::TotalBytes)
    );
    // Scryer's own submission is far inside every bound.
    assert_eq!(
        refused(Some(
            [
                ("*scryer_title_id", "0190a9b2-4c4e-7a3c-9d0e-5f6a7b8c9d0e"),
                ("*scryer_facet", "series"),
                ("*scryer_import_purpose", "standard"),
                (
                    "*scryer_download_id",
                    "0190a9b2-4c4e-7a3c-9d0e-5f6a7b8c9d0f"
                ),
                ("*scryer_imdb_id", "tt0000001"),
            ]
            .into_iter()
            .map(|(key, value)| AttributeInput {
                key: key.into(),
                value: value.into(),
            })
            .collect()
        )),
        None
    );
    // The refusal carries the bound as `reason` beside `INVALID_INPUT`.
    let error = submit_metadata_refusal(SubmitMetadataError::Limit(AttributeLimit::Count));
    let extensions = error.extensions();
    assert_eq!(
        extensions.get("code"),
        Some(&graphql_turbo::Value::from("INVALID_INPUT"))
    );
    assert_eq!(
        extensions.get("reason"),
        Some(&graphql_turbo::Value::from("ATTRIBUTE_COUNT"))
    );
}

#[test]
fn job_status_gql_maps_checking_to_verifying() {
    assert_eq!(
        JobStatusGql::from(&JobStatus::Checking),
        JobStatusGql::Verifying
    );
}

// The code is typed inside the server and answers with the released word.
#[tokio::test]
async fn attention_answers_its_released_codes() {
    struct Query(QueueAttention);
    #[graphql_turbo::Object]
    impl Query {
        async fn attention(&self) -> &QueueAttention {
            &self.0
        }
    }
    for (code, word) in [
        (AttentionCode::JobFailed, "JOB_FAILED"),
        (AttentionCode::Attention, "ATTENTION"),
        (AttentionCode::Cancelled, "CANCELLED"),
        (AttentionCode::WaitingForVolumes, "WAITING_FOR_VOLUMES"),
        (AttentionCode::AwaitingRepair, "AWAITING_REPAIR"),
        (AttentionCode::UnhealthyArticles, "UNHEALTHY_ARTICLES"),
    ] {
        let schema = graphql_turbo::Schema::new(
            Query(QueueAttention {
                code,
                message: "words".to_string(),
                lost_bytes: None,
            }),
            graphql_turbo::EmptyMutation,
            graphql_turbo::EmptySubscription,
        )
        .unwrap();
        let answer = schema
            .execute("{ attention { code message lostBytes } }")
            .await
            .into_result()
            .unwrap();
        assert_eq!(
            serde_json::to_value(&answer.data).unwrap(),
            serde_json::json!({
                "attention": { "code": word, "message": "words", "lostBytes": null }
            })
        );
        assert_eq!(serde_json::to_value(code).unwrap(), word);
    }
}

#[test]
fn an_output_files_cursor_is_the_text_it_was_before() {
    let after = weaver_server_core::history::output_files::ListingKey {
        name: "a \"b\" \u{e9}\n".to_string(),
        rel_path: "one/two\\three".to_string(),
        raw: vec![0, 255, 7],
    };
    let engine = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let text = serde_json::to_string(&(
        9usize,
        &after.name,
        &after.rel_path,
        engine.encode(&after.raw),
    ))
    .unwrap();
    assert_eq!(
        encode_output_files_cursor(&OutputFilesCursor {
            offset: 9,
            after: Some(after),
        }),
        engine.encode(format!("fil:{text}"))
    );
}
