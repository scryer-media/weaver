// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// Each bound refuses one past it and names itself; Weaver's own keys, in any
// case, are not counted.
#[test]
fn attribute_bounds_count_only_what_a_client_gives() {
    let pair = |key: &str, value: &str| (key.to_string(), value.to_string());
    let list = |count: usize| {
        (0..count)
            .map(|at| pair(&format!("k{at}"), "v"))
            .collect::<Vec<_>>()
    };
    let check = |pairs: &[(String, String)]| {
        check_attribute_bounds(pairs.iter().map(|(k, v)| (k.as_str(), v.as_str())))
    };
    assert_eq!(check(&list(MAX_ATTRIBUTES)), Ok(()));
    assert_eq!(check(&list(MAX_ATTRIBUTES + 1)), Err(AttributeLimit::Count));
    let long_key = "k".repeat(MAX_ATTRIBUTE_KEY_BYTES + 1);
    assert_eq!(check(&[pair(&long_key, "")]), Err(AttributeLimit::KeyBytes));
    assert_eq!(
        check(&[pair("k", &"v".repeat(MAX_ATTRIBUTE_BYTES))]),
        Err(AttributeLimit::TotalBytes)
    );
    let mut own = list(MAX_ATTRIBUTES);
    own.push(pair(
        "WEAVER.full_file_names",
        &"x".repeat(MAX_ATTRIBUTE_BYTES),
    ));
    own.push(pair("__Weaver_client_request_id", "id"));
    assert_eq!(check(&own), Ok(()));
    assert!(is_weaver_attribute_key("weaver."));
    assert!(!is_weaver_attribute_key("weaver"));
    assert!(!is_weaver_attribute_key("*unpack:password"));
}

// An edit is refused only on a bound it grows past: a list stored past a
// bound may shrink, or change beside it.
#[test]
fn attribute_edits_are_refused_only_when_they_grow_past_a_bound() {
    let list = |count: usize, value: &str| {
        (0..count)
            .map(|at| (format!("k{at}"), value.to_string()))
            .collect::<Vec<_>>()
    };
    let over = list(MAX_ATTRIBUTES + 2, "v");
    assert_eq!(check_attribute_edit(&over, &over), Ok(()));
    assert_eq!(
        check_attribute_edit(&over, &list(MAX_ATTRIBUTES + 1, "v")),
        Ok(())
    );
    assert_eq!(
        check_attribute_edit(&over, &list(MAX_ATTRIBUTES + 3, "v")),
        Err(AttributeLimit::Count)
    );
    // Values grown on a list past the count bound but inside the byte bound.
    assert_eq!(
        check_attribute_edit(&over, &list(MAX_ATTRIBUTES + 2, "vv")),
        Ok(())
    );
    assert_eq!(
        check_attribute_edit(&[], &list(MAX_ATTRIBUTES + 1, "v")),
        Err(AttributeLimit::Count)
    );
}

// The keys an RSS add appends are not counted toward the client bounds,
// whoever gave them, and are held together to their own byte bound, with
// the same reason; an edit beside them is not refused for them.
#[test]
fn the_rss_added_keys_are_bounded_apart_from_a_clients() {
    let pair = |key: &str, value: &str| (key.to_string(), value.to_string());
    let check = |pairs: &[(String, String)]| {
        check_attribute_bounds(pairs.iter().map(|(k, v)| (k.as_str(), v.as_str())))
    };
    let full = (0..MAX_ATTRIBUTES)
        .map(|at| pair(&format!("k{at}"), "v"))
        .collect::<Vec<_>>();
    let rss = |title: &str| {
        RSS_ADDED_ATTRIBUTE_KEYS
            .iter()
            .map(|key| {
                let value = if *key == "rss.item_title" { title } else { "x" };
                pair(key, value)
            })
            .collect::<Vec<_>>()
    };
    let rss_bytes = |list: &[(String, String)]| {
        list.iter()
            .map(|(key, value)| key.len() + value.len())
            .sum::<usize>()
    };

    // Five pairs over a full client list are not counted.
    let mut job = full.clone();
    job.extend(rss("Title"));
    assert_eq!(check(&job), Ok(()));

    // At their own bound they pass; one byte past it they are refused.
    let small = rss("");
    let at_bound = "t".repeat(MAX_ATTRIBUTE_BYTES - rss_bytes(&small));
    assert_eq!(check(&rss(&at_bound)), Ok(()));
    let past = format!("{at_bound}t");
    assert_eq!(check(&rss(&past)), Err(AttributeLimit::TotalBytes));

    // A client list carrying them past their bound has the same reason.
    let mut client = vec![pair("source", "api")];
    client.push(pair("rss.feed_name", &"f".repeat(MAX_ATTRIBUTE_BYTES)));
    assert_eq!(
        check(&client).map_err(|limit| limit.reason().as_str()),
        Err("ATTRIBUTE_BYTES")
    );

    // A client byte bound and the RSS byte bound are apart: each full.
    let mut both = vec![pair("k", &"v".repeat(MAX_ATTRIBUTE_BYTES - 1))];
    both.extend(rss(&at_bound));
    assert_eq!(check(&both), Ok(()));

    // Editing a client attribute of a job with a full list and the RSS
    // pairs is not refused for them.
    let mut edited = job.clone();
    edited[0].1 = "w".to_string();
    assert_eq!(check_attribute_edit(&job, &edited), Ok(()));
    // Growing the RSS pairs past their bound is refused.
    let mut grown = full.clone();
    grown.extend(rss(&past));
    assert_eq!(
        check_attribute_edit(&job, &grown),
        Err(AttributeLimit::TotalBytes)
    );
    // Other rss. keys count as a client's.
    let mut other = full;
    other.push(pair("rss.other", "x"));
    assert_eq!(check(&other), Err(AttributeLimit::Count));
}

#[test]
fn internal_metadata_is_hidden_from_history_attributes() {
    let metadata = vec![
        ("source".into(), "api".into()),
        (
            "weaver.submission.source_url".into(),
            "https://example.invalid/nzb?token=private".into(),
        ),
        (CLIENT_REQUEST_ID_ATTRIBUTE_KEY.into(), "request-1".into()),
    ];
    let (request_id, attributes) = split_history_metadata(&metadata);
    assert_eq!(request_id.as_deref(), Some("request-1"));
    assert_eq!(attributes, vec![("source".into(), "api".into())]);
}

#[test]
fn the_no_memory_limit_flag_is_read_from_metadata_and_kept_private() {
    let flagged = vec![(NO_MEMORY_LIMIT_ATTRIBUTE_KEY.into(), "1".into())];
    assert!(no_memory_limit(&flagged));
    assert!(!no_memory_limit(&[]));
    assert!(public_history_attributes(&flagged).is_empty());
}

// Only the mark the failure recorded offers a retry with no limit: an
// error's text never does, and the mark stays out of the attributes.
#[test]
fn only_a_job_marked_failed_over_the_ceiling_is_failed_for_memory() {
    let marked = vec![(FAILED_FOR_MEMORY_ATTRIBUTE_KEY.to_string(), "1".to_string())];
    assert!(failed_for_memory(&marked));
    assert!(!failed_for_memory(&[]));
    assert!(!failed_for_memory(&[(
        "error".to_string(),
        "lantern.7z needs 4.0 GiB of decode memory, 512.0 MiB allowed".to_string()
    )]));
    assert!(public_history_attributes(&marked).is_empty());
}

// An RSS job's item link and id are never a public attribute, in any
// case: they are carried apart, as stored, for an admin's view alone.
#[test]
fn an_rss_link_and_id_are_never_public_attributes() {
    let metadata = vec![
        ("rss.feed_name".into(), "feed".into()),
        ("rss.item_id".into(), "enc:v1:id".into()),
        ("rss.item_title".into(), "Item".into()),
        ("rss.item_url".into(), "enc:v1:url".into()),
        (
            " RSS.Item_URL ".into(),
            "https://x.invalid/?passkey=1".into(),
        ),
    ];
    assert_eq!(
        public_history_attributes(&metadata),
        vec![
            ("rss.feed_name".into(), "feed".into()),
            ("rss.item_title".into(), "Item".into()),
        ]
    );
    assert_eq!(
        rss_link_pairs(&metadata),
        vec![
            ("rss.item_id".into(), "enc:v1:id".into()),
            ("rss.item_url".into(), "enc:v1:url".into()),
        ]
    );
}

// No password a job holds is ever an attribute a client reads: neither
// the sealed validated password, nor the submitted mark, nor a password
// a client stored under the unpack-password parameter name.
#[test]
fn no_password_is_a_public_attribute() {
    let metadata = vec![
        (
            VALIDATED_ARCHIVE_PASSWORD_ATTRIBUTE_KEY.into(),
            "sealed".into(),
        ),
        (SUBMITTED_PASSWORD_ATTRIBUTE_KEY.into(), "1".into()),
        ("*Unpack:Password".into(), "hunter2".into()),
        (" *UNPACK:PASSWORD ".into(), "hunter2".into()),
        ("source".into(), "api".into()),
    ];
    assert_eq!(
        public_history_attributes(&metadata),
        vec![("source".into(), "api".into())]
    );
    assert_eq!(
        split_history_metadata(&metadata).1,
        vec![("source".into(), "api".into())]
    );
}
