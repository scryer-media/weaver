// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The named secrets, and the webhooks, search sources and RSS feeds that link
// them.

use serde_json::{Value, json};
use weaver_server_api_core::auth::CallerIdentity;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::auth::{BrowserSession, SignInMethod};
use weaver_server_core::post_processing::instances::{
    InstanceTrigger, PostProcessingInstancesQueries, ScriptInstanceDraft,
};
use weaver_server_core::post_processing::model::ScriptName;
use weaver_server_core::post_processing::offer::ScriptOffer;
use weaver_server_core::post_processing::secrets::{
    PostProcessingSecretsQueries, SecretError, SecretUse, SecretUseKind,
};
use weaver_server_core::rss::feed_secrets::{FeedLinkIds, FeedSecretSlot};
use weaver_server_core::rss::persistence::SavedFeed;
use weaver_server_core::rss::{RssPersistenceQueries, RssQueries};
use weaver_server_core::secrets::SecretId;
use weaver_server_core::security::{AUTHENTICATED_POLICY_REVISION, RuntimeSecurityConfig};
use weaver_server_core::settings::service::SettingsServiceQueries;
use weaver_server_core::torrents::search_sources::{
    AddedSource, CrossSeedSearchSources, EditedSource, SearchMethod, SearchSourceEdit, SecretEdit,
};

use crate::common::{TestHarness, assert_has_errors, assert_no_errors, response_data};
use crate::post_processing::write_script;

const VALUE: &str = "fixture-secret-value";
// The id and the name of the use the IP filter is.
const IP_FILTER: (&str, &str) = ("torrent.blocklist", "IP filter");
const SIGNING: &str = "fixturesecretvaluefixturesecret0";

fn extension(response: &graphql_turbo::Response, name: &str) -> Value {
    serde_json::to_value(&response.errors[0]).unwrap()["extensions"][name].clone()
}

// An addWebhook, or an updateWebhook of webhook 1.
fn save_webhook(update: bool, address: &str, more: &str) -> String {
    let call = if update {
        "updateWebhook(id: 1, input:"
    } else {
        "addWebhook(input:"
    };
    format!(
        r#"mutation {{ {call} {{ name: "Chat", enabled: true, events: [ROUTE_DOWN], method: POST,
           address: "https://chat.test{address}", route: {{ kind: OUTBOUND }},
           contentType: JSON {more} }}) {{ id }} }}"#
    )
}

// The same of a search source.
fn save_source(update: bool, input: &str) -> String {
    let call = if update {
        "updateCrossSeedSearchSource(id: 1, input:"
    } else {
        "addCrossSeedSearchSource(input:"
    };
    format!(r#"mutation {{ {call} {{ name: "Files", enabled: true, {input} }}) {{ id url }} }}"#)
}

// The same of an RSS feed.
fn save_feed(update: bool, url: &str, more: &str) -> String {
    let call = if update {
        "updateRssFeed(id: 1, input:"
    } else {
        "addRssFeed(input:"
    };
    format!(
        r#"mutation {{ {call} {{ name: "News", url: "{url}" {more} }})
           {{ url hasPassword passwordSecret {{ id name }} }} }}"#
    )
}

// A list of one HTTPS server, a new one or in place of list `id`.
fn save_resolvers(id: Option<u64>, path: &str) -> String {
    save_resolvers_at(id, "192.0.2.53", path)
}

fn save_resolvers_at(id: Option<u64>, host: &str, path: &str) -> String {
    let id = id.map(|id| format!("id: {id}, ")).unwrap_or_default();
    format!(
        r#"mutation {{ saveDnsServerList(input: {{ {id}name: "Resolvers", servers: [
           {{ wire: HTTPS, address: "{host}", url: "https://{host}{path}" }}] }})
           {{ id servers {{ url }} }} }}"#
    )
}

fn save_ip_filter(address: &str) -> String {
    format!(
        r#"mutation {{ updateSettings(input: {{ torrent: {{ blocklist: "{address}" }} }})
           {{ torrent {{ blocklist }} }} }}"#
    )
}

async fn answer(h: &TestHarness, operation: &str) -> Value {
    let answered = h.execute(operation).await;
    assert_no_errors(&answered);
    let answered = response_data(&answered);
    let said = answered.to_string();
    assert!(!said.contains(VALUE) && !said.contains(SIGNING), "{said}");
    answered
}

async fn webhook(h: &TestHarness) -> Value {
    let read = "{ webhook(id: 1) { address bodyTemplate headers { name hasValue }
                hasPassword passwordSecret { id name } hasSigningSecret signingSecret { id name } } }";
    answer(h, read).await["webhook"].clone()
}

async fn source(h: &TestHarness) -> Value {
    let read = "{ crossSeedSearchSource(id: 1) { url headers { name value } body } }";
    answer(h, read).await["crossSeedSearchSource"].clone()
}

// Webhooks and search sources link them wherever this server runs, so what
// says whether scripts are offered says nothing of them.
#[tokio::test]
async fn secrets_are_changed_where_scripts_are_not_offered() {
    let h = TestHarness::new_offering_scripts(ScriptOffer::NotOfferedOnPlatform).await;
    let made = answer(
        &h,
        &format!(r#"mutation {{ createSecret(name: "Token", value: "{VALUE}") {{ id }} }}"#),
    )
    .await;
    let id = made["createSecret"]["id"].as_str().unwrap();
    let list = "{ secrets { id name uses { kind id name } } }";
    let update = format!(r#"mutation {{ updateSecret(id: "{id}", name: "Key") {{ name }} }}"#);
    let delete = format!(r#"mutation {{ deleteSecret(id: "{id}") }}"#);
    let create = r#"mutation { createSecret(name: "Other", value: "x") { id } }"#;
    for scope in [CallerScope::Read, CallerScope::Control] {
        for operation in [list, create, &update, &delete] {
            assert_has_errors(&h.execute_as(operation, scope).await);
        }
    }
    assert_eq!(answer(&h, &update).await["updateSecret"]["name"], "Key");
    assert_eq!(
        answer(&h, list).await["secrets"],
        json!([{ "id": id, "name": "Key", "uses": [] }])
    );
    answer(&h, &delete).await;
    assert_eq!(answer(&h, list).await["secrets"], json!([]));
}

// A secret is written by its name and read back by the name it has now; an
// edit that leaves one out keeps it, and its value is nowhere.
#[tokio::test]
async fn what_links_a_secret_shows_its_name() {
    let h = TestHarness::new().await;
    let token = h.db.create_secret("Chat token", VALUE).unwrap().id;
    let signing = h.db.create_secret("Signing", SIGNING).unwrap().id;
    let more = format!(
        r#", bodyTemplate: "{{{{{{event}} {{secret:Chat token}}}}}}", username: "operator",
           headers: [{{ name: "X-Key", value: "Bearer {{secret:Chat token}}" }}],
           passwordSecretId: "{token}", signingSecretId: "{signing}""#
    );
    answer(
        &h,
        &save_webhook(false, "/{secret:chat TOKEN}?of={event}", &more),
    )
    .await;
    let post = r#"method: POST, url: "https://files.test/{secret:Chat token}",
        headers: [{ name: "X-Key", value: "{secret:chat token}" },
                  { name: "Content-Type", value: "text/plain" }],
        body: "{query} {secret:Chat token}""#;
    let made = answer(&h, &save_source(false, post)).await;
    assert_eq!(
        made["addCrossSeedSearchSource"]["url"],
        "https://files.test/{secret:Chat token}"
    );

    let shows = async |name: &str| {
        assert_eq!(
            webhook(&h).await,
            json!({
                "address": format!("https://chat.test/{{secret:{name}}}?of={{event}}"),
                "bodyTemplate": format!("{{{{{{event}} {{secret:{name}}}}}}}"),
                "headers": [{ "name": "X-Key", "hasValue": true }],
                "hasPassword": true, "passwordSecret": { "id": token, "name": name },
                "hasSigningSecret": true, "signingSecret": { "id": signing, "name": "Signing" },
            })
        );
        assert_eq!(
            source(&h).await,
            json!({
                "url": format!("https://files.test/{{secret:{name}}}"),
                "headers": [
                    { "name": "X-Key", "value": format!("{{secret:{name}}}") },
                    { "name": "Content-Type", "value": "text/plain" },
                ],
                "body": format!("{{query}} {{secret:{name}}}"),
            })
        );
    };
    shows("Chat token").await;
    h.db.update_secret(&token, Some("Renamed"), None).unwrap();
    shows("Renamed").await;

    // What is kept keeps its links.
    let kept = r#", username: "operator", headers: [{ name: "X-Key" }]"#;
    answer(&h, &save_webhook(true, "/x", kept)).await;
    let shown = webhook(&h).await;
    assert_eq!(shown["passwordSecret"]["id"], json!(token));
    assert_eq!(shown["signingSecret"]["id"], json!(signing));
    // One typed takes the place of the one linked.
    let typed = r#", username: "operator", password: "typed", signingSecret: null"#;
    answer(&h, &save_webhook(true, "/x", typed)).await;
    let shown = webhook(&h).await;
    assert_eq!(
        (&shown["hasPassword"], &shown["passwordSecret"]),
        (&json!(true), &json!(null))
    );
    assert_eq!(
        (&shown["hasSigningSecret"], &shown["signingSecret"]),
        (&json!(false), &json!(null))
    );

    let preview = answer(
        &h,
        r#"{ previewWebhookTemplate(field: BODY, template: "{secret:renamed} {secret:Gone}",
             contentType: JSON, events: [ROUTE_DOWN], sample: ROUTE_DOWN)
             { text problem { code offset name } } }"#,
    )
    .await;
    assert_eq!(
        preview["previewWebhookTemplate"],
        json!({ "text": null, "problem": { "code": "SECRET_UNKNOWN", "offset": 17, "name": "Gone" } })
    );
    let preview = answer(
        &h,
        r#"{ previewWebhookTemplate(field: BODY, template: "{event} {secret:renamed}",
             contentType: JSON, events: [ROUTE_DOWN], sample: ROUTE_DOWN)
             { text problem { code } } }"#,
    )
    .await;
    assert_eq!(
        preview["previewWebhookTemplate"],
        json!({ "text": "ROUTE_DOWN {secret:Renamed}", "problem": null })
    );
}

#[tokio::test]
async fn a_secret_is_refused_where_it_cannot_stand() {
    let h = TestHarness::new().await;
    h.db.create_secret("Token", VALUE).unwrap();
    h.db.create_secret("Lines", "two\nlines").unwrap();
    let refused = async |operation: &str| {
        let refused = h.execute(operation).await;
        assert_has_errors(&refused);
        let said = serde_json::to_string(&refused).unwrap();
        assert!(!said.contains(VALUE) && !said.contains(".test"), "{said}");
        refused
    };
    for (operation, code, name) in [
        (
            save_webhook(false, "{secret:Token}/x", ""),
            "WEBHOOK_ADDRESS_INVALID",
            json!(null),
        ),
        (
            save_webhook(false, "/{secret:Nobody}", ""),
            "WEBHOOK_TEMPLATE_INVALID",
            json!("Nobody"),
        ),
        (
            save_webhook(false, "/x", r#", bodyTemplate: "{secret:Nobody}""#),
            "WEBHOOK_TEMPLATE_INVALID",
            json!("Nobody"),
        ),
        (
            save_webhook(
                false,
                "/x",
                r#", headers: [{ name: "X-A", value: "{secret:Nobody}" }]"#,
            ),
            "WEBHOOK_HEADER_INVALID",
            json!("Nobody"),
        ),
        (
            save_webhook(
                false,
                "/x",
                r#", headers: [{ name: "{secret:Token}", value: "a" }]"#,
            ),
            "WEBHOOK_HEADER_INVALID",
            json!(null),
        ),
        (
            save_webhook(
                false,
                "/x",
                r#", username: "a", passwordSecretId: "nobody""#,
            ),
            "WEBHOOK_SECRET_UNKNOWN",
            json!(null),
        ),
    ] {
        let refused = refused(&operation).await;
        assert_eq!(extension(&refused, "code"), code, "{operation}");
        assert_eq!(extension(&refused, "params")["name"], name, "{operation}");
    }
    let header = |name: &str| {
        format!(
            r#"url: "https://files.test/{{query}}", headers: [{{ name: "{name}", value: "a" }}]"#
        )
    };
    for (input, reason, name) in [
        (
            r#"url: "https://files.test/{query}/{secret:Nobody}""#.to_owned(),
            "SECRET_UNKNOWN",
            json!("Nobody"),
        ),
        (
            r#"url: "https://files.test/{query}/{secret:Lines}""#.to_owned(),
            "SECRET_INVALID",
            json!(null),
        ),
        (
            r#"url: "https://{secret:Token}.test/{query}""#.to_owned(),
            "URL_INVALID",
            json!(null),
        ),
        (header("{secret:Token}"), "HEADER_NAME_INVALID", json!(null)),
    ] {
        let refused = refused(&save_source(false, &input)).await;
        assert_eq!(extension(&refused, "code"), "INVALID_INPUT", "{input}");
        assert_eq!(extension(&refused, "reason"), reason, "{input}");
        assert_eq!(extension(&refused, "name"), name, "{input}");
    }
}

// A secret is not deleted from under what links it, whichever kind that is.
#[tokio::test]
async fn a_linked_secret_is_not_deleted() {
    let h = TestHarness::new().await;
    let id = h.db.create_secret("Token", VALUE).unwrap().id;
    answer(&h, &save_webhook(false, "/{secret:Token}", "")).await;
    answer(
        &h,
        &save_source(false, r#"url: "https://files.test/{query}/{secret:Token}""#),
    )
    .await;
    // Linked twice, it is one use.
    let whole = format!(r#", passwordSecretId: "{id}""#);
    answer(
        &h,
        &save_feed(false, "https://news.test/{secret:Token}", &whole),
    )
    .await;
    let list =
        answer(&h, &save_resolvers(None, "/{secret:Token}")).await["saveDnsServerList"]["id"]
            .as_u64()
            .unwrap();
    answer(&h, &save_ip_filter("https://lists.test/{secret:Token}")).await;
    let job =
        h.db.create_script_instance(
            ScriptInstanceDraft::new(
                ScriptName::new("tidy.sh").unwrap(),
                InstanceTrigger::PostProcessing,
            )
            .secret_input("Token", &id)
            .input("Url", "https://mail.test/{secret:Token}"),
        )
        .unwrap();
    let used = |kind, id: &str, name: &str| SecretUse {
        kind,
        id: id.to_owned(),
        name: name.to_owned(),
    };
    let mut uses = vec![
        used(SecretUseKind::ScriptJob, &job.id, &job.name),
        used(SecretUseKind::Webhook, "1", "Chat"),
        used(SecretUseKind::SearchSource, "1", "Files"),
        used(SecretUseKind::RssFeed, "1", "News"),
        used(SecretUseKind::DnsServerList, &list.to_string(), "Resolvers"),
        used(SecretUseKind::IpFilter, IP_FILTER.0, IP_FILTER.1),
    ];
    assert_eq!(
        answer(&h, "{ secrets { uses { kind id name } usedBy { id } } }").await["secrets"],
        json!([{
            "uses": [
                { "kind": "SCRIPT_JOB", "id": job.id, "name": job.name },
                { "kind": "WEBHOOK", "id": "1", "name": "Chat" },
                { "kind": "SEARCH_SOURCE", "id": "1", "name": "Files" },
                { "kind": "RSS_FEED", "id": "1", "name": "News" },
                { "kind": "DNS_SERVER_LIST", "id": list.to_string(), "name": "Resolvers" },
                { "kind": "IP_FILTER", "id": IP_FILTER.0, "name": IP_FILTER.1 },
            ],
            "usedBy": [{ "id": job.id }],
        }])
    );
    let delete = format!(r#"mutation {{ deleteSecret(id: "{id}") }}"#);
    let held = async |uses: &[SecretUse]| {
        let error = h.db.delete_secret(&id).unwrap_err();
        assert!(
            matches!(&error, SecretError::InUse(by) if by == uses),
            "{error:?}"
        );
        let refused = h.execute(&delete).await;
        assert_has_errors(&refused);
        assert_eq!(extension(&refused, "code"), "SECRET_IN_USE");
    };
    held(&uses).await;
    h.db.delete_script_instance(&job.id).unwrap();
    uses.remove(0);
    held(&uses).await;
    answer(&h, &save_webhook(true, "/x", "")).await;
    uses.remove(0);
    held(&uses).await;
    answer(
        &h,
        &save_source(true, r#"url: "https://files.test/{query}""#),
    )
    .await;
    uses.remove(0);
    held(&uses).await;
    // The password alone still holds it.
    answer(&h, &save_feed(true, "https://news.test/", "")).await;
    held(&uses).await;
    answer(
        &h,
        &save_feed(true, "https://news.test/", r#", password: """#),
    )
    .await;
    uses.remove(0);
    held(&uses).await;
    answer(&h, &save_resolvers(Some(list), "/dns-query")).await;
    uses.remove(0);
    held(&uses).await;
    answer(&h, &save_ip_filter("")).await;
    answer(&h, &delete).await;
    assert!(h.db.secrets().unwrap().is_empty());
}

// One that is gone by the time a source is saved is not linked, and nothing
// of that save is kept.
#[tokio::test]
async fn a_source_links_no_secret_that_is_gone() {
    let h = TestHarness::new().await;
    let id = SecretId::new(h.db.create_secret("Token", VALUE).unwrap().id);
    let edit = |linked: Vec<SecretId>| SearchSourceEdit {
        name: "Files".to_owned(),
        enabled: true,
        method: SearchMethod::Get,
        url: "https://files.test/{query}".to_owned(),
        headers: vec![],
        body: None,
        secret: SecretEdit::Keep,
        needs_secret: false,
        linked,
    };
    let gone = || edit(vec![id.clone(), SecretId::new("gone")]);
    let added = h.db.add_cross_seed_search_source(gone()).unwrap();
    assert_eq!(added, AddedSource::LinkedGone);
    assert!(h.db.cross_seed_search_sources().unwrap().is_empty());
    let added = h.db.add_cross_seed_search_source(edit(vec![id.clone()]));
    assert_eq!(added.unwrap(), AddedSource::Added(1));
    let edited = h.db.edit_cross_seed_search_source(1, gone()).unwrap();
    assert_eq!(edited, EditedSource::LinkedGone);
    let linked = || {
        h.db.cross_seed_search_source_linked(1)
            .unwrap()
            .unwrap()
            .secrets
    };
    assert_eq!(
        linked().into_iter().collect::<Vec<_>>(),
        std::slice::from_ref(&id)
    );
    let edited = h.db.edit_cross_seed_search_source(1, edit(vec![]));
    assert_eq!(edited.unwrap(), EditedSource::Edited);
    assert!(linked().is_empty());
}

// A server that asks for a password, and a browser session 7 that signed in
// an hour ago and has not typed it since.
async fn signed_in_an_hour_ago() -> TestHarness {
    let security = RuntimeSecurityConfig::default();
    security.apply_stored_access_policy_revision(None, Some(AUTHENTICATED_POLICY_REVISION), true);
    let h = TestHarness::new_with_security(security).await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    h.db.create_browser_session(&BrowserSession {
        token_hash: "07".repeat(32),
        csrf_verifier: "test-verifier".into(),
        origin: "https://test".into(),
        client_ip: None,
        remembered: false,
        created_at: now - 3600,
        expires_at: now + 3600,
        revoked_at: None,
        sign_in: SignInMethod::Password,
    })
    .unwrap();
    h
}

fn browser() -> CallerIdentity {
    CallerIdentity::Jwt([7; 32])
}

fn api_key() -> CallerIdentity {
    CallerIdentity::ApiKey([9; 32])
}

async fn run_as(
    h: &TestHarness,
    operation: &str,
    identity: CallerIdentity,
) -> graphql_turbo::Response {
    let request = graphql_turbo::Request::new(operation)
        .data(CallerScope::Admin)
        .data(identity);
    h.schema.execute(request).await
}

// To link a secret is to have it sent where the link says, so a save that
// links one more needs what changing a secret does. One that links no more
// is as any other.
#[tokio::test]
async fn linking_a_secret_needs_a_recent_password_check() {
    let h = signed_in_an_hour_ago().await;
    h.db.create_secret("Token", VALUE).unwrap();
    let other = h.db.create_secret("Other", SIGNING).unwrap().id;
    let run = async |operation: &str, identity| run_as(&h, operation, identity).await;

    let source = |update, path: &str| {
        save_source(
            update,
            &format!(r#"url: "https://files.test/{{query}}{path}""#),
        )
    };
    let linked = r#", bodyTemplate: "{secret:Token} {event}""#;
    let whole = format!(r#", username: "a", passwordSecretId: "{other}""#);
    let signed = format!(r#", signingSecretId: "{other}""#);
    // Each links none, one, the same one elsewhere or in another way, then
    // another besides.
    for [none, one, same, another] in [
        [
            save_webhook(false, "/x", ""),
            save_webhook(true, "/{secret:Token}", ""),
            save_webhook(true, "/y", linked),
            save_webhook(true, "/y", &whole),
        ],
        [
            source(false, ""),
            source(true, "/{secret:Token}"),
            source(true, "/y/{secret:token}"),
            source(true, "/{secret:Token}/{secret:Other}"),
        ],
    ] {
        let allowed = async |operation: &str, identity| {
            assert_no_errors(&run(operation, identity).await);
        };
        let refused = async |operation: &str, identity, code: &str| {
            let refused = run(operation, identity).await;
            assert_has_errors(&refused);
            assert_eq!(extension(&refused, "code"), code, "{operation}");
        };
        allowed(&none, browser()).await;
        refused(&one, browser(), "REAUTH_REQUIRED").await;
        refused(&one, CallerIdentity::OauthGrant(1), "FORBIDDEN").await;
        allowed(&one, api_key()).await;
        allowed(&same, browser()).await;
        allowed(&same, CallerIdentity::OauthGrant(1)).await;
        refused(&another, browser(), "REAUTH_REQUIRED").await;
        allowed(&another, api_key()).await;
    }
    // Every link of a new one is new, one of a whole secret too.
    for operation in [
        save_webhook(false, "/{secret:Token}", ""),
        save_webhook(
            false,
            "/x",
            r#", headers: [{ name: "X-A", value: "{secret:Token}" }]"#,
        ),
        save_webhook(false, "/x", &whole),
        save_webhook(false, "/x", &signed),
        source(false, "/{secret:Token}"),
    ] {
        let refused = run(&operation, browser()).await;
        assert_has_errors(&refused);
        assert_eq!(
            extension(&refused, "code"),
            "REAUTH_REQUIRED",
            "{operation}"
        );
    }
}

// So is to have a linked one sent elsewhere: to another scheme, host or port.
#[tokio::test]
async fn moving_what_links_a_secret_needs_a_recent_password_check() {
    let h = signed_in_an_hour_ago().await;
    let id = h.db.create_secret("Token", SIGNING).unwrap().id;
    let whole = format!(r#", username: "a", passwordSecretId: "{id}""#);
    let signed = format!(r#", signingSecretId: "{id}""#);
    let header = r#", headers: [{ name: "X-A", value: "{secret:Token}" }]"#;
    let body = r#", bodyTemplate: "{secret:Token}""#;
    let source = |update, url: &str, more: &str| {
        save_source(update, &format!(r#"url: "{url}/{{query}}" {more}"#))
    };
    let place = async |webhook: bool| {
        let (read, field) = if webhook {
            ("{ webhook(id: 1) { address } }", &["webhook", "address"])
        } else {
            (
                "{ crossSeedSearchSource(id: 1) { url } }",
                &["crossSeedSearchSource", "url"],
            )
        };
        let shown = run_as(&h, read, api_key()).await;
        assert_no_errors(&shown);
        response_data(&shown)[field[0]][field[1]]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let allowed = async |operation: &str, identity| {
        assert_no_errors(&run_as(&h, operation, identity).await);
    };

    // What an owner is made to link, and what an edit then says of it: the
    // link again, or nothing of what it keeps.
    type Save<'a> = Box<dyn Fn(bool, &str, &str) -> String + 'a>;
    let saves_webhook = || -> Save<'_> {
        Box::new(|update, at, more| {
            save_webhook(update, "/x", more).replace("https://chat.test", at)
        })
    };
    let saves_source = || -> Save<'_> { Box::new(&source) };
    for (webhook, save, links, again) in [
        (true, saves_webhook(), body, body),
        (
            true,
            saves_webhook(),
            header,
            r#", headers: [{ name: "x-a" }]"#,
        ),
        (true, saves_webhook(), whole.as_str(), r#", username: "a""#),
        (true, saves_webhook(), signed.as_str(), ""),
        (false, saves_source(), header, header),
    ] {
        let home = "https://chat.test";
        let elsewhere = [
            "https://other.test",
            "https://chat.test:8443",
            "http://chat.test:443",
        ];
        // One that links nothing goes anywhere, and so does its own secret.
        let own = if webhook {
            r#", password: "typed""#
        } else {
            r#", headers: [{ name: "X-A", value: "{key}" }], secret: "typed""#
        };
        let exists = place_exists(&h, webhook).await;
        allowed(&save(exists, home, own), browser()).await;
        for at in elsewhere {
            allowed(&save(true, at, own), browser()).await;
        }

        let cleared = if webhook {
            ", password: null, signingSecret: null"
        } else {
            ""
        };
        allowed(&save(true, home, cleared), api_key()).await;
        allowed(&save(true, home, links), api_key()).await;
        let before = place(webhook).await;
        for at in elsewhere {
            for (identity, code) in [
                (browser(), "REAUTH_REQUIRED"),
                (CallerIdentity::OauthGrant(1), "FORBIDDEN"),
            ] {
                let refused = run_as(&h, &save(true, at, again), identity).await;
                assert_has_errors(&refused);
                assert_eq!(extension(&refused, "code"), code, "{at} {again}");
                assert_eq!(place(webhook).await, before);
            }
        }
        // The port a scheme has anyway is no other one, nor is a path.
        for at in ["https://CHAT.test:443", "https://chat.test/other"] {
            allowed(&save(true, at, again), browser()).await;
            allowed(&save(true, at, again), CallerIdentity::OauthGrant(1)).await;
        }
        for at in elsewhere {
            allowed(&save(true, at, again), api_key()).await;
        }
        // One that takes every link away takes nothing along.
        allowed(&save(true, "https://last.test", cleared), browser()).await;
        assert!(place(webhook).await.starts_with("https://last.test/"));
    }
}

// An edit is judged against the source it replaces: one that only repeats the
// link its source had sends the secret anew once a save before it took the link
// away.
#[tokio::test]
async fn a_source_changed_ahead_of_an_edit_is_what_the_edit_is_judged_against() {
    let h = signed_in_an_hour_ago().await;
    h.db.create_secret("Token", SIGNING).unwrap();
    let linked = save_source(
        false,
        r#"url: "https://chat.test/{query}", headers: [{ name: "X-A", value: "{secret:Token}" }]"#,
    );
    assert_no_errors(&run_as(&h, &linked, api_key()).await);
    let again = linked.replace(
        "addCrossSeedSearchSource(input:",
        "updateCrossSeedSearchSource(id: 1, input:",
    );
    assert_no_errors(&run_as(&h, &again, browser()).await);

    let runtime = h.handle.proxy_runtime().unwrap();
    let other_save = runtime.mutations.lock().await;
    let (answered, ()) = tokio::join!(biased; run_as(&h, &again, browser()), async {
        let edited = h.db.edit_cross_seed_search_source(
            1,
            SearchSourceEdit {
                name: "Files".into(),
                enabled: true,
                method: SearchMethod::Get,
                url: "https://other.test/{query}".into(),
                headers: vec![],
                body: None,
                secret: SecretEdit::Keep,
                needs_secret: false,
                linked: vec![],
            },
        );
        assert_eq!(edited.unwrap(), EditedSource::Edited);
        drop(other_save);
    });
    assert_has_errors(&answered);
    assert_eq!(extension(&answered, "code"), "REAUTH_REQUIRED");
    let kept = h.db.cross_seed_search_source(1).unwrap().unwrap();
    assert_eq!(kept.url, "https://other.test/{query}");
}

// Whether there is a webhook, or a search source, 1.
async fn place_exists(h: &TestHarness, webhook: bool) -> bool {
    if webhook {
        let read = run_as(h, "{ webhook(id: 1) { id } }", api_key()).await;
        assert_no_errors(&read);
        !response_data(&read)["webhook"].is_null()
    } else {
        h.db.cross_seed_search_source(1).unwrap().is_some()
    }
}

async fn feed(h: &TestHarness) -> Value {
    let read = "{ rssFeed(id: 1) { url username hasPassword passwordSecret { id name } }
                  rssFeeds { url username hasPassword passwordSecret { id name } } }";
    let read = answer(h, read).await;
    assert_eq!(read["rssFeeds"], json!([read["rssFeed"]]));
    read["rssFeed"].clone()
}

// A feed shows the names its secrets have now, whichever part links them, and
// its password is typed or linked, never both.
#[tokio::test]
async fn a_feed_links_secrets_in_its_url_and_as_its_password() {
    let h = TestHarness::new().await;
    let token = h.db.create_secret("Feed token", VALUE).unwrap().id;
    let word = h.db.create_secret("Word", SIGNING).unwrap().id;
    let whole = format!(r#", username: "operator", passwordSecretId: "{word}""#);
    let url = "https://news.test/{secret:feed TOKEN}/rss?t={secret:Feed token}&b={b}";
    let made = answer(&h, &save_feed(false, url, &whole)).await;
    let shown = |name: &str, password: Value| {
        json!({
            "url": format!("https://news.test/{{secret:{name}}}/rss?t={{secret:{name}}}&b={{b}}"),
            "username": "operator",
            "hasPassword": true,
            "passwordSecret": password,
        })
    };
    let linked = |name: &str| json!({ "id": word, "name": name });
    assert_eq!(made["addRssFeed"]["passwordSecret"], linked("Word"));
    assert_eq!(feed(&h).await, shown("Feed token", linked("Word")));
    let stored = h.db.get_rss_feed(1).unwrap().unwrap();
    assert_eq!(
        (stored.url, stored.password),
        (
            format!("https://news.test/{{secret:{token}}}/rss?t={{secret:{token}}}&b={{b}}"),
            None
        )
    );

    h.db.update_secret(&token, Some("Renamed"), None).unwrap();
    h.db.update_secret(&word, Some("Other"), None).unwrap();
    assert_eq!(feed(&h).await, shown("Renamed", linked("Other")));

    let url = "https://news.test/{secret:Renamed}/rss?t={secret:renamed}&b={b}";
    let password = async |more: &str| {
        answer(&h, &save_feed(true, url, more)).await;
        let feed = feed(&h).await;
        let stored = h.db.get_rss_feed(1).unwrap().unwrap().password;
        assert_eq!(feed["url"], shown("Renamed", json!(null))["url"]);
        (
            feed["hasPassword"].clone(),
            feed["passwordSecret"].clone(),
            stored,
        )
    };
    let link = format!(r#", passwordSecretId: "{word}""#);
    let both = format!(r#"{link}, password: "typed""#);
    let of_link = (json!(true), linked("Other"), None);
    let of_typed = (json!(true), json!(null), Some("typed".to_owned()));
    let of_none = (json!(false), json!(null), None);
    // What is not given is kept, linked or typed.
    assert_eq!(password("").await, of_link);
    assert_eq!(password(", password: null").await, of_link);
    assert_eq!(password(r#", password: "typed""#).await, of_typed);
    assert_eq!(password("").await, of_typed);
    assert_eq!(password(&link).await, of_link);
    assert_eq!(password(r#", password: "typed""#).await, of_typed);
    assert_eq!(password(&both).await, of_link);
    assert_eq!(password(r#", password: """#).await, of_none);
    assert_eq!(password("").await, of_none);
}

// A feed is refused by the reason of what is wrong with a link, and nothing of
// it is kept.
#[tokio::test]
async fn a_feed_is_refused_a_secret_it_cannot_link() {
    let h = TestHarness::new().await;
    h.db.create_secret("Token", VALUE).unwrap();
    let lines = h.db.create_secret("Lines", "two\nlines").unwrap().id;
    let gone = r#", passwordSecretId: "gone""#.to_owned();
    let lines = format!(r#", passwordSecretId: "{lines}""#);
    for (url, more, reason, name, field) in [
        (
            "https://{secret:Token}/x",
            "",
            "SECRET_MISPLACED",
            None,
            None::<&str>,
        ),
        (
            "https://news.test:{secret:Token}/",
            "",
            "SECRET_MISPLACED",
            None,
            None,
        ),
        (
            "https://a:{secret:Token}@news.test/",
            "",
            "SECRET_MISPLACED",
            None,
            None,
        ),
        ("{secret:Token}://news.test/", "", "URL_INVALID", None, None),
        ("{secret:Token}", "", "URL_INVALID", None, None),
        (
            "https://news.test/{secret:Nobody}",
            "",
            "SECRET_UNKNOWN",
            Some("Nobody"),
            None,
        ),
        // Which part links the secret at fault is said.
        (
            "https://news.test/{secret:Lines}",
            "",
            "SECRET_INVALID",
            None,
            Some("URL"),
        ),
        (
            "https://news.test/",
            &gone,
            "SECRET_UNKNOWN",
            None,
            Some("PASSWORD"),
        ),
        (
            "https://news.test/",
            &lines,
            "SECRET_INVALID",
            None,
            Some("PASSWORD"),
        ),
    ] {
        let refused = h.execute(&save_feed(false, url, more)).await;
        assert_has_errors(&refused);
        let said = serde_json::to_string(&refused).unwrap();
        assert!(!said.contains(VALUE) && !said.contains(".test"), "{said}");
        assert_eq!(extension(&refused, "code"), "INVALID_INPUT", "{url}");
        assert_eq!(extension(&refused, "reason"), reason, "{url}");
        assert_eq!(extension(&refused, "name"), json!(name), "{url}");
        assert_eq!(extension(&refused, "field"), json!(field), "{url}");
    }
    assert!(h.db.list_rss_feeds().unwrap().is_empty());
}

// One that is gone by the time a feed is saved is not linked, and nothing of
// that save is kept.
#[tokio::test]
async fn a_feed_links_no_secret_that_is_gone() {
    let h = TestHarness::new().await;
    answer(&h, &save_feed(false, "https://news.test/", "")).await;
    let before = h.db.get_rss_feed(1).unwrap().unwrap();
    let links = FeedLinkIds::from([(FeedSecretSlot::Password, SecretId::new("gone"))]);
    let changed = weaver_server_core::RssFeedRow {
        name: "Changed".to_owned(),
        ..before.clone()
    };
    let saved = h.db.update_linked_rss_feed(&changed, links.clone(), None);
    assert_eq!(saved.unwrap(), SavedFeed::LinkedGone);
    let other = weaver_server_core::RssFeedRow { id: 2, ..changed };
    let saved = h.db.insert_linked_rss_feed(&other, links, None);
    assert_eq!(saved.unwrap(), SavedFeed::LinkedGone);
    assert_eq!(h.db.list_rss_feeds().unwrap(), [before]);
}

// To link a secret a feed does not link, or to have one it links sent to
// another scheme, host or port, needs what changing a secret does.
#[tokio::test]
async fn where_a_feed_sends_a_secret_needs_a_recent_password_check() {
    let h = signed_in_an_hour_ago().await;
    let id = h.db.create_secret("Token", VALUE).unwrap().id;
    let other = h.db.create_secret("Other", SIGNING).unwrap().id;
    let whole = format!(r#", passwordSecretId: "{id}""#);
    let another = format!(r#", passwordSecretId: "{other}""#);
    let allowed = async |operation: &str, identity| {
        assert_no_errors(&run_as(&h, operation, identity).await);
    };
    let refused = async |operation: &str| {
        let before = h.db.list_rss_feeds().unwrap();
        for (identity, code) in [
            (browser(), "REAUTH_REQUIRED"),
            (CallerIdentity::OauthGrant(1), "FORBIDDEN"),
        ] {
            let refused = run_as(&h, operation, identity).await;
            assert_has_errors(&refused);
            assert_eq!(extension(&refused, "code"), code, "{operation}");
        }
        assert_eq!(h.db.list_rss_feeds().unwrap(), before);
    };
    let home = "https://news.test/";
    let elsewhere = [
        "https://other.test/",
        "https://news.test:8443/",
        "http://news.test:443/",
    ];
    refused(&save_feed(false, "https://news.test/{secret:Token}", "")).await;
    refused(&save_feed(false, home, &whole)).await;
    allowed(&save_feed(false, home, ""), browser()).await;
    // One that links none goes anywhere, a typed password too.
    for at in elsewhere {
        allowed(&save_feed(true, at, r#", password: "typed""#), browser()).await;
    }

    for (path, more, again) in [("{secret:Token}", "", ""), ("", whole.as_str(), "")] {
        let at = |place: &str| format!("{place}{path}");
        allowed(&save_feed(true, home, r#", password: """#), browser()).await;
        refused(&save_feed(true, &at(home), more)).await;
        allowed(&save_feed(true, &at(home), more), api_key()).await;
        // What it links already, as it was or said again.
        for more in [again, more] {
            for place in [home, "https://NEWS.test:443/other/"] {
                allowed(&save_feed(true, &at(place), more), browser()).await;
                let app = CallerIdentity::OauthGrant(1);
                allowed(&save_feed(true, &at(place), more), app).await;
            }
        }
        refused(&save_feed(true, &at(home), &another)).await;
        for place in elsewhere {
            refused(&save_feed(true, &at(place), again)).await;
        }
        allowed(&save_feed(true, &at(elsewhere[0]), again), api_key()).await;
        // One that takes every link away takes nothing along.
        let cleared = save_feed(true, home, r#", password: """#);
        allowed(&cleared, browser()).await;
    }
}

// The DNS server list, the IP filter and a script job's plain input store a
// secret by id and show the name it has now.
#[tokio::test]
async fn resolvers_the_ip_filter_and_script_jobs_show_the_names_they_link() {
    let h = TestHarness::new().await;
    write_script(&h, "tidy.sh", "#!/bin/sh\nexit 0\n").await;
    let token = h.db.create_secret("Token", VALUE).unwrap().id;
    let list = answer(&h, &save_resolvers(None, "/{secret:token}/q")).await;
    assert_eq!(
        list["saveDnsServerList"]["servers"][0]["url"],
        "https://192.0.2.53/{secret:Token}/q"
    );
    let filter = answer(&h, &save_ip_filter("https://lists.test/a?k={secret:TOKEN}")).await;
    assert_eq!(
        filter["updateSettings"]["torrent"]["blocklist"],
        "https://lists.test/a?k={secret:Token}"
    );
    let stored = Some(format!("https://lists.test/a?k={{secret:{token}}}"));
    assert_eq!(h.config.read().await.torrent.blocklist, stored);
    assert_eq!(h.db.load_config().unwrap().torrent.blocklist, stored);
    answer(
        &h,
        r#"mutation { createScriptInstance(input: { script: "tidy.sh", trigger: POST_PROCESSING,
           inputs: [{ name: "Url", value: "https://mail.test/{secret:token}" }] }) { id } }"#,
    )
    .await;

    h.db.update_secret(&token, Some("Key"), None).unwrap();
    assert_eq!(
        answer(
            &h,
            "{ dnsServerLists { servers { url } } settings { torrent { blocklist } }
               scriptInstances { inputs { value secret { id } } } }"
        )
        .await,
        json!({
            "dnsServerLists": [{ "servers": [{ "url": "https://192.0.2.53/{secret:Key}/q" }] }],
            "settings": { "torrent": { "blocklist": "https://lists.test/a?k={secret:Key}" } },
            "scriptInstances": [{ "inputs": [
                { "value": "https://mail.test/{secret:Key}", "secret": null }
            ] }],
        })
    );
}

#[tokio::test]
async fn resolvers_the_ip_filter_and_script_jobs_are_refused_a_secret_they_cannot_link() {
    let h = TestHarness::new().await;
    write_script(&h, "tidy.sh", "#!/bin/sh\nexit 0\n").await;
    h.db.create_secret("Token", VALUE).unwrap();
    h.db.create_secret("Lines", "two\nlines").unwrap();
    let refused = async |operation: &str| {
        let refused = h.execute(operation).await;
        assert_has_errors(&refused);
        let said = serde_json::to_string(&refused).unwrap();
        assert!(!said.contains(VALUE), "{said}");
        refused
    };
    for (path, code, name) in [
        (
            "/{secret:Nobody}",
            "PROXY_DNS_URL_SECRET_UNKNOWN",
            json!("Nobody"),
        ),
        (
            "/{secret:Lines}",
            "PROXY_DNS_URL_SECRET_INVALID",
            json!("Lines"),
        ),
        (
            "/q?k={secret:Token}",
            "PROXY_DNS_URL_SECRET_MISPLACED",
            json!(null),
        ),
    ] {
        let refused = refused(&save_resolvers(None, path)).await;
        assert_eq!(extension(&refused, "code"), code, "{path}");
        assert_eq!(extension(&refused, "params")["name"], name, "{path}");
        assert_eq!(extension(&refused, "params")["index"], 0, "{path}");
    }
    for (address, reason, name) in [
        (
            "https://lists.test/{secret:Nobody}",
            "SECRET_UNKNOWN",
            json!("Nobody"),
        ),
        (
            "https://lists.test/{secret:Lines}",
            "SECRET_INVALID",
            json!("Lines"),
        ),
        (
            "https://u:{secret:Token}@lists.test/",
            "SECRET_MISPLACED",
            json!(null),
        ),
    ] {
        let refused = refused(&save_ip_filter(address)).await;
        assert_eq!(extension(&refused, "code"), "INVALID_INPUT", "{address}");
        assert_eq!(extension(&refused, "reason"), reason, "{address}");
        assert_eq!(extension(&refused, "name"), name, "{address}");
    }
    assert_eq!(h.config.read().await.torrent.blocklist, None);
    for (name, reason) in [("Nobody", "SECRET_UNKNOWN"), ("Lines", "SECRET_INVALID")] {
        let refused = refused(&format!(
            r#"mutation {{ createScriptInstance(input: {{ script: "tidy.sh",
               trigger: POST_PROCESSING, inputs: [{{ name: "Url", value: "{{secret:{name}}}" }}]
               }}) {{ id }} }}"#
        ))
        .await;
        assert_eq!(extension(&refused, "code"), "INVALID_INPUT");
        assert_eq!(extension(&refused, "reason"), reason);
        assert_eq!(extension(&refused, "name"), name);
        assert_eq!(extension(&refused, "input"), "Url");
    }
}

// Where a DNS server or the IP filter's address sends a secret, and what a
// speed test is run on, needs what linking one to a webhook does.
#[tokio::test]
async fn where_resolvers_and_the_ip_filter_send_a_secret_needs_a_recent_password_check() {
    let h = signed_in_an_hour_ago().await;
    h.db.create_secret("Token", VALUE).unwrap();
    let allowed = async |operation: &str, identity| {
        let answered = run_as(&h, operation, identity).await;
        assert_no_errors(&answered);
        response_data(&answered)
    };
    let refused = async |operation: &str, identity, code: &str| {
        let refused = run_as(&h, operation, identity).await;
        assert_has_errors(&refused);
        assert_eq!(extension(&refused, "code"), code, "{operation}");
    };
    let list = allowed(&save_resolvers(None, "/q"), browser()).await["saveDnsServerList"]["id"]
        .as_u64()
        .unwrap();
    allowed(&save_ip_filter("https://lists.test/a"), browser()).await;
    for [linked, same, elsewhere, none] in [
        [
            save_resolvers(Some(list), "/{secret:Token}"),
            save_resolvers(Some(list), "/q/{secret:Token}"),
            save_resolvers_at(Some(list), "192.0.2.54", "/{secret:Token}"),
            save_resolvers_at(Some(list), "192.0.2.54", "/q"),
        ],
        [
            save_ip_filter("https://lists.test/{secret:Token}"),
            save_ip_filter("https://lists.test/b?k={secret:Token}"),
            save_ip_filter("https://lists.test:8443/{secret:Token}"),
            save_ip_filter("https://lists.test:8443/"),
        ],
    ] {
        refused(&linked, browser(), "REAUTH_REQUIRED").await;
        refused(&linked, CallerIdentity::OauthGrant(1), "FORBIDDEN").await;
        allowed(&linked, api_key()).await;
        allowed(&same, browser()).await;
        refused(&elsewhere, browser(), "REAUTH_REQUIRED").await;
        allowed(&elsewhere, api_key()).await;
        allowed(&none, browser()).await;
    }
    let test = r#"mutation { testDnsServers(route: { legs: [{ egressId: 0, weight: 100, path: { direct: true } }] }, servers: [
        { wire: HTTPS, address: "192.0.2.53", url: "https://192.0.2.53/{secret:Token}" }])
        { index } }"#;
    refused(test, browser(), "REAUTH_REQUIRED").await;
    for source in [
        r#"bandwidth: { customUrl: "https://speed.test/{secret:Token}" }"#,
        r#"usenet: { nzbUrl: "https://speed.test/{secret:Token}" }"#,
    ] {
        let start = format!(
            r#"mutation {{ startSpeedTest(input: {{ kind: SERVER, id: 1, {source} }}) {{ id }} }}"#
        );
        refused(&start, browser(), "REAUTH_REQUIRED").await;
        refused(&start, CallerIdentity::OauthGrant(1), "FORBIDDEN").await;
    }
}
