// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// Sonarr's version test: `major.minor.patch` (Sabnzbd.cs VersionRegex, L38).
fn version_parts(version: &Value) -> (u32, u32) {
    let text = version.as_str().expect("a version string");
    let mut parts = text.split('.');
    let mut number = || {
        parts
            .next()
            .and_then(|part| part.parse().ok())
            .unwrap_or_else(|| panic!("{text} is not major.minor.patch"))
    };
    let (major, minor) = (number(), number());
    let patch = parts.next().expect("a patch number");
    assert!(patch.starts_with(|c: char| c.is_ascii_digit()), "{text}");
    (major, minor)
}

// Sonarr SabnzbdProxy.cs GetVersion, L85; `_api_version`, api.py:884.
#[tokio::test]
async fn version_is_a_5_2_version() {
    let rig = empty_rig().await;
    let reply = rig.call("version", &[]).await;
    assert_eq!(reply.as_object().unwrap().len(), 1);
    let (major, minor) = version_parts(&reply["version"]);
    assert_eq!((major, minor), (5, 2));
}

// `version` and `auth` ask for no key (interface.py check_apikey).
#[tokio::test]
async fn version_and_auth_answer_without_a_key() {
    let rig = empty_rig().await;
    let reply = rig
        .get("/api", &[("mode", "version"), ("output", "json")])
        .await
        .json();
    version_parts(&reply["version"]);

    let reply = rig
        .get("/api", &[("mode", "auth"), ("output", "json")])
        .await
        .json();
    assert_eq!(reply, json!({ "auth": "apikey" }));
}

// `_api_auth`, api.py:888-898: the key is named by `key`.
#[tokio::test]
async fn auth_judges_the_key_it_is_given() {
    let rig = empty_rig().await;
    for (key, verdict) in [(CONTROL, "apikey"), ("no-such-key", "badkey")] {
        let reply = rig
            .get(
                "/api",
                &[("mode", "auth"), ("key", key), ("output", "json")],
            )
            .await
            .json();
        assert_eq!(reply, json!({ "auth": verdict }));
    }
}

// Sonarr SabnzbdProxy.cs BuildRequest, L158-181: the key, or a user name and
// password when no key is set.
#[tokio::test]
async fn both_credential_forms_open_both_paths() {
    let rig = empty_rig().await;
    for path in ["/api", "/sabnzbd/api"] {
        for credentials in [
            &[("apikey", CONTROL)][..],
            &[("ma_username", "anyone"), ("ma_password", CONTROL)][..],
        ] {
            let mut params = vec![("mode", "queue"), ("start", "0"), ("limit", "0")];
            params.extend_from_slice(credentials);
            params.push(("output", "json"));
            let reply = rig.get(path, &params).await.json();
            assert_eq!(reply["queue"]["slots"], json!([]), "{path}");
        }
    }
}

// Scryer sabnzbd.rs api_call_with_body, L458-470: with a user name and
// password, every call is a posted form.
#[tokio::test]
async fn a_posted_form_is_read_as_a_query_is() {
    let rig = empty_rig().await;
    for path in ["/api", "/sabnzbd/api"] {
        let reply = rig
            .post_form(
                path,
                &[
                    ("output", "json"),
                    ("mode", "queue"),
                    ("ma_username", "anyone"),
                    ("ma_password", CONTROL),
                ],
            )
            .await
            .json();
        assert_eq!(reply["queue"]["slots"], json!([]), "{path}");
    }
}

// The Arr apps' URL base, put before `api` (SabnzbdProxy.cs GetBaseUrl, L38).
#[tokio::test]
async fn both_paths_answer_under_the_base_url() {
    let rig = rig(Seed {
        base_url: "/weaver",
        ..Seed::default()
    })
    .await;
    for path in ["/weaver/api", "/weaver/sabnzbd/api"] {
        let reply = rig
            .get(
                path,
                &[("mode", "queue"), ("apikey", CONTROL), ("output", "json")],
            )
            .await
            .json();
        assert_eq!(reply["queue"]["slots"], json!([]), "{path}");
    }
}

// autobrr pkg/sabnzbd/sabnzbd.go: Basic credentials it sends beside the key
// are a reverse proxy's, and decide nothing here.
#[tokio::test]
async fn basic_credentials_neither_help_nor_hurt() {
    use base64::Engine as _;
    let rig = empty_rig().await;
    let basic = |password: &str| {
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("proxy:{password}"))
        )
    };
    let request = |query: String, basic: String| {
        Request::builder()
            .uri(format!("/api?{query}"))
            .header(header::AUTHORIZATION, basic)
            .body(Body::empty())
            .unwrap()
    };
    let keyed = encoded(&[("mode", "queue"), ("output", "json"), ("apikey", CONTROL)]);
    let reply = rig.send(request(keyed, basic("proxy-password"))).await;
    assert_eq!(reply.json()["queue"]["slots"], json!([]));

    let unkeyed = encoded(&[("mode", "queue"), ("output", "json")]);
    let reply = rig.send(request(unkeyed, basic(CONTROL))).await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
}
