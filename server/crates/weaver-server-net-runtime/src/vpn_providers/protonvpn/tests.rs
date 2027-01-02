// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proton's sign-in and server list against a mock API. The mock answers
// with a fixed SRP exchange over a signed test modulus, with the client
// secret fixed.
// Nothing contacts Proton.

use super::*;
use crate::vpn_providers::test_http::{MockHttp, Seen, answer};

const PASSWORD: &str = "This is a looooooooong password";
const MODULUS: &str = "-----BEGIN PGP SIGNED MESSAGE-----\nHash: SHA256\n\nW2z5HBi8RvsfYzZTS7qBaUxxPhsfHJFZpu3Kd6s1JafNrCCH9rfvPLrfuqocxWPgWDH2R8neK7PkNvjxto9TStuY5z7jAzWRvFWN9cQhAKkdWgy0JY6ywVn22+HFpF4cYesHrqFIKUPDMSSIlWjBVmEJZ/MusD44ZT29xcPrOqeZvwtCffKtGAIjLYPZIEbZKnDM1Dm3q2K/xS5h+xdhjnndhsrkwm9U9oyA2wxzSXFL+pdfj2fOdRwuR5nW0J2NFrq3kJjkRmpO/Genq1UW+TEknIWAb6VzJJJA244K/H8cnSx2+nSNZO3bbo6Ys228ruV9A8m6DhxmS+bihN3ttQ==\n-----BEGIN PGP SIGNATURE-----\nVersion: ProtonMail\nComment: https://protonmail.com\n\nwl4EARYIABAFAlwB1j0JEDUFhcTpUY8mAAD8CgEAnsFnF4cF0uSHKkXa1GIa\nGO86yMV4zDZEZcDSJo0fgr8A/AlupGN9EdHlsrZLmTA1vhIx+rOgxdEff28N\nkvNM7qIK\n=q6vu\n-----END PGP SIGNATURE-----";
const SALT: &str = "zm2TS6veJe1NXw==";
const SERVER_EPHEMERAL: &str = "ib78GCpEea1FxtQXsuX6vdfYOBPjKFgDBeTXxFuoDtHj/Fv4l/eTWRWzO4jjUkbCQvRk8wxt7roFWKgdHd7uqp1E4gN7itR7CREIFEkbwPMgOA0ApDHKl3/3n4DPRkpQMjgAZzfXa8lunGPyxaPbPMPGc/7wOBVn4QvkjVQUuC3OOXyr/GnG+OHESAqknMwfG5FzGWes8QG3YontBArENnvbYK/rOo5aA3aY+D3Z3Fl1vMjphnX13T7dzibBBYYm6RUl0pLEoZ9RBK3w8zpM1P0vcJFSOGxnnjfquyU0NpCt6+zz7kj9VbvB3nLytInTfvU2+kxdDChXGYBMRSN3Jg==";
const CLIENT_SECRET: &str = "gySv/0l5MvnsaMZwG0XREYvzkny+3pyMkpS45i81IU+jYPC1UidvU2KtQiBT4ZtRFzHeg8+9emTtAh+vJ3GPRyN2/U+huejiBUq/0/2q7ois/MsmgyupkLCUGdYOLQi+CWQOWmAtjkI77NbyUzAEsmPDa6D57Fc0TSDWPASkVJX4aCzr1KhSziutB971fgKLJTNuvnDXzmadL1Vzu5bhB+YihtFfaUtE1w1EBrposyRDTvXJlSB4J4ppYdLOeClJQSKvOc+sJDVUfIqGO4VA54O3L+DT3ZGJatpsbX7MMMmyBUeV85a82E3yDXePpB3/Q/ARJ6bXcDuv29QZq/CRYA==";
const CLIENT_EPHEMERAL: &str = "gGqO7YyBE0/5woRrnJwD2BePNlw/+s7WRD7F7h8yvoI5OBuxQlIuw+SvQm7vdkNlL22GGFKqWJ6HyB7+2Jw8h7H8t6TfY/IMBf3ojvERn86jFiyE5GiwBbLNEzDhWOSovnIk20T6lp9YTsVswhP6ExcQDUFC1L8lBiDsfG92Bg6mnOmznwe4eugB75KAg8BWmJkD1qMG6NFmtTit9Y03xMsGwjwoNWEMktun8CkbLXxcSq4xwZUDDzB+j0G+bwOczYBmejBuYoqWJTGG5CgzcQam1pQGXwvAy5RfyPrKbkkZyLufLKgcl4GtPmbfDT/L6Rhfn7B4Kx5SZ2fVcxSceA==";
const CLIENT_PROOF: &str = "QNQMidY1CgxG+RF9GfBc84Kj6insgQtkX3SYBUFFeQTA5FHLK1D+DHxFghUfMB1u1D4uBCqVzDGG0qTvb5RBwJg/CCdSeEXmAYN+pkjLgMoxmkb1PefznHHd3FGn5POCO/7KiBnHI2s4pV6iaayxAsD+YVUhv5cxhgKd9UgP0yUXV2JVXjzVf8MplxRe/D+oDIMxw0qZxmAC1wfAfssAGq9a5FB0NgIXZ7RMeFIskHz4yGtKGn2tne1ozN/UECOpx2SxmbeZhCfkoQWbWPtCymcIftu5Hy6EiB38GQBvkpDQ9NeQd5YRuX5ycM8CBjl1af2LJhCz15OhvJEXZTDn1Q==";
const SERVER_PROOF: &str = "x+hNfi587HOwfxMSA9cErn9i8XXe8WTTvk5ShDIXYqV0MakhC9aeaGiAZOhJNBYkHyKEBpsbEaPD01iWi0BynCmytDfbkeRsyvvtnkPjXRNAV6bfeUzKpSGUFbNClk7okyv02XKQny2LqnzyxGri13GEEjtxUVb/ML2u1MQYJeanRz6qp4YCfWLys6VF0v68I4XEuHSJs/OdAM0ZtfgHSAo7mAxMvQM/lNxe/yveqcGUkufkRtW6EnHbRiOwkNNpDo72D7z89a7/jsU48V3PlV6Uu2Flzx8cdRgZ6BV6VO9unZpN7PFUWx+15k8dCyWwOR9H0Y0W/LCVayYmP75xGg==";
const APT_INDEX: &str = "Package: python3-proton-vpn-api-core\nVersion: 4.12.3\n";

// A Proton client whose SRP secret is the vector's.
fn proton() -> ProtonVpn {
    ProtonVpn {
        client_secret: Some(STANDARD.decode(CLIENT_SECRET).unwrap()),
        ..ProtonVpn::default()
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Factor {
    None,
    Totp,
    Fido2,
}

// The mock's behaviour.
#[derive(Clone)]
struct Script {
    factor: Factor,
    // Ask for a human verification until a request carries this token.
    verify_token: Option<&'static str>,
    // The check that token answers, in the provider's word.
    verify_method: &'static str,
    // Answer /auth with a proof made for another password.
    forge_proof: bool,
    // The password hash version /auth/info names.
    version: u8,
    scopes: Vec<&'static str>,
}

impl Default for Script {
    fn default() -> Self {
        Self {
            factor: Factor::None,
            verify_token: None,
            verify_method: "captcha",
            forge_proof: false,
            version: 4,
            scopes: vec!["vpn", "user"],
        }
    }
}

fn verification_challenge(
    seen: &Seen,
    token: Option<&str>,
    method: &str,
) -> Option<Result<ProviderResponse, VpnProviderRefusal>> {
    let token = token?;
    if seen.header("x-pm-human-verification-token") == Some(token)
        && seen.header("x-pm-human-verification-token-type") == Some(method)
    {
        return None;
    }
    Some(answer(
        422,
        weaver_json::json!({
            "Code": 9001,
            "Error": "Human verification required",
            "Details": {
                "HumanVerificationToken": token,
                "HumanVerificationMethods": ["captcha", "email", "palm-reading"],
                "WebUrl": "https://verify.example.invalid/?token=x",
            },
        })
        .to_string(),
    ))
}

fn mock_proton(script: Script) -> MockHttp {
    let info_script = script.clone();
    let auth_script = script.clone();
    let two_fa_script = script;
    MockHttp::default()
        .on(identity::APT_INDEX_URL, |_| answer(200, APT_INDEX))
        .on(&format!("{}/auth/info", identity::API_BASE), move |seen| {
            if let Some(challenge) =
                verification_challenge(seen, info_script.verify_token, info_script.verify_method)
            {
                return challenge;
            }
            answer(
                200,
                weaver_json::json!({
                    "Code": 1000,
                    "Modulus": MODULUS,
                    "ServerEphemeral": SERVER_EPHEMERAL,
                    "Version": info_script.version,
                    "Salt": SALT,
                    "SRPSession": "a1b2c3",
                    "Username": "someone",
                })
                .to_string(),
            )
        })
        .on(&format!("{}/auth/2fa", identity::API_BASE), move |seen| {
            assert_eq!(seen.header("x-pm-uid"), Some("uid-1"));
            assert_eq!(seen.header("authorization"), Some("Bearer partial-token"));
            if seen.json()["TwoFactorCode"] != "123456" {
                return answer(422, r#"{"Code":8002}"#);
            }
            answer(
                200,
                weaver_json::json!({
                    "Code": 1000,
                    "AccessToken": "full-token",
                    "Scopes": two_fa_script.scopes,
                })
                .to_string(),
            )
        })
        .on(&format!("{}/auth", identity::API_BASE), move |seen| {
            if let Some(challenge) =
                verification_challenge(seen, auth_script.verify_token, auth_script.verify_method)
            {
                return challenge;
            }
            let body = seen.json();
            assert_eq!(body["SRPSession"], "a1b2c3");
            assert_eq!(body["Username"], "someone@example.com");
            // The fixed secret gives the vector's ephemeral whatever the
            // password; only the right password gives its proof.
            assert_eq!(body["ClientEphemeral"], CLIENT_EPHEMERAL);
            if body["ClientProof"] != CLIENT_PROOF {
                return answer(
                    422,
                    r#"{"Code":8002,"Error":"Incorrect login credentials"}"#,
                );
            }
            let server_proof = if auth_script.forge_proof {
                // Right length, wrong bytes.
                let mut forged = STANDARD.decode(SERVER_PROOF).unwrap();
                forged[0] ^= 1;
                STANDARD.encode(forged)
            } else {
                SERVER_PROOF.to_owned()
            };
            let (two_factor, token, scopes) = match auth_script.factor {
                Factor::None => (0, "full-token", auth_script.scopes.clone()),
                Factor::Totp => (1, "partial-token", vec!["self", "twofactor"]),
                Factor::Fido2 => (2, "partial-token", vec!["self", "twofactor"]),
            };
            answer(
                200,
                weaver_json::json!({
                    "Code": 1000,
                    "UID": "uid-1",
                    "AccessToken": token,
                    "RefreshToken": "refresh-1",
                    "Scopes": scopes,
                    "ServerProof": server_proof,
                    "TwoFactor": two_factor,
                    "2FA": { "Enabled": two_factor },
                })
                .to_string(),
            )
        })
}

fn request(password: &str) -> SignInRequest {
    SignInRequest {
        username: "someone@example.com".into(),
        password: password.into(),
        totp: None,
        verification: None,
    }
}

fn session_of(outcome: SignInOutcome) -> Session {
    match outcome {
        SignInOutcome::Session(blob) => Session::from_blob(&blob).expect("a Proton session"),
        other => panic!("no session: {other:?}"),
    }
}

#[tokio::test]
async fn a_sign_in_proves_the_password_and_keeps_the_session() {
    let http = mock_proton(Script::default());
    let outcome = proton().sign_in(&http, request(PASSWORD)).await.unwrap();
    let session = session_of(outcome);
    assert_eq!(session.uid, "uid-1");
    assert_eq!(session.access_token, "full-token");
    assert_eq!(session.refresh_token.as_deref(), Some("refresh-1"));
    // Every API request announces the client the identity module names, at
    // the version the repository publishes.
    let expected = identity::headers("4.12.3");
    let api: Vec<Seen> = http
        .seen()
        .into_iter()
        .filter(|seen| seen.url.starts_with(identity::API_BASE))
        .collect();
    assert_eq!(api.len(), 2);
    for seen in &api {
        assert!(seen.post);
        for (name, value) in &expected {
            assert_eq!(seen.header(name), Some(value.as_str()), "{}", seen.url);
        }
        assert!(seen.limit <= AUTH_BODY_LIMIT);
    }
}

#[tokio::test]
async fn a_wrong_password_is_refused() {
    let http = mock_proton(Script::default());
    let refused = proton().sign_in(&http, request("wrong")).await;
    assert_eq!(refused, Err(VpnProviderRefusal::SignInRefused));
}

#[tokio::test]
async fn a_forged_server_proof_is_refused() {
    let http = mock_proton(Script {
        forge_proof: true,
        ..Script::default()
    });
    let refused = proton().sign_in(&http, request(PASSWORD)).await;
    assert_eq!(refused, Err(VpnProviderRefusal::ServerProofMismatch));
}

#[tokio::test]
async fn a_second_factor_is_asked_for_then_sent() {
    let http = mock_proton(Script {
        factor: Factor::Totp,
        ..Script::default()
    });
    let proton = proton();
    let first = proton.sign_in(&http, request(PASSWORD)).await.unwrap();
    assert_eq!(first, SignInOutcome::TotpRequired);
    let wrong = SignInRequest {
        totp: Some("654321".into()),
        ..request(PASSWORD)
    };
    assert_eq!(
        proton.sign_in(&http, wrong).await,
        Err(VpnProviderRefusal::TotpRefused)
    );
    let malformed = SignInRequest {
        totp: Some("12345".into()),
        ..request(PASSWORD)
    };
    assert_eq!(
        proton.sign_in(&http, malformed).await,
        Err(VpnProviderRefusal::TotpCodeInvalid)
    );
    let right = SignInRequest {
        totp: Some("123 456".into()),
        ..request(PASSWORD)
    };
    let session = session_of(proton.sign_in(&http, right).await.unwrap());
    assert_eq!(session.access_token, "full-token");
}

#[tokio::test]
async fn a_security_key_alone_is_refused() {
    let http = mock_proton(Script {
        factor: Factor::Fido2,
        ..Script::default()
    });
    let refused = proton().sign_in(&http, request(PASSWORD)).await;
    assert_eq!(refused, Err(VpnProviderRefusal::Fido2Unsupported));
}

#[tokio::test]
async fn a_session_without_the_vpn_scope_is_refused() {
    let http = mock_proton(Script {
        scopes: vec!["user"],
        ..Script::default()
    });
    let refused = proton().sign_in(&http, request(PASSWORD)).await;
    assert_eq!(refused, Err(VpnProviderRefusal::VpnScopeMissing));
}

// A verification is handed back with every check Proton offers, and the same
// sign-in with the answer to any of them carries the answer's headers, the
// check in Proton's own word, and goes through: one Weaver does not know as
// well as one it does.
#[tokio::test]
async fn a_verification_is_handed_back_and_continued() {
    for (at, word) in ["captcha", "email", "palm-reading"].into_iter().enumerate() {
        let http = mock_proton(Script {
            verify_token: Some("hv-token"),
            verify_method: word,
            ..Script::default()
        });
        let proton = proton();
        let first = proton.sign_in(&http, request(PASSWORD)).await.unwrap();
        let SignInOutcome::VerificationRequired {
            url,
            token,
            methods,
        } = first
        else {
            panic!("no verification: {first:?}");
        };
        assert_eq!(url, "https://verify.example.invalid/?token=x");
        assert_eq!(token, "hv-token");
        let offered: Vec<_> = methods
            .iter()
            .map(|method| (method.id.as_str(), method.kind))
            .collect();
        assert_eq!(
            offered,
            [
                ("captcha", VerificationKind::Captcha),
                ("email", VerificationKind::Email),
                ("palm-reading", VerificationKind::Other),
            ]
        );
        let answered = SignInRequest {
            verification: Some(crate::vpn_providers::VerificationAnswer {
                token,
                method: methods[at].id.clone(),
            }),
            ..request(PASSWORD)
        };
        session_of(proton.sign_in(&http, answered).await.unwrap());
    }
}

#[tokio::test]
async fn an_outdated_client_is_named() {
    let http = MockHttp::default()
        .on(identity::APT_INDEX_URL, |_| answer(500, ""))
        .on(identity::API_BASE, |seen| {
            // The repository failed: the fallback version is announced.
            assert_eq!(seen.header("x-pm-appversion"), Some("linux-vpn-gui@6.2.0"));
            answer(400, r#"{"Code":5003}"#)
        });
    let refused = proton().sign_in(&http, request(PASSWORD)).await;
    assert_eq!(refused, Err(VpnProviderRefusal::ClientOutdated));
}

#[tokio::test]
async fn missing_credentials_send_nothing() {
    let http = MockHttp::default();
    let refused = proton().sign_in(&http, request("")).await;
    assert_eq!(refused, Err(VpnProviderRefusal::CredentialsMissing));
    assert!(http.seen().is_empty());
}

// The sign-in requests, byte for byte.
#[test]
fn the_sign_in_requests_are_written_as_the_api_reads_them() {
    let text = |bytes: Vec<u8>| String::from_utf8(bytes).unwrap();
    assert_eq!(
        text(
            weaver_json::to_vec(&AuthInfoRequest {
                username: "a\"é@x"
            })
            .unwrap()
        ),
        r#"{"Username":"a\"é@x"}"#
    );
    assert_eq!(
        text(
            weaver_json::to_vec(&AuthRequest {
                client_ephemeral: "e+/=",
                client_proof: "p",
                srp_session: "s",
                username: "u",
            })
            .unwrap()
        ),
        r#"{"ClientEphemeral":"e+/=","ClientProof":"p","SRPSession":"s","Username":"u"}"#
    );
    assert_eq!(
        text(weaver_json::to_vec(&TwoFactorRequest { code: "012345" }).unwrap()),
        r#"{"TwoFactorCode":"012345"}"#
    );
}

fn session_blob() -> SessionBlob {
    Session {
        uid: "uid-1".into(),
        access_token: "full-token".into(),
        refresh_token: None,
    }
    .blob()
}

#[tokio::test]
async fn a_rejected_or_unreadable_session_means_signing_in_again() {
    let http = MockHttp::default()
        .on(identity::APT_INDEX_URL, |_| answer(200, APT_INDEX))
        .on(identity::API_BASE, |_| answer(401, r#"{"Code":10013}"#));
    let proton = ProtonVpn::default();
    assert_eq!(
        proton.fetch_servers(&http, Some(&session_blob())).await,
        Err(VpnProviderRefusal::SessionRejected)
    );
    let foreign = SessionBlob {
        format: SessionFormat::ProtonVpnV1,
        data: serde_json::json!({}),
    };
    assert_eq!(
        proton.fetch_servers(&http, Some(&foreign)).await,
        Err(VpnProviderRefusal::SessionRejected)
    );
    assert_eq!(
        proton.fetch_servers(&http, None).await,
        Err(VpnProviderRefusal::SessionRejected)
    );
}

const LOGICALS: &str = r#"{
  "Code": 1000,
  "LogicalServers": [
    {"Name": "CH#1", "ExitCountry": "CH", "Region": null, "City": "Zurich", "Features": 12, "Tier": 2,
     "Servers": [
       {"EntryIP": "185.159.157.1", "EntryIPv6": "2a07:b944::1", "Domain": "node-ch-01.protonvpn.net", "Status": 1, "X25519PublicKey": "KEY1"},
       {"EntryIP": "185.159.157.2", "Domain": "node-ch-02.protonvpn.net", "Status": 0, "X25519PublicKey": "KEY2"}
     ]},
    {"Name": "UK-FREE#3", "ExitCountry": "UK", "Region": "England", "City": "London", "Features": 0, "Tier": 0,
     "Servers": [
       {"EntryIP": "185.159.157.3", "Domain": "node-uk-03.protonvpn.net", "Status": 1, "X25519PublicKey": "KEY3"}
     ]},
    {"Name": "IS-CH#1", "ExitCountry": "CH", "City": "Zurich", "Features": 3, "Tier": 2,
     "Servers": [
       {"EntryIP": "185.159.157.1", "Domain": "node-ch-01.protonvpn.net", "Status": 1, "X25519PublicKey": "KEY1"},
       {"EntryIP": "185.159.157.9", "Domain": "node-is-09.protonvpn.net", "Status": 1, "X25519PublicKey": "KEY9"}
     ]}
  ]
}"#;

#[tokio::test]
async fn the_logical_list_becomes_rows() {
    let http = MockHttp::default()
        .on(identity::APT_INDEX_URL, |_| answer(200, APT_INDEX))
        .on(
            &format!("{}/vpn/v1/logicals?WithIpV6=1", identity::API_BASE),
            |seen| {
                assert_eq!(seen.header("x-pm-uid"), Some("uid-1"));
                assert_eq!(seen.header("authorization"), Some("Bearer full-token"));
                assert!(!seen.post);
                answer(200, LOGICALS)
            },
        );
    let servers = ProtonVpn::default()
        .fetch_servers(&http, Some(&session_blob()))
        .await
        .unwrap();
    // Status 0 is skipped and an entry address seen twice is kept once.
    assert_eq!(
        servers
            .iter()
            .map(ProviderServer::endpoint)
            .collect::<Vec<_>>(),
        vec!["185.159.157.1", "185.159.157.3", "185.159.157.9"]
    );
    let ch = &servers[0];
    assert_eq!(ch.name, "CH#1");
    assert_eq!(ch.hostname, "node-ch-01.protonvpn.net");
    assert_eq!(ch.entry_ipv6, Some("2a07:b944::1".parse().unwrap()));
    assert_eq!(
        (ch.country_code.as_str(), ch.country.as_str()),
        ("CH", "Switzerland")
    );
    assert_eq!(ch.city, "Zurich");
    assert_eq!(ch.public_key, "KEY1");
    // Features 12: peer-to-peer (port forwarding) and streaming.
    assert!(ch.port_forward && ch.stream && !ch.secure_core && !ch.tor && !ch.free);
    let uk = &servers[1];
    assert_eq!(
        (uk.country_code.as_str(), uk.country.as_str()),
        ("UK", "United Kingdom")
    );
    assert_eq!(uk.region, "England");
    assert!(uk.free && !uk.port_forward);
    // Features 3: secure core and Tor.
    let secure = &servers[2];
    assert!(secure.secure_core && secure.tor && !secure.port_forward);
}

// Version 3 hashes the password as version 4 does; versions before it
// are refused before anything is sent to /auth.
#[tokio::test]
async fn password_versions_before_3_are_refused() {
    let http = mock_proton(Script {
        version: 3,
        ..Script::default()
    });
    session_of(proton().sign_in(&http, request(PASSWORD)).await.unwrap());
    for version in 0..3 {
        let http = mock_proton(Script {
            version,
            ..Script::default()
        });
        let refused = proton().sign_in(&http, request(PASSWORD)).await;
        assert_eq!(refused, Err(VpnProviderRefusal::PasswordVersionUnsupported));
        assert!(
            http.seen().iter().all(|seen| !seen.url.ends_with("/auth")),
            "version {version} reached /auth"
        );
    }
}

// A modulus whose text no longer matches its signature is refused before
// the password is used.
#[tokio::test]
async fn a_tampered_modulus_is_refused() {
    let info = AuthInfo {
        code: SUCCESS,
        modulus: MODULUS.replacen("W2z5", "W23z", 1),
        server_ephemeral: SERVER_EPHEMERAL.into(),
        version: Some(4),
        salt: SALT.into(),
        srp_session: "a1b2c3".into(),
    };
    let refused = srp_proofs(PASSWORD.as_bytes(), &info, srp::ClientSecret::Random);
    assert!(matches!(refused, Err(VpnProviderRefusal::BadResponse)));
}
