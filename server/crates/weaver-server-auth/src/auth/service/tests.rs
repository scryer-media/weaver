// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

#[test]
fn key_format() {
    let key = generate_api_key();
    assert!(key.starts_with("wvr_"));
    assert_eq!(key.len(), 4 + 32);
}

#[test]
fn hash_deterministic() {
    let h1 = hash_api_key("wvr_abc123");
    let h2 = hash_api_key("wvr_abc123");
    assert_eq!(h1, h2);
}

#[test]
fn hash_different_keys() {
    let h1 = hash_api_key("wvr_abc123");
    let h2 = hash_api_key("wvr_def456");
    assert_ne!(h1, h2);
}

#[test]
fn roundtrip_create_verify() {
    let secret = [7u8; 32];
    let token = create_jwt("admin", &secret, 3600);
    let claims = verify_jwt(&token, &secret).unwrap();
    assert_eq!(claims.sub, "admin");
}

#[test]
fn wrong_secret_fails() {
    let secret1 = [1u8; 32];
    let secret2 = [2u8; 32];
    let token = create_jwt("admin", &secret1, 3600);
    assert!(matches!(
        verify_jwt(&token, &secret2),
        Err(JwtError::InvalidSignature)
    ));
}

#[test]
fn expired_token_fails() {
    let secret = [3u8; 32];
    let token = create_jwt("admin", &secret, 0);
    std::thread::sleep(std::time::Duration::from_millis(1100));
    assert!(matches!(
        verify_jwt(&token, &secret),
        Err(JwtError::Expired)
    ));
}

fn run_claims(exp: u64) -> ScriptRunClaims {
    ScriptRunClaims {
        run_id: "run-1".into(),
        instance_id: "instance-1".into(),
        job_id: Some(42),
        exp,
    }
}

#[test]
fn a_script_run_token_says_which_run_it_is_for() {
    let secret = [5u8; 32];
    let claims = run_claims(u64::MAX);
    let token = create_script_run_jwt(&claims, &secret);
    assert!(is_signed_token_shape(&token));
    assert_eq!(verify_script_run_jwt(&token, &secret).unwrap(), claims);

    let jobless = ScriptRunClaims {
        job_id: None,
        ..claims
    };
    let token = create_script_run_jwt(&jobless, &secret);
    assert_eq!(verify_script_run_jwt(&token, &secret).unwrap(), jobless);

    assert!(matches!(
        verify_script_run_jwt(&token, &[6u8; 32]),
        Err(JwtError::InvalidSignature)
    ));
    assert!(matches!(
        verify_script_run_jwt(&create_script_run_jwt(&run_claims(0), &secret), &secret),
        Err(JwtError::Expired)
    ));
}

#[test]
fn a_login_token_and_a_script_run_token_are_never_taken_for_each_other() {
    let secret = [8u8; 32];
    let login = create_jwt("admin", &secret, 3600);
    let run = create_script_run_jwt(&run_claims(u64::MAX), &secret);
    assert!(matches!(
        verify_script_run_jwt(&login, &secret),
        Err(JwtError::InvalidSignature)
    ));
    assert!(matches!(
        verify_jwt(&run, &secret),
        Err(JwtError::InvalidSignature)
    ));

    // As the server holds them: a login key and the script-run key derived
    // from one master key.
    let keys = crate::auth::signing::SigningKeys::derive(
        &weaver_server_db::persistence::encryption::EncryptionKey::generate(),
    )
    .unwrap();
    let login_key = keys.login_key("$argon2id$hash");
    let login = create_jwt("admin", &login_key, 3600);
    let run = create_script_run_jwt(&run_claims(u64::MAX), keys.script_run_key());
    assert!(verify_jwt(&login, &login_key).is_ok());
    assert!(verify_script_run_jwt(&run, keys.script_run_key()).is_ok());
    assert!(matches!(
        verify_script_run_jwt(&login, keys.script_run_key()),
        Err(JwtError::InvalidSignature)
    ));
    assert!(matches!(
        verify_jwt(&run, &login_key),
        Err(JwtError::InvalidSignature)
    ));
    assert!(matches!(
        verify_jwt(&run, keys.script_run_key()),
        Err(JwtError::InvalidSignature)
    ));
}

#[test]
fn only_a_token_this_server_could_have_signed_has_its_shape() {
    for other in [
        "",
        "wvr_0123456789abcdef0123456789abcdef",
        "a.b.c",
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9",
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.payload",
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9..signature",
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.payload.",
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.payload.signature.more",
    ] {
        assert!(!is_signed_token_shape(other), "{other}");
    }
    assert!(is_signed_token_shape(&create_jwt("admin", &[9u8; 32], 60)));
}

#[test]
fn a_script_run_token_shape_is_read_from_the_whole_payload() {
    let shaped = |payload: &[u8]| {
        is_script_run_token_shape(&format!(
            "{TOKEN_HEADER}.{}.c2ln",
            base64url_encode(payload)
        ))
    };
    let deep = |levels: usize| {
        format!(
            r#"{{"run_id":"r","instance_id":"i","x":{}{}}}"#,
            "[".repeat(levels),
            "]".repeat(levels)
        )
    };
    for accepted in [
        r#"{"run_id":"r","instance_id":"i"}"#,
        r#" { "instance_id" : null , "run_id" : "" } "#,
        r#"{"run_id":"r","instance_id":"i","x":{"a":1,"a":2}}"#,
        // The last of a repeated member counts.
        r#"{"run_id":1,"run_id":"r","instance_id":"i"}"#,
        r#"{"run\u005fid":"r","instance_id":"i"}"#,
        &deep(126),
    ] {
        assert!(shaped(accepted.as_bytes()), "{accepted}");
    }
    for refused in [
        "",
        "null",
        "[]",
        r#"{"run_id":"r"}"#,
        r#"{"instance_id":"i"}"#,
        r#"{"run_id":1,"instance_id":"i"}"#,
        r#"{"run_id":"r","run_id":1,"instance_id":"i"}"#,
        r#"{"run_id":"r","instance_id":"i"}x"#,
        r#"{"run_id":"r","instance_id":"i",}"#,
        r#"{"run_id":"r","instance_id":"i","x":"\ud800"}"#,
        r#"{"run_id":"r","instance_id":"i","x":1e999}"#,
        &deep(127),
    ] {
        assert!(!shaped(refused.as_bytes()), "{refused}");
    }
    assert!(!shaped(
        b"{\"run_id\":\"r\",\"instance_id\":\"i\",\"x\":\"\xff\"}"
    ));
}

#[test]
fn claims_that_do_not_fit_are_refused_without_showing_them() {
    let secret = [4u8; 32];
    let token = |payload: &str| {
        let input = format!("{TOKEN_HEADER}.{}", base64url_encode(payload.as_bytes()));
        let signature = base64url_encode(&sign_hs256(&secret, input.as_bytes()));
        format!("{input}.{signature}")
    };
    for payload in [
        r#"{"sub":"private-name","exp":"private-value"}"#,
        r#"{"sub":"private-name","sub":"private-value","exp":9999999999}"#,
        r#"{"sub":"private-name"}"#,
        "private-name",
    ] {
        let Err(JwtError::InvalidClaims(error)) = verify_jwt(&token(payload), &secret) else {
            panic!("{payload} was not refused for its claims");
        };
        assert!(!error.to_string().contains("private"), "{error}");
    }
}

#[test]
fn malformed_token_fails() {
    let secret = [4u8; 32];
    assert!(matches!(
        verify_jwt("not.a.valid.token", &secret),
        Err(JwtError::Malformed)
    ));
    assert!(matches!(
        verify_jwt("only-one-part", &secret),
        Err(JwtError::Malformed)
    ));
}

#[test]
fn setup_codes_are_two_hyphenated_groups_of_four() {
    for _ in 0..64 {
        let code = generate_setup_code();
        assert!(is_setup_code(&code), "{code}");
        assert_eq!(code.as_bytes()[SETUP_CODE_LENGTH / 2], b'-', "{code}");
        assert_eq!(normalize_setup_code(&code).len(), SETUP_CODE_LENGTH);
    }
    assert!(!is_setup_code("K7PM2XQR"));
    assert!(!is_setup_code("K7PM-2XQ"));
    assert!(!is_setup_code("K0PM-2XQR"));
    // The six-character shape an older Weaver printed is not a code.
    assert!(!is_setup_code("K7P-M2X"));
}

#[test]
fn setup_codes_compare_without_case_hyphen_or_spacing() {
    assert_eq!(normalize_setup_code(" k7pm-2xqr "), "K7PM2XQR");
    assert_eq!(normalize_setup_code("K7PM 2XQR"), "K7PM2XQR");
    assert_eq!(normalize_setup_code("K7PM2XQR"), "K7PM2XQR");
}

#[test]
fn setup_code_is_found_in_a_banner_row_or_a_json_message() {
    assert_eq!(
        find_setup_code(&format!("{SETUP_CODE_MARKER}K7PM-2XQR")),
        Some("K7PM-2XQR")
    );
    assert_eq!(
        find_setup_code(&format!("#   {SETUP_CODE_MARKER}K7PM-2XQR        #")),
        Some("K7PM-2XQR")
    );
    assert_eq!(
        find_setup_code(&format!(
            r#"{{"fields":{{"message":"{SETUP_CODE_MARKER}K7PM-2XQR. Enter it"}}}}"#
        )),
        Some("K7PM-2XQR")
    );
    assert_eq!(
        find_setup_code(&format!("{SETUP_CODE_MARKER}K7PM-2XQRS")),
        None
    );
    assert_eq!(
        find_setup_code(&format!("{SETUP_CODE_MARKER}K7PM2XQR")),
        None
    );
    assert_eq!(find_setup_code(&format!("{SETUP_CODE_MARKER}K7PM")), None);
    assert_eq!(
        find_setup_code(&format!("{SETUP_CODE_MARKER}K7P-M2X")),
        None
    );
    assert_eq!(find_setup_code("unrelated setup code"), None);
}
