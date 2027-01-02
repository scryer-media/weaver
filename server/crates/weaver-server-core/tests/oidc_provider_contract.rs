// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The stored sign-in provider: what is kept, how it is sealed, and what
// ends with it.

use weaver_server_composition::operations::backup::logical::OperationsBackupLogicalInternalQueries;
use weaver_server_composition::operations::recovery::credentials::StoredCredentialQueries;
use weaver_server_core::Database;
use weaver_server_core::auth::repository::{AuthRepositoryQueries, BrowserSession};
use weaver_server_core::auth::{
    OidcProviderQueries, SignInMethod, SignInProof, StoredOidcProvider, hash_api_key,
};
use weaver_server_core::persistence::encryption::EncryptionKey;
use weaver_server_oidc::Secret;

const SECRET: &str = "provider-secret-0123456789";

fn provider() -> StoredOidcProvider {
    StoredOidcProvider {
        display_name: "Home".into(),
        issuer: "https://idp.example.test/app/".into(),
        client_id: "weaver".into(),
        client_secret: Secret::new(SECRET),
        extra_scopes: "groups email".into(),
        groups_claim: "groups".into(),
        required_group: Some("weaver-users".into()),
        allowed_subject: None,
        ca_pem: None,
        enabled: true,
        password_login_disabled: true,
    }
}

fn session(label: &str, sign_in: SignInMethod) -> BrowserSession {
    BrowserSession {
        token_hash: hex::encode(hash_api_key(label)),
        csrf_verifier: hex::encode(hash_api_key(&format!("csrf-{label}"))),
        origin: "https://weaver.example.test".into(),
        client_ip: None,
        remembered: false,
        created_at: 1_000,
        expires_at: 2_000,
        revoked_at: None,
        sign_in,
    }
}

fn live(db: &Database, session: &BrowserSession) -> Option<BrowserSession> {
    db.get_active_browser_session(&session.token_hash, 1_500)
        .unwrap()
}

#[test]
fn a_saved_provider_reads_back_whole() {
    let db = Database::open_in_memory().unwrap();
    assert!(db.oidc_provider().unwrap().is_none());
    let page = db.oidc_sign_in_page().unwrap();
    assert_eq!((page.provider, page.password_login), (None, true));

    let saved = provider();
    db.save_oidc_provider(&saved).unwrap();
    let read = db.oidc_provider().unwrap().unwrap();
    assert!(read.client_secret.matches(SECRET));
    assert_eq!(format!("{read:?}"), format!("{saved:?}"));
    assert!(!format!("{read:?}").contains(SECRET));
    let page = db.oidc_sign_in_page().unwrap();
    assert_eq!(page.provider.as_deref(), Some("Home"));
    assert!(!page.password_login);

    // A provider that is off leaves the password as the way in.
    db.save_oidc_provider(&StoredOidcProvider {
        enabled: false,
        ..provider()
    })
    .unwrap();
    let page = db.oidc_sign_in_page().unwrap();
    assert_eq!((page.provider, page.password_login), (None, true));
}

#[test]
fn the_linked_subject_is_kept_only_for_the_provider_it_came_from() {
    let db = Database::open_in_memory().unwrap();
    let saved = provider();
    db.save_oidc_provider(&saved).unwrap();
    assert!(
        !db.set_oidc_allowed_subject("https://other.example.test", &saved.client_id, "sub-1")
            .unwrap()
    );
    assert!(
        !db.set_oidc_allowed_subject(&saved.issuer, "other-client", "sub-1")
            .unwrap()
    );
    assert_eq!(db.oidc_provider().unwrap().unwrap().allowed_subject, None);
    assert!(
        db.set_oidc_allowed_subject(&saved.issuer, &saved.client_id, "sub-1")
            .unwrap()
    );
    assert_eq!(
        db.oidc_provider()
            .unwrap()
            .unwrap()
            .allowed_subject
            .as_deref(),
        Some("sub-1")
    );
}

#[test]
fn removing_the_provider_ends_only_the_sessions_it_signed_in() {
    let db = Database::open_in_memory().unwrap();
    db.save_oidc_provider(&provider()).unwrap();
    let password = session("password", SignInMethod::Password);
    let oidc = session(
        "oidc",
        SignInMethod::Oidc {
            subject: "sub-1".into(),
        },
    );
    db.create_browser_session(&password).unwrap();
    db.create_browser_session(&oidc).unwrap();
    assert_eq!(live(&db, &oidc), Some(oidc.clone()));

    assert!(db.delete_oidc_provider(1_400).unwrap());
    assert!(db.oidc_provider().unwrap().is_none());
    assert_eq!(live(&db, &oidc), None);
    assert_eq!(live(&db, &password), Some(password));
    assert!(!db.delete_oidc_provider(1_400).unwrap());
}

// The word of a provider that is no longer the one saved, is off, or may let
// in others than when it was asked opens no session: nothing would end it with
// the others of that provider, or for the account no longer being allowed.
#[test]
fn a_session_opens_only_while_the_provider_that_vouched_for_it_is_saved() {
    let db = Database::open_in_memory().unwrap();
    let saved = provider();
    let proof = SignInProof::Oidc {
        issuer: saved.issuer.clone(),
        client_id: saved.client_id.clone(),
        subject: "sub-1".into(),
        allowed_subject: saved.allowed_subject.clone(),
        required_group: saved.required_group.clone(),
        groups_claim: saved.groups_claim.clone(),
    };
    let opens = |label: &str| {
        let session = session(label, proof.method());
        let opened = db.create_proven_browser_session(&session, &proof).unwrap();
        assert_eq!(live(&db, &session), opened.then_some(session));
        opened
    };
    assert!(!opens("before"));
    db.save_oidc_provider(&saved).unwrap();
    assert!(opens("saved"));
    for changed in [
        StoredOidcProvider {
            issuer: "https://other.example.test/".into(),
            ..saved.clone()
        },
        StoredOidcProvider {
            client_id: "other".into(),
            ..saved.clone()
        },
        StoredOidcProvider {
            enabled: false,
            ..saved.clone()
        },
        StoredOidcProvider {
            allowed_subject: Some("sub-2".into()),
            ..saved.clone()
        },
        StoredOidcProvider {
            required_group: Some("weaver-admins".into()),
            ..saved.clone()
        },
        StoredOidcProvider {
            required_group: None,
            allowed_subject: Some("sub-2".into()),
            ..saved.clone()
        },
        StoredOidcProvider {
            groups_claim: "roles".into(),
            ..saved.clone()
        },
    ] {
        db.save_oidc_provider(&changed).unwrap();
        assert!(!opens("changed"));
    }
    // What says nothing of who may sign in changes nothing of it.
    db.save_oidc_provider(&StoredOidcProvider {
        display_name: "Away".into(),
        ..saved.clone()
    })
    .unwrap();
    assert!(opens("renamed"));
    db.save_oidc_provider(&saved).unwrap();
    db.delete_oidc_provider(1_400).unwrap();
    assert!(!opens("removed"));
}

#[test]
fn ending_the_providers_sessions_leaves_password_ones() {
    let db = Database::open_in_memory().unwrap();
    db.save_oidc_provider(&provider()).unwrap();
    let password = session("password", SignInMethod::Password);
    let first = session(
        "first",
        SignInMethod::Oidc {
            subject: "sub-1".into(),
        },
    );
    let second = session(
        "second",
        SignInMethod::Oidc {
            subject: "sub-2".into(),
        },
    );
    for session in [&password, &first, &second] {
        db.create_browser_session(session).unwrap();
    }

    assert_eq!(db.revoke_oidc_sessions(1_400).unwrap(), 2);
    assert_eq!(live(&db, &first), None);
    assert_eq!(live(&db, &second), None);
    assert_eq!(live(&db, &password), Some(password));
    assert_eq!(db.revoke_oidc_sessions(1_400).unwrap(), 0);
    assert!(db.oidc_provider().unwrap().is_some());
}

#[test]
fn both_login_resets_bring_password_sign_in_back() {
    for reset in [
        (|db: &Database| db.clear_auth_credentials().unwrap()) as fn(&Database),
        |db| db.mark_initial_setup_pending().unwrap(),
    ] {
        let db = Database::open_in_memory().unwrap();
        db.save_oidc_provider(&provider()).unwrap();
        assert!(!db.oidc_sign_in_page().unwrap().password_login);
        reset(&db);
        let page = db.oidc_sign_in_page().unwrap();
        assert!(page.password_login);
        // The provider itself stays as it was.
        assert_eq!(page.provider.as_deref(), Some("Home"));
    }
}

#[test]
fn the_secret_opens_only_with_the_key_that_sealed_it() {
    let mut db = Database::open_in_memory().unwrap();
    let key = db.encryption_key().unwrap().clone();
    assert!(!db.has_encrypted_credentials().unwrap());
    db.save_oidc_provider(&provider()).unwrap();
    assert!(db.has_encrypted_credentials().unwrap());
    db.validate_encrypted_credentials(&key).unwrap();
    let wrong = EncryptionKey::generate();
    assert!(db.validate_encrypted_credentials(&wrong).is_err());
    db.set_encryption_key(wrong);
    assert!(db.oidc_provider().is_err());
    // The names and the sign-in page need no key.
    assert!(db.oidc_provider_names().unwrap().is_some());
    assert!(db.oidc_sign_in_page().unwrap().provider.is_some());
}

#[test]
fn a_backup_carries_the_provider_with_its_secret_sealed() {
    let source = Database::open_in_memory().unwrap();
    source.save_oidc_provider(&provider()).unwrap();
    let archive = source.export_logical_backup().unwrap();
    let tables = archive.staging.path().join("tables");
    let mut provider_rows = 0;
    for entry in std::fs::read_dir(&tables).unwrap() {
        let bytes = std::fs::read(entry.unwrap().path()).unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains(SECRET));
        provider_rows += usize::from(text.contains("https://idp.example.test/app/"));
    }
    assert_eq!(provider_rows, 1);

    let mut target = Database::open_in_memory().unwrap();
    target.set_encryption_key(source.encryption_key().unwrap().clone());
    target
        .import_logical_backup(&tables, &archive.tables, archive.schema_version)
        .unwrap();
    let restored = target.oidc_provider().unwrap().unwrap();
    assert!(restored.client_secret.matches(SECRET));
    assert_eq!(format!("{restored:?}"), format!("{:?}", provider()));
}
