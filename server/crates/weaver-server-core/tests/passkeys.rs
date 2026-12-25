// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Passkeys: adding one, signing in with one, every answer that is refused,
// and what is kept.

use std::sync::Arc;

use weaver_json::Value;
use weaver_server_composition::operations::backup::logical::OperationsBackupLogicalInternalQueries;
use weaver_server_core::Database;
use weaver_server_core::auth::passkeys::{
    CEREMONY_TTL_SECS, MAX_NAME_CHARS, MAX_PASSKEYS, MAX_REGISTRATIONS, MAX_SIGN_INS, SignedIn,
};
use weaver_server_core::auth::repository::{AuthRepositoryQueries, BrowserSession};
use weaver_server_core::auth::test_support::{CountingRandom, ManualClock, SoftwareAuthenticator};
use weaver_server_core::auth::{
    PasskeyError, PasskeyRefusal, Passkeys, SignInMethod, StoredPasskey, hash_api_key,
};

const NOW: i64 = 1_800_000_000;
const ORIGIN: &str = "https://weaver.example.test";
const OTHER_HOST: &str = "https://other.example.test";

struct Fixture {
    db: Database,
    clock: ManualClock,
    passkeys: Passkeys,
}

struct Asked {
    ceremony: String,
    options: Value,
}

impl Fixture {
    fn new() -> Self {
        let db = Database::open_in_memory().unwrap();
        db.set_auth_credentials("operator", "hash").unwrap();
        let clock = ManualClock::at(NOW);
        Self {
            db,
            passkeys: Passkeys::new(Arc::new(clock.clone()), Arc::new(CountingRandom::default())),
            clock,
        }
    }

    fn ask_to_add(&self, origin: &str) -> Asked {
        let started = self.passkeys.start_registration(&self.db, origin).unwrap();
        Asked {
            ceremony: started.ceremony.expose().to_string(),
            options: weaver_json::to_value(&started.options).unwrap(),
        }
    }

    fn ask_to_sign_in(&self, origin: &str) -> Asked {
        let started = self.passkeys.start_sign_in(origin).unwrap();
        Asked {
            ceremony: started.ceremony.expose().to_string(),
            options: weaver_json::to_value(&started.options).unwrap(),
        }
    }

    fn add(
        &self,
        origin: &str,
        asked: &Asked,
        answer: Value,
    ) -> Result<StoredPasskey, PasskeyError> {
        self.passkeys.finish_registration(
            &self.db,
            origin,
            &asked.ceremony,
            &weaver_json::from_value(answer).unwrap(),
            "Laptop",
        )
    }

    fn sign_in(&self, asked: &Asked, answer: &Value) -> Result<SignedIn, PasskeyError> {
        self.sign_in_from(ORIGIN, asked, answer)
    }

    fn sign_in_from(
        &self,
        origin: &str,
        asked: &Asked,
        answer: &Value,
    ) -> Result<SignedIn, PasskeyError> {
        self.passkeys.finish_sign_in(
            &self.db,
            origin,
            &asked.ceremony,
            &weaver_json::from_value(answer.clone()).unwrap(),
        )
    }

    fn added(&self, origin: &str, credential_id: &[u8]) -> (SoftwareAuthenticator, StoredPasskey) {
        let mut authenticator = SoftwareAuthenticator::new(origin, credential_id);
        let asked = self.ask_to_add(origin);
        let answer = authenticator.register(&asked.options);
        let stored = self.add(origin, &asked, answer).unwrap();
        (authenticator, stored)
    }
}

// The API code of a refusal, `None` for anything else.
fn code<T>(result: Result<T, PasskeyError>) -> Option<&'static str> {
    match result {
        Err(PasskeyError::Refused(refusal)) => Some(refusal.code().as_str()),
        Ok(_) | Err(_) => None,
    }
}

#[test]
fn an_added_passkey_signs_in() {
    let fixture = Fixture::new();
    assert!(!fixture.passkeys.offered(&fixture.db, ORIGIN).unwrap());
    let asked = fixture.ask_to_add(ORIGIN);
    let options = &asked.options["publicKey"];
    assert_eq!(options["rp"]["id"], "weaver.example.test");
    assert_eq!(options["rp"]["name"], "Weaver");
    assert_eq!(options["user"]["name"], "operator");
    let selection = &options["authenticatorSelection"];
    assert_eq!(selection["residentKey"], "required");
    assert_eq!(selection["userVerification"], "required");

    let mut authenticator = SoftwareAuthenticator::new(ORIGIN, b"first");
    let answer = authenticator.register(&asked.options);
    let stored = fixture.add(ORIGIN, &asked, answer).unwrap();
    assert_eq!(stored.name, "Laptop");
    assert_eq!(stored.rp_id, "weaver.example.test");
    assert_eq!((stored.created_at, stored.last_used_at), (NOW, None));

    assert!(fixture.passkeys.offered(&fixture.db, ORIGIN).unwrap());
    // Another port of the host is the same host; another host is not.
    assert!(
        fixture
            .passkeys
            .offered(&fixture.db, "https://weaver.example.test:8443")
            .unwrap()
    );
    assert!(!fixture.passkeys.offered(&fixture.db, OTHER_HOST).unwrap());
    assert!(
        !fixture
            .passkeys
            .offered(&fixture.db, "http://192.0.2.7")
            .unwrap()
    );

    fixture.clock.advance(60);
    let asked = fixture.ask_to_sign_in(ORIGIN);
    // No account is named, and no passkey either.
    assert!(asked.options["publicKey"].get("allowCredentials").is_none());
    assert_eq!(asked.options["publicKey"]["userVerification"], "required");
    let answer = authenticator.sign_in(&asked.options);
    let signed_in = fixture.sign_in(&asked, &answer).unwrap();
    assert_eq!(signed_in.passkey_id, stored.id);
    let listed = fixture.passkeys.list(&fixture.db, 10, 0).unwrap();
    assert_eq!(listed[0].last_used_at, Some(NOW + 60));
}

#[test]
fn several_passkeys_share_one_account_and_are_not_added_twice() {
    let fixture = Fixture::new();
    let (first, _) = fixture.added(ORIGIN, b"first");
    let (mut second, _) = fixture.added(ORIGIN, b"second");
    assert_eq!(first.user_handle, second.user_handle);
    let (elsewhere, _) = fixture.added(OTHER_HOST, b"elsewhere");
    assert_ne!(first.user_handle, elsewhere.user_handle);

    let asked = fixture.ask_to_add(ORIGIN);
    let excluded = asked.options["publicKey"]["excludeCredentials"]
        .as_array()
        .unwrap()
        .len();
    assert_eq!(excluded, 2);
    let answer = second.register(&asked.options);
    assert_eq!(
        code(fixture.add(ORIGIN, &asked, answer)),
        Some("PASSKEY_ALREADY_ADDED")
    );
    assert_eq!(fixture.passkeys.count(&fixture.db).unwrap(), 3);
}

#[test]
fn an_answer_from_another_page_or_host_is_refused() {
    let fixture = Fixture::new();
    let (mut authenticator, _) = fixture.added(ORIGIN, b"first");

    let asked = fixture.ask_to_sign_in(ORIGIN);
    authenticator.origin = OTHER_HOST.into();
    let answer = authenticator.sign_in(&asked.options);
    assert_eq!(
        code(fixture.sign_in(&asked, &answer)),
        Some("PASSKEY_REFUSED")
    );

    authenticator.origin = ORIGIN.into();
    authenticator.rp_id = Some("other.example.test".into());
    let asked = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    assert_eq!(
        code(fixture.sign_in(&asked, &answer)),
        Some("PASSKEY_REFUSED")
    );

    // A passkey of this host does not sign in on another one, even when its
    // authenticator would answer there.
    let asked = fixture.ask_to_sign_in(OTHER_HOST);
    authenticator.origin = OTHER_HOST.into();
    let answer = authenticator.sign_in(&asked.options);
    assert_eq!(
        code(fixture.sign_in_from(OTHER_HOST, &asked, &answer)),
        Some("PASSKEY_REFUSED")
    );

    // The same holds when adding one.
    let mut other = SoftwareAuthenticator::new(OTHER_HOST, b"second");
    let asked = fixture.ask_to_add(ORIGIN);
    let answer = other.register(&asked.options);
    assert_eq!(
        code(fixture.add(ORIGIN, &asked, answer)),
        Some("PASSKEY_REFUSED")
    );
}

#[test]
fn an_answer_without_user_verification_or_with_another_account_is_refused() {
    let fixture = Fixture::new();
    let (mut authenticator, _) = fixture.added(ORIGIN, b"first");
    authenticator.user_verified = false;
    let asked = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    assert_eq!(
        code(fixture.sign_in(&asked, &answer)),
        Some("PASSKEY_REFUSED")
    );
    authenticator.user_verified = true;
    authenticator.user_handle = vec![9; 16];
    let asked = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    assert_eq!(
        code(fixture.sign_in(&asked, &answer)),
        Some("PASSKEY_REFUSED")
    );
}

#[test]
fn a_ceremony_ends_once_on_the_page_it_started_from() {
    let fixture = Fixture::new();
    let (mut authenticator, _) = fixture.added(ORIGIN, b"first");
    let expired = Some("PASSKEY_CEREMONY_EXPIRED");

    // Taken: the same answer again finds nothing to answer.
    let asked = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    fixture.sign_in(&asked, &answer).unwrap();
    assert_eq!(code(fixture.sign_in(&asked, &answer)), expired);

    // An answer to an earlier challenge does not fit a new one.
    let next = fixture.ask_to_sign_in(ORIGIN);
    assert_eq!(
        code(fixture.sign_in(&next, &answer)),
        Some("PASSKEY_REFUSED")
    );
    // The refused answer used that one up as well.
    let answer = authenticator.sign_in(&next.options);
    assert_eq!(code(fixture.sign_in(&next, &answer)), expired);

    // Finished from another page.
    let asked = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    assert_eq!(
        code(fixture.sign_in_from("https://weaver.example.test:8443", &asked, &answer)),
        expired
    );

    // A registration's ceremony signs nobody in.
    let asked = fixture.ask_to_add(ORIGIN);
    let sign_in = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&sign_in.options);
    assert_eq!(code(fixture.sign_in(&asked, &answer)), expired);

    // A restart drops what was under way.
    let restarted = Passkeys::new(
        Arc::new(fixture.clock.clone()),
        Arc::new(CountingRandom::default()),
    );
    let fixture = Fixture {
        passkeys: restarted,
        ..fixture
    };
    assert_eq!(code(fixture.sign_in(&sign_in, &answer)), expired);
}

#[test]
fn a_ceremony_waits_five_minutes() {
    let fixture = Fixture::new();
    let (mut authenticator, _) = fixture.added(ORIGIN, b"first");
    let asked = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    fixture.clock.advance(CEREMONY_TTL_SECS - 1);
    fixture.sign_in(&asked, &answer).unwrap();

    let asked = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    let add = fixture.ask_to_add(ORIGIN);
    let added = SoftwareAuthenticator::new(ORIGIN, b"second").register(&add.options);
    fixture.clock.advance(CEREMONY_TTL_SECS);
    let expired = Some("PASSKEY_CEREMONY_EXPIRED");
    assert_eq!(code(fixture.sign_in(&asked, &answer)), expired);
    assert_eq!(code(fixture.add(ORIGIN, &add, added)), expired);
}

#[test]
fn one_ceremony_too_many_drops_the_oldest_of_its_kind() {
    let fixture = Fixture::new();
    let (mut authenticator, _) = fixture.added(ORIGIN, b"first");
    let adding = fixture.ask_to_add(ORIGIN);
    let oldest = fixture.ask_to_sign_in(ORIGIN);
    let second = fixture.ask_to_sign_in(ORIGIN);
    for _ in 0..MAX_SIGN_INS - 1 {
        fixture.ask_to_sign_in(ORIGIN);
    }
    let answer = authenticator.sign_in(&oldest.options);
    assert_eq!(
        code(fixture.sign_in(&oldest, &answer)),
        Some("PASSKEY_CEREMONY_EXPIRED")
    );
    let answer = authenticator.sign_in(&second.options);
    fixture.sign_in(&second, &answer).unwrap();

    // Sign-ins started by anyone never drop the operator's registration.
    let mut other = SoftwareAuthenticator::new(ORIGIN, b"second");
    let answer = other.register(&adding.options);
    fixture.add(ORIGIN, &adding, answer).unwrap();

    let oldest = fixture.ask_to_add(ORIGIN);
    for _ in 0..MAX_REGISTRATIONS {
        fixture.ask_to_add(ORIGIN);
    }
    let answer = SoftwareAuthenticator::new(ORIGIN, b"third").register(&oldest.options);
    assert_eq!(
        code(fixture.add(ORIGIN, &oldest, answer)),
        Some("PASSKEY_CEREMONY_EXPIRED")
    );
}

#[test]
fn the_counter_is_kept_and_must_go_up() {
    let fixture = Fixture::new();
    let mut authenticator = SoftwareAuthenticator::new(ORIGIN, b"first");
    authenticator.counter = 5;
    let asked = fixture.ask_to_add(ORIGIN);
    let answer = authenticator.register(&asked.options);
    fixture.add(ORIGIN, &asked, answer).unwrap();

    authenticator.counter = 9;
    authenticator.backed_up = true;
    let asked = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    fixture.sign_in(&asked, &answer).unwrap();
    for (counter, refused) in [(9, true), (8, true), (10, false)] {
        authenticator.counter = counter;
        let asked = fixture.ask_to_sign_in(ORIGIN);
        let answer = authenticator.sign_in(&asked.options);
        assert_eq!(
            fixture.sign_in(&asked, &answer).is_err(),
            refused,
            "{counter}"
        );
    }
}

#[test]
fn a_removed_passkey_signs_nobody_in() {
    let fixture = Fixture::new();
    let (mut authenticator, stored) = fixture.added(ORIGIN, b"first");
    let session = BrowserSession {
        token_hash: hex::encode(hash_api_key("session")),
        csrf_verifier: hex::encode(hash_api_key("csrf")),
        origin: ORIGIN.into(),
        client_ip: None,
        remembered: false,
        created_at: NOW,
        expires_at: NOW + 1_000,
        revoked_at: None,
        sign_in: SignInMethod::Passkey,
    };
    fixture.db.create_browser_session(&session).unwrap();

    let asked = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    assert!(fixture.passkeys.remove(&fixture.db, stored.id).unwrap());
    assert_eq!(
        code(fixture.sign_in(&asked, &answer)),
        Some("PASSKEY_REFUSED")
    );
    assert!(!fixture.passkeys.offered(&fixture.db, ORIGIN).unwrap());
    assert!(!fixture.passkeys.remove(&fixture.db, stored.id).unwrap());
    // The session it signed in earlier goes on.
    assert_eq!(
        fixture
            .db
            .get_active_browser_session(&session.token_hash, NOW)
            .unwrap(),
        Some(session)
    );
}

#[test]
fn passkeys_are_renamed_and_listed_in_pages_newest_first() {
    let fixture = Fixture::new();
    let ids: Vec<i64> = [b"a", b"b", b"c"]
        .iter()
        .map(|id| fixture.added(ORIGIN, *id).1.id)
        .collect();
    let page = |limit, offset| -> Vec<i64> {
        fixture
            .passkeys
            .list(&fixture.db, limit, offset)
            .unwrap()
            .iter()
            .map(|passkey| passkey.id)
            .collect()
    };
    assert_eq!(page(2, 0), [ids[2], ids[1]]);
    assert_eq!(page(2, 2), [ids[0]]);

    let renamed = fixture
        .passkeys
        .rename(&fixture.db, ids[0], "  Phone ")
        .unwrap();
    assert_eq!(renamed.name, "Phone");
    assert_eq!(fixture.passkeys.list(&fixture.db, 1, 2).unwrap(), [renamed]);
    assert_eq!(
        code(fixture.passkeys.rename(&fixture.db, i64::MAX, "Phone")),
        Some("PASSKEY_NOT_FOUND")
    );
    for name in ["", "  ", "line\nbreak", &"x".repeat(MAX_NAME_CHARS + 1)] {
        assert_eq!(
            code(fixture.passkeys.rename(&fixture.db, ids[0], name)),
            Some("PASSKEY_NAME_INVALID")
        );
    }
}

#[test]
fn passkeys_are_refused_where_a_browser_has_none() {
    let fixture = Fixture::new();
    for origin in [
        "http://weaver.example.test",
        "https://192.0.2.7",
        "http://[::1]:9090",
    ] {
        let refused = Some(PasskeyRefusal::OriginUnsupported.code().as_str());
        assert_eq!(code(fixture.passkeys.start_sign_in(origin)), refused);
        assert_eq!(
            code(fixture.passkeys.start_registration(&fixture.db, origin)),
            refused
        );
    }
    let (mut authenticator, _) = fixture.added("http://localhost:9090", b"local");
    let asked = fixture.ask_to_sign_in("http://localhost:9090");
    let answer = authenticator.sign_in(&asked.options);
    fixture
        .sign_in_from("http://localhost:9090", &asked, &answer)
        .unwrap();
}

#[test]
fn there_is_a_most_passkeys() {
    let fixture = Fixture::new();
    let last = fixture.ask_to_add(ORIGIN);
    for index in 1..MAX_PASSKEYS {
        fixture.added(ORIGIN, &index.to_be_bytes());
    }
    let answer = SoftwareAuthenticator::new(ORIGIN, b"last").register(&last.options);
    let open = fixture.ask_to_add(ORIGIN);
    fixture.add(ORIGIN, &last, answer).unwrap();
    let answer = SoftwareAuthenticator::new(ORIGIN, b"more").register(&open.options);
    let limit = Some("PASSKEY_LIMIT_REACHED");
    assert_eq!(code(fixture.add(ORIGIN, &open, answer)), limit);
    assert_eq!(
        code(fixture.passkeys.start_registration(&fixture.db, ORIGIN)),
        limit
    );
}

#[test]
fn a_login_reset_leaves_passkeys() {
    let fixture = Fixture::new();
    let (mut authenticator, _) = fixture.added(ORIGIN, b"first");
    fixture.db.clear_auth_credentials().unwrap();
    fixture.db.mark_initial_setup_pending().unwrap();
    assert_eq!(
        code(fixture.passkeys.start_registration(&fixture.db, ORIGIN)),
        Some("PASSKEY_NOT_AVAILABLE")
    );
    fixture.db.set_auth_credentials("operator", "new").unwrap();
    let asked = fixture.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    fixture.sign_in(&asked, &answer).unwrap();
}

#[test]
fn a_backup_carries_passkeys() {
    let fixture = Fixture::new();
    let (mut authenticator, stored) = fixture.added(ORIGIN, b"first");
    let archive = fixture.db.export_logical_backup().unwrap();
    let mut target = Database::open_in_memory().unwrap();
    target.set_encryption_key(fixture.db.encryption_key().unwrap().clone());
    target
        .import_logical_backup(
            &archive.staging.path().join("tables"),
            &archive.tables,
            archive.schema_version,
        )
        .unwrap();
    let restored = Fixture {
        db: target,
        ..fixture
    };
    assert_eq!(
        restored.passkeys.list(&restored.db, 10, 0).unwrap(),
        [stored]
    );
    let asked = restored.ask_to_sign_in(ORIGIN);
    let answer = authenticator.sign_in(&asked.options);
    restored.sign_in(&asked, &answer).unwrap();
}
