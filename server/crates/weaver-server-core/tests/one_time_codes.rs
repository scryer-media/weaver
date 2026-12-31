// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One-time codes: turning them on, what a sign-in needs then, what is kept,
// and what turns them off.

use std::sync::Arc;

use weaver_server_composition::operations::backup::logical::OperationsBackupLogicalInternalQueries;
use weaver_server_composition::operations::recovery::credentials::StoredCredentialQueries;
use weaver_server_core::Database;
use weaver_server_core::auth::one_time_codes::{RECOVERY_CODES, Secret};
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::auth::test_support::{CountingRandom, ManualClock, authenticator_code};
use weaver_server_core::auth::{CodeCheck, OneTimeCodeError, OneTimeCodeRefusal, OneTimeCodes};
use weaver_server_core::persistence::encryption::EncryptionKey;

// The first second of a time step.
const NOW: i64 = 1_800_000_000;
const STEP: i64 = 30;

struct Fixture {
    db: Database,
    clock: ManualClock,
    codes: OneTimeCodes,
}

impl Fixture {
    fn new() -> Self {
        let db = Database::open_in_memory().unwrap();
        db.set_auth_credentials("operator", "hash").unwrap();
        let clock = ManualClock::at(NOW);
        Self {
            db,
            codes: OneTimeCodes::new(Arc::new(clock.clone()), Arc::new(CountingRandom::default())),
            clock,
        }
    }

    // The base32 secret and the recovery codes, with the clock past the step
    // that confirmed.
    fn on() -> (Self, String, Vec<String>) {
        let fixture = Self::new();
        let secret = fixture.start();
        let recovery = fixture.confirm(&secret);
        fixture.clock.advance(STEP);
        (fixture, secret, recovery)
    }

    fn start(&self) -> String {
        let started = self.codes.start(&self.db).unwrap();
        started.secret.expose().to_string()
    }

    fn confirm(&self, secret: &str) -> Vec<String> {
        let code = authenticator_code(secret, self.clock.seconds());
        shown(self.codes.confirm(&self.db, &code).unwrap())
    }

    fn check(&self, code: &str) -> CodeCheck {
        self.codes.check_sign_in(&self.db, Some(code)).unwrap()
    }

    fn recovery_codes_left(&self) -> Option<u32> {
        self.codes
            .status(&self.db)
            .unwrap()
            .map(|on| on.recovery_codes_left)
    }
}

fn shown(codes: Vec<Secret>) -> Vec<String> {
    codes.iter().map(|code| code.expose().to_string()).collect()
}

fn refusal<T>(result: Result<T, OneTimeCodeError>) -> Option<OneTimeCodeRefusal> {
    match result {
        Err(OneTimeCodeError::Refused(refusal)) => Some(refusal),
        Ok(_) | Err(_) => None,
    }
}

#[test]
fn an_enrolment_counts_only_once_its_code_confirms_it() {
    let fixture = Fixture::new();
    let (db, codes) = (&fixture.db, &fixture.codes);
    assert_eq!(codes.check_sign_in(db, None).unwrap(), CodeCheck::NotNeeded);
    assert_eq!(
        refusal(codes.confirm(db, "123456")),
        Some(OneTimeCodeRefusal::NotStarted)
    );

    let started = codes.start(db).unwrap();
    let secret = started.secret.expose().to_string();
    let url = started.authenticator_url.expose();
    assert!(url.starts_with("otpauth://totp/Weaver:operator?"), "{url}");
    assert!(url.contains(&format!("secret={secret}")), "{url}");
    // It waits, so it changes nothing at sign-in.
    assert!(codes.status(db).unwrap().is_none());
    assert_eq!(codes.check_sign_in(db, None).unwrap(), CodeCheck::NotNeeded);

    let replaced = authenticator_code(&secret, NOW);
    let secret = fixture.start();
    for wrong in [replaced.as_str(), "", "12345", "not a code"] {
        assert_eq!(
            refusal(codes.confirm(db, wrong)),
            Some(OneTimeCodeRefusal::CodeInvalid),
            "{wrong}"
        );
    }
    assert!(codes.status(db).unwrap().is_none());

    assert_eq!(fixture.confirm(&secret).len(), RECOVERY_CODES);
    let on = codes.status(db).unwrap().unwrap();
    assert_eq!((on.since, on.recovery_codes_left), (NOW, 10));
    assert_eq!(codes.check_sign_in(db, None).unwrap(), CodeCheck::Missing);
    assert_eq!(fixture.check("  "), CodeCheck::Missing);
    assert_eq!(
        refusal(codes.start(db)),
        Some(OneTimeCodeRefusal::AlreadyOn)
    );
    assert_eq!(
        refusal(codes.confirm(db, &authenticator_code(&secret, NOW + STEP))),
        Some(OneTimeCodeRefusal::AlreadyOn)
    );
}

#[test]
fn one_time_codes_need_a_login() {
    let fixture = Fixture::new();
    fixture.db.clear_auth_credentials().unwrap();
    assert_eq!(
        refusal(fixture.codes.start(&fixture.db)),
        Some(OneTimeCodeRefusal::LoginNotSet)
    );
}

#[test]
fn a_code_is_accepted_once_and_no_earlier_one_after_it() {
    let fixture = Fixture::new();
    let secret = fixture.start();
    let confirming = authenticator_code(&secret, NOW);
    fixture.confirm(&secret);
    // The confirming code is used up too.
    assert_eq!(fixture.check(&confirming), CodeCheck::Refused);

    fixture.clock.advance(3 * STEP);
    let now = fixture.clock.seconds();
    let code = authenticator_code(&secret, now);
    let spaced = format!(" {} {} ", &code[..3], &code[3..]);
    assert_eq!(fixture.check(&spaced), CodeCheck::Accepted);
    assert_eq!(fixture.check(&code), CodeCheck::Refused);
    // The step before is within the drift but older than the one used.
    assert_eq!(
        fixture.check(&authenticator_code(&secret, now - STEP)),
        CodeCheck::Refused
    );
    // A new service reads the used step from the database.
    let restarted = OneTimeCodes::new(
        Arc::new(fixture.clock.clone()),
        Arc::new(CountingRandom::default()),
    );
    assert_eq!(
        restarted.check_sign_in(&fixture.db, Some(&code)).unwrap(),
        CodeCheck::Refused
    );
    fixture.clock.advance(STEP);
    assert_eq!(
        fixture.check(&authenticator_code(&secret, now + STEP)),
        CodeCheck::Accepted
    );
}

#[test]
fn a_code_may_be_one_time_step_early_or_late() {
    for (steps, accepted) in [
        (-2, CodeCheck::Refused),
        (-1, CodeCheck::Accepted),
        (0, CodeCheck::Accepted),
        (1, CodeCheck::Accepted),
        (2, CodeCheck::Refused),
    ] {
        let (fixture, secret, _) = Fixture::on();
        fixture.clock.advance(10 * STEP);
        let shown_at = fixture.clock.seconds() + steps * STEP;
        assert_eq!(
            fixture.check(&authenticator_code(&secret, shown_at)),
            accepted,
            "{steps}"
        );
    }
}

#[test]
fn a_recovery_code_stands_in_once() {
    let (fixture, secret, recovery) = Fixture::on();
    let plain = recovery[1].replace('-', "").to_lowercase();
    assert_eq!(fixture.check(&recovery[0]), CodeCheck::Accepted);
    assert_eq!(fixture.check(&recovery[0]), CodeCheck::Refused);
    assert_eq!(fixture.check(&plain), CodeCheck::Accepted);
    assert_eq!(fixture.recovery_codes_left(), Some(8));
    assert_eq!(fixture.check("AAAA-BBBB"), CodeCheck::Refused);
    // It leaves the authenticator's own code usable.
    assert_eq!(
        fixture.check(&authenticator_code(&secret, fixture.clock.seconds())),
        CodeCheck::Accepted
    );
}

#[test]
fn new_recovery_codes_replace_every_old_one() {
    let (fixture, _, old) = Fixture::on();
    assert_eq!(fixture.check(&old[0]), CodeCheck::Accepted);
    let new = shown(
        fixture
            .codes
            .regenerate_recovery_codes(&fixture.db)
            .unwrap(),
    );
    assert_eq!(new.len(), RECOVERY_CODES);
    assert_eq!(fixture.recovery_codes_left(), Some(10));
    assert_eq!(fixture.check(&old[1]), CodeCheck::Refused);
    assert_eq!(fixture.check(&new[0]), CodeCheck::Accepted);
}

#[test]
fn turning_off_deletes_the_secret_and_the_recovery_codes() {
    let (fixture, secret, recovery) = Fixture::on();
    let (db, codes) = (&fixture.db, &fixture.codes);
    assert!(codes.turn_off(db).unwrap());
    assert!(!codes.turn_off(db).unwrap());
    assert!(codes.status(db).unwrap().is_none());
    assert_eq!(codes.check_sign_in(db, None).unwrap(), CodeCheck::NotNeeded);
    assert_eq!(
        refusal(codes.regenerate_recovery_codes(db)),
        Some(OneTimeCodeRefusal::NotOn)
    );

    // Turned on again, neither the old secret nor an old recovery code helps.
    let again = fixture.start();
    assert_ne!(again, secret);
    fixture.confirm(&again);
    fixture.clock.advance(STEP);
    assert_eq!(fixture.check(&recovery[0]), CodeCheck::Refused);
    assert_eq!(
        fixture.check(&authenticator_code(&secret, fixture.clock.seconds())),
        CodeCheck::Refused
    );
}

#[test]
fn both_login_resets_turn_one_time_codes_off() {
    for reset in [
        (|db: &Database| db.clear_auth_credentials().unwrap()) as fn(&Database),
        |db| db.mark_initial_setup_pending().unwrap(),
    ] {
        let (fixture, _, recovery) = Fixture::on();
        reset(&fixture.db);
        assert!(fixture.codes.status(&fixture.db).unwrap().is_none());
        assert_eq!(fixture.check(&recovery[0]), CodeCheck::NotNeeded);
        assert!(!fixture.db.has_encrypted_credentials().unwrap());
    }
}

#[test]
fn changing_the_password_keeps_one_time_codes_on() {
    let (fixture, _, _) = Fixture::on();
    fixture
        .db
        .change_auth_credentials_and_revoke_sessions("operator", "other-hash", NOW)
        .unwrap();
    assert_eq!(
        fixture.codes.check_sign_in(&fixture.db, None).unwrap(),
        CodeCheck::Missing
    );
}

// A secret that does not open refuses the sign-in; it never lets one through.
#[test]
fn the_secret_opens_only_with_the_key_that_sealed_it() {
    let (mut fixture, secret, _) = Fixture::on();
    let key = fixture.db.encryption_key().unwrap().clone();
    assert!(fixture.db.has_encrypted_credentials().unwrap());
    fixture.db.validate_encrypted_credentials(&key).unwrap();
    let wrong = EncryptionKey::generate();
    assert!(fixture.db.validate_encrypted_credentials(&wrong).is_err());
    fixture.db.set_encryption_key(wrong);
    let code = authenticator_code(&secret, fixture.clock.seconds());
    assert!(matches!(
        fixture.codes.check_sign_in(&fixture.db, Some(&code)),
        Err(OneTimeCodeError::SecretUnreadable)
    ));
    assert_eq!(
        fixture.codes.check_sign_in(&fixture.db, None).unwrap(),
        CodeCheck::Missing
    );
}

#[test]
fn a_backup_carries_one_time_codes_without_a_readable_secret() {
    let (fixture, secret, recovery) = Fixture::on();
    let used = authenticator_code(&secret, fixture.clock.seconds());
    assert_eq!(fixture.check(&used), CodeCheck::Accepted);
    assert_eq!(fixture.check(&recovery[0]), CodeCheck::Accepted);
    let archive = fixture.db.export_logical_backup().unwrap();
    let tables = archive.staging.path().join("tables");
    for entry in std::fs::read_dir(&tables).unwrap() {
        let bytes = std::fs::read(entry.unwrap().path()).unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains(&secret));
        assert!(!text.contains(&recovery[1]));
        assert!(!text.contains(&recovery[1].replace('-', "")));
    }

    let mut target = Database::open_in_memory().unwrap();
    target.set_encryption_key(fixture.db.encryption_key().unwrap().clone());
    target
        .import_logical_backup(&tables, &archive.tables, archive.schema_version)
        .unwrap();
    let restored = Fixture {
        db: target,
        ..fixture
    };
    assert_eq!(restored.recovery_codes_left(), Some(9));
    assert_eq!(restored.check(&used), CodeCheck::Refused);
    assert_eq!(restored.check(&recovery[0]), CodeCheck::Refused);
    assert_eq!(restored.check(&recovery[1]), CodeCheck::Accepted);
}
