// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::super::error::{ScriptStoreFault, StateError};
use super::*;

fn assert_words<F: Into<StateError>>(prefix: &str, rows: Vec<(F, &str)>) {
    for (fault, words) in rows {
        assert_eq!(fault.into().to_string(), format!("{prefix}{words}"));
    }
}

fn store<F: Into<StoreFault>>(rows: Vec<(F, &str)>) {
    assert_words(
        "database error: ",
        rows.into_iter()
            .map(|(fault, words)| (StateError::Database(fault.into()), words))
            .collect(),
    );
}

fn unread() -> serde_json::Error {
    serde_json::Error::io(std::io::Error::other("unread"))
}

fn misshapen() -> weaver_json::JsonError {
    serde::de::Error::custom("unread")
}

// These sentences are API error text, so they are pinned as released.
#[test]
fn every_conflict_says_what_it_said() {
    use ConflictFault as C;
    assert_words(
        "state conflict: ",
        vec![
            (C::NoKey, "encryption key required"),
            (
                C::NotSealed(SealedSecret::PrivateKey),
                "could not encrypt the SSL private key",
            ),
            (
                C::NotOpened(SealedSecret::ArchivePasswords),
                "could not decrypt archive passwords",
            ),
            (
                C::PasswordsPlain(SealedSecret::RuleArchivePasswords),
                "a tracker rule's archive passwords are not encrypted",
            ),
            (
                C::SecretPlain(SealedSecret::RulePrivateKey),
                "a tracker rule's SSL private key is not encrypted",
            ),
            (C::ArchivePasswords, "invalid archive passwords"),
            (
                C::TooManyArchivePasswords(7),
                "archive password list holds more than 7 entries",
            ),
            (
                C::ArchivePasswordsTooLarge,
                "archive password list is too large",
            ),
            (C::JobId, "invalid job id"),
            (
                C::ValidatedPasswordPlain,
                "validated archive password is not encrypted",
            ),
            (
                C::ValidatedPasswordNotOpened,
                "cannot decrypt validated archive password",
            ),
            (
                C::BackupKeyPlain,
                "persisted automatic backup key is not encrypted",
            ),
            (
                C::NoRedirectAddress,
                "an app needs an address to be answered at",
            ),
            (C::PasskeyTooLarge, "the passkey is too large"),
            (C::PasskeyUnwritable, "the passkey cannot be written"),
            (C::PasskeyUnreadable, "a stored passkey cannot be read"),
            (
                C::ScriptNotForFeeds,
                "only a feed script job can be attached to a feed",
            ),
            (
                C::ProviderSecret,
                "the sign-in provider's client secret cannot be decrypted",
            ),
            (
                C::ProviderCertificates,
                "the sign-in provider's certificates are too large",
            ),
            (
                C::OneTimeCodeSettings,
                "the stored one-time code settings are not known",
            ),
            (
                C::ScriptAttachedTwice,
                "a script job can be attached to a feed once",
            ),
            (C::ScriptNotFound, "script job not found"),
            (C::WriteRefused, "the write was refused"),
            (C::TrackerFile("stale".into()), "stale"),
            (
                C::ScriptsNotStopped {
                    job: 4,
                    error: Box::new(ConflictFault::JobId.into()),
                },
                "could not confirm scripts stopped for job 4 after seven attempts: \
                 state conflict: invalid job id",
            ),
        ],
    );
}

#[test]
fn a_store_with_no_room_says_what_it_said() {
    assert_eq!(
        StateError::OutOfSpace(NoRoom::Full).to_string(),
        "database error: database or disk is full"
    );
}

#[test]
fn the_faults_of_stored_rows_say_what_they_said() {
    use {
        AccessStoreFault as A, CategoryStoreFault as K, DuplicateStoreFault as D,
        HistoryStoreFault as H, JobStoreFault as J, PostingStoreFault as P,
        TrackerRuleStoreFault as T,
    };
    store(vec![
        (D::GroupGone, "semantic duplicate group disappeared"),
        (
            D::GroupGoneMaterializing,
            "semantic duplicate group disappeared during materialization",
        ),
        (
            D::GroupGonePromoting,
            "semantic duplicate group disappeared during promotion",
        ),
        (D::ClaimGone, "idempotency claim disappeared"),
        (
            D::NoSource,
            "SCORE duplicate admission requires durable source material",
        ),
        (D::Lifecycle, "invalid duplicate lifecycle"),
        (
            D::CandidateNzbMissing,
            "semantic candidate source NZB is missing",
        ),
        (D::CandidateState, "invalid semantic candidate state"),
        (D::PromotionState, "invalid promotion state"),
        (D::AdmissionAction, "invalid duplicate admission action"),
        (D::AdmissionReason, "invalid duplicate admission reason"),
        (D::FingerprintKind, "invalid duplicate fingerprint kind"),
        (D::FingerprintDigest, "invalid duplicate fingerprint digest"),
    ]);
    store(vec![
        (J::IdTooLarge, "job id is too large"),
        (J::IdRange, "job id is out of range"),
        (J::AdoptedFile(-2), "adopted file index -2 is out of range"),
        (
            J::ArchivePasswords(unread()),
            "invalid archive passwords: unread",
        ),
        (
            J::ArchivePasswordSource("x".into()),
            "unknown archive password source x",
        ),
        (
            J::NoKeyToSeal,
            "encryption key is required to store archive passwords",
        ),
        (
            J::NoKeyToOpen,
            "encryption key is required to restore archive passwords",
        ),
        (J::Md5Length(3), "invalid MD5 length: 3"),
        (
            J::SendShareId,
            "a send's share id is outside the supported range",
        ),
        (J::NzbMissing(9), "cannot admit missing active NZB 9"),
    ]);
    store(vec![
        (
            H::ShareId,
            "history share id is outside the supported range",
        ),
        (
            H::SharePort,
            "history share port is outside the supported range",
        ),
        (H::Protocol("x".into()), "unknown job protocol: x"),
        (
            H::OperationState("x".into()),
            "invalid async operation state `x`",
        ),
        (
            H::OperationTargetState("x".into()),
            "invalid async operation target state `x`",
        ),
        (
            H::OperationKind("x".into()),
            "invalid history operation kind `x`",
        ),
        (H::OperationNotInserted, "failed to insert async operation"),
        (H::RestartRowGone, "restart history row disappeared"),
    ]);
    store(vec![
        (A::OAuthScope, "unknown stored OAuth scope"),
        (A::NoGrantId, "a new OAuth grant returned no id"),
        (A::NoDeviceId, "a new paired device returned no id"),
        (A::SessionSignIn, "a browser session names no known sign-in"),
        (A::SessionEnded, "browser session is no longer active"),
    ]);
    store(vec![
        (
            K::ShareId,
            "category share id is outside the supported range",
        ),
        (
            K::ShareHalfNamed,
            "category share destination names only a share or only a folder",
        ),
        (
            K::Seeding(misshapen()),
            "category seeding policy is not valid: the JSON is not of the expected shape",
        ),
        (
            K::UploadCap("x".into()),
            "category upload cap x is not valid",
        ),
        (
            K::ContentLayout("x".into()),
            "category content layout x is not valid",
        ),
    ]);
    store(vec![
        (
            T::Prefer {
                column: PreferColumn::Downloading,
                stored: "x".into(),
            },
            "tracker rule prefer_downloading x is not known",
        ),
        (
            T::Prefer {
                column: PreferColumn::Seeding,
                stored: "x".into(),
            },
            "tracker rule prefer_seeding x is not known",
        ),
        (
            T::Seeding(misshapen()),
            "tracker rule seeding policy is not valid: the JSON is not of the expected shape",
        ),
        (
            T::Binding(misshapen()),
            "tracker rule binding is not valid: the JSON is not of the expected shape",
        ),
        (T::Id(-1), "tracker rule id -1 is not valid"),
        (T::ListedId, "invalid tracker rule id"),
        (T::IdsExhausted, "no tracker rule id is left"),
        (T::Client("x".into()), "tracker rule client x is not known"),
        (
            T::Encryption("x".into()),
            "tracker rule encryption x is not known",
        ),
        (
            T::UploadCap("x".into()),
            "tracker rule upload cap x is not valid",
        ),
        (
            T::ArchivePasswordsUnreadable,
            "a tracker rule's archive passwords are not valid",
        ),
        (
            T::ArchivePasswords("hold too many".into()),
            "a tracker rule's archive passwords hold too many",
        ),
    ]);
    store(vec![
        (
            P::NotValid {
                what: "state".into(),
                value: "x".into(),
            },
            "stored posting state is not valid: x",
        ),
        (
            P::List {
                what: "trackers",
                error: misshapen(),
            },
            "stored posting trackers is not valid: the JSON is not of the expected shape",
        ),
        (
            P::NoSavedKey,
            "tracker and web seed URLs are not stored without a saved encryption key: \
             configure a key store or set WEAVER_ENCRYPTION_KEY",
        ),
    ]);
}

#[test]
fn the_faults_of_the_stores_workers_say_what_they_said() {
    use WorkerFault as W;
    store(vec![
        (W::Stopped, "database runtime worker stopped"),
        (W::Panicked, "database runtime worker panicked"),
        (W::ReadStopped, "database read worker stopped"),
        (W::ReadPanicked, "database read worker panicked"),
        (W::WriterQueueClosed, "database writer queue closed"),
        (W::FlushFailed, "database writer flush failed"),
        (
            W::MigrationPanicked,
            "schema migration worker thread panicked",
        ),
        (W::KeyLockPoisoned, "encryption key lock poisoned"),
        (
            W::CheckpointCancelled,
            "checkpoint cancelled before durability acknowledgment",
        ),
        (
            W::CheckpointPanicked,
            "the checkpoint's write ended in a panic",
        ),
        (
            W::CheckpointReportsClosed,
            "checkpoint failure reporting closed",
        ),
        (
            W::CheckpointsUnresolved(UnresolvedCheckpoints(vec![
                (
                    weaver_server_base::jobs::ids::JobId(1),
                    std::sync::Arc::new(ConflictFault::JobId.into()),
                ),
                (
                    weaver_server_base::jobs::ids::JobId(2),
                    std::sync::Arc::new(StateError::OutOfSpace(NoRoom::Full)),
                ),
            ])),
            "unresolved graph checkpoint writes: job 1: state conflict: invalid job id; \
             job 2: database error: database or disk is full",
        ),
        (W::PipelineGone, "channel closed"),
    ]);
}

#[test]
fn the_faults_of_scripts_and_webhooks_say_what_they_said() {
    use ScriptStoreFault as S;
    assert_words(
        "database error: ",
        vec![
            (
                S::ParametersTooLarge,
                "script parameters exceed the 4096-entry or 1 MiB limit",
            ),
            (S::JobInactive, "script job is no longer active"),
            (S::NotDurable, "only queue events are durable"),
            (S::NoSequence, "script sequence is missing"),
            (S::OccurrenceRange, "a job end's occurrence is too large"),
            (S::JobMissing("a".into()), "script job 'a' does not exist"),
            (S::NotOnFeeds("a".into()), "'a' does not run on feeds"),
            (
                S::AttachedTwice("a".into()),
                "'a' is attached more than once",
            ),
            (
                S::SecretGone("a".into()),
                "the secret linked to input a is gone",
            ),
            (
                S::SecretSealed("a".into()),
                "a secret in input a does not open with this instance's key",
            ),
            (
                S::SecretUnusable("a".into()),
                "a secret in input a is too long or holds a control character",
            ),
            (S::NoKey, "encryption key is required to load secrets"),
            (
                S::NoDirectory,
                "post-processing scripts directory is not initialized",
            ),
            (S::FolderNotText, "a script folder is not UTF-8"),
            (
                S::SettingsGone,
                "post-processing settings disappeared during update",
            ),
            (
                S::OutputTooLarge,
                "script output exceeds its decode ceiling",
            ),
            (S::NoOutputState, "script output state is missing"),
            (S::DeliveryCause, "a recorded delivery has no known cause"),
            (S::DeliveryEvent, "a recorded delivery names no known event"),
            (
                S::DeliveryOutcome,
                "a recorded delivery has no known outcome",
            ),
            (S::RunFailed("it said".into()), "it said"),
        ],
    );
    assert_words(
        "database error: a stored webhook has no known ",
        vec![
            (WebhookColumn::Feed, "feed"),
            (WebhookColumn::Method, "method"),
            (WebhookColumn::Route, "route"),
            (WebhookColumn::ContentType, "content type"),
            (WebhookColumn::Id, "id"),
        ],
    );
}
