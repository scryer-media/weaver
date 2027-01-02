// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The sign-in service: who may sign in, the sign-ins under way, saving the
// provider, and its logout notices.

#[path = "../../weaver-server-oidc/tests/support/mod.rs"]
mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::SystemTime;

use support::*;
use weaver_json::{Value, json};
use weaver_server_core::Database;
use weaver_server_core::auth::oidc_reason::SignInReason;
use weaver_server_core::auth::oidc_sign_in::{
    CaChange, Clock, Completed, FLOW_TTL_SECS, FlowMode, LogoutRefusal, MAX_FLOWS, OidcSignIn,
    ProviderConnector, ProviderDraft, ProviderRefusal, ProviderStep, Started, failed_step,
};
use weaver_server_core::auth::repository::{AuthRepositoryQueries, BrowserSession};
use weaver_server_core::auth::{OidcProviderQueries, SignInMethod, SignInProof, hash_api_key};
use weaver_server_core::persistence::encryption::EncryptionKey;
use weaver_server_oidc::{OidcError, OidcHttp, OsRandom, Reason, Secret, TransportError};

const ORIGIN: &str = "https://weaver.example.test";

fn provider(subject: &str) -> SignInMethod {
    SignInMethod::Oidc {
        subject: subject.into(),
    }
}

// `subject`, let in by a provider that lets in the account `allowed`, whom the
// group `required` holds, or both.
fn signed_in(subject: &str, allowed: Option<&str>, required: Option<&str>) -> Completed {
    Completed::SignedIn {
        proof: SignInProof::Oidc {
            issuer: "https://idp.example.test/app/".into(),
            client_id: CLIENT_ID.into(),
            subject: subject.into(),
            allowed_subject: allowed.map(Into::into),
            required_group: required.map(Into::into),
            groups_claim: "groups".into(),
        },
    }
}

#[derive(Clone)]
struct Mocked(Arc<MockHttp>);

impl ProviderConnector for Mocked {
    fn connect(&self, _: Option<&str>) -> Result<Arc<dyn OidcHttp>, OidcError> {
        Ok(Arc::clone(&self.0) as Arc<dyn OidcHttp>)
    }
}

// Seconds past the fixed test time.
#[derive(Clone, Default)]
struct TestClock(Arc<AtomicI64>);

impl Clock for TestClock {
    fn now(&self) -> SystemTime {
        at(self.0.load(Ordering::SeqCst))
    }
}

struct Fixture {
    db: Database,
    idp: Idp,
    key: EcKey,
    clock: TestClock,
    service: OidcSignIn,
}

type Callback = Vec<(String, String)>;

impl Fixture {
    fn new() -> Self {
        let idp = Idp::start();
        let key = EcKey::new("k");
        idp.ready(&key);
        let clock = TestClock::default();
        Self {
            db: Database::open_in_memory().unwrap(),
            service: OidcSignIn::new(Mocked(Arc::clone(&idp.http)), clock.clone(), OsRandom),
            idp,
            key,
            clock,
        }
    }

    async fn saved(edit: impl FnOnce(&mut ProviderDraft)) -> Self {
        let fixture = Self::new();
        let mut draft = fixture.draft();
        edit(&mut draft);
        fixture.save(draft).await.unwrap();
        fixture
    }

    fn draft(&self) -> ProviderDraft {
        ProviderDraft {
            display_name: "Home".into(),
            issuer: self.idp.issuer.clone(),
            client_id: CLIENT_ID.into(),
            client_secret: Some(Secret::new(CLIENT_SECRET)),
            extra_scopes: String::new(),
            groups_claim: "groups".into(),
            required_group: None,
            allowed_subject: Some(SUBJECT.into()),
            ca_pem: CaChange::Keep,
            enabled: true,
            password_login_disabled: false,
        }
    }

    async fn save(&self, draft: ProviderDraft) -> Result<(), ProviderRefusal> {
        self.service
            .save(&self.db, draft, Some(SignInMethod::Password))
            .await
            .map(drop)
    }

    async fn start(&self, mode: FlowMode) -> Result<Started, SignInReason> {
        self.service
            .start(&self.db, mode, ORIGIN.into(), REDIRECT_URI, "/".into())
            .await
    }

    // The callback a provider sends for `started`, with an ID token holding
    // the usual claims after `edit`.
    fn answer(&self, started: &Started, edit: impl FnOnce(&mut Value)) -> Callback {
        let sent = query(started);
        let mut claims = shifted(
            self.idp.id_claims(&sent["nonce"]),
            self.clock.0.load(Ordering::SeqCst),
        );
        edit(&mut claims);
        self.idp.once(
            Method::Post,
            "/token",
            Reply::json(
                200,
                json!({
                    "access_token": "access-token-0001", "token_type": "Bearer",
                    "expires_in": 300, "id_token": self.key.sign(&claims),
                }),
            ),
        );
        vec![
            ("code".into(), "code-0001".into()),
            ("state".into(), sent["state"].clone()),
        ]
    }

    async fn sign_in(&self, edit: impl FnOnce(&mut Value)) -> Result<Completed, SignInReason> {
        self.run(FlowMode::SignIn, edit).await
    }

    async fn run(
        &self,
        mode: FlowMode,
        edit: impl FnOnce(&mut Value),
    ) -> Result<Completed, SignInReason> {
        let started = self.start(mode).await?;
        let callback = self.answer(&started, edit);
        let flow = self
            .service
            .take(Some(started.cookie.expose()), &callback)?;
        self.service.complete(&self.db, &flow, &callback).await
    }

    fn session(&self, label: &str, sign_in: SignInMethod) -> String {
        let token_hash = hex::encode(hash_api_key(label));
        let now = self.service.now();
        self.db
            .create_browser_session(&BrowserSession {
                token_hash: token_hash.clone(),
                csrf_verifier: token_hash.clone(),
                origin: ORIGIN.into(),
                client_ip: None,
                remembered: false,
                created_at: now,
                expires_at: now + 100_000,
                revoked_at: None,
                sign_in,
            })
            .unwrap();
        token_hash
    }

    fn live(&self, token_hash: &str) -> bool {
        self.db
            .get_active_browser_session(token_hash, self.service.now())
            .unwrap()
            .is_some()
    }

    async fn logout(&self, edit: impl FnOnce(&mut Value)) -> Result<(), LogoutRefusal> {
        let mut claims = self.idp.logout_claims();
        edit(&mut claims);
        let token = self.key.sign_with_header(
            &json!({"alg": "ES256", "kid": self.key.kid, "typ": "logout+jwt"}),
            &claims,
        );
        self.service.back_channel_logout(&self.db, &token).await
    }
}

fn query(started: &Started) -> HashMap<String, String> {
    url::Url::parse(&started.url)
        .unwrap()
        .query_pairs()
        .into_owned()
        .collect()
}

#[tokio::test]
async fn each_refusal_at_the_gate_has_its_code() {
    let in_group = |draft: &mut ProviderDraft| {
        draft.allowed_subject = None;
        draft.required_group = Some("weaver".into());
    };
    let both = |draft: &mut ProviderDraft| draft.required_group = Some("weaver".into());
    let only = |_: &mut ProviderDraft| {};
    type Edit<'a> = &'a dyn Fn(&mut ProviderDraft);
    let many: Vec<String> = (0..16_385).map(|n| format!("g{n}")).collect();
    let cases: [(Edit, Value, Value, Result<Completed, &str>); 11] = [
        (
            &only,
            json!(SUBJECT),
            Value::Null,
            Ok(signed_in(SUBJECT, Some(SUBJECT), None)),
        ),
        (
            &only,
            json!("other"),
            Value::Null,
            Err("SIGN_IN_ACCOUNT_NOT_ALLOWED"),
        ),
        (
            &in_group,
            json!("anyone"),
            json!(["a", "weaver"]),
            Ok(signed_in("anyone", None, Some("weaver"))),
        ),
        (
            &in_group,
            json!("anyone"),
            json!("weaver"),
            Ok(signed_in("anyone", None, Some("weaver"))),
        ),
        (
            &in_group,
            json!("anyone"),
            json!(["Weaver", "weaver "]),
            Err("SIGN_IN_GROUP_REQUIRED"),
        ),
        (
            &in_group,
            json!("anyone"),
            json!([]),
            Err("SIGN_IN_GROUP_REQUIRED"),
        ),
        (
            &in_group,
            json!("anyone"),
            json!({"weaver": true}),
            Err("SIGN_IN_GROUPS_MALFORMED"),
        ),
        (
            &in_group,
            json!("anyone"),
            json!(many),
            Err("SIGN_IN_GROUPS_TOO_MANY"),
        ),
        (
            &both,
            json!(SUBJECT),
            json!(["weaver"]),
            Ok(signed_in(SUBJECT, Some(SUBJECT), Some("weaver"))),
        ),
        (
            &both,
            json!(SUBJECT),
            json!(["other"]),
            Err("SIGN_IN_GROUP_REQUIRED"),
        ),
        (
            &both,
            json!("other"),
            json!(["weaver"]),
            Err("SIGN_IN_ACCOUNT_NOT_ALLOWED"),
        ),
    ];
    for (at, (draft, subject, groups, expected)) in cases.into_iter().enumerate() {
        let fixture = Fixture::saved(draft).await;
        let answer = fixture
            .sign_in(|claims| {
                claims.as_object_mut().unwrap().insert("sub", subject);
                if !groups.is_null() {
                    claims.as_object_mut().unwrap().insert("groups", groups);
                }
            })
            .await;
        assert_eq!(answer.map_err(SignInReason::code), expected, "case {at}");
    }

    // Neither the ID token nor UserInfo names any groups.
    let fixture = Fixture::saved(in_group).await;
    fixture.idp.on(
        Method::Get,
        "/userinfo",
        Reply::json(200, json!({"sub": SUBJECT})),
    );
    assert_eq!(
        fixture.sign_in(|_| {}).await,
        Err(SignInReason::GroupsMissing)
    );
}

#[tokio::test]
async fn a_sign_in_is_used_once_and_only_by_its_own_browser() {
    let fixture = Fixture::saved(|_| {}).await;
    let first = fixture.start(FlowMode::SignIn).await.unwrap();
    let second = fixture.start(FlowMode::SignIn).await.unwrap();
    let callback = fixture.answer(&first, |_| {});
    let take = |cookie: Option<&str>| fixture.service.take(cookie, &callback).map(drop);

    assert_eq!(take(None), Err(SignInReason::Expired));
    assert_eq!(take(Some("unknown")), Err(SignInReason::Expired));
    let mismatch = SignInReason::Protocol(Reason::StateMismatch);
    assert_eq!(take(Some(second.cookie.expose())), Err(mismatch));
    // None of those spent it.
    assert_eq!(take(Some(first.cookie.expose())), Ok(()));
    assert_eq!(
        take(Some(first.cookie.expose())),
        Err(SignInReason::Expired)
    );
}

#[tokio::test]
async fn a_sign_in_lasts_ten_minutes() {
    let fixture = Fixture::saved(|_| {}).await;
    for (passed, expected) in [
        (FLOW_TTL_SECS - 1, Ok(())),
        (FLOW_TTL_SECS, Err(SignInReason::Expired)),
    ] {
        fixture.clock.0.store(0, Ordering::SeqCst);
        let started = fixture.start(FlowMode::SignIn).await.unwrap();
        let callback = vec![("state".to_owned(), query(&started)["state"].clone())];
        fixture.clock.0.store(passed, Ordering::SeqCst);
        let taken = fixture
            .service
            .take(Some(started.cookie.expose()), &callback)
            .map(drop);
        assert_eq!(taken, expected);
    }
}

#[tokio::test]
async fn the_oldest_of_too_many_sign_ins_is_dropped() {
    let fixture = Fixture::saved(|_| {}).await;
    let mut started = Vec::new();
    for _ in 0..=MAX_FLOWS {
        started.push(fixture.start(FlowMode::SignIn).await.unwrap());
    }
    let taken: Vec<_> = started
        .iter()
        .map(|started| {
            let callback = vec![("state".to_owned(), query(started)["state"].clone())];
            fixture
                .service
                .take(Some(started.cookie.expose()), &callback)
                .is_ok()
        })
        .collect();
    assert!(!taken[0]);
    assert_eq!(taken.iter().filter(|taken| **taken).count(), MAX_FLOWS);
}

#[tokio::test]
async fn a_code_is_not_sent_to_a_provider_saved_meanwhile() {
    let fixture = Fixture::saved(|_| {}).await;
    let started = fixture.start(FlowMode::SignIn).await.unwrap();
    let callback = fixture.answer(&started, |_| {});
    let flow = fixture
        .service
        .take(Some(started.cookie.expose()), &callback)
        .unwrap();
    let mut other = fixture.draft();
    other.client_id = "another-client".into();
    fixture.save(other).await.unwrap();
    assert_eq!(
        fixture
            .service
            .complete(&fixture.db, &flow, &callback)
            .await,
        Err(SignInReason::ProviderChanged)
    );
    assert_eq!(fixture.idp.requests_to("/token"), 0);
}

#[tokio::test]
async fn linking_stores_the_account_and_nothing_else() {
    let fixture = Fixture::saved(|draft| {
        draft.enabled = false;
        draft.allowed_subject = None;
    })
    .await;
    assert_eq!(
        fixture.start(FlowMode::SignIn).await.map(drop),
        Err(SignInReason::NotAvailable)
    );
    let session = fixture.session("operator", SignInMethod::Password);
    let link = FlowMode::Link {
        session: session.clone(),
    };
    assert_eq!(
        fixture
            .run(link.clone(), |claims| {
                claims.as_object_mut().unwrap().insert("sub", json!("mine"));
            })
            .await,
        Ok(Completed::Linked)
    );
    let stored = fixture.db.oidc_provider().unwrap().unwrap();
    assert_eq!(stored.allowed_subject.as_deref(), Some("mine"));

    // The browser that asked was signed out before the provider answered.
    fixture
        .db
        .revoke_browser_session(&session, fixture.service.now())
        .unwrap();
    assert_eq!(
        fixture
            .run(link, |claims| {
                claims.as_object_mut().unwrap().insert("sub", json!("late"));
            })
            .await,
        Err(SignInReason::SessionEnded)
    );
    let stored = fixture.db.oidc_provider().unwrap().unwrap();
    assert_eq!(stored.allowed_subject.as_deref(), Some("mine"));
}

#[tokio::test]
async fn a_provider_is_saved_only_when_someone_may_sign_in_with_it() {
    let fixture = Fixture::new();
    let mut open = fixture.draft();
    open.allowed_subject = Some("  ".into());
    let refused = fixture.save(open.clone()).await.unwrap_err();
    assert!(
        matches!(refused, ProviderRefusal::GateRequired),
        "{refused:?}"
    );
    assert!(fixture.db.oidc_provider().unwrap().is_none());

    open.enabled = false;
    fixture.save(open).await.unwrap();
    assert!(fixture.db.oidc_provider().unwrap().is_some());
}

#[tokio::test]
async fn only_a_provider_session_may_turn_the_password_off() {
    let fixture = Fixture::saved(|_| {}).await;
    let mut only = fixture.draft();
    only.password_login_disabled = true;
    for by in [None, Some(SignInMethod::Password)] {
        let refused = fixture
            .service
            .save(&fixture.db, only.clone(), by)
            .await
            .unwrap_err();
        assert!(matches!(refused, ProviderRefusal::ProviderSessionRequired));
        assert!(fixture.db.oidc_sign_in_page().unwrap().password_login);
    }
    fixture
        .service
        .save(&fixture.db, only.clone(), Some(provider(SUBJECT)))
        .await
        .unwrap();
    assert!(!fixture.db.oidc_sign_in_page().unwrap().password_login);

    // Turning the provider off brings the password back.
    only.enabled = false;
    fixture.save(only).await.unwrap();
    assert!(fixture.db.oidc_sign_in_page().unwrap().password_login);
}

#[tokio::test]
async fn saving_keeps_what_the_draft_leaves_out() {
    let fixture = Fixture::saved(|draft| draft.ca_pem = CaChange::Set("pem".into())).await;
    let mut draft = fixture.draft();
    draft.client_secret = None;
    draft.display_name = " Office ".into();
    fixture.save(draft.clone()).await.unwrap();
    let stored = fixture.db.oidc_provider().unwrap().unwrap();
    assert!(stored.client_secret.matches(CLIENT_SECRET));
    assert_eq!(stored.ca_pem.as_deref(), Some("pem"));
    assert_eq!(stored.display_name, "Office");

    draft.ca_pem = CaChange::Clear;
    fixture.save(draft).await.unwrap();
    assert_eq!(fixture.db.oidc_provider().unwrap().unwrap().ca_pem, None);
}

#[tokio::test]
async fn a_provider_that_does_not_check_out_is_not_saved() {
    let idp_down = |error| move |idp: &Idp| idp.on(Method::Get, DISCOVERY, Reply::Fail(error));
    let other_issuer = |idp: &Idp| {
        let mut document = idp.discovery();
        document
            .as_object_mut()
            .unwrap()
            .insert("issuer", json!("https://other.example.test/"));
        idp.mount_discovery(document);
    };
    let no_keys = |idp: &Idp| {
        idp.mount_discovery(idp.discovery());
        idp.on(Method::Get, "/jwks", Reply::json(500, json!({})));
    };
    let not_a_document = |idp: &Idp| idp.on(Method::Get, DISCOVERY, Reply::json(404, json!({})));
    type Mount<'a> = &'a dyn Fn(&Idp);
    let cases: [(Mount, ProviderStep); 7] = [
        (
            &idp_down(TransportError::Unreachable),
            ProviderStep::Unreachable,
        ),
        (&idp_down(TransportError::Timeout), ProviderStep::Timeout),
        (&idp_down(TransportError::Tls), ProviderStep::Tls),
        (
            &idp_down(TransportError::AddressRefused),
            ProviderStep::AddressRefused,
        ),
        (&other_issuer, ProviderStep::IssuerMismatch),
        (&no_keys, ProviderStep::Keys),
        (&not_a_document, ProviderStep::Discovery),
    ];
    for (mount, expected) in cases {
        let fixture = Fixture::new();
        let idp = Idp::start();
        mount(&idp);
        let service = OidcSignIn::new(
            Mocked(Arc::clone(&idp.http)),
            TestClock::default(),
            OsRandom,
        );
        let step = |refusal: ProviderRefusal| match refusal {
            ProviderRefusal::Provider(error) => failed_step(&error),
            other => panic!("{other:?}"),
        };
        let tested = service.test(&fixture.db, fixture.draft()).await;
        assert_eq!(step(tested.unwrap_err()), expected);
        let saved = service.save(&fixture.db, fixture.draft(), None).await;
        // A failed fetch is not repeated at once, so only the first answer
        // names the step for every cause.
        assert!(matches!(saved.unwrap_err(), ProviderRefusal::Provider(_)));
        assert!(fixture.db.oidc_provider().unwrap().is_none());
    }

    let fixture = Fixture::new();
    let mut draft = fixture.draft();
    draft.issuer = "http://idp.example.test/".into();
    let refused = fixture.save(draft).await.unwrap_err();
    assert_eq!(refused.code().as_str(), "OIDC_ISSUER_INVALID");
}

#[tokio::test]
async fn a_provider_that_is_gone_can_still_be_turned_off() {
    let fixture = Fixture::saved(|_| {}).await;
    let gone = Idp::start();
    let service = OidcSignIn::new(Mocked(gone.http), TestClock::default(), OsRandom);
    let mut draft = fixture.draft();
    assert!(
        service
            .save(&fixture.db, draft.clone(), None)
            .await
            .is_err()
    );
    draft.enabled = false;
    service.save(&fixture.db, draft, None).await.unwrap();
    assert!(!fixture.db.oidc_provider().unwrap().unwrap().enabled);
}

#[tokio::test]
async fn an_unreachable_provider_fails_the_sign_in_with_its_reason() {
    let fixture = Fixture::saved(|_| {}).await;
    let idp = Idp::start();
    idp.on(
        Method::Get,
        DISCOVERY,
        Reply::Fail(TransportError::Unreachable),
    );
    let service = OidcSignIn::new(Mocked(idp.http), TestClock::default(), OsRandom);
    let refused = service
        .start(
            &fixture.db,
            FlowMode::SignIn,
            ORIGIN.into(),
            REDIRECT_URI,
            "/".into(),
        )
        .await
        .map(drop);
    assert_eq!(
        refused.map_err(SignInReason::code),
        Err("OAUTH_PROVIDER_UNREACHABLE")
    );
}

#[tokio::test]
async fn a_logout_notice_ends_the_provider_sessions_once() {
    let fixture = Fixture::saved(|_| {}).await;
    let password = fixture.session("password", SignInMethod::Password);
    let first = fixture.session("first", provider(SUBJECT));
    assert_eq!(fixture.logout(|_| {}).await, Ok(()));
    assert!(!fixture.live(&first));
    assert!(fixture.live(&password));

    // The same notice again touches nothing.
    let second = fixture.session("second", provider(SUBJECT));
    assert_eq!(
        fixture.logout(|_| {}).await,
        Err(LogoutRefusal::Invalid(Reason::LogoutTokenRepeated))
    );
    assert!(fixture.live(&second));
    assert_eq!(
        fixture
            .logout(|claims| {
                claims.as_object_mut().unwrap().insert("jti", json!("next"));
            })
            .await,
        Ok(())
    );
    assert!(!fixture.live(&second));
}

#[tokio::test]
async fn a_logout_notice_that_does_not_verify_ends_nothing() {
    let fixture = Fixture::saved(|_| {}).await;
    let session = fixture.session("kept", provider(SUBJECT));
    type Case = (fn(&mut Value), Reason);
    let cases: [Case; 4] = [
        (
            |claims| {
                claims.as_object_mut().unwrap().remove("sub");
            },
            Reason::LogoutTokenSessionOnly,
        ),
        (
            |claims| {
                claims
                    .as_object_mut()
                    .unwrap()
                    .insert("aud", json!("another-client"));
            },
            Reason::TokenAudienceMismatch,
        ),
        (
            |claims| {
                claims
                    .as_object_mut()
                    .unwrap()
                    .insert("iss", json!("https://other.example.test/"));
            },
            Reason::TokenIssuerMismatch,
        ),
        (
            |claims| {
                claims.as_object_mut().unwrap().insert("nonce", json!("n"));
            },
            Reason::LogoutTokenNoncePresent,
        ),
    ];
    for (edit, reason) in cases {
        assert_eq!(
            fixture.logout(edit).await,
            Err(LogoutRefusal::Invalid(reason))
        );
        assert!(fixture.live(&session));
    }
}

// A fixture that lets a whole group in, with two sessions of the account a
// notice names, one of another account and one opened with the password.
struct Household {
    fixture: Fixture,
    named: [String; 2],
    other: String,
    password: String,
}

impl Household {
    async fn on(db: Database) -> Self {
        let fixture = Fixture {
            db,
            ..Fixture::new()
        };
        let mut draft = fixture.draft();
        draft.allowed_subject = None;
        draft.required_group = Some("weaver".into());
        fixture.save(draft).await.unwrap();
        Self {
            named: ["phone", "laptop"].map(|label| fixture.session(label, provider(SUBJECT))),
            other: fixture.session("other", provider("someone-else")),
            password: fixture.session("password", SignInMethod::Password),
            fixture,
        }
    }

    // Whether the named account's sessions, the other account's and the
    // password one are live.
    fn live(&self) -> [bool; 4] {
        [&self.named[0], &self.named[1], &self.other, &self.password]
            .map(|session| self.fixture.live(session))
    }

    // Notices for an account nobody signed in as, then for the named one,
    // then for the other one.
    async fn check_notices(&self) {
        let notice = async |subject: &str| {
            self.fixture
                .logout(|claims| {
                    claims
                        .as_object_mut()
                        .unwrap()
                        .insert("sub", json!(subject));
                    claims
                        .as_object_mut()
                        .unwrap()
                        .insert("jti", json!(subject));
                })
                .await
        };
        assert_eq!(notice("nobody").await, Ok(()));
        assert_eq!(self.live(), [true; 4]);
        assert_eq!(notice(SUBJECT).await, Ok(()));
        assert_eq!(self.live(), [false, false, true, true]);
        assert_eq!(notice("someone-else").await, Ok(()));
        assert_eq!(self.live(), [false, false, false, true]);
    }
}

#[tokio::test]
async fn a_logout_notice_ends_only_the_sessions_of_the_account_it_names() {
    let household = Household::on(Database::open_in_memory().unwrap()).await;
    household.check_notices().await;
}

#[tokio::test]
async fn a_logout_notice_is_as_exact_after_a_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sessions.db");
    let key_at_rest = EncryptionKey::generate();
    let open = || {
        let mut db = Database::open(&path).unwrap();
        db.set_encryption_key(key_at_rest.clone());
        db
    };
    let before = Household::on(open()).await;
    let Household {
        fixture,
        named,
        other,
        password,
    } = before;
    let Fixture {
        db,
        idp,
        key,
        clock,
        service,
    } = fixture;
    drop((db, service));

    let after = Household {
        fixture: Fixture {
            db: open(),
            service: OidcSignIn::new(Mocked(Arc::clone(&idp.http)), clock.clone(), OsRandom),
            idp,
            key,
            clock,
        },
        named,
        other,
        password,
    };
    assert_eq!(after.live(), [true; 4]);
    after.check_notices().await;
}

#[tokio::test]
async fn removing_the_provider_cancels_sign_ins_and_ends_its_sessions() {
    let fixture = Fixture::saved(|_| {}).await;
    let started = fixture.start(FlowMode::SignIn).await.unwrap();
    let callback = fixture.answer(&started, |_| {});
    let password = fixture.session("password", SignInMethod::Password);
    let oidc = fixture.session("oidc", provider(SUBJECT));
    assert!(fixture.service.delete(&fixture.db).await.unwrap());
    assert_eq!(
        (fixture.live(&password), fixture.live(&oidc)),
        (true, false)
    );
    assert_eq!(
        fixture
            .service
            .take(Some(started.cookie.expose()), &callback)
            .map(drop),
        Err(SignInReason::Expired)
    );
    assert!(!fixture.service.delete(&fixture.db).await.unwrap());
}

#[test]
fn debug_output_carries_no_secret() {
    let fixture = Fixture::new();
    let shown = format!("{:?} {:?}", fixture.draft(), fixture.service);
    assert!(!shown.contains(CLIENT_SECRET), "{shown}");
}
