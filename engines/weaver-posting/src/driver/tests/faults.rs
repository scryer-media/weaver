// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a server's faults and refusals do to a job: each fault backs the
// server off, a STAT that fails is asked again, a refusal sets the server
// aside for the quiet time, and a job that stops keeps the server's own
// reply. The clock moves only while every thread of the run waits on it.

use weaver_nntp::pool_fixtures::FixtureServer;

use super::*;

// The quiet time a server that refused the job is set aside for.
fn quiet() -> Duration {
    weaver_nntp::plan_timing::timing().login_refusal_cooldown
}

// The clock's time at each article the server read, noted where the run is
// driven, and the job's holds as they changed.
#[derive(Default)]
struct Watch {
    sends: Vec<Duration>,
    holds: HoldLog,
}

impl Watch {
    fn note(&mut self, harness: &Harness) {
        let articles = harness.server.lock().articles;
        let now = harness.clock.now();
        let seen = self.sends.len();
        self.sends
            .extend(std::iter::repeat_n(now, articles.saturating_sub(seen)));
        self.holds.note(&harness.progress);
    }
}

// A harness on a server that asks a login, with a client that gives the
// right one.
fn with_login(script: Script) -> Harness {
    let login = script.login.clone();
    let server = Server::start(script);
    let client = weaver_nntp::pool_fixtures::pool_client_of_logins(vec![(
        FixtureServer {
            port: server.port,
            stable_id: 1,
            max_connections: 1,
            download: RouteDialer::direct_for_tests(),
            post: None,
            posting_allowed: true,
        },
        login,
    )]);
    Harness::with(server, client)
}

fn login() -> Option<(String, String)> {
    Some(("user".to_owned(), "test-password-1".to_owned()))
}

// A 436 or a 503 after the article, or the connection dropped there, backs
// the server off before the article goes again: 1 s, doubling to a minute.
// Faults for longer than the unreachable bound show the job as unreachable,
// and the article, sent again and again, is not failed in seconds; once the
// fault clears it posts. A single fault costs one second.
#[test]
fn faults_after_the_article_pace_its_sends_until_they_clear() {
    for reply in ["436 try again later", "503 service unavailable", ""] {
        for faults in [1, 11] {
            let case = format!("{reply:?} x{faults}");
            let files = make_files(&[50_000]);
            let harness = Harness::new(
                Script {
                    article_replies: vec![reply; faults],
                    ..Script::default()
                },
                1,
            );
            let job = job(&files, 1);
            let lanes = PoolLanes::new(&harness.client, ServerId(0));
            let mut watch = Watch::default();
            let posted = harness
                .drive_on(&job, &lanes, || watch.note(&harness))
                .unwrap_or_else(|error| panic!("{case}: {error:?}"));

            assert_eq!(watch.sends, dials_after_faults(faults as u32 + 1), "{case}");
            let backing_off = watch.holds.seen(PostHoldCode::ServerBackingOff);
            assert!(backing_off.is_some(), "{case}: {:?}", watch.holds.0);
            let unreachable = watch.holds.seen(PostHoldCode::ServerUnreachable);
            if faults > 1 {
                assert!(unreachable > backing_off, "{case}: {:?}", watch.holds.0);
            } else {
                assert_eq!(unreachable, None, "{case}");
            }
            let state = harness.server.lock();
            let stored: Vec<String> = state
                .articles()
                .into_iter()
                .filter(|article| article.4)
                .map(|article| article.2)
                .collect();
            assert_eq!(stored.len(), 1, "{case}");
            assert_eq!(nzb_ids(&posted)[0][0], stored[0], "{case}");
        }
    }
}

// A STAT answered 412, 480 or 503 is no miss: the check goes again after
// the server's backoff, the job held meanwhile, and once the fault clears
// every article is found. A 500 says the server has no STAT: HEAD answers
// in its place, with no backoff. None is posted twice, and the job never
// fails.
#[test]
fn stat_errors_are_asked_again_and_never_fail_the_job() {
    for (reply, backs_off) in [
        ("412 no newsgroup selected", true),
        ("480 authentication required", true),
        ("503 program fault", true),
        ("500 command not recognized", false),
    ] {
        let files = make_files(&[25 * 65_536]);
        let harness = Harness::new(
            Script {
                stat_replies: vec![reply; 6],
                ..Script::default()
            },
            1,
        );
        let job = job(&files, 1);
        let lanes = PoolLanes::new(&harness.client, ServerId(0));
        let mut holds = HoldLog::default();
        let posted = harness
            .drive_on(&job, &lanes, || holds.note(&harness.progress))
            .unwrap_or_else(|error| panic!("{reply}: {error:?}"));

        assert_eq!(
            holds.seen(PostHoldCode::ServerBackingOff).is_some(),
            backs_off,
            "{reply}: {:?}",
            holds.0
        );
        let state = harness.server.lock();
        if backs_off {
            assert!(state.script.stat_replies.is_empty(), "{reply}");
        }
        assert_eq!(state.offers(), 25, "{reply}: each posted once");
        assert_eq!(state.articles().len(), 25, "{reply}");
        assert!(state.articles().iter().all(|article| article.4), "{reply}");
        if reply.starts_with("412") {
            assert!(state.groups > 0, "{reply}: the group is selected");
        }
        assert_eq!(nzb_ids(&posted)[0].len(), 25, "{reply}");
        assert_eq!(harness.progress.reposts.load(Ordering::SeqCst), 0);
        assert_eq!(harness.progress.parts_delivered.load(Ordering::SeqCst), 25);
    }
}

// A greeting of 502, once, on a posting dial is a failed dial, not a
// refusal: the server backs off a second, the job is never held as
// refused, the pool starts no login wait, and each article posts once.
#[test]
fn a_502_greeting_once_backs_off_a_second_then_posts() {
    let files = make_files(&[3 * 65_536]);
    let harness = Harness::new(
        Script {
            greetings: vec!["502 access denied"],
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let mut holds = HoldLog::default();
    harness
        .drive_on(&job, &lanes, || holds.note(&harness.progress))
        .expect("the job is delivered");

    assert_eq!(harness.clock.now(), redial_delay(1));
    assert_eq!(holds.0, vec![PostHoldCode::ServerBackingOff]);
    assert!(harness.client.pool().login_refusal_waits().is_empty());
    let state = harness.server.lock();
    assert!(state.script.greetings.is_empty());
    assert_eq!(state.offers(), 3);
    assert_eq!(state.articles().len(), 3);
}

// A greeting of 502 on every posting dial for a while paces the dials 1 s,
// doubling to a minute, shows the job backing off, then unreachable, and
// never refused or held; once the server greets again the job posts. The
// pool waits out no refused login, so a lane asked after it dials at once.
#[test]
fn a_sticky_502_greeting_paces_dials_and_leaves_no_login_wait() {
    let refused = 12;
    let files = make_files(&[2 * 65_536]);
    let harness = Harness::new(
        Script {
            greetings: vec!["502 access denied"; refused],
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let mut holds = HoldLog::default();
    let mut dials: Vec<Duration> = Vec::new();
    harness
        .drive_on(&job, &lanes, || {
            holds.note(&harness.progress);
            let connections = harness.server.lock().connections;
            let now = harness.clock.now();
            dials.extend(std::iter::repeat_n(
                now,
                connections.saturating_sub(dials.len()),
            ));
        })
        .expect("the job is delivered");

    assert_eq!(dials, dials_after_faults(refused as u32 + 1));
    let backing_off = holds.seen(PostHoldCode::ServerBackingOff);
    let unreachable = holds.seen(PostHoldCode::ServerUnreachable);
    assert!(backing_off.is_some(), "{:?}", holds.0);
    assert!(unreachable > backing_off, "{:?}", holds.0);
    assert_eq!(
        holds.seen(PostHoldCode::ServerRefused),
        None,
        "{:?}",
        holds.0
    );
    assert!(harness.client.pool().login_refusal_waits().is_empty());
    assert_eq!(harness.server.lock().articles().len(), 2);

    // A lane asked now, as a later job's would be, is dialled at once.
    let stop = StopSignal::new();
    let connections = harness.server.lock().connections;
    let lane = lanes.acquire(&stop).expect("a lane at once");
    lanes.give_back(lane);
    assert_eq!(harness.server.lock().connections, connections + 1);
}

// A 502 to AUTHINFO USER on a posting dial is a refused login, as before:
// the server is set aside for the quiet time, the job held as refused, and
// it posts once that has passed.
#[test]
fn a_502_to_authinfo_user_on_a_posting_dial_is_still_a_refusal() {
    let files = make_files(&[2 * 65_536]);
    let harness = with_login(Script {
        login: login(),
        user_replies: vec!["502 access denied"],
        ..Script::default()
    });
    let job = job(&files, 1);
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let mut holds = HoldLog::default();
    harness
        .drive_on(&job, &lanes, || {
            holds.note(&harness.progress);
            // The pool's own wait after the refusal runs on real time.
            harness.client.lapse_login_refusal_for_test(ServerId(0));
        })
        .expect("the job is delivered");

    assert_eq!(harness.clock.now(), quiet());
    assert_eq!(holds.0, vec![PostHoldCode::ServerRefused]);
    let state = harness.server.lock();
    assert_eq!(state.logins, vec![false, true]);
    assert_eq!(state.articles().len(), 2);
}

// A login refused once (481) waits the quiet time, held as refused, then
// logs in and posts each article once. While the pool still waits out the
// refusal once the quiet time has passed, the job shows the refusal, not a
// busy server.
#[test]
fn a_refused_login_once_waits_the_quiet_time_then_posts() {
    for pool_waits_longer in [false, true] {
        let files = make_files(&[3 * 65_536]);
        let harness = with_login(Script {
            login: login(),
            login_refusals: 1,
            ..Script::default()
        });
        let job = job(&files, 1);
        let lanes = PoolLanes::new(&harness.client, ServerId(0));
        let mut holds = HoldLog::default();
        harness
            .drive_on(&job, &lanes, || {
                holds.note(&harness.progress);
                let now = harness.clock.now();
                if !pool_waits_longer || now > quiet() {
                    harness.client.lapse_login_refusal_for_test(ServerId(0));
                }
            })
            .unwrap_or_else(|error| panic!("{pool_waits_longer}: {error:?}"));

        if pool_waits_longer {
            assert!(harness.clock.now() > quiet());
        } else {
            assert_eq!(harness.clock.now(), quiet());
        }
        assert_eq!(
            holds.0,
            vec![PostHoldCode::ServerRefused],
            "{pool_waits_longer}"
        );
        let state = harness.server.lock();
        assert_eq!(state.logins, vec![false, true]);
        assert_eq!(state.offers(), 3);
        assert_eq!(state.articles().len(), 3);
    }
}

// What a job that stops keeps of the last try: the server's own reply, the
// stage it came at and the reason, for a login refused twice, a POST
// refused twice, and an article the server answered with an
// error, or never answered, until its sends ran out.
#[test]
fn a_stopped_job_keeps_the_servers_reply_and_stage() {
    struct Case {
        script: Script,
        reason: &'static str,
        stage: PostStage,
        reply: Option<(u16, &'static str)>,
        // How the error's text ends.
        text: &'static str,
    }
    let overlong: &'static str = format!("441 {}", "x".repeat(16 * 1024)).leak();
    let cases = [
        Case {
            script: Script {
                login: login(),
                login_refusals: 2,
                ..Script::default()
            },
            reason: "SERVER_REFUSED",
            stage: PostStage::Login,
            reply: Some((481, "authentication failed")),
            text: "every server refused the job (the account or its login): authentication failed (481)",
        },
        Case {
            script: Script {
                refuse_offers: true,
                ..Script::default()
            },
            reason: "NOT_PERMITTED",
            stage: PostStage::AtPost,
            reply: Some((440, "posting not permitted")),
            text: "every server refused the job (posting not permitted): 440 posting not permitted",
        },
        Case {
            script: Script {
                article_replies: vec!["503 service unavailable"; 40],
                ..Script::default()
            },
            reason: "SERVER_ERRORS_EXHAUSTED",
            stage: PostStage::AwaitingReply,
            reply: Some((503, "service unavailable")),
            text: "was not delivered: the server answered with too many errors, last: 503 service unavailable",
        },
        Case {
            script: Script {
                article_replies: vec!["400 service discontinued"; 40],
                ..Script::default()
            },
            reason: "SERVER_ERRORS_EXHAUSTED",
            stage: PostStage::AwaitingReply,
            reply: Some((400, "service discontinued")),
            text: "was not delivered: the server answered with too many errors, last: 400 service discontinued",
        },
        Case {
            script: Script {
                article_replies: vec!["436 transfer not possible"; 40],
                ..Script::default()
            },
            reason: "SERVER_ERRORS_EXHAUSTED",
            stage: PostStage::AwaitingReply,
            reply: Some((436, "transfer not possible")),
            text: "was not delivered: the server answered with too many errors, last: 436 transfer not possible",
        },
        Case {
            script: Script {
                article_replies: vec!["500 internal fault"; 40],
                ..Script::default()
            },
            reason: "SERVER_ERRORS_EXHAUSTED",
            stage: PostStage::AwaitingReply,
            reply: Some((500, "internal fault")),
            text: "was not delivered: the server answered with too many errors, last: 500 internal fault",
        },
        Case {
            script: Script {
                article_replies: vec!["299 not a reply"; 40],
                ..Script::default()
            },
            reason: "SERVER_ERRORS_EXHAUSTED",
            stage: PostStage::AwaitingReply,
            reply: Some((299, "not a reply")),
            text: "was not delivered: the server answered with too many errors, last: 299 not a reply",
        },
        // An answer that cannot be read is the server's error, not a lost
        // connection: it has no code to report.
        Case {
            script: Script {
                article_replies: vec!["2X0 article posted"; 40],
                ..Script::default()
            },
            reason: "SERVER_ERRORS_EXHAUSTED",
            stage: PostStage::AwaitingReply,
            reply: None,
            text: "was not delivered: the server answered with too many errors, last: malformed response: invalid status code: \"2X0\"",
        },
        Case {
            script: Script {
                article_replies: vec![overlong; 40],
                ..Script::default()
            },
            reason: "SERVER_ERRORS_EXHAUSTED",
            stage: PostStage::AwaitingReply,
            reply: None,
            text: "was not delivered: the server answered with too many errors, last: malformed response: response line too long",
        },
        Case {
            script: Script {
                article_replies: vec![""; 40],
                ..Script::default()
            },
            reason: "LOST_SENDS_EXHAUSTED",
            stage: PostStage::AwaitingReply,
            reply: None,
            text: "was not delivered: its connection was lost too many times, last: the reply to the post was lost",
        },
    ];
    for case in cases {
        let files = make_files(&[50_000]);
        let harness = if case.script.login.is_some() {
            with_login(case.script)
        } else {
            Harness::new(case.script, 1)
        };
        let job = job(&files, 1);
        let lanes = PoolLanes::new(&harness.client, ServerId(0));
        let error = harness
            .drive_on(&job, &lanes, || {
                harness.client.lapse_login_refusal_for_test(ServerId(0));
            })
            .expect_err(case.reason);
        assert_eq!(error.reason().code(), case.reason, "{error:?}");
        let text = error.to_string();
        assert!(text.ends_with(case.text), "{}: {text}", case.reason);
        let at = error
            .failed_try()
            .unwrap_or_else(|| panic!("{}: a last try", case.reason));
        assert_eq!(at.stage, case.stage, "{}", case.reason);
        assert!(at.server.is_some(), "{}", case.reason);
        // A refusal at greeting or login is a try of no article: it names no
        // Message-ID, sends or Message-IDs. A try of an article names all
        // three.
        let of_article = !matches!(case.stage, PostStage::Dial | PostStage::Login);
        assert_eq!(
            [
                at.message_id.is_some(),
                at.sends.is_some(),
                at.ids.is_some()
            ],
            [of_article; 3],
            "{}",
            case.reason
        );
        // One article spends its whole budget: every send under every id.
        if case.reason.ends_with("_EXHAUSTED") {
            let ids = LOST_SEND_REPOSTS + 1;
            assert_eq!(
                (at.sends, at.ids),
                (Some(LOST_SENDS_PER_ID * ids), Some(ids)),
                "{}: {text}",
                case.reason
            );
        }
        match (&at.reply, case.reply) {
            (Some((code, text)), Some((want_code, want_text))) => {
                assert_eq!(*code, want_code, "{}", case.reason);
                assert!(
                    text.to_ascii_lowercase().contains(want_text),
                    "{}: {text}",
                    case.reason
                );
            }
            (None, None) => {}
            (got, want) => panic!("{}: {got:?}, not {want:?}", case.reason),
        }
        assert!(
            harness
                .server
                .lock()
                .articles()
                .iter()
                .all(|article| !article.4)
        );
    }
}
