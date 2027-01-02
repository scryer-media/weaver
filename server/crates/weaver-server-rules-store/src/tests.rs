// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;

use weaver_server_composition::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};

use crate::model::*;
use crate::store::{
    CANDIDATE_COUNTS_SQL, DELETE_RULE_ACTIONS_SQL, LAST_ACTION_TIMES_SQL, PRUNE_ACTIONS_SQL,
    PRUNE_SOURCES_SQL, RulesStore, actions_page_sql, due_candidates_sql, loaded_sources_sql,
    rules_sql,
};

type Store = RulesStore<Database>;

const HASH: [u8; 32] = [7; 32];

fn store() -> Store {
    RulesStore::new(Database::open_in_memory().unwrap())
}

fn add(store: &Store, name: &str) -> RuleRow {
    store
        .create_rule(
            name,
            RuleFamily::Job,
            format!("package {name}"),
            HASH,
            None,
            10,
            60,
            1_000,
        )
        .unwrap()
}

fn save(store: &Store, id: RuleId, expected: u32, back: bool) -> Result<RuleRow, RulesStoreError> {
    store.save_revision(
        id,
        Revision(expected),
        format!("package r{}", expected + 1),
        HASH,
        None,
        back,
        2_000,
    )
}

fn execute(store: &Store, sql: &str) {
    let datastore = store.database().datastore();
    let sql = sql.to_owned();
    store
        .database()
        .run_sql_blocking(
            async move { SqlRuntime::execute(datastore.write_exec(), &sql, &[]).await },
        )
        .unwrap();
}

fn count(store: &Store, table: &str, rule: RuleId) -> i64 {
    let datastore = store.database().datastore();
    let sql = format!("SELECT COUNT(*) AS n FROM {table} WHERE rule_id = {{}}");
    store
        .database()
        .run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &sql,
                &[SqlArg::I64(i64::from(rule.0))],
            )
            .await?
            .unwrap()
            .i64("n")
        })
        .unwrap()
}

// The steps SQLite takes for `sql`, whose binds are all numbers.
fn plan(store: &Store, sql: &str) -> Vec<String> {
    let datastore = store.database().datastore();
    let args = vec![SqlArg::I64(1); sql.matches("{}").count()];
    let explain = format!("EXPLAIN QUERY PLAN {sql}");
    let steps: Vec<String> = store
        .database()
        .run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &explain, &args)
                .await?
                .iter()
                .map(|row| row.text("detail"))
                .collect()
        })
        .unwrap();
    println!("{sql}\n  {}", steps.join("\n  "));
    steps
}

fn candidate(rule: RuleId, job: u64, state: CandidateState, due_ms: Option<i64>) -> Candidate {
    Candidate {
        rule_id: rule,
        job_id: JobId(job),
        revision: Revision(1),
        state,
        first_match_ms: 100,
        due_ms,
    }
}

fn matched(rule: RuleId, job: u64) -> Candidate {
    candidate(rule, job, CandidateState::Matched, None)
}

fn acted(rule: RuleId, job: u64) -> Candidate {
    candidate(rule, job, CandidateState::Acted, None)
}

fn waiting(rule: RuleId, job: u64, due_ms: i64) -> Candidate {
    candidate(rule, job, CandidateState::Waiting, Some(due_ms))
}

fn paused(rule: RuleId, job: u64, at_ms: i64) -> NewAction {
    NewAction {
        rule_id: rule,
        revision: Revision(1),
        job_id: JobId(job),
        kind: ActionKind::Pause,
        value: ActionValue::None,
        result: ActionResult::Applied,
        at_ms,
    }
}

fn script(rule: RuleId, job: u64, instance_id: &str) -> ScriptRun {
    ScriptRun {
        job: JobId(job),
        rule,
        instance_id: instance_id.into(),
    }
}

fn order(store: &Store) -> Vec<RuleId> {
    let rules = store.rules().unwrap();
    for (at, rule) in rules.iter().enumerate() {
        assert_eq!(rule.position as usize, at, "positions are dense");
    }
    rules.iter().map(|rule| rule.id).collect()
}

fn value_for(kind: ActionKind) -> ActionValue {
    match kind {
        ActionKind::AddTag | ActionKind::RemoveTag | ActionKind::RunScript => {
            ActionValue::Text("kept".to_owned())
        }
        ActionKind::SetUploadLimit | ActionKind::SetDownloadLimit => ActionValue::Uint(5_000),
        ActionKind::Pause
        | ActionKind::Resume
        | ActionKind::StopSeeding
        | ActionKind::SearchCrossSeeds => ActionValue::None,
    }
}

// The refusal must name `column` and carry `value`.
#[track_caller]
fn assert_unknown<T: std::fmt::Debug>(
    result: Result<T, RulesStoreError>,
    expected: StoredColumn,
    expected_value: StoredValue,
) {
    match result.unwrap_err() {
        RulesStoreError::UnknownStored { column, value } => {
            assert_eq!((column, value), (expected, expected_value));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn every_code_reads_back_as_what_it_was_written_from() {
    for known in RuleFamily::ALL {
        assert_eq!(RuleFamily::parse(known.as_str()), Some(known));
    }
    for known in RuleMode::ALL {
        assert_eq!(RuleMode::parse(known.as_str()), Some(known));
    }
    for known in DryRunReason::ALL {
        assert_eq!(DryRunReason::parse(known.as_str()), Some(known));
    }
    for known in CandidateState::ALL {
        assert_eq!(CandidateState::parse(known.as_str()), Some(known));
    }
    for known in ActionKind::ALL {
        assert_eq!(ActionKind::parse(known.as_str()), Some(known));
    }
    for known in ActionResult::ALL {
        assert_eq!(ActionResult::parse(known.as_str()), Some(known));
    }
    assert_eq!(RuleFamily::parse("other"), None);
    assert_eq!(RuleMode::parse("Enabled"), None);
    assert_eq!(DryRunReason::parse(""), None);
    assert_eq!(CandidateState::parse("due"), None);
    assert_eq!(ActionKind::parse("tag"), None);
    assert_eq!(ActionResult::parse("ok"), None);
}

#[test]
fn an_unknown_stored_value_is_named_by_its_column() {
    let code = || StoredValue::Code("bogus".to_owned());
    for (set, column, value) in [
        ("family = 'bogus'", StoredColumn::RuleFamily, code()),
        ("mode = 'bogus'", StoredColumn::RuleMode, code()),
        (
            "dry_run_reason = 'bogus'",
            StoredColumn::RuleDryRunReason,
            code(),
        ),
        (
            "grace_seconds = -1",
            StoredColumn::RuleGraceSeconds,
            StoredValue::Number(-1),
        ),
        (
            "confirmed_revision = 1",
            StoredColumn::RuleConfirmedCount,
            StoredValue::Missing,
        ),
        (
            "confirmed_count = 1",
            StoredColumn::RuleConfirmedRevision,
            StoredValue::Missing,
        ),
    ] {
        let store = store();
        let id = add(&store, "a").id;
        execute(&store, &format!("UPDATE rules SET {set}"));
        assert_unknown(store.rules(), column, value.clone());
        assert_unknown(store.rule(id), column, value.clone());
        // A write reads the row first, and leaves it as it was.
        assert_unknown(store.set_limits(id, 1, 1, 1), column, value);
    }

    let store = store();
    let id = add(&store, "a").id;
    store.put_candidates(&[matched(id, 1)]).unwrap();
    execute(&store, "UPDATE rule_candidates SET state = 'bogus'");
    assert_unknown(
        store.candidates_of_job(JobId(1)),
        StoredColumn::CandidateState,
        code(),
    );
    store.record_actions(&[paused(id, 1, 1)]).unwrap();
    let page = || store.actions_page(ActionFilter::All, None, 1);
    execute(&store, "UPDATE rule_actions SET result = 'bogus'");
    assert_unknown(page(), StoredColumn::ActionResult, code());
    execute(&store, "UPDATE rule_actions SET kind = 'bogus'");
    assert_unknown(page(), StoredColumn::ActionKind, code());
    execute(&store, "UPDATE rule_actions SET kind = 'add_tag'");
    assert_unknown(page(), StoredColumn::ActionValueText, StoredValue::Missing);
    execute(
        &store,
        "UPDATE rule_actions SET kind = 'set_upload_limit', value_uint = -5",
    );
    assert_unknown(
        page(),
        StoredColumn::ActionValueUint,
        StoredValue::Number(-5),
    );
    execute(&store, "UPDATE rule_sources SET source_hash = x'0102'");
    assert_unknown(
        store.current_source(id),
        StoredColumn::SourceHash,
        StoredValue::Length(2),
    );
}

#[test]
fn a_new_rule_only_records_and_comes_last() {
    let store = store();
    let first = store
        .create_rule(
            "  First  ",
            RuleFamily::Job,
            "package a".to_owned(),
            HASH,
            Some(vec![1, 2, 3]),
            25,
            90,
            5_000,
        )
        .unwrap();
    assert_eq!(
        first,
        RuleRow {
            id: first.id,
            name: "First".to_owned(),
            family: RuleFamily::Job,
            mode: RuleMode::DryRun,
            dry_run_reason: None,
            revision: Revision(1),
            position: 0,
            max_actions_per_run: 25,
            grace_seconds: 90,
            confirmed: None,
            created_at_ms: 5_000,
            updated_at_ms: 5_000,
        }
    );
    assert_eq!(store.rule(first.id).unwrap(), first);
    let source = store.source(first.id, Revision(1)).unwrap();
    assert_eq!(source.rego, "package a");
    assert_eq!(source.source_hash, HASH);
    assert_eq!(source.builder_model, Some(vec![1, 2, 3]));
    assert_eq!(source.created_at_ms, 5_000);
    assert_eq!(store.current_source(first.id).unwrap(), source);

    let second = add(&store, "Second");
    assert_eq!(second.position, 1);
    assert_eq!(order(&store), [first.id, second.id]);
    assert_eq!(store.current_source(second.id).unwrap().builder_model, None);
}

#[test]
fn a_name_is_checked_and_held_by_one_rule() {
    let store = store();
    let first = add(&store, "first");
    let second = add(&store, "second");
    let create =
        |name: &str| store.create_rule(name, RuleFamily::Job, String::new(), HASH, None, 1, 1, 1);
    assert!(matches!(create(" first "), Err(RulesStoreError::NameTaken)));
    assert!(matches!(
        store.rename_rule(second.id, "first", 1),
        Err(RulesStoreError::NameTaken)
    ));
    let long = "n".repeat(MAX_NAME_BYTES + 1);
    for bad in ["", "   ", "a\nb", long.as_str()] {
        assert!(matches!(create(bad), Err(RulesStoreError::NameInvalid)));
        assert!(matches!(
            store.rename_rule(first.id, bad, 1),
            Err(RulesStoreError::NameInvalid)
        ));
    }
    assert_eq!(store.rules().unwrap().len(), 2);

    create(&long[1..]).unwrap();
    // A rule may keep its own name.
    store.rename_rule(first.id, "first", 1).unwrap();
    let renamed = store.rename_rule(first.id, " third ", 3_000).unwrap();
    assert_eq!(renamed.name, "third");
    assert_eq!(renamed.updated_at_ms, 3_000);
    assert_eq!(store.rule(first.id).unwrap(), renamed);
}

#[test]
fn no_more_rules_than_the_bound() {
    let store = store();
    for at in 0..MAX_RULES {
        assert_eq!(add(&store, &format!("r{at}")).position as usize, at);
    }
    let one_more =
        || store.create_rule("more", RuleFamily::Job, String::new(), HASH, None, 1, 1, 1);
    assert!(matches!(one_more(), Err(RulesStoreError::TooManyRules)));
    let rules = order(&store);
    assert_eq!(rules.len(), MAX_RULES);
    store.delete_rule(rules[50]).unwrap();
    assert_eq!(one_more().unwrap().position as usize, MAX_RULES - 1);
}

#[test]
fn a_rules_text_and_form_are_bounded() {
    let store = store();
    let rego = "r".repeat(MAX_REGO_BYTES);
    let model = vec![1; MAX_BUILDER_MODEL_BYTES];
    let create = |name: &str, rego: String, model: Vec<u8>| {
        store.create_rule(name, RuleFamily::Job, rego, HASH, Some(model), 1, 1, 1)
    };
    let id = create("full", rego.clone(), model.clone()).unwrap().id;
    assert_eq!(store.current_source(id).unwrap().rego, rego);
    let over = (format!("{rego}r"), [model.clone(), vec![1]].concat());
    let saved = |rego: String, model: Vec<u8>| {
        store.save_revision(id, Revision(1), rego, HASH, Some(model), false, 1)
    };
    for result in [
        create("a", over.0.clone(), model.clone()),
        saved(over.0, model.clone()),
    ] {
        assert!(matches!(
            result,
            Err(RulesStoreError::RegoTooLarge { size, limit })
                if size == MAX_REGO_BYTES + 1 && limit == MAX_REGO_BYTES
        ));
    }
    for result in [
        create("a", rego.clone(), over.1.clone()),
        saved(rego.clone(), over.1),
    ] {
        assert!(matches!(
            result,
            Err(RulesStoreError::BuilderModelTooLarge { size, limit })
                if size == MAX_BUILDER_MODEL_BYTES + 1 && limit == MAX_BUILDER_MODEL_BYTES
        ));
    }
    saved(rego, model).unwrap();
}

#[test]
fn a_save_needs_the_revision_it_was_made_from() {
    let store = store();
    let id = add(&store, "a").id;
    let other = add(&store, "b").id;
    store
        .put_candidates(&[matched(id, 1), waiting(id, 2, 5), matched(other, 1)])
        .unwrap();
    let confirmed = Confirmed {
        revision: Revision(1),
        count: 2,
    };
    store
        .set_mode(id, RuleMode::Enabled, None, Some(confirmed), 1_500)
        .unwrap();
    assert!(matches!(
        save(&store, id, 2, true),
        Err(RulesStoreError::RevisionConflict { expected, found })
            if expected == Revision(2) && found == Revision(1)
    ));
    assert_eq!(count(&store, "rule_candidates", id), 2);
    assert_eq!(store.rule(id).unwrap().confirmed, Some(confirmed));

    // Kept enabled when not asked to go back.
    let saved = save(&store, id, 1, false).unwrap();
    assert_eq!(saved, store.rule(id).unwrap());
    assert_eq!(saved.revision, Revision(2));
    assert_eq!(saved.mode, RuleMode::Enabled);
    assert_eq!(saved.confirmed, None);
    assert_eq!((saved.created_at_ms, saved.updated_at_ms), (1_000, 2_000));
    assert_eq!(count(&store, "rule_candidates", id), 0);
    assert_eq!(count(&store, "rule_candidates", other), 1);
    assert_eq!(store.current_source(id).unwrap().rego, "package r2");
    assert_eq!(store.source(id, Revision(1)).unwrap().rego, "package a");

    let back = save(&store, id, 2, true).unwrap();
    assert_eq!(back.mode, RuleMode::DryRun);
    assert_eq!(back.dry_run_reason, Some(DryRunReason::Edited));
    assert_eq!(back, store.rule(id).unwrap());

    // Neither a dry run nor a disabled rule is edited back into one.
    store
        .set_mode(id, RuleMode::Disabled, None, None, 1)
        .unwrap();
    assert_eq!(save(&store, id, 3, true).unwrap().mode, RuleMode::Disabled);
    let dry = save(&store, other, 1, true).unwrap();
    assert_eq!((dry.mode, dry.dry_run_reason), (RuleMode::DryRun, None));

    assert!(matches!(
        save(&store, RuleId(999), 1, true),
        Err(RulesStoreError::NotFound)
    ));
    assert!(matches!(
        store.save_revision(id, Revision(u32::MAX), String::new(), HASH, None, false, 1),
        Err(RulesStoreError::RevisionsExhausted)
    ));
}

#[test]
fn a_save_keeps_the_newest_texts_and_those_an_action_names() {
    let store = store();
    let id = add(&store, "a").id;
    let other = add(&store, "b").id;
    save(&store, id, 1, false).unwrap();
    store
        .record_actions(&[
            NewAction {
                revision: Revision(2),
                ..paused(id, 1, 1)
            },
            // Another rule's action keeps none of this one's.
            NewAction {
                revision: Revision(3),
                ..paused(other, 1, 1)
            },
        ])
        .unwrap();
    for expected in 2..KEPT_REVISIONS + 5 {
        save(&store, id, expected, false).unwrap();
    }
    let newest = KEPT_REVISIONS + 5;
    let kept: Vec<u32> = (1..=newest)
        .filter(|&revision| match store.source(id, Revision(revision)) {
            Ok(_) => true,
            Err(RulesStoreError::NotFound) => false,
            Err(error) => panic!("{error:?}"),
        })
        .collect();
    let expected: Vec<u32> = std::iter::once(2)
        .chain(newest - KEPT_REVISIONS + 1..=newest)
        .collect();
    assert_eq!(kept, expected);
    assert_eq!(count(&store, "rule_sources", other), 1);
}

#[test]
fn a_mode_takes_only_what_goes_with_it() {
    let store = store();
    let id = add(&store, "a").id;
    let confirmed = Some(Confirmed {
        revision: Revision(1),
        count: 3,
    });
    let edited = Some(DryRunReason::Edited);
    for (mode, reason, confirmed) in [
        (RuleMode::Disabled, edited, None),
        (RuleMode::Disabled, None, confirmed),
        (RuleMode::DryRun, None, confirmed),
        (RuleMode::DryRun, edited, confirmed),
        (RuleMode::Enabled, edited, None),
        (RuleMode::Enabled, edited, confirmed),
    ] {
        assert!(matches!(
            store.set_mode(id, mode, reason, confirmed, 9),
            Err(RulesStoreError::ModeMismatch { mode: refused }) if refused == mode
        ));
    }
    assert_eq!(store.rule(id).unwrap().updated_at_ms, 1_000);
    for (mode, reason, confirmed) in [
        (RuleMode::Enabled, None, None),
        (RuleMode::Enabled, None, confirmed),
        (RuleMode::DryRun, Some(DryRunReason::MassMatch), None),
        (RuleMode::DryRun, None, None),
        (RuleMode::Disabled, None, None),
    ] {
        let set = store.set_mode(id, mode, reason, confirmed, 9).unwrap();
        assert_eq!(
            (set.mode, set.dry_run_reason, set.confirmed),
            (mode, reason, confirmed)
        );
        assert_eq!(set.updated_at_ms, 9);
        assert_eq!(store.rule(id).unwrap(), set);
    }
    assert!(matches!(
        store.set_mode(RuleId(999), RuleMode::Disabled, None, None, 1),
        Err(RulesStoreError::NotFound)
    ));
}

#[test]
fn a_rule_that_stops_acting_drops_its_waits() {
    let store = store();
    let id = add(&store, "a").id;
    let other = add(&store, "b").id;
    let fill = || {
        store
            .put_candidates(&[
                matched(id, 1),
                waiting(id, 2, 5),
                candidate(id, 3, CandidateState::Acted, None),
                waiting(other, 2, 5),
            ])
            .unwrap();
    };
    let jobs = || -> Vec<u64> {
        store
            .candidates_page(id, None, MAX_PAGE)
            .unwrap()
            .iter()
            .map(|row| row.job_id.0)
            .collect()
    };
    let set = |mode| store.set_mode(id, mode, None, None, 1).unwrap();
    fill();
    // A dry run set again, or enabled, keeps them.
    set(RuleMode::DryRun);
    set(RuleMode::Enabled);
    set(RuleMode::Enabled);
    assert_eq!(jobs(), [1, 2, 3]);
    set(RuleMode::DryRun);
    assert_eq!(jobs(), [1, 3]);
    fill();
    set(RuleMode::Disabled);
    assert_eq!(jobs(), [1, 3]);
    set(RuleMode::Enabled);
    fill();
    set(RuleMode::Disabled);
    assert_eq!(jobs(), [1, 3]);
    assert_eq!(count(&store, "rule_candidates", other), 1);
}

#[test]
fn limits_are_set_and_kept() {
    let store = store();
    let id = add(&store, "a").id;
    let set = store.set_limits(id, 0, u32::MAX, 3_000).unwrap();
    assert_eq!(set.updated_at_ms, 3_000);
    assert_eq!((set.max_actions_per_run, set.grace_seconds), (0, u32::MAX));
    assert_eq!(store.rule(id).unwrap(), set);
    assert!(matches!(
        store.set_limits(RuleId(999), 1, 1, 1),
        Err(RulesStoreError::NotFound)
    ));
}

#[test]
fn a_moved_rule_shifts_those_between() {
    let store = store();
    let ids: Vec<RuleId> = (0..6).map(|at| add(&store, &format!("r{at}")).id).collect();
    for from in 0..ids.len() {
        for to in 0..ids.len() {
            let mut expected = order(&store);
            let id = expected.remove(from);
            expected.insert(to, id);
            store.move_rule(id, to as u32).unwrap();
            assert_eq!(order(&store), expected, "{from} to {to}");
        }
    }
    let before = order(&store);
    assert!(matches!(
        store.move_rule(ids[0], ids.len() as u32),
        Err(RulesStoreError::PositionOutOfRange)
    ));
    assert!(matches!(
        store.move_rule(RuleId(999), 0),
        Err(RulesStoreError::NotFound)
    ));
    assert_eq!(order(&store), before);
}

#[test]
fn a_deleted_rule_takes_all_it_had_and_leaves_no_gap() {
    let store = store();
    let ids: Vec<RuleId> = (0..5).map(|at| add(&store, &format!("r{at}")).id).collect();
    for &id in &ids {
        store.put_candidates(&[matched(id, 1)]).unwrap();
        store.record_actions(&[paused(id, 1, 1)]).unwrap();
        store
            .take_script_runs(&[script(id, 1, "a")], &[acted(id, 1)])
            .unwrap();
    }
    let mut left = ids.clone();
    // The middle, the last, then the first.
    for at in [2, 3, 0] {
        let gone = left.remove(at);
        store.delete_rule(gone).unwrap();
        assert_eq!(order(&store), left);
        for table in [
            "rule_sources",
            "rule_candidates",
            "rule_actions",
            "rule_script_runs",
        ] {
            assert_eq!(count(&store, table, gone), 0, "{table}");
            assert_eq!(count(&store, table, left[0]), 1, "{table}");
        }
        assert!(matches!(
            store.delete_rule(gone),
            Err(RulesStoreError::NotFound)
        ));
        assert!(matches!(
            store.current_source(gone),
            Err(RulesStoreError::NotFound)
        ));
    }
}

// Runs are held in the order they were added, one added again keeps its
// place, and those of a rule that is gone are left out and told apart.
#[test]
fn script_runs_are_held_in_order_until_they_begin() {
    let store = store();
    let (one, two) = (add(&store, "one").id, add(&store, "two").id);
    let gone = RuleId(99);
    let take = |runs: &[ScriptRun]| {
        let acted: Vec<Candidate> = runs.iter().map(|run| acted(run.rule, run.job.0)).collect();
        store.take_script_runs(runs, &acted).unwrap()
    };
    let first = [script(two, 9, "b"), script(one, 7, "a")];
    assert_eq!(take(&first), BTreeSet::from([one, two]));
    let again = [
        script(one, 7, "b"),
        script(two, 9, "b"),
        script(gone, 7, "a"),
    ];
    assert_eq!(take(&again), BTreeSet::from([one, two]));
    assert!(take(&[script(gone, 7, "a")]).is_empty());
    let held = [first[0].clone(), first[1].clone(), again[0].clone()];
    assert_eq!(store.script_runs(10).unwrap(), held);
    assert_eq!(store.script_runs(1).unwrap(), held[..1]);
    store
        .remove_script_runs(&[held[0].clone(), held[2].clone(), script(gone, 7, "a")])
        .unwrap();
    assert_eq!(store.script_runs(10).unwrap(), held[1..2]);
    let writes = store.writes();
    assert!(take(&[]).is_empty());
    store.remove_script_runs(&[]).unwrap();
    assert_eq!(store.writes(), writes);
}

// A run and the match it comes of are there together or not at all.
#[test]
fn a_script_run_is_held_with_the_match_it_comes_of() {
    let store = store();
    let (one, two) = (add(&store, "one").id, add(&store, "two").id);
    store.put_candidates(&[waiting(one, 7, 5)]).unwrap();
    let run = [script(one, 7, "a")];
    let matches = [acted(one, 7), acted(two, 7)];

    execute(&store, "ALTER TABLE rule_script_runs RENAME TO away");
    assert!(store.take_script_runs(&run, &matches).is_err());
    execute(&store, "ALTER TABLE away RENAME TO rule_script_runs");
    let rows = |rule| store.candidates_page(rule, None, 9).unwrap();
    assert_eq!(rows(one), [waiting(one, 7, 5)]);
    assert_eq!(rows(two), []);

    // Decided by a revision that is no longer in force.
    let old = Candidate {
        revision: Revision(9),
        ..acted(one, 7)
    };
    assert!(store.take_script_runs(&run, &[old]).unwrap().is_empty());
    assert_eq!(rows(one), [waiting(one, 7, 5)]);
    assert_eq!(store.script_runs(9).unwrap(), []);

    // The match of every rule that decided on the job goes with it.
    let held = store.take_script_runs(&run, &matches).unwrap();
    assert_eq!(held, BTreeSet::from([one]));
    assert_eq!(rows(one), [acted(one, 7)]);
    assert_eq!(rows(two), [acted(two, 7)]);
    assert_eq!(store.script_runs(9).unwrap(), run);
}

#[test]
fn a_match_recorded_again_keeps_when_it_began() {
    let store = store();
    let id = add(&store, "a").id;
    store.put_candidates(&[matched(id, 1)]).unwrap();
    let again = Candidate {
        first_match_ms: 900,
        ..waiting(id, 1, 950)
    };
    assert_eq!(
        store.put_candidates(std::slice::from_ref(&again)).unwrap(),
        1
    );
    let kept = Candidate {
        first_match_ms: 100,
        ..again.clone()
    };
    assert_eq!(store.candidates_of_job(JobId(1)).unwrap(), [kept]);
    // Twice in one call is the same as in two.
    store
        .put_candidates(&[
            matched(id, 2),
            Candidate {
                job_id: JobId(2),
                ..again.clone()
            },
        ])
        .unwrap();
    assert_eq!(
        store.candidates_of_job(JobId(2)).unwrap(),
        [Candidate {
            job_id: JobId(2),
            first_match_ms: 100,
            ..again
        }]
    );
}

#[test]
fn a_match_that_cannot_be_stored_is_refused_whole() {
    let store = store();
    let id = add(&store, "a").id;
    for (bad, state) in [
        (
            candidate(id, 2, CandidateState::Waiting, None),
            CandidateState::Waiting,
        ),
        (
            candidate(id, 2, CandidateState::Matched, Some(1)),
            CandidateState::Matched,
        ),
        (
            candidate(id, 2, CandidateState::Acted, Some(1)),
            CandidateState::Acted,
        ),
    ] {
        assert!(matches!(
            store.put_candidates(&[matched(id, 1), bad]),
            Err(RulesStoreError::DueMismatch { state: refused }) if refused == state
        ));
    }
    assert!(matches!(
        store.put_candidates(&[matched(id, u64::MAX)]),
        Err(RulesStoreError::NumberTooLarge {
            column: StoredColumn::CandidateJobId,
            value: u64::MAX
        })
    ));
    // Enough rows that the rule that is gone comes in a later statement.
    let mut rows: Vec<Candidate> = (0..1_000).map(|job| matched(id, job)).collect();
    rows.push(matched(RuleId(999), 1));
    assert!(matches!(
        store.put_candidates(&rows),
        Err(RulesStoreError::NotFound)
    ));
    let mut actions: Vec<NewAction> = (0..1_000).map(|job| paused(id, job, 1)).collect();
    actions.push(paused(RuleId(999), 1, 1));
    assert!(matches!(
        store.record_actions(&actions),
        Err(RulesStoreError::NotFound)
    ));
    assert_eq!(count(&store, "rule_candidates", id), 0);
    assert_eq!(count(&store, "rule_actions", id), 0);
    let writes = store.writes();
    assert_eq!(store.put_candidates(&[]).unwrap(), 0);
    store.remove_job_candidates(&[]).unwrap();
    assert_eq!(store.record_actions(&[]).unwrap(), 0);
    assert_eq!(store.writes(), writes);
}

#[test]
fn a_call_takes_more_rows_than_one_statement_binds() {
    const JOBS: u64 = 40_000;
    let store = store();
    let first = add(&store, "a").id;
    let second = add(&store, "b").id;
    let rows: Vec<Candidate> = (0..JOBS).map(|job| matched(first, job)).collect();
    assert_eq!(store.put_candidates(&rows).unwrap() as u64, JOBS);
    store
        .put_candidates(&[matched(second, 1), matched(second, JOBS)])
        .unwrap();
    assert_eq!(count(&store, "rule_candidates", first), JOBS as i64);

    let some: Vec<JobId> = (0..2_000).map(JobId).collect();
    store.remove_candidates(first, &some).unwrap();
    assert_eq!(count(&store, "rule_candidates", first), JOBS as i64 - 2_000);
    assert_eq!(count(&store, "rule_candidates", second), 2);

    let all: Vec<JobId> = (0..JOBS).map(JobId).collect();
    store.remove_job_candidates(&all).unwrap();
    assert_eq!(count(&store, "rule_candidates", first), 0);
    assert_eq!(
        store.candidates_page(second, None, MAX_PAGE).unwrap(),
        [matched(second, JOBS)]
    );
}

#[test]
fn waits_that_ended_come_oldest_first() {
    let store = store();
    let first = add(&store, "a").id;
    let second = add(&store, "b").id;
    store
        .put_candidates(&[
            waiting(second, 1, 10),
            waiting(first, 9, 10),
            waiting(first, 2, 10),
            waiting(first, 1, 20),
            waiting(first, 3, 5),
            waiting(first, 4, 21),
            matched(first, 5),
            candidate(first, 6, CandidateState::Acted, None),
        ])
        .unwrap();
    let due = |now, limit| -> Vec<(i64, u32, u64)> {
        store
            .due_candidates(now, limit)
            .unwrap()
            .iter()
            .map(|row| (row.due_ms.unwrap(), row.rule_id.0, row.job_id.0))
            .collect()
    };
    let all = [
        (5, first.0, 3),
        (10, first.0, 2),
        (10, first.0, 9),
        (10, second.0, 1),
        (20, first.0, 1),
    ];
    assert_eq!(due(20, MAX_PAGE), all);
    assert_eq!(due(20, 3), all[..3]);
    assert_eq!(due(4, MAX_PAGE), []);
    assert!(matches!(
        store.due_candidates(20, MAX_PAGE + 1),
        Err(RulesStoreError::PageTooLarge)
    ));
}

#[test]
fn pages_of_matches_hold_every_row_once() {
    let store = store();
    let first = add(&store, "a").id;
    let second = add(&store, "b").id;
    let rows: Vec<Candidate> = (0..25)
        .flat_map(|job| [matched(first, job), matched(second, job)])
        .collect();
    store.put_candidates(&rows).unwrap();
    let mut seen = Vec::new();
    loop {
        let after = seen.last().copied();
        let page = store.candidates_page(first, after, 7).unwrap();
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 7 && page.iter().all(|row| row.rule_id == first));
        seen.extend(page.iter().map(|row| row.job_id));
    }
    assert_eq!(seen, (0..25).map(JobId).collect::<Vec<_>>());
    assert!(matches!(
        store.candidates_page(first, None, MAX_PAGE + 1),
        Err(RulesStoreError::PageTooLarge)
    ));
}

#[test]
fn pages_of_actions_hold_every_row_once() {
    let store = store();
    let first = add(&store, "a").id;
    let second = add(&store, "b").id;
    // Runs of rows share a time, and later rows are not always newer.
    let rows: Vec<NewAction> = (0..60_u64)
        .map(|at| {
            let rule = if at % 2 == 0 { first } else { second };
            paused(rule, at % 3, [30, 10, 20][(at / 20) as usize])
        })
        .collect();
    assert_eq!(store.record_actions(&rows).unwrap(), 60);
    for (filter, expected) in [
        (ActionFilter::All, 60),
        (ActionFilter::Rule(second), 30),
        (ActionFilter::Job(JobId(1)), 20),
    ] {
        let mut seen: Vec<(i64, ActionId)> = Vec::new();
        loop {
            let page = store.actions_page(filter, seen.last().copied(), 7).unwrap();
            if page.is_empty() {
                break;
            }
            assert!(page.len() <= 7);
            for row in &page {
                match filter {
                    ActionFilter::All => {}
                    ActionFilter::Rule(rule) => assert_eq!(row.rule_id, rule),
                    ActionFilter::Job(job) => assert_eq!(row.job_id, job),
                }
            }
            seen.extend(page.iter().map(|row| (row.at_ms, row.id)));
        }
        assert!(
            seen.is_sorted_by(|newer, older| newer > older),
            "{filter:?}"
        );
        assert_eq!(seen.len(), expected, "{filter:?}");
    }
    assert!(matches!(
        store.actions_page(ActionFilter::All, None, MAX_PAGE + 1),
        Err(RulesStoreError::PageTooLarge)
    ));
}

#[test]
fn counts_and_last_times_are_per_rule() {
    let store = store();
    let ids: Vec<RuleId> = (0..3).map(|at| add(&store, &format!("r{at}")).id).collect();
    assert_eq!(store.candidate_counts().unwrap(), []);
    assert_eq!(store.last_action_times().unwrap(), []);
    store
        .put_candidates(&[
            matched(ids[0], 1),
            waiting(ids[0], 2, 5),
            matched(ids[2], 1),
        ])
        .unwrap();
    store
        .record_actions(&[
            paused(ids[1], 1, 50),
            paused(ids[1], 1, 40),
            paused(ids[2], 1, 7),
        ])
        .unwrap();
    assert_eq!(
        store.candidate_counts().unwrap(),
        [(ids[0], 2), (ids[2], 1)]
    );
    assert_eq!(
        store.last_action_times().unwrap(),
        [(ids[1], 50), (ids[2], 7)]
    );
}

#[test]
fn pruning_takes_the_oldest_and_none_at_the_time_given() {
    let store = store();
    let id = add(&store, "a").id;
    let rows: Vec<NewAction> = [50, 10, 40, 20, 30, 20]
        .into_iter()
        .map(|at_ms| paused(id, 1, at_ms))
        .collect();
    store.record_actions(&rows).unwrap();
    let left = || -> Vec<i64> {
        store
            .actions_page(ActionFilter::All, None, MAX_PAGE)
            .unwrap()
            .iter()
            .map(|row| row.at_ms)
            .collect()
    };
    assert_eq!(store.prune_actions(40, 2).unwrap(), 2);
    assert_eq!(left(), [50, 40, 30, 20]);
    assert_eq!(store.prune_actions(40, 0).unwrap(), 0);
    assert_eq!(store.prune_actions(40, 100).unwrap(), 2);
    assert_eq!(left(), [50, 40]);
    assert_eq!(store.prune_actions(40, 100).unwrap(), 0);
}

#[test]
fn an_action_takes_the_value_of_its_kind_alone() {
    let store = store();
    let id = add(&store, "a").id;
    let record = |kind, value| {
        store.record_actions(&[NewAction {
            kind,
            value,
            ..paused(id, 1, 1)
        }])
    };
    for kind in ActionKind::ALL {
        let taken = value_for(kind);
        for value in [
            ActionValue::None,
            ActionValue::Uint(5_000),
            ActionValue::Text("kept".to_owned()),
        ] {
            let result = record(kind, value.clone());
            if value == taken {
                assert_eq!(result.unwrap(), 1);
                let page = store.actions_page(ActionFilter::All, None, 1).unwrap();
                assert_eq!((page[0].kind, &page[0].value), (kind, &taken));
            } else {
                assert!(matches!(
                    result,
                    Err(RulesStoreError::ValueMismatch { kind: refused }) if refused == kind
                ));
            }
        }
    }
    let full = "t".repeat(MAX_VALUE_TEXT_BYTES);
    record(ActionKind::AddTag, ActionValue::Text(full.clone())).unwrap();
    assert!(matches!(
        record(ActionKind::AddTag, ActionValue::Text(full + "t")),
        Err(RulesStoreError::ValueTextTooLong)
    ));
    assert!(matches!(
        record(ActionKind::SetUploadLimit, ActionValue::Uint(u64::MAX)),
        Err(RulesStoreError::NumberTooLarge {
            column: StoredColumn::ActionValueUint,
            ..
        })
    ));
    assert_eq!(
        count(&store, "rule_actions", id),
        ActionKind::ALL.len() as i64 + 1
    );
    for result in ActionResult::ALL {
        store
            .record_actions(&[NewAction {
                result,
                ..paused(id, 1, 2)
            }])
            .unwrap();
        let page = store.actions_page(ActionFilter::All, None, 1).unwrap();
        assert_eq!(page[0].result, result);
    }
}

#[test]
fn only_rules_that_run_are_loaded_in_order() {
    let store = store();
    let ids: Vec<RuleId> = (0..3).map(|at| add(&store, &format!("r{at}")).id).collect();
    save(&store, ids[2], 1, false).unwrap();
    store
        .set_mode(ids[1], RuleMode::Disabled, None, None, 1)
        .unwrap();
    store
        .set_mode(ids[2], RuleMode::Enabled, None, None, 1)
        .unwrap();
    store.move_rule(ids[2], 0).unwrap();
    let reads = store.reads();
    let loaded = store.loaded_sources().unwrap();
    assert_eq!(store.reads(), reads + 1);
    assert_eq!(
        loaded,
        [
            LoadedSource {
                rule_id: ids[2],
                revision: Revision(2),
                mode: RuleMode::Enabled,
                position: 0,
                rego: "package r2".to_owned(),
            },
            LoadedSource {
                rule_id: ids[0],
                revision: Revision(1),
                mode: RuleMode::DryRun,
                position: 1,
                rego: "package r0".to_owned(),
            },
        ]
    );
    store.rules().unwrap();
    assert_eq!(store.reads(), reads + 2);
}

#[test]
fn each_statement_goes_by_its_index() {
    let store = store();
    // The step that reads the table goes by `index`, and the rows come in
    // order.
    let goes_by = |sql: &str, index: &str| {
        let steps = plan(&store, sql);
        assert!(
            steps.iter().any(|step| step.contains(index)),
            "{sql}: {steps:?}"
        );
        assert!(
            !steps.iter().any(|step| step.contains("TEMP B-TREE")),
            "{sql}: {steps:?}"
        );
        steps
    };
    goes_by(
        &due_candidates_sql(),
        "SEARCH rule_candidates USING INDEX idx_rule_candidates_due (state=? AND due_ms<?)",
    );
    for continued in [false, true] {
        goes_by(
            &actions_page_sql(ActionFilter::All, continued),
            "USING INDEX idx_rule_actions_at",
        );
        goes_by(
            &actions_page_sql(ActionFilter::Rule(RuleId(1)), continued),
            "SEARCH rule_actions USING INDEX idx_rule_actions_rule (rule_id=?",
        );
        goes_by(
            &actions_page_sql(ActionFilter::Job(JobId(1)), continued),
            "SEARCH rule_actions USING INDEX idx_rule_actions_job (job_id=?",
        );
    }
    goes_by(
        LAST_ACTION_TIMES_SQL,
        "SEARCH a USING COVERING INDEX idx_rule_actions_rule (rule_id=?)",
    );
    goes_by(
        PRUNE_ACTIONS_SQL,
        "SEARCH rule_actions USING COVERING INDEX idx_rule_actions_at (at_ms<?)",
    );
    goes_by(
        PRUNE_SOURCES_SQL,
        "SEARCH a USING COVERING INDEX idx_rule_actions_revision (rule_id=? AND revision=?)",
    );
    goes_by(
        DELETE_RULE_ACTIONS_SQL,
        "SEARCH rule_actions USING COVERING INDEX idx_rule_actions_rule (rule_id=?)",
    );
    goes_by(CANDIDATE_COUNTS_SQL, "USING COVERING INDEX");

    let rules = goes_by(&rules_sql(), "SCAN rules USING INDEX");
    assert_eq!(rules.len(), 1);
    assert!(!rules_sql().contains("rule_sources"));
    let loaded = goes_by(&loaded_sources_sql(), "SEARCH s USING INDEX");
    assert_eq!(loaded.len(), 2, "each table is read once: {loaded:?}");
    assert_eq!(loaded_sources_sql().matches("rule_sources").count(), 1);
}

#[test]
fn the_id_of_a_deleted_rule_is_not_given_again() {
    let store = store();
    let first = add(&store, "a").id;
    let newest = add(&store, "b").id;
    store.delete_rule(newest).unwrap();
    let next = add(&store, "b").id;
    assert!(next > newest, "{next:?} after {newest:?}");
    store.delete_rule(first).unwrap();
    store.delete_rule(next).unwrap();
    assert!(add(&store, "a").id > next);
}

#[test]
fn a_rule_whose_id_does_not_fit_is_not_made() {
    let store = store();
    let last = i64::from(u32::MAX);
    execute(
        &store,
        &format!("INSERT INTO sqlite_sequence (name, seq) VALUES ('rules', {last})"),
    );
    let made = store.create_rule("a", RuleFamily::Job, String::new(), HASH, None, 1, 1, 1);
    assert_unknown(made, StoredColumn::RuleId, StoredValue::Number(last + 1));
    assert_eq!(store.rules().unwrap(), []);
    assert_eq!(store.writes(), 0);
    // The name and the position are free again.
    execute(
        &store,
        "UPDATE sqlite_sequence SET seq = 1 WHERE name = 'rules'",
    );
    assert_eq!(add(&store, "a").position, 0);
}

#[test]
fn only_matches_of_the_revision_in_force_are_written() {
    let store = store();
    let id = add(&store, "a").id;
    let other = add(&store, "b").id;
    save(&store, id, 1, false).unwrap();
    let of = |job, revision, first_match_ms| Candidate {
        revision: Revision(revision),
        first_match_ms,
        ..matched(id, job)
    };
    let written = store
        .put_candidates(&[
            of(1, 1, 5),
            of(2, 2, 6),
            // One no longer in force hides none that is, either way round.
            of(2, 1, 5),
            of(3, 1, 5),
            of(3, 2, 7),
            of(4, 3, 8),
            matched(other, 1),
        ])
        .unwrap();
    assert_eq!(written, 3);
    assert_eq!(
        store.candidates_page(id, None, MAX_PAGE).unwrap(),
        [of(2, 2, 6), of(3, 2, 7)]
    );
    assert_eq!(store.put_candidates(&[of(9, 1, 1)]).unwrap(), 0);
    // A rule that is gone still refuses the whole call.
    assert!(matches!(
        store.put_candidates(&[of(9, 2, 1), matched(RuleId(999), 1)]),
        Err(RulesStoreError::NotFound)
    ));
    let many: Vec<Candidate> = (1..=40_000).map(|rule| matched(RuleId(rule), 1)).collect();
    assert!(matches!(
        store.put_candidates(&many),
        Err(RulesStoreError::NotFound)
    ));
    assert_eq!(count(&store, "rule_candidates", id), 2);
}

#[test]
fn a_rule_is_enabled_on_the_revision_confirmed() {
    let store = store();
    let id = add(&store, "a").id;
    let before = save(&store, id, 1, false).unwrap();
    let enable = |revision| {
        let confirmed = Confirmed {
            revision: Revision(revision),
            count: 3,
        };
        store.set_mode(id, RuleMode::Enabled, None, Some(confirmed), 9)
    };
    for revision in [1, 3] {
        assert!(matches!(
            enable(revision),
            Err(RulesStoreError::RevisionConflict { expected, found })
                if expected == Revision(revision) && found == Revision(2)
        ));
        assert_eq!(store.rule(id).unwrap(), before);
    }
    assert_eq!(enable(2).unwrap().mode, RuleMode::Enabled);
}

#[test]
fn a_nul_byte_is_refused_where_text_is_stored() {
    let store = store();
    let id = add(&store, "a").id;
    #[track_caller]
    fn refused<T: std::fmt::Debug>(result: Result<T, RulesStoreError>, expected: StoredColumn) {
        assert!(matches!(
            result.unwrap_err(),
            RulesStoreError::NulByte { column } if column == expected
        ));
    }
    let create = |name: &str, rego: &str| {
        store.create_rule(name, RuleFamily::Job, rego.to_owned(), HASH, None, 1, 1, 1)
    };
    refused(create("b\0", ""), StoredColumn::RuleName);
    refused(create("b", "x\0y"), StoredColumn::SourceRego);
    refused(store.rename_rule(id, "\0", 1), StoredColumn::RuleName);
    refused(
        store.save_revision(id, Revision(1), "\0".to_owned(), HASH, None, false, 1),
        StoredColumn::SourceRego,
    );
    refused(
        store.record_actions(&[NewAction {
            kind: ActionKind::RunScript,
            value: ActionValue::Text("a\0".to_owned()),
            ..paused(id, 1, 1)
        }]),
        StoredColumn::ActionValueText,
    );
    // A form is bytes, and takes any.
    store
        .save_revision(
            id,
            Revision(1),
            String::new(),
            HASH,
            Some(vec![0]),
            false,
            1,
        )
        .unwrap();
}

#[test]
fn a_rules_actions_go_in_batches_before_it() {
    let store = store();
    let id = add(&store, "a").id;
    let other = add(&store, "b").id;
    let full = u64::from(PRUNE_BATCH);
    let rows: Vec<NewAction> = (0..full * 2 + 1)
        .flat_map(|job| [paused(id, job, 1), paused(other, job, 1)])
        .collect();
    store.record_actions(&rows).unwrap();
    let writes = store.writes();
    store.delete_rule(id).unwrap();
    // Two full batches, the rest, then the rule.
    assert_eq!(store.writes(), writes + 4);
    assert_eq!(count(&store, "rule_actions", id), 0);
    assert_eq!(count(&store, "rule_actions", other) as u64, full * 2 + 1);
    assert_eq!(order(&store), [other]);
}
