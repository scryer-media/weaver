// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use weaver_server_composition::post_processing::confinement::worked_in;
use weaver_server_composition::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use weaver_server_composition::post_processing::instances::{
    InstanceTrigger, PostProcessingInstancesQueries, ScriptInstanceDraft,
};
use weaver_server_composition::post_processing::model::{
    PostProcessingSettings, QueueEvent, ScriptKind, ScriptName, ScriptStatus,
};
use weaver_server_composition::post_processing::output::{
    PostProcessingOutputQueries, ScriptRun as RunRecord, ScriptRunFilter,
};
use weaver_server_composition::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_pipeline::SharedPipelineState;
use weaver_server_posting_store::{Settle, UploadCounters, UploadStatus};
use weaver_server_rules_store::{
    ActionResult, Candidate, CandidateState, JobId as RuleJobId, Revision, RuleFamily, RuleId,
    RulesStore, ScriptRun,
};
use weaver_server_settings::settings::model::{Config, SharedConfig};

use super::{Rig, info, known_to_tags, rig, uploads};
use crate::places::MAX_RUNNING;
use crate::{RuleScripts, Scripts, Uploads, rule_id};

const JOB: u64 = 900_001;
const NOBODY: u64 = 900_009;

struct Bench {
    rig: Rig,
    data: tempfile::TempDir,
    uploads: Uploads,
    scripts: Scripts,
    supervisor: PathBuf,
    rule: RuleId,
}

fn config(data: &std::path::Path) -> SharedConfig {
    Arc::new(tokio::sync::RwLock::new(Config {
        upload_cap: None,
        seeding: None,
        torrent: Default::default(),
        posting: Default::default(),
        data_dir: data.to_string_lossy().into_owned(),
        intermediate_dir: None,
        complete_dir: None,
        servers: vec![],
        categories: vec![],
        retry: None,
        bandwidth: Default::default(),
        cleanup_after_extract: None,
        delete_failed_job_files: None,
        history_retention_days: None,
        propagation_delay_secs: None,
        max_concurrent_nzbs: None,
        watch_folder: Default::default(),
        duplicate_policy: Default::default(),
        direct_store: None,
        delivery_naming: None,
        hardware_profile: None,
        metrics: Default::default(),
        config_path: None,
    }))
}

// Scripts over a queue of one job and the real torrent service, one rule in
// the store.
async fn bench() -> Bench {
    let rig = rig().await;
    let data = tempfile::tempdir().unwrap();
    let db = &rig.db;
    db.initialize_post_processing_script_directory(data.path(), None)
        .unwrap();
    db.save_post_processing_settings(&PostProcessingSettings {
        execution_enabled: true,
        ..Default::default()
    })
    .unwrap();
    known_to_tags(db, JOB);
    // Of the data directory a confined script may write `harness` alone.
    let supervisor = db.tag_reporting_queue_script_for_test(&data.path().join("harness"));
    let rule = RulesStore::new(db.clone())
        .create_rule(
            "Tidy up",
            RuleFamily::Job,
            "pause if false".to_owned(),
            [0; 32],
            None,
            100,
            0,
            1,
        )
        .unwrap()
        .id;
    let uploads = uploads(db, data.path(), true).await;
    let scripts = started(&rig, data.path(), &uploads, &supervisor);
    Bench {
        rig,
        data,
        uploads,
        scripts,
        supervisor,
        rule,
    }
}

// The scripts as a server starts them, its queue of the one job.
fn started(rig: &Rig, data: &Path, uploads: &Uploads, supervisor: &Path) -> Scripts {
    let mut job = info(JOB);
    job.output_dir = Some(data.to_string_lossy().into_owned());
    Scripts::with_supervisor(
        SharedPipelineState::new(weaver_server_composition::PipelineMetrics::new(), vec![job]),
        Some(rig.torrents.clone()),
        Some(uploads.clone()),
        rig.db.clone(),
        config(data),
        Some(supervisor.to_owned()),
    )
}

// The matches `runs` come of, acted on.
fn acted(runs: &[ScriptRun]) -> Vec<Candidate> {
    runs.iter()
        .map(|run| Candidate {
            rule_id: run.rule,
            job_id: run.job,
            revision: Revision(1),
            state: CandidateState::Acted,
            first_match_ms: 1,
            due_ms: None,
        })
        .collect()
}

// What `runs` are answered.
async fn asked(scripts: &Scripts, runs: Vec<ScriptRun>) -> Vec<ActionResult> {
    let acted = acted(&runs);
    scripts.run(runs, acted).await
}

impl Bench {
    // The scripts of a server started after this one.
    fn restarted(&self) -> Scripts {
        started(&self.rig, self.data.path(), &self.uploads, &self.supervisor)
    }

    // How the jobs the rule matches stand.
    fn matches(&self) -> Vec<(RuleJobId, CandidateState)> {
        RulesStore::new(self.rig.db.clone())
            .candidates_page(self.rule, None, 200)
            .unwrap()
            .into_iter()
            .map(|row| (row.job_id, row.state))
            .collect()
    }

    // The runs stored, in order.
    fn stored(&self) -> Vec<ScriptRun> {
        let store = RulesStore::new(self.rig.db.clone());
        store.script_runs(200).unwrap()
    }

    fn script(&self, body: &str) -> ScriptName {
        let path = self
            .rig
            .db
            .post_processing_script_directory()
            .unwrap()
            .join("rule.sh");
        fs::write(&path, body).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        ScriptName::new("rule.sh").unwrap()
    }

    fn instance(&self, trigger: InstanceTrigger, enabled: bool) -> Arc<str> {
        let script = self.script("#!/bin/sh\nexit 0\n");
        let mut draft = ScriptInstanceDraft::new(script, trigger);
        draft.enabled = enabled;
        self.rig.db.create_script_instance(draft).unwrap().id.into()
    }

    // An instance of a script that writes its job and rule to a pipe, waits to
    // be let go by another, and writes a last word to the first.
    fn held(&self) -> (Arc<str>, PathBuf, PathBuf) {
        let (ready, release) = (
            self.data.path().join("harness/ready"),
            self.data.path().join("harness/release"),
        );
        let made = std::process::Command::new("mkfifo")
            .arg(&ready)
            .arg(&release)
            .status()
            .unwrap();
        assert!(made.success());
        let id = self.instance(InstanceTrigger::Rule, true);
        self.script(&format!(
            "#!/bin/sh\nprintf '%s %s %s' \"$WEAVER_JOB_ID\" \"$WEAVER_RULE_ID\" \"$WEAVER_RULE_NAME\" > '{0}'\n\
             IFS= read -r gate < '{1}'\nprintf ended > '{0}'\n",
            ready.display(),
            release.display()
        ));
        (id, ready, release)
    }

    fn ask(&self, job: RuleJobId, instance_id: &Arc<str>) -> ScriptRun {
        ScriptRun {
            job,
            rule: self.rule,
            instance_id: Arc::clone(instance_id),
        }
    }

    // What one run alone is answered.
    async fn run(&self, job: RuleJobId, instance_id: &Arc<str>) -> ActionResult {
        let answers = asked(&self.scripts, vec![self.ask(job, instance_id)]).await;
        assert_eq!(answers.len(), 1);
        answers[0]
    }

    fn runs(&self) -> Vec<RunRecord> {
        self.rig
            .db
            .script_runs(
                ScriptRunFilter {
                    kind: Some(ScriptKind::Rule),
                    ..Default::default()
                },
                None,
                10,
            )
            .unwrap()
    }
}

// What the script writes next. Opening the pipe waits for it.
async fn told(ready: &std::path::Path) -> String {
    let ready = ready.to_owned();
    tokio::task::spawn_blocking(move || fs::read_to_string(ready).unwrap())
        .await
        .unwrap()
}

use ActionResult::{Applied, Failed, JobGone, NotApplicable};

// The script is held until the answer is in and what it was told is read.
#[tokio::test]
async fn a_script_is_answered_for_before_it_ends() {
    let bench = bench().await;
    let torrent = rule_id(bench.rig.add("a torrent").await);
    let (id, ready, release) = bench.held();
    for job in [RuleJobId(JOB), torrent] {
        assert_eq!(bench.run(job, &id).await, Applied);
        assert_eq!(
            told(&ready).await,
            format!("{} {} Tidy up", job.0, bench.rule.0)
        );
        let release = release.clone();
        tokio::task::spawn_blocking(move || fs::write(release, "go\n").unwrap())
            .await
            .unwrap();
        assert_eq!(told(&ready).await, "ended");
    }
}

// An upload's script is told of an upload, in Weaver's own variables alone.
#[tokio::test]
async fn an_uploads_script_is_told_of_the_upload() {
    let bench = bench().await;
    let folder = bench.data.path().join("files");
    fs::create_dir(&folder).unwrap();
    let folder = folder.canonicalize().unwrap();
    let store = bench.uploads.posting.store();
    let mut job = super::new_upload(super::UploadKind::Usenet, "a post");
    let job_dir = folder.to_string_lossy().into_owned();
    job.base_dir = job_dir.clone();
    job.tags = vec!["hd".to_owned(), "seen".to_owned()];
    let post = store.create(job).unwrap();
    store
        .settle(
            post,
            Settle {
                status: UploadStatus::Posted,
                settled_at: 1_767_000_090_000,
                counters: UploadCounters::default(),
                totals: None,
                error: None,
                failure: None,
                nzb: Some(("/data/a post.nzb".to_owned(), 9, [0; 32])),
            },
        )
        .unwrap();
    let make = bench.uploads.make_in("a torrent", &job_dir).0;
    let ready = bench.data.path().join("harness/ready");
    let made = std::process::Command::new("mkfifo").arg(&ready).status();
    assert!(made.unwrap().success());
    let id = bench.instance(InstanceTrigger::Rule, true);
    let script = |tell: &str| {
        bench.script(&format!("#!/bin/sh\n{tell} > '{}'\n", ready.display()));
    };

    script("{ pwd -P; env; }");
    let run = |job| bench.run(RuleJobId(job), &id);
    assert_eq!(run(post).await, Applied);
    let said = told(&ready).await;
    let (cwd, env) = said.split_once('\n').unwrap();
    let data_dir = bench.data.path().canonicalize().unwrap();
    assert!(worked_in(Path::new(cwd), &folder, &data_dir), "{cwd}");
    let folder = folder.to_str().unwrap();
    let read = |name: &str| {
        env.lines()
            .filter_map(|line| line.split_once('='))
            .find_map(|(key, value)| (key == name).then_some(value))
    };
    let (post_id, rule) = (post.to_string(), bench.rule.0.to_string());
    for (name, value) in [
        ("WEAVER_JOB_ID", post_id.as_str()),
        ("WEAVER_JOB_NAME", "a post"),
        ("WEAVER_DIRECTORY", folder),
        ("WEAVER_TRIGGER", "rule"),
        ("WEAVER_RULE_ID", &rule),
        ("WEAVER_RULE_NAME", "Tidy up"),
        ("WEAVER_UPLOAD_KIND", "usenet"),
        ("WEAVER_UPLOAD_STATUS", "posted"),
        ("WEAVER_UPLOAD_NZB", "/data/a post.nzb"),
        ("WEAVER_TAGS", "hd,seen"),
    ] {
        assert_eq!(read(name), Some(value), "{name}");
    }
    assert_eq!(read("WEAVER_CATEGORY"), None);
    let foreign = |line: &&str| line.starts_with("NZBNA_") || line.starts_with("NZBPP_");
    assert_eq!(env.lines().find(foreign), None);

    // A torrent job has no NZB, and this one no tags.
    assert_eq!(run(make).await, Applied);
    let said = told(&ready).await;
    assert!(said.contains("\nWEAVER_UPLOAD_KIND=torrent\n"), "{said}");
    assert!(!said.contains("WEAVER_UPLOAD_NZB"), "{said}");
    assert!(said.contains("\nWEAVER_TAGS=\n"), "{said}");
}

#[tokio::test]
async fn a_stop_cancels_a_script_that_runs() {
    let bench = bench().await;
    let (id, ready, _release) = bench.held();
    assert_eq!(bench.run(RuleJobId(JOB), &id).await, Applied);
    told(&ready).await;
    bench.scripts.stop().await;
    let runs = bench.runs();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].result.status, ScriptStatus::Cancelled);
    assert_eq!(
        bench.run(RuleJobId(JOB), &id).await,
        Failed,
        "nothing is started after a stop"
    );
    assert_eq!(bench.runs().len(), 1);
}

#[tokio::test]
async fn what_cannot_run_is_refused_at_once() {
    let bench = bench().await;
    let rule = bench.instance(InstanceTrigger::Rule, true);
    let off = bench.instance(InstanceTrigger::Rule, false);
    let queue = bench.instance(InstanceTrigger::Queue(QueueEvent::NzbDownloaded), true);
    let torrent = rule_id(bench.rig.add("a torrent").await);
    for (job, instance, answer) in [
        (RuleJobId(NOBODY), &rule, JobGone),
        (RuleJobId(JOB), &off, NotApplicable),
        (RuleJobId(JOB), &queue, NotApplicable),
        (RuleJobId(JOB), &"nope".into(), NotApplicable),
        (torrent, &off, NotApplicable),
    ] {
        assert_eq!(bench.run(job, instance).await, answer, "{job:?} {instance}");
    }
    assert!(bench.runs().is_empty());
}

// However many uploads one call names, they are read in one statement, and
// each run is answered at its place.
#[tokio::test]
async fn the_uploads_of_one_call_are_read_together() {
    let bench = bench().await;
    let on = bench.instance(InstanceTrigger::Rule, true);
    let off = bench.instance(InstanceTrigger::Rule, false);
    let posts = ["one", "two", "three"].map(|name| rule_id(bench.uploads.post(name)));
    let store = bench.uploads.posting.store();
    // Refused, so none is under way to read anything.
    bench.scripts.stop().await;
    let before = store.reads();
    let answers = asked(
        &bench.scripts,
        vec![
            bench.ask(posts[0], &on),
            bench.ask(RuleJobId(NOBODY), &on),
            bench.ask(posts[1], &off),
            bench.ask(RuleJobId(JOB), &off),
            bench.ask(posts[2], &on),
            bench.ask(posts[0], &off),
        ],
    )
    .await;
    assert_eq!(
        answers,
        [
            Failed,
            JobGone,
            NotApplicable,
            NotApplicable,
            Failed,
            NotApplicable
        ]
    );
    assert_eq!(store.reads(), before + 1);
}

// A run still waiting when the server ends is made by the next one, and those
// that began are not made again. The same run asked for twice waits once.
#[tokio::test]
async fn a_run_that_waits_outlasts_a_restart() {
    let bench = bench().await;
    let harness = bench.data.path().join("harness");
    // A script works in its job's folder, which has to be there.
    let folder = bench.data.path().to_str().unwrap();
    let running: Vec<RuleJobId> = (0..MAX_RUNNING)
        .map(|n| rule_id(bench.uploads.make_in(&format!("torrent {n}"), folder)))
        .collect();
    let waiting = RuleJobId(JOB);
    let ready = |job: RuleJobId| harness.join(format!("ready-{}", job.0));
    let made = std::process::Command::new("mkfifo")
        .args(running.iter().chain([&waiting]).map(|job| ready(*job)))
        .arg(harness.join("release"))
        .status();
    assert!(made.unwrap().success());
    let id = bench.instance(InstanceTrigger::Rule, true);
    bench.script(&format!(
        "#!/bin/sh\nprintf '%s' \"$WEAVER_RULE_NAME\" > '{0}/ready-'\"$WEAVER_JOB_ID\"\n\
         IFS= read -r gate < '{0}/release'\n",
        harness.display()
    ));

    let runs = running.iter().map(|job| bench.ask(*job, &id)).collect();
    assert_eq!(asked(&bench.scripts, runs).await, [Applied; MAX_RUNNING]);
    for job in &running {
        assert_eq!(told(&ready(*job)).await, "Tidy up");
    }
    for _ in 0..2 {
        assert_eq!(bench.run(waiting, &id).await, Applied);
    }
    assert_eq!(bench.stored(), [bench.ask(waiting, &id)]);
    // What was accepted is acted on, whenever the server ends.
    let mut matches: Vec<_> = running.iter().chain([&waiting]).copied().collect();
    matches.sort_unstable();
    assert_eq!(
        bench.matches(),
        matches
            .into_iter()
            .map(|job| (job, CandidateState::Acted))
            .collect::<Vec<_>>()
    );

    bench.scripts.stop().await;
    assert_eq!(bench.stored(), [bench.ask(waiting, &id)]);
    assert_eq!(bench.runs().len(), MAX_RUNNING);

    let next = bench.restarted();
    next.recover().await;
    assert_eq!(told(&ready(waiting)).await, "Tidy up");
    assert!(bench.stored().is_empty());
    next.stop().await;
    assert_eq!(bench.runs().len(), MAX_RUNNING + 1);
}

// A run whose job or script is gone by the next start is dropped.
#[tokio::test]
async fn a_run_that_cannot_be_made_after_a_restart_is_dropped() {
    let bench = bench().await;
    let on = bench.instance(InstanceTrigger::Rule, true);
    let off = bench.instance(InstanceTrigger::Rule, false);
    let runs = [
        bench.ask(RuleJobId(NOBODY), &on),
        bench.ask(RuleJobId(JOB), &off),
        bench.ask(RuleJobId(JOB), &"nope".into()),
    ];
    RulesStore::new(bench.rig.db.clone())
        .take_script_runs(&runs, &acted(&runs))
        .unwrap();
    bench.restarted().recover().await;
    assert!(bench.stored().is_empty());
    assert!(bench.runs().is_empty());
}

// A rule deleted before its script was stored has nothing to run.
#[tokio::test]
async fn a_rule_that_is_gone_runs_nothing() {
    let bench = bench().await;
    let id = bench.instance(InstanceTrigger::Rule, true);
    let run = ScriptRun {
        rule: RuleId(bench.rule.0 + 1),
        ..bench.ask(RuleJobId(JOB), &id)
    };
    assert_eq!(asked(&bench.scripts, vec![run]).await, [NotApplicable]);
    bench.scripts.stop().await;
    assert!(bench.runs().is_empty());
    assert!(bench.matches().is_empty());
}
