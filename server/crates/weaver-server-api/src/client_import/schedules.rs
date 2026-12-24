// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a client does on a schedule, as Weaver's schedules and script jobs do
//! it.

use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use async_graphql::Result;
use weaver_server_core::Database;
use weaver_server_core::bandwidth::{
    PruneFiles, QuotaTarget, ScheduleAction, ScheduleEntry, SpeedLimitChange, SpeedTarget, Weekday,
};
use weaver_server_core::post_processing::instances::{InstanceTrigger, ScriptInstance};
use weaver_server_core::post_processing::model::ScriptName;
use weaver_server_import::{
    ImportedSchedule, ImportedScheduleAction, ImportedScript, ImportedServerRef, ImportedTime,
    ImportedWeekday, ScriptTrigger,
};

use super::apply::{script_job, store_refusal};
use super::script_names::{ScriptAt, ScriptNames};
use super::types::{
    ImportRefusalCode, ImportScheduleAction, ImportSchedulePreview, ImportScheduleState,
    ImportSectionResult,
};
use crate::schema::post_processing_mutation::store_script_instance;
use crate::schema::servers_mutation::ServerIdentity;

/// Most times one schedule has.
const MAX_ENTRY_TIMES: usize = 24;
/// Most run times one script job has.
const MAX_JOB_TIMES: usize = 96;

/// An hour and a minute.
type Clock = (u8, u8);
/// In order, and empty for every day.
type Days = Vec<Weekday>;

/// The ids of the saved servers.
pub(super) type ServerIds = HashMap<ServerIdentity, u32>;

/// What one schedule of the config is here.
enum Task<'a> {
    Rule(ScheduleAction),
    /// The limits set, where null lifts one.
    Limits {
        download: Option<Option<u64>>,
        upload: Option<Option<u64>>,
    },
    Server {
        server: &'a ImportedServerRef,
        active: bool,
    },
    Script(&'a str),
    /// No schedule of Weaver's does the same.
    Nothing,
}

/// One thing at one time: a schedule of the config, or two that set the
/// download and the upload limit at the same moment.
struct Planned<'a> {
    days: Days,
    time: ImportedTime,
    enabled: bool,
    task: Task<'a>,
    /// What stands for it when it is refused.
    label: &'a str,
    /// The places in the config's schedules.
    from: Vec<usize>,
}

impl Planned<'_> {
    /// The rows of the preview it has at each of its times. What is saved is
    /// counted in these.
    fn rows_per_time(&self) -> u32 {
        self.from.len() as u32
    }

    fn row_count(&self) -> u32 {
        clocks(self.time).len() as u32 * self.rows_per_time()
    }
}

fn planned(schedules: &[ImportedSchedule]) -> Vec<Planned<'_>> {
    let mut planned: Vec<Planned<'_>> = Vec::with_capacity(schedules.len());
    // The limits of one moment that wait for their other half.
    let mut halves = HashMap::new();
    for (place, schedule) in schedules.iter().enumerate() {
        let days = canonical(schedule.days.iter().copied().map(weekday));
        let (task, label) = task(&schedule.action);
        if let Task::Limits { download, upload } = task {
            let moment = (days.clone(), schedule.time, schedule.enabled);
            let other = halves.remove(&(moment.clone(), download.is_none()));
            if let Some(at) = other
                && let Some(first) = planned.get_mut::<usize>(at)
                && let Task::Limits {
                    download: first_download,
                    upload: first_upload,
                } = &mut first.task
            {
                *first_download = first_download.or(download);
                *first_upload = first_upload.or(upload);
                first.from.push(place);
                continue;
            }
            halves.insert((moment, download.is_some()), planned.len());
        }
        planned.push(Planned {
            days,
            time: schedule.time,
            enabled: schedule.enabled,
            task,
            label,
            from: vec![place],
        });
    }
    planned
}

/// The one place a client's scheduled action becomes Weaver's.
fn task(action: &ImportedScheduleAction) -> (Task<'_>, &str) {
    let quota = |enabled| {
        Task::Rule(ScheduleAction::SetQuotaMetering {
            enabled,
            target: QuotaTarget::AllEgresses,
        })
    };
    match action {
        ImportedScheduleAction::PauseDownload => {
            (Task::Rule(ScheduleAction::Pause), "pause downloads")
        }
        ImportedScheduleAction::ResumeDownload => {
            (Task::Rule(ScheduleAction::Resume), "resume downloads")
        }
        ImportedScheduleAction::PauseAll => (Task::Rule(ScheduleAction::PauseAll), "pause all"),
        ImportedScheduleAction::ResumeAll => (Task::Rule(ScheduleAction::Resume), "resume all"),
        ImportedScheduleAction::PausePostProcessing => (
            Task::Rule(ScheduleAction::PausePostProcessing),
            "pause post-processing",
        ),
        ImportedScheduleAction::ResumePostProcessing => (
            Task::Rule(ScheduleAction::ResumePostProcessing),
            "resume post-processing",
        ),
        ImportedScheduleAction::PauseWatchFolder => (
            Task::Rule(ScheduleAction::PauseWatchFolderScanning),
            "pause watch folder",
        ),
        ImportedScheduleAction::ResumeWatchFolder => (
            Task::Rule(ScheduleAction::ResumeWatchFolderScanning),
            "resume watch folder",
        ),
        ImportedScheduleAction::DownloadLimit(rate) => (
            Task::Limits {
                download: Some(*rate),
                upload: None,
            },
            "download limit",
        ),
        ImportedScheduleAction::UploadLimit(rate) => (
            Task::Limits {
                download: None,
                upload: Some(*rate),
            },
            "upload limit",
        ),
        ImportedScheduleAction::ServerOn(server) => (
            Task::Server {
                server,
                active: true,
            },
            &server.name,
        ),
        ImportedScheduleAction::ServerOff(server) => (
            Task::Server {
                server,
                active: false,
            },
            &server.name,
        ),
        ImportedScheduleAction::RunScript(script) => (Task::Script(script), script),
        ImportedScheduleAction::QuotaOn => (quota(true), "quota on"),
        ImportedScheduleAction::QuotaOff => (quota(false), "quota off"),
        ImportedScheduleAction::RemoveFailed => (
            Task::Rule(ScheduleAction::PruneHistory {
                failed: Some(PruneFiles { delete_files: true }),
                completed: None,
                cancelled: None,
            }),
            "remove failed",
        ),
        ImportedScheduleAction::RemoveCompleted => (
            Task::Rule(ScheduleAction::PruneHistory {
                failed: None,
                completed: Some(PruneFiles {
                    delete_files: false,
                }),
                cancelled: None,
            }),
            "remove completed",
        ),
        ImportedScheduleAction::ScanWatchFolder => (Task::Nothing, "scan watch folder"),
        ImportedScheduleAction::FetchFeeds => (Task::Nothing, "fetch feeds"),
    }
}

const fn weekday(day: ImportedWeekday) -> Weekday {
    match day {
        ImportedWeekday::Monday => Weekday::Mon,
        ImportedWeekday::Tuesday => Weekday::Tue,
        ImportedWeekday::Wednesday => Weekday::Wed,
        ImportedWeekday::Thursday => Weekday::Thu,
        ImportedWeekday::Friday => Weekday::Fri,
        ImportedWeekday::Saturday => Weekday::Sat,
        ImportedWeekday::Sunday => Weekday::Sun,
    }
}

fn canonical(days: impl Iterator<Item = Weekday>) -> Days {
    let days: BTreeSet<Weekday> = days.collect();
    if days.len() == Weekday::ALL.len() {
        return Days::new();
    }
    days.into_iter().collect()
}

fn clocks(time: ImportedTime) -> Vec<Clock> {
    match time {
        ImportedTime::At { hour, minute } => vec![(hour, minute)],
        ImportedTime::EveryHour { minute } => (0..24).map(|hour| (hour, minute)).collect(),
    }
}

fn clock_text((hour, minute): Clock) -> String {
    format!("{hour:02}:{minute:02}")
}

/// A time as a script job has it.
fn job_time(time: ImportedTime) -> String {
    match time {
        ImportedTime::At { hour, minute } => clock_text((hour, minute)),
        ImportedTime::EveryHour { minute } => format!("*:{minute:02}"),
    }
}

/// Schedules by when they are in force.
#[derive(Default)]
struct ByMoment(HashMap<Days, HashMap<Clock, Vec<ScheduleAction>>>);

impl ByMoment {
    fn of(entries: &[ScheduleEntry]) -> Self {
        let mut found = Self::default();
        for entry in entries {
            let days = canonical(entry.days.iter().copied());
            for clock in entry_clocks(entry) {
                found.add(&days, clock, &entry.action);
            }
        }
        found
    }

    fn has(&self, days: &Days, clock: Clock, action: &ScheduleAction) -> bool {
        self.0
            .get(days)
            .and_then(|clocks| clocks.get(&clock))
            .is_some_and(|actions| actions.contains(action))
    }

    fn add(&mut self, days: &Days, clock: Clock, action: &ScheduleAction) {
        self.0
            .entry(days.clone())
            .or_default()
            .entry(clock)
            .or_default()
            .push(action.clone());
    }
}

fn entry_clocks(entry: &ScheduleEntry) -> Vec<Clock> {
    if let Some(minute) = entry.every_hour_at_minute {
        return clocks(ImportedTime::EveryHour { minute });
    }
    let written = if entry.times.is_empty() {
        std::slice::from_ref(&entry.time)
    } else {
        &entry.times
    };
    written
        .iter()
        .filter_map(|time| {
            let (hour, minute) = time.split_once(':')?;
            Some((hour.parse().ok()?, minute.parse().ok()?))
        })
        .collect()
}

/// The script jobs a schedule starts, by script and days.
struct ScheduledJobs<'a>(HashMap<(&'a str, &'a [Weekday]), BTreeSet<&'a str>>);

impl<'a> ScheduledJobs<'a> {
    fn of(jobs: &'a [ScriptInstance]) -> Self {
        let mut found: HashMap<_, BTreeSet<_>> = HashMap::new();
        for job in jobs {
            if job.trigger == InstanceTrigger::Schedule {
                found
                    .entry((job.script.as_str(), job.schedule.days.as_slice()))
                    .or_default()
                    .extend(job.schedule.times.iter().map(String::as_str));
            }
        }
        Self(found)
    }

    fn has(&self, script: &str, days: &[Weekday], time: &str) -> bool {
        self.0
            .get(&(script, days))
            .is_some_and(|times| times.contains(time))
    }
}

/// The script jobs there are, by name.
pub(super) struct NamedJobs(HashMap<String, JobKinds>);

#[derive(Default)]
struct JobKinds {
    /// One that a schedule with run times starts.
    timed: bool,
    other: bool,
}

/// How much of a script the script jobs there are stand for.
pub(super) enum Covered {
    No,
    /// Only what a schedule starts.
    Schedule,
    Whole,
}

impl NamedJobs {
    pub(super) fn of(jobs: &[ScriptInstance]) -> Self {
        let mut found: HashMap<String, JobKinds> = HashMap::new();
        for job in jobs {
            let kinds = found.entry(job.name.clone()).or_default();
            if job.trigger == InstanceTrigger::Schedule && !job.schedule.times.is_empty() {
                kinds.timed = true;
            } else {
                kinds.other = true;
            }
        }
        Self(found)
    }

    /// A job for a script's schedules is no job for what else runs it.
    pub(super) fn cover(&self, script: &ImportedScript) -> Covered {
        // One that downloads run too is named for every category or for some.
        let only_scheduled = !script.is_default
            && script.categories.is_empty()
            && !script.triggers.is_empty()
            && script
                .triggers
                .iter()
                .all(|trigger| *trigger == ScriptTrigger::Scheduler);
        match self.0.get(&script.file_name) {
            None => Covered::No,
            Some(kinds) if kinds.other || only_scheduled => Covered::Whole,
            Some(_) => Covered::Schedule,
        }
    }
}

/// Whether anything of the config's schedules makes a script job.
pub(super) fn run_scripts(schedules: &[ImportedSchedule]) -> bool {
    schedules
        .iter()
        .any(|schedule| matches!(task(&schedule.action).0, Task::Script(_)))
}

/// What is saved, for the preview.
pub(super) struct SavedParts<'a> {
    pub servers: &'a ServerIds,
    pub schedules: &'a [ScheduleEntry],
    pub jobs: &'a [ScriptInstance],
}

/// A row for each schedule, in the state it has once the config's other parts
/// are saved.
pub(super) fn rows(
    schedules: &[ImportedSchedule],
    identities: &[ServerIdentity],
    saved: &SavedParts<'_>,
    script_at: impl Fn(&str) -> ScriptAt,
) -> Vec<ImportSchedulePreview> {
    let rules = ByMoment::of(saved.schedules);
    let jobs = ScheduledJobs::of(saved.jobs);
    let mut found: Vec<(usize, Clock, ImportSchedulePreview)> = Vec::new();
    for item in planned(schedules) {
        let resolved = resolve(&item.task, identities, saved.servers);
        for clock in clocks(item.time) {
            let state = match &resolved {
                Resolved::Rule(action) if rules.has(&item.days, clock, action) => {
                    ImportScheduleState::AlreadySaved
                }
                Resolved::Rule(_) | Resolved::ServerToSave => ImportScheduleState::CanAdd,
                Resolved::NoServer => ImportScheduleState::ServerNotSaved,
                Resolved::Nothing => ImportScheduleState::NoWeaverAction,
                Resolved::Script(script) => {
                    if jobs.has(script, &item.days, &job_time(item.time)) {
                        ImportScheduleState::AlreadySaved
                    } else {
                        script_at(script).into()
                    }
                }
            };
            for &place in &item.from {
                let (action, detail) = shown(&schedules[place].action);
                found.push((
                    place,
                    clock,
                    ImportSchedulePreview {
                        days: item
                            .days
                            .iter()
                            .map(|day| day.as_str().to_owned())
                            .collect(),
                        time: clock_text(clock),
                        enabled: item.enabled,
                        action,
                        detail,
                        state,
                    },
                ));
            }
        }
    }
    found.sort_by_key(|(place, clock, _)| (*place, *clock));
    found.into_iter().map(|(_, _, row)| row).collect()
}

fn shown(action: &ImportedScheduleAction) -> (ImportScheduleAction, Option<String>) {
    let rate = |rate: &Option<u64>| rate.map(|rate| rate.to_string());
    match action {
        ImportedScheduleAction::PauseDownload => (ImportScheduleAction::PauseDownload, None),
        ImportedScheduleAction::ResumeDownload => (ImportScheduleAction::ResumeDownload, None),
        ImportedScheduleAction::PausePostProcessing => {
            (ImportScheduleAction::PausePostProcessing, None)
        }
        ImportedScheduleAction::ResumePostProcessing => {
            (ImportScheduleAction::ResumePostProcessing, None)
        }
        ImportedScheduleAction::DownloadLimit(limit) => {
            (ImportScheduleAction::DownloadLimit, rate(limit))
        }
        ImportedScheduleAction::UploadLimit(limit) => {
            (ImportScheduleAction::UploadLimit, rate(limit))
        }
        ImportedScheduleAction::ServerOn(server) => {
            (ImportScheduleAction::ServerOn, Some(server.name.clone()))
        }
        ImportedScheduleAction::ServerOff(server) => {
            (ImportScheduleAction::ServerOff, Some(server.name.clone()))
        }
        ImportedScheduleAction::PauseAll => (ImportScheduleAction::PauseAll, None),
        ImportedScheduleAction::ResumeAll => (ImportScheduleAction::ResumeAll, None),
        ImportedScheduleAction::PauseWatchFolder => (ImportScheduleAction::PauseWatchFolder, None),
        ImportedScheduleAction::ResumeWatchFolder => {
            (ImportScheduleAction::ResumeWatchFolder, None)
        }
        ImportedScheduleAction::ScanWatchFolder => (ImportScheduleAction::ScanWatchFolder, None),
        ImportedScheduleAction::FetchFeeds => (ImportScheduleAction::FetchFeeds, None),
        ImportedScheduleAction::RunScript(script) => {
            (ImportScheduleAction::RunScript, Some(script.clone()))
        }
        ImportedScheduleAction::QuotaOn => (ImportScheduleAction::QuotaOn, None),
        ImportedScheduleAction::QuotaOff => (ImportScheduleAction::QuotaOff, None),
        ImportedScheduleAction::RemoveFailed => (ImportScheduleAction::RemoveFailed, None),
        ImportedScheduleAction::RemoveCompleted => (ImportScheduleAction::RemoveCompleted, None),
    }
}

/// A task once it is known which servers are saved.
enum Resolved<'a> {
    Rule(ScheduleAction),
    Script(&'a str),
    /// The config has the server, and it is not saved.
    ServerToSave,
    NoServer,
    Nothing,
}

fn resolve<'a>(task: &Task<'a>, identities: &[ServerIdentity], saved: &ServerIds) -> Resolved<'a> {
    match task {
        Task::Rule(action) => Resolved::Rule(action.clone()),
        Task::Limits { download, upload } => Resolved::Rule(ScheduleAction::SpeedLimit {
            limits: vec![SpeedLimitChange {
                target: SpeedTarget::Global,
                bytes_per_sec: download.flatten(),
                upload_bytes_per_sec: upload.flatten(),
            }],
        }),
        Task::Script(script) => Resolved::Script(script),
        Task::Nothing => Resolved::Nothing,
        Task::Server { server, active } => {
            match server.server.and_then(|place| identities.get(place)) {
                None => Resolved::NoServer,
                Some(identity) => match saved.get(identity) {
                    None => Resolved::ServerToSave,
                    Some(id) => Resolved::Rule(ScheduleAction::SetServerActive {
                        server_id: *id,
                        active: *active,
                    }),
                },
            }
        }
    }
}

/// The times of one new schedule.
struct NewRule {
    days: Days,
    enabled: bool,
    action: ScheduleAction,
    clocks: BTreeSet<Clock>,
}

/// The schedules to add to the saved ones. Script jobs are not among them.
pub(super) fn new_entries(
    schedules: &[ImportedSchedule],
    identities: &[ServerIdentity],
    servers: &ServerIds,
    saved: &[ScheduleEntry],
    result: &mut ImportSectionResult,
) -> Vec<ScheduleEntry> {
    let saved = ByMoment::of(saved);
    // One that is on and one that is off are both kept.
    let (mut on, mut off) = (ByMoment::default(), ByMoment::default());
    let mut rules: Vec<NewRule> = Vec::new();
    for item in planned(schedules) {
        let mut refuse = |code| {
            for _ in 0..item.row_count() {
                result.refuse(item.label, code);
            }
        };
        let action = match resolve(&item.task, identities, servers) {
            Resolved::Rule(action) => action,
            Resolved::Script(_) => continue,
            Resolved::Nothing => {
                refuse(ImportRefusalCode::NoWeaverAction);
                continue;
            }
            Resolved::ServerToSave | Resolved::NoServer => {
                refuse(ImportRefusalCode::ServerNotSaved);
                continue;
            }
        };
        let taken = if item.enabled { &mut on } else { &mut off };
        let mut clocks = clocks(item.time);
        clocks.retain(|clock| {
            !saved.has(&item.days, *clock, &action) && !taken.has(&item.days, *clock, &action)
        });
        let new = clocks.len() as u32 * item.rows_per_time();
        result.applied += new;
        result.already_saved += item.row_count() - new;
        if clocks.is_empty() {
            continue;
        }
        for clock in &clocks {
            taken.add(&item.days, *clock, &action);
        }
        // A config has few schedules: at most 256 are compared.
        match rules.iter_mut().find(|rule| {
            rule.enabled == item.enabled && rule.days == item.days && rule.action == action
        }) {
            Some(rule) => rule.clocks.extend(clocks),
            None => rules.push(NewRule {
                days: item.days,
                enabled: item.enabled,
                action,
                clocks: clocks.into_iter().collect(),
            }),
        }
    }
    entries(rules)
}

fn entries(rules: Vec<NewRule>) -> Vec<ScheduleEntry> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let mut entries = Vec::new();
    for rule in rules {
        // A speed limit has one time.
        let most = if matches!(rule.action, ScheduleAction::SpeedLimit { .. }) {
            1
        } else {
            MAX_ENTRY_TIMES
        };
        let times: Vec<String> = rule.clocks.into_iter().map(clock_text).collect();
        for times in times.chunks(most) {
            entries.push(ScheduleEntry {
                id: format!("sched-{now:x}-{:x}", entries.len()),
                enabled: rule.enabled,
                label: String::new(),
                days: rule.days.clone(),
                time: times[0].clone(),
                times: if times.len() > 1 {
                    times.to_vec()
                } else {
                    Vec::new()
                },
                every_hour_at_minute: None,
                action: rule.action.clone(),
            });
        }
    }
    entries
}

/// The run times of one new script job.
struct NewJob<'a> {
    script: &'a str,
    days: Days,
    times: BTreeSet<String>,
    /// The rows of the preview it stands for.
    rows: u32,
}

/// Saves a disabled job for each script the schedules run, and the days it
/// runs on.
pub(super) fn save_jobs(
    db: &Database,
    directory: &Path,
    schedules: &[ImportedSchedule],
    scripts: &[ImportedScript],
    names: &ScriptNames,
    saved: &[ScriptInstance],
    result: &mut ImportSectionResult,
) -> Result<()> {
    let saved = ScheduledJobs::of(saved);
    let mut jobs: Vec<NewJob<'_>> = Vec::new();
    let mut places = HashMap::new();
    for item in planned(schedules) {
        let Task::Script(script) = item.task else {
            continue;
        };
        let time = job_time(item.time);
        let rows = item.row_count();
        if saved.has(script, &item.days, &time) {
            result.already_saved += rows;
            continue;
        }
        let place = *places
            .entry((script, item.days.clone()))
            .or_insert_with(|| {
                jobs.push(NewJob {
                    script,
                    days: item.days,
                    times: BTreeSet::new(),
                    rows: 0,
                });
                jobs.len() - 1
            });
        let job = &mut jobs[place];
        job.times.insert(time);
        job.rows += rows;
    }
    let scripts: HashMap<&str, &ImportedScript> = scripts
        .iter()
        .map(|script| (script.file_name.as_str(), script))
        .collect();
    for job in jobs {
        if let Some(candidates) = names.candidates(job.script) {
            for _ in 0..job.rows {
                result.refuse_ambiguous(job.script, candidates);
            }
            continue;
        }
        match save_job(db, directory, &job, scripts.get(job.script).copied())? {
            None => result.applied += job.rows,
            Some(code) => {
                for _ in 0..job.rows {
                    result.refuse(job.script, code);
                }
            }
        }
    }
    Ok(())
}

/// Why the job is not saved, if it is not.
fn save_job(
    db: &Database,
    directory: &Path,
    job: &NewJob<'_>,
    script: Option<&ImportedScript>,
) -> Result<Option<ImportRefusalCode>> {
    // A name no script can have is a script that is not there.
    let (Some(script), Ok(name)) = (script, ScriptName::new(job.script)) else {
        return Ok(Some(ImportRefusalCode::ScriptMissing));
    };
    let times: Vec<&str> = job.times.iter().map(String::as_str).collect();
    for times in times.chunks(MAX_JOB_TIMES) {
        let draft =
            script_job(script, name.clone(), InstanceTrigger::Schedule).runs_at(&job.days, times);
        if let Err(error) = store_script_instance(db, directory, draft) {
            return store_refusal(error).map(Some);
        }
    }
    Ok(None)
}
