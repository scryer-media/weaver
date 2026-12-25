// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::job_failure::JobFailure;
use crate::pipeline::extraction::ExtractionFailure;
use weaver_graph::recovery::RepairOutcome;
use weaver_graph::slots::AskerId;
use weaver_graph::{ByteRange, Kind, Member, MemberId, Namespace, NodeId, Provenance, Why};

use super::claims::{Claim, ClaimedMember, Delivered, Unarrived, refused};
use super::{
    Delivery, RecoverySummary, RepairSlots, RootJob, SetSummary, Step, drive, failure, shown_status,
};
use crate::jobs::model::{
    DownloadState, JobStatus, PostState, RunState, runtime_lanes_from_status_snapshot,
};
use crate::pipeline::Pipeline;
use crate::pipeline::PipelineEvent;
use crate::pipeline::download::queue::DownloadQueue;
use crate::pipeline::graph::root::phase::{self, RootPhase};
use crate::pipeline::tests::{
    hear_graph_mail, insert_active_job, job_status_for_assert, new_direct_pipeline,
    standalone_job_spec, submit_decoded_segment,
};
use weaver_server_base::jobs::ids::{JobId, NzbFileId};

// A graph job's reads, prepared by the test: a namespace, a summary, and the
// outcomes each repair pass reports. Its phase derives from what the last
// pass ruled, as the job's does from its objects.
struct Prepared {
    namespace: Namespace,
    summary: RecoverySummary,
    outcomes: Vec<Vec<RepairOutcome>>,
    ruled: Vec<RepairOutcome>,
    extracting: bool,
    repairs: usize,
}

impl Prepared {
    fn new(namespace: Namespace, summary: RecoverySummary) -> Self {
        Self {
            namespace,
            summary,
            outcomes: Vec::new(),
            ruled: Vec::new(),
            extracting: false,
            repairs: 0,
        }
    }

    fn repairing_to(mut self, outcomes: Vec<RepairOutcome>) -> Self {
        self.outcomes.push(outcomes);
        self
    }
}

impl RootJob for Prepared {
    fn phase(&self) -> RootPhase {
        let activity = phase::activity(
            self.summary
                .sets
                .iter()
                .enumerate()
                .map(|(at, set)| self.ruled.get(at).copied().or(set.outcome)),
            false,
        );
        RootPhase::derive(false, activity, self.extracting)
    }

    fn namespace(&self, _: NodeId) -> Option<&Namespace> {
        Some(&self.namespace)
    }

    fn recovery_summary(&self) -> RecoverySummary {
        self.summary.clone()
    }

    // Every set over every member: the whole namespace answers for each.
    fn covers(&self, _: NodeId, _: MemberId) -> bool {
        true
    }

    fn repair(&mut self) -> Vec<RepairOutcome> {
        let outcomes = self.outcomes.get(self.repairs).cloned().unwrap_or_default();
        self.repairs += 1;
        self.ruled.clone_from(&outcomes);
        outcomes
    }

    fn unpacked(&self) -> bool {
        false
    }

    fn refusal(&self) -> Option<&ExtractionFailure> {
        None
    }

    fn work_pending(&self) -> bool {
        false
    }

    fn moves_waiting(&self) -> bool {
        false
    }

    fn deliver_names(&mut self) {}
}

// A member: its name, its length, and the runs it holds with how each came.
type MemberRuns<'a> = (&'a str, u64, &'a [(u64, u64, Provenance)]);

// A settled namespace: every member closed.
fn namespace(members: &[MemberRuns]) -> Namespace {
    let mut namespace = Namespace::new();
    for (name, length, runs) in members {
        let id = namespace.announce(name, Some(*length));
        let member = namespace.get_mut(id).unwrap();
        for (start, end, provenance) in *runs {
            member
                .coverage
                .write(ByteRange::new(*start, *end), *provenance);
        }
        member.closed = true;
    }
    namespace
}

fn set(kind: Kind, name: &str) -> SetSummary {
    SetSummary {
        node: NodeId(1),
        kind,
        namespace: NodeId::ROOT,
        name: name.to_string(),
        outcome: None,
        short: None,
    }
}

fn ruled(mut set: SetSummary, outcome: RepairOutcome) -> SetSummary {
    set.outcome = Some(outcome);
    set
}

fn summary(sets: Vec<SetSummary>) -> RecoverySummary {
    RecoverySummary { sets }
}

fn member(namespace: &Namespace, id: u32) -> &Member {
    namespace.get(MemberId(id)).unwrap()
}

// The job as the completion gate sees it once the download pass is over.
fn settle_download_state(pipeline: &mut Pipeline, job_id: JobId) {
    let state = pipeline.jobs.get_mut(&job_id).unwrap();
    state.articles.active_mut().unwrap().download_queue = DownloadQueue::new();
    state.articles.active_mut().unwrap().recovery_queue = DownloadQueue::new();
    state.status = JobStatus::Downloading;
    state.refresh_runtime_lanes_from_status();
}

fn sfv_line_with_crc(name: &str, crc32: u32) -> String {
    format!("{name} {crc32:08x}\n")
}

// A payload and a listing that agrees with it or not.
async fn job_with_a_listing(pipeline: &mut Pipeline, job_id: JobId, agrees: bool) {
    let payload: Vec<u8> = (0..96u32).map(|value| (value % 251) as u8).collect();
    let crc = par2_rs::checksum::crc32(&payload);
    let listed = if agrees { crc } else { crc ^ 0xffff_ffff };
    let listing = sfv_line_with_crc("ember.field.bin", listed).into_bytes();
    let spec = standalone_job_spec(
        "Ember Field",
        &[
            ("ember.field.bin".to_string(), payload.len() as u32),
            ("ember.field.sfv".to_string(), listing.len() as u32),
        ],
    );
    insert_active_job(pipeline, job_id, spec).await;
    let file = |file_index| NzbFileId { job_id, file_index };
    submit_decoded_segment(
        pipeline,
        file(1),
        0,
        0,
        &listing,
        "ember.field.sfv",
        Some(par2_rs::checksum::crc32(&listing)),
    )
    .await;
    submit_decoded_segment(
        pipeline,
        file(0),
        0,
        0,
        &payload,
        "ember.field.bin",
        Some(crc),
    )
    .await;
    hear_graph_mail(pipeline, job_id).await;
}

#[test]
fn each_phase_shows_as_its_status_and_lanes() {
    let lanes = |phase, current: &JobStatus| {
        shown_status(phase, current).map(|status| {
            let (download, post, run) = runtime_lanes_from_status_snapshot(&status);
            (status, download, post, run)
        })
    };
    // A repair that wants more bytes takes the job back to downloading.
    assert_eq!(
        lanes(RootPhase::Downloading, &JobStatus::Repairing),
        Some((
            JobStatus::Downloading,
            DownloadState::Downloading,
            PostState::Idle,
            RunState::Active
        ))
    );
    let lanes = |phase| lanes(phase, &JobStatus::Queued);
    assert_eq!(
        lanes(RootPhase::Verifying),
        Some((
            JobStatus::Verifying,
            DownloadState::Complete,
            PostState::Verifying,
            RunState::Active
        ))
    );
    assert_eq!(
        lanes(RootPhase::Repairing),
        Some((
            JobStatus::Repairing,
            DownloadState::Complete,
            PostState::Repairing,
            RunState::Active
        ))
    );
    assert_eq!(
        lanes(RootPhase::Extracting),
        Some((
            JobStatus::Extracting,
            DownloadState::Complete,
            PostState::Extracting,
            RunState::Active
        ))
    );
    // Done is finalisation's, and a pause or a failure is whoever set it.
    assert_eq!(lanes(RootPhase::Done), None);
    assert_eq!(shown_status(RootPhase::Repairing, &JobStatus::Paused), None);
    assert_eq!(shown_status(RootPhase::Verifying, &JobStatus::Moving), None);
    // No change is no report.
    assert_eq!(
        shown_status(RootPhase::Verifying, &JobStatus::Verifying),
        None
    );
    // A queued job starts downloading at its first dispatch, not here.
    assert_eq!(
        shown_status(RootPhase::Downloading, &JobStatus::Queued),
        None
    );
}

#[test]
fn the_drive_walks_the_phases_the_root_reports() {
    let names = || namespace(&[("ember.bin", 100, &[(0, 100, Provenance::Damaged)])]);
    let damaged = || summary(vec![set(Kind::Par2, "ember.par2")]);
    let mut slots = RepairSlots::default();

    // Repaired: delivered, and the root is done.
    let mut job =
        Prepared::new(names(), damaged()).repairing_to(vec![RepairOutcome::Repaired { slices: 1 }]);
    assert_eq!(drive(&mut job, &mut slots, AskerId(1), 1), Step::Deliver);
    assert_eq!((job.repairs, job.phase()), (1, RootPhase::Done));

    // Waiting on recovery bytes: the root fetches them, and no repair is
    // out until they come.
    let mut job = Prepared::new(names(), damaged()).repairing_to(vec![RepairOutcome::Waiting]);
    assert_eq!(drive(&mut job, &mut slots, AskerId(2), 1), Step::Wait);
    assert_eq!(job.phase(), RootPhase::Downloading);

    // Not ruled yet: the root verifies.
    let job = Prepared::new(names(), damaged());
    assert_eq!(job.phase(), RootPhase::Verifying);

    // An object below the root still producing members holds delivery.
    let mut job = Prepared::new(names(), RecoverySummary::default());
    job.extracting = true;
    assert_eq!(drive(&mut job, &mut slots, AskerId(3), 1), Step::Wait);
    assert_eq!(job.phase(), RootPhase::Extracting);
    assert_eq!(job.repairs, 0, "a settled namespace runs no repair");
}

#[test]
fn a_repair_waiting_on_recovery_yields_its_slot_to_the_next_job() {
    let names = || namespace(&[("ember.bin", 100, &[(0, 100, Provenance::Damaged)])]);
    let damaged = || summary(vec![set(Kind::Par2, "ember.par2")]);
    let mut slots = RepairSlots::default();
    let mut first = Prepared::new(names(), damaged())
        .repairing_to(vec![RepairOutcome::Waiting])
        .repairing_to(vec![RepairOutcome::Waiting])
        .repairing_to(vec![RepairOutcome::Repaired { slices: 1 }]);
    let mut second =
        Prepared::new(names(), damaged()).repairing_to(vec![RepairOutcome::Repaired { slices: 1 }]);

    // Alone, a waiting repair keeps the slot no one else wants.
    assert_eq!(drive(&mut first, &mut slots, AskerId(1), 1), Step::Wait);
    assert_eq!(drive(&mut second, &mut slots, AskerId(2), 1), Step::Wait);
    assert_eq!(second.repairs, 0, "the second queues behind the holder");

    // Waiting again with someone queued, it hands the slot over.
    assert_eq!(drive(&mut first, &mut slots, AskerId(1), 1), Step::Wait);
    assert_eq!(slots.take_woken(), vec![AskerId(2)]);
    assert_eq!(drive(&mut second, &mut slots, AskerId(2), 1), Step::Deliver);
    assert_eq!(slots.take_woken(), vec![AskerId(1)]);
    assert_eq!(drive(&mut first, &mut slots, AskerId(1), 1), Step::Deliver);
    assert_eq!(first.repairs, 3);
}

#[test]
fn claims_read_complete_damaged_and_missing_off_the_namespace() {
    let names = namespace(&[
        ("ember.bin", 100, &[(0, 100, Provenance::Fresh)]),
        (
            "ember.rebuilt",
            100,
            &[(0, 50, Provenance::Fresh), (50, 100, Provenance::Repaired)],
        ),
        (
            "ember.marked",
            100,
            &[(0, 60, Provenance::Fresh), (60, 100, Provenance::Damaged)],
        ),
        ("ember.short", 100, &[(0, 30, Provenance::Fresh)]),
    ]);
    assert_eq!(Claim::of(member(&names, 0)), Claim::Complete);
    assert_eq!(Claim::of(member(&names, 1)), Claim::Complete);
    assert_eq!(Claim::of(member(&names, 2)), Claim::Damaged { bytes: 40 });
    assert_eq!(Claim::of(member(&names, 3)), Claim::Missing { bytes: 70 });
    // Every byte in and clean, but never closed: nothing checked it whole.
    let mut open = namespace(&[("ember.open", 100, &[(0, 100, Provenance::Fresh)])]);
    open.get_mut(MemberId(0)).unwrap().closed = false;
    assert_eq!(Claim::of(member(&open, 0)), Claim::Damaged { bytes: 0 });

    let mut unknown = Namespace::new();
    unknown.announce("ember.unknown", None);
    assert_eq!(Claim::of(member(&unknown, 0)), Claim::Missing { bytes: 0 });

    // A complete member owes nothing, a short one what its articles lost.
    let mut row = ClaimedMember::read(member(&names, 0), false);
    row.lost_bytes = 64;
    assert_eq!(row.failed_bytes(), 0);
    let mut row = ClaimedMember::read(member(&names, 3), false);
    row.lost_bytes = 64;
    assert_eq!(row.failed_bytes(), 64);
    assert!(row.evidence, "thirty of a hundred bytes is a delivery");
    // A damaged one owes its damage, retained with nothing lost or beside
    // a smaller loss, and a larger loss as it stands.
    let mut row = ClaimedMember::read(member(&names, 2), false);
    assert_eq!(row.failed_bytes(), 40);
    row.lost_bytes = 10;
    assert_eq!(row.failed_bytes(), 40);
    row.lost_bytes = 64;
    assert_eq!(row.failed_bytes(), 64);
}

#[test]
fn only_a_payload_that_delivered_nothing_is_refused() {
    let names = namespace(&[
        ("ember.bin", 100, &[(0, 5, Provenance::Fresh)]),
        ("ember.dat", 100, &[(0, 100, Provenance::Damaged)]),
        ("ember.nfo", 100, &[]),
        ("ember.mkv", 100, &[(0, 100, Provenance::Fresh)]),
    ]);
    let row = |id, furniture| ClaimedMember::read(member(&names, id), furniture);

    let none = Delivery::default();
    let nothing = vec![row(0, false), row(1, false), row(2, true)];
    let refused_names: Vec<_> = refused(&nothing, &none)
        .iter()
        .map(|row| row.name.clone())
        .collect();
    assert_eq!(refused_names, vec!["ember.bin", "ember.dat"]);

    // Beside a delivered sibling the same holes ship as damage.
    let delivered = vec![row(0, false), row(1, false), row(2, true), row(3, false)];
    assert!(refused(&delivered, &none).is_empty());

    // So they do beside a file unpacked whole from one of them.
    let unpacked = Delivery {
        whole: vec!["ember.inner".to_string()],
        ..Delivery::default()
    };
    assert!(refused(&nothing, &unpacked).is_empty());

    // Furniture neither fails a job nor delivers one.
    assert!(refused(&[row(2, true)], &none).is_empty());
    assert_eq!(refused(&[row(2, true), row(0, false)], &none).len(), 1);
}

#[test]
fn the_scripts_are_told_verified_only_when_every_object_vouched() {
    assert!(!RecoverySummary::default().verified());
    assert!(!summary(vec![set(Kind::Par2, "a")]).verified());
    assert!(summary(vec![ruled(set(Kind::Par2, "a"), RepairOutcome::Clean)]).verified());
    assert!(!summary(vec![ruled(set(Kind::Par2, "a"), RepairOutcome::Waiting)]).verified());
}

#[test]
fn an_impossible_repair_fails_in_the_recovery_failure_shape() {
    let names = namespace(&[
        ("ember.bin", 100, &[(0, 100, Provenance::Damaged)]),
        ("ember.dat", 100, &[(0, 100, Provenance::Fresh)]),
    ]);
    let mut job =
        Prepared::new(names, summary(vec![set(Kind::Par2, "ember.par2")])).repairing_to(vec![
            RepairOutcome::Impossible {
                damaged: 3,
                reachable: 1,
            },
        ]);
    let mut slots = RepairSlots::default();
    // The job delivers; what it ends as is read off its claims.
    assert_eq!(drive(&mut job, &mut slots, AskerId(1), 1), Step::Deliver);
    assert_eq!(
        failure(&job.summary, &job.ruled, &job).map(|failure| failure.to_string()),
        Some(
            "PAR2 recovery failed for 1 set(s): ember.par2 (ember.bin): \
             not repairable: 3 damaged slices, only 1 recovery blocks reachable"
                .to_string()
        )
    );
    // The slot came back.
    assert!(slots.admit(AskerId(2), 1).is_some());
}

#[test]
fn a_checking_object_never_overrules_one_that_repaired() {
    // The repair left the member whole.
    let names = namespace(&[("ember.bin", 100, &[(0, 100, Provenance::Repaired)])]);
    let mut job = Prepared::new(
        names,
        summary(vec![
            set(Kind::Sfv, "ember.sfv"),
            set(Kind::Par2, "ember.par2"),
            // Nor does a second listing, whatever it named.
            set(Kind::Sfv, "stray.sfv"),
        ]),
    )
    .repairing_to(vec![
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 0,
        },
        RepairOutcome::Repaired { slices: 1 },
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 0,
        },
    ]);
    let mut slots = RepairSlots::default();
    assert_eq!(drive(&mut job, &mut slots, AskerId(1), 1), Step::Deliver);
}

#[test]
fn a_repair_of_one_set_never_excuses_another() {
    let names = namespace(&[
        ("ember.bin", 100, &[(0, 100, Provenance::Repaired)]),
        (
            "ember.dat",
            100,
            &[(0, 40, Provenance::Damaged), (40, 100, Provenance::Fresh)],
        ),
    ]);
    let mut job = Prepared::new(
        names,
        summary(vec![
            set(Kind::Par2, "ember.par2"),
            set(Kind::Par2, "ember.dat.par2"),
        ]),
    )
    .repairing_to(vec![
        RepairOutcome::Repaired { slices: 1 },
        RepairOutcome::Impossible {
            damaged: 2,
            reachable: 0,
        },
    ]);
    let mut slots = RepairSlots::default();
    assert_eq!(drive(&mut job, &mut slots, AskerId(1), 1), Step::Deliver);
    assert_eq!(
        failure(&job.summary, &job.ruled, &job).map(|failure| failure.to_string()),
        Some(
            "PAR2 recovery failed for 1 set(s): ember.dat.par2 (ember.dat): \
             not repairable: 2 damaged slices, only 0 recovery blocks reachable"
                .to_string()
        )
    );
}

// The repair failures the job says as it leaves repair.
fn repair_failures(job: &Prepared) -> Vec<String> {
    super::seams::stage_events(
        JobId(7),
        Some(RootPhase::Repairing),
        RootPhase::Done,
        job,
        true,
        None,
    )
    .into_iter()
    .filter_map(|event| match event {
        PipelineEvent::RepairFailed { fault, .. } => Some(fault.to_string()),
        _ => None,
    })
    .collect()
}

// A listing that ruled past repair beside a PAR2 set that repaired the
// member whole: the namespace is clean, the job's failure names no set, and
// leaving repair says no failure.
#[test]
fn an_impossible_ruling_outdone_in_its_namespace_says_no_repair_failure() {
    let names = namespace(&[("ember.bin", 100, &[(0, 100, Provenance::Repaired)])]);
    let mut listing = ruled(
        set(Kind::Sfv, "ember.sfv"),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 0,
        },
    );
    listing.node = NodeId(2);
    let job = Prepared::new(
        names,
        summary(vec![
            listing,
            ruled(
                set(Kind::Par2, "ember.par2"),
                RepairOutcome::Repaired { slices: 1 },
            ),
        ]),
    );
    let summary = job.recovery_summary();
    assert!(failure(&summary, &summary.outcomes(), &job).is_none());
    assert!(repair_failures(&job).is_empty());
}

// A PAR2 set that could not rebuild what it found, nothing in its namespace
// vouching: the job fails on it, and leaving repair says so.
#[test]
fn an_impossible_ruling_the_job_fails_on_says_repair_failed() {
    let names = namespace(&[(
        "ember.bin",
        100,
        &[(0, 40, Provenance::Damaged), (40, 100, Provenance::Fresh)],
    )]);
    let job = Prepared::new(
        names,
        summary(vec![ruled(
            set(Kind::Par2, "ember.par2"),
            RepairOutcome::Impossible {
                damaged: 2,
                reachable: 1,
            },
        )]),
    );
    assert_eq!(
        repair_failures(&job),
        ["not repairable: 2 damaged slices, only 1 recovery blocks reachable"]
    );
}

// The one derivation a job with nothing left to wait for ends by: nothing
// short, short beside whole, or nothing whole.
#[test]
fn a_delivery_ends_complete_partial_or_failed_by_its_short_files() {
    let names = |list: &[&str]| list.iter().map(ToString::to_string).collect::<Vec<_>>();
    let delivery = |whole: &[&str], damaged: &[&str], unrepaired: &[&str]| Delivery {
        whole: names(whole),
        damaged: names(damaged),
        unrepaired: names(unrepaired),
        ..Delivery::default()
    };
    let error = RECOVERY_FAILED;
    assert_eq!(
        delivery(&["ember.bin"], &[], &[]).status(None),
        JobStatus::Complete
    );
    assert_eq!(
        delivery(&["ember.mkv"], &[], &["ember.dat"]).status(Some(&failed())),
        JobStatus::Partial
    );
    assert_eq!(
        delivery(&["ember.mkv"], &["ember.dat"], &[]).status(None),
        JobStatus::Partial
    );
    // Nothing is whole: the job failed, whatever ships as it stands.
    assert_eq!(
        delivery(&[], &["ember.dat"], &[]).status(None),
        JobStatus::Failed {
            error: JobFailure::files_damaged("no file was delivered whole; 1 short: ember.dat")
        }
    );
    assert_eq!(
        delivery(&[], &["ember.dat"], &["ember.idx"]).status(None),
        JobStatus::Failed {
            error: JobFailure::files_damaged(
                "no file was delivered whole; 2 short: ember.dat, ember.idx"
            )
        }
    );
    assert_eq!(
        delivery(&[], &[], &["ember.dat"]).status(Some(&failed())),
        JobStatus::Failed {
            error: JobFailure::repair_failed(error)
        }
    );
    assert_eq!(
        delivery(&[], &["ember.dat"], &[]).status(Some(&failed())),
        JobStatus::Failed {
            error: JobFailure::repair_failed(error)
        }
    );
}

// A short delivery is partial only when a whole file is of a type people
// open, posted plainly or unpacked; a whole file of no known type alone
// leaves the job failed, and stays in its working directory.
#[test]
fn a_short_delivery_is_partial_only_by_a_whole_file_of_a_known_type() {
    let error = RECOVERY_FAILED;
    let posted = |whole: &str| Delivery {
        whole: vec![whole.to_string()],
        unrepaired: vec!["ember.mkv".to_string()],
        ..Delivery::default()
    };
    assert_eq!(
        posted("d1c70000.bin").status(Some(&failed())),
        JobStatus::Failed {
            error: JobFailure::repair_failed(error)
        }
    );
    assert_eq!(
        posted("d1c70000.bin").status(None),
        JobStatus::Failed {
            error: JobFailure::files_damaged(
                "no usable file was delivered whole; 1 short: ember.mkv"
            )
        }
    );
    assert_eq!(
        posted("ember.nfo").status(Some(&failed())),
        JobStatus::Partial
    );
    assert_eq!(
        posted("ember.srt").status(Some(&failed())),
        JobStatus::Partial
    );
    // One member of a 7z unpacked whole, the other lost with the volume
    // that held it.
    let unpacked = |whole: &str| Delivery {
        whole: vec![whole.to_string()],
        damaged: vec!["ember.idx".to_string()],
        files: [(whole, true), ("ember.idx", false)]
            .into_iter()
            .map(|(name, whole)| Delivered {
                name: name.to_string(),
                from: name.to_string(),
                depth: 1,
                whole,
                length: None,
                crc32: None,
            })
            .collect(),
        ..Delivery::default()
    };
    assert_eq!(
        unpacked("ember.bin").status(None),
        JobStatus::Failed {
            error: JobFailure::files_damaged(
                "no usable file was delivered whole; 1 short: ember.idx"
            )
        }
    );
    assert_eq!(unpacked("ember.mkv").status(None), JobStatus::Partial);
    // Nothing short completes whatever the names.
    let mut whole = unpacked("ember.bin");
    whole.damaged.clear();
    whole.files.truncate(1);
    assert_eq!(whole.status(None), JobStatus::Complete);
}

// Furniture beside a payload, an `.nfo` or a `file_id.diz`, stands for a
// delivery made in part, posted at the root, in a folder or unpacked: beside
// volumes nothing could unpack the job is partial, as it is beside any other
// whole file of a known type, an archive Weaver does not unpack, such as an
// `.apk`, among them. Nothing short, furniture alone completes as it did.
#[test]
fn whole_furniture_makes_a_short_delivery_partial() {
    let short = |whole: &[&str]| Delivery {
        whole: whole.iter().map(ToString::to_string).collect(),
        unrepaired: ["ember.part1.rar", "ember.part2.rar", "ember.part3.rar"]
            .map(String::from)
            .to_vec(),
        ..Delivery::default()
    };
    let furniture = [
        "00-ember.nfo",
        "file_id.diz",
        "file_id (1).diz",
        "Sample/ember.nfo",
        "ember.url",
    ];
    assert_eq!(short(&furniture).status(None), JobStatus::Partial);
    for name in furniture {
        assert_eq!(short(&[name]).status(None), JobStatus::Partial, "{name}");
    }
    let mut usable = furniture.to_vec();
    usable.push("ember.mkv");
    assert_eq!(short(&usable).status(None), JobStatus::Partial);
    assert_eq!(
        short(&["ember.nfo", "ember.apk"]).status(None),
        JobStatus::Partial
    );
    assert_eq!(short(&["ember.apk"]).status(None), JobStatus::Partial);
    let mut clean = short(&furniture);
    clean.unrepaired.clear();
    assert_eq!(clean.status(None), JobStatus::Complete);
}

// The delete action leaves each file with an unwanted extension out of the
// delivery, unpacked or posted, whole or not: what is left ends partial,
// failed when nothing usable is left, and complete when nothing was removed.
#[test]
fn files_the_policy_removes_leave_the_delivery_partial_or_failed() {
    let exe = |name: &str| name.ends_with(".exe");
    let delivery = |files: &[(&str, bool)], unrepaired: &[&str]| {
        let mut delivery = Delivery {
            unrepaired: unrepaired.iter().map(ToString::to_string).collect(),
            ..Delivery::default()
        };
        for (name, whole) in files {
            let file = Delivered {
                name: name.to_string(),
                from: name.to_string(),
                depth: 1,
                whole: *whole,
                length: None,
                crc32: None,
            };
            if *whole {
                delivery.whole.push(file.name.clone());
            } else {
                delivery.damaged.push(file.name.clone());
            }
            delivery.files.push(file);
        }
        delivery
    };

    let mut mixed = delivery(
        &[
            ("show/ember.mkv", true),
            ("show/setup.exe", true),
            ("tool.exe", false),
        ],
        &["fix.exe"],
    );
    mixed.remove_unwanted(exe);
    assert_eq!(mixed.whole, vec!["show/ember.mkv"]);
    assert!(mixed.damaged.is_empty() && mixed.unrepaired.is_empty());
    assert_eq!(
        mixed
            .files
            .iter()
            .map(|file| file.name.as_str())
            .collect::<Vec<_>>(),
        vec!["show/ember.mkv"]
    );
    assert_eq!(mixed.removed, vec!["fix.exe", "show/setup.exe", "tool.exe"]);
    assert_eq!(mixed.status(None), JobStatus::Partial);
    assert_eq!(
        mixed.removed_error().as_deref(),
        Some("removed for an unwanted extension: fix.exe, show/setup.exe, tool.exe")
    );

    let mut only = delivery(&[("show/setup.exe", true)], &[]);
    only.remove_unwanted(exe);
    assert_eq!(
        only.status(None),
        JobStatus::Failed {
            error: JobFailure::unwanted_content(
                "no file was delivered whole; removed for an unwanted extension: show/setup.exe"
            )
        }
    );

    let mut none = delivery(&[("show/ember.mkv", true)], &[]);
    let before = none.clone();
    none.remove_unwanted(exe);
    assert_eq!(none, before);
    assert_eq!(none.status(None), JobStatus::Complete);
}

#[test]
fn an_empty_delivery_cannot_complete() {
    assert_eq!(
        Delivery::default().status(None),
        JobStatus::Failed {
            error: JobFailure::files_damaged("no file was delivered whole"),
        }
    );
}

#[test]
fn an_empty_delivery_preserves_the_feed_failure() {
    let failure =
        super::Failure::post_given_up(&crate::jobs::feed_verdict::FeedStop::FirstArticles {
            missing: 9,
            total: 10,
        });
    assert_eq!(
        Delivery::default().status(Some(&failure)),
        JobStatus::Failed {
            error: JobFailure::missing_articles(&failure),
        }
    );
}

// A posted file none of whose bytes arrived is what its name says it was.
// Another posting of a volume a file that arrived is named into is no file
// at all. One whose name says nothing may have been anything: beside a
// whole file the job completes, and alone it is short and the job fails.
// One whose name says what it is stays short.
#[test]
fn a_posted_file_that_never_arrived_is_what_its_name_says() {
    let mut tree = weaver_graph::Tree::new();
    let mut objects = weaver_objects::Objects::default();
    let mut effects = Vec::new();
    let names = ["ember.mkv", "lantern.part01.rar", "d1c70000", "notes.txt"];
    let members: Vec<MemberId> = names
        .iter()
        .map(|name| tree.announce_root(name, Some(64), &mut effects))
        .collect();
    let arrival = weaver_graph::Posted {
        offset: 0,
        bytes: bytes::Bytes::from(vec![b'e'; 64]).into(),
        provenance: Provenance::Fresh,
    };
    tree.deliver(
        NodeId::ROOT,
        members[0],
        arrival,
        &mut objects,
        &mut effects,
    );
    tree.close(NodeId::ROOT, members[0], &mut objects, &mut effects);
    let unarrived = |member: MemberId| match member.0 {
        1 => Unarrived::Again,
        2 => Unarrived::Unnamed,
        _ => Unarrived::Short,
    };
    let delivery = Delivery::read(
        &tree,
        |_| true,
        |_| false,
        |_, _| super::Described::Otherwise,
        |_, _| None,
        |_, _| false,
        unarrived,
    );
    assert_eq!(delivery.whole, vec!["ember.mkv".to_string()]);
    assert_eq!(delivery.unnamed, vec!["d1c70000".to_string()]);
    assert_eq!(delivery.damaged, vec!["notes.txt".to_string()]);
    assert!(
        delivery
            .files
            .iter()
            .all(|file| file.name != "lantern.part01.rar"),
        "{:?}",
        delivery.files
    );
    assert_eq!(delivery.status(None), JobStatus::Partial);
    // A whole file at `depth`: a set extracted it below the post, or at
    // zero it is one of the post's own files.
    let unnamed = |whole: &[(&str, u32)]| Delivery {
        whole: whole.iter().map(|(name, _)| name.to_string()).collect(),
        unnamed: vec!["d1c70000".to_string()],
        files: whole
            .iter()
            .map(|(name, depth)| Delivered {
                name: name.to_string(),
                from: name.to_string(),
                depth: *depth,
                whole: true,
                length: None,
                crc32: None,
            })
            .collect(),
        ..Delivery::default()
    };
    assert_eq!(
        unnamed(&[("ember.bin", 1)]).status(None),
        JobStatus::Complete
    );
    // Beside the post's own files alone, the file that never came may have
    // been any file of the post, which lacks it.
    assert_eq!(
        unnamed(&[("ember.mkv", 0)]).status(None),
        JobStatus::Partial
    );
    // The feed gave the post up over the file that never came: its words
    // rule nothing, and the delivery is still complete.
    let feed = super::Failure::post_given_up(&crate::jobs::feed_verdict::FeedStop::Health {
        health: 750,
        critical: 850,
        sampled: None,
    });
    assert_eq!(
        unnamed(&[("ember.bin", 1)]).status(Some(&feed)),
        JobStatus::Complete
    );
    assert_eq!(delivery.status(Some(&feed)), JobStatus::Partial);
    assert_eq!(
        unnamed(&[]).status(None),
        JobStatus::Failed {
            error: JobFailure::missing_articles("no file was delivered whole; 1 short: d1c70000")
        }
    );
    assert_eq!(
        unnamed(&[]).status(Some(&feed)),
        JobStatus::Failed {
            error: JobFailure::missing_articles("health 75.0% below critical 85.0%")
        }
    );
}

// A member withheld by its object's refusal is neither whole nor short:
// nothing whole beside it fails the job, worded by the refusal, one wording
// for a password whether it shut the bytes or the headers, and another for
// a password given that opened nothing, its names sorted
// whatever order the objects refused in.
#[test]
fn a_delivery_with_a_withheld_member_fails_worded_by_the_refusal() {
    let withheld = |whole: &[&str], withheld: &[(&str, Why)]| Delivery {
        whole: whole.iter().map(ToString::to_string).collect(),
        withheld: withheld
            .iter()
            .map(|(name, why)| (name.to_string(), *why))
            .collect(),
        ..Delivery::default()
    };
    let password = "WEAVER_PASSWORD_REQUIRED: lantern.rar needs a password and none was given";
    // Given a password that opens nothing, the wording says so.
    let wrong =
        "WEAVER_PASSWORD_REQUIRED: lantern.rar needs a password and no password given opens it";
    for why in [Why::Encrypted, Why::EncryptedHeader] {
        assert_eq!(
            withheld(&[], &[("lantern.rar", why)]).status(None),
            JobStatus::Failed {
                error: JobFailure::password_required(password)
            }
        );
        let given = Delivery {
            password_given: true,
            ..withheld(&[], &[("lantern.rar", why)])
        };
        assert_eq!(
            given.status(None),
            JobStatus::Failed {
                error: JobFailure::password_required(wrong)
            }
        );
    }
    assert_eq!(
        withheld(
            &[],
            &[
                ("lantern.part1.rar", Why::EncryptedHeader),
                ("lantern.part2.rar", Why::Encrypted),
                ("ember.7z", Why::Unmapped),
            ]
        )
        .withheld_error()
        .as_deref(),
        Some(
            "WEAVER_PASSWORD_REQUIRED: lantern.part1.rar, lantern.part2.rar needs a password and none was given; \
             ember.7z never placed every member it named"
        )
    );
    assert_eq!(
        withheld(
            &[],
            &[
                ("lantern.part3.rar", Why::Unmapped),
                ("ember.7z", Why::Unmapped),
                ("lantern.part1.rar", Why::Unmapped),
            ]
        )
        .withheld_error()
        .as_deref(),
        Some("ember.7z, lantern.part1.rar, lantern.part3.rar never placed every member it named")
    );
    assert_eq!(
        withheld(&["ember.mkv"], &[("lantern.rar", Why::Encrypted)]).status(None),
        JobStatus::Partial
    );
    // A recovery object's failure is the one that left the job short.
    let error = RECOVERY_FAILED;
    assert_eq!(
        withheld(&[], &[("lantern.rar", Why::Encrypted)]).status(Some(&failed())),
        JobStatus::Failed {
            error: JobFailure::repair_failed(error)
        }
    );
}

// A set short of the volume after its last names it, in the numbering, width
// and case of its own volumes' names, once for the set however many of its
// volumes were withheld; its number where no name numbers it.
#[test]
fn a_set_short_of_a_volume_names_the_volume_it_lacks() {
    let withheld = |withheld: &[(&str, Why)]| Delivery {
        withheld: withheld
            .iter()
            .map(|(name, why)| (name.to_string(), *why))
            .collect(),
        ..Delivery::default()
    };
    let unfound = |volume| Why::Unfound { volume };
    let cases: &[(&[(&str, Why)], &str)] = &[
        (
            &[
                ("silver.horizon.r00", unfound(2)),
                ("silver.horizon.rar", unfound(2)),
            ],
            "silver.horizon.r00, silver.horizon.rar never placed every member it named: \
             unable to find silver.horizon.r01",
        ),
        (
            &[("Silver.part01.rar", unfound(1))],
            "Silver.part01.rar never placed every member it named: unable to find Silver.part02.rar",
        ),
        (
            &[("silver.horizon.rar", unfound(1))],
            "silver.horizon.rar never placed every member it named: unable to find silver.horizon.r00",
        ),
        (
            &[("silver.r99", unfound(101))],
            "silver.r99 never placed every member it named: unable to find silver.s00",
        ),
        (
            &[("silver.z99", unfound(901))],
            "silver.z99 never placed every member it named: unable to find volume 902",
        ),
        (
            &[("lantern.bin", unfound(u32::MAX))],
            "lantern.bin never placed every member it named: unable to find volume 4294967296",
        ),
    ];
    for (given, said) in cases {
        assert_eq!(
            withheld(given).withheld_error().as_deref(),
            Some(*said),
            "{given:?}"
        );
    }
    assert_eq!(
        withheld(&[("lantern.rar", unfound(1))]).status(None),
        JobStatus::Failed {
            error: JobFailure::archive_unreadable(
                "lantern.rar never placed every member it named: unable to find lantern.r00"
            )
        }
    );
}

// An archive withheld too large is worded with the sizes its decoder said,
// and only those: a size it did not say is never made up. Nothing whole
// beside it fails the job; a whole file beside it leaves the job partial.
#[test]
fn an_archive_withheld_too_large_is_worded_with_the_sizes_it_carried() {
    const GIB: u64 = 1 << 30;
    let withheld = |whole: &[&str], needed, allowed| Delivery {
        whole: whole.iter().map(ToString::to_string).collect(),
        withheld: vec![("lantern.7z".to_string(), Why::TooLarge { needed, allowed })],
        ..Delivery::default()
    };
    let cases = [
        (
            Some(2 * GIB),
            Some(GIB),
            "lantern.7z needs 2.0 GiB of decode memory, 1.0 GiB allowed",
        ),
        (
            Some(2 * GIB),
            None,
            "lantern.7z needs 2.0 GiB of decode memory, more than could be had",
        ),
        (
            None,
            Some(GIB),
            "lantern.7z needs more decode memory than the 1.0 GiB allowed",
        ),
        (
            None,
            None,
            "lantern.7z needs more decode memory than could be had",
        ),
    ];
    for (needed, allowed, error) in cases {
        assert_eq!(
            withheld(&[], needed, allowed).status(None),
            JobStatus::Failed {
                error: JobFailure::memory_limit(error)
            }
        );
        assert_eq!(
            withheld(&["ember.mkv"], needed, allowed).status(None),
            JobStatus::Partial
        );
    }
}

// A whole file whose name and front say an object reads it, which no
// object opened, is a container and no end file, whatever its format: alone
// it fails the job, and beside a whole file of its own it leaves the job
// partial. The tree is given the member as a leaf straight, the state an
// object that never bound to a whole joined file leaves.
#[test]
fn a_whole_container_nothing_opened_is_no_usable_file() {
    let mut container = b"Rar!\x1a\x07\x01\x00".to_vec();
    container.resize(600, b'q');
    assert!(matches!(
        weaver_graph::signed(&container, Some(600)),
        weaver_graph::Sniff::Object(_)
    ));
    let read = |names: &[&str]| {
        let mut tree = weaver_graph::Tree::new();
        let mut effects = Vec::new();
        for name in names {
            let member = tree.announce_root(name, Some(600), &mut effects);
            let bytes = if name.ends_with(".mkv") {
                vec![b'm'; 600]
            } else {
                container.clone()
            };
            let namespace = tree.namespace_mut(NodeId::ROOT).unwrap();
            namespace.arrive(member, ByteRange::new(0, 600), Provenance::Fresh);
            namespace.keep_first_bytes(member, 0, &bytes, Provenance::Fresh);
            namespace.get_mut(member).unwrap().closed = true;
        }
        Delivery::read(
            &tree,
            |_| true,
            |_| false,
            |_, _| super::Described::Otherwise,
            |_, _| None,
            |_, _| false,
            |_| Unarrived::Short,
        )
    };
    let alone = read(&["d1c70000"]);
    assert!(alone.whole.is_empty(), "{alone:?}");
    assert_eq!(alone.damaged, vec!["d1c70000".to_string()]);
    assert!(matches!(alone.status(None), JobStatus::Failed { .. }));
    let beside = read(&["d1c70000", "lantern.mkv"]);
    assert_eq!(beside.whole, vec!["lantern.mkv".to_string()]);
    assert_eq!(beside.status(None), JobStatus::Partial);
}

// A 7z whose start header fails its CRC is still the store's by its name,
// and the store refuses it for a reason that does not disclaim it: alone it
// fails the job, and beside a whole file of its own it leaves the job
// partial. The same bytes under a name that claims no kind are a file.
#[test]
fn a_broken_7z_is_refused_and_no_usable_file() {
    let read = |names: &[&str]| {
        let mut objects = weaver_objects::Objects::default();
        let mut tree = weaver_graph::Tree::new();
        let mut effects = Vec::new();
        let mut bytes = vec![0x37, 0x7A, 0xBC, 0xAF, 0x27, 0x1C, 0, 4];
        bytes.resize(600, b'q');
        let bytes = bytes::Bytes::from(bytes);
        for name in names {
            let member = tree.announce_root(name, Some(600), &mut effects);
            let arrival = weaver_graph::Posted {
                offset: 0,
                bytes: bytes.clone().into(),
                provenance: Provenance::Fresh,
            };
            tree.deliver(NodeId::ROOT, member, arrival, &mut objects, &mut effects);
            tree.close(NodeId::ROOT, member, &mut objects, &mut effects);
        }
        let bound: Vec<NodeId> = effects
            .iter()
            .filter_map(|effect| match effect {
                weaver_graph::Effect::Bound { child, .. } => Some(*child),
                _ => None,
            })
            .collect();
        for node in bound {
            tree.quiet(node, &mut objects, &mut effects);
        }
        Delivery::read(
            &tree,
            |_| true,
            |_| false,
            |_, _| super::Described::Otherwise,
            |_, _| None,
            |_, _| false,
            |_| Unarrived::Short,
        )
    };
    let alone = read(&["lantern.7z"]);
    assert_eq!(alone.damaged, vec!["lantern.7z".to_string()]);
    assert!(matches!(alone.status(None), JobStatus::Failed { .. }));
    let beside = read(&["lantern.7z", "lantern.mkv"]);
    assert_eq!(beside.whole, vec!["lantern.mkv".to_string()]);
    assert_eq!(beside.status(None), JobStatus::Partial);
    let unnamed = read(&["lantern.bin"]);
    assert_eq!(unnamed.whole, vec!["lantern.bin".to_string()]);
}

#[tokio::test]
async fn a_job_with_a_listing_moves_to_complete() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp_dir).await;
    let job_id = JobId(91_202);
    job_with_a_listing(&mut pipeline, job_id, true).await;
    // The last article may already have advanced the job to its move.
    if !pipeline.inflight_moves.contains(&job_id) {
        settle_download_state(&mut pipeline, job_id);
        pipeline.check_job_completion(job_id).await;
    }

    if let Some(JobStatus::Failed { error }) = job_status_for_assert(&pipeline, job_id) {
        panic!("the graph job failed: {error}");
    }
    assert!(pipeline.inflight_moves.contains(&job_id));
    let record = &pipeline.terminal_reconciliations[&job_id];
    assert_eq!((record.failed_bytes, record.health), (0, 1000));
}

// A listing that disagrees with the member claims no damage: the graph job
// moves to complete as it does under a listing that agrees, with nothing
// counted failed.
#[tokio::test]
async fn a_disagreeing_listing_moves_a_graph_job_to_complete() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp_dir).await;
    let job_id = JobId(91_208);
    job_with_a_listing(&mut pipeline, job_id, false).await;
    // The last article may already have advanced the job to its move.
    if !pipeline.inflight_moves.contains(&job_id) {
        settle_download_state(&mut pipeline, job_id);
        pipeline.check_job_completion(job_id).await;
    }

    if let Some(JobStatus::Failed { error }) = job_status_for_assert(&pipeline, job_id) {
        panic!("the graph job failed: {error}");
    }
    assert!(pipeline.inflight_moves.contains(&job_id));
    let record = &pipeline.terminal_reconciliations[&job_id];
    assert_eq!((record.failed_bytes, record.health), (0, 1000));
}

#[tokio::test]
async fn a_graph_census_keeps_a_damaged_member_and_refuses_an_empty_delivery() {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp_dir).await;

    // Nothing of the payload ever arrived: refused as never delivered.
    let job_id = JobId(91_206);
    let spec = standalone_job_spec("Ember Empty", &[("ember.bin".to_string(), 64)]);
    insert_active_job(&mut pipeline, job_id, spec).await;
    let Err(error) = pipeline.reconcile_terminal_delivery(job_id) else {
        panic!("an empty graph delivery is refused");
    };
    assert_eq!(
        error.to_string(),
        "1 payload file(s) were never delivered and no verification, repair or discard \
         accounts for them (64 declared bytes): ember.bin"
    );
}

// What the recovery failure of `failed` reads.
const RECOVERY_FAILED: &str = "PAR2 recovery failed for 1 set(s): ember.par2: \
     not repairable: 3 damaged slices, only 1 recovery blocks reachable";

// A recovery failure as the rulings word it, naming no object.
fn failed() -> super::Failure {
    super::Failure {
        objects: Vec::new(),
        cause: super::FailureCause::Unrepairable(vec![super::SetShort {
            kind: Kind::Par2,
            name: "ember.par2".to_owned(),
            damaged_members: Vec::new(),
            slices: 3,
            reachable: 1,
        }]),
    }
}

// A delivery left short by a recovery object that ruled the loss beyond it
// names the repair as the stage, whether or not the object bound a member
// it could name unrepaired: a set that bound nothing still ruled.
#[test]
fn a_short_delivery_names_the_repair_when_a_recovery_object_ruled_though_it_bound_nothing() {
    use crate::post_processing::model::PipelineFailureStage;
    let delivery = Delivery {
        whole: Vec::new(),
        damaged: vec!["ember.bin".to_string()],
        ..Delivery::default()
    };
    assert_eq!(
        delivery.shortfall_stage(None),
        PipelineFailureStage::Extract
    );
    assert_eq!(
        delivery.shortfall_stage(Some(&failed())),
        PipelineFailureStage::Extract
    );
    let mut ruled = failed();
    ruled.objects = vec![NodeId(1)];
    assert_eq!(
        delivery.shortfall_stage(Some(&ruled)),
        PipelineFailureStage::Repair
    );
}

// A delivery files the summary's sets once by their namespace and hands
// each member's reader the sets of its namespace only. Twelve sets across
// four namespaces, three to each and the first of each failed, one hundred
// members asked in each: the filing reads twelve, and each member reads
// its three sets and its one failed one, 12 + 400 × 4 = 1,612. Each
// answer is the one reading every set gives; a namespace with sets never
// asks what the post carried, and the root without sets asks.
#[test]
fn a_delivery_reads_each_members_namespace_sets_only() {
    use crate::pipeline::graph::status::seams::{NamespaceSets, SET_READS};
    const NAMESPACES: u32 = 4;
    const EACH: u32 = 3;
    const MEMBERS: usize = 100;
    let sets: Vec<SetSummary> = (0..NAMESPACES * EACH)
        .map(|at| {
            let mut set = set(Kind::Par2, &format!("set{at}"));
            set.node = NodeId(100 + at);
            set.namespace = NodeId(1 + at / EACH);
            // The second namespace's sets read nothing: it went unruled.
            if at / EACH == 1 {
                set.outcome = Some(RepairOutcome::Unread);
            } else if at % EACH == 1 {
                set.outcome = Some(RepairOutcome::Clean);
            }
            set
        })
        .collect();
    let failed = |set: &SetSummary| (set.node.0 - 100).is_multiple_of(EACH);
    SET_READS.with(|reads| reads.set(0));
    let filed = NamespaceSets::new(&sets, failed);
    for namespace in (1..=NAMESPACES).map(NodeId) {
        let walk: Vec<&SetSummary> = sets
            .iter()
            .filter(|set| set.namespace == namespace)
            .collect();
        let failed_walk: Vec<&SetSummary> =
            walk.iter().copied().filter(|set| failed(set)).collect();
        let ruled = walk.iter().any(|set| {
            set.outcome
                .is_some_and(|outcome| outcome != RepairOutcome::Unread)
        });
        assert_eq!(ruled, namespace != NodeId(2), "{namespace:?}");
        for _ in 0..MEMBERS {
            assert_eq!(filed.of(namespace), &walk[..]);
            assert_eq!(filed.failed_of(namespace), &failed_walk[..]);
            assert_eq!(
                filed.unruled(namespace, || panic!("asked what the post carried")),
                !ruled
            );
        }
    }
    let members = MEMBERS * NAMESPACES as usize;
    assert_eq!(
        SET_READS.with(std::cell::Cell::get),
        sets.len() + members * (EACH as usize + 1)
    );
    assert_eq!(SET_READS.with(std::cell::Cell::get), 1_612);
    assert!(filed.unruled(NodeId::ROOT, || true));
    assert!(!filed.unruled(NodeId::ROOT, || false));
    assert!(!filed.unruled(NodeId(9), || true));
    assert!(filed.of(NodeId::ROOT).is_empty());
}
