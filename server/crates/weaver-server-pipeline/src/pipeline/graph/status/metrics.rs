// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The graph engine's metric family: `graph.<what>.<reason>[.<object kind>]`.

use weaver_graph::recovery::RepairOutcome;

use super::claims::{Claim, ClaimedMember};
use super::summary::RecoverySummary;
use crate::pipeline::extraction::ExtractionRejectionReason;
use crate::pipeline::graph::root::phase::RootPhase;
use crate::pipeline::graph::summary::recovery_outcome;
use weaver_server_base::runtime::perf_probe::record_value_owned;

pub(super) fn phase(phase: RootPhase) {
    record_value_owned(format!("graph.phase.{}", phase.as_str()), 1);
}

// One count per recovery object's outcome, keyed by the object's kind.
pub(super) fn repaired(summary: &RecoverySummary, outcomes: &[RepairOutcome]) {
    for (set, outcome) in summary.sets.iter().zip(outcomes) {
        let (reason, _) = recovery_outcome(*outcome);
        record_value_owned(format!("graph.repair.{reason}.{}", set.kind), 1);
    }
}

pub(super) fn claimed(census: &[ClaimedMember]) {
    for row in census {
        let reason = match row.claim {
            Claim::Complete => "complete",
            Claim::Damaged { .. } => "damaged",
            Claim::Missing { .. } => "missing",
        };
        record_value_owned(format!("graph.claim.{reason}"), 1);
    }
}

// What a job of the graph engine failed for.
#[derive(Clone, Copy)]
pub(super) enum FailedFor {
    // Nothing came whole of a post the feed gave up.
    PostDead,
    // An extraction was refused.
    Refused(ExtractionRejectionReason),
    // A recovery set could not rebuild what it covers.
    RepairImpossible,
    NothingWhole,
}

impl FailedFor {
    const fn as_str(self) -> &'static str {
        match self {
            Self::PostDead => "post_dead",
            Self::Refused(reason) => reason.as_str(),
            Self::RepairImpossible => "repair_impossible",
            Self::NothingWhole => "nothing_whole",
        }
    }
}

pub(super) fn failed(cause: FailedFor) {
    record_value_owned(format!("graph.failed.{}", cause.as_str()), 1);
}
