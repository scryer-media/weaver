// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The root's phase: where the job as a whole stands, read off the tree. It is
// what a graph job reports as its status, and it is stored with the job so a
// restart shows the same phase before anything has been re-derived.

use weaver_graph::recovery::RepairOutcome;
use weaver_graph::{NodeId, Tree};

pub use crate::jobs::root_phase::RootPhase;

// What the job's recovery objects are doing, read off what each has ruled
// and whether a repair run is out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Activity {
    #[default]
    Idle,
    Verifying,
    // A set waits on recovery volumes the root is still fetching for it.
    Fetching,
    Repairing,
}

// A repair run out over damage is repairing; otherwise one waiting on
// recovery bytes is fetching them; one that has not ruled is verifying; with
// every one ruled, or none to rule, nothing is at work.
pub fn activity(
    outcomes: impl IntoIterator<Item = Option<RepairOutcome>>,
    repairing: bool,
) -> Activity {
    if repairing {
        return Activity::Repairing;
    }
    outcomes
        .into_iter()
        .fold(Activity::Idle, |at, outcome| match outcome {
            Some(RepairOutcome::Waiting) => Activity::Fetching,
            None if at == Activity::Idle => Activity::Verifying,
            _ => at,
        })
}

// The first that holds wins: bytes still to fetch, the payload's or the
// recovery volumes a set waits on, then a recovery object at work, then
// an object still producing members, then done.
pub fn derive(waiting: bool, activity: Activity, extracting: bool) -> RootPhase {
    match (waiting, activity, extracting) {
        (true, _, _) | (false, Activity::Fetching, _) => RootPhase::Downloading,
        (false, Activity::Repairing, _) => RootPhase::Repairing,
        (false, Activity::Verifying, _) => RootPhase::Verifying,
        (false, Activity::Idle, true) => RootPhase::Extracting,
        (false, Activity::Idle, false) => RootPhase::Done,
    }
}

// Whether an object below the root is still producing members: it has a
// member not yet complete that more may still arrive for, or it has
// announced none while its volumes are still arriving. One whose volumes are all in and announced nothing is
// done, unless a run of it is still reading, which the job reads off its
// runs.
pub(crate) fn extracting(tree: &Tree) -> bool {
    // A container below the root waiting to learn whether it is a layer.
    if tree.layers_pending() {
        return true;
    }
    let Some(root) = tree.namespace(NodeId::ROOT) else {
        return false;
    };
    root.members().any(|member| {
        let Some((child, _)) = tree.child_of(NodeId::ROOT, member.id) else {
            return false;
        };
        if tree.recovers(child) {
            return false;
        }
        let Some(namespace) = tree.namespace(child) else {
            return false;
        };
        if namespace.is_empty() {
            return tree.volumes(child).is_some_and(|(_, volumes)| {
                volumes
                    .values()
                    .any(|volume| root.get(*volume).is_none_or(|record| !record.is_complete()))
            });
        }
        namespace
            .members()
            .any(|inner| !inner.closed && !inner.is_complete())
    })
}
