// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

#[test]
fn reseed_passes_are_numbered_and_only_the_last_few_are_kept() {
    let mut progress = Progress::default();
    for n in 0..20 {
        progress.imported(n, bootstrap::Report::default(), &[], false, Vec::new());
    }
    let passes = &progress.passes;
    assert_eq!(passes.count, 20);
    assert_eq!(passes.recent.len(), RECENT_SEED_PASSES);
    let numbers: Vec<u64> = passes.recent.iter().map(|p| p.number).collect();
    assert_eq!(numbers, (13..=20).collect::<Vec<_>>());
    assert_eq!(passes.last().map(|p| p.imported), Some(19));
}

#[test]
fn a_pass_whose_only_source_was_out_of_date_is_a_failed_source_with_its_skips() {
    let mut progress = Progress::default();
    let report = bootstrap::Report {
        tried: 1,
        productive: 0,
        skipped: bootstrap::Skipped {
            age: 75,
            ..Default::default()
        },
    };
    progress.failed(
        &bootstrap::Error::Failed(bootstrap::Rejected {
            failures: vec![(SourceId(7), bootstrap::Failure::Stale)],
            report,
        }),
        vec![SourceId(7)],
    );
    assert_eq!(
        &*progress.issues,
        &[SourceIssue {
            position: 1,
            reason: IssueReason::Stale
        }]
    );
    assert_eq!(progress.blocked, Some(Reason::BootstrapFailed));
    let seeds = progress.seeds;
    assert_eq!(
        (seeds.failed, seeds.source_failures, seeds.imported),
        (1, 1, 0)
    );
    assert_eq!(seeds.skipped.age, 75);
    assert_eq!(
        progress.passes.last(),
        Some(SeedPass {
            succeeded: false,
            imported: 0,
            report,
        })
    );
}

#[test]
fn bootstrap_issues_hide_transport_details_and_expire_on_success() {
    let mut progress = Progress::default();
    let order = vec![SourceId(55), SourceId(7)];
    let problem = bootstrap::Failure::Fetch(BootstrapError::Connect(crate::ConnectFault::Sent));
    progress.failed(
        &bootstrap::Error::Failed(bootstrap::Rejected {
            failures: vec![(SourceId(7), problem)],
            report: bootstrap::Report::default(),
        }),
        order.clone(),
    );
    assert_eq!(
        &*progress.issues,
        &[SourceIssue {
            position: 2,
            reason: IssueReason::Connect
        }]
    );
    let previous = progress.issues.clone();
    progress.failed(
        &bootstrap::Error::Budget(crate::budget::Error::Exhausted(
            crate::budget::Class::Control,
        )),
        order.clone(),
    );
    assert_eq!(progress.issues, previous);
    assert_eq!(progress.blocked, Some(Reason::BootstrapFailed));
    // Only a verdict on the sources counts as a failed bootstrap.
    assert_eq!(progress.seeds.failed, 1);
    progress.failed(&bootstrap::Error::Route, order.clone());
    assert_eq!(progress.seeds.failed, 1);
    progress.failed(&bootstrap::Error::NoSources, order.clone());
    progress.failed(&bootstrap::Error::InvalidManifest, order.clone());
    assert_eq!(progress.seeds.failed, 3);
    assert_eq!(progress.blocked, Some(Reason::InvalidSources));
    progress.imported(
        4,
        bootstrap::Report::default(),
        &[(SourceId(55), bootstrap::Failure::Empty)],
        false,
        order.clone(),
    );
    assert_eq!(progress.issues[0].position, 1);
    progress.imported(4, bootstrap::Report::default(), &[], false, order);
    assert!(progress.issues.is_empty());
    assert_eq!(progress.seeds.source_failures, 2);
}
