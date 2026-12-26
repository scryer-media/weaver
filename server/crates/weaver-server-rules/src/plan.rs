// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What is done with one job when several rules decide on it at once.

use std::sync::Arc;

use weaver_rules::job::{Hold, JobDecision, RateLimit};

use crate::ports::Action;

/// The outputs that count, each with whose it is, rule by rule. `decided` is
/// in position order: on a limit, or on one tag, the first rule's word stands,
/// and any pause beats every resume.
pub(crate) fn plan<R: Copy + PartialEq>(decided: &[(R, JobDecision)]) -> Vec<(R, Action)> {
    let pauses = first(decided, |decision| match decision.hold {
        Some(Hold::Pause) => Some(Action::Pause),
        Some(Hold::Resume) | None => None,
    });
    let hold = pauses.or_else(|| {
        first(decided, |decision| match decision.hold {
            Some(Hold::Resume) => Some(Action::Resume),
            Some(Hold::Pause) | None => None,
        })
    });
    let single = [
        limit(decided, Action::SetUploadLimit, |decision| {
            decision.upload_limit
        }),
        limit(decided, Action::SetDownloadLimit, |decision| {
            decision.download_limit
        }),
        hold,
        first(decided, |decision| {
            decision.stop_seeding.then_some(Action::StopSeeding)
        }),
        first(decided, |decision| {
            decision
                .search_cross_seeds
                .then_some(Action::SearchCrossSeeds)
        }),
    ];

    let mut tags: Vec<&Arc<str>> = Vec::new();
    let mut scripts: Vec<&Arc<str>> = Vec::new();
    let mut planned = Vec::new();
    for (rule, decision) in decided {
        let added = decision.add_tags.iter().map(|tag| (tag, true));
        let removed = decision.remove_tags.iter().map(|tag| (tag, false));
        for (tag, add) in added.chain(removed) {
            if tags.contains(&tag) {
                continue;
            }
            tags.push(tag);
            let tag = Arc::clone(tag);
            planned.push((
                *rule,
                if add {
                    Action::AddTag(tag)
                } else {
                    Action::RemoveTag(tag)
                },
            ));
        }
        planned.extend(
            single
                .iter()
                .flatten()
                .filter(|(owner, _)| owner == rule)
                .cloned(),
        );
        if let Some(script) = &decision.run_script
            && !scripts.contains(&script)
        {
            scripts.push(script);
            planned.push((*rule, Action::RunScript(Arc::clone(script))));
        }
    }
    planned
}

fn first<R: Copy>(
    decided: &[(R, JobDecision)],
    of: impl Fn(&JobDecision) -> Option<Action>,
) -> Option<(R, Action)> {
    decided
        .iter()
        .find_map(|(rule, decision)| Some((*rule, of(decision)?)))
}

fn limit<R: Copy>(
    decided: &[(R, JobDecision)],
    action: fn(RateLimit) -> Action,
    of: fn(&JobDecision) -> Option<RateLimit>,
) -> Option<(R, Action)> {
    first(decided, |decision| of(decision).map(action))
}
