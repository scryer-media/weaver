// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod types;

pub use crate::schema::rules_mutation as mutation;
pub use crate::schema::rules_query as query;

use std::sync::Arc;

use async_graphql::{Context, Error, ErrorExtensions, Result};
use weaver_rules::builder::EncodeError;
use weaver_server_rules::RulesError;
use weaver_server_rules_jobs::Rules;
use weaver_server_rules_store::RulesStoreError;

use crate::auth::graphql_error;
use crate::observability::{join_error, state_error};

pub(crate) fn service<'a>(ctx: &'a Context<'_>) -> Result<&'a Arc<Rules>> {
    ctx.data_opt::<Arc<Rules>>()
        .ok_or_else(|| graphql_error("RULES_UNAVAILABLE", "this server has no rules"))
}

pub(crate) fn rules_error(error: RulesError) -> Error {
    let message = error.to_string();
    match error {
        RulesError::Store(error) => store_error(error),
        RulesError::Refused(_) => graphql_error("RULE_REFUSED", message),
        RulesError::Form(_) => graphql_error("RULE_FORM_REFUSED", message),
        RulesError::FormTooLarge(EncodeError::TooLarge) => {
            graphql_error("RULE_FORM_TOO_LARGE", message)
        }
        RulesError::RevisionMoved { given, found } => {
            moved("RULE_REVISION_MOVED", message, given.0, found.0)
        }
        RulesError::MatchesMoved { given, found } => {
            moved("RULE_MATCHES_MOVED", message, given, found)
        }
        RulesError::JudgeNotStarted(_) | RulesError::JudgeStopped(_) => {
            graphql_error("INTERNAL", message)
        }
        RulesError::Unfinished(error) => join_error(error),
    }
}

pub(crate) fn store_error(error: RulesStoreError) -> Error {
    let message = error.to_string();
    let code = match error {
        RulesStoreError::State(error) => return state_error(error),
        RulesStoreError::RevisionConflict { expected, found } => {
            return moved("RULE_REVISION_MOVED", message, expected.0, found.0);
        }
        RulesStoreError::NotFound => "NOT_FOUND",
        RulesStoreError::NameTaken => "RULE_NAME_TAKEN",
        RulesStoreError::NameInvalid => "RULE_NAME_INVALID",
        RulesStoreError::TooManyRules => "RULE_LIMIT_REACHED",
        RulesStoreError::RegoTooLarge { .. } => "RULE_TEXT_TOO_LARGE",
        RulesStoreError::BuilderModelTooLarge { .. } => "RULE_FORM_TOO_LARGE",
        RulesStoreError::RevisionsExhausted => "RULE_REVISIONS_EXHAUSTED",
        RulesStoreError::PositionOutOfRange => "RULE_POSITION_INVALID",
        RulesStoreError::NulByte { .. }
        | RulesStoreError::PageTooLarge
        | RulesStoreError::NumberTooLarge { .. } => "INVALID_INPUT",
        RulesStoreError::ValueTextTooLong
        | RulesStoreError::ValueMismatch { .. }
        | RulesStoreError::ModeMismatch { .. }
        | RulesStoreError::DueMismatch { .. }
        | RulesStoreError::UnknownStored { .. } => "INTERNAL",
    };
    graphql_error(code, message)
}

// What the caller saw is no longer so: `params` has both numbers.
fn moved(code: &'static str, message: String, given: u32, found: u32) -> Error {
    graphql_error(code, message).extend_with(|_, extensions| {
        extensions.set(
            "params",
            async_graphql::value!({ "given": given, "found": found }),
        );
    })
}

#[cfg(test)]
mod tests {
    use weaver_server_rules::Health;
    use weaver_server_rules_store::Revision;

    use super::*;

    fn json(error: Error) -> serde_json::Value {
        let mut error = serde_json::to_value(error.into_server_error(Default::default())).unwrap();
        error.as_object_mut().unwrap().remove("locations");
        error
    }

    #[test]
    fn a_stale_revision_is_one_code_and_a_moved_count_another() {
        let stale = RulesError::Store(RulesStoreError::RevisionConflict {
            expected: Revision(1),
            found: Revision(3),
        });
        let moved = RulesError::RevisionMoved {
            given: Revision(1),
            found: Revision(3),
        };
        for error in [stale, moved] {
            assert_eq!(
                json(rules_error(error))["extensions"],
                serde_json::json!({
                    "code": "RULE_REVISION_MOVED",
                    "params": { "given": 1, "found": 3 },
                })
            );
        }
        assert_eq!(
            json(rules_error(RulesError::MatchesMoved { given: 4, found: 9 }))["extensions"],
            serde_json::json!({
                "code": "RULE_MATCHES_MOVED",
                "params": { "given": 4, "found": 9 },
            })
        );
    }

    #[test]
    fn a_rule_that_does_not_work_says_how() {
        use weaver_rules::job::JobHead;
        use weaver_rules::{Failure, OutputProblem, OutputProblemKind};
        let failing = types::RuleHealthGql::from(Health::Failing {
            failure: Failure::Output(OutputProblem {
                head: JobHead::AddTags,
                kind: OutputProblemKind::TooMany,
            }),
            count: 2,
        });
        assert_eq!(failing.state, types::RuleHealthStateGql::Failing);
        assert_eq!(failing.failures, 2);
        let failure = failing.failure.unwrap();
        assert_eq!(failure.kind, types::RuleFailureKindGql::Output);
        assert_eq!(failure.output, Some(types::RuleOutputNameGql::AddTags));
        assert_eq!(
            failure.output_problem,
            Some(types::RuleOutputProblemGql::TooMany)
        );
    }
}
