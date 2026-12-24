// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use async_graphql::{Context, Object, Result};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use weaver_server_rules::RulesError;
use weaver_server_rules_store::{
    ActionFilter, ActionId, JobId, MAX_PAGE, RuleId, RuleRow, RulesStoreError,
};

use crate::auth::{AdminGuard, invalid_input};
use crate::observability::spawn_blocking_with;
use crate::rules::types::{
    RuleActionPageGql, RuleCandidatePageGql, RuleDetailGql, RuleEnableCountsGql, RuleGql,
    RuleSchemaGql, RuleTemplateGql, Standings, standings,
};
use crate::rules::{rules_error, service, store_error};

const ACTION_CURSOR: &str = "rule-action";

fn action_cursor(at_ms: i64, id: ActionId) -> String {
    URL_SAFE_NO_PAD.encode(format!("{ACTION_CURSOR}:{at_ms}:{}", id.0))
}

fn read_action_cursor(cursor: &str) -> Option<(i64, ActionId)> {
    let text = String::from_utf8(URL_SAFE_NO_PAD.decode(cursor).ok()?).ok()?;
    let mut parts = text.split(':');
    let (list, at_ms, id) = (parts.next()?, parts.next()?, parts.next()?);
    if list != ACTION_CURSOR || parts.next().is_some() {
        return None;
    }
    Some((at_ms.parse().ok()?, ActionId(id.parse().ok()?)))
}

/// A field of `Rule` that is not in the rule's row.
#[derive(Clone, Copy)]
enum StandingField {
    Matches,
    LastActionAt,
    Health,
    Held,
}

impl StandingField {
    const ALL: [Self; 4] = [Self::Matches, Self::LastActionAt, Self::Health, Self::Held];

    /// Its name in the schema.
    const fn name(self) -> &'static str {
        match self {
            Self::Matches => "matches",
            Self::LastActionAt => "lastActionAt",
            Self::Health => "health",
            Self::Held => "held",
        }
    }

    /// Whether a field that answers rules was asked for any of them.
    fn any_selected(ctx: &Context<'_>) -> bool {
        let asked = ctx.look_ahead();
        Self::ALL
            .into_iter()
            .any(|field| asked.field(field.name()).exists())
    }
}

/// Every rule as the API gives it. What is not in a rule's row is read here
/// when `selected`, else when a field asks for it.
pub(crate) async fn rules_of(ctx: &Context<'_>, selected: bool) -> Result<Vec<RuleGql>> {
    let service = service(ctx)?;
    let shared = Standings::default();
    let rows: Vec<RuleRow> = if selected {
        let views = service.list().await.map_err(rules_error)?;
        let _ = shared.set(standings(&views));
        views.into_iter().map(|view| view.row).collect()
    } else {
        let store = service.store().clone();
        spawn_blocking_with(move || store.rules(), store_error).await?
    };
    Ok(rows
        .into_iter()
        .map(|row| RuleGql::new(row, shared.clone()))
        .collect())
}

#[derive(Default)]
pub(crate) struct RulesQuery;

#[Object]
impl RulesQuery {
    /// Every rule, in the order they are heard.
    #[graphql(guard = "AdminGuard")]
    async fn rules(&self, ctx: &Context<'_>) -> Result<Vec<RuleGql>> {
        rules_of(ctx, StandingField::any_selected(ctx)).await
    }

    /// One rule with its text; null when there is none.
    #[graphql(guard = "AdminGuard")]
    async fn rule(&self, ctx: &Context<'_>, id: u32) -> Result<Option<RuleDetailGql>> {
        match service(ctx)?.get(RuleId(id)).await {
            Ok(detail) => Ok(Some(detail.into())),
            Err(RulesError::Store(RulesStoreError::NotFound)) => Ok(None),
            Err(error) => Err(rules_error(error)),
        }
    }

    /// What a form for a rule offers.
    #[graphql(guard = "AdminGuard")]
    async fn rule_schema(&self, ctx: &Context<'_>) -> Result<RuleSchemaGql> {
        Ok(service(ctx)?.schema().into())
    }

    /// The rules offered to start from.
    #[graphql(guard = "AdminGuard")]
    async fn rule_templates(&self, ctx: &Context<'_>) -> Result<Vec<RuleTemplateGql>> {
        Ok(service(ctx)?
            .templates()
            .iter()
            .map(|template| RuleTemplateGql {
                id: template.id.into(),
                model: (template.model)().into(),
            })
            .collect())
    }

    /// The jobs that match a rule, by job id: `limit` of them (200 when not
    /// given, and at most) with an id over `after`.
    #[graphql(guard = "AdminGuard")]
    async fn rule_candidates(
        &self,
        ctx: &Context<'_>,
        rule_id: u32,
        after: Option<u64>,
        limit: Option<u32>,
    ) -> Result<RuleCandidatePageGql> {
        let limit = limit.unwrap_or(MAX_PAGE);
        let rows = service(ctx)?
            .candidates(RuleId(rule_id), after.map(JobId), limit)
            .await
            .map_err(rules_error)?;
        let next_after = rows
            .last()
            .filter(|_| full(rows.len(), limit))
            .map(|last| last.job_id.0);
        Ok(RuleCandidatePageGql {
            items: rows.into_iter().map(Into::into).collect(),
            next_after,
        })
    }

    /// What rules did, newest first: `limit` rows (200 when not given, and at
    /// most) after the page that gave `before`. Of one rule, of one job, or
    /// of all; a rule and a job together are refused.
    #[graphql(guard = "AdminGuard")]
    async fn rule_actions(
        &self,
        ctx: &Context<'_>,
        rule_id: Option<u32>,
        job_id: Option<u64>,
        before: Option<String>,
        limit: Option<u32>,
    ) -> Result<RuleActionPageGql> {
        let filter = match (rule_id, job_id) {
            (None, None) => ActionFilter::All,
            (Some(rule), None) => ActionFilter::Rule(RuleId(rule)),
            (None, Some(job)) => ActionFilter::Job(JobId(job)),
            (Some(_), Some(_)) => {
                return Err(invalid_input("give ruleId or jobId, not both"));
            }
        };
        let before = before
            .map(|cursor| {
                read_action_cursor(&cursor)
                    .ok_or_else(|| invalid_input("before is not a cursor of ruleActions"))
            })
            .transpose()?;
        let limit = limit.unwrap_or(MAX_PAGE);
        let rows = service(ctx)?
            .actions(filter, before, limit)
            .await
            .map_err(rules_error)?;
        let next_before = rows
            .last()
            .filter(|_| full(rows.len(), limit))
            .map(|last| action_cursor(last.at_ms, last.id));
        Ok(RuleActionPageGql {
            items: rows.into_iter().map(Into::into).collect(),
            next_before,
        })
    }

    /// What enabling a rule would be about, for `confirmEnableRule`.
    #[graphql(guard = "AdminGuard")]
    async fn rule_enable_counts(&self, ctx: &Context<'_>, id: u32) -> Result<RuleEnableCountsGql> {
        service(ctx)?
            .enable_counts(RuleId(id))
            .await
            .map(Into::into)
            .map_err(rules_error)
    }
}

fn full(rows: usize, limit: u32) -> bool {
    u32::try_from(rows).is_ok_and(|rows| rows == limit)
}

#[cfg(test)]
mod tests {
    use async_graphql::{EmptyMutation, EmptySubscription, Schema};

    use super::*;

    #[test]
    fn a_standing_field_is_named_as_the_schema_names_it() {
        let schema = Schema::new(RulesQuery, EmptyMutation, EmptySubscription);
        let sdl = schema.sdl();
        let (_, rule) = sdl.split_once("type Rule {").expect("the type");
        let (rule, _) = rule.split_once("\n}").expect("its end");
        for field in StandingField::ALL {
            let named = format!("{}:", field.name());
            assert!(rule.lines().any(|line| line.trim().starts_with(&named)));
        }
    }

    #[test]
    fn an_action_cursor_reads_back_and_no_other_does() {
        let place = (1_700_000_000_000, ActionId(41));
        assert_eq!(
            read_action_cursor(&action_cursor(place.0, place.1)),
            Some(place)
        );
        for text in [
            "snatch:5:1",
            "rule-action:5",
            "rule-action:5:1:2",
            "rule-action:x:1",
        ] {
            assert_eq!(read_action_cursor(&URL_SAFE_NO_PAD.encode(text)), None);
        }
        assert_eq!(read_action_cursor("?"), None);
    }
}
