// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::num::NonZeroU32;

use graphql_turbo::{Context, Object, Result};
use weaver_server_rules::{NewSource, RuleLimits};
use weaver_server_rules_store::{JobId, Revision, RuleId};

use crate::rules::query::rules_of;
use crate::rules::types::{
    CreateRuleInput, RuleCheckGql, RuleGql, RuleSaveResultGql, RuleSettableModeGql,
    RuleSourceInput, RuleTryResultGql, or_refusal,
};
use crate::rules::{rules_error, service};
use weaver_server_api_core::auth::{AdminGuard, invalid_input};

fn limits(max_actions_per_run: u32, grace_seconds: u32) -> Result<RuleLimits> {
    Ok(RuleLimits {
        max_actions_per_run: NonZeroU32::new(max_actions_per_run)
            .ok_or_else(|| invalid_input("maxActionsPerRun is at least 1"))?,
        grace_seconds,
    })
}

#[derive(Default)]
pub struct RulesMutation;

#[Object]
impl RulesMutation {
    /// Checks a rule without storing it. What is wrong with it is in the
    /// answer.
    #[graphql(guard = "AdminGuard")]
    async fn check_rule(&self, ctx: &Context<'_>, source: RuleSourceInput) -> Result<RuleCheckGql> {
        let service = service(ctx)?;
        let refused = |rego, refusal| RuleCheckGql {
            passed: false,
            rego,
            reads: None,
            refusal: Some(refusal),
        };
        let rego = match source.try_into()? {
            NewSource::Rego(rego) => rego,
            NewSource::Model(model) => match service.check_model(model).await {
                Ok(Ok(rego)) => rego,
                Ok(Err(problems)) => return Ok(refused(None, problems.into())),
                Err(error) => return Err(rules_error(error)),
            },
        };
        let checked = service.check_rego(rego.clone()).await;
        Ok(match checked.map_err(rules_error)? {
            Ok(checked) => RuleCheckGql {
                passed: true,
                rego: Some(rego),
                reads: Some(checked.into()),
                refusal: None,
            },
            Err(diagnostics) => refused(Some(rego), diagnostics.into()),
        })
    }

    /// Stores a new rule, last and in a dry run. One that does not pass its
    /// check is not stored, and the answer says why.
    #[graphql(guard = "AdminGuard")]
    async fn create_rule(
        &self,
        ctx: &Context<'_>,
        input: CreateRuleInput,
    ) -> Result<RuleSaveResultGql> {
        let limits = limits(input.max_actions_per_run, input.grace_seconds)?;
        let source = input.source.try_into()?;
        RuleSaveResultGql::of(service(ctx)?.create(input.name, source, limits).await)
    }

    /// Stores a new text of a rule still at `expectedRevision`. An enabled
    /// rule goes back to a dry run.
    #[graphql(guard = "AdminGuard")]
    async fn save_rule(
        &self,
        ctx: &Context<'_>,
        id: u32,
        expected_revision: u32,
        source: RuleSourceInput,
    ) -> Result<RuleSaveResultGql> {
        let source = source.try_into()?;
        RuleSaveResultGql::of(
            service(ctx)?
                .save(RuleId(id), Revision(expected_revision), source)
                .await,
        )
    }

    #[graphql(guard = "AdminGuard")]
    async fn rename_rule(&self, ctx: &Context<'_>, id: u32, name: String) -> Result<RuleGql> {
        service(ctx)?
            .rename(RuleId(id), name)
            .await
            .map(Into::into)
            .map_err(rules_error)
    }

    /// Sets how much a rule may do.
    #[graphql(guard = "AdminGuard")]
    async fn set_rule_limits(
        &self,
        ctx: &Context<'_>,
        id: u32,
        max_actions_per_run: u32,
        grace_seconds: u32,
    ) -> Result<RuleGql> {
        let limits = limits(max_actions_per_run, grace_seconds)?;
        service(ctx)?
            .set_limits(RuleId(id), limits)
            .await
            .map(Into::into)
            .map_err(rules_error)
    }

    /// Moves a rule to a place among the rules, from 0. Answers every rule in
    /// the new order.
    #[graphql(guard = "AdminGuard")]
    async fn move_rule(&self, ctx: &Context<'_>, id: u32, position: u32) -> Result<Vec<RuleGql>> {
        service(ctx)?
            .move_to(RuleId(id), position)
            .await
            .map_err(rules_error)?;
        rules_of(ctx, false).await
    }

    /// Deletes a rule with its texts, its matches and its action log.
    #[graphql(guard = "AdminGuard")]
    async fn delete_rule(&self, ctx: &Context<'_>, id: u32) -> Result<bool> {
        service(ctx)?
            .delete(RuleId(id))
            .await
            .map_err(rules_error)?;
        Ok(true)
    }

    /// Turns a rule off, or has it only record its matches.
    /// `confirmEnableRule` enables one.
    #[graphql(guard = "AdminGuard")]
    async fn set_rule_mode(
        &self,
        ctx: &Context<'_>,
        id: u32,
        mode: RuleSettableModeGql,
    ) -> Result<RuleGql> {
        service(ctx)?
            .set_mode(RuleId(id), mode.into())
            .await
            .map(Into::into)
            .map_err(rules_error)
    }

    /// Enables a rule still at `revision` that matches `matches` jobs, as
    /// `ruleEnableCounts` gave them.
    #[graphql(guard = "AdminGuard")]
    async fn confirm_enable_rule(
        &self,
        ctx: &Context<'_>,
        id: u32,
        revision: u32,
        matches: u32,
    ) -> Result<RuleGql> {
        service(ctx)?
            .confirm_enable(RuleId(id), Revision(revision), matches)
            .await
            .map(Into::into)
            .map_err(rules_error)
    }

    /// Judges one job by a rule. Nothing is stored and nothing is done.
    #[graphql(guard = "AdminGuard")]
    async fn try_rule(
        &self,
        ctx: &Context<'_>,
        source: RuleSourceInput,
        job_id: u64,
    ) -> Result<RuleTryResultGql> {
        let tried = service(ctx)?
            .try_rule(source.try_into()?, JobId(job_id))
            .await;
        Ok(match or_refusal(tried)? {
            Ok(outcome) => outcome.into(),
            Err(refusal) => refusal.into(),
        })
    }
}
