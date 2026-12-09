// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod mutation;
mod query;
pub mod servers;
pub mod types;

pub use mutation::PostingMutation;
pub use query::PostingQuery;

use std::path::{Component, Path, PathBuf};

use async_graphql::{Context, ErrorExtensions, Result};
use weaver_server_core::jobs::model::POSTING_DISABLED;
use weaver_server_core::posting::{CreateRequest, MAX_JOB_FILES, PostingError, PostingService};
use weaver_server_core::settings::SharedConfig;

use crate::auth::{graphql_error, invalid_input};
use types::PostingJobInputGql;

// The posting service, on or off; none when it was not built. Jobs that
// exist are read, paused, cancelled and removed while posting is off.
fn built<'a>(ctx: &'a Context<'_>) -> Option<&'a PostingService> {
    ctx.data_opt::<PostingService>()
}

// The posting service for a change only an enabled service makes (a new
// job, a resume, a plan, saved settings), refused under its code while
// posting is off.
fn required<'a>(ctx: &'a Context<'_>) -> Result<&'a PostingService> {
    built(ctx)
        .filter(|service| service.enabled())
        .ok_or_else(|| graphql_error(POSTING_DISABLED, "posting is switched off"))
}

// The posting service while posting is on: saved settings read empty
// while it is off.
fn on<'a>(ctx: &'a Context<'_>) -> Option<&'a PostingService> {
    built(ctx).filter(|service| service.enabled())
}

// The posting service for a change to a job that exists, refused under
// `POSTING_DISABLED` only when it was not built.
fn existing<'a>(ctx: &'a Context<'_>) -> Result<&'a PostingService> {
    built(ctx).ok_or_else(|| graphql_error(POSTING_DISABLED, "posting is switched off"))
}

fn posting_error(error: PostingError) -> async_graphql::Error {
    let refused = error.servers_refused();
    let graphql = match error.code() {
        Some(code) => graphql_error(code, error.to_string()),
        None => graphql_error("INTERNAL", error.to_string()),
    };
    // A refused server choice says why in `reason`, and names the server in
    // `serverId` when it names one.
    match refused {
        Some(refused) => graphql.extend_with(|_, extensions| {
            extensions.set("reason", refused.reason());
            if let Some(id) = refused.server_id() {
                extensions.set("serverId", id);
            }
        }),
        None => graphql,
    }
}

// `path` absolute with no `..`.
fn plain(path: &Path) -> bool {
    path.is_absolute()
        && !path
            .components()
            .any(|component| matches!(component, Component::ParentDir))
}

// The job `input` asks for, its folders checked the way an existing-folder
// download is: the base folder must lie inside a folder the caller may
// place downloads in (`may_place`, over the canonical folders), and every
// input inside the base folder. Paths are handed on canonical.
async fn request_of(ctx: &Context<'_>, input: PostingJobInputGql) -> Result<CreateRequest> {
    if input.inputs.len() > MAX_JOB_FILES {
        return Err(invalid_input(format!(
            "a posting job takes at most {MAX_JOB_FILES} inputs"
        )));
    }
    let base = PathBuf::from(input.base_dir.trim());
    if !plain(&base) {
        return Err(invalid_input(
            "baseDir must be an absolute path with no '..'",
        ));
    }
    let mut inputs = Vec::with_capacity(input.inputs.len());
    for raw in &input.inputs {
        let path = PathBuf::from(raw);
        let path = if path.is_absolute() {
            path
        } else {
            base.join(path)
        };
        if !plain(&path) || !path.starts_with(&base) {
            return Err(invalid_input(format!(
                "input {raw:?} is not inside baseDir with no '..'"
            )));
        }
        inputs.push(path);
    }
    let caller = *ctx.data::<weaver_server_core::auth::CallerScope>()?;
    let (complete_dir, categories) = {
        let config = ctx.data::<SharedConfig>()?.read().await;
        (
            PathBuf::from(config.complete_dir()),
            config.categories.clone(),
        )
    };
    let checked = tokio::task::spawn_blocking(move || {
        let canonical = std::fs::canonicalize(&base)
            .ok()
            .filter(|path| path.is_dir())
            .ok_or("baseDir does not exist or is not a directory")?;
        let complete = std::fs::canonicalize(&complete_dir).unwrap_or(complete_dir);
        let categories = categories
            .into_iter()
            .map(|mut category| {
                if let Some(dest) = category.dest_dir.as_deref().filter(|dir| !dir.is_empty())
                    && let Ok(canon) = std::fs::canonicalize(dest)
                    && let Some(canon) = canon.to_str()
                {
                    category.dest_dir = Some(canon.to_owned());
                }
                category
            })
            .collect::<Vec<_>>();
        // Each input by its canonical folder and its own name: a link named
        // as an input is left for the walk, which refuses it.
        let mut placed = Vec::with_capacity(inputs.len());
        for path in inputs {
            let path = match (path.parent(), path.file_name()) {
                (Some(parent), Some(name)) if path != base => std::fs::canonicalize(parent)
                    .map(|parent| parent.join(name))
                    .map_err(|_| "an input's folder does not exist")?,
                _ => canonical.clone(),
            };
            if !path.starts_with(&canonical) {
                return Err("an input is not inside baseDir");
            }
            placed.push(path);
        }
        Ok((canonical, complete, categories, placed))
    })
    .await
    .map_err(|error| graphql_error("INTERNAL", format!("posting folder check failed: {error}")))?;
    let (base, complete, categories, inputs) = checked.map_err(invalid_input)?;
    if !weaver_server_core::categories::model::may_place(caller, &base, &complete, &categories) {
        return Err(graphql_error(
            "FORBIDDEN",
            "baseDir is outside the allowed download folders",
        ));
    }
    Ok(CreateRequest {
        name: input.name,
        base_dir: base,
        inputs,
        profile: input.profile,
        overrides: input.overrides.map(Into::into).unwrap_or_default(),
        tags: input.tags,
        servers: input.servers,
    })
}
