// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::Path;

use graphql_turbo::{Context, Result};
use weaver_server_core::Database;
use weaver_server_core::post_processing::offer::{ExecutionRefusal, require_offered};
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_disk::store::Location;

use weaver_server_api_core::auth::graphql_error;
use weaver_server_api_core::observability::{request_read, spawn_blocking_with, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;

// `read` of the scripts directory to answer a request, waited for as any
// request's read is. One given up may still run to its end: it saves nothing.
pub async fn read_scripts<R: Send + 'static>(
    ctx: &Context<'_>,
    read: impl FnOnce(&Path) -> R + Send + 'static,
) -> Result<R> {
    let db = ctx.data::<Database>()?.clone();
    let directory =
        spawn_blocking_with(move || db.post_processing_script_directory(), state_error).await?;
    request_read(ctx, Location::local(&directory), move || read(&directory)).await
}

// Scripts that are not offered here are told apart from scripts that a
// setting holds back.
pub fn refusal_error(refusal: ExecutionRefusal) -> graphql_turbo::Error {
    let code = match refusal {
        ExecutionRefusal::NotOfferedOnPlatform => RefusalCode::ScriptsNotOffered,
        ExecutionRefusal::StrictSecurity | ExecutionRefusal::Disabled => RefusalCode::Conflict,
    };
    graphql_error(code, refusal.to_string())
}

// Asked before anything is added to or edited in the script settings, and
// before a script is run by hand.
pub fn require_scripts_offered(db: &Database) -> Result<()> {
    require_offered(db).map_err(refusal_error)
}
