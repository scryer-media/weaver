// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Reads another client's uploaded config and saves the parts the operator
//! picks. Nothing is kept between the two calls: applying reads the upload
//! again.

mod apply;
mod errors;
mod home;
mod preview;
mod read;
mod saved_folders;
mod schedules;
mod script_names;
mod types;

use async_graphql::{Context, Object, Result};

use crate::auth::AdminGuard;
pub use errors::ClientConfigCode;
pub use home::HomeFolder;
use types::{ClientConfigApplied, ClientConfigInput, ClientConfigPreview, ImportSection};

#[derive(Default)]
pub(crate) struct ClientImportMutation;

#[Object]
impl ClientImportMutation {
    /// What another client's config file holds that Weaver can take. Nothing
    /// is saved. The file is refused under `CLIENT_CONFIG_TOO_LARGE`,
    /// `CLIENT_CONFIG_NOT_RECOGNISED`, `CLIENT_CONFIG_WRONG_CLIENT` or
    /// `CLIENT_CONFIG_INVALID`; the last says why in `reason`, and gives the
    /// `line` when it is one line's. A path map that is not valid is refused
    /// under `CLIENT_CONFIG_PATH_MAP_INVALID`, with its own `reason`.
    #[graphql(guard = "AdminGuard")]
    async fn preview_client_config(
        &self,
        ctx: &Context<'_>,
        input: ClientConfigInput,
    ) -> Result<ClientConfigPreview> {
        preview::preview(ctx, input).await
    }

    /// Saves the named sections of another client's config file. What is
    /// saved already is left as it is, so the same file can be applied again;
    /// a folder is saved only where Weaver's setting holds none. Servers are
    /// not tested, script jobs are made disabled, and a schedule is on or off
    /// as it was in the client. Saving a scripts folder or script jobs needs a
    /// recent sign-in.
    #[graphql(guard = "AdminGuard")]
    async fn apply_client_config(
        &self,
        ctx: &Context<'_>,
        input: ClientConfigInput,
        sections: Vec<ImportSection>,
    ) -> Result<ClientConfigApplied> {
        apply::apply(ctx, input, &sections).await
    }
}
