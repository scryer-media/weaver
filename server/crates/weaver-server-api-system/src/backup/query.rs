// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::types::{AutoBackupSettingsGql, BackupInfoGql, BackupSettingsGql, backup_error};
use graphql_turbo::{Context, Object, Result};
use weaver_server_api_core::auth::AdminGuard;
use weaver_server_core::operations::BackupService;

#[derive(Default)]
pub struct BackupQuery;
#[Object]
impl BackupQuery {
    #[graphql(guard = "AdminGuard")]
    async fn backups(&self, ctx: &Context<'_>) -> Result<Vec<BackupInfoGql>> {
        Ok(ctx
            .data::<BackupService>()?
            .backups()
            .await
            .map_err(backup_error)?
            .into_iter()
            .map(Into::into)
            .collect())
    }
    #[graphql(guard = "AdminGuard")]
    async fn backup_settings(&self, ctx: &Context<'_>) -> Result<BackupSettingsGql> {
        Ok(ctx
            .data::<BackupService>()?
            .backup_settings()
            .await
            .map_err(backup_error)?
            .into())
    }
    #[graphql(guard = "AdminGuard")]
    async fn auto_backup_settings(&self, ctx: &Context<'_>) -> Result<AutoBackupSettingsGql> {
        Ok(ctx
            .data::<BackupService>()?
            .auto_backup_settings()
            .await
            .map_err(backup_error)?
            .into())
    }
}
