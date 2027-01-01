// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Result};
use weaver_server_core::Database;
use weaver_server_core::persistence::error::{Refusal, StateError};
use weaver_server_core::shares::{
    NamePolicy, NameRefused, ShareInvalid, SharePath, ShareStoreError, SharesPersistenceQueries,
};

use weaver_server_api_core::observability::{refusal_error, spawn_blocking_db};
use weaver_server_api_core::refusal_code::{RefusalCode, ShareRefusalCode};

/// Why a share, or a category's folder on one, was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShareRefusal {
    Invalid(ShareInvalid),
    NotFound,
    InUse { category: String },
    PasswordNotSealed,
    PasswordUnreadable,
    FolderInvalid(NameRefused),
    // Both a saved share and a server of its own were named.
    HostAmbiguous,
}

impl ShareRefusal {
    const fn code(&self) -> RefusalCode {
        RefusalCode::Share(match self {
            Self::Invalid(why) => match why {
                ShareInvalid::NameEmpty => ShareRefusalCode::NameRequired,
                ShareInvalid::NameTaken => return RefusalCode::NameTaken,
                ShareInvalid::HostEmpty => ShareRefusalCode::HostRequired,
                ShareInvalid::HostHasScheme
                | ShareInvalid::HostHasPath
                | ShareInvalid::HostHasWhitespace => ShareRefusalCode::HostInvalid,
                ShareInvalid::PortZero => ShareRefusalCode::PortInvalid,
                ShareInvalid::ShareEmpty => ShareRefusalCode::ShareRequired,
                ShareInvalid::ShareHasSeparator => ShareRefusalCode::ShareInvalid,
                ShareInvalid::UsernameEmpty => ShareRefusalCode::UsernameRequired,
            },
            Self::NotFound => ShareRefusalCode::NotFound,
            Self::InUse { .. } => ShareRefusalCode::InUse,
            Self::PasswordNotSealed => ShareRefusalCode::PasswordNotSaved,
            Self::PasswordUnreadable => ShareRefusalCode::PasswordUnreadable,
            Self::FolderInvalid(_) => ShareRefusalCode::FolderInvalid,
            Self::HostAmbiguous => ShareRefusalCode::HostAmbiguous,
        })
    }
}

impl std::fmt::Display for ShareRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(why) => why.fmt(f),
            Self::NotFound => f.write_str("the SMB share does not exist"),
            Self::InUse { category } => {
                write!(
                    f,
                    "the category {category} sends its jobs to this SMB share"
                )
            }
            Self::PasswordNotSealed => f.write_str("the password could not be encrypted"),
            Self::PasswordUnreadable => f.write_str("the saved password could not be decrypted"),
            Self::FolderInvalid(why) => write!(f, "the folder on the share is not valid: {why}"),
            Self::HostAmbiguous => {
                f.write_str("name either a saved SMB share or a server, not both")
            }
        }
    }
}

impl From<ShareRefusal> for Refusal {
    fn from(refusal: ShareRefusal) -> Self {
        let mut params = weaver_json::Map::new();
        if let ShareRefusal::InUse { category } = &refusal {
            params.insert("category", category.clone());
        }
        Self {
            code: refusal.code(),
            reason: None,
            message: refusal.to_string(),
            params,
        }
    }
}

// Runs a store call off the async runtime. A refusal is answered under its
// own code and anything else as the fault it is.
pub async fn stored<T: Send + 'static>(
    ctx: &Context<'_>,
    operation: &'static str,
    call: impl FnOnce(&Database) -> std::result::Result<T, ShareStoreError> + Send + 'static,
) -> Result<T> {
    let db = ctx.data::<Database>()?.clone();
    let answer = spawn_blocking_db(operation, move || -> std::result::Result<_, StateError> {
        let refusal = match call(&db) {
            Ok(answer) => return Ok(Ok(answer)),
            Err(ShareStoreError::Store(error)) => return Err(error),
            Err(ShareStoreError::Invalid(why)) => ShareRefusal::Invalid(why),
            Err(ShareStoreError::InUse { category }) => ShareRefusal::InUse { category },
            Err(ShareStoreError::PasswordNotSealed) => ShareRefusal::PasswordNotSealed,
            Err(ShareStoreError::PasswordUnreadable { .. }) => ShareRefusal::PasswordUnreadable,
        };
        Ok(Err(refusal))
    })
    .await?;
    answer.map_err(refusal_error)
}

// A category's folder on a share, as the share library writes it.
pub fn share_folder(folder: &str) -> std::result::Result<String, ShareRefusal> {
    SharePath::parse(folder.trim(), NamePolicy::Refuse)
        .map(|path| path.to_string())
        .map_err(ShareRefusal::FolderInvalid)
}

// Refuses a share that is not saved. Asked under the hold on the categories,
// which deleting a share takes too.
pub async fn require_share(ctx: &Context<'_>, id: u32) -> Result<()> {
    if stored(ctx, "smb_shares.exists", move |db| Ok(db.share_exists(id)?)).await? {
        Ok(())
    } else {
        Err(refusal_error(ShareRefusal::NotFound))
    }
}
