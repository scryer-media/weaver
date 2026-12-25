// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;
use std::sync::Arc;

use async_graphql::{Context, Enum, InputObject, Object, Result, SimpleObject};
use weaver_server_core::categories::{CategoryConfig, category_writes};
use weaver_server_core::jobs::share_send::SendWait;
use weaver_server_core::persistence::error::{Refusal, StateError};
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::shares::{
    About, DEFAULT_SMB_PORT, DialRefused, NamePolicy, NameRefused, RoutedConnector, SavedShare,
    SendFailure, SendOutcome, ShareConfig, ShareConnector, ShareError, ShareInvalid, SharePath,
    ShareStoreError, ShareTestRefused, SharesPersistenceQueries, Space, test_share,
};
use weaver_server_core::{Database, SchedulerHandle};

use crate::auth::AdminGuard;
use crate::observability::{refusal_error, spawn_blocking_db};
use crate::refusal_code::{RefusalCode, ShareRefusalCode};

/// Why a share, or a category's folder on one, was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ShareRefusal {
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
        let mut params = serde_json::Map::new();
        if let ShareRefusal::InUse { category } = &refusal {
            params.insert("category".to_string(), category.clone().into());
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
pub(crate) async fn stored<T: Send + 'static>(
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

/// A saved SMB share. Its password is never answered, only whether there is
/// one.
#[derive(Debug, Clone, SimpleObject)]
pub struct SmbShare {
    pub id: u32,
    pub name: String,
    pub host: String,
    pub port: u16,
    /// The name of the share on the server.
    pub share: String,
    pub username: String,
    /// Empty for a local account on the server.
    pub domain: String,
    pub has_password: bool,
    /// Whether a connection the server does not encrypt is refused.
    pub require_encryption: bool,
    /// Whether every file sent is read back and compared before its local
    /// copy goes; otherwise only its size is compared.
    pub verify_uploads: bool,
}

impl From<SavedShare> for SmbShare {
    fn from(saved: SavedShare) -> Self {
        let ShareConfig {
            id,
            name,
            host,
            port,
            share,
            username,
            domain,
            password: _,
            require_encryption,
            verify_uploads,
        } = saved.share;
        Self {
            id,
            name,
            host,
            port,
            share,
            username,
            domain,
            has_password: saved.has_password,
            require_encryption,
            verify_uploads,
        }
    }
}

/// An SMB share to save. On an update, an optional field left out keeps what
/// is saved.
#[derive(InputObject)]
pub struct SmbShareInput {
    pub name: String,
    pub host: String,
    /// 445 for a new share when left out.
    pub port: Option<u16>,
    /// The name of the share on the server.
    pub share: String,
    pub username: String,
    /// Empty for a local account on the server.
    pub domain: Option<String>,
    pub password: Option<String>,
    /// Refuse a connection the server does not encrypt. Off for a new share
    /// when left out.
    pub require_encryption: Option<bool>,
    /// Read every file sent back and compare it before its local copy goes.
    /// On for a new share when left out.
    pub verify_uploads: Option<bool>,
}

impl SmbShareInput {
    // The share this input leaves over `saved`, its password only when the
    // input brings one.
    fn over(self, saved: ShareConfig) -> ShareConfig {
        ShareConfig {
            id: saved.id,
            name: self.name.trim().to_string(),
            host: self.host.trim().to_string(),
            port: self.port.unwrap_or(saved.port),
            share: self.share.trim().to_string(),
            username: self.username.trim().to_string(),
            domain: self
                .domain
                .map_or(saved.domain, |domain| domain.trim().to_string()),
            password: self.password.filter(|password| !password.is_empty()),
            require_encryption: self.require_encryption.unwrap_or(saved.require_encryption),
            verify_uploads: self.verify_uploads.unwrap_or(saved.verify_uploads),
        }
    }
}

/// What a test of an SMB share came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum SmbShareTestOutcome {
    /// Signed in, the share answered how much room it has, and it took a file.
    Ok,
    /// The route the share is reached on is down.
    RouteDown,
    /// The server does not answer.
    ShareUnreachable,
    /// The share answered that it is full.
    ShareFull,
    /// The account's quota on the share is used up.
    QuotaFull,
    ShareBusy,
    /// The user name or password was refused, or none is saved.
    SignInRefused,
    /// The server refused the session: it accepted the account, or does not say.
    SessionRefused,
    AccessDenied,
    /// The account may use the share and not write in a folder a category sends
    /// its jobs to.
    WriteRefused,
    /// Encryption is required and the server does not offer it.
    EncryptionUnavailable,
    /// The server requires encryption, which a session without an account cannot
    /// have.
    EncryptionRequired,
    /// The server has no share of that name.
    ShareNotFound,
    /// A reply failed its integrity check.
    Tampered,
    /// The server's answer has no meaning here.
    ProtocolError,
}

impl From<SendOutcome> for SmbShareTestOutcome {
    fn from(outcome: SendOutcome) -> Self {
        match outcome {
            SendOutcome::Wait(SendWait::RouteDown) => Self::RouteDown,
            SendOutcome::Wait(SendWait::ShareUnreachable) => Self::ShareUnreachable,
            SendOutcome::Wait(SendWait::ShareFull) => Self::ShareFull,
            SendOutcome::Wait(SendWait::QuotaFull) => Self::QuotaFull,
            SendOutcome::Wait(SendWait::ShareBusy) => Self::ShareBusy,
            SendOutcome::Fail(SendFailure::SignInRefused) => Self::SignInRefused,
            SendOutcome::Fail(SendFailure::SessionRefused) => Self::SessionRefused,
            SendOutcome::Fail(SendFailure::AccessDenied { .. }) => Self::AccessDenied,
            SendOutcome::Fail(SendFailure::EncryptionUnavailable) => Self::EncryptionUnavailable,
            SendOutcome::Fail(SendFailure::EncryptionRequired) => Self::EncryptionRequired,
            SendOutcome::Fail(SendFailure::ShareNotFound | SendFailure::ShareGone) => {
                Self::ShareNotFound
            }
            SendOutcome::Fail(SendFailure::Tampered) => Self::Tampered,
            // A test names no file, so none of these comes of one.
            SendOutcome::Fail(
                SendFailure::Protocol { .. }
                | SendFailure::NameInvalid { .. }
                | SendFailure::VerifyFailed { .. }
                | SendFailure::LocalRead { .. },
            ) => Self::ProtocolError,
        }
    }
}

#[derive(Debug, Clone, SimpleObject)]
pub struct SmbShareTestResult {
    pub outcome: SmbShareTestOutcome,
    /// The room the account has on the share; null unless the outcome is OK.
    pub free_bytes: Option<u64>,
    /// The size of the share; null unless the outcome is OK.
    pub total_bytes: Option<u64>,
    /// The folder the account may not write in, one of those the categories
    /// send to, relative to the share and `/`-separated, and empty for the
    /// share's root; null unless the outcome is WRITE_REFUSED.
    pub folder: Option<String>,
}

// The folders of the share the categories send their jobs to.
fn folders_on(categories: &[CategoryConfig], share_id: u32) -> BTreeSet<String> {
    categories
        .iter()
        .filter_map(|category| category.share_dest.as_ref())
        .filter(|dest| dest.share_id == share_id)
        .map(|dest| dest.folder.clone())
        .collect()
}

async fn tested(
    ctx: &Context<'_>,
    share: &ShareConfig,
    folders: &BTreeSet<String>,
) -> Result<std::result::Result<Space, ShareTestRefused>> {
    let connector = match ctx.data_opt::<Arc<dyn ShareConnector>>() {
        Some(connector) => Arc::clone(connector),
        None => match ctx.data::<SchedulerHandle>()?.proxy_runtime() {
            Some(runtime) => Arc::new(RoutedConnector(Arc::clone(&runtime.network))),
            None => return Ok(Err(ShareError::Dial(DialRefused::RouteDown).into())),
        },
    };
    let connection = match connector.connect(share).await {
        Ok(connection) => connection,
        Err(error) => return Ok(Err(error.into())),
    };
    let answer = test_share(&connection, folders).await;
    connection.close().await;
    Ok(answer)
}

// A category's folder on a share, as the share library writes it.
pub(crate) fn share_folder(folder: &str) -> std::result::Result<String, ShareRefusal> {
    SharePath::parse(folder.trim(), NamePolicy::Refuse)
        .map(|path| path.to_string())
        .map_err(ShareRefusal::FolderInvalid)
}

// Refuses a share that is not saved. Asked under the hold on the categories,
// which deleting a share takes too.
pub(crate) async fn require_share(ctx: &Context<'_>, id: u32) -> Result<()> {
    if stored(ctx, "smb_shares.exists", move |db| Ok(db.share_exists(id)?)).await? {
        Ok(())
    } else {
        Err(refusal_error(ShareRefusal::NotFound))
    }
}

async fn settings_of(ctx: &Context<'_>, id: u32) -> Result<SavedShare> {
    stored(ctx, "smb_shares.load", move |db| db.share_settings(id))
        .await?
        .ok_or_else(|| refusal_error(ShareRefusal::NotFound))
}

#[derive(Default)]
pub struct SmbSharesQuery;

#[Object]
impl SmbSharesQuery {
    /// Every saved SMB share, by id.
    #[graphql(guard = "AdminGuard")]
    async fn smb_shares(&self, ctx: &Context<'_>) -> Result<Vec<SmbShare>> {
        Ok(
            stored(ctx, "smb_shares.list", |db| db.list_share_settings())
                .await?
                .into_iter()
                .map(SmbShare::from)
                .collect(),
        )
    }
}

#[derive(Default)]
pub struct SmbSharesMutation;

#[Object]
impl SmbSharesMutation {
    /// Save a new SMB share.
    #[graphql(guard = "AdminGuard")]
    async fn add_smb_share(&self, ctx: &Context<'_>, input: SmbShareInput) -> Result<SmbShare> {
        let runtime = ctx.data::<SchedulerHandle>()?.proxy_runtime();
        let _guard = match &runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };
        let share = input.over(ShareConfig {
            port: DEFAULT_SMB_PORT,
            ..ShareConfig::default()
        });
        let id = stored(ctx, "smb_shares.add", move |db| db.insert_share(&share)).await?;
        // A share is a route's consumer.
        crate::proxies::refresh(ctx).await?;
        Ok(settings_of(ctx, id).await?.into())
    }

    /// Change a saved SMB share. A password left out keeps the saved one.
    #[graphql(guard = "AdminGuard")]
    async fn update_smb_share(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: SmbShareInput,
    ) -> Result<SmbShare> {
        let runtime = ctx.data::<SchedulerHandle>()?.proxy_runtime();
        let _guard = match &runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };
        let share = input.over(settings_of(ctx, id).await?.share);
        if !stored(ctx, "smb_shares.update", move |db| db.update_share(&share)).await? {
            return Err(refusal_error(ShareRefusal::NotFound));
        }
        crate::proxies::refresh(ctx).await?;
        Ok(settings_of(ctx, id).await?.into())
    }

    /// Delete a saved SMB share and its route. Refused while a category
    /// sends its jobs there.
    #[graphql(guard = "AdminGuard")]
    async fn delete_smb_share(&self, ctx: &Context<'_>, id: u32) -> Result<bool> {
        let runtime = ctx.data::<SchedulerHandle>()?.proxy_runtime();
        let _guard = match &runtime {
            Some(runtime) => Some(runtime.mutations.lock().await),
            None => None,
        };
        let held = category_writes().await;
        let deleted = stored(ctx, "smb_shares.delete", move |db| db.delete_share(id)).await?;
        drop(held);
        if !deleted {
            return Err(refusal_error(ShareRefusal::NotFound));
        }
        crate::proxies::refresh(ctx).await?;
        Ok(true)
    }

    /// Sign in to a saved SMB share over its route, ask how much room it has,
    /// and write and remove a small file in each folder a category sends its
    /// jobs to, or in its root when none does.
    #[graphql(guard = "AdminGuard")]
    async fn test_smb_share(&self, ctx: &Context<'_>, id: u32) -> Result<SmbShareTestResult> {
        let share = stored(ctx, "smb_shares.test", move |db| db.share(id))
            .await?
            .ok_or_else(|| refusal_error(ShareRefusal::NotFound))?;
        let folders = {
            let config = ctx.data::<SharedConfig>()?.read().await;
            folders_on(&config.categories, id)
        };
        let (outcome, folder) = match tested(ctx, &share, &folders).await? {
            Ok(space) => {
                return Ok(SmbShareTestResult {
                    outcome: SmbShareTestOutcome::Ok,
                    free_bytes: Some(space.free_bytes),
                    total_bytes: Some(space.total_bytes),
                    folder: None,
                });
            }
            Err(ShareTestRefused::WriteRefused { folder }) => {
                (SmbShareTestOutcome::WriteRefused, Some(folder.to_string()))
            }
            Err(ShareTestRefused::Share(error)) => (
                SendOutcome::of(error, About::Whole(&share.name)).into(),
                None,
            ),
            Err(ShareTestRefused::NoRandomness) => {
                return Err(crate::auth::graphql_error(
                    RefusalCode::Internal,
                    "the system gave no random bytes",
                ));
            }
        };
        Ok(SmbShareTestResult {
            outcome,
            free_bytes: None,
            total_bytes: None,
            folder,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_server_core::categories::ShareDestination;

    #[test]
    fn a_share_is_tested_where_its_own_categories_send() {
        let category = |share_dest: Option<(u32, &str)>| CategoryConfig {
            id: 1,
            name: "any".to_string(),
            dest_dir: None,
            aliases: String::new(),
            seeding: None,
            torrent_route: false,
            unpack: None,
            upload_cap: Default::default(),
            content_layout: None,
            incomplete: Default::default(),
            share_dest: share_dest.map(|(share_id, folder)| ShareDestination {
                share_id,
                folder: folder.to_string(),
            }),
        };
        let categories = [
            category(Some((1, "tv"))),
            category(Some((2, "films"))),
            category(Some((1, ""))),
            category(Some((1, "tv"))),
            category(None),
        ];
        assert_eq!(
            folders_on(&categories, 1),
            BTreeSet::from([String::new(), "tv".to_string()])
        );
        assert!(folders_on(&categories, 3).is_empty());
    }
}
