// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, MaybeUndefined, Object, Result};
use tracing::info;
use weaver_server_core::categories::persistence::CategoriesPersistenceQueries;

use weaver_server_api_core::auth::{AdminGuard, graphql_error};
use weaver_server_api_core::observability::{
    refusal_error, spawn_blocking_db, state_error, watch_folder_error, with_timed_config_read,
    with_timed_config_write,
};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_shared::shares::{require_share, share_folder};
use weaver_server_api_types::categories::types::{Category, CategoryInput};
use weaver_server_core::Database;
use weaver_server_core::categories::{
    CategoryConfig, Made, ShareDestination, category_writes, make_category, remove_categories,
};
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::settings::folders::take_job_folder;
use weaver_server_core::watch_folder::WatchFolderService;

#[derive(Default)]
pub struct CategoriesMutation;

fn validate_category_name(name: &str, dest_dir: Option<&str>) -> Result<()> {
    if dest_dir.is_none_or(str::is_empty) {
        weaver_server_core::categories::validate_category_path_component(name)
            .map_err(|error| graphql_error(RefusalCode::InvalidInput, error.to_string()))?;
    }
    Ok(())
}

// The folder a category's jobs are delivered to, in place of the one `saved`.
async fn check_dest_dir(dest_dir: Option<&str>, saved: Option<&str>) -> Result<()> {
    match dest_dir {
        Some(dir) => take_job_folder(dir, saved)
            .await
            .map_err(|refused| graphql_error(RefusalCode::InvalidInput, refused.to_string())),
        None => Ok(()),
    }
}

// The category `input` asks for, before it has an id. Refused only for its
// name or its torrent settings.
fn new_category(input: &CategoryInput) -> Result<CategoryConfig> {
    let name = input.name.trim().to_string();
    if name.is_empty() {
        return Err(graphql_error(
            RefusalCode::InvalidInput,
            "category name must not be empty",
        ));
    }
    let dest_dir = input.dest_dir.clone().filter(|value| !value.is_empty());
    validate_category_name(&name, dest_dir.as_deref())?;
    let fields = input.torrent_fields(&name, None)?;

    // Made by the one owner of making a category, which a torrent add
    // that names a new one makes it through too.
    Ok(CategoryConfig {
        dest_dir,
        aliases: input.aliases.clone(),
        seeding: fields.seeding,
        torrent_route: fields.torrent_route,
        unpack: fields.unpack,
        upload_cap: fields.upload_cap,
        content_layout: fields.content_layout,
        incomplete: fields.incomplete,
        ..CategoryConfig::named(name.clone())
    })
}

async fn after_categories_added(ctx: &Context<'_>) -> Result<()> {
    reconcile_watch_folder(ctx).await?;
    // A category is a torrent route's consumer.
    weaver_server_api_shared::routes::refresh(ctx).await?;
    weaver_server_api_shared::torrents::reconcile(ctx).await
}

/// What adding one of several categories came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CategoryAddition {
    Added,
    /// Saved without this folder, which jobs cannot be delivered to.
    AddedWithoutFolder(String),
    /// A category has the name already, and is left as it is.
    AlreadySaved,
    /// The name cannot be a category's.
    NameRefused,
}

/// Adds a category for each name, with the folder it is given, one outcome
/// for each in order. What follows a new category runs once, after the last.
pub(crate) async fn add_named_categories(
    ctx: &Context<'_>,
    categories: Vec<(String, Option<String>)>,
) -> Result<Vec<CategoryAddition>> {
    let config = ctx.data::<SharedConfig>()?;
    let db = ctx.data::<Database>()?;
    let held = category_writes().await;
    let mut added = false;
    let stored = async {
        let mut outcomes = Vec::with_capacity(categories.len());
        for (name, dest_dir) in categories {
            let (dest_dir, refused_dir) = match check_dest_dir(dest_dir.as_deref(), None).await {
                Ok(()) => (dest_dir, None),
                Err(_) => (None, dest_dir),
            };
            // Only the name can still be refused: the input gives nothing
            // else to check.
            let Ok(category) = new_category(&CategoryInput {
                name,
                dest_dir,
                ..Default::default()
            }) else {
                outcomes.push(CategoryAddition::NameRefused);
                continue;
            };
            outcomes.push(
                match make_category(&held, config, db, category)
                    .await
                    .map_err(state_error)?
                {
                    Made::New(category) => {
                        info!(id = category.id, name = %category.name, "category added");
                        added = true;
                        refused_dir.map_or(
                            CategoryAddition::Added,
                            CategoryAddition::AddedWithoutFolder,
                        )
                    }
                    Made::There(_) => CategoryAddition::AlreadySaved,
                },
            );
        }
        Ok(outcomes)
    }
    .await;
    drop(held);
    // The categories made before a failure are put in force too.
    if added {
        after_categories_added(ctx).await?;
    }
    stored
}

// Where the input sends the category's jobs, `None` when it leaves that as
// it is. Asked under the hold on the categories, so the share named is not
// deleted before the category is saved.
async fn share_destination(
    ctx: &Context<'_>,
    input: &CategoryInput,
) -> Result<Option<Option<ShareDestination>>> {
    Ok(match &input.share_dest {
        MaybeUndefined::Undefined => None,
        MaybeUndefined::Null => Some(None),
        MaybeUndefined::Value(dest) => {
            let folder = share_folder(&dest.folder).map_err(refusal_error)?;
            require_share(ctx, dest.share_id).await?;
            Some(Some(ShareDestination {
                share_id: dest.share_id,
                folder,
            }))
        }
    })
}

#[Object]
impl CategoriesMutation {
    /// Add a new category.
    #[graphql(guard = "AdminGuard")]
    async fn add_category(&self, ctx: &Context<'_>, input: CategoryInput) -> Result<Category> {
        let config = ctx.data::<SharedConfig>()?;
        let db = ctx.data::<Database>()?;
        let held = category_writes().await;

        let mut category = new_category(&input)?;
        check_dest_dir(category.dest_dir.as_deref(), None).await?;
        category.share_dest = share_destination(ctx, &input).await?.unwrap_or(None);
        let name = category.name.clone();
        let added = match make_category(&held, config, db, category)
            .await
            .map_err(state_error)?
        {
            Made::New(category) => category,
            Made::There(_) => {
                return Err(graphql_error(
                    RefusalCode::NameTaken,
                    format!("category '{name}' already exists"),
                ));
            }
        };
        drop(held);
        let id = added.id;
        let added = Category::from(&added);

        info!(id, name = %name, "category added");
        after_categories_added(ctx).await?;
        Ok(added)
    }
    /// Update a category by ID.
    #[graphql(guard = "AdminGuard")]
    async fn update_category(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: CategoryInput,
    ) -> Result<Category> {
        let config = ctx.data::<SharedConfig>()?;
        let db = ctx.data::<Database>()?;
        let _held = category_writes().await;

        let name = input.name.trim().to_string();
        if name.is_empty() {
            return Err(graphql_error(
                RefusalCode::InvalidInput,
                "category name must not be empty",
            ));
        }
        let dest_dir = input.dest_dir.clone().filter(|value| !value.is_empty());
        validate_category_name(&name, dest_dir.as_deref())?;
        let saved_dir = config
            .read()
            .await
            .categories
            .iter()
            .find(|category| category.id == id)
            .and_then(|category| category.dest_dir.clone());
        check_dest_dir(dest_dir.as_deref(), saved_dir.as_deref()).await?;
        let share_dest = share_destination(ctx, &input).await?;

        let updated = with_timed_config_read(
            config,
            "categories.mutation.update_category.prepare",
            |cfg| {
                let current = cfg
                    .categories
                    .iter()
                    .find(|category| category.id == id)
                    .ok_or_else(|| {
                        graphql_error(RefusalCode::NotFound, format!("category {id} not found"))
                    })?;

                if !current.name.eq_ignore_ascii_case(&name)
                    && cfg
                        .categories
                        .iter()
                        .any(|other| other.id != id && other.name.eq_ignore_ascii_case(&name))
                {
                    return Err(graphql_error(
                        RefusalCode::NameTaken,
                        format!("category '{name}' already exists"),
                    ));
                }

                let fields = input.torrent_fields(&name, Some(current))?;
                Ok(weaver_server_core::categories::CategoryConfig {
                    share_dest: share_dest
                        .clone()
                        .unwrap_or_else(|| current.share_dest.clone()),
                    id,
                    name: name.clone(),
                    dest_dir: dest_dir.clone(),
                    aliases: input.aliases.clone(),
                    seeding: fields.seeding,
                    torrent_route: fields.torrent_route,
                    unpack: fields.unpack,
                    upload_cap: fields.upload_cap,
                    content_layout: fields.content_layout,
                    incomplete: fields.incomplete,
                })
            },
        )
        .await?;

        {
            let db = db.clone();
            let persisted_category = updated.clone();
            spawn_blocking_db("categories.mutation.update_category.persist", move || {
                db.update_category(&persisted_category)
            })
            .await?;
        }

        let updated_category = with_timed_config_write(
            config,
            "categories.mutation.update_category.apply",
            move |cfg| {
                if let Some(category) = cfg.categories.iter_mut().find(|category| category.id == id)
                {
                    *category = updated.clone();
                    Category::from(&*category)
                } else {
                    cfg.categories.push(updated.clone());
                    Category::from(&updated)
                }
            },
        )
        .await;

        info!(id, "category updated");
        reconcile_watch_folder(ctx).await?;
        // A category is a torrent route's consumer.
        weaver_server_api_shared::routes::refresh(ctx).await?;
        weaver_server_api_shared::torrents::reconcile(ctx).await?;
        Ok(updated_category)
    }
    /// Remove a category by ID.
    #[graphql(guard = "AdminGuard")]
    async fn remove_category(&self, ctx: &Context<'_>, id: u32) -> Result<Vec<Category>> {
        let config = ctx.data::<SharedConfig>()?;
        let db = ctx.data::<Database>()?;
        let held = category_writes().await;
        let removed = remove_categories(&held, config, db, &[id])
            .await
            .map_err(state_error)?;
        if removed.is_empty() {
            return Err(graphql_error(
                RefusalCode::NotFound,
                format!("category {id} not found"),
            ));
        }
        let remaining: Vec<Category> = config
            .read()
            .await
            .categories
            .iter()
            .map(Category::from)
            .collect();
        drop(held);

        info!(id, "category removed");
        reconcile_watch_folder(ctx).await?;
        // A category is a torrent route's consumer.
        weaver_server_api_shared::routes::refresh(ctx).await?;
        weaver_server_api_shared::torrents::reconcile(ctx).await?;
        Ok(remaining)
    }
}

async fn reconcile_watch_folder(ctx: &Context<'_>) -> Result<()> {
    ctx.data::<WatchFolderService>()?
        .reconcile_from_config()
        .await
        .map_err(watch_folder_error)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::sync::{RwLock, oneshot};

    use weaver_server_api_core::observability::{
        persist_then_update_config, with_timed_config_read,
    };

    use super::*;

    fn test_config() -> SharedConfig {
        Arc::new(RwLock::new(weaver_server_core::settings::Config {
            seeding: None,
            upload_cap: None,
            torrent: Default::default(),
            posting: Default::default(),
            data_dir: "/tmp/weaver".to_string(),
            hardware_profile: None,
            intermediate_dir: None,
            complete_dir: None,
            servers: vec![],
            categories: vec![],
            retry: None,
            bandwidth: Default::default(),
            cleanup_after_extract: None,
            delete_failed_job_files: None,
            history_retention_days: None,
            propagation_delay_secs: None,
            max_concurrent_nzbs: None,
            watch_folder: weaver_server_core::watch_folder::WatchFolderConfig::default(),
            duplicate_policy: weaver_server_core::jobs::DuplicatePolicy::default(),
            direct_store: None,
            delivery_naming: None,
            metrics: Default::default(),
            config_path: None,
        }))
    }

    #[tokio::test]
    async fn slow_persist_does_not_block_category_reads() {
        let config = test_config();
        let (release_tx, release_rx) = oneshot::channel();

        let update_task = tokio::spawn({
            let config = config.clone();
            async move {
                persist_then_update_config(
                    &config,
                    "tests.categories.persist_then_update",
                    async move {
                        release_rx.await.expect("release signal should arrive");
                        Ok(())
                    },
                    |cfg| {
                        cfg.categories
                            .push(weaver_server_core::categories::CategoryConfig {
                                share_dest: None,
                                incomplete: Default::default(),
                                seeding: None,
                                upload_cap: Default::default(),
                                content_layout: None,
                                torrent_route: false,
                                unpack: None,
                                id: 1,
                                name: "tv".to_string(),
                                dest_dir: None,
                                aliases: String::new(),
                            });
                    },
                )
                .await
                .expect("category update should succeed");
            }
        });

        tokio::task::yield_now().await;

        let category_count =
            with_timed_config_read(&config, "tests.categories.read", |cfg| cfg.categories.len())
                .await;
        assert_eq!(category_count, 0);

        release_tx
            .send(())
            .expect("update task should still be waiting");
        update_task
            .await
            .expect("update task should finish cleanly");
    }
}
