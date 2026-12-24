// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::categories::CategoryConfig;
use crate::categories::model::{IncompleteFolder, ShareDestination};
use crate::settings::model::ContentLayout;
use crate::settings::{Leaf, SeedingPolicy};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRow};

pub const CATEGORY_COLUMNS: &str = "id, name, dest_dir, aliases, seeding, torrent_route, unpack, upload_cap, content_layout, \
     incomplete_dir, incomplete_off, share_id, share_folder";

#[derive(Debug, Clone, PartialEq)]
pub struct CategoryRecord {
    pub id: u32,
    pub name: String,
    pub dest_dir: Option<String>,
    pub aliases: String,
    pub seeding: Option<SeedingPolicy>,
    pub torrent_route: bool,
    pub unpack: Option<bool>,
    pub upload_cap: Leaf<u64>,
    pub content_layout: Option<ContentLayout>,
    pub incomplete_dir: Option<String>,
    pub incomplete_off: bool,
    pub share_dest: Option<ShareDestination>,
}

impl CategoryRecord {
    pub fn into_config(self) -> CategoryConfig {
        CategoryConfig {
            id: self.id,
            name: self.name,
            dest_dir: self.dest_dir,
            aliases: self.aliases,
            seeding: self.seeding,
            torrent_route: self.torrent_route,
            unpack: self.unpack,
            upload_cap: self.upload_cap,
            content_layout: self.content_layout,
            incomplete: IncompleteFolder::stored(self.incomplete_dir, self.incomplete_off),
            share_dest: self.share_dest,
        }
    }

    pub fn from_config(category: &CategoryConfig) -> Self {
        Self {
            id: category.id,
            name: category.name.clone(),
            dest_dir: category.dest_dir.clone(),
            aliases: category.aliases.clone(),
            seeding: category.seeding,
            torrent_route: category.torrent_route,
            unpack: category.unpack,
            upload_cap: category.upload_cap,
            content_layout: category.content_layout,
            incomplete_dir: category.incomplete.dir().map(str::to_owned),
            incomplete_off: category.incomplete.is_off(),
            share_dest: category.share_dest.clone(),
        }
    }

    pub fn from_row(row: &SqlRow) -> Result<Self, StateError> {
        let seeding = row
            .opt_text("seeding")?
            .map(|json| {
                weaver_json::from_str(&json).map_err(|error| {
                    StateError::Database(format!("category seeding policy is not valid: {error}"))
                })
            })
            .transpose()?;
        Ok(Self {
            id: row.i32("id")? as u32,
            name: row.text("name")?,
            dest_dir: row.opt_text("dest_dir")?,
            aliases: row.text("aliases")?,
            seeding: SeedingPolicy::kept(seeding),
            torrent_route: row.bool("torrent_route")?,
            unpack: row.opt_bool("unpack")?,
            upload_cap: {
                let text = row.opt_text("upload_cap")?;
                Leaf::from_text(text.as_deref()).ok_or_else(|| {
                    StateError::Database(format!(
                        "category upload cap {} is not valid",
                        text.unwrap_or_default()
                    ))
                })?
            },
            content_layout: row
                .opt_text("content_layout")?
                .map(|text| {
                    ContentLayout::parse(&text).ok_or_else(|| {
                        StateError::Database(format!("category content layout {text} is not valid"))
                    })
                })
                .transpose()?,
            incomplete_dir: row.opt_text("incomplete_dir")?,
            incomplete_off: row.bool("incomplete_off")?,
            share_dest: match (row.opt_i64("share_id")?, row.opt_text("share_folder")?) {
                (Some(share_id), Some(folder)) => Some(ShareDestination {
                    share_id: u32::try_from(share_id).map_err(|_| {
                        StateError::Database(
                            "category share id is outside the supported range".into(),
                        )
                    })?,
                    folder,
                }),
                (None, None) => None,
                (Some(_), None) | (None, Some(_)) => {
                    return Err(StateError::Database(
                        "category share destination names only a share or only a folder".into(),
                    ));
                }
            },
        })
    }

    // Bind order matches `CATEGORY_COLUMNS`.
    pub fn into_args(self) -> Result<Vec<SqlArg>, StateError> {
        let seeding = SeedingPolicy::kept(self.seeding)
            .map(|policy| weaver_json::to_string(&policy))
            .transpose()
            .map_err(|error| StateError::Database(error.to_string()))?;
        let (share_id, share_folder) = self
            .share_dest
            .map(|dest| (i64::from(dest.share_id), dest.folder))
            .unzip();
        Ok(vec![
            SqlArg::I64(i64::from(self.id)),
            SqlArg::Text(self.name),
            SqlArg::OptText(self.dest_dir),
            SqlArg::Text(self.aliases),
            SqlArg::OptText(seeding),
            SqlArg::Bool(self.torrent_route),
            SqlArg::OptBool(self.unpack),
            SqlArg::OptText(self.upload_cap.to_text()),
            SqlArg::OptText(self.content_layout.map(|layout| layout.as_str().to_owned())),
            SqlArg::OptText(self.incomplete_dir),
            SqlArg::Bool(self.incomplete_off),
            SqlArg::OptI64(share_id),
            SqlArg::OptText(share_folder),
        ])
    }
}
