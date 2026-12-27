// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the operator chose for the starter list, and the signed list last
//! fetched. The operator's own list is in `sources`.

use super::*;
use crate::persistence::WriteLabel;
use std::num::NonZeroU32;

/// The most a list may weigh, and the most its bundle may.
pub const MAX_LIST_BYTES: usize = 1 << 20;
pub const MAX_BUNDLE_BYTES: usize = 64 << 10;

/// Whether the signed list is kept current until the operator says.
const AUTO_UPDATE_BY_DEFAULT: bool = false;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListSettings {
    /// Newer signed lists are fetched and used.
    pub auto_update: bool,
    /// Neither the list Weaver was built with nor a newer one is used.
    pub built_in_disabled: bool,
}

impl Default for ListSettings {
    fn default() -> Self {
        Self {
            auto_update: AUTO_UPDATE_BY_DEFAULT,
            built_in_disabled: false,
        }
    }
}

/// A signed list as it was fetched. Nothing about it is trusted until its
/// bundle verifies again.
#[derive(Clone)]
pub struct StoredSignedList {
    pub release: NonZeroU32,
    pub list: Vec<u8>,
    pub bundle: Vec<u8>,
}

fn flag(row: &SqlRow, column: &str) -> I2pResult<bool> {
    match row.i32(column).map_err(storage)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(refused()),
    }
}

impl SqlRouterStore {
    pub async fn list_settings(&self) -> I2pResult<ListSettings> {
        let row = Sql::fetch_optional(
            self.db.read_exec(),
            "SELECT auto_update, built_in_disabled FROM i2p_list_settings WHERE id = 1",
            &[],
        )
        .await
        .map_err(storage)?;
        let Some(row) = row else {
            return Ok(ListSettings::default());
        };
        Ok(ListSettings {
            auto_update: flag(&row, "auto_update")?,
            built_in_disabled: flag(&row, "built_in_disabled")?,
        })
    }

    pub async fn save_list_settings(&self, settings: ListSettings) -> I2pResult<()> {
        Sql::execute(
            self.db.write_exec(),
            "INSERT INTO i2p_list_settings (id, auto_update, built_in_disabled)
             VALUES (1, {}, {})
             ON CONFLICT (id) DO UPDATE SET auto_update = excluded.auto_update,
                 built_in_disabled = excluded.built_in_disabled",
            &[
                Arg::I32(i32::from(settings.auto_update)),
                Arg::I32(i32::from(settings.built_in_disabled)),
            ],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// The stored signed list when its release is above `above`.
    pub async fn signed_list(&self, above: NonZeroU32) -> I2pResult<Option<StoredSignedList>> {
        let row = Sql::fetch_optional(
            self.db.read_exec(),
            "SELECT release, list, bundle FROM i2p_signed_list WHERE id = 1 AND release > {}",
            &[Arg::I64(above.get().into())],
        )
        .await
        .map_err(storage)?;
        row.map(|row| {
            Ok(StoredSignedList {
                release: u32::try_from(row.i64("release").map_err(storage)?)
                    .ok()
                    .and_then(NonZeroU32::new)
                    .ok_or_else(refused)?,
                list: row.bytes("list").map_err(storage)?,
                bundle: row.bytes("bundle").map_err(storage)?,
            })
        })
        .transpose()
    }

    /// Keep `fetched` in place of an older one. False when what is stored
    /// is as new, which stays.
    pub async fn save_signed_list(&self, fetched: StoredSignedList) -> I2pResult<bool> {
        if !(1..=MAX_LIST_BYTES).contains(&fetched.list.len())
            || !(1..=MAX_BUNDLE_BYTES).contains(&fetched.bundle.len())
        {
            return Err(refused());
        }
        let args = Arc::new([
            Arg::I64(fetched.release.get().into()),
            Arg::Bytes(fetched.list),
            Arg::Bytes(fetched.bundle),
        ]);
        let written = Sql::run_in_transaction(&self.db, WriteLabel::I2pSaveSignedList, move |tx| {
            let args = Arc::clone(&args);
            Box::pin(async move {
                tx.execute(
                    "INSERT INTO i2p_signed_list (id, release, list, bundle)
                     VALUES (1, {}, {}, {})
                     ON CONFLICT (id) DO UPDATE SET release = excluded.release,
                         list = excluded.list, bundle = excluded.bundle
                      WHERE i2p_signed_list.release < excluded.release",
                    args.as_ref(),
                )
                .await
            })
        })
        .await
        .map_err(fault_of)?;
        Ok(written > 0)
    }
}
