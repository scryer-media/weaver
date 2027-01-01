// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The confirmations the operator asked not to be shown again, kept for the
//! instance as a setting beside the saved appearance. The web owns the ids;
//! the server keeps any id of the allowed shape, up to a bound.

use std::sync::{Arc, Mutex};

use tokio::sync::watch;
use weaver_json::json;
use weaver_server_core::persistence::ConfirmationStoreFault;
use weaver_server_core::settings::persistence::SettingsPersistenceQueries;
use weaver_server_core::settings::queries::SettingsQueries;
use weaver_server_core::{Database, Refusal, StateError};

use weaver_server_api_core::refusal_code::RefusalCode;

const KEY: &str = "web.dismissed_confirmations.v1";

/// The longest id, in characters.
pub const MAX_ID_CHARS: usize = 64;
/// The most ids kept.
pub const MAX_DISMISSED: usize = 64;

/// Whether `id` has the shape of a confirmation id.
pub fn valid_id(id: &str) -> bool {
    (1..=MAX_ID_CHARS).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
}

#[derive(Clone, Default)]
pub struct DismissedConfirmations {
    saved: watch::Sender<Vec<String>>,
    // Only writers take this lock, inside a blocking database task.
    writer: Arc<Mutex<()>>,
}

impl DismissedConfirmations {
    /// The saved ids. A value that does not decode reads as none dismissed,
    /// and only ids of the allowed shape, at most the bound, are taken.
    pub fn load(db: &Database) -> Result<Self, StateError> {
        let ids: Vec<String> = db
            .get_setting(KEY)?
            .and_then(|value| weaver_json::from_str::<Vec<String>>(&value).ok())
            .unwrap_or_default()
            .into_iter()
            .filter(|id| valid_id(id))
            .take(MAX_DISMISSED)
            .collect();
        Ok(Self {
            saved: watch::Sender::new(ids),
            ..Self::default()
        })
    }

    pub fn current(&self) -> Vec<String> {
        self.saved.borrow().clone()
    }

    /// Keeps `id` dismissed and answers every dismissed id. An id already
    /// kept is answered without a write.
    pub fn dismiss(&self, db: &Database, id: String) -> Result<Vec<String>, StateError> {
        if !valid_id(&id) {
            return Err(refused(
                RefusalCode::ConfirmationIdInvalid,
                format!(
                    "A confirmation id is 1 to {MAX_ID_CHARS} characters of a-z, 0-9, '.' and '-'."
                ),
            ));
        }
        let _writer = self
            .writer
            .lock()
            .map_err(|_| ConfirmationStoreFault::WriterGone)?;
        let mut ids = self.current();
        if ids.contains(&id) {
            return Ok(ids);
        }
        if ids.len() >= MAX_DISMISSED {
            return Err(refused(
                RefusalCode::ConfirmationsFull,
                format!("At most {MAX_DISMISSED} confirmations are kept dismissed."),
            ));
        }
        ids.push(id);
        let value = weaver_json::to_string(&ids).map_err(ConfirmationStoreFault::Unwritable)?;
        db.set_setting(KEY, &value)?;
        self.saved.send_replace(ids.clone());
        Ok(ids)
    }
}

fn refused(code: RefusalCode, message: String) -> StateError {
    let mut params = weaver_json::Map::new();
    params.insert("maxIdChars", json!(MAX_ID_CHARS));
    params.insert("maxDismissed", json!(MAX_DISMISSED));
    StateError::Refused(Refusal {
        code,
        reason: None,
        message,
        params,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dismissed_ids_are_stored_as_the_text_they_were_before() {
        let db = Database::open_in_memory().unwrap();
        let confirmations = DismissedConfirmations::load(&db).unwrap();
        for id in ["torrent.remove", "job-2"] {
            let ids = confirmations.dismiss(&db, id.to_string()).unwrap();
            assert_eq!(
                db.get_setting(KEY).unwrap(),
                serde_json::to_string(&ids).ok()
            );
        }
    }
}
