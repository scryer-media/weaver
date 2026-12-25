// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The stored side of pairing other devices with the Android app: one row per
// device, with the hash of the token it holds. Times are Unix seconds from the
// caller's clock.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime};

// The most devices paired at once.
pub const MAX_PAIRED_DEVICES: i64 = 32;
// How often one device's last use is written.
pub const LAST_SEEN_INTERVAL_SECS: i64 = 10 * 60;

// What kind of device paired, as its browser said once, at pairing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DevicePlatform {
    AndroidPhone,
    AndroidTablet,
    Iphone,
    Ipad,
    Mac,
    Windows,
    Linux,
    Other,
}

impl DevicePlatform {
    pub const ALL: [Self; 8] = [
        Self::AndroidPhone,
        Self::AndroidTablet,
        Self::Iphone,
        Self::Ipad,
        Self::Mac,
        Self::Windows,
        Self::Linux,
        Self::Other,
    ];

    // The platform in the database.
    pub fn code(self) -> &'static str {
        match self {
            Self::AndroidPhone => "android_phone",
            Self::AndroidTablet => "android_tablet",
            Self::Iphone => "iphone",
            Self::Ipad => "ipad",
            Self::Mac => "mac",
            Self::Windows => "windows",
            Self::Linux => "linux",
            Self::Other => "other",
        }
    }

    // A code this version does not know is a device of some other kind.
    pub fn from_code(code: &str) -> Self {
        Self::ALL
            .into_iter()
            .find(|platform| platform.code() == code)
            .unwrap_or(Self::Other)
    }

    // The platform a browser's `User-Agent` names. The first match wins:
    // every one of these also carries the name of something it is not. A
    // tablet that asks for desktop pages says it is a Mac or Linux.
    pub fn from_user_agent(user_agent: Option<&str>) -> Self {
        let Some(agent) = user_agent else {
            return Self::Other;
        };
        let names = |name: &str| agent.contains(name);
        if names("iPad") {
            Self::Ipad
        } else if names("iPhone") || names("iPod") {
            Self::Iphone
        } else if names("Android") {
            if names("Mobile") {
                Self::AndroidPhone
            } else {
                Self::AndroidTablet
            }
        } else if names("Windows NT") {
            Self::Windows
        } else if names("Macintosh") {
            Self::Mac
        } else if names("Linux") {
            Self::Linux
        } else {
            Self::Other
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairedDevice {
    pub id: i64,
    pub platform: DevicePlatform,
    pub paired_at: i64,
    pub last_seen_at: i64,
}

pub trait PairedDeviceQueries {
    // Stores a device and returns its id; `None` when the most devices are
    // already paired.
    fn insert_paired_device(
        &self,
        token_hash: &[u8; 32],
        platform: DevicePlatform,
        now: i64,
    ) -> Result<Option<i64>, StateError>;
    // The device that holds the token. One read, no write.
    fn paired_device(&self, token_hash: &[u8; 32]) -> Result<Option<PairedDevice>, StateError>;
    // Every device, newest first: never more than [`MAX_PAIRED_DEVICES`].
    fn paired_devices(&self) -> Result<Vec<PairedDevice>, StateError>;
    // Records a use, unless one was recorded in the last
    // [`LAST_SEEN_INTERVAL_SECS`]. Whether it was written.
    fn touch_paired_device(&self, id: i64, now: i64) -> Result<bool, StateError>;
    fn delete_paired_device(&self, id: i64) -> Result<bool, StateError>;
}

fn device(row: &SqlRow) -> Result<PairedDevice, StateError> {
    Ok(PairedDevice {
        id: row.i64("id")?,
        platform: DevicePlatform::from_code(&row.text("platform")?),
        paired_at: row.i64("paired_at")?,
        last_seen_at: row.i64("last_seen_at")?,
    })
}

impl PairedDeviceQueries for Database {
    fn insert_paired_device(
        &self,
        token_hash: &[u8; 32],
        platform: DevicePlatform,
        now: i64,
    ) -> Result<Option<i64>, StateError> {
        let datastore = self.datastore();
        let token_hash = token_hash.to_vec();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::InsertPairedDevice, |tx| {
                let token_hash = token_hash.clone();
                Box::pin(async move {
                    let paired = tx
                        .fetch_optional("SELECT COUNT(*) AS paired FROM paired_devices", &[])
                        .await?
                        .map_or(Ok(0), |row| row.i64("paired"))?;
                    if paired >= MAX_PAIRED_DEVICES {
                        return Ok(None);
                    }
                    tx.fetch_optional(
                        "INSERT INTO paired_devices (token_hash, platform, paired_at, last_seen_at)
                         VALUES ({}, {}, {}, {}) RETURNING id",
                        &[
                            SqlArg::Bytes(token_hash),
                            SqlArg::Text(platform.code().to_owned()),
                            SqlArg::I64(now),
                            SqlArg::I64(now),
                        ],
                    )
                    .await?
                    .ok_or_else(|| {
                        StateError::Database("a new paired device returned no id".into())
                    })?
                    .i64("id")
                    .map(Some)
                })
            })
            .await
        })
    }

    fn paired_device(&self, token_hash: &[u8; 32]) -> Result<Option<PairedDevice>, StateError> {
        let datastore = self.datastore();
        let token_hash = token_hash.to_vec();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT id, platform, paired_at, last_seen_at
                 FROM paired_devices WHERE token_hash = {}",
                &[SqlArg::Bytes(token_hash)],
            )
            .await?
            .as_ref()
            .map(device)
            .transpose()
        })
    }

    fn paired_devices(&self) -> Result<Vec<PairedDevice>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, platform, paired_at, last_seen_at
                 FROM paired_devices ORDER BY id DESC LIMIT {}",
                &[SqlArg::I64(MAX_PAIRED_DEVICES)],
            )
            .await?
            .iter()
            .map(device)
            .collect()
        })
    }

    fn touch_paired_device(&self, id: i64, now: i64) -> Result<bool, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            let written = SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE paired_devices SET last_seen_at = {} WHERE id = {} AND last_seen_at <= {}",
                &[
                    SqlArg::I64(now),
                    SqlArg::I64(id),
                    SqlArg::I64(now - LAST_SEEN_INTERVAL_SECS),
                ],
            )
            .await?;
            Ok(written > 0)
        })
    }

    fn delete_paired_device(&self, id: i64) -> Result<bool, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            let removed = SqlRuntime::execute(
                datastore.write_exec(),
                "DELETE FROM paired_devices WHERE id = {}",
                &[SqlArg::I64(id)],
            )
            .await?;
            Ok(removed > 0)
        })
    }
}
