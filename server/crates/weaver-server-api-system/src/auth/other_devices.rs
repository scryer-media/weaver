// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Enum, Error, Result, SimpleObject};
use weaver_server_core::Database;
use weaver_server_core::auth::pairing::{Pairing, PairingErrorCode, PairingService};
use weaver_server_core::auth::{
    DevicePlatform, PairedDevice as StoredDevice, PairedDeviceQueries, RandomUnavailable,
};
use weaver_server_core::security::{RuntimeSecurityConfig, SETTING_OTHER_DEVICES, StoredSwitch};
use weaver_server_core::settings::persistence::SettingsPersistenceQueries;

use weaver_server_api_core::auth::{graphql_error, internal_error};
use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;

fn refused(code: PairingErrorCode) -> Error {
    let message = match code {
        PairingErrorCode::Unavailable => {
            "only the Android app that runs Weaver can pair other devices"
        }
        PairingErrorCode::OtherDevicesOff => "other devices are not allowed",
        PairingErrorCode::RandomUnavailable => "the system has no random bytes for a code",
        PairingErrorCode::WrongCode
        | PairingErrorCode::Paused
        | PairingErrorCode::Closed
        | PairingErrorCode::TooManyDevices
        | PairingErrorCode::Internal => "the device could not be paired",
    };
    graphql_error(RefusalCode::Pairing(code), message)
}

/// What kind of device is paired.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum PairedDevicePlatform {
    AndroidPhone,
    AndroidTablet,
    Iphone,
    Ipad,
    Mac,
    Windows,
    Linux,
    Other,
}

impl From<DevicePlatform> for PairedDevicePlatform {
    fn from(platform: DevicePlatform) -> Self {
        match platform {
            DevicePlatform::AndroidPhone => Self::AndroidPhone,
            DevicePlatform::AndroidTablet => Self::AndroidTablet,
            DevicePlatform::Iphone => Self::Iphone,
            DevicePlatform::Ipad => Self::Ipad,
            DevicePlatform::Mac => Self::Mac,
            DevicePlatform::Windows => Self::Windows,
            DevicePlatform::Linux => Self::Linux,
            DevicePlatform::Other => Self::Other,
        }
    }
}

/// A device paired with the Android app that runs this server.
#[derive(Debug, Clone, SimpleObject)]
pub struct PairedDevice {
    pub id: i64,
    pub platform: PairedDevicePlatform,
    /// When the device was paired, in milliseconds since 1970.
    pub paired_at: f64,
    /// When the device last used Weaver, to about ten minutes, in
    /// milliseconds since 1970.
    pub last_seen_at: f64,
}

impl From<StoredDevice> for PairedDevice {
    fn from(device: StoredDevice) -> Self {
        Self {
            id: device.id,
            platform: device.platform.into(),
            paired_at: device.paired_at as f64 * 1000.0,
            last_seen_at: device.last_seen_at as f64 * 1000.0,
        }
    }
}

/// Whether other devices may use this server, and the ones paired with it.
#[derive(Debug, Clone, SimpleObject)]
pub struct OtherDevices {
    pub enabled: bool,
    /// The paired devices, newest first: at most 32.
    pub devices: Vec<PairedDevice>,
}

/// The pairing code on show, or how long pairing stays paused.
#[derive(Clone, SimpleObject)]
pub struct PairingState {
    /// Six characters. Null while pairing is paused.
    pub code: Option<String>,
    /// When the code stops working, in milliseconds since 1970.
    pub expires_at: Option<f64>,
    /// When pairing starts again after too many wrong codes, in milliseconds
    /// since 1970.
    pub paused_until: Option<f64>,
}

impl From<Pairing> for PairingState {
    fn from(pairing: Pairing) -> Self {
        match pairing {
            Pairing::Open(shown) => Self {
                code: Some(shown.code),
                expires_at: Some(shown.expires_at as f64 * 1000.0),
                paused_until: None,
            },
            Pairing::Paused { until } => Self {
                code: None,
                expires_at: None,
                paused_until: Some(until as f64 * 1000.0),
            },
        }
    }
}

weaver_server_api_core::selected_field::selected_fields! {
    OtherDevicesField of "OtherDevices" {
        Devices => "devices",
    }
}

pub(crate) async fn list(ctx: &Context<'_>) -> Result<OtherDevices> {
    let enabled = ctx.data::<RuntimeSecurityConfig>()?.other_devices_allowed();
    // The rows are read only when they are asked for.
    let devices = if OtherDevicesField::Devices.asked(&ctx.look_ahead()) {
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(move || db.paired_devices(), state_error).await?
    } else {
        Vec::new()
    };
    Ok(OtherDevices {
        enabled,
        devices: devices.into_iter().map(Into::into).collect(),
    })
}

pub(crate) async fn set(ctx: &Context<'_>, enabled: bool) -> Result<OtherDevices> {
    let security = ctx.data::<RuntimeSecurityConfig>()?;
    if !security.device_session_open() {
        return Err(refused(PairingErrorCode::Unavailable));
    }
    let db = ctx.data::<Database>()?.clone();
    let saving = security.clone();
    // Written and published as one step, as the MCP switch is.
    spawn_blocking_with(
        move || {
            saving.save_stored_other_devices(enabled, || {
                db.set_setting(SETTING_OTHER_DEVICES, StoredSwitch::stored(enabled))
            })
        },
        state_error,
    )
    .await?;
    if !enabled {
        service(ctx)?.close();
    }
    tracing::info!(enabled, "other devices switch changed");
    list(ctx).await
}

pub(crate) async fn remove(ctx: &Context<'_>, id: i64) -> Result<bool> {
    let db = ctx.data::<Database>()?.clone();
    let removed = spawn_blocking_with(move || db.delete_paired_device(id), state_error).await?;
    if removed {
        tracing::info!(device = id, "paired device removed");
    }
    Ok(removed)
}

pub(crate) fn open_pairing(ctx: &Context<'_>) -> Result<PairingState> {
    if !ctx.data::<RuntimeSecurityConfig>()?.other_devices_allowed() {
        return Err(refused(PairingErrorCode::OtherDevicesOff));
    }
    match service(ctx)?.open() {
        Ok(pairing) => Ok(pairing.into()),
        Err(RandomUnavailable) => Err(refused(PairingErrorCode::RandomUnavailable)),
    }
}

pub(crate) fn close_pairing(ctx: &Context<'_>) -> Result<bool> {
    service(ctx)?.close();
    Ok(true)
}

fn service<'a>(ctx: &Context<'a>) -> Result<&'a PairingService> {
    ctx.data::<PairingService>()
        .map_err(|_| internal_error("pairing is not available"))
}
