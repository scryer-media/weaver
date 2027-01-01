// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::{Arc, RwLock};

#[derive(Clone)]
pub struct SystemRuntimeContext {
    pub profile: Arc<RwLock<weaver_server_core::runtime::system_profile::SystemProfile>>,
    pub started_at: std::time::Instant,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CallerIdentity {
    Local([u8; 32]),
    Jwt([u8; 32]),
    ApiKey([u8; 32]),
    // A running script, named by its run. It is a caller only for as long as
    // that run lasts.
    ScriptRun(String),
    // An app the operator linked, named by its link.
    OauthGrant(i64),
    // The Android app this server runs in, by the token drawn at this start.
    Device,
    // A device paired with that app, named by its row.
    PairedDevice(i64),
}
