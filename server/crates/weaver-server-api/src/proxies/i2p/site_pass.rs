// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The passes that let a frame of the web reach one I2P site through
//! Weaver. A frame with an origin of its own sends no session cookie, so its
//! address carries the pass instead.

use super::*;
use crate::auth::CallerIdentity;
use crate::auth::types::NetworkRequestSecurityContext;
use graphql_turbo::SimpleObject;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::time::Instant;
use weaver_server_core::auth::{hash_api_key, new_site_pass, verify_api_key_hash};
use weaver_server_core::proxies::browsing_proxy::site_host;
use weaver_server_core::security::CallerScope;

/// The most passes held. One more ends the one unused the longest.
pub const MAX_SITE_PASSES: usize = 32;
/// How long a pass lasts unused.
pub const SITE_PASS_IDLE: Duration = Duration::from_secs(12 * 60 * 60);

/// Leave to show one I2P site in a frame of the web.
#[derive(SimpleObject)]
#[graphql(name = "I2pSitePass")]
pub(super) struct I2pSitePass {
    /// The site's host as its address has it.
    host: String,
    /// What the frame's address carries, at `/i2p/site/{pass}/{host}/`. It
    /// ends with the session that asked for it, after 12 hours unused, and
    /// when browsing is turned off.
    pass: String,
}

/// The session a pass was given to, with what its request proved it by.
#[derive(Clone)]
pub struct PassHolder {
    pub identity: CallerIdentity,
    pub scope: CallerScope,
    pub evidence: NetworkRequestSecurityContext,
}

struct Live {
    pass: String,
    hash: [u8; 32],
    host: String,
    holder: PassHolder,
    used: Instant,
}

/// The passes in effect, in memory alone.
#[derive(Clone, Default)]
pub struct I2pSitePasses(Arc<Mutex<Vec<Live>>>);

impl I2pSitePasses {
    // Every change leaves the list whole, so one that panicked is no bar.
    fn live(&self) -> MutexGuard<'_, Vec<Live>> {
        let mut live = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        live.retain(|entry| entry.used.elapsed() < SITE_PASS_IDLE);
        live
    }

    /// The pass of `holder` to `host`: the live one, or a new one. None
    /// where the system gives no randomness for one.
    pub fn give(&self, host: &str, holder: PassHolder) -> Option<String> {
        let mut live = self.live();
        if let Some(entry) = live
            .iter_mut()
            .find(|entry| entry.host == host && entry.holder.identity == holder.identity)
        {
            entry.holder = holder;
            entry.used = Instant::now();
            return Some(entry.pass.clone());
        }
        let pass = new_site_pass().ok()?;
        while live.len() >= MAX_SITE_PASSES {
            let oldest = live.iter().enumerate().min_by_key(|(_, entry)| entry.used);
            let Some((oldest, _)) = oldest else { break };
            live.swap_remove(oldest);
        }
        live.push(Live {
            hash: hash_api_key(&pass),
            pass: pass.clone(),
            host: host.to_owned(),
            holder,
            used: Instant::now(),
        });
        Some(pass)
    }

    /// Who holds `pass`, if it is one to `host`. Every pass is compared,
    /// whichever matches.
    pub fn holder(&self, pass: &str, host: &str) -> Option<PassHolder> {
        let mut held = None;
        for entry in self.live().iter_mut() {
            if verify_api_key_hash(pass, &entry.hash) && entry.host == host {
                entry.used = Instant::now();
                held = Some(entry.holder.clone());
            }
        }
        held
    }

    /// End `pass`: its session has.
    pub fn end(&self, pass: &str) {
        self.live()
            .retain(|entry| !verify_api_key_hash(pass, &entry.hash));
    }

    pub fn end_all(&self) {
        self.live().clear();
    }
}

pub(super) async fn open(ctx: &Context<'_>, host: &str) -> Result<I2pSitePass> {
    let runtime = browsing::require_browsing(ctx)?;
    browsing::require_on(&runtime).await?;
    let host = site_host(host).ok_or_else(|| names::refused(store::NameRefusal::Name))?;
    let identity = ctx.data::<CallerIdentity>()?;
    match identity {
        CallerIdentity::Local(_)
        | CallerIdentity::Jwt(_)
        | CallerIdentity::Device
        | CallerIdentity::PairedDevice(_) => {}
        CallerIdentity::ApiKey(_)
        | CallerIdentity::ScriptRun(_)
        | CallerIdentity::OauthGrant(_) => {
            return Err(graphql_error(
                RefusalCode::Forbidden,
                "Only a signed-in browser opens a site here.",
            ));
        }
    }
    let holder = PassHolder {
        identity: identity.clone(),
        scope: *ctx.data::<CallerScope>()?,
        evidence: ctx.data::<NetworkRequestSecurityContext>()?.clone(),
    };
    let pass = ctx
        .data::<I2pSitePasses>()?
        .give(&host, holder)
        .ok_or_else(|| browsing::no_randomness(()))?;
    Ok(I2pSitePass { host, pass })
}

#[cfg(test)]
#[path = "site_pass/tests.rs"]
mod tests;
