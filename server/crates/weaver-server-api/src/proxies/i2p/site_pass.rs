// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The passes that let a frame of the web reach one I2P site through
//! Weaver. A frame with an origin of its own sends no session cookie, so its
//! address carries the pass instead.
//!
//! A site can read its frame's address, so a pass adds nothing: a torrent a
//! page leads to is held with the pass, and the session itself adds it.

use super::*;
use crate::auth::types::NetworkRequestSecurityContext;
use crate::auth::{CallerIdentity, not_found};
use graphql_turbo::{Enum, SimpleObject};
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use weaver_server_core::MAX_TORRENT_FILE_BYTES;
use weaver_server_core::auth::{hash_api_key, new_site_pass, verify_api_key_hash};
use weaver_server_core::proxies::browsing_proxy::site_host;
use weaver_server_core::security::CallerScope;
use weaver_server_core::torrents::service::{AddRequest, AddSource, Told};

/// The most passes held. One more ends the one unused the longest.
pub const MAX_SITE_PASSES: usize = 32;
/// How long a pass lasts unused.
pub const SITE_PASS_IDLE: Duration = Duration::from_secs(12 * 60 * 60);

/// The most torrents held for one pass. One more ends the oldest.
pub const MAX_SITE_HELD: usize = 4;
/// How long each is held.
pub const SITE_HELD_FOR: Duration = Duration::from_secs(2 * 60);
/// The most bytes of torrents held for all passes together, one of which can
/// be this large. More ends the oldest.
pub const MAX_SITE_HELD_BYTES: usize = MAX_TORRENT_FILE_BYTES;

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

/// What led to a torrent held for the operator.
#[derive(Clone, Copy, Debug, Enum, PartialEq, Eq)]
#[graphql(name = "I2pSiteHeldKind")]
pub(super) enum I2pSiteHeldKind {
    /// A torrent file the site answered with.
    TorrentFile,
    /// A magnet link on a page of the site.
    Magnet,
}

/// A torrent that a page of an I2P site led to, held until it is added.
#[derive(Clone, Debug, SimpleObject, PartialEq, Eq)]
#[graphql(name = "I2pSiteHeld")]
pub(super) struct I2pSiteHeld {
    id: String,
    kind: I2pSiteHeldKind,
    /// Its name as it gives it, cut at 1024 characters; a magnet link that
    /// gives none has its info hash.
    name: String,
    /// The size of its files; absent for a magnet link that does not say.
    size_bytes: Option<u64>,
}

struct Held {
    shown: I2pSiteHeld,
    source: Arc<AddSource>,
    since: Instant,
    // Lets go of it when its time is up, though nobody asks by then.
    _expiry: Expiry,
}

impl Held {
    fn bytes(&self) -> usize {
        match &*self.source {
            AddSource::Metainfo(bytes) => bytes.len(),
            AddSource::Magnet(link) => link.len(),
        }
    }
}

struct Expiry(JoinHandle<()>);

impl Drop for Expiry {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Live {
    pass: String,
    hash: [u8; 32],
    host: String,
    holder: PassHolder,
    used: Instant,
    // The oldest first.
    held: VecDeque<Held>,
}

/// The passes in effect, in memory alone.
#[derive(Clone, Default)]
pub struct I2pSitePasses(Arc<Mutex<Vec<Live>>>);

impl I2pSitePasses {
    // Every change leaves the list whole, so one that panicked is no bar.
    fn live(&self) -> MutexGuard<'_, Vec<Live>> {
        let mut live = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        live.retain(|entry| entry.used.elapsed() < SITE_PASS_IDLE);
        for entry in live.iter_mut() {
            entry
                .held
                .retain(|held| held.since.elapsed() < SITE_HELD_FOR);
        }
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
            held: VecDeque::new(),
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

    /// Hold `source`, which a page of the site at `host` led to under
    /// `pass`, for the session that has it. False where the pass has ended,
    /// or the system gives no randomness for an id.
    pub fn hold(&self, pass: &str, host: &str, source: AddSource, told: Told) -> bool {
        let Ok(id) = new_site_pass() else {
            return false;
        };
        let since = Instant::now();
        let held = Held {
            shown: I2pSiteHeld {
                id,
                kind: match &source {
                    AddSource::Metainfo(_) => I2pSiteHeldKind::TorrentFile,
                    AddSource::Magnet(_) => I2pSiteHeldKind::Magnet,
                },
                name: told.name,
                size_bytes: told.total,
            },
            source: Arc::new(source),
            since,
            _expiry: self.expiry(since),
        };
        let mut live = self.live();
        let entry = live
            .iter_mut()
            .find(|entry| verify_api_key_hash(pass, &entry.hash) && entry.host == host);
        let Some(entry) = entry else {
            return false;
        };
        while entry.held.len() >= MAX_SITE_HELD {
            entry.held.pop_front();
        }
        entry.held.push_back(held);
        let mut over = live
            .iter()
            .flat_map(|entry| entry.held.iter().map(Held::bytes))
            .sum::<usize>()
            .saturating_sub(MAX_SITE_HELD_BYTES);
        while over > 0 {
            let oldest = live
                .iter_mut()
                .filter(|entry| !entry.held.is_empty())
                .min_by_key(|entry| entry.held.front().map(|held| held.since));
            let Some(oldest) = oldest.and_then(|entry| entry.held.pop_front()) else {
                break;
            };
            over = over.saturating_sub(oldest.bytes());
        }
        true
    }

    fn expiry(&self, since: Instant) -> Expiry {
        let passes: Weak<_> = Arc::downgrade(&self.0);
        Expiry(tokio::spawn(async move {
            tokio::time::sleep_until(since + SITE_HELD_FOR).await;
            if let Some(passes) = passes.upgrade() {
                drop(Self(passes).live());
            }
        }))
    }

    // What is held for `identity` from the site at `host`.
    fn held(&self, identity: &CallerIdentity, host: &str) -> Vec<I2pSiteHeld> {
        self.live()
            .iter()
            .filter(|entry| entry.host == host && entry.holder.identity == *identity)
            .flat_map(|entry| entry.held.iter().map(|held| held.shown.clone()))
            .collect()
    }

    // What `id` is, if it is held for `identity`.
    fn held_source(&self, identity: &CallerIdentity, id: &str) -> Option<Arc<AddSource>> {
        self.live()
            .iter()
            .filter(|entry| entry.holder.identity == *identity)
            .flat_map(|entry| &entry.held)
            .find(|held| held.shown.id == id)
            .map(|held| Arc::clone(&held.source))
    }

    // Whether `id` was held for `identity`.
    fn drop_held(&self, identity: &CallerIdentity, id: &str) -> bool {
        let mut dropped = false;
        for entry in self.live().iter_mut() {
            if entry.holder.identity == *identity {
                let before = entry.held.len();
                entry.held.retain(|held| held.shown.id != id);
                dropped |= entry.held.len() < before;
            }
        }
        dropped
    }
}

// The caller, where it is a signed-in browser: a frame is shown to no other.
fn browser<'a>(ctx: &'a Context<'_>) -> Result<&'a CallerIdentity> {
    let identity = ctx.data::<CallerIdentity>()?;
    match identity {
        CallerIdentity::Local(_)
        | CallerIdentity::Jwt(_)
        | CallerIdentity::Device
        | CallerIdentity::PairedDevice(_) => Ok(identity),
        CallerIdentity::ApiKey(_)
        | CallerIdentity::ScriptRun(_)
        | CallerIdentity::OauthGrant(_) => Err(graphql_error(
            RefusalCode::Forbidden,
            "Only a signed-in browser opens a site here.",
        )),
    }
}

pub(super) async fn open(ctx: &Context<'_>, host: &str) -> Result<I2pSitePass> {
    let runtime = browsing::require_browsing(ctx)?;
    browsing::require_on(&runtime).await?;
    let host = site_host(host).ok_or_else(|| names::refused(store::NameRefusal::Name))?;
    let identity = browser(ctx)?;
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

pub(super) fn held(ctx: &Context<'_>, host: &str) -> Result<Vec<I2pSiteHeld>> {
    let identity = browser(ctx)?;
    let host = site_host(host).ok_or_else(|| names::refused(store::NameRefusal::Name))?;
    Ok(ctx.data::<I2pSitePasses>()?.held(identity, &host))
}

fn not_held() -> graphql_turbo::Error {
    not_found("This torrent is not held any longer.")
}

pub(super) async fn add_held(ctx: &Context<'_>, id: &str) -> Result<SubmitTorrentResultGql> {
    let identity = browser(ctx)?;
    let passes = ctx.data::<I2pSitePasses>()?;
    let source = passes.held_source(identity, id).ok_or_else(not_held)?;
    let request = AddRequest {
        source: AddSource::clone(&source),
        category: None,
        policy_override: None,
        paused: false,
        forced: false,
        unpack: None,
        metadata: Vec::new(),
        upload_limit: None,
        download_limit: None,
        placement: Default::default(),
        tags: Vec::new(),
    };
    drop(source);
    // A refused one stays, to be asked for again.
    let added = crate::torrents::mutation::submitted(ctx, request, None).await?;
    passes.drop_held(identity, id);
    Ok(added)
}

pub(super) fn drop_held(ctx: &Context<'_>, id: &str) -> Result<bool> {
    let identity = browser(ctx)?;
    if ctx.data::<I2pSitePasses>()?.drop_held(identity, id) {
        Ok(true)
    } else {
        Err(not_held())
    }
}

#[cfg(test)]
#[path = "site_pass/tests.rs"]
mod tests;
