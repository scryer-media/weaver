// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The passes that let a frame of the web reach one I2P site through
//! Weaver. A frame with an origin of its own sends no session cookie, so its
//! address carries the pass instead.
//!
//! A site can read its frame's address, so a pass adds nothing: a torrent a
//! page leads to is held with the pass, and the session itself adds it.

use super::page_look::{I2pColorScheme, I2pSiteColors, PageLook};
use super::*;
use axum::http::HeaderMap;
use graphql_turbo::futures_util::StreamExt;
use graphql_turbo::{Enum, SimpleObject};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_stream::Stream;
use weaver_server_api_core::auth::{CallerIdentity, not_found};
use weaver_server_api_types::auth::types::NetworkRequestSecurityContext;
use weaver_server_core::MAX_TORRENT_FILE_BYTES;
use weaver_server_core::auth::{hash_api_key, new_site_pass, verify_api_key_hash};
use weaver_server_core::persistence::i2p::{SiteScripts, SiteScriptsChoice};
use weaver_server_core::proxies::browsing_proxy::site_host;
use weaver_server_core::security::CallerScope;
use weaver_server_core::torrents::service::{AddRequest, AddSource, Told};

/// The most passes held. One more ends the one unused the longest.
pub const MAX_SITE_PASSES: usize = 32;
/// The most of them that one session has. One more ends its own that is unused
/// the longest.
pub const MAX_HOLDER_PASSES: usize = 16;
/// How long a pass lasts unused.
pub const SITE_PASS_IDLE: Duration = Duration::from_secs(12 * 60 * 60);

/// The most torrents held for one pass. One more ends the oldest.
pub const MAX_SITE_HELD: usize = 4;
/// How long each is held.
pub const SITE_HELD_FOR: Duration = Duration::from_secs(2 * 60);
/// The most bytes of torrents held for all passes together, one of which can
/// be this large. More ends the oldest.
pub const MAX_SITE_HELD_BYTES: usize = MAX_TORRENT_FILE_BYTES;

/// The most bytes of the address of a page a pass is on, and of that page's
/// icon. A longer one leaves it where it was.
pub const MAX_SITE_PAGE_BYTES: usize = 2048;

/// The most bytes of a page, as it was sent, that is kept.
pub const MAX_KEPT_PAGE_BYTES: usize = 4 * 1024 * 1024;
/// The most pages kept for one pass, and the most bytes they take packed and
/// with their headers. One more ends the one unused the longest.
pub const MAX_KEPT_PAGES: usize = 32;
pub const MAX_KEPT_BYTES: usize = 4 * 1024 * 1024;
// As the server packs an NZB it saves.
const KEPT_ZSTD_LEVEL: i32 = 3;

/// Which of a session's frames a pass is for: each of its tabs has its own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiteTab(u8);

impl SiteTab {
    /// The last one.
    pub const MAX: u8 = 7;

    pub fn new(tab: i32) -> Option<Self> {
        u8::try_from(tab)
            .ok()
            .filter(|tab| *tab <= Self::MAX)
            .map(Self)
    }
}

/// Where a site has an icon that its page does not name, as the web asks for it.
const SITE_ICON: &str = "/favicon.ico";

/// The icon a page of a site names, by its path and query. It is noted as the
/// page is read, which goes on once the page is what its frame is on.
#[derive(Clone, Default)]
pub struct PageIcon(Arc<OnceLock<String>>);

impl PageIcon {
    /// `icon` is the page's, unless it has one or this is too long to keep.
    pub fn note(&self, icon: &str) {
        if icon.len() <= MAX_SITE_PAGE_BYTES {
            self.0.get_or_init(|| icon.to_owned());
        }
    }

    pub fn noted(&self) -> Option<&str> {
        self.0.get().map(String::as_str)
    }
}

/// A page of a site as Weaver sent it, packed, to be shown again as the
/// operator goes back or forward to it.
#[derive(Clone)]
pub struct KeptPage {
    /// Those of the site's answer, before Weaver's own.
    pub headers: HeaderMap,
    pub icon: PageIcon,
    /// What was sent, as zstd has it, and how many bytes that was.
    pub packed: Arc<Vec<u8>>,
    pub length: usize,
}

impl KeptPage {
    /// None for a page that is too large, or that does not pack.
    pub fn pack(headers: HeaderMap, icon: PageIcon, sent: &[u8]) -> Option<Self> {
        if sent.len() > MAX_KEPT_PAGE_BYTES {
            return None;
        }
        let mut packed = zstd::bulk::compress(sent, KEPT_ZSTD_LEVEL).ok()?;
        packed.shrink_to_fit();
        Some(Self {
            headers,
            icon,
            packed: Arc::new(packed),
            length: sent.len(),
        })
    }

    /// What was sent, or none where that is not what this unpacks to. No more
    /// is unpacked than was sent.
    pub fn unpack(&self) -> Option<Vec<u8>> {
        let sent = zstd::bulk::decompress(&self.packed, self.length).ok()?;
        (sent.len() == self.length).then_some(sent)
    }

    fn bytes(&self) -> usize {
        let headers = self.headers.iter();
        let headers = headers.map(|(name, value)| name.as_str().len() + value.len());
        headers.sum::<usize>() + self.packed.len()
    }
}

/// Where the frame of an I2P site is.
#[derive(Clone, Debug, SimpleObject, PartialEq, Eq)]
#[graphql(name = "I2pSitePage")]
pub struct I2pSitePage {
    /// The path and query of the page it was last given. Absent before the
    /// first, and after Weaver held a torrent, or left for another site, in
    /// place of one.
    pub at: Option<String>,
    /// The path and query of the icon that page names, if it names one of its
    /// own site.
    pub icon: Option<String>,
    /// How many pages it set out for, as `i2pSiteTransitions` counts them.
    pub transitions: u64,
}

/// What `i2pSiteTransitions` tells of a frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, SimpleObject)]
#[graphql(name = "I2pSiteTransition")]
pub struct I2pSiteTransition {
    /// How many pages it set out for.
    pub transitions: u64,
    /// Whether the last of those began to arrive: a page of the site's that
    /// `i2pSitePage` now tells of. It is not yet all in.
    pub arrived: bool,
}

/// Leave to show one I2P site in a frame of the web.
#[derive(SimpleObject)]
#[graphql(name = "I2pSitePass")]
pub(super) struct I2pSitePass {
    /// The site's host as its address has it.
    host: String,
    /// What the frame's address carries, at `/i2p/site/{pass}/{host}/`. It
    /// ends with the session that asked for it, after 12 hours unused, when
    /// browsing is turned off, and with `setI2pSiteScripts` for its site.
    pass: String,
    /// Whether the site runs its scripts there, as `setI2pSiteScripts` has it.
    scripts: bool,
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
    tab: SiteTab,
    holder: PassHolder,
    scripts: SiteScripts,
    look: PageLook,
    used: Instant,
    // The path and query of the page its frame was last given.
    at: Option<String>,
    icon: PageIcon,
    // How many pages its frame set out for. It goes with the pass, which ends
    // what follows it.
    turns: watch::Sender<I2pSiteTransition>,
    // The pages it was last given, by their path and query. The one unused the
    // longest first.
    kept: VecDeque<(String, KeptPage)>,
    // Which of them the frame goes back or forward to, if the next page it
    // asks for is that.
    revisit: Option<String>,
    // The oldest first.
    held: VecDeque<Held>,
}

impl Live {
    fn is_own(
        &self,
        identity: &CallerIdentity,
        scope: CallerScope,
        host: &str,
        tab: SiteTab,
    ) -> bool {
        self.host == host
            && self.tab == tab
            && self.holder.identity == *identity
            && self.holder.scope == scope
    }

    fn is_pass(&self, pass: &str, host: &str) -> bool {
        verify_api_key_hash(pass, &self.hash) && self.host == host
    }

    // What is kept of the page at `at`, which is kept no longer.
    fn take_kept(&mut self, at: &str) -> Option<KeptPage> {
        let kept = self.kept.iter().position(|(kept, _)| kept == at)?;
        self.kept.remove(kept).map(|(_, page)| page)
    }
}

// What asking for a pass by what is stored of its site gave.
enum Given {
    Pass(String, SiteScripts),
    // Nothing is chosen for the site's scripts.
    ScriptsNotChosen,
    // The system gave none for a new pass.
    NoRandomness,
}

/// The passes in effect, in memory alone.
#[derive(Clone, Default)]
pub struct I2pSitePasses {
    live: Arc<Mutex<Vec<Live>>>,
    // How often the passes to a site were ended by a set of its scripts.
    // Changed under the lock of `live`.
    sites_ended: Arc<AtomicU64>,
}

// Every change leaves the list whole, so one that panicked is no bar.
fn current(live: &Mutex<Vec<Live>>) -> MutexGuard<'_, Vec<Live>> {
    let mut live = live.lock().unwrap_or_else(PoisonError::into_inner);
    live.retain(|entry| entry.used.elapsed() < SITE_PASS_IDLE);
    for entry in live.iter_mut() {
        entry
            .held
            .retain(|held| held.since.elapsed() < SITE_HELD_FOR);
    }
    live
}

impl I2pSitePasses {
    fn live(&self) -> MutexGuard<'_, Vec<Live>> {
        current(&self.live)
    }

    /// The pass of `holder` to `host` in `tab`, whose site runs its scripts or
    /// not for as long as it lasts: the live one, or a new one. None where the
    /// system gives no randomness for one.
    pub fn give(
        &self,
        host: &str,
        tab: SiteTab,
        holder: PassHolder,
        scripts: SiteScripts,
    ) -> Option<String> {
        self.give_in_look(host, tab, holder, scripts, PageLook::default())
    }

    /// As [`Self::give`], with the site's pages in `look` for as long as the
    /// pass lasts. One given in another ends.
    pub fn give_in_look(
        &self,
        host: &str,
        tab: SiteTab,
        holder: PassHolder,
        scripts: SiteScripts,
        look: PageLook,
    ) -> Option<String> {
        Self::give_in(&mut self.live(), host, tab, holder, scripts, look)
    }

    fn give_in(
        live: &mut Vec<Live>,
        host: &str,
        tab: SiteTab,
        holder: PassHolder,
        scripts: SiteScripts,
        look: PageLook,
    ) -> Option<String> {
        let own = live.iter().position(|entry| {
            entry.host == host && entry.tab == tab && entry.holder.identity == holder.identity
        });
        if let Some(own) = own {
            match live.get_mut(own) {
                Some(entry) if entry.scripts == scripts && entry.look == look => {
                    entry.holder = holder;
                    entry.used = Instant::now();
                    tracing::info!(?tab, ?look, "I2P site pass kept");
                    return Some(entry.pass.clone());
                }
                // One of before the site's scripts were set, about to end, or
                // of other colours, whose addresses may hold pages in those.
                _ => {
                    drop(live.swap_remove(own));
                    tracing::info!(?tab, ?scripts, ?look, "I2P site pass replaced");
                }
            }
        } else {
            tracing::info!(?tab, ?scripts, ?look, "I2P site pass given");
        }
        let pass = new_site_pass().ok()?;
        end_oldest(live, MAX_HOLDER_PASSES, |entry| {
            entry.holder.identity == holder.identity
        });
        end_oldest(live, MAX_SITE_PASSES, |_| true);
        live.push(Live {
            hash: hash_api_key(&pass),
            pass: pass.clone(),
            host: host.to_owned(),
            tab,
            holder,
            scripts,
            look,
            used: Instant::now(),
            at: None,
            icon: PageIcon::default(),
            turns: watch::Sender::new(I2pSiteTransition::default()),
            kept: VecDeque::new(),
            revisit: None,
            held: VecDeque::new(),
        });
        Some(pass)
    }

    /// End every pass to `host`: whether its site runs its scripts was set.
    pub fn end_site(&self, host: &str) {
        let mut live = self.live();
        self.sites_ended.fetch_add(1, Ordering::Relaxed);
        live.retain(|entry| entry.host != host);
    }

    /// End every pass to `host` whose site does not run its scripts as `set`
    /// has it. One given since with what was set stays.
    pub fn end_site_but(&self, host: &str, set: SiteScripts) {
        let mut live = self.live();
        self.sites_ended.fetch_add(1, Ordering::Relaxed);
        live.retain(|entry| entry.host != host || entry.scripts == set);
    }

    // As `give`, with the scripts that `read` finds stored. What it found
    // before passes were ended may be what they were ended for, so it is read
    // again then: none is given that a set site's scripts do not hold for,
    // nor to a site that nothing is chosen for.
    async fn give_stored<R>(
        &self,
        host: &str,
        tab: SiteTab,
        holder: PassHolder,
        look: PageLook,
        read: impl Fn() -> R,
    ) -> store::I2pResult<Given>
    where
        R: Future<Output = store::I2pResult<SiteScriptsChoice>>,
    {
        loop {
            let seen = self.sites_ended.load(Ordering::Relaxed);
            let scripts = match read().await? {
                SiteScriptsChoice::NotChosen => return Ok(Given::ScriptsNotChosen),
                SiteScriptsChoice::On => SiteScripts::On,
                SiteScriptsChoice::Off => SiteScripts::Off,
            };
            let mut live = self.live();
            if self.sites_ended.load(Ordering::Relaxed) == seen {
                let pass = Self::give_in(&mut live, host, tab, holder, scripts, look);
                return Ok(match pass {
                    Some(pass) => Given::Pass(pass, scripts),
                    None => Given::NoRandomness,
                });
            }
        }
    }

    /// Who holds `pass`, if it is one to `host`, whether the site runs its
    /// scripts there, and what its pages are shown in. Every pass is compared,
    /// whichever matches.
    pub fn holder(&self, pass: &str, host: &str) -> Option<(PassHolder, SiteScripts, PageLook)> {
        let mut held = None;
        for entry in self.live().iter_mut() {
            if verify_api_key_hash(pass, &entry.hash) && entry.host == host {
                entry.used = Instant::now();
                held = Some((entry.holder.clone(), entry.scripts, entry.look));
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
        let entry = live.iter_mut().find(|entry| entry.is_pass(pass, host));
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

    /// The frame of `pass` to `host` is on `page` now, by its path and query
    /// and with the icon it names, or on no page of the site.
    pub fn set_page(&self, pass: &str, host: &str, page: Option<(&str, PageIcon)>) {
        let (at, icon) = page.unzip();
        if at.is_some_and(|at| at.len() > MAX_SITE_PAGE_BYTES) {
            return;
        }
        let mut live = self.live();
        let entry = live.iter_mut().find(|entry| entry.is_pass(pass, host));
        if let Some(entry) = entry {
            entry.at = at.map(str::to_owned);
            entry.icon = icon.unwrap_or_default();
        }
    }

    /// The page that the frame of `pass` to `host` last set out for began to
    /// arrive, and is the one `set_page` was told of. Whoever follows the
    /// frame is told, so that it need not wait for all of the page to be in.
    pub fn arrives(&self, pass: &str, host: &str) {
        let live = self.live();
        if let Some(entry) = live.iter().find(|entry| entry.is_pass(pass, host)) {
            entry.turns.send_if_modified(|turns| {
                let news = !turns.arrived;
                turns.arrived = true;
                news
            });
        }
    }

    /// Whether `target`, a path and query, is where the icon is of the page
    /// that the frame of `pass` to `host` is on: the one that page names, or
    /// else where a site has one. None is while it is on no page of the site.
    pub fn is_icon(&self, pass: &str, host: &str, target: &str) -> bool {
        self.live()
            .iter()
            .find(|entry| entry.is_pass(pass, host))
            .is_some_and(|entry| {
                entry.at.is_some() && entry.icon.noted().unwrap_or(SITE_ICON) == target
            })
    }

    /// Where the frame of the pass is that `identity` has to `host` in `tab`
    /// and `scope`. None without one.
    pub fn page(
        &self,
        identity: &CallerIdentity,
        scope: CallerScope,
        host: &str,
        tab: SiteTab,
    ) -> Option<I2pSitePage> {
        own(&self.live(), identity, scope, host, tab).map(|entry| I2pSitePage {
            at: entry.at.clone(),
            icon: entry.icon.noted().map(str::to_owned),
            transitions: entry.turns.borrow().transitions,
        })
    }

    /// The frame of `pass` to `host` sets out for a page: the one at `gets`,
    /// or one that no GET asks for. Whoever follows it is told the count
    /// alone, and the last alone where it falls behind. What is kept of the
    /// page is given where it is the one `revisit` marked. The mark is gone
    /// either way.
    pub fn sets_out(&self, pass: &str, host: &str, gets: Option<&str>) -> Option<KeptPage> {
        let mut live = self.live();
        let entry = live.iter_mut().find(|entry| entry.is_pass(pass, host))?;
        entry.turns.send_modify(|turns| {
            turns.transitions = turns.transitions.wrapping_add(1);
            turns.arrived = false;
        });
        let marked = entry.revisit.take();
        let at = marked.filter(|at| gets == Some(at.as_str()))?;
        let page = entry.take_kept(&at)?;
        entry.kept.push_back((at, page.clone()));
        Some(page)
    }

    /// Keep `page`, which the frame of `pass` to `host` was given whole at
    /// `at`, unless it is too large.
    pub fn keep(&self, pass: &str, host: &str, at: &str, page: KeptPage) {
        let bytes = page.bytes();
        if at.len() > MAX_SITE_PAGE_BYTES || bytes > MAX_KEPT_BYTES {
            return;
        }
        let mut live = self.live();
        let Some(entry) = live.iter_mut().find(|entry| entry.is_pass(pass, host)) else {
            return;
        };
        entry.take_kept(at);
        let kept = entry.kept.iter().map(|(_, page)| page.bytes());
        let mut total = kept.sum::<usize>().saturating_add(bytes);
        while entry.kept.len() >= MAX_KEPT_PAGES || total > MAX_KEPT_BYTES {
            let Some((_, oldest)) = entry.kept.pop_front() else {
                break;
            };
            total = total.saturating_sub(oldest.bytes());
        }
        entry.kept.push_back((at.to_owned(), page));
    }

    /// What is kept for `pass` to `host` of the page at `at` is not what it
    /// shows, and goes.
    pub fn forget(&self, pass: &str, host: &str, at: &str) {
        let mut live = self.live();
        if let Some(entry) = live.iter_mut().find(|entry| entry.is_pass(pass, host)) {
            entry.take_kept(at);
        }
    }

    /// Mark the page at `at` as the one that the frame `page` tells of goes
    /// back or forward to next. False where it is not kept, which leaves none
    /// marked.
    pub fn revisit(
        &self,
        identity: &CallerIdentity,
        scope: CallerScope,
        host: &str,
        tab: SiteTab,
        at: &str,
    ) -> bool {
        let mut live = self.live();
        let entry = live
            .iter_mut()
            .find(|entry| entry.is_own(identity, scope, host, tab));
        let Some(entry) = entry else {
            return false;
        };
        let kept = entry.kept.iter().any(|(kept, _)| kept == at);
        entry.revisit = kept.then(|| at.to_owned());
        kept
    }

    /// How many pages the frame that `page` tells of set out for, until its
    /// pass ends.
    pub fn follow(
        &self,
        identity: &CallerIdentity,
        scope: CallerScope,
        host: &str,
        tab: SiteTab,
    ) -> Option<watch::Receiver<I2pSiteTransition>> {
        own(&self.live(), identity, scope, host, tab).map(|entry| entry.turns.subscribe())
    }

    // Whether there is a pass to `host`.
    #[cfg(test)]
    pub(super) fn any(&self, host: &str) -> bool {
        self.live().iter().any(|entry| entry.host == host)
    }

    // How many follow the frame of `pass`.
    #[cfg(test)]
    pub(super) fn followers(&self, pass: &str) -> usize {
        let live = self.live();
        let entry = live.iter().find(|entry| entry.pass == pass);
        entry.map_or(0, |entry| entry.turns.receiver_count())
    }

    // What `turns` tells, on each change, until its pass ends. A pass unused
    // for too long ends once the passes are next looked at, which this sees to
    // where nobody else does.
    fn told(
        self,
        mut turns: watch::Receiver<I2pSiteTransition>,
    ) -> impl Stream<Item = I2pSiteTransition> + use<> {
        async_stream::stream! {
            loop {
                match tokio::time::timeout(SITE_PASS_IDLE, turns.changed()).await {
                    Ok(Ok(())) => {
                        let turn = *turns.borrow_and_update();
                        yield turn;
                    }
                    // The pass had the other end.
                    Ok(Err(_)) => return,
                    Err(_) => drop(self.live()),
                }
            }
        }
    }

    fn expiry(&self, since: Instant) -> Expiry {
        let live: Weak<_> = Arc::downgrade(&self.live);
        Expiry(tokio::spawn(async move {
            tokio::time::sleep_until(since + SITE_HELD_FOR).await;
            if let Some(live) = live.upgrade() {
                drop(current(&live));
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

// The pass that `identity` has in `scope` to `host` in `tab`.
fn own<'a>(
    live: &'a [Live],
    identity: &CallerIdentity,
    scope: CallerScope,
    host: &str,
    tab: SiteTab,
) -> Option<&'a Live> {
    live.iter()
        .find(|entry| entry.is_own(identity, scope, host, tab))
}

// Make room for one more among those that `counts` takes, of which there are
// at most `most`: the ones unused the longest end.
fn end_oldest(live: &mut Vec<Live>, most: usize, counts: impl Fn(&Live) -> bool) {
    while live.iter().filter(|entry| counts(entry)).count() >= most {
        let oldest = live
            .iter()
            .enumerate()
            .filter(|(_, entry)| counts(entry))
            .min_by_key(|(_, entry)| entry.used);
        let Some((oldest, _)) = oldest else { break };
        live.swap_remove(oldest);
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

// Which site and tab are asked about, while browsing is on.
async fn asked(
    ctx: &Context<'_>,
    host: &str,
    tab: i32,
) -> Result<(Arc<ProxyRuntime>, String, SiteTab)> {
    let runtime = browsing::require_browsing(ctx)?;
    browsing::require_on(&runtime).await?;
    let host = site_host(host).ok_or_else(|| names::refused(store::NameRefusal::Name))?;
    let tab = SiteTab::new(tab)
        .ok_or_else(|| invalid_input(format!("`tab` is from 0 to {}.", SiteTab::MAX)))?;
    Ok((runtime, host, tab))
}

pub(super) async fn open(
    ctx: &Context<'_>,
    host: &str,
    tab: i32,
    colors: I2pSiteColors,
    scheme: I2pColorScheme,
) -> Result<I2pSitePass> {
    let (runtime, host, tab) = asked(ctx, host, tab).await?;
    let identity = browser(ctx)?;
    let holder = PassHolder {
        identity: identity.clone(),
        scope: *ctx.data::<CallerScope>()?,
        evidence: ctx.data::<NetworkRequestSecurityContext>()?.clone(),
    };
    let passes = ctx.data::<I2pSitePasses>()?;
    let store = runtime.network.i2p_browsing_store();
    let given = passes
        .give_stored(&host, tab, holder, PageLook { colors, scheme }, || {
            store.site_scripts(&host)
        })
        .await
        .map_err(unavailable)?;
    let (pass, scripts) = match given {
        Given::Pass(pass, scripts) => (pass, scripts),
        Given::ScriptsNotChosen => {
            use graphql_turbo::ErrorExtensions;
            let message = "Nothing is chosen for the site's scripts.";
            return Err(graphql_error(RefusalCode::Conflict, message).extend_with(
                |_, extensions| extensions.set("reason", I2pReason::SiteScriptsNotChosen),
            ));
        }
        Given::NoRandomness => return Err(browsing::no_randomness(())),
    };
    Ok(I2pSitePass {
        host,
        pass,
        scripts: match scripts {
            SiteScripts::On => true,
            SiteScripts::Off => false,
        },
    })
}

pub(super) async fn page(ctx: &Context<'_>, host: &str, tab: i32) -> Result<Option<I2pSitePage>> {
    let (_, host, tab) = asked(ctx, host, tab).await?;
    let (identity, scope) = (browser(ctx)?, *ctx.data::<CallerScope>()?);
    let passes = ctx.data::<I2pSitePasses>()?;
    let page = passes.page(identity, scope, &host, tab);
    tracing::info!(
        ?tab,
        pass = page.is_some(),
        on_a_page = page.as_ref().is_some_and(|page| page.at.is_some()),
        transitions = page.as_ref().map(|page| page.transitions),
        "I2P site page told"
    );
    Ok(page)
}

pub(super) async fn revisit(ctx: &Context<'_>, host: &str, tab: i32, at: &str) -> Result<bool> {
    let (_, host, tab) = asked(ctx, host, tab).await?;
    let (identity, scope) = (browser(ctx)?, *ctx.data::<CallerScope>()?);
    if at.len() > MAX_SITE_PAGE_BYTES {
        return Err(invalid_input(format!(
            "`at` is at most {MAX_SITE_PAGE_BYTES} bytes."
        )));
    }
    let passes = ctx.data::<I2pSitePasses>()?;
    Ok(passes.revisit(identity, scope, &host, tab, at))
}

pub(super) async fn follow(
    ctx: &Context<'_>,
    host: &str,
    tab: i32,
) -> Result<impl Stream<Item = I2pSiteTransition> + use<>> {
    let (_, host, tab) = asked(ctx, host, tab).await?;
    let (identity, scope) = (browser(ctx)?, *ctx.data::<CallerScope>()?);
    let passes = ctx.data::<I2pSitePasses>()?;
    let turns = passes.follow(identity, scope, &host, tab);
    let told = turns.map(|turns| passes.clone().told(turns));
    Ok(tokio_stream::iter(told).flatten())
}

pub(super) async fn set_scripts(ctx: &Context<'_>, host: &str, on: bool) -> Result<bool> {
    let runtime = browsing::require_browsing(ctx)?;
    let host = site_host(host).ok_or_else(|| names::refused(store::NameRefusal::Name))?;
    let scripts = if on {
        SiteScripts::On
    } else {
        SiteScripts::Off
    };
    let at = now()?;
    let store = runtime.network.i2p_browsing_store();
    let passes = ctx.data::<I2pSitePasses>()?.clone();
    // Apart from the request, so that one given up leaves no pass with what
    // the store no longer has.
    let set = tokio::spawn(async move {
        let set = store.set_site_scripts(&host, scripts, at).await;
        match set {
            Ok(()) => passes.end_site_but(&host, scripts),
            // The write may stand even where the answer to it was lost.
            Err(_) => passes.end_site(&host),
        }
        set
    });
    let set = set.await.map_err(|_| {
        graphql_error(
            RefusalCode::Internal,
            "Setting the site's scripts was interrupted.",
        )
    })?;
    set.map_err(unavailable)?;
    tracing::info!(?scripts, "I2P site scripts set");
    Ok(true)
}

pub(super) fn held(ctx: &Context<'_>, host: &str) -> Result<Vec<I2pSiteHeld>> {
    let identity = browser(ctx)?;
    let host = site_host(host).ok_or_else(|| names::refused(store::NameRefusal::Name))?;
    Ok(ctx.data::<I2pSitePasses>()?.held(identity, &host))
}

fn not_held() -> graphql_turbo::Error {
    not_found("This torrent is not held any longer.")
}

pub(super) async fn add_held(
    ctx: &Context<'_>,
    id: &str,
    category: Option<String>,
) -> Result<SubmitTorrentResultGql> {
    let identity = browser(ctx)?;
    let passes = ctx.data::<I2pSitePasses>()?;
    let source = passes.held_source(identity, id).ok_or_else(not_held)?;
    let request = AddRequest {
        source: AddSource::clone(&source),
        category,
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
    let added = weaver_server_api_types::resolve::torrents::submitted(ctx, request, None).await?;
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
