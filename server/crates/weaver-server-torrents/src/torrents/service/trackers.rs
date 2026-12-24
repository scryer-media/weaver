// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{
    ActionError, PeerTerms, TorrentService, in_table_order, state_error, tidy_trackers,
    tracker_tiers,
};
use crate::jobs::JobId;
use crate::persistence::sql_runtime::Commit;
use crate::torrents::metrics::FetchOutcome;
use crate::torrents::persistence::TorrentsPersistenceInsertPlacedTorrentInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::{NamedBy, PeerInfo, TorrentTracker, TrackerEntry};
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;
use weaver_server_torrent_store::torrents::metainfo::{
    WouldNotHold, same_web_seed_url, try_web_seeds_edited, url_list, web_seed_without_secrets,
};
use weaver_server_torrent_store::torrents::model::{
    MAX_ADDED_WEB_SEED_URL_BYTES, MAX_ADDED_WEB_SEEDS, PendingWebSeed, TrackerEdit,
};
use weaver_torrent::core::torrent_metainfo::{MAX_TORRENT_FILE_BYTES, MAX_TORRENT_TOKENS};
use weaver_torrent::tracker::redacted_tracker_url;
use weaver_torrent::{WebSeed, WebSeedKind};

type TrackerWrite = tokio::sync::OwnedMutexGuard<std::collections::BTreeMap<JobId, super::Live>>;
const UNKNOWN_TRACKERS: &str =
    "The I2P tracker change could not be confirmed. Restore database access and restart Weaver.";

// How a web seed edit of a stored metainfo came out.
enum Edited {
    Unchanged,
    WouldNotHold,
    TooMany,
    Gone,
    // The metainfo, the seeds of it the operator named, and the seeds its
    // session held before and holds now.
    Written(bytes::Bytes, Vec<String>, (Vec<WebSeed>, Vec<WebSeed>)),
}

// Whose edit of a torrent's web seeds it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeedEdit {
    // The operator's add: a seed it names is theirs, listed already or not.
    OperatorAdds,
    // Any other of the operator's: a seed the torrent did not list is
    // theirs, and one it listed keeps who named it.
    OperatorChanges,
    // What a metainfo, a magnet link or a tracker names: a seed the torrent
    // did not list is the torrent's, and one it listed keeps who named it.
    TorrentNames,
}

impl SeedEdit {
    // Who named a seed the torrent did not list before the edit.
    fn names_new(self) -> NamedBy {
        match self {
            Self::OperatorAdds | Self::OperatorChanges => NamedBy::Operator,
            Self::TorrentNames => NamedBy::Torrent,
        }
    }

    // Whether a seed it adds that the torrent lists becomes the operator's.
    fn takes_listed(self) -> bool {
        match self {
            Self::OperatorAdds => true,
            Self::OperatorChanges | Self::TorrentNames => false,
        }
    }
}

/// Whether a torrent may use the DHT, peer exchange and local discovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerSources {
    pub dht: bool,
    pub pex: bool,
    pub lsd: bool,
}

/// The schemes a web seed may be fetched over (qBittorrent
/// `SUPPORTED_WEB_SEED_SCHEMES`).
/// The most peers the operator names in one call.
pub const MAX_OPERATOR_PEERS: usize = 100;

/// Why a private torrent takes no peer the operator names.
pub const PRIVATE_TAKES_NO_PEERS: &str = "a private torrent takes peers from its trackers alone";

pub const WEB_SEED_SCHEMES: [&str; 3] = ["http", "https", "ftp"];

/// A web seed URL the operator names, read as qBittorrent's
/// `validateWebSeedUrl` reads it: percent-decoded, then parsed strictly as
/// `tracker_url` parses it, its scheme one of `WEB_SEED_SCHEMES`. The URL
/// as parsed, or the refusal,
/// in qBittorrent's words; the refusal names the URL without its user
/// name, password, query and fragment.
pub fn web_seed_url(url: &str) -> Result<String, String> {
    let decoded = percent_decoded(url);
    let strict = !decoded
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control() || "<>\"{}|\\^`".contains(ch));
    let parsed = weaver_torrent::tracker_url(&decoded)
        .ok()
        .filter(|_| strict);
    let Some(parsed) = parsed else {
        let shown = web_seed_without_secrets(&decoded).unwrap_or_else(|| {
            decoded
                .split(['?', '#'])
                .next()
                .unwrap_or_default()
                .rsplit('@')
                .next()
                .unwrap_or_default()
                .to_owned()
        });
        return Err(format!("\"{shown}\" is not a valid URL"));
    };
    if !WEB_SEED_SCHEMES.contains(&parsed.scheme()) {
        return Err(format!(
            "URL scheme must be one of [{}]",
            WEB_SEED_SCHEMES.join(", ")
        ));
    }
    Ok(parsed.into())
}

// `text` with each `%XX` it holds read as the byte it names, the bytes then
// read as UTF-8 (Qt `QUrl::fromPercentEncoding`).
fn percent_decoded(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let hex = |byte: u8| char::from(byte).to_digit(16);
        match (
            bytes[at],
            bytes.get(at + 1).copied().and_then(hex),
            bytes.get(at + 2).copied().and_then(hex),
        ) {
            (b'%', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                at += 3;
            }
            (byte, _, _) => {
                out.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

// Refuse an edit naming a tracker that is no URL.
fn tracker_urls(trackers: &[TrackerEntry]) -> Result<(), ActionError> {
    trackers
        .iter()
        .map(|tracker| tracker.url.trim())
        .filter(|url| !url.is_empty())
        .try_for_each(|url| {
            weaver_torrent::tracker_url(url).map(drop).map_err(|error| {
                ActionError::Invalid(format!("tracker {}: {error}", redacted_tracker_url(url)))
            })
        })
}

// The web seeds a session reads from `metainfo`, as it reads them at its
// start: none when it does not read.
pub(super) fn session_web_seeds(metainfo: &[u8]) -> Vec<WebSeed> {
    tagged_web_seeds(metainfo, &[])
}

// The web seeds a torrent's session holds of `metainfo`, whose `url-list`
// entries `operator` the operator named: those as theirs, as its join hands
// them (`operator_seeds`), the others as the torrent's. None when it does
// not read.
pub(super) fn tagged_web_seeds(metainfo: &[u8], operator: &[String]) -> Vec<WebSeed> {
    let Ok(meta) = weaver_torrent::torrent_from_bytes(metainfo) else {
        return Vec::new();
    };
    let Ok(info) = meta.info.data.clone().validate() else {
        return Vec::new();
    };
    let multi_file = info.iter_file_details().nth(1).is_some();
    let operator: HashSet<String> = operator
        .iter()
        .map(|url| WebSeed::new(url.as_bytes(), WebSeedKind::Url, multi_file).url)
        .collect();
    let mut seeds = meta.web_seeds(multi_file);
    for seed in &mut seeds {
        if seed.kind == WebSeedKind::Url && operator.contains(&seed.url) {
            seed.named_by = NamedBy::Operator;
        }
    }
    seeds
}

// The operator's web seeds `urls`, as a torrent's join hands them to its
// session: each as its metainfo would name it, but as theirs.
pub(super) fn operator_seeds(urls: &[String]) -> Vec<WebSeed> {
    urls.iter()
        .map(|url| WebSeed {
            named_by: NamedBy::Operator,
            ..WebSeed::new(url.as_bytes(), WebSeedKind::Url, false)
        })
        .collect()
}

// The `url-list` entries of `metainfo` that `kept` keeps, as written, in
// their order.
pub(super) fn listed_of(metainfo: &[u8], kept: impl Fn(&str) -> bool) -> Vec<String> {
    url_list(metainfo)
        .map(|(urls, _)| urls)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|url| std::str::from_utf8(url).ok())
        .filter(|url| kept(url))
        .map(str::to_owned)
        .collect()
}

// Ban each of `ips` from the torrent, in its session and in the peers and
// bans its next start begins with; or none of them, refused, when the
// torrent would hold more than `MAX_OPERATOR_BANS` the operator banned.
fn ban(torrent: &mut super::Live, ips: &[IpAddr]) -> Result<(), ActionError> {
    room(torrent, ips)?;
    let banned = match &torrent.attached {
        Some(attached) => attached.handle.try_ban_peers(ips).map_err(refused)?,
        None => None,
    };
    match banned {
        Some(peers) => torrent.resume = peers,
        // In no session, or stopped by an error: the bans join the list its
        // next start begins with.
        None => torrent
            .resume
            .ban_all(ips.iter().map(|ip| weaver_torrent::Ban::Operator(*ip))),
    }
    Ok(())
}

// Whether the torrent has room for the operator to ban each of `ips`, as
// its session counts its bans while it holds a list, and as the list its
// next start begins with counts them otherwise.
fn room(torrent: &super::Live, ips: &[IpAddr]) -> Result<(), ActionError> {
    let held = torrent
        .attached
        .as_ref()
        .and_then(|attached| attached.handle.operator_room(ips));
    held.unwrap_or_else(|| weaver_torrent::operator_room(&torrent.resume.banned, ips))
        .map_err(refused)
}

fn refused(error: weaver_torrent::TooManyBans) -> ActionError {
    ActionError::Invalid(error.to_string())
}

// The trackers `edit` makes of the torrent's list, as they are kept, or why
// the edit is refused. One held because its stored secrets do not decrypt
// lists no tracker it could not open: an edit would write the list back
// without them, so none is taken until the key is back. Each tracker is as
// whoever `edit` says named it.
fn edited(
    torrent: &super::Live,
    edit: impl FnOnce(Vec<TrackerEntry>) -> Result<Vec<TrackerEntry>, ActionError>,
) -> Result<TrackerEdit, ActionError> {
    if let Some(why) = &torrent.sealed {
        return Err(ActionError::Invalid(format!(
            "the torrent's trackers are not changed while it is held: {why}"
        )));
    }
    let trackers = edit(torrent.trackers.to_vec())?;
    tracker_urls(&trackers)?;
    // An earlier session could have marked the torrent before the mark
    // reached its row. Preserve it even if this edit removes that tracker.
    let was_i2p = is_on_i2p(torrent);
    Ok(TrackerEdit::new(
        torrent.record.job_id,
        tidy_trackers(trackers),
        was_i2p,
    ))
}

// Whether the torrent is on the I2P network.
fn is_on_i2p(torrent: &super::Live) -> bool {
    torrent.record.i2p
        || torrent.attached.as_ref().map_or_else(
            || super::on_i2p(&torrent.trackers),
            |attached| attached.handle.is_i2p(),
        )
}

// What a torrent took of the trackers another metainfo of it names.
pub(super) struct Merged {
    pub(super) added: usize,
    // Those it does not list that are of the other network.
    pub(super) left_out: usize,
}

// The web seeds a magnet holds until its metainfo, with `removed` taken
// out and then `added` put in, named as `by` names them, as
// `with_web_seeds_edited` edits a metainfo's `url-list`: in order, each
// once, a URL removed when it is the one listed or reads as the same URL.
// A URL it holds already is held once, the operator's from their own add of
// it and as it was named from any other edit. None when nothing changes.
// An added URL longer than `MAX_ADDED_WEB_SEED_URL_BYTES`, or a list
// past `MAX_ADDED_WEB_SEEDS`, refuses the edit whole.
fn pending_edited(
    pending: &[PendingWebSeed],
    removed: &[String],
    added: Vec<String>,
    by: SeedEdit,
) -> Result<Option<Vec<PendingWebSeed>>, ActionError> {
    let mut added: Vec<String> = added.into_iter().filter(|url| !url.is_empty()).collect();
    if added
        .iter()
        .any(|url| url.len() > MAX_ADDED_WEB_SEED_URL_BYTES)
    {
        return Err(ActionError::Invalid(format!(
            "a web seed URL is at most {MAX_ADDED_WEB_SEED_URL_BYTES} bytes"
        )));
    }
    let same = |url: &str, named: &str| url == named || same_web_seed_url(url, named);
    let mut next: Vec<PendingWebSeed> = pending
        .iter()
        .filter(|seed| !removed.iter().any(|named| same(&seed.url, named)))
        .cloned()
        .collect();
    if by.takes_listed() {
        let named: HashSet<String> = added.iter().map(|url| as_read(url)).collect();
        let mut listed = HashSet::new();
        for seed in &mut next {
            let read = as_read(&seed.url);
            if named.contains(&read) {
                seed.named_by = NamedBy::Operator;
                listed.insert(read);
            }
        }
        added.retain(|url| !listed.contains(&as_read(url)));
    }
    for url in added {
        if !next.iter().any(|seed| seed.url == url) {
            next.push(PendingWebSeed {
                url,
                named_by: by.names_new(),
            });
        }
    }
    if next.len() > MAX_ADDED_WEB_SEEDS {
        return Err(ActionError::Invalid(format!(
            "a torrent holds at most {MAX_ADDED_WEB_SEEDS} web seeds before its metadata is in"
        )));
    }
    Ok((next != pending).then_some(next))
}

// `url` as `tracker_url` reads it, or its own text when it does not parse:
// two that read the same are one URL.
fn as_read(url: &str) -> String {
    weaver_torrent::tracker_url(url).map_or_else(|_| url.to_owned(), String::from)
}

// `trackers` with `tiers`, which the operator adds, after its last tier. One
// listed already stays where it is, once, and is the operator's from now:
// they named it too.
fn with_operators_tiers(
    mut trackers: Vec<TrackerEntry>,
    tiers: &[Vec<String>],
) -> Vec<TrackerEntry> {
    let next = trackers
        .iter()
        .map(|tracker| tracker.tier + 1)
        .max()
        .unwrap_or(0);
    let named: HashSet<String> = tiers
        .iter()
        .flatten()
        .map(|url| as_read(url.trim()))
        .collect();
    let mut listed = HashSet::new();
    for tracker in &mut trackers {
        let read = as_read(&tracker.url);
        if named.contains(&read) {
            tracker.named_by = NamedBy::Operator;
            listed.insert(read);
        }
    }
    let added = tiers.iter().filter(|tier| !tier.is_empty());
    for (tier, urls) in (next..).zip(added) {
        trackers.extend(
            urls.iter()
                .filter(|url| !listed.contains(&as_read(url.trim())))
                .map(|url| TrackerEntry {
                    tier,
                    url: url.clone(),
                    named_by: NamedBy::Operator,
                }),
        );
    }
    trackers
}

// `trackers` without those whose URL is one of `urls`, trimmed: the same
// URL once each is read as `tracker_url` reads it, or the same text when
// one does not parse.
pub fn without_urls(mut trackers: Vec<TrackerEntry>, urls: &[String]) -> Vec<TrackerEntry> {
    let gone: HashSet<String> = urls.iter().map(|url| as_read(url.trim())).collect();
    trackers.retain(|tracker| !gone.contains(&as_read(&tracker.url)));
    trackers
}

// Each of `trackers` as whoever first named its URL in `listed`, and as
// `newly` when `listed` does not name it.
pub fn named_as_listed(
    listed: &[TrackerEntry],
    trackers: Vec<TrackerEntry>,
    newly: NamedBy,
) -> Vec<TrackerEntry> {
    let mut named: HashMap<&str, NamedBy> = HashMap::with_capacity(listed.len());
    for known in listed {
        named.entry(known.url.as_str()).or_insert(known.named_by);
    }
    trackers
        .into_iter()
        .map(|tracker| TrackerEntry {
            named_by: named.get(tracker.url.trim()).copied().unwrap_or(newly),
            ..tracker
        })
        .collect()
}

impl TorrentService {
    /// The torrent's connections to peers, by address (libtorrent
    /// `torrent_handle::get_peer_info`); none while it is in no session.
    /// The peer sources beside its trackers the torrent may use now, as
    /// its session holds it to them: the global switches under its tracker
    /// rule, which can only turn a source off. A private torrent uses none
    /// whatever this says.
    pub async fn peer_sources(&self, job_id: JobId) -> Result<PeerSources, ActionError> {
        let settings = self.settings();
        let rules = self.rules();
        let terms = self
            .with_torrent(job_id, |torrent| {
                Ok(PeerTerms::of(&settings, torrent.rule(&rules)))
            })
            .await?;
        Ok(PeerSources {
            dht: !terms.disable_dht,
            pex: !terms.disable_pex,
            lsd: !terms.disable_lsd,
        })
    }

    pub async fn peers(&self, job_id: JobId) -> Result<Vec<PeerInfo>, ActionError> {
        Ok(self
            .handle_of(job_id)
            .await?
            .map_or_default(|handle| handle.peers()))
    }

    /// Ban each of `ips` from the torrent: its connections close now and
    /// none is made or taken from then on (libtorrent `torrent::ban_peer`).
    /// The bans are written with the peers and bans the torrent's next
    /// start begins with, so they outlive a restart.
    pub async fn ban_peers(&self, job_id: JobId, ips: &[IpAddr]) -> Result<(), ActionError> {
        let now = self.inner.clock.unix_ms();
        let landing = self
            .with_torrent(job_id, |torrent| {
                ban(torrent, ips)?;
                Ok(self.queue_resume(torrent, now, true))
            })
            .await?;
        self.landed(landing).await.map_err(ActionError::State)
    }

    /// `ban_peers` on each of `job_ids` under one hold of the torrents, the
    /// writes of their ledgers and peers queued together and then awaited.
    /// A torrent not here is skipped; the first write that failed is the
    /// error. When any torrent would hold more than `MAX_OPERATOR_BANS` the
    /// operator banned, none is banned and the call is refused.
    pub async fn ban_peers_many(
        &self,
        job_ids: &[JobId],
        ips: &[IpAddr],
    ) -> Result<(), ActionError> {
        let now = self.inner.clock.unix_ms();
        self.ensure(job_ids).await;
        let landings: Vec<_> = {
            let mut live = self.live_for_edit(job_ids).await;
            // Every torrent is checked before any is banned. Each operator
            // ban the service makes holds the torrents, as this does, so
            // none lands between the check and the bans, and a ban that
            // passed it is not refused.
            for torrent in job_ids.iter().filter_map(|job_id| live.get(job_id)) {
                room(torrent, ips)?;
            }
            let mut landings = Vec::with_capacity(job_ids.len());
            for job_id in job_ids {
                let Some(torrent) = live.get_mut(job_id) else {
                    continue;
                };
                ban(torrent, ips)?;
                landings.extend(self.queue_resume(torrent, now, true));
            }
            landings
        };
        let mut failed = Ok(());
        for landing in landings {
            if let Err(error) = self.landed(Some(landing)).await {
                failed = failed.and(Err(ActionError::State(error)));
            }
        }
        failed
    }

    /// Hand `peers`, which the operator named, to each of `job_ids` that
    /// runs, under one hold of the torrents (libtorrent
    /// `torrent_handle::connect_peer`): each is dialled through the
    /// torrent's own connect path, on its route. The count handed to each
    /// torrent here: none to a private torrent, which takes peers from its
    /// trackers alone, nor to one that does not run (queued, paused, in no
    /// session, a magnet with no metadata yet). A torrent not here is left
    /// out.
    pub async fn add_peers_many(
        &self,
        job_ids: &[JobId],
        peers: &[std::net::SocketAddr],
    ) -> HashMap<JobId, usize> {
        self.ensure(job_ids).await;
        let live = self.inner.live.lock().await;
        job_ids
            .iter()
            .filter_map(|job_id| {
                let torrent = live.get(job_id)?;
                let handed = match &torrent.attached {
                    Some(attached) if !torrent.record.private => {
                        attached.handle.add_operator_peers(peers)
                    }
                    _ => 0,
                };
                Some((*job_id, handed))
            })
            .collect()
    }

    /// [`Self::add_peers_many`] for one torrent: how many it was handed,
    /// or why it took none. A private torrent is refused.
    pub async fn add_peers(
        &self,
        job_id: JobId,
        peers: &[std::net::SocketAddr],
    ) -> Result<usize, ActionError> {
        self.ensure(&[job_id]).await;
        let live = self.inner.live.lock().await;
        let torrent = live.get(&job_id).ok_or(ActionError::NotFound(job_id))?;
        if torrent.record.private {
            return Err(ActionError::Invalid(PRIVATE_TAKES_NO_PEERS.to_owned()));
        }
        Ok(torrent
            .attached
            .as_ref()
            .map_or(0, |attached| attached.handle.add_operator_peers(peers)))
    }

    /// The torrent's trackers, each with how announcing to it went.
    pub async fn trackers(&self, job_id: JobId) -> Result<Vec<TorrentTracker>, ActionError> {
        let shown = super::listing::Shown {
            trackers: true,
            ..super::listing::Shown::BARE
        };
        self.torrent_shown(job_id, shown)
            .await
            .map(|view| view.trackers)
            .ok_or(ActionError::NotFound(job_id))
    }

    /// Add `tiers`, which the operator names, after the torrent's last tier.
    /// A tracker it already lists stays where it is and goes on announcing
    /// as it did, as the operator's from now.
    pub async fn add_trackers(
        &self,
        job_id: JobId,
        tiers: Vec<Vec<String>>,
    ) -> Result<(), ActionError> {
        self.edit_trackers(job_id, |trackers| {
            Ok(with_operators_tiers(trackers, &tiers))
        })
        .await
    }

    /// Each torrent's BEP 19 web seeds, as its stored metainfo lists them:
    /// those its file named, those its magnet link named and the
    /// operator's, each once, in that order, whole. A seed the session
    /// banned for bad data is still listed. A magnet with no metainfo yet
    /// lists the web seeds it holds until then, its link's and the
    /// operator's, in the order they were named; one the service does not
    /// know is left out. Read in one pass off the runtime.
    pub async fn web_seeds_of(&self, job_ids: &[JobId]) -> HashMap<JobId, Vec<String>> {
        self.ensure(job_ids).await;
        let mut pending = HashMap::new();
        let metainfo: Vec<(JobId, bytes::Bytes)> = {
            let live = self.inner.live.lock().await;
            job_ids
                .iter()
                .filter_map(|job_id| {
                    let torrent = live.get(job_id)?;
                    match &torrent.record.metainfo {
                        Some(metainfo) => Some((*job_id, metainfo.clone())),
                        None => {
                            let urls = torrent.pending_web_seeds.iter();
                            pending.insert(*job_id, urls.map(|seed| seed.url.clone()).collect());
                            None
                        }
                    }
                })
                .collect()
        };
        if metainfo.is_empty() {
            return pending;
        }
        let listed = tokio::task::spawn_blocking(move || {
            metainfo
                .into_iter()
                .map(|(job_id, metainfo)| {
                    let urls = url_list(&metainfo)
                        .map(|(urls, _)| {
                            urls.into_iter()
                                .map(|url| String::from_utf8_lossy(url).into_owned())
                                .collect()
                        })
                        .unwrap_or_default();
                    (job_id, urls)
                })
                .collect::<Vec<_>>()
        })
        .await
        .unwrap_or_default();
        pending.extend(listed);
        pending
    }

    /// Add `urls` to the torrent's BEP 19 web seeds (libtorrent
    /// `torrent_handle::add_url_seed`, as qBittorrent's merge of a duplicate
    /// add calls it). One it already lists stays where it is, listed once,
    /// and is the operator's from now. They are kept in its
    /// stored metainfo, outside its info dictionary, and its session fetches
    /// from them at once, as the operator's: at any address, across a
    /// restart. A magnet with no metainfo yet holds them until its
    /// metainfo is in, which then lists them. An add that would take the
    /// seeds the operator named past `MAX_ADDED_WEB_SEEDS`, before or after
    /// the metainfo, is refused whole; a torrent's own seeds do not count.
    /// An add naming a URL longer than `MAX_ADDED_WEB_SEED_URL_BYTES`, or
    /// one its stored metainfo would not hold, is refused whole, before and
    /// after the metainfo.
    pub async fn add_web_seeds(&self, job_id: JobId, urls: Vec<String>) -> Result<(), ActionError> {
        self.edit_web_seeds(job_id, SeedEdit::OperatorAdds, |_| Ok((Vec::new(), urls)))
            .await
    }

    /// Add `urls` to the torrent's BEP 19 web seeds as `add_web_seeds`
    /// does, but as the torrent's own: named by a torrent file, a magnet
    /// link or a tracker, not by the operator. They are asked only at a
    /// public address, across a restart, and do not count toward the bound
    /// on the seeds the operator named. One the operator named already
    /// stays theirs; the URL and metainfo bounds still refuse the add.
    pub async fn add_torrent_named_web_seeds(
        &self,
        job_id: JobId,
        urls: Vec<String>,
    ) -> Result<(), ActionError> {
        self.edit_web_seeds(job_id, SeedEdit::TorrentNames, |_| Ok((Vec::new(), urls)))
            .await
    }

    /// Stop listing each of `urls` as a web seed, and close its session's
    /// connection to it (libtorrent `torrent_handle::remove_url_seed`). A
    /// URL the torrent does not list is let be. A magnet with no metainfo
    /// yet stops holding it.
    pub async fn remove_web_seeds(
        &self,
        job_id: JobId,
        urls: Vec<String>,
    ) -> Result<(), ActionError> {
        self.edit_web_seeds(job_id, SeedEdit::OperatorChanges, |_| {
            Ok((urls, Vec::new()))
        })
        .await
    }

    /// List `new` as a web seed in place of `orig`, by one write
    /// (qBittorrent `editWebSeedAction`). The same URL twice changes
    /// nothing; otherwise `orig` must be listed. A magnet with no metainfo
    /// yet lists the web seeds it holds until then.
    pub async fn edit_web_seed(
        &self,
        job_id: JobId,
        orig: String,
        new: String,
    ) -> Result<(), ActionError> {
        if orig == new {
            return self.ensure_known(job_id).await;
        }
        self.edit_web_seeds(job_id, SeedEdit::OperatorChanges, |listed| {
            if !listed
                .iter()
                .any(|url| std::str::from_utf8(url).is_ok_and(|url| same_web_seed_url(url, &orig)))
            {
                return Err(ActionError::Conflict(format!(
                    "\"{}\" is not an existing URL",
                    web_seed_without_secrets(&orig).unwrap_or_default()
                )));
            }
            Ok((vec![orig], vec![new]))
        })
        .await
    }

    // Whether the service knows `job_id`.
    async fn ensure_known(&self, job_id: JobId) -> Result<(), ActionError> {
        self.ensure(&[job_id]).await;
        if self.inner.live.lock().await.contains_key(&job_id) {
            Ok(())
        } else {
            Err(ActionError::NotFound(job_id))
        }
    }

    // Write the web seeds `edit` makes of the torrent's listed ones: those
    // it removes, then those it adds, named as `by` names them. The torrent
    // stays held from its read to its session's change, so no other change
    // of it lands between; the write runs off the runtime, and one publish tells
    // of it. Its session stops fetching from a seed no longer listed and
    // starts on one newly listed. A magnet with no metainfo yet lists the
    // web seeds it holds until then, and the edit is made to those, its
    // rows and its record together, within their bounds.
    async fn edit_web_seeds(
        &self,
        job_id: JobId,
        by: SeedEdit,
        edit: impl FnOnce(&[&[u8]]) -> Result<(Vec<String>, Vec<String>), ActionError>,
    ) -> Result<(), ActionError> {
        self.ensure(&[job_id]).await;
        {
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            let Some(metainfo) = torrent.record.metainfo.clone() else {
                // One held because its stored secrets do not decrypt has a
                // metainfo it could not open: nothing is taken for it until
                // the key is back.
                if let Some(why) = &torrent.sealed {
                    return Err(ActionError::Invalid(format!(
                        "the torrent's web seeds are not changed while it is held: {why}"
                    )));
                }
                let (removed, added) = {
                    let listed: Vec<&[u8]> = torrent
                        .pending_web_seeds
                        .iter()
                        .map(|seed| seed.url.as_bytes())
                        .collect();
                    edit(&listed)?
                };
                let Some(next) = pending_edited(&torrent.pending_web_seeds, &removed, added, by)?
                else {
                    return Ok(());
                };
                let db = self.inner.db.clone();
                let written = next.clone();
                let stored = tokio::task::spawn_blocking(move || {
                    db.set_torrent_pending_web_seeds(job_id, &written)
                })
                .await
                .map_err(|error| ActionError::State(error.into()))?
                .map_err(|error| ActionError::State(state_error(error)))?;
                if !stored {
                    return Err(ActionError::NotFound(job_id));
                }
                torrent.pending_web_seeds = next;
                drop(live);
                self.publish().await;
                return Ok(());
            };
            let listed = url_list(&metainfo)
                .map(|(urls, _)| urls)
                .unwrap_or_default();
            let (removed, added) = edit(&listed)?;
            let added: Vec<WebSeed> = added
                .into_iter()
                .filter(|url| !url.is_empty())
                .map(|url| WebSeed {
                    url,
                    kind: WebSeedKind::Url,
                    named_by: by.names_new(),
                })
                .collect();
            if added
                .iter()
                .any(|seed| seed.url.len() > MAX_ADDED_WEB_SEED_URL_BYTES)
            {
                return Err(ActionError::Invalid(format!(
                    "a web seed URL is at most {MAX_ADDED_WEB_SEED_URL_BYTES} bytes"
                )));
            }
            // The rewrite, its write and the reads of the seeds before and
            // after it run off the runtime: a metainfo may be large. A seed
            // the edit lists that the metainfo did not is named as `by`
            // names it; one it listed keeps who named it, unless the
            // operator's add names it too.
            let db = self.inner.db.clone();
            let held = Arc::clone(&torrent.operator_web_seeds);
            let by_operator = by.names_new() == NamedBy::Operator;
            let edited = tokio::task::spawn_blocking(move || {
                let before: HashSet<String> = listed_of(&metainfo, |_| true).into_iter().collect();
                let mut added = added;
                let mut taken = HashSet::new();
                if by.takes_listed() {
                    let named: HashSet<String> =
                        added.iter().map(|seed| as_read(&seed.url)).collect();
                    let mut listed = HashSet::new();
                    for url in &before {
                        let read = as_read(url);
                        if named.contains(&read) {
                            taken.insert(url.clone());
                            listed.insert(read);
                        }
                    }
                    added.retain(|seed| !listed.contains(&as_read(&seed.url)));
                }
                let edited = match try_web_seeds_edited(&metainfo, &removed, &added) {
                    Ok(Some(edited)) => edited,
                    // The same list, one of it the operator's now.
                    Ok(None) if taken.iter().any(|url| !held.contains(url)) => metainfo.clone(),
                    Ok(None) => return Ok(Edited::Unchanged),
                    Err(WouldNotHold) => return Ok(Edited::WouldNotHold),
                };
                let operator = listed_of(&edited, |url| {
                    held.iter().any(|held| held == url)
                        || taken.contains(url)
                        || (by_operator && !before.contains(url))
                });
                if operator.len() > MAX_ADDED_WEB_SEEDS {
                    return Ok(Edited::TooMany);
                }
                if !db.set_torrent_metainfo_bytes(job_id, &edited, &operator)? {
                    return Ok(Edited::Gone);
                }
                let seeds = (
                    tagged_web_seeds(&metainfo, &held),
                    tagged_web_seeds(&edited, &operator),
                );
                Ok(Edited::Written(edited, operator, seeds))
            })
            .await
            .map_err(|error| ActionError::State(error.into()))?
            .map_err(|error| ActionError::State(state_error(error)))?;
            let (edited, operator, (was, now)) = match edited {
                Edited::Unchanged => return Ok(()),
                Edited::TooMany => {
                    return Err(ActionError::Invalid(format!(
                        "a torrent may list at most {MAX_ADDED_WEB_SEEDS} web seeds the \
                         operator named"
                    )));
                }
                // A rewrite the metainfo would not hold changes nothing,
                // and is told, not answered as done.
                Edited::WouldNotHold => {
                    return Err(ActionError::Invalid(format!(
                        "the torrent's metainfo would pass {MAX_TORRENT_FILE_BYTES} bytes or \
                         {MAX_TORRENT_TOKENS} tokens with these web seeds"
                    )));
                }
                Edited::Gone => return Err(ActionError::NotFound(job_id)),
                Edited::Written(edited, operator, seeds) => (edited, operator, seeds),
            };
            if let Some(attached) = &torrent.attached {
                for seed in was.iter().filter(|seed| !now.contains(seed)) {
                    attached.handle.remove_web_seed(seed);
                }
                for seed in now.into_iter().filter(|seed| !was.contains(seed)) {
                    attached.handle.add_web_seed(seed);
                }
            }
            torrent.record.metainfo = Some(edited);
            torrent.operator_web_seeds = Arc::from(operator);
        }
        self.publish().await;
        Ok(())
    }

    /// List `urls`, which the operator names, in their tiers, in place of
    /// the torrent's own: announces to a tracker it no longer lists stop.
    /// One it listed keeps who named it: the whole list is given back to
    /// change a part of it, which names none of the rest.
    pub async fn replace_trackers(
        &self,
        job_id: JobId,
        urls: Vec<(u32, String)>,
    ) -> Result<(), ActionError> {
        let trackers: Vec<TrackerEntry> = urls
            .into_iter()
            .map(|(tier, url)| TrackerEntry {
                tier,
                url,
                named_by: NamedBy::Operator,
            })
            .collect();
        self.edit_trackers(job_id, |listed| {
            Ok(named_as_listed(&listed, trackers, NamedBy::Operator))
        })
        .await
    }

    /// Stop listing each of `urls`.
    pub async fn remove_trackers(&self, job_id: JobId, urls: &[String]) -> Result<(), ActionError> {
        self.edit_trackers(job_id, |trackers| Ok(without_urls(trackers, urls)))
            .await
    }

    // Use gates only as wait points. An add taking metadata is not abortable.
    // Wait for its own task, with no gate, admission or live lock held.
    async fn live_for_trackers(
        &self,
        ids: &[JobId],
    ) -> (TrackerWrite, tokio::sync::OwnedMutexGuard<()>) {
        let mut reserved = None;
        loop {
            let live = if reserved.is_some() {
                let live = Arc::clone(&self.inner.live).lock_owned().await;
                if ids
                    .iter()
                    .filter_map(|id| live.get(id))
                    .any(|torrent| torrent.unlocked.before_an_edit().is_some())
                {
                    reserved = None;
                    continue;
                }
                live
            } else {
                self.live_for_edit(ids).await
            };
            let mut adding = Vec::new();
            let mut joining = Vec::new();
            for torrent in ids.iter().filter_map(|id| live.get(id)) {
                if let Some(done) = &torrent.adding_done
                    && done.has_changed().is_ok()
                {
                    adding.push(done.clone());
                } else if torrent.attached.is_none() && torrent.gate.try_lock().is_err() {
                    joining.push(Arc::clone(&torrent.gate));
                }
            }
            if adding.is_empty() && joining.is_empty() {
                if let Some(admission) =
                    reserved.or_else(|| Arc::clone(&self.inner.tracker_write).try_lock_owned().ok())
                {
                    return (live, admission);
                }
                drop(live);
                reserved = Some(Arc::clone(&self.inner.tracker_write).lock_owned().await);
                continue;
            }
            reserved = None;
            drop(live);
            #[cfg(any(test, feature = "test-support"))]
            if !adding.is_empty() {
                let seams = &self.inner.holds.seams;
                seams
                    .edit_waits
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                seams.edit_waited.notify_waiters();
            }
            for mut done in adding {
                let _ = done.changed().await;
            }
            for gate in joining {
                drop(gate.lock().await);
            }
        }
    }

    // Write the trackers `edit` makes of the torrent's list and hand them
    // to its session, each named as `edit` says. The rule they match is
    // picked again; no rule is stored, a restart picks it from the trackers written here.
    async fn edit_trackers(
        &self,
        job_id: JobId,
        edit: impl FnOnce(Vec<TrackerEntry>) -> Result<Vec<TrackerEntry>, ActionError>,
    ) -> Result<(), ActionError> {
        self.ensure(&[job_id]).await;
        let (live, admission) = self.live_for_trackers(&[job_id]).await;
        let torrent = live.get(&job_id).ok_or(ActionError::NotFound(job_id))?;
        let edit = edited(torrent, edit)?;
        let stored = self.commit_trackers(live, admission, vec![edit]).await?;
        if !stored.contains(&job_id) {
            return Err(ActionError::NotFound(job_id));
        }
        Ok(())
    }

    /// Adds those of `trackers`, the ones another metainfo of the torrent
    /// names, that it does not list yet, after its last tier and in tiers of
    /// their own. They are asked as any its own metainfo names, not as the
    /// operator's. A private torrent gains none, and none changes the network
    /// a torrent is on.
    pub(super) async fn merge_trackers(
        &self,
        job_id: JobId,
        trackers: Vec<TrackerEntry>,
    ) -> Result<Merged, ActionError> {
        self.ensure(&[job_id]).await;
        let (live, admission) = self.live_for_trackers(&[job_id]).await;
        let torrent = live.get(&job_id).ok_or(ActionError::NotFound(job_id))?;
        if torrent.record.private {
            return Ok(Merged {
                added: 0,
                left_out: 0,
            });
        }
        let listed: HashSet<&str> = torrent
            .trackers
            .iter()
            .map(|tracker| tracker.url.as_str())
            .collect();
        let mut new = tidy_trackers(trackers);
        new.retain(|tracker| !listed.contains(tracker.url.as_str()));
        let named = new.len();
        let i2p = is_on_i2p(torrent);
        new.retain(|tracker| super::on_i2p(std::slice::from_ref(tracker)) == i2p);
        let merged = Merged {
            added: new.len(),
            left_out: named - new.len(),
        };
        if new.is_empty() {
            return Ok(merged);
        }
        let edit = edited(torrent, |mut trackers| {
            let next = trackers
                .iter()
                .map(|tracker| tracker.tier + 1)
                .max()
                .unwrap_or(0);
            trackers.extend(new.into_iter().map(|tracker| TrackerEntry {
                tier: next.saturating_add(tracker.tier),
                url: tracker.url,
                named_by: NamedBy::Torrent,
            }));
            Ok(trackers)
        })?;
        let stored = self.commit_trackers(live, admission, vec![edit]).await?;
        if !stored.contains(&job_id) {
            return Err(ActionError::NotFound(job_id));
        }
        Ok(merged)
    }

    /// `add_trackers` on each of `job_ids`, as one unit (`edit_trackers_many`).
    pub async fn add_trackers_many(
        &self,
        job_ids: &[JobId],
        tiers: &[Vec<String>],
    ) -> super::batch::Outcome {
        self.edit_trackers_many(job_ids, |trackers| {
            Ok(with_operators_tiers(trackers, tiers))
        })
        .await
    }

    /// `remove_trackers` on each of `job_ids`, as one unit
    /// (`edit_trackers_many`).
    pub async fn remove_trackers_many(
        &self,
        job_ids: &[JobId],
        urls: &[String],
    ) -> super::batch::Outcome {
        self.edit_trackers_many(job_ids, |trackers| Ok(without_urls(trackers, urls)))
            .await
    }

    // `edit_trackers` of each torrent in turn, as one unit: one write of
    // their lists, then one pass of the queue and one publish. The first
    // edit refused ends them, as it ended them one at a time: those before
    // it are made and those after it are not. A torrent not here is passed
    // over, and one named twice is edited once.
    async fn edit_trackers_many(
        &self,
        job_ids: &[JobId],
        edit: impl Fn(Vec<TrackerEntry>) -> Result<Vec<TrackerEntry>, ActionError>,
    ) -> super::batch::Outcome {
        self.ensure(job_ids).await;
        let mut outcome = super::batch::Outcome::new();
        {
            let (live, admission) = self.live_for_trackers(job_ids).await;
            let mut seen = HashSet::with_capacity(job_ids.len());
            let mut edits = Vec::with_capacity(job_ids.len());
            for &job_id in job_ids {
                if !seen.insert(job_id) {
                    continue;
                }
                let Some(torrent) = live.get(&job_id) else {
                    outcome.insert(job_id, Err(ActionError::NotFound(job_id)));
                    continue;
                };
                match edited(torrent, &edit) {
                    Ok(edit) => edits.push(edit),
                    Err(error) => {
                        outcome.insert(job_id, Err(error));
                        break;
                    }
                }
            }
            if edits.is_empty() {
                return outcome;
            }
            let ids: Vec<_> = edits.iter().map(|edit| edit.job_id).collect();
            let stored = self.commit_trackers(live, admission, edits).await;
            for id in ids {
                let result = match &stored {
                    Ok(stored) if stored.contains(&id) => Ok(()),
                    Ok(_) => Err(ActionError::NotFound(id)),
                    Err(error) => Err(error.clone()),
                };
                outcome.insert(id, result);
            }
        }
        outcome
    }

    // The request owns admission and validation. Only then does one task
    // own the write and live handoff, even if the request goes away.
    async fn commit_trackers(
        &self,
        mut live: TrackerWrite,
        admission: tokio::sync::OwnedMutexGuard<()>,
        edits: Vec<TrackerEdit>,
    ) -> Result<HashSet<JobId>, ActionError> {
        if self
            .inner
            .stopping
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ActionError::Stopping);
        }
        let service = self.clone();
        tokio::spawn(async move {
            let _admission = admission;
            #[cfg(any(test, feature = "test-support"))]
            let seams = service.inner.holds.seams.clone();
            let (edits, outcome) = service
                .db(move |db| {
                    let outcome = db.set_torrents_trackers(edits.clone())?;
                    #[cfg(any(test, feature = "test-support"))]
                    let outcome = if seams
                        .tracker_ack_lost
                        .swap(false, std::sync::atomic::Ordering::SeqCst)
                    {
                        Commit::Unknown(
                            outcome.confirmed()?,
                            crate::StateError::Database("lost acknowledgement".into()),
                        )
                    } else {
                        outcome
                    };
                    // The live lock excludes other edits and session marks.
                    // The metadata step has also released its claim. Only a
                    // bit this transaction itself changed proves its outcome.
                    let outcome = match outcome {
                        Commit::Confirmed(batch) => Commit::Confirmed(batch.written),
                        Commit::Unknown(batch, error) => match batch
                            .changed
                            .and_then(|id| db.tracker_mark_after_commit(id).ok().flatten())
                        {
                            Some(true) => Commit::Confirmed(batch.written),
                            Some(false) => return Err(error),
                            None => Commit::Unknown(batch.written, error),
                        },
                    };
                    Ok((edits, outcome))
                })
                .await?;
            let written = match outcome {
                Commit::Confirmed(written) => written,
                Commit::Unknown(attempted, error) => {
                    let mut held = false;
                    for edit in &edits {
                        if edit.i2p
                            && attempted.contains(&edit.job_id)
                            && let Some(torrent) = live.get_mut(&edit.job_id)
                        {
                            service.hold_unknown_trackers(torrent).await;
                            held = true;
                        }
                    }
                    drop(live);
                    if held {
                        service.publish().await;
                        return Err(crate::StateError::Database(UNKNOWN_TRACKERS.into()));
                    }
                    return Err(error);
                }
            };
            #[cfg(any(test, feature = "test-support"))]
            service.inner.holds.tracker_commit.wait().await;
            let mut moved = Vec::new();
            for edit in edits {
                let id = edit.job_id;
                if written.contains(&id)
                    && let Some(torrent) = live.get_mut(&id)
                    && service.take_trackers(torrent, edit).await
                {
                    moved.push(id);
                }
            }
            drop(live);
            for id in moved {
                service.spawn_attach(id).await;
            }
            if !written.is_empty() {
                service.apply_queue().await;
                service.publish().await;
            }
            Ok::<_, crate::StateError>(written)
        })
        .await
        .map_err(|error| ActionError::State(error.into()))?
        .map_err(|error| ActionError::State(state_error(error)))
    }

    // Never use either set of trackers until their stored authority is
    // known. As with an unreadable tracker list, a restart loads it afresh.
    async fn hold_unknown_trackers(&self, torrent: &mut super::Live) {
        if let Some(super::intake::Resolving::Fetching(fetch)) = torrent.resolving.take() {
            fetch.abort();
            self.inner.counters.fetch(FetchOutcome::Cancelled);
        }
        torrent.fetching = None;
        torrent.sealed = Some(UNKNOWN_TRACKERS.into());
        torrent.restore_held = Some(UNKNOWN_TRACKERS.into());
        self.leave_for_tracker_edit(torrent, false).await;
    }

    // The row and its tracker list have committed together.
    async fn take_trackers(&self, torrent: &mut super::Live, edit: TrackerEdit) -> bool {
        let rule = self.rule_id(&edit.trackers);
        if (edit.i2p && !torrent.record.i2p) || rule != torrent.rule_id {
            self.restart_fetch(torrent);
        }
        torrent.record.i2p |= edit.i2p;
        torrent.rule_id = rule;
        let moved = self.refresh_attached_trackers(torrent).await;
        if let Some(attached) = &torrent.attached {
            attached
                .handle
                .replace_trackers(tracker_tiers(&edit.trackers));
        }
        torrent.trackers = in_table_order(edit.trackers);
        moved
    }

    /// Announce to every tracker now, past the floor each set (libtorrent
    /// `torrent_handle::force_reannounce` with `ignore_min_interval`, as
    /// qBittorrent `TorrentImpl::forceReannounce` calls it). A stopped
    /// torrent announces nothing.
    pub async fn reannounce(&self, job_id: JobId) -> Result<(), ActionError> {
        if let Some(handle) = self.handle_of(job_id).await? {
            handle.force_reannounce(Duration::ZERO, None, true);
        }
        Ok(())
    }

    /// Announce to the tracker at `url` now, as [`Self::reannounce`] does to
    /// all of them.
    pub async fn reannounce_tracker(&self, job_id: JobId, url: &str) -> Result<(), ActionError> {
        let handle = self.handle_of(job_id).await?;
        let url = url.trim();
        let listed = self
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .is_some_and(|torrent| torrent.trackers.iter().any(|tracker| tracker.url == url));
        if !listed {
            return Err(ActionError::Invalid(format!(
                "no tracker {}",
                redacted_tracker_url(url)
            )));
        }
        let url = weaver_torrent::tracker_url(url).map_err(|error| {
            ActionError::Invalid(format!("tracker {}: {error}", redacted_tracker_url(url)))
        })?;
        if let Some(handle) = handle {
            handle.force_reannounce(Duration::ZERO, Some(&url), true);
        }
        Ok(())
    }

    /// [`Self::reannounce_tracker`] for each of `urls` in turn, with one
    /// read of the torrent's trackers and one publish of its table: those
    /// before the first refused announce, as one at a time they did.
    pub async fn reannounce_trackers(
        &self,
        job_id: JobId,
        urls: &[String],
    ) -> Result<(), ActionError> {
        let handle = self.handle_of(job_id).await?;
        let mut parsed = Vec::with_capacity(urls.len());
        let mut refused = Ok(());
        {
            let live = self.inner.live.lock().await;
            let listed: HashSet<&str> = live.get(&job_id).map_or_default(|torrent| {
                torrent.trackers.iter().map(|t| t.url.as_str()).collect()
            });
            for url in urls {
                let url = url.trim();
                if !listed.contains(url) {
                    refused = Err(ActionError::Invalid(format!(
                        "no tracker {}",
                        redacted_tracker_url(url)
                    )));
                    break;
                }
                match weaver_torrent::tracker_url(url) {
                    Ok(url) => parsed.push(url),
                    Err(error) => {
                        refused = Err(ActionError::Invalid(format!(
                            "tracker {}: {error}",
                            redacted_tracker_url(url)
                        )));
                        break;
                    }
                }
            }
        }
        if let Some(handle) = handle {
            handle.force_reannounce_each(Duration::ZERO, &parsed, true);
        }
        refused
    }

    /// Look the torrent up on the DHT now (libtorrent
    /// `torrent_handle::force_dht_announce`).
    pub async fn dht_announce(&self, job_id: JobId) -> Result<(), ActionError> {
        if let Some(handle) = self.handle_of(job_id).await? {
            handle.force_dht_announce();
        }
        Ok(())
    }
}
