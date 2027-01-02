// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Outstanding offers belong to the endpoint. A WebSocket only carries
//! their public descriptions. ICE checks find them by local username.
use super::{SOCKET_SPACE, Signalling};
use crate::core::hash_id::Id20;
use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;
use url::Url;
use weaver_webrtc::{
    budget::{Class, Grant},
    dtls::Identity,
    ice::SentOffer,
    sdp::{Allowed, Description},
};

pub(crate) struct LocalOffer {
    pub id: Id20,
    pub description: Description,
}

pub(crate) struct Remote {
    pub peer: Id20,
    pub id: Id20,
    pub description: Description,
}

struct Pending {
    until: Instant,
    hash: Id20,
    tracker: Arc<Url>,
    id: Id20,
    sent: SentOffer,
    certificate: Identity,
    // An answer naming the offer has been read.
    answered: bool,
    _slot: Grant,
    _space: Grant,
}

type Trackers = HashMap<Arc<Url>, HashMap<Id20, String>>;
#[derive(Default)]
pub(super) struct Book {
    hashes: HashMap<Id20, Trackers>,
    users: HashMap<String, Pending>,
    deadlines: BTreeSet<(Instant, String)>,
    expired: u64,
}

impl Book {
    fn remove(&mut self, user: &str) -> Option<Pending> {
        // Shrink geometrically so a route that once held the whole shared
        // budget cannot keep its peak table sizes after returning its grants.
        fn trim<K: Eq + std::hash::Hash, V>(map: &mut HashMap<K, V>) {
            if map.capacity() > 4 * map.len() {
                map.shrink_to_fit();
            }
        }
        let offer = self.users.remove(user)?;
        trim(&mut self.users);
        self.deadlines.remove(&(offer.until, user.to_owned()));
        let trackers = self.hashes.get_mut(&offer.hash)?;
        let ids = trackers.get_mut(&offer.tracker)?;
        ids.remove(&offer.id);
        if ids.is_empty() {
            trackers.remove(&offer.tracker);
            if trackers.is_empty() {
                self.hashes.remove(&offer.hash);
                trim(&mut self.hashes);
            } else {
                trim(trackers);
            }
        }
        Some(offer)
    }

    // Offers expire when the next announce makes offers and when an answer
    // is looked up. No timer runs for them; the per torrent and tracker cap
    // bounds what waits for either.
    fn expire(&mut self, now: Instant) {
        while let Some((until, user)) = self.deadlines.first() {
            if *until > now {
                break;
            }
            self.remove(&user.clone());
            self.expired += 1;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_expired_offer_goes_at_the_next_announce_and_refuses_its_answer() {
    let signal = Signalling {
        budget: Arc::default(),
        ..Signalling::default()
    };
    let cap = signal.budget.maximum(Class::Offer);
    let cert = Identity::generate(1_800_000_000).unwrap();
    let tracker = Url::parse("wss://tracker.invalid").unwrap();
    let hash = Id20::new([1; 20]);
    let offer = signal
        .offers(hash, &tracker, &cert, 1)
        .unwrap()
        .pop()
        .unwrap();
    tokio::time::advance(Duration::from_secs(119)).await;
    assert_eq!(signal.offer_counts(), (0, 1));
    assert!(signal.budget.reserve(Class::Offer, cap).is_none());
    tokio::time::advance(Duration::from_secs(1)).await;
    // Without an announce or an answer the offer is still held.
    assert_eq!(signal.offer_counts(), (0, 1));
    assert!(signal.offers(hash, &tracker, &cert, 0).unwrap().is_empty());
    assert_eq!(signal.offer_counts(), (1, 0));
    assert!(signal.budget.reserve(Class::Offer, cap).is_some());
    assert!(signal.take(hash, &tracker, offer.id).is_none());
    assert_eq!(signal.offer_counts(), (1, 0));

    // An answer arriving first expires the offer and is refused.
    let offer = signal
        .offers(hash, &tracker, &cert, 1)
        .unwrap()
        .pop()
        .unwrap();
    tokio::time::advance(Duration::from_secs(120)).await;
    assert!(signal.take(hash, &tracker, offer.id).is_none());
    assert_eq!(signal.offer_counts(), (2, 0));
    assert!(signal.budget.reserve(Class::Offer, cap).is_some());
}

#[tokio::test(start_paused = true)]
async fn retired_offers_release_indexes_and_charge_long_tracker_urls() {
    let signal = Signalling {
        budget: Arc::default(),
        ..Signalling::default()
    };
    let cert = Identity::generate(1_800_000_000).unwrap();
    let cap = signal.budget.maximum(Class::Signalling);
    let tracker = Url::parse(&format!("wss://tracker.invalid/{}", "x".repeat(2048))).unwrap();
    let hash = Id20::new([1; 20]);
    for invalidate in [true, false] {
        let one = signal.offers(hash, &tracker, &cert, 1).unwrap();
        assert_eq!(one.len(), 1);
        assert!(
            signal
                .budget
                .reserve(Class::Signalling, cap - tracker.as_str().len() + 1)
                .is_none()
        );
        for id in 2..=64 {
            signal
                .offers(Id20::new([id; 20]), &tracker, &cert, 10)
                .unwrap();
        }
        if invalidate {
            signal.invalidate();
        } else {
            let mut book = signal.book.lock();
            book.expire(Instant::now() + Duration::from_secs(120));
        }
        let book = signal.book.lock();
        assert_eq!((book.users.capacity(), book.hashes.capacity()), (0, 0));
        assert!(signal.budget.reserve(Class::Signalling, cap).is_some());
    }
}

fn random<const N: usize>() -> anyhow::Result<[u8; N]> {
    let mut bytes = [0; N];
    aws_lc_rs::rand::fill(&mut bytes).map_err(|_| NoRandomness)?;
    Ok(bytes)
}

impl Signalling {
    pub(super) fn offer_counts(&self) -> (u64, u64) {
        let book = self.book.lock();
        (book.expired, book.users.len() as u64)
    }

    pub(super) fn invalidate(&self) {
        let mut book = self.book.lock();
        book.hashes = HashMap::new();
        book.users = HashMap::new();
        book.deadlines.clear();
    }

    pub(super) fn early_hash(&self, user: &str) -> Option<Id20> {
        self.book.lock().users.get(user).map(|p| p.hash)
    }

    #[cfg(test)]
    pub(crate) fn offers(
        &self,
        hash: Id20,
        tracker: &Url,
        cert: &Identity,
        wanted: usize,
    ) -> anyhow::Result<Vec<LocalOffer>> {
        self.offers_with(hash, std::iter::once(hash), tracker, cert, wanted, &[])
    }

    pub(super) fn offers_with(
        &self,
        hash: Id20,
        aliases: impl Iterator<Item = Id20>,
        tracker: &Url,
        cert: &Identity,
        wanted: usize,
        addresses: &[Allowed],
    ) -> anyhow::Result<Vec<LocalOffer>> {
        let mut book = self.book.lock();
        let now = Instant::now();
        book.expire(now);
        let count = aliases
            .filter_map(|h| book.hashes.get(&h)?.get(tracker))
            .map(HashMap::len)
            .sum();
        let count = wanted.min(10).saturating_sub(count);
        let mut offers = Vec::with_capacity(count);
        if count == 0 {
            return Ok(offers);
        }
        // Allow 1 KiB for the pending entry, indexes, one candidate and a
        // short URL. Any one offer can become the last owner of the URL.
        let bytes = 1024
            + tracker.as_str().len().saturating_sub(128)
            + addresses.len().saturating_sub(1) * size_of::<weaver_webrtc::sdp::Candidate>();
        let mut shared_url = None;
        let until = now + Duration::from_secs(120);
        for _ in 0..count {
            let Some(slot) = self.budget.reserve(Class::Offer, 1) else {
                break;
            };
            let Some(space) =
                self.budget
                    .reserve_with_headroom(Class::Signalling, bytes, SOCKET_SPACE)
            else {
                break;
            };
            let tracker = shared_url.get_or_insert_with(|| Arc::new(tracker.clone()));
            let id = Id20::new(random()?);
            let description = Description::local(random()?, cert.fingerprint(), None, addresses);
            let user = description.ufrag().to_owned();
            if book.users.contains_key(&user) {
                continue;
            }
            let ids = book
                .hashes
                .entry(hash)
                .or_default()
                .entry(tracker.clone())
                .or_default();
            if ids.contains_key(&id) {
                continue;
            }
            ids.insert(id, user.clone());
            book.deadlines.insert((until, user.clone()));
            book.users.insert(
                user,
                Pending {
                    until,
                    hash,
                    tracker: tracker.clone(),
                    id,
                    sent: SentOffer::new(description.clone()).with_headroom(SOCKET_SPACE),
                    certificate: cert.clone(),
                    answered: false,
                    _slot: slot,
                    _space: space,
                },
            );
            offers.push(LocalOffer { id, description });
        }
        Ok(offers)
    }

    /// Whether `id` names an offer of `hash` that still waits for its first
    /// answer from `tracker`. The offer is marked answered, so a second
    /// answer finds none.
    pub(crate) fn answered(&self, hash: Id20, tracker: &Url, id: Id20) -> bool {
        let mut book = self.book.lock();
        book.expire(Instant::now());
        let Some(user) = book
            .hashes
            .get(&hash)
            .and_then(|trackers| trackers.get(tracker)?.get(&id))
            .cloned()
        else {
            return false;
        };
        book.users
            .get_mut(&user)
            .is_some_and(|offer| !std::mem::replace(&mut offer.answered, true))
    }

    pub(crate) fn take(
        &self,
        hash: Id20,
        tracker: &Url,
        id: Id20,
    ) -> Option<(SentOffer, Identity)> {
        let mut book = self.book.lock();
        book.expire(Instant::now());
        let user = book.hashes.get(&hash)?.get(tracker)?.get(&id)?.clone();
        let item = book.remove(&user)?;
        Some((item.sent, item.certificate))
    }

    pub(crate) fn end(&self, hash: Id20, tracker: Option<&Url>) {
        let mut book = self.book.lock();
        let Some(trackers) = book.hashes.get(&hash) else {
            return;
        };
        let users: Vec<_> = match tracker {
            Some(url) => trackers
                .get(url)
                .into_iter()
                .flat_map(HashMap::values)
                .cloned()
                .collect(),
            None => trackers
                .values()
                .flat_map(HashMap::values)
                .cloned()
                .collect(),
        };
        for user in users {
            book.remove(&user);
        }
    }

    pub(crate) fn early(
        &self,
        user: &str,
        packet: &[u8],
        from: Allowed,
        reply: &mut Vec<u8>,
    ) -> bool {
        let mut book = self.book.lock();
        let Some(offer) = book.users.get_mut(user) else {
            return false;
        };
        let now = Instant::now();
        offer.until > now
            && offer
                .sent
                .early(packet, from, reply, &self.budget, now.into_std())
    }
}

/// The host gave no random bytes for an offer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("offer randomness unavailable")]
struct NoRandomness;
