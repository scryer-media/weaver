// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Answers to name lookups, held for as long as their TTL allows.
//
// One cache serves one resolver, because an answer holds only for the
// resolver and the path that gave it: the host's own DNS has one cache for
// the whole process, and each proxy hop that asks DNS servers has its own,
// built and dropped with the hop. A caller asking for a name another caller
// is already looking up waits for that lookup instead of starting its own.
use std::{
    collections::HashMap,
    future::Future,
    io,
    net::IpAddr,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

use tokio::{sync::watch, time::Instant};

use crate::{
    HopFault, TunnelError,
    egress::EgressFault,
    error::NotHandedOut,
    metrics::{self, CacheOutcome, Resolver},
    pipe::{HostLookupFailed, NoRouteVia, ResolutionFailed, ResolveTimedOut},
};

#[cfg(test)]
#[path = "resolution_tests.rs"]
mod tests;

#[path = "resolution_record.rs"]
pub mod record;

// How long a lookup's answer holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ttl {
    // The answer's own TTL, in seconds.
    Seconds(u32),
    // The resolver gives none, as the host's own DNS and a WireGuard
    // tunnel's do not.
    Unknown,
}

// What a lookup found. No addresses with a TTL is a negative answer: the
// name has no address, for that long.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lookup {
    pub addresses: Vec<IpAddr>,
    pub ttl: Ttl,
    // For a negative answer, whether it said the name does not exist
    // rather than that it has no address.
    pub nonexistent: bool,
}

// How long answers are held.
#[derive(Clone, Copy, Debug)]
pub struct Policy {
    // No answer is held longer than this.
    pub ceiling: Duration,
    // How long an answer without a TTL is held.
    pub untimed: Duration,
    // No negative answer is held longer than this.
    pub negative: Duration,
    // How many names one cache holds at once.
    pub capacity: usize,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            ceiling: Duration::from_secs(60 * 60),
            untimed: Duration::from_secs(60),
            negative: Duration::from_secs(60),
            capacity: 1024,
        }
    }
}

impl Policy {
    // How long `lookup` may be held, or `None` when it may not be: a TTL of
    // zero, or a negative answer that says for how long.
    fn hold(&self, lookup: &Lookup) -> Option<Duration> {
        let held = match (lookup.ttl, lookup.addresses.is_empty()) {
            (Ttl::Unknown, true) => return None,
            (Ttl::Unknown, false) => self.untimed,
            (Ttl::Seconds(seconds), true) => Duration::from_secs(seconds.into()).min(self.negative),
            (Ttl::Seconds(seconds), false) => Duration::from_secs(seconds.into()),
        };
        Some(held.min(self.ceiling)).filter(|held| !held.is_zero())
    }
}

// A lookup's failure goes to every caller that waited on it, and failures
// are not `Clone`, so each waiter gets a replica of the same kind, message
// and typed cause. Only a cause in a type this crate does not know is carried
// by its words.
pub trait Replicate {
    fn replicate(&self) -> Self;
}

impl Replicate for io::Error {
    fn replicate(&self) -> Self {
        let source = self.get_ref();
        if source.is_some_and(|source| source.is::<ResolutionFailed>()) {
            return io::Error::new(self.kind(), ResolutionFailed);
        }
        if let Some(source) = source.and_then(|source| source.downcast_ref::<TunnelError>()) {
            return io::Error::new(self.kind(), source.clone());
        }
        if let Some(source) = source.and_then(|source| source.downcast_ref::<ResolveTimedOut>()) {
            return io::Error::new(self.kind(), source.clone());
        }
        if let Some(source) = source.and_then(|source| source.downcast_ref::<HostLookupFailed>()) {
            return io::Error::new(self.kind(), source.clone());
        }
        if let Some(source) = source.and_then(|source| source.downcast_ref::<NoRouteVia>()) {
            return io::Error::new(self.kind(), source.clone());
        }
        if let Some(source) = source.and_then(|source| source.downcast_ref::<NotHandedOut>()) {
            return io::Error::new(self.kind(), *source);
        }
        if let Some(source) = source.and_then(|source| source.downcast_ref::<EgressFault>()) {
            return io::Error::new(self.kind(), *source);
        }
        if let Some(source) = source.and_then(|source| source.downcast_ref::<HopFault>()) {
            return io::Error::new(self.kind(), source.replicate());
        }
        if let Some(code) = self.raw_os_error() {
            return io::Error::from_raw_os_error(code);
        }
        io::Error::new(self.kind(), self.to_string())
    }
}

// What a lookup says of itself, beside its answer or failure: how its
// answer was judged, which server gave it, and why it failed. A caller that
// joins the lookup or finds its answer held records the same, never a guess
// from the error.
#[derive(Clone, Debug, Default)]
pub(crate) struct Account {
    pub(crate) judged: Option<record::TrustOutcome>,
    pub(crate) failure: Option<record::LookupError>,
    pub(crate) from: Option<record::Answerer>,
}

impl Account {
    // Notes this account in the test recording the caller runs in, if any.
    fn note(&self, name: &str) {
        if let Some(failure) = &self.failure {
            record::failed(name, failure.failure, || failure.detail.clone());
        }
        if let Some(judged) = self.judged {
            record::answered(name, self.from, judged);
        }
    }
}

// An answer as the cache holds it.
#[derive(Clone)]
struct Answer {
    addresses: Arc<[IpAddr]>,
    nonexistent: bool,
    judged: Option<record::TrustOutcome>,
    from: Option<record::Answerer>,
}

impl Answer {
    fn of(lookup: &Lookup, account: &Account) -> Self {
        Self {
            addresses: lookup.addresses.as_slice().into(),
            nonexistent: lookup.nonexistent,
            judged: account.judged,
            from: account.from,
        }
    }
    // The addresses, after noting the answer in the test recording the
    // caller runs in, if any. `held` says it was held from before.
    fn noted(&self, name: &str, held: bool) -> Vec<IpAddr> {
        record::cached(name, held);
        if let Some(judged) = self.judged {
            record::answered(name, self.from, judged);
        }
        if self.addresses.is_empty() {
            let (failure, said) = if self.nonexistent {
                (record::LookupFailure::NoSuchName, "NXDOMAIN")
            } else {
                (record::LookupFailure::NoAddress, "NODATA")
            };
            record::failed(name, failure, || said.to_owned());
        }
        self.addresses.to_vec()
    }
}

// What a lookup came to, once it lands.
type Landed<E> = Option<Result<Answer, (Arc<E>, Account)>>;

enum Slot<E> {
    Held {
        answer: Answer,
        until: Instant,
    },
    Asking {
        flight: u64,
        landed: watch::Receiver<Landed<E>>,
        waiting: usize,
    },
}

struct Slots<E> {
    names: HashMap<String, Slot<E>>,
    flights: u64,
}

impl<E> Slots<E> {
    // Keeps at most `capacity` names: answers past their time go first,
    // then the ones closest to running out. A lookup in flight stays.
    fn trim(&mut self, now: Instant, capacity: usize) {
        if self.names.len() <= capacity {
            return;
        }
        self.names
            .retain(|_, slot| !matches!(slot, Slot::Held { until, .. } if *until <= now));
        while self.names.len() > capacity {
            let soonest = self
                .names
                .iter()
                .filter_map(|(name, slot)| match slot {
                    Slot::Held { until, .. } => Some((*until, name)),
                    Slot::Asking { .. } => None,
                })
                .min()
                .map(|(_, name)| name.clone());
            let Some(soonest) = soonest else {
                break;
            };
            self.names.remove(&soonest);
        }
    }
}

pub struct ResolutionCache<E> {
    policy: Policy,
    slots: Mutex<Slots<E>>,
}

impl<E: Replicate> Default for ResolutionCache<E> {
    fn default() -> Self {
        Self::new(Policy::default())
    }
}

enum Turn<E> {
    Wait(watch::Receiver<Landed<E>>),
    Ask(u64, watch::Sender<Landed<E>>),
}

impl<E: Replicate> ResolutionCache<E> {
    pub fn new(policy: Policy) -> Self {
        Self {
            policy,
            slots: Mutex::new(Slots {
                names: HashMap::new(),
                flights: 0,
            }),
        }
    }

    // The addresses `name` resolves to: the answer held for it while that
    // lasts, else what `lookup` finds, held then for as long as its TTL
    // allows. `resolver` labels how the cache answered. A negative answer
    // comes back as no addresses.
    pub async fn resolve<F, Fut>(
        &self,
        resolver: Resolver,
        name: &str,
        lookup: F,
    ) -> Result<Vec<IpAddr>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Lookup, E>>,
    {
        self.resolve_accounted(resolver, name, || async {
            (lookup().await, Account::default())
        })
        .await
    }

    // `resolve` for a lookup that gives its account, which callers that
    // join it or find its answer held record as their own.
    pub(crate) async fn resolve_accounted<F, Fut>(
        &self,
        resolver: Resolver,
        name: &str,
        lookup: F,
    ) -> Result<Vec<IpAddr>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = (Result<Lookup, E>, Account)>,
    {
        if let Ok(ip) = name.parse() {
            return Ok(vec![ip]);
        }
        let key = key(name);
        let mut lookup = Some(lookup);
        loop {
            let turn = {
                let mut slots = self.slots.lock().expect("resolution cache");
                let slots = &mut *slots;
                match slots.names.get_mut(&key) {
                    Some(Slot::Held { answer, until }) if *until > Instant::now() => {
                        metrics::record_cache(resolver, CacheOutcome::Hit);
                        return Ok(answer.noted(name, true));
                    }
                    Some(Slot::Asking {
                        landed, waiting, ..
                    }) => {
                        *waiting += 1;
                        Turn::Wait(landed.clone())
                    }
                    _ => {
                        slots.flights += 1;
                        let flight = slots.flights;
                        let (sender, landed) = watch::channel(None);
                        slots.names.insert(
                            key.clone(),
                            Slot::Asking {
                                flight,
                                landed,
                                waiting: 0,
                            },
                        );
                        Turn::Ask(flight, sender)
                    }
                }
            };
            match turn {
                Turn::Wait(mut landed) => {
                    // A lookup dropped before it landed answers nobody: ask
                    // again, and the first to do so asks for everyone.
                    let Ok(answer) = landed.wait_for(Option::is_some).await else {
                        continue;
                    };
                    metrics::record_cache(resolver, CacheOutcome::Joined);
                    return match answer.as_ref().expect("a landed lookup") {
                        Ok(answer) => Ok(answer.noted(name, false)),
                        Err((error, account)) => {
                            record::cached(name, false);
                            account.note(name);
                            Err(error.replicate())
                        }
                    };
                }
                Turn::Ask(flight, sender) => {
                    metrics::record_cache(resolver, CacheOutcome::Miss);
                    let flight = Flight {
                        cache: self,
                        key: &key,
                        flight,
                        sender,
                        landed: false,
                    };
                    let lookup = lookup.take().expect("a caller asks at most once");
                    record::cached(name, false);
                    let (found, account) = lookup().await;
                    return flight.land(name, found, account);
                }
            }
        }
    }

    // `resolve` for a thread that may block. It does not wait on a lookup
    // another caller is making for the name; it asks for itself.
    pub fn resolve_blocking(
        &self,
        resolver: Resolver,
        name: &str,
        lookup: impl FnOnce() -> Result<Lookup, E>,
    ) -> Result<Vec<IpAddr>, E> {
        if let Ok(ip) = name.parse() {
            return Ok(vec![ip]);
        }
        let key = key(name);
        {
            let slots = self.slots.lock().expect("resolution cache");
            if let Some(Slot::Held { answer, until }) = slots.names.get(&key)
                && *until > Instant::now()
            {
                metrics::record_cache(resolver, CacheOutcome::Hit);
                return Ok(answer.addresses.to_vec());
            }
        }
        metrics::record_cache(resolver, CacheOutcome::Miss);
        let lookup = lookup()?;
        if let Some(held) = self.policy.hold(&lookup) {
            let now = Instant::now();
            let mut slots = self.slots.lock().expect("resolution cache");
            // A lookup in flight lands its own answer.
            if !matches!(slots.names.get(&key), Some(Slot::Asking { .. })) {
                slots.names.insert(
                    key,
                    Slot::Held {
                        answer: Answer::of(&lookup, &Account::default()),
                        until: now + held,
                    },
                );
                slots.trim(now, self.policy.capacity);
            }
        }
        Ok(lookup.addresses)
    }

    // Drops the answer held for `name`, so the next caller asks afresh: for
    // when none of the addresses it gave could be reached.
    pub fn forget(&self, name: &str) {
        let key = key(name);
        let mut slots = self.slots.lock().expect("resolution cache");
        if matches!(slots.names.get(&key), Some(Slot::Held { .. })) {
            slots.names.remove(&key);
        }
    }

    // How many callers wait on the lookup in flight for `name`, or `None`
    // when none is.
    #[cfg(test)]
    pub(crate) fn waiting(&self, name: &str) -> Option<usize> {
        match self
            .slots
            .lock()
            .expect("resolution cache")
            .names
            .get(&key(name))
        {
            Some(Slot::Asking { waiting, .. }) => Some(*waiting),
            _ => None,
        }
    }

    // Whether an answer is held for `name`, current or not.
    #[cfg(test)]
    fn held(&self, name: &str) -> bool {
        matches!(
            self.slots
                .lock()
                .expect("resolution cache")
                .names
                .get(&key(name)),
            Some(Slot::Held { .. })
        )
    }
}

// A name with a trailing dot is absolute; one without may be completed from
// the host's search domains, so the two can resolve differently and are held
// apart.
fn key(name: &str) -> String {
    name.to_ascii_lowercase()
}

// A lookup the cache is waiting on. Dropped before it lands, as when the
// dial that asked gives up, it lets the next caller ask instead.
struct Flight<'a, E> {
    cache: &'a ResolutionCache<E>,
    key: &'a str,
    flight: u64,
    sender: watch::Sender<Landed<E>>,
    landed: bool,
}

impl<E: Replicate> Flight<'_, E> {
    fn land(
        mut self,
        name: &str,
        found: Result<Lookup, E>,
        account: Account,
    ) -> Result<Vec<IpAddr>, E> {
        let now = Instant::now();
        let mut slots = self.cache.slots.lock().expect("resolution cache");
        let (shared, result) = match found {
            Ok(lookup) => {
                let answer = Answer::of(&lookup, &account);
                answer.noted(name, false);
                match self.cache.policy.hold(&lookup) {
                    Some(held) => {
                        slots.names.insert(
                            self.key.to_owned(),
                            Slot::Held {
                                answer: answer.clone(),
                                until: now + held,
                            },
                        );
                        slots.trim(now, self.cache.policy.capacity);
                    }
                    None => {
                        slots.names.remove(self.key);
                    }
                }
                (Ok(answer), Ok(lookup.addresses))
            }
            Err(error) => {
                slots.names.remove(self.key);
                account.note(name);
                (Err((Arc::new(error.replicate()), account)), Err(error))
            }
        };
        self.sender.send_replace(Some(shared));
        self.landed = true;
        result
    }
}

impl<E> Drop for Flight<'_, E> {
    fn drop(&mut self) {
        if self.landed {
            return;
        }
        let Ok(mut slots) = self.cache.slots.lock() else {
            return;
        };
        if matches!(
            slots.names.get(self.key),
            Some(Slot::Asking { flight, .. }) if *flight == self.flight
        ) {
            slots.names.remove(self.key);
        }
    }
}

// The host's own DNS. Every dial that resolves with it shares this cache.
static HOST: LazyLock<ResolutionCache<io::Error>> = LazyLock::new(ResolutionCache::default);

#[cfg(test)]
tokio::task_local! {
    // A host cache a test holds as its own for the task it runs: what it
    // reads back is what its own lookups left, whatever other tests ask or
    // forget meanwhile.
    static OWN_HOST: Arc<ResolutionCache<io::Error>>;
}

// The host cache a lookup from here uses: the shared one, or in a test the
// one its task holds as its own.
enum HostCache {
    Shared,
    #[cfg(test)]
    Own(Arc<ResolutionCache<io::Error>>),
}

impl std::ops::Deref for HostCache {
    type Target = ResolutionCache<io::Error>;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Shared => &HOST,
            #[cfg(test)]
            Self::Own(own) => own,
        }
    }
}

fn host_cache() -> HostCache {
    #[cfg(test)]
    if let Ok(own) = OWN_HOST.try_with(Arc::clone) {
        return HostCache::Own(own);
    }
    HostCache::Shared
}

// Runs `test` with a host cache of its own, empty at its start.
#[cfg(test)]
pub(crate) async fn with_own_host_cache<F: Future>(test: F) -> F::Output {
    OWN_HOST
        .scope(Arc::new(ResolutionCache::default()), test)
        .await
}

// The addresses the host's own DNS gives for `host`, in the order it gives
// them, without repeats.
#[expect(
    clippy::disallowed_methods,
    reason = "the host resolver every Host-resolved leg shares"
)]
// The one place a name reaches the host resolver: a leg whose naming is Host.
#[cfg_attr(dylint_lib = "host_name_lookup", allow(host_name_lookup))]
pub(crate) async fn host_lookup(host: &str) -> io::Result<Vec<IpAddr>> {
    asking_host(host);
    noted_by_host(
        host,
        host_cache()
            .resolve(Resolver::Host, host, || async {
                let found = tokio::net::lookup_host((host, 0)).await;
                metrics::record_resolution(Resolver::Host, found.is_ok());
                Ok(untimed(
                    found.map_err(HostLookupFailed::of)?.map(|peer| peer.ip()),
                ))
            })
            .await,
    )
}

// `host_lookup` for a thread that may block.
#[expect(
    clippy::disallowed_methods,
    reason = "the host resolver every Host-resolved leg shares"
)]
// The one place a name reaches the host resolver: a leg whose naming is Host.
#[cfg_attr(dylint_lib = "host_name_lookup", allow(host_name_lookup))]
pub(crate) fn host_lookup_blocking(host: &str) -> io::Result<Vec<IpAddr>> {
    asking_host(host);
    noted_by_host(
        host,
        host_cache().resolve_blocking(Resolver::Host, host, || {
            let found = std::net::ToSocketAddrs::to_socket_addrs(&(host, 0));
            metrics::record_resolution(Resolver::Host, found.is_ok());
            Ok(untimed(
                found.map_err(HostLookupFailed::of)?.map(|peer| peer.ip()),
            ))
        }),
    )
}

// Notes in the test recording, if any, that the host's own DNS is asked for
// `host`. An address is asked of no one.
fn asking_host(host: &str) {
    if host.parse::<IpAddr>().is_err() {
        record::asking(host, record::Asker::host);
        #[cfg(any(test, feature = "test-support"))]
        host_asked::note(host);
    }
}

// Every name the host's own DNS was asked for, answered or held, and how
// often, whichever thread or task asked. A test that hands its sessions
// names of its own reads them here, whatever other tests ask at the same
// time.
#[cfg(any(test, feature = "test-support"))]
pub mod host_asked {
    use std::{
        collections::HashMap,
        sync::{LazyLock, Mutex},
    };

    static ASKED: LazyLock<Mutex<HashMap<String, u64>>> = LazyLock::new(Mutex::default);

    pub(super) fn note(host: &str) {
        let mut asked = ASKED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *asked.entry(host.to_owned()).or_default() += 1;
    }

    // How often the host's own DNS was asked for a name `named` takes.
    pub fn count(named: impl Fn(&str) -> bool) -> u64 {
        ASKED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(host, _)| named(host))
            .map(|(_, asked)| asked)
            .sum()
    }
}

// Notes what the host's own DNS answered for `host`.
fn noted_by_host(host: &str, found: io::Result<Vec<IpAddr>>) -> io::Result<Vec<IpAddr>> {
    found
        .inspect(|addresses| record::found(host, addresses))
        .inspect_err(|error| record::failed_saying(host, error))
}

// Drops what the host's own DNS gave for `host`.
pub fn forget_host(host: &str) {
    host_cache().forget(host);
}

fn untimed(found: impl Iterator<Item = IpAddr>) -> Lookup {
    let mut addresses = Vec::new();
    for ip in found {
        if !addresses.contains(&ip) {
            addresses.push(ip);
        }
    }
    Lookup {
        addresses,
        ttl: Ttl::Unknown,
        nonexistent: false,
    }
}
