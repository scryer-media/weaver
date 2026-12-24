// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Finding the SMB servers on the local network, when the operator asks. One
// search runs at a time and for a few seconds; between searches nothing is
// open and nothing runs. What it found is kept in memory for a while.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use smb_share::discovery::{Discovery, DiscoveryOptions, Found, Membership, ServerId, Via};
use tokio::sync::watch;
use weaver_server_speedtest::speed_test::runner::{Deadline, RunClock};

use crate::proxies::{NetworkRuntime, ProxyRuntime};

mod metadata;
mod sockets;
pub use metadata::RoutedMetadata;
// The library's names an implementer of `SearchHost` meets.
pub use smb_share::discovery::{
    DiscoverySocket, FetchRefused, MetadataFetch, MetadataRequest, SocketKind, SocketRefused,
};
pub use sockets::{RouteSockets, SearchHost};

// How long a search listens for answers.
pub const SEARCH_LISTENS: Duration = Duration::from_secs(4);
// When a search asks once more, for answers that were lost.
pub const SEARCH_ASKS_AGAIN: Duration = Duration::from_secs(1);
// How long what a search found is kept.
pub const SEARCH_KEEPS: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SearchState {
    // No search was made, or what it found is no longer kept.
    #[default]
    Idle,
    Running,
    Done,
}

// What a finished search came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchOutcome {
    Ok,
    // No leg of the search's route is up.
    RouteDown,
    // The route leaves through a proxy, which carries no question to a
    // network's own servers.
    RouteCannotDiscover,
    // The host opened no socket for the search, or let none send.
    SocketRefused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoundBy {
    Mdns,
    WsDiscovery,
}

// A server that answered. Nothing it says of itself is proven.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundServer {
    // Names the server within its search.
    pub id: u32,
    pub addresses: Vec<IpAddr>,
    pub port: u16,
    pub name: Option<String>,
    pub workgroup: Option<String>,
    pub domain: Option<String>,
    pub via: Vec<FoundBy>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServerSearch {
    pub state: SearchState,
    // None until the search is done.
    pub outcome: Option<SearchOutcome>,
    // In the order they first answered.
    pub servers: Vec<FoundServer>,
    // Answers of servers past the most a search holds.
    pub dropped: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchRefused {
    // The system gave no random bytes to make the search's ids from.
    NoRandomness,
}

impl std::fmt::Display for SearchRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoRandomness => f.write_str("the system gave no random bytes"),
        }
    }
}

impl std::error::Error for SearchRefused {}

// The search as it stands, and which one it is.
#[derive(Default)]
struct Held {
    run: u64,
    search: ServerSearch,
    // When what the search found is dropped; none until it is done.
    expires: Option<Deadline>,
}

struct Inner {
    network: Arc<NetworkRuntime>,
    host: Arc<dyn SearchHost>,
    metadata: Arc<dyn MetadataFetch>,
    clock: RunClock,
    held: watch::Sender<Held>,
    // The latest search's task, which outlives the search until what it
    // found is dropped.
    task: Mutex<Option<tokio::task::AbortHandle>>,
}

#[derive(Clone)]
pub struct ServerSearches(Arc<Inner>);

impl ServerSearches {
    pub fn new(runtime: Arc<ProxyRuntime>) -> Self {
        let network = Arc::clone(&runtime.network);
        Self::over(
            Arc::clone(&network),
            Arc::new(RouteSockets::new(network)),
            Arc::new(RoutedMetadata::new(runtime)),
            RunClock::default(),
        )
    }

    pub fn over(
        network: Arc<NetworkRuntime>,
        host: Arc<dyn SearchHost>,
        metadata: Arc<dyn MetadataFetch>,
        clock: RunClock,
    ) -> Self {
        Self(Arc::new(Inner {
            network,
            host,
            metadata,
            clock,
            held: watch::Sender::new(Held::default()),
            task: Mutex::new(None),
        }))
    }

    // Starts a search and answers with it at once. While one runs, it is
    // that one.
    pub fn start(&self) -> Result<ServerSearch, SearchRefused> {
        let inner = &self.0;
        let mut task = inner.task.lock().expect("server search task");
        if inner.held.borrow().search.state == SearchState::Running {
            return Ok(self.current());
        }
        let mut seed = [0; 16];
        getrandom::fill(&mut seed).map_err(|_| SearchRefused::NoRandomness)?;
        if let Some(last) = task.take() {
            last.abort();
        }
        let started = ServerSearch {
            state: SearchState::Running,
            ..ServerSearch::default()
        };
        let mut run = 0;
        inner.held.send_modify(|held| {
            run = held.run + 1;
            *held = Held {
                run,
                search: started.clone(),
                expires: None,
            };
        });
        let running = Running {
            inner: Arc::clone(inner),
            run,
        };
        let times = Times {
            again: inner.clock.deadline(SEARCH_ASKS_AGAIN),
            end: inner.clock.deadline(SEARCH_LISTENS),
        };
        *task = Some(tokio::spawn(running.drive(seed, times)).abort_handle());
        Ok(started)
    }

    // The running search, or the last one while what it found is kept.
    pub fn current(&self) -> ServerSearch {
        let held = self.0.held.borrow();
        if held.expires.as_ref().is_some_and(Deadline::expired) {
            return ServerSearch::default();
        }
        held.search.clone()
    }

    // Waits until the search, as it is held, is as `wanted` says.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn until(&self, mut wanted: impl FnMut(&ServerSearch) -> bool) -> ServerSearch {
        let mut held = self.0.held.subscribe();
        let held = held
            .wait_for(|held| wanted(&held.search))
            .await
            .expect("the searches are held");
        held.search.clone()
    }
}

struct Times {
    again: Deadline,
    end: Deadline,
}

// One search under way. A search that is cut short, by a fault or by the
// runtime ending, leaves nothing behind it as running.
struct Running {
    inner: Arc<Inner>,
    run: u64,
}

impl Running {
    async fn drive(self, seed: [u8; 16], times: Times) {
        let (outcome, dropped) = match sockets::open(&self.inner.network, &*self.inner.host) {
            Err(outcome) => (outcome, 0),
            Ok(opened) => self.listen(opened, seed, times).await,
        };
        let expires = self.inner.clock.deadline(SEARCH_KEEPS);
        self.change(|held| {
            held.search.state = SearchState::Done;
            held.search.outcome = Some(outcome);
            held.search.dropped = dropped;
            held.expires = Some(expires.clone());
        });
        expires.wait().await;
        self.change(|held| {
            held.search = ServerSearch::default();
            held.expires = None;
        });
    }

    // Asks and gathers the answers. The sockets are closed when it returns.
    async fn listen(
        &self,
        opened: sockets::Opened,
        seed: [u8; 16],
        times: Times,
    ) -> (SearchOutcome, u32) {
        let sockets::Opened { sockets, sent } = opened;
        let sockets: Vec<(SocketKind, Box<dyn DiscoverySocket>)> = sockets;
        let mut discovery = Discovery::run(
            sockets,
            DiscoveryOptions {
                metadata: Some(Arc::clone(&self.inner.metadata)),
                ..DiscoveryOptions::new(seed)
            },
        );
        let mut ids = Ids::default();
        let mut asked_again = false;
        loop {
            tokio::select! {
                biased;
                () = times.end.wait() => break,
                () = times.again.wait(), if !asked_again => {
                    asked_again = true;
                    discovery.resend();
                }
                found = discovery.next() => match found {
                    Some(found) => self.learn(&mut ids, found),
                    None => break,
                },
            }
        }
        let outcome = match sent.sending() {
            sockets::Sending::Sent => SearchOutcome::Ok,
            sockets::Sending::Refused => SearchOutcome::SocketRefused,
            sockets::Sending::RouteLost => SearchOutcome::RouteDown,
        };
        (outcome, discovery.notes().servers_dropped)
    }

    fn learn(&self, ids: &mut Ids, found: Found) {
        let id = ids.of(found.id);
        let absorbed: Vec<u32> = found
            .absorbed
            .iter()
            .filter_map(|other| ids.known.remove(other))
            .filter(|other| *other != id)
            .collect();
        let server = server(id, found);
        self.change(|held| {
            let servers = &mut held.search.servers;
            if !absorbed.is_empty() {
                servers.retain(|held| !absorbed.contains(&held.id));
            }
            // Ids are given in order, so the list is sorted by them.
            match servers.binary_search_by_key(&id, |held| held.id) {
                Ok(at) => servers[at] = server,
                Err(at) => servers.insert(at, server),
            }
        });
    }

    // Changes what is held, unless a later search took its place.
    fn change(&self, change: impl FnOnce(&mut Held)) {
        self.inner.held.send_if_modified(|held| {
            let ours = held.run == self.run;
            if ours {
                change(held);
            }
            ours
        });
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.change(|held| {
            if held.search.state == SearchState::Running {
                held.search = ServerSearch::default();
            }
        });
    }
}

// The number each server of a search is known by.
#[derive(Default)]
struct Ids {
    known: BTreeMap<ServerId, u32>,
    given: u32,
}

impl Ids {
    fn of(&mut self, id: ServerId) -> u32 {
        *self.known.entry(id).or_insert_with(|| {
            self.given += 1;
            self.given
        })
    }
}

fn server(id: u32, found: Found) -> FoundServer {
    let (workgroup, domain) = match found.workgroup {
        Some(Membership::Workgroup(name)) => (Some(name.as_str().to_owned()), None),
        Some(Membership::Domain(name)) => (None, Some(name.as_str().to_owned())),
        None => (None, None),
    };
    FoundServer {
        id,
        // A link-local IPv6 address reaches nothing without its interface,
        // which a share's host does not say.
        addresses: found
            .addresses
            .into_iter()
            .filter(|address| match address {
                IpAddr::V4(_) => true,
                IpAddr::V6(address) => !address.is_unicast_link_local(),
            })
            .collect(),
        port: found.port,
        name: found.name.map(|name| name.as_str().to_owned()),
        workgroup,
        domain,
        via: match found.via {
            Via::Mdns => vec![FoundBy::Mdns],
            Via::WsDiscovery => vec![FoundBy::WsDiscovery],
            Via::Both => vec![FoundBy::Mdns, FoundBy::WsDiscovery],
        },
    }
}
