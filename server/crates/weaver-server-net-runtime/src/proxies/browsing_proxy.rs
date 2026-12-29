// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The browser proxy's listener: open while browsing is on and has a route,
//! on the port and interfaces the operator chose, and opened again when
//! either changes. Each site is reached on browsing's own route alone.

use super::network_runtime::{BrowsingBindFault, BrowsingListener};
use super::{Consumer, NetworkRuntime, OpenFault};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use weaver_server_db::persistence::i2p::{
    BrowsingBind, BrowsingLogin, BrowsingSettings, I2pResult,
};
pub use weaver_tunnel::TunnelStream;
use weaver_tunnel::i2p::is_i2p_name;
pub use weaver_tunnel::i2p::proxy::{Admission, CHECK_HOST, Gate, HeaderValue};
use weaver_tunnel::i2p::proxy::{Proxy, STREAMS};
pub use weaver_tunnel::i2p::proxy::{Reach, Refusal, SiteBody, Sites, Slots, Unopened};
use weaver_tunnel::pipe::{Purpose, Target};

/// The longest a site's stream is waited for: its lookup, then its open.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a port that could not be listened on, or settings that could not
/// be read, are left before the next try.
const RETRY_DELAY: Duration = Duration::from_secs(30);

/// Who may use the proxy, for each listener that opens.
pub trait BrowsingGate: Send + Sync + 'static {
    /// The gate of a listener whose login is `login`.
    fn with_login(&self, login: Option<BrowsingLogin>) -> Arc<dyn Gate>;
}

/// The longest name of a host there is.
const MAX_HOST: usize = 253;

/// `host` as the one way a site's host is written, in lower case with no
/// trailing dot, or none where it is no name under `.i2p`.
pub fn site_host(host: &str) -> Option<String> {
    if !is_i2p_name(host) {
        return None;
    }
    let host = host.trim_suffix('.').to_ascii_lowercase();
    let label = |label: &str| {
        !label.is_empty()
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    };
    (host.len() <= MAX_HOST && host.contains('.') && host.split('.').all(label)).then_some(host)
}

struct I2pSites(Arc<NetworkRuntime>);

#[async_trait::async_trait]
impl Sites for I2pSites {
    async fn open(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, Unopened> {
        let target = Target {
            host: host.to_owned(),
            port,
            purpose: Purpose::Outbound,
            addresses: Vec::new(),
        };
        let connections = u16::try_from(STREAMS).unwrap_or(u16::MAX);
        self.0
            .open_stream(Consumer::I2pBrowsing, connections, CONNECT_TIMEOUT, &target)
            .await
            .map(|stream| Box::new(stream) as Box<dyn TunnelStream>)
            .map_err(|fault| match fault {
                OpenFault::Route => Unopened::NoRoute,
                OpenFault::Dial(error) => Unopened::Dial(error),
            })
    }
}

struct Running {
    settings: BrowsingSettings,
    shutdown: Arc<Notify>,
    task: JoinHandle<()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Running {
    // End the listener and its connections, so that its port is free.
    async fn stop(mut self) {
        self.shutdown.notify_one();
        (&mut self.task).await.ok();
    }
}

// Ends when the listener that runs does, if one does.
async fn ended(running: &mut Option<Running>) {
    match running {
        Some(running) => {
            (&mut running.task).await.ok();
        }
        None => std::future::pending().await,
    }
}

impl NetworkRuntime {
    /// The way to sites the browser proxy takes, and all that browse them
    /// besides it: one route, and room for so many at once between them. The
    /// streams that wait for a request are theirs together as well, while the
    /// proxy listens.
    pub fn i2p_browsing_reach(self: &Arc<Self>) -> Reach {
        Reach::new(
            Arc::new(I2pSites(Arc::clone(self))),
            self.i2p_browsing().slots(),
        )
    }

    // The settings to listen on, when browsing can be served.
    async fn browsing_wanted(&self) -> I2pResult<Option<BrowsingSettings>> {
        let settings = self.i2p_browsing_settings().await?;
        Ok((settings.enabled && self.i2p_browsing_routed().is_ok()).then_some(settings))
    }

    async fn listen_for_browsers(
        self: &Arc<Self>,
        gate: &dyn BrowsingGate,
        settings: BrowsingSettings,
    ) -> Result<Running, BrowsingBindFault> {
        let address = match settings.bind {
            BrowsingBind::Loopback => Ipv4Addr::LOCALHOST,
            BrowsingBind::AllInterfaces => Ipv4Addr::UNSPECIFIED,
        };
        let address = SocketAddr::from((address, settings.port.get()));
        let listener = TcpListener::bind(address).await.map_err(|error| {
            let fault = BrowsingBindFault::of(&error);
            tracing::warn!(%address, ?fault, "the I2P browsing proxy could not listen");
            fault
        })?;
        tracing::info!(%address, "the I2P browsing proxy is listening");
        let proxy = Proxy::new(
            gate.with_login(settings.login.clone()),
            self.i2p_browsing_reach(),
        );
        let shutdown = Arc::new(Notify::new());
        let task = tokio::spawn(proxy.serve(listener, Arc::clone(&shutdown)));
        Ok(Running {
            settings,
            shutdown,
            task,
        })
    }

    /// Keep the browser proxy listening as its settings and the routes have
    /// it. Runs until it is dropped, which ends every connection. A changed
    /// login opens the listener again too, so no connection outlives the
    /// login it was made with.
    pub async fn serve_i2p_browsing(self: Arc<Self>, gate: Arc<dyn BrowsingGate>) {
        let state = Arc::clone(self.i2p_browsing());
        let mut saves = state.settings_saves();
        let mut reloads = self.reloads();
        let mut running: Option<Running> = None;
        loop {
            saves.borrow_and_update();
            reloads.borrow_and_update();
            let mut retry = false;
            match self.browsing_wanted().await {
                Ok(wanted)
                    if wanted.as_ref() == running.as_ref().map(|running| &running.settings) => {}
                Ok(wanted) => {
                    if let Some(running) = running.take() {
                        running.stop().await;
                    }
                    let listener = match wanted {
                        None => BrowsingListener::Off,
                        Some(settings) => {
                            match self.listen_for_browsers(gate.as_ref(), settings).await {
                                Ok(listening) => {
                                    running = Some(listening);
                                    BrowsingListener::Listening
                                }
                                Err(fault) => {
                                    retry = true;
                                    BrowsingListener::Failed(fault)
                                }
                            }
                        }
                    };
                    state.note_listener(listener);
                }
                // What runs goes on.
                Err(fault) => {
                    tracing::warn!(?fault, "the I2P browsing settings could not be read");
                    retry = true;
                }
            }
            loop {
                tokio::select! {
                    changed = saves.changed() => match changed {
                        Ok(()) => break,
                        Err(_) => return,
                    },
                    changed = reloads.changed() => match changed {
                        Ok(()) => break,
                        Err(_) => return,
                    },
                    () = tokio::time::sleep(RETRY_DELAY), if retry => break,
                    () = ended(&mut running) => {
                        running = None;
                        state.note_listener(BrowsingListener::Failed(BrowsingBindFault::Other));
                        retry = true;
                    }
                }
            }
        }
    }
}
