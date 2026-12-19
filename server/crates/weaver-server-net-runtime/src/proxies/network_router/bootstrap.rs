// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! HTTPS proves the identity of the source. The router independently
//! verifies each SU3 file against the operator's accepted signer list.
use super::*;
use crate::proxies::{AttemptError, FetchFailureKind, FetchOptions, FetchPath, fetch_on};
use bytes::Bytes;
use std::{collections::HashMap, io::Read, path::PathBuf, time::Duration};
use weaver_i2p_router::{Bootstrap, BootstrapError as Error, SourceId};
use weaver_server_db::persistence::i2p::{Source, SourceKind, SqlRouterStore};
use weaver_tunnel::{
    TunnelError, TunnelProvider,
    pipe::{DialError, Names, NamesSlot, Resolution},
    resolution::record::{Explained, LookupFailure},
};

enum Location {
    Https(reqwest::Url),
    File(PathBuf),
    Upload(String),
}

fn location(source: Source) -> Result<Location, Error> {
    source.validate().map_err(|_| Error::UnknownSource)?;
    let value = source.location;
    match source.kind {
        SourceKind::File => Ok(Location::File(PathBuf::from(value))),
        SourceKind::Upload => Ok(Location::Upload(value)),
        SourceKind::Https => {
            let mut url = reqwest::Url::parse(&value).map_err(|_| Error::UnknownSource)?;
            let host = url
                .host_str()
                .ok_or(Error::UnknownSource)?
                .trim_matches(['[', ']']);
            if host.trim_end_matches('.').ends_with(".i2p")
                || host.parse::<IpAddr>().is_ok_and(|ip| !public(ip))
            {
                return Err(Error::UnknownSource);
            }
            if url.path().ends_with('/') {
                url = url.join("i2pseeds.su3").map_err(|_| Error::UnknownSource)?;
            }
            url.set_query(Some("netid=2"));
            Ok(Location::Https(url))
        }
    }
}

struct Sources {
    sockets: Arc<Sockets>,
    store: Option<Arc<SqlRouterStore>>,
    names: Arc<NamesSlot>,
    order: Vec<SourceId>,
    groups: HashMap<SourceId, SourceId>,
    accepted: HashMap<SourceId, Location>,
}

impl Sockets {
    #[cfg(test)]
    pub fn bootstrap(
        self: &Arc<Self>,
        names: Arc<NamesSlot>,
        sources: Vec<Source>,
    ) -> Result<Arc<dyn Bootstrap>, Error> {
        self.bootstrap_from(names, sources, None)
    }

    pub fn bootstrap_from(
        self: &Arc<Self>,
        names: Arc<NamesSlot>,
        sources: Vec<Source>,
        store: Option<Arc<SqlRouterStore>>,
    ) -> Result<Arc<dyn Bootstrap>, Error> {
        if sources.len() > 32 {
            return Err(Error::UnknownSource);
        }
        let mut order = Vec::new();
        let mut accepted = HashMap::new();
        // Sources that declare one operator share a group, and so do
        // sources on one host: another path or port does not add trust.
        // A source that declares no operator is its own unless it shares
        // a host. The keys are an operator label or a host.
        let mut owners: HashMap<(bool, String), SourceId> = HashMap::new();
        let mut groups = HashMap::new();
        for source in sources {
            let id = source.id;
            let operator = source.operator.clone();
            let location = location(source)?;
            let mut keys = Vec::with_capacity(2);
            if let Some(operator) = operator {
                keys.push((true, operator));
            }
            if let Location::Https(url) = &location {
                // URL parsing normalized case and international names. A
                // trailing DNS root dot and a different port do not add trust.
                let host = url
                    .host_str()
                    .ok_or(Error::UnknownSource)?
                    .trim_end_matches('.')
                    .trim_matches(['[', ']']);
                let key = host
                    .parse::<IpAddr>()
                    .map(|ip| ip.to_canonical().to_string())
                    .unwrap_or_else(|_| host.to_owned());
                keys.push((false, key));
            }
            if accepted.insert(id, location).is_some() {
                return Err(Error::UnknownSource);
            }
            order.push(id);
            // A source whose label and host belong to two groups joins
            // them. At most 32 sources, so a merge walks both maps.
            let found: Vec<SourceId> = keys.iter().filter_map(|k| owners.get(k).copied()).collect();
            let group = found.first().copied().unwrap_or(id);
            for &other in found.iter().filter(|&&g| g != group) {
                for g in groups.values_mut().chain(owners.values_mut()) {
                    if *g == other {
                        *g = group;
                    }
                }
            }
            for key in keys {
                owners.insert(key, group);
            }
            groups.insert(id, group);
        }
        Ok(Arc::new(Sources {
            sockets: self.clone(),
            store,
            names,
            order,
            groups,
            accepted,
        }))
    }
}

/// Why a starter file was not read. The router's port takes an I/O error
/// for it: this rides inside one, so no cause travels as text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadFault {
    /// The path names no regular file.
    NotAFile,
    /// The file could not be opened or read.
    File,
    /// The blocking reader stopped before it answered.
    Worker,
    /// No store holds uploaded files.
    NoStore,
    /// The store could not read the uploaded file.
    Store,
    /// The source's answer failed while its body was read.
    Body,
}

impl std::fmt::Display for ReadFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotAFile => "the starter file is not a regular file",
            Self::File => "the starter file could not be read",
            Self::Worker => "the starter file reader stopped",
            Self::NoStore => "no store holds uploaded starter files",
            Self::Store => "the uploaded starter file could not be read from the store",
            Self::Body => "the source's answer failed before its end",
        })
    }
}

impl std::error::Error for ReadFault {}

/// Why a starter source was not reached. The router's port takes an I/O
/// error for it: this rides inside one, so no cause travels as text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectFault {
    /// The route below the router opened no connection to the source.
    Route(RouteFault),
    /// The client asked for another host or port than the source's.
    Unaccepted,
    /// The source's name had no address this path approved.
    Unpinned,
    /// The request failed once it was handed to the client.
    Sent,
    /// The time ran out with the request out.
    TimedOut,
    /// The source refused the connection.
    Refused,
    /// The source failed the request on a connection.
    Connection,
}

impl std::fmt::Display for ConnectFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Route(fault) => write!(f, "the route to the source: {fault}"),
            Self::Unaccepted => f.write_str("the connection named another host than the source"),
            Self::Unpinned => f.write_str("the source's name had no approved address"),
            Self::Sent => f.write_str("the request to the source failed"),
            Self::TimedOut => f.write_str("the source did not answer in time"),
            Self::Refused => f.write_str("the source refused the connection"),
            Self::Connection => f.write_str("the source failed the request"),
        }
    }
}

impl std::error::Error for ConnectFault {}

fn read_error(fault: ReadFault) -> Error {
    Error::Read(io::Error::other(fault))
}

fn connect_error(fault: ConnectFault) -> Error {
    Error::Connect(io::Error::other(fault))
}

fn read_file(path: PathBuf, limit: usize) -> Result<Bytes, Error> {
    // Only trusted operator configuration reaches this branch. Refuse
    // non-files before opening a device or waiting for the writer of a FIFO.
    if !std::fs::metadata(&path).is_ok_and(|m| m.is_file()) {
        return Err(read_error(ReadFault::NotAFile));
    }
    let file = std::fs::File::open(path).map_err(|_| read_error(ReadFault::File))?;
    let meta = file.metadata().map_err(|_| read_error(ReadFault::File))?;
    if !meta.is_file() {
        return Err(read_error(ReadFault::NotAFile));
    }
    if meta.len() > limit as u64 {
        return Err(Error::TooLarge);
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| read_error(ReadFault::File))?;
    if bytes.len() > limit {
        return Err(Error::TooLarge);
    }
    Ok(bytes.into())
}

impl Bootstrap for Sources {
    fn sources(&self) -> Vec<SourceId> {
        self.order.clone()
    }
    fn group(&self, source: SourceId) -> SourceId {
        self.groups.get(&source).copied().unwrap_or(source)
    }
    fn fetch(&self, source: SourceId, limit: usize) -> BoxFuture<'_, Result<Routed<Bytes>, Error>> {
        Box::pin(async move {
            self.sockets.check().map_err(|_| Error::RouteDown)?;
            let source = self.accepted.get(&source).ok_or(Error::UnknownSource)?;
            let limit = limit.min(512 * 1024);
            let read = async {
                match source {
                    Location::File(path) => {
                        let path = path.clone();
                        tokio::task::spawn_blocking(move || read_file(path, limit))
                            .await
                            .map_err(|_| read_error(ReadFault::Worker))?
                    }
                    Location::Upload(digest) => {
                        let bytes = self
                            .store
                            .as_ref()
                            .ok_or_else(|| read_error(ReadFault::NoStore))?
                            .uploaded_su3(digest)
                            .await
                            .map_err(|_| read_error(ReadFault::Store))?;
                        if bytes.len() > limit {
                            return Err(Error::TooLarge);
                        }
                        Ok(bytes.into())
                    }
                    Location::Https(url) => self.https(url, limit).await,
                }
            };
            let bytes = tokio::select! {
                biased;
                _=self.sockets.leg.cancelled()=>return Err(Error::RouteDown),
                result=read=>result?,
            };
            self.sockets.routed(bytes).map_err(|_| Error::RouteDown)
        })
    }
}

impl Sources {
    async fn https(&self, url: &reqwest::Url, limit: usize) -> Result<Bytes, Error> {
        let host = url
            .host_str()
            .ok_or(Error::UnknownSource)?
            .trim_matches(['[', ']'])
            .to_owned();
        let path = Arc::new(Path {
            host,
            port: url.port_or_known_default().ok_or(Error::UnknownSource)?,
            names: self.names.get().ok_or(Error::Name)?,
            sockets: self.sockets.clone(),
            addresses: Mutex::new(None),
            explained: Explained::default(),
            refused: Mutex::new(None),
            dial: Mutex::new(None),
        });
        let route: Arc<dyn FetchPath> = path.clone();
        let options = FetchOptions {
            label: "I2P starter file",
            timeout: Duration::from_secs(30),
            redirects: 0,
            user_agent: "Wget/1.11.4",
            https_only: true,
            allow_private_network: false,
        };
        let mut response = fetch_on(&route, url, &options, &|request, _, _| {
            request.header(reqwest::header::ACCEPT_ENCODING, "identity")
        })
        .await
        .map_err(|error| path.attempt_error(error))?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(Error::Status(response.status().as_u16()));
        }
        if response.content_length().is_some_and(|n| n > limit as u64) {
            return Err(Error::TooLarge);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| read_error(ReadFault::Body))?
        {
            if chunk.len() > limit - bytes.len() {
                return Err(Error::TooLarge);
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes.into())
    }
}

// Exactly one approved authority per request, using the same dialer at
// resolution and connect. An empty pin means the route delegates the name.
struct Path {
    host: String,
    port: u16,
    names: Names,
    sockets: Arc<Sockets>,
    addresses: Mutex<Option<Vec<IpAddr>>>,
    // Why the lookup found no address, as the resolvers said it.
    explained: Explained,
    // What this path refused of the last lookup.
    refused: Mutex<Option<Refusal>>,
    // Why the last connection to the source was not opened.
    dial: Mutex<Option<ConnectFault>>,
}

// Why this path refused a lookup's outcome.
#[derive(Clone, Copy)]
enum Refusal {
    // Another host than the source's, or an address that is not public.
    Address,
    // An answer with no address.
    Empty,
    // The route was down or revoked during the lookup.
    RouteDown,
}

fn family_refused() -> DialError {
    DialError::Destination(io::Error::new(
        ErrorKind::AddrNotAvailable,
        Error::AddressFamily,
    ))
}

fn lookup_error(error: &DialError) -> Error {
    if let DialError::Destination(cause) = error
        && matches!(
            cause.get_ref().and_then(|e| e.downcast_ref::<Error>()),
            Some(Error::AddressFamily)
        )
    {
        return Error::AddressFamily;
    }
    Error::Name
}

// Why a lookup the resolvers gave up on found no address. Failures with no
// reason of their own are a name that did not resolve.
fn unresolved(failure: Option<LookupFailure>) -> Error {
    match failure {
        Some(LookupFailure::NoSuchName) => Error::NoSuchName,
        Some(LookupFailure::NoAddress) => Error::NoAddress,
        Some(LookupFailure::TimedOut) => Error::LookupTimedOut,
        Some(LookupFailure::Bogus | LookupFailure::DnssecUnavailable) => Error::NotValidated,
        Some(
            LookupFailure::ServerFailure
            | LookupFailure::NoReply
            | LookupFailure::TlsFailed
            | LookupFailure::Other,
        )
        | None => Error::Name,
    }
}

impl Path {
    // Why a fetch on this path failed with `error`.
    fn attempt_error(&self, error: AttemptError) -> Error {
        match error {
            AttemptError::Answered(_) => Error::Redirected,
            AttemptError::Unresolved(error) => self.lookup_error(&error),
            // The time ran out with the lookup still out.
            AttemptError::TimedOut { .. }
                if self.explained.failure(&self.host) == Some(LookupFailure::TimedOut) =>
            {
                Error::LookupTimedOut
            }
            AttemptError::TimedOut { .. } => connect_error(ConnectFault::TimedOut),
            AttemptError::Destination(failure) => match failure.kind {
                FetchFailureKind::NoRoute | FetchFailureKind::RoutesChanging => Error::RouteDown,
                FetchFailureKind::Resolve => Error::Name,
                FetchFailureKind::AddressRefused => Error::AddressRefused,
                FetchFailureKind::Tls => Error::Certificate,
                FetchFailureKind::TimedOut => connect_error(ConnectFault::TimedOut),
                FetchFailureKind::Refused => connect_error(ConnectFault::Refused),
                FetchFailureKind::Connection => connect_error(ConnectFault::Connection),
                FetchFailureKind::Url => Error::UnknownSource,
                FetchFailureKind::Redirect => Error::Redirected,
            },
            AttemptError::Route => Error::RouteDown,
            AttemptError::Routed(error) => {
                connect_error(ConnectFault::Route(RouteFault::of_dial(&error)))
            }
            // A connection this path did not open fails the request once it
            // is sent; the path kept why.
            AttemptError::Sent { .. } => connect_error(
                self.dial
                    .lock()
                    .expect("starter dial")
                    .take()
                    .unwrap_or(ConnectFault::Sent),
            ),
        }
    }

    fn refuse(&self, refusal: Refusal) {
        *self.refused.lock().expect("starter refusal") = Some(refusal);
    }

    // Why the lookup failed with `error`: what this path refused, else the
    // family it could not use, else what the resolvers said.
    fn lookup_error(&self, error: &DialError) -> Error {
        match *self.refused.lock().expect("starter refusal") {
            Some(Refusal::RouteDown) => return Error::RouteDown,
            Some(Refusal::Address) => return Error::AddressRefused,
            Some(Refusal::Empty) => return Error::NoAddress,
            None => {}
        }
        match lookup_error(error) {
            Error::Name => unresolved(self.explained.failure(&self.host)),
            other => other,
        }
    }
}

fn enabled(caps: &Capabilities, ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(_) => caps.ipv4.is_some(),
        IpAddr::V6(_) => caps.ipv6.is_some(),
    }
}

#[async_trait::async_trait]
impl FetchPath for Path {
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        let refused = |refusal| {
            self.refuse(refusal);
            DialError::Skipped(weaver_tunnel::Skip::SourceRefused)
        };
        *self.refused.lock().expect("starter refusal") = None;
        if host != self.host {
            return Err(refused(Refusal::Address));
        }
        if self.sockets.check().is_err() {
            return Err(refused(Refusal::RouteDown));
        }
        *self.addresses.lock().expect("starter pin") = None;
        let resolved = match host.parse() {
            Ok(ip) => Ok(Resolution::Addresses(vec![ip])),
            Err(_) => {
                let lookup = Names::scope(Some(self.names.clone()), self.sockets.leg.resolve(host));
                self.explained.scope(lookup).await
            }
        };
        // A route revoked while the name was out answers nothing.
        if self.sockets.check().is_err() {
            return Err(refused(Refusal::RouteDown));
        }
        let mut resolution = resolved?;
        let caps = self.sockets.caps.borrow();
        match &mut resolution {
            Resolution::Addresses(ips) => {
                if ips.is_empty() {
                    return Err(refused(Refusal::Empty));
                }
                if ips.iter().any(|ip| !public(*ip)) {
                    return Err(refused(Refusal::Address));
                }
                ips.retain(|ip| enabled(&caps, *ip));
                if ips.is_empty() {
                    return Err(family_refused());
                }
            }
            Resolution::Unresolved => {
                // A proxy handed a name may pick either family. Never replace
                // its DNS with a local lookup to enforce a single family.
                if caps.ipv4.is_none() || caps.ipv6.is_none() {
                    return Err(family_refused());
                }
                *self.addresses.lock().expect("starter pin") = Some(Vec::new())
            }
        }
        Ok(resolution)
    }
    fn pin(&self, host: &str, addresses: Vec<IpAddr>) {
        if host == self.host {
            let caps = self.sockets.caps.borrow();
            let allowed = !addresses.is_empty()
                && addresses
                    .iter()
                    .all(|ip| public(*ip) && enabled(&caps, *ip));
            *self.addresses.lock().expect("starter pin") = allowed.then_some(addresses);
        }
    }
    fn budget(&self) -> Duration {
        self.sockets.leg.budget()
    }
}

#[async_trait::async_trait]
impl TunnelProvider for Path {
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        // The client is told the source is unavailable; the path keeps why.
        let refused = |fault| {
            *self.dial.lock().expect("starter dial") = Some(fault);
            weaver_tunnel::HopFault::StarterSourceUnavailable.engine()
        };
        *self.dial.lock().expect("starter dial") = None;
        let host = host.trim_matches(['[', ']']);
        if host != self.host || port != self.port {
            return Err(refused(ConnectFault::Unaccepted));
        }
        let addresses = self.addresses.lock().expect("starter pin").clone();
        let target = Target {
            host: host.to_owned(),
            port,
            purpose: Purpose::Outbound,
            addresses: addresses.ok_or_else(|| refused(ConnectFault::Unpinned))?,
        };
        let mut dialed = Names::scope(Some(self.names.clone()), self.sockets.dial(&target))
            .await
            .map_err(|fault| refused(ConnectFault::Route(fault)))?;
        if let Some(setup) = dialed.setup.take() {
            setup.complete(true)
        }
        Ok(dialed.into_observed_stream())
    }
    fn describe(&self) -> String {
        "I2P starter file route".into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_tunnel::pipe::DnsChoice;

    struct Mock {
        answers: Option<Vec<IpAddr>>,
        // A negative answer the resolvers hold, whether the name does not
        // exist, given instead of the answers.
        negative: Option<bool>,
        release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        dials: Mutex<Vec<Vec<IpAddr>>>,
        choice: DnsChoice,
    }

    fn fixture(ipv4: bool, ipv6: bool, answers: Option<Vec<IpAddr>>) -> (Path, Arc<Mock>) {
        let choice = if answers.is_some() {
            DnsChoice::System
        } else {
            DnsChoice::Proxy {
                trust: Default::default(),
                system_fallback: false,
            }
        };
        let mock = Arc::new(Mock {
            answers,
            negative: None,
            release: Mutex::default(),
            dials: Mutex::default(),
            choice: choice.clone(),
        });
        let caps = FamilyCaps {
            udp_payload_max: None,
            inbound: None,
            ..Default::default()
        };
        let path = Path {
            host: "source.example".into(),
            port: 443,
            names: Names::new(choice, None),
            sockets: Sockets::new(
                mock.clone(),
                RouteKey([1; 32]),
                Generation(1),
                ipv4.then_some(caps.clone()),
                ipv6.then_some(caps),
            ),
            addresses: Mutex::new(None),
            explained: Explained::default(),
            refused: Mutex::new(None),
            dial: Mutex::new(None),
        };
        (path, mock)
    }

    #[async_trait::async_trait]
    impl Dialer for Mock {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
            assert_eq!(Names::current().unwrap().choice(), &self.choice);
            assert_eq!((&*target.host, target.port), ("source.example", 443));
            self.dials.lock().unwrap().push(target.addresses.clone());
            Err(DialError::Skipped(weaver_tunnel::Skip::NoDestination))
        }
        async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
            assert_eq!(Names::current().unwrap().choice(), &self.choice);
            assert_eq!(host, "source.example");
            let gate = self.release.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.await.unwrap();
            }
            if let Some(nonexistent) = self.negative {
                use weaver_tunnel::resolution::{Lookup, ResolutionCache, Ttl};
                let cache = ResolutionCache::<io::Error>::default();
                let found = cache
                    .resolve(weaver_tunnel::metrics::Resolver::Routed, host, || async {
                        Ok(Lookup {
                            addresses: Vec::new(),
                            ttl: Ttl::Seconds(30),
                            nonexistent,
                        })
                    })
                    .await
                    .unwrap();
                assert!(found.is_empty());
                return Err(DialError::Destination(io::Error::other(
                    "the resolvers found no address",
                )));
            }
            Ok(self
                .answers
                .clone()
                .map_or(Resolution::Unresolved, Resolution::Addresses))
        }
        fn budget(&self) -> Duration {
            Duration::from_secs(1)
        }
        fn describe(&self) -> String {
            "test".into()
        }
    }

    #[tokio::test]
    async fn reseed_uses_approved_authority_dns_and_pin_until_revoked() {
        let Location::Https(url) = location(Source {
            id: SourceId(1),
            kind: SourceKind::Https,
            location: "https://source.example/seeds/".into(),
            operator: None,
        })
        .unwrap() else {
            panic!()
        };
        assert_eq!(
            url.as_str(),
            "https://source.example/seeds/i2pseeds.su3?netid=2"
        );
        let (path, mock) = fixture(true, false, Some(vec![[8, 8, 4, 4].into()]));
        let err = path.resolve("elsewhere.example").await.unwrap_err();
        assert!(matches!(path.lookup_error(&err), Error::AddressRefused));
        let Resolution::Addresses(addrs) = path.resolve(&path.host).await.unwrap() else {
            panic!()
        };
        path.pin(&path.host, vec![[10, 1, 1, 2].into()]);
        assert!(path.dial(&path.host, 443).await.is_err());
        path.pin(&path.host, addrs.clone());
        assert!(path.dial(&path.host, 80).await.is_err());
        assert!(path.dial("elsewhere.example", 443).await.is_err());
        assert!(path.dial(&path.host, 443).await.is_err());
        assert_eq!(path.sockets.account.held(), 0);
        path.sockets.revoke();
        let err = path.resolve(&path.host).await.unwrap_err();
        assert!(matches!(path.lookup_error(&err), Error::RouteDown));
        assert!(path.dial(&path.host, 443).await.is_err());
        assert_eq!(*mock.dials.lock().unwrap(), [addrs]);
    }

    #[tokio::test]
    async fn untrusted_answers_invalidate_an_existing_pin_without_dialling() {
        let public = IpAddr::from([8, 8, 4, 4]);
        for answers in [
            vec![],
            vec![public, [10, 0, 0, 1].into()],
            vec!["::1".parse().unwrap(), public],
            vec![public, "::ffff:8.8.4.4".parse().unwrap()],
        ] {
            let (path, mock) = fixture(true, true, Some(answers.clone()));
            path.pin(&path.host, vec![public]);
            let err = path.resolve(&path.host).await.unwrap_err();
            let reason = path.lookup_error(&err);
            if answers.is_empty() {
                assert!(matches!(reason, Error::NoAddress));
            } else {
                assert!(matches!(reason, Error::AddressRefused));
            }
            assert!(path.dial(&path.host, 443).await.is_err());
            path.pin(&path.host, answers);
            assert!(path.dial(&path.host, 443).await.is_err());
            assert!(mock.dials.lock().unwrap().is_empty());
            assert_eq!(path.sockets.account.held(), 0);
        }
    }

    #[tokio::test]
    async fn revoked_dns_and_proxy_resolution_results_cannot_authorize_a_connection() {
        use std::task::{Context, Waker};
        let public = IpAddr::from([8, 8, 4, 4]);
        for answers in [Some(vec![public]), None] {
            let (path, mock) = fixture(true, true, answers);
            let (release, gate) = tokio::sync::oneshot::channel();
            *mock.release.lock().unwrap() = Some(gate);
            let mut lookup = path.resolve(&path.host);
            assert!(
                lookup
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            path.sockets.revoke();
            release.send(()).unwrap();
            let err = lookup.await.unwrap_err();
            assert!(matches!(path.lookup_error(&err), Error::RouteDown));
            path.pin(&path.host, vec![public]);
            assert!(path.dial(&path.host, 443).await.is_err());
            assert!(mock.dials.lock().unwrap().is_empty());
            assert_eq!(path.sockets.account.held(), 0);
        }
    }

    #[tokio::test]
    async fn only_an_enabled_family_can_be_pinned_or_dialled() {
        let v4 = IpAddr::from([8, 8, 4, 4]);
        let v6: IpAddr = "2606:4700:4700::1111".parse().unwrap();
        for (allowed, disabled) in [(v4, v6), (v6, v4)] {
            let (path, mock) = fixture(
                allowed.is_ipv4(),
                allowed.is_ipv6(),
                Some(vec![disabled, allowed]),
            );
            let Resolution::Addresses(ips) = path.resolve(&path.host).await.unwrap() else {
                panic!()
            };
            assert_eq!(ips, [allowed]);
            path.pin(&path.host, ips);
            assert!(path.dial(&path.host, 443).await.is_err());
            path.pin(&path.host, vec![disabled]);
            assert!(path.dial(&path.host, 443).await.is_err());
            assert_eq!(*mock.dials.lock().unwrap(), [vec![allowed]]);

            for answers in [None, Some(vec![disabled])] {
                let (mut path, mock) = fixture(allowed.is_ipv4(), allowed.is_ipv6(), answers);
                for host in ["source.example".to_owned(), disabled.to_string()] {
                    path.host = host;
                    let err = path.resolve(&path.host).await.unwrap_err();
                    assert!(matches!(lookup_error(&err), Error::AddressFamily));
                    assert!(path.dial(&path.host, 443).await.is_err());
                }
                assert!(mock.dials.lock().unwrap().is_empty());
            }
        }
    }

    #[tokio::test]
    async fn dual_stack_can_delegate_the_name_to_the_saved_proxy() {
        let (path, mock) = fixture(true, true, None);
        assert!(matches!(
            path.resolve(&path.host).await.unwrap(),
            Resolution::Unresolved
        ));
        assert!(path.dial(&path.host, 443).await.is_err());
        assert_eq!(*mock.dials.lock().unwrap(), [Vec::<IpAddr>::new()]);
    }

    // A connection the path did not open keeps why, and the fetch that
    // failed on it names that cause, typed; a request that fails with no
    // refused connection is the request's own failure.
    #[tokio::test]
    async fn a_connection_the_path_refused_keeps_its_cause() {
        let public = IpAddr::from([8, 8, 4, 4]);
        let (path, _) = fixture(true, false, Some(vec![public]));
        let failed = |path: &Path| {
            let error = path.attempt_error(AttemptError::Sent {
                destination: String::new(),
                cause: String::new(),
            });
            let Error::Connect(error) = error else {
                panic!("a failed request is a connect fault");
            };
            error
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<ConnectFault>())
                .copied()
        };
        assert!(path.dial("elsewhere.example", 443).await.is_err());
        assert_eq!(failed(&path), Some(ConnectFault::Unaccepted));
        assert!(path.dial(&path.host, 443).await.is_err());
        assert_eq!(failed(&path), Some(ConnectFault::Unpinned));
        path.pin(&path.host, vec![public]);
        assert!(path.dial(&path.host, 443).await.is_err());
        assert_eq!(
            failed(&path),
            Some(ConnectFault::Route(RouteFault::Refused))
        );
        assert_eq!(failed(&path), Some(ConnectFault::Sent));
        path.sockets.revoke();
        assert!(path.dial(&path.host, 443).await.is_err());
        assert_eq!(failed(&path), Some(ConnectFault::Route(RouteFault::Down)));
    }

    // The reason the operator sees is what the resolvers said, read as a
    // value, and a failure that says nothing more is a name that did not
    // resolve.
    #[tokio::test]
    async fn a_lookup_with_no_address_says_why_in_its_reason() {
        for (nonexistent, expected) in [(true, "NoSuchName"), (false, "NoAddress")] {
            let (mut path, _) = fixture(true, false, None);
            let mock = Arc::new(Mock {
                answers: None,
                negative: Some(nonexistent),
                release: Mutex::default(),
                dials: Mutex::default(),
                choice: DnsChoice::System,
            });
            path.names = Names::new(DnsChoice::System, None);
            path.sockets = Sockets::new(
                mock,
                RouteKey([1; 32]),
                Generation(1),
                Some(FamilyCaps {
                    udp_payload_max: None,
                    inbound: None,
                    ..Default::default()
                }),
                None,
            );
            let err = path.resolve(&path.host).await.unwrap_err();
            assert_eq!(format!("{:?}", path.lookup_error(&err)), expected);
            // The error itself is what it was.
            assert_eq!(
                err.to_string(),
                DialError::Destination(io::Error::other("the resolvers found no address",))
                    .to_string()
            );
        }
        for (failure, expected) in [
            (Some(LookupFailure::NoSuchName), "NoSuchName"),
            (Some(LookupFailure::NoAddress), "NoAddress"),
            (Some(LookupFailure::TimedOut), "LookupTimedOut"),
            (Some(LookupFailure::Bogus), "NotValidated"),
            (Some(LookupFailure::DnssecUnavailable), "NotValidated"),
            (Some(LookupFailure::ServerFailure), "Name"),
            (Some(LookupFailure::NoReply), "Name"),
            (Some(LookupFailure::TlsFailed), "Name"),
            (Some(LookupFailure::Other), "Name"),
            (None, "Name"),
        ] {
            assert_eq!(
                format!("{:?}", unresolved(failure)),
                expected,
                "{failure:?}"
            );
        }
    }
}
