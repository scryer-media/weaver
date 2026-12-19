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
        let mut hosts = HashMap::new();
        let mut groups = HashMap::new();
        for source in sources {
            let id = source.id;
            let location = location(source)?;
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
                groups.insert(id, *hosts.entry(key).or_insert(id));
            }
            if accepted.insert(id, location).is_some() {
                return Err(Error::UnknownSource);
            }
            order.push(id);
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

fn read_error() -> Error {
    Error::Read(io::Error::other("could not read starter file"))
}

fn read_file(path: PathBuf, limit: usize) -> Result<Bytes, Error> {
    // Only trusted operator configuration reaches this branch. Refuse
    // non-files before opening a device or waiting for the writer of a FIFO.
    if !std::fs::metadata(&path).is_ok_and(|m| m.is_file()) {
        return Err(read_error());
    }
    let file = std::fs::File::open(path).map_err(|_| read_error())?;
    let meta = file.metadata().map_err(|_| read_error())?;
    if !meta.is_file() {
        return Err(read_error());
    }
    if meta.len() > limit as u64 {
        return Err(Error::TooLarge);
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| read_error())?;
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
                            .map_err(|_| read_error())?
                    }
                    Location::Upload(digest) => {
                        let bytes = self
                            .store
                            .as_ref()
                            .ok_or_else(read_error)?
                            .uploaded_su3(digest)
                            .await
                            .map_err(|_| read_error())?;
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
        let path: Arc<dyn FetchPath> = Arc::new(Path {
            host,
            port: url.port_or_known_default().ok_or(Error::UnknownSource)?,
            names: self.names.get().ok_or(Error::Name)?,
            sockets: self.sockets.clone(),
            addresses: Mutex::new(None),
        });
        let options = FetchOptions {
            label: "I2P starter file",
            timeout: Duration::from_secs(30),
            redirects: 0,
            user_agent: "Wget/1.11.4",
            https_only: true,
            allow_private_network: false,
        };
        let mut response = fetch_on(&path, url, &options, &|request, _, _| {
            request.header(reqwest::header::ACCEPT_ENCODING, "identity")
        })
        .await
        .map_err(|error| match error {
            AttemptError::Answered(_) => Error::Redirected,
            AttemptError::Unresolved(error) => lookup_error(&error),
            AttemptError::Destination(f) if f.kind == FetchFailureKind::Tls => Error::Certificate,
            AttemptError::Route => Error::RouteDown,
            _ => Error::Connect(io::Error::other("starter source unavailable")),
        })?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(Error::Status(response.status().as_u16()));
        }
        if response.content_length().is_some_and(|n| n > limit as u64) {
            return Err(Error::TooLarge);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| read_error())? {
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

fn enabled(caps: &Capabilities, ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(_) => caps.ipv4.is_some(),
        IpAddr::V6(_) => caps.ipv6.is_some(),
    }
}

#[async_trait::async_trait]
impl FetchPath for Path {
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        let refused = || DialError::Skipped("source address refused".into());
        if host != self.host || self.sockets.check().is_err() {
            return Err(refused());
        }
        *self.addresses.lock().expect("starter pin") = None;
        let mut resolution = match host.parse() {
            Ok(ip) => Resolution::Addresses(vec![ip]),
            Err(_) => {
                Names::scope(Some(self.names.clone()), self.sockets.leg.resolve(host)).await?
            }
        };
        let caps = self.sockets.caps.borrow();
        match &mut resolution {
            Resolution::Addresses(ips) => {
                if ips.is_empty() || ips.iter().any(|ip| !public(*ip)) {
                    return Err(refused());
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
        let refused = || TunnelError::Engine("starter source unavailable".into());
        let host = host.trim_matches(['[', ']']);
        if host != self.host || port != self.port {
            return Err(refused());
        }
        let target = Target {
            host: host.to_owned(),
            port,
            purpose: Purpose::Outbound,
            addresses: self
                .addresses
                .lock()
                .expect("starter pin")
                .clone()
                .ok_or_else(refused)?,
        };
        let mut dialed = Names::scope(Some(self.names.clone()), self.sockets.dial(&target))
            .await
            .map_err(|_| refused())?;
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
        };
        (path, mock)
    }

    #[async_trait::async_trait]
    impl Dialer for Mock {
        async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
            assert_eq!(Names::current().unwrap().choice(), &self.choice);
            assert_eq!((&*target.host, target.port), ("source.example", 443));
            self.dials.lock().unwrap().push(target.addresses.clone());
            Err(DialError::Skipped("test".into()))
        }
        async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
            assert_eq!(Names::current().unwrap().choice(), &self.choice);
            assert_eq!(host, "source.example");
            let gate = self.release.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.await.unwrap();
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
        })
        .unwrap() else {
            panic!()
        };
        assert_eq!(
            url.as_str(),
            "https://source.example/seeds/i2pseeds.su3?netid=2"
        );
        let (path, mock) = fixture(true, false, Some(vec![[8, 8, 4, 4].into()]));
        assert!(path.resolve("elsewhere.example").await.is_err());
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
        assert!(path.resolve(&path.host).await.is_err());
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
            assert!(path.resolve(&path.host).await.is_err());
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
            assert!(lookup.await.is_err());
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
}
