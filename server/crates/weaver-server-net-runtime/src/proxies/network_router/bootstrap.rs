// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! HTTPS proves the identity of the source. The router independently
//! verifies each SU3 file against the operator's accepted signer list.
use super::*;
use crate::proxies::{AttemptError, FetchFailureKind, FetchOptions, FetchPath, fetch_on};
use bytes::Bytes;
use std::{collections::HashMap, io::Read, path::PathBuf, time::Duration};
use weaver_i2p_router::{Bootstrap, BootstrapError as Error, SourceId};
use weaver_server_db::persistence::i2p::{Source, SourceKind};
use weaver_tunnel::{
    TunnelError, TunnelProvider,
    pipe::{DialError, Names, NamesSlot, Resolution},
};

enum Location {
    Https(reqwest::Url),
    File(PathBuf),
}

fn location(source: Source) -> Result<Location, Error> {
    source.validate().map_err(|_| Error::UnknownSource)?;
    let value = source.location;
    match source.kind {
        SourceKind::File => Ok(Location::File(PathBuf::from(value))),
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
    names: Arc<NamesSlot>,
    order: Vec<SourceId>,
    accepted: HashMap<SourceId, Location>,
}

impl Sockets {
    pub fn bootstrap(
        self: &Arc<Self>,
        names: Arc<NamesSlot>,
        sources: Vec<Source>,
    ) -> Result<Arc<dyn Bootstrap>, Error> {
        if sources.len() > 32 {
            return Err(Error::UnknownSource);
        }
        let mut order = Vec::new();
        let mut accepted = HashMap::new();
        for source in sources {
            let id = source.id;
            if accepted.insert(id, location(source)?).is_some() {
                return Err(Error::UnknownSource);
            }
            order.push(id);
        }
        Ok(Arc::new(Sources {
            sockets: self.clone(),
            names,
            order,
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
            leg: self.sockets.leg.clone(),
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
            AttemptError::Unresolved(_) => Error::Name,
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
    leg: Arc<Revocable>,
    addresses: Mutex<Option<Vec<IpAddr>>>,
}

#[async_trait::async_trait]
impl FetchPath for Path {
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        let refused = || DialError::Skipped("source address refused".into());
        if host != self.host || self.leg.is_revoked() {
            return Err(refused());
        }
        let resolution = Names::scope(Some(self.names.clone()), self.leg.resolve(host)).await?;
        match &resolution {
            Resolution::Addresses(ips) if ips.iter().any(|ip| !public(*ip)) => {
                return Err(refused());
            }
            Resolution::Unresolved => {
                *self.addresses.lock().expect("starter pin") = Some(Vec::new())
            }
            _ => {}
        }
        Ok(resolution)
    }
    fn pin(&self, host: &str, addresses: Vec<IpAddr>) {
        if host == self.host && !addresses.is_empty() && addresses.iter().copied().all(public) {
            *self.addresses.lock().expect("starter pin") = Some(addresses);
        }
    }
    fn budget(&self) -> Duration {
        self.leg.budget()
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
        let mut dialed = Names::scope(Some(self.names.clone()), self.leg.dial(&target))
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

    #[derive(Default)]
    struct Mock(Mutex<Vec<Vec<IpAddr>>>);
    #[async_trait::async_trait]
    impl Dialer for Mock {
        async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
            assert!(Names::current().is_some());
            assert_eq!((&*target.host, target.port), ("source.example", 443));
            self.0.lock().unwrap().push(target.addresses.clone());
            Err(DialError::Skipped("test".into()))
        }
        async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
            assert!(Names::current().is_some());
            assert_eq!(host, "source.example");
            Ok(Resolution::Addresses(vec![[8, 8, 4, 4].into()]))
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
        let mock = Arc::new(Mock::default());
        let path = Path {
            host: "source.example".into(),
            port: 443,
            names: Names::new(DnsChoice::System, None),
            leg: Arc::new(Revocable::new(mock.clone())),
            addresses: Mutex::new(None),
        };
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
        path.leg.revoke();
        assert!(path.resolve(&path.host).await.is_err());
        assert!(path.dial(&path.host, 443).await.is_err());
        assert_eq!(*mock.0.lock().unwrap(), [addrs]);
    }
}
