// SPDX-License-Identifier: GPL-3.0-or-later
//! HTTP/1.1 upgrade on a client pinned by the same policy as an HTTP tracker.
use super::*;
use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use base64::{Engine, engine::general_purpose::STANDARD};
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tracker_comms_http as http;
use weaver_model::UrlScheme;

pub(super) type Stream = tokio_tungstenite::WebSocketStream<reqwest::Upgraded>;

fn http_url(mut url: Url, secure: bool) -> anyhow::Result<Url> {
    let scheme = match UrlScheme::of(url.scheme()) {
        UrlScheme::Wss | UrlScheme::Https => UrlScheme::Https,
        UrlScheme::Ws | UrlScheme::Http if !secure => UrlScheme::Http,
        UrlScheme::Ws
        | UrlScheme::Http
        | UrlScheme::Ftp
        | UrlScheme::File
        | UrlScheme::Magnet
        | UrlScheme::Udp
        | UrlScheme::Other => anyhow::bail!(UpgradeRefusal::Scheme),
    };
    url.set_scheme(scheme.as_str())
        .map_err(|_| anyhow::anyhow!(UpgradeRefusal::BadScheme))?;
    anyhow::ensure!(
        url.fragment().is_none()
            && !protocol::on_i2p(&url)
            && !url.query().is_some_and(http::has_tracker_query),
        UpgradeRefusal::Url
    );
    Ok(url)
}

pub(super) struct Route {
    pub clients: Arc<dyn HttpClients>,
    pub resolver: UdpTrackerClient,
    pub reachable: Reachable,
    pub shape: &'static AnnounceShape,
    pub allow_idna: bool,
}

impl Route {
    pub async fn connect(&self, key: &Key) -> anyhow::Result<(Stream, reqwest::Client)> {
        let mut url = http_url(key.url.clone(), false)?;
        let mut named = key.trust;
        for _ in 0..=http::MAX_REDIRECTS {
            anyhow::ensure!(
                self.allow_idna || !url.host_str().is_some_and(is_idna),
                UpgradeRefusal::Host
            );
            let (client, _) = http::reach(
                self.clients.as_ref(),
                &url,
                named,
                None,
                self.resolver.resolver(),
                &self.reachable,
                http::TrackerFetch::Upgrade(self.shape),
            )
            .await?;
            let nonce = STANDARD.encode(random::<16>()?);
            let expected = STANDARD.encode(digest(
                &SHA1_FOR_LEGACY_USE_ONLY,
                format!("{nonce}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes(),
            ));
            let headers = self.shape.upgrade_headers(&url, &key.agent, &nonce)?;
            let response = client
                .get(url.clone())
                .version(reqwest::Version::HTTP_11)
                .headers(headers)
                .send()
                .await
                .map_err(|e| e.without_url())?;
            if response.status().is_redirection() {
                let location = response
                    .headers()
                    .get("location")
                    .context(UpgradeRefusal::NoLocation)?
                    .to_str()?;
                let mut target = http_url(
                    url.join(location)?,
                    UrlScheme::of(url.scheme()) == UrlScheme::Https,
                )?;
                if url.origin() != target.origin() {
                    let _ = target.set_username("");
                    let _ = target.set_password(None);
                }
                // The operator trusted the original URL only. Recheck even
                // a relative redirect against the public address policy.
                named = NamedBy::Torrent;
                url = target;
                continue;
            }
            let headers = response.headers();
            let token = |name: &str, value: &str| {
                headers
                    .get_all(name)
                    .iter()
                    .filter_map(|v| v.to_str().ok())
                    .any(|v| {
                        v.split(',')
                            .any(|part| part.trim().eq_ignore_ascii_case(value))
                    })
            };
            if response.status() != 101 {
                return Err(CloseReason::Http(response.status().as_u16()).into());
            }
            anyhow::ensure!(
                token("connection", "upgrade")
                    && token("upgrade", "websocket")
                    && headers.get_all("sec-websocket-accept").iter().count() == 1
                    && headers
                        .get("sec-websocket-accept")
                        .is_some_and(|v| v.as_bytes() == expected.as_bytes())
                    && !headers.contains_key("sec-websocket-extensions")
                    && !headers.contains_key("sec-websocket-protocol"),
                CloseReason::Upgrade
            );
            let io = response.upgrade().await.map_err(|e| e.without_url())?;
            let config = WebSocketConfig::default()
                .max_message_size(Some(INCOMING))
                .max_frame_size(Some(INCOMING))
                .read_buffer_size(8192)
                .write_buffer_size(0)
                .max_write_buffer_size(32768);
            return Ok((
                tokio_tungstenite::WebSocketStream::from_raw_socket(io, Role::Client, Some(config))
                    .await,
                client,
            ));
        }
        anyhow::bail!(UpgradeRefusal::TooManyRedirects)
    }
}

/// Why a WebSocket tracker's upgrade is not asked for, or not followed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum UpgradeRefusal {
    #[error("tracker upgrade scheme refused")]
    Scheme,
    #[error("invalid tracker scheme")]
    BadScheme,
    #[error("invalid WebSocket tracker URL")]
    Url,
    #[error("tracker hostname refused")]
    Host,
    #[error("missing tracker redirect")]
    NoLocation,
    #[error("too many tracker redirects")]
    TooManyRedirects,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_secure_tracker_never_goes_on_in_plaintext() {
        for target in ["ws://tracker.example/a", "http://tracker.example/a"] {
            assert!(http_url(target.parse().unwrap(), false).is_ok());
            assert!(http_url(target.parse().unwrap(), true).is_err());
        }
    }

    #[test]
    fn redirects_stay_on_the_approved_transport() {
        for target in [
            "ws://host/a",
            "http://host/a",
            "wss://x.i2p/a",
            "https://host/a?info_hash=x",
            "file:///tmp/a",
        ] {
            assert!(http_url(target.parse().unwrap(), true).is_err());
        }
        assert_eq!(
            http_url("wss://host:444/a?token=x".parse().unwrap(), false)
                .unwrap()
                .as_str(),
            "https://host:444/a?token=x"
        );
    }
}
