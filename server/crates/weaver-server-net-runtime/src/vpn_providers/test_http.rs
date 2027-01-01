// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A provider transport that answers from a script and records every request
// it was handed. Nothing leaves the process.

use super::{
    PinnedCertificate, ProviderHttp, ProviderMethod, ProviderRequest, ProviderResponse,
    VpnProviderRefusal,
};
use std::sync::Mutex;

// A request as the mock saw it.
#[derive(Debug, Clone)]
pub struct Seen {
    pub url: String,
    pub post: bool,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub limit: u64,
    pub certificate: Option<PinnedCertificate>,
}

impl Seen {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
    pub fn json(&self) -> weaver_json::Value {
        weaver_json::from_slice(&self.body).unwrap_or_default()
    }
}

type Answer = Box<dyn Fn(&Seen) -> Result<ProviderResponse, VpnProviderRefusal> + Send + Sync>;

#[derive(Default)]
pub struct MockHttp {
    // Answers by URL prefix, the first match wins.
    routes: Vec<(String, Answer)>,
    pub seen: Mutex<Vec<Seen>>,
}

impl MockHttp {
    pub fn on(
        mut self,
        prefix: &str,
        answer: impl Fn(&Seen) -> Result<ProviderResponse, VpnProviderRefusal> + Send + Sync + 'static,
    ) -> Self {
        self.routes.push((prefix.to_owned(), Box::new(answer)));
        self
    }
    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

pub fn answer(
    status: u16,
    body: impl Into<Vec<u8>>,
) -> Result<ProviderResponse, VpnProviderRefusal> {
    Ok(ProviderResponse {
        status,
        body: body.into(),
    })
}

#[async_trait::async_trait]
impl ProviderHttp for MockHttp {
    async fn send(&self, request: ProviderRequest) -> Result<ProviderResponse, VpnProviderRefusal> {
        let (post, body) = match &request.method {
            ProviderMethod::Get => (false, Vec::new()),
            ProviderMethod::PostJson(body) => (true, body.clone()),
            ProviderMethod::PostForm(form) => (
                true,
                form.iter()
                    .map(|(key, value)| format!("{key}={value}"))
                    .collect::<Vec<_>>()
                    .join("&")
                    .into_bytes(),
            ),
        };
        let seen = Seen {
            url: request.url.clone(),
            post,
            headers: request
                .headers
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.clone()))
                .collect(),
            body,
            limit: request.limit,
            certificate: request.certificate.clone(),
        };
        self.seen.lock().unwrap().push(seen.clone());
        let answer = self
            .routes
            .iter()
            .find(|(prefix, _)| request.url.starts_with(prefix.as_str()))
            .map(|(_, answer)| answer);
        match answer {
            Some(answer) => {
                let response = answer(&seen)?;
                if response.body.len() as u64 > request.limit {
                    return Err(VpnProviderRefusal::BadResponse);
                }
                Ok(response)
            }
            None => Err(VpnProviderRefusal::Unreachable {
                host: reqwest::Url::parse(&request.url)
                    .ok()
                    .and_then(|url| url.host_str().map(str::to_owned))
                    .unwrap_or_default(),
            }),
        }
    }
}
