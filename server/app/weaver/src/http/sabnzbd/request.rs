// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One call's parameters, from wherever the client put them, and its file.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::multipart::Field;
use axum::extract::{FromRequest, Multipart, Query, Request};
use axum::http::{Method, Uri, header};
use tokio::sync::OwnedSemaphorePermit;

use super::SabnzbdFacadeContext;
use super::reply::Refusal;

// Most bytes the parameters of a body take, the file aside.
const MAX_PARAMS_BYTES: usize = 1024 * 1024;
// What one part costs beyond its name and value, so a body of empty parts is
// bounded too.
const PART_OVERHEAD_BYTES: usize = 128;

// The parameters SABnzbd takes the first of when one is sent twice. Of any
// other it takes the last.
const FIRST_WINS: &[&str] = &[
    "mode", "name", "value", "value2", "value3", "start", "limit", "search",
];

// The query and the body as one view. A name in both is the body's.
#[derive(Debug, Default)]
pub(super) struct Params {
    fields: HashMap<String, String>,
}

impl Params {
    fn of_query(uri: &Uri) -> Self {
        let mut params = Self::default();
        if let Ok(Query(pairs)) = Query::<Vec<(String, String)>>::try_from_uri(uri) {
            for (name, value) in pairs {
                params.add(name, value);
            }
        }
        params
    }

    fn add(&mut self, name: String, value: String) {
        if FIRST_WINS.contains(&name.as_str()) {
            self.fields.entry(name).or_insert(value);
        } else {
            self.fields.insert(name, value);
        }
    }

    pub(super) fn get(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }

    // The value of `name` when it holds anything.
    pub(super) fn filled(&self, name: &str) -> Option<&str> {
        self.get(name)
            .map(str::trim)
            .filter(|value| !value.is_empty())
    }

    // A whole number, 0 when it is missing or none.
    pub(super) fn number(&self, name: &str) -> i64 {
        self.get(name)
            .and_then(|value| value.trim().parse().ok())
            .unwrap_or(0)
    }

    pub(super) fn count(&self, name: &str) -> usize {
        usize::try_from(self.number(name)).unwrap_or(0)
    }

    pub(super) fn flag(&self, name: &str) -> bool {
        self.number(name) != 0
    }

    // The key the caller shows: `apikey`, or the password beside a user name.
    pub(super) fn credential(&self) -> Option<&str> {
        self.filled("apikey").or_else(|| {
            self.get("ma_username")?;
            self.filled("ma_password")
        })
    }
}

// The NZB sent with a call. Its place among the uploads held in memory is
// given back when it is dropped.
pub(super) struct Upload {
    pub(super) file_name: String,
    pub(super) bytes: Vec<u8>,
    _place: OwnedSemaphorePermit,
}

pub(super) struct Call {
    pub(super) params: Params,
    pub(super) upload: Option<Upload>,
}

enum BodyKind {
    Form,
    Multipart,
    Other,
}

impl BodyKind {
    fn of(request: &Request) -> Self {
        let content_type = request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        if content_type.starts_with("multipart/form-data") {
            Self::Multipart
        } else if content_type.starts_with("application/x-www-form-urlencoded") {
            Self::Form
        } else {
            Self::Other
        }
    }
}

pub(super) async fn read(ctx: &SabnzbdFacadeContext, request: Request) -> Result<Call, Refusal> {
    let mut params = Params::of_query(request.uri());
    if request.method() != Method::POST {
        return Ok(Call {
            params,
            upload: None,
        });
    }
    let (body, upload) = match BodyKind::of(&request) {
        BodyKind::Form => (read_form(request).await?, None),
        BodyKind::Multipart => read_multipart(ctx, &params, request).await?,
        BodyKind::Other => (Params::default(), None),
    };
    params.fields.extend(body.fields);
    Ok(Call { params, upload })
}

async fn read_form(request: Request) -> Result<Params, Refusal> {
    let (parts, body) = request.into_parts();
    let bytes = axum::body::to_bytes(body, MAX_PARAMS_BYTES)
        .await
        .map_err(|_| Refusal::TooLarge)?;
    let request = Request::from_parts(parts, Body::from(bytes));
    let axum::Form(pairs) = axum::Form::<Vec<(String, String)>>::from_request(request, &())
        .await
        .map_err(|_| Refusal::Unreadable)?;
    let mut params = Params::default();
    for (name, value) in pairs {
        params.add(name, value);
    }
    Ok(params)
}

// The parts in the order they come. A file is read only for a key that may
// add one, so the key is in the query or in a part before the file.
async fn read_multipart(
    ctx: &SabnzbdFacadeContext,
    query: &Params,
    request: Request,
) -> Result<(Params, Option<Upload>), Refusal> {
    let mut multipart = Multipart::from_request(request, &())
        .await
        .map_err(|_| Refusal::Unreadable)?;
    let mut params = Params::default();
    let mut upload = None;
    let mut room = MAX_PARAMS_BYTES;
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|_| Refusal::Unreadable)?
    {
        let name = field.name().unwrap_or_default().to_owned();
        room = room
            .checked_sub(name.len() + PART_OVERHEAD_BYTES)
            .ok_or(Refusal::TooLarge)?;
        let Some(file_name) = field.file_name().map(str::to_owned) else {
            let bytes = read_part(field, room).await?;
            room -= bytes.len();
            params.add(name, String::from_utf8_lossy(&bytes).into_owned());
            continue;
        };
        ctx.controller(params.credential().or_else(|| query.credential()))
            .await?;
        if upload.is_none() && matches!(name.as_str(), "name" | "nzbfile") {
            let place = Arc::clone(&ctx.uploads)
                .acquire_owned()
                .await
                .map_err(|_| Refusal::Unreadable)?;
            let limit = usize::try_from(ctx.security.nzb_upload_limit_bytes).unwrap_or(usize::MAX);
            upload = Some(Upload {
                file_name,
                bytes: read_part(field, limit).await?,
                _place: place,
            });
        }
    }
    Ok((params, upload))
}

async fn read_part(mut field: Field<'_>, limit: usize) -> Result<Vec<u8>, Refusal> {
    let mut bytes = Vec::new();
    while let Some(chunk) = field.chunk().await.map_err(|_| Refusal::Unreadable)? {
        if chunk.len() > limit - bytes.len() {
            return Err(Refusal::TooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
