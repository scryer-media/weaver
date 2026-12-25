// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `mode=addfile` and `mode=addurl`.

use axum::response::Response;
use serde_json::json;
use weaver_server_api::{
    AttributeInput, PRIORITY_ATTRIBUTE_KEY, SubmissionOptions, SubmitNzbError, fetch_nzb_from_url,
    submit_metadata, submit_nzb_bytes_with_options,
};
use weaver_server_core::post_processing::hooks::UrlStatus;
use weaver_server_core::post_processing::scan::SOURCE_URL_KEY;
use weaver_server_core::{DuplicateMode, JobId, SubmissionOrigin};

use super::priority::Asked;
use super::reply::{self, ApiError};
use super::request::{Call, Params};
use super::{SabnzbdFacadeContext, filter, ids};
use crate::http::facade_shared::{AppendRejection, record_submitted_category};

// An NZB to add and where it came from.
struct Nzb<'a> {
    bytes: &'a [u8],
    file_name: Option<String>,
    url: Option<&'a str>,
    header_passwords: &'a [String],
}

pub(super) async fn file(ctx: &SabnzbdFacadeContext, call: Call) -> Result<Response, ApiError> {
    let upload = call.upload.ok_or(ApiError::MissingValue)?;
    let nzb = Nzb {
        bytes: &upload.bytes,
        file_name: Some(upload.file_name.clone()),
        url: None,
        header_passwords: &[],
    };
    Ok(answer(submit(ctx, &call.params, nzb).await))
}

pub(super) async fn url(ctx: &SabnzbdFacadeContext, params: &Params) -> Result<Response, ApiError> {
    let url = params.filled("name").ok_or(ApiError::MissingValue)?;
    if !is_http(url) {
        return Ok(answer(None));
    }
    // The fetch leaves on the route saved for it, or not at all.
    let fetched = match ctx.handle.proxy_runtime() {
        Some(runtime) => fetch_nzb_from_url(&runtime, url).await,
        None => Err(weaver_server_core::ingest::NzbFetchFault::NoRoute.into()),
    };
    let (added, status) = match fetched {
        Ok(fetched) => {
            let nzb = Nzb {
                bytes: &fetched.bytes,
                file_name: fetched.filename,
                url: Some(url),
                header_passwords: &fetched.header_passwords,
            };
            let added = submit(ctx, params, nzb).await;
            let status = if added.is_some() {
                UrlStatus::Success
            } else {
                UrlStatus::ScanFailure
            };
            (added, status)
        }
        Err(error) => {
            rejected(params.filled("nzbname").unwrap_or_default(), &error);
            (None, UrlStatus::Failure)
        }
    };
    let category = filter::category(params.get("cat"));
    if let Err(error) =
        weaver_server_core::post_processing::hooks::url_completed(&ctx.db, url, category, status)
            .await
    {
        tracing::warn!(target: "weaver::sabnzbd_facade", %error, "could not raise URL script event");
    }
    Ok(answer(added))
}

fn is_http(url: &str) -> bool {
    ["http://", "https://"].iter().any(|scheme| {
        url.get(..scheme.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(scheme))
    })
}

fn answer(added: Option<JobId>) -> Response {
    let ids: Vec<_> = added.into_iter().map(ids::show).collect();
    reply::data(json!({ "status": !ids.is_empty(), "nzo_ids": ids }))
}

// The release is named by its file name only: a URL can carry credentials.
fn rejected(release: &str, error: &SubmitNzbError) {
    let kind = AppendRejection::of(error).as_str();
    if matches!(error, SubmitNzbError::DuplicateBlocked { .. }) {
        tracing::info!(target: "weaver::sabnzbd_facade", release, kind, %error, "rejected NZB");
    } else {
        tracing::warn!(target: "weaver::sabnzbd_facade", release, kind, %error, "rejected NZB");
    }
}

async fn submit(ctx: &SabnzbdFacadeContext, params: &Params, nzb: Nzb<'_>) -> Option<JobId> {
    let file_name = params
        .filled("nzbname")
        .map(str::to_string)
        .or(nzb.file_name);
    let release = file_name.clone().unwrap_or_default();
    let submitted = try_submit(
        ctx,
        params,
        file_name,
        nzb.bytes,
        nzb.url,
        nzb.header_passwords,
    );
    match submitted.await {
        Ok(id) => Some(id),
        Err(error) => {
            rejected(&release, &error);
            None
        }
    }
}

async fn try_submit(
    ctx: &SabnzbdFacadeContext,
    params: &Params,
    file_name: Option<String>,
    bytes: &[u8],
    url: Option<&str>,
    header_passwords: &[String],
) -> Result<JobId, SubmitNzbError> {
    // A number SABnzbd does not have is no choice, which is its default.
    let asked = params
        .filled("priority")
        .and_then(|number| number.parse().ok())
        .and_then(Asked::of_number)
        .unwrap_or(Asked::Default);
    let level = AttributeInput {
        key: PRIORITY_ATTRIBUTE_KEY.to_string(),
        value: asked.level().stored().to_string(),
    };
    let mut metadata = submit_metadata(Some(vec![level]), None)
        .map_err(|error| SubmitNzbError::Invalid(error.to_string()))?;
    let category = filter::category(params.get("cat"));
    // A category that does not resolve is refused by the submission itself;
    // only one that does carries the client's word for it.
    let resolved = weaver_server_core::ingest::resolve_submission_category(&ctx.config, category)
        .await
        .ok()
        .flatten();
    record_submitted_category(&mut metadata, category, resolved.as_deref());
    if let Some(url) = url {
        metadata.push((SOURCE_URL_KEY.into(), url.to_string()));
    }
    let submitted = submit_nzb_bytes_with_options(
        &ctx.db,
        &ctx.handle,
        &ctx.config,
        bytes,
        file_name,
        params.filled("password").map(str::to_string),
        category.map(str::to_string),
        metadata,
        SubmissionOptions {
            add_paused: matches!(asked, Asked::Paused),
            duplicate_mode: DuplicateMode::Score,
            origin: SubmissionOrigin::Api,
            supplied_password_candidates:
                weaver_server_core::ingest::header_archive_password_candidates(
                    header_passwords.iter().map(String::as_str),
                ),
            ..SubmissionOptions::default()
        },
    )
    .await?;
    Ok(submitted.job_id)
}
