// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// GraphQL surface for support reports. The reports themselves, and the
// redaction they guarantee, live in `weaver_server_core::support`.

use std::io::Read;

use base64::Engine;
use graphql_turbo::{Context, InputObject, Result, SimpleObject, Upload};
use weaver_server_core::support::{
    ReportEnvironment, SupportReportError, analyze_magnet_with_service, analyze_nzb_bytes,
    analyze_torrent_bytes_with_service, job_support_report, now_epoch_secs,
};
use weaver_server_core::torrents::service::TorrentService;
use weaver_server_core::{Database, SchedulerHandle};

use weaver_server_api_core::auth::graphql_error;
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_shared::uploads::{
    inline_nzb_base64_fits, is_upload_too_large, normalize_uploaded_nzb_reader,
    read_inline_nzb_bytes, upload_refusal,
};

/// A report safe to paste in public: no names, paths, hosts or passwords.
#[derive(Debug, Clone, SimpleObject)]
pub struct SupportReport {
    /// Compact plain text, at most 80 columns, for a fenced block.
    pub text: String,
    /// The same report with every field, as pretty-printed JSON.
    pub json: String,
}

impl From<weaver_server_core::support::SupportReport> for SupportReport {
    fn from(report: weaver_server_core::support::SupportReport) -> Self {
        Self {
            text: report.text,
            json: report.json,
        }
    }
}

/// An NZB to analyze without submitting it. Exactly one source is required.
#[derive(Debug, InputObject)]
pub struct AnalyzeNzbInput {
    pub nzb_upload: Option<Upload>,
    /// The NZB, or the NZB gzip-, zstd- or xz-compressed, as base64.
    pub nzb_base64: Option<String>,
}

/// A torrent to analyze without adding it: a .torrent file, uploaded or
/// as base64, or a magnet link. Exactly one source is required.
#[derive(Debug, InputObject)]
pub struct AnalyzeTorrentInput {
    /// The torrent to analyze.
    pub source: weaver_server_api_types::torrents::types::TorrentSourceInput,
}

// The largest .torrent file the analyzer reads.
const MAX_TORRENT_BYTES: u64 = 64 * 1024 * 1024;

fn report_error(error: SupportReportError) -> graphql_turbo::Error {
    match error {
        SupportReportError::NotFound(_) => graphql_error(RefusalCode::NotFound, error.to_string()),
        SupportReportError::NzbUnavailable(_) => {
            graphql_error(RefusalCode::NotFound, error.to_string())
        }
        SupportReportError::TorrentUnavailable(_) => {
            graphql_error(RefusalCode::NotFound, error.to_string())
        }
        SupportReportError::Parse(_) | SupportReportError::TorrentParse(_) => {
            graphql_error(RefusalCode::InvalidInput, error.to_string())
        }
        SupportReportError::State(ref state) => graphql_error(
            weaver_server_api_core::observability::state_code(state),
            error.to_string(),
        ),
        SupportReportError::Task(_) => graphql_error(RefusalCode::Internal, error.to_string()),
    }
}

pub(crate) async fn resolve_job_support_report(
    ctx: &Context<'_>,
    job_id: u64,
) -> Result<SupportReport> {
    let db = ctx.data::<Database>()?;
    let handle = ctx.data::<SchedulerHandle>()?;
    job_support_report(db, handle, ctx.data_opt::<TorrentService>(), job_id)
        .await
        .map(SupportReport::from)
        .map_err(report_error)
}

pub(crate) async fn resolve_analyze_nzb(
    ctx: &Context<'_>,
    input: AnalyzeNzbInput,
) -> Result<SupportReport> {
    let environment =
        ReportEnvironment::current(ctx.data::<Database>()?, ctx.data::<SchedulerHandle>()?);
    let source = match (input.nzb_upload, input.nzb_base64) {
        (Some(upload), None) => {
            let upload = upload.value(ctx).map_err(|e| {
                graphql_error(RefusalCode::InvalidInput, format!("invalid upload: {e}"))
            })?;
            Source::Upload(upload)
        }
        (None, Some(encoded)) => {
            let encoded = encoded.trim();
            inline_nzb_base64_fits(encoded.len()).map_err(upload_refusal)?;
            Source::Inline(
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|e| {
                        graphql_error(RefusalCode::InvalidInput, format!("invalid base64: {e}"))
                    })?,
            )
        }
        _ => {
            return Err(graphql_error(
                RefusalCode::InvalidInput,
                "analyzeNzb requires exactly one of nzbUpload or nzbBase64",
            ));
        }
    };

    tokio::task::spawn_blocking(move || {
        let xml = match source {
            Source::Upload(upload) => {
                let mut reader = normalize_uploaded_nzb_reader(upload).map_err(upload_refusal)?;
                let mut xml = Vec::new();
                reader.read_to_end(&mut xml).map_err(|e| {
                    let code = if is_upload_too_large(&e) {
                        RefusalCode::UploadTooLarge
                    } else {
                        RefusalCode::InvalidInput
                    };
                    graphql_error(code, format!("invalid upload: {e}"))
                })?;
                xml
            }
            Source::Inline(bytes) => read_inline_nzb_bytes(bytes).map_err(upload_refusal)?,
        };
        analyze_nzb_bytes(&xml, &environment, now_epoch_secs())
            .map(SupportReport::from)
            .map_err(report_error)
    })
    .await
    .map_err(|e| graphql_error(RefusalCode::Internal, e.to_string()))?
}

pub(crate) async fn resolve_analyze_torrent(
    ctx: &Context<'_>,
    input: AnalyzeTorrentInput,
) -> Result<SupportReport> {
    let environment =
        ReportEnvironment::current(ctx.data::<Database>()?, ctx.data::<SchedulerHandle>()?);
    use weaver_server_api_types::torrents::types::TorrentSourceInput;
    let source = match input.source {
        TorrentSourceInput::MetainfoUpload(upload) => {
            let upload = upload.value(ctx).map_err(|e| {
                graphql_error(RefusalCode::InvalidInput, format!("invalid upload: {e}"))
            })?;
            TorrentSource::Upload(upload)
        }
        TorrentSourceInput::MetainfoBase64(encoded) => {
            let encoded = encoded.trim();
            if encoded.len() as u64 > MAX_TORRENT_BYTES.div_ceil(3) * 4 {
                return Err(graphql_error(
                    RefusalCode::InvalidInput,
                    "the torrent is too large",
                ));
            }
            TorrentSource::Bytes(
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|e| {
                        graphql_error(RefusalCode::InvalidInput, format!("invalid base64: {e}"))
                    })?,
            )
        }
        TorrentSourceInput::Magnet(link) => TorrentSource::Magnet(link),
    };

    let torrents = ctx.data_opt::<TorrentService>().cloned();
    tokio::task::spawn_blocking(move || {
        let torrents = torrents.as_ref();
        let report = match source {
            TorrentSource::Magnet(link) => {
                analyze_magnet_with_service(&link, &environment, now_epoch_secs(), torrents)
            }
            TorrentSource::Bytes(bytes) => {
                analyze_torrent_bytes_with_service(&bytes, &environment, now_epoch_secs(), torrents)
            }
            TorrentSource::Upload(upload) => {
                let mut bytes = Vec::new();
                upload
                    .content
                    .take(MAX_TORRENT_BYTES + 1)
                    .read_to_end(&mut bytes)
                    .map_err(|e| {
                        graphql_error(RefusalCode::InvalidInput, format!("invalid upload: {e}"))
                    })?;
                if bytes.len() as u64 > MAX_TORRENT_BYTES {
                    return Err(graphql_error(
                        RefusalCode::InvalidInput,
                        "the torrent is too large",
                    ));
                }
                analyze_torrent_bytes_with_service(&bytes, &environment, now_epoch_secs(), torrents)
            }
        };
        report.map(SupportReport::from).map_err(report_error)
    })
    .await
    .map_err(|e| graphql_error(RefusalCode::Internal, e.to_string()))?
}

enum TorrentSource {
    Upload(graphql_turbo::UploadValue),
    Bytes(Vec<u8>),
    Magnet(String),
}

enum Source {
    Upload(graphql_turbo::UploadValue),
    Inline(Vec<u8>),
}
