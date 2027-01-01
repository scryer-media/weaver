// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// `weaver-nntp` — NNTP protocol client for the Weaver Usenet downloader.
//
// One connection implementation carries every session: the blocking
// connection in [`blocking`], which download lanes drive from their own
// threads. The crate provides:
//
// - Implicit TLS (port 563) and STARTTLS upgrades
// - AUTHINFO USER/PASS authentication (RFC 4643)
// - Multi-line response handling with dot-unstuffing
// - Pipelined BODY fetches with inline yEnc decoding
// - A multi-server pool that admits connections: permits, socket budget,
//   reconnect delay, over-limit holdoff and recovery quarantine
// - A client that ranks servers and hands out BODY lanes
// - Structured error types
//
// A caller builds an [`NntpClient`] from an [`client::NntpClientConfig`]
// and takes a [`BlockingBodyLane`] with
// [`NntpClient::try_acquire_blocking_body_lane`] on a blocking thread.

mod address_plan;
pub mod blocking;
pub mod candidate_plan;
pub mod client;
pub mod codec;
pub mod commands;
pub mod connection;
pub mod egress;
pub mod error;
pub mod fused_yenc;
pub mod health;
pub mod plan_timing;
pub mod pool;
pub mod post_article;
pub mod provider_policy;
pub mod recovery;
pub mod response;
pub mod response_fault;
pub mod revocation;
pub mod route_dialer;
pub mod route_line;
mod route_stream;
pub mod server_caps;
pub mod server_set;
pub mod socket_budget;
pub mod tls;
pub mod transfer;
pub mod types;
pub mod upload;
pub mod uu;

#[cfg(any(test, feature = "test-support"))]
pub mod pool_fixtures;
#[cfg(test)]
mod test_support;

// Re-export primary types for convenience.
pub use address_plan::{
    ADDRESS_ATTEMPT_LIMIT, ADDRESS_REPLAN_INTERVAL, AddressPlanSnapshot, AddressSnapshot,
    RaceReason, SUSPECT_AFTER_FAILURES,
};
pub use blocking::{
    BlockingBodyLane, BlockingLaneStats, BlockingNntpConnection, BlockingPostLane,
    POST_WRITE_FLOOR_BYTES_PER_SEC, PostDisposition, PostFailure, PostPoint, PostVerdict, Posted,
    post_verdict,
};
pub use client::{
    BodyLaneMode, BodyServerSelection, DecodedBody, DecodedBodyError, DecodedBodyTrace, NntpClient,
};
pub use codec::StreamChunk;
pub use connection::{PipeliningCapability, ServerConfig};
pub use error::{NntpError, Result, SoftRead};
pub use health::{CooldownReason, HealthConfig, HealthTracker, ServerHealth, ServerState};
pub use pool::{NntpPool, PoolConfig, ServerId, ServerIdentity, ServerPoolConfig};
pub use post_article::{
    BuiltArticle, PostArticleError, PostHeaders, PostPart, build_article, header_line_octets,
    write_head, write_headers, write_tail, write_ybegin, ybegin_line_octets,
};
pub use response_fault::{ResponseFault, TlsFault};
pub use server_caps::Posting;
pub use server_set::{MAX_PROVIDERS, ServerRemap, ServerSet};
pub use tls::TlsCipherPreference;
pub use types::{ArticleId, Capabilities, MultiLineResponse, Response, StatusCode};
