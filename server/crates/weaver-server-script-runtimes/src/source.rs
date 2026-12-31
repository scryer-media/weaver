// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use async_trait::async_trait;
use bytes::Bytes;

use crate::error::FetchError;

// Where listings and archives come from. The server's asks over the default
// outbound route.
#[async_trait]
pub trait Source: Send + Sync + 'static {
    // The whole body at `url`, refused past `limit` bytes.
    async fn listing(&self, url: &str, limit: u64) -> Result<Vec<u8>, FetchError>;
    // The archive at `url`, its body not read yet.
    async fn archive(&self, url: &str) -> Result<Box<dyn Archive>, FetchError>;
}

#[async_trait]
pub trait Archive: Send {
    // The length the answer states, when it states one.
    fn declared_length(&self) -> Option<u64>;
    // The next bytes, or `None` at the end.
    async fn chunk(&mut self) -> Result<Option<Bytes>, FetchError>;
}
