// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The signed starter list as the operator sees it.

use super::unavailable;
use crate::auth::{graphql_error, invalid_input};
use crate::refusal_code::RefusalCode;
use async_graphql::SimpleObject;
use weaver_server_core::i2p_starter::{Failure, Verified};

/// A signed starter list whose signature holds. Nothing in it is trusted yet.
#[derive(SimpleObject)]
#[graphql(name = "I2pFetchedList")]
pub(super) struct I2pFetchedList {
    /// The number of the release the list was signed for.
    release: u32,
    /// The exact text to preview and accept.
    json: String,
}

impl From<&Verified> for I2pFetchedList {
    fn from(list: &Verified) -> Self {
        Self {
            release: list.release.number(),
            json: list.json.clone(),
        }
    }
}

pub(super) fn refused(failure: Failure) -> async_graphql::Error {
    match failure {
        Failure::Unreachable => graphql_error(
            RefusalCode::I2pListFetch,
            "Cannot download the I2P list and signature on the outbound route.",
        ),
        Failure::NotPublished => graphql_error(
            RefusalCode::I2pListNotPublished,
            "The I2P list is not published.",
        ),
        Failure::Status => graphql_error(
            RefusalCode::I2pListStatus,
            "The I2P list host answered with an unexpected HTTP status.",
        ),
        Failure::Signature => graphql_error(
            RefusalCode::I2pListSignature,
            "The I2P list signature could not be verified.",
        ),
        Failure::Encoding => invalid_input("The I2P list must be UTF-8."),
        Failure::Older => graphql_error(
            RefusalCode::I2pListOlder,
            "The I2P list is older than one already verified here.",
        ),
        Failure::Storage => unavailable(failure),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_graphql::Value;

    #[test]
    fn every_failure_has_its_code() {
        for (failure, code) in [
            (Failure::Unreachable, "I2P_LIST_FETCH"),
            (Failure::NotPublished, "I2P_LIST_NOT_PUBLISHED"),
            (Failure::Status, "I2P_LIST_STATUS"),
            (Failure::Signature, "I2P_LIST_SIGNATURE"),
            (Failure::Encoding, "INVALID_INPUT"),
            (Failure::Older, "I2P_LIST_OLDER"),
            (Failure::Storage, "I2P_STORAGE"),
        ] {
            let error = refused(failure);
            assert_eq!(
                error.extensions.as_ref().and_then(|e| e.get("code")),
                Some(&Value::from(code)),
                "{failure:?}"
            );
        }
    }
}
