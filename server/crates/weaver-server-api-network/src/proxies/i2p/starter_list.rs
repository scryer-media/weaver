// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The I2P starter list in effect, and the operator's choices about it.

use super::{I2pReason, names};
use graphql_turbo::{Enum, InputObject, SimpleObject};
use weaver_server_api_core::auth::invalid_input;
use weaver_server_core::proxies::i2p_list::{
    EffectiveList, Failure, I2pLists, ListFault, ListOrigin, Listed,
};
use weaver_server_db::persistence::i2p as store;

/// The reseed sources and SU3 signers in effect: those of the signed list
/// with the operator's own added.
#[derive(SimpleObject)]
#[graphql(name = "I2pStarterList")]
pub(super) struct I2pStarterList {
    /// Whether newer signed lists are fetched and used.
    auto_update: bool,
    /// Whether this instance checks for releases at all. Where it does not,
    /// a newer list comes with a newer Weaver.
    auto_update_offered: bool,
    built_in_disabled: bool,
    /// The release of the signed list Weaver was built with.
    built_in_release: u32,
    /// The release in use. Null while the built-in list is disabled.
    release: Option<u32>,
    /// Why the last update gave no list. Null once one succeeds.
    update_failure: Option<I2pListUpdateFailure>,
    /// Whether the operator has a list of their own.
    own_list: bool,
    /// In the order they are asked. A source issue of the router's status
    /// names its position here.
    sources: Vec<I2pListSource>,
    signers: Vec<I2pListSigner>,
}

#[derive(SimpleObject)]
#[graphql(name = "I2pListSource")]
struct I2pListSource {
    kind: I2pListSourceKind,
    /// The address. Null for an SU3 file.
    location: Option<String>,
    /// Who runs the source, as its list says. Sources that name one operator
    /// count as one.
    operator: Option<String>,
    origin: I2pListOrigin,
}

#[derive(SimpleObject)]
#[graphql(name = "I2pListSigner")]
struct I2pListSigner {
    name: String,
    origin: I2pListOrigin,
}

#[derive(Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "I2pListSourceKind")]
enum I2pListSourceKind {
    Https,
    /// An SU3 file the operator's list carries.
    Upload,
}

/// Which list an entry comes from.
#[derive(Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "I2pListOrigin")]
enum I2pListOrigin {
    /// The signed list, built in or updated since.
    BuiltIn,
    /// The operator's own list, which is used where both have an entry.
    Own,
}

#[derive(Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "I2pListUpdateFailure")]
pub(super) enum I2pListUpdateFailure {
    /// The outbound route did not reach the host.
    Unreachable,
    NotPublished,
    /// The host answered something else than a release.
    Status,
    /// The list is not signed for its release.
    Signature,
    /// What was signed is not a starter list.
    Malformed,
    /// It is of a version this Weaver does not read.
    UnknownVersion,
    /// The published release is older than the one in use.
    Older,
    Storage,
}

/// A setting left out stays as it is.
#[derive(InputObject)]
#[graphql(name = "I2pListSettingsInput")]
pub(super) struct I2pListSettingsInput {
    auto_update: Option<bool>,
    built_in_disabled: Option<bool>,
}

impl I2pListSettingsInput {
    pub(super) fn over(self, saved: store::ListSettings) -> store::ListSettings {
        store::ListSettings {
            auto_update: self.auto_update.unwrap_or(saved.auto_update),
            built_in_disabled: self.built_in_disabled.unwrap_or(saved.built_in_disabled),
        }
    }
}

impl From<ListOrigin> for I2pListOrigin {
    fn from(origin: ListOrigin) -> Self {
        match origin {
            ListOrigin::BuiltIn => Self::BuiltIn,
            ListOrigin::Own => Self::Own,
        }
    }
}

impl From<Failure> for I2pListUpdateFailure {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Unreachable => Self::Unreachable,
            Failure::NotPublished => Self::NotPublished,
            Failure::Status => Self::Status,
            Failure::Signature => Self::Signature,
            Failure::Malformed => Self::Malformed,
            Failure::UnknownVersion => Self::UnknownVersion,
            Failure::Older => Self::Older,
            Failure::Storage => Self::Storage,
        }
    }
}

impl From<Listed<store::Source>> for I2pListSource {
    fn from(Listed { entry, origin }: Listed<store::Source>) -> Self {
        let (kind, location) = match entry.kind {
            store::SourceKind::Https => (I2pListSourceKind::Https, Some(entry.location)),
            store::SourceKind::Upload => (I2pListSourceKind::Upload, None),
        };
        Self {
            kind,
            location,
            operator: entry.operator,
            origin: origin.into(),
        }
    }
}

impl From<Listed<store::Signer>> for I2pListSigner {
    fn from(Listed { entry, origin }: Listed<store::Signer>) -> Self {
        Self {
            name: entry.name,
            origin: origin.into(),
        }
    }
}

impl I2pStarterList {
    pub(super) fn new(lists: &I2pLists, list: EffectiveList, auto_update_offered: bool) -> Self {
        Self {
            auto_update: list.settings.auto_update,
            auto_update_offered,
            built_in_disabled: list.settings.built_in_disabled,
            built_in_release: lists.built_in_release().number().get(),
            release: list.release.map(|release| release.number().get()),
            update_failure: lists.last_failure().map(Into::into),
            own_list: list.own,
            sources: list.sources.into_iter().map(Into::into).collect(),
            signers: list.signers.into_iter().map(Into::into).collect(),
        }
    }
}

/// `INVALID_INPUT` for a file that is not a list, with its cause under
/// `reason`.
pub(super) fn refused(fault: ListFault) -> graphql_turbo::Error {
    use graphql_turbo::ErrorExtensions;
    let (message, reason) = match fault {
        ListFault::TooLarge => ("An I2P list is at most 1 MiB.", I2pReason::ListTooLarge),
        ListFault::Malformed => (
            "Expected an I2P list: version, up to 32 sources, 32 signers and 1,000 names.",
            I2pReason::ListMalformed,
        ),
        ListFault::Version => (
            "Unsupported I2P list version.",
            I2pReason::ListVersionUnsupported,
        ),
        ListFault::Incomplete => (
            "An I2P list has HTTPS sources or one SU3 file, and at least one signer.",
            I2pReason::ListIncomplete,
        ),
        ListFault::Signer => (
            "A signer is a name used once and a Base64 RSA-4096 public modulus.",
            I2pReason::ListSignerInvalid,
        ),
        ListFault::Source => (
            "A source is an HTTPS address used once, with no credentials, query or fragment.",
            I2pReason::ListSourceInvalid,
        ),
        ListFault::Upload => (
            "The SU3 file is Base64 of at most 512 KiB.",
            I2pReason::ListUploadInvalid,
        ),
        ListFault::UploadUnsigned => (
            "The SU3 file is out of date, or no signer of the list signed it.",
            I2pReason::ListUploadUnsigned,
        ),
        ListFault::NameRepeated => (
            "The I2P list has a name twice.",
            I2pReason::ListNameRepeated,
        ),
        ListFault::Name(refusal) => return names::refused(refusal),
    };
    invalid_input(message).extend_with(|_, extensions| extensions.set("reason", reason))
}
