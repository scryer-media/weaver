// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The signed I2P starter list, released from its own repository. One
//! release is pinned in `api/i2p` with its bundle and is what Weaver is built
//! with. The tests here verify that pin, and no release is built unless they
//! pass; a newer release fetched later is verified by the same rule.

use std::num::NonZeroU32;

/// The list Weaver is built with, in the v1 list format.
pub const BUILT_IN: &str = include_str!("../../../../api/i2p/starter-list.json");

/// The release `BUILT_IN` was signed for.
pub const BUILT_IN_RELEASE: Release =
    match Release::from_tag_line(include_bytes!("../../../../api/i2p/starter-list.release")) {
        Some(release) => release,
        None => panic!("api/i2p/starter-list.release is not one release tag and a line end"),
    };

/// What shows `BUILT_IN` is that release.
#[cfg(any(test, feature = "test-support"))]
pub const BUILT_IN_BUNDLE: &[u8] =
    include_bytes!("../../../../api/i2p/starter-list.json.sigstore.json");

/// The most digits a release number has, so every one fits its number.
const RELEASE_DIGITS: usize = 9;

/// The number of a signed list's release, tagged `v<number>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Release(NonZeroU32);

impl Release {
    /// Reads exactly `v` and one to nine digits with no leading zero.
    pub const fn from_tag(tag: &str) -> Option<Self> {
        Self::from_tag_bytes(tag.as_bytes())
    }

    const fn from_tag_line(line: &[u8]) -> Option<Self> {
        match line.split_last() {
            Some((b'\n', tag)) => Self::from_tag_bytes(tag),
            _ => None,
        }
    }

    const fn from_tag_bytes(tag: &[u8]) -> Option<Self> {
        let Some((b'v', mut digits)) = tag.split_first() else {
            return None;
        };
        if digits.len() > RELEASE_DIGITS || matches!(digits.first(), Some(b'0')) {
            return None;
        }
        let mut number: u32 = 0;
        while let Some((digit, rest)) = digits.split_first() {
            if !digit.is_ascii_digit() {
                return None;
            }
            number = number * 10 + (*digit - b'0') as u32;
            digits = rest;
        }
        match NonZeroU32::new(number) {
            Some(number) => Some(Self(number)),
            None => None,
        }
    }

    pub fn tag(&self) -> String {
        format!("v{}", self.0)
    }

    pub const fn number(&self) -> NonZeroU32 {
        self.0
    }
}

impl From<NonZeroU32> for Release {
    fn from(number: NonZeroU32) -> Self {
        Self(number)
    }
}

/// Why no newer signed list, or address book, was taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    /// The route could not reach the host, or the transfer broke off or ran
    /// past its size.
    Unreachable,
    /// The host has no release, or not this file of it.
    NotPublished,
    /// The host answered something else than a release.
    Status,
    /// The bundle does not show `signer` signed these exact bytes.
    Signature,
    /// The signed bytes are not a starter list, or not an address book.
    Malformed,
    /// The signed bytes are of a version this build does not read.
    UnknownVersion,
    /// A later release is in use here already.
    Older,
    /// The list could not be read or saved.
    Storage,
}

/// Who must have signed the list of `release`: the release workflow of the
/// lists' repository, run at that release's own tag.
fn signer(release: Release) -> artifact_trust::RequiredSigner {
    artifact_trust::RequiredSigner {
        github_repository: "scryer-media/i2p-datasets".into(),
        github_workflow: Some(".github/workflows/release.yml".into()),
        github_ref: Some(format!("refs/tags/{}", release.tag())),
    }
}

/// Whether `bundle` shows `list` was signed for `release`.
pub async fn verify(list: Vec<u8>, bundle: Vec<u8>, release: Release) -> Result<(), Failure> {
    // Same embedded or already refreshed roots as updates. Verification
    // runs on the artifact worker and performs no network requests.
    artifact_trust::verify_signed_blob(list, bundle, signer(release))
        .await
        .map(|_| ())
        .map_err(|_| Failure::Signature)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn next(release: Release) -> Release {
        Release(release.number().checked_add(1).unwrap())
    }

    #[test]
    fn a_release_tag_is_v_and_a_plain_number() {
        for (tag, number) in [("v1", 1), ("v2", 2), ("v123456789", 123_456_789)] {
            let read = Release::from_tag(tag).unwrap();
            assert_eq!(read.number().get(), number);
            assert_eq!(read.tag(), tag);
        }
        for tag in [
            "",
            "v",
            "v0",
            "v01",
            "2",
            "V2",
            "v2 ",
            "v2\n",
            "v1234567890",
            "v2a",
            "v-1",
            "v+1",
        ] {
            assert_eq!(Release::from_tag(tag), None, "{tag:?}");
        }
        assert!(Release::from_tag("v10") > Release::from_tag("v9"));
        assert_eq!(Release::from_tag_line(b"v2\n"), Release::from_tag("v2"));
        assert_eq!(Release::from_tag_line(b"v2"), None);
    }

    // The check every build of a release runs: see `starter-list` in xtask.
    #[tokio::test]
    async fn the_built_in_list_is_its_signed_release() {
        let list = || BUILT_IN.as_bytes().to_vec();
        let bundle = || BUILT_IN_BUNDLE.to_vec();
        assert_eq!(verify(list(), bundle(), BUILT_IN_RELEASE).await, Ok(()));
        assert_eq!(
            verify(list(), bundle(), next(BUILT_IN_RELEASE)).await,
            Err(Failure::Signature)
        );
    }

    #[tokio::test]
    async fn a_changed_or_unsigned_list_is_refused() {
        let mut changed = BUILT_IN.as_bytes().to_vec();
        changed[0] ^= 1;
        assert_eq!(
            verify(changed, BUILT_IN_BUNDLE.to_vec(), BUILT_IN_RELEASE).await,
            Err(Failure::Signature)
        );
        let list = BUILT_IN.as_bytes().to_vec();
        assert_eq!(
            verify(list, b"{}".to_vec(), BUILT_IN_RELEASE).await,
            Err(Failure::Signature)
        );
    }
}
