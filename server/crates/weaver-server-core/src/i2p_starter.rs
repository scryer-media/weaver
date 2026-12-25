// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The I2P starter lists an operator can preview: the one built into the
//! binary, and the signed one released on GitHub. Neither requests a reseed,
//! changes trust or contacts a listed host: the operator previews and
//! confirms a list like any other.

mod fetch;
mod service;

pub use service::{StarterListService, Verified};

use std::num::NonZeroU32;

/// The largest list accepted for preview or import.
pub const MAX_BYTES: usize = 1 << 20;

/// The default HTTPS reseed hosts and SU3 signer certificates i2pd ships,
/// and the open trackers i2psnark knows by name,
/// in the v1 list format.
pub const PROPOSED: &str = include_str!("../../../../api/i2p/starter-list.json");

const _: () = assert!(PROPOSED.len() <= MAX_BYTES);

/// The most digits a release number has, so every one fits its number.
const RELEASE_DIGITS: usize = 9;

/// The number of a signed list's release, tagged `v<number>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Release(NonZeroU32);

impl Release {
    /// Reads exactly `v` and one to nine digits with no leading zero.
    pub fn from_tag(tag: &str) -> Option<Self> {
        Self::from_digits(tag.strip_prefix('v')?)
    }

    fn from_digits(digits: &str) -> Option<Self> {
        if digits.len() > RELEASE_DIGITS
            || digits.starts_with('0')
            || !digits.bytes().all(|byte| byte.is_ascii_digit())
        {
            return None;
        }
        digits.parse().ok().map(Self)
    }

    pub fn tag(&self) -> String {
        format!("v{}", self.0)
    }

    pub fn number(&self) -> u32 {
        self.0.get()
    }
}

/// Why no signed list was given.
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
    /// The signed bytes are not UTF-8.
    Encoding,
    /// A later release was verified here before.
    Older,
    /// The highest release verified could not be read or saved.
    Storage,
}

/// Who must have signed the list of `release`: the release workflow of the
/// lists' repository, run at that release's own tag.
pub fn signer(release: Release) -> artifact_trust::RequiredSigner {
    artifact_trust::RequiredSigner {
        github_repository: "scryer-media/i2p-datasets".into(),
        github_workflow: Some(".github/workflows/release.yml".into()),
        github_ref: Some(format!("refs/tags/{}", release.tag())),
    }
}

/// The text of `list` once `bundle` shows it was signed for `release`.
pub async fn verify(list: Vec<u8>, bundle: Vec<u8>, release: Release) -> Result<String, Failure> {
    // Same embedded or already refreshed roots as updates. Verification
    // runs on the artifact worker and performs no network requests.
    artifact_trust::verify_signed_blob(list.clone(), bundle, signer(release))
        .await
        .map_err(|_| Failure::Signature)?;
    String::from_utf8(list).map_err(|_| Failure::Encoding)
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) const LIST: &[u8] = include_bytes!("i2p_starter_fixtures/i2p-starter-list.json");
    pub(super) const BUNDLE: &[u8] =
        include_bytes!("i2p_starter_fixtures/i2p-starter-list.json.sigstore.json");

    pub(super) fn release(tag: &str) -> Release {
        Release::from_tag(tag).unwrap()
    }

    #[test]
    fn a_release_tag_is_v_and_a_plain_number() {
        for (tag, number) in [("v1", 1), ("v2", 2), ("v123456789", 123_456_789)] {
            let read = release(tag);
            assert_eq!(read.number(), number);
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
            "v1234567890",
            "v2a",
            "v-1",
            "v+1",
        ] {
            assert_eq!(Release::from_tag(tag), None, "{tag:?}");
        }
        assert!(release("v10") > release("v9"));
    }

    #[tokio::test]
    async fn a_released_list_verifies_at_its_own_tag_only() {
        let text = verify(LIST.to_vec(), BUNDLE.to_vec(), release("v2"))
            .await
            .unwrap();
        assert_eq!(text.as_bytes(), LIST);
        assert_eq!(
            verify(LIST.to_vec(), BUNDLE.to_vec(), release("v3")).await,
            Err(Failure::Signature)
        );
    }

    #[tokio::test]
    async fn a_changed_or_unsigned_list_is_refused() {
        let mut changed = LIST.to_vec();
        changed[0] ^= 1;
        assert_eq!(
            verify(changed, BUNDLE.to_vec(), release("v2")).await,
            Err(Failure::Signature)
        );
        assert_eq!(
            verify(LIST.to_vec(), b"{}".to_vec(), release("v2")).await,
            Err(Failure::Signature)
        );
    }
}
