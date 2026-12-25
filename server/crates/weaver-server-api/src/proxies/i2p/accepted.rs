// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use async_graphql::{InputObject, SimpleObject};
use base64::{Engine, engine::general_purpose::STANDARD};
use weaver_i2p_router::names::BASE64 as DESTINATION;
use weaver_i2p_router::{SourceId, UnixSeconds, names};

pub(super) mod list;

#[derive(SimpleObject)]
#[graphql(name = "I2pBootstrap")]
pub(super) struct I2pBootstrap {
    sources: Vec<String>,
    su3_sha256: Option<String>,
    signers: Vec<I2pSigner>,
}

struct I2pSigner(store::SignerView);

fn missing_field() -> async_graphql::Error {
    crate::auth::internal_error("Missing I2P signer field")
}

#[Object(name = "I2pSigner")]
impl I2pSigner {
    async fn name(&self) -> Result<&str> {
        self.0.name.as_deref().ok_or_else(missing_field)
    }
    /// RSA-4096 modulus in standard padded Base64.
    async fn modulus_base64(&self) -> Result<String> {
        Ok(STANDARD.encode(self.0.modulus.as_ref().ok_or_else(missing_field)?))
    }
    async fn added_at(&self) -> Result<u64> {
        Ok(self.0.added_at.ok_or_else(missing_field)?.0)
    }
}

impl From<(Vec<String>, Option<String>, Vec<store::SignerView>)> for I2pBootstrap {
    fn from(
        (sources, su3_sha256, signers): (Vec<String>, Option<String>, Vec<store::SignerView>),
    ) -> Self {
        Self {
            sources,
            su3_sha256,
            signers: signers.into_iter().map(I2pSigner).collect(),
        }
    }
}

/// Replace both lists together. Empty lists revoke all sources and signers.
#[derive(InputObject)]
#[graphql(name = "I2pBootstrapInput")]
pub(super) struct I2pBootstrapInput {
    #[graphql(validator(max_items = 32))]
    sources: Vec<String>,
    #[graphql(validator(max_items = 32))]
    signers: Vec<I2pSignerInput>,
}

#[derive(InputObject, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[graphql(name = "I2pSignerInput")]
struct I2pSignerInput {
    name: String,
    /// RSA-4096 public modulus in standard padded Base64.
    modulus_base64: String,
}

impl I2pBootstrapInput {
    /// Sources entered here declare no operator. Saving gives a URL the
    /// saved or built-in list labels that label; any other counts as its own.
    pub(super) fn accepted(self, added_at: UnixSeconds) -> Result<store::Bootstrap> {
        self.with_upload(&[], added_at, None)
    }

    /// `operators` holds each source's declared operator, in order, or is
    /// empty when none declares one.
    fn with_upload(
        self,
        operators: &[Option<String>],
        added_at: UnixSeconds,
        upload: Option<&[u8]>,
    ) -> Result<store::Bootstrap> {
        if (self.sources.is_empty() && upload.is_none()) != self.signers.is_empty()
            || (upload.is_some() && !self.sources.is_empty())
            || self.sources.len() > 32
            || self.signers.len() > 32
        {
            return Err(invalid_input(
                "Provide up to 32 HTTPS sources and 32 trusted SU3 signers, or clear both lists.",
            ));
        }
        let mut sources: Vec<_> = self
            .sources
            .into_iter()
            .enumerate()
            .map(|(pos, location)| store::Source {
                id: SourceId(pos as u32),
                kind: store::SourceKind::Https,
                location,
                operator: operators.get(pos).cloned().flatten(),
            })
            .collect();
        if let Some(bytes) = upload {
            use sha2::{Digest, Sha256};
            sources.push(store::Source {
                id: SourceId(0),
                kind: store::SourceKind::Upload,
                location: hex::encode(Sha256::digest(bytes)),
                operator: None,
            });
        }
        let mut signers = Vec::with_capacity(self.signers.len());
        for signer in self.signers {
            let mut modulus = [0; 512];
            if signer.modulus_base64.len() != 684
                || STANDARD
                    .decode_slice(signer.modulus_base64, &mut modulus)
                    .ok()
                    != Some(modulus.len())
            {
                return Err(invalid_input(
                    "A trusted SU3 signer requires a Base64 RSA-4096 public modulus.",
                ));
            }
            signers.push(store::Signer {
                name: signer.name,
                modulus,
                added_at,
            });
        }
        let accepted = store::Bootstrap { sources, signers };
        accepted.validate().map_err(|_| {
            invalid_input(
                "Check for duplicate entries, invalid signers, or HTTPS locations \
                 with credentials, queries or fragments.",
            )
        })?;
        Ok(accepted)
    }
}

#[derive(InputObject, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[graphql(name = "I2pNameInput")]
pub(super) struct I2pNameInput {
    name: String,
    /// Complete destination in I2P Base64.
    address_base64: String,
}

impl I2pNameInput {
    pub(super) fn entry(self) -> Result<store::CheckedName> {
        let name = canonical(&self.name)?;
        if self.address_base64.len() > 524 {
            return Err(invalid_input("I2P destination too long."));
        }
        let address = DESTINATION
            .decode(self.address_base64)
            .map_err(|_| invalid_input("Invalid I2P Base64."))?;
        store::Name { name, address }.check().map_err(refused)
    }
}

pub(super) fn canonical(name: &str) -> Result<String> {
    store::canonical(name).map_err(refused)
}

/// `INVALID_INPUT`, with the refusal under `reason`.
fn refused(refusal: store::NameRefusal) -> async_graphql::Error {
    use async_graphql::ErrorExtensions;
    let (message, reason) = match refusal {
        store::NameRefusal::Name => ("Enter a local .i2p name.", I2pReason::NameInvalid),
        store::NameRefusal::Destination => {
            ("Invalid I2P destination.", I2pReason::DestinationInvalid)
        }
    };
    invalid_input(message).extend_with(|_, extensions| extensions.set("reason", reason))
}

#[derive(SimpleObject)]
#[graphql(name = "I2pNamesPage")]
pub(super) struct I2pNamesPage {
    items: Vec<I2pName>,
    more: bool,
}

#[derive(SimpleObject)]
#[graphql(name = "I2pName")]
struct I2pName {
    name: String,
    address_base64: String,
}

// What a page of names is read for.
crate::selected_field::selected_fields! {
    I2pNamesPageField of "I2pNamesPage" {
        Items => "items",
        More => "more",
    }
}

// What a name is read for beside its key.
crate::selected_field::selected_fields! {
    I2pNameField of "I2pName" {
        AddressBase64 => "addressBase64",
    }
}

pub(super) async fn read_names(
    ctx: &Context<'_>,
    after: Option<String>,
    limit: u32,
) -> Result<I2pNamesPage> {
    let after = after.as_deref().map(canonical).transpose()?;
    let after = after.as_deref();
    let limit = limit as usize;
    let items = I2pNamesPageField::Items.within(&ctx.look_ahead());
    let db = runtime(ctx)?.network.i2p_store().map_err(unavailable)?;
    if !items.exists() {
        let more = I2pNamesPageField::More.asked(&ctx.look_ahead())
            && db.more_names(after, limit).await.map_err(unavailable)?;
        return Ok(I2pNamesPage {
            items: Vec::new(),
            more,
        });
    }
    if !I2pNameField::AddressBase64.asked(&items) {
        let page = db.name_keys(after, limit).await.map_err(unavailable)?;
        return Ok(I2pNamesPage {
            items: page
                .rows
                .into_iter()
                .map(|name| I2pName {
                    name,
                    address_base64: String::new(),
                })
                .collect(),
            more: page.more,
        });
    }
    let page = db.names(after, limit).await.map_err(unavailable)?;
    Ok(I2pNamesPage {
        items: page
            .rows
            .into_iter()
            .map(|entry| I2pName {
                name: entry.name,
                address_base64: DESTINATION.encode(entry.address),
            })
            .collect(),
        more: page.more,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(url: &str) -> I2pBootstrapInput {
        I2pBootstrapInput {
            sources: vec![url.into()],
            signers: vec![I2pSignerInput {
                name: "fixture".into(),
                modulus_base64: STANDARD.encode([0x81; 512]),
            }],
        }
    }

    #[test]
    fn only_explicit_https_and_valid_public_moduli_are_accepted() {
        for invalid in [
            "file:///config",
            "/config",
            "http://seed.invalid",
            "https://role:pass@seed.invalid",
            "https://seed.invalid/?key",
        ] {
            let err = list(invalid).accepted(UnixSeconds(1)).err().unwrap();
            assert!(!err.message.contains(invalid));
        }
        let mut short = list("https://seed.invalid/");
        short.signers[0].modulus_base64.pop();
        assert!(short.accepted(UnixSeconds(1)).is_err());
        let valid = list("https://seed.invalid/")
            .accepted(UnixSeconds(1))
            .unwrap();
        assert_eq!(valid.signers[0].modulus, [0x81; 512]);
        assert_eq!(valid.sources[0].kind, store::SourceKind::Https);
    }

    #[test]
    fn local_names_require_full_destinations_in_the_i2p_alphabet() {
        let mut wire = vec![255; 391];
        wire[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
        let entry = I2pNameInput {
            name: "TEST.i2p".into(),
            address_base64: DESTINATION.encode(&wire),
        }
        .entry()
        .unwrap();
        assert_eq!(entry.name(), "test.i2p");
        assert_eq!(entry.address(), wire);
        assert!(
            I2pNameInput {
                name: "tracker.i2p".into(),
                address_base64: STANDARD.encode(wire)
            }
            .entry()
            .is_err()
        );
    }
}
