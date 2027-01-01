// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The I2P names in effect, and the operator's edits of them.

use super::*;
use base64::Engine;
use graphql_turbo::{InputObject, SimpleObject};
use weaver_i2p_router::names::BASE64 as DESTINATION;
use weaver_server_core::proxies::i2p_list::name_entry;

#[derive(InputObject)]
#[graphql(name = "I2pNameInput")]
pub(super) struct I2pNameInput {
    name: String,
    /// Complete destination in I2P Base64.
    address_base64: String,
}

impl I2pNameInput {
    pub(super) fn entry(self) -> Result<store::CheckedName> {
        name_entry(self.name, &self.address_base64).map_err(refused)
    }
}

pub(super) fn canonical(name: &str) -> Result<String> {
    store::canonical(name).map_err(refused)
}

/// `INVALID_INPUT`, with the refusal under `reason`.
pub(super) fn refused(refusal: store::NameRefusal) -> graphql_turbo::Error {
    use graphql_turbo::ErrorExtensions;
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

// What a name is read for beside its key.
weaver_server_api_core::selected_field::selected_fields! {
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
    let items = ctx.look_ahead().field("items");
    let runtime = runtime(ctx)?;
    let db = runtime.network.i2p_store().map_err(unavailable)?;
    let lists = runtime.network.i2p_lists();
    if !I2pNameField::AddressBase64.asked(&items) {
        let page = lists.name_keys(&db, after, limit).await;
        let page = page.map_err(unavailable)?;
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
    let page = lists.names(&db, after, limit).await;
    let page = page.map_err(unavailable)?;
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
                address_base64: base64::engine::general_purpose::STANDARD.encode(wire)
            }
            .entry()
            .is_err()
        );
    }
}
