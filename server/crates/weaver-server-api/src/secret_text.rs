// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How the API refuses a text of the operator's for the named secrets it
// links, or for the host an address names: one set of reasons, wherever the
// text is saved or used.

use graphql_turbo::{Context, Error, ErrorExtensions, Result};
use weaver_server_core::Database;
use weaver_server_core::proxies::I2pAddressFault;
use weaver_server_core::secrets::address::{self, AddressFault, LinkedAddress, Parts};
use weaver_server_core::secrets::{PostProcessingSecretsQueries, directs_secret, moved};
use weaver_server_core::settings::BlocklistSource;

use crate::auth::{invalid_input, require_fresh_admin};
use crate::observability::{spawn_blocking_with, state_error};

// Why a text is refused with `INVALID_INPUT` for the named secrets it links,
// or an address for the route it would be asked on, given under `reason`.
crate::wire_word::wire_words! {
    SecretTextReason {
        UrlInvalid => "URL_INVALID",
        SecretMisplaced => "SECRET_MISPLACED",
        SecretUnknown => "SECRET_UNKNOWN",
        SecretInvalid => "SECRET_INVALID",
        I2pHostOffI2p => "I2P_HOST_OFF_I2P",
        OtherHostOnI2p => "OTHER_HOST_ON_I2P",
        HttpsOnI2p => "HTTPS_ON_I2P",
    }
}

impl From<I2pAddressFault> for SecretTextReason {
    fn from(fault: I2pAddressFault) -> Self {
        match fault {
            I2pAddressFault::HostOffI2p => Self::I2pHostOffI2p,
            I2pAddressFault::OtherHostOnI2p => Self::OtherHostOnI2p,
            I2pAddressFault::HttpsOnI2p => Self::HttpsOnI2p,
        }
    }
}

impl SecretTextReason {
    pub(crate) fn refusal(self) -> Error {
        let message = match self {
            Self::UrlInvalid => "the URL is none, whatever the secrets it links hold",
            Self::SecretMisplaced => {
                "the URL can link a secret in its path and its query, and nowhere else"
            }
            Self::SecretUnknown => "there is no such secret to link",
            Self::SecretInvalid => {
                "a secret it links is too long, holds a control character or does not open"
            }
            Self::I2pHostOffI2p => {
                "the URL names an I2P host, and the route does not end at an I2P proxy"
            }
            Self::OtherHostOnI2p => "the route ends at an I2P proxy, and the URL names no I2P host",
            Self::HttpsOnI2p => "an I2P host is reached over http, not https",
        };
        invalid_input(message).extend_with(|_, extensions| extensions.set("reason", self))
    }

    // The refusal, for the secret of `name`.
    pub(crate) fn refusal_of(self, name: &str) -> Error {
        self.refusal()
            .extend_with(|_, extensions| extensions.set("name", name))
    }
}

// The refusal of an address for its secrets, with the name of the one at
// fault.
pub(crate) fn address_refusal(fault: AddressFault) -> Error {
    match fault {
        AddressFault::Url => SecretTextReason::UrlInvalid.refusal(),
        AddressFault::Misplaced => SecretTextReason::SecretMisplaced.refusal(),
        AddressFault::Unknown(name) => SecretTextReason::SecretUnknown.refusal_of(&name),
        AddressFault::Unusable(name) => SecretTextReason::SecretInvalid.refusal_of(&name),
    }
}

// `address`, which may link secrets in its path and query, checked with what
// they hold now.
pub(crate) fn linked_address(db: &Database, address: &str) -> Result<LinkedAddress> {
    LinkedAddress::read(db, address, Parts::PathAndQuery)
        .map_err(state_error)?
        .map_err(address_refusal)
}

// A stored IP filter address or path as the operator edits it.
pub(crate) async fn shown_blocklist(ctx: &Context<'_>, blocklist: &str) -> Result<String> {
    let secrets = BlocklistSource::secrets(blocklist);
    if secrets.is_empty() {
        return Ok(blocklist.to_owned());
    }
    let db = ctx.data::<Database>()?.clone();
    let names = spawn_blocking_with(move || db.secret_names(&secrets), state_error).await?;
    Ok(address::shown(blocklist, &names))
}

// The IP filter address or path `asked` for over `saved`, as it is stored. An
// address that links a secret `saved` did not, or that links one and is asked
// elsewhere, needs the recent password check.
pub(crate) async fn stored_blocklist(
    ctx: &Context<'_>,
    saved: Option<&str>,
    asked: &str,
) -> Result<String> {
    let asked = asked.trim();
    if !BlocklistSource::links_secret(asked) {
        return Ok(asked.to_owned());
    }
    let (db, address) = (ctx.data::<Database>()?.clone(), asked.to_owned());
    let linked = spawn_blocking_with(move || linked_address(&db, &address), |error| error).await?;
    let before = saved.map(BlocklistSource::secrets).unwrap_or_default();
    let elsewhere = saved.is_none_or(|saved| moved(saved, &linked.stored));
    if directs_secret(&before, &linked.secrets, elsewhere) {
        require_fresh_admin(ctx).await?;
    }
    Ok(linked.stored)
}
