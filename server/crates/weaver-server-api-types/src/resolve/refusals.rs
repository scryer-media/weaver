// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_api_core::auth::graphql_error;
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_core::jobs::Protocol;
use weaver_server_core::jobs::class::{AddRefusal, RefusalReason};

/// The GraphQL error of an add a class refused: the one mapping of every
/// refusal to its code.
pub fn add_refusal_error(protocol: Protocol, refusal: AddRefusal) -> graphql_turbo::Error {
    let code = match refusal.reason {
        RefusalReason::Invalid => RefusalCode::InvalidInput,
        RefusalReason::Refused
        | RefusalReason::Removing
        | RefusalReason::FilesLeaving
        | RefusalReason::NoIntake => RefusalCode::Refused,
        RefusalReason::Duplicate(_) => RefusalCode::Duplicate,
        RefusalReason::NoNetwork => RefusalCode::NoNetwork,
        RefusalReason::State => RefusalCode::Internal,
        RefusalReason::Off | RefusalReason::Unavailable | RefusalReason::NotRunning => {
            RefusalCode::Disabled(protocol.names().disabled_code)
        }
    };
    graphql_error(code, refusal.text)
}
