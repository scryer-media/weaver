// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Every bound of a webhook and of its deliveries, in one place. Those of a
// template, a header and a signing secret are the message crate's.

use std::time::Duration;

/// The most webhooks kept.
pub const MAX_WEBHOOKS: u32 = 100;
/// The most characters of a webhook's name.
pub const MAX_NAME_CHARS: usize = 200;
/// The most bytes of a webhook's address, as it is written.
pub const MAX_ADDRESS_BYTES: usize = 8 * 1024;
/// The most bytes of a Basic user name, and of its password.
pub const MAX_USERNAME_BYTES: usize = 256;
pub const MAX_PASSWORD_BYTES: usize = 1024;
/// The most feeds offered as a route.
pub const MAX_ROUTES_OFFERED: u32 = 1_000;

/// The most bytes of an address, and of a body, once the facts are in it.
pub const MAX_SENT_ADDRESS_BYTES: usize = 16 * 1024;
pub const MAX_BODY_BYTES: usize = 1024 * 1024;

/// How long a receiver has to answer once its route has connected.
pub const SEND_TIMEOUT: Duration = Duration::from_secs(30);
/// How many deliveries are under way at once, each for another webhook.
pub const DELIVERIES_AT_ONCE: usize = 8;

/// How many tries a delivery has. One its route could not carry is not one.
pub const MAX_ATTEMPTS: u32 = 5;
/// How long after each failed try the next is made.
pub const RETRY_AFTER: [Duration; MAX_ATTEMPTS as usize - 1] = [
    Duration::from_secs(10),
    Duration::from_secs(60),
    Duration::from_secs(5 * 60),
    Duration::from_secs(15 * 60),
];
/// The longest a receiver's `Retry-After` puts a try off.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(60 * 60);
/// How long a delivery its route cannot carry waits before it is tried again.
pub const ROUTE_RETRY_AFTER: Duration = Duration::from_secs(60);
/// How long a delivery may be owed.
pub const MAX_OWED_FOR: Duration = Duration::from_secs(24 * 60 * 60);
/// How many deliveries one webhook may be owed.
pub const MAX_OWED: u32 = 1_000;
