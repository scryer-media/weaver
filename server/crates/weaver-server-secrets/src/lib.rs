// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Named secrets: the store that keeps them, what links each, and the
// placeholder a text names one with. A value leaves only to what fills a
// request or runs a script with it.

pub mod address;
pub mod destination;
pub mod linked;
pub mod placeholder;
pub mod reference;
pub mod store;

pub use destination::{directs_secret, moved};
pub use linked::{KnownSecrets, LinkFault, TextFault, is_secret, linked_value};
pub use placeholder::{BraceRule, UnknownSecret};
pub use reference::{SecretEdit, SecretId, SecretRef, SecretUse, SecretUseKind};
pub use store::{
    NamedSecrets, PostProcessingSecretsQueries, Secret, SecretError, SecretInvalid, SecretUsage,
    SecretValue, SecretValues,
};
