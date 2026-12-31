// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The named secrets, kept by their own crate: an instance's input is one of
// the things that link them.

pub use weaver_server_secrets::store::{
    PostProcessingSecretsQueries, Secret, SecretError, SecretRef, SecretUsage, SecretUse,
    SecretUseKind, secrets_exist_tx,
};
