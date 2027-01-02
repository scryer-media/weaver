// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

pub mod categories;
pub mod client_import;
pub mod post_processing;
pub mod rules;
pub mod script_runtimes;
pub mod settings;
pub mod webhooks;
