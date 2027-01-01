// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

pub mod auth;
pub mod context;
pub mod observability;
pub mod refusal_code;
pub mod release_display;
pub mod scalars;
pub mod scheduled_resume;
pub mod secret_text;
pub mod selected_field;
pub mod wire_word;
