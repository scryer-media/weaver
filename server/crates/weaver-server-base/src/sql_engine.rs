// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::closed_words::{closed_words, serialize_as_word};

closed_words! {
    // The database engine the store runs on.
    SqlEngine {
        Sqlite => "sqlite",
        Postgres => "postgres",
    }
}
serialize_as_word!(SqlEngine);
