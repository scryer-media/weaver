// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::closed_words::{closed_words, serialize_as_word};

closed_words! {
    // Classifies the submitting boundary without making external transport
    // text an untyped policy input.
    SubmissionOrigin {
        Api => "api",
        NzbGet => "nzbget",
        Rss => "rss",
        WatchFolder => "watch-folder",
        Cli => "cli",
        InternalRedownload => "internal-redownload",
        Recovery => "recovery",
    }
}
serialize_as_word!(SubmissionOrigin);

impl SubmissionOrigin {
    pub const fn bypasses_duplicate_policy(&self) -> bool {
        matches!(self, Self::InternalRedownload | Self::Recovery)
    }
}
