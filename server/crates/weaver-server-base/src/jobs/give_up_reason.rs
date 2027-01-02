// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

crate::closed_words::closed_words! {
    // Why an archive was given up on as an archive, without the sizes or the
    // volume the graph's own reason carries.
    GiveUpReason {
        Compressed => "compressed",
        TailUnreachable => "tail_unreachable",
        EncryptedHeader => "encrypted_header",
        Encrypted => "encrypted",
        UnboundedEntry => "unbounded_entry",
        NotAFile => "not_a_file",
        Unrepairable => "unrepairable",
        FirstBytesLost => "first_bytes_lost",
        HoldsBreached => "holds_breached",
        Unsupported => "unsupported",
        Unmapped => "unmapped",
        Unfound => "unfound",
        TooDeep => "too_deep",
        InvalidArchive => "invalid_archive",
        Scattered => "scattered",
        TooLarge => "too_large",
        OverMachine => "over_machine",
        Packed => "packed",
        TooMany => "too_many",
    }
}

crate::closed_words::closed_words! {
    // Why a recovery set bound no file.
    UnusedSetReason {
        NoSet => "no_set",
        Undescribed => "undescribed",
        Unreadable => "unreadable",
        TooLarge => "too_large",
        Unmatched => "unmatched",
    }
}
