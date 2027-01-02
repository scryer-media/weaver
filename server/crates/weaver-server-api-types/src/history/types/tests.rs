// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

#[test]
fn a_timeline_subject_is_the_text_it_was_before() {
    for volume_index in [None, Some(usize::MAX)] {
        let text = encode_timeline_member_subject("set \"1\"", "\u{e9}\n.mkv", volume_index);
        let subject = decode_timeline_member_subject(text.as_deref()).unwrap();
        assert_eq!(text, serde_json::to_string(&subject).ok());
    }
}
