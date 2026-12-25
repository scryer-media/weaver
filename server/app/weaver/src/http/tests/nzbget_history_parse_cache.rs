// SPDX-License-Identifier: GPL-3.0-or-later

use super::super::nzbget::HistoryParseCache;
use super::nzbget_history_row;

fn parsed(name: &str) -> weaver_server_api::HistoryItem {
    let mut row = nzbget_history_row(
        7,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
        1_700_000_100,
        None,
    );
    row.name = name.to_string();
    weaver_server_api::history_item_from_row(&row, None)
}

// A poll that read its rows before an edit does not put the old parse back
// after the edit forgot it; the next poll's parse is kept.
#[test]
fn a_poll_that_read_before_an_edit_does_not_store_its_parse() {
    let mut cache = HistoryParseCache::default();
    let before = parsed("Before");
    let read_at = cache.edits();
    cache.store(read_at, 7, 1_700_000_100, &before);
    assert_eq!(cache.get(7, 1_700_000_100), Some(before.clone()));

    // A poll reads its rows; an edit lands and forgets job 7; the poll then
    // goes to store what it parsed from the row it read before the edit.
    let poll_read_at = cache.edits();
    cache.forget(7);
    cache.store(poll_read_at, 7, 1_700_000_100, &before);
    assert_eq!(cache.get(7, 1_700_000_100), None);

    // A poll that reads after the edit stores its parse.
    let after = parsed("After");
    let read_at = cache.edits();
    cache.store(read_at, 7, 1_700_000_100, &after);
    assert_eq!(cache.get(7, 1_700_000_100), Some(after));
    // A different completion time is not the kept parse.
    assert_eq!(cache.get(7, 1_700_000_200), None);
}
