// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Test builds only: doubles and probes the job tests set on an archive by
// its path in staging, and the tee's own cases.

use std::path::PathBuf;
use std::sync::Arc;

use super::*;
use crate::files::local_files::LocalFiles;
use crate::geometry::MIN_ARTICLE_BYTES;
use crate::job::tests::{bytes, dir};

type Hook = Arc<dyn Fn() + Send + Sync>;

static NO_ROOM: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());
static TEED: Mutex<Vec<(PathBuf, usize)>> = Mutex::new(Vec::new());
static AFTER_CHUNK: Mutex<Vec<(PathBuf, Hook)>> = Mutex::new(Vec::new());

// The archive at `path` finds no room in the buffer while its stored
// members are written: every part is posted from staging.
pub(crate) fn set_no_room(path: PathBuf) {
    NO_ROOM
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(path);
}

pub(crate) fn no_room(path: &Path) -> bool {
    NO_ROOM
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|found| found == path)
}

// The archive at `path` was written with `count` parts shipped as written.
pub(crate) fn teed(path: &Path, count: usize) {
    TEED.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((path.to_path_buf(), count));
}

// How many parts each write of the archive at `path` shipped as written.
pub(crate) fn teed_of(path: &Path) -> Vec<usize> {
    TEED.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter(|(found, _)| found == path)
        .map(|(_, count)| *count)
        .collect()
}

// Run `hook` on the archive worker after each chunk of a stored member of
// the archive at `path` is written.
pub(crate) fn on_chunk(path: PathBuf, hook: Hook) {
    AFTER_CHUNK
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((path, hook));
}

pub(crate) fn after_chunk(path: &Path) {
    let hook = AFTER_CHUNK
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(found, _)| found == path)
        .map(|(_, hook)| Arc::clone(hook));
    if let Some(hook) = hook {
        hook();
    }
}

// The tee ships each whole part before `end` but the first and the last,
// with the bytes written, however the writes fall; a part is not gathered
// across a seek.
#[test]
fn the_tee_ships_each_whole_middle_part_before_the_coded_folders() {
    let article = MIN_ARTICLE_BYTES;
    let parts = FileParts::new(6 * article, article).unwrap();
    let data = bytes((6 * article) as usize, 21);
    let root = dir("tee");
    let path = root.0.join("tee.bin");
    let shipped: RefCell<Vec<(u32, Vec<u8>)>> = RefCell::new(Vec::new());
    let write = |seek_inside: bool| {
        shipped.borrow_mut().clear();
        let shared = Rc::new(RefCell::new(Some(TeeParts {
            parts: parts.clone(),
            end: 4 * article + 10,
            buf: Vec::new(),
            part: None,
            ship: Box::new(|part, raw: &[u8]| {
                shipped.borrow_mut().push((part, raw.to_vec()));
                true
            }),
        })));
        let mut tee = Tee {
            file: {
                let file = LocalFiles::anywhere().open_to_write(&path).unwrap();
                file.set_len(0).unwrap();
                Cursor::new(file)
            },
            pos: 0,
            parts: Rc::clone(&shared),
        };
        // 132,000 falls inside part 2.
        let mut at = 0usize;
        for chunk in data.chunks(1_000) {
            if seek_inside && at == 132_000 {
                // Away and back: part 2 is not gathered from here.
                tee.seek(SeekFrom::Start(0)).unwrap();
                tee.seek(SeekFrom::Start(at as u64)).unwrap();
            }
            tee.write_all(chunk).unwrap();
            at += chunk.len();
        }
    };
    let range = |part: u32| {
        let range = parts.range(part);
        data[range.start as usize..range.end as usize].to_vec()
    };
    write(false);
    assert_eq!(
        *shipped.borrow(),
        [(1, range(1)), (2, range(2)), (3, range(3))]
    );
    write(true);
    assert_eq!(*shipped.borrow(), [(1, range(1)), (3, range(3))]);
}

// A ship that says stop ends the tee: nothing more is gathered.
#[test]
fn the_tee_stops_when_its_ship_does() {
    let article = MIN_ARTICLE_BYTES;
    let parts = FileParts::new(6 * article, article).unwrap();
    let data = bytes((6 * article) as usize, 22);
    let calls = Cell::new(0);
    let mut tee = TeeParts {
        parts,
        end: 6 * article,
        buf: Vec::new(),
        part: None,
        ship: Box::new(|_, _: &[u8]| {
            calls.set(calls.get() + 1);
            false
        }),
    };
    assert!(!tee.take(0, &data));
    assert_eq!(calls.get(), 1);
}
