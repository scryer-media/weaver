// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The completed files of a job's output folder, a page at a time: every
//! file the folder holds, less those the job left not whole, in path order
//! (each directory's entries by the bytes of their names, a directory's
//! files after its name and before the next entry beside it).
//!
//! A folder can hold hundreds of thousands of files, so a page never walks
//! the whole tree. The walk starts at the cursor: each directory on the
//! cursor's path is read, and the entries before the cursor in it are
//! passed over without being opened. Entry types come from the directory
//! listing; only a file the page returns is stat'ed, for its size, and none
//! where the listing said the size, as a share's does. The walk
//! stops once it has one file past the page. Symbolic links, Weaver's
//! ownership markers, the scratch folders at the top of a working folder
//! and names that are not UTF-8 are not listed.

use std::collections::HashSet;
use std::io;

use weaver_server_db::persistence::StateError;
use weaver_server_disk::store::{Cause, Disk, DiskError, EntryKind, Location};

use super::output_files::{is_ownership_marker, is_scratch_dir};

/// One completed file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedFile {
    /// The path relative to the output folder, `/`-separated.
    pub rel_path: String,
    pub size_bytes: u64,
}

/// One page of completed files, and whether more follow it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompletedFilesPage {
    pub files: Vec<CompletedFile>,
    pub more: bool,
}

/// Why a page of completed files was not read.
#[derive(Debug)]
pub enum CompletedFilesFault {
    /// The folder, or an entry of it, was not read.
    Folder(std::io::Error),
    /// Which files were left not whole was not read from the database.
    LeftOut(StateError),
}

impl std::fmt::Display for CompletedFilesFault {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Folder(error) => error.fmt(formatter),
            Self::LeftOut(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for CompletedFilesFault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Folder(error) => error.source(),
            Self::LeftOut(error) => error.source(),
        }
    }
}

impl From<std::io::Error> for CompletedFilesFault {
    fn from(error: std::io::Error) -> Self {
        Self::Folder(error)
    }
}

impl From<StateError> for CompletedFilesFault {
    fn from(error: StateError) -> Self {
        Self::LeftOut(error)
    }
}

// The fewest paths the walk gathers before it asks which were left not whole.
const LOOKAHEAD_BATCH: usize = 256;

/// The completed files under `root` after the relative path `after`, at most
/// `limit` of them. `incomplete` answers which of the paths it is given the
/// job left not whole; it is asked once per batch the walk gathers, about
/// that batch alone. A folder that is not there holds no files; a share that
/// cannot be reached is an error, never a short page.
pub fn completed_files_page(
    root: &Location,
    after: Option<&str>,
    limit: usize,
    mut incomplete: impl FnMut(Vec<String>) -> Result<HashSet<String>, StateError>,
) -> Result<CompletedFilesPage, CompletedFilesFault> {
    let Some(mut walk) = PathOrderWalk::after(root, after)? else {
        return Ok(CompletedFilesPage::default());
    };
    let mut files = Vec::with_capacity(limit.min(1024) + 1);
    while files.len() <= limit {
        // Never fewer than a batch's worth: a run of files left not whole
        // after a full page is asked about a batch at a time, not one each.
        let want = (limit + 1 - files.len()).max(LOOKAHEAD_BATCH);
        let batch: Vec<WalkedFile> = walk.by_ref().take(want).collect::<io::Result<_>>()?;
        if batch.is_empty() {
            break;
        }
        let left_out = incomplete(batch.iter().map(|file| file.rel_path.clone()).collect())?;
        for WalkedFile { rel_path, told_len } in batch {
            // One past the page is all the page needs to know more follow.
            if files.len() > limit {
                break;
            }
            if left_out.contains(&rel_path) {
                continue;
            }
            let size_bytes = match told_len {
                Some(len) => len,
                // A file gone since the listing is no longer a file of the
                // folder.
                None => match Disk::local().stat_entry_blocking(&root.join(&rel_path)) {
                    Ok(found) if found.is_plain_file() => found.len,
                    Ok(_) | Err(_) => continue,
                },
            };
            files.push(CompletedFile {
                rel_path,
                size_bytes,
            });
        }
    }
    let more = files.len() > limit;
    files.truncate(limit);
    Ok(CompletedFilesPage { files, more })
}

/// The files under a folder in path order, from a place in it.
struct PathOrderWalk {
    root: Location,
    open: Vec<Level>,
}

// One file the walk comes to: its path relative to the root, and its size
// where the listing said it.
struct WalkedFile {
    rel_path: String,
    told_len: Option<u64>,
}

// One directory the walk is in: its path relative to the root, its entries
// in order, and the next to take.
struct Level {
    rel: String,
    entries: Vec<Entry>,
    next: usize,
}

struct Entry {
    name: String,
    dir: bool,
    told_len: Option<u64>,
}

impl PathOrderWalk {
    /// The walk of `root` from the first file after `after`, or from the
    /// start. `None` when `root` is not a directory.
    fn after(root: &Location, after: Option<&str>) -> io::Result<Option<Self>> {
        let entries = match read_sorted(root, true) {
            Ok(entries) => entries,
            Err(error)
                if matches!(
                    error.cause(),
                    Cause::NotFound | Cause::Other(io::ErrorKind::NotADirectory)
                ) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let mut walk = Self {
            root: root.clone(),
            open: Vec::new(),
        };
        let cursor: Vec<&str> = after
            .map(|after| after.split('/').filter(|part| !part.is_empty()).collect())
            .unwrap_or_default();
        let mut level = Level {
            rel: String::new(),
            entries,
            next: 0,
        };
        // Down the cursor's path: in each directory on it, start past what
        // comes before it, and open the next directory on it.
        for (depth, part) in cursor.iter().enumerate() {
            let at = level
                .entries
                .partition_point(|entry| entry.name.as_str() < *part);
            let last = depth + 1 == cursor.len();
            let named = level.entries.get(at).filter(|entry| entry.name == *part);
            match named {
                // A directory the cursor runs through: the walk goes on
                // inside it, then after it.
                Some(entry) if entry.dir && !last => {
                    let rel = join(&level.rel, &entry.name);
                    level.next = at + 1;
                    walk.open.push(level);
                    level = Level {
                        rel: rel.clone(),
                        entries: read_inner(&walk.root.join(&rel))?,
                        next: 0,
                    };
                }
                // A directory where the cursor named a file: what it holds
                // comes after the cursor.
                Some(entry) if entry.dir => {
                    level.next = at;
                    break;
                }
                // The file the cursor names, or one on its path: after it.
                Some(_) => {
                    level.next = at + 1;
                    break;
                }
                None => {
                    level.next = at;
                    break;
                }
            }
        }
        walk.open.push(level);
        Ok(Some(walk))
    }
}

impl Iterator for PathOrderWalk {
    type Item = io::Result<WalkedFile>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let level = self.open.last_mut()?;
            let Some(entry) = level.entries.get(level.next) else {
                self.open.pop();
                continue;
            };
            level.next += 1;
            let rel = join(&level.rel, &entry.name);
            if entry.dir {
                let entries = match read_inner(&self.root.join(&rel)) {
                    Ok(entries) => entries,
                    Err(error) => return Some(Err(error)),
                };
                self.open.push(Level {
                    rel,
                    entries,
                    next: 0,
                });
                continue;
            }
            return Some(Ok(WalkedFile {
                rel_path: rel,
                told_len: entry.told_len,
            }));
        }
    }
}

fn join(dir: &str, name: &str) -> String {
    if dir.is_empty() {
        name.to_string()
    } else {
        format!("{dir}/{name}")
    }
}

// A directory below the top. One that cannot be read holds nothing to list,
// unless its share is away: then what it holds is not known.
fn read_inner(dir: &Location) -> io::Result<Vec<Entry>> {
    match read_sorted(dir, false) {
        Ok(entries) => Ok(entries),
        Err(error) if error.cause() == Cause::Offline => Err(error.into()),
        Err(_) => Ok(Vec::new()),
    }
}

// A directory's files and directories, by the bytes of their names. The
// type comes from the listing; nothing is stat'ed. At the `top` of the
// folder the job's scratch folders are passed over.
fn read_sorted(dir: &Location, top: bool) -> Result<Vec<Entry>, DiskError> {
    let mut entries = Vec::new();
    for entry in Disk::local().list_blocking(dir)? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) if error.cause() == Cause::Offline => return Err(error),
            Err(_) => continue,
        };
        let told_len = entry.told().map(|stat| stat.len);
        let folder = match entry.kind_blocking() {
            Ok(EntryKind::File) => false,
            Ok(EntryKind::Folder) => true,
            Ok(EntryKind::Link | EntryKind::Other) | Err(_) => continue,
        };
        let Ok(name) = entry.name().into_owned().into_string() else {
            continue;
        };
        if !folder && is_ownership_marker(&name) {
            continue;
        }
        if top && folder && is_scratch_dir(&name) {
            continue;
        }
        entries.push(Entry {
            name,
            dir: folder,
            told_len,
        });
    }
    entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn write(root: &Path, rel: &str, bytes: usize) {
        let path = root.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, vec![b'x'; bytes]).unwrap();
    }

    fn none(_: Vec<String>) -> Result<HashSet<String>, StateError> {
        Ok(HashSet::new())
    }

    fn paths(page: &CompletedFilesPage) -> Vec<&str> {
        page.files
            .iter()
            .map(|file| file.rel_path.as_str())
            .collect()
    }

    fn tree() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(root, "b.mkv", 3);
        write(root, "a.nfo", 1);
        write(root, "Sub/x.srt", 2);
        write(root, "Sub/deeper/y.srt", 2);
        write(root, "z/last.mkv", 5);
        write(
            root,
            weaver_server_jobs::jobs::dir_markers::OUTPUT_DIR_MARKER,
            1,
        );
        dir
    }

    #[test]
    fn pages_follow_path_order_and_resume_at_the_cursor() {
        let dir = tree();
        let all = completed_files_page(&Location::local(dir.path()), None, 100, none).unwrap();
        assert_eq!(
            paths(&all),
            [
                "Sub/deeper/y.srt",
                "Sub/x.srt",
                "a.nfo",
                "b.mkv",
                "z/last.mkv"
            ]
        );
        assert!(!all.more);
        assert_eq!(all.files[4].size_bytes, 5);

        let mut seen = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page =
                completed_files_page(&Location::local(dir.path()), after.as_deref(), 2, none)
                    .unwrap();
            seen.extend(page.files.iter().map(|file| file.rel_path.clone()));
            if !page.more {
                break;
            }
            after = page.files.last().map(|file| file.rel_path.clone());
        }
        assert_eq!(seen, paths(&all));
    }

    // The scratch folders at the top of a working folder are not listed,
    // from the start or from a cursor; one further down is the release's.
    #[test]
    fn scratch_folders_at_the_top_are_not_listed() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), ".weaver-cache/run/block", 1);
        write(dir.path(), ".weaver-chunks/graph-envelope-2-0", 1);
        write(dir.path(), "a.mkv", 1);
        write(dir.path(), "extras/.weaver-chunks/kept.bin", 1);

        let all = completed_files_page(&Location::local(dir.path()), None, 100, none).unwrap();
        assert_eq!(paths(&all), ["a.mkv", "extras/.weaver-chunks/kept.bin"]);
        let rest = completed_files_page(
            &Location::local(dir.path()),
            Some(".weaver-cache/run/block"),
            100,
            none,
        )
        .unwrap();
        assert_eq!(paths(&rest), ["a.mkv", "extras/.weaver-chunks/kept.bin"]);
    }

    #[test]
    fn files_left_not_whole_are_left_out_and_the_page_still_fills() {
        let dir = tree();
        let mut asked = Vec::new();
        let page = completed_files_page(&Location::local(dir.path()), None, 3, |batch| {
            asked.push(batch.len());
            Ok(batch
                .into_iter()
                .filter(|path| path.starts_with("Sub/"))
                .collect())
        })
        .unwrap();
        assert_eq!(paths(&page), ["a.nfo", "b.mkv", "z/last.mkv"]);
        assert!(!page.more);
        // The whole folder fits one batch: it is asked about once.
        assert_eq!(asked, [5]);
    }

    // A full page followed by a long run of files left not whole asks about
    // them a batch at a time, never one each.
    #[test]
    fn a_run_of_files_left_not_whole_is_asked_about_in_batches() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.mkv"), b"x").unwrap();
        let run = 4 * LOOKAHEAD_BATCH + 1;
        for at in 0..run {
            std::fs::write(dir.path().join(format!("b{at:05}.part")), b"x").unwrap();
        }
        let mut asked = Vec::new();
        let page = completed_files_page(&Location::local(dir.path()), None, 1, |batch| {
            asked.push(batch.len());
            Ok(batch
                .into_iter()
                .filter(|path| path.ends_with(".part"))
                .collect())
        })
        .unwrap();
        assert_eq!(paths(&page), ["a.mkv"]);
        assert!(!page.more);
        assert_eq!(asked.iter().sum::<usize>(), run + 1);
        assert_eq!(asked.len(), (run + 1).div_ceil(LOOKAHEAD_BATCH));
    }

    #[test]
    fn a_cursor_skips_whole_directories_before_it() {
        let dir = tree();
        let page =
            completed_files_page(&Location::local(dir.path()), Some("a.nfo"), 10, none).unwrap();
        assert_eq!(paths(&page), ["b.mkv", "z/last.mkv"]);
        let page = completed_files_page(
            &Location::local(dir.path()),
            Some("Sub/deeper/y.srt"),
            10,
            none,
        )
        .unwrap();
        assert_eq!(paths(&page), ["Sub/x.srt", "a.nfo", "b.mkv", "z/last.mkv"]);
        // A cursor naming a file that is gone resumes where it would be.
        let page = completed_files_page(&Location::local(dir.path()), Some("Sub/w.srt"), 10, none)
            .unwrap();
        assert_eq!(paths(&page), ["Sub/x.srt", "a.nfo", "b.mkv", "z/last.mkv"]);
    }

    #[test]
    fn a_missing_folder_holds_no_files() {
        let dir = tempfile::tempdir().unwrap();
        let page = completed_files_page(&Location::local(dir.path().join("gone")), None, 10, none)
            .unwrap();
        assert_eq!(page, CompletedFilesPage::default());
    }

    #[cfg(unix)]
    #[test]
    fn symbolic_links_are_not_listed() {
        let dir = tree();
        std::os::unix::fs::symlink(dir.path().join("b.mkv"), dir.path().join("c.mkv")).unwrap();
        let page =
            completed_files_page(&Location::local(dir.path()), Some("b.mkv"), 10, none).unwrap();
        assert_eq!(paths(&page), ["z/last.mkv"]);
    }

    use weaver_server_disk::store::test_shares::TestShare;

    fn put(root: &Location, rel: &str, bytes: usize) {
        let at = root.join(rel);
        let disk = Disk::local();
        disk.create_dir_all_blocking(&at.parent().unwrap()).unwrap();
        disk.write_blocking(&at, &vec![b'x'; bytes]).unwrap();
    }

    // The files of one folder, all at once and a page at a time.
    fn a_folder_is_paged(root: &Location) {
        put(root, "b.mkv", 3);
        put(root, "Sub/deeper/y.srt", 2);
        put(root, "Sub/x.srt", 4);
        put(root, ".weaver-cache/run/block", 1);
        put(root, "z/last.mkv", 5);
        put(
            root,
            weaver_server_jobs::jobs::dir_markers::OUTPUT_DIR_MARKER,
            1,
        );
        let all = completed_files_page(root, None, 100, none).unwrap();
        let sizes: Vec<_> = all.files.iter().map(|file| file.size_bytes).collect();
        assert_eq!(
            paths(&all),
            ["Sub/deeper/y.srt", "Sub/x.srt", "b.mkv", "z/last.mkv"]
        );
        assert_eq!(sizes, [2, 4, 3, 5]);
        let mut seen = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = completed_files_page(root, after.as_deref(), 1, none).unwrap();
            after = page.files.last().map(|file| file.rel_path.clone());
            seen.extend(page.files);
            if !page.more {
                break;
            }
        }
        assert_eq!(seen, all.files);
        let gone = completed_files_page(&root.join("gone"), None, 10, none).unwrap();
        assert_eq!(gone, CompletedFilesPage::default());
    }

    #[test]
    fn a_local_folder_is_paged() {
        let dir = tempfile::tempdir().unwrap();
        a_folder_is_paged(&Location::local(dir.path()));
    }

    // Once the share is away its folder is not an empty one.
    #[test]
    fn a_folder_on_a_share_is_paged() {
        let share = TestShare::installed(1 << 20);
        let root = share.root().join("complete/lantern");
        a_folder_is_paged(&root);

        share.memory().drop_after(0, 0);
        Disk::local()
            .write_blocking(&root.join("c.mkv"), b"x")
            .unwrap_err();
        let Err(CompletedFilesFault::Folder(away)) = completed_files_page(&root, None, 10, none)
        else {
            panic!("the folder is out of reach");
        };
        assert_eq!(DiskError::from(away).cause(), Cause::Offline);
    }
}
