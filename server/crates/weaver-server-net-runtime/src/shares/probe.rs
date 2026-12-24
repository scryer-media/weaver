// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Tests a saved share: how much room it has, and whether a job's files could
// be written where the categories send them.

use std::collections::{BTreeSet, HashSet};
use std::fmt::Write as _;

use smb_share::{EntryKind, Listing, NamePolicy, Share, ShareError, ShareName, SharePath, Space};
use tracing::debug;

// What the file a test writes is named, before 16 random bytes in hex.
const TEST_FILE_PREFIX: &str = ".weaver-write-test-";
const TEST_FILE_SUFFIX: usize = 32;
// The most folders one test writes in.
const MAX_TESTED_FOLDERS: usize = 32;
// How far into a folder a file an earlier test left is looked for.
const MAX_LISTED_ENTRIES: usize = 10_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShareTestRefused {
    // The share answers, and the account may not write in this folder, one of
    // those asked for, relative to the share: the root has no names.
    WriteRefused { folder: SharePath },
    Share(ShareError),
    // The system gave no random bytes to name the file by.
    NoRandomness,
}

impl From<ShareError> for ShareTestRefused {
    fn from(error: ShareError) -> Self {
        Self::Share(error)
    }
}

// Asks for the share's room, then writes and removes one small file in each
// of `folders`, or in the share's root when there are none. No folder is made:
// where one is missing, the nearest above it is written in.
//
// cancel: a file being written may stay. The next test of its folder removes
// it.
pub async fn test_share(
    share: &Share,
    folders: &BTreeSet<String>,
) -> Result<Space, ShareTestRefused> {
    let space = share.free_space().await?;
    let root = String::new();
    let mut tested = HashSet::new();
    let folders = folders
        .iter()
        .chain(folders.is_empty().then_some(&root))
        .take(MAX_TESTED_FOLDERS);
    for folder in folders {
        let asked =
            SharePath::parse(folder, NamePolicy::Refuse).map_err(ShareError::NameInvalid)?;
        let (folder, listing) = nearest(share, asked.clone()).await?;
        if tested.contains(&folder) {
            continue;
        }
        if let Some(listing) = listing {
            sweep(share, &folder, listing).await;
        }
        write_in(share, &folder, &asked).await?;
        tested.insert(folder);
    }
    Ok(space)
}

// The folder, or the nearest above it that is there, with its listing. An
// account may write where it may not list, so a listing that is denied is no
// answer yet.
async fn nearest(
    share: &Share,
    mut folder: SharePath,
) -> Result<(SharePath, Option<Listing>), ShareError> {
    loop {
        match share.list(&folder).await {
            Ok(listing) => return Ok((folder, Some(listing))),
            Err(ShareError::AccessDenied) => return Ok((folder, None)),
            Err(ShareError::NotFound) => {
                folder = folder.parent().ok_or(ShareError::NotFound)?;
            }
            Err(error) => return Err(error),
        }
    }
}

fn is_test_file(name: &ShareName) -> bool {
    name.as_str()
        .strip_prefix(TEST_FILE_PREFIX)
        .is_some_and(|suffix| {
            suffix.len() == TEST_FILE_SUFFIX
                && suffix
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        })
}

// Removes what an interrupted test left. A share that does not let it, or is
// lost meanwhile, answers so again when the file is written.
async fn sweep(share: &Share, folder: &SharePath, mut listing: Listing) {
    let mut left = Vec::new();
    let mut listed = 0;
    while listed < MAX_LISTED_ENTRIES {
        match listing.next_batch().await {
            Ok(Some(batch)) => {
                listed += batch.len();
                left.extend(
                    batch
                        .into_iter()
                        .filter(|entry| entry.kind == EntryKind::File && is_test_file(&entry.name))
                        .map(|entry| entry.name),
                );
            }
            Ok(None) => break,
            Err(error) => {
                debug!(%error, "a tested folder of a share could not be listed");
                break;
            }
        }
    }
    drop(listing);
    for name in left {
        if let Err(error) = share.remove_file(&folder.join(&name)).await {
            debug!(%error, "a file an earlier test left on a share was not removed");
        }
    }
}

// Writes a small file in `folder` and removes it, for the folder asked for.
async fn write_in(
    share: &Share,
    folder: &SharePath,
    asked: &SharePath,
) -> Result<(), ShareTestRefused> {
    let mut random = [0u8; TEST_FILE_SUFFIX / 2];
    getrandom::fill(&mut random).map_err(|_| ShareTestRefused::NoRandomness)?;
    let mut name = TEST_FILE_PREFIX.to_string();
    for byte in random {
        // Writing to a string does not fail.
        let _ = write!(name, "{byte:02x}");
    }
    let name = ShareName::new(&name, NamePolicy::Refuse).map_err(ShareError::NameInvalid)?;
    let file = folder.join(&name);
    let refused = |error| match error {
        ShareError::AccessDenied | ShareError::ReadOnly => ShareTestRefused::WriteRefused {
            folder: asked.clone(),
        },
        error => ShareTestRefused::Share(error),
    };
    // A write that fails removes its file itself.
    share.write_small(&file, b"weaver").await.map_err(refused)?;
    match share.remove_file(&file).await {
        // Another test of the share may have removed it first.
        Ok(()) | Err(ShareError::NotFound) => Ok(()),
        Err(error) => Err(refused(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use smb_share::MemoryShare;

    fn path(path: &str) -> SharePath {
        SharePath::parse(path, NamePolicy::Refuse).unwrap()
    }

    fn folders<const N: usize>(folders: [&str; N]) -> BTreeSet<String> {
        folders.into_iter().map(str::to_string).collect()
    }

    fn names(memory: &MemoryShare, dir: &str) -> Vec<String> {
        memory
            .names(&path(dir))
            .unwrap()
            .iter()
            .map(|name| name.as_str().to_string())
            .collect()
    }

    fn leftover() -> String {
        format!(".weaver-write-test-{}", "0a".repeat(16))
    }

    #[tokio::test]
    async fn a_share_that_takes_a_file_answers_its_room_and_keeps_nothing() {
        let memory = MemoryShare::new(1 << 20);
        let share = memory.share();
        share.create_dir_all(&path("library/tv")).await.unwrap();
        let space = test_share(&share, &folders(["library/tv"])).await.unwrap();
        assert_eq!(space.total_bytes, 1 << 20);
        assert!(names(&memory, "library/tv").is_empty());
        assert_eq!(names(&memory, ""), ["library"]);
    }

    #[tokio::test]
    async fn a_share_that_refuses_a_write_says_so_and_keeps_nothing() {
        for refused in [ShareError::AccessDenied, ShareError::ReadOnly] {
            let memory = MemoryShare::new(1 << 20);
            memory.fail_next_write(refused);
            assert_eq!(
                test_share(&memory.share(), &folders([])).await,
                Err(ShareTestRefused::WriteRefused { folder: path("") })
            );
            assert!(names(&memory, "").is_empty());
        }
    }

    // The folder asked for is named, not the one above it that was written in.
    #[tokio::test]
    async fn a_refused_write_names_the_folder_it_was_for() {
        let memory = MemoryShare::new(1 << 20);
        let share = memory.share();
        share.create_dir(&path("library")).await.unwrap();
        memory.fail_next_write(ShareError::AccessDenied);
        assert_eq!(
            test_share(&share, &folders(["library/tv"])).await,
            Err(ShareTestRefused::WriteRefused {
                folder: path("library/tv")
            })
        );
    }

    // A send makes the folders it needs, so the one above is asked and
    // nothing is made for a test.
    #[tokio::test]
    async fn a_folder_that_is_not_there_yet_is_tested_where_it_would_be_made() {
        let memory = MemoryShare::new(1 << 20);
        let share = memory.share();
        share.create_dir(&path("library")).await.unwrap();
        share.create_dir(&path("other")).await.unwrap();
        share
            .write_small(&path("library").join(&name_of(&leftover())), b"")
            .await
            .unwrap();
        test_share(&share, &folders(["library/tv/hd", "library/films"]))
            .await
            .unwrap();
        // The file an earlier test left there is gone, so there it was tested.
        assert!(names(&memory, "library").is_empty());
        assert_eq!(names(&memory, ""), ["library", "other"]);
    }

    fn name_of(name: &str) -> ShareName {
        ShareName::new(name, NamePolicy::Refuse).unwrap()
    }

    #[tokio::test]
    async fn a_file_an_earlier_test_left_goes_and_nothing_else_does() {
        let memory = MemoryShare::new(1 << 20);
        let share = memory.share();
        let kept = [
            ".weaver-write-test-notes.txt".to_string(),
            format!("{}.txt", leftover()),
            "payload.bin".to_string(),
        ];
        for name in kept.iter().chain([&leftover()]) {
            share.write_small(&path(name), b"kept").await.unwrap();
        }
        // A folder is never one of them, whatever its name.
        let folder = format!(".weaver-write-test-{}", "1b".repeat(16));
        share.create_dir(&path(&folder)).await.unwrap();
        test_share(&share, &folders([""])).await.unwrap();
        let mut left = kept.to_vec();
        left.push(folder);
        left.sort();
        let mut names = names(&memory, "");
        names.sort();
        assert_eq!(names, left);
    }

    #[tokio::test]
    async fn any_other_answer_is_told_as_it_is() {
        let memory = MemoryShare::new(1 << 20);
        memory.fail_next_write(ShareError::NoRoom);
        assert_eq!(
            test_share(&memory.share(), &folders([])).await,
            Err(ShareTestRefused::Share(ShareError::NoRoom))
        );
        memory
            .share()
            .write_small(&path("tv"), b"a file")
            .await
            .unwrap();
        assert_eq!(
            test_share(&memory.share(), &folders(["tv"])).await,
            Err(ShareTestRefused::Share(ShareError::NotADirectory))
        );
    }

    #[tokio::test]
    async fn every_folder_the_categories_name_is_tested() {
        let memory = MemoryShare::new(1 << 20);
        let share = memory.share();
        share.create_dir(&path("a")).await.unwrap();
        // The first folder takes a file; the second is one and holds none.
        share.write_small(&path("b"), b"a file").await.unwrap();
        assert_eq!(
            test_share(&share, &folders(["a", "b"])).await,
            Err(ShareTestRefused::Share(ShareError::NotADirectory))
        );
    }
}
