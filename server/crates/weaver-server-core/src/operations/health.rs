// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;
use std::path::{Path, PathBuf};

use weaver_server_disk::store::{Cause, Disk, DiskError, EntryKind, Location};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryBrowseEntry {
    pub name: String,
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryBrowseListing {
    pub current_path: String,
    pub parent_path: Option<String>,
    // Directories only.
    pub entries: Vec<DirectoryBrowseEntry>,
    // Regular files directly inside the directory; empty unless asked for.
    pub files: Vec<DirectoryBrowseEntry>,
}

// Why a folder was not made.
#[derive(Debug)]
pub enum CreateDirectoryError {
    NameEmpty,
    NameDots,
    NameHasSeparator,
    // The folder already there.
    Exists(String),
    // The folder to make it in.
    Parent(FolderFault),
    NotMade(DiskError),
    // The folder was made, and what is in it could not be read.
    Listing(BrowseDirectoryError),
}

impl fmt::Display for CreateDirectoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NameEmpty => f.write_str("folder name must not be empty"),
            Self::NameDots => f.write_str("folder name must not be '.' or '..'"),
            Self::NameHasSeparator => f.write_str("folder name must not contain path separators"),
            Self::Exists(name) => write!(f, "folder '{name}' already exists"),
            Self::Parent(fault) => fault.fmt(f),
            Self::NotMade(error) => write!(f, "failed to create directory: {error}"),
            Self::Listing(error) => error.fmt(f),
        }
    }
}

// Why a folder could not be listed. The first four are the asked path's own.
#[derive(Debug)]
pub enum BrowseDirectoryError {
    NotAbsolute,
    NotADirectory,
    Missing,
    NotReadable,
    Folder(FolderFault),
    Unlisted(DiskError),
}

impl fmt::Display for BrowseDirectoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAbsolute => f.write_str("path must be absolute"),
            Self::NotADirectory => f.write_str("Path is not a directory"),
            Self::Missing => f.write_str("Directory does not exist"),
            Self::NotReadable => f.write_str("Directory is not readable"),
            Self::Folder(fault) => fault.fmt(f),
            Self::Unlisted(error) => write!(f, "failed to read directory: {error}"),
        }
    }
}

// What is at a path that is to be a folder.
#[derive(Debug)]
pub enum FolderFault {
    Metadata(DiskError),
    NotADirectory,
}

impl fmt::Display for FolderFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Metadata(error) => write!(f, "failed to read directory metadata: {error}"),
            Self::NotADirectory => f.write_str("path is not a directory"),
        }
    }
}

pub fn browse_directories(
    path: &Location,
    include_files: bool,
) -> Result<DirectoryBrowseListing, BrowseDirectoryError> {
    browse_from_places(path, include_files, &starting_places())
}

// A storage volume the host offers as a place to start browsing from: on
// Android, the app's media folder on each mounted volume, because an app
// cannot list `/` or `/storage`. The label is the host's name for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostVolume {
    pub path: PathBuf,
    pub label: String,
}

static HOST_VOLUMES: std::sync::RwLock<Option<std::sync::Arc<[HostVolume]>>> =
    std::sync::RwLock::new(None);

// Replaces the volumes the host offers, whole.
pub fn set_host_volumes(volumes: Vec<HostVolume>) {
    *HOST_VOLUMES
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(volumes.into());
}

// Where browsing starts on this platform. Only Android has any; elsewhere
// browsing is exactly the filesystem's.
fn starting_places() -> std::sync::Arc<[HostVolume]> {
    #[cfg(target_os = "android")]
    {
        HOST_VOLUMES
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .unwrap_or_else(|| std::sync::Arc::from([]))
    }
    #[cfg(not(target_os = "android"))]
    {
        std::sync::Arc::from([])
    }
}

// With starting places, `/` and every folder above one of them (on Android
// `/storage` or `/storage/emulated/0`, folders an app may not list) list
// them in place of the filesystem's, and each place's parent is `/`, so the
// browser can go back to them. Every other listing reads the filesystem as
// it does without them: a place grants no access, it only names a folder
// the host already offers, and the folders above it show nothing but it.
fn browse_from_places(
    path: &Location,
    include_files: bool,
    places: &[HostVolume],
) -> Result<DirectoryBrowseListing, BrowseDirectoryError> {
    let here = path.local_path();
    let root = here == Some(Path::new("/"));
    let above_a_place = here.is_some_and(|here| {
        here.is_absolute()
            && places
                .iter()
                .any(|place| place.path != here && place.path.starts_with(here))
    });
    if (root && !places.is_empty()) || above_a_place {
        let mut entries: Vec<DirectoryBrowseEntry> = places
            .iter()
            .map(|place| DirectoryBrowseEntry {
                name: place.label.clone(),
                path: place.path.to_string_lossy().into_owned(),
            })
            .collect();
        entries.sort_by(by_name);
        return Ok(DirectoryBrowseListing {
            current_path: path.to_string(),
            parent_path: (!root).then(|| "/".to_string()),
            entries,
            files: Vec::new(),
        });
    }
    requested_directory(path)?;
    let mut listing = directory_listing_for_path(path, include_files)?;
    if places.iter().any(|place| here == Some(&place.path)) {
        listing.parent_path = Some("/".to_string());
    }
    Ok(listing)
}

pub fn create_directory(
    path: &Location,
    name: &str,
) -> Result<DirectoryBrowseListing, CreateDirectoryError> {
    existing_directory(path).map_err(CreateDirectoryError::Parent)?;
    let folder_name = name.trim();

    if folder_name.is_empty() {
        return Err(CreateDirectoryError::NameEmpty);
    }
    if folder_name == "." || folder_name == ".." {
        return Err(CreateDirectoryError::NameDots);
    }
    if folder_name.contains('/') || folder_name.contains('\\') {
        return Err(CreateDirectoryError::NameHasSeparator);
    }

    let target = path.join(folder_name);
    match Disk::local().create_dir_blocking(&target) {
        Ok(()) => {}
        Err(error) if error.cause() == Cause::Exists => {
            return Err(CreateDirectoryError::Exists(folder_name.to_owned()));
        }
        Err(error) => {
            return Err(CreateDirectoryError::NotMade(error));
        }
    }

    directory_listing_for_path(&target, false).map_err(CreateDirectoryError::Listing)
}

fn requested_directory(path: &Location) -> Result<(), BrowseDirectoryError> {
    if path.local_path().is_some_and(|here| !here.is_absolute()) {
        return Err(BrowseDirectoryError::NotAbsolute);
    }

    match Disk::local().stat_blocking(path) {
        Ok(stat) if stat.is_folder() => Ok(()),
        Ok(_) => Err(BrowseDirectoryError::NotADirectory),
        Err(error) if error.cause() == Cause::NotFound => Err(BrowseDirectoryError::Missing),
        Err(error) if error.cause() == Cause::Permission => Err(BrowseDirectoryError::NotReadable),
        Err(error) => Err(BrowseDirectoryError::Folder(FolderFault::Metadata(error))),
    }
}

fn existing_directory(path: &Location) -> Result<(), FolderFault> {
    let stat = Disk::local()
        .stat_blocking(path)
        .map_err(FolderFault::Metadata)?;
    if !stat.is_folder() {
        return Err(FolderFault::NotADirectory);
    }
    Ok(())
}

fn by_name(left: &DirectoryBrowseEntry, right: &DirectoryBrowseEntry) -> std::cmp::Ordering {
    left.name
        .to_ascii_lowercase()
        .cmp(&right.name.to_ascii_lowercase())
        .then_with(|| left.name.cmp(&right.name))
}

fn directory_listing_for_path(
    path: &Location,
    include_files: bool,
) -> Result<DirectoryBrowseListing, BrowseDirectoryError> {
    existing_directory(path).map_err(BrowseDirectoryError::Folder)?;

    let mut entries = Vec::new();
    let mut files = Vec::new();
    let disk = Disk::local();
    let children = disk
        .list_blocking(path)
        .map_err(|error| match error.cause() {
            Cause::Permission => BrowseDirectoryError::NotReadable,
            _ => BrowseDirectoryError::Unlisted(error),
        })?;
    for entry in children.filter_map(|entry| entry.ok()) {
        let entry_path = path.join(entry.name());
        // Judged through the link, so a link to a directory is a directory and
        // a link to a file is a file. A share's links lead nowhere, and its
        // listing said the rest.
        let kind = match entry.told() {
            Some(told) => told.kind,
            None => match disk.stat_blocking(&entry.at()) {
                Ok(found) => found.kind,
                Err(_) => continue,
            },
        };
        let listed = match kind {
            EntryKind::Folder => &mut entries,
            EntryKind::File if include_files => &mut files,
            EntryKind::File | EntryKind::Link | EntryKind::Other => continue,
        };
        listed.push(DirectoryBrowseEntry {
            name: entry.name().to_string_lossy().into_owned(),
            path: entry_path.to_string(),
        });
    }

    entries.sort_by(by_name);
    files.sort_by(by_name);

    let current_path = path.to_string();
    let parent_path = path
        .parent()
        .map(|parent| parent.to_string())
        .filter(|parent| parent != &current_path);

    Ok(DirectoryBrowseListing {
        current_path,
        parent_path,
        entries,
        files,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_directory_creates_folder_and_returns_created_listing() {
        let tempdir = tempfile::TempDir::new().expect("temp dir");

        let listing = create_directory(&Location::local(tempdir.path()), "alpha")
            .expect("folder should be created");

        // Annotated because two `typed-path` versions in the graph make a bare
        // `as_ref()` ambiguous here.
        let expected_dir = tempdir.path().join("alpha");
        let expected_path: &str = &expected_dir.to_string_lossy();
        assert_eq!(listing.current_path, expected_path);
        assert!(listing.entries.is_empty());
        assert!(listing.files.is_empty());
        assert!(tempdir.path().join("alpha").is_dir());
    }

    #[test]
    fn create_directory_rejects_path_separators() {
        let tempdir = tempfile::TempDir::new().expect("temp dir");

        let error = create_directory(&Location::local(tempdir.path()), "nested/child")
            .expect_err("nested paths should be rejected");

        assert!(matches!(error, CreateDirectoryError::NameHasSeparator));
        assert_eq!(
            error.to_string(),
            "folder name must not contain path separators"
        );
    }

    #[test]
    fn without_places_the_root_is_the_filesystems() {
        let tempdir = tempfile::TempDir::new().expect("temp dir");
        let listing =
            browse_from_places(&Location::local(tempdir.path()), false, &[]).expect("listing");
        assert_eq!(
            listing,
            directory_listing_for_path(&Location::local(tempdir.path()), false).expect("listing")
        );
        // `/`, or a drive's root on Windows.
        let top = tempdir.path().ancestors().last().expect("a root");
        let root = browse_from_places(&Location::local(top), false, &[]).expect("root");
        assert_eq!(root.current_path, top.to_string_lossy());
        assert_eq!(
            root,
            directory_listing_for_path(&Location::local(top), false).unwrap()
        );
    }

    #[test]
    fn with_places_the_root_lists_them_and_each_leads_back_to_it() {
        let first = tempfile::TempDir::new().expect("temp dir");
        let second = tempfile::TempDir::new().expect("temp dir");
        std::fs::create_dir(first.path().join("Downloads")).expect("folder");
        let places = [
            HostVolume {
                path: second.path().to_path_buf(),
                label: "SD card".to_string(),
            },
            HostVolume {
                path: first.path().to_path_buf(),
                label: "Internal storage".to_string(),
            },
        ];
        let root =
            browse_from_places(&Location::local(Path::new("/")), true, &places).expect("root");
        assert_eq!(root.current_path, "/");
        assert_eq!(root.parent_path, None);
        assert_eq!(names(&root.entries), ["Internal storage", "SD card"]);
        assert_eq!(root.entries[0].path, first.path().to_string_lossy());
        assert!(root.files.is_empty());

        let place =
            browse_from_places(&Location::local(first.path()), false, &places).expect("place");
        assert_eq!(place.parent_path.as_deref(), Some("/"));
        assert_eq!(names(&place.entries), ["Downloads"]);

        // Below a place, browsing is the filesystem's, parent and all.
        let inner = first.path().join("Downloads");
        let below = browse_from_places(&Location::local(&inner), false, &places).expect("below");
        assert_eq!(
            below,
            directory_listing_for_path(&Location::local(&inner), false).unwrap()
        );
    }

    #[test]
    fn a_folder_above_a_place_lists_the_places_and_others_read_the_filesystem() {
        let tempdir = tempfile::TempDir::new().expect("temp dir");
        let place = tempdir.path().join("storage/emulated/0/Android/media/app");
        std::fs::create_dir_all(&place).expect("place");
        std::fs::create_dir(tempdir.path().join("other")).expect("other");
        let places = [HostVolume {
            path: place.clone(),
            label: "Internal storage".to_string(),
        }];
        for above in [
            tempdir.path().join("storage"),
            tempdir.path().join("storage/emulated"),
            tempdir.path().join("storage/emulated/0/Android/"),
            tempdir.path().to_path_buf(),
        ] {
            let listing =
                browse_from_places(&Location::local(&above), true, &places).expect("above");
            assert_eq!(listing.current_path, above.to_string_lossy());
            assert_eq!(listing.parent_path.as_deref(), Some("/"));
            assert_eq!(names(&listing.entries), ["Internal storage"]);
            assert!(listing.files.is_empty());
        }

        // Not above a place: the filesystem's answer, as without places.
        let other = tempdir.path().join("other");
        assert_eq!(
            browse_from_places(&Location::local(&other), false, &places).expect("other"),
            directory_listing_for_path(&Location::local(&other), false).expect("other")
        );
        let missing = tempdir.path().join("storage/elsewhere");
        let refused = browse_from_places(&Location::local(&missing), false, &places).unwrap_err();
        assert!(matches!(refused, BrowseDirectoryError::Missing));
        assert_eq!(refused.to_string(), "Directory does not exist");
        // A name that only shares a prefix with a place is not above it.
        let prefix = tempdir.path().join("stor");
        assert!(browse_from_places(&Location::local(&prefix), false, &places).is_err());
    }

    #[test]
    fn a_place_grants_no_access_the_filesystem_refuses() {
        let tempdir = tempfile::TempDir::new().expect("temp dir");
        let missing = tempdir.path().join("gone");
        let places = [HostVolume {
            path: missing.clone(),
            label: "Gone".to_string(),
        }];
        let refused = browse_from_places(&Location::local(&missing), false, &places).unwrap_err();
        assert!(matches!(refused, BrowseDirectoryError::Missing));
        assert_eq!(refused.to_string(), "Directory does not exist");
        assert!(
            browse_from_places(&Location::local(Path::new("relative")), false, &places).is_err()
        );
    }

    fn names(entries: &[DirectoryBrowseEntry]) -> Vec<&str> {
        entries.iter().map(|entry| entry.name.as_str()).collect()
    }

    fn mixed_directory() -> tempfile::TempDir {
        let tempdir = tempfile::TempDir::new().expect("temp dir");
        for folder in ["Zulu", "alpha"] {
            std::fs::create_dir(tempdir.path().join(folder)).expect("folder");
        }
        for file in ["banana.txt", "Date.txt", "Cherry.txt", "apple.txt"] {
            std::fs::write(tempdir.path().join(file), b"x").expect("file");
        }
        std::fs::write(tempdir.path().join("alpha").join("nested.txt"), b"x").expect("nested");
        tempdir
    }

    #[test]
    fn files_are_listed_only_when_asked_for() {
        let tempdir = mixed_directory();

        let folders_only =
            browse_directories(&Location::local(tempdir.path()), false).expect("listing");
        assert_eq!(names(&folders_only.entries), ["alpha", "Zulu"]);
        assert!(folders_only.files.is_empty());

        let with_files =
            browse_directories(&Location::local(tempdir.path()), true).expect("listing");
        assert_eq!(with_files.entries, folders_only.entries);
        assert_eq!(
            names(&with_files.files),
            ["apple.txt", "banana.txt", "Cherry.txt", "Date.txt"]
        );
        let expected_file = tempdir.path().join("banana.txt");
        let expected_path: &str = &expected_file.to_string_lossy();
        assert_eq!(with_files.files[1].path, expected_path);
    }

    #[cfg(unix)]
    #[test]
    fn a_link_is_listed_as_what_it_points_to() {
        let tempdir = mixed_directory();
        let root = tempdir.path();
        std::os::unix::fs::symlink(root.join("banana.txt"), root.join("link-to-file")).unwrap();
        std::os::unix::fs::symlink(root.join("alpha"), root.join("link-to-folder")).unwrap();
        std::os::unix::fs::symlink(root.join("gone"), root.join("link-to-nothing")).unwrap();

        let listing = browse_directories(&Location::local(root), true).expect("listing");

        assert_eq!(names(&listing.entries), ["alpha", "link-to-folder", "Zulu"]);
        assert_eq!(
            names(&listing.files),
            [
                "apple.txt",
                "banana.txt",
                "Cherry.txt",
                "Date.txt",
                "link-to-file"
            ]
        );
    }
}
