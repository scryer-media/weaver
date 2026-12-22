// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;
use std::path::{Path, PathBuf};

use weaver_server_disk::store::{Cause, Disk, EntryKind, Location};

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateDirectoryError {
    InvalidInput(&'static str),
    Conflict(String),
    Internal(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BrowseDirectoryError {
    InvalidInput(String),
    Internal(String),
}

impl fmt::Display for BrowseDirectoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BrowseDirectoryError::InvalidInput(message)
            | BrowseDirectoryError::Internal(message) => f.write_str(message),
        }
    }
}

impl From<String> for BrowseDirectoryError {
    fn from(message: String) -> Self {
        if message == "Directory is not readable" {
            Self::InvalidInput(message)
        } else {
            Self::Internal(message)
        }
    }
}

pub fn browse_directories(
    path: &Path,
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
    path: &Path,
    include_files: bool,
    places: &[HostVolume],
) -> Result<DirectoryBrowseListing, BrowseDirectoryError> {
    let root = path == Path::new("/");
    let above_a_place = path.is_absolute()
        && places
            .iter()
            .any(|place| place.path != path && place.path.starts_with(path));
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
            current_path: path.to_string_lossy().into_owned(),
            parent_path: (!root).then(|| "/".to_string()),
            entries,
            files: Vec::new(),
        });
    }
    let path = requested_directory(path)?;
    let mut listing =
        directory_listing_for_path(&path, include_files).map_err(BrowseDirectoryError::from)?;
    if places.iter().any(|place| place.path == path) {
        listing.parent_path = Some("/".to_string());
    }
    Ok(listing)
}

pub fn create_directory(
    path: &Path,
    name: &str,
) -> Result<DirectoryBrowseListing, CreateDirectoryError> {
    let parent = existing_directory(path).map_err(CreateDirectoryError::Internal)?;
    let folder_name = name.trim();

    if folder_name.is_empty() {
        return Err(CreateDirectoryError::InvalidInput(
            "folder name must not be empty",
        ));
    }
    if folder_name == "." || folder_name == ".." {
        return Err(CreateDirectoryError::InvalidInput(
            "folder name must not be '.' or '..'",
        ));
    }
    if folder_name.contains('/') || folder_name.contains('\\') {
        return Err(CreateDirectoryError::InvalidInput(
            "folder name must not contain path separators",
        ));
    }

    let target = parent.join(folder_name);
    match Disk::local().create_dir_blocking(&Location::local(&target)) {
        Ok(()) => {}
        Err(error) if error.cause() == Cause::Exists => {
            return Err(CreateDirectoryError::Conflict(format!(
                "folder '{folder_name}' already exists"
            )));
        }
        Err(error) => {
            return Err(CreateDirectoryError::Internal(format!(
                "failed to create directory: {error}"
            )));
        }
    }

    directory_listing_for_path(&target, false).map_err(CreateDirectoryError::Internal)
}

fn requested_directory(path: &Path) -> Result<PathBuf, BrowseDirectoryError> {
    if !path.is_absolute() {
        return Err(BrowseDirectoryError::InvalidInput(
            "path must be absolute".to_string(),
        ));
    }

    match Disk::local().stat_blocking(&Location::local(path)) {
        Ok(stat) if stat.is_folder() => Ok(path.to_path_buf()),
        Ok(_) => Err(BrowseDirectoryError::InvalidInput(
            "Path is not a directory".to_string(),
        )),
        Err(error) if error.cause() == Cause::NotFound => Err(BrowseDirectoryError::InvalidInput(
            "Directory does not exist".to_string(),
        )),
        Err(error) if error.cause() == Cause::Permission => Err(
            BrowseDirectoryError::InvalidInput("Directory is not readable".to_string()),
        ),
        Err(error) => Err(BrowseDirectoryError::Internal(format!(
            "failed to read directory metadata: {error}"
        ))),
    }
}

fn existing_directory(path: &Path) -> Result<PathBuf, String> {
    let stat = Disk::local()
        .stat_blocking(&Location::local(path))
        .map_err(|error| format!("failed to read directory metadata: {error}"))?;
    if !stat.is_folder() {
        return Err("path is not a directory".to_string());
    }
    Ok(path.to_path_buf())
}

fn by_name(left: &DirectoryBrowseEntry, right: &DirectoryBrowseEntry) -> std::cmp::Ordering {
    left.name
        .to_ascii_lowercase()
        .cmp(&right.name.to_ascii_lowercase())
        .then_with(|| left.name.cmp(&right.name))
}

fn directory_listing_for_path(
    path: &Path,
    include_files: bool,
) -> Result<DirectoryBrowseListing, String> {
    let path = existing_directory(path)?;

    let mut entries = Vec::new();
    let mut files = Vec::new();
    let disk = Disk::local();
    let children = disk
        .list_blocking(&Location::local(&path))
        .map_err(|error| {
            if error.cause() == Cause::Permission {
                "Directory is not readable".to_string()
            } else {
                format!("failed to read directory: {error}")
            }
        })?;
    for entry in children.filter_map(|entry| entry.ok()) {
        let entry_path = path.join(&entry.name);
        // Judged through the link, so a link to a directory is a directory and
        // a link to a file is a file.
        let Ok(stat) = disk.stat_blocking(&entry.at) else {
            continue;
        };
        let listed = match stat.kind {
            EntryKind::Folder => &mut entries,
            EntryKind::File if include_files => &mut files,
            EntryKind::File | EntryKind::Link | EntryKind::Other => continue,
        };
        listed.push(DirectoryBrowseEntry {
            name: entry.name.to_string_lossy().into_owned(),
            path: entry_path.to_string_lossy().into_owned(),
        });
    }

    entries.sort_by(by_name);
    files.sort_by(by_name);

    let current_path = path.to_string_lossy().into_owned();
    let parent_path = PathBuf::from(&path)
        .parent()
        .map(|parent| parent.to_string_lossy().into_owned())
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

        let listing = create_directory(tempdir.path(), "alpha").expect("folder should be created");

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

        let error = create_directory(tempdir.path(), "nested/child")
            .expect_err("nested paths should be rejected");

        assert_eq!(
            error,
            CreateDirectoryError::InvalidInput("folder name must not contain path separators")
        );
    }

    #[test]
    fn without_places_the_root_is_the_filesystems() {
        let tempdir = tempfile::TempDir::new().expect("temp dir");
        let listing = browse_from_places(tempdir.path(), false, &[]).expect("listing");
        assert_eq!(
            listing,
            directory_listing_for_path(tempdir.path(), false).expect("listing")
        );
        // `/`, or a drive's root on Windows.
        let top = tempdir.path().ancestors().last().expect("a root");
        let root = browse_from_places(top, false, &[]).expect("root");
        assert_eq!(root.current_path, top.to_string_lossy());
        assert_eq!(root, directory_listing_for_path(top, false).unwrap());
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
        let root = browse_from_places(Path::new("/"), true, &places).expect("root");
        assert_eq!(root.current_path, "/");
        assert_eq!(root.parent_path, None);
        assert_eq!(names(&root.entries), ["Internal storage", "SD card"]);
        assert_eq!(root.entries[0].path, first.path().to_string_lossy());
        assert!(root.files.is_empty());

        let place = browse_from_places(first.path(), false, &places).expect("place");
        assert_eq!(place.parent_path.as_deref(), Some("/"));
        assert_eq!(names(&place.entries), ["Downloads"]);

        // Below a place, browsing is the filesystem's, parent and all.
        let inner = first.path().join("Downloads");
        let below = browse_from_places(&inner, false, &places).expect("below");
        assert_eq!(below, directory_listing_for_path(&inner, false).unwrap());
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
            let listing = browse_from_places(&above, true, &places).expect("above");
            assert_eq!(listing.current_path, above.to_string_lossy());
            assert_eq!(listing.parent_path.as_deref(), Some("/"));
            assert_eq!(names(&listing.entries), ["Internal storage"]);
            assert!(listing.files.is_empty());
        }

        // Not above a place: the filesystem's answer, as without places.
        let other = tempdir.path().join("other");
        assert_eq!(
            browse_from_places(&other, false, &places).expect("other"),
            directory_listing_for_path(&other, false).expect("other")
        );
        let missing = tempdir.path().join("storage/elsewhere");
        assert_eq!(
            browse_from_places(&missing, false, &places),
            Err(BrowseDirectoryError::InvalidInput(
                "Directory does not exist".to_string()
            ))
        );
        // A name that only shares a prefix with a place is not above it.
        let prefix = tempdir.path().join("stor");
        assert!(browse_from_places(&prefix, false, &places).is_err());
    }

    #[test]
    fn a_place_grants_no_access_the_filesystem_refuses() {
        let tempdir = tempfile::TempDir::new().expect("temp dir");
        let missing = tempdir.path().join("gone");
        let places = [HostVolume {
            path: missing.clone(),
            label: "Gone".to_string(),
        }];
        assert_eq!(
            browse_from_places(&missing, false, &places),
            Err(BrowseDirectoryError::InvalidInput(
                "Directory does not exist".to_string()
            ))
        );
        assert!(browse_from_places(Path::new("relative"), false, &places).is_err());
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

        let folders_only = browse_directories(tempdir.path(), false).expect("listing");
        assert_eq!(names(&folders_only.entries), ["alpha", "Zulu"]);
        assert!(folders_only.files.is_empty());

        let with_files = browse_directories(tempdir.path(), true).expect("listing");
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

        let listing = browse_directories(root, true).expect("listing");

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
