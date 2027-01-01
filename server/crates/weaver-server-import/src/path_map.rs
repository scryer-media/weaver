// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Where the folders of the system another client ran on are on this one.

use std::path::{Component, Path, PathBuf};

use serde::Deserialize;

/// Most pairs one map holds.
pub const MAX_PATH_PAIRS: usize = 64;
/// Longest path of a pair.
pub const MAX_PATH_BYTES: usize = 4096;

/// A folder of the other system, and the same one here.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PathPair {
    pub from: String,
    pub to: String,
}

/// Why a map is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PathMapError {
    #[error("more than {MAX_PATH_PAIRS} pairs")]
    TooManyPairs,
    #[error("a path is longer than {MAX_PATH_BYTES} bytes")]
    PathTooLong,
    #[error("a path mapped from is not a full path, or climbs")]
    From,
    #[error("a path mapped to is not a full path of this system, or climbs")]
    To,
}

/// What a path starts at, on the system it was saved on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Root {
    Slash,
    /// A drive, by its letter in lower case.
    Drive(char),
    /// A Windows share: its server and name are the first parts.
    Share,
}

impl Root {
    pub const fn windows(&self) -> bool {
        match self {
            Self::Slash => false,
            Self::Drive(_) | Self::Share => true,
        }
    }
}

/// An absolute path of the system the other client ran on, which may be
/// another than this one's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourcePath {
    pub root: Root,
    parts: Vec<String>,
}

impl SourcePath {
    /// A path as it was saved. On a system with `/` alone, `\` is a character
    /// of a name.
    pub fn read(path: &str) -> Option<Self> {
        let (root, rest) = root_of(path)?;
        let both = root.windows();
        Self::parted(root, rest, both)
    }

    // One the operator wrote, with either separator.
    fn written(path: &str) -> Option<Self> {
        let (root, rest) = root_of(path)?;
        Self::parted(root, rest, true)
    }

    // None for one that climbs.
    fn parted(root: Root, rest: &str, both: bool) -> Option<Self> {
        let parts: Vec<String> = rest
            .split(|at| at == '/' || (both && at == '\\'))
            .filter(|part| !part.is_empty() && *part != ".")
            .map(str::to_owned)
            .collect();
        (!parts.iter().any(|part| part == "..")).then_some(Self { root, parts })
    }

    /// Whether both name one folder.
    pub fn same(&self, other: &Self) -> bool {
        self.below(other).is_some_and(<[String]>::is_empty)
    }

    // What is left of the path below `from`.
    fn below(&self, from: &Self) -> Option<&[String]> {
        let same = |a: &String, b: &String| {
            if self.root.windows() {
                a.to_lowercase() == b.to_lowercase()
            } else {
                a == b
            }
        };
        let (above, below) = self.parts.split_at_checked(from.parts.len())?;
        (self.root == from.root && above.iter().zip(&from.parts).all(|(a, b)| same(a, b)))
            .then_some(below)
    }
}

/// What a full path starts at, and the rest of it.
pub fn root_of(path: &str) -> Option<(Root, &str)> {
    let mut chars = path.chars();
    match (chars.next()?, chars.next()) {
        ('/', Some('/')) | ('\\', Some('\\')) => Some((Root::Share, &path[2..])),
        ('/' | '\\', _) => Some((Root::Slash, &path[1..])),
        (drive, Some(':')) if drive.is_ascii_alphabetic() => {
            let rest = &path[2..];
            (rest.is_empty() || rest.starts_with(['/', '\\']))
                .then_some((Root::Drive(drive.to_ascii_lowercase()), rest))
        }
        (_, _) => None,
    }
}

/// The relative folder `rest` under `base`, a full path, written as the system
/// `base` is of writes one: a part that is empty or `.` is dropped, and one
/// that climbs is kept. None when `base` is no full path.
pub fn joined(base: &str, rest: &str) -> Option<String> {
    let (root, below) = root_of(base)?;
    let head = &base[..base.len() - below.len()];
    // Where `/` is the separator, `\` is a character of a name.
    let (mut path, separator, separators): (String, &str, &[char]) = match root {
        Root::Slash => (head.to_owned(), "/", &['/']),
        Root::Drive(_) => (format!("{head}\\"), "\\", &['/', '\\']),
        // Both leading `/` stay, where a path of Unix would have one.
        Root::Share if head.starts_with('/') => (head.to_owned(), "/", &['/']),
        Root::Share => (head.to_owned(), "\\", &['/', '\\']),
    };
    let parts: Vec<&str> = below
        .split(separators)
        .chain(rest.split(separators))
        .filter(|part| !part.is_empty() && *part != ".")
        .collect();
    path.push_str(&parts.join(separator));
    Some(path)
}

/// Where the folders of the other system are here.
pub struct PathMap(Vec<(SourcePath, PathBuf)>);

impl PathMap {
    pub fn read(pairs: Vec<PathPair>) -> Result<Self, PathMapError> {
        if pairs.len() > MAX_PATH_PAIRS {
            return Err(PathMapError::TooManyPairs);
        }
        pairs
            .into_iter()
            .map(|PathPair { from, to }| {
                if from.len().max(to.len()) > MAX_PATH_BYTES {
                    return Err(PathMapError::PathTooLong);
                }
                let from = SourcePath::written(&from).ok_or(PathMapError::From)?;
                let to = PathBuf::from(to);
                let climbs = to
                    .components()
                    .any(|part| matches!(part, Component::ParentDir));
                if climbs || !to.is_absolute() {
                    return Err(PathMapError::To);
                }
                Ok((from, to))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Self)
    }

    /// Where a path is here, by the pair that names the most of it.
    pub fn of(&self, path: &SourcePath) -> Option<PathBuf> {
        self.0
            .iter()
            .filter_map(|(from, to)| Some((from.parts.len(), to, path.below(from)?)))
            .max_by_key(|(named, _, _)| *named)
            .and_then(|(_, to, below)| {
                // A name of the other system may be more than a name here.
                below
                    .iter()
                    .all(|part| {
                        let mut parts = Path::new(part).components();
                        matches!(parts.next(), Some(Component::Normal(_))) && parts.next().is_none()
                    })
                    .then(|| {
                        to.components()
                            .chain(below.iter().map(|part| Component::Normal(part.as_ref())))
                            .collect()
                    })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapped(pairs: &[(&str, &str)], path: &str) -> Option<PathBuf> {
        let pairs = pairs
            .iter()
            .map(|(from, to)| PathPair {
                from: (*from).to_owned(),
                to: (*to).to_owned(),
            })
            .collect();
        PathMap::read(pairs)
            .unwrap()
            .of(&SourcePath::read(path).unwrap())
    }

    // An absolute path of the system the test runs on.
    fn here(path: &str) -> String {
        if cfg!(windows) {
            format!("C:{path}")
        } else {
            path.to_owned()
        }
    }

    #[test]
    fn the_pair_that_names_the_most_of_a_path_maps_it() {
        let (all, tv) = (here("/data"), here("/tv"));
        let pairs = [
            ("/downloads", all.as_str()),
            ("/downloads/tv/", tv.as_str()),
        ];
        let map = |path| mapped(&pairs, path);
        assert_eq!(map("/downloads/tv/show"), Some(Path::new(&tv).join("show")));
        assert_eq!(map("/downloads/tvs"), Some(Path::new(&all).join("tvs")));
        assert_eq!(map("/downloads"), Some(PathBuf::from(&all)));
        assert_eq!(map("/Downloads/tv"), None);
        assert_eq!(map("/other"), None);
    }

    #[test]
    fn a_windows_path_maps_in_any_case_and_with_either_separator() {
        let data = here("/data");
        let to = data.as_str();
        let want = Some(Path::new(to).join("Show"));
        assert_eq!(mapped(&[("d:\\Torrents", to)], "D:/torrents/Show"), want);
        assert_eq!(mapped(&[("D:/torrents", to)], "d:\\Torrents\\Show"), want);
        assert_eq!(mapped(&[("//nas/media", to)], "\\\\NAS\\media\\Show"), want);
        assert_eq!(mapped(&[("/torrents", to)], "D:/torrents/Show"), None);
    }

    #[test]
    fn a_relative_folder_is_joined_as_the_system_of_its_base_writes_it() {
        for (base, rest, want) in [
            ("/srv/Media", "TV/Shows", "/srv/Media/TV/Shows"),
            ("/srv/media", r"a\b", r"/srv/media/a\b"),
            ("/srv/media//", "./tv//hd/.", "/srv/media/tv/hd"),
            ("/srv/media/", "", "/srv/media"),
            ("/", "tv", "/tv"),
            ("/", "", "/"),
            (r"C:\Dl", "Films", r"C:\Dl\Films"),
            (r"C:\Dl", r"Films\HD", r"C:\Dl\Films\HD"),
            ("c:/dl/", r"films/.\\hd", r"c:\dl\films\hd"),
            (r"D:\", "tv", r"D:\tv"),
            (r"D:\", ".", r"D:\"),
            ("D:", "tv", r"D:\tv"),
            (r"\\NAS\Media\", r"tv/hd\sub", r"\\NAS\Media\tv\hd\sub"),
            // A part that climbs is kept.
            ("/complete", "../tv", "/complete/../tv"),
            ("/srv", "tv/..", "/srv/tv/.."),
            ("/srv", r"..\x", r"/srv/..\x"),
            ("/srv/../data", "tv", "/srv/../data/tv"),
            (r"C:\dl", r"tv\..\..\x", r"C:\dl\tv\..\..\x"),
            (r"\\nas\media", "../x", r"\\nas\media\..\x"),
            // The base is rebuilt from its root.
            ("/data//complete/./", "films", "/data/complete/films"),
            ("/data//complete/./", "", "/data/complete"),
            (r"C:\\Dl\.\Done/", "films", r"C:\Dl\Done\films"),
            (r"\\NAS\\Media\.", "tv", r"\\NAS\Media\tv"),
            // A share keeps the separator it is written with.
            ("//server/share", "tv/hd", "//server/share/tv/hd"),
            ("//server//share/./", r"a\b", r"//server/share/a\b"),
        ] {
            assert_eq!(
                joined(base, rest).as_deref(),
                Some(want),
                "{rest} under {base}"
            );
        }
    }

    #[test]
    fn nothing_is_joined_to_a_base_that_is_no_full_path() {
        for base in ["srv", "", "C:dl", "../srv"] {
            assert_eq!(joined(base, "tv"), None, "{base}");
        }
    }

    #[test]
    fn a_pair_that_is_no_pair_of_folders_is_refused() {
        let data = here("/data");
        let climbs = here("/data/../etc");
        for (from, to, refused) in [
            ("", data.as_str(), PathMapError::From),
            ("downloads", data.as_str(), PathMapError::From),
            ("/downloads/../etc", data.as_str(), PathMapError::From),
            ("/downloads", "data", PathMapError::To),
            ("/downloads", "", PathMapError::To),
            ("/downloads", climbs.as_str(), PathMapError::To),
        ] {
            let pair = PathPair {
                from: from.to_owned(),
                to: to.to_owned(),
            };
            assert_eq!(
                PathMap::read(vec![pair]).err(),
                Some(refused),
                "{from} to {to}"
            );
        }
    }

    #[test]
    fn a_map_past_a_limit_is_refused() {
        let pairs = |count: usize, length: usize| {
            let pair = || PathPair {
                from: format!("/{}", "a".repeat(length - 1)),
                to: here("/data"),
            };
            (0..count).map(|_| pair()).collect::<Vec<_>>()
        };
        assert!(PathMap::read(pairs(MAX_PATH_PAIRS, MAX_PATH_BYTES)).is_ok());
        assert_eq!(
            PathMap::read(pairs(MAX_PATH_PAIRS + 1, 2)).err(),
            Some(PathMapError::TooManyPairs)
        );
        assert_eq!(
            PathMap::read(pairs(1, MAX_PATH_BYTES + 1)).err(),
            Some(PathMapError::PathTooLong)
        );
    }
}
