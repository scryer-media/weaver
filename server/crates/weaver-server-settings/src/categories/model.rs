// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CategoryConfig {
    // Stable identifier for CRUD operations.
    #[serde(default)]
    pub id: u32,
    // Unique category name (canonical form).
    pub name: String,
    // Optional destination directory override. If absent, uses
    // `{complete_dir}/{name}/` as the default.
    #[serde(default)]
    pub dest_dir: Option<String>,
    // Comma-separated aliases for matching from RSS/URL/API submissions.
    // Supports glob-style wildcards (`*` and `?`).
    #[serde(default)]
    pub aliases: String,
    // Seeding policy for this category's torrents; a `None` field inherits
    // the global one.
    #[serde(default)]
    pub seeding: Option<crate::settings::SeedingPolicy>,
    // The category's torrents route through `torrent:category:<id>` instead
    // of `torrent:default`.
    #[serde(default)]
    pub torrent_route: bool,
    // Whether the category's torrents have their archives extracted;
    // `None` inherits.
    #[serde(default)]
    pub unpack: Option<bool>,
    // The upload cap each of the category's torrents takes, over the global
    // one.
    #[serde(default, skip_serializing_if = "crate::settings::Leaf::is_inherit")]
    pub upload_cap: crate::settings::Leaf<u64>,
    // How the category's torrents lay out their files when the add does not
    // say; `None` inherits the global setting.
    #[serde(default)]
    pub content_layout: Option<crate::settings::model::ContentLayout>,
    // Whether and where the category's torrents download before they move
    // to its folder, when the add names no folder of its own.
    #[serde(default)]
    pub incomplete: IncompleteFolder,
}

// A category's incomplete folder: the global one, none, or its own.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IncompleteFolder {
    #[default]
    Inherit,
    Off,
    Folder(String),
}

impl IncompleteFolder {
    // The choice its stored folder and off flag make: off wins over a
    // folder, and no folder inherits.
    pub fn stored(dir: Option<String>, off: bool) -> Self {
        match (off, dir) {
            (true, _) => Self::Off,
            (false, Some(dir)) => Self::Folder(dir),
            (false, None) => Self::Inherit,
        }
    }

    // Its own folder, when it names one.
    pub fn dir(&self) -> Option<&str> {
        match self {
            Self::Folder(dir) => Some(dir),
            Self::Inherit | Self::Off => None,
        }
    }

    pub fn is_off(&self) -> bool {
        matches!(self, Self::Off)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("category must be a single safe filesystem name")]
pub struct CategoryValidationError;

pub fn validate_category_path_component(input: &str) -> Result<String, CategoryValidationError> {
    let trimmed = input.trim();
    if trimmed.is_empty() || weaver_model::files::sanitize_path_component(trimmed) != trimmed {
        return Err(CategoryValidationError);
    }
    Ok(trimmed.to_string())
}

// Resolve a category string to a canonical category name.
//
// 1. Exact case-insensitive match on category names.
// 2. Glob match against comma-separated aliases.
//
// Returns the canonical name of the first match, or `None`.
pub fn resolve_category(categories: &[CategoryConfig], input: &str) -> Option<String> {
    resolve_category_config(categories, input).map(|category| category.name.clone())
}

pub fn resolve_category_config<'a>(
    categories: &'a [CategoryConfig],
    input: &str,
) -> Option<&'a CategoryConfig> {
    let input_lower = input.trim();
    if input_lower.is_empty() {
        return None;
    }

    // Exact name match (case-insensitive).
    for cat in categories {
        if cat.name.eq_ignore_ascii_case(input_lower) {
            return Some(cat);
        }
    }

    // Alias glob match.
    for cat in categories {
        for alias in cat.aliases.split(',') {
            let alias = alias.trim();
            if !alias.is_empty()
                && weaver_server_base::runtime::glob::glob_match_ci(alias, input_lower)
            {
                return Some(cat);
            }
        }
    }

    None
}

pub fn resolve_submission_category(
    categories: &[CategoryConfig],
    input: Option<&str>,
) -> Result<Option<String>, CategoryValidationError> {
    let Some(input) = input else {
        return Ok(None);
    };
    let input = input.trim();
    if input.is_empty() {
        return Ok(None);
    }

    if let Some(configured) = resolve_category_config(categories, input) {
        if configured.dest_dir.as_deref().is_none_or(str::is_empty) {
            validate_category_path_component(&configured.name)?;
        }
        return Ok(Some(configured.name.clone()));
    }

    validate_category_path_component(input).map(Some)
}

// Resolve the configured completion parent for a category.
//
// Explicit destination overrides are trusted administrator input. Categories
// without an override remain constrained to a single safe path component
// beneath `complete_dir`.
pub fn completion_parent(
    complete_dir: &std::path::Path,
    categories: &[CategoryConfig],
    category: Option<&str>,
) -> Result<std::path::PathBuf, String> {
    let Some(category) = category.filter(|category| !category.is_empty()) else {
        return Ok(complete_dir.to_path_buf());
    };

    if let Some(custom_dest) = categories
        .iter()
        .find(|configured| configured.name.eq_ignore_ascii_case(category))
        .and_then(|configured| configured.dest_dir.as_deref())
        .filter(|destination| !destination.is_empty())
    {
        return Ok(std::path::PathBuf::from(custom_dest));
    }

    let category = validate_category_path_component(category)
        .map_err(|error| format!("unsafe completion category: {error}"))?;
    let parent = complete_dir.join(category);
    if !parent.starts_with(complete_dir) {
        return Err("unsafe completion category escaped the complete directory".to_string());
    }
    Ok(parent)
}

/// Whether `caller` may have a torrent's files saved or moved under `path`:
/// an admin anywhere, a key that only controls at or under the default save
/// folder, `complete_dir`, or a category's own folder. The one answer every
/// entry point that takes a save location asks.
///
/// This departs from qBittorrent, whose Web API takes any path from any
/// caller that may change torrents (`TorrentsController::addAction`,
/// src/webui/api/torrentscontroller.cpp:1150 and :1205; `setLocationAction`
/// :1762; `setSavePathAction` :1787), by the operator's ruling of
/// 2026-11-16 (PR 129 question 2).
///
/// The comparison is of names, never of the disk: `path` must be absolute
/// and have no `..`, `.` parts are dropped, and the result must start with
/// a configured folder as configured. A configured folder that is a
/// symbolic link is taken by its own name, so a path through the link
/// passes and the same place named through its target does not.
pub fn may_place(
    caller: weaver_server_base::security::CallerScope,
    path: &std::path::Path,
    complete_dir: &std::path::Path,
    categories: &[CategoryConfig],
) -> bool {
    if caller.is_admin() {
        return true;
    }
    if !caller.can_control() {
        return false;
    }
    let Some(path) = plain(path) else {
        return false;
    };
    std::iter::once(complete_dir.to_path_buf())
        .chain(
            categories
                .iter()
                .filter_map(|category| category.dest_dir.as_deref())
                .filter(|folder| !folder.is_empty())
                .map(std::path::PathBuf::from),
        )
        .filter_map(|folder| plain(&folder))
        .any(|folder| path.starts_with(folder))
}

// `path` absolute with its `.` parts dropped; None for a relative path or
// one with a `..`.
fn plain(path: &std::path::Path) -> Option<std::path::PathBuf> {
    use std::path::Component;
    if !path.is_absolute() {
        return None;
    }
    let mut plain = std::path::PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => return None,
            Component::CurDir => {}
            part => plain.push(part),
        }
    }
    Some(plain)
}

impl CategoryConfig {
    /// A category of `name` with every setting at its default: no folder of
    /// its own (it saves under the default save folder), no aliases, and
    /// everything else inherited.
    pub fn named(name: String) -> Self {
        Self {
            id: 0,
            name,
            dest_dir: None,
            aliases: String::new(),
            seeding: None,
            torrent_route: false,
            unpack: None,
            upload_cap: Default::default(),
            content_layout: None,
            incomplete: IncompleteFolder::Inherit,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn category_path_component_validation_is_cross_platform_and_lossless() {
        for (input, expected) in [
            ("movies", "movies"),
            ("TV HD", "TV HD"),
            ("日本語", "日本語"),
            ("movies-4k", "movies-4k"),
            (" .hidden ", ".hidden"),
            (" trailing ", "trailing"),
        ] {
            assert_eq!(
                validate_category_path_component(input).as_deref(),
                Ok(expected),
                "rejected {input:?}"
            );
        }

        for input in [
            "",
            "   ",
            "/tmp",
            "../../outside",
            "movies/4k",
            "movies\\4k",
            ".",
            "..",
            "C:",
            "C:\\outside",
            "\\\\server\\share",
            "CON",
            "NUL.txt",
            "trailing.",
            "bad*name",
            "bad\0name",
        ] {
            assert!(
                validate_category_path_component(input).is_err(),
                "accepted {input:?}"
            );
        }

        assert!(validate_category_path_component(&"a".repeat(241)).is_err());
    }

    #[test]
    fn configured_category_resolution_returns_the_canonical_record() {
        let categories = vec![CategoryConfig {
            incomplete: IncompleteFolder::Inherit,
            content_layout: None,
            upload_cap: Default::default(),
            seeding: None,
            torrent_route: false,
            unpack: None,
            id: 1,
            name: "Movies".to_string(),
            dest_dir: None,
            aliases: "film*, cinema".to_string(),
        }];

        assert_eq!(
            resolve_category(&categories, "movies").as_deref(),
            Some("Movies")
        );
        assert_eq!(
            resolve_category(&categories, "FILM-4K").as_deref(),
            Some("Movies")
        );
        assert_eq!(
            resolve_category(&categories, "cinema").as_deref(),
            Some("Movies")
        );
        assert_eq!(resolve_category(&categories, "tv"), None);
    }

    #[test]
    fn submission_resolution_canonicalizes_and_rejects_unsafe_fallbacks() {
        let categories = vec![
            CategoryConfig {
                incomplete: IncompleteFolder::Inherit,
                content_layout: None,
                upload_cap: Default::default(),
                seeding: None,
                torrent_route: false,
                unpack: None,
                id: 1,
                name: "Movies".to_string(),
                dest_dir: None,
                aliases: "film*".to_string(),
            },
            CategoryConfig {
                incomplete: IncompleteFolder::Inherit,
                content_layout: None,
                upload_cap: Default::default(),
                seeding: None,
                torrent_route: false,
                unpack: None,
                id: 2,
                name: "custom/name".to_string(),
                dest_dir: Some("/trusted/output".to_string()),
                aliases: "custom-safe-alias".to_string(),
            },
        ];

        assert_eq!(
            resolve_submission_category(&categories, Some("FILM-4K"))
                .unwrap()
                .as_deref(),
            Some("Movies")
        );
        assert_eq!(
            resolve_submission_category(&categories, Some(" unknown-safe "))
                .unwrap()
                .as_deref(),
            Some("unknown-safe")
        );
        assert_eq!(
            resolve_submission_category(&categories, Some("custom-safe-alias"))
                .unwrap()
                .as_deref(),
            Some("custom/name")
        );
        assert_eq!(
            resolve_submission_category(&categories, Some("   ")).unwrap(),
            None
        );
        assert!(resolve_submission_category(&categories, Some("../../outside")).is_err());

        let unsafe_without_override = vec![CategoryConfig {
            incomplete: IncompleteFolder::Inherit,
            content_layout: None,
            upload_cap: Default::default(),
            seeding: None,
            torrent_route: false,
            unpack: None,
            id: 3,
            name: "unsafe/name".to_string(),
            dest_dir: None,
            aliases: "unsafe-alias".to_string(),
        }];
        assert!(
            resolve_submission_category(&unsafe_without_override, Some("unsafe-alias")).is_err()
        );
    }

    // A key that only controls places under the default save folder or a
    // category's own folder, compared by name with no `..` escape; an
    // admin places anywhere.
    #[test]
    fn a_control_key_places_only_under_a_configured_folder() {
        use std::path::Path;
        use weaver_server_base::security::CallerScope;
        let root = if cfg!(windows) { "C:\\" } else { "/" };
        let at = |path: &str| Path::new(root).join(path);
        let complete = at("data/complete");
        let categories = [
            CategoryConfig {
                incomplete: IncompleteFolder::Inherit,
                content_layout: None,
                id: 1,
                name: "tv".into(),
                dest_dir: Some(at("media/tv").to_string_lossy().into_owned()),
                aliases: String::new(),
                seeding: None,
                torrent_route: false,
                unpack: None,
                upload_cap: Default::default(),
            },
            CategoryConfig {
                incomplete: IncompleteFolder::Inherit,
                content_layout: None,
                id: 2,
                name: "movies".into(),
                dest_dir: None,
                aliases: String::new(),
                seeding: None,
                torrent_route: false,
                unpack: None,
                upload_cap: Default::default(),
            },
        ];
        let control = |path: &Path| may_place(CallerScope::Control, path, &complete, &categories);
        for passes in [
            at("data/complete"),
            at("data/complete/shows"),
            at("data/complete/./movies/x"),
            at("media/tv"),
            at("media/tv/Show/Season 1"),
        ] {
            assert!(control(&passes), "{}", passes.display());
        }
        for refused in [
            at("data"),
            at("data/completed"),
            at("data/complete/../escape"),
            at("media/tv/../../etc"),
            at("media/movies"),
            at("elsewhere"),
            Path::new("complete/shows").to_path_buf(),
        ] {
            assert!(!control(&refused), "{}", refused.display());
        }
        for scope in [CallerScope::Read, CallerScope::ScriptRun] {
            assert!(!may_place(
                scope,
                &at("data/complete/x"),
                &complete,
                &categories
            ));
        }
        for scope in [CallerScope::Admin, CallerScope::Local] {
            assert!(may_place(scope, &at("elsewhere"), &complete, &categories));
        }
    }
}
