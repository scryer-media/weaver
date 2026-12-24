// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Live listing of the configured scripts directory.
//
// Nothing here is persisted: a script is whatever is in the directory when the
// listing runs, which is also when execution resolves it. Editing or renaming a
// script is editing or renaming a script.

use std::io;
use std::path::{Path, PathBuf};

use weaver_server_disk::store::{Disk, Location, Stat};

use super::manifest::{
    MAX_LEGACY_METADATA_BYTES, ManifestError, NZBGET_MANIFEST_FILE, apply_bare_script_declarations,
    bare_script_options, detect_bare_script_adapter, go_script_header, parse_nzbget_manifest,
};
use super::model::{PostProcessingValidationError, ScriptAdapter, ScriptManifest, ScriptName};

const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;

// A script that is present and parseable right now.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DiscoveredScript {
    pub name: ScriptName,
    // Package directory for a manifest package, or the scripts directory for a bare script.
    pub root: PathBuf,
    pub manifest: ScriptManifest,
}

// Something in the scripts directory that could not be listed, surfaced instead of hidden.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ScriptProblem {
    pub name: String,
    pub message: String,
}

// Everything the scripts directory currently offers.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct ScriptListing {
    pub scripts: Vec<DiscoveredScript>,
    pub problems: Vec<ScriptProblem>,
}

#[derive(Debug, thiserror::Error)]
pub enum ListingError {
    #[error("script '{0}' was not found in the scripts directory")]
    NotFound(String),
    #[error("script manifest is invalid: {0}")]
    Manifest(#[from] ManifestError),
    #[error("script is invalid: {0}")]
    Validation(#[from] PostProcessingValidationError),
    #[error("scripts directory could not be read: {0}")]
    Io(#[from] io::Error),
}

impl From<weaver_server_disk::store::DiskError> for ListingError {
    fn from(error: weaver_server_disk::store::DiskError) -> Self {
        Self::Io(error.into())
    }
}

// List every script under `root`, creating it when absent.
pub fn list_scripts(root: &Path) -> Result<ScriptListing, ListingError> {
    let disk = Disk::local();
    let folder = Location::local(root);
    if !disk.exists_blocking(&folder).unwrap_or(false) {
        disk.create_dir_all_blocking(&folder)?;
        return Ok(ScriptListing::default());
    }
    let mut entries = disk
        .list_blocking(&folder)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)?;
    entries.sort_by(|one, other| one.name().cmp(&other.name()));

    let mut listing = ScriptListing::default();
    for entry in entries {
        let path = root.join(entry.name());
        let raw_name = entry.name().to_string_lossy().into_owned();
        let stat = entry.stat_blocking()?;
        if stat.is_link() {
            continue;
        }
        let name = match ScriptName::new(raw_name.clone()) {
            Ok(name) => name,
            // Dotfiles and editor droppings are not scripts; only report names
            // that look intentional.
            Err(_) if raw_name.starts_with('.') => continue,
            Err(error) => {
                listing.problems.push(ScriptProblem {
                    name: raw_name,
                    message: error.to_string(),
                });
                continue;
            }
        };
        if stat.is_folder() {
            match read_manifest_package(&path, &name) {
                Ok(Some(script)) => listing.scripts.push(script),
                Ok(None) => {}
                Err(error) => listing.problems.push(ScriptProblem {
                    name: raw_name,
                    message: error.to_string(),
                }),
            }
        } else if stat.is_plain_file() && is_bare_script_candidate(&path, &stat) {
            match read_bare_script(root, &path, &name) {
                Ok(script) => listing.scripts.push(script),
                Err(error) => listing.problems.push(ScriptProblem {
                    name: raw_name,
                    message: error.to_string(),
                }),
            }
        }
    }
    for script in &listing.scripts {
        if !script.manifest.declaration_problems().is_empty() {
            listing.problems.push(ScriptProblem {
                name: script.name.to_string(),
                message: script.manifest.declaration_problems().join("; "),
            });
        }
    }
    Ok(listing)
}

// Resolve one script by name at execution time.
pub fn resolve_script(root: &Path, name: &ScriptName) -> Result<DiscoveredScript, ListingError> {
    let path = root.join(name.as_str());
    let stat = Disk::local()
        .stat_entry_blocking(&Location::local(&path))
        .map_err(|_| ListingError::NotFound(name.to_string()))?;
    if stat.is_link() {
        return Err(ListingError::NotFound(name.to_string()));
    }
    if stat.is_folder() {
        return read_manifest_package(&path, name)?
            .ok_or_else(|| ListingError::NotFound(name.to_string()));
    }
    if stat.is_plain_file() {
        return read_bare_script(root, &path, name);
    }
    Err(ListingError::NotFound(name.to_string()))
}

fn read_manifest_package(
    path: &Path,
    name: &ScriptName,
) -> Result<Option<DiscoveredScript>, ListingError> {
    let manifest_path = path.join(NZBGET_MANIFEST_FILE);
    let present = Disk::local()
        .stat_blocking(&Location::local(&manifest_path))
        .is_ok_and(|stat| stat.is_plain_file());
    if !present {
        return Ok(None);
    }
    let input = read_utf8_limited(&manifest_path, MAX_MANIFEST_BYTES)?;
    let manifest = parse_nzbget_manifest(&input)?;
    Ok(Some(DiscoveredScript {
        name: name.clone(),
        root: path.to_path_buf(),
        manifest,
    }))
}

fn read_bare_script(
    root: &Path,
    path: &Path,
    name: &ScriptName,
) -> Result<DiscoveredScript, ListingError> {
    let mut preamble = read_utf8_prefix(path, MAX_LEGACY_METADATA_BYTES as u64)?;
    if path
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("go"))
    {
        preamble = go_script_header(&preamble);
    }
    let adapter = detect_bare_script_adapter(&preamble);
    let compatibility_name = match adapter {
        ScriptAdapter::Nzbget => Some(super::model::NzbgetCompatibilityName::new(
            name.as_str().to_string(),
        )?),
        ScriptAdapter::Sabnzbd => None,
    };
    let manifest = ScriptManifest::new(
        adapter,
        compatibility_name,
        name.as_str().to_string(),
        None,
        name.as_str().to_string(),
        vec![],
        bare_script_options(&preamble),
    )?;
    Ok(DiscoveredScript {
        name: name.clone(),
        root: root.to_path_buf(),
        manifest: apply_bare_script_declarations(manifest, &preamble),
    })
}

// A regular file counts as a script when it carries a known script extension or
// the executable bit, which is what both oracles list. A Go source file is
// weaver's own addition to the extensions.
fn is_bare_script_candidate(path: &Path, stat: &Stat) -> bool {
    let known_extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| {
            matches!(
                extension.to_ascii_lowercase().as_str(),
                "sh" | "bash" | "py" | "pl" | "rb" | "ps1" | "bat" | "cmd" | "exe" | "go"
            )
        });
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        known_extension
            || stat
                .permissions
                .as_ref()
                .is_some_and(|permissions| permissions.mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        let _ = stat;
        known_extension
    }
}

fn read_utf8_limited(path: &Path, limit: u64) -> Result<String, ListingError> {
    let stat = Disk::local().stat_blocking(&Location::local(path))?;
    if stat.len > limit {
        return Err(ManifestError::TooLarge.into());
    }
    let bytes = read_first(path, limit + 1)?;
    // It may have grown since its size was asked for.
    if bytes.len() as u64 > limit {
        return Err(ManifestError::TooLarge.into());
    }
    String::from_utf8(bytes).map_err(|_| ManifestError::NotUtf8.into())
}

fn read_first(path: &Path, most: u64) -> io::Result<Vec<u8>> {
    Ok(Disk::local().read_first_blocking(&Location::local(path), most)?)
}

fn read_utf8_prefix(path: &Path, limit: u64) -> Result<String, ListingError> {
    let mut bytes = read_first(path, limit + 1)?;
    if bytes.len() > limit as usize {
        bytes.truncate(limit as usize);
        // Do not interpret a declaration cut off by the metadata byte bound.
        let complete = bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |i| i + 1);
        bytes.truncate(complete);
    }
    Ok(String::from_utf8_lossy_owned(bytes))
}
