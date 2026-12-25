// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Which script each name of a config stands for.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use weaver_server_core::post_processing::listing::{
    DiscoveredScript, ListingError, ScriptListing, list_scripts, resolve_script,
};
use weaver_server_core::post_processing::model::{ScriptAdapter, ScriptName};
use weaver_server_disk::store::{Disk, Location};
use weaver_server_import::{
    ImportedSchedule, ImportedScheduleAction, ImportedScript, SourceClient,
};

use super::types::{ImportScheduleState, ImportScriptState};

/// The names that stand for more than one script, and for how many.
#[derive(Default)]
pub(super) struct ScriptNames {
    several: HashMap<String, u32>,
}

/// What a script's name leads to in the scripts folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ScriptAt {
    Found,
    Missing,
    NotValid,
    Ambiguous,
}

impl ScriptNames {
    /// Gives each script of the config the name it has in `folder`, in the
    /// schedules that run it too. Two names of one script become one script.
    ///
    /// Only NZBGet names a script by something else than its file. A name that
    /// leads nowhere, or to more than one script, stays as it is written.
    pub(super) fn resolve(
        client: SourceClient,
        folder: &Path,
        scripts: &mut Vec<ImportedScript>,
        schedules: &mut [ImportedSchedule],
    ) -> Self {
        match client {
            SourceClient::Nzbget => {}
            SourceClient::Sabnzbd | SourceClient::Qbittorrent => return Self::default(),
        }
        if scripts.is_empty() {
            return Self::default();
        }
        // A folder that cannot be read has no script to name.
        let listing = list_scripts(folder).unwrap_or_default();
        let known = NzbgetNames::of(folder, &listing);
        let mut names = Self::default();
        let mut renamed: HashMap<String, String> = HashMap::new();
        for script in scripts.iter_mut() {
            match known.find(&script.file_name) {
                Named::Script(name) if name != script.file_name => {
                    let written = std::mem::replace(&mut script.file_name, name.to_owned());
                    renamed.insert(written, name.to_owned());
                }
                Named::Script(_) | Named::Nothing => {}
                Named::Several(count) => {
                    names.several.insert(script.file_name.clone(), count);
                }
            }
        }
        if renamed.is_empty() {
            return names;
        }
        for schedule in schedules {
            if let ImportedScheduleAction::RunScript(script) = &mut schedule.action
                && let Some(name) = renamed.get(script)
            {
                script.clone_from(name);
            }
        }
        *scripts = merged(std::mem::take(scripts));
        names
    }

    /// How many scripts the name stands for, when that is more than one.
    pub(super) fn candidates(&self, name: &str) -> Option<u32> {
        self.several.get(name).copied()
    }

    /// What saving a job for the script would find.
    pub(super) fn look(&self, folder: &Path, name: &str) -> ScriptAt {
        if self.several.contains_key(name) {
            return ScriptAt::Ambiguous;
        }
        // A name no script can have is a script that is not there.
        let Ok(name) = ScriptName::new(name) else {
            return ScriptAt::Missing;
        };
        match resolve_script(folder, &name) {
            Ok(_) => ScriptAt::Found,
            Err(ListingError::NotFound(_)) => ScriptAt::Missing,
            Err(ListingError::Manifest(_) | ListingError::Validation(_) | ListingError::Io(_)) => {
                ScriptAt::NotValid
            }
        }
    }
}

impl From<ScriptAt> for ImportScriptState {
    fn from(at: ScriptAt) -> Self {
        match at {
            ScriptAt::Found => Self::Found,
            ScriptAt::Missing => Self::Missing,
            ScriptAt::NotValid => Self::NotValid,
            ScriptAt::Ambiguous => Self::Ambiguous,
        }
    }
}

impl From<ScriptAt> for ImportScheduleState {
    fn from(at: ScriptAt) -> Self {
        match at {
            ScriptAt::Found => Self::CanAdd,
            ScriptAt::Missing => Self::ScriptMissing,
            ScriptAt::NotValid => Self::ScriptNotValid,
            ScriptAt::Ambiguous => Self::ScriptAmbiguous,
        }
    }
}

// Scripts under one name, in the place of the first. An option given twice
// keeps its first value.
fn merged(scripts: Vec<ImportedScript>) -> Vec<ImportedScript> {
    let mut places: HashMap<String, usize> = HashMap::new();
    let mut found: Vec<ImportedScript> = Vec::with_capacity(scripts.len());
    for script in scripts {
        let Some(&place) = places.get(&script.file_name) else {
            places.insert(script.file_name.clone(), found.len());
            found.push(script);
            continue;
        };
        let first = &mut found[place];
        first.is_default |= script.is_default;
        for trigger in script.triggers {
            if !first.triggers.contains(&trigger) {
                first.triggers.push(trigger);
            }
        }
        let categories: HashSet<String> = first.categories.iter().cloned().collect();
        first.categories.extend(
            script
                .categories
                .into_iter()
                .filter(|category| !categories.contains(category)),
        );
        let options: HashSet<String> = first
            .options
            .iter()
            .map(|option| option.name.clone())
            .collect();
        first.options.extend(
            script
                .options
                .into_iter()
                .filter(|option| !options.contains(&option.name)),
        );
    }
    found
}

enum Named<'a> {
    Nothing,
    Script(&'a str),
    Several(u32),
}

// The scripts of a folder under the names NZBGet has for them.
struct NzbgetNames<'a> {
    files: HashSet<&'a str>,
    packages: HashMap<&'a str, Vec<&'a str>>,
    loose: HashMap<&'a str, Vec<Loose<'a>>>,
}

struct Loose<'a> {
    file: &'a str,
    // NZBGet reads only a file with its own header as a script.
    for_nzbget: bool,
}

impl<'a> NzbgetNames<'a> {
    fn of(folder: &Path, listing: &'a ScriptListing) -> Self {
        let mut names = Self {
            files: listing
                .scripts
                .iter()
                .map(|script| script.name.as_str())
                .collect(),
            packages: HashMap::new(),
            loose: HashMap::new(),
        };
        for script in &listing.scripts {
            let file = script.name.as_str();
            if is_package(folder, script) {
                if let Some(name) = script.manifest.compatibility_name() {
                    names.packages.entry(name.as_str()).or_default().push(file);
                }
            } else {
                names.add_loose(
                    file,
                    match script.manifest.adapter() {
                        ScriptAdapter::Nzbget => true,
                        ScriptAdapter::Sabnzbd => false,
                    },
                );
            }
        }
        for problem in &listing.problems {
            // A script that is listed can have a problem too.
            let file = problem.name.as_str();
            if !names.files.contains(file)
                && ScriptName::new(file).is_ok()
                && Disk::local()
                    .stat_blocking(&Location::local(folder.join(file)))
                    .is_ok_and(|found| found.is_plain_file())
            {
                names.files.insert(file);
                names.add_loose(file, true);
            }
        }
        names
    }

    fn add_loose(&mut self, file: &'a str, for_nzbget: bool) {
        let name = file.rsplit_once('.').map_or(file, |(name, _)| name);
        self.loose
            .entry(name)
            .or_default()
            .push(Loose { file, for_nzbget });
    }

    fn find(&self, name: &str) -> Named<'a> {
        if let Some(packages) = self.packages.get(name) {
            return one_of(packages);
        }
        if let Some(file) = self.files.get(name) {
            return Named::Script(file);
        }
        let Some(loose) = self.loose.get(name) else {
            return Named::Nothing;
        };
        let any = !loose.iter().any(|script| script.for_nzbget);
        let files: Vec<&str> = loose
            .iter()
            .filter(|script| any || script.for_nzbget)
            .map(|script| script.file)
            .collect();
        one_of(&files)
    }
}

// NZBGet takes the first the folder gives it, which is in no fixed order.
fn one_of<'a>(files: &[&'a str]) -> Named<'a> {
    match files {
        [] => Named::Nothing,
        [file] => Named::Script(file),
        several => Named::Several(several.len() as u32),
    }
}

// A package has a folder of its own; a loose file is in the scripts folder.
fn is_package(folder: &Path, script: &DiscoveredScript) -> bool {
    script.root != folder
}
