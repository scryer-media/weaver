// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashMap;

use crate::{
    ImportError, ImportedScript, ImportedValue, MAX_SCRIPT_OPTIONS, MAX_SCRIPTS, ScriptOption,
    ScriptTrigger,
};

/// Gathers what a config says about each script under the script's name.
pub(crate) struct ScriptSet {
    scripts: Vec<ImportedScript>,
    index: HashMap<String, usize>,
    ignore_case: bool,
}

impl ScriptSet {
    pub(crate) fn new(ignore_case: bool) -> Self {
        Self {
            scripts: Vec::new(),
            index: HashMap::new(),
            ignore_case,
        }
    }

    fn entry(&mut self, name: &str) -> Result<&mut ImportedScript, ImportError> {
        let key = if self.ignore_case {
            name.to_ascii_lowercase()
        } else {
            name.to_owned()
        };
        let position = match self.index.get(&key) {
            Some(position) => *position,
            None => {
                if self.scripts.len() == MAX_SCRIPTS {
                    return Err(ImportError::TooManyScripts);
                }
                self.scripts.push(ImportedScript {
                    file_name: name.to_owned(),
                    triggers: Vec::new(),
                    is_default: false,
                    categories: Vec::new(),
                    options: Vec::new(),
                });
                self.index.insert(key, self.scripts.len() - 1);
                self.scripts.len() - 1
            }
        };
        Ok(&mut self.scripts[position])
    }

    /// Gives the script's name as it was first written.
    pub(crate) fn trigger(
        &mut self,
        name: &str,
        trigger: ScriptTrigger,
    ) -> Result<&str, ImportError> {
        let script = self.entry(name)?;
        if !script.triggers.contains(&trigger) {
            script.triggers.push(trigger);
        }
        Ok(&script.file_name)
    }

    pub(crate) fn make_default(&mut self, name: &str) -> Result<(), ImportError> {
        self.entry(name)?.is_default = true;
        Ok(())
    }

    /// Categories are bound one after the other, so a repeat is the last one.
    pub(crate) fn bind(&mut self, name: &str, category: &str) -> Result<(), ImportError> {
        let script = self.entry(name)?;
        if script.categories.last().is_none_or(|last| last != category) {
            script.categories.push(category.to_owned());
        }
        Ok(())
    }

    pub(crate) fn option(
        &mut self,
        script: &str,
        name: &str,
        value: ImportedValue,
    ) -> Result<(), ImportError> {
        let script = self.entry(script)?;
        if script.options.len() == MAX_SCRIPT_OPTIONS {
            return Err(ImportError::TooManyScriptOptions);
        }
        script.options.push(ScriptOption {
            name: name.to_owned(),
            value,
        });
        Ok(())
    }

    pub(crate) fn into_scripts(self) -> Vec<ImportedScript> {
        self.scripts
    }
}
