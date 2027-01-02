// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The tar + zstd writer and the manifest that describes what went in.
//
// Components are collected before the archive is written, each one carrying
// either its bytes or the error that stopped it. A component that failed is
// still *named* in the manifest with its error, because "the pipeline snapshot
// is missing" and "the pipeline snapshot was never asked for" are different
// bug reports, and the archive is the only place that difference survives.

use std::io::Write;

use serde::{Deserialize, Serialize};

use super::bounded::ComponentReason;
use super::stored_read::{ReadStep, StepReason, StepState};

// zstd level 10: roughly an order of magnitude smaller than the raw log text
// for a few hundred milliseconds of CPU on the sizes this package carries.
const ZSTD_LEVEL: i32 = 10;

// One collected file, or the reason there is no file.
pub(super) struct Component {
    pub(super) name: String,
    pub(super) form: Form,
    pub(super) outcome: Result<Vec<u8>, String>,
    // A stable code for why there is no file, or why the file is partial,
    // beside the sentence in `outcome`. `None` where nothing tells it apart.
    pub(super) reason: Option<ComponentReason>,
    // The component's form when the stand-in table cannot be built, set
    // where it is created and only for a component that names nothing by
    // construction: numbers, booleans and fixed codes, with no text read from
    // the operator, the OS or the database. A component without one is left
    // out with the rest.
    pub(super) without_table: Option<Result<Vec<u8>, String>>,
    // What a file that shipped is short of, when it is short of anything:
    // the manifest lists it beside the file, so a reader can tell a short
    // file from a whole one.
    pub(super) partial: Option<String>,
}

// How a component's bytes are read, which is how the sanitizer reaches the
// names inside them without rewriting anything else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Form {
    // Plain text: logs and metrics.
    Text,
    // A JSON document, sanitized value by value.
    Json,
    // A TOML document, sanitized value by value.
    Toml,
    // A gzip stream of text, as collected: a rotated log.
    Gzip,
    // The text a `Gzip` stream held, opened for sanitizing and compressed
    // again once sanitized.
    GzipText,
}

impl Component {
    pub(super) fn bytes(name: impl Into<String>, data: Vec<u8>) -> Self {
        Self::of_form(name, Form::Text, data)
    }

    pub(super) fn gzip(name: impl Into<String>, data: Vec<u8>) -> Self {
        Self::of_form(name, Form::Gzip, data)
    }

    pub(super) fn toml(name: impl Into<String>, document: impl Into<String>) -> Self {
        Self::of_form(name, Form::Toml, document.into().into_bytes())
    }

    fn of_form(name: impl Into<String>, form: Form, data: Vec<u8>) -> Self {
        Self {
            name: name.into(),
            form,
            outcome: Ok(data),
            reason: None,
            without_table: None,
            partial: None,
        }
    }

    pub(super) fn text(name: impl Into<String>, data: impl Into<String>) -> Self {
        Self::bytes(name, data.into().into_bytes())
    }

    pub(super) fn failed(name: impl Into<String>, error: impl std::fmt::Display) -> Self {
        Self {
            name: name.into(),
            form: Form::Text,
            outcome: Err(error.to_string()),
            reason: None,
            without_table: None,
            partial: None,
        }
    }

    // A component that failed for a reason a reader can tell apart.
    pub(super) fn failed_because(
        name: impl Into<String>,
        reason: ComponentReason,
        error: impl std::fmt::Display,
    ) -> Self {
        Self {
            reason: Some(reason),
            ..Self::failed(name, error)
        }
    }

    // Marks a component whose outcome names nothing as it stands, so it
    // ships as it is when the stand-in table cannot be built.
    pub(super) fn names_nothing(self) -> Self {
        let without_table = Some(self.outcome.clone());
        Self {
            without_table,
            ..self
        }
    }

    // Marks a component that ships as `outcome` when the stand-in table
    // cannot be built: the same facts with every sentence that may carry a
    // name replaced by a fixed one.
    pub(super) fn names_nothing_as(self, outcome: Result<Vec<u8>, String>) -> Self {
        Self {
            without_table: Some(outcome),
            ..self
        }
    }

    // Serializes a value, turning a serialization failure into the component's
    // error rather than into a failure of the whole package.
    pub(super) fn json<T: Serialize>(name: impl Into<String>, value: &T) -> Self {
        let name = name.into();
        match weaver_json::to_vec_pretty(value) {
            Ok(data) => Self::of_form(name, Form::Json, data),
            Err(error) => Self::failed(name, error),
        }
    }
}

// What the archive says about itself.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Manifest {
    pub(super) weaver_version: String,
    pub(super) generated_at_utc: String,
    pub(super) sanitized: ManifestSanitized,
    pub(super) files: Vec<ManifestFile>,
    pub(super) errors: Vec<ManifestError>,
}

// The package's names are stand-ins: how many there are, and what was
// replaced.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct ManifestSanitized {
    pub(super) stand_ins: u64,
    // Every finished job the history holds; names are read for the 2,000
    // most recent. `None` when the history could not be read.
    pub(super) history_jobs_total: Option<u64>,
    pub(super) note: String,
    // How complete the stand-in table was, step by step.
    #[serde(default)]
    pub(super) table: ManifestTable,
}

// What the stand-in table read, and what covered the rest.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct ManifestTable {
    // Every step read all it set out to.
    pub(super) complete: bool,
    pub(super) steps: Vec<ManifestStep>,
    // Stand-ins of names the table read, and stand-ins the field rule gave
    // names it did not hold.
    pub(super) names_from_table: u64,
    pub(super) names_from_fallback: u64,
    // Jobs named from the queue in memory because the read did not reach
    // them, and jobs whose names were not all read.
    pub(super) jobs_from_memory: u64,
    pub(super) jobs_not_fully_read: u64,
    // How long the read ran, in milliseconds.
    pub(super) read_ms: u64,
    // What covered the names the table did not read, when it did not read
    // them all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) fallback: Option<String>,
}

// One step of the stand-in read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ManifestStep {
    pub(super) step: ReadStep,
    pub(super) state: StepState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) read: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) of: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) reason: Option<StepReason>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct ManifestFile {
    pub(super) name: String,
    pub(super) bytes: u64,
    // What the file is short of; absent for a whole file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) partial: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct ManifestError {
    pub(super) name: String,
    pub(super) error: String,
    // The stable code beside the sentence, when the failure has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) reason: Option<ComponentReason>,
}

// The archive name, which is also the download filename.
pub(super) fn archive_filename(generated_at_utc: &str) -> String {
    // `:` is not a legal filename character on Windows, and the desktop
    // wrapper's save dialog is the primary destination for this download.
    let stamp = generated_at_utc.replace([':'], "-");
    format!("weaver-diagnostics-{stamp}.tar.zst")
}

// Writes every component into one zstd-compressed tar stream, appending a
// manifest that lists what made it in and what did not.
//
// The manifest is written last and describes itself as well, so a reader can
// check the listing against the entries without knowing the write order.
pub(super) fn build_archive(
    components: Vec<Component>,
    weaver_version: &str,
    generated_at_utc: &str,
    sanitized: ManifestSanitized,
) -> std::io::Result<Vec<u8>> {
    let mut files = Vec::new();
    let mut errors = Vec::new();
    let mut payloads = Vec::new();

    for component in components {
        match component.outcome {
            Ok(data) => {
                files.push(ManifestFile {
                    name: component.name.clone(),
                    bytes: data.len() as u64,
                    partial: component.partial.clone(),
                });
                payloads.push((component.name, data));
            }
            Err(error) => errors.push(ManifestError {
                name: component.name,
                error,
                reason: component.reason,
            }),
        }
    }

    let mut manifest = Manifest {
        weaver_version: weaver_version.to_string(),
        generated_at_utc: generated_at_utc.to_string(),
        sanitized,
        files,
        errors,
    };
    // The manifest lists itself, so its own size has to be known before it is
    // serialized. Reserve the entry with a placeholder, serialize, then correct
    // the size in a second pass — the listing is short and the second
    // serialization cannot change its own length, because only a numeric field
    // moves and it is rewritten to the value that makes it true.
    manifest.files.push(ManifestFile {
        name: MANIFEST_NAME.to_string(),
        bytes: 0,
        partial: None,
    });
    let mut manifest_bytes = weaver_json::to_vec_pretty(&manifest)
        .map_err(|error| std::io::Error::other(ManifestUnwritten(error)))?;
    for _ in 0..4 {
        let measured = manifest_bytes.len() as u64;
        if let Some(entry) = manifest
            .files
            .iter_mut()
            .find(|entry| entry.name == MANIFEST_NAME)
        {
            if entry.bytes == measured {
                break;
            }
            entry.bytes = measured;
        }
        manifest_bytes = weaver_json::to_vec_pretty(&manifest)
            .map_err(|error| std::io::Error::other(ManifestUnwritten(error)))?;
    }
    payloads.push((MANIFEST_NAME.to_string(), manifest_bytes));

    let encoder = zstd::Encoder::new(Vec::new(), ZSTD_LEVEL)?;
    let mut tar = tar::Builder::new(encoder);
    for (name, data) in payloads {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_mtime(0);
        header.set_cksum();
        tar.append_data(&mut header, &name, data.as_slice())?;
    }
    let encoder = tar.into_inner()?;
    let mut buffer = encoder.finish()?;
    buffer.flush()?;
    Ok(buffer)
}

pub(super) const MANIFEST_NAME: &str = "manifest.json";

// The package's own manifest could not be written out.
#[derive(Debug)]
struct ManifestUnwritten(weaver_json::JsonError);

impl std::fmt::Display for ManifestUnwritten {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "manifest serialization failed: {}", self.0)
    }
}

impl std::error::Error for ManifestUnwritten {}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    fn unpack(archive: &[u8]) -> Vec<(String, Vec<u8>)> {
        let decoded = zstd::decode_all(archive).expect("archive decompresses");
        let mut reader = tar::Archive::new(decoded.as_slice());
        reader
            .entries()
            .expect("entries")
            .map(|entry| {
                let mut entry = entry.expect("entry");
                let name = entry.path().expect("path").display().to_string();
                let mut data = Vec::new();
                entry.read_to_end(&mut data).expect("entry body");
                (name, data)
            })
            .collect()
    }

    #[test]
    fn archive_round_trips_components_and_manifest() {
        let archive = build_archive(
            vec![
                Component::text("metrics-1.txt", "weaver_build_info 1\n"),
                Component::json("host.json", &serde_json::json!({ "arch": "test-arch" })),
                Component::failed("pipeline-internals.json", "scheduler channel closed"),
            ],
            "0.0.0-test",
            "2000-01-01T00:00:00Z",
            ManifestSanitized {
                stand_ins: 7,
                history_jobs_total: Some(2001),
                note: "test".to_string(),
                table: ManifestTable::default(),
            },
        )
        .expect("archive builds");

        let entries = unpack(&archive);
        let names: Vec<&str> = entries.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            names,
            vec!["metrics-1.txt", "host.json", "manifest.json"],
            "a failed component contributes no entry"
        );

        let manifest_bytes = &entries
            .iter()
            .find(|(name, _)| name == MANIFEST_NAME)
            .expect("manifest entry")
            .1;
        let manifest: Manifest = serde_json::from_slice(manifest_bytes).expect("manifest parses");
        for (name, bytes) in &entries[1..] {
            let tree: serde_json::Value = serde_json::from_slice(bytes).expect("json");
            let old = serde_json::to_string_pretty(&tree).expect("json");
            assert_eq!(std::str::from_utf8(bytes), Ok(old.as_str()), "{name}");
        }

        assert_eq!(manifest.weaver_version, "0.0.0-test");
        assert_eq!(manifest.generated_at_utc, "2000-01-01T00:00:00Z");
        assert_eq!(manifest.sanitized.stand_ins, 7);
        assert_eq!(manifest.sanitized.history_jobs_total, Some(2001));
        assert_eq!(manifest.errors.len(), 1);
        assert_eq!(manifest.errors[0].name, "pipeline-internals.json");
        assert!(manifest.errors[0].error.contains("channel closed"));

        for (name, data) in &entries {
            let listed = manifest
                .files
                .iter()
                .find(|entry| &entry.name == name)
                .unwrap_or_else(|| panic!("{name} is listed in the manifest"));
            assert_eq!(listed.bytes, data.len() as u64, "{name}");
        }
        assert_eq!(manifest.files.len(), entries.len());
    }

    #[test]
    fn archive_filename_is_safe_on_every_platform() {
        let filename = archive_filename("2026-09-11T04:05:06Z");
        assert_eq!(filename, "weaver-diagnostics-2026-09-11T04-05-06Z.tar.zst");
        assert!(!filename.contains(':'));
    }
}
