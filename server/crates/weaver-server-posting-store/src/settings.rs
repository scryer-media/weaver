// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Posting settings as the operator saves them: sparse, every field unset
// until set, so an unset one follows Weaver's built-in value. A job's
// settings resolve through four layers, the first with a value winning:
// the job's own overrides, the profile it names, the saved defaults, and
// the built-in values. Groups and From have no built-in value. Neither a
// password nor a job seed is ever stored here.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use weaver_posting::{
    DEFAULT_ARTICLE_BYTES, DEFAULT_CHECK_DELAY, DEFAULT_LINE_LENGTH, IdentityPlan, JobSeed,
    JobSettings, MAX_LZMA2_LEVEL, Obfuscation, Packaging, PostLimits, Recovery, SettingsError,
    SevenZCodec, SevenZSettings, validate_settings,
};

// The settings key the saved defaults are kept under.
pub const POSTING_DEFAULTS_KEY: &str = "posting.defaults";
// The format of the stored JSON.
pub const SETTINGS_VERSION: u32 = 1;
// The most one stored set of settings may take, encoded.
pub const MAX_SETTINGS_BYTES: usize = 64 * 1024;
// The most profiles there may be.
pub const MAX_PROFILES: usize = 200;
pub const MAX_PROFILE_NAME_BYTES: usize = 128;
// The built-in lane count: no cap of the job's own, so the connections of
// the servers that may post bound it when a run starts.
pub const BUILT_IN_LANES: usize = u32::MAX as usize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObfuscationSetting {
    None,
    Names,
    Full,
}

impl From<ObfuscationSetting> for Obfuscation {
    fn from(value: ObfuscationSetting) -> Self {
        match value {
            ObfuscationSetting::None => Self::None,
            ObfuscationSetting::Names => Self::Names,
            ObfuscationSetting::Full => Self::Full,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoverySetting {
    None,
    Par2,
    Par3,
    Par2AndPar3,
}

impl From<RecoverySetting> for Recovery {
    fn from(value: RecoverySetting) -> Self {
        match value {
            RecoverySetting::None => Self::None,
            RecoverySetting::Par2 => Self::Par2,
            RecoverySetting::Par3 => Self::Par3,
            RecoverySetting::Par2AndPar3 => Self::Par2AndPar3,
        }
    }
}

// What is posted: the files themselves, or one 7z archive of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PackagingSetting {
    Direct,
    SevenZ,
}

// How a 7z archive codes its bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CodecSetting {
    Store,
    Lzma2,
    Zstd,
}

// The level a compressing codec takes when no layer sets one.
pub const BUILT_IN_LZMA2_LEVEL: u8 = 5;
pub const BUILT_IN_ZSTD_LEVEL: u8 = 3;

// One layer of posting settings. Durations are milliseconds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PostingSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub groups: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub obfuscation: Option<ObfuscationSetting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub article_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line_length: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub check: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub check_delay_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected_retries: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected_reposts: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub check_tries: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recheck_delay_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_reposts: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resends: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub busy_retry_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery: Option<RecoverySetting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lane_count: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub packaging: Option<PackagingSetting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub codec: Option<CodecSetting>,
    // The compressing codec's level; a stored archive has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub level: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub solid: Option<bool>,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    version: u32,
    #[serde(flatten)]
    settings: PostingSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SettingsDecodeError {
    #[error("the stored posting settings are {0} bytes, over the {MAX_SETTINGS_BYTES} byte bound")]
    TooLarge(usize),
    #[error("the stored posting settings are of version {0}, which this Weaver does not read")]
    Version(u32),
    #[error("the stored posting settings do not parse: {0}")]
    Parse(String),
}

// `settings` as stored, refused past the bound.
pub fn encode_settings(settings: &PostingSettings) -> Result<String, SettingsDecodeError> {
    let text = serde_json::to_string(&Stored {
        version: SETTINGS_VERSION,
        settings: settings.clone(),
    })
    .map_err(|error| SettingsDecodeError::Parse(error.to_string()))?;
    if text.len() > MAX_SETTINGS_BYTES {
        return Err(SettingsDecodeError::TooLarge(text.len()));
    }
    Ok(text)
}

pub fn decode_settings(text: &str) -> Result<PostingSettings, SettingsDecodeError> {
    if text.len() > MAX_SETTINGS_BYTES {
        return Err(SettingsDecodeError::TooLarge(text.len()));
    }
    let stored: Stored = serde_json::from_str(text)
        .map_err(|error| SettingsDecodeError::Parse(error.to_string()))?;
    if stored.version != SETTINGS_VERSION {
        return Err(SettingsDecodeError::Version(stored.version));
    }
    Ok(stored.settings)
}

// Whether a profile may be called `name`.
pub fn check_profile_name(name: &str) -> bool {
    !name.trim().is_empty()
        && name.len() <= MAX_PROFILE_NAME_BYTES
        && !name.chars().any(char::is_control)
}

// Which layer a resolved value came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layer {
    Job,
    Profile,
    Defaults,
    BuiltIn,
}

impl Layer {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Job => "job",
            Self::Profile => "profile",
            Self::Defaults => "defaults",
            Self::BuiltIn => "built_in",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved<T> {
    pub value: T,
    pub layer: Layer,
}

// Every setting a job runs with, and where each came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSettings {
    pub groups: Resolved<Vec<String>>,
    pub from: Resolved<String>,
    pub domain: Resolved<Option<String>>,
    pub obfuscation: Resolved<ObfuscationSetting>,
    pub article_bytes: Resolved<u64>,
    pub line_length: Resolved<u32>,
    pub check: Resolved<bool>,
    pub check_delay_ms: Resolved<u64>,
    pub rejected_retries: Resolved<u32>,
    pub rejected_reposts: Resolved<u32>,
    pub check_tries: Resolved<u32>,
    pub recheck_delay_ms: Resolved<u64>,
    pub missing_reposts: Resolved<u32>,
    pub resends: Resolved<u32>,
    pub busy_retry_ms: Resolved<u64>,
    pub recovery: Resolved<RecoverySetting>,
    pub lane_count: Resolved<u32>,
    pub packaging: Resolved<PackagingSetting>,
    pub codec: Resolved<CodecSetting>,
    // With no layer's value, the resolved codec's own built-in level.
    pub level: Resolved<u8>,
    pub solid: Resolved<bool>,
}

// Why a job's settings cannot resolve.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ResolveError {
    #[error("no layer names a newsgroup: the job, its profile or the saved defaults must")]
    NoGroups,
    #[error("no layer names a From: the job, its profile or the saved defaults must")]
    NoFrom,
}

fn pick<T: Clone>(
    layers: &[(&PostingSettings, Layer); 3],
    field: impl Fn(&PostingSettings) -> Option<T>,
    built_in: Option<T>,
) -> Option<Resolved<T>> {
    layers
        .iter()
        .find_map(|(settings, layer)| {
            field(settings).map(|value| Resolved {
                value,
                layer: *layer,
            })
        })
        .or_else(|| {
            built_in.map(|value| Resolved {
                value,
                layer: Layer::BuiltIn,
            })
        })
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

// Resolve `job` over `profile` over `defaults` over the built-in values.
pub fn resolve(
    job: &PostingSettings,
    profile: &PostingSettings,
    defaults: &PostingSettings,
) -> Result<ResolvedSettings, ResolveError> {
    let layers = [
        (job, Layer::Job),
        (profile, Layer::Profile),
        (defaults, Layer::Defaults),
    ];
    let limits = PostLimits::default();
    let groups = pick(&layers, |s| s.groups.clone(), None).ok_or(ResolveError::NoGroups)?;
    let from = pick(&layers, |s| s.from.clone(), None).ok_or(ResolveError::NoFrom)?;
    // Each `pick` below has a built-in value, so it always resolves.
    macro_rules! with_built_in {
        ($field:ident, $built_in:expr) => {
            pick(&layers, |s| s.$field.clone(), Some($built_in)).unwrap_or(Resolved {
                value: $built_in,
                layer: Layer::BuiltIn,
            })
        };
    }
    let domain = pick(&layers, |s| s.domain.clone().map(Some), Some(None)).unwrap_or(Resolved {
        value: None,
        layer: Layer::BuiltIn,
    });
    let codec = with_built_in!(codec, CodecSetting::Store);
    let level = with_built_in!(
        level,
        match codec.value {
            CodecSetting::Zstd => BUILT_IN_ZSTD_LEVEL,
            CodecSetting::Store | CodecSetting::Lzma2 => BUILT_IN_LZMA2_LEVEL,
        }
    );
    Ok(ResolvedSettings {
        groups,
        from,
        domain,
        obfuscation: with_built_in!(obfuscation, ObfuscationSetting::None),
        article_bytes: with_built_in!(article_bytes, DEFAULT_ARTICLE_BYTES),
        line_length: with_built_in!(line_length, DEFAULT_LINE_LENGTH as u32),
        check: with_built_in!(check, true),
        check_delay_ms: with_built_in!(check_delay_ms, millis(DEFAULT_CHECK_DELAY)),
        rejected_retries: with_built_in!(rejected_retries, limits.rejected_retries),
        rejected_reposts: with_built_in!(rejected_reposts, limits.rejected_reposts),
        check_tries: with_built_in!(check_tries, limits.check_tries),
        recheck_delay_ms: with_built_in!(recheck_delay_ms, millis(limits.recheck_delay)),
        missing_reposts: with_built_in!(missing_reposts, limits.missing_reposts),
        resends: with_built_in!(resends, limits.resends),
        busy_retry_ms: with_built_in!(busy_retry_ms, millis(limits.busy_retry)),
        recovery: with_built_in!(recovery, RecoverySetting::Par2),
        lane_count: with_built_in!(lane_count, BUILT_IN_LANES as u32),
        packaging: with_built_in!(packaging, PackagingSetting::Direct),
        codec,
        level,
        solid: with_built_in!(solid, false),
    })
}

impl ResolvedSettings {
    // The engine's settings: these values with `seed` and the job's date.
    pub fn job_settings(&self, seed: JobSeed, date_unix: u64) -> JobSettings {
        JobSettings {
            article_bytes: self.article_bytes.value,
            line_length: self.line_length.value as usize,
            identity: IdentityPlan {
                seed,
                obfuscation: self.obfuscation.value.into(),
                from: self.from.value.clone(),
                domain: self.domain.value.clone(),
            },
            groups: self.groups.value.clone(),
            date_unix,
            lane_count: self.lane_count.value as usize,
            check: self.check.value,
            check_delay: Duration::from_millis(self.check_delay_ms.value),
            limits: PostLimits {
                rejected_retries: self.rejected_retries.value,
                rejected_reposts: self.rejected_reposts.value,
                check_tries: self.check_tries.value,
                recheck_delay: Duration::from_millis(self.recheck_delay_ms.value),
                missing_reposts: self.missing_reposts.value,
                resends: self.resends.value,
                busy_retry: Duration::from_millis(self.busy_retry_ms.value),
            },
            recovery: self.recovery.value.into(),
            // The service keeps a job's staging across a pause, a hold and
            // a restart, and deletes it when the job settles or goes.
            keep_staging: true,
            packaging: self.packaging(),
        }
    }

    fn packaging(&self) -> Packaging {
        match self.packaging.value {
            PackagingSetting::Direct => Packaging::Direct,
            PackagingSetting::SevenZ => {
                let level = self.level.value;
                Packaging::SevenZ(SevenZSettings {
                    codec: match self.codec.value {
                        CodecSetting::Store => SevenZCodec::Store,
                        CodecSetting::Lzma2 => SevenZCodec::Lzma2 { level },
                        CodecSetting::Zstd => SevenZCodec::Zstd { level },
                    },
                    solid: self.solid.value,
                })
            }
        }
    }
}

// Whether the values `layer` sets can post, judged as the engine judges a
// job's settings, with stand-ins for the groups and From it leaves unset.
pub fn check_layer(layer: &PostingSettings) -> Result<(), SettingsError> {
    // A level is judged as a 7z job's, against the layer's codec, or with
    // none set, against a codec that takes it: another layer may name that.
    let mut layer = layer.clone();
    if let Some(level) = layer.level {
        layer.packaging = Some(PackagingSetting::SevenZ);
        layer.codec.get_or_insert(if level <= MAX_LZMA2_LEVEL {
            CodecSetting::Lzma2
        } else {
            CodecSetting::Zstd
        });
    }
    let layer = &layer;
    let stand_in = PostingSettings {
        groups: Some(vec!["alt.binaries.test".to_owned()]),
        from: Some("poster@example.invalid".to_owned()),
        ..PostingSettings::default()
    };
    let resolved = resolve(layer, &stand_in, &PostingSettings::default())
        .expect("the stand-in names groups and a From");
    validate_settings(&resolved.job_settings(JobSeed([0; 32]), 0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_layer_with_a_value_wins_and_says_which() {
        let job = PostingSettings {
            article_bytes: Some(500_000),
            ..PostingSettings::default()
        };
        let profile = PostingSettings {
            groups: Some(vec!["alt.binaries.profile".into()]),
            article_bytes: Some(600_000),
            ..PostingSettings::default()
        };
        let defaults = PostingSettings {
            groups: Some(vec!["alt.binaries.defaults".into()]),
            from: Some("me@example.invalid".into()),
            ..PostingSettings::default()
        };
        let resolved = resolve(&job, &profile, &defaults).unwrap();
        assert_eq!(resolved.article_bytes.value, 500_000);
        assert_eq!(resolved.article_bytes.layer, Layer::Job);
        assert_eq!(resolved.groups.value, vec!["alt.binaries.profile"]);
        assert_eq!(resolved.groups.layer, Layer::Profile);
        assert_eq!(resolved.from.layer, Layer::Defaults);
        assert_eq!(resolved.line_length.layer, Layer::BuiltIn);
        assert_eq!(resolved.line_length.value, DEFAULT_LINE_LENGTH as u32);
        assert_eq!(resolved.domain.value, None);
    }

    #[test]
    fn groups_and_from_have_no_built_in_value() {
        let empty = PostingSettings::default();
        assert_eq!(resolve(&empty, &empty, &empty), Err(ResolveError::NoGroups));
        let groups = PostingSettings {
            groups: Some(vec!["alt.binaries.test".into()]),
            ..PostingSettings::default()
        };
        assert_eq!(resolve(&groups, &empty, &empty), Err(ResolveError::NoFrom));
    }

    #[test]
    fn stored_settings_carry_only_what_is_set_and_a_version() {
        let settings = PostingSettings {
            from: Some("me@example.invalid".into()),
            ..PostingSettings::default()
        };
        let text = encode_settings(&settings).unwrap();
        assert_eq!(text, r#"{"version":1,"from":"me@example.invalid"}"#);
        assert_eq!(decode_settings(&text).unwrap(), settings);
        assert!(matches!(
            decode_settings(r#"{"version":9}"#),
            Err(SettingsDecodeError::Version(9))
        ));
        let huge = PostingSettings {
            groups: Some(vec!["g".repeat(MAX_SETTINGS_BYTES)]),
            ..PostingSettings::default()
        };
        assert!(matches!(
            encode_settings(&huge),
            Err(SettingsDecodeError::TooLarge(_))
        ));
    }

    #[test]
    fn a_layer_with_a_value_the_engine_refuses_is_refused() {
        let zero_lanes = PostingSettings {
            lane_count: Some(0),
            ..PostingSettings::default()
        };
        assert_eq!(check_layer(&zero_lanes), Err(SettingsError::NoLanes));
        assert_eq!(check_layer(&PostingSettings::default()), Ok(()));
        let level = |codec, level| PostingSettings {
            codec,
            level: Some(level),
            ..PostingSettings::default()
        };
        assert_eq!(check_layer(&level(None, 0)), Ok(()));
        assert_eq!(check_layer(&level(None, 22)), Ok(()));
        assert_eq!(check_layer(&level(None, 23)), Err(SettingsError::Level(23)));
        assert_eq!(
            check_layer(&level(Some(CodecSetting::Lzma2), 10)),
            Err(SettingsError::Level(10))
        );
        assert_eq!(
            check_layer(&level(Some(CodecSetting::Zstd), 0)),
            Err(SettingsError::Level(0))
        );
        assert_eq!(check_layer(&level(Some(CodecSetting::Store), 99)), Ok(()));
    }

    // 7z mode resolves to the engine's packaging, each compressing codec
    // with its own built-in level when no layer sets one.
    #[test]
    fn packaging_resolves_with_a_level_per_codec() {
        let base = PostingSettings {
            groups: Some(vec!["alt.binaries.test".into()]),
            from: Some("me@example.invalid".into()),
            ..PostingSettings::default()
        };
        let empty = PostingSettings::default();
        let resolved = resolve(&base, &empty, &empty).unwrap();
        assert_eq!(resolved.packaging.value, PackagingSetting::Direct);
        assert_eq!(
            resolved.job_settings(JobSeed([0; 32]), 0).packaging,
            Packaging::Direct
        );
        for (codec, expected) in [
            (CodecSetting::Store, SevenZCodec::Store),
            (CodecSetting::Lzma2, SevenZCodec::Lzma2 { level: 5 }),
            (CodecSetting::Zstd, SevenZCodec::Zstd { level: 3 }),
        ] {
            let job = PostingSettings {
                packaging: Some(PackagingSetting::SevenZ),
                codec: Some(codec),
                solid: Some(true),
                ..base.clone()
            };
            let resolved = resolve(&job, &empty, &empty).unwrap();
            assert_eq!(resolved.level.layer, Layer::BuiltIn);
            assert_eq!(
                resolved.job_settings(JobSeed([0; 32]), 0).packaging,
                Packaging::SevenZ(SevenZSettings {
                    codec: expected,
                    solid: true
                })
            );
        }
        let text = encode_settings(&PostingSettings {
            packaging: Some(PackagingSetting::SevenZ),
            codec: Some(CodecSetting::Lzma2),
            level: Some(7),
            ..PostingSettings::default()
        })
        .unwrap();
        assert_eq!(
            text,
            r#"{"version":1,"packaging":"seven_z","codec":"lzma2","level":7}"#
        );
    }

    // Each recovery kind resolves to the engine's, and is stored by name.
    #[test]
    fn each_recovery_kind_resolves_and_is_stored_by_name() {
        let base = PostingSettings {
            groups: Some(vec!["alt.binaries.test".into()]),
            from: Some("me@example.invalid".into()),
            ..PostingSettings::default()
        };
        let empty = PostingSettings::default();
        for (setting, engine, stored) in [
            (RecoverySetting::None, Recovery::None, "none"),
            (RecoverySetting::Par2, Recovery::Par2, "par2"),
            (RecoverySetting::Par3, Recovery::Par3, "par3"),
            (
                RecoverySetting::Par2AndPar3,
                Recovery::Par2AndPar3,
                "par2_and_par3",
            ),
        ] {
            let job = PostingSettings {
                recovery: Some(setting),
                ..base.clone()
            };
            let resolved = resolve(&job, &empty, &empty).unwrap();
            assert_eq!(resolved.job_settings(JobSeed([0; 32]), 0).recovery, engine);
            let layer = PostingSettings {
                recovery: Some(setting),
                ..PostingSettings::default()
            };
            assert_eq!(
                encode_settings(&layer).unwrap(),
                format!(r#"{{"version":1,"recovery":"{stored}"}}"#)
            );
        }
    }
}
