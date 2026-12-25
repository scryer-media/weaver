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
    CutStyle, DEFAULT_ARTICLE_BYTES, DEFAULT_CHECK_DELAY, DEFAULT_LINE_LENGTH,
    DEFAULT_RECOVERY_PERCENT, IdentityPlan, JobSeed, JobSettings, Obfuscation, Packaging,
    PostLimits, Recovery, SettingsError, SevenZSettings, validate_settings,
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
// The newsgroup a job posts to when no layer names one.
pub const BUILT_IN_GROUP: &str = "alt.binaries.misc";
// The most servers a profile or a job may choose: as many as Weaver takes.
pub const MAX_CHOSEN_SERVERS: usize = 50;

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
    // The recovery blocks of each set, as a percentage of its input blocks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery_percent: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lane_count: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub packaging: Option<PackagingSetting>,
    // In 7z mode: members a sniff does not find compressed are coded with
    // LZMA2; otherwise every member is stored.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compress: Option<bool>,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    version: u32,
    #[serde(flatten)]
    settings: PostingSettings,
    // A profile's chosen servers, in the order its jobs take them; empty
    // for every server that may post, and for the saved defaults.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    servers: Vec<u32>,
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
    encode_profile(settings, &[])
}

// A profile's `settings` and chosen `servers` as stored, refused past the
// bound.
pub fn encode_profile(
    settings: &PostingSettings,
    servers: &[u32],
) -> Result<String, SettingsDecodeError> {
    let text = serde_json::to_string(&Stored {
        version: SETTINGS_VERSION,
        settings: settings.clone(),
        servers: servers.to_vec(),
    })
    .map_err(|error| SettingsDecodeError::Parse(error.to_string()))?;
    if text.len() > MAX_SETTINGS_BYTES {
        return Err(SettingsDecodeError::TooLarge(text.len()));
    }
    Ok(text)
}

pub fn decode_settings(text: &str) -> Result<PostingSettings, SettingsDecodeError> {
    decode_profile(text).map(|(settings, _)| settings)
}

// A stored profile's settings and chosen servers.
pub fn decode_profile(text: &str) -> Result<(PostingSettings, Vec<u32>), SettingsDecodeError> {
    if text.len() > MAX_SETTINGS_BYTES {
        return Err(SettingsDecodeError::TooLarge(text.len()));
    }
    let stored: Stored = serde_json::from_str(text)
        .map_err(|error| SettingsDecodeError::Parse(error.to_string()))?;
    if stored.version != SETTINGS_VERSION {
        return Err(SettingsDecodeError::Version(stored.version));
    }
    Ok((stored.settings, stored.servers))
}

// Why a list of chosen servers is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ServerChoiceError {
    #[error("server {0} is listed more than once")]
    Repeated(u32),
    #[error("there is no server {0}")]
    Unknown(u32),
    #[error("{0} servers are listed; at most {MAX_CHOSEN_SERVERS} may be")]
    TooMany(usize),
}

impl ServerChoiceError {
    // The stable reason a caller decides on, beside the error's code.
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Repeated(_) => "SERVER_REPEATED",
            Self::Unknown(_) => "SERVER_UNKNOWN",
            Self::TooMany(_) => "TOO_MANY_SERVERS",
        }
    }

    // The server the refusal names, if it names one.
    pub const fn server_id(self) -> Option<u32> {
        match self {
            Self::Repeated(id) | Self::Unknown(id) => Some(id),
            Self::TooMany(_) => None,
        }
    }
}

// Refuse a list of chosen servers past the bound, or one that lists a
// server twice. Whether each names a server is the caller's to ask.
pub fn check_servers(servers: &[u32]) -> Result<(), ServerChoiceError> {
    if servers.len() > MAX_CHOSEN_SERVERS {
        return Err(ServerChoiceError::TooMany(servers.len()));
    }
    let mut seen = std::collections::HashSet::with_capacity(servers.len());
    match servers.iter().copied().find(|&id| !seen.insert(id)) {
        Some(id) => Err(ServerChoiceError::Repeated(id)),
        None => Ok(()),
    }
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
    // None: a From of the job's own, derived from its seed.
    pub from: Resolved<Option<String>>,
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
    pub recovery_percent: Resolved<u32>,
    pub lane_count: Resolved<u32>,
    pub packaging: Resolved<PackagingSetting>,
    pub compress: Resolved<bool>,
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
) -> ResolvedSettings {
    let layers = [
        (job, Layer::Job),
        (profile, Layer::Profile),
        (defaults, Layer::Defaults),
    ];
    let limits = PostLimits::default();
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
    let from = pick(&layers, |s| s.from.clone().map(Some), Some(None)).unwrap_or(Resolved {
        value: None,
        layer: Layer::BuiltIn,
    });
    ResolvedSettings {
        groups: with_built_in!(groups, vec![BUILT_IN_GROUP.to_owned()]),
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
        recovery_percent: with_built_in!(recovery_percent, DEFAULT_RECOVERY_PERCENT),
        lane_count: with_built_in!(lane_count, BUILT_IN_LANES as u32),
        packaging: with_built_in!(packaging, PackagingSetting::Direct),
        compress: with_built_in!(compress, false),
    }
}

// Weaver's own value for every setting that has one, as `resolve` gives it
// under empty layers. The From and the domain have none: each job derives
// its own. The lane count has none to show: every connection is used.
pub fn built_in() -> PostingSettings {
    let empty = PostingSettings::default();
    let resolved = resolve(&empty, &empty, &empty);
    PostingSettings {
        groups: Some(resolved.groups.value),
        from: None,
        domain: None,
        obfuscation: Some(resolved.obfuscation.value),
        article_bytes: Some(resolved.article_bytes.value),
        line_length: Some(resolved.line_length.value),
        check: Some(resolved.check.value),
        check_delay_ms: Some(resolved.check_delay_ms.value),
        rejected_retries: Some(resolved.rejected_retries.value),
        rejected_reposts: Some(resolved.rejected_reposts.value),
        check_tries: Some(resolved.check_tries.value),
        recheck_delay_ms: Some(resolved.recheck_delay_ms.value),
        missing_reposts: Some(resolved.missing_reposts.value),
        resends: Some(resolved.resends.value),
        busy_retry_ms: Some(resolved.busy_retry_ms.value),
        recovery: Some(resolved.recovery.value),
        recovery_percent: Some(resolved.recovery_percent.value),
        lane_count: None,
        packaging: Some(resolved.packaging.value),
        compress: Some(resolved.compress.value),
    }
}

impl ResolvedSettings {
    // The engine's settings: these values with `seed` and the job's date.
    pub fn job_settings(&self, seed: JobSeed, date_unix: u64) -> JobSettings {
        JobSettings {
            article_bytes: self.article_bytes.value,
            par2_cut: CutStyle::Par2PacketAligned,
            line_length: self.line_length.value as usize,
            identity: IdentityPlan {
                seed,
                obfuscation: self.obfuscation.value.into(),
                from: self
                    .from
                    .value
                    .clone()
                    .unwrap_or_else(|| IdentityPlan::random_from(seed)),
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
            recovery_percent: self.recovery_percent.value,
            // The service keeps a job's staging across a pause, a hold and
            // a restart, and deletes it when the job settles or goes.
            keep_staging: true,
            packaging: self.packaging(),
        }
    }

    fn packaging(&self) -> Packaging {
        match self.packaging.value {
            PackagingSetting::Direct => Packaging::Direct,
            PackagingSetting::SevenZ => Packaging::SevenZ(SevenZSettings {
                compress: self.compress.value,
                // A job's password is its own, never a profile's: the
                // service turns this on for a job given one.
                encrypt: false,
            }),
        }
    }
}

// Whether the values `layer` sets can post, judged as the engine judges a
// job's settings.
pub fn check_layer(layer: &PostingSettings) -> Result<(), SettingsError> {
    let empty = PostingSettings::default();
    validate_settings(&resolve(layer, &empty, &empty).job_settings(JobSeed([0; 32]), 0))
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
        let resolved = resolve(&job, &profile, &defaults);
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
    fn groups_and_from_have_built_in_values() {
        let empty = PostingSettings::default();
        let resolved = resolve(&empty, &empty, &empty);
        assert_eq!(resolved.groups.value, vec![BUILT_IN_GROUP]);
        assert_eq!(resolved.groups.layer, Layer::BuiltIn);
        assert_eq!(resolved.from.value, None);
        assert_eq!(resolved.from.layer, Layer::BuiltIn);
        assert_eq!(resolved.recovery_percent.value, DEFAULT_RECOVERY_PERCENT);
        // With no From set, each job posts under one of its own, the same
        // for the same seed.
        let one = resolved.job_settings(JobSeed([1; 32]), 0);
        let again = resolved.job_settings(JobSeed([1; 32]), 0);
        let other = resolved.job_settings(JobSeed([2; 32]), 0);
        assert_eq!(one.identity.from, again.identity.from);
        assert_ne!(one.identity.from, other.identity.from);
        assert!(one.identity.from.contains('@'));
        assert_eq!(validate_settings(&one), Ok(()));
        // A From set by a layer is posted as it is.
        let named = PostingSettings {
            from: Some("me@example.invalid".into()),
            ..PostingSettings::default()
        };
        let set = resolve(&empty, &empty, &named).job_settings(JobSeed([1; 32]), 0);
        assert_eq!(set.identity.from, "me@example.invalid");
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
        for compress in [false, true] {
            let layer = PostingSettings {
                packaging: Some(PackagingSetting::SevenZ),
                compress: Some(compress),
                ..PostingSettings::default()
            };
            assert_eq!(check_layer(&layer), Ok(()));
        }
    }

    // 7z mode resolves to the engine's packaging, storing every member
    // unless a layer turns Compress on.
    #[test]
    fn packaging_resolves_with_compress() {
        let base = PostingSettings {
            groups: Some(vec!["alt.binaries.test".into()]),
            from: Some("me@example.invalid".into()),
            ..PostingSettings::default()
        };
        let empty = PostingSettings::default();
        let resolved = resolve(&base, &empty, &empty);
        assert_eq!(resolved.packaging.value, PackagingSetting::Direct);
        assert_eq!(
            resolved.job_settings(JobSeed([0; 32]), 0).packaging,
            Packaging::Direct
        );
        let job = PostingSettings {
            packaging: Some(PackagingSetting::SevenZ),
            ..base.clone()
        };
        let resolved = resolve(&job, &empty, &empty);
        assert_eq!(resolved.compress.layer, Layer::BuiltIn);
        assert_eq!(
            resolved.job_settings(JobSeed([0; 32]), 0).packaging,
            Packaging::SevenZ(SevenZSettings {
                compress: false,
                encrypt: false
            })
        );
        let profile = PostingSettings {
            compress: Some(true),
            ..PostingSettings::default()
        };
        let resolved = resolve(&job, &profile, &empty);
        assert_eq!(resolved.compress.layer, Layer::Profile);
        assert_eq!(
            resolved.job_settings(JobSeed([0; 32]), 0).packaging,
            Packaging::SevenZ(SevenZSettings {
                compress: true,
                encrypt: false
            })
        );
        let text = encode_settings(&PostingSettings {
            packaging: Some(PackagingSetting::SevenZ),
            compress: Some(true),
            ..PostingSettings::default()
        })
        .unwrap();
        assert_eq!(
            text,
            r#"{"version":1,"packaging":"seven_z","compress":true}"#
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
            let resolved = resolve(&job, &empty, &empty);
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

    // The built-in values are what empty layers resolve to.
    #[test]
    fn built_in_values_are_what_empty_layers_resolve_to() {
        let empty = PostingSettings::default();
        let resolved = resolve(&empty, &empty, &empty);
        let built_in = built_in();
        assert_eq!(built_in.groups, Some(vec![BUILT_IN_GROUP.to_owned()]));
        assert_eq!(built_in.from, None);
        assert_eq!(built_in.domain, None);
        assert_eq!(built_in.lane_count, None);
        assert_eq!(built_in.article_bytes, Some(resolved.article_bytes.value));
        assert_eq!(built_in.check, Some(resolved.check.value));
        assert_eq!(built_in.recovery, Some(resolved.recovery.value));
        assert_eq!(built_in.recovery_percent, Some(DEFAULT_RECOVERY_PERCENT));
        assert_eq!(built_in.packaging, Some(resolved.packaging.value));
        // Under that layer a job still resolves to the same values.
        let over = resolve(&built_in, &empty, &empty);
        assert_eq!(over.article_bytes.value, resolved.article_bytes.value);
        assert_eq!(over.busy_retry_ms.value, resolved.busy_retry_ms.value);
        assert_eq!(over.groups.value, resolved.groups.value);
    }
}
