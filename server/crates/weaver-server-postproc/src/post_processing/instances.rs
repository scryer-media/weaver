// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::post_processing::database::PostprocDatabase;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::error::ScriptStoreFault;
// Script instances: a script wired to one trigger, with the inputs,
// categories and run policy the operator saved for it.
//
// What is stored here is what runs. A script's own header can fill a form, but
// nothing is ever read back out of it into a saved instance.

use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::settings::PostProcessingSettingsQueries;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use super::model::{
    GlobalScriptsRun, OptionName, OptionValue, ResolvedOption, ScriptEventLabel, ScriptName,
    SecretOptionValue,
};
use super::secrets_persistence::{PostProcessingSecretsQueries, SecretRef, secrets_exist_tx};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::encryption::{decrypt_value, seal_value};
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRuntime, SqlTx, is_foreign_key_violation, max_rows_for_engine, max_rows_for_tx,
};
use weaver_server_net::bandwidth::Weekday;
use weaver_server_secrets::{
    BraceRule, KnownSecrets, LinkFault, SecretId, SecretValues, TextFault, linked, linked_value,
    placeholder,
};

const MAX_INSTANCE_NAME_BYTES: usize = 128;
const MAX_INPUTS: usize = 256;
const MAX_INPUT_VALUE_BYTES: usize = 64 * 1024;
// A brace of no placeholder is the script's own.
const BRACES: BraceRule = BraceRule::Plain;
const MAX_CATEGORIES: usize = 256;
const MAX_TIMEOUT_SECONDS: u64 = 7 * 24 * 60 * 60;

#[derive(Clone)]
pub(super) struct DispatchJobs {
    jobs: std::sync::Arc<Vec<ScriptInstance>>,
    mode: GlobalScriptsRun,
}

pub use super::instance_model::*;

// One input as the operator sent it: a plain value, which may name secrets
// with `{secret:NAME}`, the id of a secret to link, or a secret of the
// instance's own.
//
// A secret of the instance's own is `sealed` with a value to seal, or, on an
// update, `sealed` with nothing else to keep the one the instance already
// holds under that name.
#[derive(Clone, Eq, PartialEq)]
pub struct InstanceInputDraft {
    pub name: String,
    pub value: Option<String>,
    pub secret_id: Option<String>,
    pub sealed: bool,
}

// A value on its way to being sealed is not printed.
impl fmt::Debug for InstanceInputDraft {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match &self.value {
            Some(_) if self.sealed => Some("<sealed>"),
            value => value.as_deref(),
        };
        formatter
            .debug_struct("InstanceInputDraft")
            .field("name", &self.name)
            .field("value", &value)
            .field("secret_id", &self.secret_id)
            .field("sealed", &self.sealed)
            .finish()
    }
}

impl InstanceInputDraft {
    pub fn plain(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: Some(value.into()),
            secret_id: None,
            sealed: false,
        }
    }

    pub fn secret(name: impl Into<String>, secret_id: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: None,
            secret_id: Some(secret_id.into()),
            sealed: false,
        }
    }

    // A secret of the instance's own, to be sealed from `value`.
    pub fn sealed(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: Some(value.into()),
            secret_id: None,
            sealed: true,
        }
    }

    // The secret of its own the instance already holds under `name`, kept
    // as it is.
    pub fn kept_sealed(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: None,
            secret_id: None,
            sealed: true,
        }
    }
}

// An instance as the operator sent it, before it has an id or a place in the
// order.
#[derive(Debug, Clone)]
pub struct ScriptInstanceDraft {
    // Empty takes the script's name.
    pub name: String,
    pub script: ScriptName,
    pub trigger: InstanceTrigger,
    pub inputs: Vec<InstanceInputDraft>,
    pub categories: Vec<String>,
    pub enabled: bool,
    pub blocking: bool,
    pub timeout_seconds: Option<u64>,
    // Kept only for a schedule job; any other trigger saves it empty.
    pub schedule: InstanceSchedule,
}

impl ScriptInstanceDraft {
    pub fn new(script: ScriptName, trigger: InstanceTrigger) -> Self {
        Self {
            name: String::new(),
            script,
            trigger,
            inputs: Vec::new(),
            categories: Vec::new(),
            enabled: true,
            blocking: true,
            timeout_seconds: None,
            schedule: InstanceSchedule::default(),
        }
    }

    // Run on `days` (empty for every day) at each of `times`.
    pub fn runs_at(mut self, days: &[Weekday], times: &[&str]) -> Self {
        self.schedule.days = days.to_vec();
        self.schedule.times = times.iter().map(|time| time.to_string()).collect();
        self
    }

    pub fn at_startup(mut self) -> Self {
        self.schedule.run_at_startup = true;
        self
    }

    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    pub fn input(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.inputs.push(InstanceInputDraft::plain(name, value));
        self
    }

    // An input linked to the secret `secret_id`.
    pub fn secret_input(mut self, name: impl Into<String>, secret_id: impl Into<String>) -> Self {
        self.inputs
            .push(InstanceInputDraft::secret(name, secret_id));
        self
    }

    // An input that is a secret of the instance's own, sealed from `value`.
    pub fn sealed_input(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.inputs.push(InstanceInputDraft::sealed(name, value));
        self
    }

    pub fn category(mut self, category: impl Into<String>) -> Self {
        self.categories.push(category.into());
        self
    }

    pub fn disabled(mut self) -> Self {
        self.enabled = false;
        self
    }

    pub fn fire_and_forget(mut self) -> Self {
        self.blocking = false;
        self
    }

    pub fn timeout(mut self, seconds: u64) -> Self {
        self.timeout_seconds = Some(seconds);
        self
    }

    // `instance` as a draft that saves it back unchanged. A secret of its
    // own is carried as one to keep, so its value is never needed.
    pub fn from_instance(instance: &ScriptInstance) -> Self {
        Self {
            name: instance.name.clone(),
            script: instance.script.clone(),
            trigger: instance.trigger,
            inputs: instance
                .inputs
                .iter()
                .map(|input| match &input.secret {
                    Some(secret) => InstanceInputDraft::secret(input.name.as_str(), &secret.id),
                    None if input.sealed => InstanceInputDraft::kept_sealed(input.name.as_str()),
                    None => InstanceInputDraft::plain(input.name.as_str(), &input.value),
                })
                .collect(),
            categories: instance.categories.clone(),
            enabled: instance.enabled,
            blocking: instance.blocking,
            timeout_seconds: instance.timeout_seconds,
            schedule: instance.schedule.clone(),
        }
    }
}

// How an update of an instance came out.
enum Updated {
    Done,
    NotFound,
    MissingSecret,
    // The named input was to keep a secret of its own that is not there.
    NoOwnSecret(String),
}

const MISSING_SECRET: ScriptInstanceError =
    ScriptInstanceError::Invalid("a linked secret does not exist");

// A write that lost a race to a secret being deleted hits the foreign key
// on the input row: that is a missing secret, not a storage failure.
fn missing_secret_race<T>(result: Result<T, StateError>) -> Result<T, ScriptInstanceError> {
    result.map_err(|error| {
        if is_foreign_key_violation(&error) {
            MISSING_SECRET
        } else {
            ScriptInstanceError::Storage(error)
        }
    })
}

// What an input row is to hold.
#[derive(Debug, Clone)]
enum StoredValue {
    // With each secret it names by its id.
    Plain {
        text: String,
        secrets: Vec<SecretId>,
    },
    // The id of the named secret it links.
    Secret(String),
    // A secret of the instance's own, already sealed.
    Sealed(String),
    // The secret of its own the instance already holds under this name.
    KeepSealed,
}

// One input row as it is written.
#[derive(Debug, Clone)]
struct InputRow {
    name: String,
    value: String,
    secret_id: Option<String>,
    sealed_value: Option<String>,
}

// The form an input's name is compared in: names that differ only by ASCII
// case are one input.
fn input_name_key(name: &str) -> String {
    name.to_ascii_uppercase()
}

#[derive(Debug, Clone)]
struct ValidatedInstance {
    name: String,
    script: String,
    trigger: InstanceTrigger,
    inputs: Vec<(String, StoredValue)>,
    categories: Vec<String>,
    enabled: bool,
    blocking: bool,
    timeout_seconds: Option<i64>,
    schedule: InstanceSchedule,
}

impl ValidatedInstance {
    // The ids of the secrets its inputs link.
    fn linked_secrets(&self) -> Vec<String> {
        let whole = self.inputs.iter().filter_map(|(_, stored)| match stored {
            StoredValue::Secret(id) => Some(id.clone()),
            StoredValue::Plain { .. } | StoredValue::Sealed(_) | StoredValue::KeepSealed => None,
        });
        whole.chain(self.secrets_in_text()).collect()
    }

    // The ids of the secrets its plain inputs name, each once.
    fn secrets_in_text(&self) -> BTreeSet<String> {
        let named = self.inputs.iter().filter_map(|(_, stored)| match stored {
            StoredValue::Plain { secrets, .. } => Some(secrets),
            StoredValue::Secret(_) | StoredValue::Sealed(_) | StoredValue::KeepSealed => None,
        });
        named.flatten().map(|id| id.as_str().to_owned()).collect()
    }

    // Whether any input keeps a secret the instance already holds.
    fn keeps_sealed(&self) -> bool {
        self.inputs
            .iter()
            .any(|(_, stored)| matches!(stored, StoredValue::KeepSealed))
    }

    // The input rows to write. `kept` is the sealed value the instance
    // already holds under each input name, by compared name. The error is
    // the name of an input that was to keep one that is not there.
    fn input_rows(&self, kept: &BTreeMap<String, String>) -> Result<Vec<InputRow>, String> {
        self.inputs
            .iter()
            .map(|(name, stored)| {
                let (value, secret_id, sealed_value) = match stored {
                    StoredValue::Plain { text, .. } => (text.clone(), None, None),
                    StoredValue::Secret(secret_id) => {
                        (String::new(), Some(secret_id.clone()), None)
                    }
                    StoredValue::Sealed(sealed) => (String::new(), None, Some(sealed.clone())),
                    StoredValue::KeepSealed => match kept.get(&input_name_key(name)) {
                        Some(sealed) => (String::new(), None, Some(sealed.clone())),
                        None => return Err(name.clone()),
                    },
                };
                Ok(InputRow {
                    name: name.clone(),
                    value,
                    secret_id,
                    sealed_value,
                })
            })
            .collect()
    }
}

// A plain value as it is stored. What a run would be handed is held to the
// limit of a value.
fn plain_value(
    input: &str,
    value: &str,
    known: &KnownSecrets,
) -> Result<StoredValue, ScriptInstanceError> {
    let (text, secrets) = known.stored(value, BRACES).map_err(|fault| {
        let input = input.to_owned();
        match fault {
            TextFault::Unknown(name) => ScriptInstanceError::SecretUnknown { input, name },
            TextFault::Unusable(name) => ScriptInstanceError::SecretInvalid { input, name },
        }
    })?;
    let fits = secrets.is_empty()
        || text.len() <= MAX_INPUT_VALUE_BYTES
            && filled_value(&text, known.values())
                .is_ok_and(|filled| filled.len() <= MAX_INPUT_VALUE_BYTES);
    if !fits {
        return Err(ScriptInstanceError::Invalid("input value is invalid"));
    }
    Ok(StoredValue::Plain { text, secrets })
}

// A stored plain value with what the secrets it names hold, as they are.
fn filled_value(text: &str, values: &SecretValues) -> Result<String, LinkFault> {
    linked::filled(text, BRACES, values, &str::to_owned)
}

trait PostProcessingInstancesLocalQueries {
    fn seal_input(&self, value: &str) -> Result<String, ScriptInstanceError>;
    fn validate_script_instance(
        &self,
        draft: ScriptInstanceDraft,
    ) -> Result<ValidatedInstance, ScriptInstanceError>;
    fn load_script_instances(
        &self,
        only: Option<String>,
    ) -> Result<Vec<ScriptInstance>, StateError>;
    fn script_dispatch_jobs(&self) -> Result<DispatchJobs, StateError>;
}

impl<D: PostprocDatabase> PostProcessingInstancesLocalQueries for D {
    // Seal the value of a secret of an instance's own. Refused without an
    // encryption key, as storing a named secret is.
    fn seal_input(&self, value: &str) -> Result<String, ScriptInstanceError> {
        let key = self.encryption_key().ok_or(ScriptInstanceError::Invalid(
            "an encryption key is required to store a secret",
        ))?;
        seal_value(key, value).map_err(|error| ScriptInstanceError::Storage(error.into()))
    }

    fn validate_script_instance(
        &self,
        draft: ScriptInstanceDraft,
    ) -> Result<ValidatedInstance, ScriptInstanceError> {
        let name = match draft.name.trim() {
            "" => draft.script.as_str().to_string(),
            name => name.to_string(),
        };
        if name.len() > MAX_INSTANCE_NAME_BYTES || name.chars().any(char::is_control) {
            return Err(ScriptInstanceError::Invalid(
                "instance name is too long or holds a control character",
            ));
        }
        let timeout_seconds = match draft.timeout_seconds {
            Some(seconds) if !(1..=MAX_TIMEOUT_SECONDS).contains(&seconds) => {
                return Err(ScriptInstanceError::Invalid(
                    "timeout must be between one second and seven days",
                ));
            }
            other => other.map(|seconds| seconds as i64),
        };
        let mut categories = Vec::<String>::new();
        for category in &draft.categories {
            let category = category.trim();
            if category.is_empty() || category.chars().any(char::is_control) {
                return Err(ScriptInstanceError::Invalid("category name is invalid"));
            }
            if !categories
                .iter()
                .any(|seen| seen.eq_ignore_ascii_case(category))
            {
                categories.push(category.to_string());
            }
        }
        if categories.len() > MAX_CATEGORIES {
            return Err(ScriptInstanceError::Invalid("too many categories"));
        }
        if !categories.is_empty() && !draft.trigger.category_scoped() {
            return Err(ScriptInstanceError::Invalid(
                "only post-processing and queue instances can be narrowed to categories",
            ));
        }
        if draft.inputs.len() > MAX_INPUTS {
            return Err(ScriptInstanceError::Invalid("too many inputs"));
        }
        let known = {
            let plain = draft.inputs.iter().filter(|input| !input.sealed);
            let names: Vec<_> = plain
                .filter_map(|input| input.value.as_deref())
                .flat_map(|value| placeholder::names(value, BRACES))
                .collect();
            KnownSecrets::read(self, &names)?
        };
        let mut seen = BTreeSet::new();
        let mut inputs = Vec::with_capacity(draft.inputs.len());
        for input in draft.inputs {
            let name = OptionName::new(input.name.trim())
                .map_err(|_| ScriptInstanceError::Invalid("input name is invalid"))?;
            if !seen.insert(input_name_key(name.as_str())) {
                return Err(ScriptInstanceError::Invalid("input names must be unique"));
            }
            let stored = match (input.value, input.secret_id, input.sealed) {
                (Some(value), None, sealed) => {
                    if value.len() > MAX_INPUT_VALUE_BYTES || value.contains('\0') {
                        return Err(ScriptInstanceError::Invalid("input value is invalid"));
                    }
                    if sealed {
                        StoredValue::Sealed(self.seal_input(&value)?)
                    } else {
                        plain_value(name.as_str(), &value, &known)?
                    }
                }
                (None, Some(secret_id), false) => StoredValue::Secret(secret_id),
                (None, None, true) => StoredValue::KeepSealed,
                (_, Some(_), true) => {
                    return Err(ScriptInstanceError::Invalid(
                        "an input is a secret of its own or a link to a named secret, not both",
                    ));
                }
                _ => {
                    return Err(ScriptInstanceError::Invalid(
                        "an input holds either a value or a secret",
                    ));
                }
            };
            inputs.push((name.as_str().to_string(), stored));
        }
        // A rule names the job to run it, so it has no time of its own.
        if draft.trigger == InstanceTrigger::Rule && !draft.schedule.is_empty() {
            return Err(ScriptInstanceError::Invalid(
                "a script job a rule runs has no schedule",
            ));
        }
        // Only a schedule job has run times; switching a job to another
        // trigger lets go of them.
        let schedule = if draft.trigger == InstanceTrigger::Schedule {
            draft.schedule.validated()?
        } else {
            InstanceSchedule::default()
        };
        // Linked secrets, and secrets of its own that are to be kept, are
        // checked inside the write's transaction.
        Ok(ValidatedInstance {
            schedule,
            name,
            script: draft.script.as_str().to_string(),
            trigger: draft.trigger,
            inputs,
            categories,
            enabled: draft.enabled,
            blocking: draft.blocking,
            timeout_seconds,
        })
    }

    // Every instance, or only the one with id `only`. A secret input carries
    // the secret's name and id, never its value, and a plain one names the
    // secrets in it.
    fn load_script_instances(
        &self,
        only: Option<String>,
    ) -> Result<Vec<ScriptInstance>, StateError> {
        let datastore = self.datastore();
        let mut loaded = self.run_sql_blocking_read(async move {
            let (instance_filter, input_filter, category_filter) = if only.is_some() {
                (
                    "WHERE id = {}",
                    "WHERE i.instance_id = {}",
                    "WHERE instance_id = {}",
                )
            } else {
                ("", "", "")
            };
            let args = || {
                only.iter()
                    .map(|id| SqlArg::Text(id.clone()))
                    .collect::<Vec<_>>()
            };
            let instances = SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!(
                    "SELECT id, name, script, trigger_kind, trigger_detail, enabled, blocking,
                            timeout_seconds, run_order, schedule_days, schedule_times,
                            run_at_startup
                       FROM script_instances {instance_filter}
                      ORDER BY run_order, created_at_ms, id"
                ),
                &args(),
            )
            .await?;
            let inputs = SqlRuntime::fetch_all(
                datastore.read_exec(),
                // A sealed value is never read here, only whether there is one.
                &format!(
                    "SELECT i.instance_id, i.name, i.value, i.secret_id, s.name AS secret_name,
                            (i.sealed_value IS NOT NULL) AS sealed
                       FROM script_instance_inputs i
                       LEFT JOIN secrets s ON s.id = i.secret_id
                      {input_filter}
                      ORDER BY i.instance_id, i.position, i.name"
                ),
                &args(),
            )
            .await?;
            let categories = SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!(
                    "SELECT instance_id, category FROM script_instance_categories
                      {category_filter}
                      ORDER BY instance_id, category"
                ),
                &args(),
            )
            .await?;
            let mut inputs_by_instance = BTreeMap::<String, Vec<InstanceInput>>::new();
            for row in inputs {
                let Ok(name) = OptionName::new(row.text("name")?) else {
                    continue;
                };
                let secret = match row.opt_text("secret_id")? {
                    Some(id) => Some(SecretRef {
                        name: row.opt_text("secret_name")?.unwrap_or_default(),
                        id,
                    }),
                    None => None,
                };
                let sealed = row.bool("sealed")?;
                inputs_by_instance
                    .entry(row.text("instance_id")?)
                    .or_default()
                    .push(InstanceInput {
                        name,
                        value: if secret.is_some() || sealed {
                            String::new()
                        } else {
                            row.text("value")?
                        },
                        secret,
                        sealed,
                    });
            }
            let mut categories_by_instance = BTreeMap::<String, Vec<String>>::new();
            for row in categories {
                categories_by_instance
                    .entry(row.text("instance_id")?)
                    .or_default()
                    .push(row.text("category")?);
            }
            let mut loaded = Vec::with_capacity(instances.len());
            for row in instances {
                let id = row.text("id")?;
                let (Some(trigger), Ok(script)) = (
                    InstanceTrigger::from_stored(
                        &row.text("trigger_kind")?,
                        &row.text("trigger_detail")?,
                    ),
                    ScriptName::new(row.text("script")?),
                ) else {
                    tracing::warn!(instance = %id, "ignoring a script job that cannot be read");
                    continue;
                };
                loaded.push(ScriptInstance {
                    name: row.text("name")?,
                    script,
                    trigger,
                    inputs: inputs_by_instance.remove(&id).unwrap_or_default(),
                    categories: categories_by_instance.remove(&id).unwrap_or_default(),
                    enabled: row.bool("enabled")?,
                    blocking: row.bool("blocking")?,
                    timeout_seconds: row
                        .opt_i64("timeout_seconds")?
                        .and_then(|seconds| u64::try_from(seconds).ok()),
                    run_order: row.i64("run_order")?,
                    schedule: InstanceSchedule::from_stored(
                        &row.text("schedule_days")?,
                        &row.text("schedule_times")?,
                        row.bool("run_at_startup")?,
                    ),
                    id,
                });
            }
            Ok(loaded)
        })?;
        let inputs = || loaded.iter().flat_map(|instance| &instance.inputs);
        let ids: Vec<_> = inputs()
            .flat_map(|input| placeholder::ids(&input.value, BRACES))
            .collect();
        if !ids.is_empty() {
            let names = self.secret_names(&ids)?;
            for input in loaded.iter_mut().flat_map(|instance| &mut instance.inputs) {
                input.value =
                    placeholder::to_shown(&input.value, BRACES, &|id| names.get(id).cloned());
            }
        }
        Ok(loaded)
    }

    fn script_dispatch_jobs(&self) -> Result<DispatchJobs, StateError> {
        loop {
            let revision = {
                let cache = self
                    .script_runtime()
                    .dispatch_jobs
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if let Some(snapshot) = &cache.1 {
                    return Ok(snapshot.clone());
                }
                cache.0
            };
            let snapshot = DispatchJobs {
                jobs: std::sync::Arc::new(self.script_instances()?),
                mode: self.post_processing_settings()?.global_scripts_run,
            };
            let mut cache = self
                .script_runtime()
                .dispatch_jobs
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if cache.0 == revision {
                cache.1 = Some(snapshot);
            }
        }
    }
}

pub trait PostProcessingInstancesQueries {
    fn script_instances(&self) -> Result<Vec<ScriptInstance>, StateError>;
    fn script_instance(&self, id: &str) -> Result<Option<ScriptInstance>, StateError>;
    fn rule_script_instances(&self, ids: &[String]) -> Result<BTreeSet<String>, StateError>;
    fn script_instances_for(
        &self,
        event: &ScriptEventLabel,
        category: Option<&str>,
    ) -> Result<Vec<ScriptInstance>, StateError>;
    fn create_script_instance(
        &self,
        draft: ScriptInstanceDraft,
    ) -> Result<ScriptInstance, ScriptInstanceError>;
    fn update_script_instance(
        &self,
        id: &str,
        draft: ScriptInstanceDraft,
    ) -> Result<ScriptInstance, ScriptInstanceError>;
    fn delete_script_instance(&self, id: &str) -> Result<bool, StateError>;
    fn reorder_script_instances(&self, ids: &[String]) -> Result<(), StateError>;
    fn disable_script_instances(&self) -> Result<(), StateError>;
    fn feed_script_instance_ids(&self, feed_id: u32) -> Result<Vec<String>, StateError>;
    fn feed_script_instance_ids_by_feed(&self) -> Result<BTreeMap<u32, Vec<String>>, StateError>;
    fn set_feed_script_instances(
        &self,
        feed_id: u32,
        ids: &[String],
    ) -> Result<(), ScriptInstanceError>;
    fn delete_feed_script_instances(&self, feed_id: u32) -> Result<(), StateError>;
}

impl<D: PostprocDatabase> PostProcessingInstancesQueries for D {
    // Every instance, in run order.
    fn script_instances(&self) -> Result<Vec<ScriptInstance>, StateError> {
        self.load_script_instances(None)
    }

    fn script_instance(&self, id: &str) -> Result<Option<ScriptInstance>, StateError> {
        Ok(self
            .load_script_instances(Some(id.to_owned()))?
            .into_iter()
            .next())
    }

    // Those of `ids` that a rule may run now, read by their key without their
    // inputs: one statement per chunk of the bind limit.
    fn rule_script_instances(&self, ids: &[String]) -> Result<BTreeSet<String>, StateError> {
        if ids.is_empty() {
            return Ok(BTreeSet::new());
        }
        let datastore = self.datastore();
        let ids = ids.to_vec();
        self.run_sql_blocking_read(async move {
            let mut found = BTreeSet::new();
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let args: Vec<SqlArg> = chunk.iter().cloned().map(SqlArg::Text).collect();
                for row in SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT id, trigger_kind, trigger_detail, enabled
                           FROM script_instances WHERE id IN ({placeholders})"
                    ),
                    &args,
                )
                .await?
                {
                    let trigger = InstanceTrigger::from_stored(
                        &row.text("trigger_kind")?,
                        &row.text("trigger_detail")?,
                    );
                    if trigger == Some(InstanceTrigger::Rule) && row.bool("enabled")? {
                        found.insert(row.text("id")?);
                    }
                }
            }
            Ok(found)
        })
    }

    // The instances `event` starts for a download in `category`, in run order.
    fn script_instances_for(
        &self,
        event: &ScriptEventLabel,
        category: Option<&str>,
    ) -> Result<Vec<ScriptInstance>, StateError> {
        let snapshot = self.script_dispatch_jobs()?;
        Ok(resolve_instances(
            &snapshot.jobs,
            event,
            category,
            snapshot.mode,
        ))
    }

    fn create_script_instance(
        &self,
        draft: ScriptInstanceDraft,
    ) -> Result<ScriptInstance, ScriptInstanceError> {
        let instance = self.validate_script_instance(draft)?;
        // A new instance holds no secret of its own to keep.
        let rows = instance
            .input_rows(&BTreeMap::new())
            .map_err(ScriptInstanceError::NoOwnSecret)?;
        let mut entropy = [0_u8; 12];
        getrandom::fill(&mut entropy).map_err(storage)?;
        let id = hex::encode(entropy);
        let datastore = self.datastore();
        let now = jiff::Timestamp::now().as_millisecond();
        let created = id.clone();
        let result = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::CreateScriptInstance, |tx| {
                let instance = instance.clone();
                let rows = rows.clone();
                let id = id.clone();
                Box::pin(async move {
                    if !secrets_exist_tx(tx, &instance.linked_secrets()).await? {
                        return Ok(false);
                    }
                    insert_instance_tx(tx, &id, &instance, &rows, now).await?;
                    Ok(true)
                })
            })
            .await
        });
        self.invalidate_queue_script_admission();
        if !missing_secret_race(result)? {
            return Err(MISSING_SECRET);
        }
        self.script_instance(&created)?
            .ok_or(ScriptInstanceError::NotFound)
    }

    fn update_script_instance(
        &self,
        id: &str,
        draft: ScriptInstanceDraft,
    ) -> Result<ScriptInstance, ScriptInstanceError> {
        let instance = self.validate_script_instance(draft)?;
        let datastore = self.datastore();
        let now = jiff::Timestamp::now().as_millisecond();
        let target = id.to_string();
        let found = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UpdateScriptInstance, |tx| {
                let instance = instance.clone();
                let id = target.clone();
                Box::pin(async move {
                    if !secrets_exist_tx(tx, &instance.linked_secrets()).await? {
                        return Ok(Updated::MissingSecret);
                    }
                    // Read before the rows are replaced: a secret of its own
                    // that is kept is carried across sealed, as it is stored.
                    let kept = if instance.keeps_sealed() {
                        sealed_inputs_tx(tx, &id).await?
                    } else {
                        BTreeMap::new()
                    };
                    let rows = match instance.input_rows(&kept) {
                        Ok(rows) => rows,
                        Err(name) => {
                            return Ok(if instance_exists_tx(tx, &id).await? {
                                Updated::NoOwnSecret(name)
                            } else {
                                Updated::NotFound
                            });
                        }
                    };
                    let (kind, detail) = instance.trigger.stored();
                    let updated = tx
                        .execute(
                            "UPDATE script_instances
                                SET name = {}, script = {}, trigger_kind = {}, trigger_detail = {},
                                    enabled = {}, blocking = {}, timeout_seconds = {},
                                    schedule_days = {}, schedule_times = {}, run_at_startup = {},
                                    updated_at_ms = {}
                              WHERE id = {}",
                            &[
                                SqlArg::Text(instance.name.clone()),
                                SqlArg::Text(instance.script.clone()),
                                SqlArg::Text(kind.into()),
                                SqlArg::Text(detail.into()),
                                SqlArg::Bool(instance.enabled),
                                SqlArg::Bool(instance.blocking),
                                SqlArg::OptI64(instance.timeout_seconds),
                                SqlArg::Text(instance.schedule.stored_days()),
                                SqlArg::Text(instance.schedule.times.join(",")),
                                SqlArg::Bool(instance.schedule.run_at_startup),
                                SqlArg::I64(now),
                                SqlArg::Text(id.clone()),
                            ],
                        )
                        .await?;
                    if updated == 0 {
                        return Ok(Updated::NotFound);
                    }
                    for table in [
                        "script_instance_inputs",
                        "script_instance_input_secrets",
                        "script_instance_categories",
                    ] {
                        tx.execute(
                            &format!("DELETE FROM {table} WHERE instance_id = {{}}"),
                            &[SqlArg::Text(id.clone())],
                        )
                        .await?;
                    }
                    if instance.trigger != InstanceTrigger::Feed {
                        tx.execute(
                            "DELETE FROM feed_scripts WHERE instance_id = {}",
                            &[SqlArg::Text(id.clone())],
                        )
                        .await?;
                    }
                    insert_instance_details_tx(tx, &id, &rows, &instance).await?;
                    Ok(Updated::Done)
                })
            })
            .await
        });
        self.invalidate_queue_script_admission();
        match missing_secret_race(found)? {
            Updated::Done => {}
            Updated::NotFound => return Err(ScriptInstanceError::NotFound),
            Updated::MissingSecret => return Err(MISSING_SECRET),
            Updated::NoOwnSecret(name) => return Err(ScriptInstanceError::NoOwnSecret(name)),
        }
        self.script_instance(id)?
            .ok_or(ScriptInstanceError::NotFound)
    }

    // Remove an instance and everything that hangs off it. Returns whether
    // there was one.
    fn delete_script_instance(&self, id: &str) -> Result<bool, StateError> {
        let datastore = self.datastore();
        let target = id.to_string();
        let result = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::DeleteScriptInstance, |tx| {
                let id = target.clone();
                Box::pin(async move {
                    tx.execute(
                        "UPDATE script_output_state SET next_seq = next_seq WHERE singleton = 1",
                        &[],
                    )
                    .await?;
                    for table in [
                        "script_instance_inputs",
                        "script_instance_input_secrets",
                        "script_instance_categories",
                        "feed_scripts",
                    ] {
                        tx.execute(
                            &format!("DELETE FROM {table} WHERE instance_id = {{}}"),
                            &[SqlArg::Text(id.clone())],
                        )
                        .await?;
                    }
                    Ok(tx
                        .execute(
                            "DELETE FROM script_instances WHERE id = {}",
                            &[SqlArg::Text(id)],
                        )
                        .await?
                        > 0)
                })
            })
            .await
        });
        self.invalidate_queue_script_admission();
        result
    }

    // Put `ids` in this order. Instances that are not named keep their place
    // after the ones that are.
    fn reorder_script_instances(&self, ids: &[String]) -> Result<(), StateError> {
        let datastore = self.datastore();
        let ids = ids.to_vec();
        let result = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::ReorderScriptInstances, |tx| {
                let ids = ids.clone();
                Box::pin(async move {
                    let existing = tx
                        .fetch_all(
                            "SELECT id FROM script_instances ORDER BY run_order, created_at_ms, id",
                            &[],
                        )
                        .await?
                        .into_iter()
                        .map(|row| row.text("id"))
                        .collect::<Result<Vec<_>, _>>()?;
                    let named = ids.iter().collect::<BTreeSet<_>>();
                    let order = ids
                        .iter()
                        .filter(|id| existing.contains(id))
                        .chain(existing.iter().filter(|id| !named.contains(id)));
                    for (position, id) in order.enumerate() {
                        tx.execute(
                            "UPDATE script_instances SET run_order = {} WHERE id = {}",
                            &[SqlArg::I64(position as i64), SqlArg::Text(id.clone())],
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        });
        self.invalidate_queue_script_admission();
        result
    }

    // Stop every instance from running without losing what was saved in it.
    fn disable_script_instances(&self) -> Result<(), StateError> {
        let datastore = self.datastore();
        let result = self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE script_instances SET enabled = {}",
                &[SqlArg::Bool(false)],
            )
            .await?;
            Ok(())
        });
        self.invalidate_queue_script_admission();
        result
    }

    // The instances attached to a feed, in the order they run.
    fn feed_script_instance_ids(&self, feed_id: u32) -> Result<Vec<String>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT instance_id FROM feed_scripts WHERE feed_id = {}
                  ORDER BY run_order, instance_id",
                &[SqlArg::I64(i64::from(feed_id))],
            )
            .await?
            .into_iter()
            .map(|row| row.text("instance_id"))
            .collect()
        })
    }

    // Every feed's attached instances, in the order they run.
    fn feed_script_instance_ids_by_feed(&self) -> Result<BTreeMap<u32, Vec<String>>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let mut by_feed = BTreeMap::<u32, Vec<String>>::new();
            for row in SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT feed_id, instance_id FROM feed_scripts
                  ORDER BY feed_id, run_order, instance_id",
                &[],
            )
            .await?
            {
                if let Ok(feed_id) = u32::try_from(row.i64("feed_id")?) {
                    by_feed
                        .entry(feed_id)
                        .or_default()
                        .push(row.text("instance_id")?);
                }
            }
            Ok(by_feed)
        })
    }

    // Replace the instances attached to a feed. Each must be a feed instance.
    fn set_feed_script_instances(
        &self,
        feed_id: u32,
        ids: &[String],
    ) -> Result<(), ScriptInstanceError> {
        let instances = self.script_instances()?;
        let mut seen = BTreeSet::new();
        for id in ids {
            let instance = instances
                .iter()
                .find(|instance| &instance.id == id)
                .ok_or(ScriptInstanceError::NotFound)?;
            if instance.trigger != InstanceTrigger::Feed {
                return Err(ScriptInstanceError::Invalid(
                    "only a feed script job can be attached to a feed",
                ));
            }
            if !seen.insert(id) {
                return Err(ScriptInstanceError::Invalid(
                    "a script job can be attached to a feed once",
                ));
            }
        }
        let datastore = self.datastore();
        let ids = ids.to_vec();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::SetFeedScriptInstances, |tx| {
                let ids = ids.clone();
                Box::pin(async move { set_feed_scripts_tx(tx, feed_id, &ids).await })
            })
            .await
        })?;
        Ok(())
    }

    // Forget a deleted feed's attachments.
    fn delete_feed_script_instances(&self, feed_id: u32) -> Result<(), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "DELETE FROM feed_scripts WHERE feed_id = {}",
                &[SqlArg::I64(i64::from(feed_id))],
            )
            .await?;
            Ok(())
        })
    }
}

pub trait PostProcessingInstancesInternalQueries {
    fn cached_script_instances_for(
        &self,
        event: &ScriptEventLabel,
        category: Option<&str>,
    ) -> Option<Vec<ScriptInstance>>;
    fn warm_script_dispatch_jobs(&self) -> Result<(), StateError>;
    fn script_instance_run_inputs(
        &self,
        id: &str,
    ) -> Result<Option<Vec<ResolvedOption>>, StateError>;
}

impl<D: PostprocDatabase> PostProcessingInstancesInternalQueries for D {
    // An actor-safe lookup: a cold cache is reported without touching SQL.
    fn cached_script_instances_for(
        &self,
        event: &ScriptEventLabel,
        category: Option<&str>,
    ) -> Option<Vec<ScriptInstance>> {
        let cache = self
            .script_runtime()
            .dispatch_jobs
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        cache
            .1
            .as_ref()
            .map(|snapshot| resolve_instances(&snapshot.jobs, event, category, snapshot.mode))
    }

    fn warm_script_dispatch_jobs(&self) -> Result<(), StateError> {
        self.script_dispatch_jobs().map(|_| ())
    }

    // An instance's inputs as a run receives them, secrets included: a
    // secret of its own is handed over exactly as a linked one is, and a
    // plain value that names secrets with what they hold in it. `None` when
    // the instance is gone.
    fn script_instance_run_inputs(
        &self,
        id: &str,
    ) -> Result<Option<Vec<ResolvedOption>>, StateError> {
        let datastore = self.datastore();
        let target = id.to_string();
        let rows = self.run_sql_blocking_read(async move {
            if SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT id FROM script_instances WHERE id = {}",
                &[SqlArg::Text(target.clone())],
            )
            .await?
            .is_none()
            {
                return Ok(None);
            }
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT i.name, i.value, i.secret_id, i.sealed_value, s.value AS linked_value
                   FROM script_instance_inputs i
                   LEFT JOIN secrets s ON s.id = i.secret_id
                  WHERE i.instance_id = {} ORDER BY i.position, i.name",
                &[SqlArg::Text(target)],
            )
            .await?
            .into_iter()
            .map(|row| {
                // `Some` for a secret: the sealed value of the linked secret,
                // or else the one the row holds itself.
                let sealed = if row.opt_text("secret_id")?.is_some() {
                    Some(row.opt_text("linked_value")?)
                } else {
                    row.opt_text("sealed_value")?.map(Some)
                };
                Ok((row.text("name")?, row.text("value")?, sealed))
            })
            .collect::<Result<Vec<_>, StateError>>()
            .map(Some)
        })?;
        let Some(rows) = rows else {
            return Ok(None);
        };
        let in_text: Vec<_> = rows
            .iter()
            .filter(|(_, _, sealed)| sealed.is_none())
            .flat_map(|(_, value, _)| placeholder::ids(value, BRACES))
            .collect();
        let values = self.secret_values(&in_text)?;
        let key = self.encryption_key();
        let mut inputs = Vec::with_capacity(rows.len());
        for (name, value, sealed) in rows {
            let name = OptionName::new(name).map_err(storage)?;
            let value = match sealed {
                None => run_value(name.as_str(), value, &values)?,
                Some(sealed) => {
                    let sealed = sealed.ok_or_else(|| {
                        StateError::from(ScriptStoreFault::SecretGone(name.as_str().to_owned()))
                    })?;
                    let key = key.ok_or_else(|| StateError::from(ScriptStoreFault::NoKey))?;
                    OptionValue::Secret(SecretOptionValue::for_execution(
                        decrypt_value(key, &sealed).map_err(StateError::from)?,
                    ))
                }
            };
            inputs.push(ResolvedOption::new(name, value));
        }
        Ok(Some(inputs))
    }
}

// What a run is handed for the stored plain `value` of `input`. One that
// names secrets is a secret itself, and the output is cleared of each.
fn run_value(input: &str, value: String, values: &SecretValues) -> Result<OptionValue, StateError> {
    let mut held = Vec::new();
    let filled = placeholder::ids(&value, BRACES)
        .try_for_each(|id| {
            held.push(linked_value(values, &id)?.to_owned());
            Ok(())
        })
        .and_then(|()| filled_value(&value, values));
    if held.is_empty() && filled.is_ok() {
        return Ok(OptionValue::String(value));
    }
    let input = || input.to_owned();
    match filled {
        Ok(text) if text.len() <= MAX_INPUT_VALUE_BYTES => {
            held.sort_unstable();
            held.dedup();
            Ok(OptionValue::Secret(SecretOptionValue::holding(text, held)))
        }
        Ok(_) | Err(LinkFault::Unusable) => Err(ScriptStoreFault::SecretUnusable(input()).into()),
        Err(LinkFault::Sealed) => Err(ScriptStoreFault::SecretSealed(input()).into()),
        Err(LinkFault::Gone) => Err(ScriptStoreFault::SecretGone(input()).into()),
    }
}

// The sealed value of each secret of its own an instance holds, by compared
// input name.
async fn sealed_inputs_tx(
    tx: &mut SqlTx<'_>,
    id: &str,
) -> Result<BTreeMap<String, String>, StateError> {
    let mut sealed = BTreeMap::new();
    for row in tx
        .fetch_all(
            "SELECT name, sealed_value FROM script_instance_inputs
              WHERE instance_id = {} AND sealed_value IS NOT NULL",
            &[SqlArg::Text(id.into())],
        )
        .await?
    {
        sealed.insert(
            input_name_key(&row.text("name")?),
            row.text("sealed_value")?,
        );
    }
    Ok(sealed)
}

async fn instance_exists_tx(tx: &mut SqlTx<'_>, id: &str) -> Result<bool, StateError> {
    Ok(tx
        .fetch_optional(
            "SELECT id FROM script_instances WHERE id = {}",
            &[SqlArg::Text(id.into())],
        )
        .await?
        .is_some())
}

async fn insert_instance_tx(
    tx: &mut SqlTx<'_>,
    id: &str,
    instance: &ValidatedInstance,
    rows: &[InputRow],
    now: i64,
) -> Result<(), StateError> {
    let next = tx
        .fetch_optional(
            "SELECT COALESCE(MAX(run_order), -1) + 1 AS next FROM script_instances",
            &[],
        )
        .await?
        .map(|row| row.i64("next"))
        .transpose()?
        .unwrap_or(0);
    let (kind, detail) = instance.trigger.stored();
    tx.execute(
        "INSERT INTO script_instances
            (id, name, script, trigger_kind, trigger_detail, enabled, blocking,
             timeout_seconds, schedule_days, schedule_times, run_at_startup, run_order,
             created_at_ms, updated_at_ms)
         VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
        &[
            SqlArg::Text(id.into()),
            SqlArg::Text(instance.name.clone()),
            SqlArg::Text(instance.script.clone()),
            SqlArg::Text(kind.into()),
            SqlArg::Text(detail.into()),
            SqlArg::Bool(instance.enabled),
            SqlArg::Bool(instance.blocking),
            SqlArg::OptI64(instance.timeout_seconds),
            SqlArg::Text(instance.schedule.stored_days()),
            SqlArg::Text(instance.schedule.times.join(",")),
            SqlArg::Bool(instance.schedule.run_at_startup),
            SqlArg::I64(next),
            SqlArg::I64(now),
            SqlArg::I64(now),
        ],
    )
    .await?;
    insert_instance_details_tx(tx, id, rows, instance).await
}

async fn insert_instance_details_tx(
    tx: &mut SqlTx<'_>,
    id: &str,
    rows: &[InputRow],
    instance: &ValidatedInstance,
) -> Result<(), StateError> {
    for (position, row) in rows.iter().enumerate() {
        tx.execute(
            "INSERT INTO script_instance_inputs
                (instance_id, name, value, secret_id, sealed_value, position)
             VALUES ({}, {}, {}, {}, {}, {})",
            &[
                SqlArg::Text(id.into()),
                SqlArg::Text(row.name.clone()),
                SqlArg::Text(row.value.clone()),
                SqlArg::OptText(row.secret_id.clone()),
                SqlArg::OptText(row.sealed_value.clone()),
                SqlArg::I64(position as i64),
            ],
        )
        .await?;
    }
    let secrets: Vec<_> = instance.secrets_in_text().into_iter().collect();
    for secrets in secrets.chunks(max_rows_for_tx(tx, 2)) {
        let rows = vec!["({}, {})"; secrets.len()].join(", ");
        let args: Vec<_> = secrets
            .iter()
            .flat_map(|secret| [SqlArg::Text(id.into()), SqlArg::Text(secret.clone())])
            .collect();
        tx.execute(
            &format!(
                "INSERT INTO script_instance_input_secrets (instance_id, secret_id) VALUES {rows}"
            ),
            &args,
        )
        .await?;
    }
    for category in &instance.categories {
        tx.execute(
            "INSERT INTO script_instance_categories (instance_id, category) VALUES ({}, {})",
            &[SqlArg::Text(id.into()), SqlArg::Text(category.clone())],
        )
        .await?;
    }
    Ok(())
}

fn storage(error: impl Into<weaver_server_db::persistence::StoreFault>) -> StateError {
    StateError::Database(error.into())
}
