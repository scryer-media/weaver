// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::settings::model::{
    ArchivePasswords, Client, Leaf, PeerTransport, SeedingPolicy, TorrentEncryption,
    TrackerCertificate, TrackerRule, TransportRule,
};
use weaver_server_base::security::StoredSwitch;
use weaver_server_db::persistence::ReadLabel;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::encryption::{
    EncryptionKey, decrypt_value, is_encrypted, seal_value,
};
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime, SqlTx};
use weaver_server_db::persistence::store_fault::{
    ConflictFault, PreferColumn, SealedSecret, TrackerRuleStoreFault,
};

use weaver_server_net::proxies::{Consumer, TorrentScope};

const TRACKER_RULE_COLUMNS: &str = "id, name, seeding, never_pause, unpack, client, torrent_route, dht, webrtc, pex, lsd, encryption, upload_cap, forced, ssl_certificate, ssl_private_key, bound, archive_passwords, peer_tcp, peer_utp, prefer_downloading, prefer_seeding";

fn prefer_of(row: &SqlRow, column: PreferColumn) -> Result<Option<PeerTransport>, StateError> {
    row.opt_text(column.as_str())?
        .map(|stored| {
            PeerTransport::parse(&stored)
                .ok_or_else(|| TrackerRuleStoreFault::Prefer { column, stored }.into())
        })
        .transpose()
}

fn tracker_rule_from_row(
    row: &SqlRow,
    key: Option<&EncryptionKey>,
) -> Result<TrackerRule, StateError> {
    let seeding = row
        .opt_text("seeding")?
        .map(|json| weaver_json::from_str(&json).map_err(TrackerRuleStoreFault::Seeding))
        .transpose()?;
    let id = row.i64("id")?;
    Ok(TrackerRule {
        id: u32::try_from(id).map_err(|_| TrackerRuleStoreFault::Id(id))?,
        name: row.text("name")?,
        // Filled from `tracker_rule_hosts` by the caller.
        host_patterns: Vec::new(),
        seeding: SeedingPolicy::kept(seeding),
        never_pause: row.bool("never_pause")?,
        unpack: row.opt_bool("unpack")?,
        client: row
            .opt_text("client")?
            .map(|client| Client::parse(&client).ok_or(TrackerRuleStoreFault::Client(client)))
            .transpose()?,
        torrent_route: row.bool("torrent_route")?,
        dht: row.opt_bool("dht")?,
        webrtc: row.opt_bool("webrtc")?,
        pex: row.opt_bool("pex")?,
        lsd: row.opt_bool("lsd")?,
        encryption: row
            .opt_text("encryption")?
            .map(|encryption| {
                TorrentEncryption::parse(&encryption)
                    .ok_or(TrackerRuleStoreFault::Encryption(encryption))
            })
            .transpose()?,
        transports: TransportRule {
            tcp: row.opt_bool("peer_tcp")?,
            utp: row.opt_bool("peer_utp")?,
            prefer_downloading: prefer_of(row, PreferColumn::Downloading)?,
            prefer_seeding: prefer_of(row, PreferColumn::Seeding)?,
        },
        upload_cap: {
            let text = row.opt_text("upload_cap")?;
            Leaf::from_text(text.as_deref())
                .ok_or_else(|| TrackerRuleStoreFault::UploadCap(text.unwrap_or_default()))?
        },
        forced: row.bool("forced")?,
        ssl: match (
            row.opt_text("ssl_certificate")?,
            row.opt_text("ssl_private_key")?,
        ) {
            (Some(certificate_pem), Some(sealed)) => Some(TrackerCertificate {
                certificate_pem,
                private_key_pem: open_private_key(key, &sealed)?,
            }),
            _ => None,
        },
        bound: row
            .opt_text("bound")?
            .map(|json| weaver_json::from_str(&json).map_err(TrackerRuleStoreFault::Binding))
            .transpose()?,
        archive_passwords: match row.opt_text("archive_passwords")? {
            Some(sealed) => open_archive_passwords(key, &sealed)?,
            None => ArchivePasswords::default(),
        },
    })
}

// A rule's archive passwords as they are kept: one JSON list sealed with the
// database's key, or nothing for none.
fn seal_archive_passwords(
    key: Option<&EncryptionKey>,
    passwords: &ArchivePasswords,
) -> Result<Option<String>, StateError> {
    if passwords.is_empty() {
        return Ok(None);
    }
    let key = key.ok_or(ConflictFault::NoKey)?;
    let json = weaver_json::to_string(passwords.as_slice())
        .map_err(|error| StateError::Database(error.into()))?;
    seal_value(key, &json)
        .map(Some)
        .map_err(|_| ConflictFault::NotSealed(SealedSecret::RuleArchivePasswords).into())
}

fn open_archive_passwords(
    key: Option<&EncryptionKey>,
    sealed: &str,
) -> Result<ArchivePasswords, StateError> {
    let key = key.ok_or(ConflictFault::NoKey)?;
    if !is_encrypted(sealed) {
        return Err(ConflictFault::PasswordsPlain(SealedSecret::RuleArchivePasswords).into());
    }
    let json = decrypt_value(key, sealed)
        .map_err(|_| ConflictFault::NotOpened(SealedSecret::RuleArchivePasswords))?;
    let values: Vec<String> = weaver_json::from_str(&json)
        .map_err(|_| TrackerRuleStoreFault::ArchivePasswordsUnreadable)?;
    ArchivePasswords::new(values)
        .map_err(|refusal| TrackerRuleStoreFault::ArchivePasswords(refusal.into()).into())
}

// A rule's private key as it is kept: sealed with the database's key.
fn seal_private_key(key: Option<&EncryptionKey>, pem: &str) -> Result<String, StateError> {
    let key = key.ok_or(ConflictFault::NoKey)?;
    seal_value(key, pem).map_err(|_| ConflictFault::NotSealed(SealedSecret::PrivateKey).into())
}

fn open_private_key(key: Option<&EncryptionKey>, sealed: &str) -> Result<String, StateError> {
    let key = key.ok_or(ConflictFault::NoKey)?;
    if !is_encrypted(sealed) {
        return Err(ConflictFault::SecretPlain(SealedSecret::RulePrivateKey).into());
    }
    decrypt_value(key, sealed)
        .map_err(|_| ConflictFault::NotOpened(SealedSecret::PrivateKey).into())
}

// The rule's columns after its id, in `TRACKER_RULE_COLUMNS` order.
fn tracker_rule_args(
    rule: &TrackerRule,
    key: Option<&EncryptionKey>,
) -> Result<Vec<SqlArg>, StateError> {
    let seeding = SeedingPolicy::kept(rule.seeding)
        .map(|policy| weaver_json::to_string(&policy))
        .transpose()
        .map_err(|error| StateError::Database(error.into()))?;
    Ok(vec![
        SqlArg::Text(rule.name.clone()),
        SqlArg::OptText(seeding),
        SqlArg::Bool(rule.never_pause),
        SqlArg::OptBool(rule.unpack),
        SqlArg::OptText(rule.client.map(|client| client.as_str().to_owned())),
        SqlArg::Bool(rule.torrent_route),
        SqlArg::OptBool(rule.dht),
        SqlArg::OptBool(rule.webrtc),
        SqlArg::OptBool(rule.pex),
        SqlArg::OptBool(rule.lsd),
        SqlArg::OptText(
            rule.encryption
                .map(|encryption| encryption.as_str().to_owned()),
        ),
        SqlArg::OptText(rule.upload_cap.to_text()),
        SqlArg::Bool(rule.forced),
        SqlArg::OptText(rule.ssl.as_ref().map(|ssl| ssl.certificate_pem.clone())),
        SqlArg::OptText(
            rule.ssl
                .as_ref()
                .map(|ssl| seal_private_key(key, &ssl.private_key_pem))
                .transpose()?,
        ),
        SqlArg::OptText(
            rule.bound
                .as_ref()
                .map(weaver_json::to_string)
                .transpose()
                .map_err(|error| StateError::Database(error.into()))?,
        ),
        SqlArg::OptText(seal_archive_passwords(key, &rule.archive_passwords)?),
        SqlArg::OptBool(rule.transports.tcp),
        SqlArg::OptBool(rule.transports.utp),
        SqlArg::OptText(
            rule.transports
                .prefer_downloading
                .map(|transport| transport.as_str().to_owned()),
        ),
        SqlArg::OptText(
            rule.transports
                .prefer_seeding
                .map(|transport| transport.as_str().to_owned()),
        ),
    ])
}

// Replace the hosts the rule `id` covers with `patterns`, in their order.
async fn write_hosts(tx: &mut SqlTx<'_>, id: u32, patterns: &[String]) -> Result<(), StateError> {
    tx.execute(
        "DELETE FROM tracker_rule_hosts WHERE rule_id = {}",
        &[SqlArg::I64(i64::from(id))],
    )
    .await?;
    if patterns.is_empty() {
        return Ok(());
    }
    let mut sql =
        String::from("INSERT INTO tracker_rule_hosts (pattern, rule_id, position) VALUES ");
    let mut args = Vec::with_capacity(patterns.len() * 3);
    for (position, pattern) in patterns.iter().enumerate() {
        if position > 0 {
            sql.push_str(", ");
        }
        sql.push_str("({}, {}, {})");
        args.extend([
            SqlArg::Text(pattern.clone()),
            SqlArg::I64(i64::from(id)),
            SqlArg::I64(position as i64),
        ]);
    }
    tx.execute(&sql, &args).await?;
    Ok(())
}

// Insert a rule of `args` (`tracker_rule_args`) and `patterns` under the next
// free id, which it returns.
async fn insert_rule(
    tx: &mut SqlTx<'_>,
    args: Vec<SqlArg>,
    patterns: &[String],
    now_ms: i64,
) -> Result<u32, StateError> {
    let max = tx
        .fetch_optional("SELECT MAX(id) AS id FROM tracker_rules", &[])
        .await?
        .map(|row| row.opt_i64("id"))
        .transpose()?
        .flatten()
        .unwrap_or(0);
    let id = u32::try_from(max + 1).map_err(|_| TrackerRuleStoreFault::IdsExhausted)?;
    let mut values = vec![SqlArg::I64(i64::from(id))];
    values.extend(args);
    values.extend([SqlArg::I64(now_ms), SqlArg::I64(now_ms)]);
    tx.execute(
        &format!(
            "INSERT INTO tracker_rules ({TRACKER_RULE_COLUMNS}, created_at_ms, updated_at_ms)
             VALUES ({{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}}, {{}})"
        ),
        &values,
    )
    .await?;
    write_hosts(tx, id, patterns).await?;
    Ok(id)
}

// Stored once I2P has been enabled for the first time.
const I2P_RULE_OFFERED_KEY: &str = "torrent.i2p_rule_offered";
const I2P_PATTERN: &str = "*.i2p";

// The first time an I2P proxy is enabled: add a tracker rule that routes
// every torrent with a tracker on I2P itself, and return its id, for the
// caller to save its route. None when that was done before, so a rule the
// operator changed or deleted is never put back, and when a rule of theirs
// names `*.i2p` already.
pub async fn offer_i2p_tracker_rule(
    tx: &mut SqlTx<'_>,
    now_ms: i64,
) -> Result<Option<u32>, StateError> {
    let first = tx
        .execute(
            "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO NOTHING",
            &[
                SqlArg::Text(I2P_RULE_OFFERED_KEY.into()),
                SqlArg::Text(StoredSwitch::stored(true).into()),
            ],
        )
        .await?;
    if first == 0 {
        return Ok(None);
    }
    let held = tx
        .fetch_optional(
            "SELECT rule_id FROM tracker_rule_hosts WHERE pattern = {}",
            &[SqlArg::Text(I2P_PATTERN.into())],
        )
        .await?;
    if held.is_some() {
        return Ok(None);
    }
    add_i2p_rule(tx, now_ms).await.map(Some)
}

// The rule that holds `*.i2p`, for the operator's own choice of the route
// its torrents take: the one there, on a route of its own from now on, or a
// new one.
pub async fn i2p_tracker_rule(tx: &mut SqlTx<'_>, now_ms: i64) -> Result<u32, StateError> {
    tx.execute(
        "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO NOTHING",
        &[
            SqlArg::Text(I2P_RULE_OFFERED_KEY.into()),
            SqlArg::Text(StoredSwitch::stored(true).into()),
        ],
    )
    .await?;
    let held = tx
        .fetch_optional(
            "SELECT rule_id FROM tracker_rule_hosts WHERE pattern = {}",
            &[SqlArg::Text(I2P_PATTERN.into())],
        )
        .await?;
    let Some(row) = held else {
        return add_i2p_rule(tx, now_ms).await;
    };
    let id = row.i64("rule_id")?;
    let rule = u32::try_from(id).map_err(|_| TrackerRuleStoreFault::Id(id))?;
    tx.execute(
        "UPDATE tracker_rules SET torrent_route = {}, updated_at_ms = {}
         WHERE id = {} AND NOT torrent_route",
        &[SqlArg::Bool(true), SqlArg::I64(now_ms), SqlArg::I64(id)],
    )
    .await?;
    Ok(rule)
}

async fn add_i2p_rule(tx: &mut SqlTx<'_>, now_ms: i64) -> Result<u32, StateError> {
    let names = tx
        .fetch_all("SELECT name FROM tracker_rules", &[])
        .await?
        .iter()
        .map(|row| Ok(TrackerRule::name_key(&row.text("name")?)))
        .collect::<Result<std::collections::HashSet<_>, StateError>>()?;
    let mut name = "I2P".to_owned();
    let mut next = 2;
    while names.contains(&TrackerRule::name_key(&name)) {
        name = format!("I2P {next}");
        next += 1;
    }
    let rule = TrackerRule {
        name,
        host_patterns: vec![I2P_PATTERN.into()],
        torrent_route: true,
        ..Default::default()
    };
    let args = tracker_rule_args(&rule, None)?;
    insert_rule(tx, args, &rule.host_patterns, now_ms).await
}

// Why a tracker rule was not saved, by kind. Each kind words itself as a
// plain sentence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrackerRuleRefusal {
    // A field or host the rule's tracker file locked.
    Locked(super::tracker_file::LockFault),
    // Another rule has the name, whatever the case.
    NameTaken(String),
    // Another rule covers one of the rule's hosts.
    Covered { pattern: String, by: String },
    // No rule has the id.
    NotFound(u32),
}

impl std::fmt::Display for TrackerRuleRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Locked(fault) => fault.fmt(f),
            Self::NameTaken(name) => write!(f, "a rule named {name} exists"),
            Self::Covered { pattern, by } => write!(f, "{pattern} is covered by {by}"),
            Self::NotFound(id) => write!(f, "no tracker rule {id}"),
        }
    }
}

impl std::error::Error for TrackerRuleRefusal {}

// Why a tracker file read and previewed was not applied.
#[derive(Debug, thiserror::Error)]
pub enum TrackerFileNotApplied {
    #[error("{0}")]
    Unmatched(super::tracker_file::TrackerFileFault),
    #[error("{0}")]
    Refused(TrackerRuleRefusal),
    // The rules changed since the preview.
    #[error("stale preview")]
    StalePreview,
}

impl From<TrackerFileNotApplied> for StateError {
    fn from(fault: TrackerFileNotApplied) -> Self {
        ConflictFault::TrackerFile(fault.into()).into()
    }
}

// Why `rule` may not be saved beside `rules` as the rule `id` names (none
// for a new rule): another rule has its name, whatever the case, or covers
// one of its hosts.
fn collision(
    rules: &[TrackerRule],
    id: Option<u32>,
    rule: &TrackerRule,
) -> Option<TrackerRuleRefusal> {
    let others = || rules.iter().filter(move |other| Some(other.id) != id);
    let key = TrackerRule::name_key(&rule.name);
    if let Some(other) = others().find(|other| TrackerRule::name_key(&other.name) == key) {
        return Some(TrackerRuleRefusal::NameTaken(other.name.clone()));
    }
    others().find_map(|other| {
        rule.host_patterns
            .iter()
            .find(|pattern| other.host_patterns.contains(pattern))
            .map(|pattern| TrackerRuleRefusal::Covered {
                pattern: pattern.clone(),
                by: other.name.clone(),
            })
    })
}

// Consumers need the complete policy. Fetch it in primary-key order in
// bounded pages, with the hosts for each page in the same read snapshot.
const RULE_PAGE: usize = 128;
type HostInstaller<T> = fn(&mut [T], Vec<SqlRow>) -> Result<(), StateError>;

fn install_hosts(rules: &mut [TrackerRule], hosts: Vec<SqlRow>) -> Result<(), StateError> {
    let mut rows = rules.iter_mut().peekable();
    for host in hosts {
        let id = host.i64("rule_id")?;
        while rows.peek().is_some_and(|r| i64::from(r.id) < id) {
            rows.next();
        }
        if let Some(row) = rows.peek_mut().filter(|r| i64::from(r.id) == id) {
            row.host_patterns.push(host.text("pattern")?);
        }
    }
    Ok(())
}

fn read_rules<T: Send + 'static>(
    db: &Database,
    columns: &str,
    filter: &str,
    decode: impl Fn(&SqlRow) -> Result<T, StateError> + Send + Sync + 'static,
    hosts: Option<HostInstaller<T>>,
) -> Result<Vec<T>, StateError> {
    let store = db.datastore();
    let sql = format!(
        "SELECT {columns} FROM tracker_rules WHERE id > {{}} {filter} ORDER BY id LIMIT {RULE_PAGE}"
    );
    let decode = std::sync::Arc::new(decode);
    db.run_sql_blocking_read(async move {
        SqlRuntime::run_read_transaction(&store, ReadLabel::ReadTrackerRules, |tx| {
            let sql = sql.clone();
            let decode = decode.clone();
            Box::pin(async move {
                if matches!(tx, SqlTx::Postgres(_)) {
                    tx.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", &[])
                        .await?;
                }
                let mut after = -1;
                let mut rules = Vec::new();
                loop {
                    let rows = tx.fetch_all(&sql, &[SqlArg::I64(after)]).await?;
                    let Some(last) = rows.last() else { break };
                    let through = last.i64("id")?;
                    let start = rules.len();
                    for row in &rows {
                        rules.push(decode(row)?);
                    }
                    if let Some(install) = hosts {
                        // Older tracker-file imports could put more than the
                        // present host maximum on a rule. Never truncate them.
                        const PAGE: i64 = (RULE_PAGE * TrackerRule::MAX_PATTERNS) as i64;
                        let mut offset = 0;
                        loop {
                            let hosts = tx
                                .fetch_all(
                                    "SELECT rule_id, pattern FROM tracker_rule_hosts
                                 WHERE rule_id > {} AND rule_id <= {}
                                 ORDER BY rule_id, position LIMIT {} OFFSET {}",
                                    &[
                                        SqlArg::I64(after),
                                        SqlArg::I64(through),
                                        SqlArg::I64(PAGE),
                                        SqlArg::I64(offset),
                                    ],
                                )
                                .await?;
                            let more = hosts.len() as i64 == PAGE;
                            install(&mut rules[start..], hosts)?;
                            if !more {
                                break;
                            }
                            offset += PAGE;
                        }
                    }
                    if rows.len() < RULE_PAGE {
                        break;
                    }
                    after = through;
                }
                Ok(rules)
            })
        })
        .await
    })
}

pub trait SettingsRepositoryQueries {
    fn list_tracker_rules(&self) -> Result<Vec<TrackerRule>, StateError>;
    fn tracker_rules_for_display(
        &self,
        hosts: bool,
        certificate: bool,
        passwords: bool,
    ) -> Result<Vec<TrackerRule>, StateError>;
    fn tracker_rule_exists(&self, id: u32) -> Result<bool, StateError>;
    fn routed_tracker_rules(&self) -> Result<Vec<(u32, String)>, StateError>;
    fn insert_tracker_rule(
        &self,
        rule: &TrackerRule,
        now_ms: i64,
    ) -> Result<TrackerRule, StateError>;
    fn update_tracker_rule(&self, rule: &TrackerRule, now_ms: i64) -> Result<bool, StateError>;
    fn delete_tracker_rule(&self, id: u32) -> Result<bool, StateError>;
    fn save_tracker_rule(
        &self,
        id: Option<u32>,
        rule: TrackerRule,
        keeps_ssl: bool,
        keeps_passwords: bool,
        now_ms: i64,
    ) -> Result<Result<Vec<TrackerRule>, TrackerRuleRefusal>, StateError>;
    fn apply_tracker_file(
        &self,
        file: &super::tracker_file::TrackerFile,
        now_ms: i64,
    ) -> Result<TrackerRule, StateError>;
    fn apply_tracker_file_to_snapshot(
        &self,
        file: &super::tracker_file::TrackerFile,
        now_ms: i64,
        rules: &mut Vec<TrackerRule>,
    ) -> Result<TrackerRule, StateError>;
    fn unbind_tracker_rule(&self, id: u32, now_ms: i64) -> Result<bool, StateError>;
}

impl<T: std::borrow::Borrow<Database> + ?Sized> SettingsRepositoryQueries for T {
    fn list_tracker_rules(&self) -> Result<Vec<TrackerRule>, StateError> {
        self.tracker_rules_for_display(true, true, true)
    }

    fn tracker_rule_exists(&self, id: u32) -> Result<bool, StateError> {
        let db = self.borrow();
        let store = db.datastore();
        db.run_sql_blocking_read(async move {
            Ok(SqlRuntime::fetch_optional(
                store.read_exec(),
                "SELECT 1 FROM tracker_rules WHERE id = {}",
                &[SqlArg::I64(i64::from(id))],
            )
            .await?
            .is_some())
        })
    }

    fn routed_tracker_rules(&self) -> Result<Vec<(u32, String)>, StateError> {
        read_rules(
            self.borrow(),
            "id, name",
            "AND torrent_route",
            |row| {
                let id =
                    u32::try_from(row.i64("id")?).map_err(|_| TrackerRuleStoreFault::ListedId)?;
                Ok((id, row.text("name")?))
            },
            None,
        )
    }

    fn tracker_rules_for_display(
        &self,
        hosts: bool,
        certificate: bool,
        passwords: bool,
    ) -> Result<Vec<TrackerRule>, StateError> {
        let db = self.borrow();
        let key = db.encryption_key().cloned();
        let columns = TRACKER_RULE_COLUMNS
            .split(", ")
            .map(|column| match column {
                "ssl_certificate" | "ssl_private_key" if !certificate => {
                    format!("CAST(NULL AS TEXT) AS {column}")
                }
                "archive_passwords" if !passwords => format!("CAST(NULL AS TEXT) AS {column}"),
                _ => column.to_owned(),
            })
            .collect::<Vec<_>>()
            .join(", ");
        read_rules(
            db,
            &columns,
            "",
            move |row| tracker_rule_from_row(row, key.as_ref()),
            hosts.then_some(install_hosts),
        )
    }

    // Add `rule` under the next free id, which it returns with.
    fn insert_tracker_rule(
        &self,
        rule: &TrackerRule,
        now_ms: i64,
    ) -> Result<TrackerRule, StateError> {
        let db = self.borrow();
        let datastore = db.datastore();
        let args = tracker_rule_args(rule, db.encryption_key())?;
        let rule = rule.clone();
        db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::InsertTrackerRule, |tx| {
                let args = args.clone();
                let mut rule = rule.clone();
                Box::pin(async move {
                    rule.id = insert_rule(tx, args, &rule.host_patterns, now_ms).await?;
                    Ok(rule)
                })
            })
            .await
        })
    }

    // Returns whether the rule exists.
    fn update_tracker_rule(&self, rule: &TrackerRule, now_ms: i64) -> Result<bool, StateError> {
        let db = self.borrow();
        let datastore = db.datastore();
        let mut args = tracker_rule_args(rule, db.encryption_key())?;
        args.extend([SqlArg::I64(now_ms), SqlArg::I64(i64::from(rule.id))]);
        let (id, patterns) = (rule.id, rule.host_patterns.clone());
        db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UpdateTrackerRule, |tx| {
                let args = args.clone();
                let patterns = patterns.clone();
                Box::pin(async move {
            let changed = tx.execute(
                "UPDATE tracker_rules
                    SET name = {}, seeding = {}, never_pause = {}, unpack = {}, client = {}, torrent_route = {},
                        dht = {}, webrtc = {}, pex = {}, lsd = {}, encryption = {}, upload_cap = {}, forced = {},
                        ssl_certificate = {}, ssl_private_key = {}, bound = {}, archive_passwords = {},
                        peer_tcp = {}, peer_utp = {}, prefer_downloading = {}, prefer_seeding = {},
                        updated_at_ms = {}
                  WHERE id = {}",
                &args,
            )
            .await?;
            if changed > 0 {
                write_hosts(tx, id, &patterns).await?;
            }
            Ok(changed > 0)
                })
            })
            .await
        })
    }

    // Returns whether the rule existed; its hosts go with it. A torrent it
    // matched keeps no rule until its trackers are matched again. Its torrent route goes with it,
    // so a rule given its id later starts on the default route.
    fn delete_tracker_rule(&self, id: u32) -> Result<bool, StateError> {
        let db = self.borrow();
        let datastore = db.datastore();
        db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::DeleteTrackerRule, |tx| {
                Box::pin(async move {
                    let changed = tx
                        .execute(
                            "DELETE FROM tracker_rules WHERE id = {}",
                            &[SqlArg::I64(i64::from(id))],
                        )
                        .await?;
                    tx.execute(
                        "DELETE FROM proxy_routes WHERE consumer = {}",
                        &[SqlArg::Text(
                            Consumer::Torrent(TorrentScope::TrackerRule(id)).key(),
                        )],
                    )
                    .await?;
                    Ok(changed > 0)
                })
            })
            .await
        })
    }

    // Add `rule`, or replace the rule `id` names, and return every rule. A
    // rule `keeps_ssl` keeps its identity, and one `keeps_passwords` its
    // archive passwords. A rule a tracker file binds stays
    // bound, and a change to a field the file locked is refused, as is a
    // second rule of one name or for one pattern; the refusal is the inner
    // error.
    fn save_tracker_rule(
        &self,
        id: Option<u32>,
        mut rule: TrackerRule,
        keeps_ssl: bool,
        keeps_passwords: bool,
        now_ms: i64,
    ) -> Result<Result<Vec<TrackerRule>, TrackerRuleRefusal>, StateError> {
        let mut rules = self.list_tracker_rules()?;
        let at = id.and_then(|id| rules.binary_search_by_key(&id, |r| r.id).ok());
        let existing = at.map(|i| &rules[i]);
        if keeps_ssl {
            rule.ssl = existing.and_then(|other| other.ssl.clone());
        }
        if keeps_passwords {
            rule.archive_passwords =
                existing.map_or_default(|other| other.archive_passwords.clone());
        }
        rule.bound = existing.and_then(|other| other.bound.clone());
        if let Some(existing) = existing
            && let Err(refusal) = super::tracker_file::check_locks(existing, &rule)
        {
            return Ok(Err(TrackerRuleRefusal::Locked(refusal)));
        }
        if let Some(refusal) = collision(&rules, id, &rule) {
            return Ok(Err(refusal));
        }
        rule.seeding = SeedingPolicy::kept(rule.seeding);
        match (id, at) {
            (Some(id), Some(i)) => {
                rule.id = id;
                if !self.update_tracker_rule(&rule, now_ms)? {
                    return Ok(Err(TrackerRuleRefusal::NotFound(id)));
                }
                rules[i] = rule;
            }
            (Some(id), None) => return Ok(Err(TrackerRuleRefusal::NotFound(id))),
            (None, _) => rules.push(self.insert_tracker_rule(&rule, now_ms)?),
        }
        Ok(Ok(rules))
    }

    // Fill the rule that holds one of the file's hosts, or a new one, from
    // `file`, and return the rule. A file two rules' hosts cover, or one
    // whose new rule's name another rule has, is refused as a conflict.
    fn apply_tracker_file(
        &self,
        file: &super::tracker_file::TrackerFile,
        now_ms: i64,
    ) -> Result<TrackerRule, StateError> {
        self.apply_tracker_file_to_snapshot(file, now_ms, &mut self.list_tracker_rules()?)
    }

    // The settings writer holds the same snapshot from fingerprint verification
    // to publication. Change it only once the rule and its hosts have committed.
    fn apply_tracker_file_to_snapshot(
        &self,
        file: &super::tracker_file::TrackerFile,
        now_ms: i64,
        rules: &mut Vec<TrackerRule>,
    ) -> Result<TrackerRule, StateError> {
        let existing = file
            .rule_in(rules)
            .map_err(TrackerFileNotApplied::Unmatched)?;
        let mut rule = file.apply(existing, now_ms);
        if let Some(refusal) = collision(rules, existing.map(|rule| rule.id), &rule) {
            return Err(TrackerFileNotApplied::Refused(refusal).into());
        }
        rule.seeding = SeedingPolicy::kept(rule.seeding);
        if let Some(existing) = existing {
            let id = existing.id;
            let at = rules
                .binary_search_by_key(&id, |rule| rule.id)
                .map_err(|_| TrackerFileNotApplied::StalePreview)?;
            if !self.update_tracker_rule(&rule, now_ms)? {
                return Err(TrackerFileNotApplied::StalePreview.into());
            }
            rules[at] = rule.clone();
        } else {
            rule = self.insert_tracker_rule(&rule, now_ms)?;
            rules.push(rule.clone());
        }
        Ok(rule)
    }

    // Release the rule `id` names from the tracker file that filled it,
    // keeping every value it holds. Returns whether the rule exists.
    fn unbind_tracker_rule(&self, id: u32, now_ms: i64) -> Result<bool, StateError> {
        let db = self.borrow();
        let datastore = db.datastore();
        db.run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE tracker_rules SET bound = NULL, updated_at_ms = {} WHERE id = {}",
                &[SqlArg::I64(now_ms), SqlArg::I64(i64::from(id))],
            )
            .await?;
            Ok(changed > 0)
        })
    }
}

#[cfg(test)]
mod tracker_rule_refusal_tests {
    use super::TrackerRuleRefusal;
    use crate::settings::tracker_file::LockFault;

    // Each kind words itself as the sentence it replaced.
    #[test]
    fn each_kind_words_itself_as_the_sentence_it_replaced() {
        let cases = [
            (
                TrackerRuleRefusal::Locked(LockFault::Field {
                    field: super::super::tracker_file::RuleField::Pex,
                    tracker: "Example".into(),
                }),
                "pex is locked by Example's tracker file; unbind the rule to change it.",
            ),
            (
                TrackerRuleRefusal::Locked(LockFault::Host {
                    pattern: "*.example.org".into(),
                    tracker: "Example".into(),
                }),
                "*.example.org is locked by Example's tracker file; unbind the rule to remove it.",
            ),
            (
                TrackerRuleRefusal::NameTaken("Linux".into()),
                "a rule named Linux exists",
            ),
            (
                TrackerRuleRefusal::Covered {
                    pattern: "*.example.org".into(),
                    by: "Linux".into(),
                },
                "*.example.org is covered by Linux",
            ),
            (TrackerRuleRefusal::NotFound(7), "no tracker rule 7"),
        ];
        for (refusal, sentence) in cases {
            assert_eq!(refusal.to_string(), sentence);
        }
    }
}
