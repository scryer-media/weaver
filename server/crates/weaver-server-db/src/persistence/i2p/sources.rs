// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::persistence::ReadLabel;
use crate::persistence::WriteLabel;
use std::collections::{HashMap, HashSet};
use url::Url;
use weaver_i2p_router::{DestHash, SourceId, bootstrap, names};

const MAX_ENTRIES: usize = 32;

#[derive(Clone, Default)]
pub struct Bootstrap {
    pub sources: Vec<Source>,
    pub signers: Vec<Signer>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceKind {
    Https,
    /// An uploaded file, named by the digest of its content.
    Upload,
}

impl SourceKind {
    /// The kind as it is stored.
    pub const fn code(self) -> &'static str {
        match self {
            Self::Https => "https",
            Self::Upload => "upload",
        }
    }

    pub fn from_code(code: &str) -> I2pResult<Self> {
        Ok(match code {
            "https" => Self::Https,
            "upload" => Self::Upload,
            _ => return Err(refused()),
        })
    }
}

#[derive(Clone)]
pub struct Source {
    pub id: SourceId,
    pub kind: SourceKind,
    pub location: String,
    /// Who runs the source, as the accepted list declares it. Sources that
    /// name one operator count as one toward a reseed pass; a source that
    /// names none counts as its own.
    pub operator: Option<String>,
}

#[derive(Clone)]
pub struct Signer {
    pub name: String,
    /// The trusted public key for SU3 signatures, independent of TLS.
    pub modulus: [u8; 512],
    pub added_at: UnixSeconds,
}

impl Signer {
    pub fn trusted(&self) -> I2pResult<bootstrap::Signer> {
        if self.name.len() > 255 {
            return Err(refused());
        }
        bootstrap::Signer::new(self.name.clone(), self.modulus).map_err(|_| refused())
    }
}

#[derive(Clone)]
pub struct Name {
    pub name: String,
    pub address: Vec<u8>,
}

/// Why a name entry is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameRefusal {
    /// Not a local `.i2p` name.
    Name,
    /// Not a complete destination.
    Destination,
}

/// The canonical key of a local name.
pub fn canonical(name: &str) -> Result<String, NameRefusal> {
    names::normalize(name).map_err(|_| NameRefusal::Name)
}

/// A name entry that passed `Name::check`: its canonical key, its
/// destination and that destination's hash.
#[derive(Clone)]
pub struct CheckedName {
    entry: Name,
    hash: DestHash,
}

impl CheckedName {
    pub fn name(&self) -> &str {
        &self.entry.name
    }
    pub fn hash(&self) -> DestHash {
        self.hash
    }
    pub fn address(&self) -> &[u8] {
        &self.entry.address
    }
    pub fn into_entry(self) -> Name {
        self.entry
    }
}

impl Name {
    /// The one check for a name entry, wherever it comes from: a list or
    /// the operator's own edit.
    pub fn check(self) -> Result<CheckedName, NameRefusal> {
        let name = canonical(&self.name)?;
        let hash = names::destination(&self.address).map_err(|_| NameRefusal::Destination)?;
        Ok(CheckedName {
            entry: Name {
                name,
                address: self.address,
            },
            hash,
        })
    }
}

/// A canonical key and the hash obtained when validating its destination.
pub struct NameTarget {
    pub name: String,
    pub hash: DestHash,
}

/// Whose a stored name is. Replacing the operator's own list changes only
/// `Listed` entries and adds names not held; what the operator set or
/// removed by hand stays as they left it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameOrigin {
    /// From the operator's own list and never edited: it follows that list.
    Listed,
    /// From a list, then set by the operator.
    Edited,
    /// Set by the operator and named by no list since.
    Operator,
    /// A listed name the operator removed. It resolves nowhere and no
    /// list brings it back.
    Removed,
}

impl NameOrigin {
    pub fn code(self) -> i64 {
        match self {
            Self::Listed => 0,
            Self::Edited => 1,
            Self::Operator => 2,
            Self::Removed => 3,
        }
    }

    pub fn from_code(code: i64) -> I2pResult<Self> {
        Ok(match code {
            0 => Self::Listed,
            1 => Self::Edited,
            2 => Self::Operator,
            3 => Self::Removed,
            _ => return Err(refused()),
        })
    }
}

/// Who writes a batch of names.
#[derive(Clone, Copy)]
enum Writer {
    Operator,
    List,
}

/// A committed mutation. The running router takes it up as far as it can: a
/// change of names alone is applied to it, any other starts it again.
#[derive(Debug, PartialEq, Eq)]
pub enum ListChange {
    Unchanged,
    /// The sources or signers changed.
    Bootstrap,
    /// These names, each with its new target or none.
    Names(Vec<(String, Option<DestHash>)>),
    /// The names a list gives, any number of them.
    ListedNames,
}

impl Source {
    /// The source an uploaded file is: the only one of its list.
    pub fn upload(file: &[u8]) -> Self {
        Self {
            id: SourceId(0),
            kind: SourceKind::Upload,
            location: sha256(file),
            operator: None,
        }
    }

    pub fn validate(&self) -> I2pResult<()> {
        let raw = self.location.as_str();
        if !(1..=2048).contains(&raw.len())
            || raw.trim() != raw
            || raw.chars().any(char::is_control)
            || self.operator.as_deref().is_some_and(|operator| {
                !(1..=64).contains(&operator.len())
                    || operator.trim() != operator
                    || operator.chars().any(char::is_control)
            })
        {
            return Err(refused());
        }
        match self.kind {
            SourceKind::Https => {
                let url = Url::parse(raw).map_err(|_| refused())?;
                let (_, suffix) = raw.split_once("://").ok_or_else(refused)?;
                let authority = suffix.split('/').next().ok_or_else(refused)?;
                if url.scheme() != "https"
                    || !url.has_host()
                    || url.port() == Some(0)
                    || authority.is_empty()
                    || raw.contains('\\')
                    || authority.contains('@')
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.query().is_some()
                    || url.fragment().is_some()
                {
                    return Err(refused());
                }
            }
            SourceKind::Upload => {
                if self.id != SourceId(0) || !upload_digest(raw) {
                    return Err(refused());
                }
            }
        }
        Ok(())
    }
}

pub(super) fn sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn upload_digest(raw: &str) -> bool {
    raw.len() == 64 && raw.bytes().all(|c| c.is_ascii_hexdigit())
}

async fn verify_upload(bytes: Vec<u8>, digest: &str) -> I2pResult<Vec<u8>> {
    if !(1..=512 * 1024).contains(&bytes.len()) || !upload_digest(digest) {
        return Err(refused());
    }
    let digest = digest.to_owned();
    tokio::task::spawn_blocking(move || {
        if sha256(&bytes) != digest {
            return Err(refused());
        }
        Ok(bytes)
    })
    .await
    .map_err(|_| refused())?
}

// Compare the one bounded file by primary key. The replacement was
// hashed before taking the writer gate. A repair does not re-accept keys.
async fn same_upload(tx: &mut SqlTx<'_>, file: &[Arg; 1]) -> SqlResult<bool> {
    let [Arg::Bytes(expected)] = file else {
        return Err(refused().into());
    };
    let stored = tx
        .fetch_optional(
            "SELECT su3 FROM i2p_bootstrap_file WHERE source_id = 0 AND format_version = 1",
            &[],
        )
        .await?;
    Ok(match stored {
        Some(row) => row.bytes("su3")? == *expected,
        None => false,
    })
}

// A single edit and an accepted list share the same capacity check and
// repair semantics. Compare the canonical public address too, so accepting
// the original entry again can repair a damaged address with an intact hash.
// A list writes only names it may: ones not held and `Listed` ones. A name
// the operator set that a list also names becomes `Edited`, so removing it
// later keeps it removed.
async fn write_names(
    tx: &mut SqlTx<'_>,
    names: &[Arg],
    targets: &HashMap<String, DestHash>,
    by: Writer,
) -> SqlResult<Vec<(String, Option<DestHash>)>> {
    use crate::persistence::sql_runtime::max_rows_for_tx;
    if names.is_empty() {
        return Ok(Vec::new());
    }
    if matches!(tx, SqlTx::Postgres(_)) {
        tx.execute("LOCK TABLE i2p_name IN SHARE ROW EXCLUSIVE MODE", &[])
            .await?;
    }
    let mut edits = Vec::new();
    for batch in names.chunks(max_rows_for_tx(tx, 3) * 3) {
        let (row, update) = match by {
            Writer::List => (
                "({}, {}, {}, 0)",
                "WHERE i2p_name.origin = 0
                   AND (i2p_name.target <> excluded.target
                        OR i2p_name.destination <> excluded.destination)",
            ),
            Writer::Operator => (
                "({}, {}, {}, 2)",
                ", origin = CASE WHEN i2p_name.origin = 2 THEN 2 ELSE 1 END
                 WHERE i2p_name.origin IN (0, 3)
                    OR i2p_name.target <> excluded.target
                    OR i2p_name.destination <> excluded.destination",
            ),
        };
        let values = std::iter::repeat_n(row, batch.len() / 3)
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "INSERT INTO i2p_name (name, destination, target, origin) VALUES {values}
             ON CONFLICT (name) DO UPDATE SET
               destination = excluded.destination, target = excluded.target {update}"
        );
        if let Writer::List = by {
            let keys: Vec<_> = batch.iter().step_by(3).cloned().collect();
            let list = std::iter::repeat_n("{}", keys.len())
                .collect::<Vec<_>>()
                .join(",");
            tx.execute(
                &format!("UPDATE i2p_name SET origin = 1 WHERE origin = 2 AND name IN ({list})"),
                &keys,
            )
            .await?;
        }
        for row in tx
            .fetch_all(&format!("{sql} RETURNING name"), batch)
            .await?
        {
            let key = row.text("name")?;
            let target = *targets.get(&key).ok_or_else(refused)?;
            edits.push((key, Some(target)));
        }
    }
    if edits.is_empty() {
        return Ok(edits);
    }
    let held = tx
        .fetch_optional(
            "SELECT COUNT(*) AS held FROM i2p_name WHERE origin <> 3",
            &[],
        )
        .await?
        .ok_or_else(refused)?
        .i64("held")?;
    if held > names::MAX_NAMES as i64 {
        return Err(I2pFault::NamesFull.into());
    }
    Ok(edits)
}

// The names the last list gave and `names` does not leave with it.
async fn drop_unlisted(tx: &mut SqlTx<'_>, names: &[Arg]) -> SqlResult<bool> {
    let keys: Vec<_> = names.iter().step_by(3).cloned().collect();
    let kept = if keys.is_empty() {
        String::new()
    } else {
        let list = std::iter::repeat_n("{}", keys.len())
            .collect::<Vec<_>>()
            .join(",");
        format!(" AND name NOT IN ({list})")
    };
    let gone = tx
        .execute(
            &format!("DELETE FROM i2p_name WHERE origin = 0{kept}"),
            &keys,
        )
        .await?;
    Ok(gone > 0)
}

impl Bootstrap {
    // Source order determines priority. Signers form a set and their
    // acceptance timestamps must survive resubmission of the same keys.
    async fn matches_saved(&self, tx: &mut SqlTx<'_>) -> SqlResult<bool> {
        if self.sources.is_empty() && self.signers.is_empty() {
            return Ok(tx
                .fetch_optional(
                    "SELECT 1 WHERE EXISTS (SELECT 1 FROM i2p_bootstrap_source)
                        OR EXISTS (SELECT 1 FROM i2p_bootstrap_signer)",
                    &[],
                )
                .await?
                .is_none());
        }
        let cap = [Arg::I64((MAX_ENTRIES + 1) as i64)];
        let sources = tx
            .fetch_all(
                "SELECT source_id, kind, location, operator FROM i2p_bootstrap_source
                ORDER BY position LIMIT {}",
                &cap,
            )
            .await?;
        if sources.len() != self.sources.len() {
            return Ok(false);
        }
        for (row, source) in sources.iter().zip(&self.sources) {
            if row.i64("source_id")? != i64::from(source.id.0)
                || row.text("kind")? != source.kind.code()
                || row.text("location")? != source.location
                || row.opt_text("operator")? != source.operator
            {
                return Ok(false);
            }
        }
        let signers = tx
            .fetch_all(
                "SELECT signer_id, certificate FROM i2p_bootstrap_signer LIMIT {}",
                &cap,
            )
            .await?;
        if signers.len() != self.signers.len() {
            return Ok(false);
        }
        let keys: HashMap<_, _> = self
            .signers
            .iter()
            .map(|key| (key.name.as_str(), key.modulus.as_slice()))
            .collect();
        for row in signers {
            if keys.get(row.text("signer_id")?.as_str()).copied()
                != Some(row.bytes("certificate")?.as_slice())
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub fn validate(&self) -> I2pResult<()> {
        if self.sources.len() > MAX_ENTRIES || self.signers.len() > MAX_ENTRIES {
            return Err(refused());
        }
        let mut ids = HashSet::new();
        let mut locations = HashSet::new();
        let mut keys = HashSet::new();
        for source in &self.sources {
            source.validate()?;
            if !ids.insert(source.id) || !locations.insert(&source.location) {
                return Err(refused());
            }
        }
        for signer in &self.signers {
            signer.trusted()?;
            seconds(signer.added_at).map_err(|_| refused())?;
            if !keys.insert(&signer.name) {
                return Err(refused());
            }
        }
        Ok(())
    }
}

impl SqlRouterStore {
    /// The operator's own list, empty when there is none. The sources and
    /// their trust anchors belong to one snapshot.
    pub async fn own_list(&self) -> I2pResult<Bootstrap> {
        let (sources, signers) = self
            .sql
            .read_transaction(ReadLabel::I2pReadBootstrap, move |tx| {
                Box::pin(async move {
                    if matches!(tx, SqlTx::Postgres(_)) {
                        tx.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", &[])
                            .await?;
                    }
                    let cap = [Arg::I64((MAX_ENTRIES + 1) as i64)];
                    let sources = tx
                        .fetch_all(
                            "SELECT source_id, kind, location, operator
                               FROM i2p_bootstrap_source ORDER BY position LIMIT {}",
                            &cap,
                        )
                        .await?;
                    let signers = tx
                        .fetch_all(
                            "SELECT signer_id, certificate, added_at
                               FROM i2p_bootstrap_signer ORDER BY signer_id LIMIT {}",
                            &cap,
                        )
                        .await?;
                    Ok((sources, signers))
                })
            })
            .await
            .map_err(storage)?;
        let sources = sources
            .into_iter()
            .map(|row| {
                Ok(Source {
                    id: SourceId(
                        row.i64("source_id")
                            .map_err(storage)?
                            .try_into()
                            .map_err(|_| refused())?,
                    ),
                    kind: SourceKind::from_code(&row.text("kind").map_err(storage)?)?,
                    location: row.text("location").map_err(storage)?,
                    operator: row.opt_text("operator").map_err(storage)?,
                })
            })
            .collect::<I2pResult<_>>()?;
        let signers = signers
            .into_iter()
            .map(|row| {
                Ok(Signer {
                    name: row.text("signer_id").map_err(storage)?,
                    modulus: row
                        .bytes("certificate")
                        .map_err(storage)?
                        .try_into()
                        .map_err(|_| refused())?,
                    added_at: UnixSeconds(
                        row.i64("added_at")
                            .map_err(storage)?
                            .try_into()
                            .map_err(|_| refused())?,
                    ),
                })
            })
            .collect::<I2pResult<_>>()?;
        let result = Bootstrap { sources, signers };
        result.validate()?;
        Ok(result)
    }

    /// A stale route cannot read a file accepted for a later generation.
    pub async fn uploaded_su3(&self, digest: &str) -> I2pResult<Vec<u8>> {
        if !upload_digest(digest) {
            return Err(refused());
        }
        let bytes = self
            .sql
            .fetch_optional(
                "SELECT f.su3 FROM i2p_bootstrap_file f JOIN i2p_bootstrap_source s
             ON f.source_id = s.source_id WHERE f.source_id = 0 AND f.format_version = 1
             AND s.kind = {} AND s.location = {}",
                vec![
                    Arg::Text(SourceKind::Upload.code().to_owned()),
                    Arg::Text(digest.to_owned()),
                ],
            )
            .await
            .map_err(storage)?
            .ok_or_else(refused)?
            .bytes("su3")
            .map_err(storage)?;
        verify_upload(bytes, digest).await
    }

    /// Replace the operator's own list in one transaction; an empty one
    /// removes it. Names the last list gave leave unless the new one has
    /// them, and names the operator set or removed stay as they left them.
    /// An uploaded source comes with its file's bytes.
    pub async fn replace_own_list(
        &self,
        accepted: &Bootstrap,
        entries: Vec<CheckedName>,
        upload: Option<Vec<u8>>,
    ) -> I2pResult<ListChange> {
        accepted.validate()?;
        let file = match upload {
            Some(bytes) => {
                let [source] = accepted.sources.as_slice() else {
                    return Err(refused());
                };
                if source.kind != SourceKind::Upload || accepted.signers.is_empty() {
                    return Err(refused());
                }
                Some([Arg::Bytes(verify_upload(bytes, &source.location).await?)])
            }
            None if accepted
                .sources
                .iter()
                .any(|s| s.kind == SourceKind::Upload) =>
            {
                return Err(refused());
            }
            None => None,
        };
        if entries.len() > names::MAX_NAMES {
            return Err(refused());
        }
        let (names, targets) = if entries.is_empty() {
            (Vec::new(), HashMap::new())
        } else {
            tokio::task::spawn_blocking(move || {
                let mut keys = HashMap::with_capacity(entries.len());
                let mut args = Vec::with_capacity(entries.len() * 3);
                for CheckedName { entry, hash } in entries {
                    if keys.insert(entry.name.clone(), hash).is_some() {
                        return Err(refused());
                    }
                    args.push(Arg::Text(entry.name));
                    args.extend(name_storage::encode(&entry.address, hash));
                }
                Ok((args, keys))
            })
            .await
            .map_err(|_| I2pFault::Interrupted)??
        };
        // At most 160 and 96 binds. Validate and encode before taking the writer gate.
        let mut sources = Vec::new();
        for (position, source) in accepted.sources.iter().enumerate() {
            sources.extend([
                Arg::I64(source.id.0.into()),
                Arg::I64(position as i64),
                Arg::Text(source.kind.code().to_owned()),
                Arg::Text(source.location.clone()),
                Arg::OptText(source.operator.clone()),
            ]);
        }
        let mut signers = Vec::new();
        for signer in &accepted.signers {
            signers.extend([
                Arg::Text(signer.name.clone()),
                Arg::Bytes(signer.modulus.to_vec()),
                Arg::I64(seconds(signer.added_at).map_err(|_| refused())?),
            ]);
        }
        let data = Arc::new((sources, signers, names, targets, file, accepted.clone()));
        self.sql.transaction(WriteLabel::I2pReplaceBootstrap, move |tx| {
            let data = data.clone();
            Box::pin(async move {
                // Serialize concurrent replacements even for a previously empty list.
                if matches!(tx, SqlTx::Postgres(_)) {
                    tx.execute(
                        "LOCK TABLE i2p_bootstrap_source, i2p_bootstrap_signer
                            IN SHARE ROW EXCLUSIVE MODE",
                        &[],
                    )
                    .await?;
                }
                let (sources, signers, names, targets, file, accepted) = data.as_ref();
                let replaced = !accepted.matches_saved(tx).await?;
                let restart = replaced || match file {
                    Some(args) => !same_upload(tx, args).await?,
                    None => false,
                };
                if restart {
                    tx.execute("DELETE FROM i2p_bootstrap_file", &[]).await?;
                }
                if replaced {
                    tx.execute("DELETE FROM i2p_bootstrap_source", &[]).await?;
                    tx.execute("DELETE FROM i2p_bootstrap_signer", &[]).await?;
                }
                if replaced && !sources.is_empty() {
                    let values = std::iter::repeat_n("({}, {}, {}, {}, {})", sources.len() / 5)
                        .collect::<Vec<_>>()
                        .join(",");
                    let sql = format!(
                        "INSERT INTO i2p_bootstrap_source
                            (source_id, position, kind, location, operator) VALUES {values}"
                    );
                    tx.execute(&sql, sources).await?;
                }
                if restart && let Some(args) = file {
                    tx.execute(
                        "INSERT INTO i2p_bootstrap_file (source_id, format_version, su3) VALUES (0, 1, {})",
                        args,
                    ).await?;
                }
                if replaced && !signers.is_empty() {
                    let values = std::iter::repeat_n("({}, {}, {})", signers.len() / 3)
                        .collect::<Vec<_>>()
                        .join(",");
                    let sql = format!(
                        "INSERT INTO i2p_bootstrap_signer
                            (signer_id, certificate, added_at) VALUES {values}"
                    );
                    tx.execute(&sql, signers).await?;
                }
                let dropped = drop_unlisted(tx, names).await?;
                let edits = write_names(tx, names, targets, Writer::List).await?;
                Ok(if restart {
                    ListChange::Bootstrap
                } else if dropped || !edits.is_empty() {
                    ListChange::ListedNames
                } else {
                    ListChange::Unchanged
                })
            })
        })
        .await
        .map_err(fault_of)
    }

    fn name_cursor(after: Option<&str>) -> I2pResult<String> {
        after
            .map(names::normalize)
            .transpose()
            .map_err(|_| refused())
            .map(Option::unwrap_or_default)
    }

    /// Whether the operator's own list gives a name. Such a list may hold
    /// nothing else.
    pub async fn lists_names(&self) -> I2pResult<bool> {
        self.sql
            .fetch_optional(
                "SELECT 1 WHERE EXISTS (SELECT 1 FROM i2p_name WHERE origin = 0)",
                vec![],
            )
            .await
            .map_err(storage)
            .map(|row| row.is_some())
    }

    /// Avoid decoding destinations for name-only pages.
    pub async fn name_keys(&self, after: Option<&str>, limit: usize) -> I2pResult<Page<String>> {
        let limit = page_size(limit)?;
        let rows = self
            .sql
            .fetch_all(
                "SELECT name FROM i2p_name WHERE name > {} AND origin <> 3 ORDER BY name LIMIT {}",
                vec![
                    Arg::Text(Self::name_cursor(after)?),
                    Arg::I64((limit + 1) as i64),
                ],
            )
            .await
            .map_err(storage)?;
        let more = rows.len() > limit;
        let rows = rows
            .into_iter()
            .take(limit)
            .map(|r| r.text("name").map_err(storage))
            .collect::<I2pResult<_>>()?;
        Ok(Page { rows, more })
    }

    pub async fn names(&self, after: Option<&str>, limit: usize) -> I2pResult<Page<Name>> {
        self.name_page(
            after,
            limit,
            "SELECT name, target, destination FROM i2p_name WHERE name > {} AND origin <> 3 ORDER BY name LIMIT {}",
            |row| {
                name_storage::decode(
                    name_storage::read_target(row)?,
                    &row.text("destination").map_err(storage)?,
                )
            },
        )
        .await
    }

    /// Every stored name with whose it is, the removed ones too: one of
    /// those keeps a signed list's name out of the running table.
    pub async fn name_targets(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> I2pResult<Page<(NameTarget, NameOrigin)>> {
        self.name_page(
            after,
            limit,
            "SELECT name, target, origin FROM i2p_name WHERE name > {} ORDER BY name LIMIT {}",
            |row| {
                let origin = NameOrigin::from_code(row.i64("origin").map_err(storage)?)?;
                Ok((name_storage::read_target(row)?, origin))
            },
        )
        .await
    }

    /// Which of `keys` have a row of their own, a removed one included. One
    /// read by primary key of at most `MAX_NAMES`.
    pub async fn stored_names(&self, keys: Vec<String>) -> I2pResult<HashSet<String>> {
        if keys.len() > names::MAX_NAMES {
            return Err(refused());
        }
        if keys.is_empty() {
            return Ok(HashSet::new());
        }
        let list = std::iter::repeat_n("{}", keys.len())
            .collect::<Vec<_>>()
            .join(",");
        let keys: Vec<_> = keys.into_iter().map(Arg::Text).collect();
        self.sql
            .fetch_all(
                format!("SELECT name FROM i2p_name WHERE name IN ({list})"),
                keys,
            )
            .await
            .map_err(storage)?
            .iter()
            .map(|row| row.text("name").map_err(storage))
            .collect()
    }

    async fn name_page<T: Send + 'static>(
        &self,
        after: Option<&str>,
        limit: usize,
        sql: &'static str,
        project: fn(&SqlRow) -> I2pResult<T>,
    ) -> I2pResult<Page<T>> {
        let limit = page_size(limit)?;
        let cursor = Self::name_cursor(after)?;
        let rows = self
            .sql
            .fetch_all(sql, vec![Arg::Text(cursor), Arg::I64((limit + 1) as i64)])
            .await
            .map_err(storage)?;
        let more = rows.len() > limit;
        if rows.is_empty() {
            return Ok(Page {
                rows: Vec::new(),
                more,
            });
        }
        tokio::task::spawn_blocking(move || {
            let rows = rows
                .into_iter()
                .take(limit)
                .map(|row| project(&row))
                .collect::<I2pResult<_>>()?;
            Ok(Page { rows, more })
        })
        .await
        .map_err(|_| I2pFault::Interrupted)?
    }

    pub async fn set_name(&self, entry: CheckedName) -> I2pResult<ListChange> {
        let CheckedName {
            entry: Name { name, address },
            hash: target,
        } = entry;
        let [destination, hash] = name_storage::encode(&address, target);
        let args = Arc::new((
            [Arg::Text(name.clone()), destination, hash],
            HashMap::from([(name, target)]),
        ));
        self.sql
            .transaction(WriteLabel::I2pSetName, move |tx| {
                let args = args.clone();
                Box::pin(async move {
                    let edits = write_names(tx, &args.0, &args.1, Writer::Operator).await?;
                    Ok(if edits.is_empty() {
                        ListChange::Unchanged
                    } else {
                        ListChange::Names(edits)
                    })
                })
            })
            .await
            .map_err(fault_of)
    }

    /// A name a list named stays as `Removed`, so no later list brings it
    /// back; one only the operator set is deleted. `signed` is the signed
    /// list's entry for the name, which has no row until it is removed. At
    /// most `MAX_NAMES` removed names are kept.
    pub async fn remove_name(
        &self,
        name: &str,
        signed: Option<&CheckedName>,
    ) -> I2pResult<ListChange> {
        let key = Arc::new(names::normalize(name).map_err(|_| refused())?);
        let signed = match signed {
            Some(entry) if entry.name() == key.as_str() => {
                let [destination, hash] = name_storage::encode(entry.address(), entry.hash);
                Some([Arg::Text(key.as_ref().clone()), destination, hash])
            }
            Some(_) => return Err(refused()),
            None => None,
        };
        let removed = self
            .sql
            .transaction(WriteLabel::I2pRemoveName, move |tx| {
                let key = Arc::clone(&key);
                let signed = signed.clone();
                Box::pin(async move {
                    let args = [Arg::Text(key.as_ref().clone())];
                    let kept = match &signed {
                    Some(entry) => {
                        tx.fetch_all(
                            "INSERT INTO i2p_name (name, destination, target, origin)
                             VALUES ({}, {}, {}, 3)
                             ON CONFLICT (name) DO UPDATE SET origin = 3
                              WHERE i2p_name.origin <> 3
                             RETURNING name",
                            entry,
                        )
                        .await?
                    }
                    None => {
                        tx.fetch_all(
                            "UPDATE i2p_name SET origin = 3 WHERE name = {} AND origin IN (0, 1)
                             RETURNING name",
                            &args,
                        )
                        .await?
                    }
                };
                    if !kept.is_empty() {
                        let held = tx
                            .fetch_optional(
                                "SELECT COUNT(*) AS held FROM i2p_name WHERE origin = 3",
                                &[],
                            )
                            .await?
                            .ok_or_else(refused)?
                            .i64("held")?;
                        if held > names::MAX_NAMES as i64 {
                            return Err(I2pFault::RemovedFull.into());
                        }
                        return Ok(Some(key.as_ref().clone()));
                    }
                    let deleted = tx
                        .execute("DELETE FROM i2p_name WHERE name = {} AND origin = 2", &args)
                        .await?;
                    Ok((deleted > 0).then(|| key.as_ref().clone()))
                })
            })
            .await
            .map_err(fault_of)?;
        Ok(match removed {
            Some(key) => ListChange::Names(vec![(key, None)]),
            None => ListChange::Unchanged,
        })
    }
}
