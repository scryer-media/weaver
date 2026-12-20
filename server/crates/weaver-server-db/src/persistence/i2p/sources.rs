// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};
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
    File,
    /// A file stored by content digest, never supplied as a server path.
    Upload,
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
    pub fn trusted(&self) -> io::Result<bootstrap::Signer> {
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
    pub fn address(&self) -> &[u8] {
        &self.entry.address
    }
    pub fn into_entry(self) -> Name {
        self.entry
    }
}

impl Name {
    /// The one check for a name entry, wherever it comes from: a list
    /// being previewed or accepted, or the operator's own edit.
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

/// Whose a stored name is. Accepting a list changes only `Listed` entries
/// and adds names it does not hold; the operator's entries stay theirs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameOrigin {
    /// From a list and never edited: it follows the list.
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

    pub fn from_code(code: i64) -> io::Result<Self> {
        Ok(match code {
            0 => Self::Listed,
            1 => Self::Edited,
            2 => Self::Operator,
            3 => Self::Removed,
            _ => return Err(refused()),
        })
    }
}

/// What accepting a list would do to one of its names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListNameChange {
    Added,
    Updated,
    Unchanged,
    /// The operator set or edited this name; the list's entry is not used.
    KeptEdited,
    /// The operator removed this name; the list does not bring it back.
    KeptRemoved,
}

/// Who writes a batch of names.
#[derive(Clone, Copy)]
enum Writer {
    Operator,
    List,
}

/// A committed mutation. A bootstrap change reloads names on restart.
pub enum ListChange {
    Unchanged,
    Bootstrap,
    Names(Vec<(String, Option<DestHash>)>),
}

impl Source {
    fn stored_kind(&self) -> &'static str {
        match self.kind {
            SourceKind::Https => "https",
            SourceKind::File | SourceKind::Upload => "file",
        }
    }

    pub fn validate(&self) -> io::Result<()> {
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
            SourceKind::File => {
                if !Path::new(raw).is_absolute()
                    || raw
                        .strip_prefix(['/', '\\'])
                        .is_some_and(|rest| rest.starts_with(['/', '\\']))
                {
                    return Err(refused());
                }
            }
        }
        Ok(())
    }
}

pub(super) fn sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;
    let mut digest = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        write!(&mut digest, "{byte:02x}").expect("write to string");
    }
    digest
}

fn upload_digest(raw: &str) -> bool {
    raw.len() == 64 && raw.bytes().all(|c| c.is_ascii_hexdigit())
}

async fn verify_upload(bytes: Vec<u8>, digest: &str) -> io::Result<Vec<u8>> {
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
    restart: bool,
    by: Writer,
) -> SqlResult<ListChange> {
    use crate::persistence::sql_runtime::max_rows_for_tx;
    if names.is_empty() {
        return Ok(if restart {
            ListChange::Bootstrap
        } else {
            ListChange::Unchanged
        });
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
        if restart {
            tx.execute(&sql, batch).await?;
        } else {
            for row in tx
                .fetch_all(&format!("{sql} RETURNING name"), batch)
                .await?
            {
                let key = row.text("name")?;
                let target = *targets.get(&key).ok_or_else(refused)?;
                edits.push((key, Some(target)));
            }
        }
    }
    if !restart && edits.is_empty() {
        return Ok(ListChange::Unchanged);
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
        return Err(refused().into());
    }
    Ok(if restart {
        ListChange::Bootstrap
    } else {
        ListChange::Names(edits)
    })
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
                || row.text("kind")? != source.stored_kind()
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

    pub fn validate(&self) -> io::Result<()> {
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

#[derive(Clone, Copy, Default)]
pub struct SignerFields {
    pub name: bool,
    pub modulus: bool,
    pub added_at: bool,
}

pub struct SignerView {
    pub name: Option<String>,
    pub modulus: Option<[u8; 512]>,
    pub added_at: Option<UnixSeconds>,
}

impl SqlRouterStore {
    async fn bootstrap_rows(
        &self,
        locations: Option<&'static str>,
        keys: Option<SignerFields>,
    ) -> io::Result<(Vec<SqlRow>, Vec<SqlRow>)> {
        if locations.is_none() && keys.is_none() {
            return Ok((Vec::new(), Vec::new()));
        }
        let (sources, signers) =
            Sql::run_read_transaction(&self.db, "i2p_read_bootstrap", move |tx| {
                Box::pin(async move {
                    if matches!(tx, SqlTx::Postgres(_)) {
                        tx.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", &[])
                            .await?;
                    }
                    let cap = [Arg::I64((MAX_ENTRIES + 1) as i64)];
                    let sources = if let Some(sql) = locations {
                        tx.fetch_all(sql, &cap).await?
                    } else {
                        Vec::new()
                    };
                    let signers = if let Some(fields) = keys {
                        let name = if fields.name { "signer_id" } else { "NULL" };
                        let key = if fields.modulus {
                            "certificate"
                        } else {
                            "NULL"
                        };
                        let date = if fields.added_at { "added_at" } else { "NULL" };
                        let sql = format!(
                            "SELECT {name}, {key}, {date} FROM i2p_bootstrap_signer
                             ORDER BY signer_id LIMIT {{}}"
                        );
                        tx.fetch_all(&sql, &cap).await?
                    } else {
                        Vec::new()
                    };
                    Ok((sources, signers))
                })
            })
            .await
            .map_err(storage)?;
        if sources.len() > MAX_ENTRIES || signers.len() > MAX_ENTRIES {
            return Err(refused());
        }
        Ok((sources, signers))
    }

    /// Admin projections exclude local paths and omit unrequested keys.
    pub async fn bootstrap_fields(
        &self,
        locations: bool,
        upload: bool,
        keys: Option<SignerFields>,
    ) -> io::Result<(Vec<String>, Option<String>, Vec<SignerView>)> {
        let sql = match (locations, upload) {
            (false, false) => None,
            (true, false) => Some("SELECT location FROM i2p_bootstrap_source WHERE kind = 'https'
                 ORDER BY position LIMIT {}"),
            (false, true) => Some("SELECT s.location FROM i2p_bootstrap_source s
                 JOIN i2p_bootstrap_file f ON f.source_id = s.source_id WHERE s.source_id = 0 LIMIT {}"),
            (true, true) => Some("SELECT location FROM i2p_bootstrap_source
                 WHERE kind = 'https' OR source_id IN (SELECT source_id FROM i2p_bootstrap_file)
                 ORDER BY position LIMIT {}"),
        };
        let (sources, signers) = self.bootstrap_rows(sql, keys).await?;
        let mut urls = Vec::new();
        let mut digest = None;
        for row in sources {
            let location = row.text("location").map_err(storage)?;
            if upload && upload_digest(&location) {
                digest = Some(location);
            } else if locations
                && location
                    .get(..8)
                    .is_some_and(|p| p.eq_ignore_ascii_case("https://"))
            {
                urls.push(location);
            } else {
                return Err(refused());
            }
        }
        let fields = keys.unwrap_or_default();
        let signers = signers
            .into_iter()
            .map(|row| {
                let name = fields
                    .name
                    .then(|| row.text("signer_id"))
                    .transpose()
                    .map_err(storage)?;
                let modulus = if fields.modulus {
                    Some(
                        row.bytes("certificate")
                            .map_err(storage)?
                            .try_into()
                            .map_err(|_| refused())?,
                    )
                } else {
                    None
                };
                let added_at = if fields.added_at {
                    let seconds = row.i64("added_at").map_err(storage)?;
                    Some(UnixSeconds(seconds.try_into().map_err(|_| refused())?))
                } else {
                    None
                };
                Ok(SignerView {
                    name,
                    modulus,
                    added_at,
                })
            })
            .collect::<io::Result<_>>()?;
        Ok((urls, digest, signers))
    }

    /// Each saved source that declares an operator, as its location and
    /// that label, in list order.
    pub async fn source_operators(&self) -> io::Result<Vec<(String, String)>> {
        let (sources, _) = self
            .bootstrap_rows(
                Some(
                    "SELECT location, operator FROM i2p_bootstrap_source
                  WHERE operator IS NOT NULL ORDER BY position LIMIT {}",
                ),
                None,
            )
            .await?;
        sources
            .into_iter()
            .map(|row| {
                Ok((
                    row.text("location").map_err(storage)?,
                    row.text("operator").map_err(storage)?,
                ))
            })
            .collect()
    }

    /// The source list and its trust anchors belong to one snapshot.
    pub async fn bootstrap(&self) -> io::Result<Bootstrap> {
        let (sources, signers) = self
            .bootstrap_rows(
                Some(
                    "SELECT source_id, kind, location, operator FROM i2p_bootstrap_source
                  ORDER BY position LIMIT {}",
                ),
                Some(SignerFields {
                    name: true,
                    modulus: true,
                    added_at: true,
                }),
            )
            .await?;
        let sources = sources
            .into_iter()
            .map(|row| {
                let location = row.text("location").map_err(storage)?;
                Ok(Source {
                    id: SourceId(
                        row.i64("source_id")
                            .map_err(storage)?
                            .try_into()
                            .map_err(|_| refused())?,
                    ),
                    kind: match row.text("kind").map_err(storage)?.as_str() {
                        "https" => SourceKind::Https,
                        "file" if upload_digest(&location) => SourceKind::Upload,
                        "file" => SourceKind::File,
                        _ => return Err(refused()),
                    },
                    location,
                    operator: row.opt_text("operator").map_err(storage)?,
                })
            })
            .collect::<io::Result<_>>()?;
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
            .collect::<io::Result<_>>()?;
        let result = Bootstrap { sources, signers };
        result.validate()?;
        Ok(result)
    }

    /// A stale route cannot read a file accepted for a later generation.
    pub async fn uploaded_su3(&self, digest: &str) -> io::Result<Vec<u8>> {
        if !upload_digest(digest) {
            return Err(refused());
        }
        let bytes = Sql::fetch_optional(
            self.db.read_exec(),
            "SELECT f.su3 FROM i2p_bootstrap_file f JOIN i2p_bootstrap_source s
             ON f.source_id = s.source_id WHERE f.source_id = 0 AND f.format_version = 1
             AND s.kind = 'file' AND s.location = {}",
            &[Arg::Text(digest.to_owned())],
        )
        .await
        .map_err(storage)?
        .ok_or_else(refused)?
        .bytes("su3")
        .map_err(storage)?;
        verify_upload(bytes, digest).await
    }

    pub async fn replace_bootstrap(&self, accepted: &Bootstrap) -> io::Result<()> {
        self.accept_list(accepted, Vec::new()).await
    }

    /// Accept the new source list and listed name changes in one transaction.
    /// Existing names outside the list remain as the operator configured them.
    pub async fn accept_list(&self, accepted: &Bootstrap, entries: Vec<Name>) -> io::Result<()> {
        self.accept_with_upload(accepted, entries, None)
            .await
            .map(drop)
    }

    pub async fn accept_with_upload(
        &self,
        accepted: &Bootstrap,
        entries: Vec<Name>,
        upload: Option<Vec<u8>>,
    ) -> io::Result<ListChange> {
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
                for entry in entries {
                    let CheckedName { entry, hash } = entry.check().map_err(|_| refused())?;
                    if keys.insert(entry.name.clone(), hash).is_some() {
                        return Err(refused());
                    }
                    args.push(Arg::Text(entry.name));
                    args.extend(name_storage::encode(&entry.address, hash));
                }
                Ok((args, keys))
            })
            .await
            .map_err(|_| io::Error::other("I2P list validation failed"))??
        };
        // At most 160 and 96 binds. Validate and encode before taking the writer gate.
        let mut sources = Vec::new();
        for (position, source) in accepted.sources.iter().enumerate() {
            sources.extend([
                Arg::I64(source.id.0.into()),
                Arg::I64(position as i64),
                Arg::Text(source.stored_kind().to_owned()),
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
        Sql::run_in_transaction(&self.db, "i2p_replace_bootstrap", move |tx| {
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
                write_names(tx, names, targets, restart, Writer::List).await
            })
        })
        .await
        .map_err(|e| match e {
            StateError::Io(error) if error.kind() == io::ErrorKind::InvalidData => refused(),
            other => storage(other),
        })
    }

    pub async fn has_https_sources(&self) -> io::Result<bool> {
        Ok(Sql::fetch_optional(
            self.db.read_exec(),
            "SELECT 1 FROM i2p_bootstrap_source WHERE kind = 'https' LIMIT 1",
            &[],
        )
        .await
        .map_err(storage)?
        .is_some())
    }

    fn name_cursor(after: Option<&str>) -> io::Result<String> {
        after
            .map(names::normalize)
            .transpose()
            .map_err(|_| refused())
            .map(Option::unwrap_or_default)
    }

    /// Avoid decoding destinations for name-only pages.
    pub async fn name_keys(&self, after: Option<&str>, limit: usize) -> io::Result<Page<String>> {
        let limit = page_size(limit)?;
        let rows = Sql::fetch_all(
            self.db.read_exec(),
            "SELECT name FROM i2p_name WHERE name > {} AND origin <> 3 ORDER BY name LIMIT {}",
            &[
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
            .collect::<io::Result<_>>()?;
        Ok(Page { rows, more })
    }

    pub async fn more_names(&self, after: Option<&str>, limit: usize) -> io::Result<bool> {
        let limit = page_size(limit)?;
        Ok(Sql::fetch_optional(
            self.db.read_exec(),
            "SELECT 1 FROM i2p_name WHERE name > {} AND origin <> 3 ORDER BY name LIMIT 1 OFFSET {}",
            &[Arg::Text(Self::name_cursor(after)?), Arg::I64(limit as i64)],
        )
        .await
        .map_err(storage)?
        .is_some())
    }

    pub async fn names(&self, after: Option<&str>, limit: usize) -> io::Result<Page<Name>> {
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

    pub async fn name_targets(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> io::Result<Page<NameTarget>> {
        self.name_page(
            after,
            limit,
            "SELECT name, target FROM i2p_name WHERE name > {} AND origin <> 3 ORDER BY name LIMIT {}",
            name_storage::read_target,
        )
        .await
    }

    async fn name_page<T: Send + 'static>(
        &self,
        after: Option<&str>,
        limit: usize,
        sql: &'static str,
        project: fn(&SqlRow) -> io::Result<T>,
    ) -> io::Result<Page<T>> {
        let limit = page_size(limit)?;
        let cursor = Self::name_cursor(after)?;
        let rows = Sql::fetch_all(
            self.db.read_exec(),
            sql,
            &[Arg::Text(cursor), Arg::I64((limit + 1) as i64)],
        )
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
                .collect::<io::Result<_>>()?;
            Ok(Page { rows, more })
        })
        .await
        .map_err(|_| io::Error::other("I2P name validation failed"))?
    }

    pub async fn set_name(&self, entry: &Name) -> io::Result<ListChange> {
        let CheckedName {
            entry: Name { name, address },
            hash: target,
        } = entry.clone().check().map_err(|_| refused())?;
        let [destination, hash] = name_storage::encode(&address, target);
        let args = Arc::new((
            [Arg::Text(name.clone()), destination, hash],
            HashMap::from([(name, target)]),
        ));
        Sql::run_in_transaction(&self.db, "i2p_set_name", move |tx| {
            let args = args.clone();
            Box::pin(
                async move { write_names(tx, &args.0, &args.1, false, Writer::Operator).await },
            )
        })
        .await
        .map_err(|e| match e {
            StateError::Io(error) if error.kind() == io::ErrorKind::InvalidData => {
                io::Error::new(io::ErrorKind::InvalidData, "I2P name table full")
            }
            other => storage(other),
        })
    }

    /// A name a list named stays as `Removed`, so no later list brings it
    /// back; one only the operator set is deleted. At most `MAX_NAMES`
    /// removed names are kept.
    pub async fn remove_name(&self, name: &str) -> io::Result<ListChange> {
        let key = Arc::new(names::normalize(name).map_err(|_| refused())?);
        let removed = Sql::run_in_transaction(&self.db, "i2p_remove_name", move |tx| {
            let key = Arc::clone(&key);
            Box::pin(async move {
                let args = [Arg::Text(key.as_ref().clone())];
                let kept = tx
                    .fetch_all(
                        "UPDATE i2p_name SET origin = 3 WHERE name = {} AND origin IN (0, 1)
                         RETURNING name",
                        &args,
                    )
                    .await?;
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
                        return Err(refused().into());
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
        .map_err(|e| match e {
            StateError::Io(error) if error.kind() == io::ErrorKind::InvalidData => {
                io::Error::new(io::ErrorKind::InvalidData, "I2P removed names full")
            }
            other => storage(other),
        })?;
        Ok(match removed {
            Some(key) => ListChange::Names(vec![(key, None)]),
            None => ListChange::Unchanged,
        })
    }

    /// What accepting `entries` would do to each, in order. One read of at
    /// most `MAX_NAMES` keys, by primary key. The entries were checked by
    /// `Name::check`, so every error here is storage.
    pub async fn list_changes(&self, entries: &[CheckedName]) -> io::Result<Vec<ListNameChange>> {
        if entries.len() > names::MAX_NAMES {
            return Err(refused());
        }
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let entries = entries.to_vec();
        let (keys, wanted): (Vec<_>, Vec<_>) = tokio::task::spawn_blocking(move || {
            entries
                .into_iter()
                .map(|CheckedName { entry, .. }| {
                    let destination = name_storage::destination_text(&entry.address);
                    (Arg::Text(entry.name.clone()), (entry.name, destination))
                })
                .unzip()
        })
        .await
        .map_err(|_| io::Error::other("I2P list encoding failed"))?;
        let list = std::iter::repeat_n("{}", keys.len())
            .collect::<Vec<_>>()
            .join(",");
        let rows = Sql::fetch_all(
            self.db.read_exec(),
            &format!("SELECT name, destination, origin FROM i2p_name WHERE name IN ({list})"),
            &keys,
        )
        .await
        .map_err(storage)?;
        let mut held = HashMap::with_capacity(rows.len());
        for row in rows {
            let origin = NameOrigin::from_code(row.i64("origin").map_err(storage)?)?;
            held.insert(
                row.text("name").map_err(storage)?,
                (origin, row.text("destination").map_err(storage)?),
            );
        }
        Ok(wanted
            .into_iter()
            .map(|(name, destination)| match held.get(&name) {
                None => ListNameChange::Added,
                Some((NameOrigin::Listed, saved)) if *saved == destination => {
                    ListNameChange::Unchanged
                }
                Some((NameOrigin::Listed, _)) => ListNameChange::Updated,
                Some((NameOrigin::Edited | NameOrigin::Operator, _)) => ListNameChange::KeptEdited,
                Some((NameOrigin::Removed, _)) => ListNameChange::KeptRemoved,
            })
            .collect())
    }
}
