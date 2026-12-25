// A torrent's secrets at rest: its tracker URLs, which carry a private
// tracker's passkey, and its metainfo, which carries them again. Each is
// sealed with the instance key (AES-256-GCM) and opened only where it is
// used: a tracker URL as text (`enc:v1:`), a metainfo as bytes (`enc:b1:`,
// no base64, so it is stored at its own size plus a nonce and a tag). A
// value written before sealing reads as it was until the one pass that
// seals it.

use crate::StateError;
use crate::persistence::encryption::{
    ENCRYPTED_BYTES_PREFIX, EncryptionKey, decrypt_value, is_encrypted, seal_value,
};
use crate::rss::RssPersistenceInternalQueries;
use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::queries::SettingsQueries;
use weaver_server_db::persistence::TorrentColumn;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::error::TorrentRowStoreFault;

pub use weaver_server_torrent_store::torrents::sealed::{
    Unopened, is_sealed, open_metainfo, seal_metainfo, seal_url, url_key,
};

pub use weaver_server_torrent_store::torrents::sealed::SEAL_PAGE;

// The setting that says the one sealing pass has run: `begun` from before
// its first write, `done` once nothing is left. With it set, a start reads
// none of the sealed tables to look for work.
pub(crate) const SEALED_MARK: &str = "secrets_sealed_at_rest";
const SEAL_BEGUN: &str = "begun";
const SEAL_DONE: &str = "done";

// The keys an RSS item's link and id are kept under in a job's metadata. A
// torrent keeps neither; a usenet job keeps both sealed.
pub const RSS_LINK_KEYS: [&str; 2] = crate::history::attributes::RSS_LINK_ATTRIBUTE_KEYS;

// A usenet RSS job's metadata as it is stored: the item's link and id
// sealed with the instance key. A write always seals, whatever a value
// starts with. Under a key held in memory only they stay plain, as a seen
// item's link does: a key gone at the next start would lose them.
pub fn seal_rss_link_metadata(
    key: Option<&EncryptionKey>,
    metadata: &mut [(String, String)],
) -> Result<(), StateError> {
    let Some(key) = key.filter(|key| !key.is_ephemeral()) else {
        return Ok(());
    };
    for (name, value) in metadata.iter_mut() {
        if RSS_LINK_KEYS.contains(&name.as_str()) {
            *value = seal_value(key, value).map_err(StateError::from)?;
        }
    }
    Ok(())
}

// A job's stored RSS link or id, opened: a plain one as it is, a sealed one
// decrypted, and one that does not decrypt, under a lost key, none.
fn open_rss_link(key: Option<&EncryptionKey>, stored: &str) -> Option<String> {
    if !is_encrypted(stored) {
        return Some(stored.to_string());
    }
    decrypt_value(key?, stored).ok()
}

// The jobs whose attribute rows the sealing pass walks: the table of the
// rows, the table of the jobs that own them, and what selects the owners it
// takes, with what that binds.
struct RssLinkOwners<'a> {
    attributes: &'static str,
    owners: &'static str,
    filter: &'static str,
    filter_arg: Option<&'a str>,
}

impl<'a> RssLinkOwners<'a> {
    const TORRENTS: Self = Self {
        attributes: "job_attributes",
        owners: "torrents",
        filter: "",
        filter_arg: None,
    };
    const QUEUED: Self = Self {
        attributes: "job_attributes",
        owners: "active_jobs",
        filter: "",
        filter_arg: None,
    };

    fn history(filter: &'static str, arg: &'a str) -> Self {
        Self {
            attributes: "job_history_attributes",
            owners: "job_history",
            filter,
            filter_arg: Some(arg),
        }
    }
}

// A page of the jobs of `owners` past `after` whose attributes name an RSS
// item's link or id, in order, each job checked by the owners' key. A
// queued job's are found by the attributes' key index; a finished job's
// keys are not public, so its are found by the rows' key from `after`, and
// the pass walks the history's rows once.
async fn rss_link_owners(
    datastore: &crate::persistence::sql_runtime::StoreDatastore,
    owners: &RssLinkOwners<'_>,
    after: i64,
) -> Result<Vec<i64>, StateError> {
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let mut args: Vec<SqlArg> = RSS_LINK_KEYS
        .map(|key| SqlArg::Text(key.to_string()))
        .to_vec();
    args.push(SqlArg::I64(after));
    args.extend(owners.filter_arg.map(|arg| SqlArg::Text(arg.to_string())));
    args.push(SqlArg::I64(SEAL_PAGE));
    let RssLinkOwners {
        attributes,
        owners,
        filter,
        ..
    } = owners;
    SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!(
            "SELECT DISTINCT a.job_id FROM {attributes} a \
              WHERE a.key IN ({{}}, {{}}) AND a.job_id > {{}} \
                AND EXISTS (SELECT 1 FROM {owners} o WHERE o.job_id = a.job_id{filter}) \
              ORDER BY a.job_id LIMIT {{}}"
        ),
        &args,
    )
    .await?
    .iter()
    .map(|row| row.i64("job_id"))
    .collect()
}

impl crate::Database {
    // The key new secrets are sealed with: the instance key when a store
    // keeps it, none while it is held in memory only.
    pub fn sealing_key(&self) -> Option<&EncryptionKey> {
        self.encryption_key().filter(|key| !key.is_ephemeral())
    }

    // What a caller is shown of an RSS job's link and id: the opened values
    // to an admin, nothing to anyone else, and nothing for a value that does
    // not open. `link` is a job's stored pairs under those keys (from
    // `rss_link_pairs`); every surface that shows a job's metadata adds
    // these and only these.
    pub fn rss_link_attributes(
        &self,
        link: &[(String, String)],
        scope: weaver_server_auth::auth::CallerScope,
    ) -> Vec<(String, String)> {
        if !scope.is_admin() {
            return Vec::new();
        }
        link.iter()
            .filter(|(name, _)| RSS_LINK_KEYS.contains(&name.as_str()))
            .filter_map(|(name, stored)| {
                open_rss_link(self.encryption_key(), stored).map(|value| (name.clone(), value))
            })
            .collect()
    }

    // Seal, once, every secret stored before sealing: each torrent's
    // metainfo and tracker URLs, each RSS feed's URL and each seen item's
    // link and id, take an RSS item's link and id out of the torrents' kept
    // metadata and the history's attribute rows, seal them in each usenet
    // job's, queued or in history, and key each RSS submission's
    // idempotency row by the item's seen key. Each step selects in SQL only
    // the rows it has yet to do, a page at a time, each page in one write transaction, so a pass a
    // crash cut short goes on from where it stood. The pass is marked begun
    // before its first write and done after its last: a start that finds it
    // done reads the mark and nothing else. Runs at start, once the
    // instance key is set, before any torrent is read. Under a key held in
    // memory only nothing is sealed and nothing is marked.
    pub fn seal_stored_secrets(&self) -> Result<(), StateError> {
        use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
        use crate::torrents::model::{named_by_str, parse_named_by};

        if self.get_setting(SEALED_MARK)?.as_deref() == Some(SEAL_DONE) {
            return Ok(());
        }
        let Some(key) = self.sealing_key().cloned() else {
            if self.encryption_key().is_some() {
                tracing::warn!(
                    "the encryption key is held in memory only: stored torrent and RSS secrets \
                     are not sealed, and no torrent is added, until a key store keeps one"
                );
            }
            return Ok(());
        };
        self.set_setting(SEALED_MARK, SEAL_BEGUN)?;
        let datastore = self.datastore();
        let sealing = key.clone();
        self.run_sql_blocking(async move {
            let key = sealing;
            // Each metainfo not yet sealed as bytes: one stored plain, and
            // one sealed as text, which comes back at its own size.
            let mut after = i64::MIN;
            let (mut sealed, mut unread) = (0usize, 0usize);
            loop {
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    "SELECT job_id, metainfo FROM torrent_metainfo \
                      WHERE job_id > {} AND substr(metainfo, 1, 7) <> {} \
                      ORDER BY job_id LIMIT {}",
                    &[
                        SqlArg::I64(after),
                        SqlArg::Bytes(ENCRYPTED_BYTES_PREFIX.to_vec()),
                        SqlArg::I64(SEAL_PAGE),
                    ],
                )
                .await?;
                let Some(last) = rows.last() else { break };
                after = last.i64("job_id")?;
                let mut page = Vec::new();
                for row in &rows {
                    let Some(stored) = row.opt_bytes("metainfo")? else {
                        continue;
                    };
                    // One another key sealed stays as it is: its torrent
                    // is held, with why, until that key is back.
                    match open_metainfo(Some(&key), stored) {
                        Ok(plain) => page.push((
                            row.i64("job_id")?,
                            SqlArg::Bytes(seal_metainfo(Some(&key), &plain)?),
                        )),
                        Err(_) => unread += 1,
                    }
                }
                if page.is_empty() {
                    continue;
                }
                sealed += page.len();
                SqlRuntime::run_in_transaction(&datastore, WriteLabel::SealTorrentMetainfo, |tx| {
                    let page = page.clone();
                    Box::pin(async move {
                        crate::torrents::persistence::update_table_column_tx(
                            tx,
                            "torrent_metainfo",
                            "metainfo",
                            &page,
                        )
                        .await
                    })
                })
                .await?;
            }
            if sealed > 0 || unread > 0 {
                tracing::info!(
                    count = sealed,
                    undecryptable = unread,
                    "sealed the torrents' stored metainfo"
                );
            }

            // Each tracker row with no key yet: its URL sealed if it was
            // not, and its key made. A row is taken out and put back whole,
            // and one the same URL already has in its tier is not put back.
            let mut after = i64::MIN;
            let (mut sealed, mut unread) = (0usize, 0usize);
            loop {
                let jobs = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    "SELECT DISTINCT job_id FROM torrent_trackers \
                      WHERE job_id > {} AND url_key IS NULL ORDER BY job_id LIMIT {}",
                    &[SqlArg::I64(after), SqlArg::I64(SEAL_PAGE)],
                )
                .await?
                .iter()
                .map(|row| row.i64("job_id"))
                .collect::<Result<Vec<_>, _>>()?;
                let Some(&last) = jobs.last() else { break };
                after = last;
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT job_id, tier, url, named_by FROM torrent_trackers \
                          WHERE job_id IN ({}) AND url_key IS NULL",
                        vec!["{}"; jobs.len()].join(", ")
                    ),
                    &jobs.iter().copied().map(SqlArg::I64).collect::<Vec<_>>(),
                )
                .await?;
                // Each row as it is stored, and as it goes back.
                let mut keyed = Vec::new();
                for row in &rows {
                    let stored = row.text("url")?;
                    // Whether a stored URL is sealed is what decrypting it
                    // says, not what it starts with.
                    let plain = if is_encrypted(&stored) {
                        match decrypt_value(&key, &stored) {
                            Ok(plain) => plain,
                            Err(_) => {
                                unread += 1;
                                continue;
                            }
                        }
                    } else {
                        stored.clone()
                    };
                    let named_by = row.text("named_by")?;
                    let named_by = parse_named_by(&named_by).ok_or_else(|| {
                        StateError::from(TorrentRowStoreFault::NotValid { what: TorrentColumn::TrackerNaming, value: named_by.clone() })
                    })?;
                    keyed.push((
                        row.i64("job_id")?,
                        row.i64("tier")?,
                        stored,
                        seal_url(Some(&key), &plain)?,
                        url_key(Some(&key), &plain)?,
                        named_by_str(named_by).to_owned(),
                    ));
                }
                if keyed.is_empty() {
                    continue;
                }
                sealed += keyed.len();
                SqlRuntime::run_in_transaction(&datastore, WriteLabel::SealTorrentTrackers, |tx| {
                    let keyed = keyed.clone();
                    Box::pin(async move {
                        let rows = crate::persistence::sql_runtime::max_rows_for_tx(tx, 5);
                        for chunk in keyed.chunks(rows.max(1)) {
                            // Three binds a row to take it out, five to put
                            // it back sealed and keyed.
                            let gone = vec!["(job_id = {} AND tier = {} AND url = {})"; chunk.len()]
                                .join(" OR ");
                            let mut args = Vec::with_capacity(chunk.len() * 3);
                            for (job_id, tier, stored, ..) in chunk {
                                args.extend([
                                    SqlArg::I64(*job_id),
                                    SqlArg::I64(*tier),
                                    SqlArg::Text(stored.clone()),
                                ]);
                            }
                            tx.execute(&format!("DELETE FROM torrent_trackers WHERE {gone}"), &args)
                                .await?;
                            let mut args = Vec::with_capacity(chunk.len() * 5);
                            for (job_id, tier, _, sealed, url_key, named_by) in chunk {
                                args.extend([
                                    SqlArg::I64(*job_id),
                                    SqlArg::I64(*tier),
                                    SqlArg::Text(sealed.clone()),
                                    SqlArg::Bytes(url_key.clone()),
                                    SqlArg::Text(named_by.clone()),
                                ]);
                            }
                            tx.execute(
                                &format!(
                                    "INSERT INTO torrent_trackers (job_id, tier, url, url_key, named_by) \
                                     VALUES {} ON CONFLICT (job_id, tier, url_key) DO NOTHING",
                                    vec!["({}, {}, {}, {}, {})"; chunk.len()].join(", ")
                                ),
                                &args,
                            )
                            .await?;
                        }
                        Ok(())
                    })
                })
                .await?;
            }
            if sealed > 0 || unread > 0 {
                tracing::info!(
                    count = sealed,
                    undecryptable = unread,
                    "sealed the torrents' stored tracker URLs"
                );
            }

            // Each torrent whose kept attributes name an RSS item's link or
            // id: without them. Then the same of every torrent's history
            // row, read from the history itself: a torrent removed since
            // has no row among the torrents, and its history is kept. A
            // usenet job's history row is never selected.
            let torrent = crate::jobs::Protocol::Torrent.as_str().to_string();
            for owners in [
                RssLinkOwners::TORRENTS,
                RssLinkOwners::history(" AND o.protocol = {}", &torrent),
            ] {
                let mut after = i64::MIN;
                loop {
                    let page = rss_link_owners(&datastore, &owners, after).await?;
                    let Some(&last) = page.last() else { break };
                    after = last;
                    let attributes = owners.attributes;
                    SqlRuntime::run_in_transaction(&datastore, WriteLabel::StripTorrentRssLinks, |tx| {
                        let page = page.clone();
                        Box::pin(async move {
                            let mut args: Vec<SqlArg> =
                                page.iter().copied().map(SqlArg::I64).collect();
                            args.extend(RSS_LINK_KEYS.map(|key| SqlArg::Text(key.to_string())));
                            tx.execute(
                                &format!(
                                    "DELETE FROM {attributes} WHERE job_id IN ({}) \
                                      AND key IN ({{}}, {{}})",
                                    vec!["{}"; page.len()].join(", ")
                                ),
                                &args,
                            )
                            .await?;
                            Ok(())
                        })
                    })
                    .await?;
                }
            }

            // Each usenet job's RSS link or id still plain, queued or in
            // history, sealed: a page of the jobs that hold one, then their
            // rows of those keys by the jobs' key. A torrent's history row
            // is never selected: it keeps neither.
            for owners in [
                RssLinkOwners::QUEUED,
                RssLinkOwners::history(" AND o.protocol <> {}", &torrent),
            ] {
            let attributes = owners.attributes;
            let mut after = i64::MIN;
            loop {
                let page = rss_link_owners(&datastore, &owners, after).await?;
                let Some(&last) = page.last() else { break };
                after = last;
                let mut args: Vec<SqlArg> = page.iter().copied().map(SqlArg::I64).collect();
                args.extend(RSS_LINK_KEYS.map(|key| SqlArg::Text(key.to_string())));
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT job_id, position, value FROM {attributes} \
                          WHERE job_id IN ({}) AND key IN ({{}}, {{}})",
                        vec!["{}"; page.len()].join(", ")
                    ),
                    &args,
                )
                .await?;
                let mut sealed = Vec::new();
                for row in &rows {
                    let value = row.text("value")?;
                    if is_encrypted(&value) {
                        continue;
                    }
                    sealed.push((
                        row.i64("job_id")?,
                        row.i64("position")?,
                        seal_value(&key, &value)
                            .map_err(StateError::from)?,
                    ));
                }
                if sealed.is_empty() {
                    continue;
                }
                SqlRuntime::run_in_transaction(&datastore, WriteLabel::SealQueuedRssLinks, |tx| {
                    let sealed = sealed.clone();
                    Box::pin(async move {
                        let per = crate::persistence::sql_runtime::max_rows_for_tx(tx, 5);
                        for chunk in sealed.chunks(per) {
                            let mut args = Vec::with_capacity(chunk.len() * 3);
                            for (job_id, position, value) in chunk {
                                args.extend([
                                    SqlArg::I64(*job_id),
                                    SqlArg::I64(*position),
                                    SqlArg::Text(value.clone()),
                                ]);
                            }
                            tx.execute(
                                &format!(
                                    "UPDATE {attributes} SET value = CASE {}ELSE value END \
                                      WHERE {}",
                                    "WHEN job_id = {} AND position = {} THEN {} "
                                        .repeat(chunk.len()),
                                    vec!["(job_id = {} AND position = {})"; chunk.len()]
                                        .join(" OR ")
                                ),
                                &[
                                    args.clone(),
                                    chunk
                                        .iter()
                                        .flat_map(|(job_id, position, _)| {
                                            [SqlArg::I64(*job_id), SqlArg::I64(*position)]
                                        })
                                        .collect(),
                                ]
                                .concat(),
                            )
                            .await?;
                        }
                        Ok(())
                    })
                })
                .await?;
            }
            }
            Ok(())
        })?;
        self.seal_rss_links(&key)?;
        self.key_rss_idempotency()?;
        self.set_setting(SEALED_MARK, SEAL_DONE)
    }
}
