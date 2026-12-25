// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The stored side of linking apps with OAuth: registered apps, the links the
// operator allowed, and the hashes of their codes and tokens. Times are Unix
// seconds from the caller's clock.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime, SqlTx};
use weaver_server_db::persistence::store_fault::AccessStoreFault;
use weaver_server_db::persistence::store_fault::ConflictFault;

use super::model::CallerScope;

// The most apps kept that hold no link, and how long one is kept.
pub const MAX_UNLINKED_CLIENTS: i64 = 100;
pub const UNLINKED_CLIENT_TTL_SECS: i64 = 24 * 60 * 60;
// The most dead links one write removes. Each takes its used tokens with it,
// so a write stays short; what is left goes with the next one.
pub const DEAD_GRANT_BATCH: i64 = 10;

// What a link lets its app do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OauthScope {
    Read,
    Control,
    Admin,
}

impl OauthScope {
    pub const ALL: [Self; 3] = [Self::Read, Self::Control, Self::Admin];

    // The scope on the wire and in the database.
    pub fn code(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Control => "control",
            Self::Admin => "admin",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|scope| scope.code() == code)
    }

    pub fn caller_scope(self) -> CallerScope {
        match self {
            Self::Read => CallerScope::Read,
            Self::Control => CallerScope::Control,
            Self::Admin => CallerScope::Admin,
        }
    }
}

// An app to register.
#[derive(Debug, Clone)]
pub struct NewClient {
    pub client_id: String,
    pub name: String,
    pub client_uri: Option<String>,
    pub software_id: Option<String>,
    pub redirect_uris: Vec<String>,
    pub created_at: i64,
}

// A registered app, as the consent page and its answer need it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredClient {
    pub name: String,
    pub redirect_uris: Vec<String>,
}

#[derive(Clone)]
pub struct NewCode {
    pub code_hash: [u8; 32],
    pub client_id: String,
    pub redirect_uri: String,
    pub scope: OauthScope,
    pub code_challenge: String,
    pub expires_at: i64,
}

// A code as an app presents it, its verifier already turned into the
// challenge it answers.
#[derive(Clone)]
pub struct PresentedCode {
    pub code_hash: [u8; 32],
    pub client_id: String,
    pub redirect_uri: String,
    pub code_challenge: String,
}

#[derive(Clone)]
pub struct NewTokenPair {
    pub access_hash: [u8; 32],
    pub refresh_hash: [u8; 32],
    pub access_expires_at: i64,
    pub refresh_expires_at: i64,
}

// The hash of a token, by the kind of token it is.
#[derive(Clone, Copy)]
pub enum PresentedToken {
    Access([u8; 32]),
    Refresh([u8; 32]),
}

// Why a code was not exchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeRefusal {
    UnknownClient,
    UnknownCode,
    OtherClient,
    // Used before. The link it made is gone.
    Reused,
    Expired,
    RedirectMismatch,
    ChallengeMismatch,
}

// Why a refresh token was not exchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshRefusal {
    UnknownClient,
    UnknownToken,
    OtherClient,
    // Used before. Its link is gone.
    Reused,
    Expired,
}

// What came of a request to revoke a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevocationOutcome {
    Revoked,
    UnknownToken,
    // Issued to another app, whose link stays.
    OtherClient,
}

// The link behind a live access token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccessGrant {
    pub grant_id: i64,
    pub scope: OauthScope,
}

// One link, for the operator's list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectedApp {
    pub grant_id: i64,
    pub client_name: String,
    pub redirect_uri: String,
    pub scope: OauthScope,
    pub created_at: i64,
    pub last_used_at: i64,
}

pub trait OauthQueries {
    // Stores an app after pruning the links that can no longer be used, then
    // the apps without a link: the ones past their time, then the oldest until
    // this one fits.
    fn register_oauth_client(&self, client: &NewClient) -> Result<(), StateError>;
    fn oauth_client(&self, client_id: &str) -> Result<Option<StoredClient>, StateError>;
    // Stores a code and drops the expired ones, and dead links.
    fn insert_oauth_code(&self, code: &NewCode, now: i64) -> Result<(), StateError>;
    // Uses the code up for a new link and its first tokens, or says why not.
    // A second use removes the link the first one made.
    fn exchange_oauth_code(
        &self,
        code: &PresentedCode,
        tokens: &NewTokenPair,
        now: i64,
    ) -> Result<Result<OauthScope, CodeRefusal>, StateError>;
    // Uses the refresh token up for the next pair, or says why not. A second
    // use removes the link, and so does a token past its time.
    fn rotate_oauth_tokens(
        &self,
        client_id: &str,
        refresh_hash: &[u8; 32],
        tokens: &NewTokenPair,
        now: i64,
    ) -> Result<Result<OauthScope, RefreshRefusal>, StateError>;
    // The link of an access token that has not expired. One read, no write.
    fn oauth_access_grant(
        &self,
        access_hash: &[u8; 32],
        now: i64,
    ) -> Result<Option<AccessGrant>, StateError>;
    // Removes the link the token belongs to, when it was issued to that app.
    fn revoke_oauth_token(
        &self,
        client_id: &str,
        token: PresentedToken,
    ) -> Result<RevocationOutcome, StateError>;
    fn delete_oauth_grant(&self, grant_id: i64) -> Result<bool, StateError>;
    // One page of the links that can still be used, newest first.
    fn oauth_connected_apps(
        &self,
        limit: u32,
        offset: u32,
        now: i64,
    ) -> Result<Vec<ConnectedApp>, StateError>;
}

const WITHOUT_GRANT: &str =
    "NOT EXISTS (SELECT 1 FROM oauth_grants g WHERE g.client_id = oauth_clients.client_id)";

fn hash_arg(hash: &[u8; 32]) -> SqlArg {
    SqlArg::Bytes(hash.to_vec())
}

fn stored_scope(row: &SqlRow) -> Result<OauthScope, StateError> {
    OauthScope::from_code(&row.text("scope")?)
        .ok_or_else(|| StateError::from(AccessStoreFault::OAuthScope))
}

// The grant's tokens and codes go with it, by their foreign keys.
async fn delete_grant(tx: &mut SqlTx<'_>, grant_id: i64) -> Result<(), StateError> {
    tx.execute(
        "DELETE FROM oauth_grants WHERE id = {}",
        &[SqlArg::I64(grant_id)],
    )
    .await?;
    Ok(())
}

// Removes links whose last refresh token is past its time, longest dead first.
// A link has one unused refresh token: rotating uses one up and adds the next.
async fn prune_dead_grants(tx: &mut SqlTx<'_>, now: i64) -> Result<(), StateError> {
    tx.execute(
        "DELETE FROM oauth_grants WHERE id IN (
             SELECT grant_id FROM oauth_tokens
             WHERE consumed_at IS NULL AND refresh_expires_at <= {}
             ORDER BY refresh_expires_at LIMIT {})",
        &[SqlArg::I64(now), SqlArg::I64(DEAD_GRANT_BATCH)],
    )
    .await?;
    Ok(())
}

async fn insert_tokens(
    tx: &mut SqlTx<'_>,
    grant_id: i64,
    tokens: &NewTokenPair,
    now: i64,
) -> Result<(), StateError> {
    tx.execute(
        "INSERT INTO oauth_tokens
             (grant_id, refresh_hash, access_hash, access_expires_at, refresh_expires_at, created_at)
         VALUES ({}, {}, {}, {}, {}, {})",
        &[
            SqlArg::I64(grant_id),
            hash_arg(&tokens.refresh_hash),
            hash_arg(&tokens.access_hash),
            SqlArg::I64(tokens.access_expires_at),
            SqlArg::I64(tokens.refresh_expires_at),
            SqlArg::I64(now),
        ],
    )
    .await?;
    Ok(())
}

async fn exchange_code(
    tx: &mut SqlTx<'_>,
    code: &PresentedCode,
    tokens: &NewTokenPair,
    now: i64,
) -> Result<Result<OauthScope, CodeRefusal>, StateError> {
    const SELECT: &str = "SELECT client_id, redirect_uri, scope, code_challenge, expires_at,
                                 consumed_at, grant_id
                          FROM oauth_codes WHERE code_hash = {}";
    let key = [hash_arg(&code.code_hash)];
    let Some(row) = tx.fetch_optional(SELECT, &key).await? else {
        return Ok(Err(CodeRefusal::UnknownCode));
    };
    if row.text("client_id")? != code.client_id {
        return Ok(Err(CodeRefusal::OtherClient));
    }
    if row.opt_i64("consumed_at")?.is_some() {
        if let Some(grant_id) = row.opt_i64("grant_id")? {
            delete_grant(tx, grant_id).await?;
        }
        return Ok(Err(CodeRefusal::Reused));
    }
    if row.i64("expires_at")? <= now {
        return Ok(Err(CodeRefusal::Expired));
    }
    if row.text("redirect_uri")? != code.redirect_uri {
        return Ok(Err(CodeRefusal::RedirectMismatch));
    }
    if row.text("code_challenge")? != code.code_challenge {
        return Ok(Err(CodeRefusal::ChallengeMismatch));
    }
    let scope = stored_scope(&row)?;
    let claimed = tx
        .execute(
            "UPDATE oauth_codes SET consumed_at = {} WHERE code_hash = {} AND consumed_at IS NULL",
            &[SqlArg::I64(now), hash_arg(&code.code_hash)],
        )
        .await?;
    if claimed == 0 {
        // Another exchange took it between the read and the claim.
        if let Some(row) = tx.fetch_optional(SELECT, &key).await?
            && let Some(grant_id) = row.opt_i64("grant_id")?
        {
            delete_grant(tx, grant_id).await?;
        }
        return Ok(Err(CodeRefusal::Reused));
    }
    let grant_id = tx
        .fetch_optional(
            "INSERT INTO oauth_grants (client_id, redirect_uri, scope, created_at, last_used_at)
             VALUES ({}, {}, {}, {}, {}) RETURNING id",
            &[
                SqlArg::Text(code.client_id.clone()),
                SqlArg::Text(code.redirect_uri.clone()),
                SqlArg::Text(scope.code().to_owned()),
                SqlArg::I64(now),
                SqlArg::I64(now),
            ],
        )
        .await?
        .ok_or_else(|| StateError::from(AccessStoreFault::NoGrantId))?
        .i64("id")?;
    tx.execute(
        "UPDATE oauth_codes SET grant_id = {} WHERE code_hash = {}",
        &[SqlArg::I64(grant_id), hash_arg(&code.code_hash)],
    )
    .await?;
    insert_tokens(tx, grant_id, tokens, now).await?;
    Ok(Ok(scope))
}

async fn rotate_tokens(
    tx: &mut SqlTx<'_>,
    client_id: &str,
    refresh_hash: &[u8; 32],
    tokens: &NewTokenPair,
    now: i64,
) -> Result<Result<OauthScope, RefreshRefusal>, StateError> {
    let Some(row) = tx
        .fetch_optional(
            "SELECT t.id, t.grant_id, t.refresh_expires_at, t.consumed_at, g.client_id, g.scope
             FROM oauth_tokens t JOIN oauth_grants g ON g.id = t.grant_id
             WHERE t.refresh_hash = {}",
            &[hash_arg(refresh_hash)],
        )
        .await?
    else {
        return Ok(Err(RefreshRefusal::UnknownToken));
    };
    if row.text("client_id")? != client_id {
        return Ok(Err(RefreshRefusal::OtherClient));
    }
    let grant_id = row.i64("grant_id")?;
    if row.opt_i64("consumed_at")?.is_some() {
        delete_grant(tx, grant_id).await?;
        return Ok(Err(RefreshRefusal::Reused));
    }
    if row.i64("refresh_expires_at")? <= now {
        delete_grant(tx, grant_id).await?;
        return Ok(Err(RefreshRefusal::Expired));
    }
    let scope = stored_scope(&row)?;
    // The grant first, as a revocation takes it first too.
    let held = tx
        .execute(
            "UPDATE oauth_grants SET last_used_at = {} WHERE id = {}",
            &[SqlArg::I64(now), SqlArg::I64(grant_id)],
        )
        .await?;
    if held == 0 {
        return Ok(Err(RefreshRefusal::UnknownToken));
    }
    let claimed = tx
        .execute(
            "UPDATE oauth_tokens SET consumed_at = {} WHERE id = {} AND consumed_at IS NULL",
            &[SqlArg::I64(now), SqlArg::I64(row.i64("id")?)],
        )
        .await?;
    if claimed == 0 {
        delete_grant(tx, grant_id).await?;
        return Ok(Err(RefreshRefusal::Reused));
    }
    tx.execute(
        "DELETE FROM oauth_tokens WHERE grant_id = {} AND refresh_expires_at <= {}",
        &[SqlArg::I64(grant_id), SqlArg::I64(now)],
    )
    .await?;
    insert_tokens(tx, grant_id, tokens, now).await?;
    prune_dead_grants(tx, now).await?;
    Ok(Ok(scope))
}

async fn register_client(tx: &mut SqlTx<'_>, client: &NewClient) -> Result<(), StateError> {
    prune_dead_grants(tx, client.created_at).await?;
    tx.execute(
        &format!("DELETE FROM oauth_clients WHERE created_at < {{}} AND {WITHOUT_GRANT}"),
        &[SqlArg::I64(client.created_at - UNLINKED_CLIENT_TTL_SECS)],
    )
    .await?;
    let unlinked = tx
        .fetch_optional(
            &format!("SELECT COUNT(*) AS unlinked FROM oauth_clients WHERE {WITHOUT_GRANT}"),
            &[],
        )
        .await?
        .map_or(Ok(0), |row| row.i64("unlinked"))?;
    let excess = unlinked + 1 - MAX_UNLINKED_CLIENTS;
    if excess > 0 {
        tx.execute(
            &format!(
                "DELETE FROM oauth_clients WHERE client_id IN (
                     SELECT client_id FROM oauth_clients WHERE {WITHOUT_GRANT}
                     ORDER BY created_at, client_id LIMIT {{}})"
            ),
            &[SqlArg::I64(excess)],
        )
        .await?;
    }
    tx.execute(
        "INSERT INTO oauth_clients (client_id, name, client_uri, software_id, created_at)
         VALUES ({}, {}, {}, {}, {})",
        &[
            SqlArg::Text(client.client_id.clone()),
            SqlArg::Text(client.name.clone()),
            SqlArg::OptText(client.client_uri.clone()),
            SqlArg::OptText(client.software_id.clone()),
            SqlArg::I64(client.created_at),
        ],
    )
    .await?;
    let rows = vec!["({}, {})"; client.redirect_uris.len()].join(", ");
    let args: Vec<SqlArg> = client
        .redirect_uris
        .iter()
        .flat_map(|uri| {
            [
                SqlArg::Text(client.client_id.clone()),
                SqlArg::Text(uri.clone()),
            ]
        })
        .collect();
    tx.execute(
        &format!(
            "INSERT INTO oauth_client_redirect_uris (client_id, redirect_uri) VALUES {rows}
             ON CONFLICT (client_id, redirect_uri) DO NOTHING"
        ),
        &args,
    )
    .await?;
    Ok(())
}

impl OauthQueries for Database {
    fn register_oauth_client(&self, client: &NewClient) -> Result<(), StateError> {
        if client.redirect_uris.is_empty() {
            return Err(StateError::from(ConflictFault::NoRedirectAddress));
        }
        let datastore = self.datastore();
        let client = client.clone();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::RegisterOauthClient, |tx| {
                let client = client.clone();
                Box::pin(async move { register_client(tx, &client).await })
            })
            .await
        })
    }

    fn oauth_client(&self, client_id: &str) -> Result<Option<StoredClient>, StateError> {
        let datastore = self.datastore();
        let client_id = client_id.to_owned();
        self.run_sql_blocking_read(async move {
            // An app has a handful of addresses at most, so its name repeats
            // on few rows.
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT c.name, u.redirect_uri
                 FROM oauth_clients c
                 JOIN oauth_client_redirect_uris u ON u.client_id = c.client_id
                 WHERE c.client_id = {}",
                &[SqlArg::Text(client_id)],
            )
            .await?;
            let Some(first) = rows.first() else {
                return Ok(None);
            };
            Ok(Some(StoredClient {
                name: first.text("name")?,
                redirect_uris: rows
                    .iter()
                    .map(|row| row.text("redirect_uri"))
                    .collect::<Result<_, _>>()?,
            }))
        })
    }

    fn insert_oauth_code(&self, code: &NewCode, now: i64) -> Result<(), StateError> {
        let datastore = self.datastore();
        let code = code.clone();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::InsertOauthCode, |tx| {
                let code = code.clone();
                Box::pin(async move {
                    tx.execute(
                        "DELETE FROM oauth_codes WHERE expires_at <= {}",
                        &[SqlArg::I64(now)],
                    )
                    .await?;
                    prune_dead_grants(tx, now).await?;
                    tx.execute(
                        "INSERT INTO oauth_codes
                             (code_hash, client_id, redirect_uri, scope, code_challenge, expires_at)
                         VALUES ({}, {}, {}, {}, {}, {})",
                        &[
                            hash_arg(&code.code_hash),
                            SqlArg::Text(code.client_id),
                            SqlArg::Text(code.redirect_uri),
                            SqlArg::Text(code.scope.code().to_owned()),
                            SqlArg::Text(code.code_challenge),
                            SqlArg::I64(code.expires_at),
                        ],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
        })
    }

    fn exchange_oauth_code(
        &self,
        code: &PresentedCode,
        tokens: &NewTokenPair,
        now: i64,
    ) -> Result<Result<OauthScope, CodeRefusal>, StateError> {
        let datastore = self.datastore();
        let code = code.clone();
        let tokens = tokens.clone();
        self.run_sql_blocking(async move {
            // Anyone may ask, so what names nothing stored never waits for,
            // or holds up, a write.
            if SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT 1 AS known FROM oauth_clients WHERE client_id = {}",
                &[SqlArg::Text(code.client_id.clone())],
            )
            .await?
            .is_none()
            {
                return Ok(Err(CodeRefusal::UnknownClient));
            }
            if SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT 1 AS known FROM oauth_codes WHERE code_hash = {}",
                &[hash_arg(&code.code_hash)],
            )
            .await?
            .is_none()
            {
                return Ok(Err(CodeRefusal::UnknownCode));
            }
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::ExchangeOauthCode, |tx| {
                let code = code.clone();
                let tokens = tokens.clone();
                Box::pin(async move { exchange_code(tx, &code, &tokens, now).await })
            })
            .await
        })
    }

    fn rotate_oauth_tokens(
        &self,
        client_id: &str,
        refresh_hash: &[u8; 32],
        tokens: &NewTokenPair,
        now: i64,
    ) -> Result<Result<OauthScope, RefreshRefusal>, StateError> {
        let datastore = self.datastore();
        let client_id = client_id.to_owned();
        let refresh_hash = *refresh_hash;
        let tokens = tokens.clone();
        self.run_sql_blocking(async move {
            // As with a code: nothing unknown reaches the write.
            if SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT 1 AS known FROM oauth_clients WHERE client_id = {}",
                &[SqlArg::Text(client_id.clone())],
            )
            .await?
            .is_none()
            {
                return Ok(Err(RefreshRefusal::UnknownClient));
            }
            if SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT 1 AS known FROM oauth_tokens WHERE refresh_hash = {}",
                &[hash_arg(&refresh_hash)],
            )
            .await?
            .is_none()
            {
                return Ok(Err(RefreshRefusal::UnknownToken));
            }
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::RotateOauthTokens, |tx| {
                let client_id = client_id.clone();
                let tokens = tokens.clone();
                Box::pin(
                    async move { rotate_tokens(tx, &client_id, &refresh_hash, &tokens, now).await },
                )
            })
            .await
        })
    }

    fn oauth_access_grant(
        &self,
        access_hash: &[u8; 32],
        now: i64,
    ) -> Result<Option<AccessGrant>, StateError> {
        let datastore = self.datastore();
        let access_hash = *access_hash;
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT g.id, g.scope
                 FROM oauth_tokens t JOIN oauth_grants g ON g.id = t.grant_id
                 WHERE t.access_hash = {} AND t.access_expires_at > {}",
                &[hash_arg(&access_hash), SqlArg::I64(now)],
            )
            .await?
            .map(|row| {
                Ok(AccessGrant {
                    grant_id: row.i64("id")?,
                    scope: stored_scope(&row)?,
                })
            })
            .transpose()
        })
    }

    fn revoke_oauth_token(
        &self,
        client_id: &str,
        token: PresentedToken,
    ) -> Result<RevocationOutcome, StateError> {
        let datastore = self.datastore();
        let (sql, hash) = match token {
            PresentedToken::Access(hash) => (
                "SELECT t.grant_id, g.client_id
                 FROM oauth_tokens t JOIN oauth_grants g ON g.id = t.grant_id
                 WHERE t.access_hash = {}",
                hash,
            ),
            PresentedToken::Refresh(hash) => (
                "SELECT t.grant_id, g.client_id
                 FROM oauth_tokens t JOIN oauth_grants g ON g.id = t.grant_id
                 WHERE t.refresh_hash = {}",
                hash,
            ),
        };
        let issued = self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), sql, &[hash_arg(&hash)])
                .await?
                .map(|row| Ok::<_, StateError>((row.i64("grant_id")?, row.text("client_id")?)))
                .transpose()
        })?;
        let Some((grant_id, issued_to)) = issued else {
            return Ok(RevocationOutcome::UnknownToken);
        };
        if issued_to != client_id {
            return Ok(RevocationOutcome::OtherClient);
        }
        Ok(if self.delete_oauth_grant(grant_id)? {
            RevocationOutcome::Revoked
        } else {
            RevocationOutcome::UnknownToken
        })
    }

    fn delete_oauth_grant(&self, grant_id: i64) -> Result<bool, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            let deleted = SqlRuntime::execute(
                datastore.write_exec(),
                "DELETE FROM oauth_grants WHERE id = {}",
                &[SqlArg::I64(grant_id)],
            )
            .await?;
            Ok(deleted > 0)
        })
    }

    fn oauth_connected_apps(
        &self,
        limit: u32,
        offset: u32,
        now: i64,
    ) -> Result<Vec<ConnectedApp>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT g.id, c.name, g.redirect_uri, g.scope, g.created_at, g.last_used_at
                 FROM oauth_grants g
                 JOIN oauth_clients c ON c.client_id = g.client_id
                 WHERE (SELECT t.refresh_expires_at FROM oauth_tokens t
                     WHERE t.grant_id = g.id AND t.consumed_at IS NULL) > {}
                 ORDER BY g.id DESC LIMIT {} OFFSET {}",
                &[
                    SqlArg::I64(now),
                    SqlArg::I64(i64::from(limit)),
                    SqlArg::I64(i64::from(offset)),
                ],
            )
            .await?
            .iter()
            .map(|row| {
                Ok(ConnectedApp {
                    grant_id: row.i64("id")?,
                    client_name: row.text("name")?,
                    redirect_uri: row.text("redirect_uri")?,
                    scope: stored_scope(row)?,
                    created_at: row.i64("created_at")?,
                    last_used_at: row.i64("last_used_at")?,
                })
            })
            .collect()
        })
    }
}
