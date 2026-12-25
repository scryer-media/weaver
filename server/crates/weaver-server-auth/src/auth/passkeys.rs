// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Passkeys: adding one while signed in, signing in with one, and the list the
// operator keeps.
//
// A ceremony, the challenge between its start and its finish, is held in
// memory only: bounded, short-lived and taken once. Every function that takes
// the database waits on it: call them off the async runtime. No challenge,
// ceremony id or passkey value reaches an error or a log line.

mod ceremonies;
mod relying_party;
mod store;

use std::sync::{Arc, Mutex, PoisonError};

use scryer_media_auth::passkey::{
    CredentialCreationOptions, CredentialRequestOptions, DiscoverableAuthentication,
    DiscoverableKey, Passkey, PasskeyRegistration, WebauthnError,
};
use scryer_media_auth::{OsRandom, RandomSource, RandomUnavailable, Secret};
use uuid::Uuid;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::refusal_code::PasskeyCode;

use super::clock::{Clock, SystemClock, unix};
use super::repository::AuthRepositoryQueries;
use ceremonies::Ceremonies;
use store::NewPasskey;

pub use ceremonies::CEREMONY_TTL_SECS;
pub use relying_party::RelyingParty;
pub use scryer_media_auth::passkey::{PublicKeyCredential, RegisterPublicKeyCredential};
pub use store::StoredPasskey;

// The most ceremonies under way; one more drops the oldest. Anyone may start a
// sign-in, only a signed-in operator starts adding a passkey, so the two are
// counted apart.
pub const MAX_SIGN_INS: usize = 64;
pub const MAX_REGISTRATIONS: usize = 16;
// The most passkeys kept, for every host together.
pub const MAX_PASSKEYS: u32 = 50;
pub const MAX_NAME_CHARS: usize = 64;

// Why a passkey ceremony or change was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PasskeyRefusal {
    // Passkeys need `https` on a host name, or `localhost`.
    OriginUnsupported,
    // Unknown, taken, expired, or started from another address.
    CeremonyExpired,
    // The authenticator's answer did not hold.
    Rejected(WebauthnError),
    // There is no login a passkey could stand in for.
    NotAvailable,
    NameInvalid,
    AlreadyAdded,
    TooMany,
    NotFound,
}

impl PasskeyRefusal {
    // The API code.
    pub const fn code(self) -> PasskeyCode {
        match self {
            Self::OriginUnsupported => PasskeyCode::OriginUnsupported,
            Self::CeremonyExpired => PasskeyCode::CeremonyExpired,
            Self::Rejected(_) => PasskeyCode::Rejected,
            Self::NotAvailable => PasskeyCode::NotAvailable,
            Self::NameInvalid => PasskeyCode::NameInvalid,
            Self::AlreadyAdded => PasskeyCode::AlreadyAdded,
            Self::TooMany => PasskeyCode::TooMany,
            Self::NotFound => PasskeyCode::NotFound,
        }
    }

    pub const fn message(self) -> &'static str {
        match self {
            Self::OriginUnsupported => "passkeys need https on a host name, or localhost",
            Self::CeremonyExpired => "the passkey request expired; start again",
            Self::Rejected(_) => "the passkey was refused",
            Self::NotAvailable => "passkey sign-in is not available",
            Self::NameInvalid => "a passkey name has 1 to 64 characters",
            Self::AlreadyAdded => "the passkey is already added",
            Self::TooMany => "no more passkeys can be added",
            Self::NotFound => "the passkey does not exist",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PasskeyError {
    #[error("{}", .0.message())]
    Refused(PasskeyRefusal),
    #[error("the system random source is unavailable")]
    Random,
    #[error(transparent)]
    Storage(#[from] StateError),
}

impl From<PasskeyRefusal> for PasskeyError {
    fn from(refusal: PasskeyRefusal) -> Self {
        Self::Refused(refusal)
    }
}

impl From<WebauthnError> for PasskeyError {
    fn from(error: WebauthnError) -> Self {
        match error {
            WebauthnError::Random => Self::Random,
            WebauthnError::InvalidRelyingParty(_) => {
                Self::Refused(PasskeyRefusal::OriginUnsupported)
            }
            WebauthnError::InvalidClientData
            | WebauthnError::InvalidCredential
            | WebauthnError::InvalidAttestationObject
            | WebauthnError::UnsupportedAttestationFormat(_)
            | WebauthnError::InvalidAuthenticatorData
            | WebauthnError::RpIdHashMismatch
            | WebauthnError::UserPresenceRequired
            | WebauthnError::UserVerificationRequired
            | WebauthnError::UnsupportedPublicKey
            | WebauthnError::InvalidPublicKey
            | WebauthnError::InvalidSignature
            | WebauthnError::CredentialNotFound
            | WebauthnError::CounterReplay
            | WebauthnError::MissingUserHandle
            | WebauthnError::CredentialBackupEligibilityInconsistent
            | WebauthnError::CredentialMayNotBeHardwareBound => {
                Self::Refused(PasskeyRefusal::Rejected(error))
            }
        }
    }
}

impl From<RandomUnavailable> for PasskeyError {
    fn from(RandomUnavailable: RandomUnavailable) -> Self {
        Self::Random
    }
}

// A started ceremony: the id the browser sends back, and what it hands its
// authenticator.
pub struct Started<Options> {
    pub ceremony: Secret,
    pub options: Options,
}

// The passkey that signed in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SignedIn {
    pub passkey_id: i64,
}

struct Registration {
    user_handle: Uuid,
    pending: PasskeyRegistration,
}

struct Shared {
    clock: Arc<dyn Clock>,
    random: Arc<dyn RandomSource>,
    sign_ins: Ceremonies<DiscoverableAuthentication>,
    registrations: Ceremonies<Registration>,
    // Held from reading a passkey to storing its new counter, so two answers
    // with one counter value cannot both pass.
    finishing: Mutex<()>,
}

#[derive(Clone)]
pub struct Passkeys(Arc<Shared>);

impl Default for Passkeys {
    fn default() -> Self {
        Self::new(Arc::new(SystemClock), Arc::new(OsRandom))
    }
}

impl Passkeys {
    pub fn new(clock: Arc<dyn Clock>, random: Arc<dyn RandomSource>) -> Self {
        Self(Arc::new(Shared {
            clock,
            random,
            sign_ins: Ceremonies::new(MAX_SIGN_INS),
            registrations: Ceremonies::new(MAX_REGISTRATIONS),
            finishing: Mutex::new(()),
        }))
    }

    // Whether a browser on `origin` has a passkey to offer.
    pub fn offered(&self, db: &Database, origin: &str) -> Result<bool, PasskeyError> {
        match RelyingParty::from_origin(origin) {
            Some(party) => Ok(store::any_for(db, party.id())?),
            None => Ok(false),
        }
    }

    pub fn start_sign_in(
        &self,
        origin: &str,
    ) -> Result<Started<CredentialRequestOptions>, PasskeyError> {
        let party = supported(origin)?;
        let (options, pending) = party.webauthn()?.start_discoverable_authentication()?;
        let ceremony = self.0.sign_ins.put(
            self.0.random.as_ref(),
            unix(self.0.clock.now()),
            origin,
            pending,
        )?;
        Ok(Started { ceremony, options })
    }

    // Checks the answer to a started sign-in and stores what the
    // authenticator reported. The caller opens the session.
    pub fn finish_sign_in(
        &self,
        db: &Database,
        origin: &str,
        ceremony: &str,
        credential: &PublicKeyCredential,
    ) -> Result<SignedIn, PasskeyError> {
        let party = supported(origin)?;
        let now = unix(self.0.clock.now());
        let pending = self
            .0
            .sign_ins
            .take(now, origin, ceremony)
            .ok_or(PasskeyRefusal::CeremonyExpired)?;
        let webauthn = party.webauthn()?;
        let (user_handle, credential_id) =
            webauthn.identify_discoverable_authentication(credential)?;

        let _finishing = self
            .0
            .finishing
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // A passkey of another host, or another account's answer, is as
        // unknown as one never added.
        let known = store::by_credential(db, credential_id)?
            .filter(|known| {
                known.rp_id == party.id() && known.user_handle == user_handle.as_bytes()
            })
            .ok_or(WebauthnError::CredentialNotFound)?;
        let mut passkey = known.passkey;
        let result = webauthn.finish_discoverable_authentication(
            credential,
            pending,
            &[DiscoverableKey::from(&passkey)],
        )?;
        passkey
            .update_credential(&result)
            .ok_or(WebauthnError::CredentialNotFound)?;
        if !store::update_after_sign_in(db, known.id, &passkey, now)? {
            return Err(WebauthnError::CredentialNotFound.into());
        }
        Ok(SignedIn {
            passkey_id: known.id,
        })
    }

    pub fn start_registration(
        &self,
        db: &Database,
        origin: &str,
    ) -> Result<Started<CredentialCreationOptions>, PasskeyError> {
        let party = supported(origin)?;
        let login = db
            .get_auth_credentials()?
            .ok_or(PasskeyRefusal::NotAvailable)?;
        if store::count(db)? >= MAX_PASSKEYS {
            return Err(PasskeyRefusal::TooMany.into());
        }
        // The passkeys of one host belong to one account there, so an
        // authenticator shows one login however many were added.
        let existing = store::for_registration(db, party.id())?;
        let user_handle = match existing
            .iter()
            .find_map(|known| Uuid::from_slice(&known.user_handle).ok())
        {
            Some(handle) => handle,
            None => {
                let mut bytes = [0u8; 16];
                self.0.random.fill(&mut bytes)?;
                uuid::Builder::from_random_bytes(bytes).into_uuid()
            }
        };
        let (options, pending) = party.webauthn()?.start_passkey_registration(
            user_handle,
            &login.username,
            &login.username,
            Some(
                existing
                    .into_iter()
                    .map(|known| known.credential_id)
                    .collect(),
            ),
        )?;
        let ceremony = self.0.registrations.put(
            self.0.random.as_ref(),
            unix(self.0.clock.now()),
            origin,
            Registration {
                user_handle,
                pending,
            },
        )?;
        Ok(Started { ceremony, options })
    }

    pub fn finish_registration(
        &self,
        db: &Database,
        origin: &str,
        ceremony: &str,
        credential: &RegisterPublicKeyCredential,
        name: &str,
    ) -> Result<StoredPasskey, PasskeyError> {
        let party = supported(origin)?;
        // Checked first, so a name that does not hold costs no ceremony.
        let name = checked_name(name)?;
        let now = unix(self.0.clock.now());
        let Registration {
            user_handle,
            pending,
        } = self
            .0
            .registrations
            .take(now, origin, ceremony)
            .ok_or(PasskeyRefusal::CeremonyExpired)?;
        let passkey: Passkey = party
            .webauthn()?
            .finish_passkey_registration(credential, &pending)?;
        store::insert(
            db,
            NewPasskey {
                name,
                rp_id: party.id().to_string(),
                user_handle: user_handle.as_bytes().to_vec(),
                passkey,
                now,
            },
        )
    }

    // Newest first.
    pub fn list(
        &self,
        db: &Database,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<StoredPasskey>, PasskeyError> {
        Ok(store::list(db, limit, offset)?)
    }

    pub fn count(&self, db: &Database) -> Result<u32, PasskeyError> {
        Ok(store::count(db)?)
    }

    pub fn rename(
        &self,
        db: &Database,
        id: i64,
        name: &str,
    ) -> Result<StoredPasskey, PasskeyError> {
        let name = checked_name(name)?;
        Ok(store::rename(db, id, &name)?.ok_or(PasskeyRefusal::NotFound)?)
    }

    // False when there was no such passkey. Sessions it signed in go on.
    pub fn remove(&self, db: &Database, id: i64) -> Result<bool, PasskeyError> {
        Ok(store::delete(db, id)?)
    }
}

fn supported(origin: &str) -> Result<RelyingParty, PasskeyRefusal> {
    RelyingParty::from_origin(origin).ok_or(PasskeyRefusal::OriginUnsupported)
}

fn checked_name(name: &str) -> Result<String, PasskeyRefusal> {
    let name = name.trim();
    if name.is_empty()
        || name.chars().count() > MAX_NAME_CHARS
        || name.chars().any(char::is_control)
    {
        return Err(PasskeyRefusal::NameInvalid);
    }
    Ok(name.to_string())
}
