// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One-time codes at password sign-in: turning them on and off, checking a
// code, and the recovery codes that stand in for one.
//
// Every function here waits on the database: call them off the async runtime.
// No secret or code reaches an error, a log line or `Debug` output.

mod store;

use std::sync::Arc;

pub use scryer_media_auth::Secret;
use scryer_media_auth::otp::{OtpError, OtpSecret, Profile, RecoveryCode};
use scryer_media_auth::{OsRandom, RandomSource};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::refusal_code::OneTimeCodesCode;

use super::clock::{Clock, SystemClock, unix};
use super::repository::AuthRepositoryQueries;
use store::StoredCode;

pub(super) use store::delete_all;

// The name an authenticator app shows next to the login.
const ISSUER: &str = "Weaver";
const SECRET_BYTES: usize = 20;
// How many time steps a code may be early or late.
const DRIFT_STEPS: u32 = 1;
pub const RECOVERY_CODES: usize = 10;
const RECOVERY_CODE_BYTES: usize = 16;

// Why a change to one-time codes was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OneTimeCodeRefusal {
    AlreadyOn,
    // Nothing waits for a confirming code.
    NotStarted,
    NotOn,
    CodeInvalid,
    // There is no login to protect.
    LoginNotSet,
}

impl OneTimeCodeRefusal {
    // The API code.
    pub const fn code(self) -> OneTimeCodesCode {
        match self {
            Self::AlreadyOn => OneTimeCodesCode::AlreadyOn,
            Self::NotStarted => OneTimeCodesCode::NotStarted,
            Self::NotOn => OneTimeCodesCode::NotOn,
            Self::CodeInvalid => OneTimeCodesCode::CodeInvalid,
            Self::LoginNotSet => OneTimeCodesCode::LoginNotSet,
        }
    }

    pub const fn message(self) -> &'static str {
        match self {
            Self::AlreadyOn => "one-time codes are already on",
            Self::NotStarted => "turning on one-time codes has not been started",
            Self::NotOn => "one-time codes are off",
            Self::CodeInvalid => "the one-time code is not valid",
            Self::LoginNotSet => "one-time codes need a login",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum OneTimeCodeError {
    #[error("{}", .0.message())]
    Refused(OneTimeCodeRefusal),
    #[error("the system random source is unavailable")]
    Random,
    // The stored secret does not open or does not read. No code can be
    // checked until the login is reset.
    #[error("the stored one-time code secret cannot be read")]
    SecretUnreadable,
    #[error(transparent)]
    Storage(#[from] StateError),
}

impl From<OneTimeCodeRefusal> for OneTimeCodeError {
    fn from(refusal: OneTimeCodeRefusal) -> Self {
        Self::Refused(refusal)
    }
}

// One-time codes as the operator's settings show them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OneTimeCodesOn {
    pub since: i64,
    pub recovery_codes_left: u32,
}

// What an authenticator app takes, shown once.
pub struct Enrolment {
    pub authenticator_url: Secret,
    pub secret: Secret,
}

// What a right password still needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeCheck {
    // One-time codes are off.
    NotNeeded,
    // They are on and none was sent.
    Missing,
    // The code was right and is now used.
    Accepted,
    Refused,
}

#[derive(Clone)]
pub struct OneTimeCodes {
    clock: Arc<dyn Clock>,
    random: Arc<dyn RandomSource>,
}

impl Default for OneTimeCodes {
    fn default() -> Self {
        Self::new(Arc::new(SystemClock), Arc::new(OsRandom))
    }
}

impl OneTimeCodes {
    pub fn new(clock: Arc<dyn Clock>, random: Arc<dyn RandomSource>) -> Self {
        Self { clock, random }
    }

    // `None` while they are off, a started enrolment included.
    pub fn status(&self, db: &Database) -> Result<Option<OneTimeCodesOn>, OneTimeCodeError> {
        Ok(store::status(db)?)
    }

    // Makes a new secret that waits for a confirming code. A second start
    // replaces the first.
    pub fn start(&self, db: &Database) -> Result<Enrolment, OneTimeCodeError> {
        let login = db
            .get_auth_credentials()?
            .ok_or(OneTimeCodeRefusal::LoginNotSet)?;
        let profile = Profile::DEFAULT;
        let secret = OtpSecret::generate(self.random.as_ref(), SECRET_BYTES).map_err(drawn)?;
        let text = secret.to_base32();
        if !store::put_pending(db, &profile, &text)? {
            return Err(OneTimeCodeRefusal::AlreadyOn.into());
        }
        Ok(Enrolment {
            authenticator_url: profile.authenticator_url(ISSUER, &login.username, &secret),
            secret: text,
        })
    }

    // Turns one-time codes on with a code of the started secret, and returns
    // the recovery codes, which cannot be shown again. The confirming code is
    // used up.
    pub fn confirm(&self, db: &Database, code: &str) -> Result<Vec<Secret>, OneTimeCodeError> {
        let stored = store::read(db)?.ok_or(OneTimeCodeRefusal::NotStarted)?;
        if stored.confirmed {
            return Err(OneTimeCodeRefusal::AlreadyOn.into());
        }
        let step = self
            .matching_step(&stored, code)?
            .ok_or(OneTimeCodeRefusal::CodeInvalid)?;
        let codes = self.recovery_codes()?;
        if !store::confirm(db, &stored, unix(self.clock.now()), step, &codes)? {
            return Err(OneTimeCodeRefusal::NotStarted.into());
        }
        Ok(codes.iter().map(RecoveryCode::grouped).collect())
    }

    // Replaces every recovery code, used or not.
    pub fn regenerate_recovery_codes(
        &self,
        db: &Database,
    ) -> Result<Vec<Secret>, OneTimeCodeError> {
        let codes = self.recovery_codes()?;
        if !store::replace_recovery_codes(db, &codes)? {
            return Err(OneTimeCodeRefusal::NotOn.into());
        }
        Ok(codes.iter().map(RecoveryCode::grouped).collect())
    }

    // Deletes the secret, a started one included, and the recovery codes.
    // False when there was nothing to delete.
    pub fn turn_off(&self, db: &Database) -> Result<bool, OneTimeCodeError> {
        Ok(store::turn_off(db)?)
    }

    // Checks the code sent with a right password and uses it up. Call it only
    // once the password is known to be right: the answer tells whether
    // one-time codes are on.
    pub fn check_sign_in(
        &self,
        db: &Database,
        code: Option<&str>,
    ) -> Result<CodeCheck, OneTimeCodeError> {
        let Some(stored) = store::read(db)?.filter(|stored| stored.confirmed) else {
            return Ok(CodeCheck::NotNeeded);
        };
        let Some(code) = code.map(str::trim).filter(|code| !code.is_empty()) else {
            return Ok(CodeCheck::Missing);
        };
        // A one-time code is digits only, a recovery code is far longer.
        let accepted = if code
            .chars()
            .all(|ch| ch.is_ascii_digit() || ch.is_whitespace())
        {
            match self.matching_step(&stored, code)? {
                Some(step) => store::use_step(db, &stored, step)?,
                None => false,
            }
        } else {
            match RecoveryCode::normalize(code, RECOVERY_CODE_BYTES) {
                Ok(code) => store::use_recovery_code(db, &code, unix(self.clock.now()))?,
                Err(_) => false,
            }
        };
        Ok(if accepted {
            CodeCheck::Accepted
        } else {
            CodeCheck::Refused
        })
    }

    fn recovery_codes(&self) -> Result<Vec<RecoveryCode>, OneTimeCodeError> {
        RecoveryCode::generate(self.random.as_ref(), RECOVERY_CODES, RECOVERY_CODE_BYTES)
            .map_err(drawn)
    }

    // The time step `code` belongs to, within the drift allowed around now.
    fn matching_step(
        &self,
        stored: &StoredCode,
        code: &str,
    ) -> Result<Option<i64>, OneTimeCodeError> {
        let Ok(code) = stored.profile.normalize_code(code) else {
            return Ok(None);
        };
        let secret = stored
            .secret
            .as_ref()
            .and_then(|text| OtpSecret::from_base32(text.expose()).ok())
            .ok_or(OneTimeCodeError::SecretUnreadable)?;
        let now = unix(self.clock.now());
        Ok(stored
            .profile
            .matching_step(&secret, &code, now, DRIFT_STEPS)
            .and_then(|step| i64::try_from(step).ok()))
    }
}

// Drawing fails for want of random bytes only.
fn drawn(_: OtpError) -> OneTimeCodeError {
    OneTimeCodeError::Random
}
