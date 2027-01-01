// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

const ARGON2_M_COST: u32 = 19 * 1024;
const ARGON2_T_COST: u32 = 2;
const ARGON2_P_COST: u32 = 1;
const ARGON2_OUTPUT_LEN: usize = 32;
const ARGON2_SALT_LEN: usize = 16;

fn pinned_argon2() -> argon2::Argon2<'static> {
    let params = argon2::Params::new(
        ARGON2_M_COST,
        ARGON2_T_COST,
        ARGON2_P_COST,
        Some(ARGON2_OUTPUT_LEN),
    )
    .expect("pinned argon2 parameters must be valid");
    argon2::Argon2::new(argon2::Algorithm::Argon2id, argon2::Version::V0x13, params)
}

// The fewest characters a login password may have.
pub const MIN_PASSWORD_CHARS: usize = 8;

// Why a password was not made into a stored hash.
#[derive(Debug, thiserror::Error)]
pub enum PasswordError {
    #[error("password must be at least {MIN_PASSWORD_CHARS} characters")]
    TooShort,
    #[error("salt generation failed: {0}")]
    Salt(getrandom::Error),
    #[error("argon2 hash failed: {0}")]
    Hash(argon2::password_hash::Error),
}

// Refuse a password too short to become the login password. The login rate
// limiter slows guessing, but it cannot make a two-letter password safe.
pub fn check_password_length(password: &str) -> Result<(), PasswordError> {
    if password.chars().count() < MIN_PASSWORD_CHARS {
        return Err(PasswordError::TooShort);
    }
    Ok(())
}

pub fn hash_password(password: &str) -> Result<String, PasswordError> {
    use argon2::password_hash::PasswordHasher;
    // Salt bytes come straight from `getrandom` (already a direct dependency)
    // rather than `password_hash::rand_core::OsRng`: that re-export only
    // compiles when some other crate in the build graph happens to enable
    // `rand_core/getrandom`, which held for workspace builds but broke
    // standalone `-p weaver-server-core` builds after the 2026-08 dep bumps.
    let mut salt_bytes = [0u8; ARGON2_SALT_LEN];
    getrandom::fill(&mut salt_bytes).map_err(PasswordError::Salt)?;
    pinned_argon2()
        .hash_password_with_salt(password.as_bytes(), &salt_bytes)
        .map(|hash| hash.to_string())
        .map_err(PasswordError::Hash)
}

fn is_argon2_hash(hash: &str) -> bool {
    hash.starts_with("$argon2")
}

pub fn verify_password(password: &str, hash: &str) -> bool {
    use argon2::password_hash::PasswordVerifier;
    if is_argon2_hash(hash) {
        pinned_argon2()
            .verify_password(password.as_bytes(), hash)
            .is_ok()
    } else {
        false
    }
}

#[cfg(test)]
mod tests;
