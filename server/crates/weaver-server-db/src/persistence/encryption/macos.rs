// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::fault::{CredentialStoreAct, KeyStoreFault};
use super::keystore::{KeySource, KeyStore};

const SERVICE: &str = if cfg!(debug_assertions) {
    "media.weaver.app.dev"
} else {
    "media.weaver.app"
};
const ACCOUNT: &str = "encryption-master-key";

pub struct MacOSKeychain {
    service: String,
    account: String,
}

impl MacOSKeychain {
    pub fn new() -> Self {
        Self {
            service: SERVICE.to_string(),
            account: ACCOUNT.to_string(),
        }
    }

    #[cfg(test)]
    fn with_identifiers(service: String, account: String) -> Self {
        Self { service, account }
    }

    fn keychain() -> Result<security_framework::os::macos::keychain::SecKeychain, KeyStoreFault> {
        security_framework::os::macos::keychain::SecKeychain::default()
            .map_err(|e| failed(CredentialStoreAct::Open, e))
    }
}

fn failed(act: CredentialStoreAct, error: security_framework::base::Error) -> KeyStoreFault {
    KeyStoreFault::Keychain {
        act,
        error: Box::new(error),
    }
}

impl KeyStore for MacOSKeychain {
    fn get_key(&self) -> Result<Option<String>, KeyStoreFault> {
        match Self::keychain()?.find_generic_password(&self.service, &self.account) {
            Ok((password, _item)) => {
                let key = String::from_utf8(password.as_ref().to_vec())
                    .map_err(KeyStoreFault::KeychainNotText)?;
                let trimmed = key.trim().to_string();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(trimmed))
                }
            }
            Err(e) if e.code() == security_framework_sys::base::errSecItemNotFound => Ok(None),
            Err(e) => Err(failed(CredentialStoreAct::Any, e)),
        }
    }

    fn create_key_if_absent(&self, key: &str) -> Result<Option<String>, KeyStoreFault> {
        if let Some(existing) = self.get_key()? {
            return Ok(Some(existing));
        }

        let keychain = Self::keychain()?;
        match keychain.add_generic_password(&self.service, &self.account, key.as_bytes()) {
            Ok(()) => Ok(Some(key.to_string())),
            Err(e) if e.code() == security_framework_sys::base::errSecDuplicateItem => self
                .get_key()?
                .map(Some)
                .ok_or(KeyStoreFault::KeychainEmpty),
            Err(e) => Err(failed(CredentialStoreAct::Store, e)),
        }
    }

    fn replace_key(&self, key: &str) -> Result<bool, KeyStoreFault> {
        let keychain = Self::keychain()?;
        match keychain.find_generic_password(&self.service, &self.account) {
            Ok((_password, mut item)) => item
                .set_password(key.as_bytes())
                .map(|()| true)
                .map_err(|error| failed(CredentialStoreAct::Replace, error)),
            Err(error) if error.code() == security_framework_sys::base::errSecItemNotFound => {
                keychain
                    .add_generic_password(&self.service, &self.account, key.as_bytes())
                    .map(|()| true)
                    .map_err(|error| failed(CredentialStoreAct::StoreRestored, error))
            }
            Err(error) => Err(failed(CredentialStoreAct::Any, error)),
        }
    }

    fn can_replace(&self) -> bool {
        true
    }

    fn delete_key(&self) -> Result<(), KeyStoreFault> {
        match Self::keychain()?.find_generic_password(&self.service, &self.account) {
            Ok((_password, item)) => {
                item.delete();
                Ok(())
            }
            Err(e) if e.code() == security_framework_sys::base::errSecItemNotFound => Ok(()),
            Err(e) => Err(failed(CredentialStoreAct::Delete, e)),
        }
    }

    fn name(&self) -> KeySource {
        KeySource::MacosKeychain
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::encryption::EncryptionKey;
    use std::mem::DropGuard;

    #[test]
    fn manual_keychain_round_trip_is_opt_in() {
        // A real Keychain round trip can prompt for the login password when the
        // test binary's signature changes. Keep automated tests non-interactive;
        // developers can still exercise this path explicitly when needed.
        if std::env::var("WEAVER_MANUAL_KEYCHAIN_TEST").ok().as_deref() != Some("1") {
            return;
        }

        let account = format!("key-test-{}", std::process::id());
        let store = MacOSKeychain::with_identifiers("weaver-test".into(), account);
        let _cleanup = DropGuard::new((), |()| {
            let _ = store.delete_key();
        });
        let first = EncryptionKey::generate().to_base64();
        let second = EncryptionKey::generate().to_base64();
        let restored = EncryptionKey::generate().to_base64();

        assert_eq!(
            store.create_key_if_absent(&first).unwrap().as_deref(),
            Some(first.as_str())
        );
        assert_eq!(
            store.create_key_if_absent(&second).unwrap().as_deref(),
            Some(first.as_str())
        );
        assert_eq!(store.get_key().unwrap().as_deref(), Some(first.as_str()));
        assert!(store.replace_key(&restored).unwrap());
        assert_eq!(store.get_key().unwrap().as_deref(), Some(restored.as_str()));
    }
}
