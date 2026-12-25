// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why the instance's encryption key is not read, kept, or taken from a
// backup, by cause.

use std::path::PathBuf;

use weaver_server_disk::store::DiskError;

use crate::persistence::store_fault::Source;

// Why text is not an encryption key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KeyFault {
    #[error("invalid base64: {0}")]
    NotBase64(base64::DecodeError),
    #[error("encryption key must be exactly 32 bytes, got {0}")]
    Length(usize),
}

// What a store was asked to do with its key when it failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyFileAct {
    Read,
    Create,
    Persist,
    Delete,
}

impl std::fmt::Display for KeyFileAct {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Read => "read",
            Self::Create => "create",
            Self::Persist => "persist",
            Self::Delete => "delete",
        })
    }
}

// The step of replacing the key file that failed before the rename.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyStageStep {
    Stage,
    Protect,
    Write,
}

impl std::fmt::Display for KeyStageStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Stage => "stage encryption key",
            Self::Protect => "protect staged encryption key",
            Self::Write => "write staged encryption key",
        })
    }
}

// What the operating system's credential store was asked to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialStoreAct {
    Open,
    Any,
    Store,
    StoreRestored,
    Replace,
    Delete,
}

// Why the store that keeps the key failed, by cause.
#[derive(Debug, thiserror::Error)]
pub enum KeyStoreFault {
    #[error("failed to {act} key file at {}: {error}", .path.display())]
    File {
        act: KeyFileAct,
        path: PathBuf,
        error: DiskError,
    },
    #[error("failed to create key directory at {}: {error}", .path.display())]
    Directory { path: PathBuf, error: DiskError },
    #[error("key file at {} is empty", .0.display())]
    FileEmpty(PathBuf),
    #[error("failed to {step}: {error}")]
    Staged {
        step: KeyStageStep,
        error: std::io::Error,
    },
    #[error("failed to replace encryption key: {0}")]
    NotReplaced(std::io::Error),
    #[error("failed to sync encryption key directory: {0}")]
    NotSynced(DiskError),
    #[error("failed to read Docker secret at {path}: {error}")]
    Secret {
        path: &'static str,
        error: DiskError,
    },
    #[error("Docker secrets are read-only")]
    SecretReadOnly,
    #[error("{}", keychain_words(*act, error))]
    Keychain {
        act: CredentialStoreAct,
        error: Source,
    },
    #[error("keychain entry is not valid UTF-8: {0}")]
    KeychainNotText(std::string::FromUtf8Error),
    #[error("macOS Keychain entry appeared concurrently but is empty")]
    KeychainEmpty,
    #[error("{}", credential_manager_words(*act, error))]
    CredentialManager {
        act: CredentialStoreAct,
        error: Source,
    },
    #[error("Windows Credential Manager encryption-key entry is empty")]
    CredentialManagerEmpty,
    #[error("Windows Credential Manager did not retain the encryption key")]
    CredentialManagerNotKept,
    #[error("failed to create Windows encryption-key mutex: {0}")]
    MutexNotMade(std::io::Error),
    #[error("failed to acquire Windows encryption-key mutex: wait result {0}")]
    MutexNotTaken(u32),
}

fn keychain_words(act: CredentialStoreAct, error: &Source) -> String {
    match act {
        CredentialStoreAct::Open => format!("failed to open the default macOS Keychain: {error}"),
        CredentialStoreAct::Any => format!("macOS Keychain error: {error}"),
        CredentialStoreAct::Store => format!("failed to store key in the macOS Keychain: {error}"),
        CredentialStoreAct::StoreRestored => {
            format!("failed to store restored key in macOS Keychain: {error}")
        }
        CredentialStoreAct::Replace => format!("failed to replace key in macOS Keychain: {error}"),
        CredentialStoreAct::Delete => format!("failed to delete key from macOS Keychain: {error}"),
    }
}

fn credential_manager_words(act: CredentialStoreAct, error: &Source) -> String {
    match act {
        CredentialStoreAct::Open => format!("failed to create credential entry: {error}"),
        CredentialStoreAct::Any => format!("Windows Credential Manager error: {error}"),
        CredentialStoreAct::Store | CredentialStoreAct::StoreRestored => {
            format!("failed to store key in Windows Credential Manager: {error}")
        }
        CredentialStoreAct::Replace => {
            format!("failed to replace key in Windows Credential Manager: {error}")
        }
        CredentialStoreAct::Delete => {
            format!("failed to delete key from Windows Credential Manager: {error}")
        }
    }
}

// Why there is no encryption key to start with, by cause. `store` names the
// store as the operator knows it.
#[derive(Debug, thiserror::Error)]
pub enum MasterKeyFault {
    #[error("invalid WEAVER_ENCRYPTION_KEY: {0}")]
    Variable(KeyFault),
    #[error("invalid key in {store}: {error}")]
    Stored {
        store: &'static str,
        error: KeyFault,
    },
    #[error("failed to read encryption key from {store}: {error}")]
    Unread {
        store: &'static str,
        error: KeyStoreFault,
    },
    // Secrets are stored under a key no store has any more.
    #[error(
        "encrypted credentials exist but no encryption key is available; refusing to generate a replacement key"
    )]
    Lost,
    #[error("invalid generated key in {store}: {error}")]
    Generated {
        store: &'static str,
        error: KeyFault,
    },
    #[error("failed to persist generated encryption key in {store}: {error}")]
    NotPersisted {
        store: &'static str,
        error: KeyStoreFault,
    },
}

// Why a backup's key is not taken as the instance's, by cause.
#[derive(Debug, thiserror::Error)]
pub enum RestoreKeyFault {
    #[error("{0}")]
    Key(#[from] KeyFault),
    #[error("{0}")]
    Store(#[from] KeyStoreFault),
    #[error("WEAVER_ENCRYPTION_KEY does not match the backup key")]
    VariableDiffers,
    #[error("{0} does not match the backup key")]
    StoreDiffers(&'static str),
    #[error("{0} is externally managed and does not match")]
    StoreExternal(&'static str),
    #[error("no persistent Weaver-managed encryption keystore is available")]
    NoStore,
}
