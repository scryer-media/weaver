// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_disk::store::{Cause, Disk, Location};

use super::fault::KeyStoreFault;
use super::keystore::{KeySource, KeyStore};

const DOCKER_SECRET_PATH: &str = "/run/secrets/weaver_encryption_key";

pub struct DockerSecret;

impl KeyStore for DockerSecret {
    fn get_key(&self) -> Result<Option<String>, KeyStoreFault> {
        match Disk::local().read_to_string_blocking(&Location::local(DOCKER_SECRET_PATH)) {
            Ok(contents) => {
                let trimmed = contents.trim().to_string();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(trimmed))
                }
            }
            Err(e) if e.cause() == Cause::NotFound => Ok(None),
            Err(e) => Err(KeyStoreFault::Secret {
                path: DOCKER_SECRET_PATH,
                error: e,
            }),
        }
    }

    fn delete_key(&self) -> Result<(), KeyStoreFault> {
        Err(KeyStoreFault::SecretReadOnly)
    }

    fn name(&self) -> KeySource {
        KeySource::DockerSecret
    }
}
