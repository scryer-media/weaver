// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use sha2::{Digest, Sha256};

pub fn certificate_fingerprint(der: Option<&[u8]>) -> Option<String> {
    der.map(|der| {
        let digest = Sha256::digest(der);
        digest
            .iter()
            .map(|byte| format!("{byte:02X}"))
            .collect::<Vec<_>>()
            .join(":")
    })
}
