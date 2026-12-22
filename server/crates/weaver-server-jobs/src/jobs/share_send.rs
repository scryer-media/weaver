// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A finished job's way to an SMB share: where its files end up, why a send
// waits, and what a restart goes on from.

use serde::{Deserialize, Serialize};

// Where on an SMB share a sent job's files are. The host and the share's
// name are copies, so they read the same after the share is deleted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputShare {
    pub share_id: u32,
    pub host: String,
    pub share: String,
    // The job's folder, relative to the share and "/"-separated.
    pub path: String,
}

// What a send waits for. The job keeps its files and its place on the share
// and goes on once it passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SendWait {
    // The server does not answer, or the connection to it was lost.
    ShareUnreachable,
    // The route the share is reached on is down.
    RouteDown,
    // The share has no room for what is left to send.
    ShareFull,
    // The account's quota on the share is used up.
    QuotaFull,
    // Something else on the server holds a file the send needs.
    ShareBusy,
}

// The most a stored checkpoint may take.
pub const SEND_CHECKPOINT_MAX_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("an upload checkpoint of {len} bytes is larger than {SEND_CHECKPOINT_MAX_BYTES}")]
pub struct SendCheckpointTooLarge {
    pub len: usize,
}

// Where the upload of one file stands, as the share library encodes it.
// Opaque here, and never larger than `SEND_CHECKPOINT_MAX_BYTES`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendCheckpoint(Vec<u8>);

impl SendCheckpoint {
    pub fn new(bytes: Vec<u8>) -> Result<Self, SendCheckpointTooLarge> {
        if bytes.len() > SEND_CHECKPOINT_MAX_BYTES {
            return Err(SendCheckpointTooLarge { len: bytes.len() });
        }
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

// The file a send was in the middle of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendingFile {
    // Relative to the job's folder and "/"-separated.
    pub rel: String,
    // `None` for one with nothing to resume from: it is sent from its start.
    pub checkpoint: Option<SendCheckpoint>,
}

// A job's row while it is being sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareSendRow {
    pub share_id: u32,
    // The folder this send made on the share, relative to the share.
    pub dest_dir: String,
    // `None` between files.
    pub file: Option<SendingFile>,
    // Every file is on the share: what is left is the local copy and the
    // job's history entry.
    pub sent: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_checkpoint_past_its_bound_is_refused() {
        let most = SendCheckpoint::new(vec![7; SEND_CHECKPOINT_MAX_BYTES]).unwrap();
        assert_eq!(most.as_bytes().len(), SEND_CHECKPOINT_MAX_BYTES);
        assert_eq!(
            SendCheckpoint::new(vec![7; SEND_CHECKPOINT_MAX_BYTES + 1]),
            Err(SendCheckpointTooLarge {
                len: SEND_CHECKPOINT_MAX_BYTES + 1
            })
        );
    }
}
