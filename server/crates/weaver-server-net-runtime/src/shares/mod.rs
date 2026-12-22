// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod dial;
pub mod outcome;
pub mod persistence;
pub use dial::{SHARE_CONNECTIONS, ShareRouteDial, connect_share};
pub use outcome::{ProtocolFault, SendFailure, SendOutcome};
pub use persistence::{SavedShare, ShareStoreError, SharesPersistenceQueries};
// The library's names a caller of `connect_share` meets.
pub use smb_share::{
    Checkpoint, Command, DialRefused, EntryKind, NamePolicy, NameRefused, Share, ShareDial,
    ShareError, ShareName, SharePath, ShareTarget, Space, Upload, UploadOptions, Verify,
};
#[cfg(any(test, feature = "test-support"))]
pub use smb_share::{MemoryShare, VerifyFailure};
pub use weaver_server_net::shares::{DEFAULT_SMB_PORT, ShareConfig, ShareInvalid, model};
