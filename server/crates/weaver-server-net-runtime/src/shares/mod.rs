// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod dial;
pub mod discovery;
pub mod listing;
pub mod outcome;
pub mod persistence;
pub mod probe;
pub use dial::{RoutedConnector, SHARE_CONNECTIONS, ShareConnector, ShareRouteDial, connect_share};
pub use listing::{MAX_LISTED_SHARES, RoutedLister, ShareHost, ShareLister, list_host_shares};
pub use outcome::{About, ProtocolFault, SendFailure, SendOutcome};
pub use persistence::{SavedShare, ShareStoreError, SharesPersistenceQueries};
pub use probe::{ShareTestRefused, test_share};
// The library's names a caller of `connect_share` meets.
pub use smb_share::{
    Checkpoint, Command, DialRefused, EntryKind, NamePolicy, NameRefused, Share, ShareDial,
    ShareError, ShareName, SharePath, ShareTarget, Space, Upload, UploadOptions, Verify,
};
#[cfg(any(test, feature = "test-support"))]
pub use smb_share::{MemoryShare, VerifyFailure};
pub use weaver_server_net::shares::{DEFAULT_SMB_PORT, ShareConfig, ShareInvalid, model};
