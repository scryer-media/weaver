// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod dial;
pub mod persistence;
pub use dial::{SHARE_CONNECTIONS, ShareRouteDial, connect_share};
pub use persistence::{ShareStoreError, SharesPersistenceQueries};
// The library's names a caller of `connect_share` meets.
pub use smb_share::{DialRefused, Share, ShareDial, ShareError, ShareTarget};
pub use weaver_server_net::shares::{DEFAULT_SMB_PORT, ShareConfig, ShareInvalid, model};
