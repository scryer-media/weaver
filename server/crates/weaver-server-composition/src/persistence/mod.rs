// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod checkpoint_write;
pub mod connection;
mod domains;
pub use weaver_server_db::persistence::database_target;
pub mod encryption;
pub use weaver_server_db::persistence::error;
use weaver_server_db::persistence::executor;
pub use weaver_server_db::persistence::i2p;
pub(crate) mod maintenance;
pub mod migrations;
pub(crate) mod postgres_migrations;
pub use weaver_server_db::persistence::refusal_code;
pub mod setup;
pub use weaver_server_db::persistence::sql_runtime;
pub(crate) mod sql_services;
pub(crate) mod sqlite_writer;
#[cfg(any(test, feature = "test-support"))]
pub use weaver_server_db::persistence::test_postgres;
pub(crate) mod wal_checkpoint;

pub use connection::ArchiveNews;
pub use connection::Database;
pub(crate) use connection::DatabaseWriterExecutor;
pub use error::{
    ApiKeyStoreFault, ConfirmationStoreFault, LoadError, NetworkStoreFault, Refusal, RefusalReason,
    ScheduleStoreFault, ServerStoreFault, StateError, TorrentStoreFault,
};
pub use setup::{
    EncryptionBootstrapFault, bootstrap_encryption, finish_open_db_and_config, open_database,
    open_db_and_config, resolve_database_paths,
};
pub use weaver_server_db::persistence::wal_checkpoint::WalCheckpointMetricsSnapshot;
pub use weaver_server_db::persistence::write_label::{ReadLabel, WriteLabel};
pub use weaver_server_db::persistence::{ConflictFault, NoRoom, StoreFault, StoreTask};
