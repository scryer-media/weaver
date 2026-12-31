// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Where the statements of the I2P stores run.
//!
//! A pooled connection's socket is driven by the runtime that opened it, so
//! a query awaited on the application's runtime waits on whatever else holds
//! that runtime's workers. A lane given the database runtime sends each
//! statement there, whole, and keeps only a blocking thread waiting on it.

use super::*;
use crate::persistence::{
    ReadLabel, WriteLabel, connection::Database, executor::DatabaseRuntimeWorker,
    sql_runtime::TxFuture,
};
use std::{borrow::Cow, panic::Location};
use tokio::sync::OwnedMutexGuard;

#[derive(Clone)]
pub(super) struct Lane {
    pub(super) db: StoreDatastore,
    // None: the caller is on the database runtime already.
    worker: Option<DatabaseRuntimeWorker>,
    // A sent statement outlives a caller that stops waiting, so the gate it
    // was made under goes with it.
    held: Option<Arc<OwnedMutexGuard<()>>>,
}

enum Access {
    Read,
    Write,
}

impl Lane {
    pub(super) fn here(db: StoreDatastore) -> Self {
        Self {
            db,
            worker: None,
            held: None,
        }
    }

    pub(super) fn dispatched(db: &Database) -> Self {
        Self {
            worker: Some(db.worker().clone()),
            ..Self::here(db.datastore())
        }
    }

    /// The lane whose statements keep `gate` until they have ended.
    pub(super) fn holding(&self, gate: OwnedMutexGuard<()>) -> Self {
        Self {
            held: Some(Arc::new(gate)),
            ..self.clone()
        }
    }

    async fn run<T, Fut>(
        &self,
        access: Access,
        caller: &'static Location<'static>,
        statement: Fut,
    ) -> SqlResult<T>
    where
        T: Send + 'static,
        Fut: Future<Output = SqlResult<T>> + Send + 'static,
    {
        let Some(worker) = self.worker.clone() else {
            return statement.await;
        };
        let held = self.held.clone();
        let statement = async move {
            let _held = held;
            statement.await
        };
        tokio::task::spawn_blocking(move || match access {
            Access::Read => worker.block_on_read(caller, statement),
            Access::Write => worker.block_on(caller, statement),
        })
        .await
        .map_err(StateError::TaskEnded)?
    }

    #[track_caller]
    pub(super) fn fetch_optional(
        &self,
        sql: impl Into<Cow<'static, str>>,
        args: Vec<Arg>,
    ) -> impl Future<Output = SqlResult<Option<SqlRow>>> + Send {
        let (db, sql) = (self.db.clone(), sql.into());
        self.run(Access::Read, Location::caller(), async move {
            Sql::fetch_optional(db.read_exec(), &sql, &args).await
        })
    }

    #[track_caller]
    pub(super) fn fetch_all(
        &self,
        sql: impl Into<Cow<'static, str>>,
        args: Vec<Arg>,
    ) -> impl Future<Output = SqlResult<Vec<SqlRow>>> + Send {
        let (db, sql) = (self.db.clone(), sql.into());
        self.run(Access::Read, Location::caller(), async move {
            Sql::fetch_all(db.read_exec(), &sql, &args).await
        })
    }

    #[track_caller]
    pub(super) fn execute(
        &self,
        sql: impl Into<Cow<'static, str>>,
        args: Vec<Arg>,
    ) -> impl Future<Output = SqlResult<u64>> + Send {
        let (db, sql) = (self.db.clone(), sql.into());
        self.run(Access::Write, Location::caller(), async move {
            Sql::execute(db.write_exec(), &sql, &args).await
        })
    }

    #[track_caller]
    pub(super) fn read_transaction<T, F>(
        &self,
        label: ReadLabel,
        op: F,
    ) -> impl Future<Output = SqlResult<T>> + Send
    where
        T: Send + 'static,
        F: for<'tx, 'db> Fn(&'tx mut SqlTx<'db>) -> TxFuture<'tx, T> + Send + Sync + 'static,
    {
        let db = self.db.clone();
        self.run(Access::Read, Location::caller(), async move {
            Sql::run_read_transaction(&db, label, op).await
        })
    }

    #[track_caller]
    pub(super) fn transaction<T, F>(
        &self,
        label: WriteLabel,
        op: F,
    ) -> impl Future<Output = SqlResult<T>> + Send
    where
        T: Send + 'static,
        F: for<'tx, 'db> Fn(&'tx mut SqlTx<'db>) -> TxFuture<'tx, T> + Send + Sync + 'static,
    {
        let db = self.db.clone();
        self.run(Access::Write, Location::caller(), async move {
            Sql::run_in_transaction(&db, label, op).await
        })
    }

    #[track_caller]
    pub(super) fn durable_transaction<T, F>(
        &self,
        label: WriteLabel,
        op: F,
    ) -> impl Future<Output = SqlResult<T>> + Send
    where
        T: Send + 'static,
        F: for<'tx, 'db> Fn(&'tx mut SqlTx<'db>) -> TxFuture<'tx, T> + Send + Sync + 'static,
    {
        let db = self.db.clone();
        self.run(Access::Write, Location::caller(), async move {
            Sql::run_durable_transaction(&db, label, op).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::database_target::DatabaseTarget;
    use crate::persistence::sqlite_writer::new_writer_gate;
    use tokio::sync::{Mutex, oneshot};

    async fn lane(worker: bool) -> Lane {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let target = DatabaseTarget::SqliteUrl("sqlite::memory:".to_owned());
        Lane {
            worker: worker.then(|| DatabaseRuntimeWorker::start(&target).unwrap()),
            ..Lane::here(StoreDatastore::Sqlite {
                pool,
                writer_gate: new_writer_gate(None),
            })
        }
    }

    async fn on_database_thread(lane: &Lane, access: Access) -> bool {
        lane.run(access, Location::caller(), async {
            Ok(std::thread::current()
                .name()
                .is_some_and(|name| name.starts_with("weaver-sqlite")))
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_dispatched_statement_runs_on_the_database_runtime() {
        let sent = lane(true).await;
        assert!(on_database_thread(&sent, Access::Read).await);
        assert!(on_database_thread(&sent, Access::Write).await);
        let here = lane(false).await;
        assert!(!on_database_thread(&here, Access::Read).await);
        assert!(!on_database_thread(&here, Access::Write).await);

        sent.execute("CREATE TABLE t (n BIGINT NOT NULL)", vec![])
            .await
            .unwrap();
        sent.transaction(WriteLabel::Test, |tx| {
            Box::pin(async move {
                tx.execute("INSERT INTO t (n) VALUES ({})", &[Arg::I64(4)])
                    .await
            })
        })
        .await
        .unwrap();
        let row = sent.fetch_optional("SELECT n FROM t", vec![]).await;
        assert_eq!(row.unwrap().unwrap().i64("n").unwrap(), 4);
    }

    #[tokio::test]
    async fn a_write_keeps_its_gate_when_its_caller_is_dropped() {
        let gate = Arc::new(Mutex::new(()));
        let held = lane(true).await.holding(gate.clone().lock_owned().await);
        let (started, begun) = oneshot::channel();
        let (finish, finished) = oneshot::channel::<()>();
        let caller = tokio::spawn(async move {
            held.run(Access::Write, Location::caller(), async move {
                let _ = started.send(());
                let _ = finished.await;
                Ok(())
            })
            .await
        });
        begun.await.unwrap();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert!(gate.try_lock().is_err());
        finish.send(()).unwrap();
        drop(gate.lock().await);
    }
}
