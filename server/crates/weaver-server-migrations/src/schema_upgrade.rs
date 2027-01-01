// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How far a database schema upgrade has got.
//
// Migrations run before Weaver can serve anything, so a long upgrade looks,
// from a browser, exactly like a Weaver that failed to start. Publishing its
// progress lets the binary put a page up in the meantime. Only an upgrade
// publishes: a fresh install has nobody waiting on it. The backup written
// before an upgrade publishes too: it takes as long as the database is large,
// and nothing else answers while it runs.

use std::sync::{Arc, LazyLock};

use tokio::sync::watch;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaUpgrade {
    // No upgrade is being applied.
    Idle,
    // The backup taken before an upgrade is being written.
    BackingUp,
    // `applied` of the `total` pending migrations are in, and `change` says
    // what the one being applied does. One migration may be a single long
    // statement, such as an index built over a large table, that tells nothing
    // of how far it is.
    Running {
        applied: usize,
        total: usize,
        change: Option<Arc<str>>,
    },
}

static PROGRESS: LazyLock<watch::Sender<SchemaUpgrade>> =
    LazyLock::new(|| watch::Sender::new(SchemaUpgrade::Idle));

// Follow schema upgrades in this process, starting from the current state.
pub fn subscribe() -> watch::Receiver<SchemaUpgrade> {
    PROGRESS.subscribe()
}

// One upgrade being published. Dropping it returns the state to idle, so an
// upgrade that fails part way still ends.
pub struct UpgradeProgress {
    sender: &'static watch::Sender<SchemaUpgrade>,
    applied: usize,
    total: usize,
}

impl UpgradeProgress {
    pub fn start(total: usize) -> Self {
        Self::start_on(&PROGRESS, total)
    }

    fn start_on(sender: &'static watch::Sender<SchemaUpgrade>, total: usize) -> Self {
        sender.send_replace(SchemaUpgrade::Running {
            applied: 0,
            total,
            change: None,
        });
        Self {
            sender,
            applied: 0,
            total,
        }
    }

    // The next migration is being applied, which does what `change` says.
    pub fn begin(&self, change: &str) {
        self.publish(Some(change.into()));
    }

    // The migration begun last is in.
    pub fn advance(&mut self) {
        self.applied = (self.applied + 1).min(self.total);
        self.publish(None);
    }

    fn publish(&self, change: Option<Arc<str>>) {
        self.sender.send_replace(SchemaUpgrade::Running {
            applied: self.applied,
            total: self.total,
            change,
        });
    }
}

impl Drop for UpgradeProgress {
    fn drop(&mut self) {
        self.sender.send_replace(SchemaUpgrade::Idle);
    }
}

// The backup before an upgrade being published. Dropping it returns the state
// to idle, whether the backup was written or failed.
pub struct UpgradeBackup {
    sender: &'static watch::Sender<SchemaUpgrade>,
}

impl UpgradeBackup {
    pub fn start() -> Self {
        Self::start_on(&PROGRESS)
    }

    fn start_on(sender: &'static watch::Sender<SchemaUpgrade>) -> Self {
        sender.send_replace(SchemaUpgrade::BackingUp);
        Self { sender }
    }
}

impl Drop for UpgradeBackup {
    fn drop(&mut self) {
        self.sender.send_replace(SchemaUpgrade::Idle);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_upgrade_counts_up_and_ends_idle() {
        // Its own channel: migration tests elsewhere in the crate publish to
        // the process-wide one concurrently.
        let sender = Box::leak(Box::new(watch::Sender::new(SchemaUpgrade::Idle)));
        let receiver = sender.subscribe();
        let mut progress = UpgradeProgress::start_on(sender, 2);
        assert_eq!(
            *receiver.borrow(),
            SchemaUpgrade::Running {
                applied: 0,
                total: 2,
                change: None
            }
        );
        progress.begin("An index");
        assert_eq!(
            *receiver.borrow(),
            SchemaUpgrade::Running {
                applied: 0,
                total: 2,
                change: Some("An index".into())
            }
        );
        progress.advance();
        progress.advance();
        progress.advance();
        assert_eq!(
            *receiver.borrow(),
            SchemaUpgrade::Running {
                applied: 2,
                total: 2,
                change: None
            }
        );
        drop(progress);
        assert_eq!(*receiver.borrow(), SchemaUpgrade::Idle);
    }

    #[test]
    fn a_backup_is_published_until_it_ends() {
        let sender = Box::leak(Box::new(watch::Sender::new(SchemaUpgrade::Idle)));
        let receiver = sender.subscribe();
        let backup = UpgradeBackup::start_on(sender);
        assert_eq!(*receiver.borrow(), SchemaUpgrade::BackingUp);
        drop(backup);
        assert_eq!(*receiver.borrow(), SchemaUpgrade::Idle);
    }
}
