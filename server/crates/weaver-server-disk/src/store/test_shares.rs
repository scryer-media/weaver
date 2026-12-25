// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A share held in memory, for the tests of the crates above this one.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};

use smb_share::{MemoryShare, NamePolicy, Share, SharePath};
use tokio::runtime::{Builder, Runtime};

use super::{Location, ShareKey, ShareSource, ShareUnavailable, install_shares};

struct Held(HashMap<ShareKey, Share>);

impl ShareSource for Held {
    fn share(&self, key: &ShareKey) -> Result<Share, ShareUnavailable> {
        self.0
            .get(key)
            .map(Share::clone_handle)
            .ok_or(ShareUnavailable::NotConfigured)
    }
}

// What drives the share. It is never dropped: a test may end on a worker,
// where a runtime cannot go.
static THREADS: OnceLock<Runtime> = OnceLock::new();

// The one share the process has, once `installed` gave it.
pub struct TestShare {
    memory: MemoryShare,
    root: Location,
}

impl TestShare {
    // The process's shares become one of `room` bytes. A process takes its
    // shares once, so a test that calls this is one process's only one.
    pub fn installed(room: u64) -> Self {
        let key = ShareKey::new("nas", None, "Media").unwrap();
        let memory = MemoryShare::new(room);
        let threads = THREADS.get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(2)
                .build()
                .unwrap()
        });
        let source = Held(HashMap::from([(key.clone(), memory.share())]));
        install_shares(Arc::new(source), threads.handle().clone()).unwrap();
        Self {
            memory,
            root: Location::share(key, SharePath::root()),
        }
    }

    pub fn root(&self) -> &Location {
        &self.root
    }

    pub fn memory(&self) -> &MemoryShare {
        &self.memory
    }

    // A link at `at` that leads to `to`, each a path from the share's root.
    // `false` when the name is taken or nothing is at `to`.
    pub fn add_link(&self, at: &str, to: &str) -> bool {
        self.memory.add_link(&place(at), &place(to))
    }

    // Everything on the share, by its path from the share's root: a file's
    // bytes, or nothing for a folder or a link.
    pub fn everything(&self) -> BTreeMap<String, Option<Vec<u8>>> {
        let mut found = BTreeMap::new();
        let mut folders = vec![String::new()];
        while let Some(folder) = folders.pop() {
            // A link has neither bytes nor names of its own.
            for name in self.memory.names(&place(&folder)).unwrap_or_default() {
                let at = match folder.is_empty() {
                    true => name.as_str().to_owned(),
                    false => format!("{folder}/{}", name.as_str()),
                };
                let bytes = self.memory.file_bytes(&place(&at));
                if bytes.is_none() {
                    folders.push(at.clone());
                }
                found.insert(at, bytes);
            }
        }
        found
    }
}

fn place(text: &str) -> SharePath {
    match text {
        "" => SharePath::root(),
        text => SharePath::parse(text, NamePolicy::Refuse).unwrap(),
    }
}
