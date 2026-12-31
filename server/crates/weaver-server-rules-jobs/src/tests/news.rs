// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A post under way: a news server on loopback that holds back the reply to
// one article, and the posting service over it on a runtime of its own, whose
// clock runs while a test's stands still.

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex};

use tokio::runtime::Runtime;
use weaver_server_composition::Database;
use weaver_server_composition::proxies::ProxyRuntime;
use weaver_server_composition::servers::ServerConfig;
use weaver_server_composition::servers::persistence::ServersPersistenceQueries;
use weaver_server_composition::servers::transfer_policy::ServerTransferPolicyRegistry;
use weaver_server_orchestration::runtime::reload::{nntp_client, nntp_server_pool_configs};
use weaver_server_posting::{CreateRequest, PostingEnv, PostingService};
use weaver_server_posting_store::{PostingSettings, RecoverySetting};
use weaver_server_torrent_create::{TorrentCreateEnv, TorrentCreateService};

use crate::Uploads;

const ARTICLE_BYTES: u64 = 64 << 10;
/// The articles of the post `Posting::start` makes.
pub const ARTICLES: u64 = 10;

#[derive(Default)]
struct Posts {
    taken: u64,
    // The post whose reply waits.
    hold_at: Option<u64>,
    holding: Option<u64>,
}

type Held = Arc<(Mutex<Posts>, Condvar)>;

fn listen(held: &Held) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let held = Arc::clone(held);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let held = Arc::clone(&held);
            std::thread::spawn(move || serve(stream, &held));
        }
    });
    port
}

// Ends when the client goes.
fn serve(stream: TcpStream, held: &(Mutex<Posts>, Condvar)) -> Option<()> {
    let mut writer = stream.try_clone().ok()?;
    let mut reader = BufReader::new(stream);
    writer.write_all(b"200 posting allowed\r\n").ok()?;
    let mut line = Vec::new();
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line).ok()? == 0 {
            return None;
        }
        let command = String::from_utf8_lossy(&line).trim_end().to_uppercase();
        let reply: &[u8] = match command.as_str() {
            "CAPABILITIES" => b"101 Capability list:\r\nVERSION 2\r\nREADER\r\nPOST\r\n.\r\n",
            "MODE READER" => b"200 reader\r\n",
            "POST" => {
                writer.write_all(b"340 send article\r\n").ok()?;
                while line != b".\r\n" {
                    line.clear();
                    if reader.read_until(b'\n', &mut line).ok()? == 0 {
                        return None;
                    }
                }
                let (lock, moved) = held;
                let mut posts = lock.lock().unwrap();
                posts.taken += 1;
                let this = posts.taken;
                while posts.hold_at == Some(this) {
                    posts.holding = Some(this);
                    moved.notify_all();
                    posts = moved.wait(posts).unwrap();
                }
                b"240 article posted\r\n"
            }
            _ => b"500 unknown command\r\n",
        };
        writer.write_all(reply).ok()?;
    }
}

/// A job of `ARTICLES` articles, posting.
pub struct Posting {
    pub uploads: Uploads,
    pub job: u64,
    held: Held,
    // Taken when dropped, which may be on another runtime.
    runtime: Option<Runtime>,
    _dir: tempfile::TempDir,
}

impl Drop for Posting {
    fn drop(&mut self) {
        self.hold(None);
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

fn server(port: u16) -> ServerConfig {
    ServerConfig {
        id: 1,
        host: "127.0.0.1".to_owned(),
        port,
        tls: false,
        username: None,
        password: None,
        connections: 1,
        active: true,
        supports_pipelining: false,
        pipelining_depth: None,
        tls_name_mismatch_certificate_der: None,
        posting_allowed: true,
        priority: 0,
        backfill: false,
        retention_days: 0,
        max_download_speed: 0,
        download_quota: Default::default(),
        tls_ca_cert: None,
    }
}

impl Posting {
    /// A post in `db`, once the reply to its `held`th article is held back.
    pub async fn start(db: &Database, held: u64) -> Self {
        let posts = Held::default();
        posts.0.lock().unwrap().hold_at = Some(held);
        let port = listen(&posts);
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a.bin");
        std::fs::write(&file, vec![7; (ARTICLES * ARTICLE_BYTES) as usize]).unwrap();
        let request = CreateRequest {
            name: "a post".to_owned(),
            base_dir: dir.path().to_path_buf(),
            inputs: vec![file],
            overrides: PostingSettings {
                groups: Some(vec!["alt.binaries.test".to_owned()]),
                from: Some("poster <poster@example.invalid>".to_owned()),
                article_bytes: Some(ARTICLE_BYTES),
                check: Some(false),
                recovery: Some(RecoverySetting::None),
                ..PostingSettings::default()
            },
            ..CreateRequest::default()
        };
        let env = |client| {
            let folder = dir.path().join("intermediate");
            PostingEnv::new(folder, dir.path().into(), client)
        };

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let made = {
            let servers = [server(port)];
            db.insert_server(&servers[0]).unwrap();
            let policy = ServerTransferPolicyRegistry::new(db.clone(), &servers).unwrap();
            let routes = ProxyRuntime::new(db.clone(), runtime.handle().clone()).unwrap();
            let pools = nntp_server_pool_configs(
                &servers,
                true,
                &routes,
                &policy.transfer_registry(),
                Default::default(),
            )
            .unwrap();
            let client = Arc::new(nntp_client(pools).unwrap());
            // Kept as long as the client its routes serve.
            let env = env(Arc::new(move || {
                let _ = &routes;
                Some(Arc::clone(&client))
            }));
            let mut create = TorrentCreateEnv::new(dir.path().into());
            create.activity = env.activity.clone();
            let db = db.clone();
            runtime.spawn(async move {
                let posting = PostingService::start(db.clone(), env, true).await;
                let creator = TorrentCreateService::start(db, create, None).await;
                let job = posting.create(request).await.unwrap();
                assert_eq!(job.total_articles, ARTICLES);
                let uploads = Uploads {
                    posting,
                    creator: Some(creator),
                };
                (uploads, job.id)
            })
        };
        let (uploads, job) = made.await.unwrap();
        let waited = Arc::clone(&posts);
        tokio::task::spawn_blocking(move || {
            let (lock, moved) = &*waited;
            let mut posts = lock.lock().unwrap();
            while posts.holding != Some(held) {
                posts = moved.wait(posts).unwrap();
            }
        })
        .await
        .unwrap();
        Self {
            uploads,
            job,
            held: posts,
            runtime: Some(runtime),
            _dir: dir,
        }
    }

    /// Lets the reply held back go, and holds back the one to `next`.
    pub fn hold(&self, next: Option<u64>) {
        let (lock, moved) = &*self.held;
        if let Ok(mut posts) = lock.lock() {
            posts.hold_at = next;
        }
        moved.notify_all();
    }
}
