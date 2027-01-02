// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use weaver_server_disk::store::Location;

use weaver_nntp::NntpClient;
use weaver_nntp::pool::ServerId;
use weaver_nntp::pool_fixtures::{
    FixtureServer, pool_client, pool_client_of, port_route, same_route,
};
use weaver_nntp::route_dialer::RouteDialer;
#[cfg(not(windows))]
use weaver_posting::RenameReason;
use weaver_posting::{PostFailureReason, PostHoldCode};
use weaver_server_base::jobs::ids::JobId;
use weaver_server_composition::Database;
use weaver_server_db::persistence::sql_runtime::SqlArg;
use weaver_server_disk::operations::disk::{DiskSpace, StorageCapacity, StorageRoot};
use weaver_server_disk::operations::start_rule::StartRule;
use weaver_server_posting_store::{
    JobFailureReason, NewUploadJob, PackagingSetting, PasswordUnreadable, PostStage, PostingCode,
    PostingSettings, PostingStore, RecoverySetting, Settle, TorrentJobFormat, TorrentOptions,
    UploadCounters, UploadErrorCode, UploadJobRow, UploadKind, UploadStatus,
};
use weaver_server_settings::tags::TagsQueries;

use crate::activity::UploadActivity;
use crate::clock::{Parking, PostingClock, TimeSource};
use crate::nzb_path;
use crate::retention::prune_settled;
use crate::runner::StateUnreadable;
use crate::service::{
    CreateRequest, LiveJob, PostingEnv, PostingFolders, PostingRefusalCode, PostingService,
    RunMemory,
};

mod on_a_share;

// The date every job here is planned at.
const DATE: Duration = Duration::from_secs(1_700_000_000);

// What the loopback server has been sent, and the reply it holds back.
#[derive(Default)]
struct Received {
    // Every Message-ID posted, in order, repeats included.
    posted: Vec<String>,
    // Each article posted, as it was sent, by its Message-ID.
    bodies: BTreeMap<String, Vec<u8>>,
    held: HashSet<String>,
    // The ordinal of the post whose reply waits until the gate opens.
    hold_at: Option<usize>,
    holding: bool,
    // From this post's ordinal on, every post is refused with 441 and not
    // held.
    reject_from: Option<usize>,
    // How many STATs were asked.
    stats: usize,
    // The listener each post of `posted` came in on: 0 for the first.
    posted_on: Vec<usize>,
    // How many replies have been held back.
    holds: usize,
    // While set, the reply every POST gets before its article.
    refuse_post: Option<&'static str>,
    // The ordinal of the POST command whose refusal waits until the gate
    // opens.
    hold_refusal_at: Option<usize>,
    // How many POST commands came in, refused ones included.
    post_commands: usize,
}

struct Server {
    port: u16,
    received: Arc<(Mutex<Received>, Condvar)>,
}

impl Server {
    fn start() -> Self {
        let received = Arc::new((Mutex::new(Received::default()), Condvar::new()));
        let port = listen(&received, 0);
        Self { port, received }
    }

    // Another port onto the same articles, its posts marked `listener`: a
    // second route to the server, or a second server that holds what the
    // first does.
    fn listen(&self, listener: usize) -> u16 {
        listen(&self.received, listener)
    }

    // The listener each post came in on, in order.
    fn posted_on(&self) -> Vec<usize> {
        self.received.0.lock().unwrap().posted_on.clone()
    }

    // Hold the reply to the `ordinal`th post until `open`.
    fn hold_at(&self, ordinal: usize) {
        self.received.0.lock().unwrap().hold_at = Some(ordinal);
    }

    // Block until a reply is held back.
    fn wait_holding(&self) {
        let (lock, cond) = &*self.received;
        let mut received = lock.lock().unwrap();
        while !received.holding {
            received = cond.wait(received).unwrap();
        }
    }

    fn open(&self) {
        let (lock, cond) = &*self.received;
        let mut received = lock.lock().unwrap();
        received.hold_at = None;
        received.hold_refusal_at = None;
        drop(received);
        cond.notify_all();
    }

    // Let the held reply go, and hold the `ordinal`th post's instead.
    fn hold_next_at(&self, ordinal: usize) {
        let (lock, cond) = &*self.received;
        lock.lock().unwrap().hold_at = Some(ordinal);
        cond.notify_all();
    }

    // Block until `count` replies in all have been held back.
    fn wait_holds(&self, count: usize) {
        let (lock, cond) = &*self.received;
        let mut received = lock.lock().unwrap();
        while received.holds < count {
            received = cond.wait(received).unwrap();
        }
    }

    // Refuse every post from the `ordinal`th on.
    fn reject_from(&self, ordinal: usize) {
        self.received.0.lock().unwrap().reject_from = Some(ordinal);
    }

    fn held(&self) -> HashSet<String> {
        self.received.0.lock().unwrap().held.clone()
    }

    fn posted(&self) -> Vec<String> {
        self.received.0.lock().unwrap().posted.clone()
    }

    fn bodies(&self) -> BTreeMap<String, Vec<u8>> {
        self.received.0.lock().unwrap().bodies.clone()
    }

    fn stats(&self) -> usize {
        self.received.0.lock().unwrap().stats
    }

    // Answer every POST from now on with `reply`, before its article; `None`
    // takes articles again.
    fn refuse_post(&self, reply: Option<&'static str>) {
        self.received.0.lock().unwrap().refuse_post = reply;
    }

    // Hold the refusal of the `ordinal`th POST command until `open`.
    fn hold_refusal_at(&self, ordinal: usize) {
        self.received.0.lock().unwrap().hold_refusal_at = Some(ordinal);
    }

    fn post_commands(&self) -> usize {
        self.received.0.lock().unwrap().post_commands
    }

    // Block until `count` POST commands in all have come in.
    fn wait_post_commands(&self, count: usize) {
        let (lock, cond) = &*self.received;
        let mut received = lock.lock().unwrap();
        while received.post_commands < count {
            received = cond.wait(received).unwrap();
        }
    }

    fn client(&self) -> Arc<NntpClient> {
        Arc::new(pool_client(
            self.port,
            1,
            RouteDialer::direct_for_tests(),
            Some(RouteDialer::direct_for_tests()),
        ))
    }
}

fn listen(received: &Arc<(Mutex<Received>, Condvar)>, tag: usize) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let shared = Arc::clone(received);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let shared = Arc::clone(&shared);
            std::thread::spawn(move || serve(stream, &shared, tag));
        }
    });
    port
}

fn serve(stream: TcpStream, shared: &(Mutex<Received>, Condvar), tag: usize) {
    let mut writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);
    let mut say = |text: &str| writer.write_all(text.as_bytes()).is_ok();
    if !say("200 posting allowed\r\n") {
        return;
    }
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let command = line.trim_end();
        let upper = command.to_ascii_uppercase();
        let reply = if upper == "CAPABILITIES" {
            "101 Capability list:\r\nVERSION 2\r\nREADER\r\nPOST\r\n.\r\n".to_owned()
        } else if upper == "MODE READER" {
            "200 reader\r\n".to_owned()
        } else if upper == "QUIT" {
            let _ = say("205 closing\r\n");
            return;
        } else if upper == "POST" {
            let refused = {
                let mut received = shared.0.lock().unwrap();
                received.post_commands += 1;
                shared.1.notify_all();
                let refused = received.refuse_post;
                let ordinal = received.post_commands;
                if refused.is_some() && received.hold_refusal_at == Some(ordinal) {
                    received.holding = true;
                    received.holds += 1;
                    shared.1.notify_all();
                    while received.hold_refusal_at == Some(ordinal) {
                        received = shared.1.wait(received).unwrap();
                    }
                    received.holding = false;
                }
                refused
            };
            if let Some(reply) = refused {
                if !say(&format!("{reply}\r\n")) {
                    return;
                }
                continue;
            }
            if !say("340 send article\r\n") {
                return;
            }
            let Some((id, body)) = article(&mut reader) else {
                return;
            };
            let (lock, cond) = shared;
            let mut received = lock.lock().unwrap();
            received.posted.push(id.clone());
            received.bodies.insert(id.clone(), body);
            received.posted_on.push(tag);
            if received
                .reject_from
                .is_some_and(|from| received.posted.len() >= from)
            {
                drop(received);
                if !say("441 posting failed\r\n") {
                    return;
                }
                continue;
            }
            received.held.insert(id);
            let ordinal = received.posted.len();
            if received.hold_at == Some(ordinal) {
                received.holding = true;
                received.holds += 1;
                cond.notify_all();
                while received.hold_at == Some(ordinal) {
                    received = cond.wait(received).unwrap();
                }
                received.holding = false;
            }
            "240 article posted\r\n".to_owned()
        } else if upper.starts_with("STAT ") {
            let id = command[5..]
                .trim()
                .trim_start_matches('<')
                .trim_end_matches('>');
            let mut received = shared.0.lock().unwrap();
            received.stats += 1;
            if received.held.contains(id) {
                format!("223 0 <{id}>\r\n")
            } else {
                "430 no such article\r\n".to_owned()
            }
        } else {
            "500 unknown command\r\n".to_owned()
        };
        if !say(&reply) {
            return;
        }
    }
}

// Read one article up to its end line: its Message-ID, and all of it.
fn article(reader: &mut BufReader<TcpStream>) -> Option<(String, Vec<u8>)> {
    let mut id = None;
    let mut all = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line).ok()? == 0 {
            return None;
        }
        if line == b".\r\n" {
            return Some((id?, all));
        }
        all.extend_from_slice(&line);
        if id.is_none()
            && let Some(rest) = line.strip_prefix(b"Message-ID: ")
        {
            let text = String::from_utf8_lossy(rest);
            id = Some(
                text.trim()
                    .trim_start_matches('<')
                    .trim_end_matches('>')
                    .to_owned(),
            );
        }
    }
}

// Named with no link in its path, as the folder of a saved job is.
pub(crate) fn temp() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap()
}

fn bytes(len: usize, seed: u32) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 16) as u8
        })
        .collect()
}

// Two files of several articles each, under `root/show`.
fn inputs(root: &Path) -> Vec<PathBuf> {
    let show = root.join("show");
    std::fs::create_dir_all(&show).unwrap();
    [("a.bin", 200_000, 1), ("b.bin", 150_000, 2)]
        .iter()
        .map(|(name, len, seed)| {
            let path = show.join(name);
            std::fs::write(&path, bytes(*len, *seed)).unwrap();
            path
        })
        .collect()
}

// The first post past the payload `inputs` gives at the default 64 KiB
// articles (four parts and three). The PAR2 set is made while the payload
// posts, and none of it is posted before it is made and saved: a run held
// here has its set in staging.
const FIRST_RECOVERY_POST: usize = 8;

fn defaults() -> PostingSettings {
    PostingSettings {
        groups: Some(vec!["alt.binaries.test".to_owned()]),
        from: Some("poster <poster@example.invalid>".to_owned()),
        article_bytes: Some(64 * 1024),
        check_delay_ms: Some(0),
        check_tries: Some(1),
        ..PostingSettings::default()
    }
}

// One instance: its database, folders and news client.
struct Instance {
    db: Database,
    work: tempfile::TempDir,
    client: Option<Arc<NntpClient>>,
    // A news client the test swaps, in place of `client`.
    clients: Option<Arc<Clients>>,
}

impl Instance {
    fn new(db: Database, client: Option<Arc<NntpClient>>) -> Self {
        Self {
            db,
            work: temp(),
            client,
            clients: None,
        }
    }

    fn live(db: Database, clients: &Arc<Clients>) -> Self {
        Self {
            db,
            work: temp(),
            client: None,
            clients: Some(Arc::clone(clients)),
        }
    }

    fn intermediate(&self) -> PathBuf {
        self.work.path().join("intermediate")
    }

    fn data(&self) -> PathBuf {
        self.work.path().join("data")
    }

    fn env(&self) -> PostingEnv {
        let client = self.client.clone();
        let mut env = match &self.clients {
            Some(clients) => {
                let source = Arc::clone(clients);
                let mut env = PostingEnv::new(
                    self.intermediate(),
                    self.data(),
                    Arc::new(move || source.get()),
                );
                env.nntp_changes = Some(clients.changes.subscribe());
                env
            }
            None => PostingEnv::new(
                self.intermediate(),
                self.data(),
                Arc::new(move || client.clone()),
            ),
        };
        env.seeds = Arc::new(|| Ok([7; 32]));
        env.clock = Arc::new(PostingClock::fixed_unix(DATE));
        env
    }

    // The service, with the saved defaults every job here resolves from.
    async fn start(&self, enabled: bool) -> PostingService {
        let db = self.db.clone();
        blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
        PostingService::start(self.db.clone(), self.env(), enabled).await
    }
}

fn request(root: &Path, inputs: &[PathBuf]) -> CreateRequest {
    CreateRequest {
        name: "show".to_owned(),
        base_dir: root.to_path_buf(),
        inputs: inputs.to_vec(),
        ..CreateRequest::default()
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f).await.unwrap()
}

async fn row(service: &PostingService, id: u64) -> Option<UploadJobRow> {
    let service = service.clone();
    blocking(move || service.store().job(id).unwrap()).await
}

// Wait until job `id`'s row meets `done`.
async fn wait_for(
    service: &PostingService,
    id: u64,
    done: impl Fn(&UploadJobRow) -> bool,
) -> UploadJobRow {
    let mut changes = service.subscribe();
    loop {
        changes.borrow_and_update();
        if let Some(row) = row(service, id).await
            && done(&row)
        {
            return row;
        }
        changes.changed().await.unwrap();
    }
}

// Wait until job `id` is at `status`. A job that settles at another status
// fails the test rather than leaving it waiting.
async fn wait_status(service: &PostingService, id: u64, status: UploadStatus) -> UploadJobRow {
    let row = wait_for(service, id, |row| {
        row.status == status || row.status.settled()
    })
    .await;
    assert_eq!(
        row.status, status,
        "{:?}: {:?}",
        row.error_code, row.error_text
    );
    row
}

async fn wait_holding(server: &Arc<Server>) {
    let server = Arc::clone(server);
    blocking(move || server.wait_holding()).await;
}

async fn job_tags(db: &Database, id: u64) -> Vec<String> {
    let db = db.clone();
    blocking(move || db.job_tags(JobId(id)).unwrap()).await
}

fn read_nzb(row: &UploadJobRow) -> Vec<u8> {
    let bytes = std::fs::read(row.nzb_path.as_ref().expect("an NZB path")).unwrap();
    assert_eq!(row.nzb_len, Some(bytes.len() as u64));
    assert_eq!(row.nzb_blake3, Some(*blake3::hash(&bytes).as_bytes()));
    bytes
}

fn segments(nzb: &[u8]) -> usize {
    weaver_nzb::parse_nzb(nzb)
        .unwrap()
        .files
        .iter()
        .map(|file| file.segments.len())
        .sum()
}

fn no_repeats(posted: &[String]) {
    let unique: HashSet<&String> = posted.iter().collect();
    assert_eq!(unique.len(), posted.len(), "a Message-ID was posted twice");
}

fn staged(instance: &Instance, id: u64) -> bool {
    let staging = crate::files::staging_dir(&instance.intermediate(), id);
    std::fs::read_dir(staging).is_ok_and(|mut entries| entries.next().is_some())
}

// The files a paused job staged are gone, so it needs room for all its
// staging again however far it got before the pause.
fn unstage(instance: &Instance, id: u64) {
    let staging = crate::files::staging_dir(&instance.intermediate(), id);
    for entry in std::fs::read_dir(staging).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            std::fs::remove_dir_all(path).unwrap();
        } else {
            std::fs::remove_file(path).unwrap();
        }
    }
}

fn memory_db() -> Database {
    Database::open_in_memory().unwrap()
}

// The NZB an uninterrupted run of the same job gives.
async fn reference_nzb(root: &Path, inputs: &[PathBuf]) -> Vec<u8> {
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service.create(request(root, inputs)).await.unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    let nzb = read_nzb(&row);
    no_repeats(&server.posted());
    service.shutdown().await;
    nzb
}

// A created job runs to Posted; its NZB file matches the row's length and
// hash and names every input, and its state row and staging are gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_created_job_posts_and_writes_its_nzb() {
    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;

    let job = service.create(request(root.path(), &files)).await.unwrap();
    assert_eq!(job.status, UploadStatus::Queued);
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;

    let nzb = read_nzb(&row);
    assert_eq!(
        row.nzb_path.as_deref(),
        nzb_path(&instance.data(), job.id).to_str()
    );
    let parsed = weaver_nzb::parse_nzb(&nzb).unwrap();
    let names: HashSet<String> = parsed
        .files
        .iter()
        .map(|file| file.filename().unwrap().to_owned())
        .collect();
    assert!(
        names.contains("a.bin") && names.contains("b.bin"),
        "{names:?}"
    );
    let segments: usize = parsed.files.iter().map(|file| file.segments.len()).sum();
    assert_eq!(row.counters.posted_articles, segments as u64);
    assert_eq!(row.counters.accepted_articles, segments as u64);
    assert_eq!(row.total_articles, segments as u64);
    assert_eq!(server.posted().len(), segments);
    no_repeats(&server.posted());
    assert!(service.store().load_state(job.id).unwrap().is_none());
    assert!(!staged(&instance, job.id));
    // A settled job is still a posting job.
    let presence = service.activity().presence();
    assert!(presence.jobs);
    assert!(!presence.running);
    service.shutdown().await;
}

// A 7z job's plan names its archive and stages it, its empty entries are
// packed, and the run posts the one archive and its PAR2 set, with no input
// name in the NZB; its staging is gone after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sevenz_job_plans_stages_and_posts_one_archive() {
    let root = temp();
    let files = inputs(root.path());
    std::fs::write(root.path().join("show/empty.txt"), b"").unwrap();
    std::fs::create_dir_all(root.path().join("show/extras")).unwrap();
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let sevenz = |root: &Path| CreateRequest {
        inputs: vec![root.join("show")],
        overrides: PostingSettings {
            packaging: Some(PackagingSetting::SevenZ),
            ..PostingSettings::default()
        },
        ..request(root, &files)
    };

    let direct = service
        .plan(CreateRequest {
            inputs: vec![root.path().join("show")],
            ..request(root.path(), &files)
        })
        .await
        .unwrap();
    assert_eq!(direct.archive_name, None);
    assert!(!direct.packs_empty_entries);
    assert_eq!((direct.empty_files, direct.empty_dirs), (1, 1));
    assert_eq!(direct.size.staging_bytes(), direct.size.recovery_bytes);

    let plan = service.plan(sevenz(root.path())).await.unwrap();
    assert_eq!(plan.archive_name.as_deref(), Some("show.7z"));
    assert!(plan.packs_empty_entries);
    assert_eq!((plan.empty_files, plan.empty_dirs), (1, 1));
    assert_eq!(plan.size.files, 2);
    assert!(plan.size.payload_bytes > 350_000);
    assert_eq!(
        plan.size.staging_bytes(),
        plan.size.payload_bytes + plan.size.recovery_bytes
    );

    let job = service.create(sevenz(root.path())).await.unwrap();
    assert_eq!(job.total_bytes, plan.size.bytes());
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    let parsed = weaver_nzb::parse_nzb(&read_nzb(&row)).unwrap();
    let names: HashSet<String> = parsed
        .files
        .iter()
        .map(|file| file.filename().unwrap().to_owned())
        .collect();
    assert!(names.contains("show.7z"), "{names:?}");
    assert!(names.contains("show.par2"), "{names:?}");
    assert!(
        names.iter().all(|name| !name.contains("a.bin")
            && !name.contains("b.bin")
            && !name.contains("empty")),
        "{names:?}"
    );
    let segments: usize = parsed.files.iter().map(|file| file.segments.len()).sum();
    assert_eq!(row.counters.posted_articles, segments as u64);
    no_repeats(&server.posted());
    assert!(!staged(&instance, job.id));
    service.shutdown().await;
}

// A 7z job stopped before its checkpoint listed its recovery set still
// names the set's files for deletion, as a direct one does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sevenz_job_without_a_checkpoint_names_its_recovery_files() {
    use weaver_posting::{JobSeed, encode_plan, plan_job};

    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    let preview = service
        .plan(CreateRequest {
            inputs: vec![root.path().join("show")],
            overrides: PostingSettings {
                packaging: Some(PackagingSetting::SevenZ),
                ..PostingSettings::default()
            },
            ..request(root.path(), &files)
        })
        .await
        .unwrap();
    service.shutdown().await;
    let plan = plan_job(
        "show",
        &crate::sources::JobFolder::new(root.path()),
        &[PathBuf::from("show")],
        preview
            .settings
            .job_settings(JobSeed([7; 32]), DATE.as_secs()),
    )
    .unwrap();
    let shape = plan.par2.clone().expect("the 7z job makes a PAR2 set");
    assert!(plan.archive.is_some());

    let names = crate::service::staged_names(weaver_server_posting_store::SavedState {
        plan_format: 0,
        plan: encode_plan(&plan).unwrap(),
        checkpoint: None,
    });
    assert!(names.contains(&"show.7z".to_owned()), "{names:?}");
    for name in weaver_posting::par2_names(&plan.name, &shape) {
        assert!(names.contains(&name), "{name} missing from {names:?}");
    }
}

// A PAR2-and-PAR3 job plans its empty entries into the PAR3 set, stages no
// more than its plan booked, and posts the PAR3 set after the PAR2 set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_par3_job_stages_within_its_plan_and_posts_both_sets() {
    let root = temp();
    let files = inputs(root.path());
    std::fs::write(root.path().join("show/empty.txt"), b"").unwrap();
    std::fs::create_dir_all(root.path().join("show/extras")).unwrap();
    let server = Arc::new(Server::start());
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let par3 = |root: &Path, recovery| CreateRequest {
        inputs: vec![root.join("show")],
        overrides: PostingSettings {
            recovery: Some(recovery),
            ..PostingSettings::default()
        },
        ..request(root, &files)
    };

    let par2 = service
        .plan(par3(root.path(), RecoverySetting::Par2))
        .await
        .unwrap();
    assert!(!par2.par3_records_empty_entries);
    let plan = service
        .plan(par3(root.path(), RecoverySetting::Par2AndPar3))
        .await
        .unwrap();
    assert!(plan.par3_records_empty_entries);
    assert!(!plan.packs_empty_entries);
    assert!(plan.size.recovery_bytes > par2.size.recovery_bytes);

    // The sets are made while the payload posts, PAR3 after PAR2, and none
    // of a set is posted before it is made: held at the first post past the
    // payload and the PAR2 set, the run has both sets in staging.
    let first_par3_post = par2.size.articles() + 1;
    server.hold_at(usize::try_from(first_par3_post).unwrap());
    let job = service
        .create(par3(root.path(), RecoverySetting::Par2AndPar3))
        .await
        .unwrap();
    wait_holding(&server).await;
    service.pause(job.id).await.unwrap();
    server.open();
    wait_status(&service, job.id, UploadStatus::Paused).await;
    let staging = crate::files::staging_dir(&instance.intermediate(), job.id);
    let mut staged_bytes = 0;
    let mut par3_files = 0;
    for entry in std::fs::read_dir(&staging).unwrap() {
        let entry = entry.unwrap();
        staged_bytes += entry.metadata().unwrap().len();
        par3_files += usize::from(entry.file_name().to_string_lossy().ends_with(".par3"));
    }
    assert!(par3_files > 1);
    assert!(
        staged_bytes <= plan.size.staging_bytes(),
        "{staged_bytes} > {}",
        plan.size.staging_bytes()
    );

    service.resume(job.id).await.unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    let names: Vec<String> = weaver_nzb::parse_nzb(&read_nzb(&row))
        .unwrap()
        .files
        .iter()
        .map(|file| file.filename().unwrap().to_owned())
        .collect();
    let first_par3 = names.iter().position(|name| name == "show.par3").unwrap();
    let last_par2 = names
        .iter()
        .rposition(|name| name.ends_with(".par2"))
        .unwrap();
    assert!(last_par2 < first_par3, "{names:?}");
    no_repeats(&server.posted());
    assert!(!staged(&instance, job.id));
    service.shutdown().await;
}

// A PAR3 set this machine cannot hold in its recovery memory is refused at
// plan time, and the job is never made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_par3_set_past_the_recovery_memory_is_refused_at_plan() {
    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let mut env = instance.env();
    env.memory = Arc::new(|| RunMemory {
        buffer_bytes: 32 * 1024 * 1024,
        par2_bytes: 4096,
    });
    let service = PostingService::start(instance.db.clone(), env, true).await;
    let request = CreateRequest {
        overrides: PostingSettings {
            recovery: Some(RecoverySetting::Par2AndPar3),
            ..PostingSettings::default()
        },
        ..request(root.path(), &files)
    };
    let error = service.plan(request.clone()).await.unwrap_err();
    assert_eq!(
        error.code(),
        Some(PostingRefusalCode::Job(PostingCode::PlanInvalid))
    );
    assert!(error.to_string().contains("PAR3 creation needs"), "{error}");
    let error = service.create(request).await.unwrap_err();
    assert_eq!(
        error.code(),
        Some(PostingRefusalCode::Job(PostingCode::PlanInvalid))
    );
    assert!(error.to_string().contains("PAR3 creation needs"), "{error}");
    let jobs = service.clone();
    assert!(
        blocking(move || jobs.store().list(None, None, 10).unwrap())
            .await
            .is_empty()
    );
    service.shutdown().await;
}

// Compress, when the LZMA2 coder would hold more than the machine gives
// archive and recovery creation, is refused at plan time, naming LZMA2; the
// same job with Compress off plans.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compress_past_the_memory_is_refused_at_plan() {
    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let mut env = instance.env();
    env.memory = Arc::new(|| RunMemory {
        buffer_bytes: 32 * 1024 * 1024,
        par2_bytes: 1024 * 1024,
    });
    let service = PostingService::start(instance.db.clone(), env, true).await;
    let sevenz = |compress: bool| CreateRequest {
        overrides: PostingSettings {
            packaging: Some(PackagingSetting::SevenZ),
            compress: Some(compress),
            ..PostingSettings::default()
        },
        ..request(root.path(), &files)
    };
    let error = service.plan(sevenz(true)).await.unwrap_err();
    assert_eq!(
        error.code(),
        Some(PostingRefusalCode::Job(PostingCode::PlanInvalid))
    );
    assert!(error.to_string().contains("LZMA2 would hold"), "{error}");
    let error = service.create(sevenz(true)).await.unwrap_err();
    assert_eq!(
        error.code(),
        Some(PostingRefusalCode::Job(PostingCode::PlanInvalid))
    );
    service.plan(sevenz(false)).await.unwrap();
    let jobs = service.clone();
    assert!(
        blocking(move || jobs.store().list(None, None, 10).unwrap())
            .await
            .is_empty()
    );
    service.shutdown().await;
}

fn write_input(root: &Path, name: &str, data: &[u8]) {
    let path = root.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, data).unwrap();
}

fn with_recovery(root: &Path, inputs: &[PathBuf], recovery: RecoverySetting) -> CreateRequest {
    CreateRequest {
        overrides: PostingSettings {
            recovery: Some(recovery),
            ..PostingSettings::default()
        },
        ..request(root, inputs)
    }
}

// A file in a folder below the picked one posts under its bare name: the
// plan lists no rename for it, says its folder is carried by the recovery
// set alone, and with no recovery set that no folder is carried. The
// operating system's own files are left out and listed, and the NZB names
// each file by its bare name. With PAR2 on, inputs from two folders post
// too, each under its bare name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_in_a_folder_posts_under_its_bare_name() {
    let root = temp();
    write_input(root.path(), "show/deep/er/movie.bin", &bytes(100_000, 1));
    write_input(root.path(), "show/small.bin", b"small");
    write_input(root.path(), "show/.DS_Store", b"metadata");
    write_input(root.path(), "other/b.bin", b"other");
    let server = Arc::new(Server::start());
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;

    let two = [
        PathBuf::from("show/small.bin"),
        PathBuf::from("other/b.bin"),
    ];
    let job = service
        .create(with_recovery(root.path(), &two, RecoverySetting::Par2))
        .await
        .unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    let nzb = read_nzb(&row);
    let parsed = weaver_nzb::parse_nzb(&nzb).unwrap();
    let mut posted: Vec<&str> = parsed
        .files
        .iter()
        .filter_map(|file| file.filename())
        .filter(|name| !name.contains(".par2"))
        .collect();
    posted.sort_unstable();
    assert_eq!(posted, ["b.bin", "small.bin"]);
    let text = nzb_text(&nzb);
    assert!(!text.contains("show/") && !text.contains("other/"));
    let before = server.posted().len();
    assert_eq!(before, segments(&nzb));

    let inputs = [PathBuf::from("show")];
    let request = |recovery| with_recovery(root.path(), &inputs, recovery);
    let preview = service.plan(request(RecoverySetting::Par2)).await.unwrap();
    assert_eq!(preview.renames.count, 0);
    assert!(preview.files_in_folders && !preview.folders_not_carried);
    assert_eq!(preview.left_out.count, 1);
    assert_eq!(preview.left_out.listed, [".DS_Store"]);
    let bare = service.plan(request(RecoverySetting::None)).await.unwrap();
    assert!(bare.files_in_folders && bare.folders_not_carried);

    let job = service
        .create(request(RecoverySetting::Par2))
        .await
        .unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(service.renames(job.id).await.unwrap(), None);
    let nzb = read_nzb(&row);
    let parsed = weaver_nzb::parse_nzb(&nzb).unwrap();
    let posted: Vec<&str> = parsed
        .files
        .iter()
        .filter_map(|file| file.filename())
        .filter(|name| !name.contains(".par2"))
        .collect();
    assert_eq!(posted, ["movie.bin", "small.bin"]);
    let text = nzb_text(&nzb);
    assert!(!text.contains("deep/") && !text.contains("show/") && !text.contains("DS_Store"));
    assert_eq!(server.posted().len() - before, segments(&nzb));
    service.shutdown().await;
}

fn nzb_text(nzb: &[u8]) -> String {
    String::from_utf8_lossy(nzb).into_owned()
}

// With PAR3 on and no 7z, a name PAR3 does not take is cleaned in the PAR3
// set, and listed; it posts under its name as read, and the PAR2 set beside
// it records the same cleaned name. With no recovery set, or PAR2
// alone, nothing is cleaned: PAR2 takes the name. The names PAR3 does not
// take are those Windows does not either, so no file there has one.
#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_par3_does_not_take_is_cleaned_with_par3_on() {
    let root = temp();
    write_input(root.path(), "show/what?.bin", &bytes(100_000, 1));
    write_input(root.path(), "show/ok.bin", &bytes(100_000, 2));
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let inputs = [PathBuf::from("show")];
    let with = |recovery| with_recovery(root.path(), &inputs, recovery);

    let preview = service
        .plan(with(RecoverySetting::Par2AndPar3))
        .await
        .unwrap();
    assert_eq!(preview.renames.count, 1);
    // The set names it cleaned; it posts under the name as read.
    assert_eq!(preview.renames.listed[0].from, "what?.bin");
    assert_eq!(preview.renames.listed[0].set_name, "what_.bin");
    assert_eq!(preview.renames.listed[0].to.as_deref(), Some("what?.bin"));
    assert!(
        preview.renames.listed[0]
            .reasons
            .contains(RenameReason::NotAllowedInPar3)
    );
    for recovery in [RecoverySetting::Par2, RecoverySetting::None] {
        let kept = service.plan(with(recovery)).await.unwrap();
        assert_eq!(kept.renames.count, 0);
    }

    for (recovery, posted) in [
        (RecoverySetting::Par2AndPar3, "what?.bin"),
        (RecoverySetting::None, "what?.bin"),
    ] {
        let job = service.create(with(recovery)).await.unwrap();
        let row = wait_status(&service, job.id, UploadStatus::Posted).await;
        let nzb = read_nzb(&row);
        let parsed = weaver_nzb::parse_nzb(&nzb).unwrap();
        assert!(
            parsed
                .files
                .iter()
                .any(|file| file.filename() == Some(posted)),
            "{posted}"
        );
    }
    service.shutdown().await;
}

// One job runs at a time: a second waits Queued until the first settles.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_job_waits_for_the_first() {
    let root = temp();
    let files = inputs(root.path());
    let server = Arc::new(Server::start());
    server.hold_at(3);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;

    let first = service.create(request(root.path(), &files)).await.unwrap();
    let second = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;
    let running = row(&service, first.id).await.unwrap();
    assert_eq!(running.status, UploadStatus::Posting);
    let waiting = row(&service, second.id).await.unwrap();
    assert_eq!(waiting.status, UploadStatus::Queued);
    assert!(waiting.started_at.is_none());
    assert!(service.live(first.id).is_some());
    assert!(service.live(second.id).is_none());

    server.open();
    wait_status(&service, first.id, UploadStatus::Posted).await;
    wait_status(&service, second.id, UploadStatus::Posted).await;
    service.shutdown().await;
}

// Pause mid-post keeps the staging and state; resume ends with the NZB an
// uninterrupted run gives, and no Message-ID posted twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_then_resume_posts_the_same_nzb() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    server.hold_at(FIRST_RECOVERY_POST);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    service.pause(job.id).await.unwrap();
    server.open();
    let paused = wait_status(&service, job.id, UploadStatus::Paused).await;
    assert!(paused.settled_at.is_none());
    assert!(server.posted().len() < segments(&reference));
    assert!(service.store().load_state(job.id).unwrap().is_some());
    assert!(staged(&instance, job.id));

    service.resume(job.id).await.unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    service.shutdown().await;
}

// A job whose one file sits in a folder below its base (named, or as the
// one file of its folder two deep) posts it under its bare name from its
// own path, through the saved plan: paused mid-post and resumed, it ends
// with the NZB of the file posted from its own folder. Picked through the
// folder above its own, it posts under its bare name too, to the NZB of
// the same job run whole, whose PAR2 set names it by its path below the
// picked folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lone_file_below_the_base_posts_and_resumes_as_from_its_folder() {
    for (folder, input) in [("sub", "sub/big.bin"), ("a/b", "a/b"), ("a/b", "a")] {
        let root = temp();
        let at = root.path().join(folder);
        std::fs::create_dir_all(&at).unwrap();
        std::fs::write(at.join("big.bin"), bytes(300_000, 9)).unwrap();
        let reference = if input == "a" {
            reference_nzb(root.path(), &[PathBuf::from(input)]).await
        } else {
            reference_nzb(&at, &[PathBuf::from("big.bin")]).await
        };
        let names: Vec<String> = weaver_nzb::parse_nzb(&reference)
            .unwrap()
            .files
            .iter()
            .map(|file| file.filename().unwrap().to_owned())
            .collect();
        assert_eq!(names[0], "big.bin", "{names:?}");

        let server = Arc::new(Server::start());
        server.hold_at(2);
        let instance = Instance::new(memory_db(), Some(server.client()));
        let service = instance.start(true).await;
        let job = service
            .create(request(root.path(), &[PathBuf::from(input)]))
            .await
            .unwrap();
        wait_holding(&server).await;
        service.pause(job.id).await.unwrap();
        server.open();
        wait_status(&service, job.id, UploadStatus::Paused).await;
        assert!(server.posted().len() < segments(&reference));

        service.resume(job.id).await.unwrap();
        let row = wait_status(&service, job.id, UploadStatus::Posted).await;
        assert_eq!(read_nzb(&row), reference, "{input}");
        no_repeats(&server.posted());
        service.shutdown().await;
    }
}

// A restart mid-post resumes from the saved state: the same NZB, and no
// Message-ID posted twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_mid_post_resumes() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    server.hold_at(3);
    let folder = temp();
    let path = folder.path().join("weaver.db");
    let first = Instance::new(Database::open(&path).unwrap(), Some(server.client()));
    let service = first.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    // The shutdown waits for the article in flight.
    let stopping = {
        let service = service.clone();
        tokio::spawn(async move { service.shutdown().await })
    };
    server.open();
    stopping.await.unwrap();
    assert_eq!(
        row(&service, job.id).await.unwrap().status,
        UploadStatus::Posting
    );
    assert!(server.posted().len() < segments(&reference));
    drop(service);

    let second = Instance {
        db: Database::open(&path).unwrap(),
        work: first.work,
        client: Some(server.client()),
        clients: None,
    };
    let service = second.start(true).await;
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    service.shutdown().await;
}

// Plan 21.5 test 3: posting switched off mid-post holds the job with its
// staging kept; switched on, it resumes to the same NZB.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn switch_off_holds_and_switch_on_resumes() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    server.hold_at(FIRST_RECOVERY_POST);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    service.set_enabled(false).await.unwrap();
    server.open();
    let held = wait_status(&service, job.id, UploadStatus::Held).await;
    assert!(held.settled_at.is_none());
    assert!(server.posted().len() < segments(&reference));
    assert!(staged(&instance, job.id));
    let refused = service
        .create(request(root.path(), &files))
        .await
        .unwrap_err();
    assert_eq!(
        refused.code(),
        Some(PostingRefusalCode::Job(PostingCode::Disabled))
    );

    service.set_enabled(true).await.unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    service.shutdown().await;
}

// Where the server has no uploads, posting saved on stays off: a job left by
// another server is not run, it can be removed, and nothing is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_without_uploads_runs_and_makes_no_job() {
    let root = temp();
    let files = inputs(root.path());
    let server = Arc::new(Server::start());
    server.hold_at(FIRST_RECOVERY_POST);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let elsewhere = instance.start(true).await;
    let left = elsewhere
        .create(request(root.path(), &files))
        .await
        .unwrap();
    wait_holding(&server).await;
    elsewhere.set_enabled(false).await.unwrap();
    server.open();
    wait_status(&elsewhere, left.id, UploadStatus::Held).await;
    elsewhere.shutdown().await;
    let sent = server.posted().len();

    let mut env = instance.env();
    env.activity = UploadActivity::new(false);
    let service = PostingService::start(instance.db.clone(), env, true).await;
    assert!(!service.enabled());
    assert!(service.activity().presence().jobs);
    let refusals = [
        service.set_enabled(true).await.unwrap_err(),
        service
            .create(request(root.path(), &files))
            .await
            .unwrap_err(),
        service.resume(left.id).await.unwrap_err(),
    ];
    for refusal in refusals {
        assert_eq!(refusal.code(), Some(PostingRefusalCode::UploadsUnavailable));
    }
    service.remove(left.id).await.unwrap();
    assert!(!service.activity().presence().jobs);
    assert_eq!(server.posted().len(), sent);
    service.shutdown().await;
}

// A wake with nothing to run writes nothing and publishes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_wake_writes_nothing() {
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let inner = Arc::clone(&service.inner);
    let mut looks = inner.looks.subscribe();
    looks.wait_for(|looks| *looks >= 1).await.unwrap();
    let writes = service.store().writes();
    let changes = *service.subscribe().borrow();

    let seen = *looks.borrow_and_update();
    inner.wake.notify_one();
    looks.wait_for(|looks| *looks > seen).await.unwrap();

    assert_eq!(service.store().writes(), writes);
    assert_eq!(*service.subscribe().borrow(), changes);
    service.shutdown().await;
}

// With no server that may post, a job is held with a code saying so, and
// removing it removes its row, state and tags.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_server_holds_and_remove_takes_state_and_tags() {
    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    let mut job = request(root.path(), &files);
    job.tags = vec!["mine".to_owned()];
    let job = service.create(job).await.unwrap();

    let held = wait_status(&service, job.id, UploadStatus::Held).await;
    assert_eq!(
        held.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::NoServer.as_str())
    );
    assert_eq!(
        job_tags(&instance.db, job.id).await,
        vec!["mine".to_owned()]
    );

    service.remove(job.id).await.unwrap();
    assert!(row(&service, job.id).await.is_none());
    assert!(service.store().load_state(job.id).unwrap().is_none());
    assert!(job_tags(&instance.db, job.id).await.is_empty());
    service.shutdown().await;
}

// One of two held jobs removed leaves the presence as it was and moves the
// revision, so a reader of the list knows to read it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_one_of_two_jobs_moves_the_revision() {
    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    let first = service.create(request(root.path(), &files)).await.unwrap();
    let second = service.create(request(root.path(), &files)).await.unwrap();
    for id in [first.id, second.id] {
        wait_status(&service, id, UploadStatus::Held).await;
    }
    let activity = service.activity();
    let (presence, revision) = (activity.presence(), activity.revision());
    service.remove(first.id).await.unwrap();
    assert_eq!(activity.presence(), presence);
    assert!(activity.revision() > revision);
    service.shutdown().await;
}

// `instance`'s environment on a disk with room for `room` bytes of staging.
fn tight_env(instance: &Instance, room: u64) -> PostingEnv {
    const RESERVE: u64 = 1 << 20;
    let capacity = StorageCapacity::with_probe(
        [0, 1, 2].map(|_| Location::local(instance.work.path().to_path_buf())),
        Duration::from_secs(365 * 24 * 60 * 60),
        Arc::new(move |_: &Location| {
            Ok(DiskSpace {
                total_bytes: 1 << 40,
                available_bytes: RESERVE + room,
            })
        }),
    );
    for root in StorageRoot::ALL {
        capacity.wait_for_probes(root, 1);
    }
    let mut env = instance.env();
    env.capacity = Some(Arc::new(capacity));
    env.reserve = RESERVE;
    env
}

// As a download start does, the oldest job whose staging does not fit on
// its disk is passed over for a later one that fits, and waits Queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_whose_staging_does_not_fit_is_passed_over_for_one_that_does() {
    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let env = tight_env(&instance, 1000);
    let capacity = Arc::clone(env.capacity.as_ref().unwrap());
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = PostingService::start(instance.db.clone(), env, true).await;

    // The built-in recovery set needs more than the 1000 bytes left.
    let large = service.create(request(root.path(), &files)).await.unwrap();
    let mut small = request(root.path(), &files);
    small.overrides.recovery = Some(RecoverySetting::None);
    let small = service.create(small).await.unwrap();

    wait_status(&service, small.id, UploadStatus::Posted).await;
    let waiting = row(&service, large.id).await.unwrap();
    assert_eq!(waiting.status, UploadStatus::Queued);
    assert!(waiting.started_at.is_none());
    service.shutdown().await;
    // The run's promise is spent or given back whole.
    for root in StorageRoot::ALL {
        assert_eq!(capacity.ledger(root).promised(), 0);
    }
}

// A run's promise on its staging disk is drawn down as its staging lands,
// so a disk reading that already shows those bytes does not count them a
// second time; what lands past the promise is told as unpromised.
#[test]
fn a_run_draws_its_staging_promise_down_as_the_staging_lands() {
    let dir = temp();
    let capacity = Arc::new(StorageCapacity::with_probe(
        [0, 1, 2].map(|_| Location::local(dir.path().to_path_buf())),
        Duration::from_secs(365 * 24 * 60 * 60),
        Arc::new(|_: &Location| {
            Ok(DiskSpace {
                total_bytes: 1 << 40,
                available_bytes: 1 << 30,
            })
        }),
    ));
    for root in StorageRoot::ALL {
        capacity.wait_for_probes(root, 1);
    }
    let rule = StartRule {
        working: StorageRoot::Intermediate,
        output: StorageRoot::Complete,
        reserve: 0,
    };
    let ledger = capacity.ledger(rule.working);
    ledger.promise(1000);
    let mut landing = crate::runner::Landing {
        capacity: Arc::clone(&capacity),
        rule,
        promised: 1000,
        from: 300,
        seen: 0,
    };
    // What the folder held as the run began is not new.
    landing.report(300);
    assert_eq!(ledger.promised(), 1000);
    landing.report(700);
    assert_eq!(ledger.promised(), 600);
    // A file removed lands nothing.
    landing.report(500);
    assert_eq!(ledger.promised(), 600);
    landing.report(1600);
    assert_eq!((ledger.promised(), landing.promised), (0, 0));
}

// A job stopped with its recovery set made needs no more staging for it: it
// resumes on a disk with no room for the set a second time, to the NZB an
// uninterrupted run gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resumed_job_asks_no_room_for_the_staging_it_holds() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    server.hold_at(FIRST_RECOVERY_POST);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;
    service.pause(job.id).await.unwrap();
    server.open();
    wait_status(&service, job.id, UploadStatus::Paused).await;
    assert!(staged(&instance, job.id));
    service.shutdown().await;

    let env = tight_env(&instance, 1000);
    let service = PostingService::start(instance.db.clone(), env, true).await;
    service.resume(job.id).await.unwrap();
    let posted = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&posted), reference);
    no_repeats(&server.posted());
    service.shutdown().await;
}

// A resumed job's staging is judged on the disk its recorded folder lies
// on, not on the intermediate root's: with the intermediate folder moved to
// a full disk after the job first started, it still resumes in the folder
// it recorded, which has room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resumed_job_books_on_the_disk_of_its_recorded_staging() {
    const RESERVE: u64 = 1 << 20;
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    // Paused at its first post, before its recovery set is whole, the job
    // still needs room for it.
    let server = Arc::new(Server::start());
    server.hold_at(1);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;
    service.pause(job.id).await.unwrap();
    server.open();
    wait_status(&service, job.id, UploadStatus::Paused).await;
    service.shutdown().await;

    // The intermediate root now lies on a disk with no room; the folder
    // the job recorded, and the complete root, on one with plenty.
    let moved = temp();
    let full = moved.path().join("intermediate");
    std::fs::create_dir_all(&full).unwrap();
    let probed = full.clone();
    let capacity = StorageCapacity::with_probe(
        [
            Location::local(instance.data()),
            Location::local(full.clone()),
            Location::local(instance.work.path().to_path_buf()),
        ],
        Duration::from_secs(365 * 24 * 60 * 60),
        Arc::new(move |path: &Location| {
            let room = if path.starts_with(&probed) {
                0
            } else {
                1 << 40
            };
            Ok(DiskSpace {
                total_bytes: 1 << 41,
                available_bytes: RESERVE + room,
            })
        }),
    );
    for root in StorageRoot::ALL {
        capacity.wait_for_probes(root, 1);
    }
    let mut env = instance.env();
    env.capacity = Some(Arc::new(capacity));
    env.reserve = RESERVE;
    let data = instance.data();
    env.folders = Arc::new(move || PostingFolders {
        intermediate: full.clone(),
        data: data.clone(),
    });
    let service = PostingService::start(instance.db.clone(), env, true).await;
    service.resume(job.id).await.unwrap();
    let posted = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&posted), reference);
    assert_eq!(
        posted.staging_dir.as_deref(),
        crate::files::staging_dir(&instance.intermediate(), job.id).to_str()
    );
    service.shutdown().await;
}

// A started job that waits for room on the disk of the folder it recorded
// does not hold back a job that never started, which stages on the
// intermediate root's disk and fits there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resumed_job_short_of_room_on_its_disk_does_not_hold_back_a_new_one() {
    const RESERVE: u64 = 1 << 20;
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    server.hold_at(1);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let older = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;
    service.pause(older.id).await.unwrap();
    server.open();
    wait_status(&service, older.id, UploadStatus::Paused).await;
    service.shutdown().await;
    unstage(&instance, older.id);

    // The folder the older job recorded lies on a disk with no room; the
    // intermediate root now lies on one with plenty.
    let moved = temp();
    let roomy = moved.path().join("intermediate");
    std::fs::create_dir_all(&roomy).unwrap();
    let recorded = instance.intermediate();
    let probed = recorded.clone();
    let capacity = StorageCapacity::with_probe(
        [
            Location::local(instance.data()),
            Location::local(roomy.clone()),
            Location::local(recorded),
        ],
        Duration::from_secs(365 * 24 * 60 * 60),
        Arc::new(move |path: &Location| {
            let room = if path.starts_with(&probed) {
                0
            } else {
                1 << 40
            };
            Ok(DiskSpace {
                total_bytes: 1 << 41,
                available_bytes: RESERVE + room,
            })
        }),
    );
    for root in StorageRoot::ALL {
        capacity.wait_for_probes(root, 1);
    }
    let mut env = instance.env();
    env.capacity = Some(Arc::new(capacity));
    env.reserve = RESERVE;
    let data = instance.data();
    env.folders = Arc::new(move || PostingFolders {
        intermediate: roomy.clone(),
        data: data.clone(),
    });
    let service = PostingService::start(instance.db.clone(), env, true).await;
    service.resume(older.id).await.unwrap();
    let newer = service.create(request(root.path(), &files)).await.unwrap();
    let posted = wait_status(&service, newer.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&posted), reference);
    let waiting = service.job(older.id).await.unwrap().unwrap();
    assert_eq!(waiting.status, UploadStatus::Queued);
    service.shutdown().await;
}

// With jobs kept for room on two disks, room on the second wakes the queue:
// the job kept there starts though the first disk is still full.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn room_on_any_disk_a_job_waits_on_wakes_the_queue() {
    const RESERVE: u64 = 1 << 20;
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    server.hold_at(1);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let older = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;
    service.pause(older.id).await.unwrap();
    server.open();
    wait_status(&service, older.id, UploadStatus::Paused).await;
    service.shutdown().await;
    unstage(&instance, older.id);

    // The folder the older job recorded lies on the complete root's disk,
    // which stays full; the intermediate root moves to a disk that is full
    // until the test gives it room.
    let moved = temp();
    let intermediate = moved.path().join("intermediate");
    std::fs::create_dir_all(&intermediate).unwrap();
    let recorded = instance.intermediate();
    let full = recorded.clone();
    let filling = intermediate.clone();
    let room = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let given = Arc::clone(&room);
    let capacity = Arc::new(StorageCapacity::with_probe(
        [
            Location::local(instance.data()),
            Location::local(intermediate.clone()),
            Location::local(recorded),
        ],
        Duration::from_secs(365 * 24 * 60 * 60),
        Arc::new(move |path: &Location| {
            let room = if path.starts_with(&full) {
                0
            } else if path.starts_with(&filling) {
                given.load(std::sync::atomic::Ordering::Acquire)
            } else {
                1 << 40
            };
            Ok(DiskSpace {
                total_bytes: 1 << 41,
                available_bytes: RESERVE + room,
            })
        }),
    ));
    for root in StorageRoot::ALL {
        capacity.wait_for_probes(root, 1);
    }
    let mut env = instance.env();
    env.capacity = Some(Arc::clone(&capacity));
    env.reserve = RESERVE;
    let data = instance.data();
    env.folders = Arc::new(move || PostingFolders {
        intermediate: intermediate.clone(),
        data: data.clone(),
    });
    let service = PostingService::start(instance.db.clone(), env, true).await;
    let mut looks = service.inner.looks.subscribe();
    let newer = service.create(request(root.path(), &files)).await.unwrap();
    service.resume(older.id).await.unwrap();
    // A walk kept the older job for the complete root's disk and the newer
    // one for the intermediate root's.
    let waiting = Arc::clone(&capacity);
    looks
        .wait_for(|_| {
            waiting.ledger(StorageRoot::Complete).waited_on()
                && waiting.ledger(StorageRoot::Intermediate).waited_on()
        })
        .await
        .unwrap();

    room.store(1 << 40, std::sync::atomic::Ordering::Release);
    let rereading = Arc::clone(&capacity);
    blocking(move || rereading.reread_roots()).await;
    let posted = wait_status(&service, newer.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&posted), reference);
    let waiting = service.job(older.id).await.unwrap().unwrap();
    assert_eq!(waiting.status, UploadStatus::Queued);
    service.shutdown().await;
}

// Once each started job kept for a full disk has its need on its row, a
// walk reads only the first of them: the rest need more than the room that
// one's refusal showed, and wait on that disk unread. Room there wakes the
// queue for all of them, and each posts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_walk_passes_over_started_jobs_a_full_disk_already_refused() {
    const RESERVE: u64 = 1 << 20;
    const JOBS: usize = 4;
    let root = temp();
    let files = inputs(root.path());
    let server = Arc::new(Server::start());
    let instance = Instance::new(memory_db(), Some(server.client()));

    // Jobs that started in the intermediate folder and were queued again,
    // with nothing staged. With no server to post to, each is held.
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let mut serverless = instance.env();
    serverless.nntp = Arc::new(|| None);
    let service = PostingService::start(instance.db.clone(), serverless, true).await;
    let mut ids = Vec::new();
    for _ in 0..JOBS {
        ids.push(
            service
                .create(request(root.path(), &files))
                .await
                .unwrap()
                .id,
        );
    }
    service.shutdown().await;
    let store = PostingStore::new(instance.db.clone());
    let recorded = instance.intermediate();
    let started = (ids.clone(), recorded.clone());
    blocking(move || {
        let (ids, recorded) = started;
        for id in ids {
            store
                .set_status(
                    id,
                    &[UploadStatus::Held, UploadStatus::Queued],
                    UploadStatus::Queued,
                    None,
                )
                .unwrap();
            let dir = crate::files::staging_dir(&recorded, id);
            store.start(id, 1, &dir.to_string_lossy()).unwrap().unwrap();
            assert!(
                store
                    .set_status(id, &[UploadStatus::Preparing], UploadStatus::Queued, None)
                    .unwrap()
            );
        }
    })
    .await;

    // The folder they recorded lies on a disk with no room until the test
    // gives it some; the intermediate root moves to a roomy one.
    let moved = temp();
    let roomy = moved.path().join("intermediate");
    std::fs::create_dir_all(&roomy).unwrap();
    let full = recorded.clone();
    let room = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let given = Arc::clone(&room);
    let capacity = Arc::new(StorageCapacity::with_probe(
        [
            Location::local(instance.data()),
            Location::local(roomy.clone()),
            Location::local(recorded),
        ],
        Duration::from_secs(365 * 24 * 60 * 60),
        Arc::new(move |path: &Location| {
            let room = if path.starts_with(&full) {
                given.load(std::sync::atomic::Ordering::Acquire)
            } else {
                1 << 40
            };
            Ok(DiskSpace {
                total_bytes: 1 << 41,
                available_bytes: RESERVE + room,
            })
        }),
    ));
    for root in StorageRoot::ALL {
        capacity.wait_for_probes(root, 1);
    }
    let env = || {
        let mut env = instance.env();
        env.capacity = Some(Arc::clone(&capacity));
        env.reserve = RESERVE;
        let (data, roomy) = (instance.data(), roomy.clone());
        env.folders = Arc::new(move || PostingFolders {
            intermediate: roomy.clone(),
            data: data.clone(),
        });
        env
    };
    let from = capacity.root_looks();
    let service = PostingService::start(instance.db.clone(), env(), true).await;
    let mut looks = service.inner.looks.subscribe();

    // The first walk reads each job, and keeps its need on its row.
    loop {
        let mut needs = Vec::new();
        for id in &ids {
            needs.push(service.job(*id).await.unwrap().unwrap().staging_bytes);
        }
        if needs.iter().all(|need| *need > 0) {
            break;
        }
        looks.changed().await.unwrap();
    }
    // At least one walk more, then none: the service stops once every
    // walk under way has ended.
    let walked = *looks.borrow_and_update();
    service.inner.wake.notify_one();
    looks.wait_for(|walks| *walks > walked).await.unwrap();
    service.shutdown().await;
    let walks = *looks.borrow();
    for id in &ids {
        let waiting = service.job(*id).await.unwrap().unwrap();
        assert_eq!(waiting.status, UploadStatus::Queued);
        assert!(waiting.started_at.is_some());
    }

    // The first walk looks up the disk of the folder the jobs share, and
    // of each job's own folder as it reads the job. Each later walk reads
    // only the first job: two lookups, whatever the number of jobs.
    let per_later_walk = 2;
    assert_eq!(
        capacity.root_looks() - from,
        1 + JOBS as u64 + per_later_walk * (walks - 1)
    );

    // A walk that passed the later jobs over unread keeps them waiting on
    // the disk: room there wakes the queue, and each posts.
    let service = PostingService::start(instance.db.clone(), env(), true).await;
    let mut looks = service.inner.looks.subscribe();
    looks.wait_for(|walks| *walks > 0).await.unwrap();
    room.store(1 << 40, std::sync::atomic::Ordering::Release);
    let rereading = Arc::clone(&capacity);
    blocking(move || rereading.reread_roots()).await;
    for id in ids {
        wait_status(&service, id, UploadStatus::Posted).await;
    }
    service.shutdown().await;
}

// The folders are read at each job start: a job made after they change
// writes its NZB under the new data folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_folders_are_read_at_each_job_start() {
    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let moved = temp();
    let folders = Arc::new(Mutex::new(PostingFolders {
        intermediate: instance.intermediate(),
        data: instance.data(),
    }));
    let mut env = instance.env();
    let source = Arc::clone(&folders);
    env.folders = Arc::new(move || source.lock().unwrap().clone());
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = PostingService::start(instance.db.clone(), env, true).await;

    *folders.lock().unwrap() = PostingFolders {
        intermediate: moved.path().join("intermediate"),
        data: moved.path().join("data"),
    };
    let job = service.create(request(root.path(), &files)).await.unwrap();
    let posted = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(
        posted.nzb_path.as_deref(),
        nzb_path(&moved.path().join("data"), job.id).to_str()
    );
    read_nzb(&posted);
    service.shutdown().await;
}

// A run the engine reports as checking reads as Checking, with its count
// of articles checked.
#[test]
fn a_run_the_engine_reports_checking_reads_as_checking() {
    use std::sync::atomic::Ordering;
    let clock = PostingClock::fixed_unix(DATE);
    let live = LiveJob::new(1, UploadCounters::default(), Duration::ZERO);
    assert_eq!(live.snapshot(&clock).phase, UploadStatus::Preparing);
    live.set_phase(UploadStatus::Posting);
    assert_eq!(live.snapshot(&clock).phase, UploadStatus::Posting);
    live.progress.checking.store(true, Ordering::Release);
    live.progress.checked.store(3, Ordering::Release);
    let snapshot = live.snapshot(&clock);
    assert_eq!(snapshot.phase, UploadStatus::Checking);
    assert_eq!(snapshot.checked_articles, 3);
    assert_eq!(live.engine_phase(), UploadStatus::Checking);
}

// Removing a posted job removes its row, tags and NZB file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_a_posted_job_removes_its_nzb() {
    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let mut job = request(root.path(), &files);
    job.tags = vec!["mine".to_owned()];
    let job = service.create(job).await.unwrap();
    let posted = wait_status(&service, job.id, UploadStatus::Posted).await;
    let path = PathBuf::from(posted.nzb_path.unwrap());
    assert!(path.exists());

    service.remove(job.id).await.unwrap();
    assert!(row(&service, job.id).await.is_none());
    assert!(!path.exists());
    assert!(job_tags(&instance.db, job.id).await.is_empty());
    service.shutdown().await;
}

// Retention prunes settled rows past the setting with their NZB files, and
// keeps recent and unsettled ones.
#[test]
fn retention_prunes_settled_rows_past_the_setting() {
    const DAY_MS: i64 = 24 * 60 * 60 * 1000;
    let db = memory_db();
    let store = PostingStore::new(db.clone());
    let folder = temp();
    let create = |name: &str| {
        store
            .create(NewUploadJob {
                kind: UploadKind::Usenet,
                name: name.to_owned(),
                created_at: 0,
                profile_name: None,
                base_dir: "/in".to_owned(),
                total_bytes: 1,
                total_articles: 1,
                staging_bytes: 0,
                plan_format: 1,
                plan: vec![1, 2, 3],
                tags: Vec::new(),
                servers: Vec::new(),
                password: None,
            })
            .unwrap()
    };
    let settle = |id: u64, at: i64| {
        let path = folder.path().join(format!("{id}.nzb"));
        std::fs::write(&path, b"nzb").unwrap();
        store
            .settle(
                id,
                Settle {
                    status: UploadStatus::Posted,
                    settled_at: at,
                    counters: UploadCounters::default(),
                    totals: None,
                    error: None,
                    failure: None,
                    nzb: Some((path.to_string_lossy().into_owned(), 3, [0; 32])),
                },
            )
            .unwrap();
        path
    };
    let old = create("old");
    let recent = create("recent");
    let unsettled = create("unsettled");
    let old_file = settle(old, DAY_MS);
    let recent_file = settle(recent, 9 * DAY_MS);
    let now = 10 * DAY_MS;

    // Off: nothing goes.
    assert_eq!(prune_settled(&store, 0, now, &mut Vec::new()).unwrap(), 0);
    assert!(store.job(old).unwrap().is_some());

    assert_eq!(prune_settled(&store, 7, now, &mut Vec::new()).unwrap(), 1);
    assert!(store.job(old).unwrap().is_none());
    assert!(!old_file.exists());
    assert!(store.job(recent).unwrap().is_some());
    assert!(recent_file.exists());
    assert_eq!(
        store.job(unsettled).unwrap().unwrap().status,
        UploadStatus::Queued
    );
}

// Retention that prunes the last upload job reads the presence of jobs
// again and moves the change count, as a remove does; a pass with nothing
// due moves neither and writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_pruning_the_last_job_clears_the_presence_of_jobs() {
    const DAY_MS: i64 = 24 * 60 * 60 * 1000;
    let instance = Instance::new(memory_db(), None);
    let db = instance.db.clone();
    let id = blocking(move || settled_job(&PostingStore::new(db))).await;
    let service = instance.start(true).await;
    assert!(service.activity().presence().jobs);
    let mut changes = service.subscribe();
    changes.borrow_and_update();
    let writes = service.store().writes();

    // Nothing due: no write, no change, presence as it was.
    assert_eq!(service.prune_settled(7, 5).await.unwrap(), 0);
    assert!(!changes.has_changed().unwrap());
    assert_eq!(service.store().writes(), writes);
    assert!(service.activity().presence().jobs);

    let seen = service.activity().revision();
    assert_eq!(service.prune_settled(7, 30 * DAY_MS).await.unwrap(), 1);
    assert!(row(&service, id).await.is_none());
    assert!(changes.has_changed().unwrap());
    // The job that went is named.
    assert_eq!(
        service.activity().changed_since(seen),
        crate::UploadChanges::Jobs([id].into())
    );
    let presence = service.activity().presence();
    assert!(!presence.jobs);
    assert!(!presence.running);
    service.shutdown().await;
}

// Posting's presence of jobs counts usenet jobs only: torrent jobs alone
// show none. Whether torrent jobs are left is kept beside it, and
// retention, which prunes both kinds, reads it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn posting_presence_counts_usenet_jobs_only() {
    const DAY_MS: i64 = 24 * 60 * 60 * 1000;
    let instance = Instance::new(memory_db(), None);
    let db = instance.db.clone();
    let torrent = blocking(move || settled_torrent_job(&PostingStore::new(db))).await;
    let service = instance.start(true).await;
    let presence = service.activity().presence();
    assert!(!presence.jobs, "a torrent job is not a posting job");
    assert!(!presence.running);

    // The torrent creation service keeps this; the test stands in for it.
    let reader = service.clone();
    blocking(move || {
        reader
            .activity()
            .refresh_torrent_jobs(|| reader.store().any_job_of(UploadKind::Torrent))
            .unwrap();
    })
    .await;
    let presence = service.activity().presence();
    assert!(presence.torrent_jobs && !presence.jobs);

    assert_eq!(service.prune_settled(7, 30 * DAY_MS).await.unwrap(), 1);
    assert!(row(&service, torrent).await.is_none());
    assert!(!service.activity().presence().torrent_jobs);
    service.shutdown().await;
}

// A torrent job settled Created, as the torrent creation service leaves one.
fn settled_torrent_job(store: &PostingStore<Database>) -> u64 {
    let id = store
        .create_torrent(
            NewUploadJob {
                kind: UploadKind::Torrent,
                name: "torrent".to_owned(),
                created_at: 0,
                profile_name: None,
                base_dir: "/in".to_owned(),
                total_bytes: 1,
                total_articles: 1,
                staging_bytes: 0,
                plan_format: 1,
                plan: vec![1],
                tags: Vec::new(),
                servers: Vec::new(),
                password: None,
            },
            TorrentOptions {
                source_path: "/in/payload".to_owned(),
                format: TorrentJobFormat::Hybrid,
                piece_length: 16384,
                requested_piece_length: 0,
                total_pieces: 1,
                private: false,
                ignore_dotfiles: false,
                start_seeding: false,
            },
            Default::default(),
        )
        .unwrap();
    store
        .settle(
            id,
            Settle {
                status: UploadStatus::Created,
                settled_at: 5,
                counters: UploadCounters::default(),
                totals: None,
                failure: None,
                error: None,
                nzb: None,
            },
        )
        .unwrap();
    id
}

// The service over a folder source the test can change, with the saved
// defaults.
async fn start_with_folders(instance: &Instance) -> (PostingService, Arc<Mutex<PostingFolders>>) {
    let folders = Arc::new(Mutex::new(PostingFolders {
        intermediate: instance.intermediate(),
        data: instance.data(),
    }));
    let mut env = instance.env();
    let source = Arc::clone(&folders);
    env.folders = Arc::new(move || source.lock().unwrap().clone());
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = PostingService::start(instance.db.clone(), env, true).await;
    (service, folders)
}

// A job paused mid-post, with the intermediate folder changed after it.
async fn paused_then_moved(
    instance: &Instance,
    server: &Arc<Server>,
    root: &Path,
    files: &[PathBuf],
    moved: &Path,
) -> (PostingService, u64) {
    let (service, folders) = start_with_folders(instance).await;
    let job = service.create(request(root, files)).await.unwrap();
    wait_holding(server).await;
    service.pause(job.id).await.unwrap();
    server.open();
    let paused = wait_status(&service, job.id, UploadStatus::Paused).await;
    assert_eq!(
        paused.staging_dir.as_deref(),
        crate::files::staging_dir(&instance.intermediate(), job.id).to_str()
    );
    assert!(staged(instance, job.id));
    folders.lock().unwrap().intermediate = moved.join("intermediate");
    (service, job.id)
}

// A job keeps the staging folder it recorded at its first start: a change
// of the intermediate folder after it does not move it. Its resume reads
// its staging from there and gives the NZB an uninterrupted run gives, and
// the start clears only par2-rs's in-progress outputs from that folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_started_job_keeps_its_staging_folder_when_the_setting_changes() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;
    let server = Arc::new(Server::start());
    server.hold_at(FIRST_RECOVERY_POST);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let moved = temp();
    let (service, id) =
        paused_then_moved(&instance, &server, root.path(), &files, moved.path()).await;

    let staging = crate::files::staging_dir(&instance.intermediate(), id);
    let residue = staging.join(".par2-create-4242-1765000000000000000-1-0.tmp");
    let backup = staging.join(".par2-create-backup-4242-1765000000000000000-1-0.tmp");
    let other = staging.join("other.tmp");
    std::fs::write(&residue, b"partial").unwrap();
    std::fs::create_dir(&backup).unwrap();
    std::fs::write(&other, b"not par2-rs's").unwrap();

    service.resume(id).await.unwrap();
    let posted = wait_status(&service, id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&posted), reference);
    assert_eq!(posted.staging_dir.as_deref(), staging.to_str());
    assert!(!residue.exists());
    assert!(backup.is_dir());
    assert!(other.exists());
    assert!(!crate::files::staging_dir(&moved.path().join("intermediate"), id).exists());
    service.shutdown().await;
}

// Cancel deletes the staging from the folder the job recorded, not from
// the intermediate folder the settings name now.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_deletes_the_recorded_staging_after_the_setting_changes() {
    let root = temp();
    let files = inputs(root.path());
    let server = Arc::new(Server::start());
    server.hold_at(FIRST_RECOVERY_POST);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let moved = temp();
    let (service, id) =
        paused_then_moved(&instance, &server, root.path(), &files, moved.path()).await;

    service.cancel(id).await.unwrap();
    assert_eq!(
        row(&service, id).await.unwrap().status,
        UploadStatus::Cancelled
    );
    assert!(!crate::files::staging_dir(&instance.intermediate(), id).exists());
    service.shutdown().await;
}

// An output write cut short leaves no temporary file: the job records no
// path for it, so nothing else would delete it.
#[test]
fn a_failed_output_write_leaves_no_part_file() {
    let data = temp();
    let path = crate::files::nzb_path(data.path(), 1);
    let failed = crate::files::write_atomic_by(data.path(), &path, b"<nzb/>", |file, nzb| {
        std::io::Write::write_all(file, &nzb[..2])?;
        Err(std::io::Error::other("disk full"))
    });
    assert!(failed.is_err());
    let parent = path.parent().unwrap();
    let left: Vec<_> = std::fs::read_dir(parent)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert!(left.is_empty(), "{left:?}");

    let (written, len, _) = crate::write_atomic(data.path(), &path, b"<nzb/>").unwrap();
    assert_eq!((written.as_str(), len), (path.to_str().unwrap(), 6));
    assert_eq!(std::fs::read(&path).unwrap(), b"<nzb/>");
}

// A job's staging cleanup, on settle, remove and restart, removes its PAR3
// work folder whole and its PAR2 stage files, and nothing in staging the job
// does not own.
#[test]
fn staging_cleanup_removes_recovery_residue() {
    const STAGE: &str = ".par2-create-1-2-3-4.tmp";
    const LOOKALIKE: &str = ".par2-create-backup.tmp";
    let fill = |staging: &std::path::Path| {
        let work = staging.join(weaver_posting::PAR3_WORK_DIR);
        std::fs::create_dir_all(work.join("recovery-spool")).unwrap();
        std::fs::write(work.join("show.vol0+1.par3"), b"part").unwrap();
        std::fs::write(work.join("recovery-spool").join("spool"), b"spool").unwrap();
        std::fs::write(staging.join("show.par3"), b"set").unwrap();
        std::fs::write(staging.join(STAGE), b"recovery").unwrap();
        std::fs::write(staging.join(LOOKALIKE), b"not the job's").unwrap();
        std::fs::write(staging.join("other"), b"not the job's").unwrap();
        work
    };

    let settled = temp();
    let work = fill(settled.path());
    crate::files::delete_staged(settled.path(), &["show.par3".to_owned()]);
    assert!(!work.exists());
    assert!(!settled.path().join("show.par3").exists());
    assert!(!settled.path().join(STAGE).exists());
    assert!(settled.path().join(LOOKALIKE).exists());
    assert!(settled.path().join("other").exists());

    let restarted = temp();
    let work = fill(restarted.path());
    crate::files::remove_recovery_residue(restarted.path());
    assert!(!work.exists());
    assert!(!restarted.path().join(STAGE).exists());
    assert!(restarted.path().join("show.par3").exists());
    assert!(restarted.path().join("other").exists());

    let emptied = temp();
    let work = fill(emptied.path());
    std::fs::remove_file(emptied.path().join("other")).unwrap();
    std::fs::remove_file(emptied.path().join(LOOKALIKE)).unwrap();
    crate::files::delete_staged(emptied.path(), &["show.par3".to_owned()]);
    assert!(!work.exists());
    assert!(!emptied.path().exists());
}

// Only par2-rs's stage file name is taken for residue.
#[test]
fn only_par2_stage_names_are_residue() {
    use crate::files::is_par2_stage_name;
    assert!(is_par2_stage_name(".par2-create-1-2-3-4.tmp"));
    assert!(is_par2_stage_name(
        ".par2-create-4242-1765000000000000000-12-99.tmp"
    ));
    for name in [
        ".par2-create-backup-1-2-3-4.tmp",
        ".par2-create-quarantine-1-2-3-4.tmp",
        ".par2-create-1-2-3.tmp",
        ".par2-create-1-2-3-4-5.tmp",
        ".par2-create-1-2-3-4.par2",
        ".par2-create-1--3-4.tmp",
        "par2-create-1-2-3-4.tmp",
        "show.par2",
        "show.vol00+01.par2",
        ".par2-create-1-2-3-x.tmp",
    ] {
        assert!(!is_par2_stage_name(name), "{name}");
    }
}

// The disk-fit pick: the least queued staging is read from the index
// alone, and the oldest fitting job by an index search, never a scan.
#[test]
fn the_disk_fit_pick_reads_by_index() {
    use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};
    use weaver_server_posting_store::store::{
        LEAST_QUEUED_STAGING_SQL, NEXT_QUEUED_FITTING_SQL, NEXT_QUEUED_SQL, STARTED_QUEUED_SQL,
    };

    let held = memory_db();
    let db = &*held;
    let plan = |sql: &str, args: Vec<SqlArg>| -> Vec<String> {
        let datastore = db.datastore();
        let explained = format!("EXPLAIN QUERY PLAN {sql}");
        db.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &explained, &args)
                .await?
                .iter()
                .map(|row| row.text("detail"))
                .collect::<Result<Vec<_>, _>>()
        })
        .unwrap()
    };
    let queued = || SqlArg::I64(UploadStatus::Queued.code());
    let usenet = || SqlArg::I64(UploadKind::Usenet.code());

    let least = plan(LEAST_QUEUED_STAGING_SQL, vec![usenet(), queued()]);
    assert!(
        least
            .iter()
            .any(|step| step.contains("INDEX upload_jobs_new_staging")),
        "{least:?}"
    );
    let next = plan(NEXT_QUEUED_SQL, vec![usenet(), queued(), SqlArg::I64(0)]);
    assert!(
        next.iter()
            .any(|step| step.contains("INDEX upload_jobs_new_queue")),
        "{next:?}"
    );
    let started = plan(
        STARTED_QUEUED_SQL,
        vec![usenet(), queued(), SqlArg::I64(0), SqlArg::I64(256)],
    );
    assert!(
        started
            .iter()
            .any(|step| step.contains("INDEX upload_jobs_started_queue")),
        "{started:?}"
    );
    let fitting = plan(
        NEXT_QUEUED_FITTING_SQL,
        vec![usenet(), queued(), SqlArg::I64(1000), SqlArg::I64(0)],
    );
    assert!(
        fitting
            .iter()
            .any(|step| step.starts_with("SEARCH upload_jobs")),
        "{fitting:?}"
    );
    assert!(
        !fitting
            .iter()
            .any(|step| step.starts_with("SCAN upload_jobs")),
        "{fitting:?}"
    );
}

// The pick answers "nothing fits" from the least staging alone, and
// otherwise gives the oldest queued job that fits.
#[test]
fn the_disk_fit_pick_gives_the_oldest_job_that_fits() {
    use weaver_server_posting_store::store::StartedQueued;

    let store = PostingStore::new(memory_db());
    let create = |staging_bytes: u64| {
        store
            .create(NewUploadJob {
                kind: UploadKind::Usenet,
                name: "job".to_owned(),
                created_at: 0,
                profile_name: None,
                base_dir: "/in".to_owned(),
                total_bytes: 1,
                total_articles: 1,
                staging_bytes,
                plan_format: 1,
                plan: vec![1],
                tags: Vec::new(),
                servers: Vec::new(),
                password: None,
            })
            .unwrap()
    };
    let large = create(100);
    let small = create(50);
    let smaller = create(40);

    assert_eq!(
        store.next_queued(UploadKind::Usenet, None, 0).unwrap(),
        Some(large)
    );
    assert_eq!(
        store.next_queued(UploadKind::Usenet, Some(39), 0).unwrap(),
        None
    );
    assert_eq!(
        store.next_queued(UploadKind::Usenet, Some(45), 0).unwrap(),
        Some(smaller)
    );
    assert_eq!(
        store.next_queued(UploadKind::Usenet, Some(60), 0).unwrap(),
        Some(small)
    );
    assert_eq!(
        store.next_queued(UploadKind::Usenet, Some(100), 0).unwrap(),
        Some(large)
    );

    // A first start records the folder; a later one keeps it.
    assert_eq!(
        store.start(small, 1, "/first").unwrap().as_deref(),
        Some("/first")
    );
    assert_eq!(store.start(small, 2, "/second").unwrap(), None);

    // A job that ran stages on the disk of the folder it recorded: it is
    // read apart from the jobs that never started, with that folder and
    // what it still needs, whatever the room on the disk a first start
    // stages on.
    let queue = |id| {
        store
            .set_status(id, &[UploadStatus::Preparing], UploadStatus::Queued, None)
            .unwrap()
    };
    assert!(queue(small));
    let started = |after| store.started_queued(UploadKind::Usenet, after, 10).unwrap();
    assert_eq!(
        started(0),
        vec![StartedQueued {
            id: small,
            staging_dir: "/first".to_owned(),
            staging_bytes: 0,
        }]
    );
    assert_eq!(
        store.next_queued(UploadKind::Usenet, Some(45), 0).unwrap(),
        Some(smaller)
    );
    assert_eq!(
        store.next_queued(UploadKind::Usenet, None, large).unwrap(),
        Some(smaller)
    );
    store.set_staging_left(small, 30).unwrap();
    assert_eq!(started(0)[0].staging_bytes, 30);
    assert_eq!(
        store.next_queued(UploadKind::Usenet, Some(39), 0).unwrap(),
        None
    );
    assert!(started(small).is_empty());
    assert_eq!(
        store.started_queued(UploadKind::Usenet, 0, 0).unwrap(),
        Vec::new()
    );
}

// A cancelled job's staging and state are gone and it settles Cancelled.
async fn assert_cancelled(service: &PostingService, instance: &Instance, id: u64) {
    let row = wait_for(service, id, |row| row.status.settled()).await;
    assert_eq!(row.status, UploadStatus::Cancelled);
    assert!(row.settled_at.is_some());
    let staging = crate::files::staging_dir(&instance.intermediate(), id);
    let left: Vec<_> = std::fs::read_dir(&staging)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.file_name())
        .collect();
    assert!(!staging.exists(), "left in staging: {left:?}");
    assert!(service.store().load_state(id).unwrap().is_none());
}

// A cancel given after a pause, while the run is still ending, wins: the
// job is cancelled, not paused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_after_a_pause_while_the_run_ends_cancels() {
    let root = temp();
    let files = inputs(root.path());
    let server = Arc::new(Server::start());
    server.hold_at(3);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    service.pause(job.id).await.unwrap();
    service.cancel(job.id).await.unwrap();
    server.open();
    assert_cancelled(&service, &instance, job.id).await;
    service.shutdown().await;
}

// A cancel given after posting is switched off, while the run is still
// ending, wins over the hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_after_switch_off_while_the_run_ends_cancels() {
    let root = temp();
    let files = inputs(root.path());
    let server = Arc::new(Server::start());
    server.hold_at(3);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    service.set_enabled(false).await.unwrap();
    service.cancel(job.id).await.unwrap();
    server.open();
    assert_cancelled(&service, &instance, job.id).await;
    service.shutdown().await;
}

// Posting switched off and on again before the run it stopped has ended:
// the job goes back to the queue, not to Held, and runs to the NZB an
// uninterrupted run gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn switch_off_then_on_before_the_run_ends_queues_the_job_again() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    server.hold_at(3);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    service.set_enabled(false).await.unwrap();
    service.set_enabled(true).await.unwrap();
    // The run under way keeps its row until it ends.
    assert_eq!(
        row(&service, job.id).await.unwrap().status,
        UploadStatus::Posting
    );
    server.open();
    let row = wait_for(&service, job.id, |row| {
        matches!(row.status, UploadStatus::Posted | UploadStatus::Held)
    })
    .await;
    assert_eq!(row.status, UploadStatus::Posted);
    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    service.shutdown().await;
}

// Switched off, `run_ended` returns once the run it stopped has written
// its end: the job reads Held at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_ended_waits_for_the_stopped_run_to_write_its_end() {
    let root = temp();
    let files = inputs(root.path());
    let server = Arc::new(Server::start());
    server.hold_at(3);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    service.set_enabled(false).await.unwrap();
    let ended = {
        let service = service.clone();
        tokio::spawn(async move { service.run_ended().await })
    };
    server.open();
    ended.await.unwrap();
    assert_eq!(
        row(&service, job.id).await.unwrap().status,
        UploadStatus::Held
    );
    assert!(service.live(job.id).is_none());
    // With no run under way it returns at once.
    service.run_ended().await;
    service.shutdown().await;
}

// A job made to test the store's writes on, settled Posted.
fn settled_job(store: &PostingStore<Database>) -> u64 {
    let id = store
        .create(NewUploadJob {
            kind: UploadKind::Usenet,
            name: "job".to_owned(),
            created_at: 0,
            profile_name: None,
            base_dir: "/in".to_owned(),
            total_bytes: 1,
            total_articles: 1,
            staging_bytes: 0,
            plan_format: 1,
            plan: vec![1],
            tags: Vec::new(),
            servers: Vec::new(),
            password: None,
        })
        .unwrap();
    store
        .settle(
            id,
            Settle {
                status: UploadStatus::Posted,
                settled_at: 5,
                counters: UploadCounters {
                    posted_articles: 1,
                    ..UploadCounters::default()
                },
                totals: None,
                error: None,
                failure: None,
                nzb: None,
            },
        )
        .unwrap();
    id
}

// A stop or a progress save that lands after a job settled leaves the row
// settled, its counters as settled, and writes no state for it.
#[test]
fn status_writes_never_reopen_a_settled_job() {
    let store = PostingStore::new(memory_db());
    let id = settled_job(&store);
    let late = UploadCounters {
        posted_articles: 9,
        ..UploadCounters::default()
    };

    store
        .stopped(id, UploadStatus::Held, late, None, None, None)
        .unwrap();
    store
        .save_progress(id, 1, vec![2], late, Some(UploadStatus::Posting))
        .unwrap();
    store.save_progress(id, 1, vec![3], late, None).unwrap();

    let row = store.job(id).unwrap().unwrap();
    assert_eq!(row.status, UploadStatus::Posted);
    assert_eq!(row.settled_at, Some(5));
    assert_eq!(row.counters.posted_articles, 1);
    assert!(store.load_state(id).unwrap().is_none());
}

// A job's plan is written once, with the job; each progress save writes the
// checkpoint alone, in its place.
#[test]
fn a_save_rewrites_the_checkpoint_and_never_the_plan() {
    let store = PostingStore::new(memory_db());
    let id = store
        .create(NewUploadJob {
            kind: UploadKind::Usenet,
            name: "job".to_owned(),
            created_at: 0,
            profile_name: None,
            base_dir: "/in".to_owned(),
            total_bytes: 1,
            total_articles: 1,
            staging_bytes: 0,
            plan_format: 7,
            plan: vec![1, 2, 3],
            tags: Vec::new(),
            servers: Vec::new(),
            password: None,
        })
        .unwrap();
    let fresh = store.load_state(id).unwrap().expect("the job's state");
    assert_eq!(
        (fresh.plan_format, fresh.plan.as_slice()),
        (7, &[1, 2, 3][..])
    );
    assert_eq!(fresh.checkpoint, None);

    let counters = UploadCounters::default();
    store
        .save_progress(id, 4, vec![9], counters, Some(UploadStatus::Posting))
        .unwrap();
    store
        .save_progress(id, 5, vec![8, 8], counters, None)
        .unwrap();

    let saved = store.load_state(id).unwrap().expect("the job's state");
    assert_eq!(
        (saved.plan_format, saved.plan.as_slice()),
        (7, &[1, 2, 3][..])
    );
    assert_eq!(saved.checkpoint, Some((5, vec![8, 8])));
}

// A paused job whose input changes before its resume fails with
// `POSTING_INPUT_CHANGED`, and its staging folder goes with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_resume_deletes_the_staging() {
    let root = temp();
    let files = inputs(root.path());
    let server = Arc::new(Server::start());
    server.hold_at(FIRST_RECOVERY_POST);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;
    service.pause(job.id).await.unwrap();
    server.open();
    wait_status(&service, job.id, UploadStatus::Paused).await;
    assert!(staged(&instance, job.id));

    std::fs::write(&files[0], bytes(200_001, 9)).unwrap();
    service.resume(job.id).await.unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Failed).await;
    assert_eq!(
        row.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::InputChanged.as_str())
    );
    assert!(!crate::files::staging_dir(&instance.intermediate(), job.id).exists());
    service.shutdown().await;
}

// A request whose job fails fast on a refused post: one lane, no checks, no
// recovery set, and no retry or repost of a refused article.
fn failing_request(root: &Path, inputs: &[PathBuf]) -> CreateRequest {
    CreateRequest {
        overrides: PostingSettings {
            check: Some(false),
            recovery: Some(RecoverySetting::None),
            rejected_retries: Some(0),
            rejected_reposts: Some(0),
            lane_count: Some(1),
            ..PostingSettings::default()
        },
        ..request(root, inputs)
    }
}

// A job that fails after the server accepted some of its articles settles
// Failed with an NZB of exactly those articles, kept under the failed name
// and marked incomplete once in its head.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_failing_after_accepted_articles_keeps_their_nzb_marked_failed() {
    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    server.reject_from(5);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service
        .create(failing_request(root.path(), &files))
        .await
        .unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Failed).await;

    assert!(row.nzb_incomplete());
    assert_eq!(
        row.nzb_path.as_deref(),
        crate::files::failed_nzb_path(&instance.data(), job.id).to_str()
    );
    assert!(!nzb_path(&instance.data(), job.id).exists());
    let nzb = read_nzb(&row);
    let text = String::from_utf8(nzb.clone()).unwrap();
    assert_eq!(
        text.matches("<meta type=\"x-weaver-incomplete\">true</meta>")
            .count(),
        1,
        "{text}"
    );
    assert!(weaver_nzb::check_nzb_well_formed(&nzb).is_empty());
    let parsed = weaver_nzb::parse_nzb(&nzb).unwrap();
    let listed: HashSet<String> = parsed
        .files
        .iter()
        .flat_map(|file| &file.segments)
        .map(|segment| segment.message_id().to_owned())
        .collect();
    // Exactly the four posts the server took, no other id.
    assert_eq!(listed.len(), segments(&nzb));
    assert_eq!(listed, server.held());
    assert_eq!(listed.len(), 4);
    service.shutdown().await;
}

// With checks on and none due yet, a job that fails after the server
// accepted some of its articles keeps an NZB of every one of them, though
// no check has confirmed any.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_failing_before_its_checks_keeps_an_nzb_of_the_accepted_articles() {
    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    server.reject_from(5);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let mut request = failing_request(root.path(), &files);
    request.overrides.check = Some(true);
    request.overrides.check_delay_ms = Some(60 * 60 * 1000);
    let job = service.create(request).await.unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Failed).await;

    assert_eq!(server.stats(), 0, "no check was due");
    assert!(row.nzb_incomplete());
    assert_eq!(
        row.nzb_path.as_deref(),
        crate::files::failed_nzb_path(&instance.data(), job.id).to_str()
    );
    let nzb = read_nzb(&row);
    assert!(weaver_nzb::check_nzb_well_formed(&nzb).is_empty());
    let parsed = weaver_nzb::parse_nzb(&nzb).unwrap();
    assert!(weaver_nzb::is_incomplete(&parsed.meta));
    let listed: HashSet<String> = parsed
        .files
        .iter()
        .flat_map(|file| &file.segments)
        .map(|segment| segment.message_id().to_owned())
        .collect();
    assert_eq!(listed.len(), segments(&nzb));
    assert_eq!(listed, server.held());
    assert_eq!(listed.len(), 4);
    service.shutdown().await;
}

// A job whose first post is refused has nothing accepted: it settles Failed
// with no NZB, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_failing_before_any_article_is_accepted_keeps_no_nzb() {
    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    server.reject_from(1);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service
        .create(failing_request(root.path(), &files))
        .await
        .unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Failed).await;
    assert!(server.held().is_empty());
    assert_eq!(row.nzb_path, None);
    assert_eq!(row.nzb_len, None);
    assert!(!row.nzb_incomplete());
    assert!(!crate::files::failed_nzb_path(&instance.data(), job.id).exists());
    service.shutdown().await;
}

// Removing a failed job deletes its failed NZB with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_a_failed_job_deletes_its_failed_nzb() {
    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    server.reject_from(3);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service
        .create(failing_request(root.path(), &files))
        .await
        .unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Failed).await;
    let path = PathBuf::from(row.nzb_path.clone().expect("a failed NZB"));
    assert!(path.exists());
    service.remove(job.id).await.unwrap();
    assert!(!path.exists());
    service.shutdown().await;
}

// Posting off with only settled jobs still reports that posting jobs
// exist, and none running.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn posting_off_with_settled_jobs_reports_jobs() {
    let instance = Instance::new(memory_db(), None);
    let db = instance.db.clone();
    blocking(move || settled_job(&PostingStore::new(db))).await;
    let service = instance.start(false).await;
    let presence = service.activity().presence();
    assert!(presence.jobs);
    assert!(!presence.running);
    service.shutdown().await;
}

// More than 32 tags, or a tag over 64 bytes, is refused at create with
// `POSTING_PLAN_INVALID`, by the service and by the store; at the bounds a
// job is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tags_past_their_bounds_are_refused_at_create() {
    use weaver_server_posting_store::{MAX_JOB_TAGS, MAX_TAG_BYTES, StoreError};
    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    let tagged = |tags: Vec<String>| CreateRequest {
        tags,
        ..request(root.path(), &files)
    };
    let many: Vec<String> = (0..=MAX_JOB_TAGS).map(|n| format!("t{n}")).collect();
    let long = vec!["x".repeat(MAX_TAG_BYTES + 1)];
    for tags in [many.clone(), long.clone()] {
        let error = service.create(tagged(tags)).await.unwrap_err();
        assert_eq!(
            error.code(),
            Some(PostingRefusalCode::Job(PostingCode::PlanInvalid)),
            "{error}"
        );
    }
    let store = service.store().clone();
    blocking(move || {
        for tags in [many, long] {
            let refused = store.create(NewUploadJob {
                kind: UploadKind::Usenet,
                name: "job".to_owned(),
                created_at: 0,
                profile_name: None,
                base_dir: "/in".to_owned(),
                total_bytes: 1,
                total_articles: 1,
                staging_bytes: 0,
                plan_format: 1,
                plan: vec![1],
                tags,
                servers: Vec::new(),
                password: None,
            });
            assert!(matches!(refused, Err(StoreError::Tags(_))));
        }
    })
    .await;
    let jobs = service.clone();
    assert!(
        blocking(move || jobs.store().list(None, None, 10).unwrap())
            .await
            .is_empty()
    );

    let at_bounds: Vec<String> = (0..MAX_JOB_TAGS)
        .map(|n| format!("{n:0>width$}", width = MAX_TAG_BYTES))
        .collect();
    let job = service.create(tagged(at_bounds)).await.unwrap();
    assert_eq!(job_tags(&instance.db, job.id).await.len(), MAX_JOB_TAGS);
    service.shutdown().await;
}

// A job's first start clears what an earlier job of the same id left in
// its staging folder and at its NZB path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_start_clears_leftovers_of_the_same_id() {
    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    let instance = Instance::new(memory_db(), None);
    let client = Arc::new(Mutex::new(None::<Arc<NntpClient>>));
    let mut env = instance.env();
    let source = Arc::clone(&client);
    env.nntp = Arc::new(move || source.lock().unwrap().clone());
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = PostingService::start(instance.db.clone(), env, true).await;

    // With no server the job is held before it ever starts.
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_status(&service, job.id, UploadStatus::Held).await;
    let staging = crate::files::staging_dir(&instance.intermediate(), job.id);
    std::fs::create_dir_all(staging.join("old")).unwrap();
    std::fs::write(staging.join("show.par2"), b"left before").unwrap();
    std::fs::write(staging.join("old/other"), b"left before").unwrap();
    let nzb = nzb_path(&instance.data(), job.id);
    std::fs::create_dir_all(nzb.parent().unwrap()).unwrap();
    std::fs::write(&nzb, b"left before").unwrap();

    *client.lock().unwrap() = Some(server.client());
    service.resume(job.id).await.unwrap();
    let posted = wait_status(&service, job.id, UploadStatus::Posted).await;
    read_nzb(&posted);
    assert!(!staging.exists());
    no_repeats(&server.posted());
    service.shutdown().await;
}

// A run the engine stopped because its state could not be saved pauses the
// job with POSTING_SAVE_FAILED and keeps its staging for the resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_save_pauses_the_job_and_keeps_its_staging() {
    use crate::runner::{Failure, RunEnd, RunFolders, finish};
    use weaver_posting::{JobError, PostJobError};

    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_status(&service, job.id, UploadStatus::Held).await;

    // As a run under way: its row posting, its run installed, its staging
    // on disk.
    let store = service.store().clone();
    let id = job.id;
    blocking(move || {
        assert!(
            store
                .set_status(id, &[UploadStatus::Held], UploadStatus::Posting, None)
                .unwrap()
        );
    })
    .await;
    let staging = crate::files::staging_dir(&instance.intermediate(), job.id);
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::write(staging.join("show.par2"), b"staged").unwrap();
    let live = Arc::new(LiveJob::new(
        job.id,
        UploadCounters::default(),
        Duration::ZERO,
    ));
    service.inner.control().running = Some(Arc::clone(&live));

    let inner = Arc::clone(&service.inner);
    let folders = RunFolders {
        staging: staging.clone(),
        data: instance.data(),
    };
    let end = RunEnd {
        outcome: Err(Failure::Job(JobError::Post(PostJobError::StateSaveFailed(
            weaver_posting::SaveFault::Write,
        )))),
        failed_nzb: None,
        failed_articles: 0,
    };
    blocking(move || finish(&inner, &live, &folders, end)).await;

    let paused = row(&service, job.id).await.unwrap();
    assert_eq!(paused.status, UploadStatus::Paused);
    assert_eq!(
        paused.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::SaveFailed.as_str())
    );
    assert!(staging.join("show.par2").exists());
    assert!(service.inner.control().running.is_none());
    service.shutdown().await;
}

// A run that ends stores the job's real totals over the planned estimate,
// and the distinct articles servers accepted, whether it pauses or fails. A
// run that never sized its files keeps the estimate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_run_stores_its_real_totals_and_accepted_articles() {
    use std::sync::atomic::Ordering;

    use crate::runner::{Failure, RunEnd, RunFolders, finish};
    use weaver_posting::{JobError, PostJobError};

    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    type End = (fn() -> Failure, UploadStatus, Option<(u64, u64)>);
    let ends: [End; 3] = [
        (
            || {
                Failure::Job(JobError::Post(PostJobError::StateSaveFailed(
                    weaver_posting::SaveFault::Write,
                )))
            },
            UploadStatus::Paused,
            Some((351_234, 9)),
        ),
        (
            || Failure::Job(JobError::NoFiles),
            UploadStatus::Failed,
            Some((352_345, 10)),
        ),
        (
            || Failure::Job(JobError::NoFiles),
            UploadStatus::Failed,
            None,
        ),
    ];
    for (outcome, status, totals) in ends {
        let job = service.create(request(root.path(), &files)).await.unwrap();
        wait_status(&service, job.id, UploadStatus::Held).await;
        let store = service.store().clone();
        let id = job.id;
        blocking(move || {
            assert!(
                store
                    .set_status(id, &[UploadStatus::Held], UploadStatus::Posting, None)
                    .unwrap()
            );
        })
        .await;
        let live = Arc::new(LiveJob::new(
            job.id,
            UploadCounters::default(),
            Duration::ZERO,
        ));
        live.progress.parts_accepted.store(5, Ordering::Release);
        if let Some((bytes, articles)) = totals {
            live.progress.job_bytes.store(bytes, Ordering::Release);
            live.progress
                .job_articles
                .store(articles, Ordering::Release);
        }
        service.inner.control().running = Some(Arc::clone(&live));
        let inner = Arc::clone(&service.inner);
        let folders = RunFolders {
            staging: crate::files::staging_dir(&instance.intermediate(), job.id),
            data: instance.data(),
        };
        let end = RunEnd {
            outcome: Err(outcome()),
            failed_nzb: None,
            failed_articles: 0,
        };
        blocking(move || finish(&inner, &live, &folders, end)).await;

        let ended = row(&service, job.id).await.unwrap();
        assert_eq!(ended.status, status);
        assert_eq!(ended.counters.accepted_articles, 5);
        let (bytes, articles) = totals.unwrap_or((job.total_bytes, job.total_articles));
        assert_eq!((ended.total_bytes, ended.total_articles), (bytes, articles));
        assert!(service.inner.control().running.is_none());
    }
    service.shutdown().await;
}

// What a job says of a saved state it cannot resume from.
#[test]
fn an_unreadable_saved_state_reads_as_its_cause_says() {
    use weaver_posting::ResumeError;
    for (why, text) in [
        (StateUnreadable::Missing, "the job has no saved state"),
        (StateUnreadable::PlanFormat(9), "the saved plan is format 9"),
        (
            StateUnreadable::Plan(ResumeError::Magic(weaver_posting::SavedKind::Plan)),
            "the saved plan: the value is not a posting job's plan",
        ),
        (
            StateUnreadable::CheckpointFormat(7),
            "the saved checkpoint is format 7",
        ),
        (
            StateUnreadable::Checkpoint(ResumeError::Magic(weaver_posting::SavedKind::Checkpoint)),
            "the saved checkpoint: the value is not a posting job's checkpoint",
        ),
        (
            StateUnreadable::Password(PasswordUnreadable::Place(Some(9))),
            "the saved archive password: the place it is given in is not known: 9",
        ),
        (
            StateUnreadable::Password(PasswordUnreadable::NoKey),
            "the saved archive password: there is no encryption key to open it with",
        ),
    ] {
        assert_eq!(why.to_string(), text);
    }
}

// A saved plan or checkpoint that does not decode fails its job with
// POSTING_STATE_UNREADABLE when the job is picked, and the next job is
// picked after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_saved_state_that_does_not_decode_fails_its_job_as_unreadable() {
    use weaver_posting::{CHECKPOINT_FORMAT_VERSION, PLAN_FORMAT_VERSION};

    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    let instance = Instance::new(memory_db(), None);
    let client = Arc::new(Mutex::new(None::<Arc<NntpClient>>));
    let mut env = instance.env();
    let source = Arc::clone(&client);
    env.nntp = Arc::new(move || source.lock().unwrap().clone());
    let db = instance.db.clone();
    let bad_plan = blocking(move || {
        let store = PostingStore::new(db);
        store.save_defaults(&defaults()).unwrap();
        store
            .create(NewUploadJob {
                kind: UploadKind::Usenet,
                name: "job".to_owned(),
                created_at: 0,
                profile_name: None,
                base_dir: "/in".to_owned(),
                total_bytes: 1,
                total_articles: 1,
                staging_bytes: 0,
                plan_format: PLAN_FORMAT_VERSION,
                plan: vec![0xff; 16],
                tags: Vec::new(),
                servers: Vec::new(),
                password: None,
            })
            .unwrap()
    })
    .await;
    let service = PostingService::start(instance.db.clone(), env, true).await;
    wait_status(&service, bad_plan, UploadStatus::Held).await;
    // A job with a plan that decodes, held with no server, given a
    // checkpoint that does not.
    let bad_checkpoint = service
        .create(request(root.path(), &files))
        .await
        .unwrap()
        .id;
    wait_status(&service, bad_checkpoint, UploadStatus::Held).await;
    let store = service.store().clone();
    blocking(move || {
        store
            .save_progress(
                bad_checkpoint,
                CHECKPOINT_FORMAT_VERSION,
                vec![0xff; 16],
                UploadCounters::default(),
                None,
            )
            .unwrap();
    })
    .await;

    *client.lock().unwrap() = Some(server.client());
    for id in [bad_plan, bad_checkpoint] {
        service.resume(id).await.unwrap();
    }
    for id in [bad_plan, bad_checkpoint] {
        let row = wait_for(&service, id, |row| row.status.settled()).await;
        assert_eq!(row.status, UploadStatus::Failed);
        assert_eq!(
            row.error_code.as_ref().map(|code| code.as_str()),
            Some(PostingCode::StateUnreadable.as_str())
        );
    }
    assert!(server.posted().is_empty());
    service.shutdown().await;
}

// A stored archive password that cannot be opened fails its job with
// POSTING_STATE_UNREADABLE when the job is picked, and the next queued job
// is picked after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_password_that_cannot_be_opened_fails_its_job_and_the_next_one_posts() {
    let why = spoilt_password_fails_its_job(
        "UPDATE upload_job_passwords SET password = {} WHERE job_id = {}",
        SqlArg::Text("enc:v1:corrupted".to_owned()),
    )
    .await;
    assert!(matches!(why, PasswordUnreadable::Sealed(_)));
}

// So does one given in a place this version does not know.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_password_in_an_unknown_place_fails_its_job_and_the_next_one_posts() {
    let why = spoilt_password_fails_its_job(
        "UPDATE upload_jobs SET password_in_nzb = {} WHERE id = {}",
        SqlArg::I64(9),
    )
    .await;
    assert_eq!(why, PasswordUnreadable::Place(Some(9)));
}

// Two queued jobs with a password, the first's spoilt by `spoil`, whose
// binds are `value` and the job: the first fails, the second posts. Why the
// first's does not read.
async fn spoilt_password_fails_its_job(spoil: &'static str, value: SqlArg) -> PasswordUnreadable {
    use weaver_server_db::persistence::WriteLabel;
    use weaver_server_db::persistence::sql_runtime::SqlRuntime;
    use weaver_server_posting_store::PasswordPlace;

    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    let instance = Instance::new(memory_db(), None);
    let client = Arc::new(Mutex::new(None::<Arc<NntpClient>>));
    let mut env = instance.env();
    let source = Arc::clone(&client);
    env.nntp = Arc::new(move || source.lock().unwrap().clone());
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = PostingService::start(instance.db.clone(), env, true).await;
    let mut jobs = Vec::new();
    for _ in 0..2 {
        let request = with_password(
            root.path(),
            &files,
            PackagingSetting::SevenZ,
            "secret",
            PasswordPlace::Apart,
        );
        let id = service.create(request).await.unwrap().id;
        wait_status(&service, id, UploadStatus::Held).await;
        jobs.push(id);
    }
    let [unreadable, next] = jobs[..] else {
        unreachable!("two jobs were made");
    };

    // Both are queued when the runner is next woken.
    *client.lock().unwrap() = Some(server.client());
    let store = service.store().clone();
    let db = instance.db.clone();
    let read = blocking(move || {
        let datastore = db.datastore();
        db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
                let args = [
                    value.clone(),
                    SqlArg::I64(i64::try_from(unreadable).unwrap()),
                ];
                Box::pin(async move { tx.execute(spoil, &args).await })
            })
            .await
        })
        .unwrap();
        store
            .set_status(
                unreadable,
                &[UploadStatus::Held],
                UploadStatus::Queued,
                None,
            )
            .unwrap();
        store.archive_password(unreadable).unwrap().unwrap()
    })
    .await;
    service.resume(next).await.unwrap();

    let failed = wait_for(&service, unreadable, |row| row.status.settled()).await;
    assert_eq!(failed.status, UploadStatus::Failed);
    assert_eq!(failed.error_code, Some(PostingCode::StateUnreadable.into()));
    wait_status(&service, next, UploadStatus::Posted).await;
    service.shutdown().await;
    read.unwrap_err()
}

// A job cancelled after it was picked keeps its cancel when its saved
// state then fails to decode; one still queued fails as unreadable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_after_the_pick_is_not_overwritten_as_unreadable() {
    use weaver_posting::PLAN_FORMAT_VERSION;

    let instance = Instance::new(memory_db(), None);
    let db = instance.db.clone();
    let [cancelled, queued] = blocking(move || {
        let store = PostingStore::new(db);
        store.save_defaults(&defaults()).unwrap();
        [0, 1].map(|_| {
            store
                .create(NewUploadJob {
                    kind: UploadKind::Usenet,
                    name: "job".to_owned(),
                    created_at: 0,
                    profile_name: None,
                    base_dir: "/in".to_owned(),
                    total_bytes: 1,
                    total_articles: 1,
                    staging_bytes: 0,
                    plan_format: PLAN_FORMAT_VERSION,
                    plan: vec![0xff; 16],
                    tags: Vec::new(),
                    servers: Vec::new(),
                    password: None,
                })
                .unwrap()
        })
    })
    .await;
    // No runner: the settles below are the only ones.
    let service = PostingService::start(instance.db.clone(), instance.env(), false).await;
    service.cancel(cancelled).await.unwrap();
    let inner = Arc::clone(&service.inner);
    blocking(move || {
        for id in [cancelled, queued] {
            crate::runner::settle_unreadable(&inner, id, &StateUnreadable::Missing).unwrap();
        }
    })
    .await;
    let row = wait_for(&service, cancelled, |row| row.status.settled()).await;
    assert_eq!(row.status, UploadStatus::Cancelled);
    assert_eq!(row.error_code, None);
    let row = wait_for(&service, queued, |row| row.status.settled()).await;
    assert_eq!(row.status, UploadStatus::Failed);
    assert_eq!(
        row.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::StateUnreadable.as_str())
    );
    service.shutdown().await;
}

// A job that started before, whose checkpoint no longer decodes, fails as
// unreadable with the staging its plan names deleted. A file the plan does
// not name stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_checkpoint_fails_its_job_with_its_staging_deleted() {
    use weaver_posting::CHECKPOINT_FORMAT_VERSION;

    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    let id = service
        .create(request(root.path(), &files))
        .await
        .unwrap()
        .id;
    wait_status(&service, id, UploadStatus::Held).await;
    service.shutdown().await;

    let staging = root.path().join("staging");
    std::fs::create_dir_all(&staging).unwrap();
    let store = service.store().clone();
    let folder = staging.clone();
    let names = blocking(move || {
        let names = crate::service::staged_names(store.load_state(id).unwrap().unwrap());
        assert!(
            store
                .set_status(id, &[UploadStatus::Held], UploadStatus::Queued, None)
                .unwrap()
        );
        let recorded = store.start(id, 0, folder.to_str().unwrap()).unwrap();
        assert_eq!(recorded.as_deref(), folder.to_str());
        assert!(
            store
                .set_status(id, &[UploadStatus::Preparing], UploadStatus::Queued, None)
                .unwrap()
        );
        store
            .save_progress(
                id,
                CHECKPOINT_FORMAT_VERSION,
                vec![0xff; 16],
                UploadCounters::default(),
                None,
            )
            .unwrap();
        names
    })
    .await;
    assert!(!names.is_empty(), "the plan names no staged file");
    for name in &names {
        std::fs::write(staging.join(name), b"staged").unwrap();
    }
    std::fs::write(staging.join("kept.txt"), b"not the job's").unwrap();

    let mut env = instance.env();
    let client = server.client();
    env.nntp = Arc::new(move || Some(client.clone()));
    let service = PostingService::start(instance.db.clone(), env, true).await;
    let row = wait_for(&service, id, |row| row.status.settled()).await;
    assert_eq!(row.status, UploadStatus::Failed);
    assert_eq!(
        row.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::StateUnreadable.as_str())
    );
    for name in &names {
        assert!(!staging.join(name).exists(), "{name} was left in staging");
    }
    assert!(staging.join("kept.txt").exists());
    assert!(server.posted().is_empty());
    service.shutdown().await;
}

// The posting runner reads usenet jobs only: a torrent job is never picked,
// held for want of a server, or queued again by its recovery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_posting_runner_leaves_torrent_jobs_alone() {
    use weaver_server_posting_store::{TorrentJobFormat, TorrentOptions};

    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let db = instance.db.clone();
    let (queued, interrupted) = blocking(move || {
        let store = PostingStore::new(db);
        let torrent = || {
            store
                .create_torrent(
                    NewUploadJob {
                        kind: UploadKind::Torrent,
                        name: "torrent".to_owned(),
                        created_at: 0,
                        profile_name: None,
                        base_dir: "/in".to_owned(),
                        total_bytes: 1,
                        total_articles: 0,
                        staging_bytes: 0,
                        plan_format: 1,
                        plan: vec![1],
                        tags: Vec::new(),
                        servers: Vec::new(),
                        password: None,
                    },
                    TorrentOptions {
                        source_path: "/in/payload".to_owned(),
                        format: TorrentJobFormat::Hybrid,
                        piece_length: 16384,
                        requested_piece_length: 0,
                        total_pieces: 1,
                        private: false,
                        ignore_dotfiles: true,
                        start_seeding: true,
                    },
                    Default::default(),
                )
                .unwrap()
        };
        let queued = torrent();
        let interrupted = torrent();
        store
            .set_status(
                interrupted,
                &[UploadStatus::Queued],
                UploadStatus::Preparing,
                None,
            )
            .unwrap();
        (queued, interrupted)
    })
    .await;

    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    let held = wait_status(&service, job.id, UploadStatus::Held).await;
    assert_eq!(
        held.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::NoServer.as_str())
    );

    let queued = row(&service, queued).await.unwrap();
    assert_eq!(
        (queued.status, queued.error_code),
        (UploadStatus::Queued, None)
    );
    let interrupted = row(&service, interrupted).await.unwrap();
    assert_eq!(interrupted.status, UploadStatus::Preparing);
    service.shutdown().await;
}

// A job's folder, or one below it, that a link has replaced since the job was
// saved is not listed or read.
#[cfg(unix)]
#[test]
fn a_job_folder_a_link_has_replaced_is_not_read() {
    use weaver_posting::SourceFiles as _;

    let root = temp();
    let (job, away) = (root.path().join("job"), root.path().join("away"));
    for (folder, bytes) in [(&job, "ours"), (&away, "them")] {
        std::fs::create_dir_all(folder.join("sub")).unwrap();
        std::fs::write(folder.join("sub/a.bin"), bytes).unwrap();
    }
    let folder = crate::sources::JobFolder::new(&job);
    let name = Path::new("sub/a.bin");
    let mut read = [0; 4];
    folder
        .open(name)
        .unwrap()
        .read_exact_at(0, &mut read)
        .unwrap();
    assert_eq!(&read, b"ours");

    let refused = |folder: &crate::sources::JobFolder| {
        assert!(folder.open(name).is_err());
        assert!(folder.opened(name).is_err());
        assert!(folder.look(name).is_err());
        assert!(folder.list(Path::new("sub")).is_err());
    };
    std::fs::rename(job.join("sub"), job.join("old")).unwrap();
    std::os::unix::fs::symlink(away.join("sub"), job.join("sub")).unwrap();
    refused(&folder);
    std::fs::rename(&job, root.path().join("moved")).unwrap();
    std::os::unix::fs::symlink(&away, &job).unwrap();
    refused(&folder);
}

// A job's PAR3 set is made of the files below the folder it was planned in:
// one a link has led elsewhere since, with the same names, lengths and change
// times, is not read.
#[cfg(unix)]
#[test]
fn a_par3_set_is_not_made_from_a_folder_a_link_has_replaced() {
    use weaver_posting::recovery::{Par3Request, create_par3};
    use weaver_posting::{
        IdentityPlan, JobSeed, JobSettings, Obfuscation, PostCancel, Recovery, SourceFiles,
        plan_job,
    };

    let root = temp();
    let (job, away) = (root.path().join("job"), root.path().join("away"));
    let changed = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    for (folder, byte) in [(&job, 1u8), (&away, 2)] {
        std::fs::create_dir_all(folder.join("sub")).unwrap();
        let file = folder.join("sub/a.bin");
        std::fs::write(&file, vec![byte; 300_000]).unwrap();
        let file = std::fs::File::options().write(true).open(&file).unwrap();
        file.set_modified(changed).unwrap();
    }
    let identity = IdentityPlan {
        seed: JobSeed([9; 32]),
        obfuscation: Obfuscation::None,
        from: "poster <poster@example.invalid>".into(),
        domain: Some("example.invalid".into()),
    };
    let mut settings = JobSettings::new(identity, vec!["alt.binaries.test".into()], 0, 1);
    settings.recovery = Recovery::Par3;
    let source: Arc<dyn SourceFiles> = Arc::new(crate::sources::JobFolder::new(&job));
    let plan = plan_job("set", source.as_ref(), &["sub".into()], settings).unwrap();
    let staged = root.path().join("staging");
    std::fs::create_dir(&staged).unwrap();
    let staging = crate::sources::StagingFolder::new(&staged);
    let create = || {
        create_par3(
            &plan.files,
            &plan.empty_files,
            &plan.empty_paths,
            &plan.empty_dirs,
            &Par3Request {
                source: &source,
                staging: &staging,
                stem: "set",
                shape: plan.par3.as_ref().unwrap(),
                memory_limit: 64 << 20,
                progress: None,
            },
            &PostCancel::new(),
            &mut |_| {},
        )
    };
    create().unwrap();
    // Made again over the first, as a resumed job makes it.
    create().unwrap();
    std::fs::rename(job.join("sub"), job.join("old")).unwrap();
    std::os::unix::fs::symlink(away.join("sub"), job.join("sub")).unwrap();
    assert!(create().is_err());
}

// A job saved with a plan of format 3, before plans saved read paths, is
// still run: each file is read from its name, to the NZB the same job gives
// when it is saved now with its PAR2 files cut at the fixed article size, as
// every job then was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_saved_with_a_format_3_plan_posts() {
    use weaver_posting::{CutStyle, JobSeed, PLAN_FORMAT_VERSION, encode_plan, plan_job};

    let root = temp();
    let files = inputs(root.path());

    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let preview = service.plan(request(root.path(), &files)).await.unwrap();
    // The job is saved while no service runs; the next one picks it at
    // start.
    service.shutdown().await;
    drop(service);
    // Format 3 saved each file under its name below the job's folder, so
    // the plan is of the inputs' own folder. Format 3 is format 5 less its
    // renames list (empty here, 8 bytes after the version), its root (empty
    // here, 4 bytes after the folder), its empty-file read paths (an empty
    // list, 4 bytes at the end), and the posted name and read path options,
    // two zero bytes after each file's name for files posted under their
    // name and read from it.
    let show = root.path().join("show");
    let names: Vec<PathBuf> = files
        .iter()
        .map(|file| PathBuf::from(file.file_name().unwrap()))
        .collect();
    let mut plan = plan_job(
        "show",
        &crate::sources::JobFolder::new(&show),
        &names,
        preview
            .settings
            .job_settings(JobSeed([7; 32]), DATE.as_secs()),
    )
    .unwrap();
    // Formats before 8 save no PAR2 cut: its byte is found as the one that
    // changes with it.
    let without_cut = |plan: &weaver_posting::JobPlan| {
        let mut other = plan.clone();
        other.settings.par2_cut = CutStyle::Par2PacketAligned;
        let mut bytes = encode_plan(plan).unwrap();
        let changed = encode_plan(&other).unwrap();
        let at = bytes.iter().zip(&changed).position(|(a, b)| a != b);
        bytes.remove(at.unwrap());
        bytes
    };
    plan.settings.par2_cut = CutStyle::Fixed;
    let current = encode_plan(&plan).unwrap();
    // Formats before 6 save no recovery percentage: its four bytes are
    // found as the first that change with it.
    let mut saved = without_cut(&plan);
    let mut other = plan.clone();
    other.settings.recovery_percent = plan.settings.recovery_percent % 100 + 1;
    let changed = without_cut(&other);
    let percent_at = saved
        .iter()
        .zip(&changed)
        .position(|(a, b)| a != b)
        .unwrap();
    saved.drain(percent_at..percent_at + 4);
    assert_eq!(saved[6..14], [0; 8]);
    assert_eq!(saved[saved.len() - 4..], [0; 4]);
    let base = plan.base.to_str().unwrap();
    let head = 4 + plan.name.len() + 4 + base.len();
    let mut bytes = saved[..6].to_vec();
    bytes[4..6].copy_from_slice(&3u16.to_le_bytes());
    let mut at = 14;
    bytes.extend_from_slice(&saved[at..at + head]);
    at += head;
    assert_eq!(saved[at..at + 4], [0; 4]);
    at += 4;
    bytes.extend_from_slice(&saved[at..at + 4]);
    at += 4;
    for file in &plan.files {
        bytes.extend_from_slice(&saved[at..at + 4 + file.name.len()]);
        at += 4 + file.name.len();
        assert_eq!(saved[at..at + 2], [0, 0]);
        at += 2;
        bytes.extend_from_slice(&saved[at..at + 20]);
        at += 20;
    }
    bytes.extend_from_slice(&saved[at..saved.len() - 4]);
    let mut posted = Vec::new();
    let size = preview.size;
    for (plan_format, plan) in [(PLAN_FORMAT_VERSION, current), (3, bytes)] {
        let server = Server::start();
        let instance = Instance::new(memory_db(), Some(server.client()));
        // The first start saves the defaults; the job waits for the next.
        instance.start(true).await.shutdown().await;
        let db = instance.db.clone();
        let root_dir = base.to_owned();
        let id = blocking(move || {
            PostingStore::new(db)
                .create(NewUploadJob {
                    kind: UploadKind::Usenet,
                    name: "show".to_owned(),
                    created_at: 0,
                    profile_name: None,
                    base_dir: root_dir,
                    total_bytes: size.bytes(),
                    total_articles: size.articles(),
                    staging_bytes: size.staging_bytes(),
                    plan_format,
                    plan,
                    tags: Vec::new(),
                    servers: Vec::new(),
                    password: None,
                })
                .unwrap()
        })
        .await;
        let service = instance.start(true).await;
        let row = wait_status(&service, id, UploadStatus::Posted).await;
        posted.push(read_nzb(&row));
        no_repeats(&server.posted());
        service.shutdown().await;
    }
    assert_eq!(posted[1], posted[0]);
}

// The news client in force, which a test swaps as a server edit rebuilds
// it, and the count of rebuilds the runner watches. Each look at the client
// is counted, so a test knows when a running job has asked of the new one.
struct Clients {
    current: Mutex<(Option<Arc<NntpClient>>, usize)>,
    asked: Condvar,
    changes: tokio::sync::watch::Sender<u64>,
}

impl Clients {
    fn new(client: Arc<NntpClient>) -> Arc<Self> {
        Arc::new(Self {
            current: Mutex::new((Some(client), 0)),
            asked: Condvar::new(),
            changes: tokio::sync::watch::channel(0).0,
        })
    }

    fn get(&self) -> Option<Arc<NntpClient>> {
        let mut current = self.current.lock().unwrap();
        current.1 += 1;
        self.asked.notify_all();
        current.0.clone()
    }

    // Put `client` in force without telling the runner.
    fn put(&self, client: Arc<NntpClient>) {
        *self.current.lock().unwrap() = (Some(client), 0);
    }

    // The client was rebuilt.
    fn rebuilt(&self) {
        self.changes.send_modify(|count| *count += 1);
    }

    // Put `client` in force, tell the runner, and wait until the client in
    // force has been looked at since.
    async fn swap(self: &Arc<Self>, client: Arc<NntpClient>) {
        self.put(client);
        self.rebuilt();
        let clients = Arc::clone(self);
        blocking(move || {
            let mut current = clients.current.lock().unwrap();
            while current.1 == 0 {
                current = clients.asked.wait(current).unwrap();
            }
        })
        .await;
    }
}

// One plain server on `server`'s first port, a lane at a time, downloading
// through `download` and posting through `post` when one is given.
fn one_server(
    server: &Server,
    download: &Arc<RouteDialer>,
    post: Option<&Arc<RouteDialer>>,
    posting_allowed: bool,
) -> Arc<NntpClient> {
    Arc::new(pool_client_of(vec![FixtureServer {
        port: server.port,
        stable_id: 1,
        max_connections: 1,
        download: same_route(download),
        post: post.map(same_route),
        posting_allowed,
    }]))
}

// The posts after the first `before`, by listener.
fn on_after(server: &Server, before: usize) -> Vec<usize> {
    server.posted_on()[before..].to_vec()
}

// Wait until job `id` is held for want of a server that may post, and the
// runner waits for a rebuilt client to queue it again.
async fn wait_held_for_servers(service: &PostingService, id: u64) -> UploadJobRow {
    let mut changes = service.subscribe();
    loop {
        changes.borrow_and_update();
        if let Some(row) = row(service, id).await
            && (row.status.settled()
                || (row.status == UploadStatus::Held
                    && service
                        .inner
                        .held_for_servers
                        .load(std::sync::atomic::Ordering::Acquire)))
        {
            return row;
        }
        changes.changed().await.unwrap();
    }
}

// A posting route added while a job posts: the articles before the change
// go out on the download route, every one after on the new posting route,
// each once, and the NZB is the one a run without the change gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_posting_route_added_mid_job_takes_the_later_articles() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    let route_port = server.listen(1);
    let (download, download_dials) = port_route(server.port);
    let (post, post_dials) = port_route(route_port);
    server.hold_at(3);
    let clients = Clients::new(one_server(&server, &download, None, true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    clients
        .swap(one_server(&server, &download, Some(&post), true))
        .await;
    server.open();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;

    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    assert_eq!(server.posted().len(), segments(&reference));
    assert_eq!(server.posted_on()[..3], [0, 0, 0]);
    let after = on_after(&server, 3);
    assert!(!after.is_empty());
    assert!(after.iter().all(|&on| on == 1), "{after:?}");
    assert_eq!(download_dials.dials(), 1);
    assert_eq!(post_dials.dials(), 1);
    service.shutdown().await;
}

// A posting route cleared while a job posts: no stall, and the later
// articles go out on the download route, each once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_posting_route_cleared_mid_job_posts_on_the_download_route() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    let route_port = server.listen(1);
    let (download, download_dials) = port_route(server.port);
    let (post, post_dials) = port_route(route_port);
    server.hold_at(3);
    let clients = Clients::new(one_server(&server, &download, Some(&post), true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    clients
        .swap(one_server(&server, &download, None, true))
        .await;
    server.open();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;

    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    assert_eq!(server.posted_on()[..3], [1, 1, 1]);
    let after = on_after(&server, 3);
    assert!(!after.is_empty());
    assert!(after.iter().all(|&on| on == 0), "{after:?}");
    assert_eq!(post_dials.dials(), 1);
    assert_eq!(download_dials.dials(), 1);
    service.shutdown().await;
}

// Posting turned off on the server a job posts to, with a second server
// that may post: the first gets no article after the switch, and the job
// finishes on the second.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn posting_turned_off_on_one_server_moves_the_job_to_the_other() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    let second_port = server.listen(1);
    let (first_route, first_dials) = port_route(server.port);
    let (second_route, second_dials) = port_route(second_port);
    let two = |first_allowed: bool| {
        Arc::new(pool_client_of(vec![
            FixtureServer {
                port: server.port,
                stable_id: 1,
                max_connections: 1,
                download: same_route(&first_route),
                post: None,
                posting_allowed: first_allowed,
            },
            FixtureServer {
                port: second_port,
                stable_id: 2,
                max_connections: 1,
                download: same_route(&second_route),
                post: None,
                posting_allowed: true,
            },
        ]))
    };
    server.hold_at(3);
    let clients = Clients::new(two(true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    // One lane, so the job posts to the first server until the switch.
    let one_lane = CreateRequest {
        overrides: PostingSettings {
            lane_count: Some(1),
            ..PostingSettings::default()
        },
        ..request(root.path(), &files)
    };
    let job = service.create(one_lane).await.unwrap();
    wait_holding(&server).await;

    clients.swap(two(false)).await;
    server.open();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;

    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    assert_eq!(server.posted_on()[..3], [0, 0, 0]);
    let after = on_after(&server, 3);
    assert!(!after.is_empty());
    assert!(after.iter().all(|&on| on == 1), "{after:?}");
    assert_eq!(first_dials.dials(), 1);
    assert_eq!(second_dials.dials(), 1);
    service.shutdown().await;
}

// Posting turned off on the only server a job posts to: the job is held as
// any job is while no server may post, and goes on once posting is allowed
// again, to the NZB a run without the change gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn posting_turned_off_on_the_only_server_holds_until_allowed() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    let (download, _) = port_route(server.port);
    server.hold_at(3);
    let clients = Clients::new(one_server(&server, &download, None, true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    clients
        .swap(one_server(&server, &download, None, false))
        .await;
    server.open();
    let held = wait_held_for_servers(&service, job.id).await;
    assert_eq!(held.status, UploadStatus::Held);
    assert_eq!(
        held.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::NoServer.as_str())
    );
    assert!(held.settled_at.is_none());
    let sent = server.posted().len();
    assert!(sent >= 3 && sent < segments(&reference));

    clients.put(one_server(&server, &download, None, true));
    clients.rebuilt();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    assert_eq!(server.posted().len(), segments(&reference));
    service.shutdown().await;
}

// A server that answers POST with `reply` before any article, while a job
// posts to it alone: with no lane of the job left on it, the one redial is
// refused too, and the server is set aside for the quiet time, and the job
// waits in place, posting nothing more and failing nothing. A rebuilt
// client with a server that takes posts ends the wait: the job finishes to
// the NZB a run without the refusal gives, with no article sent twice, and
// the two refused POSTs its failed tries.
async fn a_refusal_waits_until_a_rebuilt_client(reply: &'static str) {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    let (download, _) = port_route(server.port);
    server.hold_at(FIRST_RECOVERY_POST);
    let clients = Clients::new(one_server(&server, &download, None, true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    server.refuse_post(Some(reply));
    server.open();
    let refused = Arc::clone(&server);
    blocking(move || refused.wait_post_commands(FIRST_RECOVERY_POST + 2)).await;
    let waiting = row(&service, job.id).await.unwrap();
    assert!(!waiting.status.settled());
    assert_ne!(waiting.status, UploadStatus::Held);
    assert!(service.live(job.id).is_some());

    // The same server under another id: a server the job has not been
    // refused by.
    server.refuse_post(None);
    clients.put(Arc::new(pool_client_of(vec![FixtureServer {
        port: server.port,
        stable_id: 2,
        max_connections: 1,
        download: same_route(&download),
        post: None,
        posting_allowed: true,
    }])));
    clients.rebuilt();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    assert_eq!(server.posted().len(), segments(&reference));
    assert_eq!(server.post_commands(), segments(&reference) + 2);
    assert_eq!(row.counters.failed_tries, 2);
    assert!(row.error_code.is_none());
    assert!(row.failure.is_none());
    service.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_refusing_posting_is_set_aside_until_a_rebuilt_client() {
    a_refusal_waits_until_a_rebuilt_client("440 posting not permitted").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_refusing_the_account_is_set_aside_until_a_rebuilt_client() {
    a_refusal_waits_until_a_rebuilt_client("481 authentication failed").await;
}

// Time the test moves: what the service's runs wait on instead of real
// time.
#[derive(Default)]
struct ManualTime {
    state: Mutex<ManualState>,
    moved: Condvar,
}

#[derive(Default)]
struct ManualState {
    now: Duration,
    // The threads parked on it: each ticket and its deadline, if any.
    parked: Vec<(u64, Option<Duration>)>,
    next_ticket: u64,
    wakes: Vec<Arc<dyn Fn() + Send + Sync>>,
}

impl ManualTime {
    fn lock(&self) -> std::sync::MutexGuard<'_, ManualState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    // The earliest deadline at or after `at` that a parked thread waits on,
    // once there is one.
    fn deadline_from(&self, at: Duration) -> Duration {
        let mut state = self.lock();
        loop {
            let first = state
                .parked
                .iter()
                .filter_map(|&(_, deadline)| deadline)
                .filter(|&deadline| deadline >= at)
                .min();
            if let Some(first) = first {
                return first;
            }
            state = self
                .moved
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    fn advance_to(&self, to: Duration) {
        let wakes = {
            let mut state = self.lock();
            state.now = to;
            state.wakes.clone()
        };
        for wake in wakes {
            wake();
        }
    }
}

impl TimeSource for ManualTime {
    fn now(&self) -> Duration {
        self.lock().now
    }

    fn unix_time(&self) -> Duration {
        DATE + self.now()
    }

    fn park(&self, _: &weaver_posting::Woken, deadline: Option<Duration>) -> Parking {
        let mut state = self.lock();
        if deadline.is_some_and(|deadline| state.now >= deadline) {
            return Parking::Due;
        }
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        state.parked.push((ticket, deadline));
        drop(state);
        self.moved.notify_all();
        Parking::Wait {
            timeout: None,
            ticket,
        }
    }

    fn unpark(&self, ticket: u64) {
        self.lock().parked.retain(|&(parked, _)| parked != ticket);
        self.moved.notify_all();
    }

    fn on_move(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        self.lock().wakes.push(wake);
    }
}

// The job's one server refuses POST, and the redial made with no lane of the
// job left on it, that refusal answered with the clock at `refused_at`: the
// server is set aside for the quiet time from then, the job waiting in
// place, not held. Once the quiet time has passed it is
// tried once more, and its second refusal holds the job as not permitted,
// with that refusal as its last try.
async fn a_second_refusal_holds_the_job(refused_at: Duration) {
    let root = temp();
    let files = inputs(root.path());
    let server = Arc::new(Server::start());
    server.refuse_post(Some("440 posting not permitted"));
    server.hold_refusal_at(2);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let time = Arc::new(ManualTime::default());
    let mut env = instance.env();
    env.clock = Arc::new(PostingClock::from_source(
        Arc::clone(&time) as Arc<dyn TimeSource>,
        Some(DATE),
    ));
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = PostingService::start(instance.db.clone(), env, true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();

    wait_holding(&server).await;
    time.advance_to(refused_at);
    server.open();

    // The clock stays there until the run waits out the quiet time: moved
    // before the run has read the refusal, it would start the quiet time
    // later.
    let quiet = weaver_nntp::plan_timing::timing().login_refusal_cooldown;
    let waiting = Arc::clone(&time);
    let quiet_ends = blocking(move || waiting.deadline_from(quiet)).await;
    assert_eq!(quiet_ends, refused_at + quiet);
    let waiting = row(&service, job.id).await.unwrap();
    assert!(!waiting.status.settled());
    assert_ne!(waiting.status, UploadStatus::Held);
    let live = service.live(job.id).expect("the run is under way");
    assert_eq!(
        live.hold.map(|hold| hold.code),
        Some(PostHoldCode::PostingNotPermitted)
    );
    assert_eq!(server.post_commands(), 2);
    time.advance_to(quiet_ends);

    let held = wait_status(&service, job.id, UploadStatus::Held).await;
    assert_eq!(server.post_commands(), 3);
    assert!(server.posted().is_empty());
    assert_eq!(
        held.error_code,
        Some(UploadErrorCode::Posting(PostingCode::NotPermitted))
    );
    let failure = held.failure.expect("a held job keeps its last refusal");
    assert_eq!(
        failure.reason,
        JobFailureReason::Post(PostFailureReason::NotPermitted)
    );
    let last = failure.last_try.expect("the refusal's try");
    assert_eq!(last.stage, PostStage::AtPost);
    assert_eq!(last.reply_code, Some(440));
    assert!(last.message_id.is_some(), "a refused POST is of an article");
    service.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_refusal_after_the_quiet_time_holds_the_job() {
    a_second_refusal_holds_the_job(Duration::ZERO).await;
}

// A refusal read late starts the quiet time when it is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_quiet_time_runs_from_when_the_refusal_is_read() {
    a_second_refusal_holds_the_job(Duration::from_secs(30)).await;
}

// Of two servers a job may post to, one refuses POST: it gets that POST and
// at most the one redial's, and the job finishes on the other server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusing_server_is_set_aside_and_the_job_posts_on_the_other() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let a = Server::start();
    let b = Server::start();
    a.refuse_post(Some("440 posting not permitted"));
    let clients = Clients::new(pair_client((&a, 1), (&b, 1), true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;

    assert_eq!(read_nzb(&row), reference);
    assert!(a.posted().is_empty());
    assert!(
        (1..=2).contains(&a.post_commands()),
        "{}",
        a.post_commands()
    );
    no_repeats(&b.posted());
    assert_eq!(b.posted().len(), segments(&reference));
    assert_eq!(row.counters.failed_tries, a.post_commands() as u64);
    service.shutdown().await;
}

// A part that failed keeps its reason and its last try with the job: the
// server host, Message-ID, stage, last reply and counts. Its posted count is
// the articles its NZB lists, though no check found one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_part_keeps_its_reason_and_last_try() {
    use crate::runner::{Failure, RunEnd, RunFolders, finish};
    use weaver_posting::PostFailureReason;
    use weaver_posting::{FailedTry, JobError, PartFailure, PostJobError, PostStage, TryFault};
    use weaver_server_posting_store::{JobFailure, JobFailureReason, LastTry};

    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_status(&service, job.id, UploadStatus::Held).await;

    let store = service.store().clone();
    let id = job.id;
    blocking(move || {
        assert!(
            store
                .set_status(id, &[UploadStatus::Held], UploadStatus::Posting, None)
                .unwrap()
        );
    })
    .await;
    let live = Arc::new(LiveJob::new(
        job.id,
        UploadCounters::default(),
        Duration::ZERO,
    ));
    service.inner.control().running = Some(Arc::clone(&live));
    let inner = Arc::clone(&service.inner);
    let folders = RunFolders {
        staging: crate::files::staging_dir(&instance.intermediate(), job.id),
        data: instance.data(),
    };
    let end = RunEnd {
        outcome: Err(Failure::Job(JobError::Post(PostJobError::PartFailed {
            name: "a.bin".to_owned(),
            part: 2,
            why: PartFailure::Rejected(TryFault::Reply {
                code: 441,
                text: "posting failed".to_owned(),
            }),
            at: Some(Box::new(FailedTry {
                server: Some("news.example.invalid".to_owned()),
                message_id: Some("part2@example.invalid".to_owned()),
                stage: PostStage::AwaitingReply,
                reply: Some((441, "posting failed".to_owned())),
                sends: Some(2),
                ids: Some(2),
            })),
        }))),
        failed_nzb: Some((
            crate::files::failed_nzb_path(&instance.data(), job.id)
                .display()
                .to_string(),
            100,
            [0; 32],
        )),
        failed_articles: 23,
    };
    blocking(move || finish(&inner, &live, &folders, end)).await;

    let failed = row(&service, job.id).await.unwrap();
    assert_eq!(failed.status, UploadStatus::Failed);
    assert_eq!(failed.counters.posted_articles, 23);
    assert_eq!(
        failed.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::PostFailed.as_str())
    );
    assert_eq!(
        failed.failure,
        Some(JobFailure {
            reason: JobFailureReason::Post(PostFailureReason::Rejected),
            last_try: Some(LastTry {
                server: Some("news.example.invalid".to_owned()),
                message_id: Some("part2@example.invalid".to_owned()),
                stage: PostStage::AwaitingReply,
                reply_code: Some(441),
                reply_text: Some("posting failed".to_owned()),
                sends: Some(2),
                message_ids: Some(2),
            }),
        })
    );
    service.shutdown().await;
}

// A job held because every server refused it keeps the refusal's reason and
// where the last came: the host, the stage and the server's own reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_held_for_refusing_servers_keeps_the_last_refusal() {
    use crate::runner::{Failure, RunEnd, RunFolders, finish};
    use weaver_nntp::NntpError;
    use weaver_posting::PostFailureReason;
    use weaver_posting::{FailedTry, JobError, PostJobError, PostStage, ServerRefusal, TryFault};
    use weaver_server_posting_store::{JobFailure, JobFailureReason, LastTry};

    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_status(&service, job.id, UploadStatus::Held).await;

    let store = service.store().clone();
    let id = job.id;
    blocking(move || {
        assert!(
            store
                .set_status(id, &[UploadStatus::Held], UploadStatus::Posting, None)
                .unwrap()
        );
    })
    .await;
    let live = Arc::new(LiveJob::new(
        job.id,
        UploadCounters::default(),
        Duration::ZERO,
    ));
    service.inner.control().running = Some(Arc::clone(&live));
    let inner = Arc::clone(&service.inner);
    let folders = RunFolders {
        staging: crate::files::staging_dir(&instance.intermediate(), job.id),
        data: instance.data(),
    };
    let end = RunEnd {
        outcome: Err(Failure::Job(JobError::Post(PostJobError::ServersRefused {
            refusal: ServerRefusal::Account,
            why: TryFault::Nntp(Arc::new(NntpError::AuthenticationFailed)),
            at: Some(Box::new(FailedTry {
                server: Some("news.example.invalid".to_owned()),
                message_id: None,
                stage: PostStage::Login,
                reply: Some((481, "Authentication failed".to_owned())),
                sends: None,
                ids: None,
            })),
        }))),
        failed_nzb: None,
        failed_articles: 0,
    };
    blocking(move || finish(&inner, &live, &folders, end)).await;

    let held = row(&service, job.id).await.unwrap();
    assert_eq!(held.status, UploadStatus::Held);
    assert_eq!(
        held.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::ServerRefused.as_str())
    );
    assert_eq!(
        held.failure,
        Some(JobFailure {
            reason: JobFailureReason::Post(PostFailureReason::ServerRefused),
            last_try: Some(LastTry {
                server: Some("news.example.invalid".to_owned()),
                message_id: None,
                stage: PostStage::Login,
                reply_code: Some(481),
                reply_text: Some("Authentication failed".to_owned()),
                sends: None,
                message_ids: None,
            }),
        })
    );
    service.shutdown().await;
}

// The job's server, on the same posting route, and another server that may
// not post, in one client.
fn with_an_unrelated_server(
    server: &Server,
    download: &Arc<RouteDialer>,
    post: &Arc<RouteDialer>,
    other: &Server,
    other_route: &Arc<RouteDialer>,
) -> Arc<NntpClient> {
    Arc::new(pool_client_of(vec![
        FixtureServer {
            port: server.port,
            stable_id: 1,
            max_connections: 1,
            download: same_route(download),
            post: Some(same_route(post)),
            posting_allowed: true,
        },
        FixtureServer {
            port: other.port,
            stable_id: 2,
            max_connections: 1,
            download: same_route(other_route),
            post: None,
            posting_allowed: false,
        },
    ]))
}

// A rebuilt client that leaves the job's servers as they were switches the
// job to it once: one more dial of the same posting route, each article
// once, and the NZB a run without the change gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unrelated_rebuild_switches_once() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    let route_port = server.listen(1);
    let other = Server::start();
    let (download, download_dials) = port_route(server.port);
    let (post, post_dials) = port_route(route_port);
    let (other_route, other_dials) = port_route(other.port);
    server.hold_at(3);
    let clients = Clients::new(one_server(&server, &download, Some(&post), true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    clients
        .swap(with_an_unrelated_server(
            &server,
            &download,
            &post,
            &other,
            &other_route,
        ))
        .await;
    server.open();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;

    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    assert_eq!(server.posted().len(), segments(&reference));
    assert!(server.posted_on().iter().all(|&on| on == 1));
    assert_eq!(post_dials.dials(), 2);
    assert_eq!(download_dials.dials(), 0);
    assert_eq!(other_dials.dials(), 0);
    service.shutdown().await;
}

// A change rung with no client rebuilt, as an edit of a route's legs in
// place is: no switch, and no new lane.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_with_no_rebuild_opens_no_lane() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    let route_port = server.listen(1);
    let (download, download_dials) = port_route(server.port);
    let (post, post_dials) = port_route(route_port);
    server.hold_at(3);
    let client = one_server(&server, &download, Some(&post), true);
    let clients = Clients::new(Arc::clone(&client));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    clients.swap(client).await;
    server.open();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;

    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    assert_eq!(server.posted().len(), segments(&reference));
    assert!(server.posted_on().iter().all(|&on| on == 1));
    assert_eq!(post_dials.dials(), 1);
    assert_eq!(download_dials.dials(), 0);
    service.shutdown().await;
}

// After a switch an unrelated rebuild caused, the client left behind holds
// no posting lane and none of its server's connections: its shutdown waits
// on nothing of the job's. The job's lane counts on the client in force.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_client_left_behind_holds_no_posting_lane() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    let route_port = server.listen(1);
    let other = Server::start();
    let (download, _) = port_route(server.port);
    let (post, post_dials) = port_route(route_port);
    let (other_route, _) = port_route(other.port);
    server.hold_at(3);
    let old = one_server(&server, &download, Some(&post), true);
    let clients = Clients::new(Arc::clone(&old));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;
    assert_eq!(old.pool().post_lanes_held(ServerId(0)), 1);

    let new = with_an_unrelated_server(&server, &download, &post, &other, &other_route);
    clients.swap(Arc::clone(&new)).await;
    // The fifth post is the second after the switch: by then the job posts
    // on a lane of the new client.
    server.hold_next_at(5);
    let held = Arc::clone(&server);
    blocking(move || held.wait_holds(2)).await;

    assert_eq!(post_dials.dials(), 2);
    assert_eq!(old.pool().post_lanes_held(ServerId(0)), 0);
    assert_eq!(old.pool().active_connections(0), 0);
    assert_eq!(new.pool().post_lanes_held(ServerId(0)), 1);
    assert_eq!(new.pool().active_connections(0), 1);

    server.open();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    assert_eq!(server.posted().len(), segments(&reference));
    service.shutdown().await;
}

// A lane whose dial is under way when a change comes sends nothing on the
// route the change left behind: once the dial returns, the lane goes back
// unused, and every article goes out once on the route in force.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dial_under_way_at_a_change_sends_nothing_on_the_old_route() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    let old_port = server.listen(1);
    let new_port = server.listen(2);
    let (download, download_dials) = port_route(server.port);
    let (old_route, old_dials) = port_route(old_port);
    let (new_route, new_dials) = port_route(new_port);
    old_dials.hold_dials();
    let clients = Clients::new(one_server(&server, &download, Some(&old_route), true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    let gate = Arc::clone(&old_dials);
    blocking(move || gate.wait_dials_held(1)).await;

    clients
        .swap(one_server(&server, &download, Some(&new_route), true))
        .await;
    old_dials.release_dials();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;

    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    assert_eq!(server.posted().len(), segments(&reference));
    let on = server.posted_on();
    assert!(on.iter().all(|&on| on == 2), "{on:?}");
    assert_eq!(old_dials.dials(), 1);
    assert_eq!(new_dials.dials(), 1);
    assert_eq!(download_dials.dials(), 0);
    service.shutdown().await;
}

// Two changes while the lanes drain switch once, to the later settings:
// the route the first change named is never dialled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_changes_during_one_drain_switch_once() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;

    let server = Arc::new(Server::start());
    let first_port = server.listen(1);
    let second_port = server.listen(2);
    let (download, download_dials) = port_route(server.port);
    let (first, first_dials) = port_route(first_port);
    let (second, second_dials) = port_route(second_port);
    server.hold_at(3);
    let clients = Clients::new(one_server(&server, &download, None, true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    // The first change starts the switch, which waits for the post in
    // flight; the second comes while it does.
    clients
        .swap(one_server(&server, &download, Some(&first), true))
        .await;
    clients.put(one_server(&server, &download, Some(&second), true));
    clients.rebuilt();
    server.open();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;

    assert_eq!(read_nzb(&row), reference);
    no_repeats(&server.posted());
    assert_eq!(server.posted_on()[..3], [0, 0, 0]);
    let after = on_after(&server, 3);
    assert!(!after.is_empty());
    assert!(after.iter().all(|&on| on == 2), "{after:?}");
    assert_eq!(download_dials.dials(), 1);
    assert_eq!(first_dials.dials(), 0);
    assert_eq!(second_dials.dials(), 1);
    service.shutdown().await;
}

// A cancel while the lanes drain for a switch ends the job as a cancel,
// and no lane opens on the new route.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_during_the_drain_cancels() {
    let root = temp();
    let files = inputs(root.path());
    let server = Arc::new(Server::start());
    let route_port = server.listen(1);
    let (download, _) = port_route(server.port);
    let (post, post_dials) = port_route(route_port);
    server.hold_at(3);
    let clients = Clients::new(one_server(&server, &download, None, true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service.create(request(root.path(), &files)).await.unwrap();
    wait_holding(&server).await;

    clients
        .swap(one_server(&server, &download, Some(&post), true))
        .await;
    service.cancel(job.id).await.unwrap();
    server.open();
    assert_cancelled(&service, &instance, job.id).await;
    assert_eq!(post_dials.dials(), 0);
    service.shutdown().await;
}

// The stable ids of the two servers the server-choice tests run over: A is
// first in the pool's order, B second.
const SERVER_A: u32 = 1;
const SERVER_B: u32 = 2;

// A client of `a` then `b`, each with its connections, B allowed to post
// or not.
fn pair_client(a: (&Server, usize), b: (&Server, usize), b_may_post: bool) -> Arc<NntpClient> {
    let server =
        |port: u16, stable_id: u32, max_connections: usize, posting_allowed: bool| FixtureServer {
            port,
            stable_id,
            max_connections,
            download: RouteDialer::direct_for_tests(),
            post: Some(RouteDialer::direct_for_tests()),
            posting_allowed,
        };
    Arc::new(pool_client_of(vec![
        server(a.0.port, SERVER_A, a.1, true),
        server(b.0.port, SERVER_B, b.1, b_may_post),
    ]))
}

fn choosing(root: &Path, files: &[PathBuf], servers: Option<Vec<u32>>) -> CreateRequest {
    CreateRequest {
        servers,
        ..request(root, files)
    }
}

fn one_lane(request: CreateRequest) -> CreateRequest {
    CreateRequest {
        overrides: PostingSettings {
            lane_count: Some(1),
            ..PostingSettings::default()
        },
        ..request
    }
}

// The servers a job posts to, and the connections that bound its default
// lane count: a job that chose none takes every server that may post in
// the pool's order and all their connections; one that chose some takes
// those the client has and may post to, in its order, and only their
// connections.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_jobs_servers_and_connections_follow_its_choice() {
    use crate::lanes::job_servers;
    use weaver_nntp::pool::ServerId;

    let a = Server::start();
    let b = Server::start();
    let client = pair_client((&a, 1), (&b, 3), true);
    assert_eq!(
        job_servers(&[], &client),
        (vec![ServerId(0), ServerId(1)], 4)
    );
    assert_eq!(job_servers(&[SERVER_A], &client), (vec![ServerId(0)], 1));
    assert_eq!(job_servers(&[SERVER_B], &client), (vec![ServerId(1)], 3));
    assert_eq!(
        job_servers(&[SERVER_B, SERVER_A], &client),
        (vec![ServerId(1), ServerId(0)], 4)
    );
    // A server the client does not have is never posted to.
    assert_eq!(job_servers(&[9, SERVER_A], &client), (vec![ServerId(0)], 1));

    let barred = pair_client((&a, 1), (&b, 3), false);
    assert_eq!(job_servers(&[], &barred), (vec![ServerId(0)], 1));
    assert_eq!(job_servers(&[SERVER_B], &barred), (Vec::new(), 0));
}

// A job that chose B of A and B, A first in the pool's order, posts every
// article to B and none to A.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_that_chose_one_server_posts_only_to_it() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;
    let a = Server::start();
    let b = Server::start();
    let instance = Instance::new(memory_db(), Some(pair_client((&a, 1), (&b, 1), true)));
    let service = instance.start(true).await;

    let job = service
        .create(choosing(root.path(), &files, Some(vec![SERVER_B])))
        .await
        .unwrap();
    assert_eq!(job.servers, vec![SERVER_B]);
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    assert!(a.posted().is_empty());
    assert!(b.posted().len() >= segments(&reference));
    no_repeats(&b.posted());
    service.shutdown().await;
}

// One lane takes the first server of the job's order: a job that chose B
// then A, A first in the pool's order, posts every article to B.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_lane_takes_the_first_server_of_the_jobs_order() {
    let root = temp();
    let files = inputs(root.path());
    let a = Server::start();
    let b = Server::start();
    let instance = Instance::new(memory_db(), Some(pair_client((&a, 1), (&b, 1), true)));
    let service = instance.start(true).await;

    let chose = service
        .create(one_lane(choosing(
            root.path(),
            &files,
            Some(vec![SERVER_B, SERVER_A]),
        )))
        .await
        .unwrap();
    wait_status(&service, chose.id, UploadStatus::Posted).await;
    assert!(a.posted().is_empty());
    assert!(!b.posted().is_empty());
    no_repeats(&b.posted());
    service.shutdown().await;
}

// The lanes of a job that chose B then A come from B first, and while B's
// one connection is held the next lane overflows to A. With no choice the
// first lane comes from A, first in the pool's order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chosen_order_prefers_its_first_server_and_overflows_to_the_next() {
    use crate::lanes::LiveLanes;
    use weaver_posting::{PostingLanes, StopSignal};

    let a = Server::start();
    let b = Server::start();
    let lanes_of = |chosen: Vec<u32>| {
        let client = pair_client((&a, 1), (&b, 1), true);
        let source = Arc::clone(&client);
        LiveLanes::new(
            Arc::new(move || Some(Arc::clone(&source))),
            client,
            Arc::new(LiveJob::new(1, UploadCounters::default(), Duration::ZERO)),
            chosen,
        )
    };
    let chose = lanes_of(vec![SERVER_B, SERVER_A]);
    let none = lanes_of(Vec::new());
    let taken = blocking(move || {
        let stop = StopSignal::new();
        let first = chose.acquire(&stop).unwrap();
        let second = chose.acquire(&stop).unwrap();
        let default = none.acquire(&stop).unwrap();
        [first, second, default].map(|lane| lane.stable_server_id().0)
    })
    .await;
    assert_eq!(taken, [SERVER_B, SERVER_A, SERVER_A]);
}

// A job that chose a server that may not post is made, holds with
// POSTING_NO_SERVER while posting nothing to the server it did not choose,
// and posts to its server once that server may post.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_whose_chosen_server_may_not_post_holds_until_it_may() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;
    let a = Server::start();
    let b = Server::start();
    let instance = Instance::new(memory_db(), None);
    let client = Arc::new(Mutex::new(Some(pair_client((&a, 1), (&b, 1), false))));
    let (changes, nntp_changes) = tokio::sync::watch::channel(0_u64);
    let mut env = instance.env();
    let source = Arc::clone(&client);
    env.nntp = Arc::new(move || source.lock().unwrap().clone());
    env.nntp_changes = Some(nntp_changes);
    env.server_ids = Arc::new(|| vec![SERVER_A, SERVER_B]);
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = PostingService::start(instance.db.clone(), env, true).await;

    let plan = service
        .plan(choosing(root.path(), &files, Some(vec![SERVER_B])))
        .await
        .unwrap();
    assert_eq!(plan.servers, vec![SERVER_B]);
    let job = service
        .create(choosing(root.path(), &files, Some(vec![SERVER_B])))
        .await
        .unwrap();
    let held = wait_status(&service, job.id, UploadStatus::Held).await;
    assert_eq!(
        held.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::NoServer.as_str())
    );
    assert_eq!(held.servers, vec![SERVER_B]);

    // B may post now: the rebuilt client puts the job back in the queue.
    *client.lock().unwrap() = Some(pair_client((&a, 1), (&b, 1), true));
    changes.send_modify(|count| *count += 1);
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    assert!(a.posted().is_empty());
    no_repeats(&b.posted());
    service.shutdown().await;
}

// A server that comes back while another job runs puts the job held for
// want of it back in the queue, and it posts once the running job ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_back_during_a_run_queues_the_job_held_for_it() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;
    let a = Arc::new(Server::start());
    let b = Server::start();
    let instance = Instance::new(memory_db(), None);
    let client = Arc::new(Mutex::new(Some(pair_client((&*a, 1), (&b, 1), false))));
    let (changes, nntp_changes) = tokio::sync::watch::channel(0_u64);
    let mut env = instance.env();
    let source = Arc::clone(&client);
    env.nntp = Arc::new(move || source.lock().unwrap().clone());
    env.nntp_changes = Some(nntp_changes);
    env.server_ids = Arc::new(|| vec![SERVER_A, SERVER_B]);
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = PostingService::start(instance.db.clone(), env, true).await;

    let held = service
        .create(choosing(root.path(), &files, Some(vec![SERVER_B])))
        .await
        .unwrap();
    wait_status(&service, held.id, UploadStatus::Held).await;
    a.hold_at(1);
    let running = service
        .create(choosing(root.path(), &files, Some(vec![SERVER_A])))
        .await
        .unwrap();
    wait_holding(&a).await;

    // B may post now, while the other job runs.
    *client.lock().unwrap() = Some(pair_client((&*a, 1), (&b, 1), true));
    changes.send_modify(|count| *count += 1);
    wait_status(&service, held.id, UploadStatus::Queued).await;
    a.open();
    wait_status(&service, running.id, UploadStatus::Posted).await;
    let row = wait_status(&service, held.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    no_repeats(&b.posted());
    service.shutdown().await;
}

// A list naming a server twice, or one that does not exist, is refused at
// the plan and at the create with POSTING_SERVERS_INVALID and the reason
// and server that say why; no job is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_or_repeated_server_is_refused_at_plan_and_create() {
    use weaver_server_posting_store::ServerChoiceError;

    let root = temp();
    let files = inputs(root.path());
    let a = Server::start();
    let b = Server::start();
    let instance = Instance::new(memory_db(), Some(pair_client((&a, 1), (&b, 1), true)));
    let service = instance.start(true).await;

    for (servers, refusal) in [
        (vec![9], ServerChoiceError::Unknown(9)),
        (vec![SERVER_B, 9], ServerChoiceError::Unknown(9)),
        (
            vec![SERVER_A, SERVER_B, SERVER_A],
            ServerChoiceError::Repeated(SERVER_A),
        ),
    ] {
        let planned = service
            .plan(choosing(root.path(), &files, Some(servers.clone())))
            .await
            .unwrap_err();
        assert_eq!(
            planned.code(),
            Some(PostingRefusalCode::Job(PostingCode::ServersInvalid))
        );
        assert_eq!(planned.servers_refused(), Some(refusal));
        let created = service
            .create(choosing(root.path(), &files, Some(servers)))
            .await
            .unwrap_err();
        assert_eq!(
            created.code(),
            Some(PostingRefusalCode::Job(PostingCode::ServersInvalid))
        );
        assert_eq!(created.servers_refused(), Some(refusal));
    }
    assert!(service.list(None, None, None, 10).await.unwrap().is_empty());
    assert_eq!(ServerChoiceError::Unknown(9).reason(), "SERVER_UNKNOWN");
    assert_eq!(ServerChoiceError::Repeated(9).reason(), "SERVER_REPEATED");
    service.shutdown().await;
}

// A job's choice is kept with it: after a restart mid-post it posts on to
// the server it chose and to no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_jobs_choice_survives_a_restart() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;
    let a = Server::start();
    let b = Arc::new(Server::start());
    b.hold_at(3);
    let folder = temp();
    let path = folder.path().join("weaver.db");
    let first = Instance::new(
        Database::open(&path).unwrap(),
        Some(pair_client((&a, 1), (&b, 1), true)),
    );
    let service = first.start(true).await;
    let job = service
        .create(choosing(root.path(), &files, Some(vec![SERVER_B])))
        .await
        .unwrap();
    wait_holding(&b).await;
    let stopping = {
        let service = service.clone();
        tokio::spawn(async move { service.shutdown().await })
    };
    b.open();
    stopping.await.unwrap();
    assert!(b.posted().len() < segments(&reference));
    drop(service);

    let second = Instance {
        db: Database::open(&path).unwrap(),
        work: first.work,
        client: Some(pair_client((&a, 1), (&b, 1), true)),
        clients: None,
    };
    let service = second.start(true).await;
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(row.servers, vec![SERVER_B]);
    assert_eq!(read_nzb(&row), reference);
    assert!(a.posted().is_empty());
    no_repeats(&b.posted());
    service.shutdown().await;
}

// A job takes its profile's servers unless it gives its own, an empty list
// meaning every server that may post; a later change to the profile leaves
// a job made from it as it was made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_profiles_servers_apply_unless_the_job_gives_its_own() {
    let root = temp();
    let files = inputs(root.path());
    let a = Server::start();
    let b = Server::start();
    let instance = Instance::new(memory_db(), Some(pair_client((&a, 1), (&b, 1), true)));
    let service = instance.start(true).await;
    let profile = service
        .save_profile(
            "chosen".to_owned(),
            PostingSettings::default(),
            vec![SERVER_B],
        )
        .await
        .unwrap();
    assert_eq!(profile.servers, vec![SERVER_B]);
    assert_eq!(service.profiles().await.unwrap()[0].servers, vec![SERVER_B]);
    let from_profile = |servers: Option<Vec<u32>>| CreateRequest {
        profile: Some("chosen".to_owned()),
        ..choosing(root.path(), &files, servers)
    };

    assert_eq!(
        service.plan(from_profile(None)).await.unwrap().servers,
        vec![SERVER_B]
    );
    let taken = service.create(from_profile(None)).await.unwrap();
    let own = service
        .create(from_profile(Some(vec![SERVER_A])))
        .await
        .unwrap();
    let every = service
        .create(from_profile(Some(Vec::new())))
        .await
        .unwrap();
    assert_eq!(taken.servers, vec![SERVER_B]);
    assert_eq!(own.servers, vec![SERVER_A]);
    assert!(every.servers.is_empty());

    service
        .save_profile(
            "chosen".to_owned(),
            PostingSettings::default(),
            vec![SERVER_A],
        )
        .await
        .unwrap();
    assert_eq!(
        service.job(taken.id).await.unwrap().unwrap().servers,
        vec![SERVER_B]
    );
    service.shutdown().await;
}

// Deleting a profile removes it and only it, and says whether there was one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_a_profile_removes_only_it() {
    let a = Server::start();
    let b = Server::start();
    let instance = Instance::new(memory_db(), Some(pair_client((&a, 1), (&b, 1), true)));
    let service = instance.start(true).await;
    for name in ["kept", "gone"] {
        service
            .save_profile(name.to_owned(), PostingSettings::default(), Vec::new())
            .await
            .unwrap();
    }
    assert!(service.delete_profile("gone".to_owned()).await.unwrap());
    let names: Vec<String> = service
        .profiles()
        .await
        .unwrap()
        .into_iter()
        .map(|profile| profile.name)
        .collect();
    assert_eq!(names, vec!["kept".to_owned()]);
    assert!(!service.delete_profile("gone".to_owned()).await.unwrap());
    service.shutdown().await;
}

// A profile that lists a server twice is refused at save; one that lists a
// server since deleted is refused when a job is planned or made from it,
// naming that server, unless the job gives its own list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_profile_naming_a_deleted_server_is_refused_when_used() {
    use weaver_server_posting_store::ServerChoiceError;

    let root = temp();
    let files = inputs(root.path());
    let a = Server::start();
    let b = Server::start();
    let instance = Instance::new(memory_db(), None);
    let client = Arc::new(Mutex::new(Some(pair_client((&a, 1), (&b, 1), true))));
    let mut env = instance.env();
    let source = Arc::clone(&client);
    env.nntp = Arc::new(move || source.lock().unwrap().clone());
    // The configured servers: A and B, then A alone once B is deleted.
    let configured = Arc::new(Mutex::new(vec![SERVER_A, SERVER_B]));
    let ids = Arc::clone(&configured);
    env.server_ids = Arc::new(move || ids.lock().unwrap().clone());
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = PostingService::start(instance.db.clone(), env, true).await;

    let repeated = service
        .save_profile(
            "chosen".to_owned(),
            PostingSettings::default(),
            vec![SERVER_B, SERVER_B],
        )
        .await
        .unwrap_err();
    assert_eq!(
        repeated.code(),
        Some(PostingRefusalCode::Job(PostingCode::ServersInvalid))
    );
    assert_eq!(
        repeated.servers_refused(),
        Some(ServerChoiceError::Repeated(SERVER_B))
    );
    service
        .save_profile(
            "chosen".to_owned(),
            PostingSettings::default(),
            vec![SERVER_B, SERVER_A],
        )
        .await
        .unwrap();

    *configured.lock().unwrap() = vec![SERVER_A];
    let from_profile = |servers: Option<Vec<u32>>| CreateRequest {
        profile: Some("chosen".to_owned()),
        ..choosing(root.path(), &files, servers)
    };
    let planned = service.plan(from_profile(None)).await.unwrap_err();
    assert_eq!(
        planned.code(),
        Some(PostingRefusalCode::Job(PostingCode::ServersInvalid))
    );
    assert_eq!(
        planned.servers_refused(),
        Some(ServerChoiceError::Unknown(SERVER_B))
    );
    let created = service.create(from_profile(None)).await.unwrap_err();
    assert_eq!(
        created.servers_refused(),
        Some(ServerChoiceError::Unknown(SERVER_B))
    );
    // The profile still reads as saved.
    assert_eq!(
        service.profiles().await.unwrap()[0].servers,
        vec![SERVER_B, SERVER_A]
    );
    // A job's own list stands in for the profile's.
    let plan = service
        .plan(from_profile(Some(vec![SERVER_A])))
        .await
        .unwrap();
    assert_eq!(plan.servers, vec![SERVER_A]);
    service.shutdown().await;
}

// A job whose chosen server was deleted after it was made keeps the id,
// never posts to another server, and holds with POSTING_NO_SERVER.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_whose_chosen_server_is_gone_holds() {
    let a = Server::start();
    let instance = Instance::new(memory_db(), None);
    // A job made while B existed: its row as a create writes it.
    let store = PostingStore::new(instance.db.clone());
    let job = blocking(move || {
        let id = store
            .create(NewUploadJob {
                kind: UploadKind::Usenet,
                name: "show".to_owned(),
                created_at: 1,
                profile_name: None,
                base_dir: "/base".to_owned(),
                total_bytes: 1,
                total_articles: 1,
                staging_bytes: 0,
                plan_format: 0,
                plan: Vec::new(),
                tags: Vec::new(),
                servers: vec![SERVER_B],
                password: None,
            })
            .unwrap();
        store.job(id).unwrap().unwrap()
    })
    .await;
    assert_eq!(job.servers, vec![SERVER_B]);

    // B is deleted: the client has A alone.
    let client = Arc::new(Mutex::new(None::<Arc<NntpClient>>));
    let only_a = Arc::new(pool_client_of(vec![FixtureServer {
        port: a.port,
        stable_id: SERVER_A,
        max_connections: 1,
        download: RouteDialer::direct_for_tests(),
        post: Some(RouteDialer::direct_for_tests()),
        posting_allowed: true,
    }]));
    *client.lock().unwrap() = Some(only_a);
    let mut env = instance.env();
    let source = Arc::clone(&client);
    env.nntp = Arc::new(move || source.lock().unwrap().clone());
    let db = instance.db.clone();
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = PostingService::start(instance.db.clone(), env, true).await;
    let held = wait_status(&service, job.id, UploadStatus::Held).await;
    assert_eq!(
        held.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::NoServer.as_str())
    );
    assert_eq!(held.servers, vec![SERVER_B]);
    assert!(a.posted().is_empty());
    service.shutdown().await;
}

// A job that chose B of A and B keeps to B across a rebuild of the client
// that changes nothing it posts to: A, first in the pool's order and able to
// post, gets no article before the rebuild or after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chosen_server_is_kept_across_an_unrelated_rebuild() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;
    let a = Server::start();
    let b = Arc::new(Server::start());
    b.hold_at(3);
    let clients = Clients::new(pair_client((&a, 1), (&b, 1), true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service
        .create(choosing(root.path(), &files, Some(vec![SERVER_B])))
        .await
        .unwrap();
    wait_holding(&b).await;
    assert!(a.posted().is_empty());

    clients.swap(pair_client((&a, 1), (&b, 1), true)).await;
    b.open();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    assert!(a.posted().is_empty());
    no_repeats(&b.posted());
    assert_eq!(b.posted().len(), segments(&reference));
    service.shutdown().await;
}

// A job that chose B, whose B stops allowing posting mid-job, is held with
// POSTING_NO_SERVER while A, unlisted and able to post, gets nothing; once
// B may post again the job goes on to B alone, to the NZB a run without the
// change gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chosen_server_barred_mid_job_holds_the_job_until_allowed() {
    let root = temp();
    let files = inputs(root.path());
    let reference = reference_nzb(root.path(), &files).await;
    let a = Server::start();
    let b = Arc::new(Server::start());
    b.hold_at(3);
    let clients = Clients::new(pair_client((&a, 1), (&b, 1), true));
    let instance = Instance::live(memory_db(), &clients);
    let service = instance.start(true).await;
    let job = service
        .create(choosing(root.path(), &files, Some(vec![SERVER_B])))
        .await
        .unwrap();
    wait_holding(&b).await;

    clients.swap(pair_client((&a, 1), (&b, 1), false)).await;
    b.open();
    let held = wait_held_for_servers(&service, job.id).await;
    assert_eq!(held.status, UploadStatus::Held);
    assert_eq!(
        held.error_code.as_ref().map(|code| code.as_str()),
        Some(PostingCode::NoServer.as_str())
    );
    assert_eq!(held.servers, vec![SERVER_B]);
    assert!(a.posted().is_empty());
    let sent = b.posted().len();
    assert!(sent >= 3 && sent < segments(&reference));

    clients.put(pair_client((&a, 1), (&b, 1), true));
    clients.rebuilt();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    assert_eq!(read_nzb(&row), reference);
    assert!(a.posted().is_empty());
    no_repeats(&b.posted());
    assert_eq!(b.posted().len(), segments(&reference));
    service.shutdown().await;
}

// PAR3 is posted only beside PAR2: PAR3 alone is refused in a job's own
// settings, in the defaults and in a profile; no job is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn par3_alone_is_refused() {
    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let db = instance.db.clone();
    let par3 = PostingSettings {
        recovery: Some(RecoverySetting::Par3),
        ..PostingSettings::default()
    };
    blocking(move || PostingStore::new(db).save_defaults(&defaults()).unwrap()).await;
    let service = instance.start(true).await;
    let refused = |error: crate::service::PostingError| {
        assert_eq!(
            error.code(),
            Some(PostingRefusalCode::Job(PostingCode::SettingsInvalid))
        );
        assert!(error.to_string().contains("only beside PAR2"), "{error}");
    };
    let own = CreateRequest {
        overrides: par3.clone(),
        ..request(root.path(), &files)
    };
    refused(service.plan(own.clone()).await.unwrap_err());
    refused(service.create(own).await.unwrap_err());
    refused(service.save_defaults(par3.clone()).await.unwrap_err());
    refused(
        service
            .save_profile("new".into(), par3, Vec::new())
            .await
            .unwrap_err(),
    );
    let jobs = service.clone();
    assert!(
        blocking(move || jobs.store().list(None, None, 10).unwrap())
            .await
            .is_empty()
    );
    service.shutdown().await;
}

// Every archive password as the database holds it, by job id.
fn stored_passwords(db: &Database) -> Vec<String> {
    use weaver_server_db::persistence::sql_runtime::SqlRuntime;
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT password FROM upload_job_passwords ORDER BY job_id",
            &[],
        )
        .await?
        .iter()
        .map(|row| row.text("password"))
        .collect()
    })
    .unwrap()
}

fn with_password(
    root: &Path,
    inputs: &[PathBuf],
    packaging: PackagingSetting,
    text: &str,
    place: weaver_server_posting_store::PasswordPlace,
) -> CreateRequest {
    CreateRequest {
        overrides: PostingSettings {
            packaging: Some(packaging),
            compress: Some(false),
            ..PostingSettings::default()
        },
        password: Some(weaver_server_posting_store::JobPassword {
            text: text.to_owned(),
            place,
        }),
        ..request(root, inputs)
    }
}

// A made password is 32 letters and digits, a new one each time; a byte
// past the last whole multiple of the alphabet is dropped, never folded in.
#[test]
fn a_made_password_is_32_letters_and_digits() {
    let made: HashSet<String> = (0..64)
        .map(|_| crate::new_archive_password().unwrap())
        .collect();
    assert_eq!(made.len(), 64);
    for password in &made {
        assert_eq!(password.len(), crate::GENERATED_PASSWORD_CHARS);
        assert!(password.bytes().all(|byte| byte.is_ascii_alphanumeric()));
    }
    let mut draws = 0u8;
    let from = crate::service::password_from(|bytes| {
        draws += 1;
        match draws {
            1 => bytes.fill(255),
            // 248 is the first byte past 4 x 62, between 0, 1, 2, ...
            _ => bytes
                .iter_mut()
                .zip(0u8..)
                .for_each(|(byte, i)| *byte = if i % 2 == 0 { 248 } else { i / 2 }),
        }
        Ok::<(), String>(())
    })
    .unwrap();
    assert_eq!(from, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdef");
    assert!(crate::service::password_from(|_| Err("no randomness".to_owned())).is_err());
}

// A password that is empty, too long, holds a control character, or is
// given to a job that posts its files as they are is refused at the plan
// and the create with POSTING_PASSWORD_INVALID and its reason; no job is
// made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unusable_archive_password_is_refused() {
    use crate::PasswordRefusal;
    use weaver_server_posting_store::PasswordPlace;

    let root = temp();
    let files = inputs(root.path());
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    let long = "x".repeat(crate::MAX_PASSWORD_CHARS + 1);
    for (packaging, text, refusal) in [
        (PackagingSetting::SevenZ, "", PasswordRefusal::Empty),
        (
            PackagingSetting::SevenZ,
            long.as_str(),
            PasswordRefusal::TooLong,
        ),
        (
            PackagingSetting::SevenZ,
            "a\tb",
            PasswordRefusal::ControlCharacter,
        ),
        (
            PackagingSetting::Direct,
            "secret",
            PasswordRefusal::NeedsSevenZ,
        ),
    ] {
        let request = || with_password(root.path(), &files, packaging, text, PasswordPlace::InNzb);
        for error in [
            service.plan(request()).await.unwrap_err(),
            service.create(request()).await.unwrap_err(),
        ] {
            assert_eq!(
                error.code(),
                Some(PostingRefusalCode::Job(PostingCode::PasswordInvalid))
            );
            assert_eq!(error.password_refused(), Some(refusal));
        }
    }
    let longest = "é".repeat(crate::MAX_PASSWORD_CHARS);
    let request = with_password(
        root.path(),
        &files,
        PackagingSetting::SevenZ,
        &longest,
        PasswordPlace::Apart,
    );
    service.plan(request).await.unwrap();
    assert!(service.list(None, None, None, 10).await.unwrap().is_empty());
    service.shutdown().await;
}

// A 7z job given a password posts its archive encrypted. The password is
// sealed at rest, read back by its key, in the NZB only when asked, and
// gone with the job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_password_is_sealed_put_in_the_nzb_when_asked_and_removed_with_its_job() {
    use weaver_server_posting_store::{PasswordPlace, StoredPlace};

    let root = temp();
    let files = inputs(root.path());
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let secret = "s3cret & <quoted> \"pass\"";
    let mut posted = Vec::new();
    for place in [PasswordPlace::InNzb, PasswordPlace::Apart] {
        let request = with_password(root.path(), &files, PackagingSetting::SevenZ, secret, place);
        let job = service.create(request).await.unwrap();
        assert_eq!(job.password, Some(StoredPlace::Known(place)));
        let row = wait_status(&service, job.id, UploadStatus::Posted).await;
        let nzb = weaver_nzb::parse_nzb(&read_nzb(&row)).unwrap();
        let expected = (place == PasswordPlace::InNzb).then(|| secret.to_owned());
        assert_eq!(nzb.meta.password, expected);
        let store = service.clone();
        let read = blocking(move || store.store().archive_password(job.id).unwrap()).await;
        let read = read.unwrap().unwrap();
        assert_eq!((read.text, read.place), (secret.to_owned(), place));
        posted.push(job.id);
    }
    let stored = stored_passwords(&instance.db);
    assert_eq!(stored.len(), 2);
    for sealed in &stored {
        assert!(sealed.starts_with("enc:v1:"), "{sealed}");
        assert!(!sealed.contains("s3cret"));
    }

    // A job given no password has none.
    let plain = service.create(request(root.path(), &files)).await.unwrap();
    assert_eq!(plain.password, None);
    wait_status(&service, plain.id, UploadStatus::Posted).await;

    service.remove(posted[0]).await.unwrap();
    assert_eq!(stored_passwords(&instance.db).len(), 1);
    let store = service.clone();
    let gone = posted[0];
    assert!(
        blocking(move || store.store().archive_password(gone).unwrap())
            .await
            .is_none()
    );
    service.shutdown().await;
}

// No password is stored under a key that is gone at the next start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_password_needs_the_key_that_is_kept() {
    use weaver_server_db::persistence::encryption::EncryptionKey;
    use weaver_server_posting_store::PasswordPlace;

    let root = temp();
    let files = inputs(root.path());
    let mut db = memory_db();
    db.set_encryption_key(EncryptionKey::generate().ephemeral());
    let instance = Instance::new(db, None);
    let service = instance.start(true).await;
    let request = with_password(
        root.path(),
        &files,
        PackagingSetting::SevenZ,
        "secret",
        PasswordPlace::InNzb,
    );
    let error = service.create(request).await.unwrap_err();
    assert_eq!(
        error.code(),
        Some(PostingRefusalCode::Job(PostingCode::PasswordNeedsKey))
    );
    assert!(service.list(None, None, None, 10).await.unwrap().is_empty());
    assert!(stored_passwords(&instance.db).is_empty());
    service.shutdown().await;
}

// The words an API's refusal and a script read.
#[test]
fn a_posting_refusal_reads_as_its_cause_says() {
    use crate::{PlanFault, PostingAction, PostingError, PostingSettingsFault};
    for (error, words) in [
        (
            PostingError::JobState {
                id: 7,
                status: UploadStatus::Posted,
                action: PostingAction::Cancel,
            },
            "posting job 7 is posted: it cannot be cancelled",
        ),
        (
            PostingError::SettingsInvalid(PostingSettingsFault::Par3Alone),
            "PAR3 is posted only beside PAR2: choose PAR2, or PAR2 and PAR3",
        ),
        (
            PostingError::PlanInvalid(Box::new(PlanFault::Par3Memory { need: 9, limit: 8 })),
            "PAR3 creation needs 9 bytes, over the 8 bytes this machine gives recovery creation; choose PAR2 or a smaller job",
        ),
        (
            PostingError::PlanInvalid(Box::new(PlanFault::Lzma2Memory { need: 9, limit: 8 })),
            "LZMA2 would hold 9 bytes while it compresses, over the 8 bytes this machine gives archive and recovery creation; turn Compress off",
        ),
    ] {
        assert_eq!(error.to_string(), words);
    }
    assert!(size_of::<PostingError>() < 128);
    assert!(size_of::<weaver_server_posting_store::StoreError>() < 128);
}
