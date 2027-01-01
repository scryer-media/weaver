// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the outside cross-seed tools ask of a qBittorrent client, in their
//! order and with their fields, asked of Weaver: judged on what is left on
//! disk, on what a peer is served, and on what each tracker hears.

use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use weaver_server_core::torrents::sessions::fakes;

use super::*;

const PIECE: usize = 16_384;
// The most cross-seed resumes a partial match for, its `autoResumeMaxDownload`.
const AUTO_RESUME_MAX: u64 = 52_428_800;

// A torrent of files in a folder, with its data and its tracker's address.
struct Made {
    metainfo: Vec<u8>,
    hash: [u8; 20],
    data: Vec<u8>,
    files: Vec<(String, Vec<u8>)>,
    url: String,
}

impl Made {
    fn hex(&self) -> String {
        self.hash.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn pieces(&self) -> usize {
        self.data.len().div_ceil(PIECE)
    }

    // The files as they are under `folder`, each whole.
    fn whole_in(&self, folder: &Path) -> bool {
        self.files
            .iter()
            .all(|(name, bytes)| std::fs::read(folder.join(name)).is_ok_and(|held| held == *bytes))
    }
}

// A private torrent of `files` in the folder `name`, announced to `tracker`;
// its address is in the info too, so no two trackers share an infohash.
fn made(name: &str, files: &[(&str, &[u8])], tracker: &Tracker) -> Made {
    let data: Vec<u8> = files.iter().flat_map(|(_, bytes)| bytes.to_vec()).collect();
    let pieces: Vec<u8> = data
        .chunks(PIECE)
        .flat_map(|piece| Sha1::digest(piece).to_vec())
        .collect();
    let mut info = b"d5:filesl".to_vec();
    for (path, bytes) in files {
        info.extend_from_slice(format!("d6:lengthi{}e4:pathl", bytes.len()).as_bytes());
        bstr(&mut info, path.as_bytes());
        info.extend_from_slice(b"ee");
    }
    info.extend_from_slice(b"e4:name");
    bstr(&mut info, name.as_bytes());
    info.extend_from_slice(format!("12:piece lengthi{PIECE}e6:pieces").as_bytes());
    bstr(&mut info, &pieces);
    info.extend_from_slice(b"7:privatei1e6:source");
    bstr(&mut info, tracker.url.as_bytes());
    info.push(b'e');
    let mut metainfo = b"d8:announce".to_vec();
    bstr(&mut metainfo, tracker.url.as_bytes());
    metainfo.extend_from_slice(b"4:info");
    metainfo.extend_from_slice(&info);
    metainfo.push(b'e');
    Made {
        metainfo,
        hash: Sha1::digest(&info).into(),
        data,
        files: files
            .iter()
            .map(|(path, bytes)| ((*path).to_owned(), bytes.to_vec()))
            .collect(),
        url: tracker.url.clone(),
    }
}

fn bytes(length: usize, step: usize) -> Vec<u8> {
    (0..length).map(|at| (at * step % 251) as u8).collect()
}

// A tracker on loopback that names no peer, and every request it has had.
struct Tracker {
    url: String,
    asked: watch::Receiver<Vec<reqwest::Url>>,
}

impl Tracker {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", listener.local_addr().unwrap());
        let (asks, asked) = watch::channel(Vec::new());
        let asks = Arc::new(asks);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let asks = Arc::clone(&asks);
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !request.windows(4).any(|end| end == b"\r\n\r\n") {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => request.extend_from_slice(&buf[..read]),
                        }
                    }
                    let line = String::from_utf8_lossy(&request);
                    let target = line.split(' ').nth(1).unwrap_or("/");
                    let asked = reqwest::Url::parse(&format!("http://tracker{target}")).unwrap();
                    asks.send_modify(|asks| asks.push(asked));
                    let body = "d8:intervali1800e5:peers0:e";
                    let _ = stream
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                });
            }
        });
        Self { url, asked }
    }

    // The first request with `event`, once it is in.
    async fn heard(&self, event: &str) -> reqwest::Url {
        let mut asked = self.asked.clone();
        let asked = asked
            .wait_for(|asked| asked.iter().any(|ask| said(ask, "event") == event))
            .await
            .unwrap();
        asked
            .iter()
            .find(|ask| said(ask, "event") == event)
            .unwrap()
            .clone()
    }

    // It has been asked about `torrent` alone.
    fn only_of(&self, torrent: &Made) {
        for ask in self.asked.borrow().iter() {
            assert_eq!(info_hash(ask), torrent.hash);
        }
    }
}

// A parameter of an announce as it was sent, "" for none.
fn said(ask: &reqwest::Url, name: &str) -> String {
    ask.query()
        .unwrap_or_default()
        .split('&')
        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
        .unwrap_or_default()
        .to_owned()
}

fn info_hash(ask: &reqwest::Url) -> Vec<u8> {
    let text = said(ask, "info_hash");
    let mut rest = text.as_bytes();
    let mut out = Vec::new();
    while let [first, tail @ ..] = rest {
        if *first == b'%' {
            let hex = std::str::from_utf8(&tail[..2]).unwrap();
            out.push(u8::from_str_radix(hex, 16).unwrap());
            rest = &tail[2..];
        } else {
            out.push(*first);
            rest = tail;
        }
    }
    out
}

// What each tracker may rely on of a torrent added complete beside another
// of the same files: an identity of its own, counters from zero, no
// `completed`, and neither tracker told of the other's torrent.
async fn each_its_own(first: (&Made, &Tracker), second: (&Made, &Tracker)) {
    let theirs = first.1.heard("started").await;
    let ours = second.1.heard("started").await;
    assert_ne!(said(&theirs, "peer_id"), said(&ours, "peer_id"));
    assert_ne!(said(&theirs, "key"), said(&ours, "key"));
    for counter in ["uploaded", "downloaded"] {
        assert_eq!(said(&ours, counter), "0", "{counter}");
    }
    first.1.only_of(first.0);
    second.1.only_of(second.0);
}

// Every event the tracker of a torrent added complete hears to its end.
async fn never_completed(tracker: &Tracker) {
    tracker.heard("stopped").await;
    for ask in tracker.asked.borrow().iter() {
        assert_ne!(said(ask, "event"), "completed");
        assert_eq!(said(ask, "left"), "0");
        assert_eq!(said(ask, "downloaded"), "0");
    }
}

trait Peer: AsyncRead + AsyncWrite + Unpin + Send + 'static {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Peer for T {}

// A connection to Weaver's port about `torrent`, past the handshake.
async fn dialed(port: u16, torrent: &Made) -> impl Peer + use<> {
    let mut stream = fakes::dialed(port).await;
    let mut hello = b"\x13BitTorrent protocol\0\0\0\0\0\0\0\0".to_vec();
    hello.extend_from_slice(&torrent.hash);
    hello.extend_from_slice(b"-XX0001-facadetester");
    stream.write_all(&hello).await.unwrap();
    let mut theirs = [0u8; 68];
    stream.read_exact(&mut theirs).await.unwrap();
    assert_eq!(theirs[28..48], torrent.hash);
    stream
}

async fn say(stream: &mut impl Peer, id: u8, payload: &[u8]) -> std::io::Result<()> {
    let mut message = (1 + payload.len() as u32).to_be_bytes().to_vec();
    message.push(id);
    message.extend_from_slice(payload);
    stream.write_all(&message).await
}

// The next message with an id, keepalives passed over.
async fn hear(stream: &mut impl Peer) -> std::io::Result<(u8, Vec<u8>)> {
    loop {
        let length = stream.read_u32().await? as usize;
        if length == 0 {
            continue;
        }
        let mut message = vec![0u8; length];
        stream.read_exact(&mut message).await?;
        let payload = message.split_off(1);
        return Ok((message[0], payload));
    }
}

fn number(payload: &[u8], at: usize) -> usize {
    u32::from_be_bytes(payload[at..at + 4].try_into().unwrap()) as usize
}

// A peer holding all of `torrent`, that serves Weaver until it hangs up.
async fn seed_to(port: u16, torrent: &Made) {
    let stream = dialed(port, torrent).await;
    let mut have = vec![0u8; torrent.pieces().div_ceil(8)];
    for piece in 0..torrent.pieces() {
        have[piece / 8] |= 0x80 >> (piece % 8);
    }
    tokio::spawn(served(stream, have, torrent.data.clone()));
}

// Every block asked for, answered, until the connection ends.
async fn served(
    mut stream: impl Peer,
    have: Vec<u8>,
    data: Vec<u8>,
) -> std::io::Result<std::convert::Infallible> {
    say(&mut stream, 5, &have).await?;
    say(&mut stream, 1, &[]).await?;
    loop {
        let (id, payload) = hear(&mut stream).await?;
        if id == 6 {
            let from = number(&payload, 0) * PIECE + number(&payload, 4);
            let block = &data[from..from + number(&payload, 8)];
            say(&mut stream, 7, &[&payload[..8], block].concat()).await?;
        }
    }
}

// A peer with nothing takes all of `torrent` from Weaver, and has it right.
async fn serves(port: u16, torrent: &Made) {
    let mut stream = dialed(port, torrent).await;
    say(&mut stream, 2, &[]).await.unwrap();
    let mut held = vec![0u8; torrent.data.len()];
    let mut left = torrent.pieces();
    while left > 0 {
        let (id, payload) = hear(&mut stream).await.unwrap();
        match id {
            1 => {
                for piece in 0..torrent.pieces() {
                    let length = PIECE.min(held.len() - piece * PIECE);
                    let ask = [piece as u32, 0, length as u32].map(u32::to_be_bytes);
                    say(&mut stream, 6, ask.as_flattened()).await.unwrap();
                }
            }
            7 => {
                let from = number(&payload, 0) * PIECE + number(&payload, 4);
                held[from..from + payload.len() - 8].copy_from_slice(&payload[8..]);
                left -= 1;
            }
            _ => {}
        }
    }
    assert!(held == torrent.data);
}

// Weaver with torrents that reach loopback, and a tool signed in to it.
struct Client {
    rig: Rig,
    handle: SchedulerHandle,
    cookie: String,
    complete: PathBuf,
}

async fn client_of_a_tool() -> Client {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let handle = scheduler();
    let routes = Arc::new(fakes::FakeRoutes::default());
    fakes::listening_on_loopback(&routes);
    let complete = dir.path().join("complete");
    let sessions = Sessions::new(
        routes,
        SessionEnv {
            root: dir.path().join("sessions"),
        },
        db.clone(),
    );
    let torrents = TorrentService::new(
        db.clone(),
        sessions,
        TorrentSettings {
            upload_cap: None,
            complete_dir: complete.clone(),
            categories: Default::default(),
            seeding: None,
            torrent: TorrentConfig {
                enabled: true,
                dht: false,
                lsd: false,
                ..fakes::any_port()
            },
        },
        JobEnv::unbounded(),
        Arc::new(SystemClock),
    );
    torrents.start().await.unwrap();
    torrents.publish_to(handle.clone());
    let rig = rig_around(
        dir,
        db,
        Some(torrents),
        None,
        RuntimeSecurityConfig::default(),
        handle.clone(),
        Api::LATEST,
    );
    // cross-seed signs in at QBittorrent.ts:223-279, and asks the version.
    let login = Request::post("/api/v2/auth/login")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(format!("username=any&password={ADMIN}")))
        .unwrap();
    let login = rig.send(login).await;
    assert_eq!(login.status, StatusCode::OK);
    let cookie = login.cookie.unwrap().split(';').next().unwrap().to_owned();
    let client = Client {
        rig,
        handle,
        cookie,
        complete,
    };
    let version = client.done("app/version", "").await;
    assert!(version.body.starts_with("v5."), "{}", version.body);
    client
}

impl Client {
    // One call as the tools make them: a POST of a form, with the cookie.
    async fn call(&self, path: &str, form: &str) -> Reply {
        let request = Request::post(format!("/api/v2/{path}"))
            .header(header::COOKIE, &self.cookie)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from(form.to_owned()))
            .unwrap();
        self.rig.send(request).await
    }

    async fn done(&self, path: &str, form: &str) -> Reply {
        let reply = self.call(path, form).await;
        assert!(reply.status.is_success(), "{path}: {}", reply.body);
        reply
    }

    async fn read(&self, path: &str) -> Value {
        let request = Request::get(format!("/api/v2/{path}"))
            .header(header::COOKIE, &self.cookie)
            .body(Body::empty())
            .unwrap();
        self.rig.send(request).await.json()
    }

    // `torrents/add`: the file, then the fields in their order.
    async fn add(&self, torrent: &Made, fields: &[(&str, &str)]) -> Reply {
        let boundary = "tool-boundary";
        let mut body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"torrents\"; filename=\"show.cross-seed.torrent\"\r\nContent-Type: application/x-bittorrent\r\n\r\n"
        )
        .into_bytes();
        body.extend_from_slice(&torrent.metainfo);
        for (name, value) in fields {
            body.extend_from_slice(
                format!(
                    "\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}"
                )
                .as_bytes(),
            );
        }
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let request = Request::post("/api/v2/torrents/add")
            .header(header::COOKIE, &self.cookie)
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(Body::from(body))
            .unwrap();
        let reply = self.rig.send(request).await;
        assert!(reply.status.is_success(), "{}", reply.body);
        reply
    }

    // The port Weaver takes peers on.
    async fn port(&self) -> u16 {
        let torrents = self.rig.context.inner.torrents.as_ref().unwrap();
        let routes = torrents.routes().await;
        let listen = routes
            .iter()
            .find_map(|route| route.session.as_ref()?.listen);
        listen.unwrap().port()
    }

    // The torrent's row as `torrents/info` answers for its hash.
    async fn row(&self, torrent: &Made) -> Option<Value> {
        let rows = self
            .done("torrents/info", &format!("hashes={}", torrent.hex()))
            .await
            .json();
        rows.as_array().unwrap().first().cloned()
    }

    // The row once `met` holds of it, read again at each change published.
    async fn row_when(&self, torrent: &Made, met: impl Fn(&Value) -> bool) -> Value {
        let mut changes = self.handle.subscribe_job_changes();
        loop {
            changes.borrow_and_update();
            if let Some(row) = self.row(torrent).await
                && met(&row)
            {
                return row;
            }
            changes.changed().await.unwrap();
        }
    }

    async fn seeding(&self, torrent: &Made) -> Value {
        self.row_when(torrent, |row| {
            ["stalledUP", "uploading"].contains(&row["state"].as_str().unwrap())
        })
        .await
    }

    // The names `torrents/files` lists.
    async fn names(&self, torrent: &Made) -> Vec<String> {
        self.done("torrents/files", &format!("hash={}", torrent.hex()))
            .await
            .json()
            .as_array()
            .unwrap()
            .iter()
            .map(|file| file["name"].as_str().unwrap().to_owned())
            .collect()
    }

    // The operator names the torrent's tracker: one on loopback is asked
    // for no one else.
    async fn operator_names_its_tracker(&self, torrent: &Made) {
        let form = format!("hash={}&urls={}", torrent.hex(), url_encode(&torrent.url));
        self.done("torrents/removeTrackers", &form).await;
        self.done("torrents/addTrackers", &form).await;
    }

    async fn delete_with_files(&self, torrent: &Made) {
        let form = format!("hashes={}&deleteFiles=true", torrent.hex());
        self.done("torrents/delete", &form).await;
        assert!(self.row(torrent).await.is_none());
    }

    // The torrent a tool finds here: downloaded from a peer, and seeding.
    async fn downloaded(&self, torrent: &Made, tracker: &Tracker) -> Value {
        self.add(torrent, &[("stopped", "true"), ("category", "tv")])
            .await;
        self.operator_names_its_tracker(torrent).await;
        self.done("torrents/start", &format!("hashes={}", torrent.hex()))
            .await;
        tracker.heard("started").await;
        seed_to(self.port().await, torrent).await;
        self.seeding(torrent).await
    }
}

// Two trackers, and one torrent of the same files at each.
async fn pair(first: &str, second: &str) -> [(Made, Tracker); 2] {
    let (video, notes) = (bytes(40_000, 7), bytes(3_000, 11));
    let files: [(&str, &[u8]); 2] = [("a.mkv", &video), ("b.nfo", &notes)];
    let (one, two) = (Tracker::start().await, Tracker::start().await);
    [
        (made(first, &files, &one), one),
        (made(second, &files, &two), two),
    ]
}

// The tool's hard link of every file of `from` under `to`.
fn link_files(torrent: &Made, from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for (name, _) in &torrent.files {
        if from.join(name).exists() {
            std::fs::hard_link(from.join(name), to.join(name)).unwrap();
        }
    }
}

// cross-seed's check that the new torrent is not in the client
// (QBittorrent.ts:815-837): every row, by its three hashes.
async fn is_in_client(client: &Client, torrent: &Made) -> bool {
    let rows = client.done("torrents/info", "").await.json();
    rows.as_array().unwrap().iter().any(|row| {
        ["hash", "infohash_v1", "infohash_v2"]
            .iter()
            .any(|name| row[*name].as_str().unwrap() == torrent.hex())
    })
}

// cross-seed's add form (QBittorrent.ts:1158-1204) at `save`.
async fn injected(
    client: &Client,
    torrent: &Made,
    save: &str,
    category: &str,
    tags: &str,
    recheck: bool,
) {
    let (seed_mode, stopped) = ((!recheck).to_string(), recheck.to_string());
    client
        .add(
            torrent,
            &[
                ("downloadPath", save),
                ("savepath", save),
                ("autoTMM", "false"),
                ("category", category),
                ("tags", tags),
                ("contentLayout", "Original"),
                ("seedMode", &seed_mode),
                ("stopped", &stopped),
                ("foo", "bar"),
            ],
        )
        .await;
    // Its poll for the new torrent (QBittorrent.ts:1222) finds it at once.
    let row = client.row(torrent).await.unwrap();
    assert_eq!(row["save_path"], save);
    assert_eq!(row["category"], category);
    assert_eq!(row["auto_tmm"], false);
}

// cross-seed, no link folder, a full match: QBittorrent.ts:1110-1239, with
// the searchee read at 1121 and its place taken at 1145-1153.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_seed_adds_in_place() {
    let client = client_of_a_tool().await;
    let [(first, at_first), (second, at_second)] = pair("show", "show").await;
    client.downloaded(&first, &at_first).await;
    let folder = client.complete.join("tv").join("show");
    assert!(first.whole_in(&folder));

    assert!(is_in_client(&client, &first).await);
    assert!(!is_in_client(&client, &second).await);
    let searchee = client.row(&first).await.unwrap();
    // Complete, as cross-seed reads it (QBittorrent.ts:678-689).
    assert_eq!(searchee["progress"], 1.0);
    assert_eq!(searchee["auto_tmm"], false);
    injected(
        &client,
        &second,
        searchee["save_path"].as_str().unwrap(),
        "tv.cross-seed",
        "cross-seed",
        false,
    )
    .await;
    client.operator_names_its_tracker(&second).await;
    client.seeding(&second).await;
    each_its_own((&first, &at_first), (&second, &at_second)).await;

    client.delete_with_files(&first).await;
    assert!(second.whole_in(&folder));
    serves(client.port().await, &second).await;
    client.delete_with_files(&second).await;
    assert!(!folder.exists());
    never_completed(&at_second).await;
}

// The two torrents where a tool's own links are the second's files: either
// one deleted with its files leaves the other whole and serving.
async fn either_goes_alone(add: impl AsyncFn(&Client, &Made, &Path)) {
    for the_first_goes in [true, false] {
        let client = client_of_a_tool().await;
        let [(first, at_first), (second, at_second)] = pair("show", "show").await;
        client.downloaded(&first, &at_first).await;
        let folder = client.complete.join("tv").join("show");
        let links = client.complete.parent().unwrap().join("links/tracker");
        link_files(&second, &folder, &links.join("show"));
        add(&client, &second, &links).await;
        client.operator_names_its_tracker(&second).await;
        client.seeding(&second).await;
        each_its_own((&first, &at_first), (&second, &at_second)).await;

        if the_first_goes {
            client.delete_with_files(&first).await;
            assert!(!folder.exists());
            assert!(second.whole_in(&links.join("show")));
            serves(client.port().await, &second).await;
        } else {
            client.delete_with_files(&second).await;
            never_completed(&at_second).await;
            assert!(first.whole_in(&folder));
            serves(client.port().await, &first).await;
        }
    }
}

// cross-seed with a link folder: the links of action.ts:590-712, then the
// add of QBittorrent.ts:1110-1239 at the link folder with `linkCategory`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_seed_adds_at_its_link_folder() {
    either_goes_alone(async |client, second, links| {
        let links = links.to_str().unwrap();
        let tags = "cross-seed,tv.cross-seed";
        injected(client, second, links, "cross-seed-link", tags, false).await;
    })
    .await;
}

// qui's add form (add_policy.go:52-57, adder.go:291-335).
async fn added_by_qui(client: &Client, torrent: &Made, save: &str, paused: bool) {
    let paused = paused.to_string();
    let reply = client
        .add(
            torrent,
            &[
                ("autoTMM", "false"),
                ("savepath", save),
                ("category", "tv.cross"),
                ("tags", "cross-seed"),
                ("contentLayout", "Original"),
                ("useDownloadPath", "false"),
                ("paused", &paused),
                ("stopped", &paused),
                ("skip_checking", "true"),
            ],
        )
        .await;
    // It takes the torrent's hash from the answer (adder.go:366-372).
    assert_eq!(reply.json()["added_torrent_ids"], json!([torrent.hex()]));
}

// qui with a link tree of a full match: adder.go:135-184 with `LinkTree`,
// link_mode.go:385.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn qui_adds_at_its_link_tree() {
    either_goes_alone(async |client, second, links| {
        added_by_qui(client, second, links.to_str().unwrap(), false).await;
    })
    .await;
}

// What cross-seed does with a match to recheck once it is added: stops it
// and rechecks it (QBittorrent.ts:570-582), then resumes it from the first
// state that is not a check (QBittorrent.ts:1038-1108). It waits 15 seconds
// before its first look (QBittorrent.ts:1044, `resumeSleepTime` of
// TorrentClient.ts:288), so it does not meet the `checkingResumeData` a
// recheck begins with, in qBittorrent too: that is read as a check here,
// where nothing waits by time.
async fn rechecked_and_resumed(client: &Client, torrent: &Made) {
    let hashes = format!("hashes={}", torrent.hex());
    client.done("torrents/stop", &hashes).await;
    client.done("torrents/recheck", &hashes).await;
    let row = client
        .row_when(torrent, |row| {
            !["checkingResumeData", "checkingDL", "checkingUP"]
                .contains(&row["state"].as_str().unwrap())
        })
        .await;
    let state = row["state"].as_str().unwrap();
    assert!(
        ["pausedDL", "stoppedDL", "pausedUP", "stoppedUP"].contains(&state),
        "cross-seed gives a torrent up at {state}"
    );
    let left = row["amount_left"].as_u64().unwrap();
    assert!(left > 0 && left <= AUTO_RESUME_MAX, "{left}");
    // What the check found is taken off: a row from before its end has all
    // of the torrent left.
    let size = row["size"].as_u64().unwrap();
    assert!(left < size, "{left} of {size}");
    client.done("torrents/start", &hashes).await;
}

// cross-seed with a link folder and a partial match, one small file short:
// QBittorrent.ts:1110-1239 with `toRecheck`, then 1038-1108.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_seed_rechecks_and_resumes_a_partial_match() {
    let client = client_of_a_tool().await;
    let [(first, at_first), _] = pair("show", "show").await;
    client.downloaded(&first, &at_first).await;
    let folder = client.complete.join("tv").join("show");

    let at_second = Tracker::start().await;
    let extra = bytes(5_000, 13);
    let files: [(&str, &[u8]); 3] = [
        ("a.mkv", &first.files[0].1),
        ("b.nfo", &first.files[1].1),
        ("c.srt", &extra),
    ];
    let second = made("show", &files, &at_second);
    let links = client.complete.parent().unwrap().join("links/tracker");
    link_files(&second, &folder, &links.join("show"));
    let links_at = links.to_str().unwrap();
    injected(
        &client,
        &second,
        links_at,
        "cross-seed-link",
        "cross-seed",
        true,
    )
    .await;
    rechecked_and_resumed(&client, &second).await;
    assert!(first.whole_in(&folder), "the recheck");

    client.operator_names_its_tracker(&second).await;
    at_second.heard("started").await;
    seed_to(client.port().await, &second).await;
    client.seeding(&second).await;
    assert!(second.whole_in(&links.join("show")));
    assert!(first.whole_in(&folder), "the data that came");
    each_its_own((&first, &at_first), (&second, &at_second)).await;
    serves(client.port().await, &first).await;
}

// A skip-check add claims nothing that is not on disk: with a file absent, or
// one short of its length, its tracker is told what is left to download and
// never that it seeds, until a peer has served what was missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_skip_check_add_of_missing_or_short_files_claims_no_seed() {
    let client = client_of_a_tool().await;
    for (case, notes_held) in [("absent", None), ("short", Some(2_999usize))] {
        let [(torrent, tracker), _] = pair("show", "show").await;
        let save = client.complete.join(case);
        let folder = save.join("show");
        std::fs::create_dir_all(&folder).unwrap();
        // The short case holds all but the last byte of the second file.
        if let Some(held) = notes_held {
            std::fs::write(folder.join("a.mkv"), &torrent.files[0].1).unwrap();
            std::fs::write(folder.join("b.nfo"), &torrent.files[1].1[..held]).unwrap();
        }
        client
            .add(
                &torrent,
                &[
                    ("savepath", save.to_str().unwrap()),
                    ("autoTMM", "false"),
                    ("skip_checking", "true"),
                    ("contentLayout", "Original"),
                ],
            )
            .await;
        client.operator_names_its_tracker(&torrent).await;
        let started = tracker.heard("started").await;
        assert_ne!(said(&started, "left"), "0", "{case}");
        for ask in tracker.asked.borrow().iter() {
            assert_ne!(said(ask, "left"), "0", "{case}");
            assert_ne!(said(ask, "event"), "completed", "{case}");
        }

        // It is one short of a seed in truth, so what is missing is fetched
        // and `completed` follows, with nothing left.
        seed_to(client.port().await, &torrent).await;
        client.seeding(&torrent).await;
        let completed = tracker.heard("completed").await;
        assert_eq!(said(&completed, "left"), "0", "{case}");
        assert_ne!(said(&completed, "downloaded"), "0", "{case}");
        assert!(torrent.whole_in(&folder), "{case}");
    }
}

// A tool hard-links a file of the same length but other bytes, and the recheck
// finds its piece wrong: the second torrent copies the file before the piece
// that arrives is written, so the first torrent's own file never changes.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_download_over_a_tools_hard_link_leaves_the_first_torrents_file_as_it_was() {
    use std::os::unix::fs::MetadataExt;

    let client = client_of_a_tool().await;
    let [(first, at_first), _] = pair("show", "show").await;
    client.downloaded(&first, &at_first).await;
    let folder = client.complete.join("tv").join("show");

    let at_second = Tracker::start().await;
    let mut notes = first.files[1].1.clone();
    notes[1_500] ^= 0xff;
    let files: [(&str, &[u8]); 2] = [("a.mkv", &first.files[0].1), ("b.nfo", &notes)];
    let second = made("show", &files, &at_second);
    let links = client.complete.parent().unwrap().join("links/tracker");
    link_files(&second, &folder, &links.join("show"));
    injected(
        &client,
        &second,
        links.to_str().unwrap(),
        "cross-seed-link",
        "cross-seed",
        true,
    )
    .await;
    let hash = format!("hashes={}", second.hex());
    client.done("torrents/recheck", &hash).await;
    client
        .row_when(&second, |row| {
            row["state"] == "stoppedDL" && row["progress"].as_f64().is_some_and(|at| at > 0.0)
        })
        .await;
    assert!(first.whole_in(&folder), "the recheck wrote");

    client.done("torrents/start", &hash).await;
    client.operator_names_its_tracker(&second).await;
    at_second.heard("started").await;
    seed_to(client.port().await, &second).await;
    client.seeding(&second).await;
    assert!(second.whole_in(&links.join("show")));
    assert!(first.whole_in(&folder), "the download wrote over the first");
    // Two files now, each with the one name.
    let [ours, tools] = [&folder, &links.join("show")]
        .map(|folder| std::fs::metadata(folder.join("b.nfo")).unwrap());
    assert_ne!(ours.ino(), tools.ino());
    assert_eq!((ours.nlink(), tools.nlink()), (1, 1));
}

// One rename of qui's and its check that it is applied: the files list has
// the new name and not the old (aligner.go:93-172).
async fn renamed_by_qui(client: &Client, torrent: &Made, call: &str, old: &str, new: &str) {
    let form = format!(
        "hash={}&oldPath={}&newPath={}",
        torrent.hex(),
        url_encode(old),
        url_encode(new)
    );
    client.done(call, &form).await;
    let names = client.names(torrent).await;
    let at = |path: &str| {
        names
            .iter()
            .any(|name| name == path || name.starts_with(&format!("{path}/")))
    };
    assert!(at(new) && !at(old), "{call} {old} -> {new}: {names:?}");
}

// qui's reuse mode with names that differ: the add at the first torrent's
// save path, paused (adder.go:135-184), the renames of align.go:35-205, the
// recheck and the resume (settle.go:365-450, 612-690).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn qui_maps_the_names_onto_the_files_there() {
    for the_first_goes in [true, false] {
        let client = client_of_a_tool().await;
        let (at_first, at_second) = (Tracker::start().await, Tracker::start().await);
        let (video, notes) = (bytes(40_000, 7), bytes(3_000, 11));
        let first = made(
            "Show.S01",
            &[("a.mkv", &video), ("b.nfo", &notes)],
            &at_first,
        );
        let second = made(
            "show s01",
            &[("one.mkv", &video), ("two.nfo", &notes)],
            &at_second,
        );
        let searchee = client.downloaded(&first, &at_first).await;
        let save = PathBuf::from(searchee["save_path"].as_str().unwrap());
        let folder = save.join("Show.S01");

        added_by_qui(&client, &second, save.to_str().unwrap(), true).await;
        assert_eq!(
            client.names(&second).await,
            ["show s01/one.mkv", "show s01/two.nfo"]
        );
        let form = format!("hash={}&name=Show.S01", second.hex());
        client.done("torrents/rename", &form).await;
        for (old, new) in [("one.mkv", "a.mkv"), ("two.nfo", "b.nfo")] {
            let (old, new) = (format!("show s01/{old}"), format!("show s01/{new}"));
            renamed_by_qui(&client, &second, "torrents/renameFile", &old, &new).await;
        }
        renamed_by_qui(
            &client,
            &second,
            "torrents/renameFolder",
            "show s01",
            "Show.S01",
        )
        .await;
        assert!(!save.join("show s01").exists());

        let hashes = format!("hashes={}", second.hex());
        client.done("torrents/recheck", &hashes).await;
        // Whole and stopped is its gate to resume (settle.go:313-326).
        client
            .row_when(&second, |row| {
                row["progress"] == 1.0
                    && row["amount_left"] == 0
                    && ["stoppedUP", "stoppedDL"].contains(&row["state"].as_str().unwrap())
            })
            .await;
        client.done("torrents/start", &hashes).await;
        client.operator_names_its_tracker(&second).await;
        client.seeding(&second).await;
        each_its_own((&first, &at_first), (&second, &at_second)).await;

        let (gone, kept) = if the_first_goes {
            (&first, &second)
        } else {
            (&second, &first)
        };
        client.delete_with_files(gone).await;
        assert!(first.whole_in(&folder));
        serves(client.port().await, kept).await;
        client.delete_with_files(kept).await;
        assert!(!folder.exists());
        never_completed(&at_second).await;
    }
}

// What both tools ask of categories and tags. cross-seed: its tag at
// QBittorrent.ts:491-497, its category at 440-488, sent unencoded at
// 501-515. qui: sync_manager.go:4138-4170.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_tools_categories_and_tags_are_answered() {
    let client = client_of_a_tool().await;
    for _ in 0..2 {
        client.done("torrents/createTags", "tags=cross-seed").await;
    }
    assert_eq!(client.read("torrents/tags").await, json!(["cross-seed"]));
    let save = client.complete.join("tv shows");
    let form = |save: &Path| format!("category=tv.cross-seed&savePath={}", save.display());
    client.done("torrents/createCategory", &form(&save)).await;
    let rows = client.done("torrents/categories", "").await.json();
    assert_eq!(rows["tv.cross-seed"]["name"], "tv.cross-seed");
    assert_eq!(rows["tv.cross-seed"]["savePath"], save.to_str().unwrap());
    let moved = client.complete.join("tv again");
    client.done("torrents/editCategory", &form(&moved)).await;
    let rows = client.read("torrents/categories").await;
    assert_eq!(rows["tv.cross-seed"]["savePath"], moved.to_str().unwrap());
    // A second creation is refused, as qui reads one that is there.
    let again = client.call("torrents/createCategory", &form(&moved)).await;
    assert_eq!(again.status, StatusCode::CONFLICT);

    let tracker = Tracker::start().await;
    let torrent = made("show", &[("a.mkv", &bytes(2_000, 3))], &tracker);
    client.add(&torrent, &[("stopped", "true")]).await;
    let hashes = format!("hashes={}", torrent.hex());
    let set = format!("{hashes}&category=tv.cross-seed");
    client.done("torrents/setCategory", &set).await;
    let tagged = format!("{hashes}&tags=cross-seed,tv.cross-seed");
    client.done("torrents/addTags", &tagged).await;
    let row = client.row(&torrent).await.unwrap();
    assert_eq!(row["category"], "tv.cross-seed");
    assert_eq!(row["tags"], "cross-seed, tv.cross-seed");
}
