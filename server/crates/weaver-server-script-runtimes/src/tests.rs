// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use flate2::{Compression, write::GzEncoder};
use sha2::{Digest, Sha256};
use tar::{EntryType, Header};
use tempfile::TempDir;
use tokio::sync::Semaphore;
use weaver_server_db::persistence::StateError;

use crate::error::{ArchiveFault, FetchError, InstallError, ListingError, RuntimeRefusal};
use crate::listing::{GO_LISTING_URL, PYTHON_LATEST_URL, go_releases, python_releases, python_tag};
use crate::model::{Arch, Libc, Line, Platform, Runtime, UpdateKind, Version, update_kind};
use crate::service::{AutoUpdateSettings, LineStatus, RuntimeState, RuntimeStatus, ScriptRuntimes};
use crate::source::{Archive, Source};
use crate::unpack::{Bounds, unpack};

const LINUX: Platform = Platform::Linux(Arch::X86_64, Libc::Musl);

fn version(text: &str) -> Version {
    text.parse().unwrap()
}

fn tar_gz(entries: &[(&str, EntryType, &str)]) -> Vec<u8> {
    let mut archive = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
    for (path, kind, body) in entries {
        let mut header = Header::new_gnu();
        header.set_entry_type(*kind);
        header.set_mode(0o755);
        // Written past the checks a well-behaved archive is made with.
        header.as_gnu_mut().unwrap().name[..path.len()].copy_from_slice(path.as_bytes());
        let data = if *kind == EntryType::Regular {
            header.set_size(body.len() as u64);
            body.as_bytes()
        } else {
            header.set_size(0);
            header.as_gnu_mut().unwrap().linkname[..body.len()].copy_from_slice(body.as_bytes());
            &[]
        };
        header.set_cksum();
        archive.append(&header, data).unwrap();
    }
    archive.into_inner().unwrap().finish().unwrap()
}

fn go_archive(says: &str) -> Vec<u8> {
    tar_gz(&[
        ("go/", EntryType::Directory, ""),
        ("go/bin/go", EntryType::Regular, says),
        ("go/VERSION", EntryType::Regular, says),
    ])
}

fn go_name(version: &str) -> String {
    format!("go{version}.linux-amd64.tar.gz")
}

fn go_url(version: &str) -> String {
    format!("https://go.dev/dl/{}", go_name(version))
}

fn go_listing(releases: &[(&str, &[u8])]) -> Vec<u8> {
    let releases: Vec<_> = releases
        .iter()
        .map(|(version, archive)| {
            weaver_json::json!({
                "version": format!("go{version}"),
                "stable": true,
                "files": [{
                    "filename": go_name(version),
                    "os": "linux",
                    "arch": "amd64",
                    "version": format!("go{version}"),
                    "sha256": hex::encode(Sha256::digest(archive)),
                    "size": archive.len(),
                    "kind": "archive",
                }],
            })
        })
        .collect();
    weaver_json::to_vec(&releases).unwrap()
}

struct Served {
    declared: Option<u64>,
    chunks: VecDeque<Bytes>,
    // A permit is taken for each chunk, when the transfer is held.
    held: Option<Arc<Semaphore>>,
}

#[async_trait]
impl Archive for Served {
    fn declared_length(&self) -> Option<u64> {
        self.declared
    }
    async fn chunk(&mut self) -> Result<Option<Bytes>, FetchError> {
        if let Some(held) = &self.held {
            held.acquire().await.unwrap().forget();
        }
        Ok(self.chunks.pop_front())
    }
}

#[derive(Default)]
struct Web {
    bodies: BTreeMap<String, Vec<u8>>,
    declared: Option<u64>,
    held: Option<Arc<Semaphore>>,
    asked: Vec<String>,
}

#[derive(Clone, Default)]
struct FakeSource(Arc<Mutex<Web>>);

impl FakeSource {
    fn serve(&self, url: &str, body: Vec<u8>) {
        self.0.lock().unwrap().bodies.insert(url.to_owned(), body);
    }
    // Lists `releases` and serves their archives.
    fn serve_go(&self, releases: &[(&str, &[u8])]) {
        self.serve(GO_LISTING_URL, go_listing(releases));
        for (version, archive) in releases {
            self.serve(&go_url(version), archive.to_vec());
        }
    }
    fn asked(&self) -> Vec<String> {
        std::mem::take(&mut self.0.lock().unwrap().asked)
    }
    fn body(&self, url: &str) -> Result<Vec<u8>, FetchError> {
        let mut web = self.0.lock().unwrap();
        web.asked.push(url.to_owned());
        web.bodies.get(url).cloned().ok_or(FetchError::Status(404))
    }
}

#[async_trait]
impl Source for FakeSource {
    async fn listing(&self, url: &str, limit: u64) -> Result<Vec<u8>, FetchError> {
        let body = self.body(url)?;
        assert!(body.len() as u64 <= limit);
        Ok(body)
    }
    async fn archive(&self, url: &str) -> Result<Box<dyn Archive>, FetchError> {
        let body = self.body(url)?;
        let web = self.0.lock().unwrap();
        Ok(Box::new(Served {
            declared: web.declared,
            chunks: body.chunks(64).map(Bytes::copy_from_slice).collect(),
            held: web.held.clone(),
        }))
    }
}

#[derive(Default)]
struct Settings(Mutex<[bool; 2]>);

impl AutoUpdateSettings for Settings {
    fn auto_update(&self, runtime: Runtime) -> Result<bool, StateError> {
        Ok(self.0.lock().unwrap()[runtime as usize])
    }
    fn set_auto_update(&self, runtime: Runtime, enabled: bool) -> Result<(), StateError> {
        self.0.lock().unwrap()[runtime as usize] = enabled;
        Ok(())
    }
}

struct Rig {
    data: TempDir,
    source: FakeSource,
    settings: Arc<Settings>,
}

impl Rig {
    fn new() -> Self {
        Self {
            data: tempfile::tempdir().unwrap(),
            source: FakeSource::default(),
            settings: Arc::default(),
        }
    }
    fn open_on(&self, platform: Platform) -> ScriptRuntimes {
        ScriptRuntimes::open(
            self.data.path(),
            platform,
            Arc::new(self.source.clone()),
            self.settings.clone(),
        )
        .unwrap()
    }
    fn open(&self) -> ScriptRuntimes {
        self.open_on(LINUX)
    }
    // Go 1.27.4, installed.
    async fn installed(&self) -> ScriptRuntimes {
        self.source.serve_go(&[("1.27.4", &go_archive("1.27.4"))]);
        let service = self.open();
        service.install(Runtime::Go, None).unwrap();
        let status = service.settled(Runtime::Go).await;
        assert_eq!(status.installed, Some(version("1.27.4")));
        self.source.asked();
        service
    }
    fn go_dir(&self) -> std::path::PathBuf {
        self.data.path().join("runtimes/go")
    }
}

fn go_status(service: &ScriptRuntimes) -> RuntimeStatus {
    let [_, go] = service.states();
    assert_eq!(go.runtime, Runtime::Go);
    go
}

fn says(service: &ScriptRuntimes) -> String {
    std::fs::read_to_string(service.interpreter(Runtime::Go).unwrap()).unwrap()
}

#[test]
fn a_later_patch_or_build_is_safe_and_a_later_line_is_not() {
    for (installed, candidate, kind) in [
        ("1.27.4", "1.27.4", UpdateKind::NotNewer),
        ("1.27.4", "1.27.3", UpdateKind::NotNewer),
        ("1.27.4", "1.26.12", UpdateKind::NotNewer),
        ("1.27.4", "1.27.5", UpdateKind::Safe),
        ("1.27.9", "1.27.10", UpdateKind::Safe),
        ("1.27.4", "1.28.0", UpdateKind::Unsafe),
        ("1.27.4", "2.27.5", UpdateKind::Unsafe),
        ("3.15.3+20261215", "3.15.3+20270101", UpdateKind::Safe),
        ("3.15.3+20261215", "3.15.4+20270101", UpdateKind::Safe),
        ("3.15.3+20261215", "3.15.2+20270101", UpdateKind::NotNewer),
        ("3.9.25+20261215", "3.10.0+20261215", UpdateKind::Unsafe),
    ] {
        assert_eq!(
            update_kind(version(installed), version(candidate)),
            kind,
            "{installed} to {candidate}"
        );
    }
}

#[test]
fn only_a_stable_version_reads_as_one() {
    for text in ["1.27.5", "3.15.3+20261215"] {
        assert_eq!(version(text).to_string(), text);
    }
    for text in [
        "",
        "1",
        "1.27",
        "1.27.5.1",
        "1.27rc1",
        "3.16.0a3",
        "3.16.0a3+20261215",
        "+1.2.3",
        "1.+2.3",
        "1.2.3+",
        "1.2.3+x",
        "../1.2.3",
        "1.2.99999999999",
    ] {
        assert!(text.parse::<Version>().is_err(), "{text}");
    }
}

#[test]
fn the_go_listing_gives_the_archive_of_this_machine() {
    let archive = go_archive("x");
    let listed = go_releases(
        &go_listing(&[("1.27.5", &archive), ("1.26.12", &archive)]),
        "linux-amd64",
    )
    .unwrap();
    assert_eq!(
        listed.iter().map(|it| it.version).collect::<Vec<_>>(),
        [version("1.26.12"), version("1.27.5")]
    );
    assert_eq!(listed[1].url, go_url("1.27.5"));
    assert_eq!(listed[1].size, Some(archive.len() as u64));
    assert_eq!(listed[1].sha256[..], Sha256::digest(&archive)[..]);

    let one = go_listing(&[("1.27.5", &archive)]);
    assert_eq!(
        go_releases(&one, "linux-arm64"),
        Err(ListingError::NoRelease)
    );
    for malformed in [
        &b"not json"[..],
        b"{}",
        br#"[{"version":"1.27.5","stable":true,"files":[]}]"#,
        br#"[{"version":"go1.27.5","stable":true,"files":[{"filename":"go1.27.5.linux-amd64.tar.gz","sha256":"00","size":1,"kind":"archive"}]}]"#,
    ] {
        assert_eq!(
            go_releases(malformed, "linux-amd64"),
            Err(ListingError::Malformed)
        );
    }
}

#[test]
fn the_python_listing_gives_the_stable_builds_of_this_machine() {
    let digest = "ab".repeat(32);
    let build = "x86_64-unknown-linux-musl";
    let sums: String = [
        "cpython-3.14.11+20261215-x86_64-unknown-linux-musl-install_only_stripped.tar.gz",
        "cpython-3.15.3+20261215-x86_64-unknown-linux-musl-install_only_stripped.tar.gz",
        "cpython-3.15.3+20261215-x86_64-unknown-linux-musl-install_only.tar.gz",
        "cpython-3.15.3+20261215-x86_64_v3-unknown-linux-musl-install_only_stripped.tar.gz",
        "cpython-3.15.3+20261215-x86_64-unknown-linux-gnu-install_only_stripped.tar.gz",
        "cpython-3.16.0a3+20261215-x86_64-unknown-linux-musl-install_only_stripped.tar.gz",
    ]
    .iter()
    .map(|name| format!("{digest}  {name}\n"))
    .collect();
    let listed = python_releases(sums.as_bytes(), 20261215, build).unwrap();
    assert_eq!(
        listed.iter().map(|it| it.version).collect::<Vec<_>>(),
        [version("3.14.11+20261215"), version("3.15.3+20261215")]
    );
    assert_eq!(listed[1].sha256, [0xab; 32]);
    assert_eq!(listed[1].size, None);
    assert_eq!(
        listed[1].url,
        "https://github.com/astral-sh/python-build-standalone/releases/download/20261215/\
         cpython-3.15.3%2B20261215-x86_64-unknown-linux-musl-install_only_stripped.tar.gz"
    );
    // Another release's file, a line of another form, and no text.
    for malformed in [
        sums.replace("+20261215", "+20261214").as_bytes(),
        b"x",
        b"\xff",
    ] {
        assert_eq!(
            python_releases(malformed, 20261215, build),
            Err(ListingError::Malformed)
        );
    }
    assert_eq!(
        python_releases(b"", 20261215, build),
        Err(ListingError::NoRelease)
    );

    assert_eq!(
        python_tag(br#"{"version":1,"tag":"20261215"}"#),
        Ok(20261215)
    );
    assert_eq!(
        python_tag(br#"{"version":2,"tag":"20261215"}"#),
        Err(ListingError::UnknownFormat(2))
    );
    assert_eq!(
        python_tag(br#"{"version":1,"tag":"../1"}"#),
        Err(ListingError::Malformed)
    );
}

#[test]
fn the_c_library_is_musl_where_its_loader_is() {
    for (arch, loader) in [
        (Arch::X86_64, "/lib/ld-musl-x86_64.so.1"),
        (Arch::Aarch64, "/lib/ld-musl-aarch64.so.1"),
        (Arch::Armv7, "/lib/ld-musl-armhf.so.1"),
    ] {
        assert_eq!(
            Libc::detect(arch, |path| path == Path::new(loader)),
            Libc::Musl
        );
        assert_eq!(Libc::detect(arch, |_| false), Libc::Gnu);
    }
}

#[tokio::test]
async fn python_is_offered_in_the_builds_of_this_machines_c_library() {
    let rig = Rig::new();
    rig.source.serve(
        PYTHON_LATEST_URL,
        br#"{"version":1,"tag":"20261215"}"#.to_vec(),
    );
    let digest = "ab".repeat(32);
    let sums: String = [
        ("3.13.18", "x86_64-unknown-linux-musl"),
        ("3.14.11", "x86_64-unknown-linux-gnu"),
        ("3.15.3", "x86_64-unknown-linux-gnu"),
        ("3.12.16", "aarch64-unknown-linux-gnu"),
        ("3.11.18", "armv7-unknown-linux-gnueabihf"),
        ("3.15.3", "armv7-unknown-linux-gnueabi"),
    ]
    .iter()
    .map(|(version, build)| {
        format!("{digest}  cpython-{version}+20261215-{build}-install_only_stripped.tar.gz\n")
    })
    .collect();
    rig.source
        .serve(&format!("{PYTHON_RELEASE}/SHA256SUMS"), sums.into_bytes());
    let offered = async |arch, libc| {
        let service = rig.open_on(Platform::Linux(arch, libc));
        service.request_check(Some(Runtime::Python)).unwrap();
        let status = service.checked(Runtime::Python).await;
        (status.offered, status.check_error)
    };
    for (arch, libc, versions) in [
        (Arch::X86_64, Libc::Musl, &["3.13.18"][..]),
        (Arch::X86_64, Libc::Gnu, &["3.15.3", "3.14.11"]),
        (Arch::Aarch64, Libc::Gnu, &["3.12.16"]),
        (Arch::Armv7, Libc::Gnu, &["3.11.18"]),
    ] {
        let versions: Vec<_> = versions
            .iter()
            .map(|it| version(&format!("{it}+20261215")))
            .collect();
        assert_eq!(
            offered(arch, libc).await,
            (versions, None),
            "{arch:?} {libc:?}"
        );
    }
    // The listing decides whether there is one.
    assert_eq!(
        offered(Arch::Aarch64, Libc::Musl).await,
        (Vec::new(), Some(ListingError::NoRelease))
    );
}

fn unpacked(entries: &[(&str, EntryType, &str)], bounds: Bounds) -> Result<TempDir, InstallError> {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("archive");
    std::fs::write(&archive, tar_gz(entries)).unwrap();
    std::fs::create_dir(dir.path().join("tree")).unwrap();
    unpack(&archive, &dir.path().join("tree"), "go", bounds).map(|()| dir)
}

#[test]
fn an_archive_that_reaches_outside_its_folder_is_refused() {
    use EntryType::{Directory, Link, Regular, Symlink};
    let refused = |entries: &[(&str, EntryType, &str)]| match unpacked(entries, Bounds::default()) {
        Err(InstallError::ArchiveUnsafe(fault)) => fault,
        other => panic!("{entries:?}: {other:?}"),
    };
    for path in ["/etc/x", "go/../x", "../x", "x", "other/x"] {
        assert_eq!(refused(&[(path, Regular, "")]), ArchiveFault::PathEscapes);
    }
    for links in [
        &[("go/a", Symlink, "/etc")][..],
        &[("go/a", Symlink, "..")],
        &[("go/a/b", Symlink, "../../x")],
        // Each stays inside by its text alone; together they do not.
        &[("go/a/b", Symlink, ".."), ("go/c", Symlink, "a/b/../x")],
        &[("go/a", Symlink, "b"), ("go/b", Symlink, "a")],
        &[("go/a", Link, "go/missing")],
    ] {
        assert_eq!(refused(links), ArchiveFault::LinkEscapes, "{links:?}");
    }
    assert_eq!(
        refused(&[("go/a", Link, "/etc/passwd")]),
        ArchiveFault::PathEscapes
    );
    for twice in [
        &[("go/a", Regular, "1"), ("go/a", Regular, "2")][..],
        &[("go/a", Symlink, "b"), ("go/a", Symlink, "c")],
        &[("go/a", Regular, "1"), ("go/a", Symlink, "b")],
        &[("go/a", Regular, "1"), ("go/a/b", Regular, "2")],
        // Never written through the link.
        &[("go/a", Symlink, "b"), ("go/a/x", Regular, "2")],
    ] {
        assert_eq!(refused(twice), ArchiveFault::DuplicatePath, "{twice:?}");
    }
    assert_eq!(
        refused(&[("go/a", EntryType::Fifo, "")]),
        ArchiveFault::EntryKind
    );
    assert!(unpacked(&[("go/a", Directory, "")], Bounds::default()).is_ok());
}

#[test]
fn an_archive_past_its_bounds_is_refused() {
    let entries = [
        ("go/a", EntryType::Regular, "12"),
        ("go/b", EntryType::Regular, "34"),
    ];
    let bounds = |entries, bytes| Bounds {
        entries,
        bytes,
        ..Bounds::default()
    };
    assert!(unpacked(&entries, bounds(2, 4)).is_ok());
    assert_eq!(
        unpacked(&entries, bounds(1, 4)).unwrap_err(),
        InstallError::ArchiveUnsafe(ArchiveFault::TooManyEntries)
    );
    assert_eq!(
        unpacked(&entries, bounds(2, 3)).unwrap_err(),
        InstallError::ArchiveUnsafe(ArchiveFault::TooLarge)
    );
}

// A long name is a member of its own, read whole before the one it names.
#[test]
fn a_long_name_counts_against_what_is_held_in_memory() {
    let long = format!("go/{}", "a".repeat(200));
    let mut archive = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
    let mut header = Header::new_gnu();
    header.set_mode(0o644);
    header.set_size(8 * 1024);
    archive
        .append_data(&mut header, &long, &[7; 8 * 1024][..])
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let packed = dir.path().join("archive");
    std::fs::write(&packed, archive.into_inner().unwrap().finish().unwrap()).unwrap();
    let unpacked = |headers| {
        let tree = dir.path().join(format!("tree-{headers}"));
        std::fs::create_dir(&tree).unwrap();
        let bounds = Bounds {
            headers,
            ..Bounds::default()
        };
        unpack(&packed, &tree, "go", bounds)
            .map(|()| std::fs::read(tree.join("a".repeat(200))).unwrap())
    };
    // The name's header, the name, the file's header and the two blocks of
    // zeros at the end. The file's own bytes are bounded by themselves.
    assert_eq!(unpacked(5 * 512).unwrap(), [7; 8 * 1024]);
    assert_eq!(
        unpacked(512 + 100).unwrap_err(),
        InstallError::ArchiveUnsafe(ArchiveFault::TooLarge)
    );
}

#[cfg(unix)]
#[test]
fn files_links_and_their_modes_are_unpacked() {
    use std::os::unix::fs::PermissionsExt;
    let dir = unpacked(
        &[
            // A link may come before what it leads to.
            ("go/bin/python3", EntryType::Symlink, "python3.15"),
            ("go/bin/python3.15", EntryType::Regular, "run"),
            ("go/same", EntryType::Link, "go/bin/python3.15"),
            ("go/up/back", EntryType::Symlink, "../bin"),
        ],
        Bounds::default(),
    )
    .unwrap();
    let tree = dir.path().join("tree");
    for path in ["bin/python3", "same", "up/back/python3"] {
        assert_eq!(std::fs::read_to_string(tree.join(path)).unwrap(), "run");
    }
    let mode = std::fs::metadata(tree.join("bin/python3.15"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o100, 0o100);
}

#[tokio::test]
async fn an_install_takes_the_newest_version_and_is_found_again_after_a_restart() {
    let rig = Rig::new();
    rig.source.serve_go(&[
        ("1.27.5", &go_archive("new")),
        ("1.26.12", &go_archive("old")),
    ]);
    let service = rig.open();
    assert_eq!(go_status(&service).state, RuntimeState::NotInstalled);
    assert_eq!(service.interpreter(Runtime::Go), None);

    service.install(Runtime::Go, None).unwrap();
    assert!(matches!(
        service.install(Runtime::Go, None),
        Err(RuntimeRefusal::Busy)
    ));
    let status = service.settled(Runtime::Go).await;
    let installed = RuntimeState::Installed {
        version: version("1.27.5"),
    };
    assert_eq!(status.state, installed);
    assert!(status.checked_at.is_some());
    assert_eq!(
        (status.available_safe, status.available_unsafe),
        (None, None)
    );
    assert_eq!(rig.source.asked(), [GO_LISTING_URL, &go_url("1.27.5")]);
    let interpreter = service.interpreter(Runtime::Go).unwrap();
    assert!(interpreter.ends_with("runtimes/go/1.27.5/bin/go"));
    assert_eq!(says(&service), "new");
    assert!(matches!(
        service.install(Runtime::Go, None),
        Err(RuntimeRefusal::AlreadyInstalled)
    ));

    let restarted = rig.open();
    assert_eq!(go_status(&restarted).state, installed);
    assert_eq!(restarted.interpreter(Runtime::Go), Some(interpreter));
}

#[tokio::test]
async fn an_install_shows_what_it_has_received() {
    let rig = Rig::new();
    let archive = go_archive("x");
    rig.source.serve_go(&[("1.27.5", &archive)]);
    let held = Arc::new(Semaphore::new(1));
    rig.source.0.lock().unwrap().held = Some(held.clone());
    let service = rig.open();
    service.install(Runtime::Go, None).unwrap();
    let total = archive.len() as u64;
    let mut seen = service.watch();
    seen.wait_for(|_| {
        go_status(&service).state
            == RuntimeState::Installing {
                received: 64,
                total,
            }
    })
    .await
    .unwrap();
    assert!(matches!(
        service.remove(Runtime::Go).await,
        Err(RuntimeRefusal::Busy)
    ));
    held.add_permits(1000);
    assert!(service.settled(Runtime::Go).await.installed.is_some());
}

#[tokio::test]
async fn an_archive_other_than_the_listed_one_is_never_installed() {
    let good = go_archive("good");
    let failed = async |rig: &Rig| {
        let service = rig.open();
        service.install(Runtime::Go, None).unwrap();
        let status = service.settled(Runtime::Go).await;
        assert_eq!(status.installed, None);
        assert_eq!(service.interpreter(Runtime::Go), None);
        assert!(!rig.go_dir().exists());
        match status.state {
            RuntimeState::Failed(error) => error,
            other => panic!("{other:?}"),
        }
    };
    let expected = good.len() as u64;

    let rig = Rig::new();
    rig.source.serve_go(&[("1.27.5", &good)]);
    let mut changed = good.clone();
    changed[20] ^= 1;
    rig.source.serve(&go_url("1.27.5"), changed);
    assert_eq!(failed(&rig).await, InstallError::HashMismatch);

    // Refused on the length stated, before any of the body is read.
    rig.source.0.lock().unwrap().declared = Some(expected + 1);
    rig.source.0.lock().unwrap().held = Some(Arc::new(Semaphore::new(0)));
    assert_eq!(
        failed(&rig).await,
        InstallError::LengthMismatch {
            expected,
            received: expected + 1
        }
    );
    rig.source.0.lock().unwrap().declared = None;
    rig.source.0.lock().unwrap().held = None;

    rig.source.serve(&go_url("1.27.5"), good[..10].to_vec());
    assert_eq!(
        failed(&rig).await,
        InstallError::LengthMismatch {
            expected,
            received: 10
        }
    );
    // Stopped at the chunk that passes the size.
    rig.source
        .serve(&go_url("1.27.5"), [&good[..], &[0; 4096]].concat());
    assert!(matches!(
        failed(&rig).await,
        InstallError::LengthMismatch { received, .. } if received <= expected + 64
    ));

    rig.source
        .0
        .lock()
        .unwrap()
        .bodies
        .remove(&go_url("1.27.5"));
    assert_eq!(
        failed(&rig).await,
        InstallError::Fetch(FetchError::Status(404))
    );
    rig.source.serve(GO_LISTING_URL, b"<html>".to_vec());
    assert_eq!(
        failed(&rig).await,
        InstallError::Listing(ListingError::Malformed)
    );
}

#[tokio::test]
async fn an_archive_without_an_interpreter_is_never_installed() {
    let rig = Rig::new();
    let archive = tar_gz(&[("go/VERSION", EntryType::Regular, "x")]);
    rig.source.serve_go(&[("1.27.5", &archive)]);
    let service = rig.open();
    service.install(Runtime::Go, None).unwrap();
    assert_eq!(
        service.settled(Runtime::Go).await.state,
        RuntimeState::Failed(InstallError::ArchiveUnsafe(ArchiveFault::NoInterpreter))
    );
    assert!(!rig.go_dir().exists());
}

#[tokio::test]
async fn a_version_that_was_never_put_in_use_is_not_installed() {
    let rig = Rig::new();
    let dir = rig.go_dir().join("1.27.5/bin");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("go"), "half").unwrap();
    let left = rig.data.path().join("runtimes/.partial/go/left");
    std::fs::create_dir_all(&left).unwrap();

    rig.source.serve_go(&[("1.27.5", &go_archive("whole"))]);
    let service = rig.open();
    assert_eq!(go_status(&service).state, RuntimeState::NotInstalled);
    assert!(!rig.go_dir().join("1.27.5").exists());
    service.install(Runtime::Go, None).unwrap();
    assert!(service.settled(Runtime::Go).await.installed.is_some());
    assert_eq!(says(&service), "whole");
    assert!(!left.exists());
}

#[tokio::test]
async fn a_removed_toolchain_is_out_of_use_at_once_and_deleted_at_the_next_start() {
    let rig = Rig::new();
    let service = rig.installed().await;
    let interpreter = service.interpreter(Runtime::Go).unwrap();
    let beside = [
        rig.data.path().join("weaver.db"),
        rig.data.path().join("runtimes/python"),
    ];
    for path in &beside {
        std::fs::write(path, "kept").unwrap();
    }
    service.remove(Runtime::Go).await.unwrap();
    assert_eq!(go_status(&service).state, RuntimeState::NotInstalled);
    assert_eq!(service.interpreter(Runtime::Go), None);
    assert!(!rig.go_dir().join("current").exists());
    // A script that runs keeps its interpreter.
    assert!(interpreter.is_file());
    assert!(matches!(
        service.remove(Runtime::Go).await,
        Err(RuntimeRefusal::NotInstalled)
    ));
    assert_eq!(go_status(&rig.open()).state, RuntimeState::NotInstalled);
    assert!(!interpreter.exists());
    assert!(beside.iter().all(|path| path.exists()));
}

// The pointer moves, and the folder it is in cannot be opened to be synced.
#[cfg(unix)]
#[tokio::test]
async fn a_step_that_fails_after_the_pointer_moved_is_seen_as_the_disk_has_it() {
    use std::os::unix::fs::PermissionsExt;
    let rig = Rig::new();
    let service = rig.installed().await;
    let mode = |mode| {
        std::fs::set_permissions(rig.go_dir(), std::fs::Permissions::from_mode(mode)).unwrap();
    };
    mode(0o300);
    // Whoever may read everything is not stopped by it.
    if std::fs::File::open(rig.go_dir()).is_ok() {
        return;
    }
    assert!(matches!(
        service.remove(Runtime::Go).await,
        Err(RuntimeRefusal::Disk(std::io::ErrorKind::PermissionDenied))
    ));
    assert_eq!(go_status(&service).state, RuntimeState::NotInstalled);
    assert_eq!(service.interpreter(Runtime::Go), None);

    service.install(Runtime::Go, None).unwrap();
    let status = service.settled(Runtime::Go).await;
    assert_eq!(
        status.state,
        RuntimeState::Failed(InstallError::Disk(std::io::ErrorKind::PermissionDenied))
    );
    assert_eq!(status.installed, Some(version("1.27.4")));
    assert_eq!(says(&service), "1.27.4");
    mode(0o755);
    assert_eq!(go_status(&rig.open()).installed, status.installed);
}

#[tokio::test]
async fn a_version_held_whole_is_put_in_use_again_without_a_download() {
    let rig = Rig::new();
    let service = rig.installed().await;
    service.remove(Runtime::Go).await.unwrap();
    service.install(Runtime::Go, None).unwrap();
    let status = service.settled(Runtime::Go).await;
    assert_eq!(status.installed, Some(version("1.27.4")));
    assert_eq!(rig.source.asked(), [GO_LISTING_URL]);
    assert_eq!(says(&service), "1.27.4");
    assert_eq!(
        go_status(&rig.open()).installed,
        Some(version("1.27.4")),
        "found again after a restart"
    );

    // One that is not marked whole, or is of another archive, is not trusted.
    for mark in [None, Some("00")] {
        let service = rig.open();
        service.remove(Runtime::Go).await.unwrap();
        let complete = rig.go_dir().join("1.27.4/.complete");
        std::fs::remove_file(&complete).unwrap();
        if let Some(mark) = mark {
            std::fs::write(&complete, mark).unwrap();
        }
        service.install(Runtime::Go, None).unwrap();
        assert!(service.settled(Runtime::Go).await.installed.is_some());
        assert_eq!(rig.source.asked(), [GO_LISTING_URL, &go_url("1.27.4")]);
    }
}

#[tokio::test]
async fn a_check_reports_updates_and_installs_none_unasked() {
    let rig = Rig::new();
    let service = rig.installed().await;
    rig.source.serve_go(&[
        ("1.28.0", &go_archive("1.28.0")),
        ("1.27.5", &go_archive("1.27.5")),
    ]);
    service.check().await;
    let status = go_status(&service);
    assert_eq!(
        status.state,
        RuntimeState::Installed {
            version: version("1.27.4")
        }
    );
    assert_eq!(status.available_safe, Some(version("1.27.5")));
    assert_eq!(status.available_unsafe, Some(version("1.28.0")));
    // Python is not installed: nobody is asked for it.
    assert_eq!(rig.source.asked(), [GO_LISTING_URL]);

    // What was reported stands when a later check fails.
    rig.source.serve(GO_LISTING_URL, b"[".to_vec());
    service.check().await;
    let status = go_status(&service);
    assert_eq!(status.check_error, Some(ListingError::Malformed));
    assert_eq!(status.available_safe, Some(version("1.27.5")));
}

#[tokio::test]
async fn nothing_is_asked_while_nothing_is_installed() {
    let rig = Rig::new();
    rig.open().check().await;
    assert!(rig.source.asked().is_empty());
}

#[tokio::test]
async fn only_a_reported_version_is_upgraded_to_and_the_old_one_stays_until_a_restart() {
    let rig = Rig::new();
    let service = rig.installed().await;
    let before = service.interpreter(Runtime::Go).unwrap();
    assert!(matches!(
        service.upgrade(Runtime::Go, version("1.28.0")),
        Err(RuntimeRefusal::NotReported(_))
    ));
    rig.source.serve_go(&[("1.28.0", &go_archive("1.28.0"))]);
    service.check().await;
    for unreported in ["1.27.4", "1.27.5"] {
        assert!(matches!(
            service.upgrade(Runtime::Go, version(unreported)),
            Err(RuntimeRefusal::NotReported(_))
        ));
    }
    service.upgrade(Runtime::Go, version("1.28.0")).unwrap();
    let status = service.settled(Runtime::Go).await;
    assert_eq!(status.installed, Some(version("1.28.0")));
    assert_eq!(status.available_unsafe, None);
    assert_eq!(says(&service), "1.28.0");
    // A script that runs keeps its interpreter.
    assert!(before.is_file());

    let restarted = rig.open();
    assert_eq!(go_status(&restarted).installed, Some(version("1.28.0")));
    assert!(!before.exists());
    assert_eq!(says(&restarted), "1.28.0");
}

#[tokio::test]
async fn a_failed_upgrade_leaves_the_installed_version_in_use() {
    let rig = Rig::new();
    let service = rig.installed().await;
    rig.source.serve_go(&[("1.27.5", &go_archive("1.27.5"))]);
    rig.source.serve(&go_url("1.27.5"), go_archive("other!"));
    service.check().await;
    service.upgrade(Runtime::Go, version("1.27.5")).unwrap();
    let status = service.settled(Runtime::Go).await;
    assert!(matches!(status.state, RuntimeState::Failed(_)));
    assert_eq!(status.installed, Some(version("1.27.4")));
    assert_eq!(status.available_safe, Some(version("1.27.5")));
    assert_eq!(says(&service), "1.27.4");
}

#[tokio::test]
async fn auto_update_installs_a_safe_version_and_never_an_unsafe_one() {
    let rig = Rig::new();
    let service = rig.installed().await;
    service.set_auto_update(Runtime::Go, true).await.unwrap();
    rig.source.serve_go(&[("1.28.0", &go_archive("1.28.0"))]);
    service.check().await;
    let status = service.settled(Runtime::Go).await;
    assert_eq!(status.installed, Some(version("1.27.4")));
    assert_eq!(status.available_unsafe, Some(version("1.28.0")));

    rig.source.serve_go(&[
        ("1.28.0", &go_archive("1.28.0")),
        ("1.27.5", &go_archive("1.27.5")),
    ]);
    service.check().await;
    let status = service.settled(Runtime::Go).await;
    assert_eq!(status.installed, Some(version("1.27.5")));
    assert_eq!(status.available_safe, None);
    assert_eq!(status.available_unsafe, Some(version("1.28.0")));

    // Kept across a restart.
    assert!(go_status(&rig.open()).auto_update);
}

#[tokio::test]
async fn turning_auto_update_on_takes_a_safe_version_already_reported() {
    let rig = Rig::new();
    let service = rig.installed().await;
    rig.source.serve_go(&[("1.27.5", &go_archive("1.27.5"))]);
    service.check().await;
    assert_eq!(go_status(&service).available_safe, Some(version("1.27.5")));
    service.set_auto_update(Runtime::Go, true).await.unwrap();
    let status = service.settled(Runtime::Go).await;
    assert_eq!(status.installed, Some(version("1.27.5")));
}

const PYTHON_RELEASE: &str =
    "https://github.com/astral-sh/python-build-standalone/releases/download/20261215";

fn python_archive(says: &str) -> Vec<u8> {
    tar_gz(&[("python/bin/python3", EntryType::Regular, says)])
}

impl FakeSource {
    // Every version is given as built on 2026-12-15.
    fn serve_python(&self, versions: &[&str]) {
        self.serve(
            PYTHON_LATEST_URL,
            br#"{"version":1,"tag":"20261215","asset_url_prefix":"https://elsewhere.invalid"}"#
                .to_vec(),
        );
        let mut sums = String::new();
        for version in versions {
            let archive = python_archive(version);
            let name = format!(
                "cpython-{version}+20261215-x86_64-unknown-linux-musl-install_only_stripped.tar.gz"
            );
            sums += &format!("{}  {name}\n", hex::encode(Sha256::digest(&archive)));
            self.serve(
                &format!("{PYTHON_RELEASE}/{}", name.replace('+', "%2B")),
                archive,
            );
        }
        self.serve(&format!("{PYTHON_RELEASE}/SHA256SUMS"), sums.into_bytes());
    }
}

fn line(text: &str) -> Line {
    text.parse().unwrap()
}

fn python_status(service: &ScriptRuntimes) -> RuntimeStatus {
    let [python, _] = service.states();
    python
}

#[test]
fn a_line_is_two_numbers_in_their_order() {
    assert_eq!(line("3.15").to_string(), "3.15");
    assert_eq!(version("3.15.3+20261215").line(), line("3.15"));
    assert!(line("3.9") < line("3.10"));
    assert!(line("3.15") < line("4.0"));
    for text in ["", "3", "3.", ".3", "3.15.3", "3.16a3", "+3.1", "3.-1"] {
        assert!(text.parse::<Line>().is_err(), "{text}");
    }
}

#[tokio::test]
async fn python_is_installed_from_its_latest_release() {
    let rig = Rig::new();
    rig.source.serve_python(&["3.14.11", "3.15.3", "3.16.0a3"]);
    let service = rig.open();
    service.install(Runtime::Python, None).unwrap();
    let status = service.settled(Runtime::Python).await;
    assert_eq!(status.installed, Some(version("3.15.3+20261215")));
    assert!(
        service
            .interpreter(Runtime::Python)
            .unwrap()
            .ends_with(Path::new("python/3.15.3+20261215/bin/python3"))
    );
}

#[tokio::test]
async fn the_lines_on_offer_come_from_a_check_asked_for_and_outlast_a_failed_one() {
    let rig = Rig::new();
    rig.source
        .serve_python(&["3.9.25", "3.15.3", "3.16.0a3", "3.14.11"]);
    let service = rig.open();
    assert!(python_status(&service).offered.is_empty());
    assert!(rig.source.asked().is_empty());

    service.request_check(Some(Runtime::Python)).unwrap();
    assert!(python_status(&service).checking);
    let offered = ["3.15.3", "3.14.11", "3.9.25"].map(|it| version(&format!("{it}+20261215")));
    assert_eq!(service.checked(Runtime::Python).await.offered, offered);

    rig.source.serve(PYTHON_LATEST_URL, Vec::new());
    service.request_check(Some(Runtime::Python)).unwrap();
    let status = service.checked(Runtime::Python).await;
    assert_eq!(status.check_error, Some(ListingError::Malformed));
    assert_eq!(status.offered, offered);
}

#[tokio::test]
async fn an_older_line_is_installed_and_stays_on_its_line() {
    let rig = Rig::new();
    rig.source.serve_python(&["3.14.11", "3.15.3"]);
    let service = rig.open();
    service
        .install(Runtime::Python, Some(line("3.14")))
        .unwrap();
    let status = service.settled(Runtime::Python).await;
    assert_eq!(status.installed, Some(version("3.14.11+20261215")));
    assert_eq!(status.available_safe, None);
    assert_eq!(status.available_unsafe, Some(version("3.15.3+20261215")));

    service
        .set_auto_update(Runtime::Python, true)
        .await
        .unwrap();
    rig.source.serve_python(&["3.14.12", "3.15.4"]);
    service.check().await;
    let status = service.settled(Runtime::Python).await;
    assert_eq!(status.installed, Some(version("3.14.12+20261215")));
    assert_eq!(status.available_unsafe, Some(version("3.15.4+20261215")));
}

#[tokio::test]
async fn an_older_go_line_is_installed_kept_current_and_told_when_it_leaves_the_listing() {
    let rig = Rig::new();
    let archive = go_archive("it");
    let serve = |versions: [&str; 2]| {
        rig.source
            .serve_go(&versions.map(|version| (version, archive.as_slice())));
    };
    serve(["1.25.4", "1.24.9"]);
    let service = rig.open();
    service.request_check(Some(Runtime::Go)).unwrap();
    let status = service.checked(Runtime::Go).await;
    assert_eq!(status.offered, [version("1.25.4"), version("1.24.9")]);
    assert_eq!(status.line, None);

    let gone = line("1.23");
    assert!(matches!(
        service.install(Runtime::Go, Some(gone)),
        Err(RuntimeRefusal::LineNotOffered(refused)) if refused == gone
    ));
    service.install(Runtime::Go, Some(line("1.24"))).unwrap();
    let status = service.settled(Runtime::Go).await;
    assert_eq!(status.installed, Some(version("1.24.9")));
    assert_eq!(status.line, Some(LineStatus::Listed));
    assert_eq!(status.available_safe, None);
    assert_eq!(status.available_unsafe, Some(version("1.25.4")));

    service.set_auto_update(Runtime::Go, true).await.unwrap();
    serve(["1.25.5", "1.24.10"]);
    service.check().await;
    let status = service.settled(Runtime::Go).await;
    assert_eq!(status.installed, Some(version("1.24.10")));
    assert_eq!(status.available_unsafe, Some(version("1.25.5")));

    serve(["1.26.0", "1.25.6"]);
    service.check().await;
    let status = service.settled(Runtime::Go).await;
    assert_eq!(status.installed, Some(version("1.24.10")));
    assert_eq!(status.line, Some(LineStatus::NoLongerListed));
    assert_eq!(status.available_safe, None);
    assert_eq!(status.available_unsafe, Some(version("1.26.0")));
    assert_eq!(status.check_error, None);
    assert_eq!(
        rig.open().states()[1].line,
        Some(LineStatus::Unchecked),
        "a new start has read no listing"
    );
}

#[tokio::test]
async fn a_line_that_is_not_offered_is_refused() {
    let rig = Rig::new();
    let service = rig.open();
    // Before any listing is held, the one asked for tells.
    rig.source.serve_python(&["3.15.3"]);
    let old = line("3.8");
    service.install(Runtime::Python, Some(old)).unwrap();
    assert_eq!(
        service.settled(Runtime::Python).await.state,
        RuntimeState::Failed(InstallError::Listing(ListingError::LineNotListed(old)))
    );
    assert!(matches!(
        service.install(Runtime::Python, Some(old)),
        Err(RuntimeRefusal::LineNotOffered(refused)) if refused == old
    ));
}

#[tokio::test]
async fn a_machine_without_a_build_is_offered_none() {
    let rig = Rig::new();
    for (platform, python, go) in [
        (
            Platform::NotLinux,
            RuntimeState::Unsupported,
            RuntimeState::Unsupported,
        ),
        (
            Platform::NotContainer,
            RuntimeState::Unsupported,
            RuntimeState::Unsupported,
        ),
        (
            Platform::OtherLinux,
            RuntimeState::Unavailable,
            RuntimeState::Unavailable,
        ),
        (
            Platform::Linux(Arch::Armv7, Libc::Musl),
            RuntimeState::Unavailable,
            RuntimeState::NotInstalled,
        ),
    ] {
        let service = rig.open_on(platform);
        assert_eq!(service.states().map(|status| status.state), [python, go]);
        let refused = service.install(Runtime::Python, None).unwrap_err();
        match platform {
            Platform::NotLinux => assert!(matches!(refused, RuntimeRefusal::Unsupported)),
            Platform::NotContainer => {
                assert!(matches!(refused, RuntimeRefusal::NotInContainer));
                assert!(!refused.to_string().contains("Linux"));
            }
            Platform::OtherLinux | Platform::Linux(..) => {
                assert!(matches!(refused, RuntimeRefusal::Unavailable));
            }
        }
    }
    assert!(rig.source.asked().is_empty());
}
