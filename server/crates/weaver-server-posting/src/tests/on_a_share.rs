// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Jobs whose folder is on a share, against the same jobs on this machine.

use weaver_posting::{EntryKind, SourceFiles, StagingFiles};
use weaver_server_disk::scratch::SPARE_DIR;
use weaver_server_disk::store::test_shares::TestShare;
use weaver_server_disk::store::{Disk, NamePolicy, OpenMode, SharePath};
use weaver_server_posting_store::UploadErrorCode;

use super::*;
use crate::sources::{JobFolder, StagingFolder};

const ROOM: u64 = 64 * 1024 * 1024;
const RESERVE: u64 = 1 << 20;

fn write(at: &Location, bytes: &[u8]) {
    let disk = Disk::local();
    disk.create_dir_all_blocking(&at.parent().unwrap()).unwrap();
    let file = disk.open_blocking(at, OpenMode::Replace).unwrap();
    file.write_all_at(0, bytes).unwrap();
}

fn text(at: &Location) -> PathBuf {
    PathBuf::from(at.to_string())
}

// What `inputs` writes, with an empty file and an empty folder: a job's
// folder, and its one input.
fn fixture(base: &Location) -> CreateRequest {
    let show = base.join("show");
    write(&show.join("a.bin"), &bytes(200_000, 1));
    write(&show.join("b.bin"), &bytes(150_000, 2));
    write(&show.join("empty.txt"), b"");
    Disk::local()
        .create_dir_all_blocking(&show.join("extras"))
        .unwrap();
    request(&text(base), &[text(&show)])
}

fn direct(recovery: RecoverySetting) -> PostingSettings {
    PostingSettings {
        recovery: Some(recovery),
        ..PostingSettings::default()
    }
}

fn sevenz(recovery: RecoverySetting) -> PostingSettings {
    PostingSettings {
        packaging: Some(PackagingSetting::SevenZ),
        ..direct(recovery)
    }
}

// The NZB and every article of the job `overrides` make of `job`.
async fn posted(
    job: &CreateRequest,
    overrides: PostingSettings,
) -> (Vec<u8>, BTreeMap<String, Vec<u8>>) {
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let job = service
        .create(CreateRequest {
            overrides,
            ..job.clone()
        })
        .await
        .unwrap();
    let row = wait_status(&service, job.id, UploadStatus::Posted).await;
    let nzb = read_nzb(&row);
    no_repeats(&server.posted());
    assert!(!staged(&instance, job.id));
    service.shutdown().await;
    (nzb, server.bodies())
}

// The job of the fixture on a share posts what the same job on this machine
// does: the same NZB, and the same articles byte for byte. Nothing on the
// share changes.
async fn posts_the_same(overrides: PostingSettings) {
    let share = TestShare::installed(ROOM);
    let here = temp();
    let local = fixture(&Location::local(here.path().join("complete")));
    let remote = fixture(&share.root().join("complete"));
    let before = share.everything();

    let (local_nzb, local_articles) = posted(&local, overrides.clone()).await;
    let (nzb, articles) = posted(&remote, overrides).await;
    assert_eq!(articles.len(), segments(&nzb));
    assert_eq!(
        String::from_utf8(nzb).unwrap(),
        String::from_utf8(local_nzb).unwrap()
    );
    assert!(articles == local_articles, "the articles differ");
    assert_eq!(share.everything(), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_direct_job_posts_what_a_local_one_does() {
    posts_the_same(direct(RecoverySetting::None)).await;
}

// With the recovery a job has when nothing is said: a PAR2 set, made from
// the files where they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_direct_job_with_the_default_recovery_posts_what_a_local_one_does() {
    posts_the_same(PostingSettings::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_direct_job_with_both_sets_posts_what_a_local_one_does() {
    posts_the_same(direct(RecoverySetting::Par2AndPar3)).await;
}

// The PAR2 and the PAR3 set over files on a share are the sets over the same
// files on this machine, byte for byte.
#[test]
fn both_sets_over_a_share_are_the_ones_over_local_files() {
    use weaver_posting::recovery::{Par2Request, Par3Request, create_par2, create_par3};
    use weaver_posting::{
        IdentityPlan, JobSeed, JobSettings, Obfuscation, PostCancel, Recovery, plan_job,
    };

    let share = TestShare::installed(ROOM);
    let here = temp();
    let made = |base: Location| {
        fixture(&base);
        let source: Arc<dyn SourceFiles> = Arc::new(JobFolder::new(&text(&base)));
        let identity = IdentityPlan {
            seed: JobSeed([9; 32]),
            obfuscation: Obfuscation::None,
            from: "poster <poster@example.invalid>".into(),
            domain: Some("example.invalid".into()),
        };
        let mut settings = JobSettings::new(identity, vec!["alt.binaries.test".into()], 0, 1);
        settings.recovery = Recovery::Par2AndPar3;
        let plan = plan_job("show", source.as_ref(), &["show".into()], settings).unwrap();
        let staging = temp();
        let mut files = create_par2(
            &plan.files,
            &Par2Request {
                source: &source,
                staging: &StagingFolder::new(staging.path()),
                stem: "show",
                shape: plan.par2.as_ref().unwrap(),
                memory_limit: 16 * 1024 * 1024,
                progress: None,
            },
            &PostCancel::default(),
            &mut |_| {},
        )
        .unwrap();
        assert!(files.len() > 1 && files[0].par2_blake3_pin.is_some());
        let par3 = create_par3(
            &plan.files,
            &plan.empty_files,
            &plan.empty_paths,
            &plan.empty_dirs,
            &Par3Request {
                source: &source,
                staging: &StagingFolder::new(staging.path()),
                stem: "show",
                shape: plan.par3.as_ref().unwrap(),
                memory_limit: 256 * 1024 * 1024,
                progress: None,
            },
            &PostCancel::default(),
            &mut |_| {},
        )
        .unwrap();
        assert!(par3.len() > 1);
        files.extend(par3);
        let bytes = |name: &str| std::fs::read(staging.path().join(name)).unwrap();
        files
            .into_iter()
            .map(|file| (bytes(&file.name), file))
            .collect::<Vec<_>>()
    };
    let local = made(Location::local(here.path().join("complete")));
    let remote = made(share.root().join("complete"));
    assert!(remote == local, "the sets differ");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sevenz_job_with_both_sets_posts_what_a_local_one_does() {
    posts_the_same(sevenz(RecoverySetting::Par2AndPar3)).await;
}

// Paused with articles still to send, a job on a share resumes to the NZB
// an uninterrupted one gives and posts nothing twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_job_resumes_from_the_share() {
    let share = TestShare::installed(ROOM);
    let job = fixture(&share.root().join("complete"));
    for overrides in [
        direct(RecoverySetting::None),
        direct(RecoverySetting::Par2AndPar3),
        sevenz(RecoverySetting::Par2AndPar3),
    ] {
        let (reference, articles) = posted(&job, overrides.clone()).await;

        let server = Arc::new(Server::start());
        server.hold_at(3);
        let instance = Instance::new(memory_db(), Some(server.client()));
        let service = instance.start(true).await;
        let job = service
            .create(CreateRequest {
                overrides,
                ..job.clone()
            })
            .await
            .unwrap();
        wait_holding(&server).await;
        service.pause(job.id).await.unwrap();
        server.open();
        wait_status(&service, job.id, UploadStatus::Paused).await;
        assert!(server.posted().len() < articles.len());

        service.resume(job.id).await.unwrap();
        let row = wait_status(&service, job.id, UploadStatus::Posted).await;
        assert_eq!(read_nzb(&row), reference);
        no_repeats(&server.posted());
        assert!(server.bodies() == articles, "the articles differ");
        service.shutdown().await;
    }
}

// The end of a job in `base` whose file `change` touches after the job was
// planned and before it runs.
async fn changed(
    base: &Location,
    change: fn(&Location),
) -> (Option<UploadErrorCode>, Option<String>) {
    let server = Arc::new(Server::start());
    server.hold_at(1);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let service = instance.start(true).await;
    let first = fixture(&base.join("first"));
    let second = fixture(&base.join("second"));
    let none = direct(RecoverySetting::None);
    let first = service
        .create(CreateRequest {
            overrides: none.clone(),
            ..first
        })
        .await
        .unwrap();
    wait_holding(&server).await;
    let second = service
        .create(CreateRequest {
            overrides: none,
            ..second
        })
        .await
        .unwrap();
    change(&base.join("second").join("show").join("b.bin"));
    server.open();
    wait_status(&service, first.id, UploadStatus::Posted).await;
    let sent = server.posted().len();
    let row = wait_status(&service, second.id, UploadStatus::Failed).await;
    assert_eq!(server.posted().len(), sent);
    service.shutdown().await;
    (row.error_code, row.error_text)
}

// A file grown, or gone with a folder in its place, between the plan and
// the run fails the job as it does on this machine, with nothing posted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_changed_after_the_plan_is_refused_as_a_local_one_is() {
    let share = TestShare::installed(ROOM);
    let grown: fn(&Location) = |at| write(at, &bytes(150_001, 3));
    let folder: fn(&Location) = |at| {
        let disk = Disk::local();
        disk.remove_file_blocking(at).unwrap();
        disk.create_dir_blocking(at).unwrap();
    };
    for (name, change) in [("grown", grown), ("folder", folder)] {
        let here = temp();
        let local = changed(&Location::local(here.path()), change).await;
        let remote = changed(&share.root().join(name), change).await;
        assert!(local.0.is_some() && local.1.is_some(), "{local:?}");
        assert_eq!(remote, local, "{name}");
    }
}

// What a walk refuses is named whole: by its path on this machine, or by
// its text on the share. A link below the folder is refused, at the end of
// an input or on the way to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_plan_names_the_entry_whole() {
    let share = TestShare::installed(ROOM);
    let instance = Instance::new(memory_db(), None);
    let service = instance.start(true).await;
    let refusal = async |base: &Location, input: &str| {
        let job = request(&text(base), &[text(&base.join(input))]);
        service.plan(job).await.err().unwrap().to_string()
    };

    let base = share.root().join("complete");
    fixture(&base);
    let named = |path: &str| SharePath::parse(path, NamePolicy::Refuse).unwrap();
    assert!(
        share
            .memory()
            .add_link(&named("complete/show/link"), &named("complete/show/extras"))
    );
    for input in ["show", "show/link", "show/link/below"] {
        assert!(
            refusal(&base, input)
                .await
                .contains("/smb/nas/Media/complete/show/link is a symbolic link"),
            "{input}"
        );
    }
    assert!(
        refusal(&base, "gone")
            .await
            .contains("/smb/nas/Media/complete/gone: ")
    );

    #[cfg(unix)]
    {
        let here = temp();
        let base = Location::local(here.path());
        fixture(&base);
        std::os::unix::fs::symlink("extras", here.path().join("show/link")).unwrap();
        let link = here.path().join("show/link");
        let expected = format!("{} is a symbolic link", link.display());
        assert!(refusal(&base, "show").await.contains(&expected));
        let gone = format!("{}: ", here.path().join("gone").display());
        assert!(refusal(&base, "gone").await.contains(&gone));
    }
}

// The names of a job looked at together answer as each would alone, and
// the folder more than one is in is listed once: a file gone after that is
// still as it was listed.
#[test]
fn names_in_one_folder_are_looked_at_in_one_listing() {
    let share = TestShare::installed(ROOM);
    let base = share.root().join("complete");
    fixture(&base);
    let folder = JobFolder::new(&text(&base));
    let names = [
        "show/a.bin",
        "show/gone",
        "show/extras",
        "show/b.bin",
        "show",
    ]
    .map(Path::new);
    let told = |entry: std::io::Result<weaver_posting::Entry>| {
        entry
            .map(|entry| (entry.kind, entry.len, entry.modified))
            .map_err(|error| error.kind())
    };
    let alone = names.map(|name| told(folder.look(name)));

    let mut looks = folder.look_many(&names);
    assert_eq!(told(looks.next().unwrap()), alone[0]);
    Disk::local()
        .remove_file_blocking(&base.join("show").join("b.bin"))
        .unwrap();
    let rest: Vec<_> = looks.map(told).collect();
    assert_eq!(rest, alone[1..]);
    assert!(folder.look(Path::new("show/b.bin")).is_err());
}

// Staging moved into place never replaces a file, and a folder is not a
// file to read.
#[test]
fn staging_moves_never_replace_a_file() {
    let dir = temp();
    let staging = StagingFolder::new(dir.path());
    let (from, to) = (Path::new("from"), Path::new("to"));
    std::fs::write(dir.path().join(from), b"new").unwrap();
    std::fs::write(dir.path().join(to), b"old").unwrap();
    assert!(staging.move_new(from, to).is_err());
    assert_eq!(std::fs::read(dir.path().join(to)).unwrap(), b"old");
    staging.remove_file(to).unwrap();
    staging.move_new(from, to).unwrap();
    assert_eq!(std::fs::read(dir.path().join(to)).unwrap(), b"new");
    assert!(!dir.path().join(from).exists());
    assert_eq!(staging.path(to), dir.path().join(to));
    assert!(staging.look(Path::new("")).unwrap().kind == EntryKind::Folder);
}

// Where a job stages: under the intermediate folder on this machine, and
// under the data folder's scratch when that folder is on a share.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staging_stays_on_this_machine_with_the_intermediate_folder_on_a_share() {
    let share = TestShare::installed(ROOM);
    let job = fixture(&share.root().join("complete"));
    let before = share.everything();
    let server = Arc::new(Server::start());
    server.hold_at(1);
    let instance = Instance::new(memory_db(), Some(server.client()));
    let (service, folders) = start_with_folders(&instance).await;
    folders.lock().unwrap().intermediate = text(&share.root().join("intermediate"));

    let first = service
        .create(CreateRequest {
            overrides: sevenz(RecoverySetting::None),
            ..job.clone()
        })
        .await
        .unwrap();
    wait_holding(&server).await;
    let staging = instance
        .data()
        .join(SPARE_DIR)
        .join("posting")
        .join(first.id.to_string());
    let held = row(&service, first.id).await.unwrap();
    assert_eq!(held.staging_dir.as_deref(), staging.to_str());
    assert!(staging.join("show.7z").is_file());

    // The folder it recorded is its own, whatever the setting says now; a
    // job started after stages under the local intermediate folder.
    folders.lock().unwrap().intermediate = instance.intermediate();
    let second = service
        .create(CreateRequest {
            overrides: sevenz(RecoverySetting::None),
            ..job
        })
        .await
        .unwrap();
    server.open();
    let first = wait_status(&service, first.id, UploadStatus::Posted).await;
    assert_eq!(first.staging_dir.as_deref(), staging.to_str());
    assert!(!staging.exists());
    let second = wait_status(&service, second.id, UploadStatus::Posted).await;
    assert_eq!(
        second.staging_dir.as_deref(),
        crate::files::staging_dir(&instance.intermediate(), second.id).to_str()
    );
    service.shutdown().await;
    assert_eq!(share.everything(), before);
}

// `instance`'s environment with its intermediate folder on `share`, and
// room for `on_share` bytes there and `here` on this machine.
fn env_on_two_disks(
    instance: &Instance,
    share: &TestShare,
    on_share: u64,
    here: u64,
) -> PostingEnv {
    let intermediate = share.root().join("intermediate");
    let capacity = StorageCapacity::with_probe(
        [
            Location::local(instance.data()),
            intermediate.clone(),
            share.root().join("complete"),
        ],
        Duration::from_secs(365 * 24 * 60 * 60),
        Arc::new(move |path: &Location| {
            let room = match path.share_key() {
                Some(_) => on_share,
                None => here,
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
    let (intermediate, data) = (text(&intermediate), instance.data());
    env.folders = Arc::new(move || PostingFolders {
        intermediate: intermediate.clone(),
        data: data.clone(),
    });
    env
}

// A job that never started is booked on the disk its staging will be on,
// not on the share its intermediate folder is on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_job_books_on_the_disk_of_the_scratch_folder() {
    let share = TestShare::installed(ROOM);
    let job = fixture(&share.root().join("complete"));
    let staged_job = CreateRequest {
        overrides: sevenz(RecoverySetting::None),
        ..job.clone()
    };

    // A full share holds nothing back.
    let server = Server::start();
    let instance = Instance::new(memory_db(), Some(server.client()));
    instance.start(false).await.shutdown().await;
    let env = env_on_two_disks(&instance, &share, 0, 1 << 40);
    let service = PostingService::start(instance.db.clone(), env, true).await;
    let id = service.create(staged_job.clone()).await.unwrap().id;
    wait_status(&service, id, UploadStatus::Posted).await;
    service.shutdown().await;

    // A full disk here does, with room on the share, for all but a job
    // that stages nothing.
    let instance = Instance::new(memory_db(), Some(server.client()));
    instance.start(false).await.shutdown().await;
    let env = env_on_two_disks(&instance, &share, 1 << 40, 1000);
    let service = PostingService::start(instance.db.clone(), env, true).await;
    let waits = service.create(staged_job).await.unwrap().id;
    let fits = service
        .create(CreateRequest {
            overrides: direct(RecoverySetting::None),
            ..job
        })
        .await
        .unwrap()
        .id;
    wait_status(&service, fits, UploadStatus::Posted).await;
    let waiting = row(&service, waits).await.unwrap();
    assert_eq!(waiting.status, UploadStatus::Queued);
    assert!(waiting.started_at.is_none());
    service.shutdown().await;
}
