// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A job from its admission to its delivery, its roots on a share and on this
// machine: a plain one, and ones that repair, join and unpack.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use sevenz_turbo::encoder_options::Lzma2Options;
use sha2::Digest;
use weaver_graph::recovery::RepairOutcome;
use weaver_server_disk::store::Location;
use weaver_server_disk::store::test_shares::TestShare;
use weaver_server_pipeline::jobs::model::JobStatus;
use weaver_server_pipeline::pipeline::tests::direct_store::single_member_store_set;
use weaver_server_pipeline::pipeline::tests::engines::harness::*;
use weaver_server_pipeline::pipeline::tests::engines::recovery_fixtures::plain_par2::covered;
use weaver_server_pipeline::pipeline::tests::engines::{depth, rar_fixtures, sevenz_fixtures, zip};

const ROOM: u64 = 256 * 1024 * 1024;

fn posts() -> Vec<Post> {
    vec![
        Post::plain("lantern.bin", payload(9 * ARTICLE + 77, 1)),
        Post::plain("copper.dat", payload(3 * ARTICLE, 2)),
    ]
}

// Every path under `dir`, a file's bytes or nothing for a folder.
fn everything(dir: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    let mut found = BTreeMap::new();
    let mut folders = vec![dir.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.strip_prefix(dir).unwrap().to_str().unwrap();
            let bytes = path.is_file().then(|| std::fs::read(&path).unwrap());
            found.insert(name.replace('\\', "/"), bytes);
            if path.is_dir() {
                folders.push(path);
            }
        }
    }
    found
}

// Where a job's things are, and what is there.
struct Place<'a> {
    folder: Location,
    look: Box<dyn Fn() -> BTreeMap<String, Option<Vec<u8>>> + 'a>,
}

impl<'a> Place<'a> {
    fn on_the_share(share: &'a TestShare) -> Self {
        Self {
            folder: share.root().clone(),
            look: Box::new(|| share.everything()),
        }
    }

    fn here(folder: &'a Path) -> Self {
        Self {
            folder: Location::local(folder),
            look: Box::new(|| everything(folder)),
        }
    }

    fn root(&self, name: &str) -> PathBuf {
        PathBuf::from(self.folder.join(name).to_string())
    }
}

fn scenario() -> Scenario {
    Scenario::new(posts()).named("lantern")
}

fn roots<'a>(beside: &'a Path, work: &Place<'_>, complete: &Place<'_>) -> Roots<'a> {
    Roots {
        beside,
        intermediate: work.root("intermediate"),
        complete: complete.root("complete"),
    }
}

// The job ended with every file delivered whole, and nothing of it left
// where it was assembled.
fn landed_whole(outcome: &Outcome, work: &Place<'_>, complete: &Place<'_>) {
    assert_eq!(outcome.status, Some(JobStatus::Complete), "{outcome:?}");
    let delivered = complete.folder.join("complete").join("lantern");
    assert_eq!(
        outcome.history.as_ref().unwrap().output_dir,
        Some(delivered.to_string())
    );
    let found = (complete.look)();
    for post in posts() {
        let at = format!("complete/lantern/{}", post.name);
        assert!(
            found.get(&at).is_some_and(|held| *held == Some(post.bytes)),
            "{at} is not whole among {:?}",
            found.keys()
        );
    }
    let left: Vec<_> = (work.look)()
        .into_keys()
        .filter(|at| at.starts_with("intermediate/"))
        .collect();
    assert!(left.is_empty(), "left where it was assembled: {left:?}");
}

async fn a_plain_job(work: Place<'_>, complete: Place<'_>, beside: &Path) {
    let outcome = run_at(&scenario(), roots(beside, &work, &complete)).await;
    assert_fetched_once(&outcome);
    landed_whole(&outcome, &work, &complete);
}

// What arrived before the server went down is on the storage, and is not
// asked for again.
async fn a_restarted_job(work: Place<'_>, complete: Place<'_>, beside: &Path) {
    let (outcome, before) = run_restarted_at(&scenario(), roots(beside, &work, &complete), 7).await;
    for article in before {
        assert!(!outcome.requests.contains_key(&article), "{article:?}");
    }
    landed_whole(&outcome, &work, &complete);
}

// One file is short an article and nothing mends it: the other is delivered.
async fn a_job_short_an_article(work: Place<'_>, complete: Place<'_>, beside: &Path) {
    let outcome = run_at(&scenario().lost(0, 4), roots(beside, &work, &complete)).await;
    assert_eq!(outcome.status, Some(JobStatus::Partial), "{outcome:?}");
    let whole = &posts()[1];
    let at = format!("complete/lantern/{}", whole.name);
    assert_eq!(
        (complete.look)().get(&at),
        Some(&Some(whole.bytes.clone())),
        "{at}"
    );
}

// This machine holds the database and nothing of the job.
fn nothing_was_written_here(beside: &Path) {
    for (at, bytes) in everything(beside) {
        assert!(
            at.starts_with("weaver.db") || bytes.is_none(),
            "{at} was written on this machine"
        );
    }
    assert!(!Path::new("/smb").exists());
}

#[tokio::test]
async fn a_plain_job_lands_whole_on_a_share() {
    let share = TestShare::installed(ROOM);
    let beside = tempfile::tempdir().unwrap();
    a_plain_job(
        Place::on_the_share(&share),
        Place::on_the_share(&share),
        beside.path(),
    )
    .await;
    nothing_was_written_here(beside.path());
}

#[tokio::test]
async fn a_plain_job_lands_whole_on_this_machine() {
    let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    a_plain_job(
        Place::here(folder.path()),
        Place::here(folder.path()),
        beside.path(),
    )
    .await;
}

#[tokio::test]
async fn a_restarted_job_goes_on_on_a_share() {
    let share = TestShare::installed(ROOM);
    let beside = tempfile::tempdir().unwrap();
    a_restarted_job(
        Place::on_the_share(&share),
        Place::on_the_share(&share),
        beside.path(),
    )
    .await;
    nothing_was_written_here(beside.path());
}

#[tokio::test]
async fn a_restarted_job_goes_on_on_this_machine() {
    let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    a_restarted_job(
        Place::here(folder.path()),
        Place::here(folder.path()),
        beside.path(),
    )
    .await;
}

#[tokio::test]
async fn a_job_short_an_article_is_partial_on_a_share() {
    let share = TestShare::installed(ROOM);
    let beside = tempfile::tempdir().unwrap();
    a_job_short_an_article(
        Place::on_the_share(&share),
        Place::on_the_share(&share),
        beside.path(),
    )
    .await;
    nothing_was_written_here(beside.path());
}

#[tokio::test]
async fn a_job_short_an_article_is_partial_on_this_machine() {
    let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    a_job_short_an_article(
        Place::here(folder.path()),
        Place::here(folder.path()),
        beside.path(),
    )
    .await;
}

#[tokio::test]
async fn a_job_assembled_here_is_delivered_to_a_share() {
    let share = TestShare::installed(ROOM);
    let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    a_plain_job(
        Place::here(folder.path()),
        Place::on_the_share(&share),
        beside.path(),
    )
    .await;
}

#[tokio::test]
async fn a_job_assembled_on_a_share_is_delivered_here() {
    let share = TestShare::installed(ROOM);
    let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    a_plain_job(
        Place::on_the_share(&share),
        Place::here(folder.path()),
        beside.path(),
    )
    .await;
}

// How one job ends, wherever its roots are.
struct Ends {
    scenario: Scenario,
    status: Ended,
    outcomes: Vec<Option<RepairOutcome>>,
    // Every file of the delivered folder, with its bytes' SHA-256.
    delivers: Vec<(String, String)>,
    // Every file the job leaves where it was assembled.
    leaves: Vec<String>,
}

enum Ended {
    Complete,
    Failed,
}

impl Ends {
    // A job delivered whole.
    fn whole(posts: Vec<Post>, delivers: Vec<(String, String)>) -> Self {
        Self {
            scenario: Scenario::new(posts).named("lantern"),
            status: Ended::Complete,
            outcomes: Vec::new(),
            delivers,
            leaves: Vec::new(),
        }
    }

    async fn at(self, work: Place<'_>, complete: Place<'_>, beside: &Path) {
        let outcome = run_at(&self.scenario, roots(beside, &work, &complete)).await;
        let ended = match self.status {
            Ended::Complete => matches!(outcome.status, Some(JobStatus::Complete)),
            Ended::Failed => matches!(outcome.status, Some(JobStatus::Failed { .. })),
        };
        assert!(ended, "{:?} {:?}", outcome.status, outcome.failure);
        assert_eq!(outcome.graph().outcomes, self.outcomes);

        let expected: BTreeMap<_, _> = self
            .delivers
            .into_iter()
            .map(|(name, digest)| (format!("complete/lantern/{name}"), digest))
            .collect();
        let found = files((complete.look)(), "complete/");
        assert_eq!(
            found.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>()
        );
        for (at, digest) in expected {
            assert_eq!(sha256(&found[&at]), digest, "{at} is not whole");
        }
        let left = files((work.look)(), "intermediate/");
        assert_eq!(
            left.into_keys()
                .map(|at| at.rsplit('/').next().unwrap().to_owned())
                .collect::<Vec<_>>(),
            self.leaves,
            "left where it was assembled"
        );
    }

    async fn on_a_share(self) {
        let share = TestShare::installed(ROOM);
        let beside = tempfile::tempdir().unwrap();
        self.at(
            Place::on_the_share(&share),
            Place::on_the_share(&share),
            beside.path(),
        )
        .await;
        nothing_was_written_here(beside.path());
    }

    async fn on_this_machine(self) {
        let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        self.at(
            Place::here(folder.path()),
            Place::here(folder.path()),
            beside.path(),
        )
        .await;
    }
}

// The files under `root`, without the markers Weaver keeps in its folders.
fn files(all: BTreeMap<String, Option<Vec<u8>>>, root: &str) -> BTreeMap<String, Vec<u8>> {
    all.into_iter()
        .filter_map(|(at, bytes)| Some((at, bytes?)))
        .filter(|(at, _)| at.starts_with(root))
        .filter(|(at, _)| !at.rsplit('/').next().unwrap().starts_with(".weaver-"))
        .collect()
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(sha2::Sha256::digest(bytes))
}

fn named(files: Vec<(&str, Vec<u8>)>) -> Vec<(String, String)> {
    files
        .into_iter()
        .map(|(name, bytes)| (name.to_owned(), sha256(&bytes)))
        .collect()
}

// Two plain files short two articles, which a PAR2 set gives back.
fn mended() -> Ends {
    let held = vec![
        ("lantern.bin", payload(9 * ARTICLE + 77, 1)),
        ("copper.dat", payload(3 * ARTICLE, 2)),
    ];
    let mut ends = Ends::whole(covered(&held, 4), named(held));
    ends.scenario = ends.scenario.lost(0, 4).damaged(1, 1);
    ends.outcomes = vec![Some(RepairOutcome::Repaired { slices: 2 })];
    ends
}

// Four stored volumes, one short an article, under a PAR2 set.
fn volumes_mended() -> Ends {
    let body = rar_fixtures::body();
    let set = single_member_store_set("beacon.bin", &body, 4);
    let mut ends = Ends::whole(
        rar_fixtures::with_par2(set),
        named(vec![("beacon.bin", body)]),
    );
    ends.scenario = ends.scenario.lost(1, 1);
    ends.outcomes = vec![Some(RepairOutcome::Repaired { slices: 1 })];
    ends
}

// Four compressed volumes, which a decoder reads.
fn volumes_unpacked() -> Ends {
    let mut ends = Ends::whole(
        rar_fixtures::posts(rar_fixtures::lz_four()),
        vec![(
            "compressible.txt".to_owned(),
            "4d0d8762437ab166dabf6a8279e566214b3df55c392a63f9a7b7dd480eb25519".to_owned(),
        )],
    );
    ends.scenario = ends.scenario.framed(4096);
    ends
}

// A compressed 7z.
fn sevenz_unpacked() -> Ends {
    let archive = sevenz_fixtures::container(Lzma2Options::from_level(1).into(), None);
    Ends::whole(
        vec![Post::plain("lantern.7z", archive)],
        named(sevenz_fixtures::members()),
    )
}

// A compressed 7z cut into three numbered pieces.
fn pieces_joined() -> Ends {
    let archive = sevenz_fixtures::container(Lzma2Options::from_level(1).into(), None);
    Ends::whole(
        sevenz_fixtures::split(&archive, 3),
        named(sevenz_fixtures::members()),
    )
}

// A RAR in a 7z.
fn nested_unpacked() -> Ends {
    let held = sevenz_fixtures::members();
    Ends::whole(
        vec![Post::plain("lantern.7z", depth::two_deep(&held))],
        named(held),
    )
}

// Four volumes, the second lost whole and nothing to mend it.
fn volume_lost() -> Ends {
    let set = single_member_store_set("beacon.bin", &rar_fixtures::body(), 4);
    let mut ends = Ends::whole(rar_fixtures::posts(set), Vec::new());
    let articles = ends.scenario.posts[1].articles(ARTICLE).count() as u32;
    for article in 0..articles {
        ends.scenario = ends.scenario.lost(1, article);
    }
    ends.status = Ended::Failed;
    ends.leaves = [1, 3, 4]
        .map(|volume| format!("silver.horizon.part0{volume}.rar"))
        .to_vec();
    ends
}

// A zip of a file and a symbolic link: a link is no file, wherever it would
// go, so it is passed over and never made.
fn link_passed_over() -> Ends {
    use std::io::Write;
    let body = payload(3 * ARTICLE - 5, 52);
    let mut writer = ::zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    writer.start_file("quill.mkv", zip::stored()).unwrap();
    writer.write_all(&body).unwrap();
    writer
        .add_symlink("way.mkv", "quill.mkv", zip::stored())
        .unwrap();
    let archive = writer.finish().unwrap().into_inner();
    Ends::whole(
        vec![Post::plain("lantern.zip", archive)],
        named(vec![("quill.mkv", body)]),
    )
}

macro_rules! wherever_its_roots_are {
    ($($job:ident),* $(,)?) => {$(
        mod $job {
            #[tokio::test]
            async fn on_a_share() {
                super::$job().on_a_share().await;
            }

            #[tokio::test]
            async fn on_this_machine() {
                super::$job().on_this_machine().await;
            }
        }
    )*};
}

wherever_its_roots_are!(
    mended,
    volumes_mended,
    volumes_unpacked,
    sevenz_unpacked,
    pieces_joined,
    nested_unpacked,
    volume_lost,
    link_passed_over,
);
