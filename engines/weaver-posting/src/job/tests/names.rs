// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A file is posted under its bare name and described by its recovery sets or
// archive under its set name, its path below the input it was picked from.
// A name that cannot be posted as it is is cleaned when the plan is made,
// and the job posts to its end under the cleaned names, read from where the
// file is. Nothing above a picked input, and none of the operating system's
// own files, reaches the wire.

#![cfg(unix)]

use par3_rs::session::RepairStatus;

use super::par3::{par3_carriers, session_repair};
use super::resume::{Settle, stopped_at_reply};
use super::sevenz::{reference_nzb, resume_and_compare};
use super::*;
use crate::archive::SevenZSettings;
use crate::names::{MAX_LISTED_RENAMES, RenameReason};
use crate::resume::{decode_plan, encode_plan, plan_renames};

// A folder of the test's own under `/tmp`, short enough to hold a path of a
// thousand bytes, removed when the test ends.
fn short_dir() -> Dir {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = PathBuf::from(format!(
        "/tmp/wpn-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&path).unwrap();
    Dir(path)
}

// A name of `len` bytes, in folders of 100 bytes, ending in `leaf` padded
// to length.
fn long_name(len: usize, leaf: &str) -> String {
    let mut name = String::new();
    while len - name.len() > 1 + 250 {
        if !name.is_empty() {
            name.push('/');
        }
        name.push_str(&"d".repeat(100));
    }
    name.push('/');
    let pad = len - name.len() - leaf.len();
    name.push_str(&"f".repeat(pad));
    name.push_str(leaf);
    assert_eq!(name.len(), len);
    name
}

fn write(root: &Path, name: impl AsRef<Path>, data: &[u8]) {
    let path = root.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, data).unwrap();
}

fn plan_with(root: &Path, settings: JobSettings) -> Result<JobPlan, JobError> {
    plan_job("set", root, &[PathBuf::from("set")], settings)
}

fn with_recovery(obfuscation: Obfuscation, recovery: Recovery) -> JobSettings {
    let mut settings = settings(obfuscation);
    settings.recovery = recovery;
    settings
}

fn sevenz(mut settings: JobSettings) -> JobSettings {
    settings.packaging = Packaging::SevenZ(SevenZSettings {
        compress: false,
        encrypt: false,
    });
    settings
}

// Ten parts of 64 KiB and one byte.
const TEN_PARTS: usize = 9 * MIN_ARTICLE_BYTES as usize + 1;

// What a posted job put on the wire: its NZB, every article head and body
// the server holds, and its files rebuilt from them into a folder.
struct Posted {
    job: PostedJob,
    wire: Vec<Vec<u8>>,
    heads: Vec<Vec<u8>>,
    ybegins: Vec<Vec<u8>>,
    out: Dir,
}

impl Posted {
    // Whether `needle` is in the NZB, any article or any file rebuilt from
    // the articles, recovery files and archive included.
    fn carries(&self, needle: &[u8]) -> bool {
        let found = |bytes: &[u8]| bytes.windows(needle.len()).any(|at| at == needle);
        if found(&self.job.nzb) || self.wire.iter().any(|bytes| found(bytes)) {
            return true;
        }
        let mut folders = vec![self.out.0.clone()];
        while let Some(folder) = folders.pop() {
            for entry in std::fs::read_dir(folder).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    folders.push(path);
                } else if found(&std::fs::read(&path).unwrap()) {
                    return true;
                }
            }
        }
        false
    }

    // Whether `needle` is in the NZB or any article's head.
    fn names(&self, needle: &[u8]) -> bool {
        let found = |bytes: &[u8]| bytes.windows(needle.len()).any(|at| at == needle);
        found(&self.job.nzb) || self.heads.iter().any(|bytes| found(bytes))
    }
}

// Post `plan` to its end and rebuild its files from what the server holds.
fn post(plan: &JobPlan) -> Posted {
    let staging = dir("staging");
    let harness = Harness::new(Script::default(), 3);
    let job = run(&harness, plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    let state = harness.server.lock();
    let ybegins = state
        .store
        .values()
        .map(|(body, _)| {
            let end = body.windows(2).position(|w| w == b"\r\n").unwrap();
            body[..end].to_vec()
        })
        .collect();
    let heads: Vec<Vec<u8>> = state.heads.values().cloned().collect();
    let wire = heads
        .iter()
        .cloned()
        .chain(state.store.values().map(|(body, _)| body.clone()))
        .collect();
    let out = short_dir();
    rebuild(&job.nzb, &state, &out.0, false);
    drop(state);
    Posted {
        job,
        wire,
        heads,
        ybegins,
        out,
    }
}

fn nzb_names(nzb: &[u8]) -> Vec<String> {
    parse_nzb(nzb)
        .unwrap()
        .files
        .iter()
        .map(|file| file.filename().unwrap().to_owned())
        .collect()
}

// Each rule cleans its name, and the job posts to its end with PAR3 made
// over the cleaned set names: the NZB lists the posted names, every file
// decodes to its source bytes, the PAR3 set verifies the files under their
// set names, and no name with a byte an NZB cannot hold reaches the wire. A
// name PAR3 alone does not take is posted as it is. The renames are listed
// with their reasons.
#[test]
fn each_rule_cleans_its_name_and_the_job_posts_with_par3() {
    let root = dir("clean");
    // (as read, set name, posted name, reasons)
    let files: [(&str, &str, &str, &[RenameReason]); 6] = [
        (
            "ctl\u{1}secret.bin",
            "ctl_secret.bin",
            "ctl_secret.bin",
            &[RenameReason::ControlCharacter],
        ),
        (
            "par?secret*x.bin",
            "par_secret_x.bin",
            "par?secret*x.bin",
            &[RenameReason::NotAllowedInPar3],
        ),
        (
            "trailsecret.x ",
            "trailsecret.x",
            "trailsecret.x ",
            &[RenameReason::NotAllowedInPar3],
        ),
        (
            "CON.secretdev",
            "_CON.secretdev",
            "CON.secretdev",
            &[RenameReason::NotAllowedInPar3],
        ),
        (
            "dup:secret.bin",
            "dup_secret.bin",
            "dup:secret.bin",
            &[RenameReason::NotAllowedInPar3],
        ),
        (
            "dup?secret.bin",
            "dup_secret (2).bin",
            "dup?secret.bin",
            &[
                RenameReason::NotAllowedInPar3,
                RenameReason::DuplicateAfterCleaning,
            ],
        ),
    ];
    for (at, (raw, _, _, _)) in files.iter().enumerate() {
        write(
            &root.0.join("set"),
            raw,
            &bytes(100 + at * 7, 40 + at as u32),
        );
    }
    write(&root.0, "set/plain.bin", &bytes(300, 50));
    let plan = plan_with(&root.0, with_recovery(Obfuscation::None, Recovery::Par3)).unwrap();
    assert_eq!(plan.renames.count, files.len());
    for (raw, set_name, posted, reasons) in files {
        let rename = plan.renames.listed.iter().find(|r| r.from == raw).unwrap();
        assert_eq!(rename.set_name, set_name, "{raw:?}");
        assert_eq!(rename.to.as_deref(), Some(posted), "{raw:?}");
        assert_eq!(
            rename.reasons.iter().collect::<Vec<_>>(),
            reasons,
            "{raw:?}"
        );
        // Each file is read from where it is.
        let file = plan
            .files
            .iter()
            .find(|file| file.name == set_name)
            .unwrap();
        assert_eq!(file.path, root.0.join("set").join(raw));
        assert_eq!(file.posted, posted);
    }

    let posted = post(&plan);
    let names = nzb_names(&posted.job.nzb);
    for (at, (_, set_name, name, _)) in files.iter().enumerate() {
        // The NZB parser drops a subject name's trailing space.
        let name = name.trim_end();
        assert!(
            names.iter().any(|posted| posted == name),
            "{name} in {names:?}"
        );
        let data = std::fs::read(posted.out.0.join(name)).unwrap();
        assert_eq!(data, bytes(100 + at * 7, 40 + at as u32));
        // A downloader that follows the PAR3 set puts it under its set name.
        std::fs::rename(posted.out.0.join(name), posted.out.0.join(set_name)).unwrap();
    }
    let carriers = par3_carriers(&posted.job.nzb, &posted.out.0);
    assert!(!carriers.is_empty());
    assert_eq!(
        session_repair(&carriers, &posted.out.0),
        RepairStatus::Complete
    );
    assert!(!posted.carries(b"ctl\x01secret"));
    assert!(posted.carries(b"ctl_secret"));
    assert!(posted.names(b"par?secret*x.bin"));
    assert!(posted.carries(b"par_secret_x.bin"));
}

// With PAR3 off, or packed into 7z, the PAR3 rules do not apply: the name
// posts as it is.
#[test]
fn par3_rules_apply_only_with_par3_in_direct_mode() {
    let root = dir("par3-off");
    write(&root.0, "set/a?b.bin", &bytes(100, 4));
    write(&root.0, "set/ok.bin", &bytes(100, 5));
    let plan = plan_with(&root.0, with_recovery(Obfuscation::None, Recovery::None)).unwrap();
    assert_eq!(plan.renames.count, 0);
    let posted = post(&plan);
    assert!(
        nzb_names(&posted.job.nzb)
            .iter()
            .any(|name| name == "a?b.bin")
    );
    let plan = plan_with(
        &root.0,
        sevenz(with_recovery(Obfuscation::None, Recovery::Par3)),
    )
    .unwrap();
    assert_eq!(plan.renames.count, 0);
    assert!(plan.files.iter().any(|file| file.name == "a?b.bin"));
    let posted = post(&plan);
    assert_eq!(posted.job.files[0].name, "set.7z");
}

// An empty file is a PAR3 source in direct mode: it is cleaned like the
// files, read from where it is, and recorded under its cleaned name.
#[test]
fn an_empty_file_is_cleaned_for_par3() {
    let root = dir("par3-empty");
    write(&root.0, "set/ok.bin", &bytes(100, 5));
    write(&root.0, "set/nul", b"");
    let plan = plan_with(&root.0, with_recovery(Obfuscation::None, Recovery::Par3)).unwrap();
    assert_eq!(plan.empty_files, ["_nul"]);
    assert_eq!(plan.empty_paths, [root.0.join("set/nul")]);
    assert_eq!(plan.renames.count, 1);
    assert_eq!(plan.renames.listed[0].to, None);
    let posted = post(&plan);
    // No article carries the empty file: the PAR3 set makes it, under its
    // cleaned name.
    assert!(!posted.out.0.join("_nul").exists());
    let carriers = par3_carriers(&posted.job.nzb, &posted.out.0);
    assert_eq!(
        session_repair(&carriers, &posted.out.0),
        RepairStatus::Ready
    );
    assert_eq!(std::fs::read(posted.out.0.join("_nul")).unwrap(), b"");
}

// A deep path posts under its bare name: its articles and the NZB carry no
// folder, so no line comes near the bound and nothing is shortened, and the
// PAR2 set carries the whole path. The same holds under Names and Full, and
// packed into 7z the archive carries it.
#[test]
fn a_deep_path_posts_under_its_bare_name() {
    let root = short_dir();
    let name = long_name(990, ".bin");
    let leaf = name.rsplit('/').next().unwrap().to_owned();
    let data = bytes(TEN_PARTS, 3);
    write(&root.0.join("set"), &name, &data);
    write(&root.0, "set/small.bin", b"small");
    let folder = "d".repeat(100);
    for obfuscation in [Obfuscation::None, Obfuscation::Names, Obfuscation::Full] {
        let plan = plan_with(&root.0, settings(obfuscation)).unwrap();
        assert!(plan.settings.recovery.par2());
        assert_eq!(plan.renames.count, 0);
        assert_eq!(plan.files[0].name, name);
        assert_eq!(plan.files[0].posted, leaf);
        assert!(plan.files_in_folders() && !plan.folders_not_carried());
        let posted = post(&plan);
        assert!(posted.ybegins.iter().all(|line| line.len() < 400));
        assert!(!posted.names(folder.as_bytes()));
        assert!(posted.carries(name.as_bytes()), "the PAR2 set carries it");
        if obfuscation == Obfuscation::None {
            assert_eq!(std::fs::read(posted.out.0.join(&leaf)).unwrap(), data);
        }
    }
    let plan = plan_with(&root.0, sevenz(settings(Obfuscation::None))).unwrap();
    assert_eq!(plan.renames.count, 0);
    let posted = post(&plan);
    assert_eq!(posted.job.files[0].name, "set.7z");
    assert!(!posted.names(folder.as_bytes()));
}

// A payload file named as one of the job's recovery files is posted under
// another name, and the job posts to its end: the NZB check finds no name
// twice, and the PAR2 set verifies the file under its own name.
#[test]
fn a_payload_file_named_as_a_recovery_file_posts_under_another_name() {
    let root = dir("recovery-name");
    write(&root.0, "set/set.par2", &bytes(70_000, 1));
    write(&root.0, "set/x.bin", &bytes(80_000, 2));
    let plan = plan_with(&root.0, with_recovery(Obfuscation::None, Recovery::Par2)).unwrap();
    let names: Vec<(&str, &str)> = plan
        .files
        .iter()
        .map(|file| (file.name.as_str(), file.posted.as_str()))
        .collect();
    assert_eq!(names, [("set.par2", "set (2).par2"), ("x.bin", "x.bin")]);
    assert_eq!(plan.renames.count, 1);
    let posted = post(&plan);
    let mut names = nzb_names(&posted.job.nzb);
    names.sort();
    let unique: std::collections::HashSet<&String> = names.iter().collect();
    assert_eq!(unique.len(), names.len());
    assert!(names.iter().any(|name| name == "set (2).par2"));
    assert!(names.iter().any(|name| name == "set.par2"));
}

// Two files of one name in two folders are posted under two names: the
// later in byte order of its path takes ` (2)`, listed for
// SAME_NAME_IN_ANOTHER_FOLDER; the PAR2 and PAR3 sets carry both paths and
// repair both into their folders. A file posted under its bare name alone
// is not listed.
#[test]
fn one_name_in_two_folders_posts_under_two_names() {
    let root = dir("same-name");
    write(&root.0, "set/a/x.bin", &bytes(70_000, 1));
    write(&root.0, "set/b/x.bin", &bytes(80_000, 2));
    write(&root.0, "set/b/y.bin", &bytes(90_000, 3));
    let plan = plan_with(
        &root.0,
        with_recovery(Obfuscation::None, Recovery::Par2AndPar3),
    )
    .unwrap();
    let names: Vec<(&str, &str)> = plan
        .files
        .iter()
        .map(|file| (file.name.as_str(), file.posted.as_str()))
        .collect();
    assert_eq!(
        names,
        [
            ("a/x.bin", "x.bin"),
            ("b/x.bin", "x (2).bin"),
            ("b/y.bin", "y.bin")
        ]
    );
    assert_eq!(plan.renames.count, 1);
    let rename = &plan.renames.listed[0];
    assert_eq!(
        (
            rename.from.as_str(),
            rename.to.as_deref(),
            rename.set_name.as_str()
        ),
        ("b/x.bin", Some("x (2).bin"), "b/x.bin")
    );
    assert_eq!(
        rename.reasons.iter().collect::<Vec<_>>(),
        [RenameReason::SameNameInAnotherFolder]
    );
    assert!(plan.files_in_folders() && !plan.folders_not_carried());

    let posted = post(&plan);
    let mut names = nzb_names(&posted.job.nzb);
    names.retain(|name| !name.contains(".par"));
    names.sort();
    assert_eq!(names, ["x (2).bin", "x.bin", "y.bin"]);
    assert!(!posted.names(b"a/x.bin") && !posted.names(b"b/x.bin"));
    for file in &plan.files {
        let to = posted.out.0.join(&file.name);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::rename(posted.out.0.join(&file.posted), to).unwrap();
    }
    let outcome = Par2Repairer::new(Par2RepairerOptions::new(
        posted.out.0.clone(),
        vec![posted.out.0.join("set.par2")],
    ))
    .verify_or_repair()
    .unwrap();
    assert_eq!(outcome.status, Par2RepairStatus::Verified);
    let carriers = par3_carriers(&posted.job.nzb, &posted.out.0);
    assert_eq!(
        session_repair(&carriers, &posted.out.0),
        RepairStatus::Complete
    );

    // With nothing to carry the folders, the plan says so.
    let plan = plan_with(&root.0, with_recovery(Obfuscation::None, Recovery::None)).unwrap();
    assert!(plan.files_in_folders() && plan.folders_not_carried());
    let flat = dir("flat");
    write(&flat.0, "set/x.bin", &bytes(10, 1));
    let plan = plan_with(&flat.0, with_recovery(Obfuscation::None, Recovery::None)).unwrap();
    assert!(!plan.files_in_folders() && !plan.folders_not_carried());
}

// A flat job, every file directly in its picked folder, posts each file
// under its own name byte for byte: posted name and set name are the same,
// nothing is listed, and the NZB names are the names as read. With PAR3 a
// name it does not take is cleaned in the set, so the flat job there holds
// only names PAR3 takes.
#[test]
fn a_flat_job_posts_every_name_as_it_is() {
    let all = ["a b.bin", "ünïcødé ✓.bin", "q?x*.bin", "z.bin"];
    let par3 = ["a b.bin", "ünïcødé ✓.bin", "z.bin"];
    for (raws, recoveries) in [
        (&all[..], &[Recovery::None, Recovery::Par2][..]),
        (&par3[..], &[Recovery::Par3, Recovery::Par2AndPar3][..]),
    ] {
        let root = dir("flat-names");
        for (at, raw) in raws.iter().enumerate() {
            write(&root.0.join("set"), raw, &bytes(1_000 + at, at as u32));
        }
        // Files go in byte order of their names.
        let mut sorted = raws.to_vec();
        sorted.sort_unstable();
        for &recovery in recoveries {
            let plan = plan_with(&root.0, with_recovery(Obfuscation::None, recovery)).unwrap();
            assert_eq!(plan.renames.count, 0, "{recovery:?}");
            assert!(plan.files.iter().all(|file| file.posted == file.name));
            let names: Vec<&str> = plan.files.iter().map(|file| file.name.as_str()).collect();
            assert_eq!(names, sorted);
            let posted = post(&plan);
            let mut nzb = nzb_names(&posted.job.nzb);
            nzb.retain(|name| !name.contains(".par"));
            assert_eq!(nzb, sorted);
            // The PAR2 set is the one made before PAR2 was given each
            // file's set name: pinned from a run of that build, which wrote
            // no BLAKE3 index packet. Each file now carries one, left out of
            // its digest.
            if recovery == Recovery::Par2 {
                let pinned: Vec<(String, String)> = FLAT_PAR2
                    .iter()
                    .map(|(name, hash)| ((*name).to_owned(), (*hash).to_owned()))
                    .collect();
                assert_eq!(par2_digests(&posted.out.0), pinned);
            }
        }
    }
}

const FLAT_PAR2: [(&str, &str); 2] = [
    (
        "set.par2",
        "4af43232f3c5163eadce1db474081a6df64cedb08845f830950f7ba44736acb0",
    ),
    (
        "set.vol0+1.par2",
        "2b20a719235547952a01e34358a09f2c854b441491b07fa42f87007af029777e",
    ),
];

// Each PAR2 file in `folder`, by name, with the BLAKE3 hash of its packets
// other than the BLAKE3 index, which each file holds once.
fn par2_digests(folder: &Path) -> Vec<(String, String)> {
    let mut digests: Vec<(String, String)> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "par2"))
        .map(|path| {
            let name = path.file_name().unwrap().to_str().unwrap().to_owned();
            let bytes = std::fs::read(&path).unwrap();
            let mut hasher = blake3::Hasher::new();
            let mut indexes = 0;
            let mut at = 0;
            while at < bytes.len() {
                let length = u64::from_le_bytes(bytes[at + 8..at + 16].try_into().unwrap());
                let packet = &bytes[at..at + usize::try_from(length).unwrap()];
                if packet[48..64] == par2_rs::Blake3Verifier::PACKET_TYPE {
                    indexes += 1;
                } else {
                    hasher.update(packet);
                }
                at += packet.len();
            }
            assert_eq!(indexes, 1, "{name}");
            (name, hasher.finalize().to_hex().to_string())
        })
        .collect();
    digests.sort();
    digests
}

// Several picked folders below the job's folder, from more than one parent:
// each folder's files are named from the folder, and no folder above a
// picked input, nor the job's folder, is in any article, the NZB, or the
// PAR2, PAR3 or 7z bytes.
#[test]
fn nothing_above_a_picked_input_is_posted() {
    let root = dir("above");
    let above = root.0.join("outerxq/innerzq");
    write(&above, "one/a.bin", &bytes(70_000, 1));
    write(&above, "one/deep/b.bin", &bytes(1_000, 2));
    write(&root.0, "outerxq/siblingzq/two/c.bin", &bytes(2_000, 3));
    write(&above, "solo.bin", &bytes(3_000, 4));
    let inputs = [
        PathBuf::from("outerxq/innerzq/one"),
        PathBuf::from("outerxq/siblingzq/two"),
        PathBuf::from("outerxq/innerzq/solo.bin"),
    ];
    let base = root.0.to_str().unwrap().as_bytes().to_vec();
    for settings in [
        with_recovery(Obfuscation::None, Recovery::Par2),
        with_recovery(Obfuscation::None, Recovery::Par2AndPar3),
        sevenz(with_recovery(Obfuscation::None, Recovery::Par2AndPar3)),
    ] {
        let plan = plan_job("set", &root.0, &inputs, settings).unwrap();
        let names: Vec<&str> = plan.files.iter().map(|file| file.name.as_str()).collect();
        assert_eq!(
            names,
            ["one/a.bin", "one/deep/b.bin", "solo.bin", "two/c.bin"]
        );
        let posted = post(&plan);
        // A 7z header holds its names as UTF-16.
        let utf16 = |text: &[u8]| -> Vec<u8> {
            String::from_utf8_lossy(text)
                .encode_utf16()
                .flat_map(u16::to_le_bytes)
                .collect()
        };
        for needle in [&b"outerxq"[..], b"innerzq", b"siblingzq", &base] {
            for needle in [needle.to_vec(), utf16(needle)] {
                assert!(
                    !posted.carries(&needle),
                    "{}",
                    String::from_utf8_lossy(&needle)
                );
            }
        }
        // The set names below the picked inputs are what the recovery set or
        // archive carries.
        let archive = posted.out.0.join("set.7z");
        if archive.exists() {
            let entries = super::sevenz::entries(&archive);
            assert!(entries.contains_key("one/deep/b.bin"), "{entries:?}");
            assert!(
                entries
                    .keys()
                    .all(|name| !name.contains("innerzq") && !name.contains("siblingzq"))
            );
        } else {
            assert!(posted.carries(b"one/deep/b.bin"));
        }
    }
}

// The operating system's own files and folders are left out, whatever their
// case, a folder with all it holds, and listed; none reaches the articles,
// the NZB or the recovery set. A picked input that is one is refused.
#[test]
fn os_metadata_is_left_out_and_listed() {
    let root = dir("metadata");
    write(&root.0, "set/keep.bin", &bytes(1_000, 1));
    write(&root.0, "set/.DS_Store", b"dsstore-bytes");
    write(&root.0, "set/._keep.bin", b"appledouble-bytes");
    write(&root.0, "set/sub/THUMBS.DB", b"thumbs-bytes");
    write(&root.0, "set/.Trashes/inner.bin", b"trash-bytes");
    write(&root.0, "set/sub/kept.bin", &bytes(1_000, 2));
    let plan = plan_with(
        &root.0,
        with_recovery(Obfuscation::None, Recovery::Par2AndPar3),
    )
    .unwrap();
    let names: Vec<&str> = plan.files.iter().map(|file| file.name.as_str()).collect();
    assert_eq!(names, ["keep.bin", "sub/kept.bin"]);
    assert_eq!(plan.left_out.count, 4);
    let mut listed = plan.left_out.listed.clone();
    listed.sort();
    assert_eq!(
        listed,
        [".DS_Store", ".Trashes", "._keep.bin", "sub/THUMBS.DB"]
    );
    let posted = post(&plan);
    for needle in [
        &b"dsstore-bytes"[..],
        b"appledouble-bytes",
        b"thumbs-bytes",
        b"trash-bytes",
        b".DS_Store",
        b"THUMBS",
        b".Trashes",
        b"._keep",
    ] {
        assert!(
            !posted.carries(needle),
            "{}",
            String::from_utf8_lossy(needle)
        );
    }
    // A saved plan does not keep them.
    let saved = decode_plan(&encode_plan(&plan).unwrap()).unwrap();
    assert_eq!(saved.left_out, crate::walk::LeftOut::default());

    let refused = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set/.DS_Store")],
        settings(Obfuscation::None),
    )
    .unwrap_err();
    assert!(
        matches!(refused, JobError::Walk(WalkError::OsMetadata { .. })),
        "{refused}"
    );
}

// Inputs from two folders post with PAR2: each file is posted under its
// bare name, and the PAR2 set records it under its set name while reading
// it from where it is. Rebuilt under those names, the set verifies, and it
// repairs a damaged file there. The saved plan loads as it was made.
#[test]
fn par2_takes_inputs_from_two_folders() {
    let root = dir("two-parents");
    write(&root.0, "xparentq/one/a.bin", &bytes(70_000, 1));
    write(&root.0, "yparentq/two/b.bin", &bytes(90_000, 2));
    let inputs = [PathBuf::from("xparentq/one"), PathBuf::from("yparentq/two")];
    let plan = plan_job(
        "set",
        &root.0,
        &inputs,
        with_recovery(Obfuscation::None, Recovery::Par2),
    )
    .unwrap();
    let names: Vec<&str> = plan.files.iter().map(|file| file.name.as_str()).collect();
    assert_eq!(names, ["one/a.bin", "two/b.bin"]);
    let saved = decode_plan(&encode_plan(&plan).unwrap()).unwrap();
    assert_eq!(saved, plan);

    let posted = post(&plan);
    assert!(!posted.carries(b"xparentq") && !posted.carries(b"yparentq"));
    let out = &posted.out.0;
    place(out, names.iter().copied());
    let repair = || {
        Par2Repairer::new(Par2RepairerOptions::new(
            out.clone(),
            vec![out.join("set.par2")],
        ))
        .verify_or_repair()
        .unwrap()
        .status
    };
    assert_eq!(repair(), Par2RepairStatus::Verified);
    let mut damaged = std::fs::read(out.join("two/b.bin")).unwrap();
    damaged[40_000] ^= 0xff;
    std::fs::write(out.join("two/b.bin"), damaged).unwrap();
    assert_eq!(repair(), Par2RepairStatus::Repaired);
    assert_eq!(
        std::fs::read(out.join("two/b.bin")).unwrap(),
        bytes(90_000, 2)
    );
}

// With PAR2 and PAR3 both made, both sets record the same set names, the
// ones cleaned for PAR3, while the files are posted under the names they
// were read by. Rebuilt under the set names, both sets verify the files,
// and PAR2 repairs a damaged one there.
#[test]
fn par2_and_par3_record_the_same_cleaned_names() {
    let root = dir("par2-par3-names");
    write(&root.0, "set/q?a.bin", &bytes(70_000, 11));
    write(&root.0, "set/sub/s*b.bin", &bytes(80_000, 12));
    write(&root.0, "set/ok.bin", &bytes(60_000, 13));
    let plan = plan_with(
        &root.0,
        with_recovery(Obfuscation::None, Recovery::Par2AndPar3),
    )
    .unwrap();
    let names: Vec<(&str, &str)> = plan
        .files
        .iter()
        .map(|file| (file.name.as_str(), file.posted.as_str()))
        .collect();
    assert_eq!(
        names,
        [
            ("ok.bin", "ok.bin"),
            ("q_a.bin", "q?a.bin"),
            ("sub/s_b.bin", "s*b.bin")
        ]
    );
    assert_eq!(plan.renames.count, 2);

    let posted = post(&plan);
    let out = &posted.out.0;
    let par2 = std::fs::read(out.join("set.par2")).unwrap();
    let carries = |needle: &[u8]| par2.windows(needle.len()).any(|at| at == needle);
    assert!(carries(b"q_a.bin") && carries(b"sub/s_b.bin"));
    assert!(!carries(b"q?a.bin") && !carries(b"s*b.bin"));
    for file in &plan.files {
        let to = out.join(&file.name);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::rename(out.join(&file.posted), to).unwrap();
    }
    let repair = || {
        Par2Repairer::new(Par2RepairerOptions::new(
            out.clone(),
            vec![out.join("set.par2")],
        ))
        .verify_or_repair()
        .unwrap()
        .status
    };
    assert_eq!(repair(), Par2RepairStatus::Verified);
    let carriers = par3_carriers(&posted.job.nzb, out);
    assert_eq!(session_repair(&carriers, out), RepairStatus::Complete);
    let mut damaged = std::fs::read(out.join("sub/s_b.bin")).unwrap();
    damaged[10] ^= 0xff;
    std::fs::write(out.join("sub/s_b.bin"), damaged).unwrap();
    assert_eq!(repair(), Par2RepairStatus::Repaired);
    assert_eq!(
        std::fs::read(out.join("sub/s_b.bin")).unwrap(),
        bytes(80_000, 12)
    );
}

// Past the listed bound, the first renames in post order are listed and the
// count is exact.
#[test]
fn more_than_twenty_renames_list_twenty_with_the_count() {
    let renamed = MAX_LISTED_RENAMES + 3;
    let root = dir("many");
    write(&root.0, "set/ok.bin", &bytes(100, 5));
    for at in 0..renamed {
        write(&root.0, format!("set/q?{at:02}.bin"), &bytes(50, 6));
    }
    let plan = plan_with(&root.0, with_recovery(Obfuscation::None, Recovery::Par3)).unwrap();
    assert_eq!(plan.renames.count, renamed);
    let listed: Vec<(String, String)> = plan
        .renames
        .listed
        .iter()
        .map(|rename| (rename.from.clone(), rename.set_name.clone()))
        .collect();
    let expected: Vec<(String, String)> = (0..MAX_LISTED_RENAMES)
        .map(|at| (format!("q?{at:02}.bin"), format!("q_{at:02}.bin")))
        .collect();
    assert_eq!(listed, expected);
    // The saved plan carries them, and they are read from its head alone.
    let saved = encode_plan(&plan).unwrap();
    assert_eq!(plan_renames(&saved).unwrap(), plan.renames);
    assert_eq!(decode_plan(&saved).unwrap(), plan);
}

// A run stopped mid-post resumes from the saved plan: the cleaned names
// are the saved ones, each file is read from its own path, and the NZB is
// the one an uninterrupted run writes.
#[test]
fn a_cleaned_job_resumes_from_its_saved_plan() {
    let root = dir("resume");
    write(&root.0, "set/ctl\u{1}a.bin", &bytes(3 * 65_536 + 5, 21));
    write(&root.0, "set/q?b.bin", &bytes(2 * 65_536, 22));
    write(&root.0, "set/sub/q?b.bin", &bytes(65_536 + 3, 23));
    let plan = plan_with(&root.0, with_recovery(Obfuscation::None, Recovery::Par3)).unwrap();
    assert_eq!(plan.renames.count, 3);
    let saved = decode_plan(&encode_plan(&plan).unwrap()).unwrap();
    assert_eq!(saved, plan);
    let expected = reference_nzb(&saved);
    let staging = dir("staging");
    let (server, state) = stopped_at_reply(&saved, &staging.0, 3, Settle::Interval, |_| true);
    let delivered: u32 = state.files.iter().map(|file| file.delivered.count()).sum();
    let total: u32 = state.files.iter().map(|file| file.delivered.parts()).sum();
    assert!(delivered < total, "stopped before its end");
    resume_and_compare(&server, &saved, Some(state), &staging.0, &expected);
}

// A name that is not UTF-8 posts under `_` for each run of bad bytes, read
// from its raw path, and resumes after a stop mid-post from the saved plan.
// macOS file systems refuse such names, so this runs where they are kept.
#[cfg(target_os = "linux")]
#[test]
fn a_name_that_is_not_utf8_posts_and_resumes() {
    use std::os::unix::ffi::OsStrExt;
    let root = dir("not-utf8");
    let raw = std::ffi::OsStr::from_bytes(b"set/bad\xff\xfesecret.bin");
    let data = bytes(3 * 65_536 + 9, 31);
    write(&root.0, raw, &data);
    write(&root.0, "set/ok.bin", &bytes(1000, 32));
    let plan = plan_with(&root.0, with_recovery(Obfuscation::None, Recovery::Par3)).unwrap();
    let file = plan
        .files
        .iter()
        .find(|file| file.name == "bad_secret.bin")
        .unwrap();
    assert_eq!(file.path, root.0.join(raw));
    assert_eq!(file.posted, "bad_secret.bin");
    assert_eq!(
        plan.renames.listed[0].reasons.iter().collect::<Vec<_>>(),
        [RenameReason::NotUtf8]
    );
    assert_eq!(plan.renames.listed[0].from, "bad\u{fffd}\u{fffd}secret.bin");
    let saved = decode_plan(&encode_plan(&plan).unwrap()).unwrap();
    assert_eq!(saved, plan);

    let posted = post(&saved);
    assert_eq!(
        std::fs::read(posted.out.0.join("bad_secret.bin")).unwrap(),
        data
    );
    assert!(!posted.carries(b"bad\xff\xfesecret"));

    let expected = reference_nzb(&saved);
    let staging = dir("staging");
    let (server, state) = stopped_at_reply(&saved, &staging.0, 3, Settle::Interval, |_| true);
    resume_and_compare(&server, &saved, Some(state), &staging.0, &expected);
}
