// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A job whose one file sits in a folder below its base: posted under the
// file's bare name, read from its path, through the plan as a caller saves
// and loads it. It posts, resumes and resends as the same file posted from
// its own folder.

use super::resume::{Settle, stopped_at_reply};
use super::sevenz::resume_and_compare;
use super::*;
use crate::archive::SevenZSettings;
use crate::driver::read_log::reads_of;
use crate::resume::{decode_plan, encode_plan};

// Six articles and a part.
const LEN: usize = 6 * MIN_ARTICLE_BYTES as usize + 123;

// The plan as a caller keeps it: saved, then loaded.
fn loaded(plan: &JobPlan) -> JobPlan {
    decode_plan(&encode_plan(plan).unwrap()).unwrap()
}

// `root` with `big.bin` at `folder`, and the job of it planned from `root`
// with `input`, saved and loaded, beside the job of it planned from
// `folder` with the file's bare name. The file is posted under its bare
// name; its set name is its path below the picked input.
fn plans(root: &Path, folder: &str, input: &str, settings: JobSettings) -> (JobPlan, JobPlan) {
    let at = root.join(folder);
    std::fs::create_dir_all(&at).unwrap();
    std::fs::write(at.join("big.bin"), bytes(LEN, 31)).unwrap();
    let below = loaded(&plan_job("big", root, &[PathBuf::from(input)], settings.clone()).unwrap());
    let direct = plan_job("big", &at, &[PathBuf::from("big.bin")], settings).unwrap();
    assert_eq!(below.files.len(), 1);
    assert_eq!(below.files[0].posted, "big.bin");
    assert_eq!(below.files[0].path, Path::new(folder).join("big.bin"));
    let set_name = Path::new(folder)
        .strip_prefix(input)
        .ok()
        .filter(|inside| !inside.as_os_str().is_empty())
        .map_or("big.bin".to_owned(), |inside| {
            format!("{}/big.bin", inside.display())
        });
    assert_eq!(below.files[0].name, set_name);
    if set_name == "big.bin" {
        // The one file, read from the same place.
        let mut from_folder = direct.files.clone();
        assert_eq!(
            direct.base.join(&from_folder[0].path),
            root.join(&below.files[0].path)
        );
        from_folder[0].path = below.files[0].path.clone();
        assert_eq!(below.files, from_folder);
    }
    (below, direct)
}

// The NZB an uninterrupted run of `plan` writes.
fn posted_nzb(plan: &JobPlan) -> Vec<u8> {
    let staging = dir("staging");
    let harness = Harness::new(Script::default(), 3);
    run(&harness, plan, &options(&staging.0))
        .outcome
        .expect("the job is posted")
        .nzb
}

// Stopped mid-post and resumed from its last checkpoint, the job of a file
// one or two folders below the base ends with the NZB of the file posted
// from its own folder: the bare name in every subject and in the PAR2 set.
// Picked through a folder above its own, it ends with the NZB of the same
// job run whole: the bare name in every subject, and its path below the
// picked folder in the PAR2 set.
#[test]
fn a_lone_file_below_the_base_posts_and_resumes_as_from_its_folder() {
    // The file named, its own folder, and a folder above its own.
    for (folder, input) in [
        ("sub", "sub/big.bin"),
        ("a/b", "a/b/big.bin"),
        ("a/b", "a/b"),
        ("a/b", "a"),
    ] {
        let root = dir("tree");
        let (plan, direct) = plans(&root.0, folder, input, settings(Obfuscation::None));
        let expected = if plan.files[0].name == "big.bin" {
            posted_nzb(&direct)
        } else {
            posted_nzb(&plan)
        };
        let names: Vec<String> = parse_nzb(&expected)
            .unwrap()
            .files
            .iter()
            .map(|file| file.filename().unwrap().to_owned())
            .collect();
        assert_eq!(names[0], "big.bin", "{names:?}");
        assert!(names[1..].iter().all(|name| name.starts_with("big.")));

        let staging = dir("staging");
        // Progress is saved at the checkpoint interval.
        let (server, state) = stopped_at_reply(&plan, &staging.0, 3, Settle::Interval, |state| {
            state.files.iter().any(|file| file.first_accepted.is_some())
        });
        let delivered: u32 = state.files.iter().map(|file| file.delivered.count()).sum();
        let total: u32 = state.files.iter().map(|file| file.delivered.parts()).sum();
        assert!(delivered < total, "{input}: stopped before its end");
        resume_and_compare(&server, &plan, Some(state), &staging.0, &expected);
    }
}

// PAR3 creation and a 7z archive read the file from its path too: each job
// posts the NZB of the file posted from its own folder.
#[test]
fn a_lone_file_below_the_base_feeds_par3_and_sevenz_from_its_path() {
    let mut par3 = settings(Obfuscation::None);
    par3.recovery = Recovery::Par2AndPar3;
    let mut sevenz = settings(Obfuscation::None);
    sevenz.packaging = Packaging::SevenZ(SevenZSettings {
        compress: true,
        encrypt: false,
    });
    for settings in [par3, sevenz] {
        let root = dir("tree");
        let (plan, direct) = plans(&root.0, "sub", "sub/big.bin", settings);
        assert_eq!(posted_nzb(&plan), posted_nzb(&direct));
    }
}

// A part the server loses after taking it is sent again, read again from
// the file's own path.
#[test]
fn a_resend_of_a_lone_file_below_the_base_reads_its_path() {
    let root = dir("tree");
    let (plan, _) = plans(&root.0, "sub", "sub/big.bin", settings(Obfuscation::None));
    let path = root.0.join("sub/big.bin");
    let lost = key("big.bin", 2);
    let harness = Harness::new(
        Script {
            hide_first: HashSet::from([lost]),
            ..Script::default()
        },
        1,
    );
    let staging = dir("staging");
    let run = run(&harness, &plan, &options(&staging.0));
    run.outcome.expect("the job is posted");
    assert_eq!(run.report.reposts, 1);
    // Parts count from one.
    let offset = MIN_ARTICLE_BYTES;
    let reads = reads_of(&path);
    assert_eq!(
        reads.iter().filter(|&&at| at == offset).count(),
        2,
        "{reads:?}"
    );
}

// A job of many files saves no read path: each is read from its name, and
// the loaded plan posts the NZB, subjects and PAR2 names of the plan as
// walked.
#[test]
fn a_job_of_many_files_loads_and_posts_as_walked() {
    let root = dir("tree");
    make_set(&root.0);
    let walked = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    let plan = loaded(&walked);
    assert_eq!(plan, walked);
    for file in &plan.files {
        assert_eq!(file.path, Path::new("set").join(&file.name));
    }
    let nzb = posted_nzb(&plan);
    assert_eq!(nzb, posted_nzb(&walked));
    let names: Vec<String> = parse_nzb(&nzb)
        .unwrap()
        .files
        .iter()
        .map(|file| file.filename().unwrap().to_owned())
        .collect();
    assert!(names.contains(&"multi.bin".to_owned()), "{names:?}");
    assert!(names.contains(&"set.par2".to_owned()), "{names:?}");
}
