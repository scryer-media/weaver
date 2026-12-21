// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An encrypted 7z archive: it opens with the job's password and no other,
// hides its member names, names the password in the NZB only when asked,
// and a stopped job resumes to the same bytes.

use sevenz_turbo::{ArchiveReader, Password};

use super::sevenz::{
    StopPoint, TEST_PASSWORD, entries_under, expected_entries, mixed_set, plan_set, reference_nzb,
    resume_and_compare, seven_zip_tests_under, sevenz_settings, stopped_in_archive,
};
use super::*;
use crate::archive::{ArchivePassword, SevenZSettings};

fn encrypted_settings(compress: bool) -> JobSettings {
    let mut settings = sevenz_settings(compress);
    settings.packaging = Packaging::SevenZ(SevenZSettings {
        compress,
        encrypt: true,
    });
    settings
}

fn password(in_nzb: bool) -> Option<ArchivePassword> {
    Some(ArchivePassword {
        text: TEST_PASSWORD.to_owned(),
        in_nzb,
    })
}

// Each setting posts an archive that opens to the inputs with the password,
// within its estimate; without the password not even its names list, and a
// wrong one opens nothing. The NZB names the password only when asked to.
#[test]
fn an_encrypted_archive_opens_with_its_password_only() {
    let root = dir("tree");
    let files = mixed_set(&root.0);
    for compress in [false, true] {
        for in_nzb in [true, false] {
            let staging = dir("staging");
            let out = dir("out");
            let plan = plan_set(&root.0, encrypted_settings(compress));
            let archive = plan.archive.as_ref().unwrap();
            assert!(archive.encrypted);
            let harness = Harness::new(Script::default(), 3);
            let mut options = options(&staging.0);
            options.archive_password = password(in_nzb);
            let posted = run(&harness, &plan, &options)
                .outcome
                .expect("the job is posted");
            let nzb = parse_nzb(&posted.nzb).unwrap();
            let named = in_nzb.then(|| TEST_PASSWORD.to_owned());
            assert_eq!(nzb.meta.password, named, "{compress} {in_nzb}");

            rebuild(&posted.nzb, &harness.server.lock(), &out.0, false);
            let path = out.0.join("set.7z");
            let written = std::fs::read(&path).unwrap();
            assert!(written.len() as u64 <= archive.estimate_bytes);
            assert_eq!(
                entries_under(&path, Password::from(TEST_PASSWORD)),
                expected_entries(&files),
                "{compress} {in_nzb}"
            );
            seven_zip_tests_under(&path, Some(TEST_PASSWORD));
            // No member's name or bytes are in the clear.
            let photo = &files
                .iter()
                .find(|(name, _)| name == "photo.jpg")
                .unwrap()
                .1;
            assert!(!written.windows(64).any(|window| window == &photo[..64]));
            let utf16: Vec<u8> = "photo.jpg"
                .encode_utf16()
                .flat_map(u16::to_le_bytes)
                .collect();
            assert!(!written.windows(utf16.len()).any(|window| window == utf16));
            assert!(ArchiveReader::open(&path, Password::empty()).is_err());
            let wrong = ArchiveReader::open(&path, Password::from("not the password"));
            assert!(wrong.is_err());
        }
    }
}

// A plan whose archive is encrypted does not run without a password, and
// posts nothing.
#[test]
fn an_encrypted_plan_without_a_password_fails_before_posting() {
    let root = dir("tree");
    mixed_set(&root.0);
    let staging = dir("staging");
    let plan = plan_set(&root.0, encrypted_settings(false));
    let harness = Harness::new(Script::default(), 3);
    let outcome = run(&harness, &plan, &options(&staging.0)).outcome;
    assert!(
        matches!(outcome, Err(JobError::PasswordMissing)),
        "{outcome:?}"
    );
    assert_eq!(harness.progress.parts_posted.load(Ordering::Acquire), 0);
}

// The same plan and password write the same archive: the salt and IVs come
// from the job's seed.
#[test]
fn an_encrypted_archive_is_the_same_bytes_each_run() {
    let root = dir("tree");
    mixed_set(&root.0);
    let plan = plan_set(&root.0, encrypted_settings(true));
    assert_eq!(reference_nzb(&plan), reference_nzb(&plan));
}

// Stopped inside an encrypted stored member, the resumed run posts the NZB
// an uninterrupted run writes, to an archive that opens with the password.
#[test]
fn a_stop_inside_an_encrypted_stored_member_resumes_to_the_same_nzb() {
    let root = dir("tree");
    let files = mixed_set(&root.0);
    let mut job_settings = encrypted_settings(true);
    job_settings.keep_staging = true;
    let plan = plan_set(&root.0, job_settings);
    let expected = reference_nzb(&plan);
    let staging = dir("staging");
    let (server, state) = stopped_in_archive(&plan, &staging.0, StopPoint::Chunk, |archive| {
        archive.writer.as_ref().is_some_and(|writer| {
            writer
                .open
                .as_ref()
                .is_some_and(|open| open.plaintext_len > 0 && open.plaintext_len < open.entry.size)
        })
    });
    let open = state.archive.clone().unwrap().writer.unwrap().open.unwrap();
    assert_eq!(open.entry.name, "photo.jpg");
    assert!(open.last_block.is_some());
    resume_and_compare(&server, &plan, Some(state), &staging.0, &expected);
    let out = dir("out");
    rebuild(&expected, &server.lock(), &out.0, false);
    let path = out.0.join("set.7z");
    assert_eq!(
        entries_under(&path, Password::from(TEST_PASSWORD)),
        expected_entries(&files)
    );
    seven_zip_tests_under(&path, Some(TEST_PASSWORD));
}

// Stopped after an encrypted compressed member, the resumed run keeps it and
// posts the same NZB.
#[test]
fn a_stop_after_an_encrypted_compressed_member_resumes_to_the_same_nzb() {
    let root = dir("tree");
    mixed_set(&root.0);
    let mut job_settings = encrypted_settings(true);
    job_settings.keep_staging = true;
    let plan = plan_set(&root.0, job_settings);
    let archive = plan.archive.as_ref().unwrap();
    let coded: Vec<usize> = (0..plan.files.len())
        .filter(|&index| !archive.stored[index])
        .collect();
    let expected = reference_nzb(&plan);
    let staging = dir("staging");
    let (server, state) = stopped_in_archive(
        &plan,
        &staging.0,
        StopPoint::Finished(coded[0]),
        |archive| archive.streamed.len() == 1 && archive.writer.is_none(),
    );
    resume_and_compare(&server, &plan, Some(state), &staging.0, &expected);
}
