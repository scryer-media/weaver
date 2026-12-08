// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashSet;

use weaver_nntp::{PostHeaders, PostPart, build_article};

use super::*;

const SEED: JobSeed = JobSeed([7; 32]);
const REAL: &str = "Holiday.Movie.2024.mkv";
const FROM: &str = "Poster <poster@example.invalid>";

fn plan(obfuscation: Obfuscation) -> IdentityPlan {
    IdentityPlan {
        seed: SEED,
        obfuscation,
        from: FROM.to_owned(),
        domain: None,
    }
}

fn file(index: u32) -> FileRef<'static> {
    FileRef {
        index,
        total_files: 12,
        real_name: REAL,
        parts: 40,
        file_size: 30_000_000,
    }
}

const LEVELS: [Obfuscation; 3] = [Obfuscation::None, Obfuscation::Names, Obfuscation::Full];

#[test]
fn the_same_seed_derives_the_same_identities() {
    for level in LEVELS {
        let a = plan(level);
        let b = plan(level);
        assert_eq!(a.article(&file(3), 7, 0), b.article(&file(3), 7, 0));
        let other = IdentityPlan {
            seed: JobSeed([8; 32]),
            ..plan(level)
        };
        assert_ne!(
            a.article(&file(3), 7, 0).message_id,
            other.article(&file(3), 7, 0).message_id
        );
    }
}

#[test]
fn message_ids_are_distinct_over_files_parts_and_attempts() {
    for level in LEVELS {
        let plan = plan(level);
        let mut seen = HashSet::new();
        for index in 0..12 {
            for part in 0..200 {
                for attempt in 0..3 {
                    let id = plan.article(&file(index), part, attempt).message_id;
                    assert!(seen.insert(id), "{level:?} repeated an id");
                }
            }
        }
        assert_eq!(seen.len(), 12 * 200 * 3);
    }
}

#[test]
fn the_message_id_local_part_is_32_lowercase_hex() {
    for level in LEVELS {
        let identity = plan(level).article(&file(0), 0, 0);
        let (local, domain) = identity.message_id.split_once('@').unwrap();
        assert_eq!(local.len(), 32);
        assert!(
            local
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        );
        assert_derived_domain(domain);
    }
}

fn assert_derived_domain(domain: &str) {
    let (name, tld) = domain.split_once('.').unwrap();
    assert_eq!(name.len(), 10, "{domain}");
    assert!(
        name.bytes().all(|byte| byte.is_ascii_lowercase()),
        "{domain}"
    );
    assert!(["com", "net", "org"].contains(&tld), "{domain}");
}

#[test]
fn the_domain_is_per_job_unless_full() {
    for level in [Obfuscation::None, Obfuscation::Names] {
        let plan = plan(level);
        let domains: HashSet<String> = (0..50)
            .map(|part| domain_of(&plan.article(&file(part % 12), part, 0)))
            .collect();
        assert_eq!(domains.len(), 1, "{level:?}");
    }
    let full = plan(Obfuscation::Full);
    let domains: HashSet<String> = (0..50)
        .map(|part| domain_of(&full.article(&file(0), part, 0)))
        .collect();
    assert!(domains.len() > 40, "{domains:?}");
    for level in LEVELS {
        let configured = IdentityPlan {
            domain: Some("news.example.invalid".to_owned()),
            ..plan(level)
        };
        assert_eq!(
            domain_of(&configured.article(&file(1), 5, 0)),
            "news.example.invalid"
        );
    }
}

fn domain_of(identity: &ArticleIdentity) -> String {
    identity.message_id.split_once('@').unwrap().1.to_owned()
}

#[test]
fn none_posts_the_real_name_and_the_configured_from() {
    let identity = plan(Obfuscation::None).article(&file(2), 4, 0);
    assert_eq!(
        identity.subject,
        "[03/12] - \"Holiday.Movie.2024.mkv\" yEnc (5/40) 30000000"
    );
    assert_eq!(identity.yenc_name, REAL);
    assert_eq!(identity.from, FROM);
}

#[test]
fn names_posts_one_derived_name_per_file() {
    let plan = plan(Obfuscation::Names);
    let first = plan.article(&file(2), 0, 0);
    let later = plan.article(&file(2), 30, 1);
    assert_eq!(first.yenc_name, later.yenc_name);
    assert_eq!(first.yenc_name.len(), 20);
    assert!(
        first
            .yenc_name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    );
    assert_eq!(
        first.subject,
        format!("[03/12] - \"{}\" yEnc (1/40) 30000000", first.yenc_name)
    );
    assert_eq!(first.from, FROM);
    assert_ne!(plan.article(&file(3), 0, 0).yenc_name, first.yenc_name);
}

#[test]
fn full_leaks_nothing_of_the_file_or_the_poster() {
    let plan = plan(Obfuscation::Full);
    let mut subjects = HashSet::new();
    let mut froms = HashSet::new();
    for part in 0..40 {
        let identity = plan.article(&file(2), part, 0);
        for value in [
            &identity.subject,
            &identity.yenc_name,
            &identity.from,
            &identity.message_id,
        ] {
            for leak in [
                "Holiday", "Movie", "2024", "mkv", "Poster", "poster", "example",
            ] {
                assert!(!value.contains(leak), "{value} carries {leak}");
            }
            assert!(!value.contains('['), "{value} carries a file number");
            assert!(!value.contains("yEnc"), "{value} carries a part count");
        }
        assert_eq!(identity.subject.len(), 32);
        let (local, domain) = identity.from.split_once('@').unwrap();
        assert_eq!(local.len(), 8);
        assert!(local.bytes().all(|byte| byte.is_ascii_lowercase()));
        assert_derived_domain(domain);
        subjects.insert(identity.subject);
        froms.insert(identity.from);
    }
    assert_eq!(subjects.len(), 40);
    assert_eq!(froms.len(), 40);
}

#[test]
fn the_nzb_subject_is_always_the_real_name() {
    for level in LEVELS {
        assert_eq!(
            plan(level).nzb_subject(&file(0)),
            "[01/12] - \"Holiday.Movie.2024.mkv\" yEnc (1/40) 30000000"
        );
    }
}

#[test]
fn the_file_number_pads_to_the_file_count() {
    let plan = plan(Obfuscation::None);
    let one = FileRef {
        index: 0,
        total_files: 1,
        real_name: "a.bin",
        parts: 1,
        file_size: 7,
    };
    assert_eq!(plan.nzb_subject(&one), "[1/1] - \"a.bin\" yEnc (1/1) 7");
    let many = FileRef {
        index: 6,
        total_files: 1_000,
        ..one
    };
    assert_eq!(
        plan.nzb_subject(&many),
        "[0007/1000] - \"a.bin\" yEnc (1/1) 7"
    );
}

#[test]
fn none_subjects_read_back_as_the_real_name() {
    let plan = plan(Obfuscation::None);
    for name in [
        REAL,
        "Some Show S01E02 (1080p).mkv",
        "a.b.c.part01.rar",
        "A \"Quoted\" Name.mkv",
        "Trailing space .mkv ",
    ] {
        let file = FileRef {
            real_name: name,
            ..file(0)
        };
        for subject in [plan.article(&file, 3, 0).subject, plan.nzb_subject(&file)] {
            let (read, _) = weaver_nzb::extract_filename(&subject).unwrap();
            assert_eq!(read, name.replace('"', "").trim(), "{subject}");
        }
    }
}

// A quote in the name leaves the subject; the yEnc name keeps it.
#[test]
fn quotes_leave_the_subject_and_stay_in_the_yenc_name() {
    let plan = plan(Obfuscation::None);
    let file = FileRef {
        real_name: "The \"Best\" Cut.mkv",
        ..file(0)
    };
    let identity = plan.article(&file, 0, 0);
    assert_eq!(
        identity.subject,
        "[01/12] - \"The Best Cut.mkv\" yEnc (1/40) 30000000"
    );
    assert_eq!(identity.yenc_name, "The \"Best\" Cut.mkv");
    assert_eq!(
        plan.nzb_subject(&file),
        "[01/12] - \"The Best Cut.mkv\" yEnc (1/40) 30000000"
    );
}

#[test]
fn every_level_passes_the_article_header_checks() {
    let groups = vec!["alt.binaries.test".to_owned()];
    let mut out = Vec::new();
    for level in LEVELS {
        let plan = plan(level);
        for part in 0..20 {
            let identity = plan.article(&file(part % 12), part, part % 3);
            let headers = PostHeaders {
                from: &identity.from,
                newsgroups: &groups,
                subject: &identity.subject,
                message_id: &identity.message_id,
                date_unix: 0,
            };
            let post = PostPart {
                name: &identity.yenc_name,
                file_size: 3,
                part: 1,
                total_parts: 1,
                begin: 0,
                line_length: 128,
                file_crc32: None,
            };
            build_article(&headers, &post, b"abc", &mut out)
                .unwrap_or_else(|error| panic!("{level:?}: {error}"));
        }
    }
}
