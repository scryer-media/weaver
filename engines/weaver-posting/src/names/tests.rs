// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_nntp::post_article::{PostArticleError, PostHeaders, write_headers, write_ybegin};

use super::*;
use crate::driver::DEFAULT_LINE_LENGTH;
use crate::geometry::MIN_ARTICLE_BYTES;
use crate::identity::{JobSeed, Obfuscation};

fn identity(obfuscation: Obfuscation) -> IdentityPlan {
    IdentityPlan {
        seed: JobSeed([5; 32]),
        obfuscation,
        from: "poster <poster@example.invalid>".into(),
        domain: Some("example.invalid".into()),
    }
}

fn xorshift(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

// What the article builder says of part `part` (1-based) of `file`: whether
// its Subject line passes and whether its `=ybegin` line passes, and the
// length of each line as the builder writes it.
fn built(
    identity: &IdentityPlan,
    file: &FileRef,
    parts: &FileParts,
    part: u32,
    line_length: usize,
) -> ((bool, usize), (bool, usize)) {
    let article = identity.article(file, part - 1, 0);
    let groups = vec!["alt.binaries.test".to_owned()];
    let headers = PostHeaders {
        from: &article.from,
        newsgroups: &groups,
        subject: &article.subject,
        message_id: &article.message_id,
        date_unix: 1_796_670_000,
    };
    let mut head = Vec::new();
    let subject_ok = match write_headers(&headers, &mut head) {
        Ok(()) => true,
        Err(PostArticleError::HeaderTooLong {
            header: "Subject", ..
        }) => false,
        Err(other) => panic!("{other}"),
    };
    let subject_line = "Subject: ".len() + article.subject.len();
    let range = parts.range(part - 1);
    let post_part = PostPart {
        name: &article.yenc_name,
        file_size: file.file_size,
        part,
        total_parts: file.parts,
        begin: range.start,
        line_length,
        file_crc32: None,
    };
    let mut body = Vec::new();
    let ybegin_ok = match write_ybegin(&post_part, range.end - range.start, &mut body) {
        Ok(()) => {
            let end = body.windows(2).position(|w| w == b"\r\n").unwrap();
            assert_eq!(end, ybegin_line_octets(&post_part));
            true
        }
        Err(PostArticleError::YbeginTooLong { octets }) => {
            assert_eq!(octets, ybegin_line_octets(&post_part));
            false
        }
        Err(other) => panic!("{other}"),
    };
    (
        (subject_ok, subject_line),
        (ybegin_ok, ybegin_line_octets(&post_part)),
    )
}

// Over names near the bound, part counts, file counts and every level, the
// check says a file fits exactly when the builder takes every part of it,
// and the widest lines it measures are the last part's lines as the builder
// writes them, octet for octet.
#[test]
fn the_check_and_the_builder_agree() {
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let article_bytes = MIN_ARTICLE_BYTES;
    let mut refused = [0usize; 2];
    let mut passed = 0usize;
    for round in 0..600u32 {
        let obfuscation =
            [Obfuscation::None, Obfuscation::Names, Obfuscation::Full][round as usize % 3];
        let identity = identity(obfuscation);
        let parts_wanted = 1 + (xorshift(&mut seed) % 120) as u32;
        let tail = 1 + xorshift(&mut seed) % article_bytes;
        let file_size = u64::from(parts_wanted - 1) * article_bytes + tail;
        let parts = FileParts::new(file_size, article_bytes).unwrap();
        assert_eq!(parts.count(), parts_wanted);
        let total_files =
            [1u32, 9, 10, 99, 100, 999, 1000, 20_123][xorshift(&mut seed) as usize % 8];
        let index = (xorshift(&mut seed) % u64::from(total_files)) as u32;
        let line_length = [DEFAULT_LINE_LENGTH, 64, 997][xorshift(&mut seed) as usize % 3];
        // Names from far inside the bound to past it, some with quotes.
        let len = 880 + (xorshift(&mut seed) % 120) as usize;
        let quotes = (xorshift(&mut seed) % 4) as usize;
        let mut name = "q".repeat(len - quotes);
        for at in 0..quotes {
            name.insert(1 + at * 3, '"');
        }
        let file = FileRef {
            index,
            total_files,
            real_name: &name,
            parts: parts.count(),
            file_size,
        };

        let fits = lines_fit(&identity, &file, line_length);
        let widest = identity.widest_lines(&file);
        let last = built(&identity, &file, &parts, parts.count(), line_length);
        assert_eq!(
            header_line_octets("Subject", widest.subject_octets),
            last.0.1,
            "{obfuscation:?} {len} {total_files}"
        );
        assert_eq!(
            widest.yenc_name.len(),
            identity.article(&file, 0, 0).yenc_name.len()
        );
        // Every part passes when the check passes, and the last part fails
        // when it refuses; earlier parts are never wider than the last.
        let mut every_part = true;
        for part in [1, parts.count() / 2 + 1, parts.count()] {
            let ((subject_ok, subject_line), (ybegin_ok, ybegin_line)) =
                built(&identity, &file, &parts, part, line_length);
            assert!(subject_line <= last.0.1 && ybegin_line <= last.1.1);
            every_part &= subject_ok && ybegin_ok;
        }
        assert_eq!(fits, every_part, "{obfuscation:?} {len} {total_files}");
        assert_eq!(fits, last.0.0 && last.1.0);
        match (last.0.0, last.1.0) {
            (true, true) => passed += 1,
            (false, _) => refused[0] += 1,
            (true, false) => refused[1] += 1,
        }
    }
    // The sample reaches both sides of the bound.
    assert!(passed > 0 && refused[1] > 0, "{passed} {refused:?}");
}

// A part counter one digit wider moves the `=ybegin` line past the bound:
// a name that fits for nine parts does not for ten.
#[test]
fn a_tenth_part_moves_a_name_past_the_bound() {
    let identity = identity(Obfuscation::None);
    // "=ybegin part=9 total=9 line=128 size=589825 name=": 49 octets.
    let name = "n".repeat(998 - 49);
    let nine = FileRef {
        index: 0,
        total_files: 2,
        real_name: &name,
        parts: 9,
        file_size: 589_825,
    };
    assert!(lines_fit(&identity, &nine, DEFAULT_LINE_LENGTH));
    let ten = FileRef { parts: 10, ..nine };
    assert!(!lines_fit(&identity, &ten, DEFAULT_LINE_LENGTH));
}

// A listed name is whole up to the display bound, and is cut in its middle
// on character boundaries past it.
#[test]
fn listed_names_are_cut_for_display() {
    let short = "s".repeat(LISTED_HEAD_BYTES + LISTED_TAIL_BYTES);
    assert_eq!(listed(&short), short);
    let long = format!("{}{}", "é".repeat(200), "t".repeat(300));
    let cut = listed(&long);
    assert!(cut.len() <= LISTED_HEAD_BYTES + LISTED_TAIL_BYTES + "…".len());
    assert!(cut.starts_with(&"é".repeat(LISTED_HEAD_BYTES / 2)));
    assert!(cut.ends_with(&format!("…{}", "t".repeat(LISTED_TAIL_BYTES))));
}

#[test]
fn reasons_are_stable() {
    let codes: Vec<&str> = RenameReason::ALL
        .iter()
        .map(|reason| reason.code())
        .collect();
    assert_eq!(
        codes,
        [
            "NOT_UTF8",
            "CONTROL_CHARACTER",
            "NOT_ALLOWED_IN_PAR3",
            "TOO_LONG",
            "DUPLICATE_AFTER_CLEANING",
            "SAME_NAME_IN_ANOTHER_FOLDER",
        ]
    );
    let mut reasons = RenameReasons::default();
    reasons.insert(RenameReason::TooLong);
    reasons.insert(RenameReason::NotUtf8);
    assert_eq!(RenameReasons::from_bits(reasons.bits()), Some(reasons));
    assert_eq!(
        reasons.iter().collect::<Vec<_>>(),
        [RenameReason::NotUtf8, RenameReason::TooLong]
    );
    assert_eq!(RenameReasons::from_bits(0), None);
    assert_eq!(RenameReasons::from_bits(1 << 6), None);
}

// The set names of `raws`, with or without (c).
fn set(raws: &[&[u8]], par3: bool) -> Vec<(String, RenameReasons)> {
    let (names, reasons) = clean_names(raws, par3, None);
    names.into_iter().zip(reasons).collect()
}

fn one(raw: &[u8], par3: bool) -> (String, RenameReasons) {
    set(&[raw], par3).remove(0)
}

// The posted names of files read as `raws`, each of `size` bytes.
fn post(raws: &[&[u8]], rules: Rules<'_>, size: u64) -> Vec<(String, RenameReasons)> {
    let sizes = vec![size; raws.len()];
    let (names, reasons) = posted_names(raws, &sizes, rules.lines);
    names.into_iter().zip(reasons).collect()
}

fn posted(raw: &[u8], rules: Rules<'_>, size: u64) -> (String, RenameReasons) {
    post(&[raw], rules, size).remove(0)
}

fn reasons(list: &[RenameReason]) -> RenameReasons {
    let mut reasons = RenameReasons::default();
    for reason in list {
        reasons.insert(*reason);
    }
    reasons
}

// (a): each run of bytes that are not UTF-8 is one `_`, in both names.
#[test]
fn bytes_that_are_not_utf8_become_one_mark_a_run() {
    let (name, why) = one(b"a\xff\xfeb/\xc3x.bin", false);
    assert_eq!(name, "a_b/_x.bin");
    assert_eq!(why, reasons(&[RenameReason::NotUtf8]));
    assert_eq!(one(b"\xffa\xff", false).0, "_a_");
    assert_eq!(
        posted(b"a\xff\xfeb/\xc3x.bin", Rules::BASIC, 1),
        ("_x.bin".to_owned(), reasons(&[RenameReason::NotUtf8]))
    );
}

// (b): each control character is one `_`; other text is kept as it is.
#[test]
fn control_characters_become_marks() {
    let (name, why) = one("a\u{1}\u{7f}b\u{85}ü.bin".as_bytes(), false);
    assert_eq!(name, "a__b_ü.bin");
    assert_eq!(why, reasons(&[RenameReason::ControlCharacter]));
    let kept = "Show: a \"b\" <c>?.mkv";
    assert_eq!(
        one(kept.as_bytes(), false),
        (kept.to_owned(), RenameReasons::default())
    );
    assert_eq!(
        posted(kept.as_bytes(), Rules::BASIC, 1),
        (kept.to_owned(), RenameReasons::default())
    );
}

// (c): with PAR3 each part of a set name becomes one `par3-rs` takes. A
// posted name is not held to it.
#[test]
fn par3_names_are_made_ones_par3_takes() {
    let cases: [(&str, &str); 7] = [
        ("a\\b:c?d*e\"f<g>h|i.bin", "a_b_c_d_e_f_g_h_i.bin"),
        ("dir. /name. .", "dir/name"),
        ("x/...", "x/_"),
        ("CON.txt", "_CON.txt"),
        ("sub/com1", "sub/_com1"),
        ("plain/name.bin", "plain/name.bin"),
        ("tab\u{9}.bin", "tab_.bin"),
    ];
    for (raw, want) in cases {
        let (name, why) = one(raw.as_bytes(), true);
        assert_eq!(name, want, "{raw:?}");
        let changed = raw != want;
        assert_eq!(
            why.contains(RenameReason::NotAllowedInPar3),
            changed && !raw.contains('\t'),
            "{raw:?}"
        );
        for part in name.split('/') {
            assert!(validate_component(part).is_ok(), "{name:?}");
        }
    }
    // A part past 255 bytes keeps its extension.
    let raw = format!("{}.mkv", "é".repeat(200));
    let (name, why) = one(raw.as_bytes(), true);
    assert_eq!(name.len(), 254);
    assert!(name.ends_with("é.mkv"));
    assert_eq!(why, reasons(&[RenameReason::NotAllowedInPar3]));
    // Without PAR3 none of it applies, and a posted name never takes it.
    assert_eq!(one(b"CON:.txt.", false).0, "CON:.txt.");
    let identity = identity(Obfuscation::None);
    assert_eq!(
        posted(b"d/CON:.txt.", lines(&identity, 2), 1).0,
        "CON:.txt."
    );
}

fn lines(identity: &IdentityPlan, total_files: u32) -> Rules<'_> {
    Rules {
        par3: false,
        lines: Some(Lines {
            identity,
            article_bytes: MIN_ARTICLE_BYTES,
            line_length: DEFAULT_LINE_LENGTH,
            total_files,
            recovery: &[],
        }),
    }
}

// Ten parts of 64 KiB: the `=ybegin` line's prefix
// "=ybegin part=10 total=10 line=128 size=589825 name=" is 51 octets.
const TEN_PARTS: u64 = 9 * MIN_ARTICLE_BYTES + 1;

// (d): the longest name that fits is kept; one byte longer loses exactly
// that byte, from the end of its stem.
#[test]
fn the_longest_name_that_fits_is_kept_and_one_more_byte_is_cut() {
    let identity = identity(Obfuscation::None);
    let rules = lines(&identity, 2);
    let fits = format!("{}.mkv", "f".repeat(998 - 51 - 4));
    assert_eq!(
        posted(fits.as_bytes(), rules, TEN_PARTS),
        (fits.clone(), RenameReasons::default())
    );
    let over = format!("{}g.mkv", "f".repeat(998 - 51 - 4));
    let (name, why) = posted(over.as_bytes(), rules, TEN_PARTS);
    assert_eq!(name, fits);
    assert_eq!(why, reasons(&[RenameReason::TooLong]));
}

// (d): only the posted name, the set name's last part, is measured and
// cut; it keeps its extension, and a cut ends on a character boundary.
#[test]
fn shortening_cuts_the_posted_name_only() {
    let identity = identity(Obfuscation::None);
    let rules = lines(&identity, 2);
    // 994 bytes; 51 + 994 = 1045, 47 over.
    let c = format!("{}.mkv", "c".repeat(990));
    let raw = format!("{}/{}/{c}", "a".repeat(400), "b".repeat(300));
    let (name, why) = posted(raw.as_bytes(), rules, TEN_PARTS);
    assert_eq!(name, format!("{}.mkv", "c".repeat(943)));
    assert_eq!(why, reasons(&[RenameReason::TooLong]));
    // Folders are not posted, so they never make a name too long.
    let raw = format!("{}file.bin", "x/".repeat(600));
    assert_eq!(
        posted(raw.as_bytes(), rules, TEN_PARTS),
        ("file.bin".to_owned(), RenameReasons::default())
    );
    // Two-byte characters: the cut ends on a boundary, so it may take one
    // byte more than it needs.
    let raw = format!("{}.bin", "é".repeat(480));
    let (name, _) = posted(raw.as_bytes(), rules, TEN_PARTS);
    assert!(name.ends_with("é.bin"));
    assert!(
        (998 - 51 - 1..=998 - 51).contains(&name.len()),
        "{}",
        name.len()
    );
}

// Under Names and Full the derived name is posted, so no name is cut.
#[test]
fn obfuscated_names_are_never_cut() {
    for obfuscation in [Obfuscation::Names, Obfuscation::Full] {
        let identity = identity(obfuscation);
        let last = format!("{}.mkv", "b".repeat(900));
        let raw = format!("{}/{last}", "a".repeat(250));
        let (name, why) = posted(raw.as_bytes(), lines(&identity, 2), TEN_PARTS);
        assert_eq!((name, why), (last, RenameReasons::default()));
    }
}

// (e): the later set name in byte order takes the first free ` (n)`, past
// any name another entry has.
#[test]
fn names_that_clean_alike_are_told_apart() {
    let raws: [&[u8]; 4] = [b"a\x01.bin", b"a\x02.bin", b"a\x03.bin", b"a_ (2).bin"];
    let cleaned = set(&raws, false);
    let names: Vec<&str> = cleaned.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["a_.bin", "a_ (3).bin", "a_ (4).bin", "a_ (2).bin"]);
    assert_eq!(
        cleaned[1].1,
        reasons(&[
            RenameReason::ControlCharacter,
            RenameReason::DuplicateAfterCleaning
        ])
    );
    assert_eq!(cleaned[3].1, RenameReasons::default());
    // No extension: the mark goes at the end.
    let raws: [&[u8]; 2] = [b"x\x01", b"x\x02"];
    let names: Vec<String> = set(&raws, false)
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(names, ["x_", "x_ (2)"]);
}

// (e) over posted names: a file whose last part another file in another
// folder has takes ` (n)` for SAME_NAME_IN_ANOTHER_FOLDER; one that only
// cleaning made the same takes it for DUPLICATE_AFTER_CLEANING.
#[test]
fn posted_names_are_unique_across_folders() {
    let raws: [&[u8]; 4] = [b"a/x.bin", b"b/x.bin", b"c/x\x01.bin", b"d/x_.bin"];
    let cleaned = post(&raws, Rules::BASIC, 1);
    let names: Vec<&str> = cleaned.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["x.bin", "x (2).bin", "x_.bin", "x_ (2).bin"]);
    assert_eq!(cleaned[0].1, RenameReasons::default());
    assert_eq!(
        cleaned[1].1,
        reasons(&[RenameReason::SameNameInAnotherFolder])
    );
    assert_eq!(cleaned[2].1, reasons(&[RenameReason::ControlCharacter]));
    assert_eq!(
        cleaned[3].1,
        reasons(&[RenameReason::DuplicateAfterCleaning])
    );
}

// (e) over posted names, told apart as the NZB's hash entries tell them:
// two names that differ only by spaces at their ends are the same name, and
// the later is renamed.
#[test]
fn posted_names_differing_only_by_end_spaces_are_made_unique() {
    let cleaned = post(&[b"clip.bin", b"clip.bin "], Rules::BASIC, 1);
    let names: Vec<&str> = cleaned.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["clip.bin", "clip (2).bin "]);
    assert_eq!(
        cleaned[1].1,
        reasons(&[RenameReason::DuplicateAfterCleaning])
    );
    let keys: std::collections::HashSet<&str> = names.iter().map(|name| hash_name(name)).collect();
    assert_eq!(keys.len(), 2);
}

// (e) over posted names: a recovery file's posted name is never a payload
// file's, even the first that has it.
#[test]
fn a_recovery_file_holds_its_posted_name() {
    let identity = identity(Obfuscation::None);
    let recovery = ["set.par2".to_owned(), "set.vol0+1.par2".to_owned()];
    let rules = Rules {
        par3: false,
        lines: Some(Lines {
            identity: &identity,
            article_bytes: MIN_ARTICLE_BYTES,
            line_length: DEFAULT_LINE_LENGTH,
            total_files: 4,
            recovery: &recovery,
        }),
    };
    let cleaned = post(&[b"a/set.par2", b"b/set.par2"], rules, 1);
    let names: Vec<&str> = cleaned.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["set (2).par2", "set (3).par2"]);
    assert_eq!(
        cleaned[0].1,
        reasons(&[RenameReason::DuplicateAfterCleaning])
    );
    assert_eq!(
        cleaned[1].1,
        reasons(&[RenameReason::SameNameInAnotherFolder])
    );
}

// (e) over set names: a file whose cleaned name is a folder another entry
// sits in, or an empty folder's, is renamed; the folder keeps its name.
#[test]
fn a_file_never_takes_a_folders_set_name() {
    let mut walked = Walked::default();
    for raw in [&b"foo\n"[..], b"foo_/bar.bin", b"gone\x01"] {
        walked.files.push(walked_file(raw));
        walked.raw.files.push(raw.to_vec());
    }
    walked.raw.empty_dirs.push(b"gone_".to_vec());
    let renames = name_walked(&mut walked, Rules::BASIC);
    let names: Vec<&str> = walked.files.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["foo_ (2)", "foo_/bar.bin", "gone_ (2)"]);
    assert_eq!(walked.empty_dirs, ["gone_"]);
    assert_eq!(renames.count, 2);
    assert!(renames.listed.iter().all(|rename| {
        rename
            .reasons
            .contains(RenameReason::DuplicateAfterCleaning)
    }));
}

// (e) with (d): a mark that would pass the bound is kept, and the stem is
// cut for it.
#[test]
fn a_mark_past_the_bound_cuts_the_stem() {
    let identity = identity(Obfuscation::None);
    let rules = lines(&identity, 3);
    let stem = "s".repeat(998 - 51 - 4 - 1);
    let first = format!("{stem}\u{1}.mkv");
    let second = format!("{stem}\u{2}.mkv");
    let cleaned = post(&[first.as_bytes(), second.as_bytes()], rules, TEN_PARTS);
    assert_eq!(cleaned[0].0, format!("{stem}_.mkv"));
    assert_eq!(
        cleaned[1].0,
        format!("{} (2).mkv", "s".repeat(stem.len() + 1 - 4))
    );
    assert!(cleaned[1].1.contains(RenameReason::TooLong));
}

fn walked_file(raw: &[u8]) -> crate::walk::WalkedFile {
    crate::walk::WalkedFile {
        path: std::path::PathBuf::from("/base").join(String::from_utf8_lossy(raw).as_ref()),
        name: String::new(),
        posted: String::new(),
        size: 1,
        modified: crate::walk::FileTime { secs: 0, nanos: 0 },
    }
}

// The walk's names are cleaned and its renames listed: the first 20 by set
// name, and the exact count. Without article lines (7z mode) no posted name
// is listed.
#[test]
fn more_than_twenty_renames_list_twenty_and_count_all() {
    let mut walked = Walked::default();
    for index in (0..25).rev() {
        let raw = format!("f{index:02}\u{1}.bin").into_bytes();
        walked.files.push(walked_file(&raw));
        walked.raw.files.push(raw);
    }
    walked.raw.files.reverse();
    walked.files.reverse();
    let renames = name_walked(&mut walked, Rules::BASIC);
    assert_eq!(renames.count, 25);
    assert_eq!(renames.listed.len(), MAX_LISTED_RENAMES);
    assert_eq!(renames.listed[0].from, "f00\u{1}.bin");
    assert_eq!(renames.listed[0].set_name, "f00_.bin");
    assert_eq!(renames.listed[0].to, None);
    assert_eq!(renames.listed[19].set_name, "f19_.bin");
    assert_eq!(walked.files[24].name, "f24_.bin");
    assert_eq!(walked.files[24].posted, "f24_.bin");
}

// In direct mode a file posted under its set name's last part is not a
// rename; a posted name made unique, or cleaned, is, beside its set name.
#[test]
fn a_folder_left_off_the_posted_name_is_not_a_rename() {
    let identity = identity(Obfuscation::None);
    let mut walked = Walked::default();
    for raw in [&b"d/a.bin"[..], b"e/a.bin", b"f/b\x01.bin"] {
        walked.files.push(walked_file(raw));
        walked.raw.files.push(raw.to_vec());
    }
    let renames = name_walked(&mut walked, lines(&identity, 3));
    let posted: Vec<&str> = walked.files.iter().map(|f| f.posted.as_str()).collect();
    let names: Vec<&str> = walked.files.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(posted, ["a.bin", "a (2).bin", "b_.bin"]);
    assert_eq!(names, ["d/a.bin", "e/a.bin", "f/b_.bin"]);
    assert_eq!(
        renames,
        Renames {
            listed: vec![
                Rename {
                    from: "e/a.bin".into(),
                    to: Some("a (2).bin".into()),
                    set_name: "e/a.bin".into(),
                    reasons: reasons(&[RenameReason::SameNameInAnotherFolder]),
                },
                Rename {
                    from: "f/b\u{1}.bin".into(),
                    to: Some("b_.bin".into()),
                    set_name: "f/b_.bin".into(),
                    reasons: reasons(&[RenameReason::ControlCharacter]),
                },
            ],
            count: 2,
        }
    );
}

// Shortened names pass the builder for every part, at every level.
#[test]
fn shortened_names_pass_the_builder() {
    let mut seed = 0x51_7cc1_b727_220au64;
    for round in 0..300u32 {
        let obfuscation =
            [Obfuscation::None, Obfuscation::Names, Obfuscation::Full][round as usize % 3];
        let identity = identity(obfuscation);
        let parts_wanted = 1 + (xorshift(&mut seed) % 120) as u32;
        let file_size = u64::from(parts_wanted - 1) * MIN_ARTICLE_BYTES + 1;
        let parts = FileParts::new(file_size, MIN_ARTICLE_BYTES).unwrap();
        let total_files = [1u32, 9, 10, 999, 20_123][xorshift(&mut seed) as usize % 5];
        let line_length = [DEFAULT_LINE_LENGTH, 64, 997][xorshift(&mut seed) as usize % 3];
        let len = 800 + (xorshift(&mut seed) % 400) as usize;
        let mut raw = String::from("folder/");
        while raw.len() < len {
            raw.push_str("é\"q");
        }
        raw.push_str(".bin");
        let rules = Rules {
            par3: round % 2 == 0,
            lines: Some(Lines {
                identity: &identity,
                article_bytes: MIN_ARTICLE_BYTES,
                line_length,
                total_files,
                recovery: &[],
            }),
        };
        let (name, _) = posted(raw.as_bytes(), rules, file_size);
        assert!(!name.contains('/'));
        let file = FileRef {
            index: total_files - 1,
            total_files,
            real_name: &name,
            parts: parts.count(),
            file_size,
        };
        assert!(lines_fit(&identity, &file, line_length), "{name}");
        for part in [1, parts.count()] {
            let ((subject_ok, _), (ybegin_ok, _)) =
                built(&identity, &file, &parts, part, line_length);
            assert!(subject_ok && ybegin_ok, "{name}");
        }
    }
}

// Each duplicate of a name tries its candidates from where the one before
// stopped, so many entries with one name try one candidate each.
#[test]
fn duplicates_of_one_name_do_not_search_from_the_start() {
    let names: Vec<String> = std::iter::repeat_n("sample.bin".to_owned(), 2_000).collect();
    let mut tries = 0usize;
    let renamed = suffix_taken(&names, &HashSet::new(), as_is, |_, n| {
        tries += 1;
        let mut name = "sample.bin".to_owned();
        add_suffix(&mut name, n);
        (name, RenameReasons::default())
    });
    assert_eq!(tries, names.len() - 1);
    let given: Vec<&str> = renamed.iter().map(|(_, name, _)| name.as_str()).collect();
    assert_eq!(given[0], "sample (2).bin");
    assert_eq!(given[1_998], "sample (2000).bin");

    // A taken candidate is still skipped.
    let names: Vec<String> = ["a.bin", "a (2).bin", "a.bin", "a.bin"]
        .map(str::to_owned)
        .to_vec();
    let renamed = suffix_taken(&names, &HashSet::new(), as_is, |_, n| {
        let mut name = "a.bin".to_owned();
        add_suffix(&mut name, n);
        (name, RenameReasons::default())
    });
    let given: Vec<&str> = renamed.iter().map(|(_, name, _)| name.as_str()).collect();
    assert_eq!(given, ["a (3).bin", "a (4).bin"]);
}
