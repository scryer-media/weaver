// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::types::{NzbMeta, NzbSegment};

const GROUPS: [&str; 2] = ["alt.binaries.test", "alt.binaries.misc"];
const PASSWORD: &str = "open sesame";

fn delivered_part(ids: &[&str], encoded_bytes: u32) -> PostedPart {
    PostedPart::Delivered {
        message_ids: ids.iter().map(|id| (*id).to_owned()).collect(),
        encoded_bytes,
    }
}

fn posted_file(name: &str, size: u64, article_size: u64, parts: Vec<PostedPart>) -> PostedFile {
    let seed = name.len() as u8;
    PostedFile {
        name: name.to_owned(),
        size,
        cut: PostedCut::Fixed { article_size },
        crc32: u32::from_be_bytes([seed, 1, 2, 3]),
        blake3: [seed; 32],
        par2_blake3_pin: None,
        parts,
    }
}

// Three files: one with a part posted twice, one non-ASCII single part, one
// with a part left out. Every encoded size is distinct so a test can find a
// segment by it.
fn manifest() -> PostedManifest {
    PostedManifest {
        files: vec![
            posted_file(
                "Show Name (2026) [1080p] & 'Cut'.mkv",
                2500,
                1000,
                vec![
                    delivered_part(&["a1@example.invalid"], 1101),
                    delivered_part(&["a2@example.invalid", "a2.again@example.invalid"], 1102),
                    delivered_part(&["a3@example.invalid"], 563),
                ],
            ),
            posted_file(
                "Ünïcødé 名前.nfo",
                10,
                1000,
                vec![delivered_part(&["b1@example.invalid"], 44)],
            ),
            posted_file(
                "the yEnc file.bin",
                3000,
                1000,
                vec![
                    delivered_part(&["c1@example.invalid"], 1104),
                    PostedPart::Omitted,
                    delivered_part(&["c3@example.invalid"], 1105),
                ],
            ),
        ],
        groups: GROUPS.iter().map(|group| (*group).to_owned()).collect(),
        password_in_nzb: Some(PASSWORD.to_owned()),
    }
}

// The subject a poster writes: the name with every `"` removed, and the
// file's size after the part count.
fn subject(index: usize, count: usize, name: &str, parts: usize, size: u64) -> String {
    let name = name.replace('"', "");
    format!(
        "[{}/{count}] - \"{name}\" yEnc (1/{parts}) {size}",
        index + 1
    )
}

fn hash_tags(manifest: &PostedManifest) -> Vec<(String, String)> {
    let files: Vec<(&str, u32, [u8; 32])> = manifest
        .files
        .iter()
        .map(|file| (file.name.as_str(), file.crc32, file.blake3))
        .collect();
    let pins: Vec<(&str, [u8; 32])> = manifest
        .files
        .iter()
        .filter_map(|file| Some((file.name.as_str(), file.par2_blake3_pin?)))
        .collect();
    let mut tags = file_hash_tags(&files);
    tags.extend(par2_pin_tags(&pins));
    tags
}

// The NZB a poster writes for `manifest`.
fn nzb_for(manifest: &PostedManifest) -> Nzb {
    let mut tags = vec![("category".to_owned(), "TV".to_owned())];
    tags.extend(hash_tags(manifest));
    let count = manifest.files.len();
    Nzb {
        meta: NzbMeta {
            title: Some("A Post".to_owned()),
            password: manifest.password_in_nzb.clone(),
            passwords: manifest.password_in_nzb.iter().cloned().collect(),
            tags,
        },
        files: manifest
            .files
            .iter()
            .enumerate()
            .map(|(index, file)| NzbFile {
                poster: "Poster <poster@example.invalid>".to_owned(),
                subject: subject(index, count, &file.name, file.parts.len(), file.size),
                date: 1_796_670_000,
                groups: manifest.groups.clone(),
                segments: file
                    .parts
                    .iter()
                    .enumerate()
                    .filter_map(|(part, posted)| match posted {
                        PostedPart::Delivered {
                            message_ids,
                            encoded_bytes,
                        } => Some(NzbSegment {
                            number: part as u32 + 1,
                            bytes: *encoded_bytes,
                            message_ids: message_ids.clone(),
                        }),
                        PostedPart::Omitted => None,
                    })
                    .collect(),
            })
            .collect(),
    }
}

fn text(nzb: &Nzb) -> String {
    String::from_utf8(write_nzb(nzb).unwrap()).unwrap()
}

fn check(text: &str, manifest: &PostedManifest) -> Vec<NzbCheckFault> {
    check_posted_nzb(text.as_bytes(), manifest)
}

// `text` with the first `from` replaced by `to`.
fn edited(text: &str, from: &str, to: &str) -> String {
    assert!(text.contains(from), "{from:?} is not in the document");
    text.replacen(from, to, 1)
}

fn tag_index(nzb: &Nzb, key: &str, name: &str) -> usize {
    nzb.meta
        .tags
        .iter()
        .position(|(k, v)| k == key && v.ends_with(&format!("  {name}")))
        .unwrap()
}

#[test]
fn a_written_nzb_passes_every_check() {
    let manifest = manifest();
    let faults = check(&text(&nzb_for(&manifest)), &manifest);
    assert!(faults.is_empty(), "{faults:?}");
}

// (1)

#[test]
fn a_document_the_parser_refuses_is_a_parse_fault() {
    let faults = check("not an nzb", &manifest());
    assert!(matches!(
        faults.as_slice(),
        [NzbCheckFault::Parse {
            file: None,
            problem: ParseProblem::Refused(_)
        }]
    ));
}

#[test]
fn a_segment_the_parser_drops_is_a_parse_fault() {
    let manifest = manifest();
    let written = text(&nzb_for(&manifest));
    let doc = edited(
        &written,
        "</segments>",
        "\t<segment bytes=\"0\" number=\"9\">dropped@example.invalid</segment>\n\t\t</segments>",
    );
    assert_eq!(
        check(&doc, &manifest),
        [NzbCheckFault::Parse {
            file: None,
            problem: ParseProblem::DroppedSegments(1)
        }]
    );
}

#[test]
fn a_file_the_parser_drops_is_a_parse_fault() {
    let manifest = manifest();
    let written = text(&nzb_for(&manifest));
    let doc = edited(
        &written,
        "</nzb>",
        "\t<file poster=\"p\" date=\"1\" subject=\"s\"><groups><group>g</group></groups><segments></segments></file>\n</nzb>",
    );
    assert_eq!(
        check(&doc, &manifest),
        [NzbCheckFault::Parse {
            file: None,
            problem: ParseProblem::DroppedFiles(1)
        }]
    );
}

#[test]
fn a_repeated_number_beyond_the_posted_extra_ids_is_a_parse_fault() {
    let manifest = manifest();
    let written = text(&nzb_for(&manifest));
    let line = "<segment bytes=\"1101\" number=\"1\">a1@example.invalid</segment>\n";
    let doc = edited(&written, line, &format!("{line}\t\t\t{line}"));
    assert_eq!(
        check(&doc, &manifest),
        [NzbCheckFault::Parse {
            file: Some(0),
            problem: ParseProblem::DuplicateNumbers {
                found: 2,
                allowed: 1
            }
        }]
    );
}

#[test]
fn a_repeated_message_id_in_a_file_is_a_parse_fault() {
    let manifest = manifest();
    let written = text(&nzb_for(&manifest));
    let line = "<segment bytes=\"1101\" number=\"1\">a1@example.invalid</segment>\n";
    let doc = edited(
        &written,
        line,
        &format!("{line}\t\t\t<segment bytes=\"1101\" number=\"9\">a1@example.invalid</segment>\n"),
    );
    assert_eq!(
        check(&doc, &manifest),
        [NzbCheckFault::Parse {
            file: Some(0),
            problem: ParseProblem::DuplicateMessageIds(1)
        }]
    );
}

// (2)

#[test]
fn a_document_that_changes_when_rewritten_is_a_round_trip_fault() {
    let manifest = manifest();
    let written = text(&nzb_for(&manifest));
    // The parser resolves a reference to a character XML forbids, which the
    // writer then refuses to write back.
    let doc = edited(
        &written,
        "<head>\n",
        "<head>\n\t\t<meta type=\"note\">a&#1;b</meta>\n",
    );
    let faults = check(&doc, &manifest);
    assert!(
        matches!(
            faults.as_slice(),
            [NzbCheckFault::RoundTrip(RoundTripBreak::Unwritable(_))]
        ),
        "{faults:?}"
    );
}

// (3)

#[test]
fn files_out_of_posted_order_are_a_files_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.files.swap(0, 2);
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Files {
            expected: 3,
            found: 3,
            missing: vec![],
            repeated: vec![],
            unknown: vec![],
            out_of_order: true
        }]
    );
}

#[test]
fn a_missing_file_is_a_files_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.files.pop();
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Files {
            expected: 3,
            found: 2,
            missing: vec![2],
            repeated: vec![],
            unknown: vec![],
            out_of_order: false
        }]
    );
}

// (4)

#[test]
fn a_subject_naming_another_file_is_a_name_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.files[1].subject = subject(1, 3, "other.nfo", 1, 10);
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Name {
            file: 1,
            name: "Ünïcødé 名前.nfo".to_owned(),
            filename: Some("other.nfo".to_owned()),
            extracted: Some("other.nfo".to_owned()),
        }]
    );
}

// (5)

#[test]
fn a_delivered_part_missing_from_the_document_is_a_parts_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.files[0].segments.pop();
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Parts {
            file: 0,
            name: manifest.files[0].name.clone(),
            missing: vec![3],
            extra: vec![],
            subject_total: Some(3),
            part_count: 3,
        }]
    );
}

#[test]
fn a_subject_counting_other_parts_is_a_parts_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.files[2].subject = subject(2, 3, &manifest.files[2].name, 2, manifest.files[2].size);
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Parts {
            file: 2,
            name: manifest.files[2].name.clone(),
            missing: vec![],
            extra: vec![],
            subject_total: Some(2),
            part_count: 3,
        }]
    );
}

// (6)

#[test]
fn sizes_that_disagree_are_a_sizes_fault() {
    let mut manifest = manifest();
    let nzb = nzb_for(&manifest);
    manifest.files[0].size = 3001;
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Sizes {
            file: 0,
            name: manifest.files[0].name.clone(),
            problem: SizeProblem::PartCount {
                expected: 4,
                found: 3
            },
        }]
    );

    manifest.files[0].size = 0;
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Sizes {
            file: 0,
            name: manifest.files[0].name.clone(),
            problem: SizeProblem::ZeroSize,
        }]
    );

    manifest.files[0].size = 2500;
    manifest.files[0].cut = PostedCut::Fixed { article_size: 0 };
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Sizes {
            file: 0,
            name: manifest.files[0].name.clone(),
            problem: SizeProblem::ZeroArticleSize,
        }]
    );
}

// A file cut into parts of listed sizes: as many parts as sizes, which add
// up to the file.
#[test]
fn listed_part_sizes_are_checked_against_the_file() {
    let mut manifest = manifest();
    let nzb = nzb_for(&manifest);
    let mut check_cut = |part_sizes: &[u64]| {
        manifest.files[0].cut = PostedCut::Listed {
            part_sizes: part_sizes.to_vec(),
        };
        check(&text(&nzb), &manifest)
    };
    assert_eq!(check_cut(&[1100, 400, 1000]), []);
    let fault = |problem| NzbCheckFault::Sizes {
        file: 0,
        name: "Show Name (2026) [1080p] & 'Cut'.mkv".to_owned(),
        problem,
    };
    assert_eq!(
        check_cut(&[1100, 1400]),
        [fault(SizeProblem::PartCount {
            expected: 2,
            found: 3
        })]
    );
    assert_eq!(
        check_cut(&[1100, 400, 999]),
        [fault(SizeProblem::PartSizes {
            expected: 2500,
            found: 2499
        })]
    );
}

#[test]
fn a_segment_size_other_than_posted_is_a_sizes_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.files[2].segments[1].bytes = 999;
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Sizes {
            file: 2,
            name: manifest.files[2].name.clone(),
            problem: SizeProblem::EncodedBytes {
                part: 3,
                expected: 1105,
                found: 999
            },
        }]
    );
}

// (7)

#[test]
fn an_id_not_posted_for_its_part_is_a_message_id_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.files[2].segments[1].message_ids = vec!["stranger@example.invalid".to_owned()];
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::MessageIds {
            file: 2,
            name: manifest.files[2].name.clone(),
            part: 3,
            problem: MessageIdProblem::NotPosted {
                id: "stranger@example.invalid".to_owned()
            },
        }]
    );
}

#[test]
fn ids_out_of_posted_order_are_a_message_id_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.files[0].segments[1].message_ids.reverse();
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::MessageIds {
            file: 0,
            name: manifest.files[0].name.clone(),
            part: 2,
            problem: MessageIdProblem::NotAsPosted,
        }]
    );
}

#[test]
fn an_id_twice_in_the_document_is_a_message_id_fault() {
    let mut manifest = manifest();
    // Posted so: the same ID handed out for two files.
    manifest.files[2].parts[2] = delivered_part(&["a3@example.invalid"], 1105);
    let nzb = nzb_for(&manifest);
    let repeated = |file: usize, part| NzbCheckFault::MessageIds {
        file,
        name: manifest.files[file].name.clone(),
        part,
        problem: MessageIdProblem::Repeated {
            id: "a3@example.invalid".to_owned(),
        },
    };
    assert_eq!(
        check(&text(&nzb), &manifest),
        [repeated(0, 3), repeated(2, 3)]
    );
}

// (8)

#[test]
fn a_segment_of_8_mib_is_a_segment_bytes_fault() {
    let mut manifest = manifest();
    let written = text(&nzb_for(&manifest));
    let big = SEGMENT_BYTES_LIMIT;
    manifest.files[0].parts[2] = delivered_part(&["a3@example.invalid"], big);
    let doc = edited(&written, "bytes=\"563\"", &format!("bytes=\"{big}\""));
    assert_eq!(
        check(&doc, &manifest),
        [NzbCheckFault::SegmentBytes {
            file: 0,
            name: manifest.files[0].name.clone(),
            part: 3,
            bytes: big
        }]
    );
}

// (10)

#[test]
fn a_password_out_of_place_is_a_password_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.meta.password = None;
    nzb.meta.passwords.clear();
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Password(PasswordProblem::Missing)]
    );

    let mut no_password = manifest.clone();
    no_password.password_in_nzb = None;
    assert_eq!(
        check(&text(&nzb_for(&manifest)), &no_password),
        [NzbCheckFault::Password(PasswordProblem::Unexpected)]
    );

    let mut other = nzb_for(&manifest);
    other.meta.password = Some("other".to_owned());
    other.meta.passwords = vec!["other".to_owned()];
    assert_eq!(
        check(&text(&other), &manifest),
        [NzbCheckFault::Password(PasswordProblem::Differs)]
    );
    // No fault carries a password.
    assert!(!format!("{:?}", check(&text(&other), &manifest)).contains("other"));
}

// (11)

#[test]
fn a_missing_poster_or_group_list_is_a_header_fault() {
    let manifest = manifest();
    let written = text(&nzb_for(&manifest));
    let doc = edited(
        &written,
        "poster=\"Poster &lt;poster@example.invalid&gt;\"",
        "poster=\"\"",
    );
    assert_eq!(
        check(&doc, &manifest),
        [NzbCheckFault::Header {
            file: 0,
            name: manifest.files[0].name.clone(),
            problem: HeaderProblem::EmptyPoster,
        }]
    );

    let doc = edited(
        &written,
        "<group>alt.binaries.test</group>\n\t\t\t<group>alt.binaries.misc</group>\n",
        "",
    );
    assert_eq!(
        check(&doc, &manifest),
        [NzbCheckFault::Header {
            file: 0,
            name: manifest.files[0].name.clone(),
            problem: HeaderProblem::NoGroups,
        }]
    );
}

#[test]
fn other_groups_are_a_header_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.files[1].groups = vec!["alt.binaries.other".to_owned()];
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::Header {
            file: 1,
            name: manifest.files[1].name.clone(),
            problem: HeaderProblem::GroupsDiffer,
        }]
    );
}

// Whole-file hashes in the head.

#[test]
fn hash_entries_have_the_checksum_file_form_and_read_back() {
    let tags = file_hash_tags(&[
        ("name with spaces.mkv", 0x0012_abcd, [0xab; 32]),
        ("Ünïcødé 名前.nfo", 0xdead_beef, [0x01; 32]),
    ]);
    assert_eq!(
        tags,
        [
            (
                "crc32".to_owned(),
                "0012abcd  name with spaces.mkv".to_owned()
            ),
            ("crc32".to_owned(), "deadbeef  Ünïcødé 名前.nfo".to_owned()),
            (
                "blake3".to_owned(),
                format!("{}  name with spaces.mkv", "ab".repeat(32))
            ),
            (
                "blake3".to_owned(),
                format!("{}  Ünïcødé 名前.nfo", "01".repeat(32))
            ),
        ]
    );
    assert_eq!(
        parse_file_hash(&tags[0].1),
        Some((vec![0x00, 0x12, 0xab, 0xcd], "name with spaces.mkv"))
    );
    assert_eq!(
        parse_file_hash(&tags[3].1),
        Some((vec![0x01; 32], "Ünïcødé 名前.nfo"))
    );
    for bad in [
        "0012ABCD  x",
        "0012abc  x",
        "0012abcd x",
        "0012abcd  ",
        "  x",
    ] {
        assert_eq!(parse_file_hash(bad), None, "{bad:?}");
    }

    // Through the writer and the parser, in order.
    let nzb = Nzb {
        meta: NzbMeta {
            tags: tags.clone(),
            ..NzbMeta::default()
        },
        files: nzb_for(&manifest()).files,
    };
    let parsed = crate::parser::parse_nzb(&write_nzb(&nzb).unwrap()).unwrap();
    assert_eq!(parsed.meta.tags, tags);
}

#[test]
fn a_posted_name_used_twice_is_a_duplicate_name_fault() {
    let mut manifest = manifest();
    manifest.files[2].name = manifest.files[0].name.clone();
    let nzb = nzb_for(&manifest);
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::DuplicateName {
            name: manifest.files[0].name.clone()
        }]
    );
}

#[test]
fn hash_entries_match_a_name_with_surrounding_whitespace() {
    let mut manifest = manifest();
    manifest.files[1].name = "trailing space.nfo ".to_owned();
    let nzb = nzb_for(&manifest);
    assert!(
        nzb.meta
            .tags
            .iter()
            .any(|(_, value)| value.ends_with("  trailing space.nfo"))
    );
    // Every hash entry matches, and the name check compares the name as the
    // subject readers trim it, so the document checks clean.
    assert_eq!(check(&text(&nzb), &manifest), []);
}

#[test]
fn names_equal_once_trimmed_are_a_duplicate_name_fault() {
    let mut manifest = manifest();
    manifest.files[1].name = format!("{} ", manifest.files[0].name);
    let nzb = nzb_for(&manifest);
    let faults = check(&text(&nzb), &manifest);
    assert!(
        faults.contains(&NzbCheckFault::DuplicateName {
            name: manifest.files[1].name.clone()
        }),
        "{faults:?}"
    );
    assert!(
        !faults.iter().any(|fault| matches!(
            fault,
            NzbCheckFault::HashMissing { .. }
                | NzbCheckFault::HashExtra { .. }
                | NzbCheckFault::HashOrder
        )),
        "{faults:?}"
    );
}

#[test]
fn a_missing_hash_entry_is_a_hash_missing_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    let index = tag_index(&nzb, "blake3", &manifest.files[1].name);
    nzb.meta.tags.remove(index);
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::HashMissing {
            file: 1,
            name: manifest.files[1].name.clone(),
            kind: HashKind::Blake3,
        }]
    );
}

#[test]
fn a_hash_entry_for_another_name_or_twice_is_a_hash_extra_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.meta.tags.push((
        "blake3".to_owned(),
        format!("{}  not posted.bin", "00".repeat(32)),
    ));
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::HashExtra {
            kind: HashKind::Blake3,
            name: "not posted.bin".to_owned()
        }]
    );

    let mut nzb = nzb_for(&manifest);
    let last = nzb.meta.tags.last().unwrap().clone();
    nzb.meta.tags.push(last);
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::HashExtra {
            kind: HashKind::Blake3,
            name: manifest.files[2].name.clone()
        }]
    );
}

#[test]
fn hash_entry_not_lowercase_hex_is_a_hash_malformed_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    let name = &manifest.files[0].name;
    let index = tag_index(&nzb, "crc32", name);
    nzb.meta.tags[index].1 = format!("ABCDEF12  {name}");
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::HashMalformed {
            kind: HashKind::Crc32,
            entry: index,
            name: Some(name.clone()),
        }]
    );

    // A blake3 the length of a CRC32 is malformed too.
    let mut nzb = nzb_for(&manifest);
    let index = tag_index(&nzb, "blake3", name);
    nzb.meta.tags[index].1 = format!("0012abcd  {name}");
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::HashMalformed {
            kind: HashKind::Blake3,
            entry: index,
            name: Some(name.clone()),
        }]
    );
}

#[test]
fn a_hash_other_than_posted_is_a_hash_wrong_fault() {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    let name = &manifest.files[2].name;
    let index = tag_index(&nzb, "crc32", name);
    nzb.meta.tags[index].1 = format!("ffffffff  {name}");
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::HashWrong {
            file: 2,
            name: name.clone(),
            kind: HashKind::Crc32,
        }]
    );
}

#[test]
fn hash_entries_out_of_order_are_a_hash_order_fault() {
    let manifest = manifest();

    // Two files' CRC32 entries swapped.
    let mut nzb = nzb_for(&manifest);
    nzb.meta.tags.swap(1, 2);
    assert_eq!(check(&text(&nzb), &manifest), [NzbCheckFault::HashOrder]);

    // A blake3 entry before a CRC32 entry.
    let mut nzb = nzb_for(&manifest);
    nzb.meta.tags.swap(3, 4);
    assert_eq!(check(&text(&nzb), &manifest), [NzbCheckFault::HashOrder]);

    // Another tag after the hashes.
    let mut nzb = nzb_for(&manifest);
    let category = nzb.meta.tags.remove(0);
    nzb.meta.tags.push(category);
    assert_eq!(check(&text(&nzb), &manifest), [NzbCheckFault::HashOrder]);
}

// What SABnzbd and NZBGet name a file posted under our subject form.

// SABnzbd `subject_name_extractor` (sabnzbd/misc.py, the quoted branch with
// `RE_SUBJECT_FILENAME_QUOTES`): each `"([^"]*)"` match in turn, stripped of
// spaces and quotes; the first that is not empty is the name.
fn sabnzbd_subject_name(subject: &str) -> String {
    let mut rest = subject;
    while let Some(open) = rest.find('"') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('"') else {
            break;
        };
        let name = after[..close].trim_matches([' ', '"']);
        if !name.is_empty() {
            return name.to_owned();
        }
        rest = &after[close + 1..];
    }
    // The `RE_SUBJECT_BASIC_FILENAME` fallback is not ported; no subject
    // tested here reaches it.
    subject.to_owned()
}

// NZBGet `Deobfuscation::Deobfuscate` and `ParseWithoutQuotes`
// (daemon/queue/Deobfuscation.cpp), as `NzbFile::ParseSubject` calls it.
fn nzbget_subject_name(subject: &str) -> String {
    if subject.len() < 3 {
        return subject.to_owned();
    }
    let Some(first) = subject.find('"') else {
        return nzbget_without_quotes(subject).to_owned();
    };
    if first + 1 >= subject.len() {
        return subject[first + 1..].to_owned();
    }
    let after = &subject[first + 1..];
    match after.find('"') {
        None => after.to_owned(),
        // Empty quotes go to `ParsePRiVATEnzb`, not ported: our subjects
        // never have them.
        Some(0) => panic!("empty quotes are the PRiVATE form"),
        Some(distance) => after[..distance].to_owned(),
    }
}

fn nzbget_without_quotes(subject: &str) -> &str {
    if let Some(end) = subject.find(" yEnc") {
        if end == 0 {
            return subject;
        }
        return match subject[..end].rfind(' ') {
            None => &subject[..end],
            Some(space) if space + 1 < end => &subject[space + 1..end],
            Some(_) => subject,
        };
    }
    let end = subject.rfind(" (");
    if let Some(start) = subject.find("Re: ") {
        let start = start + 4;
        return match end {
            Some(end) if start < end => &subject[start..end],
            _ => &subject[start..],
        };
    }
    match end {
        Some(end) => &subject[..end],
        None => subject,
    }
}

const NAMES: [&str; 8] = [
    "plain.mkv",
    "name with spaces.mkv",
    "Ünïcødé 名前.mkv",
    "the yEnc file.bin",
    "Movie (2026) (1/2).mkv",
    "[Group] Show [1080p].mkv",
    "Tom & Jerry.mkv",
    "Don't Look.mkv",
];

#[test]
fn every_reader_takes_the_real_name_from_our_subject() {
    for name in NAMES {
        let subject = subject(2, 10, name, 5, 4_700_000);
        let file = NzbFile {
            poster: "p".to_owned(),
            subject: subject.clone(),
            date: 0,
            groups: vec![],
            segments: vec![],
        };
        assert_eq!(file.filename(), Some(name), "{subject}");
        assert_eq!(
            file.extract_filename().map(|(n, _)| n).as_deref(),
            Some(name),
            "{subject}"
        );
        assert_eq!(sabnzbd_subject_name(&subject), name, "{subject}");
        assert_eq!(nzbget_subject_name(&subject), name, "{subject}");
    }
}

#[test]
fn every_name_passes_the_check_through_the_writer() {
    let mut manifest = manifest();
    manifest.files = NAMES
        .iter()
        .enumerate()
        .map(|(index, name)| {
            posted_file(
                name,
                10,
                1000,
                vec![delivered_part(
                    &[format!("n{index}@example.invalid").as_str()],
                    44,
                )],
            )
        })
        .collect();
    let faults = check(&text(&nzb_for(&manifest)), &manifest);
    assert!(faults.is_empty(), "{faults:?}");
}

// Names the subject rule changes: quotes leave it, and edge spaces are
// trimmed by the readers that trim.
const CHANGED_NAMES: [&str; 3] = ["a\"b.mkv", "The \"Best\" Cut.mkv", "Trailing space.mkv "];

fn file_with_subject(subject: &str) -> NzbFile {
    NzbFile {
        poster: "p".to_owned(),
        subject: subject.to_owned(),
        date: 0,
        groups: vec![],
        segments: vec![],
    }
}

// With every quote removed from the subject, each reader takes the name
// without its quotes. Weaver's two readers and SABnzbd also trim the
// spaces at its edges; NZBGet keeps them.
#[test]
fn every_reader_takes_a_changed_name_without_its_quotes() {
    for name in CHANGED_NAMES {
        let subject = subject(0, 1, name, 1, 7);
        let unquoted = name.replace('"', "");
        let trimmed = unquoted.trim_matches(' ');
        let file = file_with_subject(&subject);
        assert_eq!(file.filename(), Some(trimmed), "{subject}");
        assert_eq!(
            file.extract_filename().map(|(n, _)| n).as_deref(),
            Some(trimmed),
            "{subject}"
        );
        assert_eq!(sabnzbd_subject_name(&subject), trimmed, "{subject}");
        assert_eq!(nzbget_subject_name(&subject), unquoted, "{subject}");
    }
}

// A name with quotes or an edge space checks clean when its subject was
// built by the rule.
#[test]
fn a_changed_name_passes_the_check_through_the_writer() {
    let mut manifest = manifest();
    manifest.files = CHANGED_NAMES
        .iter()
        .enumerate()
        .map(|(index, name)| {
            posted_file(
                name,
                10,
                1000,
                vec![delivered_part(
                    &[format!("q{index}@example.invalid").as_str()],
                    44,
                )],
            )
        })
        .collect();
    let faults = check(&text(&nzb_for(&manifest)), &manifest);
    assert!(faults.is_empty(), "{faults:?}");
}

// The part count is read with the size after it, and without one.
#[test]
fn the_part_count_is_read_with_or_without_the_size() {
    assert_eq!(
        subject_part_total("[1/2] - \"a.mkv\" yEnc (1/40) 30000000"),
        Some(40)
    );
    assert_eq!(
        subject_part_total("[1/2] - \"a.mkv\" yEnc (1/40)"),
        Some(40)
    );
    assert_eq!(
        subject_part_total("[1/2] - \"a (1/3).mkv\" yEnc (1/7) 12"),
        Some(7)
    );
    assert_eq!(subject_part_total("[1/2] - \"a.mkv\" yEnc 30000000"), None);
}

// A failed job's NZB: the incomplete entry first, and only some parts.

fn failed_nzb() -> Nzb {
    let manifest = manifest();
    let mut nzb = nzb_for(&manifest);
    nzb.meta.tags.insert(
        0,
        (INCOMPLETE_META.to_owned(), INCOMPLETE_META_VALUE.to_owned()),
    );
    nzb.files[0].segments.truncate(1);
    nzb.files.truncate(2);
    nzb
}

#[test]
fn a_failed_jobs_nzb_is_well_formed_and_says_it_is_incomplete() {
    let written = text(&failed_nzb());
    assert!(
        written.contains("<meta type=\"x-weaver-incomplete\">true</meta>"),
        "{written}"
    );
    assert_eq!(
        written.matches("x-weaver-incomplete").count(),
        1,
        "{written}"
    );
    let faults = check_nzb_well_formed(written.as_bytes());
    assert!(faults.is_empty(), "{faults:?}");
    let parsed = crate::parse_nzb(written.as_bytes()).unwrap();
    assert!(is_incomplete(&parsed.meta));
    assert!(!is_incomplete(&nzb_for(&manifest()).meta));
}

#[test]
fn the_well_formed_check_refuses_what_the_parser_refuses_or_drops() {
    assert!(matches!(
        check_nzb_well_formed(b"not an nzb").as_slice(),
        [NzbCheckFault::Parse {
            file: None,
            problem: ParseProblem::Refused(_)
        }]
    ));
    let written = text(&failed_nzb());
    let doc = edited(
        &written,
        "</segments>",
        "\t<segment bytes=\"0\" number=\"9\">dropped@example.invalid</segment>\n\t\t</segments>",
    );
    assert_eq!(
        check_nzb_well_formed(doc.as_bytes()),
        [NzbCheckFault::Parse {
            file: None,
            problem: ParseProblem::DroppedSegments(1)
        }]
    );
}

#[test]
fn the_well_formed_check_refuses_a_message_id_listed_twice() {
    let written = text(&failed_nzb());
    let doc = edited(&written, ">b1@example.invalid<", ">a1@example.invalid<");
    assert_eq!(
        check_nzb_well_formed(doc.as_bytes()),
        [NzbCheckFault::Parse {
            file: None,
            problem: ParseProblem::DuplicateMessageIds(1)
        }]
    );
}

// The BLAKE3 index pins of PAR2 sets in the head.

// `manifest()` with its last file a PAR2 index posted with a pin.
fn manifest_with_pin() -> PostedManifest {
    let mut manifest = manifest();
    manifest.files[2].name = "set.par2".to_owned();
    manifest.files[2].par2_blake3_pin = Some([0x3c; 32]);
    manifest
}

#[test]
fn a_pin_entry_follows_the_blake3_entries_in_the_checksum_file_form() {
    let manifest = manifest_with_pin();
    let nzb = nzb_for(&manifest);
    let last = nzb.meta.tags.last().unwrap();
    assert_eq!(
        *last,
        (
            "par2-blake3-pin".to_owned(),
            format!("{}  set.par2", "3c".repeat(32))
        )
    );
    assert_eq!(
        nzb.meta
            .tags
            .iter()
            .filter(|(key, _)| key == HashKind::Par2Blake3Pin.key())
            .count(),
        1
    );
    assert_eq!(check(&text(&nzb), &manifest), []);
}

#[test]
fn a_missing_pin_entry_is_a_hash_missing_fault() {
    let manifest = manifest_with_pin();
    let mut nzb = nzb_for(&manifest);
    let index = tag_index(&nzb, "par2-blake3-pin", "set.par2");
    nzb.meta.tags.remove(index);
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::HashMissing {
            file: 2,
            name: "set.par2".to_owned(),
            kind: HashKind::Par2Blake3Pin,
        }]
    );
}

#[test]
fn a_pin_entry_twice_or_for_a_file_without_a_pin_is_a_hash_extra_fault() {
    let manifest = manifest_with_pin();
    let mut nzb = nzb_for(&manifest);
    let pin = nzb.meta.tags.last().unwrap().clone();
    nzb.meta.tags.push(pin);
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::HashExtra {
            kind: HashKind::Par2Blake3Pin,
            name: "set.par2".to_owned(),
        }]
    );

    // The same head for a set posted without a pin.
    let mut without = manifest_with_pin();
    without.files[2].par2_blake3_pin = None;
    let nzb = nzb_for(&manifest);
    assert_eq!(
        check(&text(&nzb), &without),
        [NzbCheckFault::HashExtra {
            kind: HashKind::Par2Blake3Pin,
            name: "set.par2".to_owned(),
        }]
    );
}

#[test]
fn a_pin_entry_not_64_lowercase_hex_digits_is_a_hash_malformed_fault() {
    let manifest = manifest_with_pin();
    for bad in [
        format!("{}  set.par2", "3C".repeat(32)),
        format!("{}  set.par2", "3c".repeat(31)),
        format!("{} set.par2", "3c".repeat(32)),
    ] {
        let mut nzb = nzb_for(&manifest);
        let index = tag_index(&nzb, "par2-blake3-pin", "set.par2");
        nzb.meta.tags[index].1 = bad.clone();
        let faults = check(&text(&nzb), &manifest);
        assert!(
            faults.contains(&NzbCheckFault::HashMalformed {
                kind: HashKind::Par2Blake3Pin,
                entry: index,
                name: Some("set.par2".to_owned()),
            }) || faults.contains(&NzbCheckFault::HashMalformed {
                kind: HashKind::Par2Blake3Pin,
                entry: index,
                name: None,
            }),
            "{bad:?}: {faults:?}"
        );
    }
}

#[test]
fn a_pin_other_than_posted_is_a_hash_wrong_fault() {
    let manifest = manifest_with_pin();
    let mut nzb = nzb_for(&manifest);
    let index = tag_index(&nzb, "par2-blake3-pin", "set.par2");
    nzb.meta.tags[index].1 = format!("{}  set.par2", "3d".repeat(32));
    assert_eq!(
        check(&text(&nzb), &manifest),
        [NzbCheckFault::HashWrong {
            file: 2,
            name: "set.par2".to_owned(),
            kind: HashKind::Par2Blake3Pin,
        }]
    );
}

#[test]
fn a_pin_entry_before_a_blake3_entry_is_a_hash_order_fault() {
    let manifest = manifest_with_pin();
    let mut nzb = nzb_for(&manifest);
    let pin = nzb.meta.tags.pop().unwrap();
    let at = tag_index(&nzb, "blake3", &manifest.files[2].name);
    nzb.meta.tags.insert(at, pin);
    assert_eq!(check(&text(&nzb), &manifest), [NzbCheckFault::HashOrder]);
}
