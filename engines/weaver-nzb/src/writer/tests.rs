// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::parser::parse_nzb;
use crate::types::NzbMeta;

fn segment(number: u32, bytes: u32, ids: &[&str]) -> NzbSegment {
    NzbSegment {
        number,
        bytes,
        message_ids: ids.iter().map(|id| (*id).to_owned()).collect(),
    }
}

fn file(subject: &str, segments: Vec<NzbSegment>) -> NzbFile {
    NzbFile {
        poster: "Poster <poster@example.invalid>".to_owned(),
        subject: subject.to_owned(),
        date: 1_796_670_000,
        groups: vec![
            "alt.binaries.test".to_owned(),
            "alt.binaries.misc".to_owned(),
        ],
        segments,
    }
}

fn sample() -> Nzb {
    Nzb {
        meta: NzbMeta {
            title: Some("A Title".to_owned()),
            password: Some("first secret".to_owned()),
            passwords: vec!["first secret".to_owned(), "second".to_owned()],
            tags: vec![
                ("category".to_owned(), "TV".to_owned()),
                ("crc32".to_owned(), "0012abcd  a.mkv".to_owned()),
                ("crc32".to_owned(), "deadbeef  b.nfo".to_owned()),
            ],
        },
        files: vec![
            file(
                "[1/2] - \"a.mkv\" yEnc (1/7)",
                vec![
                    segment(1, 700_000, &["a1@example.invalid"]),
                    // A part posted twice is one segment with both IDs.
                    segment(
                        3,
                        700_000,
                        &["a3@example.invalid", "a3.again@example.invalid"],
                    ),
                    segment(7, 12_345, &["a7@example.invalid"]),
                ],
            ),
            file(
                "[2/2] - \"b.nfo\" yEnc (1/1)",
                vec![segment(1, 812, &["b1@example.invalid"])],
            ),
        ],
    }
}

fn written(nzb: &Nzb) -> String {
    String::from_utf8(write_nzb(nzb).unwrap()).unwrap()
}

fn refusal(nzb: &Nzb) -> (NzbField, Option<usize>, NzbWriteRefusal) {
    match write_nzb(nzb) {
        Err(NzbError::Unwritable {
            field,
            file,
            refusal,
        }) => (field, file, refusal),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn the_document_has_the_nzb_1_1_layout() {
    let nzb = Nzb {
        meta: NzbMeta {
            title: Some("T".to_owned()),
            ..NzbMeta::default()
        },
        files: vec![NzbFile {
            groups: vec!["alt.binaries.test".to_owned()],
            ..file(
                "[1/1] - \"x.bin\" yEnc (1/1)",
                vec![segment(1, 10, &["<x@example.invalid>"])],
            )
        }],
    };
    assert_eq!(
        written(&nzb),
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <!DOCTYPE nzb PUBLIC \"-//newzBin//DTD NZB 1.1//EN\" \"http://www.newzbin.com/DTD/nzb/nzb-1.1.dtd\">\n\
         <nzb xmlns=\"http://www.newzbin.com/DTD/2003/nzb\">\n\
         \t<head>\n\
         \t\t<meta type=\"title\">T</meta>\n\
         \t</head>\n\
         \t<file poster=\"Poster &lt;poster@example.invalid&gt;\" date=\"1796670000\" subject=\"[1/1] - &quot;x.bin&quot; yEnc (1/1)\">\n\
         \t\t<groups>\n\
         \t\t\t<group>alt.binaries.test</group>\n\
         \t\t</groups>\n\
         \t\t<segments>\n\
         \t\t\t<segment bytes=\"10\" number=\"1\">x@example.invalid</segment>\n\
         \t\t</segments>\n\
         \t</file>\n\
         </nzb>\n"
    );
}

#[test]
fn a_head_with_nothing_in_it_is_left_out() {
    let mut nzb = sample();
    nzb.meta = NzbMeta::default();
    assert!(!written(&nzb).contains("<head>"));
    assert_eq!(parse_nzb(written(&nzb).as_bytes()).unwrap(), nzb);
}

#[test]
fn a_document_reads_back_as_written() {
    let nzb = sample();
    let bytes = write_nzb(&nzb).unwrap();
    let parsed = parse_nzb(&bytes).unwrap();
    assert_eq!(parsed, nzb);
    // Writing what was read gives the same bytes.
    assert_eq!(write_nzb(&parsed).unwrap(), bytes);
}

#[test]
fn the_same_value_writes_the_same_bytes() {
    assert_eq!(write_nzb(&sample()).unwrap(), write_nzb(&sample()).unwrap());
}

#[test]
fn repeated_tag_keys_read_back_in_order() {
    let nzb = sample();
    let parsed = parse_nzb(&write_nzb(&nzb).unwrap()).unwrap();
    let crc: Vec<&str> = parsed
        .meta
        .tags
        .iter()
        .filter(|(key, _)| key == "crc32")
        .map(|(_, value)| value.as_str())
        .collect();
    assert_eq!(crc, ["0012abcd  a.mkv", "deadbeef  b.nfo"]);
}

#[test]
fn a_tag_key_with_escaped_characters_reads_back_unchanged() {
    let mut nzb = sample();
    nzb.meta
        .tags
        .insert(0, ("a&b <\"c\">".to_owned(), "v".to_owned()));
    let first = write_nzb(&nzb).unwrap();
    let parsed = parse_nzb(&first).unwrap();
    assert_eq!(parsed, nzb);
    assert_eq!(write_nzb(&parsed).unwrap(), first);
}

#[test]
fn passwords_are_written_the_first_first() {
    let mut nzb = sample();
    nzb.meta.passwords = vec!["second".to_owned(), "first secret".to_owned()];
    let text = written(&nzb);
    let first = text.find(">first secret<").unwrap();
    let second = text.find(">second<").unwrap();
    assert!(first < second);
    assert_eq!(text.matches("type=\"password\"").count(), 2);
}

#[test]
fn segments_are_written_in_number_order() {
    let mut nzb = sample();
    nzb.files[0].segments.reverse();
    assert_eq!(parse_nzb(&write_nzb(&nzb).unwrap()).unwrap(), sample());
}

#[test]
fn every_escaped_character_and_a_non_ascii_name_survive() {
    let mut nzb = sample();
    let awkward = "Tom & Jerry <\"Ünïcødé\"> '名前'";
    nzb.meta.title = Some(awkward.to_owned());
    nzb.meta.password = Some(format!("{awkward}\twith\ttabs\r\nand lines"));
    nzb.meta.passwords = vec![nzb.meta.password.clone().unwrap()];
    nzb.meta.tags = vec![("comment".to_owned(), awkward.to_owned())];
    nzb.files[0].poster = format!("{awkward} <p@example.invalid>");
    nzb.files[0].subject = format!("[1/2] - \"{awkward}.mkv\" yEnc (1/7)");
    nzb.files[0].segments[0].message_ids = vec!["a&b<c>'d\"@example.invalid".to_owned()];
    nzb.files[1].groups = vec!["alt.binaries.&amp".to_owned()];

    let text = written(&nzb);
    assert!(!text.contains('\r'));
    assert!(text.contains("Tom &amp; Jerry &lt;&quot;Ünïcødé&quot;&gt; &apos;名前&apos;"));
    assert!(text.contains("&#9;with&#9;tabs&#13;&#10;and lines"));
    assert_eq!(parse_nzb(text.as_bytes()).unwrap(), nzb);
}

#[test]
fn a_bracketed_message_id_loses_one_pair() {
    let mut nzb = sample();
    nzb.files[1].segments[0].message_ids = vec!["<b1@example.invalid>".to_owned()];
    let text = written(&nzb);
    assert!(text.contains(">b1@example.invalid</segment>"));
    assert_eq!(parse_nzb(text.as_bytes()).unwrap(), sample());
}

#[test]
fn a_character_xml_forbids_is_refused_with_its_field() {
    let mut nzb = sample();
    nzb.files[1].subject = "bad\u{1}subject".to_owned();
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::Subject,
            Some(1),
            NzbWriteRefusal::ForbiddenCharacter(0x1)
        )
    );

    let mut nzb = sample();
    nzb.meta.title = Some("bad \u{fffe}".to_owned());
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::Title,
            None,
            NzbWriteRefusal::ForbiddenCharacter(0xfffe)
        )
    );

    let mut nzb = sample();
    nzb.meta.password = Some("bad \u{ffff}".to_owned());
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::Password,
            None,
            NzbWriteRefusal::ForbiddenCharacter(0xffff)
        )
    );
    // The refusal does not carry the password.
    assert!(!write_nzb(&nzb).unwrap_err().to_string().contains("bad"));

    let mut nzb = sample();
    nzb.meta.tags = vec![("key\u{1b}".to_owned(), "v".to_owned())];
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::TagKey,
            None,
            NzbWriteRefusal::ForbiddenCharacter(0x1b)
        )
    );

    let mut nzb = sample();
    nzb.meta.tags = vec![("key".to_owned(), "\u{0}".to_owned())];
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::Tag,
            None,
            NzbWriteRefusal::ForbiddenCharacter(0x0)
        )
    );

    let mut nzb = sample();
    nzb.files[0].poster = "\u{8}".to_owned();
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::Poster,
            Some(0),
            NzbWriteRefusal::ForbiddenCharacter(0x8)
        )
    );

    let mut nzb = sample();
    nzb.files[0].groups[1] = "alt.\u{1f}".to_owned();
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::Group,
            Some(0),
            NzbWriteRefusal::ForbiddenCharacter(0x1f)
        )
    );

    let mut nzb = sample();
    nzb.files[0].segments[2].message_ids[0] = "a\u{c}@x".to_owned();
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::MessageId,
            Some(0),
            NzbWriteRefusal::ForbiddenCharacter(0xc)
        )
    );
}

#[test]
fn an_empty_poster_subject_or_group_list_is_refused() {
    let mut nzb = sample();
    nzb.files[1].poster.clear();
    assert_eq!(
        refusal(&nzb),
        (NzbField::Poster, Some(1), NzbWriteRefusal::Empty)
    );

    let mut nzb = sample();
    nzb.files[0].subject.clear();
    assert_eq!(
        refusal(&nzb),
        (NzbField::Subject, Some(0), NzbWriteRefusal::Empty)
    );

    let mut nzb = sample();
    nzb.files[1].groups.clear();
    assert_eq!(
        refusal(&nzb),
        (NzbField::Groups, Some(1), NzbWriteRefusal::Empty)
    );
}

#[test]
fn a_file_without_segments_is_refused() {
    let mut nzb = sample();
    nzb.files[1].segments.clear();
    assert_eq!(
        refusal(&nzb),
        (NzbField::Segments, Some(1), NzbWriteRefusal::NoSegments)
    );
}

#[test]
fn a_segment_without_a_message_id_is_refused() {
    let mut nzb = sample();
    nzb.files[0].segments[1].message_ids.clear();
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::MessageId,
            Some(0),
            NzbWriteRefusal::NoMessageId { number: 3 }
        )
    );

    let mut nzb = sample();
    nzb.files[0].segments[2].message_ids = vec!["<>".to_owned()];
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::MessageId,
            Some(0),
            NzbWriteRefusal::NoMessageId { number: 7 }
        )
    );
}

#[test]
fn a_segment_of_zero_or_8_mib_is_refused() {
    for bytes in [0, SEGMENT_BYTES_LIMIT, u32::MAX] {
        let mut nzb = sample();
        nzb.files[0].segments[1].bytes = bytes;
        assert_eq!(
            refusal(&nzb),
            (
                NzbField::Bytes,
                Some(0),
                NzbWriteRefusal::SegmentBytes { number: 3, bytes }
            )
        );
    }
    let mut nzb = sample();
    nzb.files[0].segments[1].bytes = SEGMENT_BYTES_LIMIT - 1;
    assert_eq!(parse_nzb(&write_nzb(&nzb).unwrap()).unwrap(), nzb);
}

#[test]
fn no_files_is_an_empty_nzb() {
    let mut nzb = sample();
    nzb.files.clear();
    assert!(matches!(write_nzb(&nzb), Err(NzbError::EmptyNzb)));
}

#[test]
fn more_files_than_the_parser_takes_is_refused() {
    let mut nzb = sample();
    nzb.files = vec![nzb.files[1].clone(); MAX_NZB_FILES + 1];
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::Document,
            None,
            NzbWriteRefusal::TooManyFiles {
                count: MAX_NZB_FILES + 1,
                limit: MAX_NZB_FILES
            }
        )
    );
}

#[test]
fn more_message_ids_than_the_parser_takes_is_refused() {
    let mut nzb = sample();
    nzb.files[1].segments[0].message_ids = vec![String::new(); MAX_NZB_SEGMENTS];
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::Document,
            None,
            NzbWriteRefusal::TooManySegments {
                // The sample's other file holds four.
                count: MAX_NZB_SEGMENTS + 4,
                limit: MAX_NZB_SEGMENTS
            }
        )
    );
}

#[test]
fn more_declared_bytes_than_the_parser_takes_is_refused() {
    let mut nzb = sample();
    let count = MAX_DECLARED_BYTES / u64::from(u32::MAX) + 1;
    nzb.files[1].segments = (0..count as u32)
        .map(|number| segment(number, u32::MAX, &["x@example.invalid"]))
        .collect();
    let expected = count * u64::from(u32::MAX) + 700_000 * 2 + 12_345;
    assert_eq!(
        refusal(&nzb),
        (
            NzbField::Document,
            None,
            NzbWriteRefusal::DeclaredBytes {
                total: expected,
                limit: MAX_DECLARED_BYTES
            }
        )
    );
}

#[test]
fn a_document_larger_than_the_parser_takes_is_refused() {
    let mut nzb = sample();
    nzb.files[1].subject = "s".repeat(MAX_NZB_XML_BYTES);
    match refusal(&nzb) {
        (
            NzbField::Document,
            None,
            NzbWriteRefusal::DocumentTooLarge {
                bytes,
                limit: MAX_NZB_XML_BYTES,
            },
        ) => assert!(bytes > MAX_NZB_XML_BYTES),
        other => panic!("unexpected refusal {other:?}"),
    }
}
