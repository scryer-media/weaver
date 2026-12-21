// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_yenc::crc::Crc32;
use weaver_yenc::{CrcVerification, EncoderTier, encode_body_with_tier, encode_max_len};

fn groups() -> Vec<String> {
    vec![
        "alt.binaries.test".to_string(),
        "alt.binaries.misc".to_string(),
    ]
}

fn headers<'a>(newsgroups: &'a [String]) -> PostHeaders<'a> {
    PostHeaders {
        from: "Poster <poster@example.invalid>",
        newsgroups,
        subject: "[1/1] - \"file.bin\" yEnc (1/2)",
        message_id: "part1@example.invalid",
        date_unix: 1_796_670_000,
    }
}

fn part(file_size: u64) -> PostPart<'static> {
    PostPart {
        name: "file.bin",
        file_size,
        part: 1,
        total_parts: 2,
        begin: 0,
        line_length: 128,
        file_crc32: None,
    }
}

fn date(unix: u64) -> String {
    let mut out = Vec::new();
    write_rfc5322_date(&mut out, unix);
    String::from_utf8(out).unwrap()
}

#[test]
fn dates_are_rfc5322_in_utc() {
    assert_eq!(date(0), "Thu, 01 Jan 1970 00:00:00 +0000");
    assert_eq!(date(1_709_210_096), "Thu, 29 Feb 2024 12:34:56 +0000");
    assert_eq!(date(951_782_400), "Tue, 29 Feb 2000 00:00:00 +0000");
    assert_eq!(date(1_796_670_000), "Mon, 07 Dec 2026 19:00:00 +0000");
    assert_eq!(date(4_107_628_799), "Mon, 01 Mar 2100 23:59:59 +0000");
}

#[test]
fn the_article_is_headers_an_empty_line_and_one_yenc_part() {
    let newsgroups = groups();
    let raw: Vec<u8> = (0..1000u32).map(|i| (i * 7 + 3) as u8).collect();
    let mut out = b"left over from the last article".to_vec();
    let built = build_article(&headers(&newsgroups), &part(1500), &raw, &mut out).unwrap();

    let head = "From: Poster <poster@example.invalid>\r\n\
                Newsgroups: alt.binaries.test,alt.binaries.misc\r\n\
                Subject: [1/1] - \"file.bin\" yEnc (1/2)\r\n\
                Message-ID: <part1@example.invalid>\r\n\
                Date: Mon, 07 Dec 2026 19:00:00 +0000\r\n\
                \r\n";
    assert!(out.starts_with(head.as_bytes()));
    let body = &out[head.len()..];
    assert_eq!(built.body_bytes, body.len());

    // The part is exactly what the yEnc crate's own part encoder writes.
    let mut expected = Vec::new();
    weaver_yenc::encode_part(&raw, &mut expected, 128, "file.bin", 1, 2, 1, 1000, 1500).unwrap();
    assert_eq!(body, expected.as_slice());
    assert!(body.ends_with(format!("pcrc32={:08x}\r\n", built.pcrc32).as_bytes()));

    let mut decoded = vec![0u8; weaver_yenc::max_decoded_len(body.len())];
    let result = weaver_yenc::decode(body, &mut decoded).unwrap();
    assert_eq!(&decoded[..result.bytes_written], raw.as_slice());
    assert_eq!(result.part_crc, built.pcrc32);
    assert_eq!(result.crc_status, CrcVerification::Verified);
    assert_eq!(result.expected_file_crc, None);
}

#[test]
fn the_file_crc_goes_on_yend_when_known() {
    let newsgroups = groups();
    let raw = vec![0x42u8; 300];
    let mut out = Vec::new();
    let mut last = part(1300);
    last.part = 2;
    last.begin = 1000;
    last.file_crc32 = Some(0x0012_abcd);
    let built = build_article(&headers(&newsgroups), &last, &raw, &mut out).unwrap();
    let text = String::from_utf8(out.clone()).unwrap();
    assert!(text.contains("=ypart begin=1001 end=1300\r\n"));
    assert!(text.ends_with(&format!(
        "\r\n=yend size=300 part=2 pcrc32={:08x} crc32=0012abcd\r\n",
        built.pcrc32
    )));
    let body = &out[out.len() - built.body_bytes..];
    assert!(body.starts_with(b"=ybegin part=2 total=2 line=128 size=1300 name=file.bin\r\n"));
    let mut decoded = vec![0u8; weaver_yenc::max_decoded_len(body.len())];
    let result = weaver_yenc::decode(body, &mut decoded).unwrap();
    assert_eq!(result.expected_file_crc, Some(0x0012_abcd));
    assert_eq!(result.expected_part_crc, Some(built.pcrc32));
}

#[test]
fn the_last_of_several_parts_needs_the_file_crc() {
    let newsgroups = groups();
    let mut last = part(1300);
    last.part = 2;
    last.begin = 1000;
    let mut out = b"stale".to_vec();
    assert_eq!(
        build_article(&headers(&newsgroups), &last, &[7u8; 300], &mut out),
        Err(PostArticleError::FileCrcMissing {
            part: 2,
            total_parts: 2
        })
    );
    assert!(out.is_empty());
}

#[test]
fn a_part_before_the_last_refuses_a_file_crc() {
    let newsgroups = groups();
    let mut first = part(1300);
    first.file_crc32 = Some(0x0012_abcd);
    let mut out = b"stale".to_vec();
    assert_eq!(
        build_article(&headers(&newsgroups), &first, &[7u8; 1000], &mut out),
        Err(PostArticleError::FileCrcNotLast {
            part: 1,
            total_parts: 2
        })
    );
    assert!(out.is_empty());

    // With none it writes no `crc32=`.
    first.file_crc32 = None;
    let built = build_article(&headers(&newsgroups), &first, &[7u8; 1000], &mut out).unwrap();
    assert!(out.ends_with(format!(" pcrc32={:08x}\r\n", built.pcrc32).as_bytes()));
}

#[test]
fn a_one_part_file_writes_its_part_crc_as_the_file_crc() {
    let newsgroups = groups();
    let raw = b"the whole file";
    let mut only = part(raw.len() as u64);
    only.total_parts = 1;
    let mut out = Vec::new();
    let built = build_article(&headers(&newsgroups), &only, raw, &mut out).unwrap();
    assert!(
        out.ends_with(
            format!(
                "=yend size=14 part=1 pcrc32={0:08x} crc32={0:08x}\r\n",
                built.pcrc32
            )
            .as_bytes()
        )
    );
    let body = &out[out.len() - built.body_bytes..];
    let mut decoded = vec![0u8; weaver_yenc::max_decoded_len(body.len())];
    let result = weaver_yenc::decode(body, &mut decoded).unwrap();
    assert_eq!(result.expected_file_crc, Some(built.pcrc32));

    // The same CRC given is the same article.
    let mut given = Vec::new();
    only.file_crc32 = Some(built.pcrc32);
    build_article(&headers(&newsgroups), &only, raw, &mut given).unwrap();
    assert_eq!(given, out);
}

#[test]
fn a_one_part_file_refuses_a_file_crc_that_is_not_its_part_crc() {
    let newsgroups = groups();
    let raw = b"the whole file";
    let mut only = part(raw.len() as u64);
    only.total_parts = 1;
    let mut out = Vec::new();
    let pcrc32 = build_article(&headers(&newsgroups), &only, raw, &mut out)
        .unwrap()
        .pcrc32;
    only.file_crc32 = Some(pcrc32 ^ 1);
    assert_eq!(
        build_article(&headers(&newsgroups), &only, raw, &mut out),
        Err(PostArticleError::FileCrcMismatch {
            given: pcrc32 ^ 1,
            pcrc32
        })
    );
    assert!(out.is_empty());
}

#[test]
fn a_message_id_is_written_bracketed_either_way() {
    let newsgroups = groups();
    let raw = vec![1u8; 10];
    let mut bare = Vec::new();
    let mut bracketed = Vec::new();
    let mut with = headers(&newsgroups);
    build_article(&with, &part(10), &raw, &mut bare).unwrap();
    with.message_id = "<part1@example.invalid>";
    build_article(&with, &part(10), &raw, &mut bracketed).unwrap();
    assert_eq!(bare, bracketed);
    assert!(
        bare.windows(b"Message-ID: <part1@example.invalid>\r\n".len())
            .any(|w| w == b"Message-ID: <part1@example.invalid>\r\n")
    );
}

#[test]
fn non_ascii_header_values_are_written_as_given() {
    let newsgroups = groups();
    let mut with = headers(&newsgroups);
    with.subject = "[1/1] - \"Ünïcødé 名前.mkv\" yEnc (1/1)";
    let mut out = Vec::new();
    let built = build_article(&with, &part(4), b"data", &mut out).unwrap();
    let head = String::from_utf8(out[..out.len() - built.body_bytes].to_vec()).unwrap();
    assert!(head.contains("Subject: [1/1] - \"Ünïcødé 名前.mkv\" yEnc (1/1)\r\n"));
}

#[test]
fn bad_values_are_refused_naming_the_header() {
    let newsgroups = groups();
    let raw = b"data";
    let refuse = |headers: &PostHeaders, part: &PostPart, raw: &[u8]| {
        let mut out = b"stale".to_vec();
        let error = build_article(headers, part, raw, &mut out).unwrap_err();
        assert!(out.is_empty(), "nothing usable is left behind");
        error
    };

    for (field, bad) in [
        ("From", "a\rb"),
        ("From", "a\nb"),
        ("From", "a\0b"),
        ("From", ""),
    ] {
        let mut with = headers(&newsgroups);
        with.from = bad;
        let error = refuse(&with, &part(4), raw);
        assert!(
            matches!(
                error,
                PostArticleError::ForbiddenByte { header } | PostArticleError::EmptyValue { header }
                    if header == field
            ),
            "{bad:?} gave {error:?}"
        );
    }
    for bad in ["x\r\nInjected: yes", ""] {
        let mut with = headers(&newsgroups);
        with.subject = bad;
        let error = refuse(&with, &part(4), raw);
        assert!(
            matches!(
                error,
                PostArticleError::ForbiddenByte { header: "Subject" }
                    | PostArticleError::EmptyValue { header: "Subject" }
            ),
            "{error:?}"
        );
    }
    for bad in ["", "<>", "a\nb@c"] {
        let mut with = headers(&newsgroups);
        with.message_id = bad;
        let error = refuse(&with, &part(4), raw);
        assert!(
            matches!(
                error,
                PostArticleError::ForbiddenByte {
                    header: "Message-ID"
                } | PostArticleError::EmptyValue {
                    header: "Message-ID"
                }
            ),
            "{bad:?} gave {error:?}"
        );
    }

    let none: Vec<String> = Vec::new();
    assert_eq!(
        refuse(&headers(&none), &part(4), raw),
        PostArticleError::NoNewsgroups
    );
    for bad in ["a.b,c.d", "a.b c", "a.b\t", ""] {
        let list = vec![bad.to_string()];
        let error = refuse(&headers(&list), &part(4), raw);
        assert!(
            matches!(
                &error,
                PostArticleError::BadNewsgroup { group } if group == bad
            ) || matches!(
                error,
                PostArticleError::EmptyValue {
                    header: "Newsgroups"
                }
            ),
            "{bad:?} gave {error:?}"
        );
    }
    let list = vec!["a.b\r\n".to_string()];
    assert_eq!(
        refuse(&headers(&list), &part(4), raw),
        PostArticleError::ForbiddenByte {
            header: "Newsgroups"
        }
    );

    for line_length in [0, 63, 998, 4096] {
        let mut odd = part(4);
        odd.line_length = line_length;
        assert_eq!(
            refuse(&headers(&newsgroups), &odd, raw),
            PostArticleError::LineLength { line_length }
        );
    }
    assert_eq!(
        refuse(&headers(&newsgroups), &part(4), b""),
        PostArticleError::EmptyPart
    );
    let mut name = part(4);
    name.name = "a\r\nb";
    assert_eq!(
        refuse(&headers(&newsgroups), &name, raw),
        PostArticleError::ForbiddenByte {
            header: "yEnc name"
        }
    );
    for (number, total) in [(0, 2), (3, 2)] {
        let mut odd = part(4);
        odd.part = number;
        odd.total_parts = total;
        assert_eq!(
            refuse(&headers(&newsgroups), &odd, raw),
            PostArticleError::PartNumber {
                part: number,
                total_parts: total
            }
        );
    }
    let mut past = part(5);
    past.begin = 2;
    assert_eq!(
        refuse(&headers(&newsgroups), &past, raw),
        PostArticleError::PartOutsideFile {
            begin: 2,
            len: 4,
            file_size: 5
        }
    );
}

// A fixed-seed generator, so a failure reproduces.
#[test]
fn a_message_id_must_be_local_at_domain() {
    let newsgroups = groups();
    for bad in [
        "no-at-sign",
        "@domain.invalid",
        "local@",
        "a@b@c",
        "two words@example.invalid",
        "tab\there@example.invalid",
        "a<b@example.invalid",
        "a@b>c",
        "<<a@b>>",
        "a@b\u{a0}c",
    ] {
        let mut with = headers(&newsgroups);
        with.message_id = bad;
        let mut out = b"stale".to_vec();
        assert_eq!(
            build_article(&with, &part(4), b"data", &mut out),
            Err(PostArticleError::BadMessageId),
            "{bad:?}"
        );
        assert!(out.is_empty());
    }
    for good in ["a@b", "<a@b>", "x.y-z_1@news.example.invalid"] {
        let mut with = headers(&newsgroups);
        with.message_id = good;
        build_article(&with, &part(4), b"data", &mut Vec::new()).unwrap();
    }
}

#[test]
fn a_header_line_over_998_octets_is_refused_naming_the_header() {
    let raw = b"data";
    // "Subject: " is 9 octets, so 989 octets of value is the longest line.
    let longest = "s".repeat(989);
    let newsgroups = groups();
    let mut with = headers(&newsgroups);
    with.subject = &longest;
    build_article(&with, &part(4), raw, &mut Vec::new()).unwrap();
    let over = "s".repeat(990);
    with.subject = &over;
    assert_eq!(
        build_article(&with, &part(4), raw, &mut Vec::new()),
        Err(PostArticleError::HeaderTooLong {
            header: "Subject",
            octets: 999
        })
    );

    let from = "f".repeat(993);
    let mut with = headers(&newsgroups);
    with.from = &from;
    assert_eq!(
        build_article(&with, &part(4), raw, &mut Vec::new()),
        Err(PostArticleError::HeaderTooLong {
            header: "From",
            octets: 999
        })
    );

    // "Message-ID: <" and ">" are 14 octets around the ID.
    let id = format!("{}@b", "l".repeat(983));
    let mut with = headers(&newsgroups);
    with.message_id = &id;
    assert_eq!(
        build_article(&with, &part(4), raw, &mut Vec::new()),
        Err(PostArticleError::HeaderTooLong {
            header: "Message-ID",
            octets: 999
        })
    );

    // "Newsgroups: " is 12 octets; the commas count.
    let many: Vec<String> = (0..100).map(|i| format!("alt.bin.{i:02}")).collect();
    let octets = 12 + many.iter().map(String::len).sum::<usize>() + many.len() - 1;
    assert!(octets > MAX_HEADER_LINE_OCTETS);
    assert_eq!(
        build_article(&headers(&many), &part(4), raw, &mut Vec::new()),
        Err(PostArticleError::HeaderTooLong {
            header: "Newsgroups",
            octets
        })
    );
}

// The `=ybegin` line is held to 998 octets without its CRLF, by every entry
// that writes it, and its measured length is the line as written.
#[test]
fn a_ybegin_line_over_998_octets_is_refused() {
    let raw = b"data";
    let newsgroups = groups();
    // "=ybegin part=1 total=2 line=128 size=4 name=" is 44 octets.
    let longest = "n".repeat(998 - 44);
    let mut fits = part(4);
    fits.name = &longest;
    assert_eq!(ybegin_line_octets(&fits), 998);
    let mut out = Vec::new();
    build_article(&headers(&newsgroups), &fits, raw, &mut out).unwrap();
    let body = &out[out.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4..];
    let line_end = body.windows(2).position(|w| w == b"\r\n").unwrap();
    assert_eq!(line_end, 998);
    assert!(body.starts_with(b"=ybegin part=1 total=2 line=128 size=4 name=nnn"));

    let over = "n".repeat(998 - 43);
    let mut past = part(4);
    past.name = &over;
    let refused = || Some(PostArticleError::YbeginTooLong { octets: 999 });
    assert_eq!(
        build_article(&headers(&newsgroups), &past, raw, &mut Vec::new()).err(),
        refused()
    );
    let mut kept = b"kept".to_vec();
    assert_eq!(write_ybegin(&past, 4, &mut kept).err(), refused());
    assert_eq!(
        write_head(&headers(&newsgroups), &past, 4, &mut kept).err(),
        refused()
    );
    assert_eq!(kept, b"kept");

    // The header bound and the line it measures.
    assert_eq!(header_line_octets("Subject", 989), 998);
}

fn xorshift(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

// `build_with` on one forced encoder tier.
fn build_on_tier(
    tier: EncoderTier,
    headers: &PostHeaders,
    part: &PostPart,
    raw: &[u8],
    out: &mut Vec<u8>,
) -> BuiltArticle {
    let line_length = part.line_length;
    build_with(headers, part, raw, out, |raw, out| {
        let mut column = 0;
        let start = out.len();
        out.reserve(encode_max_len(raw.len(), line_length));
        let written = encode_body_with_tier(
            tier,
            line_length,
            &mut column,
            raw,
            out.spare_capacity_mut(),
            true,
        )?;
        // SAFETY: the encoder initialised the first `written` bytes of the
        // spare capacity, which `reserve` made at least that long.
        unsafe { out.set_len(start + written) };
        Ok(written)
    })
    .unwrap()
}

// Every rule the article has to keep on the wire without dot-stuffing: no
// line begins with ".", there is no NUL, and every CR and LF is a CRLF.
fn assert_sendable_unstuffed(article: &[u8], context: &str) {
    assert!(!article.contains(&0), "{context}: NUL in the article");
    for (index, &byte) in article.iter().enumerate() {
        match byte {
            b'\r' => assert_eq!(
                article.get(index + 1),
                Some(&b'\n'),
                "{context}: bare CR at {index}"
            ),
            b'\n' => assert!(
                index > 0 && article[index - 1] == b'\r',
                "{context}: bare LF at {index}"
            ),
            _ => {}
        }
    }
    assert!(article.ends_with(b"\r\n"), "{context}: no final CRLF");
    let mut line_start = 0;
    while line_start < article.len() {
        assert_ne!(
            article[line_start], b'.',
            "{context}: a line begins with a dot at byte {line_start}"
        );
        let Some(end) = article[line_start..].windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        line_start += end + 2;
    }
}

// 0x04 encodes to "." (0x04 + 42 = 0x2E), so these payloads put a dot at
// every column, every line start included, with and without escapes before
// it shifting the columns.
#[test]
fn no_built_article_ever_needs_dot_stuffing() {
    let newsgroups = groups();
    let mut seed = 0x5eed_0fd0_7eed_u64;
    let tiers = EncoderTier::available();
    assert!(tiers.contains(&EncoderTier::Scalar));
    let mut out = Vec::new();
    for &line_length in &[64usize, 65, 127, 128, 129, 255, 256, 996, 997] {
        let mut payloads: Vec<(String, Vec<u8>)> = Vec::new();
        for len in [
            1,
            2,
            line_length - 1,
            line_length,
            line_length + 1,
            2 * line_length,
            2 * line_length + 1,
            7 * line_length + 3,
        ] {
            payloads.push((format!("all 0x04, {len}"), vec![0x04; len]));
        }
        // An escaped byte in front shifts every later dot by one column,
        // so the dots land on each line start in turn.
        for shift in 0..4usize {
            let mut payload = vec![0xD6u8; shift]; // NUL once encoded: escaped
            payload.extend(std::iter::repeat_n(0x04, 3 * line_length + 5));
            payloads.push((format!("escapes then dots, shift {shift}"), payload));
        }
        // Dots alternating with escapes and with the space and tab that are
        // escaped at a line's ends.
        let mixed: Vec<u8> = [0x04u8, 0xD6, 0x04, 0xF6, 0x04, 0xDF, 0x04, 0x13]
            .into_iter()
            .cycle()
            .take(5 * line_length + 11)
            .collect();
        payloads.push(("mixed".into(), mixed));
        let random: Vec<u8> = (0..3 * line_length + 17)
            .map(|_| xorshift(&mut seed) as u8)
            .collect();
        payloads.push(("random".into(), random));
        let dotty: Vec<u8> = (0..4 * line_length + 9)
            .map(|_| {
                let draw = xorshift(&mut seed);
                if draw.is_multiple_of(3) {
                    0x04
                } else {
                    draw as u8
                }
            })
            .collect();
        payloads.push(("random, a third dots".into(), dotty));

        for (label, raw) in &payloads {
            let mut posted = part(raw.len() as u64);
            posted.line_length = line_length;
            // The last part, so `=yend` carries a file CRC made of dots too.
            posted.part = 2;
            posted.file_crc32 = Some(0x2e2e_2e2e);
            for &tier in &tiers {
                let context = format!("{tier}, line {line_length}, {label}");
                let built = build_on_tier(tier, &headers(&newsgroups), &posted, raw, &mut out);
                assert_sendable_unstuffed(&out, &context);
                // Every tier writes the same article.
                let mut scalar = Vec::new();
                build_on_tier(
                    EncoderTier::Scalar,
                    &headers(&newsgroups),
                    &posted,
                    raw,
                    &mut scalar,
                );
                assert_eq!(out, scalar, "{context}: differs from scalar");
                let body = &out[out.len() - built.body_bytes..];
                let mut decoded = vec![0u8; weaver_yenc::max_decoded_len(body.len())];
                let result = weaver_yenc::decode(body, &mut decoded).unwrap();
                assert_eq!(
                    &decoded[..result.bytes_written],
                    raw.as_slice(),
                    "{context}"
                );
                assert_eq!(result.crc_status, CrcVerification::Verified, "{context}");
            }
            // And the production entry point, on the host's own tier.
            build_article(&headers(&newsgroups), &posted, raw, &mut out).unwrap();
            assert_sendable_unstuffed(&out, &format!("detected, line {line_length}, {label}"));
        }
    }
}

// The head, the body encoded in pieces and the tail make the article
// `build_article` builds, byte for byte, for every part kind.
#[test]
fn head_pieces_and_tail_make_the_built_article() {
    let newsgroups = groups();
    let raw: Vec<u8> = (0..70_000u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
        .collect();
    let len = raw.len() as u64;
    let mut crc = Crc32::new();
    crc.update(&raw);
    let file_crc = crc.finalize();
    let one = || PostPart {
        file_size: len,
        total_parts: 1,
        ..part(len)
    };
    let last = PostPart {
        part: 2,
        begin: len,
        file_crc32: Some(0x0bad_cafe),
        ..part(len * 2)
    };
    for (kind, part, file_crc32) in [
        ("one part", one(), None),
        ("one part, crc given", one(), Some(file_crc)),
        ("first of two", part(len * 2), None),
        ("last of two", last, Some(0x0bad_cafe)),
    ] {
        let mut built = Vec::new();
        let whole = build_article(&headers(&newsgroups), &part, &raw, &mut built).unwrap();
        for step in [1, 61, 128, 4096, 65_536] {
            let mut out = Vec::new();
            write_head(&headers(&newsgroups), &part, raw.len() as u64, &mut out).unwrap();
            let mut encoder = weaver_yenc::BodyEncoder::new(part.line_length).unwrap();
            let mut crc = Crc32::new();
            for piece in raw.chunks(step) {
                crc.update(piece);
                encoder.encode(piece, &mut out).unwrap();
            }
            encoder.finish(&mut out).unwrap();
            let pcrc32 = crc.finalize();
            assert_eq!(pcrc32, whole.pcrc32, "{kind}, pieces of {step}");
            write_tail(&part, pcrc32, raw.len() as u64, file_crc32, &mut out).unwrap();
            assert!(out == built, "{kind}, pieces of {step}");
        }
    }
}

// The longest line length an article may have keeps every body line within
// 998 octets, even when each byte is escaped and an escape ends a line; one
// past it is refused by both ways of building an article.
#[test]
fn no_body_line_passes_998_octets_at_the_longest_line_length() {
    let newsgroups = groups();
    // 0xD6 encodes to NUL, so every byte is escaped. A plain byte in front
    // moves the escapes across each line's end in turn.
    for shift in 0..2usize {
        let mut raw = vec![0x41u8; shift];
        raw.extend(std::iter::repeat_n(0xD6u8, 8 * MAX_LINE_LENGTH + 3));
        let mut posted = part(raw.len() as u64);
        posted.line_length = MAX_LINE_LENGTH;

        let mut built = Vec::new();
        build_article(&headers(&newsgroups), &posted, &raw, &mut built).unwrap();
        let mut streamed = Vec::new();
        write_head(
            &headers(&newsgroups),
            &posted,
            raw.len() as u64,
            &mut streamed,
        )
        .unwrap();
        let mut encoder = weaver_yenc::BodyEncoder::new(MAX_LINE_LENGTH).unwrap();
        let mut crc = Crc32::new();
        for piece in raw.chunks(61) {
            crc.update(piece);
            encoder.encode(piece, &mut streamed).unwrap();
        }
        encoder.finish(&mut streamed).unwrap();
        write_tail(
            &posted,
            crc.finalize(),
            raw.len() as u64,
            None,
            &mut streamed,
        )
        .unwrap();
        assert!(streamed == built, "shift {shift}: the two ways agree");

        let longest = built
            .split(|&byte| byte == b'\n')
            .map(|line| line.strip_suffix(b"\r").unwrap_or(line).len())
            .max()
            .unwrap();
        assert!(longest <= 998, "shift {shift}: a line of {longest} octets");
        assert!(
            longest > MAX_LINE_LENGTH,
            "shift {shift}: an escape ends a line"
        );
    }

    let raw = vec![0xD6u8; 4 * MAX_LINE_LENGTH];
    let mut over = part(raw.len() as u64);
    over.line_length = MAX_LINE_LENGTH + 1;
    let line_length = MAX_LINE_LENGTH + 1;
    assert_eq!(
        build_article(&headers(&newsgroups), &over, &raw, &mut Vec::new()),
        Err(PostArticleError::LineLength { line_length })
    );
    assert_eq!(
        write_head(
            &headers(&newsgroups),
            &over,
            raw.len() as u64,
            &mut Vec::new()
        ),
        Err(PostArticleError::LineLength { line_length })
    );
}

#[test]
fn a_refused_head_or_tail_appends_nothing() {
    let newsgroups = groups();
    let mut out = b"kept".to_vec();
    assert_eq!(
        write_head(&headers(&newsgroups), &part(1000), 0, &mut out),
        Err(PostArticleError::EmptyPart)
    );
    let mut last = part(1300);
    last.part = 2;
    last.begin = 1000;
    assert_eq!(
        write_tail(&last, 1, 300, None, &mut out),
        Err(PostArticleError::FileCrcMissing {
            part: 2,
            total_parts: 2
        })
    );
    let one = PostPart {
        total_parts: 1,
        ..part(300)
    };
    assert_eq!(
        write_tail(&one, 1, 300, Some(2), &mut out),
        Err(PostArticleError::FileCrcMismatch {
            given: 2,
            pcrc32: 1
        })
    );
    assert_eq!(out, b"kept");
}
