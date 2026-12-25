// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::files::local_files::LocalFiles;
use crate::job::tests::dir;

fn elf() -> Vec<u8> {
    let mut bytes = vec![0_u8; 64];
    bytes[..7].copy_from_slice(&[127, 69, 76, 70, 2, 1, 1]);
    bytes[16..18].copy_from_slice(&2_u16.to_le_bytes());
    bytes[18..20].copy_from_slice(&62_u16.to_le_bytes());
    bytes
}

const GZIP: [u8; 10] = [31, 139, 8, 0, 0, 0, 0, 0, 0, 3];
const ID3: [u8; 10] = [73, 68, 51, 4, 0, 0, 0, 0, 0, 0];

#[test]
fn a_compressed_stream_is_an_archive_and_is_stored() {
    let kind = detect(&GZIP, 1_000_000_000);
    assert_eq!(kind, Kind::CompressedArchive);
    assert!(kind.stored());
}

#[test]
fn a_container_after_an_id3_tag_is_not_media() {
    let mut tagged = ID3.to_vec();
    tagged.extend_from_slice(&GZIP);
    let kind = detect(&tagged, tagged.len() as u64);
    assert_eq!(kind, Kind::Unknown);
    assert!(!kind.stored());
}

#[test]
fn an_mp3_after_an_id3_tag_is_compressed_media() {
    let mut mp3 = vec![0_u8; 10 + 417 * 2];
    mp3[..10].copy_from_slice(&ID3);
    mp3[10..14].copy_from_slice(&[255, 251, 144, 100]);
    mp3[427..431].copy_from_slice(&[255, 251, 144, 100]);
    assert_eq!(detect(&mp3, mp3.len() as u64), Kind::CompressedMedia);
}

#[test]
fn text_is_compressed_whatever_its_name() {
    // The source names this sample "movie.mp4": names never decide.
    let kind = detect(b"sample text\n", 12);
    assert_eq!(kind, Kind::Text);
    assert!(!kind.stored());
}

#[test]
fn a_jpeg_is_stored() {
    let kind = detect(&[255, 216, 255, 219, 0, 0, 0, 0], 8);
    assert_eq!(kind, Kind::CompressedMedia);
    assert!(kind.stored());
}

#[test]
fn an_executable_is_compressed() {
    let kind = detect(&elf(), 4096);
    assert_eq!(kind, Kind::Executable);
    assert!(!kind.stored());
}

#[test]
fn raw_wav_and_bitmap_are_compressed() {
    let mut wav = vec![0_u8; 44];
    wav[..4].copy_from_slice(b"RIFF");
    wav[8..16].copy_from_slice(b"WAVEfmt ");
    wav[16..20].copy_from_slice(&16_u32.to_le_bytes());
    wav[20..22].copy_from_slice(&1_u16.to_le_bytes());
    wav[22..24].copy_from_slice(&2_u16.to_le_bytes());
    wav[32..34].copy_from_slice(&4_u16.to_le_bytes());
    wav[34..36].copy_from_slice(&16_u16.to_le_bytes());
    assert_eq!(detect(&wav, 4096), Kind::RawAudio);

    let mut bmp = vec![0_u8; 54];
    bmp[..2].copy_from_slice(b"BM");
    bmp[14..18].copy_from_slice(&40_u32.to_le_bytes());
    assert_eq!(detect(&bmp, 4096), Kind::RawImage);
    assert!(!Kind::RawAudio.stored() && !Kind::RawImage.stored());
}

#[test]
fn an_unknown_or_budget_spent_file_is_compressed_and_an_empty_one_stored() {
    assert!(!Kind::Unknown.stored());
    assert_eq!(detect(&[], 0), Kind::Empty);
    assert!(Kind::Empty.stored());
    assert_eq!(detect(&[0, 1, 2, 3, 0xfe, 0x80], 6), Kind::Unknown);
}

#[test]
fn video_containers_are_stored_except_avi() {
    let mut mp4 = vec![0_u8; 16];
    mp4[4..12].copy_from_slice(b"ftypisom");
    assert_eq!(detect(&mp4, 4096), Kind::CompressedMedia);
    assert_eq!(
        detect(&[0x1a, 0x45, 0xdf, 0xa3, 0, 0], 4096),
        Kind::CompressedMedia
    );
    let mut avi = vec![0_u8; 16];
    avi[..4].copy_from_slice(b"RIFF");
    avi[8..12].copy_from_slice(b"AVI ");
    assert_eq!(detect(&avi, 4096), Kind::Unknown);
}

#[test]
fn every_archive_signature_is_stored() {
    let signatures: [&[u8]; 10] = [
        &[0x50, 0x4b, 3, 4],
        &[0x50, 0x4b, 5, 6],
        &[0x50, 0x4b, 7, 8],
        &[0x1f, 0x8b],
        &[0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c],
        &[0x52, 0x61, 0x72, 0x21, 0x1a, 0x07],
        &[0xfd, 0x37, 0x7a, 0x58, 0x5a, 0],
        &[0x42, 0x5a, 0x68],
        &[0x28, 0xb5, 0x2f, 0xfd],
        &[4, 0x22, 0x4d, 0x18],
    ];
    for magic in signatures {
        assert_eq!(detect(magic, 1 << 20), Kind::CompressedArchive, "{magic:?}");
    }
}

#[test]
fn text_cut_inside_a_character_is_text_only_when_the_file_goes_on() {
    let cut = "caf\u{e9}".as_bytes();
    let cut = &cut[..cut.len() - 1];
    assert_eq!(detect(cut, 100), Kind::Text);
    assert_eq!(detect(cut, cut.len() as u64), Kind::Unknown);
    assert_eq!(detect(b"\x00binary", 7), Kind::Unknown);
}

#[test]
fn the_sniffer_reads_only_the_head_and_skips_a_long_id3_tag() {
    let dir = dir("sniff-tagged");
    let path = dir.0.join("tagged.bin");
    // A tag that ends past the head, then an MP3 frame.
    let tag_len = HEAD_BYTES + 100;
    let size = tag_len - 10;
    let mut bytes = vec![0_u8; tag_len + 1000];
    bytes[..3].copy_from_slice(b"ID3");
    bytes[3] = 4;
    for (index, shift) in [21, 14, 7, 0].into_iter().enumerate() {
        bytes[6 + index] = ((size >> shift) & 0x7f) as u8;
    }
    bytes[tag_len..tag_len + 4].copy_from_slice(&[255, 251, 144, 100]);
    std::fs::write(&path, &bytes).unwrap();
    let mut sniffer = Sniffer::new();
    assert_eq!(
        sniffer
            .sniff(&LocalFiles::anywhere(), &path, bytes.len() as u64)
            .unwrap(),
        Kind::CompressedMedia
    );
    assert_eq!(sniffer.budget, TOTAL_BYTES - HEAD_BYTES as u64 - 1000);
}

#[test]
fn a_spent_budget_leaves_the_rest_compressed() {
    let dir = dir("sniff-budget");
    let path = dir.0.join("image.jpg");
    std::fs::write(&path, [255, 216, 255, 219, 0, 0, 0, 0]).unwrap();
    let mut sniffer = Sniffer { budget: 4 };
    assert_eq!(
        sniffer.sniff(&LocalFiles::anywhere(), &path, 8).unwrap(),
        Kind::Unknown
    );
    assert_eq!(sniffer.budget, 0);
    assert_eq!(
        sniffer.sniff(&LocalFiles::anywhere(), &path, 0).unwrap(),
        Kind::Empty
    );
}
