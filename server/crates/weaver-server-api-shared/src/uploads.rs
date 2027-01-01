// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io::{
    BufRead, BufReader, Chain, Cursor, Error, ErrorKind, Read, Result as IoResult, Take,
};

use graphql_turbo::UploadValue;
use weaver_server_core::MAX_TORRENT_FILE_BYTES;
use weaver_server_core::ingest::classify::{
    SUBMISSION_TEXT_LIMIT_BYTES, magnet_too_long, oversized_magnet,
};
use weaver_server_core::ingest::{
    IntakeStep, Kind, SubmissionInvalid, SubmitNzbError, XZ_DECODER_MEMORY_LIMIT_BYTES,
    bzip2_multistream_decoder, classify, xz_multistream_decoder,
};
use weaver_server_core::security::RuntimeSecurityConfig;

use weaver_server_api_core::refusal_code::RefusalCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UploadEncoding {
    Plain,
    Zstd,
    Gzip,
    Brotli,
    Deflate,
    Xz,
    Bzip2,
}

// The longest magic number looked for, xz's.
const UPLOAD_MAGIC_LEN: usize = 6;

// The compression the first bytes of an NZB announce. An NZB is XML, so none
// of these can open a plain one. Brotli and raw deflate have no magic number.
fn encoding_from_magic(bytes: &[u8]) -> UploadEncoding {
    const GZIP_MAGIC: &[u8] = &[0x1f, 0x8b];
    const ZSTD_MAGIC: &[u8] = &[0x28, 0xb5, 0x2f, 0xfd];
    const XZ_MAGIC: &[u8] = &[0xfd, b'7', b'z', b'X', b'Z', 0x00];
    const BZIP2_MAGIC: &[u8] = b"BZh";

    if bytes.starts_with(GZIP_MAGIC) {
        UploadEncoding::Gzip
    } else if bytes.starts_with(ZSTD_MAGIC) {
        UploadEncoding::Zstd
    } else if bytes.starts_with(XZ_MAGIC) {
        UploadEncoding::Xz
    } else if bytes.starts_with(BZIP2_MAGIC) {
        UploadEncoding::Bzip2
    } else {
        UploadEncoding::Plain
    }
}

// An upload whose first bytes were read and are put back in front of it.
type Sniffed<R> = Chain<Take<Cursor<[u8; UPLOAD_MAGIC_LEN]>>, R>;

// Reads the first bytes of an upload to learn its compression, and hands back
// a reader that still starts at the first byte.
fn sniff_upload_encoding<R: Read>(mut source: R) -> IoResult<(UploadEncoding, Sniffed<R>)> {
    let mut prefix = [0_u8; UPLOAD_MAGIC_LEN];
    let mut filled = 0;
    while filled < prefix.len() {
        match source.read(&mut prefix[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    let encoding = encoding_from_magic(&prefix[..filled]);
    Ok((
        encoding,
        Cursor::new(prefix).take(filled as u64).chain(source),
    ))
}

fn detect_upload_encoding(upload: &UploadValue) -> UploadEncoding {
    let filename = upload.filename.trim().to_ascii_lowercase();
    if filename.ends_with(".zst") {
        return UploadEncoding::Zstd;
    }
    if filename.ends_with(".gz") || filename.ends_with(".gzip") {
        return UploadEncoding::Gzip;
    }
    if filename.ends_with(".br") {
        return UploadEncoding::Brotli;
    }
    if filename.ends_with(".deflate") {
        return UploadEncoding::Deflate;
    }
    if filename.ends_with(".xz") {
        return UploadEncoding::Xz;
    }
    if filename.ends_with(".bz2") {
        return UploadEncoding::Bzip2;
    }

    let Some(content_type) = upload.content_type.as_deref() else {
        return UploadEncoding::Plain;
    };
    let normalized = content_type.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "application/zstd" | "application/x-zstd" | "application/octet-stream+zstd" => {
            UploadEncoding::Zstd
        }
        "application/gzip" | "application/x-gzip" | "application/octet-stream+gzip" => {
            UploadEncoding::Gzip
        }
        "application/brotli" | "application/x-brotli" | "application/octet-stream+brotli" => {
            UploadEncoding::Brotli
        }
        "application/deflate" | "application/x-deflate" | "application/octet-stream+deflate" => {
            UploadEncoding::Deflate
        }
        "application/x-xz" | "application/xz" | "application/octet-stream+xz" => UploadEncoding::Xz,
        "application/x-bzip2" | "application/x-bzip" | "application/octet-stream+bzip2" => {
            UploadEncoding::Bzip2
        }
        _ => UploadEncoding::Plain,
    }
}

// An upload past its size limit. It travels inside the I/O error it is read
// through, so the answer can name it by type, not by its sentence.
#[derive(Debug)]
struct UploadTooLarge(String);

impl std::fmt::Display for UploadTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UploadTooLarge {}

// A decoded upload that is a magnet link past the text bound.
#[derive(Debug)]
struct MagnetTooLong;

impl std::fmt::Display for MagnetTooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&magnet_too_long())
    }
}

impl std::error::Error for MagnetTooLong {}

fn too_large(message: String) -> Error {
    Error::new(ErrorKind::InvalidData, UploadTooLarge(message))
}

// Whether an upload's read failed because the upload passed its limit.
pub fn is_upload_too_large(error: &Error) -> bool {
    error
        .get_ref()
        .is_some_and(|inner| inner.is::<UploadTooLarge>())
}

// An upload refused, worded as it stands: past its size limit it is too
// large, a failure to keep it or a pipeline answer keeps its own code, and
// anything else is bad input.
pub fn upload_refusal(error: SubmitNzbError) -> graphql_turbo::Error {
    let code = match &error {
        SubmitNzbError::Upload(io) if is_upload_too_large(io) => RefusalCode::UploadTooLarge,
        SubmitNzbError::Save(_)
        | SubmitNzbError::Stopped {
            step: IntakeStep::Save,
            ..
        } => RefusalCode::Internal,
        SubmitNzbError::Fetch(_) => RefusalCode::FetchFailed,
        SubmitNzbError::State(state) => weaver_server_api_core::observability::state_code(state),
        SubmitNzbError::Scheduler(scheduler) => {
            weaver_server_api_core::observability::scheduler_code(scheduler)
        }
        SubmitNzbError::Parse(_)
        | SubmitNzbError::Empty
        | SubmitNzbError::Upload(_)
        | SubmitNzbError::Stopped {
            step: IntakeStep::Read,
            ..
        }
        | SubmitNzbError::NotXml
        | SubmitNzbError::Invalid(_)
        | SubmitNzbError::InvalidCategory(_)
        | SubmitNzbError::DuplicateBlocked { .. }
        | SubmitNzbError::IdempotencyConflict { .. } => RefusalCode::InvalidInput,
    };
    weaver_server_api_core::auth::graphql_error(code, error.to_string())
}

struct LimitedReader<R> {
    inner: R,
    remaining: u64,
    limit: u64,
    label: &'static str,
}

impl<R> LimitedReader<R> {
    fn new(inner: R, limit: u64, label: &'static str) -> Self {
        Self {
            inner,
            remaining: limit,
            limit,
            label,
        }
    }
}

impl<R: Read> Read for LimitedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let cap = usize::try_from(self.remaining.saturating_add(1))
            .unwrap_or(usize::MAX)
            .min(buf.len());
        let read = self.inner.read(&mut buf[..cap])?;
        if read as u64 > self.remaining {
            return Err(too_large(format!(
                "{} exceeds {} bytes",
                self.label, self.limit
            )));
        }
        self.remaining -= read as u64;
        Ok(read)
    }
}

pub fn normalize_uploaded_nzb_reader(
    upload: UploadValue,
) -> Result<Box<dyn Read + Send>, SubmitNzbError> {
    let limits = RuntimeSecurityConfig::from_env_or_default_for_tests();
    let named = detect_upload_encoding(&upload);
    let source = LimitedReader::new(
        Cursor::new(upload.content),
        limits.nzb_upload_limit_bytes,
        "NZB upload",
    );
    // A compressed NZB under a plain name (gzip in disguise) is
    // known by its first bytes. A name or content type that names an encoding
    // is taken at its word.
    let (sniffed, source) = sniff_upload_encoding(source).map_err(SubmitNzbError::Upload)?;
    let encoding = if named == UploadEncoding::Plain {
        sniffed
    } else {
        named
    };

    let decoded: Box<dyn Read + Send> = match encoding {
        UploadEncoding::Plain => Box::new(source),
        UploadEncoding::Zstd => {
            let decoder =
                zstd::stream::read::Decoder::new(source).map_err(SubmitNzbError::Upload)?;
            Box::new(decoder)
        }
        UploadEncoding::Gzip => Box::new(flate2::read::GzDecoder::new(source)),
        UploadEncoding::Brotli => Box::new(brotli::Decompressor::new(source, 64 * 1024)),
        UploadEncoding::Deflate => Box::new(flate2::read::DeflateDecoder::new(source)),
        UploadEncoding::Xz => Box::new(
            xz_multistream_decoder(source, XZ_DECODER_MEMORY_LIMIT_BYTES)
                .map_err(SubmitNzbError::Upload)?,
        ),
        UploadEncoding::Bzip2 => Box::new(bzip2_multistream_decoder(source)),
    };

    Ok(Box::new(LimitedReader::new(
        decoded,
        limits.nzb_decompressed_limit_bytes,
        "decompressed NZB",
    )))
}

/// Identify the uploaded content and keep NZBs on the streaming intake.
/// Submit retains decoded torrent inputs, while staging only verifies them.
pub async fn classify_upload(
    upload: &UploadValue,
    retain_decoded: bool,
) -> Result<(Kind, Option<Vec<u8>>), SubmitNzbError> {
    if detect_upload_encoding(upload) == UploadEncoding::Plain
        && encoding_from_magic(&upload.content) == UploadEncoding::Plain
    {
        if oversized_magnet(&upload.content) {
            return Err(SubmissionInvalid::MagnetTooLong.into());
        }
        return Ok((classify(&upload.content), None));
    }

    let upload = UploadValue {
        filename: upload.filename.clone(),
        content_type: upload.content_type.clone(),
        content: upload.content.clone(),
    };
    tokio::task::spawn_blocking(move || {
        let reader = normalize_uploaded_nzb_reader(upload)?;
        classify_decoded_upload(reader, MAX_TORRENT_FILE_BYTES as u64, retain_decoded).map_err(
            |error| match error.get_ref() {
                Some(inner) if inner.is::<MagnetTooLong>() => {
                    SubmissionInvalid::MagnetTooLong.into()
                }
                _ => SubmitNzbError::Upload(error),
            },
        )
    })
    .await
    .map_err(|error| SubmitNzbError::stopped(IntakeStep::Read, error))?
}

fn classify_decoded_upload(
    reader: impl Read,
    metainfo_limit: u64,
    retain_decoded: bool,
) -> IoResult<(Kind, Option<Vec<u8>>)> {
    let mut reader = BufReader::with_capacity(
        128,
        LimitedReader::new(reader, metainfo_limit, "decompressed torrent metainfo"),
    );
    let mut bytes = Vec::new();
    reader.by_ref().take(2).read_to_end(&mut bytes)?;
    if classify(&bytes) == Kind::Metainfo {
        let decoded = if retain_decoded {
            reader.read_to_end(&mut bytes)?;
            Some(bytes)
        } else {
            std::io::copy(&mut reader, &mut std::io::sink())?;
            None
        };
        return Ok((Kind::Metainfo, decoded));
    }

    let peek = reader.fill_buf()?;
    let bom = bytes == [0xef, 0xbb] && peek.starts_with(&[0xbf]);
    let first = bytes
        .iter()
        .chain(peek)
        .skip(if bom { 3 } else { 0 })
        .find(|byte| !byte.is_ascii_whitespace());
    if first == Some(&b'<') {
        return Ok((Kind::Nzb, None));
    }

    let remaining = (SUBMISSION_TEXT_LIMIT_BYTES + 1 - bytes.len()) as u64;
    reader.take(remaining).read_to_end(&mut bytes)?;
    // A magnet link past the text bound is refused, not read as a document.
    if oversized_magnet(&bytes) {
        return Err(Error::new(ErrorKind::InvalidInput, MagnetTooLong));
    }
    match classify(&bytes) {
        kind @ Kind::Magnet(_) => Ok((kind, retain_decoded.then_some(bytes))),
        _ => Ok((Kind::Nzb, None)),
    }
}

// Whether base64 text of `encoded_len` characters can decode to an NZB within
// the inline limit. Checked before decoding so an oversized string is refused
// without first being decoded in full.
pub fn inline_nzb_base64_fits(encoded_len: usize) -> Result<(), SubmitNzbError> {
    let limit = RuntimeSecurityConfig::from_env_or_default_for_tests().nzb_upload_limit_bytes;
    if base64_len_within(encoded_len, limit) {
        return Ok(());
    }
    Err(SubmitNzbError::Upload(too_large(format!(
        "NZB upload exceeds {limit} bytes"
    ))))
}

// Padded base64 spends four characters on every three bytes.
fn base64_len_within(encoded_len: usize, limit: u64) -> bool {
    (encoded_len as u64) <= limit.div_ceil(3).saturating_mul(4)
}

// Read NZB bytes that arrived inline, decompressing them when their magic
// says gzip, zstd, xz or bzip2. Inline bytes carry no filename or content type, so
// the bytes themselves are the only evidence; the upload limits still apply.
pub fn read_inline_nzb_bytes(bytes: Vec<u8>) -> Result<Vec<u8>, SubmitNzbError> {
    let limits = RuntimeSecurityConfig::from_env_or_default_for_tests();
    if bytes.len() as u64 > limits.nzb_upload_limit_bytes {
        return Err(SubmitNzbError::Upload(too_large(format!(
            "NZB upload exceeds {} bytes",
            limits.nzb_upload_limit_bytes
        ))));
    }
    let encoding = encoding_from_magic(&bytes);
    let source = Cursor::new(bytes);
    let decoded: Box<dyn Read + Send> = match encoding {
        UploadEncoding::Gzip => Box::new(flate2::read::GzDecoder::new(source)),
        UploadEncoding::Zstd => {
            Box::new(zstd::stream::read::Decoder::new(source).map_err(SubmitNzbError::Upload)?)
        }
        UploadEncoding::Xz => Box::new(
            xz_multistream_decoder(source, XZ_DECODER_MEMORY_LIMIT_BYTES)
                .map_err(SubmitNzbError::Upload)?,
        ),
        UploadEncoding::Bzip2 => Box::new(bzip2_multistream_decoder(source)),
        UploadEncoding::Plain | UploadEncoding::Brotli | UploadEncoding::Deflate => {
            Box::new(source)
        }
    };
    let mut xml = Vec::new();
    LimitedReader::new(
        decoded,
        limits.nzb_decompressed_limit_bytes,
        "decompressed NZB",
    )
    .read_to_end(&mut xml)
    .map_err(SubmitNzbError::Upload)?;
    Ok(xml)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    use lzma_turbo::{LzmaEncProps, XzWriter};

    fn code_of(error: &graphql_turbo::Error) -> Option<graphql_turbo::Value> {
        error.extensions().get("code").cloned()
    }

    // An upload past its limit is too large; a failure to keep it is a fault;
    // anything else is bad input. Each keeps its sentence.
    #[test]
    fn each_upload_refusal_carries_the_code_of_its_kind() {
        let too_large = inline_nzb_base64_fits(usize::MAX).unwrap_err();
        let message = too_large.to_string();
        let refused = upload_refusal(too_large);
        assert_eq!(refused.message, message);
        assert_eq!(
            code_of(&refused),
            Some(graphql_turbo::Value::from("UPLOAD_TOO_LARGE"))
        );

        let cases = [
            (SubmitNzbError::Empty, "INVALID_INPUT"),
            (SubmitNzbError::NotXml, "INVALID_INPUT"),
            (
                SubmitNzbError::Upload(std::io::Error::other("truncated")),
                "INVALID_INPUT",
            ),
            (
                SubmitNzbError::Save(std::io::Error::other("disk gone")),
                "INTERNAL",
            ),
            (
                weaver_server_core::ingest::NzbFetchFault::Empty.into(),
                "FETCH_FAILED",
            ),
        ];
        for (error, code) in cases {
            let message = error.to_string();
            let refused = upload_refusal(error);
            assert_eq!(refused.message, message);
            assert_eq!(code_of(&refused), Some(graphql_turbo::Value::from(code)));
        }
    }

    #[test]
    fn inline_base64_bound_matches_the_decoded_limit() {
        use base64::Engine;
        for limit in [0_u64, 1, 2, 3, 4, 5, 6, 7, 1024] {
            let largest =
                base64::engine::general_purpose::STANDARD.encode(vec![0_u8; limit as usize]);
            assert!(base64_len_within(largest.len(), limit), "limit {limit}");
            // Base64 length resolves bytes only to whole groups of three; the
            // exact limit is applied to the decoded bytes.
            let over = base64::engine::general_purpose::STANDARD.encode(vec![
                0_u8;
                limit.div_ceil(3)
                    as usize
                    * 3
                    + 1
            ]);
            assert!(!base64_len_within(over.len(), limit), "limit {limit}");
        }
        assert!(inline_nzb_base64_fits(0).is_ok());
        assert!(inline_nzb_base64_fits(usize::MAX).is_err());
    }

    fn minimal_nzb(name: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <file poster="test@test.com" date="1234567890" subject="{name} - &quot;file.rar&quot; yEnc (1/1)">
    <groups><group>alt.binaries.test</group></groups>
    <segments><segment bytes="500000" number="1">{name}-seg1@test.com</segment></segments>
  </file>
</nzb>"#
        )
    }

    fn make_xz_upload(filename: &str, content_type: &str, name: &str) -> UploadValue {
        let props = LzmaEncProps::xz_preset(0, false).unwrap();
        let mut writer = XzWriter::new(Vec::new(), &props).unwrap();
        writer.write_all(minimal_nzb(name).as_bytes()).unwrap();
        UploadValue {
            filename: filename.to_string(),
            content_type: Some(content_type.to_string()),
            content: writer.finish().unwrap().into(),
        }
    }

    #[test]
    fn limited_reader_errors_after_limit() {
        let mut reader = LimitedReader::new(std::io::Cursor::new(b"abcdef"), 3, "test payload");
        let mut buf = Vec::new();
        let error = reader.read_to_end(&mut buf).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(error.to_string().contains("test payload exceeds 3 bytes"));
    }

    const METAINFO: &[u8] = b"d4:infod4:name7:fixtureee";

    const MAGNET: &str = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";

    fn gzip(payload: &[u8]) -> Vec<u8> {
        let mut writer = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        writer.write_all(payload).unwrap();
        writer.finish().unwrap()
    }

    fn brotli(payload: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        {
            let mut writer = brotli::CompressorWriter::new(&mut bytes, 4096, 5, 22);
            writer.write_all(payload).unwrap();
        }
        bytes
    }

    #[tokio::test]
    async fn compressed_torrents_and_magnets_decode_with_every_upload_codec() {
        use base64::Engine;

        // bzip2-compressed payloads, encoded with Python's bz2.compress.
        let bzip2_metainfo =
            "QlpoOTFBWSZTWQBuQpIAAAOJgASQJyOWQCAAMUwAANRtEHomjiCR0pMJ5GUmk+u3+LuSKcKEgANyFJA=";
        let bzip2_magnet = concat!(
            "QlpoOTFBWSZTWWYd4TUAABmJgH/yv+MWQCAAVFGhoAAABlRoxPUaMTQ8iJUZlx0OpeYGJ2",
            "CCzLlLkLUO7Fh4I+h6pJmvDD+++LuSKcKEgzDvCag=",
        );
        for (extension, payload, kind, bzip2) in [
            ("torrent", METAINFO, Kind::Metainfo, bzip2_metainfo),
            (
                "magnet",
                MAGNET.as_bytes(),
                Kind::Magnet(MAGNET.to_owned()),
                bzip2_magnet,
            ),
        ] {
            let props = LzmaEncProps::xz_preset(0, false).unwrap();
            let mut xz = XzWriter::new(Vec::new(), &props).unwrap();
            xz.write_all(payload).unwrap();
            let mut deflate =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
            deflate.write_all(payload).unwrap();

            for (suffix, encoded) in [
                ("gz", gzip(payload)),
                ("gzip", gzip(payload)),
                ("xz", xz.finish().unwrap()),
                (
                    "bz2",
                    base64::engine::general_purpose::STANDARD
                        .decode(bzip2)
                        .unwrap(),
                ),
                ("zst", zstd::stream::encode_all(payload, 1).unwrap()),
                ("br", brotli(payload)),
                ("deflate", deflate.finish().unwrap()),
            ] {
                let upload = UploadValue {
                    filename: format!("sample.{extension}.{suffix}"),
                    content_type: None,
                    content: encoded.into(),
                };
                let (actual_kind, decoded) = classify_upload(&upload, true).await.unwrap();
                assert_eq!(actual_kind, kind, "{}", upload.filename);
                assert_eq!(decoded.as_deref(), Some(payload), "{}", upload.filename);
                assert_eq!(
                    classify_upload(&upload, false).await.unwrap(),
                    (kind.clone(), None),
                    "{}",
                    upload.filename,
                );
            }
        }
    }

    // A magnet link past the text bound is refused as invalid input naming
    // the bound, plain or compressed, not read as an NZB; one at the bound
    // is a magnet.
    #[tokio::test]
    async fn a_magnet_upload_past_the_text_bound_is_refused() {
        let link = |bytes: usize| {
            let head = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&x.pad=";
            format!("{head}{}", "a".repeat(bytes - head.len()))
        };
        let upload = |content: Vec<u8>| UploadValue {
            filename: "link.magnet".to_owned(),
            content_type: None,
            content: content.into(),
        };
        let over = link(SUBMISSION_TEXT_LIMIT_BYTES + 1);
        for content in [over.as_bytes().to_vec(), gzip(over.as_bytes())] {
            for retain_decoded in [true, false] {
                let Err(SubmitNzbError::Invalid(refused)) =
                    classify_upload(&upload(content.clone()), retain_decoded).await
                else {
                    panic!("a magnet past the bound was not refused as invalid");
                };
                assert_eq!(refused, SubmissionInvalid::MagnetTooLong);
                assert!(
                    refused
                        .to_string()
                        .contains(&SUBMISSION_TEXT_LIMIT_BYTES.to_string())
                );
            }
        }
        let at = link(SUBMISSION_TEXT_LIMIT_BYTES);
        for content in [at.as_bytes().to_vec(), gzip(at.as_bytes())] {
            assert_eq!(
                classify_upload(&upload(content), false).await.unwrap().0,
                Kind::Magnet(at.clone()),
            );
        }
    }

    #[tokio::test]
    async fn compressed_torrents_decode_by_mime_type_or_magic() {
        for (content_type, encoded) in [
            (Some("application/brotli".to_owned()), brotli(METAINFO)),
            (None, gzip(METAINFO)),
        ] {
            let upload = UploadValue {
                filename: "attachment.bin".to_owned(),
                content_type,
                content: encoded.into(),
            };
            assert_eq!(
                classify_upload(&upload, true).await.unwrap(),
                (Kind::Metainfo, Some(METAINFO.to_vec())),
            );
        }

        let upload = UploadValue {
            filename: "attachment.bin".to_owned(),
            content_type: None,
            content: METAINFO.to_vec().into(),
        };
        assert_eq!(
            classify_upload(&upload, true).await.unwrap(),
            (Kind::Metainfo, None)
        );
    }

    #[test]
    fn decoded_nzb_classifies_without_buffering_the_document() {
        let mut xml = b"\xef\xbb\xbf \n<nzb>".to_vec();
        xml.resize(SUBMISSION_TEXT_LIMIT_BYTES * 2, b' ');
        let mut reader = Cursor::new(xml);
        assert_eq!(
            classify_decoded_upload(&mut reader, MAX_TORRENT_FILE_BYTES as u64, false).unwrap(),
            (Kind::Nzb, None),
        );
        assert!(reader.position() <= 128);
    }

    #[test]
    fn decoded_torrent_limit_includes_classification_bytes() {
        let size = METAINFO.len() as u64;
        assert_eq!(
            classify_decoded_upload(METAINFO, size, true).unwrap(),
            (Kind::Metainfo, Some(METAINFO.to_vec())),
        );
        let limit = size - 1;
        for retain_decoded in [true, false] {
            let error = classify_decoded_upload(METAINFO, limit, retain_decoded).unwrap_err();
            assert!(is_upload_too_large(&error));
            assert_eq!(
                error.to_string(),
                format!("decompressed torrent metainfo exceeds {limit} bytes"),
            );
        }
    }

    #[tokio::test]
    async fn stage_checks_compression_integrity_without_retaining_metainfo() {
        let mut encoded = gzip(METAINFO);
        encoded.pop();
        let upload = UploadValue {
            filename: "sample.torrent.gz".to_owned(),
            content_type: None,
            content: encoded.into(),
        };
        assert!(matches!(
            classify_upload(&upload, false).await,
            Err(SubmitNzbError::Upload(_)),
        ));
    }

    #[test]
    fn decoded_magnets_keep_the_submission_text_limit() {
        let mut payload = MAGNET.as_bytes().to_vec();
        payload.resize(SUBMISSION_TEXT_LIMIT_BYTES + 1, b' ');
        let limit = MAX_TORRENT_FILE_BYTES as u64;
        assert_eq!(
            classify_decoded_upload(&payload[..SUBMISSION_TEXT_LIMIT_BYTES], limit, true)
                .unwrap()
                .0,
            Kind::Magnet(MAGNET.to_owned()),
        );
        // Past the limit it is refused, not read as an NZB.
        let error = classify_decoded_upload(payload.as_slice(), limit, true).unwrap_err();
        assert_eq!(error.to_string(), magnet_too_long());
        assert!(!is_upload_too_large(&error));
    }

    // `minimal_nzb("bz2-upload")` as two bzip2 streams, one after the other.
    #[rustfmt::skip]
    const BZIP2_NZB: &[u8] = &[
        0x42, 0x5a, 0x68, 0x39, 0x31, 0x41, 0x59, 0x26, 0x53, 0x59, 0x3a, 0xb4, 0xe5, 0x35, 0x00, 0x00,
        0x1d, 0x5f, 0x80, 0x00, 0x10, 0x51, 0x03, 0xff, 0xff, 0xc5, 0x00, 0x06, 0x00, 0x3f, 0xf7, 0xff,
        0xd0, 0x20, 0x00, 0x84, 0x1a, 0xa9, 0xfa, 0x93, 0xda, 0x93, 0x40, 0x7a, 0x47, 0xa9, 0xe8, 0x6a,
        0x3d, 0x32, 0x41, 0xea, 0x7a, 0x8d, 0x0d, 0x32, 0x60, 0xd5, 0x4f, 0x6a, 0x9e, 0xa3, 0x4c, 0x65,
        0x34, 0xf4, 0xf5, 0x4f, 0x42, 0x68, 0xd1, 0x90, 0xc2, 0x06, 0x65, 0x31, 0x60, 0x8d, 0xe8, 0x31,
        0x61, 0x78, 0xb2, 0x3b, 0x47, 0x21, 0x9e, 0x89, 0x00, 0x9b, 0xe1, 0x3d, 0x4a, 0xba, 0xdc, 0x13,
        0x5f, 0x54, 0xb1, 0x8c, 0x76, 0xc5, 0x2c, 0x63, 0x2a, 0x50, 0x73, 0x36, 0xb7, 0x73, 0x7b, 0x2e,
        0xa0, 0x54, 0xea, 0xa9, 0xb4, 0xef, 0x6a, 0xe0, 0x50, 0x38, 0xd2, 0x4d, 0xf3, 0x2f, 0xed, 0x30,
        0x6e, 0x6c, 0x0e, 0x77, 0x8d, 0xfe, 0xf8, 0xea, 0x88, 0x9e, 0xf4, 0x49, 0xfc, 0x84, 0x27, 0xf4,
        0x95, 0x90, 0xf8, 0xca, 0x0a, 0xf7, 0x84, 0x55, 0xc0, 0x66, 0x12, 0x47, 0xc7, 0x59, 0xc9, 0xcc,
        0x9f, 0xa9, 0x30, 0xce, 0x0d, 0x0d, 0x70, 0xa1, 0x4a, 0x43, 0x69, 0x21, 0x24, 0x06, 0x41, 0x65,
        0xb9, 0x0f, 0x9d, 0x7f, 0xd3, 0x98, 0xba, 0x27, 0x06, 0xaf, 0xc2, 0x69, 0x60, 0xdb, 0xa0, 0xbb,
        0x92, 0x29, 0xc2, 0x84, 0x81, 0xd5, 0xa7, 0x29, 0xa8, 0x42, 0x5a, 0x68, 0x39, 0x31, 0x41, 0x59,
        0x26, 0x53, 0x59, 0x3d, 0xfe, 0x19, 0x72, 0x00, 0x00, 0x19, 0x5d, 0x80, 0x60, 0x10, 0x50, 0x63,
        0xf2, 0x0f, 0x42, 0x00, 0x3f, 0xa7, 0xde, 0x30, 0x20, 0x00, 0x80, 0x34, 0x29, 0x94, 0xf4, 0x69,
        0xa1, 0x89, 0x90, 0x83, 0x20, 0xcc, 0xa1, 0x83, 0x4d, 0x1a, 0x69, 0x84, 0xc4, 0xc9, 0x80, 0x81,
        0xa6, 0x58, 0x1b, 0x00, 0x10, 0x12, 0xcb, 0x44, 0xe6, 0xd8, 0x5d, 0x98, 0x73, 0xd8, 0x7b, 0x46,
        0xe1, 0xca, 0xa6, 0x0b, 0x22, 0x9e, 0x13, 0xcf, 0xd5, 0x55, 0x2c, 0x5c, 0x92, 0xf8, 0x83, 0x43,
        0x3e, 0x9f, 0x69, 0x8e, 0x38, 0xe9, 0xaa, 0x08, 0xbc, 0xeb, 0x4b, 0xe8, 0xfc, 0x7d, 0xc1, 0x6b,
        0xb3, 0xf5, 0x30, 0x20, 0xc0, 0x32, 0xa3, 0xcb, 0x58, 0x90, 0x3f, 0x06, 0x72, 0xa3, 0x19, 0x37,
        0x46, 0xbd, 0xc0, 0x5d, 0x5c, 0x04, 0xb0, 0x87, 0x58, 0x81, 0x71, 0x0e, 0xd7, 0xb4, 0x04, 0x0e,
        0x79, 0x9d, 0x21, 0x78, 0x35, 0x89, 0xba, 0x41, 0x36, 0xae, 0xb6, 0x14, 0x83, 0x4c, 0x46, 0x61,
        0x5f, 0xc5, 0xdc, 0x91, 0x4e, 0x14, 0x24, 0x0f, 0x7f, 0x86, 0x5c, 0x80,
    ];

    fn decoded_upload(filename: &str, content_type: &str, content: Vec<u8>) -> String {
        let upload = UploadValue {
            filename: filename.to_string(),
            content_type: Some(content_type.to_string()),
            content: content.into(),
        };
        let mut xml = String::new();
        normalize_uploaded_nzb_reader(upload)
            .unwrap()
            .read_to_string(&mut xml)
            .unwrap();
        xml
    }

    #[test]
    fn bzip2_uploads_decode_by_name_mime_type_or_magic() {
        for (filename, content_type) in [
            ("named.nzb.bz2", "application/octet-stream"),
            ("mime.nzb", "application/x-bzip2"),
            ("disguised.nzb", "application/x-nzb"),
        ] {
            assert_eq!(
                decoded_upload(filename, content_type, BZIP2_NZB.to_vec()),
                minimal_nzb("bz2-upload"),
                "{filename}"
            );
        }
        assert_eq!(
            read_inline_nzb_bytes(BZIP2_NZB.to_vec()).unwrap(),
            minimal_nzb("bz2-upload").into_bytes()
        );
    }

    // Gzip in disguise: compressed bytes under a plain `.nzb` name.
    #[test]
    fn compressed_uploads_under_a_plain_name_decode_by_magic() {
        let nzb = minimal_nzb("disguised");

        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(nzb.as_bytes()).unwrap();
        let gzip = gzip.finish().unwrap();
        let zstd = zstd::stream::encode_all(nzb.as_bytes(), 1).unwrap();
        let xz = make_xz_upload("x.nzb", "application/x-nzb", "disguised")
            .content
            .to_vec();

        for content in [gzip, zstd, xz] {
            assert_eq!(
                decoded_upload("plain.nzb", "application/x-nzb", content),
                nzb
            );
        }
    }

    #[test]
    fn plain_and_short_uploads_pass_through_the_magic_check() {
        let nzb = minimal_nzb("plain");
        assert_eq!(
            decoded_upload("plain.nzb", "application/x-nzb", nzb.clone().into_bytes()),
            nzb
        );
        for short in ["", "<", "<nzb/"] {
            assert_eq!(
                decoded_upload("short.nzb", "application/x-nzb", short.as_bytes().to_vec()),
                short
            );
        }
    }
}
