// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io::{Cursor, Write};

use sevenz_turbo::encoder_options::{AesEncoderOptions, Lzma2Options};
use sevenz_turbo::{ArchiveEntry, ArchiveWriter, EncoderConfiguration, EncoderMethod, Password};

use super::*;

const PASSWORD: &str = "a-test-passphrase";

const MINIMAL: &str = r#"
version = 1
name = "Example Tracker"
revision = "2026-10-25"
host_patterns = ["*.Tracker.Example.", "announce.tracker.net", "*.tracker.example"]
"#;

fn with(extra: &str) -> String {
    format!("{MINIMAL}\n{extra}")
}

// Reads `bytes` with a decode limit of its own, so no other test's archive
// takes its place.
fn read(bytes: &[u8], password: Option<&str>) -> Result<TrackerFile, TrackerFileFault> {
    read_limited(bytes, password, &DecodeLimit::new(MAX_DECODING))
}

fn refused(bytes: &[u8], password: Option<&str>) -> String {
    read(bytes, password)
        .expect_err("the file is refused")
        .to_string()
}

// A certificate for `subject` and its key.
fn identity(subject: &str) -> TrackerCertificate {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, subject);
    TrackerCertificate {
        certificate_pem: params.self_signed(&key).unwrap().pem(),
        private_key_pem: key.serialize_pem(),
    }
}

fn inline_ssl(ssl: &TrackerCertificate) -> String {
    format!(
        "[ssl]\ncertificate_pem = '''\n{}'''\nprivate_key_pem = '''\n{}'''\n",
        ssl.certificate_pem, ssl.private_key_pem
    )
}

const FILE_SSL: &str = "[ssl]\ncertificate_file = \"cert.pem\"\nprivate_key_file = \"key.pem\"\n";

// A 7z archive of `entries`, its content and, when asked, its header
// enciphered under `password`, with a cheap key derivation.
fn sevenz(entries: &[(&str, &[u8])], password: Option<&str>, encrypt_header: bool) -> Vec<u8> {
    let methods = match password {
        Some(password) => vec![
            EncoderConfiguration::from(
                AesEncoderOptions::new(Password::new(password)).with_num_cycles_power(4),
            ),
            EncoderConfiguration::new(EncoderMethod::COPY),
        ],
        None => {
            let mut options = Lzma2Options::from_level(1);
            options.set_dictionary_size(64 << 10);
            vec![EncoderConfiguration::from(options)]
        }
    };
    let mut writer = ArchiveWriter::new(Cursor::new(Vec::new())).unwrap();
    writer.set_content_methods(methods);
    writer.set_encrypt_header(encrypt_header);
    for (name, bytes) in entries {
        writer
            .push_archive_entry(
                ArchiveEntry::new_file(name),
                Some(Cursor::new(bytes.to_vec())),
            )
            .unwrap();
    }
    writer.finish().unwrap().into_inner()
}

enum ZipEntry<'a> {
    File(&'a str, &'a [u8]),
    Link(&'a str, &'a str),
}

fn zip_with(entries: &[ZipEntry<'_>], password: Option<&str>, deflate: bool) -> Vec<u8> {
    let mut writer = ::zip::ZipWriter::new(Cursor::new(Vec::new()));
    let method = if deflate {
        ::zip::CompressionMethod::Deflated
    } else {
        ::zip::CompressionMethod::Stored
    };
    let options = ::zip::write::SimpleFileOptions::default().compression_method(method);
    let options = match password {
        Some(password) => options.with_aes_encryption(::zip::AesMode::Aes256, password),
        None => options,
    };
    for entry in entries {
        match entry {
            ZipEntry::File(name, bytes) => {
                writer.start_file(*name, options).unwrap();
                writer.write_all(bytes).unwrap();
            }
            ZipEntry::Link(name, target) => writer.add_symlink(*name, *target, options).unwrap(),
        }
    }
    writer.finish().unwrap().into_inner()
}

fn zip(entries: &[(&str, &[u8])], password: Option<&str>) -> Vec<u8> {
    let entries: Vec<_> = entries
        .iter()
        .map(|(name, bytes)| ZipEntry::File(name, bytes))
        .collect();
    zip_with(&entries, password, false)
}

// A RAR 2.9 archive of stored members, each enciphered under `password`
// when one is given, written here because the workspace has no RAR writer.
// `volume` marks it the first volume of several.
fn rar(entries: &[(&str, &[u8])], password: Option<&str>, volume: bool) -> Vec<u8> {
    rar_with(entries, password, volume, false)
}

// As `rar`; `split` marks each member continued in a next volume, which the
// archive itself does not say it has.
fn rar_with(
    entries: &[(&str, &[u8])],
    password: Option<&str>,
    volume: bool,
    split: bool,
) -> Vec<u8> {
    let crc =
        |bytes: &[u8]| crc_turbo::checksum(crc_turbo::CrcAlgorithm::Crc32IsoHdlc, bytes) as u32;
    let block = |kind: u8, flags: u16, body: &[u8]| {
        let mut rest = vec![kind];
        rest.extend(flags.to_le_bytes());
        rest.extend(((7 + body.len()) as u16).to_le_bytes());
        rest.extend(body);
        let mut out = (crc(&rest) as u16).to_le_bytes().to_vec();
        out.extend(rest);
        out
    };
    let mut out = b"Rar!\x1a\x07\x00".to_vec();
    out.extend(block(0x73, u16::from(volume), &[0; 6]));
    let salt = [7u8; 8];
    for (name, bytes) in entries {
        let packed = match password {
            Some(password) => {
                let (key, iv) = unrar_rs::rar4_derive_key(password, Some(&salt));
                let mut cipher = bytes.to_vec();
                cipher.resize(bytes.len().next_multiple_of(16), 0);
                unrar_rs::encrypt_cipher_range_rar4(&key, &iv, &mut cipher).unwrap();
                cipher
            }
            None => bytes.to_vec(),
        };
        let mut flags = 0x8000u16;
        if password.is_some() {
            flags |= 0x0004 | 0x0400;
        }
        if volume || split {
            flags |= 0x0002;
        }
        let mut body = Vec::new();
        body.extend((packed.len() as u32).to_le_bytes());
        body.extend((bytes.len() as u32).to_le_bytes());
        body.push(2);
        body.extend(crc(bytes).to_le_bytes());
        body.extend(0x5a21_0000u32.to_le_bytes());
        body.push(29);
        body.push(0x30);
        body.extend((name.len() as u16).to_le_bytes());
        body.extend(0x20u32.to_le_bytes());
        body.extend(name.as_bytes());
        if password.is_some() {
            body.extend(salt);
        }
        out.extend(block(0x74, flags, &body));
        out.extend(packed);
    }
    out.extend(block(0x7b, 0x4000 | u16::from(volume), &[]));
    out
}

// A plain file sets what it may, as it says it; repeats and blanks in its
// password list are dropped and each password is kept as written.
#[test]
fn a_plain_tracker_file_reads() {
    let ssl = identity("user-1");
    let text = with(&format!(
        r#"
[required]
dht = false
webrtc = false
pex = false
lsd = false
encryption = "require"

[recommended]
seeding = {{ ratio_goal = 1, seed_time_goal_minutes = 4320, inactive_goal_minutes = 60, mode = "all", action = "stop", seed_time_counting = "consecutive" }}

[archive_passwords]
values = ["first", " inner space ", "first", "   ", ""]

{}"#,
        inline_ssl(&ssl)
    ));
    let file = read(text.as_bytes(), None).unwrap();
    assert_eq!(file.name, "Example Tracker");
    assert_eq!(file.revision, "2026-10-25");
    assert_eq!(
        file.host_patterns,
        ["*.tracker.example", "announce.tracker.net"]
    );
    assert_eq!(
        file.required,
        Terms {
            dht: Some(false),
            webrtc: Some(false),
            pex: Some(false),
            lsd: Some(false),
            encryption: Some(TorrentEncryption::Require),
            ..Terms::default()
        }
    );
    assert_eq!(
        file.recommended.seeding,
        Some(SeedingTerms {
            ratio_goal: Leaf::Set(1.0),
            seed_time_goal_minutes: Leaf::Set(4320),
            inactive_goal_minutes: Leaf::Set(60),
            mode: Leaf::Set(SeedingGoalMode::All),
            action: Leaf::Set(SeedingAction::Stop),
            seed_time_counting: Leaf::Set(SeedTimeCounting::Consecutive),
        })
    );
    assert_eq!(
        file.archive_passwords
            .as_ref()
            .map(ArchivePasswords::as_slice),
        Some(&["first".to_owned(), " inner space ".to_owned()][..])
    );
    assert_eq!(file.ssl, Some(ssl));

    let debug = format!("{file:?}");
    assert!(!debug.contains("first"), "{debug}");
    assert!(!debug.contains("BEGIN"), "{debug}");

    let bare = read(MINIMAL.as_bytes(), None).unwrap();
    assert_eq!(bare.required, Terms::default());
    assert_eq!(bare.archive_passwords, None);
    assert_eq!(bare.ssl, None);
    let cleared = read(with("[archive_passwords]\nvalues = []").as_bytes(), None).unwrap();
    assert_eq!(cleared.archive_passwords, Some(ArchivePasswords::default()));
}

// Each of the encryption and transport fields takes every value the API
// does, by the same names, in either section; `prefer`, written before
// `preferred` existed, reads as allowed.
#[test]
fn a_tracker_file_takes_every_encryption_and_transport_value() {
    for (name, encryption) in [
        ("allowed", TorrentEncryption::Allowed),
        ("preferred", TorrentEncryption::Preferred),
        ("prefer", TorrentEncryption::Allowed),
        ("require", TorrentEncryption::Require),
        ("disabled", TorrentEncryption::Disabled),
    ] {
        for section in ["required", "recommended"] {
            let file = read(
                with(&format!("[{section}]\nencryption = \"{name}\"")).as_bytes(),
                None,
            )
            .unwrap();
            let terms = if section == "required" {
                file.required
            } else {
                file.recommended
            };
            assert_eq!(terms.encryption, Some(encryption), "{section} {name}");
        }
    }
    for (tcp, utp, downloading, seeding) in [
        (true, true, "tcp", "utp"),
        (true, true, "utp", "tcp"),
        (true, false, "tcp", "tcp"),
        (false, true, "utp", "utp"),
    ] {
        let text = format!(
            "[required]\npeer_tcp = {tcp}\nprefer_downloading = \"{downloading}\"\n\
             [recommended]\npeer_utp = {utp}\nprefer_seeding = \"{seeding}\""
        );
        let file = read(with(&text).as_bytes(), None).unwrap();
        assert_eq!(
            (
                file.required.peer_tcp,
                file.recommended.peer_utp,
                file.required.prefer_downloading.map(PeerTransport::as_str),
                file.recommended.prefer_seeding.map(PeerTransport::as_str),
            ),
            (Some(tcp), Some(utp), Some(downloading), Some(seeding)),
            "{text}"
        );
    }
}

// Every key the file may not set is refused by name, as is a value the
// setting does not take, a required seeding goal, both transports off, and a
// key in both sections.
#[test]
fn a_tracker_file_refuses_what_it_may_not_set() {
    for (extra, named) in [
        ("client = \"qbittorrent\"", "client"),
        ("[required]\nclient = \"qbittorrent\"", "required.client"),
        ("[required]\ntorrent_route = true", "required.torrent_route"),
        ("[recommended]\nforced = true", "recommended.forced"),
        (
            "[recommended]\nnever_pause = true",
            "recommended.never_pause",
        ),
        ("[required]\nunpack = false", "required.unpack"),
        (
            "[recommended]\nupload_limit = 100",
            "recommended.upload_limit",
        ),
        (
            "[recommended]\nseeding = { max_upload_bps = 100 }",
            "recommended.seeding.max_upload_bps",
        ),
        (
            "[required]\nseeding = { ratio_goal = 1.0 }",
            "required.seeding",
        ),
        (
            "[required]\nencryption = \"strict\"",
            "required.encryption must be \"allowed\", \"preferred\", \"require\" or \"disabled\", not \"strict\".",
        ),
        (
            "[recommended]\nencryption = true",
            "recommended.encryption must be",
        ),
        ("[required]\npeer_tcp = \"no\"", "required.peer_tcp"),
        ("[recommended]\npeer_utp = 0", "recommended.peer_utp"),
        (
            "[required]\nprefer_downloading = \"udp\"",
            "required.prefer_downloading must be \"tcp\" or \"utp\", not \"udp\".",
        ),
        (
            "[recommended]\nprefer_seeding = \"TCP\"",
            "recommended.prefer_seeding must be \"tcp\" or \"utp\"",
        ),
        (
            "[required]\npeer_tcp = false\n[recommended]\npeer_utp = false",
            "peer_tcp and peer_utp cannot both be false.",
        ),
        (
            "[recommended]\npeer_protocol = \"tcp_first\"",
            "recommended.peer_protocol",
        ),
        ("[required]\ndht = \"no\"", "required.dht"),
        (
            "[archive_passwords]\nfile = \"x\"",
            "archive_passwords.file",
        ),
        (
            "[ssl]\ncertificate_path = \"/etc/x\"",
            "ssl.certificate_path",
        ),
        ("[recommended]\nseeding = { mode = \"most\" }", "\"most\""),
        (
            "[recommended]\nseeding = { seed_time_counting = \"daily\" }",
            "\"daily\"",
        ),
        (
            "[required]\nseeding = { seed_time_counting = \"consecutive\" }",
            "required.seeding",
        ),
    ] {
        let error = refused(with(extra).as_bytes(), None);
        assert!(error.contains(named), "{extra}: {error}");
    }

    let error = refused(
        with("[required]\npex = false\n[recommended]\npex = true").as_bytes(),
        None,
    );
    assert_eq!(error, "pex is in both [required] and [recommended].");

    for (text, named) in [
        (MINIMAL.replace("version = 1", "version = 2"), "version"),
        (MINIMAL.replace("version = 1", ""), "version"),
        (
            MINIMAL.replace("Example Tracker", &"n".repeat(129)),
            "128 bytes",
        ),
        (MINIMAL.replace("Example Tracker", " "), "name is empty"),
        (MINIMAL.replace("2026-10-25", &"r".repeat(65)), "64 bytes"),
        (
            MINIMAL.replace("*.Tracker.Example.", "tracker example"),
            "host_patterns",
        ),
        (
            MINIMAL.replace("*.Tracker.Example.", "*.com"),
            "host_patterns",
        ),
        (
            MINIMAL.replace(
                r#"["*.Tracker.Example.", "announce.tracker.net", "*.tracker.example"]"#,
                "[]",
            ),
            "names no host",
        ),
        (
            MINIMAL.replace(
                r#"["*.Tracker.Example.", "announce.tracker.net", "*.tracker.example"]"#,
                r#""tracker.example""#,
            ),
            "list of hosts",
        ),
        ("not = [toml".to_owned(), "not TOML"),
    ] {
        let error = refused(text.as_bytes(), None);
        assert!(error.contains(named), "{text}: {error}");
    }

    let many: Vec<String> = (0..=ArchivePasswords::MAX)
        .map(|n| format!("\"password-{n}\""))
        .collect();
    let error = refused(
        with(&format!(
            "[archive_passwords]\nvalues = [{}]",
            many.join(",")
        ))
        .as_bytes(),
        None,
    );
    assert!(error.contains("more than 10 passwords"), "{error}");
    let long = format!("\"{}\"", "p".repeat(ArchivePasswords::MAX_BYTES + 1));
    let error = refused(
        with(&format!("[archive_passwords]\nvalues = [{long}]")).as_bytes(),
        None,
    );
    assert!(error.contains("larger than 64 KiB"), "{error}");
}

// An identity inline and by archive file at once, half of one, a file named
// from a plain file, and a key of another certificate are each refused.
#[test]
fn a_tracker_files_ssl_is_one_whole_pair() {
    let ssl = identity("user-1");
    let other = identity("user-2");
    let mixed = format!(
        "[ssl]\ncertificate_pem = '''\n{}'''\nprivate_key_file = \"key.pem\"\n",
        ssl.certificate_pem
    );
    let archive = sevenz(
        &[
            ("tracker.toml", with(&mixed).as_bytes()),
            ("key.pem", ssl.private_key_pem.as_bytes()),
        ],
        None,
        false,
    );
    let error = refused(&archive, None);
    assert!(error.contains("only one"), "{error}");

    let error = refused(with(FILE_SSL).as_bytes(), None);
    assert!(error.contains("not in an archive"), "{error}");

    let half = format!("[ssl]\ncertificate_pem = '''\n{}'''\n", ssl.certificate_pem);
    let error = refused(with(&half).as_bytes(), None);
    assert!(error.contains("both"), "{error}");

    let mismatched = TrackerCertificate {
        certificate_pem: ssl.certificate_pem.clone(),
        private_key_pem: other.private_key_pem.clone(),
    };
    let error = refused(with(&inline_ssl(&mismatched)).as_bytes(), None);
    assert!(
        error.starts_with("The [ssl] certificate is refused"),
        "{error}"
    );
    assert!(!error.contains("BEGIN"), "{error}");

    let archive = sevenz(
        &[
            ("tracker.toml", with(FILE_SSL).as_bytes()),
            ("cert.pem", ssl.certificate_pem.as_bytes()),
            ("key.pem", other.private_key_pem.as_bytes()),
        ],
        None,
        false,
    );
    let error = refused(&archive, None);
    assert!(
        error.starts_with("The [ssl] certificate is refused"),
        "{error}"
    );

    let outside = "[ssl]\ncertificate_file = \"../cert.pem\"\nprivate_key_file = \"key.pem\"\n";
    let archive = zip(
        &[
            ("tracker.toml", with(outside).as_bytes()),
            ("key.pem", ssl.private_key_pem.as_bytes()),
        ],
        None,
    );
    let error = refused(&archive, None);
    assert!(error.contains("not a path outside it"), "{error}");
}

// Each archive kind reads plain and enciphered, the identity coming from
// two of its members; the approved path is a 7z with its header enciphered.
#[test]
fn a_tracker_file_reads_from_each_kind_of_archive() {
    let ssl = identity("user-1");
    let text = with(&format!("[required]\npex = false\n{FILE_SSL}"));
    let entries: [(&str, &[u8]); 3] = [
        ("tracker.toml", text.as_bytes()),
        ("cert.pem", ssl.certificate_pem.as_bytes()),
        ("key.pem", ssl.private_key_pem.as_bytes()),
    ];
    for (kind, bytes, password) in [
        ("7z", sevenz(&entries, None, false), None),
        (
            "7z enciphered",
            sevenz(&entries, Some(PASSWORD), false),
            Some(PASSWORD),
        ),
        (
            "7z, header enciphered",
            sevenz(&entries, Some(PASSWORD), true),
            Some(PASSWORD),
        ),
        ("zip", zip(&entries, None), None),
        (
            "zip enciphered",
            zip(&entries, Some(PASSWORD)),
            Some(PASSWORD),
        ),
        ("rar", rar(&entries, None, false), None),
        (
            "rar enciphered",
            rar(&entries, Some(PASSWORD), false),
            Some(PASSWORD),
        ),
    ] {
        let file = read(&bytes, password).unwrap_or_else(|error| panic!("{kind}: {error}"));
        assert_eq!(file.required.pex, Some(false), "{kind}");
        assert_eq!(file.ssl.as_ref(), Some(&ssl), "{kind}");
    }
}

// An enciphered archive with no password asks for one; with the wrong one it
// says so, and never repeats what was tried.
#[test]
fn a_wrong_password_is_named_and_never_repeated() {
    let entries: [(&str, &[u8]); 1] = [("tracker.toml", MINIMAL.as_bytes())];
    let tried = "tried-and-wrong";
    for (kind, bytes) in [
        ("7z", sevenz(&entries, Some(PASSWORD), false)),
        (
            "7z, header enciphered",
            sevenz(&entries, Some(PASSWORD), true),
        ),
        ("zip", zip(&entries, Some(PASSWORD))),
        ("rar", rar(&entries, Some(PASSWORD), false)),
    ] {
        let error = refused(&bytes, Some(tried));
        assert_eq!(error, TrackerFileFault::WrongPassword.to_string(), "{kind}");
        let error = refused(&bytes, None);
        assert_eq!(error, TrackerFileFault::NeedsPassword.to_string(), "{kind}");
    }
}

// Too large an upload, an archive that decodes past the bound or declares
// it, and too many entries are refused before the bound is passed.
#[test]
fn a_tracker_file_is_refused_past_its_bounds() {
    let error = refused(&vec![b'#'; MAX_UPLOAD_BYTES + 1], None);
    assert!(error.contains("larger than 1024 KiB"), "{error}");

    let zeros = vec![0u8; MAX_DECODED_BYTES as usize + 1];
    let entries = [
        ZipEntry::File("tracker.toml", MINIMAL.as_bytes()),
        ZipEntry::File("padding.bin", &zeros),
    ];
    let bomb = zip_with(&entries, None, true);
    assert!(bomb.len() < MAX_UPLOAD_BYTES);
    let error = refused(&bomb, None);
    assert!(error.contains("decodes to more than 1024 KiB"), "{error}");

    let bomb = sevenz(
        &[
            ("tracker.toml", MINIMAL.as_bytes()),
            ("padding.bin", &zeros),
        ],
        None,
        false,
    );
    assert!(bomb.len() < MAX_UPLOAD_BYTES);
    let error = refused(&bomb, None);
    assert!(error.contains("more than a tracker file may"), "{error}");

    let names: Vec<String> = (0..=MAX_ENTRIES).map(|n| format!("{n}.txt")).collect();
    let many: Vec<(&str, &[u8])> = names
        .iter()
        .map(|name| (name.as_str(), &b"x"[..]))
        .collect();
    for (kind, bytes) in [
        ("7z", sevenz(&many, None, false)),
        ("zip", zip(&many, None)),
        ("rar", rar(&many, None, false)),
    ] {
        let error = refused(&bytes, None);
        assert!(error.contains("16"), "{kind}: {error}");
    }
}

// Two TOMLs, none, a member the TOML does not name, a path out of the
// archive, a link and an archive inside the archive are each refused.
#[test]
fn a_tracker_archive_holds_one_toml_and_what_it_names() {
    let toml = MINIMAL.as_bytes();
    let error = refused(&zip(&[("a.toml", toml), ("b.TOML", toml)], None), None);
    assert_eq!(error, "The archive holds more than one TOML file.");
    let error = refused(&zip(&[("readme.txt", b"hi")], None), None);
    assert_eq!(error, "The archive holds no TOML file.");
    let error = refused(
        &sevenz(&[("tracker.toml", toml), ("extra.pem", b"x")], None, false),
        None,
    );
    assert_eq!(
        error,
        "The archive holds extra.pem, which the tracker file does not name."
    );

    for (kind, bytes) in [
        ("7z", sevenz(&[("../tracker.toml", toml)], None, false)),
        ("zip", zip(&[("../tracker.toml", toml)], None)),
        ("zip absolute", zip(&[("/etc/tracker.toml", toml)], None)),
        ("rar", rar(&[("../tracker.toml", toml)], None, false)),
    ] {
        let error = refused(&bytes, None);
        assert!(error.contains("a path outside it"), "{kind}: {error}");
    }

    let linked = zip_with(
        &[
            ZipEntry::File("tracker.toml", toml),
            ZipEntry::Link("key.pem", "/etc/ssl/private/key.pem"),
        ],
        None,
        false,
    );
    let error = refused(&linked, None);
    assert_eq!(error, "The archive's key.pem is a link.");

    let inner = zip(&[("tracker.toml", toml)], None);
    for name in ["inner.zip", "inner.bin"] {
        let error = refused(&zip(&[("tracker.toml", toml), (name, &inner)], None), None);
        assert_eq!(
            error,
            format!("The archive's {name} is an archive inside it.")
        );
    }
}

// One volume of several is refused, whatever the kind.
#[test]
fn a_tracker_archive_is_one_volume() {
    let entries: [(&str, &[u8]); 1] = [("tracker.toml", MINIMAL.as_bytes())];
    let whole = sevenz(&entries, None, false);
    let first = &whole[..whole.len() - 8];
    assert_eq!(
        refused(first, None),
        TrackerFileFault::MultiVolume.to_string()
    );
    let mut spanned = b"PK\x07\x08".to_vec();
    spanned.extend(zip(&entries, None));
    assert_eq!(
        refused(&spanned, None),
        TrackerFileFault::MultiVolume.to_string()
    );
    assert_eq!(
        refused(&rar(&entries, None, true), None),
        TrackerFileFault::MultiVolume.to_string()
    );
}

// A RAR member continued in a volume the archive lacks is refused as one
// volume of several, also when its name is one the reader writes otherwise:
// a RAR 2.9 name from Windows separates its folders with a backslash.
#[test]
fn a_rar_member_split_into_a_missing_volume_is_refused_whatever_its_name() {
    let toml = MINIMAL.as_bytes();
    for name in ["tracker.toml", "sub\\tracker.toml"] {
        let bytes = rar_with(&[(name, toml)], None, false, true);
        let refusal = read(&bytes, None).unwrap_err();
        assert_eq!(
            refusal.to_string(),
            TrackerFileFault::MultiVolume.to_string(),
            "{name}"
        );
    }
}

// No more than two archives decode at once; a plain file needs no place.
#[test]
fn no_more_than_two_tracker_archives_decode_at_once() {
    let archive = zip(&[("tracker.toml", MINIMAL.as_bytes())], None);
    let limit = DecodeLimit::new(MAX_DECODING);
    let held: Vec<_> = (0..MAX_DECODING).map(|_| limit.take().unwrap()).collect();
    let error = read_limited(&archive, None, &limit)
        .expect_err("no place is free")
        .to_string();
    assert_eq!(
        error,
        "2 tracker files are being read already; try again in a moment."
    );
    read_limited(MINIMAL.as_bytes(), None, &limit).unwrap();
    drop(held);
    read_limited(&archive, None, &limit).unwrap();
}

// A new rule takes the file's name and hosts; a rule that exists keeps its
// name and the hosts it adds, and while bound may add hosts but not drop
// the file's. A file whose hosts two rules cover is refused.
#[test]
fn a_tracker_file_binds_its_hosts_and_leaves_the_name() {
    let file = read(MINIMAL.as_bytes(), None).unwrap();
    let made = file.apply(None, 1);
    assert_eq!(made.name, "Example Tracker");
    assert_eq!(made.host_patterns, file.host_patterns);

    let own = TrackerRule {
        id: 4,
        name: "ET".to_owned(),
        host_patterns: vec![
            "mirror.example.net".to_owned(),
            "*.tracker.example".to_owned(),
        ],
        ..TrackerRule::default()
    };
    let other = TrackerRule {
        id: 5,
        name: "Other".to_owned(),
        host_patterns: vec!["announce.tracker.net".to_owned()],
        ..TrackerRule::default()
    };
    assert_eq!(
        file.rule_in(std::slice::from_ref(&own))
            .unwrap()
            .map(|rule| rule.id),
        Some(4)
    );
    assert!(file.rule_in(&[]).unwrap().is_none());
    let error = file.rule_in(&[own.clone(), other]).unwrap_err().to_string();
    assert!(error.contains("ET and Other"), "{error}");

    let bound = file.apply(Some(&own), 2);
    assert_eq!(bound.name, "ET");
    assert_eq!(
        bound.host_patterns,
        [
            "mirror.example.net",
            "*.tracker.example",
            "announce.tracker.net"
        ]
    );
    let mut added = bound.clone();
    added.host_patterns.push("extra.example.org".to_owned());
    added.name = "Renamed".to_owned();
    assert_eq!(check_locks(&bound, &added), Ok(()));
    let mut dropped_own = bound.clone();
    dropped_own
        .host_patterns
        .retain(|pattern| pattern != "mirror.example.net");
    assert_eq!(check_locks(&bound, &dropped_own), Ok(()));
    let mut dropped_file = bound.clone();
    dropped_file
        .host_patterns
        .retain(|pattern| pattern != "announce.tracker.net");
    let error = check_locks(&bound, &dropped_file).unwrap_err().to_string();
    assert!(
        error.starts_with("announce.tracker.net is locked"),
        "{error}"
    );
}

// Every sentence a tracker file is refused with. None shows an announce URL
// or its Debug the TOML that was read.
#[test]
fn each_tracker_file_fault_reads_as_its_cause_says() {
    use TrackerFileFault as Fault;
    let member = || "a/b.pem".to_owned();
    let key = || "recommended.pex".to_owned();
    let rar = || Box::new(ArchiveFault::from(unrar_rs::RarError::InvalidPassword));
    let said = unrar_rs::RarError::InvalidPassword;
    let host = TrackerRule::pattern("*.com").unwrap_err();
    for (fault, words) in [
        (
            Fault::UploadTooLarge,
            "The tracker file is larger than 1024 KiB.",
        ),
        (
            Fault::UnknownForm,
            "The tracker file is neither TOML nor a 7z, ZIP or RAR archive.",
        ),
        (
            Fault::Busy { most: 2 },
            "2 tracker files are being read already; try again in a moment.",
        ),
        (Fault::NeedsPassword, "The archive needs a password."),
        (
            Fault::WrongPassword,
            "The password does not open the archive.",
        ),
        (
            Fault::MultiVolume,
            "The archive is one volume of several; a tracker file is one volume.",
        ),
        (
            Fault::HeadersTooLarge,
            "The archive's headers are too large.",
        ),
        (
            Fault::AsksTooMuch(rar()),
            &format!("The archive asks for more than a tracker file may: {said}."),
        ),
        (
            Fault::Unreadable(rar()),
            &format!("The archive cannot be read: {said}."),
        ),
        (
            Fault::MemberUnreadable {
                member: member(),
                error: std::io::ErrorKind::UnexpectedEof.into(),
            },
            "The archive's a/b.pem cannot be read: unexpected end of file.",
        ),
        (
            Fault::TooManyEntries,
            "The archive holds more than 16 entries.",
        ),
        (
            Fault::DecodesTooLarge,
            "The archive decodes to more than 1024 KiB.",
        ),
        (
            Fault::OutsidePath {
                member: "../x".into(),
            },
            "The archive's ../x is a path outside it.",
        ),
        (
            Fault::NestedArchive { member: member() },
            "The archive's a/b.pem is an archive inside it.",
        ),
        (
            Fault::MemberTwice { member: member() },
            "The archive holds a/b.pem twice.",
        ),
        (
            Fault::NotUtf8 { member: member() },
            "a/b.pem is not UTF-8 text.",
        ),
        (
            Fault::UnnamedMember { member: member() },
            "The archive holds a/b.pem, which the tracker file does not name.",
        ),
        (
            not_allowed("client"),
            "client is not something a tracker file may set.",
        ),
        (Fault::OtherVersion, "The tracker file's version must be 1."),
        (Fault::NoVersion, "The tracker file has no version."),
        (
            Fault::TextMissing(TextField::Name),
            "The tracker file has no name.",
        ),
        (
            Fault::TextEmpty(TextField::Revision),
            "The tracker file's revision is empty.",
        ),
        (
            Fault::TextTooLong(TextField::Name),
            "The tracker file's name is longer than 128 bytes.",
        ),
        (
            Fault::TextTooLong(TextField::Revision),
            "The tracker file's revision is longer than 64 bytes.",
        ),
        (
            Fault::NotText { key: key() },
            "recommended.pex must be text.",
        ),
        (
            Fault::NotSection(Section::ArchivePasswords),
            "archive_passwords must be a [archive_passwords] section.",
        ),
        (
            Fault::TransportsOff,
            "peer_tcp and peer_utp cannot both be false.",
        ),
        (
            Fault::NotSwitch { key: key() },
            "recommended.pex must be true or false.",
        ),
        (
            Fault::NotNamed {
                key: key(),
                choices: Choices::Transport,
            },
            "recommended.pex must be \"tcp\" or \"utp\".",
        ),
        (
            unknown_choice(key(), Choices::Encryption, "none"),
            "recommended.pex must be \"allowed\", \"preferred\", \"require\" or \"disabled\", not \"none\".",
        ),
        (
            unknown_choice(key(), Choices::GoalMode, "none"),
            "recommended.pex must be \"any\" or \"all\", not \"none\".",
        ),
        (
            unknown_choice(key(), Choices::GoalAction, "none"),
            "recommended.pex must be \"stop\", \"remove\", \"remove_with_data\" or \"super_seed\", not \"none\".",
        ),
        (
            unknown_choice(
                key(),
                Choices::SeedTimeCounting,
                "https://t.example/secret/announce",
            ),
            "recommended.pex must be \"cumulative\" or \"consecutive\", not \"https://t.example/…\".",
        ),
        (
            Fault::HostsMissing,
            "The tracker file has no host_patterns.",
        ),
        (
            Fault::HostsNotList,
            "host_patterns must be a list of hosts.",
        ),
        (Fault::TooManyHosts, "host_patterns names 64 hosts at most."),
        (
            Fault::Host(host),
            "host_patterns is refused: *.com covers every site under com; name the tracker's own domain.",
        ),
        (Fault::NoHost, "host_patterns names no host."),
        (
            Fault::SeedingRequired {
                key: "required.seeding".into(),
            },
            "required.seeding is refused: a seeding goal may be recommended, never required.",
        ),
        (
            Fault::NotTable { key: key() },
            "recommended.pex must be a table.",
        ),
        (
            Fault::NotMinutes { key: key() },
            "recommended.pex must be a whole number of minutes.",
        ),
        (
            Fault::NotRatio { key: key() },
            "recommended.pex must be a number, zero or more.",
        ),
        (
            Fault::PasswordsMissing,
            "[archive_passwords] has no values.",
        ),
        (
            Fault::PasswordsNotList,
            "archive_passwords.values must be a list of text.",
        ),
        (
            ArchivePasswords::new((0..11).map(|n| n.to_string()))
                .unwrap_err()
                .into(),
            "archive_passwords.values holds more than 10 passwords.",
        ),
        (Fault::SslEmpty, "[ssl] is empty."),
        (
            Fault::SslHalf,
            "[ssl] needs both the certificate and the private key.",
        ),
        (
            Fault::SslTwice,
            "[ssl] gives the identity inline and as archive files; it may do only one.",
        ),
        (
            Fault::SslNoArchive,
            "[ssl] names archive files, and the tracker file is not in an archive.",
        ),
        (
            Fault::SslOutsidePath(SslMember::Certificate),
            "ssl.certificate_file must name a file in the archive, not a path outside it.",
        ),
        (
            Fault::SslMissing {
                key: SslMember::PrivateKey,
                member: member(),
            },
            "ssl.private_key_file names a/b.pem, which the archive does not hold.",
        ),
        (
            Fault::SslNotPem(SslMember::PrivateKey),
            "ssl.private_key_file names a file that is not PEM text.",
        ),
        (
            weaver_torrent::SslIdentityFault::NoCertificate.into(),
            "The [ssl] certificate is refused: no certificate is given",
        ),
        (
            Fault::TwoRules {
                one: "A".into(),
                other: "B".into(),
            },
            "The tracker file's hosts are covered by two rules, A and B; remove the hosts from one of them first.",
        ),
        (
            Fault::RuleFull,
            "The combined tracker rule exceeds 64 hosts.",
        ),
    ] {
        assert_eq!(fault.to_string(), words);
    }
    let broken = read(b"name = \"https://t.example/secret\"\nversion = ", None).unwrap_err();
    assert!(matches!(broken, Fault::NotToml(_)), "{broken}");
    assert!(!format!("{broken} {broken:?}").contains("secret"));
}

// Every release stores a binding's locked fields by these names, and the
// API gives them.
#[test]
fn a_locked_field_is_stored_by_its_name() {
    let names = [
        "dht",
        "webrtc",
        "pex",
        "lsd",
        "encryption",
        "peer_tcp",
        "peer_utp",
        "prefer_downloading",
        "prefer_seeding",
        "ssl",
    ];
    assert_eq!(RuleField::ALL.map(RuleField::as_str), names);
    let stored = serde_json::to_string(&names).unwrap();
    assert_eq!(serde_json::to_string(&RuleField::ALL).unwrap(), stored);
    assert_eq!(
        serde_json::from_str::<Vec<RuleField>>(&stored).unwrap(),
        RuleField::ALL
    );
}

// A preview names every setting a file gives, each value of its own kind, and
// the released names and texts beside them are as every release gave them.
#[test]
fn a_preview_holds_each_setting_and_value_as_its_type() {
    let file = read(
        with(
            r#"
[required]
dht = false
webrtc = true
pex = false
lsd = false
encryption = "require"
peer_tcp = true
prefer_downloading = "utp"

[recommended]
peer_utp = true
prefer_seeding = "tcp"
seeding = { ratio_goal = 1.5, seed_time_goal_minutes = 4320, inactive_goal_minutes = 60, mode = "all", action = "remove_with_data", seed_time_counting = "consecutive" }
"#,
        )
        .as_bytes(),
        None,
    )
    .unwrap();
    let rule = TrackerRule {
        dht: Some(true),
        seeding: Some(SeedingPolicy {
            ratio_goal: Leaf::Off,
            inactive_goal_minutes: Leaf::Set(30),
            ..SeedingPolicy::default()
        }),
        ..TrackerRule::default()
    };
    let changes = file.preview(Some(&rule), String::new()).changes;
    let typed: Vec<_> = changes
        .iter()
        .map(|change| (change.setting, change.locked, change.old, change.new))
        .collect();
    let set = Leaf::Set;
    // A goal set by hand stays on both sides.
    let (off, thirty) = (Leaf::Off, set(Value::Minutes(30)));
    assert_eq!(
        typed,
        [
            (
                Setting::Dht,
                true,
                set(Value::Flag(true)),
                set(Value::Flag(false))
            ),
            (Setting::Webrtc, true, Leaf::Inherit, set(Value::Flag(true))),
            (Setting::Pex, true, Leaf::Inherit, set(Value::Flag(false))),
            (Setting::Lsd, true, Leaf::Inherit, set(Value::Flag(false))),
            (
                Setting::PeerTcp,
                true,
                Leaf::Inherit,
                set(Value::Flag(true))
            ),
            (
                Setting::PeerUtp,
                false,
                Leaf::Inherit,
                set(Value::Flag(true))
            ),
            (
                Setting::Encryption,
                true,
                Leaf::Inherit,
                set(Value::Encryption(TorrentEncryption::Require)),
            ),
            (
                Setting::PreferDownloading,
                true,
                Leaf::Inherit,
                set(Value::Transport(PeerTransport::Utp)),
            ),
            (
                Setting::PreferSeeding,
                false,
                Leaf::Inherit,
                set(Value::Transport(PeerTransport::Tcp)),
            ),
            (Setting::RatioGoal, false, off, off),
            (
                Setting::SeedTimeGoal,
                false,
                Leaf::Inherit,
                set(Value::Minutes(4320))
            ),
            (Setting::InactiveGoal, false, thirty, thirty),
            (
                Setting::GoalMode,
                false,
                Leaf::Inherit,
                set(Value::GoalMode(SeedingGoalMode::All)),
            ),
            (
                Setting::SeedingAction,
                false,
                Leaf::Inherit,
                set(Value::Action(SeedingAction::RemoveWithData)),
            ),
            (
                Setting::SeedTimeCounting,
                false,
                Leaf::Inherit,
                set(Value::Counting(SeedTimeCounting::Consecutive)),
            ),
        ]
    );
    let said: Vec<_> = changes
        .iter()
        .map(|change| {
            let text = |value| value_text(value).unwrap_or_else(|| "-".to_owned());
            format!(
                "{} {} {}",
                change.setting.as_str(),
                text(change.old),
                text(change.new)
            )
        })
        .collect();
    assert_eq!(
        said,
        [
            "dht true false",
            "webrtc - true",
            "pex - false",
            "lsd - false",
            "peer_tcp - true",
            "peer_utp - true",
            "encryption - require",
            "prefer_downloading - utp",
            "prefer_seeding - tcp",
            "seeding.ratio_goal off off",
            "seeding.seed_time_goal_minutes - 4320",
            "seeding.inactive_goal_minutes 30 30",
            "seeding.mode - all",
            "seeding.action - remove_with_data",
            "seeding.seed_time_counting - consecutive",
        ]
    );
}
