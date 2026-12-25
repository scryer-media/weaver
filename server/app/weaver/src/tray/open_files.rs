// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The files and links the desktop opens Weaver with: `.nzb` and `.torrent`
// files, and `magnet:` links.
//
// The system hands the tray a path or a link: macOS through the app delegate,
// Windows through `--open <target>` or a second instance's `WM_COPYDATA`. The
// tray reads a file and hands its name and bytes to the page in its web view,
// or hands a link over as it is. The page stages either in the Add dialog, as
// if it had been dropped or pasted there. Items wait in [`PendingOpens`] until
// the page says it is ready, so one opened before the server is up, or while
// the page shows a sign-in, is handed over later.
//
// A magnet link can carry a private tracker's passkey, so nothing here puts
// one in an error or a message.
#![allow(
    dead_code,
    reason = "each platform wrapper uses a subset of these helpers"
)]

use std::collections::VecDeque;
use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use weaver_server_disk::store::{Disk, DiskError, Location, OpenMode};

/// The largest file the tray reads. The page refuses more than this in one
/// open message, so a larger file could not be handed over anyway.
pub(crate) const MAX_OPEN_FILE_BYTES: u64 = 64 * 1024 * 1024;
/// The longest magnet link the tray hands over: the page's own bound.
pub(crate) const MAX_MAGNET_LENGTH: usize = 16 * 1024;
/// How many items may wait for the page at once.
pub(crate) const MAX_PENDING_ITEMS: usize = 64;
/// How many bytes may wait for the page at once.
pub(crate) const MAX_PENDING_BYTES: usize = 256 * 1024 * 1024;
/// The longest target a second instance may send, in UTF-16 units: the
/// longest path Windows accepts.
pub(crate) const MAX_OPEN_TARGET_UNITS: usize = 32_767;
/// The longest message the page may send the tray.
const MAX_PAGE_MESSAGE_BYTES: usize = 256;

/// The argument that names a file or link to open.
pub(crate) const OPEN_ARGUMENT: &str = "--open";

/// The file extensions Weaver opens, lower case.
const OPEN_EXTENSIONS: [&str; 2] = ["nzb", "torrent"];

/// What the system asked Weaver to open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OpenTarget {
    /// An `.nzb` or `.torrent` file.
    File(PathBuf),
    /// A `magnet:` link.
    Magnet(String),
}

impl OpenTarget {
    /// The target as it may be shown to the user: a file's name, never a
    /// link's text.
    pub(crate) fn label(&self) -> String {
        match self {
            Self::File(path) => path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| path.display().to_string()),
            Self::Magnet(_) => "a magnet link".to_string(),
        }
    }
}

/// An item ready for the page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OpenedItem {
    File { name: String, bytes: Vec<u8> },
    Magnet(String),
}

impl OpenedItem {
    /// The item as it may be shown to the user: a file's name, never a
    /// link's text.
    pub(crate) fn label(&self) -> String {
        match self {
            Self::File { name, .. } => name.clone(),
            Self::Magnet(_) => "a magnet link".to_string(),
        }
    }

    fn size(&self) -> usize {
        match self {
            Self::File { bytes, .. } => bytes.len(),
            Self::Magnet(link) => link.len(),
        }
    }
}

/// Why an item was not handed to the page.
#[derive(Debug)]
pub(crate) enum OpenRefusal {
    NotSupported,
    NotAFile,
    TooLarge,
    QueueFull,
    Read(DiskError),
}

impl fmt::Display for OpenRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotSupported => {
                formatter.write_str("it is not an .nzb or .torrent file or a magnet link")
            }
            Self::NotAFile => formatter.write_str("it is not a regular file"),
            Self::TooLarge => write!(
                formatter,
                "it is larger than {} MB",
                MAX_OPEN_FILE_BYTES / (1024 * 1024)
            ),
            Self::QueueFull => formatter.write_str("too many items are already waiting"),
            Self::Read(error) => write!(formatter, "it could not be read: {error}"),
        }
    }
}

/// The message shown when an item is refused. `label` is
/// [`OpenTarget::label`] or a file name, never a link.
pub(crate) fn refusal_message(label: &str, refusal: &OpenRefusal) -> String {
    format!("Weaver could not open {label}: {refusal}.")
}

/// Whether the path ends in `.nzb` or `.torrent`, in any case.
pub(crate) fn has_open_extension(path: &Path) -> bool {
    path.extension().is_some_and(|extension| {
        OPEN_EXTENSIONS
            .iter()
            .any(|known| extension.eq_ignore_ascii_case(known))
    })
}

/// Whether the text is a magnet link the page accepts: `magnet:?` in any
/// case, within [`MAX_MAGNET_LENGTH`], with no space or control character.
pub(crate) fn is_magnet_link(text: &str) -> bool {
    text.len() <= MAX_MAGNET_LENGTH
        && text
            .get(..8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("magnet:?"))
        && !text
            .chars()
            .any(|character| character.is_whitespace() || character.is_control())
}

/// What an `--open` argument or a second instance's message names: a magnet
/// link, or a path with a known extension. Whether the file exists is checked
/// when it is read.
pub(crate) fn classify_open_target(target: OsString) -> Option<OpenTarget> {
    if let Some(text) = target.to_str()
        && text
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("magnet:"))
    {
        return is_magnet_link(text).then(|| OpenTarget::Magnet(text.to_string()));
    }
    let path = PathBuf::from(target);
    has_open_extension(&path).then_some(OpenTarget::File(path))
}

/// Reads an `.nzb` or `.torrent` file for the page: a regular file, at most
/// [`MAX_OPEN_FILE_BYTES`].
pub(crate) fn read_open_file(path: &Path) -> Result<OpenedItem, OpenRefusal> {
    if !has_open_extension(path) {
        return Err(OpenRefusal::NotSupported);
    }
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .ok_or(OpenRefusal::NotSupported)?;
    // Checked before opening, so a pipe or device is never opened, and again
    // on the open file, so the path cannot be swapped in between.
    let disk = Disk::local();
    let at = Location::local(path);
    let stat = disk.stat_blocking(&at).map_err(OpenRefusal::Read)?;
    if !stat.is_plain_file() {
        return Err(OpenRefusal::NotAFile);
    }
    if stat.len > MAX_OPEN_FILE_BYTES {
        return Err(OpenRefusal::TooLarge);
    }
    let file = disk
        .open_blocking(&at, OpenMode::Read)
        .map_err(OpenRefusal::Read)?;
    let opened = file.stat().map_err(OpenRefusal::Read)?;
    if !opened.is_plain_file() {
        return Err(OpenRefusal::NotAFile);
    }
    let bytes = file
        .read_up_to(MAX_OPEN_FILE_BYTES + 1)
        .map_err(OpenRefusal::Read)?;
    if bytes.len() as u64 > MAX_OPEN_FILE_BYTES {
        return Err(OpenRefusal::TooLarge);
    }
    Ok(OpenedItem::File { name, bytes })
}

/// Turns a target into an item for the page, reading it when it is a file.
pub(crate) fn open_target(target: &OpenTarget) -> Result<OpenedItem, OpenRefusal> {
    match target {
        OpenTarget::File(path) => read_open_file(path),
        OpenTarget::Magnet(link) if is_magnet_link(link) => Ok(OpenedItem::Magnet(link.clone())),
        OpenTarget::Magnet(_) => Err(OpenRefusal::NotSupported),
    }
}

/// Items waiting for the page, bounded in count and bytes.
#[derive(Debug, Default)]
pub(crate) struct PendingOpens {
    items: VecDeque<OpenedItem>,
    bytes: usize,
}

impl PendingOpens {
    pub(crate) fn push(&mut self, item: OpenedItem) -> Result<(), OpenRefusal> {
        if self.items.len() >= MAX_PENDING_ITEMS
            || self.bytes.saturating_add(item.size()) > MAX_PENDING_BYTES
        {
            return Err(OpenRefusal::QueueFull);
        }
        self.bytes += item.size();
        self.items.push_back(item);
        Ok(())
    }

    /// Every waiting item, oldest first, leaving the queue empty.
    pub(crate) fn take_all(&mut self) -> Vec<OpenedItem> {
        self.bytes = 0;
        self.items.drain(..).collect()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.items.len()
    }
}

/// The message that hands one item to the page, in the shape the page's
/// `parseOpenMessage` reads.
pub(crate) fn open_message_json(item: &OpenedItem) -> String {
    let entry = match item {
        OpenedItem::File { name, bytes } => weaver_json::json!({
            "kind": "file",
            "name": name,
            "base64": BASE64_STANDARD.encode(bytes),
        }),
        OpenedItem::Magnet(link) => weaver_json::json!({ "kind": "link", "uri": link }),
    };
    weaver_json::json!({ "type": "open", "items": [entry] }).to_string()
}

/// What the page asks of the tray.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PageMessage {
    /// The signed-in page can take items.
    Ready,
    /// Make Weaver the default app for `.nzb` files only.
    MakeDefaultUsenet,
    /// Make Weaver the default app for `.nzb` and `.torrent` files and
    /// `magnet:` links.
    MakeDefaultAll,
}

/// The page's message, or `None` for anything else.
pub(crate) fn parse_page_message(text: &str) -> Option<PageMessage> {
    if text.len() > MAX_PAGE_MESSAGE_BYTES {
        return None;
    }
    let value: weaver_json::Value = weaver_json::from_str(text).ok()?;
    let object = value.as_object()?;
    match object.get("type")?.as_str()? {
        "ready" => Some(PageMessage::Ready),
        "makeDefault" => match object.get("torrents")? {
            weaver_json::Value::Bool(true) => Some(PageMessage::MakeDefaultAll),
            weaver_json::Value::Bool(false) => Some(PageMessage::MakeDefaultUsenet),
            _ => None,
        },
        _ => None,
    }
}

/// The target after `--open`, from the arguments that follow it. Exactly one
/// `.nzb` or `.torrent` path or `magnet:` link is accepted.
pub(crate) fn parse_open_argument(
    mut rest: impl Iterator<Item = OsString>,
) -> Result<OpenTarget, String> {
    let target = rest
        .next()
        .filter(|target| !target.is_empty())
        .ok_or_else(|| format!("{OPEN_ARGUMENT} needs a file or a magnet link"))?;
    if rest.next().is_some() {
        return Err(format!("{OPEN_ARGUMENT} takes one file or magnet link"));
    }
    classify_open_target(target)
        .ok_or_else(|| format!("{OPEN_ARGUMENT} takes an .nzb or .torrent file or a magnet link"))
}

/// The `WM_COPYDATA` payload that sends a target to the running tray: its
/// UTF-16 units, little-endian, without a terminator. `None` for a target the
/// receiver would refuse by size or content.
pub(crate) fn encode_open_target(units: &[u16]) -> Option<Vec<u8>> {
    if !valid_target_units(units) {
        return None;
    }
    Some(units.iter().flat_map(|unit| unit.to_le_bytes()).collect())
}

/// The target in a `WM_COPYDATA` payload, or `None` when the data id is not
/// `expected_id` or the payload is not one [`encode_open_target`] would send.
pub(crate) fn decode_open_target(
    data_id: usize,
    expected_id: usize,
    payload: &[u8],
) -> Option<Vec<u16>> {
    if data_id != expected_id || !payload.len().is_multiple_of(2) {
        return None;
    }
    if payload.len() / 2 > MAX_OPEN_TARGET_UNITS {
        return None;
    }
    let units: Vec<u16> = payload
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u16::from_le_bytes(*pair))
        .collect();
    valid_target_units(&units).then_some(units)
}

fn valid_target_units(units: &[u16]) -> bool {
    !units.is_empty() && units.len() <= MAX_OPEN_TARGET_UNITS && !units.contains(&0)
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;

    use super::{
        MAX_MAGNET_LENGTH, MAX_OPEN_FILE_BYTES, MAX_OPEN_TARGET_UNITS, MAX_PENDING_BYTES,
        MAX_PENDING_ITEMS, OpenRefusal, OpenTarget, OpenedItem, PageMessage, PendingOpens,
        classify_open_target, decode_open_target, encode_open_target, has_open_extension,
        is_magnet_link, open_message_json, open_target, parse_open_argument, parse_page_message,
        read_open_file, refusal_message,
    };

    const MAGNET: &str = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&tr=https%3A%2F%2Ftracker.invalid%2Fpasskey%2Fannounce";

    fn args(values: &[&str]) -> impl Iterator<Item = OsString> {
        values
            .iter()
            .map(OsString::from)
            .collect::<Vec<_>>()
            .into_iter()
    }

    fn file(name: &str, size: usize) -> OpenedItem {
        OpenedItem::File {
            name: name.to_string(),
            bytes: vec![b'x'; size],
        }
    }

    #[test]
    fn open_takes_exactly_one_file_or_magnet_link() {
        assert_eq!(
            parse_open_argument(args(&["C:\\Downloads\\Show.nzb"])).unwrap(),
            OpenTarget::File(PathBuf::from("C:\\Downloads\\Show.nzb"))
        );
        assert_eq!(
            parse_open_argument(args(&["C:\\Downloads\\Show.torrent"])).unwrap(),
            OpenTarget::File(PathBuf::from("C:\\Downloads\\Show.torrent"))
        );
        assert_eq!(
            parse_open_argument(args(&[MAGNET])).unwrap(),
            OpenTarget::Magnet(MAGNET.to_string())
        );
        assert!(parse_open_argument(args(&[])).is_err());
        assert!(parse_open_argument(args(&[""])).is_err());
        assert!(parse_open_argument(args(&["a.nzb", "b.nzb"])).is_err());
        assert!(parse_open_argument(args(&["C:\\Windows\\notepad.exe"])).is_err());
        assert!(parse_open_argument(args(&["magnet:xt"])).is_err());
    }

    #[test]
    fn an_open_argument_error_never_carries_the_link() {
        let broken = "magnet:?xt=urn:btih:abc&tr=https://tracker.invalid/secret passkey";
        let error = parse_open_argument(args(&[broken])).unwrap_err();
        assert!(!error.contains("secret"), "{error}");
    }

    #[test]
    fn only_nzb_and_torrent_files_are_opened() {
        assert!(has_open_extension(Path::new("Show.nzb")));
        assert!(has_open_extension(Path::new("Show.NZB")));
        assert!(has_open_extension(Path::new("Show.torrent")));
        assert!(has_open_extension(Path::new("Show.Torrent")));
        assert!(!has_open_extension(Path::new("Show.nzb.exe")));
        assert!(!has_open_extension(Path::new("nzb")));
        assert!(!has_open_extension(Path::new("Show.i2p")));
        assert!(!has_open_extension(Path::new("Show.txt")));
    }

    #[test]
    fn a_magnet_link_is_bounded_and_has_no_spaces() {
        assert!(is_magnet_link(MAGNET));
        assert!(is_magnet_link("MAGNET:?xt=urn:btih:abc"));
        assert!(!is_magnet_link("magnet:xt=urn:btih:abc"));
        assert!(!is_magnet_link("magnet:?xt=urn:btih:abc def"));
        assert!(!is_magnet_link("magnet:?xt=urn:btih:abc\u{7}"));
        assert!(!is_magnet_link("https://indexer.invalid/a.torrent"));
        let longest = format!("magnet:?{}", "a".repeat(MAX_MAGNET_LENGTH - 8));
        assert!(is_magnet_link(&longest));
        assert!(!is_magnet_link(&format!("{longest}a")));
    }

    #[test]
    fn a_target_is_a_magnet_link_or_a_known_file() {
        assert_eq!(
            classify_open_target(OsString::from(MAGNET)),
            Some(OpenTarget::Magnet(MAGNET.to_string()))
        );
        assert_eq!(
            classify_open_target(OsString::from("/tmp/a.torrent")),
            Some(OpenTarget::File(PathBuf::from("/tmp/a.torrent")))
        );
        // A path that only looks like a scheme is not a file either.
        assert_eq!(classify_open_target(OsString::from("magnet:bad.nzb")), None);
        assert_eq!(classify_open_target(OsString::from("/tmp/a.exe")), None);
    }

    #[test]
    fn a_magnet_link_is_shown_by_kind_not_by_text() {
        let target = OpenTarget::Magnet(MAGNET.to_string());
        let message = refusal_message(&target.label(), &OpenRefusal::QueueFull);
        assert!(!message.contains("passkey"), "{message}");
        assert!(!message.contains("btih"), "{message}");
        assert_eq!(
            OpenTarget::File(PathBuf::from("/tmp/Show.nzb")).label(),
            "Show.nzb"
        );
        let item = OpenedItem::Magnet(MAGNET.to_string());
        assert_eq!(item.label(), "a magnet link");
    }

    #[test]
    fn nzb_and_torrent_files_are_read_with_their_names() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["Show.S01E01.nzb", "Show.S01E01.torrent"] {
            let path = dir.path().join(name);
            std::fs::write(&path, b"<nzb/>").unwrap();
            assert_eq!(
                read_open_file(&path).unwrap(),
                OpenedItem::File {
                    name: name.to_string(),
                    bytes: b"<nzb/>".to_vec()
                }
            );
        }
        assert_eq!(
            open_target(&OpenTarget::Magnet(MAGNET.to_string())).unwrap(),
            OpenedItem::Magnet(MAGNET.to_string())
        );
    }

    #[test]
    fn a_folder_another_extension_or_a_missing_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("folder.nzb");
        std::fs::create_dir(&folder).unwrap();
        assert!(matches!(
            read_open_file(&folder),
            Err(OpenRefusal::NotAFile)
        ));

        let other = dir.path().join("Show.txt");
        std::fs::write(&other, b"<nzb/>").unwrap();
        assert!(matches!(
            read_open_file(&other),
            Err(OpenRefusal::NotSupported)
        ));

        let missing = dir.path().join("missing.torrent");
        assert!(matches!(
            read_open_file(&missing),
            Err(OpenRefusal::Read(_))
        ));
    }

    #[test]
    fn a_file_over_the_bound_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.nzb");
        let handle = std::fs::File::create(&path).unwrap();
        handle.set_len(MAX_OPEN_FILE_BYTES + 1).unwrap();
        drop(handle);
        assert!(matches!(read_open_file(&path), Err(OpenRefusal::TooLarge)));
    }

    #[cfg(unix)]
    #[test]
    fn a_pipe_is_refused_without_being_opened() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pipe.nzb");
        let status = std::process::Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap();
        assert!(status.success());
        assert!(matches!(read_open_file(&path), Err(OpenRefusal::NotAFile)));
    }

    #[test]
    fn waiting_items_come_out_in_order_and_once() {
        let mut pending = PendingOpens::default();
        pending.push(file("a.nzb", 1)).unwrap();
        pending
            .push(OpenedItem::Magnet(MAGNET.to_string()))
            .unwrap();
        pending.push(file("b.torrent", 2)).unwrap();
        assert_eq!(pending.len(), 3);
        let taken = pending.take_all();
        assert_eq!(
            taken,
            [
                file("a.nzb", 1),
                OpenedItem::Magnet(MAGNET.to_string()),
                file("b.torrent", 2)
            ]
        );
        assert!(pending.is_empty());
        assert!(pending.take_all().is_empty());
    }

    #[test]
    fn the_waiting_queue_is_bounded_by_count_and_bytes() {
        let mut pending = PendingOpens::default();
        for index in 0..MAX_PENDING_ITEMS {
            pending.push(file(&format!("{index}.nzb"), 1)).unwrap();
        }
        assert!(matches!(
            pending.push(file("over.nzb", 1)),
            Err(OpenRefusal::QueueFull)
        ));
        pending.take_all();

        pending
            .push(file("big.nzb", MAX_PENDING_BYTES - 1))
            .unwrap();
        assert!(matches!(
            pending.push(file("two.nzb", 2)),
            Err(OpenRefusal::QueueFull)
        ));
        pending.push(file("one.nzb", 1)).unwrap();
        // Taking them frees the room again.
        pending.take_all();
        pending.push(file("again.nzb", 2)).unwrap();
    }

    #[test]
    fn the_open_message_carries_one_item_as_the_page_reads_it() {
        let message = open_message_json(&OpenedItem::File {
            name: "Show \"1\".nzb".to_string(),
            bytes: b"<nzb/>".to_vec(),
        });
        let value: serde_json::Value = serde_json::from_str(&message).unwrap();
        assert_eq!(message, value.to_string());
        assert_eq!(value["type"], "open");
        let items = value["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["kind"], "file");
        assert_eq!(items[0]["name"], "Show \"1\".nzb");
        let decoded = BASE64_STANDARD
            .decode(items[0]["base64"].as_str().unwrap())
            .unwrap();
        assert_eq!(decoded, b"<nzb/>");

        let message = open_message_json(&OpenedItem::Magnet(MAGNET.to_string()));
        let value: serde_json::Value = serde_json::from_str(&message).unwrap();
        assert_eq!(message, value.to_string());
        assert_eq!(
            value,
            serde_json::json!({
                "type": "open",
                "items": [{ "kind": "link", "uri": MAGNET }],
            })
        );
    }

    #[test]
    fn the_page_asks_for_ready_and_make_default_only() {
        assert_eq!(
            parse_page_message(r#"{"type":"ready"}"#),
            Some(PageMessage::Ready)
        );
        assert_eq!(
            parse_page_message(r#"{"type":"makeDefault","torrents":false}"#),
            Some(PageMessage::MakeDefaultUsenet)
        );
        assert_eq!(
            parse_page_message(r#"{"type":"makeDefault","torrents":true}"#),
            Some(PageMessage::MakeDefaultAll)
        );
        assert_eq!(parse_page_message(r#"{"type":"makeDefault"}"#), None);
        assert_eq!(
            parse_page_message(r#"{"type":"makeDefault","torrents":"yes"}"#),
            None
        );
        assert_eq!(parse_page_message(r#"{"type":"open"}"#), None);
        assert_eq!(parse_page_message(r#""ready""#), None);
        assert_eq!(parse_page_message("not json"), None);
        let padded = format!(r#"{{"type":"ready","pad":"{}"}}"#, "x".repeat(300));
        assert_eq!(parse_page_message(&padded), None);
    }

    #[test]
    fn a_target_survives_the_copydata_round_trip() {
        for target in ["C:\\Téléchargements\\Show.nzb", MAGNET] {
            let units: Vec<u16> = target.encode_utf16().collect();
            let payload = encode_open_target(&units).unwrap();
            assert_eq!(payload.len(), units.len() * 2);
            assert_eq!(decode_open_target(7, 7, &payload), Some(units));
        }
    }

    #[test]
    fn copydata_with_another_id_or_a_bad_payload_is_refused() {
        let units: Vec<u16> = "a.nzb".encode_utf16().collect();
        let payload = encode_open_target(&units).unwrap();
        assert_eq!(decode_open_target(8, 7, &payload), None);
        assert_eq!(
            decode_open_target(7, 7, &payload[..payload.len() - 1]),
            None
        );
        assert_eq!(decode_open_target(7, 7, &[]), None);
        assert_eq!(decode_open_target(7, 7, &[b'a', 0, 0, 0, b'b', 0]), None);

        let longest = vec![u16::from(b'a'); MAX_OPEN_TARGET_UNITS];
        let payload = encode_open_target(&longest).unwrap();
        assert_eq!(decode_open_target(7, 7, &payload), Some(longest));
        let over = vec![u16::from(b'a'); MAX_OPEN_TARGET_UNITS + 1];
        assert_eq!(encode_open_target(&over), None);
        let over_payload: Vec<u8> = over.iter().flat_map(|unit| unit.to_le_bytes()).collect();
        assert_eq!(decode_open_target(7, 7, &over_payload), None);
        assert_eq!(encode_open_target(&[]), None);
        assert_eq!(encode_open_target(&[u16::from(b'a'), 0]), None);
    }
}
