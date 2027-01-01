// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The guard that keeps file operations with their one owner. It reads the
// workspace's own source and counts, per crate, the calls that go to the
// filesystem without asking a `Disk`. The counts are pinned both ways: a new
// direct call fails here, and so does a table left high after one was
// converted, so what was won is never given back unseen.
//
// The scan is of the text, not of types. A `.is_dir()` on what a look
// returned counts as one on a path does, and it is left out only where the
// name is the owner's own (`Stat::is_plain_file`, `Stat::is_folder`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

// The one file that calls the filesystem for everyone.
const OWNER: &str = "server/crates/weaver-server-disk/src/store/local.rs";

// Direct calls in each crate's production source. Lower a count when calls
// are converted; never raise one: ask a `Disk` instead.
const CRATES: &[(&str, usize)] = &[
    ("engines/weaver-dnssec", 0),
    ("engines/weaver-graph", 0),
    ("engines/weaver-i2p-proto", 0),
    ("engines/weaver-i2p-router", 1),
    ("engines/weaver-nntp", 3),
    ("engines/weaver-nzb", 0),
    ("engines/weaver-objects", 3),
    ("engines/weaver-posting", 0),
    ("engines/weaver-rules", 0),
    ("engines/weaver-torrent", 44),
    ("engines/weaver-tunnel", 2),
    ("engines/weaver-utp", 0),
    ("engines/weaver-webrtc", 0),
    ("engines/weaver-yenc", 1),
    ("server/app/weaver", 11),
    ("server/crates/weaver-server-api", 0),
    ("server/crates/weaver-server-api-core", 0),
    ("server/crates/weaver-server-api-network", 0),
    ("server/crates/weaver-server-api-queue", 0),
    ("server/crates/weaver-server-api-settings", 0),
    ("server/crates/weaver-server-api-shared", 0),
    ("server/crates/weaver-server-api-system", 0),
    ("server/crates/weaver-server-api-torrents", 0),
    ("server/crates/weaver-server-api-types", 0),
    ("server/crates/weaver-server-auth", 0),
    ("server/crates/weaver-server-base", 54),
    ("server/crates/weaver-server-composition", 0),
    ("server/crates/weaver-server-core", 2),
    ("server/crates/weaver-server-cross-seed", 0),
    ("server/crates/weaver-server-db", 0),
    ("server/crates/weaver-server-disk", 0),
    ("server/crates/weaver-server-history", 0),
    ("server/crates/weaver-server-i2p-list", 0),
    ("server/crates/weaver-server-import", 0),
    ("server/crates/weaver-server-import-torrents", 0),
    ("server/crates/weaver-server-ingest", 3),
    ("server/crates/weaver-server-jobs", 0),
    ("server/crates/weaver-server-migrations", 8),
    ("server/crates/weaver-server-net", 0),
    ("server/crates/weaver-server-net-runtime", 0),
    ("server/crates/weaver-server-oidc", 0),
    ("server/crates/weaver-server-orchestration", 0),
    ("server/crates/weaver-server-pipeline", 0),
    ("server/crates/weaver-server-posting", 0),
    ("server/crates/weaver-server-posting-store", 0),
    ("server/crates/weaver-server-postproc", 0),
    ("server/crates/weaver-server-rss", 0),
    ("server/crates/weaver-server-rules", 0),
    ("server/crates/weaver-server-rules-jobs", 0),
    ("server/crates/weaver-server-rules-store", 0),
    ("server/crates/weaver-server-script-runtimes", 0),
    ("server/crates/weaver-server-secrets", 0),
    ("server/crates/weaver-server-settings", 2),
    ("server/crates/weaver-server-speedtest", 0),
    ("server/crates/weaver-server-torrent-create", 2),
    ("server/crates/weaver-server-torrent-store", 0),
    ("server/crates/weaver-server-torrents", 0),
    ("server/crates/weaver-server-webhook-message", 0),
    ("server/crates/weaver-server-webhooks", 0),
    ("shared/crates/weaver-json", 0),
    ("shared/crates/weaver-log-throttle", 0),
    ("shared/crates/weaver-model", 0),
];

// Files that ask the machine what it is: its mounts, its memory, its
// devices. They are about the host and not about a file of Weaver's, so they
// stay outside the owner, each with its own count.
const HOST: &[(&str, usize)] = &[
    (
        "server/crates/weaver-server-disk/src/operations/disk/host_share.rs",
        3,
    ),
    (
        "server/crates/weaver-server-disk/src/operations/disk/storage_kind.rs",
        4,
    ),
    (
        "server/crates/weaver-server-disk/src/operations/disk/volume_label.rs",
        4,
    ),
    (
        "server/crates/weaver-server-disk/src/operations/disk/volume_probe.rs",
        11,
    ),
    (
        "server/crates/weaver-server-disk/src/runtime/system_probe.rs",
        14,
    ),
];

// Workspace members that never ship: developer tooling and a test program.
const EXEMPT_CRATES: &[&str] = &["xtask", "engines/weaver-i2p-router/tests/interop"];

// Folders whose source is no part of what ships.
const EXEMPT_FOLDERS: &[&str] = &[
    "benches",
    "decode-bench",
    "encode-bench",
    "examples",
    "node_modules",
    "target",
    "tests",
];

const FILE_CALLS: &[&str] = &["create", "create_new", "open", "options"];

const PATH_CALLS: &[&str] = &[
    "canonicalize",
    "exists",
    "is_dir",
    "is_file",
    "metadata",
    "read_dir",
    "symlink_metadata",
    "try_exists",
];

// What begins an item or a statement, where a comma does not end it.
const ITEMS: &[&str] = &[
    "async",
    "const",
    "enum",
    "extern",
    "fn",
    "impl",
    "let",
    "macro_rules",
    "mod",
    "static",
    "struct",
    "trait",
    "type",
    "union",
    "unsafe",
    "use",
];

#[test]
fn direct_filesystem_calls_only_go_down() {
    let root =
        std::fs::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..")).unwrap();
    let manifest = std::fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let members = members(&manifest);
    for exempt in EXEMPT_CRATES {
        assert!(members.contains(exempt), "{exempt} is no longer a member");
    }

    let mut crates = BTreeMap::new();
    let mut host = BTreeMap::new();
    let mut files = Vec::new();
    for member in members {
        if EXEMPT_CRATES.contains(&member) {
            continue;
        }
        let mut total = 0;
        for (path, count) in production_calls(&root.join(member)) {
            let name = path.strip_prefix(&root).unwrap();
            let name = name.to_string_lossy().replace('\\', "/");
            if name == OWNER {
                continue;
            }
            if HOST.iter().any(|(at, _)| *at == name) {
                host.insert(name, count);
                continue;
            }
            total += count;
            if count > 0 {
                files.push(format!("{count:>4} {name}"));
            }
        }
        crates.insert(member.to_owned(), total);
    }

    assert_eq!(
        host,
        pinned(HOST),
        "a file that inspects the host changed how often it calls the filesystem"
    );
    assert_eq!(
        crates,
        pinned(CRATES),
        "direct filesystem calls changed. More: ask a `Disk` about a `Location` instead. \
         Fewer: lower the table. Where they are now:\n{}",
        files.join("\n")
    );
}

#[test]
fn the_scan_counts_calls_and_nothing_else() {
    let count = |text: &str| scan(text).calls;
    assert_eq!(
        count("std::fs::read(p); tokio::fs::write(p, b); fs::copy(a, b);"),
        3
    );
    assert_eq!(count("std::os::unix::fs::symlink(a, b);"), 1);
    assert_eq!(
        count("File::open(p); std::fs::File::create(p); OpenOptions::new();"),
        3
    );
    assert_eq!(
        count("p.exists() || p\n    .is_dir(); paths.map(Path::is_file)"),
        3
    );
    // Not the filesystem: the owner's own names, types, other modules.
    assert_eq!(
        count("disk.exists(at); look.is_plain_file(); DiskFile::open(at);"),
        0
    );
    assert_eq!(
        count("use std::fs::{File, Metadata}; use std::fs::FileType;"),
        0
    );
    assert_eq!(count("crate::runtime::fs::place(a, b);"), 0);
    assert_eq!(
        count("page.field(name(a)).exists(); page.field(b)\n    .exists();"),
        0
    );
    // Not code.
    assert_eq!(
        count("// std::fs::read(p)\n/* a /* p.exists() */ b.exists() */"),
        0
    );
    assert_eq!(
        count("let s = \"\\\"std::fs::read(p)\"; let r = r#\"p\".exists()\"#;"),
        0
    );
    assert_eq!(
        count("fn f<'a>(q: &'a P, c: char) { c == '\"'; q.exists(); c == '\\'' }"),
        1
    );
}

#[test]
fn the_scan_leaves_out_what_only_tests_build() {
    let count = |text: &str| scan(text).calls;
    assert_eq!(
        count("#[cfg(test)] mod t { fn f() { p.exists(); } } fn g() { p.exists(); }"),
        1
    );
    assert_eq!(
        count("#[cfg(test)]\n#[allow(x)]\nfn f<A, B>() { p.exists(); }"),
        0
    );
    assert_eq!(count("S { #[cfg(test)] a: p.exists(), b: q.exists() }"), 1);
    assert_eq!(count("f(#[cfg(test)] p.exists()); q.exists();"), 1);
    assert_eq!(
        count("#[cfg(any(test, feature = \"test-support\"))] fn f() { p.exists(); }"),
        0
    );
    assert_eq!(count("#[cfg(all(unix, test))] fn f() { p.exists(); }"), 0);
    // These ship.
    assert_eq!(count("#[cfg(not(test))] fn f() { p.exists(); }"), 1);
    assert_eq!(
        count("#[cfg(any(test, windows))] fn f() { p.exists(); }"),
        1
    );
    assert_eq!(
        count("#[cfg(feature = \"tray\")] fn f() { p.exists(); }"),
        1
    );
    // A module only tests build names a file to leave out.
    let found = scan("#[cfg(test)]\npub(crate) mod recording;\nmod local;");
    assert_eq!(found.test_modules, BTreeSet::from(["recording".to_owned()]));
}

fn pinned(table: &[(&str, usize)]) -> BTreeMap<String, usize> {
    table
        .iter()
        .map(|(name, count)| ((*name).to_owned(), *count))
        .collect()
}

fn members(manifest: &str) -> BTreeSet<&str> {
    let (_, list) = manifest.split_once("members = [").unwrap();
    let (list, _) = list.split_once(']').unwrap();
    list.split('"').skip(1).step_by(2).collect()
}

// Every production source file of the crate at `root`, and its count.
fn production_calls(root: &Path) -> Vec<(PathBuf, usize)> {
    let mut found = Vec::new();
    let mut left_out = BTreeSet::new();
    walk(root, &mut found, &mut left_out);
    found.retain(|(path, _)| !path.ancestors().any(|part| left_out.contains(part)));
    found
}

fn walk(dir: &Path, found: &mut Vec<(PathBuf, usize)>, left_out: &mut BTreeSet<PathBuf>) {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if path.is_dir() {
            if !EXEMPT_FOLDERS.contains(&name.as_str()) {
                walk(&path, found, left_out);
            }
        } else if name.ends_with(".rs") && name != "tests.rs" && !name.ends_with("_tests.rs") {
            let scan = scan(&std::fs::read_to_string(&path).unwrap());
            let under = match name.as_str() {
                "lib.rs" | "main.rs" | "mod.rs" => dir.to_owned(),
                _ => path.with_extension(""),
            };
            for module in scan.test_modules {
                left_out.insert(under.join(format!("{module}.rs")));
                left_out.insert(under.join(module));
            }
            found.push((path, scan.calls));
        }
    }
}

struct Scan {
    calls: usize,
    // Modules in files of their own that only a test build has.
    test_modules: BTreeSet<String>,
}

fn scan(text: &str) -> Scan {
    let mut code = blank(text);
    let mut test_modules = BTreeSet::new();
    let mut from = 0;
    while let Some(at) = find(&code, b"#[cfg(", from) {
        let open = at + b"#[cfg".len();
        let close = closing(&code, open);
        from = close;
        if (Cfg { text, at: open + 1 }).ships() {
            continue;
        }
        let (start, end) = item(&code, close + 1);
        let words = text[start..end].trim_end_matches(';').trim();
        if let Some((head, name)) = words.rsplit_once("mod ")
            && !head.contains(['{', ';', '='])
            && name.bytes().all(word)
        {
            test_modules.insert(name.to_owned());
        }
        code[at..end].fill(b' ');
        from = end;
    }
    Scan {
        calls: calls(&code),
        test_modules,
    }
}

// `text` with comments and what is inside quotes turned to spaces, byte for
// byte, so a place in one is the same place in the other.
fn blank(text: &str) -> Vec<u8> {
    let mut code = text.as_bytes().to_vec();
    let mut at = 0;
    while at < code.len() {
        let rest = &text.as_bytes()[at..];
        let (skip, end) = if rest.starts_with(b"//") {
            (
                0,
                rest.iter().position(|b| *b == b'\n').unwrap_or(rest.len()),
            )
        } else if rest.starts_with(b"/*") {
            (0, comment(rest))
        } else if rest[0] == b'"' {
            (1, quoted(rest, b'"') - 1)
        } else if rest[0] == b'r' && (at == 0 || !word(code[at - 1]) || code[at - 1] == b'b') {
            let hashes = rest[1..].iter().take_while(|b| **b == b'#').count();
            if rest.get(1 + hashes) != Some(&b'"') {
                at += 1;
                continue;
            }
            let mark = [&b"\""[..], &b"#".repeat(hashes)].concat();
            let start = 2 + hashes;
            (start, find(rest, &mark, start).unwrap_or(rest.len()))
        } else if rest[0] == b'\'' && character(&text[at + 1..]) {
            (1, quoted(rest, b'\'') - 1)
        } else {
            at += 1;
            continue;
        };
        code[at + skip..at + end].fill(b' ');
        // Past the mark that closed it, too.
        at += end + 1;
    }
    code
}

fn comment(rest: &[u8]) -> usize {
    let mut depth = 0usize;
    let mut at = 0;
    while at < rest.len() {
        if rest[at..].starts_with(b"/*") {
            depth += 1;
            at += 2;
        } else if rest[at..].starts_with(b"*/") {
            depth -= 1;
            at += 2;
            if depth == 0 {
                return at;
            }
        } else {
            at += 1;
        }
    }
    at
}

// Where what opened at 0 ends, one past the mark that closes it.
fn quoted(rest: &[u8], mark: u8) -> usize {
    let mut at = 1;
    while at < rest.len() && rest[at] != mark {
        at += if rest[at] == b'\\' { 2 } else { 1 };
    }
    (at + 1).min(rest.len())
}

// Whether what follows a single quote is a character and not a lifetime.
fn character(rest: &str) -> bool {
    let mut chars = rest.chars();
    match chars.next() {
        Some('\\') => true,
        Some(_) => chars.next() == Some('\''),
        None => false,
    }
}

// Where the bracket opened at `open` closes.
fn closing(code: &[u8], open: usize) -> usize {
    let mut depth = 0usize;
    for (at, byte) in code.iter().enumerate().skip(open) {
        match byte {
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => {
                depth -= 1;
                if depth == 0 {
                    return at;
                }
            }
            _ => {}
        }
    }
    code.len()
}

// What the attribute whose own bracket closes at or after `at` is on: an
// item, a statement, a field, an argument or a match arm.
fn item(code: &[u8], at: usize) -> (usize, usize) {
    let mut at = at + 1;
    loop {
        while code.get(at).is_some_and(u8::is_ascii_whitespace) {
            at += 1;
        }
        if !code[at..].starts_with(b"#[") {
            break;
        }
        at = closing(code, at + 1) + 1;
    }
    let start = at;
    let comma_ends = !ITEMS.contains(&first_word(&code[start..]));
    while at < code.len() {
        match code[at] {
            b';' => return (start, at + 1),
            b',' if comma_ends => return (start, at + 1),
            b')' | b']' | b'}' => return (start, at),
            b'(' | b'[' => at = closing(code, at),
            b'{' => {
                at = closing(code, at);
                let rest = code[(at + 1).min(code.len())..].trim_ascii_start();
                let goes_on = rest.starts_with(b"else")
                    || rest.first().is_some_and(|next| b".;,?)".contains(next));
                if !goes_on {
                    return (start, (at + 1).min(code.len()));
                }
            }
            _ => {}
        }
        at += 1;
    }
    (start, code.len())
}

// The first word of an item, past how far it is seen.
fn first_word(code: &[u8]) -> &str {
    let code = std::str::from_utf8(code).unwrap_or_default();
    let mut rest = code;
    if let Some(after) = code.strip_prefix("pub")
        && !after.bytes().next().is_some_and(word)
    {
        rest = after.trim_start();
        if rest.starts_with('(') {
            rest = rest
                .split_once(')')
                .map_or("", |(_, rest)| rest)
                .trim_start();
        }
    }
    let end = rest.bytes().position(|b| !word(b)).unwrap_or(rest.len());
    &rest[..end]
}

// A build condition, read from its text.
struct Cfg<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> Cfg<'a> {
    // Whether a build that is no test can have it.
    fn ships(mut self) -> bool {
        self.term().0
    }

    // Whether the next term can hold, and whether it can fail to, in a build
    // that is no test.
    fn term(&mut self) -> (bool, bool) {
        let name = self.name();
        match (name, self.peek()) {
            ("not", Some('(')) => {
                let (holds, fails) = self.terms()[0];
                (fails, holds)
            }
            ("any", Some('(')) => {
                let terms = self.terms();
                (terms.iter().any(|t| t.0), terms.iter().all(|t| t.1))
            }
            ("all", Some('(')) => {
                let terms = self.terms();
                (terms.iter().all(|t| t.0), terms.iter().any(|t| t.1))
            }
            (_, Some('=')) => {
                self.at += 1;
                self.peek();
                let value = self.text[self.at + 1..].split('"').next().unwrap();
                self.at += value.len() + 2;
                (
                    name != "feature" || !(value.contains("test") || value.contains("bench")),
                    true,
                )
            }
            _ => (name != "test" && name != "fuzzing", true),
        }
    }

    fn terms(&mut self) -> Vec<(bool, bool)> {
        let mut terms = Vec::new();
        self.at += 1;
        while self.peek() != Some(')') {
            terms.push(self.term());
            if self.peek() == Some(',') {
                self.at += 1;
            }
        }
        self.at += 1;
        terms
    }

    fn name(&mut self) -> &'a str {
        self.peek();
        let start = self.at;
        let rest = &self.text[start..];
        self.at += rest.bytes().position(|b| !word(b)).unwrap_or(rest.len());
        &self.text[start..self.at]
    }

    fn peek(&mut self) -> Option<char> {
        let rest = &self.text[self.at..];
        self.at += rest.len() - rest.trim_start().len();
        self.text[self.at..].chars().next()
    }
}

fn calls(code: &[u8]) -> usize {
    let mut count = 0;
    let mut at = 0;
    while at < code.len() {
        if !word(code[at]) {
            at += 1;
            continue;
        }
        let start = at;
        while at < code.len() && word(code[at]) {
            at += 1;
        }
        let name = std::str::from_utf8(&code[start..at]).unwrap_or_default();
        let next = code[at..].strip_prefix(b"::").map_or("", leading_word);
        let direct = match name {
            "fs" => {
                next.starts_with(|c: char| c.is_ascii_lowercase())
                    && next != "self"
                    && matches!(
                        module(&code[..start]),
                        "" | "std" | "tokio" | "unix" | "windows"
                    )
            }
            "File" => FILE_CALLS.contains(&next),
            "OpenOptions" => next == "new",
            "Path" | "PathBuf" => PATH_CALLS.contains(&next),
            _ => {
                PATH_CALLS.contains(&name)
                    && start > 0
                    && code[start - 1] == b'.'
                    && code[at..].starts_with(b"()")
                    && !(name == "exists" && selected(&code[..start - 1]))
            }
        };
        count += usize::from(direct);
    }
    count
}

// Whether `code` ends in `.field(..)`: what is asked there is whether a
// GraphQL query selects a field, and never a file.
fn selected(code: &[u8]) -> bool {
    let code = code.trim_ascii_end();
    if !code.ends_with(b")") {
        return false;
    }
    let mut depth = 0usize;
    for (at, byte) in code.iter().enumerate().rev() {
        match byte {
            b')' => depth += 1,
            b'(' => {
                depth -= 1;
                if depth == 0 {
                    return code[..at].ends_with(b".field");
                }
            }
            _ => {}
        }
    }
    false
}

fn leading_word(code: &[u8]) -> &str {
    let end = code.iter().position(|b| !word(*b)).unwrap_or(code.len());
    std::str::from_utf8(&code[..end]).unwrap_or_default()
}

// The name a path goes through right before what follows `code`.
fn module(code: &[u8]) -> &str {
    let Some(before) = code.strip_suffix(b"::") else {
        return "";
    };
    let start = before
        .iter()
        .rposition(|b| !word(*b))
        .map_or(0, |at| at + 1);
    std::str::from_utf8(&before[start..]).unwrap_or_default()
}

fn find(code: &[u8], what: &[u8], from: usize) -> Option<usize> {
    code.get(from..)?
        .windows(what.len())
        .position(|window| window == what)
        .map(|at| from + at)
}

fn word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || !byte.is_ascii()
}
