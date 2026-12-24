// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::SkipReason;

/// NZBGet's own options with the values it starts from, which `${...}` may
/// refer to before the file sets them, and why each is left out when no plan
/// field takes it. Options.cpp L274: InitDefaults.
pub(super) const OPTIONS: &[(&str, &str, SkipReason)] = &[
    ("MainDir", "~/downloads", SkipReason::NoPlanField),
    ("WebDir", "", SkipReason::OwnInterface),
    ("ConfigTemplate", "", SkipReason::OwnInterface),
    ("TempDir", "${MainDir}/tmp", SkipReason::NoPlanField),
    ("DestDir", "${MainDir}/dst", SkipReason::NoPlanField),
    ("InterDir", "", SkipReason::NoPlanField),
    ("QueueDir", "${MainDir}/queue", SkipReason::QueueOrHistory),
    ("NzbDir", "${MainDir}/nzb", SkipReason::NoPlanField),
    (
        "LockFile",
        "${MainDir}/nzbget.lock",
        SkipReason::NoPlanField,
    ),
    ("LogFile", "${MainDir}/nzbget.log", SkipReason::NoPlanField),
    ("ScriptDir", "${MainDir}/scripts", SkipReason::NoPlanField),
    ("RequiredDir", "", SkipReason::NoPlanField),
    ("WriteLog", "append", SkipReason::NoPlanField),
    ("RotateLog", "3", SkipReason::NoPlanField),
    ("AppendCategoryDir", "yes", SkipReason::NoPlanField),
    ("OutputMode", "curses", SkipReason::NoPlanField),
    ("DupeCheck", "yes", SkipReason::NoPlanField),
    ("DownloadRate", "0", SkipReason::NoPlanField),
    ("ControlIP", "0.0.0.0", SkipReason::OwnInterface),
    ("ControlUsername", "nzbget", SkipReason::OwnInterface),
    ("ControlPassword", "tegbzn6789", SkipReason::OwnInterface),
    ("RestrictedUsername", "", SkipReason::OwnInterface),
    ("RestrictedPassword", "", SkipReason::OwnInterface),
    ("AddUsername", "", SkipReason::OwnInterface),
    ("AddPassword", "", SkipReason::OwnInterface),
    ("ControlPort", "6789", SkipReason::OwnInterface),
    ("FormAuth", "yes", SkipReason::OwnInterface),
    ("SecureControl", "no", SkipReason::OwnInterface),
    ("SecurePort", "6791", SkipReason::OwnInterface),
    ("SecureCert", "", SkipReason::OwnInterface),
    ("SecureKey", "", SkipReason::OwnInterface),
    ("CertStore", "", SkipReason::NoPlanField),
    ("CertCheck", "no", SkipReason::NoPlanField),
    ("AuthorizedIP", "", SkipReason::OwnInterface),
    ("ArticleTimeout", "60", SkipReason::NoPlanField),
    ("ArticleReadChunkSize", "4", SkipReason::NoPlanField),
    ("UrlTimeout", "60", SkipReason::NoPlanField),
    ("RemoteTimeout", "90", SkipReason::NoPlanField),
    ("FlushQueue", "yes", SkipReason::QueueOrHistory),
    ("SystemHealthCheck", "yes", SkipReason::NoPlanField),
    ("NzbLog", "yes", SkipReason::NoPlanField),
    ("RawArticle", "no", SkipReason::NoPlanField),
    ("SkipWrite", "no", SkipReason::NoPlanField),
    ("ArticleRetries", "3", SkipReason::NoPlanField),
    ("ArticleInterval", "10", SkipReason::NoPlanField),
    ("UrlRetries", "3", SkipReason::NoPlanField),
    ("UrlInterval", "10", SkipReason::NoPlanField),
    ("ContinuePartial", "no", SkipReason::NoPlanField),
    ("UrlConnections", "4", SkipReason::NoPlanField),
    ("LogBuffer", "1000", SkipReason::NoPlanField),
    ("InfoTarget", "both", SkipReason::NoPlanField),
    ("WarningTarget", "both", SkipReason::NoPlanField),
    ("ErrorTarget", "both", SkipReason::NoPlanField),
    ("DebugTarget", "none", SkipReason::NoPlanField),
    ("DetailTarget", "both", SkipReason::NoPlanField),
    ("ParCheck", "auto", SkipReason::NoPlanField),
    ("ParRepair", "yes", SkipReason::NoPlanField),
    ("ParScan", "extended", SkipReason::NoPlanField),
    ("ParQuick", "yes", SkipReason::NoPlanField),
    ("PostStrategy", "sequential", SkipReason::NoPlanField),
    ("FileNaming", "article", SkipReason::NoPlanField),
    ("PostDownloadRename", "yes", SkipReason::NoPlanField),
    ("RenameAfterUnpack", "yes", SkipReason::NoPlanField),
    ("RenameIgnoreExt", "", SkipReason::NoPlanField),
    ("ParRename", "yes", SkipReason::NoPlanField),
    ("ParBuffer", "16", SkipReason::NoPlanField),
    ("ParThreads", "0", SkipReason::NoPlanField),
    ("RarRename", "yes", SkipReason::NoPlanField),
    ("HealthCheck", "none", SkipReason::NoPlanField),
    ("DirectRename", "no", SkipReason::NoPlanField),
    ("HardLinking", "no", SkipReason::NoPlanField),
    (
        "HardLinkingIgnoreExt",
        ".zip, .7z, .rar, *.7z.###, *.r##",
        SkipReason::NoPlanField,
    ),
    ("ScriptOrder", "", SkipReason::NoPlanField),
    ("Extensions", "", SkipReason::NoPlanField),
    ("DaemonUsername", "root", SkipReason::NoPlanField),
    ("UMask", "1000", SkipReason::NoPlanField),
    ("UpdateInterval", "200", SkipReason::NoPlanField),
    ("CursesNzbName", "yes", SkipReason::NoPlanField),
    ("CursesTime", "no", SkipReason::NoPlanField),
    ("CursesGroup", "no", SkipReason::NoPlanField),
    ("CrcCheck", "yes", SkipReason::NoPlanField),
    ("DirectWrite", "yes", SkipReason::NoPlanField),
    ("WriteBuffer", "0", SkipReason::NoPlanField),
    ("NzbDirInterval", "5", SkipReason::NoPlanField),
    ("NzbDirFileAge", "60", SkipReason::NoPlanField),
    ("NzbDirArchiveScan", "yes", SkipReason::NoPlanField),
    ("NzbDirArchiveAction", "delete", SkipReason::NoPlanField),
    ("DiskSpace", "250", SkipReason::NoPlanField),
    ("CrashTrace", "no", SkipReason::NoPlanField),
    ("CrashDump", "no", SkipReason::NoPlanField),
    ("ParPauseQueue", "no", SkipReason::NoPlanField),
    ("ScriptPauseQueue", "no", SkipReason::NoPlanField),
    ("NzbCleanupDisk", "no", SkipReason::NoPlanField),
    ("ParTimeLimit", "0", SkipReason::NoPlanField),
    ("KeepHistory", "7", SkipReason::QueueOrHistory),
    ("Unpack", "no", SkipReason::NoPlanField),
    ("DirectUnpack", "no", SkipReason::NoPlanField),
    ("UseTempUnpackDir", "yes", SkipReason::NoPlanField),
    ("UnpackCleanupDisk", "no", SkipReason::NoPlanField),
    ("UnrarCmd", "unrar", SkipReason::NoPlanField),
    ("SevenZipCmd", "7z", SkipReason::NoPlanField),
    ("UnpackPassFile", "", SkipReason::NoPlanField),
    ("UnpackPauseQueue", "no", SkipReason::NoPlanField),
    ("ExtCleanupDisk", "", SkipReason::NoPlanField),
    ("ParIgnoreExt", "", SkipReason::NoPlanField),
    ("UnpackIgnoreExt", "", SkipReason::NoPlanField),
    ("FeedHistory", "7", SkipReason::Rss),
    ("UrlForce", "yes", SkipReason::NoPlanField),
    ("TimeCorrection", "0", SkipReason::NoPlanField),
    ("PropagationDelay", "0", SkipReason::NoPlanField),
    ("ArticleCache", "0", SkipReason::NoPlanField),
    ("EventInterval", "0", SkipReason::NoPlanField),
    ("ShellOverride", "", SkipReason::NoPlanField),
    ("MonthlyQuota", "0", SkipReason::NoPlanField),
    ("QuotaStartDay", "1", SkipReason::NoPlanField),
    ("DailyQuota", "0", SkipReason::NoPlanField),
    ("ReorderFiles", "no", SkipReason::NoPlanField),
    ("UpdateCheck", "none", SkipReason::NoPlanField),
];

/// NZBGet's own names and passwords. Nothing that refers to one is imported.
pub(super) const CREDENTIALS: &[&str] = &[
    "ControlUsername",
    "ControlPassword",
    "RestrictedUsername",
    "RestrictedPassword",
    "AddUsername",
    "AddPassword",
];

/// Set by the program, refused in the file (Options.cpp L1574), and names it
/// accepts and ignores (Options.cpp L1650-L1701).
pub(super) const IGNORED: &[&str] = &[
    "ConfigFile",
    "AppBin",
    "AppDir",
    "Version",
    "RetryOnCrcError",
    "AllowReProcess",
    "LoadPars",
    "ThreadLimit",
    "PostLogKind",
    "NZBLogKind",
    "ProcessLogKind",
    "AppendNzbDir",
    "RenameBroken",
    "MergeNzb",
    "StrictParName",
    "ReloadUrlQueue",
    "ReloadPostQueue",
    "ParCleanupQueue",
    "DeleteCleanupDisk",
    "HistoryCleanupDisk",
    "SaveQueue",
    "ReloadQueue",
    "TerminateTimeout",
    "AccurateRate",
    "CreateBrokenLog",
    "BrokenLog",
    "PostProcess",
    "NZBProcess",
    "NZBAddedProcess",
    "CreateLog",
    "ResetLog",
];

/// Options.cpp L1594.
pub(super) const SERVER: &[&str] = &[
    "active",
    "name",
    "level",
    "host",
    "port",
    "username",
    "password",
    "joingroup",
    "encryption",
    "connections",
    "cipher",
    "group",
    "retention",
    "quota",
    "optional",
    "notes",
    "ipversion",
    "certverification",
];

/// Options.cpp L1613.
pub(super) const TASK: &[&str] = &[
    "time",
    "weekdays",
    "command",
    "param",
    "downloadrate",
    "process",
];

/// Options.cpp L1625.
pub(super) const CATEGORY: &[&str] = &["name", "destdir", "extensions", "unpack", "aliases"];

/// Options.cpp L1636.
pub(super) const FEED: &[&str] = &[
    "name",
    "url",
    "interval",
    "filter",
    "backlog",
    "pausenzb",
    "category",
    "categorysource",
    "priority",
    "extensions",
    "certverification",
];

/// Options.cpp L1705: ConvertOldOption. Old names whose value is unchanged.
const RENAMED: &[(&str, &str)] = &[
    ("$MAINDIR", "MainDir"),
    ("ServerIP", "ControlIP"),
    ("ServerPort", "ControlPort"),
    ("ServerPassword", "ControlPassword"),
    ("PostPauseQueue", "ScriptPauseQueue"),
    ("DefScript", "Extensions"),
    ("PostScript", "Extensions"),
    ("WriteBufferSize", "WriteBuffer"),
    ("ConnectionTimeout", "ArticleTimeout"),
    ("Retries", "ArticleRetries"),
    ("RetryInterval", "ArticleInterval"),
    ("DumpCore", "CrashDump"),
    ("Decode", "RawArticle"),
    ("LogBufferSize", "LogBuffer"),
];

/// The name the client uses today, in lower case.
pub(super) fn current_name(name: &str) -> String {
    if let Some((_, new)) = RENAMED
        .iter()
        .find(|(old, _)| old.eq_ignore_ascii_case(name))
    {
        return new.to_ascii_lowercase();
    }
    let lower = name.to_ascii_lowercase();
    for (prefix, old) in [
        ("category", "defscript"),
        ("category", "postscript"),
        ("feed", "feedscript"),
    ] {
        if let Some((_, field)) = numbered(&lower, prefix)
            && field == old
        {
            return format!("{}extensions", &lower[..lower.len() - old.len()]);
        }
    }
    lower
}

/// The number and field of `<prefix><number>.<field>`, on a lower-case name.
/// The client looks names up by plain number, so `01` finds nothing.
pub(super) fn numbered<'a>(name: &'a str, prefix: &str) -> Option<(Option<usize>, &'a str)> {
    let rest = name.strip_prefix(prefix)?;
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    let field = rest[digits..].strip_prefix('.')?;
    let digits = &rest[..digits];
    let number = (!digits.starts_with('0'))
        .then(|| digits.parse().ok())
        .flatten();
    Some((number, field))
}
