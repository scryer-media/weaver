// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a tracker file is refused, each cause one sentence for the user. None
// holds a password or an announce URL: text the file set is kept as `Typed`.

use weaver_torrent::SslIdentityFault;

use super::{MAX_DECODED_BYTES, MAX_ENTRIES, MAX_UPLOAD_BYTES, RuleField, TrackerRule};
use crate::settings::faults::{ArchivePasswordsFault, PatternFault, Typed};

#[derive(Debug, thiserror::Error)]
pub enum TrackerFileFault {
    #[error("The tracker file is larger than {} KiB.", MAX_UPLOAD_BYTES / 1024)]
    UploadTooLarge,
    #[error("The tracker file is neither TOML nor a 7z, ZIP or RAR archive.")]
    UnknownForm,
    #[error("{most} tracker files are being read already; try again in a moment.")]
    Busy { most: usize },

    // Its archive.
    #[error("The archive needs a password.")]
    NeedsPassword,
    #[error("The password does not open the archive.")]
    WrongPassword,
    #[error("The archive is one volume of several; a tracker file is one volume.")]
    MultiVolume,
    #[error("The archive's headers are too large.")]
    HeadersTooLarge,
    #[error("The archive asks for more than a tracker file may: {0}.")]
    AsksTooMuch(Box<ArchiveFault>),
    #[error("The archive cannot be read: {0}.")]
    Unreadable(Box<ArchiveFault>),
    #[error("The archive's {member} cannot be read: {error}.")]
    MemberUnreadable {
        member: String,
        error: std::io::Error,
    },
    #[error("The archive holds more than {MAX_ENTRIES} entries.")]
    TooManyEntries,
    #[error("The archive decodes to more than {} KiB.", MAX_DECODED_BYTES / 1024)]
    DecodesTooLarge,
    #[error("The archive's {member} is a path outside it.")]
    OutsidePath { member: String },
    #[error("The archive's {member} is a link.")]
    Link { member: String },
    #[error("The archive's {member} is an archive inside it.")]
    NestedArchive { member: String },
    #[error("The archive holds {member} twice.")]
    MemberTwice { member: String },
    #[error("The archive holds no TOML file.")]
    NoToml,
    #[error("The archive holds more than one TOML file.")]
    ManyTomls,
    #[error("{member} is not UTF-8 text.")]
    NotUtf8 { member: String },
    #[error("The archive holds {member}, which the tracker file does not name.")]
    UnnamedMember { member: String },

    // Its TOML.
    #[error("The tracker file is not TOML: {0}")]
    NotToml(TomlFault),
    #[error("{key} is not something a tracker file may set.")]
    NotAllowed { key: Typed },
    #[error("The tracker file's version must be 1.")]
    OtherVersion,
    #[error("The tracker file has no version.")]
    NoVersion,
    #[error("The tracker file has no {0}.")]
    TextMissing(TextField),
    #[error("The tracker file's {0} is empty.")]
    TextEmpty(TextField),
    #[error("The tracker file's {0} is longer than {max} bytes.", max = .0.max_bytes())]
    TextTooLong(TextField),
    #[error("{key} must be text.")]
    NotText { key: String },
    #[error("{0} must be a [{0}] section.")]
    NotSection(Section),
    #[error("{field} is in both [required] and [recommended].")]
    SetTwice { field: RuleField },
    #[error(
        "{} and {} cannot both be false.",
        RuleField::PeerTcp,
        RuleField::PeerUtp
    )]
    TransportsOff,
    #[error("{key} must be true or false.")]
    NotSwitch { key: String },
    #[error("{key} must be {choices}.")]
    NotNamed { key: String, choices: Choices },
    #[error("{key} must be {choices}, not \"{named}\".")]
    UnknownChoice {
        key: String,
        choices: Choices,
        named: Typed,
    },

    // Its hosts.
    #[error("The tracker file has no host_patterns.")]
    HostsMissing,
    #[error("host_patterns must be a list of hosts.")]
    HostsNotList,
    #[error("host_patterns names {} hosts at most.", TrackerRule::MAX_PATTERNS)]
    TooManyHosts,
    #[error("host_patterns is refused: {0}.")]
    Host(PatternFault),
    #[error("host_patterns names no host.")]
    NoHost,

    // Its seeding goal.
    #[error("{key} is refused: a seeding goal may be recommended, never required.")]
    SeedingRequired { key: String },
    #[error("{key} must be a table.")]
    NotTable { key: String },
    #[error("{key} must be a whole number of minutes.")]
    NotMinutes { key: String },
    #[error("{key} must be a number, zero or more.")]
    NotRatio { key: String },

    // Its archive passwords.
    #[error("[archive_passwords] has no values.")]
    PasswordsMissing,
    #[error("archive_passwords.values must be a list of text.")]
    PasswordsNotList,
    #[error("archive_passwords.values {0}")]
    Passwords(#[from] ArchivePasswordsFault),

    // Its SSL identity.
    #[error("[ssl] is empty.")]
    SslEmpty,
    #[error("[ssl] needs both the certificate and the private key.")]
    SslHalf,
    #[error("[ssl] gives the identity inline and as archive files; it may do only one.")]
    SslTwice,
    #[error("[ssl] names archive files, and the tracker file is not in an archive.")]
    SslNoArchive,
    #[error("ssl.{0} must name a file in the archive, not a path outside it.")]
    SslOutsidePath(SslMember),
    #[error("ssl.{key} names {member}, which the archive does not hold.")]
    SslMissing { key: SslMember, member: String },
    #[error("ssl.{0} names a file that is not PEM text.")]
    SslNotPem(SslMember),
    #[error("The [ssl] certificate is refused: {0}")]
    Certificate(#[from] SslIdentityFault),

    // The rules it would fill.
    #[error(
        "The tracker file's hosts are covered by two rules, {one} and {other}; remove the hosts from one of them first."
    )]
    TwoRules { one: String, other: String },
    #[error(
        "The combined tracker rule exceeds {} hosts.",
        TrackerRule::MAX_PATTERNS
    )]
    RuleFull,
}

// What the reader of an archive's form said of it.
#[derive(Debug, thiserror::Error)]
pub enum ArchiveFault {
    #[error("{0}")]
    SevenZip(#[from] sevenz_turbo::Error),
    #[error("{0}")]
    Zip(#[from] ::zip::result::ZipError),
    #[error("{0}")]
    Rar(#[from] unrar_rs::RarError),
}

// What the TOML parser said, and only that: its error also holds the text it
// parsed, passwords included.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct TomlFault(String);

impl From<toml::de::Error> for TomlFault {
    fn from(error: toml::de::Error) -> Self {
        Self(error.message().to_owned())
    }
}

// A text the file must hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextField {
    Name,
    Revision,
}

impl TextField {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Name => "name",
            Self::Revision => "revision",
        }
    }

    pub const fn max_bytes(self) -> usize {
        match self {
            Self::Name => super::MAX_NAME_BYTES,
            Self::Revision => super::MAX_REVISION_BYTES,
        }
    }
}

// A section the file may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Section {
    Required,
    Recommended,
    ArchivePasswords,
    Ssl,
}

impl Section {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Required => "required",
            Self::Recommended => "recommended",
            Self::ArchivePasswords => "archive_passwords",
            Self::Ssl => "ssl",
        }
    }
}

// A key of [ssl] that names a file of the archive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SslMember {
    Certificate,
    PrivateKey,
}

impl SslMember {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Certificate => "certificate_file",
            Self::PrivateKey => "private_key_file",
        }
    }
}

// The values the API names a setting's choices by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Choices {
    Encryption,
    Transport,
    GoalMode,
    GoalAction,
    SeedTimeCounting,
}

impl Choices {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Encryption => "\"allowed\", \"preferred\", \"require\" or \"disabled\"",
            Self::Transport => "\"tcp\" or \"utp\"",
            Self::GoalMode => "\"any\" or \"all\"",
            Self::GoalAction => "\"stop\", \"remove\", \"remove_with_data\" or \"super_seed\"",
            Self::SeedTimeCounting => "\"cumulative\" or \"consecutive\"",
        }
    }
}

macro_rules! worded {
    ($($word:ty),*) => {$(
        impl std::fmt::Display for $word {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.as_str())
            }
        }
    )*};
}
worded!(TextField, Section, SslMember, Choices);

// A change to what the tracker file bound to a rule locked, with the
// tracker's name.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LockFault {
    #[error("{pattern} is locked by {tracker}'s tracker file; unbind the rule to remove it.")]
    Host { pattern: String, tracker: String },
    #[error("{field} is locked by {tracker}'s tracker file; unbind the rule to change it.")]
    Field { field: RuleField, tracker: String },
}
