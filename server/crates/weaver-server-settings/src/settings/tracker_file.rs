// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A tracker file: one small TOML file a tracker hands its users, which fills
// one tracker rule. It comes plain, or as the one TOML inside one
// single-volume 7z, ZIP or RAR archive, which may be encrypted and may also
// carry the PEM files of the tracker's SSL identity.
//
// Reading one is pure: bytes and an optional password in, a `TrackerFile` or
// one plain sentence out. Nothing in a tracker file is ever run or fetched,
// and it can neither name the client a torrent presents nor touch the user's
// network routes, bandwidth or limits: every key outside the few below is
// refused by name.
//
// The archive is opened under bounds of its own, far below the bounds of an
// ordinary extraction: a tracker file is a few kilobytes of configuration.

use std::collections::BTreeMap;
use std::io::{Cursor, Read};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde::{Deserialize, Serialize};

use super::faults::Typed;
use super::model::{
    ArchivePasswords, Leaf, PeerTransport, SeedTimeCounting, SeedingAction, SeedingGoalMode,
    SeedingPolicy, TorrentEncryption, TrackerCertificate, TrackerRule,
};

mod fault;
pub use fault::{
    ArchiveFault, Choices, LockFault, Section, SslMember, TextField, TomlFault, TrackerFileFault,
};

// The largest upload accepted, in bytes.
pub const MAX_UPLOAD_BYTES: usize = 1 << 20;
// The most an archive may decode to, every member together.
pub const MAX_DECODED_BYTES: u64 = 1 << 20;
// The most entries an archive may hold, directories included.
pub const MAX_ENTRIES: usize = 16;
// The most the archive's headers may take once decoded.
pub const MAX_HEADER_BYTES: u64 = 1 << 20;
// The largest dictionary or model a decoder may allocate.
pub const MAX_DICTIONARY_BYTES: u64 = 128 << 20;
// How many archives may be decoding at once, across every import.
pub const MAX_DECODING: usize = 2;
// A 7z archive's key derivation: 7-Zip's own ceiling of 2^24 rounds per
// derivation, and enough rounds in all for the header's derivation and the
// content's at that ceiling.
const MAX_7Z_AES_CYCLES_POWER: u8 = 24;
const MAX_7Z_KDF_ROUNDS: u64 = 1 << 25;
// The tracker's name and revision as it states them.
const MAX_NAME_BYTES: usize = 128;
const MAX_REVISION_BYTES: usize = 64;

// What a tracker file says, checked.
#[derive(Clone, PartialEq)]
pub struct TrackerFile {
    pub name: String,
    pub revision: String,
    // The hosts it covers, each as `TrackerRule::pattern` keeps it, once.
    pub host_patterns: Vec<String>,
    // Values the rule takes and the user may not change while bound.
    pub required: Terms,
    // Values the rule takes until the user changes them.
    pub recommended: Terms,
    // `None` when the file says nothing of them; an empty list clears.
    pub archive_passwords: Option<ArchivePasswords>,
    // Always locked when present.
    pub ssl: Option<TrackerCertificate>,
}

// Neither the passwords nor the identity are ever printed.
impl std::fmt::Debug for TrackerFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrackerFile")
            .field("name", &self.name)
            .field("revision", &self.revision)
            .field("host_patterns", &self.host_patterns)
            .field("required", &self.required)
            .field("recommended", &self.recommended)
            .field(
                "archive_passwords",
                &self.archive_passwords.as_ref().map(ArchivePasswords::len),
            )
            .field("ssl", &self.ssl.is_some())
            .finish()
    }
}

// The rule fields one section of a tracker file sets; `None` is not set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Terms {
    pub dht: Option<bool>,
    pub webrtc: Option<bool>,
    pub pex: Option<bool>,
    pub lsd: Option<bool>,
    pub encryption: Option<TorrentEncryption>,
    // The transports the rule's torrents dial, and the one each tries first
    // while downloading and while seeding.
    pub peer_tcp: Option<bool>,
    pub peer_utp: Option<bool>,
    pub prefer_downloading: Option<PeerTransport>,
    pub prefer_seeding: Option<PeerTransport>,
    // Only ever recommended: a seeding goal is a stop rule, and a tracker
    // that locked one would hold the user to stopping.
    pub seeding: Option<SeedingTerms>,
}

// The seeding leaves a tracker may recommend, as a rule's seeding policy
// holds them: each inherits while the file does not set it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SeedingTerms {
    pub ratio_goal: Leaf<f64>,
    pub seed_time_goal_minutes: Leaf<u32>,
    pub inactive_goal_minutes: Leaf<u32>,
    pub mode: Leaf<SeedingGoalMode>,
    pub action: Leaf<SeedingAction>,
    pub seed_time_counting: Leaf<SeedTimeCounting>,
}

// A field of a rule a tracker file can lock or recommend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuleField {
    Dht,
    Webrtc,
    Pex,
    Lsd,
    Encryption,
    PeerTcp,
    PeerUtp,
    PreferDownloading,
    PreferSeeding,
    Ssl,
}

impl RuleField {
    pub const ALL: [Self; 10] = [
        Self::Dht,
        Self::Webrtc,
        Self::Pex,
        Self::Lsd,
        Self::Encryption,
        Self::PeerTcp,
        Self::PeerUtp,
        Self::PreferDownloading,
        Self::PreferSeeding,
        Self::Ssl,
    ];

    // Its name: the file's key, what a binding is stored with, and what a
    // refusal and the API give.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dht => "dht",
            Self::Webrtc => "webrtc",
            Self::Pex => "pex",
            Self::Lsd => "lsd",
            Self::Encryption => "encryption",
            Self::PeerTcp => "peer_tcp",
            Self::PeerUtp => "peer_utp",
            Self::PreferDownloading => "prefer_downloading",
            Self::PreferSeeding => "prefer_seeding",
            Self::Ssl => "ssl",
        }
    }

    fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|field| field.as_str() == name)
    }

    // Whether `one` and `other` hold it apart.
    fn differs(self, one: &TrackerRule, other: &TrackerRule) -> bool {
        match self {
            Self::Dht => one.dht != other.dht,
            Self::Webrtc => one.webrtc != other.webrtc,
            Self::Pex => one.pex != other.pex,
            Self::Lsd => one.lsd != other.lsd,
            Self::Encryption => one.encryption != other.encryption,
            Self::PeerTcp => one.transports.tcp != other.transports.tcp,
            Self::PeerUtp => one.transports.utp != other.transports.utp,
            Self::PreferDownloading => {
                one.transports.prefer_downloading != other.transports.prefer_downloading
            }
            Self::PreferSeeding => one.transports.prefer_seeding != other.transports.prefer_seeding,
            Self::Ssl => one.ssl != other.ssl,
        }
    }
}

impl std::fmt::Display for RuleField {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Terms {
    // The fields it sets, seeding aside.
    pub fn fields(&self) -> Vec<RuleField> {
        [
            (RuleField::Dht, self.dht.is_some()),
            (RuleField::Webrtc, self.webrtc.is_some()),
            (RuleField::Pex, self.pex.is_some()),
            (RuleField::Lsd, self.lsd.is_some()),
            (RuleField::Encryption, self.encryption.is_some()),
            (RuleField::PeerTcp, self.peer_tcp.is_some()),
            (RuleField::PeerUtp, self.peer_utp.is_some()),
            (
                RuleField::PreferDownloading,
                self.prefer_downloading.is_some(),
            ),
            (RuleField::PreferSeeding, self.prefer_seeding.is_some()),
        ]
        .into_iter()
        .filter_map(|(field, set)| set.then_some(field))
        .collect()
    }
}

// What a rule remembers of the tracker file that filled it: whose and
// which, when, the fields the file locked, and the values it recommended as
// it recommended them, so a later file can tell a recommendation the user
// left from one the user changed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Binding {
    pub name: String,
    pub revision: String,
    pub imported_at_ms: i64,
    pub locked: Vec<RuleField>,
    #[serde(default)]
    pub recommended: Terms,
    // The hosts the file covers: the rule keeps them while bound, and may
    // cover more.
    #[serde(default)]
    pub host_patterns: Vec<String>,
}

impl Binding {
    pub fn locks(&self, field: RuleField) -> bool {
        self.locked.contains(&field)
    }
}

impl TrackerFile {
    // The rule this file makes of `rule`, or of no rule when none holds one
    // of its hosts. A new rule takes the file's name, or its first host when
    // the name is not one a rule may have; a rule that exists keeps its own,
    // and keeps the hosts it covers besides the file's. A required value overwrites and is locked; a
    // recommended one overwrites only a value still as the last file
    // recommended it, so one the user changed stays. An identity in the
    // file replaces the rule's and is locked; a file without one leaves the
    // rule's as it is.
    pub fn apply(&self, rule: Option<&TrackerRule>, now_ms: i64) -> TrackerRule {
        let mut applied = rule.cloned().unwrap_or_else(|| TrackerRule {
            name: TrackerRule::name(&truncated(&self.name, TrackerRule::MAX_NAME))
                .unwrap_or_else(|_| self.host_patterns.first().cloned().unwrap_or_default()),
            ..TrackerRule::default()
        });
        for pattern in &self.host_patterns {
            if !applied.host_patterns.contains(pattern) {
                applied.host_patterns.push(pattern.clone());
            }
        }
        let before = rule
            .and_then(|rule| rule.bound.as_ref())
            .map_or_default(|bound| bound.recommended);
        let (required, recommended) = (&self.required, &self.recommended);
        let take = |value: &mut Option<_>, required: Option<_>, recommended, before| {
            *value = required.or(recommend(*value, recommended, before).or(*value));
        };
        take(&mut applied.dht, required.dht, recommended.dht, before.dht);
        take(
            &mut applied.webrtc,
            required.webrtc,
            recommended.webrtc,
            before.webrtc,
        );
        take(&mut applied.pex, required.pex, recommended.pex, before.pex);
        take(&mut applied.lsd, required.lsd, recommended.lsd, before.lsd);
        let encryption = recommend(
            applied.encryption,
            recommended.encryption,
            before.encryption,
        );
        applied.encryption = required.encryption.or(encryption).or(applied.encryption);
        let transports = &mut applied.transports;
        take(
            &mut transports.tcp,
            required.peer_tcp,
            recommended.peer_tcp,
            before.peer_tcp,
        );
        take(
            &mut transports.utp,
            required.peer_utp,
            recommended.peer_utp,
            before.peer_utp,
        );
        for (value, required, recommended, before) in [
            (
                &mut transports.prefer_downloading,
                required.prefer_downloading,
                recommended.prefer_downloading,
                before.prefer_downloading,
            ),
            (
                &mut transports.prefer_seeding,
                required.prefer_seeding,
                recommended.prefer_seeding,
                before.prefer_seeding,
            ),
        ] {
            *value = required
                .or(recommend(*value, recommended, before))
                .or(*value);
        }
        // Each seeding leaf the file recommends is taken while the rule's
        // leaf is still what the files recommended. A leaf this file leaves
        // carries the last recommendation forward, so a revision that skips
        // a goal does not make the goal look set by hand to the next one.
        let before_seeding = before.seeding.unwrap_or_default();
        let seeding = recommended.seeding.unwrap_or_default();
        let mut policy = applied.seeding.unwrap_or_default();
        let carried = SeedingTerms {
            ratio_goal: recommend_leaf(
                &mut policy.ratio_goal,
                seeding.ratio_goal,
                before_seeding.ratio_goal,
            ),
            seed_time_goal_minutes: recommend_leaf(
                &mut policy.seed_time_goal_minutes,
                seeding.seed_time_goal_minutes,
                before_seeding.seed_time_goal_minutes,
            ),
            inactive_goal_minutes: recommend_leaf(
                &mut policy.inactive_goal_minutes,
                seeding.inactive_goal_minutes,
                before_seeding.inactive_goal_minutes,
            ),
            mode: recommend_leaf(&mut policy.mode, seeding.mode, before_seeding.mode),
            action: recommend_leaf(&mut policy.action, seeding.action, before_seeding.action),
            seed_time_counting: recommend_leaf(
                &mut policy.seed_time_counting,
                seeding.seed_time_counting,
                before_seeding.seed_time_counting,
            ),
        };
        applied.seeding = SeedingPolicy::kept(Some(policy));
        if let Some(ssl) = &self.ssl {
            applied.ssl = Some(ssl.clone());
        }
        // A list replaces the rule's, an empty one clears it, and a file
        // that names none leaves it.
        if let Some(passwords) = &self.archive_passwords {
            applied.archive_passwords = passwords.clone();
        }
        let mut locked = required.fields();
        if self.ssl.is_some() {
            locked.push(RuleField::Ssl);
        }
        applied.bound = Some(Binding {
            name: self.name.clone(),
            revision: self.revision.clone(),
            imported_at_ms: now_ms,
            locked,
            recommended: Terms {
                seeding: (carried != SeedingTerms::default()).then_some(carried),
                ..*recommended
            },
            host_patterns: self.host_patterns.clone(),
        });
        applied
    }

    // The rule among `rules` this file fills: the one that holds one of its
    // hosts, or none for a new rule. A file whose hosts two rules hold is
    // refused, naming them.
    pub fn rule_in<'r>(
        &self,
        rules: &'r [TrackerRule],
    ) -> Result<Option<&'r TrackerRule>, TrackerFileFault> {
        let hosts: std::collections::HashSet<_> = self.host_patterns.iter().collect();
        let mut held = rules.iter().filter(|rule| {
            rule.host_patterns
                .iter()
                .any(|pattern| hosts.contains(pattern))
        });
        let Some(one) = held.next() else {
            return Ok(None);
        };
        match held.next() {
            Some(other) => Err(TrackerFileFault::TwoRules {
                one: one.name.clone(),
                other: other.name.clone(),
            }),
            None => {
                let kept = one
                    .host_patterns
                    .iter()
                    .filter(|p| !hosts.contains(*p))
                    .count();
                if kept + hosts.len() > TrackerRule::MAX_PATTERNS {
                    return Err(TrackerFileFault::RuleFull);
                }
                Ok(Some(one))
            }
        }
    }
}

// The first `max` characters of `text`.
fn truncated(text: &str, max: usize) -> String {
    text.trim().chars().take(max).collect()
}

// The recommendation, when the value is still what the last file recommended
// (nothing, when no file did).
fn recommend<T: PartialEq + Copy>(
    current: Option<T>,
    recommended: Option<T>,
    before: Option<T>,
) -> Option<T> {
    recommended.filter(|_| current == before)
}

// A recommended leaf replaces `leaf` while `leaf` is still what the files
// recommended. Returns what the binding records as recommended for the leaf
// now: this file's recommendation when taken, the last one when the file
// leaves the leaf and the user did not change it, and nothing once the user
// set it by hand.
fn recommend_leaf<T: PartialEq + Copy>(
    leaf: &mut Leaf<T>,
    recommended: Leaf<T>,
    before: Leaf<T>,
) -> Leaf<T> {
    if *leaf != before {
        return Leaf::Inherit;
    }
    if !recommended.is_inherit() {
        *leaf = recommended;
        return recommended;
    }
    before
}

// Refuses a change `changed` makes to a field the tracker file bound to
// `rule` locked, naming the field and the tracker.
pub fn check_locks(rule: &TrackerRule, changed: &TrackerRule) -> Result<(), LockFault> {
    let Some(bound) = &rule.bound else {
        return Ok(());
    };
    // The file's hosts are what it binds to: a rule without them would no
    // longer be found by the file's next import. Hosts the user added are
    // the user's.
    if let Some(pattern) = bound
        .host_patterns
        .iter()
        .find(|pattern| !changed.host_patterns.contains(pattern))
    {
        return Err(LockFault::Host {
            pattern: pattern.clone(),
            tracker: bound.name.clone(),
        });
    }
    match bound
        .locked
        .iter()
        .find(|field| field.differs(rule, changed))
    {
        Some(field) => Err(LockFault::Field {
            field: *field,
            tracker: bound.name.clone(),
        }),
        None => Ok(()),
    }
}

// One value a tracker file sets, as the rule holds it now and as the file
// leaves it; `None` is not set. A recommendation the user changed shows the
// user's value on both sides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    pub field: &'static str,
    pub locked: bool,
    pub old: Option<String>,
    pub new: Option<String>,
}

// What applying a tracker file would do, with nothing secret in it: the
// identity by its subject and expiry, the archive passwords by their count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Preview {
    pub name: String,
    pub revision: String,
    pub host_patterns: Vec<String>,
    // The rule the file fills, by its id and name; `None` makes a new one.
    pub rule_id: Option<u32>,
    pub rule_name: Option<String>,
    pub changes: Vec<Change>,
    pub has_ssl: bool,
    pub ssl: Option<super::model::CertificateSummary>,
    // `None` when the file says nothing of them.
    pub archive_passwords: Option<usize>,
    pub fingerprint: String,
}

impl TrackerFile {
    // What `apply` would make of `rule`, value by value.
    pub fn preview(&self, rule: Option<&TrackerRule>, fingerprint: String) -> Preview {
        let applied = self.apply(rule, 0);
        let old = rule.cloned().unwrap_or_default();
        let (required, recommended) = (&self.required, &self.recommended);
        let mut changes = Vec::new();
        let mut push = |field, locked: bool, set: bool, old: Option<String>, new| {
            if set {
                changes.push(Change {
                    field,
                    locked,
                    old,
                    new,
                });
            }
        };
        let flag = |value: Option<bool>| value.map(|value| value.to_string());
        for (field, required, recommended, old, new) in [
            (
                RuleField::Dht.as_str(),
                required.dht,
                recommended.dht,
                old.dht,
                applied.dht,
            ),
            (
                RuleField::Webrtc.as_str(),
                required.webrtc,
                recommended.webrtc,
                old.webrtc,
                applied.webrtc,
            ),
            (
                RuleField::Pex.as_str(),
                required.pex,
                recommended.pex,
                old.pex,
                applied.pex,
            ),
            (
                RuleField::Lsd.as_str(),
                required.lsd,
                recommended.lsd,
                old.lsd,
                applied.lsd,
            ),
            (
                RuleField::PeerTcp.as_str(),
                required.peer_tcp,
                recommended.peer_tcp,
                old.transports.tcp,
                applied.transports.tcp,
            ),
            (
                RuleField::PeerUtp.as_str(),
                required.peer_utp,
                recommended.peer_utp,
                old.transports.utp,
                applied.transports.utp,
            ),
        ] {
            let set = required.is_some() || recommended.is_some();
            push(field, required.is_some(), set, flag(old), flag(new));
        }
        let encryption = |value: Option<TorrentEncryption>| value.map(|e| e.as_str().to_owned());
        push(
            RuleField::Encryption.as_str(),
            required.encryption.is_some(),
            required.encryption.is_some() || recommended.encryption.is_some(),
            encryption(old.encryption),
            encryption(applied.encryption),
        );
        let transport = |value: Option<PeerTransport>| value.map(|t| t.as_str().to_owned());
        for (field, required, recommended, old, new) in [
            (
                RuleField::PreferDownloading.as_str(),
                required.prefer_downloading,
                recommended.prefer_downloading,
                old.transports.prefer_downloading,
                applied.transports.prefer_downloading,
            ),
            (
                RuleField::PreferSeeding.as_str(),
                required.prefer_seeding,
                recommended.prefer_seeding,
                old.transports.prefer_seeding,
                applied.transports.prefer_seeding,
            ),
        ] {
            push(
                field,
                required.is_some(),
                required.is_some() || recommended.is_some(),
                transport(old),
                transport(new),
            );
        }
        if let Some(seeding) = recommended.seeding {
            // A leaf as a change shows it: absent while it inherits.
            fn text<T>(leaf: Leaf<T>, show: impl Fn(T) -> String) -> Option<String> {
                match leaf {
                    Leaf::Inherit => None,
                    Leaf::Off => Some("off".to_owned()),
                    Leaf::Set(value) => Some(show(value)),
                }
            }
            let (before, after) = (
                old.seeding.unwrap_or_default(),
                applied.seeding.unwrap_or_default(),
            );
            let number = |value: f64| value.to_string();
            let minutes = |value: u32| value.to_string();
            let mode = |mode: SeedingGoalMode| mode.as_str().to_owned();
            let action = |action: SeedingAction| action.as_str().to_owned();
            let counting = |counting: SeedTimeCounting| counting.as_str().to_owned();
            for (field, set, old, new) in [
                (
                    "seeding.ratio_goal",
                    !seeding.ratio_goal.is_inherit(),
                    text(before.ratio_goal, number),
                    text(after.ratio_goal, number),
                ),
                (
                    "seeding.seed_time_goal_minutes",
                    !seeding.seed_time_goal_minutes.is_inherit(),
                    text(before.seed_time_goal_minutes, minutes),
                    text(after.seed_time_goal_minutes, minutes),
                ),
                (
                    "seeding.inactive_goal_minutes",
                    !seeding.inactive_goal_minutes.is_inherit(),
                    text(before.inactive_goal_minutes, minutes),
                    text(after.inactive_goal_minutes, minutes),
                ),
                (
                    "seeding.mode",
                    !seeding.mode.is_inherit(),
                    text(before.mode, mode),
                    text(after.mode, mode),
                ),
                (
                    "seeding.action",
                    !seeding.action.is_inherit(),
                    text(before.action, action),
                    text(after.action, action),
                ),
                (
                    "seeding.seed_time_counting",
                    !seeding.seed_time_counting.is_inherit(),
                    text(before.seed_time_counting, counting),
                    text(after.seed_time_counting, counting),
                ),
            ] {
                push(field, false, set, old, new);
            }
        }
        Preview {
            name: self.name.clone(),
            revision: self.revision.clone(),
            host_patterns: self.host_patterns.clone(),
            rule_id: rule.map(|rule| rule.id),
            rule_name: rule.map(|rule| rule.name.clone()),
            changes,
            has_ssl: self.ssl.is_some(),
            ssl: self.ssl.as_ref().and_then(TrackerCertificate::summary),
            archive_passwords: self.archive_passwords.as_ref().map(ArchivePasswords::len),
            fingerprint,
        }
    }
}

// The fingerprint of a preview: the file's bytes and the rule it fills as
// that rule stood, so an apply after either changed is refused. It is keyed
// with a secret this process draws once, so it says nothing of what the file
// holds; a restart between preview and apply makes the preview stale.
pub fn fingerprint(bytes: &[u8], rule: Option<&TrackerRule>) -> String {
    static KEY: std::sync::OnceLock<[u8; 32]> = std::sync::OnceLock::new();
    let key = KEY.get_or_init(|| {
        let mut key = [0u8; 32];
        getrandom::fill(&mut key).expect("the system's random source");
        key
    });
    let mut hasher = blake3::Hasher::new_keyed(key);
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
    if let Some(rule) = rule {
        // Debug names every value but the identity's key and the archive
        // passwords, which follow whole.
        hasher.update(format!("{rule:?}").as_bytes());
        if let Some(ssl) = &rule.ssl {
            hasher.update(ssl.certificate_pem.as_bytes());
            hasher.update(ssl.private_key_pem.as_bytes());
        }
        for password in rule.archive_passwords.as_slice() {
            hasher.update(&(password.len() as u64).to_le_bytes());
            hasher.update(password.as_bytes());
        }
    }
    hasher.finalize().to_hex().to_string()
}

// Reads `bytes` as a tracker file, opening an archive with `password` when
// it is one. An error is one sentence for the user; it never holds the
// password or a byte of the file beyond the key or member it names.
pub fn read(bytes: &[u8], password: Option<&str>) -> Result<TrackerFile, TrackerFileFault> {
    read_limited(bytes, password, &DECODE_LIMIT)
}

// As `read`, an archive decoding in one of `limit`'s places.
fn read_limited(
    bytes: &[u8],
    password: Option<&str>,
    limit: &DecodeLimit,
) -> Result<TrackerFile, TrackerFileFault> {
    if bytes.len() > MAX_UPLOAD_BYTES {
        return Err(TrackerFileFault::UploadTooLarge);
    }
    let password = password.filter(|password| !password.is_empty());
    let Some(kind) = Kind::of(bytes) else {
        let text = std::str::from_utf8(bytes).map_err(|_| TrackerFileFault::UnknownForm)?;
        return parse(text, &Members::default());
    };
    let _slot = limit
        .take()
        .ok_or(TrackerFileFault::Busy { most: limit.most })?;
    let members = match kind {
        Kind::SevenZip => sevenz(bytes, password)?,
        Kind::Zip => zip(bytes, password)?,
        Kind::Rar => rar(bytes, password)?,
    };
    let mut tomls = members
        .files
        .keys()
        .filter(|name| name.to_ascii_lowercase().ends_with(".toml"));
    let toml = match (tomls.next(), tomls.next()) {
        (Some(toml), None) => toml.clone(),
        (None, _) => return Err(TrackerFileFault::NoToml),
        (Some(_), Some(_)) => return Err(TrackerFileFault::ManyTomls),
    };
    let text =
        std::str::from_utf8(&members.files[&toml]).map_err(|_| TrackerFileFault::NotUtf8 {
            member: toml.clone(),
        })?;
    let file = parse(text, &members)?;
    // Every member is the TOML or a file the TOML names.
    let named = members.named.borrow();
    if let Some(extra) = members
        .files
        .keys()
        .find(|name| **name != toml && !named.contains(name.as_str()))
    {
        return Err(TrackerFileFault::UnnamedMember {
            member: extra.clone(),
        });
    }
    Ok(file)
}

#[derive(Clone, Copy)]
enum Kind {
    SevenZip,
    Zip,
    Rar,
}

impl Kind {
    fn of(bytes: &[u8]) -> Option<Self> {
        if bytes.starts_with(&[0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c]) {
            Some(Self::SevenZip)
        } else if [b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08"]
            .iter()
            .any(|signature| bytes.starts_with(*signature))
        {
            Some(Self::Zip)
        } else if bytes.starts_with(b"Rar!\x1a\x07") {
            Some(Self::Rar)
        } else {
            None
        }
    }
}

// The places archives decode in: at most `most` at once.
struct DecodeLimit {
    most: usize,
    taken: AtomicUsize,
}

// The one limit every import shares.
static DECODE_LIMIT: DecodeLimit = DecodeLimit::new(MAX_DECODING);

impl DecodeLimit {
    const fn new(most: usize) -> Self {
        Self {
            most,
            taken: AtomicUsize::new(0),
        }
    }

    fn take(&self) -> Option<DecodeSlot<'_>> {
        self.taken
            .try_update(Ordering::AcqRel, Ordering::Acquire, |taken| {
                (taken < self.most).then_some(taken + 1)
            })
            .ok()
            .map(|_| DecodeSlot(self))
    }
}

// One place of a `DecodeLimit`, given back when it is dropped.
struct DecodeSlot<'a>(&'a DecodeLimit);

impl Drop for DecodeSlot<'_> {
    fn drop(&mut self) {
        self.0.taken.fetch_sub(1, Ordering::AcqRel);
    }
}

// An archive's files by path, and the paths the TOML names as it is read.
#[derive(Default)]
struct Members {
    files: BTreeMap<String, Vec<u8>>,
    named: std::cell::RefCell<std::collections::BTreeSet<String>>,
}

impl Members {
    // Counts one more entry, then keeps a file's bytes when it is not a
    // directory, refusing what a tracker file never holds.
    fn push(
        &mut self,
        entries: &mut usize,
        raw_name: &str,
        directory: bool,
        link: bool,
        bytes: impl FnOnce(u64) -> Result<Vec<u8>, TrackerFileFault>,
    ) -> Result<(), TrackerFileFault> {
        *entries += 1;
        if *entries > MAX_ENTRIES {
            return Err(TrackerFileFault::TooManyEntries);
        }
        let name = member_path(raw_name)?;
        if link {
            return Err(TrackerFileFault::Link { member: name });
        }
        if directory {
            return Ok(());
        }
        if is_archive_name(&name) {
            return Err(TrackerFileFault::NestedArchive { member: name });
        }
        let used: u64 = self.files.values().map(|bytes| bytes.len() as u64).sum();
        let left = MAX_DECODED_BYTES.saturating_sub(used);
        let bytes = bytes(left)?;
        if bytes.len() as u64 > left {
            return Err(TrackerFileFault::DecodesTooLarge);
        }
        if Kind::of(&bytes).is_some() {
            return Err(TrackerFileFault::NestedArchive { member: name });
        }
        if self.files.insert(name.clone(), bytes).is_some() {
            return Err(TrackerFileFault::MemberTwice { member: name });
        }
        Ok(())
    }

    // The bytes of the member `key` names, recording that the TOML named it.
    fn named(&self, key: SslMember, path: &str) -> Result<&[u8], TrackerFileFault> {
        let name = member_path(path).map_err(|_| TrackerFileFault::SslOutsidePath(key))?;
        let Some(bytes) = self.files.get(&name) else {
            return Err(TrackerFileFault::SslMissing { key, member: name });
        };
        self.named.borrow_mut().insert(name);
        Ok(bytes)
    }
}

// A member's path as `a/b`, refused when it is absolute, climbs out of the
// archive, or names a drive.
fn member_path(raw: &str) -> Result<String, TrackerFileFault> {
    let unsafe_path = || TrackerFileFault::OutsidePath {
        member: raw.to_owned(),
    };
    if raw.contains('\0') {
        return Err(unsafe_path());
    }
    let normalized = raw.replace('\\', "/");
    if normalized.starts_with('/') {
        return Err(unsafe_path());
    }
    let mut parts = Vec::new();
    for part in normalized.split('/') {
        match part {
            "" | "." => {}
            ".." => return Err(unsafe_path()),
            part if part.len() >= 2 && part.as_bytes()[1] == b':' => return Err(unsafe_path()),
            part => parts.push(part),
        }
    }
    if parts.is_empty() {
        return Err(unsafe_path());
    }
    Ok(parts.join("/"))
}

fn is_archive_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    [
        ".7z", ".zip", ".rar", ".001", ".tar", ".gz", ".tgz", ".bz2", ".xz", ".zst",
    ]
    .iter()
    .any(|suffix| lower.ends_with(suffix))
}

// Reads `reader` to its end, refusing more than `limit` bytes.
fn read_at_most(reader: &mut dyn Read, limit: u64) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader
        .take(limit.saturating_add(1))
        .read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn sevenz(bytes: &[u8], password: Option<&str>) -> Result<Members, TrackerFileFault> {
    use sevenz_turbo::{ArchiveLimits, ArchiveReader, BlockErrorKind, Error, Password};

    // A first volume names an end header past its own end.
    let declared_end = bytes
        .get(12..28)
        .map(|header| {
            let offset = u64::from_le_bytes(*header[..8].as_array().unwrap());
            let size = u64::from_le_bytes(*header[8..].as_array().unwrap());
            32u64.saturating_add(offset).saturating_add(size)
        })
        .unwrap_or(0);
    if declared_end > bytes.len() as u64 {
        return Err(TrackerFileFault::MultiVolume);
    }
    let limits = ArchiveLimits {
        memory_limit_bytes: MAX_DICTIONARY_BYTES,
        max_end_header_bytes: MAX_HEADER_BYTES,
        max_header_unpacked_bytes: MAX_HEADER_BYTES,
        max_entries: MAX_ENTRIES as u64,
        max_unpack_bytes: MAX_DECODED_BYTES,
        max_aes_cycles_power: MAX_7Z_AES_CYCLES_POWER,
        max_aes_kdf_rounds: MAX_7Z_KDF_ROUNDS,
        reject_unsafe_paths: true,
        ..ArchiveLimits::default()
    };
    let refusal = |error: Error| -> TrackerFileFault {
        let password_failure = |error: &Error| {
            matches!(
                error,
                Error::PasswordRequired
                    | Error::MaybeBadPassword(_)
                    | Error::ChecksumVerificationFailed
                    | Error::NextHeaderCrcMismatch
                    | Error::Corrupted(_)
                    | Error::BlockDecode {
                        kind: BlockErrorKind::Password
                            | BlockErrorKind::ChecksumMismatch
                            | BlockErrorKind::Corrupted,
                        ..
                    }
            )
        };
        match &error {
            Error::UnsafeEntryName { name, .. } => TrackerFileFault::OutsidePath {
                member: name.to_string(),
            },
            Error::LimitExceeded { .. } | Error::MemoryLimited { .. } => {
                TrackerFileFault::AsksTooMuch(Box::new(error.into()))
            }
            Error::EndHeaderTooLarge { .. } => TrackerFileFault::HeadersTooLarge,
            Error::PasswordRequired if password.is_none() => TrackerFileFault::NeedsPassword,
            error if password.is_some() && password_failure(error) => {
                TrackerFileFault::WrongPassword
            }
            error if password_failure(error) => TrackerFileFault::NeedsPassword,
            _ => TrackerFileFault::Unreadable(Box::new(error.into())),
        }
    };
    let password_given = password.is_some();
    let password = password.map_or_else(Password::empty, Password::from);
    let mut reader =
        ArchiveReader::with_limits(Cursor::new(bytes), password, limits).map_err(refusal)?;
    let mut members = Members::default();
    let mut entries = 0;
    let mut refused = None;
    let walked = reader.for_each_entries(|entry, reader| {
        if entry.is_anti_item() {
            return Ok(true);
        }
        let pushed = members.push(
            &mut entries,
            entry.name(),
            entry.is_directory(),
            entry.is_symlink(),
            |left| {
                read_at_most(reader, left).map_err(|error| {
                    // Enciphered content that does not decode under the
                    // password given is the password's fault.
                    let locked = error
                        .get_ref()
                        .and_then(|inner| inner.downcast_ref::<Error>())
                        .is_some_and(|inner| matches!(inner, Error::PasswordRequired));
                    match password_given {
                        true => TrackerFileFault::WrongPassword,
                        false if locked => TrackerFileFault::NeedsPassword,
                        false => TrackerFileFault::MemberUnreadable {
                            member: entry.name().to_owned(),
                            error,
                        },
                    }
                })
            },
        );
        match pushed {
            Ok(()) => Ok(true),
            Err(refusal) => {
                refused = Some(refusal);
                Ok(false)
            }
        }
    });
    if let Some(refusal) = refused {
        return Err(refusal);
    }
    walked.map_err(refusal)?;
    Ok(members)
}

fn zip(bytes: &[u8], password: Option<&str>) -> Result<Members, TrackerFileFault> {
    use ::zip::result::ZipError;

    // A split archive's first part opens with the spanning marker.
    if bytes.starts_with(b"PK\x07\x08") {
        return Err(TrackerFileFault::MultiVolume);
    }
    let mut archive = ::zip::ZipArchive::new(Cursor::new(bytes)).map_err(|error| match error {
        ZipError::UnsupportedArchive(why) if why.contains("multi-disk") => {
            TrackerFileFault::MultiVolume
        }
        error => TrackerFileFault::Unreadable(Box::new(error.into())),
    })?;
    if archive.len() > MAX_ENTRIES {
        return Err(TrackerFileFault::TooManyEntries);
    }
    let mut members = Members::default();
    let mut entries = 0;
    for index in 0..archive.len() {
        let entry = match password {
            Some(password) => archive.by_index_decrypt(index, password.as_bytes()),
            None => archive.by_index(index),
        };
        let mut entry = entry.map_err(|error| match error {
            ZipError::InvalidPassword => TrackerFileFault::WrongPassword,
            ZipError::UnsupportedArchive(why) if why == ZipError::PASSWORD_REQUIRED => {
                TrackerFileFault::NeedsPassword
            }
            error => TrackerFileFault::Unreadable(Box::new(error.into())),
        })?;
        let name = entry
            .name()
            .map_err(|error| TrackerFileFault::Unreadable(Box::new(error.into())))?
            .into_owned();
        let (directory, link, encrypted) = (entry.is_dir(), entry.is_symlink(), entry.encrypted());
        members.push(&mut entries, &name, directory, link, |left| {
            read_at_most(&mut entry, left).map_err(|error| {
                if encrypted && error.kind() == std::io::ErrorKind::InvalidData {
                    TrackerFileFault::WrongPassword
                } else {
                    TrackerFileFault::MemberUnreadable {
                        member: name.clone(),
                        error,
                    }
                }
            })
        })?;
    }
    Ok(members)
}

fn rar(bytes: &[u8], password: Option<&str>) -> Result<Members, TrackerFileFault> {
    use unrar_rs::RarError;

    let password_failure = |error: &RarError| {
        matches!(
            error,
            RarError::EncryptedArchive
                | RarError::EncryptedMember { .. }
                | RarError::InvalidPassword
                | RarError::WrongPassword { .. }
        )
    };
    let refusal = |error: RarError, encrypted: bool| -> TrackerFileFault {
        match &error {
            RarError::ResourceLimit { .. } => TrackerFileFault::AsksTooMuch(Box::new(error.into())),
            RarError::MissingVolume { .. } => TrackerFileFault::MultiVolume,
            error if password_failure(error) && password.is_none() => {
                TrackerFileFault::NeedsPassword
            }
            error if password_failure(error) => TrackerFileFault::WrongPassword,
            // RAR4 checks no password: a wrong one shows as content that
            // does not match its checksum.
            RarError::DataCrcMismatch { .. } if encrypted && password.is_some() => {
                TrackerFileFault::WrongPassword
            }
            RarError::DataCrcMismatch { .. } if encrypted => TrackerFileFault::NeedsPassword,
            _ => TrackerFileFault::Unreadable(Box::new(error.into())),
        }
    };
    let source = Cursor::new(bytes.to_vec());
    let mut archive = match password {
        Some(password) => unrar_rs::RarArchive::open_with_password(source, password),
        None => unrar_rs::RarArchive::open(source),
    }
    .map_err(|error| refusal(error, true))?;
    let mut limits = unrar_rs::Limits::default();
    limits.max_header_size = MAX_HEADER_BYTES;
    limits.max_data_segment = MAX_DECODED_BYTES;
    limits.max_unpacked_size = MAX_DECODED_BYTES;
    limits.max_dict_size = MAX_DICTIONARY_BYTES;
    limits.max_ppmd_arena_size = MAX_DICTIONARY_BYTES;
    archive.set_limits(limits);
    if archive.more_volumes() {
        return Err(TrackerFileFault::MultiVolume);
    }
    let metadata = archive.metadata();
    if metadata.members.len() > MAX_ENTRIES {
        return Err(TrackerFileFault::TooManyEntries);
    }
    let mut members = Members::default();
    let mut entries = 0;
    for (index, member) in metadata.members.iter().enumerate() {
        // The archive knows its members by the names their headers hold.
        if !archive.missing_volumes(&member.raw_name).is_empty() {
            return Err(TrackerFileFault::MultiVolume);
        }
        let link = member.is_symlink || member.is_hardlink || member.is_file_copy;
        let encrypted = member.is_encrypted;
        members.push(
            &mut entries,
            &member.raw_name,
            member.is_directory,
            link,
            |left| {
                if member.unpacked_size.is_some_and(|size| size > left) {
                    return Err(TrackerFileFault::DecodesTooLarge);
                }
                let mut entry = archive
                    .by_index(index)
                    .map_err(|error| refusal(error, encrypted))?;
                read_at_most(&mut entry, left)
                    .map_err(|error| refusal(RarError::from(error), encrypted))
            },
        )?;
    }
    Ok(members)
}

// The sections and keys a tracker file may hold.
const TOP_KEYS: [&str; 8] = [
    "version",
    "name",
    "revision",
    "host_patterns",
    "required",
    "recommended",
    "archive_passwords",
    "ssl",
];
const SEEDING_KEYS: [&str; 6] = [
    "ratio_goal",
    "seed_time_goal_minutes",
    "inactive_goal_minutes",
    "mode",
    "action",
    "seed_time_counting",
];

fn parse(text: &str, members: &Members) -> Result<TrackerFile, TrackerFileFault> {
    let table: toml::Table = text
        .parse()
        .map_err(|error: toml::de::Error| TrackerFileFault::NotToml(error.into()))?;
    if let Some(key) = table.keys().find(|key| !TOP_KEYS.contains(&key.as_str())) {
        return Err(not_allowed(key));
    }
    match table.get("version") {
        Some(toml::Value::Integer(1)) => {}
        Some(_) => return Err(TrackerFileFault::OtherVersion),
        None => return Err(TrackerFileFault::NoVersion),
    }
    let name = text_field(&table, TextField::Name)?;
    let revision = text_field(&table, TextField::Revision)?;
    let host_patterns = host_patterns(&table)?;
    let required = terms(&table, Section::Required)?;
    let recommended = terms(&table, Section::Recommended)?;
    if let Some(field) = required
        .fields()
        .into_iter()
        .find(|field| recommended.fields().contains(field))
    {
        return Err(TrackerFileFault::SetTwice { field });
    }
    if required.peer_tcp.or(recommended.peer_tcp) == Some(false)
        && required.peer_utp.or(recommended.peer_utp) == Some(false)
    {
        return Err(TrackerFileFault::TransportsOff);
    }
    Ok(TrackerFile {
        name,
        revision,
        host_patterns,
        required,
        recommended,
        archive_passwords: archive_passwords(&table)?,
        ssl: ssl(&table, members)?,
    })
}

// The file's `host_patterns`: a list of hosts and `*.` domains, each kept as
// a rule keeps it and once, between one and a rule's most.
fn host_patterns(table: &toml::Table) -> Result<Vec<String>, TrackerFileFault> {
    let listed = match table.get("host_patterns") {
        Some(toml::Value::Array(listed)) => listed,
        Some(_) => return Err(TrackerFileFault::HostsNotList),
        None => return Err(TrackerFileFault::HostsMissing),
    };
    if listed.len() > TrackerRule::MAX_PATTERNS {
        return Err(TrackerFileFault::TooManyHosts);
    }
    let mut patterns: Vec<String> = Vec::with_capacity(listed.len());
    for value in listed {
        let toml::Value::String(pattern) = value else {
            return Err(TrackerFileFault::HostsNotList);
        };
        let pattern = TrackerRule::pattern(pattern).map_err(TrackerFileFault::Host)?;
        if !patterns.contains(&pattern) {
            patterns.push(pattern);
        }
    }
    if patterns.is_empty() {
        return Err(TrackerFileFault::NoHost);
    }
    Ok(patterns)
}

fn not_allowed(key: &str) -> TrackerFileFault {
    TrackerFileFault::NotAllowed {
        key: Typed::of(key),
    }
}

fn section(
    table: &toml::Table,
    section: Section,
) -> Result<Option<&toml::Table>, TrackerFileFault> {
    match table.get(section.as_str()) {
        None => Ok(None),
        Some(toml::Value::Table(section)) => Ok(Some(section)),
        Some(_) => Err(TrackerFileFault::NotSection(section)),
    }
}

fn text_field(table: &toml::Table, field: TextField) -> Result<String, TrackerFileFault> {
    match table.get(field.as_str()) {
        Some(toml::Value::String(value)) => {
            let value = value.trim();
            if value.is_empty() {
                Err(TrackerFileFault::TextEmpty(field))
            } else if value.len() > field.max_bytes() {
                Err(TrackerFileFault::TextTooLong(field))
            } else {
                Ok(value.to_owned())
            }
        }
        Some(_) => Err(TrackerFileFault::NotText {
            key: field.as_str().to_owned(),
        }),
        None => Err(TrackerFileFault::TextMissing(field)),
    }
}

fn terms(table: &toml::Table, of: Section) -> Result<Terms, TrackerFileFault> {
    let mut terms = Terms::default();
    let Some(section) = section(table, of)? else {
        return Ok(terms);
    };
    let required = of == Section::Required;
    for (key, value) in section {
        let path = format!("{of}.{key}");
        let switch = || match value {
            toml::Value::Boolean(on) => Ok(Some(*on)),
            _ => Err(TrackerFileFault::NotSwitch { key: path.clone() }),
        };
        if key == "seeding" {
            if required {
                return Err(TrackerFileFault::SeedingRequired { key: path });
            }
            terms.seeding = Some(seeding(value, &path)?);
            continue;
        }
        let Some(field) = RuleField::parse(key) else {
            return Err(not_allowed(&path));
        };
        match field {
            RuleField::Dht => terms.dht = switch()?,
            RuleField::Webrtc => terms.webrtc = switch()?,
            RuleField::Pex => terms.pex = switch()?,
            RuleField::Lsd => terms.lsd = switch()?,
            RuleField::Encryption => {
                terms.encryption = Some(named(
                    value,
                    &path,
                    TorrentEncryption::parse_input,
                    Choices::Encryption,
                )?);
            }
            RuleField::PeerTcp => terms.peer_tcp = switch()?,
            RuleField::PeerUtp => terms.peer_utp = switch()?,
            RuleField::PreferDownloading => {
                terms.prefer_downloading = Some(named(
                    value,
                    &path,
                    PeerTransport::parse,
                    Choices::Transport,
                )?);
            }
            RuleField::PreferSeeding => {
                terms.prefer_seeding = Some(named(
                    value,
                    &path,
                    PeerTransport::parse,
                    Choices::Transport,
                )?);
            }
            // A section of its own names the identity.
            RuleField::Ssl => return Err(not_allowed(&path)),
        }
    }
    Ok(terms)
}

// A value named by text, or a refusal naming the field and what it may be.
fn named<T>(
    value: &toml::Value,
    path: &str,
    parse: impl Fn(&str) -> Option<T>,
    choices: Choices,
) -> Result<T, TrackerFileFault> {
    match value {
        toml::Value::String(name) => {
            parse(name).ok_or_else(|| unknown_choice(path.to_owned(), choices, name))
        }
        _ => Err(TrackerFileFault::NotNamed {
            key: path.to_owned(),
            choices,
        }),
    }
}

fn unknown_choice(key: String, choices: Choices, named: &str) -> TrackerFileFault {
    TrackerFileFault::UnknownChoice {
        key,
        choices,
        named: Typed::of(named),
    }
}

fn seeding(value: &toml::Value, path: &str) -> Result<SeedingTerms, TrackerFileFault> {
    let toml::Value::Table(table) = value else {
        return Err(TrackerFileFault::NotTable {
            key: path.to_owned(),
        });
    };
    if let Some(key) = table
        .keys()
        .find(|key| !SEEDING_KEYS.contains(&key.as_str()))
    {
        return Err(not_allowed(&format!("{path}.{key}")));
    }
    let key_of = |key: &str| format!("{path}.{key}");
    let minutes = |key: &str| -> Result<Option<u32>, TrackerFileFault> {
        let refused = || TrackerFileFault::NotMinutes { key: key_of(key) };
        match table.get(key) {
            None => Ok(None),
            Some(toml::Value::Integer(minutes)) => {
                u32::try_from(*minutes).map(Some).map_err(|_| refused())
            }
            Some(_) => Err(refused()),
        }
    };
    let ratio_goal = match table.get("ratio_goal") {
        None => None,
        Some(value) => {
            let ratio = match value {
                toml::Value::Float(ratio) => *ratio,
                toml::Value::Integer(ratio) => *ratio as f64,
                _ => f64::NAN,
            };
            if !ratio.is_finite() || ratio < 0.0 {
                return Err(TrackerFileFault::NotRatio {
                    key: key_of("ratio_goal"),
                });
            }
            Some(ratio)
        }
    };
    let word = |key: &str| -> Result<Option<&str>, TrackerFileFault> {
        match table.get(key) {
            None => Ok(None),
            Some(toml::Value::String(word)) => Ok(Some(word)),
            Some(_) => Err(TrackerFileFault::NotText { key: key_of(key) }),
        }
    };
    let mode = word("mode")?
        .map(|mode| {
            SeedingGoalMode::parse(mode)
                .ok_or_else(|| unknown_choice(key_of("mode"), Choices::GoalMode, mode))
        })
        .transpose()?;
    let action = word("action")?
        .map(|action| {
            SeedingAction::parse(action)
                .ok_or_else(|| unknown_choice(key_of("action"), Choices::GoalAction, action))
        })
        .transpose()?;
    let counting = word("seed_time_counting")?
        .map(|counting| {
            SeedTimeCounting::parse(counting).ok_or_else(|| {
                unknown_choice(
                    key_of("seed_time_counting"),
                    Choices::SeedTimeCounting,
                    counting,
                )
            })
        })
        .transpose()?;
    Ok(SeedingTerms {
        ratio_goal: Leaf::of(ratio_goal),
        seed_time_goal_minutes: Leaf::of(minutes("seed_time_goal_minutes")?),
        inactive_goal_minutes: Leaf::of(minutes("inactive_goal_minutes")?),
        mode: Leaf::of(mode),
        action: Leaf::of(action),
        seed_time_counting: Leaf::of(counting),
    })
}

// The archive passwords in the order given, blanks and repeats dropped, each
// kept exactly as written.
fn archive_passwords(table: &toml::Table) -> Result<Option<ArchivePasswords>, TrackerFileFault> {
    let Some(section) = section(table, Section::ArchivePasswords)? else {
        return Ok(None);
    };
    if let Some(key) = section.keys().find(|key| *key != "values") {
        return Err(not_allowed(&format!("archive_passwords.{key}")));
    }
    let Some(values) = section.get("values") else {
        return Err(TrackerFileFault::PasswordsMissing);
    };
    let toml::Value::Array(values) = values else {
        return Err(TrackerFileFault::PasswordsNotList);
    };
    let passwords = values
        .iter()
        .map(|value| match value {
            toml::Value::String(password) => Ok(password.clone()),
            _ => Err(TrackerFileFault::PasswordsNotList),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(ArchivePasswords::new(passwords)?))
}

// The identity the tracker issued, inline or as two members of the archive,
// checked as the rule editor checks one.
fn ssl(
    table: &toml::Table,
    members: &Members,
) -> Result<Option<TrackerCertificate>, TrackerFileFault> {
    const KEYS: [&str; 4] = [
        "certificate_pem",
        "private_key_pem",
        "certificate_file",
        "private_key_file",
    ];
    let Some(section) = section(table, Section::Ssl)? else {
        return Ok(None);
    };
    if let Some(key) = section.keys().find(|key| !KEYS.contains(&key.as_str())) {
        return Err(not_allowed(&format!("ssl.{key}")));
    }
    let text = |key: &str| -> Result<Option<&str>, TrackerFileFault> {
        match section.get(key) {
            None => Ok(None),
            Some(toml::Value::String(value)) => Ok(Some(value)),
            Some(_) => Err(TrackerFileFault::NotText {
                key: format!("ssl.{key}"),
            }),
        }
    };
    let inline = (text("certificate_pem")?, text("private_key_pem")?);
    let files = (
        text(SslMember::Certificate.as_str())?,
        text(SslMember::PrivateKey.as_str())?,
    );
    let certificate = match (inline, files) {
        ((Some(certificate), Some(key)), (None, None)) => TrackerCertificate {
            certificate_pem: certificate.to_owned(),
            private_key_pem: key.to_owned(),
        },
        ((None, None), (Some(certificate), Some(key))) => {
            if members.files.is_empty() {
                return Err(TrackerFileFault::SslNoArchive);
            }
            let pem = |key: SslMember, path: &str| -> Result<String, TrackerFileFault> {
                String::from_utf8(members.named(key, path)?.to_vec())
                    .map_err(|_| TrackerFileFault::SslNotPem(key))
            };
            TrackerCertificate {
                certificate_pem: pem(SslMember::Certificate, certificate)?,
                private_key_pem: pem(SslMember::PrivateKey, key)?,
            }
        }
        ((None, None), (None, None)) => return Err(TrackerFileFault::SslEmpty),
        ((Some(_) | None, Some(_) | None), (None, None)) | ((None, None), _) => {
            return Err(TrackerFileFault::SslHalf);
        }
        _ => {
            return Err(TrackerFileFault::SslTwice);
        }
    };
    certificate.identity()?;
    Ok(Some(certificate))
}

#[cfg(test)]
mod tests;
