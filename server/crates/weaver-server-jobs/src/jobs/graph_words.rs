// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The words a graph checkpoint's rows hold, each a closed set with its one
// conversion each way. A word this version does not know is kept as it was
// read, for the restore to refuse.

use weaver_graph::Kind;
pub use weaver_graph::{NodeState, Provenance, Why};
use weaver_server_base::jobs::give_up_reason::GiveUpReason;

use super::stored_word::ClosedWord;

// What a node's row is of: the post itself, or an object of a kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeKind {
    Root,
    Object(Kind),
}

const ROOT: &str = "root";

impl ClosedWord for NodeKind {
    fn word(self) -> &'static str {
        match self {
            Self::Root => ROOT,
            Self::Object(kind) => kind.word(),
        }
    }

    fn of_word(word: &str) -> Option<Self> {
        if word == ROOT {
            return Some(Self::Root);
        }
        Kind::of_word(word).map(Self::Object)
    }
}

// A live node is open, a retired one refused.
impl ClosedWord for NodeState {
    fn word(self) -> &'static str {
        match self {
            Self::Live => "open",
            Self::Retired => "refused",
        }
    }

    fn of_word(word: &str) -> Option<Self> {
        match word {
            "open" => Some(Self::Live),
            "refused" => Some(Self::Retired),
            _ => None,
        }
    }
}

impl ClosedWord for Provenance {
    fn word(self) -> &'static str {
        match self {
            Self::Fresh => "fresh",
            Self::Damaged => "damaged",
            Self::Repaired => "repaired",
            Self::Refuted => "refuted",
            Self::Lost => "lost",
        }
    }

    fn of_word(word: &str) -> Option<Self> {
        match word {
            "fresh" => Some(Self::Fresh),
            "damaged" => Some(Self::Damaged),
            "repaired" => Some(Self::Repaired),
            "refuted" => Some(Self::Refuted),
            "lost" => Some(Self::Lost),
            _ => None,
        }
    }
}

// Why a node or a member was given up, as a row holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoredWhy {
    Known(Why),
    Unknown(String),
}

impl StoredWhy {
    pub fn read(text: String) -> Self {
        match why_named(&text) {
            Some(why) => Self::Known(why),
            None => Self::Unknown(text),
        }
    }

    pub fn text(&self) -> String {
        match self {
            Self::Known(why) => why_text(*why),
            Self::Unknown(text) => text.clone(),
        }
    }

    pub const fn known(&self) -> Option<Why> {
        match self {
            Self::Known(why) => Some(*why),
            Self::Unknown(_) => None,
        }
    }
}

impl From<Why> for StoredWhy {
    fn from(why: Why) -> Self {
        Self::Known(why)
    }
}

pub const REASONS: [Why; 19] = [
    Why::Compressed,
    Why::TailUnreachable,
    Why::EncryptedHeader,
    Why::Encrypted,
    Why::UnboundedEntry,
    Why::NotAFile,
    Why::Unrepairable,
    Why::FirstBytesLost,
    Why::HoldsBreached,
    Why::Unsupported,
    Why::Unmapped,
    Why::Unfound { volume: 0 },
    Why::TooDeep,
    Why::InvalidArchive,
    Why::Scattered,
    Why::TooLarge {
        needed: None,
        allowed: None,
    },
    Why::OverMachine {
        needed: 0,
        memory: 0,
    },
    Why::Packed,
    Why::TooMany {
        entries: 0,
        limit: 0,
    },
];

// The graph's reason as rows, events and the log name it.
pub fn give_up_reason(why: Why) -> GiveUpReason {
    match why {
        Why::Compressed => GiveUpReason::Compressed,
        Why::TailUnreachable => GiveUpReason::TailUnreachable,
        Why::EncryptedHeader => GiveUpReason::EncryptedHeader,
        Why::Encrypted => GiveUpReason::Encrypted,
        Why::UnboundedEntry => GiveUpReason::UnboundedEntry,
        Why::NotAFile => GiveUpReason::NotAFile,
        Why::Unrepairable => GiveUpReason::Unrepairable,
        Why::FirstBytesLost => GiveUpReason::FirstBytesLost,
        Why::HoldsBreached => GiveUpReason::HoldsBreached,
        Why::Unsupported => GiveUpReason::Unsupported,
        Why::Unmapped => GiveUpReason::Unmapped,
        Why::Unfound { .. } => GiveUpReason::Unfound,
        Why::TooDeep => GiveUpReason::TooDeep,
        Why::InvalidArchive => GiveUpReason::InvalidArchive,
        Why::Scattered => GiveUpReason::Scattered,
        Why::TooLarge { .. } => GiveUpReason::TooLarge,
        Why::OverMachine { .. } => GiveUpReason::OverMachine,
        Why::Packed => GiveUpReason::Packed,
        Why::TooMany { .. } => GiveUpReason::TooMany,
    }
}

pub fn why_name(why: Why) -> &'static str {
    give_up_reason(why).as_str()
}

// A reason as a checkpoint row keeps it: its name, and for a decode too
// large the sizes it carried, each `-` where it said none, as
// `too_large:2147483648:-`; for a decode the machine cannot hold, what it
// needed and the machine's memory, as `over_machine:68719476736:34359738368`;
// for a set short of a volume, the volume, as `unfound:2`; for an archive of
// too many entries, how many and the limit, as `too_many:1000001:1000000`.
fn why_text(why: Why) -> String {
    let size = |size: Option<u64>| size.map_or_else(|| "-".to_owned(), |size| size.to_string());
    match why {
        Why::Unfound { volume } => format!("{}:{volume}", why_name(why)),
        Why::TooLarge { needed, allowed } => {
            format!("{}:{}:{}", why_name(why), size(needed), size(allowed))
        }
        Why::OverMachine { needed, memory } => {
            format!("{}:{needed}:{memory}", why_name(why))
        }
        Why::TooMany { entries, limit } => format!("{}:{entries}:{limit}", why_name(why)),
        Why::Compressed
        | Why::TailUnreachable
        | Why::EncryptedHeader
        | Why::Encrypted
        | Why::UnboundedEntry
        | Why::NotAFile
        | Why::Unrepairable
        | Why::FirstBytesLost
        | Why::HoldsBreached
        | Why::Unsupported
        | Why::Unmapped
        | Why::TooDeep
        | Why::InvalidArchive
        | Why::Scattered
        | Why::Packed => why_name(why).to_owned(),
    }
}

fn why_named(text: &str) -> Option<Why> {
    let Some((name, sizes)) = text.split_once(':') else {
        return REASONS
            .into_iter()
            .filter(|why| {
                !matches!(
                    why,
                    Why::TooLarge { .. }
                        | Why::OverMachine { .. }
                        | Why::TooMany { .. }
                        | Why::Unfound { .. }
                )
            })
            .find(|why| why_name(*why) == text);
    };
    let name = GiveUpReason::parse(name)?;
    if name == GiveUpReason::Unfound {
        return Some(Why::Unfound {
            volume: sizes.parse().ok()?,
        });
    }
    let size = |size: &str| match size {
        "-" => Some(None),
        size => size.parse().ok().map(Some),
    };
    let (needed, allowed) = sizes.split_once(':')?;
    match name {
        GiveUpReason::TooLarge => Some(Why::TooLarge {
            needed: size(needed)?,
            allowed: size(allowed)?,
        }),
        GiveUpReason::OverMachine => Some(Why::OverMachine {
            needed: needed.parse().ok()?,
            memory: allowed.parse().ok()?,
        }),
        GiveUpReason::TooMany => Some(Why::TooMany {
            entries: needed.parse().ok()?,
            limit: allowed.parse().ok()?,
        }),
        GiveUpReason::Compressed
        | GiveUpReason::TailUnreachable
        | GiveUpReason::EncryptedHeader
        | GiveUpReason::Encrypted
        | GiveUpReason::UnboundedEntry
        | GiveUpReason::NotAFile
        | GiveUpReason::Unrepairable
        | GiveUpReason::FirstBytesLost
        | GiveUpReason::HoldsBreached
        | GiveUpReason::Unsupported
        | GiveUpReason::Unmapped
        | GiveUpReason::Unfound
        | GiveUpReason::TooDeep
        | GiveUpReason::InvalidArchive
        | GiveUpReason::Scattered
        | GiveUpReason::Packed => None,
    }
}
