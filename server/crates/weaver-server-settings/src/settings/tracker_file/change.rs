// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a preview says of one value a tracker file sets: which setting it is,
// and how the rule holds it before and after. Both are typed; the names and
// texts released beside them are made here and nowhere else.

use std::fmt;

use super::RuleField;
use crate::settings::model::{
    Leaf, PeerTransport, SeedTimeCounting, SeedingAction, SeedingGoalMode, TorrentEncryption,
};

// A setting a tracker file gives a value for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Setting {
    Dht,
    Webrtc,
    Pex,
    Lsd,
    PeerTcp,
    PeerUtp,
    Encryption,
    PreferDownloading,
    PreferSeeding,
    RatioGoal,
    SeedTimeGoal,
    InactiveGoal,
    GoalMode,
    SeedingAction,
    SeedTimeCounting,
}

impl Setting {
    // Its released name: the file's key, a seeding one under its table.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dht => RuleField::Dht.as_str(),
            Self::Webrtc => RuleField::Webrtc.as_str(),
            Self::Pex => RuleField::Pex.as_str(),
            Self::Lsd => RuleField::Lsd.as_str(),
            Self::PeerTcp => RuleField::PeerTcp.as_str(),
            Self::PeerUtp => RuleField::PeerUtp.as_str(),
            Self::Encryption => RuleField::Encryption.as_str(),
            Self::PreferDownloading => RuleField::PreferDownloading.as_str(),
            Self::PreferSeeding => RuleField::PreferSeeding.as_str(),
            Self::RatioGoal => "seeding.ratio_goal",
            Self::SeedTimeGoal => "seeding.seed_time_goal_minutes",
            Self::InactiveGoal => "seeding.inactive_goal_minutes",
            Self::GoalMode => "seeding.mode",
            Self::SeedingAction => "seeding.action",
            Self::SeedTimeCounting => "seeding.seed_time_counting",
        }
    }
}

// A value a setting is set to, as its own kind.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Value {
    Flag(bool),
    Encryption(TorrentEncryption),
    Transport(PeerTransport),
    Ratio(f64),
    Minutes(u32),
    GoalMode(SeedingGoalMode),
    Action(SeedingAction),
    Counting(SeedTimeCounting),
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Flag(on) => write!(f, "{on}"),
            Self::Encryption(encryption) => f.write_str(encryption.as_str()),
            Self::Transport(transport) => f.write_str(transport.as_str()),
            Self::Ratio(ratio) => write!(f, "{ratio}"),
            Self::Minutes(minutes) => write!(f, "{minutes}"),
            Self::GoalMode(mode) => f.write_str(mode.as_str()),
            Self::Action(action) => f.write_str(action.as_str()),
            Self::Counting(counting) => f.write_str(counting.as_str()),
        }
    }
}

// The released text of one side of a change; `None` is not set.
pub fn value_text(value: Leaf<Value>) -> Option<String> {
    match value {
        Leaf::Inherit => None,
        Leaf::Off => Some("off".to_owned()),
        Leaf::Set(value) => Some(value.to_string()),
    }
}

// One value a tracker file sets, as the rule holds it now and as the file
// leaves it; `Inherit` is not set. A recommendation the user changed shows
// the user's value on both sides.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Change {
    pub setting: Setting,
    pub locked: bool,
    pub old: Leaf<Value>,
    pub new: Leaf<Value>,
}

// A rule's own optional value as one side of a change.
pub(super) fn given<T>(value: Option<T>, kind: fn(T) -> Value) -> Leaf<Value> {
    value.map_or(Leaf::Inherit, |value| Leaf::Set(kind(value)))
}

// A seeding leaf as one side of a change.
pub(super) fn leaf<T>(leaf: Leaf<T>, kind: fn(T) -> Value) -> Leaf<Value> {
    match leaf {
        Leaf::Inherit => Leaf::Inherit,
        Leaf::Off => Leaf::Off,
        Leaf::Set(value) => Leaf::Set(kind(value)),
    }
}
