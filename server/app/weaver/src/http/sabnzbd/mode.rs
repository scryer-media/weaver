// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The calls the facade knows, by their `mode` and `name`.

use super::request::Params;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    Version,
    Auth,
    GetConfig,
    GetCategories,
    GetScripts,
    FullStatus,
    Queue(QueueCall),
    History(HistoryCall),
    AddFile,
    AddUrl,
    Pause,
    Resume,
    Retry,
    ChangeCategory,
    // A call that would change, stop or restart the server itself.
    ServerChange,
    // A call SABnzbd has and Weaver does not.
    Unbuilt,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum QueueCall {
    List,
    Delete,
    Pause,
    Resume,
    Priority,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum HistoryCall {
    List,
    Delete,
}

// What a key must be allowed to do for a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Needs {
    Nothing,
    Read,
    Control,
}

impl Mode {
    // A `name` a mode has no call for is not a call name at all, and the mode
    // answers as it does without one.
    pub(super) fn of(params: &Params) -> Self {
        let name = params.get("name").unwrap_or_default();
        match params.get("mode").unwrap_or_default() {
            "version" => Self::Version,
            "auth" => Self::Auth,
            "get_config" => Self::GetConfig,
            "get_cats" => Self::GetCategories,
            "get_scripts" => Self::GetScripts,
            "fullstatus" => Self::FullStatus,
            "status" => match name {
                "unblock_server" | "delete_orphan" | "delete_all_orphan" | "add_orphan"
                | "add_all_orphan" => Self::Unbuilt,
                _ => Self::FullStatus,
            },
            "queue" => match name {
                "delete" => Self::Queue(QueueCall::Delete),
                "pause" => Self::Queue(QueueCall::Pause),
                "resume" => Self::Queue(QueueCall::Resume),
                "priority" => Self::Queue(QueueCall::Priority),
                "delete_nzf" | "rename" | "change_complete_action" | "purge" | "sort" => {
                    Self::Unbuilt
                }
                _ => Self::Queue(QueueCall::List),
            },
            "history" => match name {
                "delete" => Self::History(HistoryCall::Delete),
                "mark_as_completed" => Self::Unbuilt,
                _ => Self::History(HistoryCall::List),
            },
            "addfile" => Self::AddFile,
            "addurl" => Self::AddUrl,
            "pause" => Self::Pause,
            "resume" => Self::Resume,
            "retry" => Self::Retry,
            "change_cat" => Self::ChangeCategory,
            "set_config" | "set_config_default" | "del_config" | "config" | "shutdown"
            | "restart" | "restart_repair" | "sessions" | "reset_quota" => Self::ServerChange,
            _ => Self::Unknown,
        }
    }

    pub(super) fn needs(self) -> Needs {
        match self {
            Self::Version | Self::Auth => Needs::Nothing,
            Self::GetConfig
            | Self::GetCategories
            | Self::GetScripts
            | Self::FullStatus
            | Self::Queue(QueueCall::List)
            | Self::History(HistoryCall::List)
            | Self::Unbuilt
            | Self::Unknown => Needs::Read,
            Self::Queue(
                QueueCall::Delete | QueueCall::Pause | QueueCall::Resume | QueueCall::Priority,
            )
            | Self::History(HistoryCall::Delete)
            | Self::AddFile
            | Self::AddUrl
            | Self::Pause
            | Self::Resume
            | Self::Retry
            | Self::ChangeCategory
            | Self::ServerChange => Needs::Control,
        }
    }
}

// The formats a reply may be asked for in. Every one but XML is answered as
// JSON, as SABnzbd does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Output {
    Json,
    Xml,
}

impl Output {
    pub(super) fn of(params: &Params) -> Self {
        match params.get("output") {
            Some("xml") => Self::Xml,
            _ => Self::Json,
        }
    }
}
