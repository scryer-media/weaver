// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the facade says to a client, each answer in qBittorrent's words with
// its status where the client has one.

use axum::http::StatusCode;
use axum::response::Response;

use super::text;

/// An answer that names nothing of the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Answer {
    Forbidden,
    Internal,
    NotFound,
    NoSuchEndpoint,
    MethodNotAllowed,
    Done,
    Fails,
    NoneAdded,
    Banned,
    ModeInvalid,
    SortInvalid,
    TorrentName,
    FileName,
    FolderName,
    PriorityParams,
    PriorityInvalid,
    FileIdNotANumber,
    FileIdInvalid,
    NoHashUrls,
    NoHashOrigUrlNewUrl,
    NoHashUrl,
    NoPeers,
    TorrentsOff,
    PrioritiesOnMany,
    PrioritiesOnFile,
    PrioritiesUnread,
    NothingToAdd,
    LimitNotANumber,
    JsonNotAnObject,
    DownloadPathEnabled,
    CategoryEmpty,
    CategoryName,
    CategoryTaken,
    NoCategory,
    PeersInvalid,
    DirectoryInvalid,
    NoDirectory,
    DirectoryMode,
    CookiesNotAnArray,
    SavePathEmpty,
    ExportNoMetadata,
    ExportUnread,
    RefreshInterval,
    RssRootDeleted,
    RssRootMoved,
    CreatorFilePath,
    CreationFailed,
    CreationUnfinished,
    CreationUnread,
}

impl Answer {
    const fn status(self) -> StatusCode {
        match self {
            Self::Forbidden | Self::Banned => StatusCode::FORBIDDEN,
            Self::Internal => StatusCode::INTERNAL_SERVER_ERROR,
            Self::NotFound | Self::NoSuchEndpoint | Self::NoCategory | Self::NoDirectory => {
                StatusCode::NOT_FOUND
            }
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::Done | Self::Fails => StatusCode::OK,
            Self::NoneAdded
            | Self::TorrentName
            | Self::FileName
            | Self::FolderName
            | Self::FileIdInvalid
            | Self::TorrentsOff
            | Self::CategoryName
            | Self::CategoryTaken
            | Self::ExportNoMetadata
            | Self::ExportUnread
            | Self::RssRootDeleted
            | Self::RssRootMoved
            | Self::CreationFailed
            | Self::CreationUnfinished
            | Self::CreationUnread => StatusCode::CONFLICT,
            Self::ModeInvalid
            | Self::SortInvalid
            | Self::PriorityParams
            | Self::PriorityInvalid
            | Self::FileIdNotANumber
            | Self::NoHashUrls
            | Self::NoHashOrigUrlNewUrl
            | Self::NoHashUrl
            | Self::NoPeers
            | Self::PrioritiesOnMany
            | Self::PrioritiesOnFile
            | Self::PrioritiesUnread
            | Self::NothingToAdd
            | Self::LimitNotANumber
            | Self::JsonNotAnObject
            | Self::DownloadPathEnabled
            | Self::CategoryEmpty
            | Self::PeersInvalid
            | Self::DirectoryInvalid
            | Self::DirectoryMode
            | Self::CookiesNotAnArray
            | Self::SavePathEmpty
            | Self::RefreshInterval
            | Self::CreatorFilePath => StatusCode::BAD_REQUEST,
        }
    }

    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Forbidden => "Forbidden",
            Self::Internal => "internal error",
            Self::NotFound => "Not Found",
            Self::NoSuchEndpoint => "Endpoint does not exist",
            Self::MethodNotAllowed => "Method Not Allowed",
            Self::Done => "Ok.",
            Self::Fails => "Fails.",
            Self::NoneAdded => "Conflict",
            Self::Banned => {
                "Your IP address has been banned after too many failed authentication attempts."
            }
            Self::ModeInvalid => "'mode': invalid argument",
            Self::SortInvalid => "'sort' parameter is invalid",
            Self::TorrentName => "Incorrect torrent name",
            Self::FileName => "File name has invalid characters",
            Self::FolderName => "Folder name has invalid characters",
            Self::PriorityParams => "Missing required parameters",
            Self::PriorityInvalid => "Priority is not valid",
            Self::FileIdNotANumber => "File IDs must be integers",
            Self::FileIdInvalid => "File ID is not valid",
            Self::NoHashUrls => "Missing parameter: hash, urls",
            Self::NoHashOrigUrlNewUrl => "Missing parameter: hash, origUrl, newUrl",
            Self::NoHashUrl => "Missing required parameters: hash, url",
            Self::NoPeers => "Missing parameter: peers",
            Self::TorrentsOff => "torrents are not enabled",
            Self::PrioritiesOnMany => "Cannot specify filePriorities when adding multiple torrents",
            Self::PrioritiesOnFile => "Cannot specify filePriorities when uploading torrent files",
            Self::PrioritiesUnread => {
                "`filePriorities` may only be specified when metadata has already been fetched"
            }
            Self::NothingToAdd => "no torrents or urls",
            Self::LimitNotANumber => "limit is not a number",
            Self::JsonNotAnObject => "json is not an object",
            Self::DownloadPathEnabled => "'downloadPathEnabled' parameter has invalid value",
            Self::CategoryEmpty => "Category cannot be empty",
            Self::CategoryName => "Incorrect category name",
            Self::CategoryTaken => "Unable to create category",
            Self::NoCategory => "Category does not exist",
            Self::PeersInvalid => "No valid peers were specified",
            Self::DirectoryInvalid => "Invalid directory path",
            Self::NoDirectory => "Directory does not exist",
            Self::DirectoryMode => "Invalid mode, allowed values: all, dirs, files",
            Self::CookiesNotAnArray => "cookies must be array",
            Self::SavePathEmpty => "Save path cannot be empty",
            Self::ExportNoMetadata => {
                "Unable to export torrent file. Error: the torrent has no metadata yet"
            }
            Self::ExportUnread => {
                "Unable to export torrent file. Error: the metainfo could not be read"
            }
            Self::RefreshInterval => "Invalid 'refreshInterval' value",
            Self::RssRootDeleted => "Cannot delete root folder.",
            Self::RssRootMoved => "Cannot move root folder.",
            Self::CreatorFilePath => "torrentFilePath is not supported",
            Self::CreationFailed => "Torrent creation failed.",
            Self::CreationUnfinished => "Torrent creation is still unfinished.",
            Self::CreationUnread => "the .torrent could not be read",
        }
    }

    pub(super) fn response(self) -> Response {
        text(self.status(), self.as_str())
    }
}

/// A feature of the client Weaver does not have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Feature {
    ClientData,
    Search,
    Shutdown,
    Email,
    ApiKey,
    DownloadPath,
    AutoManagement,
    PieceDetail,
    Comment,
    Ssl,
    MetadataFirst,
    OneFile,
    AltLimits,
    CookieJar,
    RssFeeds,
    RssFolders,
    RssRules,
    TorrentCreation,
}

impl Feature {
    const fn as_str(self) -> &'static str {
        match self {
            Self::ClientData => "Client data",
            Self::Search => "Search",
            Self::Shutdown => "Shutting down",
            Self::Email => "Email",
            Self::ApiKey => "The client's API key",
            Self::DownloadPath => "A download path",
            Self::AutoManagement => "Automatic torrent management",
            Self::PieceDetail => "Piece detail",
            Self::Comment => "Editing a comment",
            Self::Ssl => "SSL torrents",
            Self::MetadataFirst => "Reading metadata before adding",
            Self::OneFile => "Downloading one file",
            Self::AltLimits => "Alternative speed limits",
            Self::CookieJar => "A cookie jar",
            Self::RssFeeds => "RSS feeds",
            Self::RssFolders => "RSS folders",
            Self::RssRules => "The client's RSS download rules",
            Self::TorrentCreation => "Torrent creation",
        }
    }
}

/// An answer that names what it refuses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Refused<'a> {
    Unavailable(Feature),
    /// The parameters an action cannot do without.
    MissingParams(Vec<&'a str>),
    IndexOutOfBounds(&'a str),
    NotAnIndex(&'a str),
    NewPath(&'a str),
    NoFile(&'a str),
    NoFolder(&'a str),
    NotATorrentFile(&'a str),
    /// The parameter, by its name.
    NotALimit(&'a str),
    ParamInvalid(&'a str),
    NotANumber(&'a str),
    /// The most that one request may name.
    TooManyPeers(usize),
    RssPath(&'a str),
}

impl std::fmt::Display for Refused<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(feature) => {
                write!(f, "{} is not available in Weaver", feature.as_str())
            }
            Self::MissingParams(names) => {
                write!(f, "Missing required parameters: {}", names.join(", "))
            }
            Self::IndexOutOfBounds(index) => write!(f, "Index {index} is out of bounds."),
            Self::NotAnIndex(index) => write!(f, "\"{index}\" is not a valid file index."),
            Self::NewPath(path) => write!(f, "The new path is invalid: '{path}'."),
            Self::NoFile(path) => write!(f, "No such file: '{path}'."),
            Self::NoFolder(path) => write!(f, "No such folder: '{path}'."),
            Self::NotATorrentFile(name) => {
                write!(f, "Error: '{name}' is not a valid torrent file.")
            }
            Self::NotALimit(name) => write!(f, "{name} is not a limit"),
            Self::ParamInvalid(name) => write!(f, "'{name}' parameter has invalid value"),
            Self::NotANumber(name) => write!(f, "{name} is not a number"),
            Self::TooManyPeers(most) => {
                write!(f, "At most {most} peers may be added at once")
            }
            Self::RssPath(path) => write!(f, "Incorrect RSS Item path: {path}."),
        }
    }
}

impl Refused<'_> {
    const fn status(&self) -> StatusCode {
        match self {
            Self::Unavailable(_)
            | Self::IndexOutOfBounds(_)
            | Self::NotAnIndex(_)
            | Self::NewPath(_)
            | Self::NoFile(_)
            | Self::NoFolder(_)
            | Self::RssPath(_) => StatusCode::CONFLICT,
            Self::MissingParams(_)
            | Self::NotALimit(_)
            | Self::ParamInvalid(_)
            | Self::NotANumber(_)
            | Self::TooManyPeers(_) => StatusCode::BAD_REQUEST,
            Self::NotATorrentFile(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
        }
    }

    pub(super) fn response(&self) -> Response {
        text(self.status(), self.to_string())
    }
}
