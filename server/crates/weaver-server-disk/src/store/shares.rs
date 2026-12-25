// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Shares on the network: which one, where on it, and who hands out its
// connection. Nothing here dials, resolves a name or signs in.

use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::io;
use std::net::Ipv6Addr;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use smb_share::ShareName;
pub use smb_share::{NamePolicy, NameRefused, Share, ShareError, SharePath};

use super::error::Cause;

// One share of one server, as it was named: two spellings of a host are two
// keys. It holds no user name and no password.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ShareKey {
    host: Arc<str>,
    port: Option<u16>,
    share: Arc<str>,
}

impl ShareKey {
    // No port is the protocol's own.
    pub fn new(host: &str, port: Option<u16>, share: &str) -> Result<Self, LocationRefused> {
        if host.is_empty() {
            return Err(LocationRefused::HostMissing);
        }
        if !is_host(host) {
            return Err(LocationRefused::HostInvalid);
        }
        if port == Some(0) {
            return Err(LocationRefused::PortInvalid);
        }
        if share.is_empty() {
            return Err(LocationRefused::ShareMissing);
        }
        let share =
            ShareName::new(share, NamePolicy::Refuse).map_err(LocationRefused::ShareInvalid)?;
        Ok(Self {
            host: host.into(),
            port,
            share: share.as_str().into(),
        })
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn port(&self) -> Option<u16> {
        self.port
    }

    pub fn share(&self) -> &str {
        &self.share
    }

    // What `Display` writes.
    fn bytes(&self) -> impl Iterator<Item = u8> {
        let (open, close) = match self.host.contains(':') {
            true => ("[", "]"),
            false => ("", ""),
        };
        let port = self.port.into_iter().flat_map(|port| {
            let digits = [10_000, 1_000, 100, 10, 1]
                .into_iter()
                .skip_while(move |unit| port < *unit)
                .map(move |unit| b"0123456789"[usize::from(port / unit % 10)]);
            std::iter::once(b':').chain(digits)
        });
        let host = [open, &*self.host, close].into_iter().flat_map(str::bytes);
        host.chain(port)
            .chain(std::iter::once(b'/'))
            .chain(self.share.bytes())
    }

    // `<host>[:port]/<share>`, an IPv6 address in brackets.
    fn parse(host: &str, share: &str) -> Result<Self, LocationRefused> {
        let (host, port) = match host.strip_prefix('[') {
            Some(rest) => {
                let (host, port) = rest.split_once(']').ok_or(LocationRefused::HostInvalid)?;
                if host.parse::<Ipv6Addr>().is_err() {
                    return Err(LocationRefused::HostInvalid);
                }
                match (port.is_empty(), port.strip_prefix(':')) {
                    (true, _) => (host, None),
                    (false, Some(port)) => (host, Some(port)),
                    (false, None) => return Err(LocationRefused::HostInvalid),
                }
            }
            None => match host.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (host, None),
            },
        };
        let port = match port {
            Some(port) if port.bytes().all(|digit| digit.is_ascii_digit()) => {
                Some(port.parse().map_err(|_| LocationRefused::PortInvalid)?)
            }
            Some(_) => return Err(LocationRefused::PortInvalid),
            None => None,
        };
        Self::new(host, port, share)
    }
}

impl fmt::Display for ShareKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.host.contains(':') {
            true => write!(f, "[{}]", self.host)?,
            false => f.write_str(&self.host)?,
        }
        if let Some(port) = self.port {
            write!(f, ":{port}")?;
        }
        write!(f, "/{}", self.share)
    }
}

// A name or an address, and nothing a user name could ride in on.
fn is_host(host: &str) -> bool {
    if host.contains(':') {
        return host.parse::<Ipv6Addr>().is_ok();
    }
    host.contains(char::is_alphanumeric)
        && host
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '-' | '.' | '_'))
}

// Why a text names no location.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LocationRefused {
    #[error("the share has no host")]
    HostMissing,
    #[error("the share's host is neither a name nor an address")]
    HostInvalid,
    #[error("the share's port is not a port number")]
    PortInvalid,
    #[error("the share has no name")]
    ShareMissing,
    #[error("the share's name cannot be used: {0}")]
    ShareInvalid(NameRefused),
    #[error("a name on the share cannot be used: {0}")]
    NameInvalid(NameRefused),
}

// What the text of a location on a share begins with.
const PREFIX: &str = "/smb/";

// The share and the path on it that `text` names, or none when it is not
// written as a share at all.
pub(super) fn parse(text: &str) -> Option<Result<(ShareKey, SharePath), LocationRefused>> {
    let named = text.strip_prefix(PREFIX)?;
    let (host, rest) = named.split_once('/').unwrap_or((named, ""));
    let (share, path) = match rest.split_once('/') {
        Some((share, path)) => (share, Some(path)),
        None => (rest, None),
    };
    Some(ShareKey::parse(host, share).and_then(|key| {
        let path = match path {
            // A separator with nothing after it leaves an empty name.
            Some("") => Err(NameRefused::Empty),
            Some(path) => SharePath::parse(path, NamePolicy::Refuse),
            None => Ok(SharePath::root()),
        };
        Ok((key, path.map_err(LocationRefused::NameInvalid)?))
    }))
}

pub(super) fn write(f: &mut fmt::Formatter<'_>, key: &ShareKey, place: &SharePlace) -> fmt::Result {
    write!(f, "{PREFIX}{key}")?;
    if !place.path.components().is_empty() {
        write!(f, "/{}", place.path)?;
    }
    match &place.past {
        Some(past) => write!(f, "/{}", past.name.display()),
        None => Ok(()),
    }
}

// The order of the texts `write` gives for two places, no text made. A name
// under a refused one may be no text: it is compared as it is shown.
pub(super) fn order(one: (&ShareKey, &SharePlace), other: (&ShareKey, &SharePlace)) -> Ordering {
    let past = [one.1, other.1].map(|place| Some(place.past.as_ref()?.name.to_string_lossy()));
    let below = [
        one.1.bytes(past[0].as_deref()),
        other.1.bytes(past[1].as_deref()),
    ];
    let [one_below, other_below] = below;
    match one.0 == other.0 {
        true => one_below.cmp(other_below),
        false => (one.0.bytes().chain(one_below)).cmp(other.0.bytes().chain(other_below)),
    }
}

// Where on its share a location is. A name is joined to one without being
// asked whether the server can hold it: a place under a refused name is kept,
// and refused at the first use made of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SharePlace {
    path: SharePath,
    past: Option<Past>,
}

// The first refused name under a path, and all that was joined to it since.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Past {
    name: PathBuf,
    why: NameRefused,
}

impl SharePlace {
    pub(super) fn at(path: SharePath) -> Self {
        Self { path, past: None }
    }

    // The path to ask the server about.
    pub(super) fn path(&self) -> Result<&SharePath, ShareError> {
        match &self.past {
            None => Ok(&self.path),
            Some(past) => Err(ShareError::NameInvalid(past.why)),
        }
    }

    // An absolute `name` or a `..` leads out of the folder and is refused:
    // no place on a share is reached by either.
    pub(super) fn join(&self, name: &Path) -> Self {
        let mut place = self.clone();
        for part in name.components() {
            place.push(part);
        }
        place
    }

    fn push(&mut self, part: Component<'_>) {
        if let Some(past) = &mut self.past {
            past.name.push(part);
            return;
        }
        let why = match part {
            Component::CurDir => return,
            Component::ParentDir => NameRefused::DotDot,
            Component::RootDir | Component::Prefix(_) => NameRefused::Separator,
            Component::Normal(name) => match name.to_str() {
                Some(name) => match ShareName::new(name, NamePolicy::Refuse) {
                    Ok(name) => {
                        self.path = self.path.join(&name);
                        return;
                    }
                    Err(why) => why,
                },
                // What stands for bytes that are no text.
                None => NameRefused::ForbiddenChar(char::REPLACEMENT_CHARACTER),
            },
        };
        self.past = Some(Past {
            name: PathBuf::from(part.as_os_str()),
            why,
        });
    }

    pub(super) fn parent(&self) -> Option<Self> {
        match &self.past {
            None => self.path.parent().map(Self::at),
            Some(past) => Some(Self {
                path: self.path.clone(),
                past: past
                    .name
                    .parent()
                    .filter(|above| !above.as_os_str().is_empty())
                    .map(|above| Past {
                        name: above.to_path_buf(),
                        why: past.why,
                    }),
            }),
        }
    }

    // The folder `up` names above this: its names the server can hold, and
    // the refused part. `up` is under `depth`.
    pub(super) fn above(&self, up: usize) -> (&[ShareName], Option<&Path>) {
        let names = self.path.components();
        let past = self.past.iter().flat_map(|past| past.name.ancestors());
        let mut past = past.filter(|name| !name.as_os_str().is_empty());
        let mut left = up;
        loop {
            match past.next() {
                Some(name) if left == 0 => return (names, Some(name)),
                Some(_) => left -= 1,
                None => return (&names[..names.len().saturating_sub(left)], None),
            }
        }
    }

    // `file_name` of the folder `up` names above this.
    pub(super) fn file_name_above(&self, up: usize) -> Option<&std::ffi::OsStr> {
        match self.above(up) {
            (names, None) => names.last().map(|name| name.as_str().as_ref()),
            (_, Some(past)) => past.components().next_back().map(Component::as_os_str),
        }
    }

    // `lies_in` of the folder `up` names above this, in the one `folder_up`
    // names above `folder`.
    pub(super) fn lies_in_above(&self, up: usize, folder: &Self, folder_up: usize) -> bool {
        let (names, past) = self.above(up);
        let (folder_names, folder_past) = folder.above(folder_up);
        match (past, folder_past) {
            (_, None) => names.starts_with(folder_names),
            (None, Some(_)) => false,
            (Some(past), Some(folder_past)) => {
                names == folder_names && past.starts_with(folder_past)
            }
        }
    }

    // `parent`, in place; false for the root, which stays.
    pub(super) fn pop(&mut self) -> bool {
        if let Some(past) = &mut self.past {
            if !past.name.pop() || past.name.as_os_str().is_empty() {
                self.past = None;
            }
            return true;
        }
        match self.path.parent() {
            Some(above) => {
                self.path = above;
                true
            }
            None => false,
        }
    }

    // The root is 1 deep.
    pub(super) fn depth(&self) -> usize {
        let past = self.past.as_ref().map(|past| {
            let above = past.name.ancestors();
            above.filter(|name| !name.as_os_str().is_empty()).count()
        });
        1 + self.path.components().len() + past.unwrap_or(0)
    }

    // What `write` writes after the share, `past` the refused part as shown.
    fn bytes<'a>(&'a self, past: Option<&'a str>) -> impl Iterator<Item = u8> + 'a {
        let names = self.path.components().iter().map(|name| name.as_str());
        names
            .chain(past)
            .flat_map(|name| std::iter::once(b'/').chain(name.bytes()))
    }

    pub(super) fn file_name(&self) -> Option<&std::ffi::OsStr> {
        self.file_name_above(0)
    }

    // What is joined to `folder` to come here.
    pub(super) fn strip_prefix(&self, folder: &Self) -> Option<PathBuf> {
        if !self.lies_in(folder) {
            return None;
        }
        let past = match (&self.past, &folder.past) {
            (None, _) => None,
            (Some(past), None) => Some(past.name.as_path()),
            (Some(past), Some(folder)) => Some(past.name.strip_prefix(&folder.name).ok()?),
        };
        let below = &self.path.components()[folder.path.components().len()..];
        let names = below.iter().map(|name| Path::new(name.as_str()));
        Some(names.chain(past).collect())
    }

    pub(super) fn lies_in(&self, folder: &Self) -> bool {
        self.lies_in_above(0, folder, 0)
    }
}

// Who keeps the connections. It answers with one that is already up, and
// never makes the caller wait for one.
pub trait ShareSource: Send + Sync + 'static {
    fn share(&self, key: &ShareKey) -> Result<Share, ShareUnavailable>;
}

// Why there is no connection to a share.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ShareUnavailable {
    #[error("the share is not set up")]
    NotConfigured,
    #[error("the share is offline")]
    Offline,
}

impl From<ShareUnavailable> for Cause {
    fn from(why: ShareUnavailable) -> Self {
        match why {
            ShareUnavailable::NotConfigured => Self::Unsupported,
            ShareUnavailable::Offline => Self::Offline,
        }
    }
}

// What a caller may do about a share's refusal. A server that lacks the share
// is never told as a missing file, which callers read as one already gone.
impl From<&ShareError> for Cause {
    fn from(error: &ShareError) -> Self {
        match error {
            ShareError::Dial(_) | ShareError::ConnectionLost | ShareError::ServerUnresponsive => {
                Self::Offline
            }
            ShareError::NotFound => Self::NotFound,
            ShareError::AlreadyExists => Self::Exists,
            ShareError::NoRoom => Self::NoSpace,
            ShareError::QuotaExceeded => Self::Quota,
            ShareError::AccessDenied
            | ShareError::ReadOnly
            | ShareError::SignInRefused
            | ShareError::GuestRefused
            // An account to sign in with is what it lacks.
            | ShareError::EncryptionRequired => Self::Permission,
            ShareError::LinksUnsupported
            | ShareError::CopyUnsupported
            | ShareError::FlushUnsupported
            | ShareError::SparseUnsupported
            | ShareError::ReserveUnsupported => Self::Unsupported,
            // Never followed: what it leads to is the server's to say, and
            // may lie anywhere.
            ShareError::IsALink => Self::Other(io::ErrorKind::InvalidInput),
            ShareError::DifferentShare => Self::CrossDevice,
            ShareError::EncryptionUnavailable
            | ShareError::SessionRefused
            | ShareError::ShareNotFound => Self::Other(io::ErrorKind::ConnectionRefused),
            ShareError::NotADirectory => Self::Other(io::ErrorKind::NotADirectory),
            ShareError::IsADirectory => Self::Other(io::ErrorKind::IsADirectory),
            ShareError::DirectoryNotEmpty => Self::Other(io::ErrorKind::DirectoryNotEmpty),
            ShareError::InUse => Self::Other(io::ErrorKind::ResourceBusy),
            ShareError::NameInvalid(_) => Self::Other(io::ErrorKind::InvalidFilename),
            ShareError::TooLarge { size: _, cap: _ } => Self::Other(io::ErrorKind::FileTooLarge),
            ShareError::ShortWrite { sent: _, wrote: _ } => Self::Other(io::ErrorKind::WriteZero),
            ShareError::ResumeRefused(_) => Self::Other(io::ErrorKind::StaleNetworkFileHandle),
            ShareError::Tampered
            | ShareError::VerifyFailed(_)
            | ShareError::CheckpointUnreadable
            | ShareError::Malformed => Self::Other(io::ErrorKind::InvalidData),
            ShareError::Protocol {
                command: _,
                status: _,
            } => Self::Other(io::ErrorKind::Other),
        }
    }
}

// The cause an error a share gave carries, however often it went through
// `io::Error` since.
pub(super) fn cause_in(error: &io::Error) -> Option<Cause> {
    let held = error.get_ref()?;
    if let Some(error) = held.downcast_ref::<ShareError>() {
        return Some(error.into());
    }
    held.downcast_ref::<ShareUnavailable>()
        .map(|why| (*why).into())
}
