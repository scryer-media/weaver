// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Runtime {
    Python,
    Go,
}

impl Runtime {
    pub const ALL: [Self; 2] = [Self::Python, Self::Go];

    // Its folder under `RUNTIMES_DIR`.
    pub fn dir_name(self) -> &'static str {
        match self {
            Self::Python => "python",
            Self::Go => "go",
        }
    }

    // The one folder at the top of its archives.
    pub(crate) fn archive_root(self) -> &'static str {
        match self {
            Self::Python => "python",
            Self::Go => "go",
        }
    }

    // The interpreter of an install at `dir`.
    pub(crate) fn interpreter_in(self, dir: &Path) -> PathBuf {
        match self {
            Self::Python => dir.join("bin").join("python3"),
            Self::Go => dir.join("bin").join("go"),
        }
    }

    // What its publisher calls the build for `arch` and `libc`, when there is
    // one. Go's runs on either C library.
    pub(crate) fn build_for(self, arch: Arch, libc: Libc) -> Option<&'static str> {
        match (self, arch, libc) {
            (Self::Python, Arch::X86_64, Libc::Musl) => Some("x86_64-unknown-linux-musl"),
            (Self::Python, Arch::X86_64, Libc::Gnu) => Some("x86_64-unknown-linux-gnu"),
            (Self::Python, Arch::Aarch64, Libc::Musl) => Some("aarch64-unknown-linux-musl"),
            (Self::Python, Arch::Aarch64, Libc::Gnu) => Some("aarch64-unknown-linux-gnu"),
            (Self::Python, Arch::Armv7, Libc::Musl) => None,
            (Self::Python, Arch::Armv7, Libc::Gnu) => Some("armv7-unknown-linux-gnueabihf"),
            (Self::Go, Arch::X86_64, Libc::Musl | Libc::Gnu) => Some("linux-amd64"),
            (Self::Go, Arch::Aarch64, Libc::Musl | Libc::Gnu) => Some("linux-arm64"),
            (Self::Go, Arch::Armv7, Libc::Musl | Libc::Gnu) => Some("linux-armv6l"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arch {
    X86_64,
    Aarch64,
    Armv7,
}

impl Arch {
    // Where musl's loader is on a system built on it.
    fn musl_loader(self) -> &'static Path {
        Path::new(match self {
            Self::X86_64 => "/lib/ld-musl-x86_64.so.1",
            Self::Aarch64 => "/lib/ld-musl-aarch64.so.1",
            Self::Armv7 => "/lib/ld-musl-armhf.so.1",
        })
    }
}

// The C library programs on this machine are started with. Weaver's own build
// does not tell: one linked statically runs on either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Libc {
    Musl,
    Gnu,
}

impl Libc {
    // `exists` says whether there is a file at a path.
    pub fn detect(arch: Arch, exists: impl FnOnce(&Path) -> bool) -> Self {
        if exists(arch.musl_loader()) {
            Self::Musl
        } else {
            Self::Gnu
        }
    }
}

// What this build of Weaver runs on, as far as toolchains go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Platform {
    Linux(Arch, Libc),
    // Linux on an architecture no toolchain is installed for.
    OtherLinux,
    // Linux outside a container: its own interpreters are the operator's.
    NotContainer,
    NotLinux,
}

impl Platform {
    // `exists` says whether there is a file at a path.
    pub fn current(in_container: bool, exists: impl FnOnce(&Path) -> bool) -> Self {
        let arch = if !cfg!(target_os = "linux") {
            return Self::NotLinux;
        } else if !in_container {
            return Self::NotContainer;
        } else if cfg!(target_arch = "x86_64") {
            Arch::X86_64
        } else if cfg!(target_arch = "aarch64") {
            Arch::Aarch64
        } else if cfg!(target_arch = "arm") {
            Arch::Armv7
        } else {
            return Self::OtherLinux;
        };
        Self::Linux(arch, Libc::detect(arch, exists))
    }
}

// A released version, ordered by its numbers. `build` is the date of a build
// of the same version, where the publisher rebuilds one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    pub major: u32,
    pub minor: u32,
    pub patch: u32,
    pub build: Option<u32>,
}

impl Version {
    pub fn line(self) -> Line {
        Line {
            major: self.major,
            minor: self.minor,
        }
    }
}

// A `major.minor` line of versions, which a script written for one of them
// runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Line {
    pub major: u32,
    pub minor: u32,
}

impl fmt::Display for Line {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

impl FromStr for Line {
    type Err = NotAVersion;

    fn from_str(text: &str) -> Result<Self, NotAVersion> {
        let (major, minor) = text.split_once('.').ok_or(NotAVersion)?;
        Ok(Self {
            major: number(major)?,
            minor: number(minor)?,
        })
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)?;
        match self.build {
            Some(build) => write!(f, "+{build}"),
            None => Ok(()),
        }
    }
}

// Not a stable version: `major.minor.patch`, with `+build` or without.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("not a version")]
pub struct NotAVersion;

impl FromStr for Version {
    type Err = NotAVersion;

    fn from_str(text: &str) -> Result<Self, NotAVersion> {
        let (numbers, build) = match text.split_once('+') {
            Some((numbers, build)) => (numbers, Some(number(build)?)),
            None => (text, None),
        };
        let mut parts = numbers.split('.');
        let mut next = || parts.next().ok_or(NotAVersion).and_then(number);
        let (major, minor, patch) = (next()?, next()?, next()?);
        if parts.next().is_some() {
            return Err(NotAVersion);
        }
        Ok(Self {
            major,
            minor,
            patch,
            build,
        })
    }
}

// Digits alone: `parse` would also take a sign.
pub(crate) fn number(text: &str) -> Result<u32, NotAVersion> {
    if !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(NotAVersion);
    }
    text.parse().map_err(|_| NotAVersion)
}

// What `candidate` is to a toolchain at another version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateKind {
    // The same version, or an older one.
    NotNewer,
    // A later patch, or a later build of the same one, on the same line:
    // installed by itself when the operator asked for that.
    Safe,
    // A later line, which may break a script: only ever reported.
    Unsafe,
}

pub fn update_kind(installed: Version, candidate: Version) -> UpdateKind {
    if candidate <= installed {
        UpdateKind::NotNewer
    } else if candidate.line() == installed.line() {
        UpdateKind::Safe
    } else {
        UpdateKind::Unsafe
    }
}
