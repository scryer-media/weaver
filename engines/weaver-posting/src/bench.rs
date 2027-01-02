// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A posting run against a news server on this machine, timed, for the
// `post_bench` example. The server is always 127.0.0.1: no host is taken,
// and nothing is read from the environment or a config file.

use std::fmt;
use std::io::Read;
use std::path::PathBuf;
use std::time::{Instant, SystemTime, SystemTimeError, UNIX_EPOCH};

use thiserror::Error;
use weaver_nntp::NntpClient;
use weaver_nntp::pool::ServerId;
use weaver_nntp::pool_fixtures::pool_client_with_login;
use weaver_nntp::route_dialer::RouteDialer;

use crate::buffer::PostingBuffer;
use crate::cancel::PostCancel;
use crate::clock::Clock;
use crate::driver::{PostFile, PostInput, PostJob, PostJobError, PostProgress, post_files};
use crate::files::{Forward, StagingFiles};
use crate::geometry::DEFAULT_ARTICLE_BYTES;
use crate::identity::{IdentityPlan, JobSeed, Obfuscation};
use crate::lanes::PoolLanes;

// The posting buffer a bench run takes.
pub const BENCH_BUFFER_BYTES: u64 = 64 * 1024 * 1024;

pub const DEFAULT_GROUP: &str = "alt.binaries.test";

pub const USAGE: &str = "post_bench --port <n> --file <path> [--file <path>...] --lanes <n> \
     [--article-bytes <n>] [--group <name>] [--no-check] [--nzb <path>] \
     [--username <name> --password-file <path>]";

// The account the bench logs in with: a username, and the file its password
// is read from. The password itself is never held here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BenchLogin {
    pub username: String,
    pub password_file: PathBuf,
}

// Why the arguments are not a run's.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ArgsFault {
    #[error("{0} needs a value")]
    NoValue(String),
    #[error("unknown argument {0:?}")]
    Unknown(String),
    #[error("{flag} takes a number, not {value:?}")]
    NotANumber { flag: &'static str, value: String },
    #[error("--username and --password-file go together")]
    HalfLogin,
    #[error("--port is required")]
    NoPort,
    #[error("--port must not be 0")]
    ZeroPort,
    #[error("at least one --file is required")]
    NoFile,
    #[error("--lanes is required")]
    NoLanes,
    #[error("--lanes must be at least 1")]
    ZeroLanes,
    #[error("--group must not be empty")]
    EmptyGroup,
}

// Why a run ended without a report.
#[derive(Debug, Error)]
pub enum BenchFault {
    #[error("the password file {} could not be read: {kind}", file.display())]
    PasswordUnread {
        file: PathBuf,
        kind: std::io::ErrorKind,
    },
    #[error("the password file {} is empty", .0.display())]
    PasswordEmpty(PathBuf),
    #[error("{}: {source}", path.display())]
    File {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("{}: no file name", .0.display())]
    NoFileName(PathBuf),
    #[error("{0}")]
    Clock(SystemTimeError),
    #[error("{0}")]
    Post(PostJobError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BenchArgs {
    // The server's port on 127.0.0.1.
    pub port: u16,
    pub login: Option<BenchLogin>,
    pub files: Vec<PathBuf>,
    pub lanes: usize,
    pub article_bytes: u64,
    pub group: String,
    pub check: bool,
    // Where the NZB is written, when asked.
    pub nzb: Option<PathBuf>,
}

impl BenchArgs {
    // The arguments after the program's name.
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, ArgsFault> {
        let mut port = None;
        let mut files = Vec::new();
        let mut lanes = None;
        let mut article_bytes = DEFAULT_ARTICLE_BYTES;
        let mut group = DEFAULT_GROUP.to_string();
        let mut check = true;
        let mut nzb = None;
        let mut username = None;
        let mut password_file = None;
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            let mut value = || args.next().ok_or_else(|| ArgsFault::NoValue(arg.clone()));
            match arg.as_str() {
                "--port" => port = Some(number::<u16>("--port", &value()?)?),
                "--file" => files.push(PathBuf::from(value()?)),
                "--lanes" => lanes = Some(number::<usize>("--lanes", &value()?)?),
                "--article-bytes" => article_bytes = number("--article-bytes", &value()?)?,
                "--group" => group = value()?,
                "--no-check" => check = false,
                "--nzb" => nzb = Some(PathBuf::from(value()?)),
                "--username" => username = Some(value()?),
                "--password-file" => password_file = Some(PathBuf::from(value()?)),
                other => return Err(ArgsFault::Unknown(other.to_owned())),
            }
        }
        let login = match (username, password_file) {
            (Some(username), Some(password_file)) if !username.is_empty() => Some(BenchLogin {
                username,
                password_file,
            }),
            (None, None) => None,
            _ => {
                return Err(ArgsFault::HalfLogin);
            }
        };
        let port = port.ok_or(ArgsFault::NoPort)?;
        if port == 0 {
            return Err(ArgsFault::ZeroPort);
        }
        if files.is_empty() {
            return Err(ArgsFault::NoFile);
        }
        let lanes = lanes.ok_or(ArgsFault::NoLanes)?;
        if lanes == 0 {
            return Err(ArgsFault::ZeroLanes);
        }
        if group.is_empty() {
            return Err(ArgsFault::EmptyGroup);
        }
        Ok(Self {
            port,
            login,
            files,
            lanes,
            article_bytes,
            group,
            check,
            nzb,
        })
    }
}

fn number<T: std::str::FromStr>(flag: &'static str, value: &str) -> Result<T, ArgsFault> {
    value.parse().map_err(|_| ArgsFault::NotANumber {
        flag,
        value: value.to_owned(),
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct BenchReport {
    pub files: usize,
    // The files' bytes.
    pub bytes: u64,
    pub articles: u64,
    pub wall_seconds: f64,
    // Bytes written to the server's sockets, articles' heads included.
    pub bytes_posted: u64,
    pub buffer_high_water_bytes: u64,
}

impl BenchReport {
    // Source bytes over wall time.
    pub fn mib_per_second(&self) -> f64 {
        if self.wall_seconds > 0.0 {
            self.bytes as f64 / self.wall_seconds / (1024.0 * 1024.0)
        } else {
            0.0
        }
    }
}

impl fmt::Display for BenchReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "files={} bytes={} articles={} wall_seconds={:.3} bytes_posted={} \
             MiB_per_second={:.2} buffer_high_water_bytes={}",
            self.files,
            self.bytes,
            self.articles,
            self.wall_seconds,
            self.bytes_posted,
            self.mib_per_second(),
            self.buffer_high_water_bytes
        )
    }
}

// The client a bench run posts through: `lanes` connections to 127.0.0.1
// on `port`, on the direct loopback route, logged in when a login is given.
// The password is read from its file with its trailing newline trimmed, and
// no error carries it.
pub fn bench_client(args: &BenchArgs, files: &dyn StagingFiles) -> Result<NntpClient, BenchFault> {
    let login = match &args.login {
        Some(login) => {
            let mut password = String::new();
            let read = files
                .open(&login.password_file)
                .and_then(|file| Forward::from(&*file, 0).read_to_string(&mut password));
            read.map_err(|error| BenchFault::PasswordUnread {
                file: login.password_file.clone(),
                kind: error.kind(),
            })?;
            let password = password.trim_end_matches(['\r', '\n']).to_string();
            if password.is_empty() {
                return Err(BenchFault::PasswordEmpty(login.password_file.clone()));
            }
            Some((login.username.clone(), password))
        }
        None => None,
    };
    Ok(pool_client_with_login(
        args.port,
        args.lanes,
        RouteDialer::direct_for_tests(),
        None,
        login,
    ))
}

// Post `args`'s files, paths `files` opens, through `client` on `clock`, write the NZB if asked,
// and say how long it took.
pub fn run_bench<C: Clock>(
    args: &BenchArgs,
    on_disk: &dyn StagingFiles,
    client: &NntpClient,
    clock: &C,
) -> Result<BenchReport, BenchFault> {
    let mut files = Vec::with_capacity(args.files.len());
    for path in &args.files {
        let size = on_disk
            .look(path)
            .map_err(|source| BenchFault::File {
                path: path.clone(),
                source,
            })?
            .len;
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| BenchFault::NoFileName(path.clone()))?
            .to_string();
        files.push(PostFile {
            path: path.clone(),
            name,
            size,
        });
    }
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(BenchFault::Clock)?;
    // A seed of its own per run, so a run's ids are new to the server.
    let seed = blake3::hash(&since_epoch.as_nanos().to_le_bytes());
    let identity = IdentityPlan {
        seed: JobSeed(*seed.as_bytes()),
        obfuscation: Obfuscation::None,
        from: "post_bench <post_bench@example.invalid>".into(),
        domain: None,
    };
    let mut job = PostJob::new(
        files,
        identity,
        vec![args.group.clone()],
        since_epoch.as_secs(),
        args.lanes,
    );
    job.article_bytes = args.article_bytes;
    job.check = args.check;

    let lanes = PoolLanes::new(client, ServerId(0));
    let buffer = PostingBuffer::new(BENCH_BUFFER_BYTES);
    let progress = PostProgress::default();
    let cancel = PostCancel::new();
    let started = Instant::now();
    let posted = post_files(
        PostInput {
            job: &job,
            source: on_disk,
        },
        &lanes,
        clock,
        &buffer,
        &progress,
        &cancel,
    )
    .map_err(BenchFault::Post)?;
    let wall_seconds = started.elapsed().as_secs_f64();

    if let Some(path) = &args.nzb {
        on_disk
            .open_to_write(path)
            .and_then(|file| {
                file.set_len(0)?;
                file.write_all_at(0, &posted.nzb)
            })
            .map_err(|source| BenchFault::File {
                path: path.clone(),
                source,
            })?;
    }
    Ok(BenchReport {
        files: job.files.len(),
        bytes: job.files.iter().map(|file| file.size).sum(),
        articles: posted
            .files
            .iter()
            .map(|file| file.message_ids.len() as u64)
            .sum(),
        wall_seconds,
        bytes_posted: progress
            .bytes_posted
            .load(std::sync::atomic::Ordering::Acquire),
        buffer_high_water_bytes: buffer.high_water(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<BenchArgs, ArgsFault> {
        BenchArgs::parse(args.iter().map(|arg| arg.to_string()))
    }

    #[test]
    fn arguments_parse_with_their_defaults() {
        let args = parse(&[
            "--port", "1119", "--file", "a", "--file", "b", "--lanes", "4",
        ])
        .unwrap();
        assert_eq!(
            args,
            BenchArgs {
                port: 1119,
                login: None,
                files: vec!["a".into(), "b".into()],
                lanes: 4,
                article_bytes: DEFAULT_ARTICLE_BYTES,
                group: DEFAULT_GROUP.into(),
                check: true,
                nzb: None,
            }
        );
        let args = parse(&[
            "--port",
            "1119",
            "--file",
            "a",
            "--lanes",
            "1",
            "--article-bytes",
            "500000",
            "--group",
            "alt.test",
            "--no-check",
            "--nzb",
            "out.nzb",
            "--username",
            "bench",
            "--password-file",
            "pass.txt",
        ])
        .unwrap();
        assert_eq!(args.article_bytes, 500_000);
        assert_eq!(args.group, "alt.test");
        assert!(!args.check);
        assert_eq!(args.nzb, Some("out.nzb".into()));
        assert_eq!(
            args.login,
            Some(BenchLogin {
                username: "bench".into(),
                password_file: "pass.txt".into(),
            })
        );
    }

    #[test]
    fn a_host_or_a_missing_value_is_refused() {
        for bad in [
            &[
                "--host",
                "example.invalid",
                "--port",
                "1",
                "--file",
                "a",
                "--lanes",
                "1",
            ][..],
            &["--port", "1", "--file", "a"],
            &["--port", "0", "--file", "a", "--lanes", "1"],
            &["--port", "1", "--lanes", "1"],
            &["--port", "1", "--file", "a", "--lanes", "0"],
            &["--port", "1", "--file", "a", "--lanes"],
            &["--port", "nope", "--file", "a", "--lanes", "1"],
            &[
                "--port",
                "1",
                "--file",
                "a",
                "--lanes",
                "1",
                "--username",
                "u",
            ],
            &[
                "--port",
                "1",
                "--file",
                "a",
                "--lanes",
                "1",
                "--password-file",
                "p",
            ],
            &[
                "--port",
                "1",
                "--file",
                "a",
                "--lanes",
                "1",
                "--username",
                "",
                "--password-file",
                "p",
            ],
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
    }
}
