// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a script may touch on disk.
//
// On Linux the supervisor confines itself before it spawns anything, so the
// script, everything it starts and the build of a Go script all inherit the
// same bounds. What is granted is computed here from the run's own
// directories, on any platform; only applying it is Linux's.

use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use serde::{Deserialize, Serialize};
use weaver_server_disk::store::{Cause, Disk, Location};

// Interpreters Weaver itself keeps, under the data directory.
pub const RUNTIMES_DIR: &str = "runtimes";
// Each confined run's own temporary directory, under the data directory.
pub const SCRIPT_TEMP_DIR: &str = ".weaver-script-tmp";

pub const MAX_CONFINEMENT_PATHS: usize = 32;
pub const MAX_CONFINEMENT_PATH_BYTES: usize = 4096;

// Whether a run was confined.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Confinement {
    Enforced,
    Unconfined(UnconfinedCause),
    // Nothing is known: the run was stored before this was, or ended before
    // its script was launched.
    #[default]
    NotRecorded,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnconfinedCause {
    NotLinux,
    KernelTooOld,
    // The kernel has it, and it is off in this kernel's configuration or boot.
    Disabled,
    // The kernel answered with any other error.
    Refused,
    // The operator turned the sandbox off.
    TurnedOff,
}

impl std::fmt::Display for UnconfinedCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotLinux => "scripts can only be sandboxed on Linux",
            Self::KernelTooOld => "this kernel has no Landlock support",
            Self::Disabled => "Landlock is turned off in this kernel",
            Self::Refused => "the kernel refused the sandbox",
            Self::TurnedOff => "the sandbox is turned off in the settings",
        })
    }
}

impl UnconfinedCause {
    pub const fn wire(self) -> u8 {
        match self {
            Self::NotLinux => b'N',
            Self::KernelTooOld => b'K',
            Self::Disabled => b'D',
            Self::Refused => b'R',
            Self::TurnedOff => b'O',
        }
    }

    // `None` for a code this build does not know.
    pub const fn from_wire(code: u8) -> Option<Self> {
        match code {
            b'N' => Some(Self::NotLinux),
            b'K' => Some(Self::KernelTooOld),
            b'D' => Some(Self::Disabled),
            b'R' => Some(Self::Refused),
            b'O' => Some(Self::TurnedOff),
            _ => None,
        }
    }
}

impl Confinement {
    pub const fn wire(self) -> u8 {
        match self {
            Self::Enforced => b'E',
            Self::Unconfined(cause) => cause.wire(),
            Self::NotRecorded => b'-',
        }
    }

    // `None` for a code this build does not know.
    pub const fn from_wire(code: u8) -> Option<Self> {
        match code {
            b'E' => Some(Self::Enforced),
            b'-' => Some(Self::NotRecorded),
            _ => match UnconfinedCause::from_wire(code) {
                Some(cause) => Some(Self::Unconfined(cause)),
                None => None,
            },
        }
    }
}

// Whether scripts are confined unless the operator says otherwise.
pub const CONFINE_SCRIPTS_DEFAULT: bool = true;

// What the operator asks of the sandbox.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfinementMode {
    // Confine nothing.
    Off,
    // Confine where the kernel can, and run all the same where it cannot.
    #[default]
    WhereSupported,
    // Run nothing that could not be confined.
    Required,
}

// What the operator's settings and this installation add to every run.
#[derive(Debug, Clone, Default)]
pub struct ConfinementPolicy {
    pub mode: ConfinementMode,
    // Where the database is kept, when that is not the data directory.
    pub config_dir: Option<PathBuf>,
    // Directories the operator lets every script write.
    pub paths: Arc<[PathBuf]>,
    // The folders categories deliver to, outside the complete directory.
    pub category_dirs: Vec<PathBuf>,
    // A folder Weaver made for this run alone.
    pub scratch_dir: Option<PathBuf>,
}

// What the running server knows for [`ConfinementPolicy`]: the operator's
// directories are read once and again only after a change.
#[derive(Default)]
pub struct ConfinementState {
    config_dir: OnceLock<PathBuf>,
    paths: Mutex<Option<Arc<[PathBuf]>>>,
}

impl ConfinementState {
    // Set once, at start-up. A later call changes nothing.
    pub fn set_config_dir(&self, directory: PathBuf) {
        let _ = self.config_dir.set(directory);
    }

    pub fn config_dir(&self) -> Option<&Path> {
        self.config_dir.get().map(PathBuf::as_path)
    }

    // Held across a load or a save, so a load cannot put back what a save
    // replaced.
    pub(super) fn paths(&self) -> std::sync::MutexGuard<'_, Option<Arc<[PathBuf]>>> {
        self.paths.lock().unwrap_or_else(|error| error.into_inner())
    }
}

// The directories of one run, before anything is granted.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConfinementInputs {
    // The package directory, or the scripts directory.
    pub script_root: PathBuf,
    // What is executed: an interpreter, or the script itself.
    pub program: PathBuf,
    // Where the run works and what it delivers, with no link followed: a job's
    // files can put one in the folder's place, and then it is not granted.
    pub job_dirs: Vec<PathBuf>,
    // Every folder downloads are kept in or delivered to.
    pub download_roots: Vec<PathBuf>,
    pub complete_dir: Option<PathBuf>,
    pub intermediate_dir: Option<PathBuf>,
    pub data_dir: Option<PathBuf>,
    pub config_dir: Option<PathBuf>,
    pub app_dir: Option<PathBuf>,
    pub go_dirs: Vec<PathBuf>,
    pub temp_dir: Option<PathBuf>,
    // A folder Weaver made for this run alone, which is not a download's.
    pub scratch_dir: Option<PathBuf>,
    pub operator_paths: Vec<PathBuf>,
    pub home: Option<PathBuf>,
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct PathRules {
    pub read_exec: Vec<PathBuf>,
    pub read_write: Vec<PathBuf>,
}

impl PathRules {
    // Whether `path`, as the kernel will judge it, may be written.
    pub fn writes(&self, path: &Path) -> bool {
        self.read_write.iter().any(|granted| covers(granted, path))
    }
}

const SYSTEM_READ_EXEC: [&str; 9] = [
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib64",
    "/etc",
    "/opt",
    "/proc",
    // Where a systemd host's `/etc/resolv.conf` leads.
    "/run/systemd/resolve",
];
const SYSTEM_READ_WRITE: [&str; 6] = [
    "/dev/null",
    "/dev/zero",
    "/dev/random",
    "/dev/urandom",
    "/dev/tty",
    // Shared memory, which named semaphores are made in.
    "/dev/shm",
];

// Whether granting `path` would grant `kept` too.
fn covers(path: &Path, kept: &Path) -> bool {
    kept.starts_with(path)
}

// Whether granting `path` would grant all of `kept`, where there is one.
fn holds(kept: &Option<PathBuf>, path: &Path) -> bool {
    kept.as_ref().is_some_and(|kept| covers(path, kept))
}

struct Grants<'a> {
    // The data and config directories: neither they nor a parent is granted.
    state: Vec<PathBuf>,
    resolve: &'a dyn Fn(&Path) -> PathBuf,
}

impl Grants<'_> {
    fn add(&self, granted: &mut Vec<PathBuf>, path: &Path) {
        let path = (self.resolve)(path);
        if path.has_root()
            && !self.state.iter().any(|kept| covers(&path, kept))
            && !granted.contains(&path)
        {
            granted.push(path);
        }
    }
}

// The paths a run is granted. `resolve` turns each path into the one the
// kernel will judge: absolute, with its links followed. `in_place` says
// whether a file or directory is there under that very name, and no link.
//
// A directory that holds the data or config directory is left out whole,
// whoever named it: granting it would grant the database and its key.
pub fn path_rules(
    inputs: &ConfinementInputs,
    resolve: &dyn Fn(&Path) -> PathBuf,
    in_place: &dyn Fn(&Path) -> bool,
) -> PathRules {
    let grants = Grants {
        state: [&inputs.data_dir, &inputs.config_dir]
            .into_iter()
            .flatten()
            .map(|directory| resolve(directory))
            .collect(),
        resolve,
    };

    let mut read_write = Vec::new();
    grants.add(&mut read_write, &inputs.script_root);
    // The download folders kept in the data directory.
    let data_dir = inputs.data_dir.as_deref().map(resolve);
    let roots: Vec<PathBuf> = inputs
        .download_roots
        .iter()
        .map(|root| resolve(root))
        .filter(|root| {
            data_dir
                .as_ref()
                .is_some_and(|data_dir| root != data_dir && covers(data_dir, root))
        })
        .collect();
    let job_dirs = inputs.job_dirs.iter().filter(|path| {
        let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
            return false;
        };
        let resolved = resolve(path);
        in_place(path)
            && resolved == resolve(parent).join(name)
            && (!grants.state.iter().any(|state| covers(state, &resolved))
                || roots.iter().any(|root| covers(root, &resolved)))
    });
    let intermediate = inputs.intermediate_dir.as_deref().map(resolve);
    for path in job_dirs.chain(&inputs.complete_dir) {
        // Every other download's files are in there.
        if !holds(&intermediate, &resolve(path)) {
            grants.add(&mut read_write, path);
        }
    }
    for path in inputs
        .go_dirs
        .iter()
        .chain(&inputs.temp_dir)
        .chain(&inputs.scratch_dir)
        .chain(&inputs.operator_paths)
    {
        grants.add(&mut read_write, path);
    }
    for system in SYSTEM_READ_WRITE {
        grants.add(&mut read_write, Path::new(system));
    }

    let mut read_exec = Vec::new();
    for system in SYSTEM_READ_EXEC {
        grants.add(&mut read_exec, Path::new(system));
    }
    let home = inputs.home.as_deref().map(resolve);
    if let Some(app_dir) = &inputs.app_dir
        && !holds(&home, &resolve(app_dir))
    {
        grants.add(&mut read_exec, app_dir);
    }
    if let Some(data_dir) = &inputs.data_dir {
        grants.add(&mut read_exec, &data_dir.join(RUNTIMES_DIR));
    }

    // An interpreter kept anywhere else brings its own library directory,
    // which is beside the directory it is in. One reached through a link has
    // two: a virtual environment's own files are beside the link.
    for program in [resolve(&inputs.program), inputs.program.clone()] {
        let place = match (program.parent(), program.file_name()) {
            (Some(directory), Some(name)) => resolve(directory).join(name),
            _ => continue,
        };
        if read_exec
            .iter()
            .chain(&read_write)
            .any(|granted| covers(granted, &place))
        {
            continue;
        }
        for directory in program.ancestors().skip(1).take(2) {
            if !holds(&home, &resolve(directory)) {
                grants.add(&mut read_exec, directory);
            }
        }
    }
    PathRules {
        read_exec,
        read_write,
    }
}

// The path the kernel will judge, or the path as given when it is not there.
pub fn on_disk(path: &Path) -> PathBuf {
    super::canonical(path).unwrap_or_else(|_| path.to_path_buf())
}

// Whether a file or directory is at `path` itself, and not a link to one.
pub fn in_place(path: &Path) -> bool {
    Disk::local()
        .stat_entry_blocking(&Location::local(path))
        .is_ok_and(|held| held.is_folder() || held.is_plain_file())
}

// The file a bare command name runs, looked up as the spawn will look it up.
pub fn locate_program(program: &Path, search: Option<&std::ffi::OsStr>) -> PathBuf {
    if program.components().count() != 1 || program.has_root() {
        return program.to_path_buf();
    }
    search
        .into_iter()
        .flat_map(std::env::split_paths)
        .map(|directory| directory.join(program))
        .find(|candidate| {
            Disk::local()
                .stat_blocking(&Location::local(candidate))
                .is_ok_and(|held| held.is_plain_file())
        })
        .unwrap_or_else(|| program.to_path_buf())
}

// Why a directory cannot be opened to scripts.
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum ConfinementPathError {
    #[error("at most {MAX_CONFINEMENT_PATHS} script folders can be saved")]
    TooMany,
    #[error("a script folder path is longer than {MAX_CONFINEMENT_PATH_BYTES} bytes")]
    TooLong,
    #[error("a script folder must be an absolute path without `..`")]
    NotAbsolute,
    #[error("a script folder must not be or contain Weaver's data or config directory")]
    HoldsState,
    #[error("a script folder must not be inside Weaver's data or config directory")]
    InsideState,
}

// The operator's directories as they are saved, in the order given and each
// once. `state` is the data and config directories.
pub fn validate_operator_paths(
    paths: Vec<String>,
    state: &[PathBuf],
) -> Result<Vec<PathBuf>, ConfinementPathError> {
    if paths.len() > MAX_CONFINEMENT_PATHS {
        return Err(ConfinementPathError::TooMany);
    }
    let state: Vec<PathBuf> = state
        .iter()
        .flat_map(|directory| {
            // As given and with its links followed: either names it.
            let given = std::path::absolute(directory).unwrap_or_else(|_| directory.clone());
            [on_disk(directory), given]
        })
        .collect();
    let mut saved: Vec<PathBuf> = Vec::with_capacity(paths.len());
    for path in paths {
        if path.len() > MAX_CONFINEMENT_PATH_BYTES {
            return Err(ConfinementPathError::TooLong);
        }
        let given = Path::new(&path);
        if !given.is_absolute()
            || path.contains('\0')
            || given
                .components()
                .any(|component| matches!(component, Component::ParentDir))
        {
            return Err(ConfinementPathError::NotAbsolute);
        }
        // Rebuilt from its parts, without a trailing or doubled separator.
        let path: PathBuf = given.components().collect();
        let resolved = on_disk(&path);
        if state
            .iter()
            .any(|kept| covers(&path, kept) || covers(&resolved, kept))
        {
            return Err(ConfinementPathError::HoldsState);
        }
        if state
            .iter()
            .any(|kept| covers(kept, &path) || covers(kept, &resolved))
        {
            return Err(ConfinementPathError::InsideState);
        }
        if !saved.contains(&path) {
            saved.push(path);
        }
    }
    Ok(saved)
}

// Whether a run is worth preparing for confinement at all.
pub const SUPPORTED: bool = cfg!(target_os = "linux");

// Whether a script that works in `folder` was found working in `cwd`: there,
// or, confined and not let write there, in a folder of its own under
// `data_dir`.
#[cfg(any(test, feature = "test-support"))]
pub fn worked_in(cwd: &Path, folder: &Path, data_dir: &Path) -> bool {
    cwd == folder || (SUPPORTED && cwd.parent() == Some(&*data_dir.join(SCRIPT_TEMP_DIR)))
}

// The temporary directories of runs that ended with the server that started
// them. Only for a server that has started no script yet.
pub fn left_over_temp_dirs(data_dir: &Path) -> Vec<PathBuf> {
    if !SUPPORTED {
        return Vec::new();
    }
    Disk::local()
        .list_blocking(&Location::local(data_dir.join(SCRIPT_TEMP_DIR)))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| entry.at().into_owned().into_local().ok())
        .collect()
}

// Remove a run's temporary directory and everything in it.
pub fn remove_temp_dir(directory: &Path) {
    match Disk::local().remove_dir_all_blocking(&Location::local(directory)) {
        Ok(()) => {}
        Err(error) if error.cause() == Cause::NotFound => {}
        Err(error) => {
            tracing::warn!(%error, "could not remove a script's temporary directory");
        }
    }
}

// Confine the calling thread, and everything it starts from here on, to
// `rules`. Must be called before any other thread is started.
#[cfg(not(target_os = "linux"))]
pub fn apply(_rules: &PathRules) -> Confinement {
    Confinement::Unconfined(UnconfinedCause::NotLinux)
}

#[cfg(target_os = "linux")]
pub use linux::apply;

#[cfg(target_os = "linux")]
mod linux {
    use std::os::fd::OwnedFd;
    use std::path::{Component, Path, PathBuf};

    use landlock::{
        ABI, Access, AccessFs, BitFlags, CompatLevel, Compatible, PathBeneath, Ruleset,
        RulesetAttr, RulesetCreatedAttr, RulesetError, RulesetStatus,
    };
    use rustix::fs::{CWD, FileType, Mode, OFlags, ResolveFlags, fstat, openat, openat2};
    use rustix::io::Errno;

    use super::{Confinement, PathRules, UnconfinedCause};

    // The newest rights asked for; an older kernel enforces those it knows.
    // Later ones reach past files and directories.
    const RIGHTS: ABI = ABI::V5;

    // Confine the calling thread, and everything it starts from here on, to
    // `rules`. Must be called before any other thread is started. A path that
    // is not there is skipped.
    pub fn apply(rules: &PathRules) -> Confinement {
        // A core dump would write a script's secrets to disk.
        let _ = rustix::process::setrlimit(
            rustix::process::Resource::Core,
            rustix::process::Rlimit {
                current: Some(0),
                maximum: Some(0),
            },
        );
        match enforce(rules) {
            Ok(RulesetStatus::FullyEnforced | RulesetStatus::PartiallyEnforced) => {
                Confinement::Enforced
            }
            Ok(RulesetStatus::NotEnforced) => Confinement::Unconfined(unavailable()),
            Err(_) => Confinement::Unconfined(UnconfinedCause::Refused),
        }
    }

    fn enforce(rules: &PathRules) -> Result<RulesetStatus, RulesetError> {
        let everything = AccessFs::from_all(RIGHTS);
        let status = Ruleset::default()
            .set_compatibility(CompatLevel::BestEffort)
            .handle_access(everything)?
            .create()?
            .add_rules(beneath(&rules.read_exec, AccessFs::from_read(RIGHTS)))?
            .add_rules(beneath(&rules.read_write, everything))?
            .restrict_self()?;
        Ok(status.ruleset)
    }

    fn beneath(
        paths: &[PathBuf],
        access: BitFlags<AccessFs>,
    ) -> impl Iterator<Item = Result<PathBeneath<OwnedFd>, RulesetError>> {
        paths.iter().filter_map(move |path| {
            let opened = open(path).ok()?;
            let access = match FileType::from_raw_mode(fstat(&opened).ok()?.st_mode) {
                FileType::Directory => access,
                FileType::Symlink => return None,
                _ => access & AccessFs::from_file(RIGHTS),
            };
            Some(Ok(PathBeneath::new(opened, access)))
        })
    }

    // Opens `path` following no link: it was resolved when it was judged, so
    // a link in it now was put there since. What is opened may itself be one.
    fn open(path: &Path) -> rustix::io::Result<OwnedFd> {
        match openat2(
            CWD,
            path,
            OFlags::PATH | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::NO_SYMLINKS,
        ) {
            // The kernel lacks the call, or a container's filter refuses it.
            Err(Errno::NOSYS | Errno::PERM) => open_by_component(path),
            opened => opened,
        }
    }

    // A link opened this way is no directory, so the name after it fails.
    fn open_by_component(path: &Path) -> rustix::io::Result<OwnedFd> {
        let flags = OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut opened = openat(CWD, "/", flags, Mode::empty())?;
        let mut parts = path.components();
        if parts.next() != Some(Component::RootDir) {
            return Err(Errno::INVAL);
        }
        for part in parts {
            let Component::Normal(name) = part else {
                return Err(Errno::INVAL);
            };
            opened = openat(&opened, name, flags, Mode::empty())?;
        }
        Ok(opened)
    }

    // Why the kernel enforced nothing, from its own answer to a version query.
    fn unavailable() -> UnconfinedCause {
        match version_errno() {
            Some(libc::ENOSYS) => UnconfinedCause::KernelTooOld,
            Some(libc::EOPNOTSUPP) => UnconfinedCause::Disabled,
            Some(_) | None => UnconfinedCause::Refused,
        }
    }

    // The error of the version query, `None` when it succeeds. The crate
    // reports every error but one as a kernel without Landlock.
    #[allow(unsafe_code)]
    fn version_errno() -> Option<i32> {
        const VERSION: libc::c_uint = 1;
        // SAFETY: with a null attribute, a zero size and only the version
        // flag, the call reads no memory and creates nothing.
        let answer = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                std::ptr::null::<libc::c_void>(),
                0_usize,
                VERSION,
            )
        };
        if answer < 0 {
            std::io::Error::last_os_error().raw_os_error()
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVERY: [Confinement; 7] = [
        Confinement::Enforced,
        Confinement::Unconfined(UnconfinedCause::NotLinux),
        Confinement::Unconfined(UnconfinedCause::KernelTooOld),
        Confinement::Unconfined(UnconfinedCause::Disabled),
        Confinement::Unconfined(UnconfinedCause::Refused),
        Confinement::Unconfined(UnconfinedCause::TurnedOff),
        Confinement::NotRecorded,
    ];

    fn as_given(path: &Path) -> PathBuf {
        path.to_path_buf()
    }

    fn inputs() -> ConfinementInputs {
        ConfinementInputs {
            script_root: "/config/scripts/notify".into(),
            program: "/usr/bin/python3".into(),
            job_dirs: vec![
                "/config/intermediate/job-7".into(),
                "/media/show".into(),
                "/media/show".into(),
            ],
            download_roots: vec![
                "/downloads/complete".into(),
                "/config/intermediate".into(),
                "/media".into(),
            ],
            complete_dir: Some("/downloads/complete".into()),
            intermediate_dir: Some("/config/intermediate".into()),
            data_dir: Some("/config".into()),
            config_dir: Some("/state/weaver".into()),
            app_dir: Some("/app".into()),
            go_dirs: vec![
                "/config/.weaver-go-cache".into(),
                "/config/.weaver-go-build".into(),
            ],
            temp_dir: Some("/config/.weaver-script-tmp/a1".into()),
            scratch_dir: Some("/config/script-scan-a1".into()),
            operator_paths: vec!["/mnt/library".into()],
            home: Some("/account/user".into()),
        }
    }

    // Of a disk where nothing is missing or was replaced by a link.
    fn path_rules(inputs: &ConfinementInputs, resolve: &dyn Fn(&Path) -> PathBuf) -> PathRules {
        super::path_rules(inputs, resolve, &|_| true)
    }

    fn grants(rules: &PathRules, path: &str) -> bool {
        rules
            .read_exec
            .iter()
            .chain(&rules.read_write)
            .any(|granted| covers(granted, Path::new(path)))
    }

    #[test]
    fn every_value_has_a_wire_code_of_its_own() {
        for value in EVERY {
            assert!(value.wire().is_ascii_graphic());
            assert_eq!(Confinement::from_wire(value.wire()), Some(value));
            let stored = weaver_json::to_string(&value).unwrap();
            assert_eq!(
                weaver_json::from_str::<Confinement>(&stored).unwrap(),
                value
            );
        }
        assert_eq!(Confinement::from_wire(b'?'), None);
        assert_eq!(Confinement::from_wire(b'\n'), None);
    }

    #[test]
    fn a_run_is_granted_its_own_directories_and_the_system() {
        let rules = path_rules(&inputs(), &as_given);
        let paths = |paths: &[&str]| paths.iter().map(PathBuf::from).collect::<Vec<_>>();
        assert_eq!(
            rules.read_exec,
            paths(&[
                "/usr",
                "/bin",
                "/sbin",
                "/lib",
                "/lib64",
                "/etc",
                "/opt",
                "/proc",
                "/run/systemd/resolve",
                "/app",
                "/config/runtimes",
            ])
        );
        assert_eq!(
            rules.read_write,
            paths(&[
                "/config/scripts/notify",
                "/config/intermediate/job-7",
                "/media/show",
                "/downloads/complete",
                "/config/.weaver-go-cache",
                "/config/.weaver-go-build",
                "/config/.weaver-script-tmp/a1",
                "/config/script-scan-a1",
                "/mnt/library",
                "/dev/null",
                "/dev/zero",
                "/dev/random",
                "/dev/urandom",
                "/dev/tty",
                "/dev/shm",
            ])
        );
    }

    // A run's working directory is one it may write, or not its own.
    #[test]
    fn only_a_granted_directory_is_written() {
        let rules = path_rules(&inputs(), &as_given);
        assert!(rules.writes(Path::new("/media/show/season")));
        assert!(!rules.writes(Path::new("/config")));
        assert!(!rules.writes(Path::new("/app")));
    }

    // The database, its key, other downloads and the home directory.
    #[test]
    fn state_other_downloads_and_home_are_not_granted() {
        let rules = path_rules(&inputs(), &as_given);
        for denied in [
            "/config",
            "/config/weaver.db",
            "/config/encryption.key",
            "/config/intermediate",
            "/config/intermediate/job-8",
            "/config/.weaver-script-tmp/b2",
            "/config/script-scan-b2",
            "/state/weaver",
            "/account/user",
            "/tmp",
            "/dev/sda",
            "/",
        ] {
            assert!(!grants(&rules, denied), "{denied} is granted");
        }
    }

    // Whichever input names it: the state directories, a parent of either, or
    // a system directory they were put under.
    #[test]
    fn nothing_that_holds_the_state_is_ever_granted() {
        let state = [
            "/srv/weaver/data",
            "/opt/weaver/config",
            "/srv/weaver",
            "/srv",
            "/opt/weaver",
            "/opt",
            "/",
        ];
        for holder in state {
            let holder = PathBuf::from(holder);
            let rules = path_rules(
                &ConfinementInputs {
                    script_root: holder.clone(),
                    program: holder.join("bin/python3"),
                    job_dirs: vec![holder.clone()],
                    download_roots: vec![holder.clone()],
                    complete_dir: Some(holder.clone()),
                    intermediate_dir: None,
                    data_dir: Some("/srv/weaver/data".into()),
                    config_dir: Some("/opt/weaver/config".into()),
                    app_dir: Some(holder.clone()),
                    go_dirs: vec![holder.clone()],
                    temp_dir: Some(holder.clone()),
                    scratch_dir: Some(holder.clone()),
                    operator_paths: vec![holder.clone()],
                    home: None,
                },
                &as_given,
            );
            for granted in rules.read_exec.iter().chain(&rules.read_write) {
                for kept in ["/srv/weaver/data", "/opt/weaver/config"] {
                    assert!(
                        !covers(granted, Path::new(kept)),
                        "{} grants {kept}",
                        granted.display()
                    );
                }
            }
        }
    }

    #[test]
    fn a_link_is_judged_by_where_it_leads() {
        let resolve = |path: &Path| match path.to_str() {
            Some("/media/link") => PathBuf::from("/config"),
            Some("/data-link") => PathBuf::from("/config"),
            _ => path.to_path_buf(),
        };
        let rules = path_rules(
            &ConfinementInputs {
                data_dir: Some("/data-link".into()),
                operator_paths: vec!["/media/link".into(), "/config".into()],
                ..inputs()
            },
            &resolve,
        );
        assert!(!grants(&rules, "/config/weaver.db"));
    }

    // Wherever a download is kept, its own folder is written. The data
    // directory's other folders are not a download's, and a job's files can
    // put a link in the folder's place.
    #[test]
    fn a_job_folder_is_granted_unless_it_is_a_link_or_among_the_state() {
        let resolve = |path: &Path| match path.to_str() {
            Some("/downloads/complete/swapped" | "/torrents/swapped") => "/config/keys".into(),
            Some("/torrents/to-home") => "/account/user/.ssh".into(),
            Some("/linked") => "/media".into(),
            Some("/linked/show") => "/media/show".into(),
            _ => path.to_path_buf(),
        };
        // What was put there since it was resolved, and what is gone.
        let in_place = |path: &Path| {
            ![Path::new("/torrents/raced"), Path::new("/torrents/gone")].contains(&path)
        };
        let granted = |job: &str| {
            let rules = super::path_rules(
                &ConfinementInputs {
                    job_dirs: vec![job.into()],
                    complete_dir: None,
                    download_roots: vec![
                        "/downloads/complete".into(),
                        "/config/intermediate".into(),
                        "/config".into(),
                    ],
                    ..inputs()
                },
                &resolve,
                &in_place,
            );
            rules.read_write.contains(&resolve(Path::new(job)))
        };
        assert!(granted("/downloads/complete/job-7"));
        // A torrent saved outside every folder Weaver was given.
        assert!(granted("/torrents/show"));
        // A link further up is the operator's.
        assert!(granted("/linked/show"));
        assert!(!granted("/torrents/swapped"));
        assert!(!granted("/downloads/complete/swapped"));
        assert!(!granted("/torrents/to-home"));
        assert!(!granted("/torrents/raced"));
        assert!(!granted("/torrents/gone"));
        // In the data directory only what is in a download folder of its own.
        assert!(granted("/config/intermediate/job-7"));
        assert!(!granted("/config/keys"));
        assert!(!granted("/config"));
        assert!(!granted("/state/weaver/show"));
        assert!(!granted("/state"));
    }

    #[test]
    fn a_folder_is_in_place_when_it_is_there_and_no_link() {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("job");
        std::fs::create_dir(&folder).unwrap();
        let file = root.path().join("one.iso");
        std::fs::write(&file, "").unwrap();
        assert!(in_place(&folder));
        assert!(in_place(&file));
        assert!(!in_place(&root.path().join("gone")));
        #[cfg(unix)]
        {
            let link = root.path().join("link");
            std::os::unix::fs::symlink(&folder, &link).unwrap();
            assert!(!in_place(&link));
        }
    }

    // Granting it would grant every other download's working folder.
    #[test]
    fn a_folder_that_holds_the_intermediate_directory_is_not_granted_whole() {
        for complete in ["/downloads", "/downloads/intermediate"] {
            let rules = path_rules(
                &ConfinementInputs {
                    job_dirs: vec![
                        complete.into(),
                        "/downloads/intermediate/job-7".into(),
                        "/downloads/show".into(),
                    ],
                    complete_dir: Some(complete.into()),
                    intermediate_dir: Some("/downloads/intermediate".into()),
                    download_roots: vec!["/downloads".into(), "/downloads/intermediate".into()],
                    ..inputs()
                },
                &as_given,
            );
            assert!(rules.writes(Path::new("/downloads/intermediate/job-7")));
            assert!(rules.writes(Path::new("/downloads/show")));
            assert!(!grants(&rules, "/downloads/intermediate/job-8"));
            assert!(!grants(&rules, "/downloads/other"));
        }
    }

    #[test]
    fn a_program_folder_that_holds_home_is_not_granted() {
        for (app_dir, granted) in [
            ("/account/user", false),
            ("/account", false),
            ("/account/user/weaver", true),
        ] {
            let rules = path_rules(
                &ConfinementInputs {
                    app_dir: Some(app_dir.into()),
                    ..inputs()
                },
                &as_given,
            );
            assert_eq!(rules.read_exec.contains(&app_dir.into()), granted);
            assert!(!grants(&rules, "/account/user/.ssh/id"));
        }
    }

    #[test]
    fn an_interpreter_elsewhere_brings_its_directory_and_the_one_above() {
        let resolve = |path: &Path| match path.to_str() {
            Some("/shims/python3") => PathBuf::from("/srv/python/bin/python3.14"),
            _ => path.to_path_buf(),
        };
        let rules = path_rules(
            &ConfinementInputs {
                program: "/shims/python3".into(),
                ..inputs()
            },
            &resolve,
        );
        assert!(rules.read_exec.contains(&"/srv/python/bin".into()));
        assert!(rules.read_exec.contains(&"/srv/python".into()));
        // So does the link it was named by.
        assert!(rules.read_exec.contains(&"/shims".into()));
        assert!(!grants(&rules, "/srv/other"));
    }

    // Its interpreter is a link to the system's, and its packages are beside
    // the link.
    #[test]
    fn a_virtual_environment_is_read_though_its_interpreter_is_the_systems() {
        let resolve = |path: &Path| match path.to_str() {
            Some("/srv/venv/bin/python3") => PathBuf::from("/usr/bin/python3.12"),
            Some("/account/user/bin/python3") => PathBuf::from("/usr/bin/python3.12"),
            _ => path.to_path_buf(),
        };
        let rules = |program: &str| {
            path_rules(
                &ConfinementInputs {
                    program: program.into(),
                    ..inputs()
                },
                &resolve,
            )
        };
        let venv = rules("/srv/venv/bin/python3");
        assert!(venv.read_exec.contains(&"/srv/venv/bin".into()));
        assert!(venv.read_exec.contains(&"/srv/venv".into()));
        assert!(!grants(&venv, "/srv/other"));
        assert!(!venv.writes(Path::new("/srv/venv")));
        let in_home = rules("/account/user/bin/python3");
        assert!(in_home.read_exec.contains(&"/account/user/bin".into()));
        assert!(!grants(&in_home, "/account/user/.ssh/id"));
    }

    #[test]
    fn an_interpreter_in_home_does_not_bring_home() {
        let rules = path_rules(
            &ConfinementInputs {
                program: "/account/user/bin/python3".into(),
                ..inputs()
            },
            &as_given,
        );
        assert!(rules.read_exec.contains(&"/account/user/bin".into()));
        assert!(!grants(&rules, "/account/user/.ssh/id"));
    }

    #[test]
    fn a_bare_command_is_found_on_the_search_path() {
        let directory = tempfile::tempdir().unwrap();
        let empty = directory.path().join("empty");
        let bin = directory.path().join("bin");
        std::fs::create_dir_all(&empty).unwrap();
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::write(bin.join("python3"), "").unwrap();
        let search = std::env::join_paths([&empty, &bin]).unwrap();
        assert_eq!(
            locate_program(Path::new("python3"), Some(&search)),
            bin.join("python3")
        );
        assert_eq!(
            locate_program(Path::new("absent"), Some(&search)),
            PathBuf::from("absent")
        );
        assert_eq!(
            locate_program(&bin.join("python3"), None),
            bin.join("python3")
        );
    }

    #[test]
    fn operator_paths_are_bounded_absolute_and_never_hold_the_state() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("weaver/data");
        let config = root.path().join("weaver/config");
        let library = root.path().join("library");
        for directory in [&data, &config, &library] {
            std::fs::create_dir_all(directory).unwrap();
        }
        let state = [data.clone(), config.clone()];
        let text = |path: &Path| path.to_str().unwrap().to_owned();
        let check = |paths: Vec<String>| validate_operator_paths(paths, &state);

        assert_eq!(
            check(vec![
                text(&library),
                format!("{}{}", text(&library), std::path::MAIN_SEPARATOR),
            ]),
            Ok(vec![library.clone()])
        );
        for inside in [data.join("shared"), config.join("scripts/logs")] {
            assert_eq!(
                check(vec![text(&inside)]),
                Err(ConfinementPathError::InsideState)
            );
        }
        assert_eq!(
            check(vec!["library".into()]),
            Err(ConfinementPathError::NotAbsolute)
        );
        assert_eq!(
            check(vec![String::new()]),
            Err(ConfinementPathError::NotAbsolute)
        );
        assert_eq!(
            check(vec![text(&library.join("..").join("weaver"))]),
            Err(ConfinementPathError::NotAbsolute)
        );
        for holder in [&data, &config, &root.path().join("weaver")] {
            assert_eq!(
                check(vec![text(holder)]),
                Err(ConfinementPathError::HoldsState)
            );
        }
        assert_eq!(
            check(vec![text(&library); MAX_CONFINEMENT_PATHS + 1]),
            Err(ConfinementPathError::TooMany)
        );
        assert_eq!(
            check(vec![text(
                &library.join("a".repeat(MAX_CONFINEMENT_PATH_BYTES))
            )]),
            Err(ConfinementPathError::TooLong)
        );
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn only_linux_confines() {
        assert_eq!(
            apply(&PathRules::default()),
            Confinement::Unconfined(UnconfinedCause::NotLinux)
        );
    }
}
