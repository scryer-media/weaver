// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use tokio::sync::watch;
use weaver_server_base::runtime::panic_trap::spawn_blocking;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;
use weaver_server_postproc::post_processing::database::PostprocDatabase;
use weaver_server_postproc::post_processing::runner::{ManagedGo, ManagedInterpreters};
use weaver_server_settings::settings::persistence::SettingsPersistenceQueries;
use weaver_server_settings::settings::queries::SettingsQueries;

use crate::error::{InstallError, ListingError, RuntimeRefusal};
use crate::install::{Home, delete, install};
use crate::listing::{Release, releases};
use crate::model::{Line, Platform, Runtime, UpdateKind, Version, update_kind};
use crate::source::Source;

// Which toolchains the operator has Weaver keep current. Off until set.
pub trait AutoUpdateSettings: Send + Sync + 'static {
    fn auto_update(&self, runtime: Runtime) -> Result<bool, StateError>;
    fn set_auto_update(&self, runtime: Runtime, enabled: bool) -> Result<(), StateError>;
}

fn auto_update_key(runtime: Runtime) -> &'static str {
    match runtime {
        Runtime::Python => "script_runtimes.python.auto_update.v1",
        Runtime::Go => "script_runtimes.go.auto_update.v1",
    }
}

impl AutoUpdateSettings for Database {
    fn auto_update(&self, runtime: Runtime) -> Result<bool, StateError> {
        let stored = self.get_setting(auto_update_key(runtime))?;
        Ok(stored
            .and_then(|stored| stored.parse().ok())
            .unwrap_or(false))
    }

    fn set_auto_update(&self, runtime: Runtime, enabled: bool) -> Result<(), StateError> {
        self.set_setting(auto_update_key(runtime), &enabled.to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeState {
    // Not in a Linux container.
    Unsupported,
    // No build for this machine.
    Unavailable,
    NotInstalled,
    // `total` is 0 until the download states it.
    Installing { received: u64, total: u64 },
    Installed { version: Version },
    // The last install or upgrade. A toolchain installed before it still is.
    Failed(InstallError),
}

// Where the line of the installed version stands with its publisher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineStatus {
    // No listing has been read yet.
    Unchecked,
    Listed,
    // The last listing had later lines only, so no safe update comes.
    NoLongerListed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeStatus {
    pub runtime: Runtime,
    pub state: RuntimeState,
    // The version scripts run on, whatever an install is doing.
    pub installed: Option<Version>,
    // Of the installed version; none without one.
    pub line: Option<LineStatus>,
    pub auto_update: bool,
    // The newest version of the installed line, when newer.
    pub available_safe: Option<Version>,
    // The newest version of a later line.
    pub available_unsafe: Option<Version>,
    // The newest version of each line the last listing offered, newest first.
    pub offered: Vec<Version>,
    // Whether its publisher is being asked now.
    pub checking: bool,
    pub checked_at: Option<SystemTime>,
    pub check_error: Option<ListingError>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Activity {
    #[default]
    Idle,
    Installing {
        received: u64,
        total: u64,
    },
    Removing,
    Failed(InstallError),
}

impl Activity {
    fn busy(self) -> bool {
        match self {
            Self::Installing { .. } | Self::Removing => true,
            Self::Idle | Self::Failed(_) => false,
        }
    }
}

#[derive(Debug, Default)]
struct Entry {
    installed: Option<Version>,
    activity: Activity,
    auto_update: bool,
    // What the last check that was answered listed.
    releases: Vec<Release>,
    checking: bool,
    checked_at: Option<SystemTime>,
    check_error: Option<ListingError>,
}

impl Entry {
    fn available(&self, kind: UpdateKind) -> Option<&Release> {
        let installed = self.installed?;
        self.releases
            .iter()
            .filter(|release| update_kind(installed, release.version) == kind)
            .max_by_key(|release| release.version)
    }

    fn lists(&self, line: Line) -> bool {
        self.releases
            .iter()
            .any(|release| release.version.line() == line)
    }

    fn line_status(&self) -> Option<LineStatus> {
        let installed = self.installed?;
        Some(if self.releases.is_empty() {
            LineStatus::Unchecked
        } else if self.lists(installed.line()) {
            LineStatus::Listed
        } else {
            LineStatus::NoLongerListed
        })
    }

    fn checked(&mut self, answer: &Result<Vec<Release>, ListingError>) {
        self.checked_at = Some(SystemTime::now());
        match answer {
            Ok(releases) => {
                self.releases.clone_from(releases);
                self.check_error = None;
            }
            Err(error) => self.check_error = Some(*error),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct Entries {
    python: Entry,
    go: Entry,
}

impl Entries {
    fn of(&self, runtime: Runtime) -> &Entry {
        match runtime {
            Runtime::Python => &self.python,
            Runtime::Go => &self.go,
        }
    }

    fn of_mut(&mut self, runtime: Runtime) -> &mut Entry {
        match runtime {
            Runtime::Python => &mut self.python,
            Runtime::Go => &mut self.go,
        }
    }
}

// The newest of `releases`, which run from the oldest line to the newest, or
// that of `line`.
fn pick(mut releases: Vec<Release>, line: Option<Line>) -> Result<Release, ListingError> {
    match line {
        None => releases.pop().ok_or(ListingError::NoRelease),
        Some(line) => releases
            .into_iter()
            .find(|release| release.version.line() == line)
            .ok_or(ListingError::LineNotListed(line)),
    }
}

// The toolchains, what is being done to them, and what the last check found.
// Clones share one state.
#[derive(Clone)]
pub struct ScriptRuntimes {
    inner: Arc<Inner>,
}

struct Inner {
    home: Home,
    platform: Platform,
    source: Arc<dyn Source>,
    settings: Arc<dyn AutoUpdateSettings>,
    entries: watch::Sender<Entries>,
}

impl ScriptRuntimes {
    // Reads what is installed from disk, and deletes in the background what
    // an earlier run left over: the versions no longer in use among it, which
    // no script of this run has started on.
    pub fn open(
        data_dir: &Path,
        platform: Platform,
        source: Arc<dyn Source>,
        settings: Arc<dyn AutoUpdateSettings>,
    ) -> Result<Self, StateError> {
        let home = Home::new(data_dir);
        let mut entries = Entries::default();
        let mut leftovers = Vec::new();
        for runtime in Runtime::ALL {
            entries.of_mut(runtime).auto_update = settings.auto_update(runtime)?;
            if !matches!(platform, Platform::Linux(..)) {
                continue;
            }
            // A folder that could not be read is left as it is.
            let read = home.installed(runtime).and_then(|installed| {
                entries.of_mut(runtime).installed = installed;
                home.retire(runtime, installed)
            });
            match read {
                Ok(paths) => leftovers.extend(paths),
                Err(error) => tracing::warn!(
                    runtime = runtime.dir_name(),
                    %error,
                    "could not read the installed script toolchains"
                ),
            }
        }
        if !leftovers.is_empty() {
            spawn_blocking(move || delete(&leftovers));
        }
        Ok(Self {
            inner: Arc::new(Inner {
                home,
                platform,
                source,
                settings,
                entries: watch::Sender::new(entries),
            }),
        })
    }

    pub fn states(&self) -> [RuntimeStatus; 2] {
        let entries = self.inner.entries.borrow();
        Runtime::ALL.map(|runtime| self.status_of(runtime, entries.of(runtime)))
    }

    fn status_of(&self, runtime: Runtime, entry: &Entry) -> RuntimeStatus {
        let state = match (self.build(runtime), entry.activity, entry.installed) {
            (Err(RuntimeRefusal::Unsupported | RuntimeRefusal::NotInContainer), _, _) => {
                RuntimeState::Unsupported
            }
            (Err(_), _, _) => RuntimeState::Unavailable,
            (Ok(_), Activity::Installing { received, total }, _) => {
                RuntimeState::Installing { received, total }
            }
            (Ok(_), Activity::Failed(error), _) => RuntimeState::Failed(error),
            (Ok(_), Activity::Idle | Activity::Removing, Some(version)) => {
                RuntimeState::Installed { version }
            }
            (Ok(_), Activity::Idle | Activity::Removing, None) => RuntimeState::NotInstalled,
        };
        let available = |kind| entry.available(kind).map(|release| release.version);
        RuntimeStatus {
            runtime,
            state,
            installed: entry.installed,
            line: entry.line_status(),
            auto_update: entry.auto_update,
            available_safe: available(UpdateKind::Safe),
            available_unsafe: available(UpdateKind::Unsafe),
            offered: entry
                .releases
                .iter()
                .rev()
                .map(|release| release.version)
                .collect(),
            checking: entry.checking,
            checked_at: entry.checked_at,
            check_error: entry.check_error,
        }
    }

    // The publisher's name for the build of `runtime` that runs here.
    fn build(&self, runtime: Runtime) -> Result<&'static str, RuntimeRefusal> {
        match self.inner.platform {
            Platform::NotLinux => Err(RuntimeRefusal::Unsupported),
            Platform::NotContainer => Err(RuntimeRefusal::NotInContainer),
            Platform::OtherLinux => Err(RuntimeRefusal::Unavailable),
            Platform::Linux(arch, libc) => runtime
                .build_for(arch, libc)
                .ok_or(RuntimeRefusal::Unavailable),
        }
    }

    // The folder of the installed version.
    fn installed_dir(&self, runtime: Runtime) -> Option<PathBuf> {
        let version = self.inner.entries.borrow().of(runtime).installed?;
        Some(self.inner.home.version_dir(runtime, version))
    }

    pub fn interpreter(&self, runtime: Runtime) -> Option<PathBuf> {
        self.installed_dir(runtime)
            .map(|dir| runtime.interpreter_in(&dir))
    }

    fn update<T>(&self, runtime: Runtime, change: impl FnOnce(&mut Entry) -> T) -> T {
        let mut changed = None;
        self.inner
            .entries
            .send_modify(|entries| changed = Some(change(entries.of_mut(runtime))));
        changed.expect("the change ran")
    }

    // Starts installing the newest stable version, of `line` when one is
    // named, and returns at once. The listing is asked for anew.
    pub fn install(&self, runtime: Runtime, line: Option<Line>) -> Result<(), RuntimeRefusal> {
        let build = self.build(runtime)?;
        self.update(runtime, |entry| {
            if entry.activity.busy() {
                return Err(RuntimeRefusal::Busy);
            }
            if entry.installed.is_some() {
                return Err(RuntimeRefusal::AlreadyInstalled);
            }
            if let Some(line) = line
                && !entry.releases.is_empty()
                && !entry.lists(line)
            {
                return Err(RuntimeRefusal::LineNotOffered(line));
            }
            entry.activity = Activity::Installing {
                received: 0,
                total: 0,
            };
            Ok(())
        })?;
        let service = self.clone();
        tokio::spawn(async move {
            let answer = releases(service.inner.source.as_ref(), runtime, build).await;
            service.update(runtime, |entry| entry.checked(&answer));
            let chosen = answer.and_then(|releases| pick(releases, line));
            match chosen {
                Ok(release) => service.run_install(runtime, release).await,
                Err(error) => service.finish(runtime, Err(error.into())),
            }
        });
        Ok(())
    }

    // Starts installing `version` beside the one in use, and returns at once.
    // Only a version the last check reported is taken.
    pub fn upgrade(&self, runtime: Runtime, version: Version) -> Result<(), RuntimeRefusal> {
        self.build(runtime)?;
        self.start_update(runtime, |entry| {
            [UpdateKind::Safe, UpdateKind::Unsafe]
                .into_iter()
                .filter_map(|kind| entry.available(kind))
                .find(|release| release.version == version)
                .cloned()
                .ok_or(RuntimeRefusal::NotReported(version))
        })
    }

    fn start_update(
        &self,
        runtime: Runtime,
        choose: impl FnOnce(&Entry) -> Result<Release, RuntimeRefusal>,
    ) -> Result<(), RuntimeRefusal> {
        let release = self.update(runtime, |entry| {
            if entry.activity.busy() {
                return Err(RuntimeRefusal::Busy);
            }
            if entry.installed.is_none() {
                return Err(RuntimeRefusal::NotInstalled);
            }
            let release = choose(entry)?;
            entry.activity = Activity::Installing {
                received: 0,
                total: release.size.unwrap_or(0),
            };
            Ok(release)
        })?;
        let service = self.clone();
        tokio::spawn(async move { service.run_install(runtime, release).await });
        Ok(())
    }

    // Starts the safe update last reported, when the operator asked for that
    // and nothing else is being done.
    fn start_auto_update(&self, runtime: Runtime) {
        let wanted = {
            let entries = self.inner.entries.borrow();
            let entry = entries.of(runtime);
            entry
                .auto_update
                .then(|| entry.available(UpdateKind::Safe).cloned())
                .flatten()
        };
        let Some(release) = wanted else { return };
        let version = release.version;
        // A refusal is something else being done, or a removal since.
        if self.start_update(runtime, |_| Ok(release)).is_ok() {
            tracing::info!(runtime = runtime.dir_name(), %version, "updating a script toolchain");
        }
    }

    async fn run_install(&self, runtime: Runtime, release: Release) {
        let progress = |received, total| {
            self.update(runtime, |entry| {
                entry.activity = Activity::Installing { received, total };
            });
        };
        let outcome = install(
            &self.inner.home,
            self.inner.source.as_ref(),
            runtime,
            &release,
            &progress,
        )
        .await;
        if outcome.is_err() {
            self.reread(runtime).await;
        }
        self.finish(runtime, outcome.map(|()| release.version));
    }

    // Has memory agree with the disk after a step that failed: the version in
    // use may have changed before it did. What cannot be read stays as it was.
    async fn reread(&self, runtime: Runtime) {
        let home = self.inner.home.clone();
        let read = spawn_blocking(move || home.installed(runtime))
            .await
            .unwrap_or(Err(io::ErrorKind::Other.into()));
        match read {
            Ok(installed) => self.update(runtime, |entry| entry.installed = installed),
            Err(error) => tracing::warn!(
                runtime = runtime.dir_name(),
                %error,
                "could not read the installed script toolchain"
            ),
        }
    }

    fn finish(&self, runtime: Runtime, outcome: Result<Version, InstallError>) {
        match &outcome {
            Ok(version) => {
                tracing::info!(runtime = runtime.dir_name(), %version, "installed a script toolchain");
            }
            Err(error) => {
                tracing::warn!(runtime = runtime.dir_name(), %error, "could not install a script toolchain");
            }
        }
        self.update(runtime, |entry| match outcome {
            Ok(version) => {
                entry.installed = Some(version);
                entry.activity = Activity::Idle;
            }
            Err(error) => entry.activity = Activity::Failed(error),
        });
    }

    // Takes `runtime` out of use. Its files stay until the next start: a
    // script may be running on them.
    pub async fn remove(&self, runtime: Runtime) -> Result<(), RuntimeRefusal> {
        self.build(runtime)?;
        let before = self.update(runtime, |entry| {
            if entry.activity.busy() {
                return Err(RuntimeRefusal::Busy);
            }
            if entry.installed.is_none() {
                return Err(RuntimeRefusal::NotInstalled);
            }
            Ok(std::mem::replace(&mut entry.activity, Activity::Removing))
        })?;
        // Seen through whether or not the caller waits.
        let service = self.clone();
        let removal = tokio::spawn(async move {
            let home = service.inner.home.clone();
            let taken = spawn_blocking(move || home.take_out(runtime))
                .await
                .unwrap_or(Err(io::ErrorKind::Other.into()));
            if taken.is_err() {
                service.reread(runtime).await;
            }
            service.update(runtime, |entry| match &taken {
                Ok(()) => {
                    entry.installed = None;
                    entry.activity = Activity::Idle;
                }
                Err(_) => entry.activity = before,
            });
            taken
        });
        removal
            .await
            .unwrap_or(Err(io::ErrorKind::Other.into()))
            .map_err(|error| RuntimeRefusal::Disk(error.kind()))
    }

    // Saves whether Weaver keeps `runtime` current. Turned on with a safe
    // update already reported, it starts at once.
    pub async fn set_auto_update(
        &self,
        runtime: Runtime,
        enabled: bool,
    ) -> Result<(), RuntimeRefusal> {
        self.build(runtime)?;
        let settings = self.inner.settings.clone();
        spawn_blocking(move || settings.set_auto_update(runtime, enabled))
            .await
            .map_err(|_| RuntimeRefusal::Disk(io::ErrorKind::Other))??;
        self.update(runtime, |entry| entry.auto_update = enabled);
        self.start_auto_update(runtime);
        Ok(())
    }

    // Asks each installed toolchain's publisher for its versions, and starts
    // the safe updates the operator asked for. Asks nobody when nothing is
    // installed.
    pub async fn check(&self) {
        for (runtime, build) in self.begin_checks() {
            self.run_check(runtime, build).await;
        }
    }

    // Starts a check and returns at once: of `runtime`, installed or not,
    // or of all that are installed.
    pub fn request_check(&self, runtime: Option<Runtime>) -> Result<(), RuntimeRefusal> {
        let begun = match runtime {
            Some(runtime) => {
                let build = self.build(runtime)?;
                if self.begin_check(runtime) {
                    vec![(runtime, build)]
                } else {
                    Vec::new()
                }
            }
            None => self.begin_checks(),
        };
        let service = self.clone();
        tokio::spawn(async move {
            for (runtime, build) in begun {
                service.run_check(runtime, build).await;
            }
        });
        Ok(())
    }

    // The installed toolchains the caller is to check.
    fn begin_checks(&self) -> Vec<(Runtime, &'static str)> {
        Runtime::ALL
            .into_iter()
            .filter(|runtime| self.inner.entries.borrow().of(*runtime).installed.is_some())
            .filter_map(|runtime| Some((runtime, self.build(runtime).ok()?)))
            .filter(|(runtime, _)| self.begin_check(*runtime))
            .collect()
    }

    // Whether the check is the caller's to run: one runs at a time.
    fn begin_check(&self, runtime: Runtime) -> bool {
        self.update(runtime, |entry| {
            !std::mem::replace(&mut entry.checking, true)
        })
    }

    async fn run_check(&self, runtime: Runtime, build: &'static str) {
        let answer = releases(self.inner.source.as_ref(), runtime, build).await;
        if let Err(error) = &answer {
            tracing::warn!(runtime = runtime.dir_name(), %error, "could not check a script toolchain for updates");
        }
        self.update(runtime, |entry| {
            entry.checking = false;
            entry.checked(&answer);
        });
        self.start_auto_update(runtime);
    }

    // Scripts started for `db` run on these toolchains from here on.
    pub fn serve_scripts(&self, db: &impl PostprocDatabase) {
        db.script_runtime()
            .set_managed_interpreters(Arc::new(self.clone()));
    }

    // Wakes on every change of any toolchain's state.
    #[cfg(test)]
    pub(crate) fn watch(&self) -> watch::Receiver<Entries> {
        self.inner.entries.subscribe()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn checked(&self, runtime: Runtime) -> RuntimeStatus {
        let mut entries = self.inner.entries.subscribe();
        let entries = entries
            .wait_for(|entries| !entries.of(runtime).checking)
            .await
            .expect("the service is held");
        self.status_of(runtime, entries.of(runtime))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn settled(&self, runtime: Runtime) -> RuntimeStatus {
        let mut entries = self.inner.entries.subscribe();
        let entries = entries
            .wait_for(|entries| !entries.of(runtime).activity.busy())
            .await
            .expect("the service is held");
        self.status_of(runtime, entries.of(runtime))
    }
}

impl ManagedInterpreters for ScriptRuntimes {
    fn python(&self) -> Option<PathBuf> {
        self.interpreter(Runtime::Python)
    }

    fn go(&self) -> Option<ManagedGo> {
        let root = self.installed_dir(Runtime::Go)?;
        Some(ManagedGo {
            program: Runtime::Go.interpreter_in(&root),
            root,
        })
    }
}
