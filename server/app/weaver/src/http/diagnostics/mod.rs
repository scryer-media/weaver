// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The admin-only diagnostics package endpoint.
//
// One request produces one `weaver-diagnostics-<timestamp>.tar.zst` holding
// everything a stall investigation asks for: two Prometheus samples ten
// seconds apart, the GraphQL surfaces a maintainer would otherwise ask the
// reporter to paste one at a time, the real log files, the redacted
// configuration, and the pipeline internals that are reachable from nowhere
// else.
//
// Three rules govern everything here:
//
// 1. **No credential leaves the host.** Every GraphQL payload passes through
//    [`redact`], every configuration file is parsed and re-serialized with its
//    secrets removed, and a configuration file that cannot be parsed is left
//    out rather than copied verbatim.
// 2. **No name leaves the host.** The package is attached to public bug
//    reports, so nothing in it may identify the operator, their machine, their
//    providers or what they downloaded. Every component, the logs included,
//    passes through one table of [`sanitize`] stand-ins on its way into the
//    archive: a provider, a proxy, an egress, a schedule, a job, its files,
//    its category and metadata, a directory and the host each become one
//    stable stand-in that is the same in every file, so a maintainer can still
//    follow one job from the queue through the logs. Sizes, counts, timings,
//    ports, states, error kinds and versions are left as they are, because
//    they identify nobody. The manifest records how many stand-ins the
//    package allocated, so a reader knows the names are not real, and how
//    many finished jobs the history holds: names are read for the 2,000 most
//    recent. The table is read while the rest is collected, step by step,
//    each page of names kept as it is read, so a step that fails or a read
//    that runs out of time costs only the names it did not reach. Memory
//    covers those: the queue's shared rows name the jobs, the loaded
//    configuration the servers and categories. Whatever the table still did
//    not read is guarded: a line or value that names a job not read whole, or
//    holds a dotted name the table does not hold, is left out in place, and
//    its file says how many. The manifest lists every step of the read.
//    There is no way to turn this off. The one file that skips the pass is
//    `nzb-reports.json`: the support reports in it are built from fixed
//    names and generated tokens only, and join the package as written.
// 3. **A failed component never fails the package.** Each piece records
//    either its bytes or its error, and the error is written into the manifest.
//    A report that is missing one section is still a report; a 500 is not.

mod archive;
mod bounded;
mod database_facts;
mod graphql;
mod names_cache;
mod nzb_reports;
mod pipeline_internals;
mod redact;
mod sanitize;
mod section;
mod stored_read;

pub(crate) use self::section::{
    DiagnosticsSection, DiagnosticsSources, MetricsRender, SectionRead, SectionValue,
};

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{ConnectInfo, Extension};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use weaver_server_api::WeaverSchema;
use weaver_server_core::closed_words::{closed_words, serialize_as_word};
use weaver_server_core::date_text::{Fraction, UtcMark, rfc3339};
use weaver_server_core::operations::disk::{OnDemandSpace, Reach, StorageCapacity};
use weaver_server_core::settings::model::SharedConfig;
use weaver_server_core::{Database, SchedulerHandle};
use weaver_server_disk::store::{Disk, DiskError, Location, OpenMode};

use self::archive::Component;
use self::graphql::SchemaShape;
use self::redact::{is_sensitive_json_key, redact_json};

// Gap between the two Prometheus samples. Long enough for a rate to be
// meaningful, short enough that the browser request does not look hung.
const METRICS_SAMPLE_GAP: Duration = Duration::from_secs(10);

// Per-file ceiling on copied log text. The tail is what matters, so an
// oversized log contributes its last 32 MiB.
const MAX_LOG_BYTES: u64 = 32 * 1024 * 1024;

// Ceiling on a single copied configuration file. A config this large is not a
// config, and reading it into memory to redact it should stay bounded.
const MAX_CONFIG_BYTES: u64 = 4 * 1024 * 1024;

// How long the stand-in table may take to read, from the start of the
// collection, which it runs beside. It reads every table source, the NZB of
// every job named in the package among them; the bound is the one the
// support reports already give their NZB reads. A read still running then
// stops after its statement and leaves every page it read.
const STORED_NAMES_WAIT: Duration = nzb_reports::REPORT_BUDGET;

// How long the GraphQL root fields may take together. They run at once, so
// this is spent once. A busy instance with thousands of jobs answers the
// queue snapshot in many seconds while nothing is stalled, and the package
// is worth little without it, so the wait is the long one, not the short
// wait a single pragma gets.
const GRAPHQL_WAIT: Duration = nzb_reports::REPORT_BUDGET;

// Arguments for the two bounded root fields. The ring buffer holds far fewer
// lines than the service-log limit, so that one asks for all of them; the job
// limit is a real ceiling on a very long history.
const SERVICE_LOG_ARGUMENTS: &str = "limit: 100000";
const JOBS_ARGUMENTS: &str = "limit: 2000";

closed_words! {
    // The folders `host.json` reports.
    HostFolder {
        Data => "data",
        Intermediate => "intermediate",
        Complete => "complete",
    }
}

closed_words! {
    // Why a folder's figures may be another disk's.
    HostCaveat {
        DockerDesktop => "docker_desktop_file_share",
    }
}

serialize_as_word!(HostFolder);
serialize_as_word!(HostCaveat);

// Per-directory host facts.
#[derive(Debug, Serialize)]
struct HostStorage {
    role: HostFolder,
    path: String,
    storage_class: Option<String>,
    filesystem: Option<String>,
    total_bytes: Option<u64>,
    used_bytes: Option<u64>,
    free_bytes: Option<u64>,
    // Why the three figures above may be another disk's, when the disk
    // owner can tell.
    capacity_caveat: Option<HostCaveat>,
    error: Option<String>,
}

// `host.json`: the facts about the machine that the rest of the package is
// only meaningful against.
#[derive(Debug, Serialize)]
struct HostFacts {
    operating_system: &'static str,
    architecture: &'static str,
    deployment: String,
    physical_cores: usize,
    logical_cores: usize,
    cpu_cgroup_limit: Option<f64>,
    memory_total_bytes: u64,
    memory_available_bytes: u64,
    memory_cgroup_limit_bytes: Option<u64>,
    #[cfg(target_os = "linux")]
    send_buffer_limits: SendBufferLimits,
    storage: Vec<HostStorage>,
}

// What the kernel holds a TCP socket's send buffer to.
#[cfg(target_os = "linux")]
#[derive(Debug, Serialize)]
struct SendBufferLimits {
    // `net.core.wmem_max`: the most a socket gets of a size it asks for.
    wmem_max: KernelSizes,
    // `net.ipv4.tcp_wmem`: the least, the first and the most a socket holds
    // that asks for no size.
    tcp_wmem: KernelSizes,
}

#[cfg(target_os = "linux")]
impl SendBufferLimits {
    fn read() -> Self {
        Self {
            wmem_max: KernelSizes::read("/proc/sys/net/core/wmem_max"),
            tcp_wmem: KernelSizes::read("/proc/sys/net/ipv4/tcp_wmem"),
        }
    }
}

// The byte counts one kernel setting holds, or that this process could not
// read them.
#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum KernelSizes {
    Read { bytes: Vec<u64> },
    NotReadable,
}

#[cfg(target_os = "linux")]
impl KernelSizes {
    fn read(path: &str) -> Self {
        Disk::local()
            .read_to_string_blocking(&Location::local(path))
            .map_or(Self::NotReadable, |text| Self::parse(&text))
    }

    fn parse(text: &str) -> Self {
        let sizes: Result<Vec<u64>, _> = text.split_ascii_whitespace().map(str::parse).collect();
        match sizes {
            Ok(bytes) if !bytes.is_empty() => Self::Read { bytes },
            Ok(_) | Err(_) => Self::NotReadable,
        }
    }
}

// The caller a package is built for, or the coded refusal: a package holds
// the whole server's state, so only an administrator may take one.
pub(super) async fn admin_caller(
    request_auth: &super::RequestAuthContext,
    peer: Option<SocketAddr>,
    headers: &HeaderMap,
) -> Result<super::auth::ResolvedCaller, Box<Response>> {
    let caller = super::auth::resolve_caller(
        &request_auth.db,
        &request_auth.auth_cache,
        &request_auth.api_key_cache,
        request_auth.session_token.0.as_str(),
        &request_auth.security,
        super::auth::BrowserSessionPolicy::TrustedPeer(peer),
        headers,
    )
    .await
    .map_err(|status| super::refusal_response(super::Refused::Caller(status), headers))?;
    if !caller.scope.is_admin() {
        return Err(super::refusal_response(super::Refused::Scope, headers).into());
    }
    Ok(caller)
}

#[allow(
    clippy::too_many_arguments,
    reason = "axum extractors: each runtime surface the package collects arrives as its own layer"
)]
pub(super) async fn diagnostics_package_handler(
    Extension(schema): Extension<WeaverSchema>,
    Extension(handle): Extension<SchedulerHandle>,
    Extension(exporter): Extension<super::PrometheusMetricsExporter>,
    Extension(disk_space): Extension<Arc<StorageCapacity>>,
    Extension(http_metrics): Extension<super::HttpMetricsHandle>,
    Extension(config): Extension<SharedConfig>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
) -> Response {
    let caller = match admin_caller(
        &request_auth,
        peer.map(|Extension(ConnectInfo(peer))| peer),
        &headers,
    )
    .await
    {
        Ok(caller) => caller,
        Err(refusal) => return *refusal,
    };

    let generated_at_utc = rfc3339(jiff::Timestamp::now(), Fraction::Seconds, UtcMark::Z);
    let filename = archive::archive_filename(&generated_at_utc);

    let (components, sanitized) = collect_components(
        &schema,
        &handle,
        &exporter,
        &disk_space,
        &http_metrics,
        &config,
        &request_auth.db,
        caller,
    )
    .await;

    let archive = match archive::build_archive(
        components,
        env!("CARGO_PKG_VERSION"),
        &generated_at_utc,
        sanitized,
    ) {
        Ok(archive) => archive,
        Err(error) => {
            return super::status_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("failed to write diagnostics archive: {error}"),
            );
        }
    };

    (
        [
            (header::CONTENT_TYPE, "application/zstd".to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{filename}\""),
            ),
        ],
        Body::from(archive),
    )
        .into_response()
}

#[allow(
    clippy::too_many_arguments,
    reason = "one parameter per collected runtime surface; grouping them would only move the list"
)]
async fn collect_components(
    schema: &WeaverSchema,
    handle: &SchedulerHandle,
    exporter: &super::PrometheusMetricsExporter,
    disk_space: &Arc<StorageCapacity>,
    http_metrics: &super::HttpMetricsHandle,
    config: &SharedConfig,
    db: &Database,
    caller: super::auth::ResolvedCaller,
) -> (Vec<Component>, archive::ManifestSanitized) {
    let started = Instant::now();
    let mut components = Vec::new();

    // The table is read beside the collection, from its start, so the ten
    // seconds between the Prometheus samples are the read's too.
    let names = NameTableRead::start(handle, db);

    components.push(Component::text(
        "metrics-1.txt",
        exporter.render(disk_space, http_metrics).await,
    ));

    // The pipeline's turns are sampled from its stamp for as long as the rest
    // is collected, up to the second Prometheus sample.
    let gather = async {
        // These wait on the pipeline or the database only until their own short
        // deadlines, and together: a stall costs the package that wait once.
        let (graphql, pipeline, database) = tokio::join!(
            collect_graphql_components(schema, &caller),
            pipeline_internals::collect_pipeline_internals(handle),
            database_facts::collect_database_facts(db),
        );
        components.extend(graphql);
        components.extend(pipeline);
        components.extend(database);
        // The support reports name nothing to begin with, so they join the
        // package as their report code wrote them, after the stand-in pass.
        let nzb_reports = nzb_reports::collect_nzb_reports(db, handle).await;

        let dirs = ConfiguredDirs::current(config).await;
        components.push(collect_host(Some(disk_space.as_ref()), &dirs).await);
        components.push(router_events(
            &handle
                .proxy_runtime()
                .map(|runtime| runtime.network.i2p_events())
                .unwrap_or_default(),
        ));

        components.extend(collect_log_files().await);
        components.extend(collect_config_files(&dirs.data).await);

        // The second Prometheus sample is the last thing collected, so the gap
        // between the two is at least the configured one no matter how long the
        // rest of the collection took.
        let elapsed = started.elapsed();
        if let Some(remaining) = METRICS_SAMPLE_GAP.checked_sub(elapsed) {
            tokio::time::sleep(remaining).await;
        }
        (nzb_reports, dirs)
    };
    let ((nzb_reports, dirs), phases) = pipeline_internals::sample_turn_phases_while(
        |now| handle.pipeline_turn(now),
        pipeline_internals::PHASE_SAMPLE_EVERY,
        gather,
    )
    .await;
    components.push(phases.component());
    components.push(Component::text(
        "metrics-2.txt",
        exporter.render(disk_space, http_metrics).await,
    ));

    // Everything is collected; nothing leaves before the stand-ins replace
    // the names in it.
    let local = dirs.local_names(disk_space.volume_labels());
    let names = names.finish(handle, config).await;
    let (mut components, sanitized) = sanitize_components(components, names, local).await;
    components.push(nzb_reports);
    (components, sanitized)
}

// The stand-in table's read from the database, started beside a collection
// and finished once it is collected.
struct NameTableRead {
    read: Arc<stored_read::NameRead>,
    deadline: tokio::time::Instant,
    reader: tokio::task::JoinHandle<()>,
}

impl NameTableRead {
    // Takes the queue's names when it begins, so a job that leaves the
    // queue before its page is read is still known.
    fn start(handle: &SchedulerHandle, db: &Database) -> Self {
        let read = Arc::new(stored_read::NameRead::new().with_queue({
            let handle = handle.clone();
            move || handle.diagnostic_queue_names()
        }));
        let deadline = tokio::time::Instant::now() + STORED_NAMES_WAIT;
        let reader = {
            let db = db.clone();
            let read = read.clone();
            tokio::task::spawn_blocking(move || stored_read::read_stored_names(&db, &read))
        };
        Self {
            read,
            deadline,
            reader,
        }
    }

    // The read gets until its deadline; what it read by then is the table,
    // and memory covers the rest. A job that joined or left the queue
    // during the collection is not in the read: memory names it where it
    // can, and the guard covers it. A job in no list has no names in the
    // table, and every line naming it is left out.
    async fn finish(
        self,
        handle: &SchedulerHandle,
        config: &SharedConfig,
    ) -> stored_read::TableNames {
        let state = self.stored().await;
        let memory = stored_read::MemoryNames::current(handle, config).await;
        stored_read::TableNames::from_read(state, memory)
    }

    // What the read gathered by its deadline, before memory is merged in.
    async fn stored(self) -> stored_read::ReadState {
        let _ = tokio::time::timeout_at(self.deadline, self.reader).await;
        self.read.finish()
    }
}

// The stored names for one MCP diagnostics call: those `cache` keeps, read
// now when it holds none under their lifetime.
async fn cached_stored_names(
    cache: &names_cache::StoredNamesCache,
    handle: &SchedulerHandle,
    db: &Database,
) -> Arc<stored_read::ReadState> {
    cache
        .get(|| NameTableRead::start(handle, db).stored())
        .await
}

// The stand-in table over kept stored names, with the names in memory
// gathered now, once the call's collection is in, and merged over them.
async fn table_over(
    stored: &stored_read::ReadState,
    handle: &SchedulerHandle,
    config: &SharedConfig,
) -> stored_read::TableNames {
    let memory = stored_read::MemoryNames::current(handle, config).await;
    stored_read::TableNames::from_read(stored.clone(), memory)
}

// The configured directories, as the collection reads them.
#[derive(Clone)]
struct ConfiguredDirs {
    data: PathBuf,
    intermediate: Location,
    complete: Location,
    watch: Option<PathBuf>,
}

impl ConfiguredDirs {
    async fn current(config: &SharedConfig) -> Self {
        let config = config.read().await;
        Self {
            data: PathBuf::from(&config.data_dir),
            intermediate: Location::from_text(&config.intermediate_dir()),
            complete: Location::from_text(&config.complete_dir()),
            watch: config
                .watch_folder
                .path
                .as_deref()
                .filter(|path| !path.is_empty())
                .map(PathBuf::from),
        }
    }

    fn local_names(self, volumes: Vec<String>) -> sanitize::LocalNames {
        sanitize::LocalNames::current(
            self.data,
            PathBuf::from(self.intermediate.to_string()),
            PathBuf::from(self.complete.to_string()),
            self.watch,
            volumes,
        )
    }
}

// `host.json`. Each directory's space and storage class come from the disk
// owner, looked at together, each within the owner's time limit.
async fn collect_host(disk_space: Option<&StorageCapacity>, dirs: &ConfiguredDirs) -> Component {
    let host_dirs = (
        dirs.data.clone(),
        PathBuf::from(dirs.intermediate.to_string()),
        PathBuf::from(dirs.complete.to_string()),
    );
    let host_paths = [
        Location::local(&dirs.data),
        dirs.intermediate.clone(),
        dirs.complete.clone(),
    ];
    let host_asks = host_paths.clone().map(|dir| (dir, Reach::Exact));
    let (host_spaces, host_classes) = tokio::join!(
        StorageCapacity::spaces(disk_space, &host_asks),
        StorageCapacity::classifications(disk_space, &host_paths),
    );
    // From the disk owner's memory; no disk is looked at.
    let host_caveats = host_paths.each_ref().map(|path| {
        use weaver_server_core::operations::disk::HostShare;

        disk_space
            .and_then(|disk_space| disk_space.volume(path).host_share())
            .map(|share| match share {
                HostShare::DockerDesktop => HostCaveat::DockerDesktop,
            })
    });
    let host = tokio::task::spawn_blocking(move || {
        collect_host_facts(host_dirs, host_spaces, host_classes, host_caveats)
    })
    .await;
    match host {
        Ok(facts) => Component::json("host.json", &facts),
        Err(error) => Component::failed("host.json", error),
    }
}

// The one sanitizing pass over a collected package, with the table as far
// as it was read. Each component is sanitized on its own. A table that holds
// too much to build is built again from the host's own names alone, with
// every job under the guard; only when that cannot be built either is every
// component left out but those that name nothing by construction. The pass
// scans every byte, so it runs off the async runtime.
async fn sanitize_components(
    components: Vec<Component>,
    names: stored_read::TableNames,
    local: sanitize::LocalNames,
) -> (Vec<Component>, archive::ManifestSanitized) {
    let shells: Vec<Component> = components.iter().map(sanitize::shell_of).collect();
    let stored_read::TableNames {
        stored,
        guard,
        manifest: mut table,
        history_total,
    } = names;
    let schema_keys = SchemaShape::current().map_or_default(SchemaShape::field_names);
    // The manifest's step errors are database text, sanitized with the rest.
    let errors: Vec<String> = table
        .steps
        .iter()
        .map(|step| step.error.clone().unwrap_or_default())
        .collect();
    let fallback = local.clone();
    let pass = tokio::task::spawn_blocking(move || {
        let mut components = components;
        let mut errors = errors;
        let first = sanitize::sanitize_package(
            &mut components,
            &local,
            &stored,
            schema_keys.clone(),
            guard,
            &mut errors,
        );
        let error = match first {
            Ok(count) => return (components, count, errors, None),
            Err(error) => error,
        };
        let strict = sanitize::sanitize_package(
            &mut components,
            &local,
            &sanitize::StoredNames::default(),
            schema_keys,
            Some(sanitize::Guard { jobs: None }),
            &mut errors,
        );
        match strict {
            Ok(count) => (components, count, errors, Some(error)),
            Err(_) => (
                sanitize::left_out(&local, components, &error, None),
                sanitize::StandInCount::default(),
                Vec::new(),
                Some(error),
            ),
        }
    })
    .await;
    let (components, count, errors, built) = pass.unwrap_or_else(|error| {
        let reason = sanitize::TableUnbuilt::Task(error);
        (
            sanitize::left_out(&fallback, shells, &reason, None),
            sanitize::StandInCount::default(),
            Vec::new(),
            Some(reason),
        )
    });
    // A sentence the pass did not sanitize is not written.
    let mut errors = errors.into_iter();
    for step in &mut table.steps {
        let sanitized = errors.next();
        if step.error.is_some() {
            step.error = Some(
                sanitized
                    .unwrap_or_else(|| "the step failed; its error was not sanitized".to_string()),
            );
        }
    }
    if built.is_some() {
        table.complete = false;
        table.fallback = Some(
            "the table could not be built from what was read, so it was built from the \
             host's own names alone and every job was guarded"
                .to_string(),
        );
    }
    table.names_from_table = count.from_table as u64;
    table.names_from_fallback = count.from_fallback as u64;
    let sanitized = archive::ManifestSanitized {
        stand_ins: count.total() as u64,
        history_jobs_total: history_total,
        note: sanitize::SANITIZED_NOTE.to_string(),
        table,
    };
    (components, sanitized)
}

// Everything reachable over GraphQL, each root group in its own file.
//
// Every root field is executed as its own request. One combined query would be
// simpler, but the schema caps query complexity, and the whole point of a
// generated selection is that it grows: a shared budget would mean a new field
// on `Metrics` silently costing `queueSnapshot` its place in the package.
//
// Some fields read the database (the queue's duplicate summaries, the
// servers' TLS diagnostics, the schedules), so the fields run together and
// each waits only until one shared deadline.
async fn collect_graphql_components(
    schema: &WeaverSchema,
    caller: &super::auth::ResolvedCaller,
) -> Vec<Component> {
    let shape = match SchemaShape::current() {
        Ok(shape) => shape,
        Err(error) => {
            return GRAPHQL_COMPONENTS
                .iter()
                .map(|group| Component::failed(group.file, error))
                .collect();
        }
    };
    collect_graphql_within(
        GRAPHQL_COMPONENTS,
        tokio::time::Instant::now() + GRAPHQL_WAIT,
        |field, arguments| {
            graphql::run_root_field(
                schema,
                shape,
                caller.scope,
                caller.identity.clone(),
                field,
                arguments,
            )
        },
    )
    .await
}

async fn collect_graphql_within<Run, Fut>(
    groups: &[GraphqlComponent],
    deadline: tokio::time::Instant,
    run: Run,
) -> Vec<Component>
where
    Run: Fn(&'static str, Option<&'static str>) -> Fut,
    Fut: std::future::Future<Output = Result<(weaver_json::Value, Vec<String>), graphql::FieldFault>>,
{
    let fields: Vec<_> = groups
        .iter()
        .flat_map(|group| group.fields.iter())
        .map(|&(field, arguments)| bounded::within(deadline, run(field, arguments)))
        .collect();
    let mut answers = bounded::join_all(fields).await.into_iter();

    let mut components = Vec::new();
    for group in groups {
        let mut data = weaver_json::Map::new();
        let mut errors = Vec::new();
        let mut timed_out = Vec::new();
        for (field, _) in group.fields {
            match answers.next().expect("one answer per field") {
                Ok((value, field_errors)) => {
                    data.insert((*field).to_string(), value);
                    errors.extend(field_errors);
                }
                Err(refused @ bounded::ReadRefused::TimedOut) => {
                    errors.push(format!("`{field}`: {refused}"));
                    timed_out.push(*field);
                }
                Err(bounded::ReadRefused::Failed(fault)) => errors.push(fault.to_string()),
            }
        }

        let mut data = weaver_json::Value::Object(data);
        if group.redact {
            redact_json(&mut data, is_sensitive_json_key);
        }

        let empty = data.as_object().is_some_and(weaver_json::Map::is_empty);
        if !timed_out.is_empty() && (empty || group.file == SERVICE_LOG_FILE) {
            components.push(Component::failed_because(
                group.file,
                bounded::ComponentReason::TimedOut,
                errors.join("; "),
            ));
            continue;
        }
        if !timed_out.is_empty() {
            // Partial because a field did not answer in time: the file names
            // those fields, and the manifest records the file as timed out.
            components.push(Component::failed_because(
                group.file,
                bounded::ComponentReason::TimedOut,
                format!("{} did not answer in time", timed_out.join(", ")),
            ));
            components.push(Component::json(
                group.file,
                &weaver_json::json!({ "data": data, "errors": errors, "timed_out": timed_out }),
            ));
            continue;
        }
        components.push(if group.file == SERVICE_LOG_FILE {
            Component::text(group.file, service_log_text(&data))
        } else if empty {
            Component::failed(group.file, errors.join("; "))
        } else if errors.is_empty() {
            Component::json(group.file, &data)
        } else {
            // Partial data is worth keeping, but a reader has to be able to see
            // that it is partial.
            Component::json(
                group.file,
                &weaver_json::json!({ "data": data, "errors": errors }),
            )
        });
    }
    components
}

const SERVICE_LOG_FILE: &str = "service-log.txt";

// Each running router generation's last events, under its role, oldest
// first, one per line with its Unix time in milliseconds. An event names no
// router, destination or tunnel; the file is sanitized with the rest.
fn router_events(
    routers: &[(
        weaver_server_core::proxies::network_metrics::i2p::events::Role,
        Arc<weaver_server_core::proxies::network_metrics::i2p::events::Events>,
    )],
) -> Component {
    use std::fmt::Write as _;
    let mut text = String::new();
    for (role, events) in routers {
        let _ = writeln!(text, "# {role:?}");
        for (wall_ms, event) in events.recent() {
            let _ = writeln!(text, "{wall_ms} {event:?}");
        }
    }
    Component::text("i2p-router-events.txt", text)
}

// One output file and the root fields that fill it.
struct GraphqlComponent {
    file: &'static str,
    fields: &'static [(&'static str, Option<&'static str>)],
    redact: bool,
}

const GRAPHQL_COMPONENTS: &[GraphqlComponent] = &[
    GraphqlComponent {
        file: "system-info.json",
        fields: &[("systemInfo", None), ("version", None)],
        redact: true,
    },
    GraphqlComponent {
        file: "metrics.json",
        fields: &[("metrics", None), ("globalQueueState", None)],
        redact: true,
    },
    GraphqlComponent {
        file: "server-health.json",
        fields: &[("serverHealth", None)],
        redact: true,
    },
    GraphqlComponent {
        file: "i2p-router.json",
        fields: &[("i2pRouterStatus", None)],
        redact: true,
    },
    GraphqlComponent {
        file: "queue.json",
        fields: &[("queueSnapshot", None), ("jobs", Some(JOBS_ARGUMENTS))],
        redact: true,
    },
    GraphqlComponent {
        file: "servers.json",
        fields: &[("servers", None)],
        redact: true,
    },
    GraphqlComponent {
        file: "settings.json",
        fields: &[("settings", None)],
        redact: true,
    },
    GraphqlComponent {
        file: "schedules.json",
        fields: &[("schedules", None)],
        redact: true,
    },
    GraphqlComponent {
        file: "rules.json",
        fields: &[("rules", None)],
        redact: true,
    },
    GraphqlComponent {
        file: SERVICE_LOG_FILE,
        fields: &[("serviceLogs", Some(SERVICE_LOG_ARGUMENTS))],
        redact: false,
    },
];

// Flattens the `serviceLogs` payload into the plain text a reader wants.
fn service_log_text(data: &weaver_json::Value) -> String {
    let Some(lines) = data
        .get("serviceLogs")
        .and_then(|payload| payload.get("lines"))
        .and_then(weaver_json::Value::as_array)
    else {
        return String::new();
    };
    let mut text = String::new();
    for line in lines {
        if let Some(line) = line.as_str() {
            text.push_str(line);
            text.push('\n');
        }
    }
    text
}

// Host facts, including a storage classification per configured directory.
// Each directory's space and classification are the disk owner's answers,
// in `spaces` and `classes`, given in the order data, intermediate,
// complete. A classification that did not answer in time is left out.
fn collect_host_facts(
    dirs: (PathBuf, PathBuf, PathBuf),
    spaces: Vec<OnDemandSpace>,
    classes: Vec<
        Option<(
            weaver_server_core::runtime::system_profile::StorageKind,
            weaver_server_core::runtime::system_profile::FilesystemType,
        )>,
    >,
    caveats: [Option<HostCaveat>; 3],
) -> HostFacts {
    use weaver_server_core::runtime::{environment, system_probe};

    let (data_dir, intermediate_dir, complete_dir) = dirs;
    // CPU and memory only: storage comes from the disk owner.
    let (cpu, memory) = system_probe::detect_cpu_and_memory();
    let deployment = environment::detect_runtime_environment();

    let storage = [
        (HostFolder::Data, data_dir),
        (HostFolder::Intermediate, intermediate_dir),
        (HostFolder::Complete, complete_dir),
    ]
    .into_iter()
    .zip(spaces)
    .zip(classes)
    .zip(caveats)
    .map(|((((role, path), space), class), capacity_caveat)| {
        let mut entry = HostStorage {
            role,
            path: path.display().to_string(),
            storage_class: class
                .as_ref()
                .map(|(storage_class, _)| storage_class.profile_name().to_string()),
            filesystem: class
                .as_ref()
                .map(|(_, filesystem)| format!("{filesystem:?}")),
            total_bytes: None,
            used_bytes: None,
            free_bytes: None,
            capacity_caveat,
            error: None,
        };
        match space {
            OnDemandSpace::Read(space) => {
                entry.total_bytes = Some(space.total_bytes);
                entry.used_bytes = Some(space.used_bytes());
                entry.free_bytes = Some(space.available_bytes);
            }
            OnDemandSpace::Failed(error) => entry.error = Some(error.to_string()),
            OnDemandSpace::Lost(lost) => entry.error = Some(lost.to_string()),
            OnDemandSpace::TimedOut => {
                entry.error = Some("filesystem capacity did not answer in time".to_string());
            }
        }
        entry
    })
    .collect();

    HostFacts {
        operating_system: std::env::consts::OS,
        architecture: std::env::consts::ARCH,
        deployment: format!("{:?}", deployment.deployment),
        physical_cores: cpu.physical_cores,
        logical_cores: cpu.logical_cores,
        cpu_cgroup_limit: cpu.cgroup_limit,
        memory_total_bytes: memory.total_bytes,
        memory_available_bytes: memory.available_bytes,
        memory_cgroup_limit_bytes: memory.cgroup_limit,
        #[cfg(target_os = "linux")]
        send_buffer_limits: SendBufferLimits::read(),
        storage,
    }
}

// The rolling log files, as the running process resolved their location.
async fn collect_log_files() -> Vec<Component> {
    let paths = match tokio::task::spawn_blocking(
        weaver_server_core::runtime::log_buffer::existing_log_files,
    )
    .await
    {
        Ok(paths) => paths,
        Err(error) => {
            return vec![Component::failed(
                "weaver.log",
                format!("log discovery failed: {error}"),
            )];
        }
    };
    if paths.is_empty() {
        return vec![Component::failed(
            "weaver.log",
            "this process writes no log file, so none could be collected",
        )];
    }

    let mut components = Vec::new();
    for path in paths {
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| "weaver.log".to_string());
        let at = Location::local(path);
        // A rotated log is gzipped, and the tail of a gzip stream decompresses
        // to nothing. An oversized rotated file is therefore reported rather
        // than truncated into an unreadable member.
        if name.ends_with(".gz") {
            components.push(match Disk::local().stat(at.clone()).await {
                Ok(stat) if stat.len > MAX_LOG_BYTES => Component::failed(
                    name,
                    format!(
                        "left out because the compressed file is {} bytes, past the {MAX_LOG_BYTES} \
                         byte ceiling, and a partial gzip stream cannot be read",
                        stat.len
                    ),
                ),
                Ok(_) => match read_file_tail(&at, MAX_LOG_BYTES).await {
                    Ok(data) => Component::gzip(name, data),
                    Err(error) => Component::failed(name, error),
                },
                Err(error) => {
                    Component::failed(name, format!("could not stat {at}: {error}"))
                }
            });
            continue;
        }

        // The live log is written while it is read: it ends at its last
        // whole line, so a line cut mid-name does not leave as a fragment.
        components.push(match read_file_tail(&at, MAX_LOG_BYTES).await {
            Ok(mut data) => {
                sanitize::to_last_line(&mut data);
                Component::bytes(name, data)
            }
            Err(error) => Component::failed(name, error),
        });
    }
    components
}

// Every TOML file sitting directly in the data directory, redacted. A file
// is named by its place in sorted order, because its own name is the
// operator's to choose.
async fn collect_config_files(data_dir: &Path) -> Vec<Component> {
    let mut entries = match Disk::local().list(Location::local(data_dir)).await {
        Ok(entries) => entries,
        Err(error) => {
            return vec![Component::failed(
                "config",
                format!("could not list {}: {error}", data_dir.display()),
            )];
        }
    };

    let mut files = Vec::new();
    loop {
        match entries.next().await {
            Ok(Some(entry)) => {
                let name = entry.name();
                if Path::new(&name)
                    .extension()
                    .is_some_and(|extension| extension == "toml")
                {
                    files.push((name.into_owned(), entry.at().into_owned()));
                }
            }
            Ok(None) => break,
            Err(error) => {
                return vec![Component::failed(
                    "config",
                    format!("could not walk {}: {error}", data_dir.display()),
                )];
            }
        }
    }
    files.sort_by(|(left, _), (right, _)| left.cmp(right));

    let mut components = Vec::with_capacity(files.len());
    for (index, (_, at)) in files.into_iter().enumerate() {
        let name = format!("config/config-{}.toml", index + 1);
        components.push(match read_file_tail(&at, MAX_CONFIG_BYTES).await {
            Ok(bytes) => match String::from_utf8(bytes) {
                Ok(contents) => match redact::redact_toml_document(&contents) {
                    Ok(redacted) => Component::toml(name, redacted),
                    Err(error) => Component::failed(
                        name,
                        // The error's display quotes the line it failed
                        // on, which may hold the secret; only its kind is
                        // kept.
                        format!(
                            "left out because it could not be parsed for redaction: {}",
                            error.message()
                        ),
                    ),
                },
                Err(_) => Component::failed(name, "left out because it is not valid UTF-8"),
            },
            Err(error) => Component::failed(name, error),
        });
    }
    components
}

// Where the read of a file's end stopped.
#[derive(Debug, Clone, Copy)]
enum TailStep {
    Open,
    Stat,
    Read,
}

// Why the end of a file was not read.
#[derive(Debug)]
struct TailUnread {
    step: TailStep,
    at: Location,
    error: DiskError,
}

impl TailUnread {
    fn new(step: TailStep, at: &Location, error: DiskError) -> Self {
        Self {
            step,
            at: at.clone(),
            error,
        }
    }
}

impl std::fmt::Display for TailUnread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let step = match self.step {
            TailStep::Open => "open",
            TailStep::Stat => "stat",
            TailStep::Read => "read",
        };
        write!(f, "could not {step} {}: {}", self.at, self.error)
    }
}

// Reads at most `max_bytes` from the end of a file. A file cut short starts
// at its first whole line, so no name is left as a fragment.
async fn read_file_tail(at: &Location, max_bytes: u64) -> Result<Vec<u8>, TailUnread> {
    use std::io::Read as _;

    let disk = Disk::local();
    let file = disk
        .open(at.clone(), OpenMode::Read)
        .await
        .map_err(|error| TailUnread::new(TailStep::Open, at, error))?;
    let (file, length) = disk
        .run(move |_| {
            let length = file.len()?;
            Ok((file, length))
        })
        .await
        .map_err(|error| TailUnread::new(TailStep::Stat, at, error))?;
    let mut data = disk
        .run(move |_| {
            let kept = length.min(max_bytes);
            let mut data = Vec::with_capacity(usize::try_from(kept).unwrap_or_default());
            file.cursor(length - kept)
                .take(max_bytes)
                .read_to_end(&mut data)?;
            Ok(data)
        })
        .await
        .map_err(|error| TailUnread::new(TailStep::Read, at, error))?;
    if length > max_bytes {
        sanitize::from_first_line(&mut data);
    }
    Ok(data)
}

#[cfg(test)]
mod tests;
