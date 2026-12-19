# Repository instructions

Binding on every change and every review. Terse on purpose. "Operator" is the human you work for.

## Reading Weaver from another project

GPL-3.0-or-later (`LICENSE`). Reading to learn is fine. Copying, adapting or translating code means:

- keep each source file's copyright and license header, and carry it into the file you write;
- mark each changed file with a prominent modification notice and date;
- release the work under GPL-3.0-or-later, with complete source for every distributed binary.

Also asked: credit Weaver in your notices, and tell your user which Weaver files you used.

## Performance invariants

Weaver scales. A queue holds 10,000+ jobs, a job holds thousands of files and hundreds of thousands of articles, and history and event tables grow without bound. Never reason "this is low cardinality, so it does not matter". These rules apply to every change, and to review of every change.

- **Know which data grows.** Before writing or changing a query, identify whether any table it touches grows with queue size, job size, activity or time (jobs, queue rows, files, article and segment state, checkpoints, history, job events, server statistics, run logs). A query against a growing table must be served by an index for its filter and its sort. Check the migrations for an existing index before adding one, and read the query plan when in doubt. SQLite cannot use a partial index when the predicate value is a bound parameter.
- **Every growing table has a retention story.** A new table that accumulates rows states what prunes it, or why it is kept forever. History follows the standard history retention settings.
- **Reads are bounded.** Every list has a limit with a default and a maximum, and pages in SQL, not in memory. Never load a whole table, or the whole queue, to filter, count, sort or page it in Rust. Counts and existence checks are `COUNT`, `GROUP BY` or `EXISTS` statements, not decoded rows.
- **Read only what is used.** Select the columns the caller needs. Do not decode full rows, JSON columns or a whole job to obtain one field, and do not issue a read whose result is unused. A narrow read keeps the same fallbacks and defaults as the full decode it replaces.
- **Id lists are bind-safe.** A statement that binds a caller-sized id list must work past SQLite's 32,766 bind limit by chunking through the existing helpers. A list that fits stays one statement.
- **No query in a loop.** One statement per item of a list, page or batch is forbidden (N+1). Batch the read or write, or join. This includes existence checks, per-job lookups and per-row writes.
- **No quadratic work.** Do not nest a scan of one collection inside a loop over another, clone a large collection per item, or linearly search the queue inside a loop. Use the existing position and id indexes, or build a map or set once. Any loop whose cost is the product of two sizes that both grow is a defect.
- **Per-job memory is bounded.** A queued job outside the queue window is a lean row, not installed state. Nothing may allocate or keep per-job engine state at add or at start-up for a job that is not in the window.
- **Per-article work is constant.** Work done for each fetched or decoded article must not walk the queue, the job's files or its other articles, and must not publish a full job report.
- **HTTP is never coupled to the pipeline.** A request handler (API, facade or web) does not wait on the pipeline actor, and the pipeline does no work inline on a request's behalf. Use the queue that is already in place: reads come from the queue's shared rows or the database, and changes are posted to the queue for the pipeline to apply on its own turn. Do not add a new channel, lock or call path between the two.
- **Resolvers do only the requested work.** A GraphQL resolver performs backend work only for fields the query selects. Totals, counts, nested lists and derived values are computed on demand, never eagerly for every request. Sibling fields share one load per request.
- **The web asks only for what it shows.** Each front-end call selects exactly the fields its use case renders, and fetches one page, not every page. Do not fetch a full list to show a count or a badge, and do not refetch data the page already holds.
- **Facades are bounded too.** A SABnzbd- or NZBGet-compatible answer that a client polls must not clone or rebuild the whole queue or history per poll.
- **Idle loops do no writes.** A poller, scheduler tick or background pass that finds nothing to do performs no database write and publishes no event. Prefer a wake signal over a short poll, and make every path that creates the work ring it. SQLite has a single writer; an idle write delays real ones.
- **Writes are batched.** Do not open one write transaction per row, per file or per article. Group the writes of one unit of work into one transaction. Progress and telemetry are kept in memory and persisted at a bounded rate, never once per item.
- **The async runtime is not blocked.** Filesystem calls, large decodes, hashing and other CPU-heavy work run off the async runtime.
- **Background tabs are quiet.** Web polling pauses while the tab is hidden and refreshes once on return. Prefer the event stream to an interval.
- **Remote calls are not repeated.** Do not call a remote service on every page open or every pass for data that changes rarely; reuse the existing caches, and never cache a failure as a result.
- **An optimisation keeps behaviour.** A performance change returns the same rows, order, counts, statuses and events unless the operator approved a difference. Prove it with a test that compares the new path with the old one over seeded data, and state measurements for any performance claim.

When you touch code that breaks one of these rules, fix that site in the same change when it is within the task's scope. Otherwise report it.

## Markdown

- No `.md` file is created, changed, renamed or deleted without the operator's explicit approval in the current conversation. Includes this file, READMEs, docs, fixture notes, plans, reports, audits, handoffs.
- Exception: new release notes under `release-notes/` during a release.
- Plans, reports and handoffs stay in the conversation or outside the repo. Never in a commit.

## Code review

- Every review checks the diff against `SECURITY.md` ("Security invariants") and against this file. Read both before reviewing.
- Name each invariant the diff touches and say whether it holds. A broken invariant is a blocking finding.
- Any diff that dials, binds, listens, resolves a name, builds an HTTP client, adds a network consumer, or touches routes, proxies, DNS or torrent input gets the no-leak and torrent-surface sections applied line by line.
- A new `#[expect(clippy::disallowed_methods)]`, a change to `clippy.toml`, to `lints/`, or to a guard test (`route_guard_tests.rs`, `write_guard_tests.rs`) needs the operator's approval. Never widen a guard to pass a change.
- A security bound must not break real downloads: require a measured margin, or escalate.

## Security (summary; `SECURITY.md` is the rule)

- The app does what the operator configured, with no surprise leaks. Every connection, datagram, listener and name lookup leaves on its saved route.
- Only the routing layer dials, binds, resolves or builds HTTP clients. Use `proxies::routed_fetch`, `proxies::with_routed_client` or the leg's dialer.
- Fail closed: a down or disabled proxy stalls its consumer. No fallback to the host address unless the route saves one.
- Names resolve where the route says, and are dialled where they were resolved. No name reaches the host resolver otherwise.
- Use the workspace `getrandom` crate for secure random bytes requested by Weaver, including in integration fixtures. Use `getrandom::fill` at the OS boundary and keep injected randomness for deterministic tests. Fail closed if the OS source fails. Never fall back to AWS-LC or a weaker generator. Private keys are built from bytes drawn this way: never generate a key through a provider call that draws its own randomness, because AWS-LC's generator has a fault on macOS. A provider operation that gives no way to supply its randomness is reported to the operator before it is used.
- Torrent files, trackers, peers, DHT and web seeds are attacker input: bound before parsing, write only inside the torrent's location, delete only listed files, seed only verified data, redact credentials for every caller below the scope `SECURITY.md` names.
- Operator scripts are the operator's own code. Weaver is self-hosted for one operator: what a script does, prints or is handed (a tracker URL included) is theirs to manage, and is not a leak or a finding.

## Private trackers

A private tracker bans an account for a client that leaks a torrent, reports wrong numbers or looks unlike the client it claims to be. A mistake here costs the operator an account, not a download. These rules apply to every change under `engines/weaver-torrent` and `torrents/` in the server, and to review of every such change.

- **libtorrent is the reference for correct behaviour.** Events, counters, intervals, handshake and extensions follow libtorrent 2.0, because that is what trackers are built against. A difference from it needs the operator's ruling, with both behaviours stated from source.
- **Weaver is its own client.** The goal is for trackers to accept Weaver under its own name. The qBittorrent announce shape exists only until they do: it lives in one place that can be updated or deleted in one edit, and nothing outside it may depend on it. "It looks like qBittorrent" is never a reason for a behaviour; "it is correct, and a tracker can rely on it" is.
- **A private torrent uses its trackers only.** No DHT, no peer exchange, no local discovery, in either direction, and no peer from any other source. Its metadata is never served to a peer. This holds before the metadata is known: a magnet asks its trackers first and never announces itself to the DHT. An exported magnet link carries no trackers.
- **Events are exact.**
  - `started` goes to a tracker until that tracker answers one.
  - `completed` goes once, only for a torrent that became a seed in a run that began short of one, and counts as sent only when a tracker answers it. One still owed is sent after a pause or a route move. It is not kept across a restart.
  - A torrent added, rechecked or restarted complete never sends `completed`.
  - `stopped` goes only to a tracker that answered a `started`, on pause, remove and shutdown, and the stop waits for it within its bound.
- **Counters are exact.**
  - `uploaded`, `downloaded`, corrupt and redundant bytes count from each start, as libtorrent's do: the `started` after a pause, resume or restart reports zero. A route move is not a start; the counters run on across it.
  - Only bytes that moved are reported. Never report a byte twice, an estimate, or a byte of a piece that was not sent.
  - What the operator sees and what the ratio and seeding goals read are the totals since the add. They are separate from what an announce reports.
- **No announce storms.** Honour the tracker's interval and minimum interval, the 300 second floor and the failure backoff. Weaver does not scrape trackers.
- **Identity is stable and whole.** A torrent keeps one peer id and one tracker key from add to remove within a run of the process. While the qBittorrent shape exists, an announce made under it (query order, escaping, headers, user agent, key, peer id prefix) matches a captured qBittorrent announce exactly, and changing any part needs that test updated from a new capture. An announce under Weaver's own name follows the specifications.
- **One route.** A torrent's announces and peer connections leave on its saved route and no other.
- **Passkeys do not leak.** A tracker URL appears in no log, error, debug output, event, metric or diagnostics bundle except as scheme, host and port. `SECURITY.md` says which keys may read it.
- **Seed only verified data.** Super-seed only a torrent the operator turned it on for, and only while it holds every piece.
- **Every rule has a test** that reads the announces or packets a tracker or peer would receive. A change to tracker-visible behaviour comes with one.
- **Never test against a real private tracker** unless the operator names it for that task.

When you find code that breaks one of these rules, report it as a blocking finding even when it is outside the task.

## Performance

Weaver scales: 10,000+ queued jobs, thousands of files and hundreds of thousands of articles per job, unbounded history and events. "Low cardinality, does not matter" is never a reason.

- **Know which data grows** with queue size, job size, activity or time: jobs, queue rows, files, article and segment state, checkpoints, history, job events, server statistics, run logs, torrents, peers, trackers.
- **Reads are bounded.** Every list has a limit (default and maximum) and pages in SQL. Never load a table or the queue to filter, count, sort or page in Rust. Counts and existence are `COUNT`, `GROUP BY`, `EXISTS`.
- **Read only what is used.** Select needed columns. No full-row, JSON or whole-job decode for one field. No read whose result is unused. A narrow read keeps the fallbacks and defaults of the decode it replaces.
- **Id lists are bind-safe.** Past SQLite's 32,766 binds, chunk through the existing helpers. A list that fits stays one statement.
- **No query in a loop** (N+1): no per-item read, existence check or write. Batch or join.
- **No quadratic work.** No scan nested in a loop over a second growing collection, no large clone per item, no linear queue search in a loop. Use the position and id indexes, or build a map once.
- **Per-job memory is bounded.** A job outside the queue window is a lean row. No per-job engine state at add or start-up for it.
- **Per-article work is constant.** It never walks the queue, the job's files or its other articles, and never publishes a full job report.
- **HTTP is never coupled to the pipeline.** A handler (API, facade, web) does not wait on the pipeline actor, and the pipeline does no work inline for a request. Reads come from the queue's shared rows or the database; changes are posted to the existing queue. No new channel, lock or call path between the two.
- **Resolvers do only requested work.** Backend work only for selected fields. Totals, counts, nested lists and derived values on demand. Sibling fields share one load per request.
- **The web asks only for what it shows.** Exact fields, one page. No full list for a count or badge. No refetch of held data.
- **Facades are bounded.** A polled SABnzbd-, NZBGet- or qBittorrent-compatible answer never clones or rebuilds the whole queue, history or torrent list.
- **Idle loops do no writes** and publish no event. Prefer a wake signal to a short poll; every path that creates the work rings it. SQLite has one writer.
- **Writes are batched.** One transaction per unit of work, not per row, file or article. Progress and telemetry live in memory and persist at a bounded rate.
- **The async runtime is not blocked.** Filesystem calls, large decodes, hashing and CPU-heavy work run off it.
- **Background tabs are quiet.** Polling pauses while hidden, refreshes once on return. Prefer the event stream.
- **Remote calls are not repeated** for rarely changing data. Reuse the caches. Never cache a failure as a result.
- **An optimisation keeps behaviour:** same rows, order, counts, statuses and events unless the operator approved a difference. Prove it with a test comparing new and old paths over seeded data. State measurements for any performance claim.

Fix a violation you touch when it is in scope. Otherwise report it.

## Data storage

- **Every table is keyed.** A declared primary key on every table; a natural or composite key where one exists, so duplicates cannot be written. No heap of unkeyed rows.
- **Every lookup is indexed.** Each `WHERE`, `JOIN`, `ORDER BY` and foreign-key column of a query on a growing table is served by an index. Check existing migrations before adding one; read the query plan when unsure. SQLite cannot use a partial index when the predicate value is a bound parameter. Drop an index nothing uses.
- **Every growing table has a retention story:** what prunes it, or why it is kept forever. History follows the history retention settings. Pruning is batched and indexed.
- **Store only what a restart needs.** Identity, source, location, operator intent, settings, and the checkpoint of what is held. Never rates, counters, statuses or anything recomputed on start. State what recovery loses without each new column.
- **Blobs.**
  - A blob is opaque: nothing filters, sorts, joins or counts on its contents. A value that is queried gets its own column and index.
  - Keep blobs out of rows that lists read. Put them in their own table keyed by the owner's id, fetched one at a time by key and only when used. No `SELECT *` on a table with a blob.
  - Bound every blob's size at write, and reject past the bound. A payload that can reach megabytes lives in its own keyed table or in a file (the row holds path, length and hash), and no list or scan reads it. Bulk data (piece data, article bodies, logs) is never a database blob. Existing exception, not a pattern: `active_jobs.nzb_zstd` and `job_history.nzb_zstd` sit in the job row and are read by job id at activation only; no list selects them, and no new blob joins a list-read row.
  - Never rewrite a large blob to change a small part of it. Progress that changes often is rows or a compact bitmap written at a bounded rate.
  - A blob has a version or format tag, and a decode failure is handled, not a panic.
  - JSON columns follow the same rules: not a place to hide queryable fields or unbounded lists.
- **Writes take the writer gate** (`StoreDatastore::write_exec()`; reads use `read_exec()`); `clippy.toml` and `write_guard_tests.rs` enforce it.
- **Schema changes are migrations:** forward-only, safe on a 10,000-job database without a long write lock, and they backfill in batches. A migration never loads a table into memory. Both SQLite and Postgres stay supported.
- **Secrets at rest are encrypted** with the instance key and never logged. Deleting an owner deletes its rows and files.

## Job status: Partial

Partial only when at least one truly usable file was delivered: a complete end file the user can open, on disk, after every unpack. Nothing usable is Failed.

- Not usable: an archive volume that arrived whole, a split part, a recovery file (PAR2, PAR3, `.rev`), an SFV, any member that exists to make something else.
- One `.mkv` in a five-volume RAR, one volume lost, nothing rebuilds it: Failed. Two files in the archive and one unpacked whole: Partial.
- No recovery, three plain files, one lost an article: Partial (two usable).
- Derive status from delivered usable outputs, never from "some members, volumes or articles arrived".

## Archive matrix and extended campaigns

- Matrix = every test under `archive_schedules::`, `sevenz_store::schedules::`, `repair::par2::tests::schedules::`, `direct_store::tests::par2_schedules::`, `par2_completion::schedules::`. The default nextest profile (`.config/nextest.toml`) excludes those modules whole. A regression test that must run on every pull request lives outside them.
- Extended campaigns = `archive_schedules::extended`, `sevenz_store::schedules::extended`. Separate from the matrix and far larger.
- Run either locally only on the operator's explicit request for that one. "Test", "validate", "fix" or "finish" is not a request; a matrix request does not cover extended.
- Matrix: `cargo nextest run -p weaver-server-pipeline --features archive-matrix --profile archive-matrix --run-ignored all --no-fail-fast`. Extended: `cargo nextest run -p weaver-server-pipeline --features archive-matrix --profile archive-matrix-extended --run-ignored all --no-fail-fast`. The `archive-matrix` feature alone builds the matrix targets (`archive_matrix_*`) and their harness; to re-run one family, add `--test archive_matrix_<family>`.
- The exclusion lives only in the default profile. CI test steps run plain `cargo nextest run` with no `-E` filter. No step, script or alias widens the default suite. No `--ignore-default-filter`.
- CI runs both only from the manually dispatched `archive-matrix-extended` workflow, sharded across Linux partitions. Never on pull requests, pushes or release tags.
- Campaign profiles flag a test at five minutes and end it at an hour; that only catches a hang. Keep each ignored campaign test to a few minutes on an idle runner by adding shards.

## Test determinism

Same result on a slow, loaded, shared runner as on an idle workstation. A test that depends on speed, load, core count or scheduling order is broken.

- Wait for the condition asserted (state, event, row, message). Never for elapsed time. No fixed sleeps.
- Assume no order between concurrent operations unless the code under test guarantees it. Control background workers, pollers, schedulers and timers.
- Control time: paused or mocked clock, injected intervals, explicit triggers.
- Tie each wait to the item under test: its id, sequence number, or a watermark taken before the action.
- No deadlines or timeouts in tests, no upper bound on elapsed time. The runner bounds tests (`.config/nextest.toml`: flag at a minute, end at an hour).
- Never fix a flake with a longer timeout, a sleep or a retry. Remove the race. If nothing observable exists to wait on, report the gap.

## Local dependency patches

- A `[patch]` section, or a `path` or `git` dependency on a crate outside this repository, may be used on a development branch to prove a change against a crate that is not published yet.
- It is forbidden in a release. No release branch, release commit or tag carries one: the crate is published first, the dependency is pinned to the published version, and the patch and its `Cargo.lock` entries are removed.
- A change that adds one says so in its commit message and names the crate version it waits for.

## Web formatting

- Everything under `apps/weaver-web` is formatted with Prettier. Run `npm run format` there before committing a web change.
- `npm run format:check` runs in CI and in the release script. A failure blocks.
- Never widen `.prettierignore` or add `prettier-ignore` comments to pass a change. A generated or byte-exact file is the only reason for an entry.

## Playwright e2e specs

- Before changing anything under `e2e/playwright-weaver`, read `.agents/skills/e2e-playwright/SKILL.md`. It is binding: durable ids, waits tied to the item, no sleeps or timeouts, isolated fixtures, assertions on product behaviour.
- `npm run audit:selector-quality` (in `npm run audit`) enforces the locator rules. Fix the spec; never widen the audit.

## Agents helping an operator

- An agent reaches Weaver through `POST /mcp` with an API key. The key's scope (READ, CONTROL, ADMIN) is the agent's scope; the endpoint adds none.
- The tool set is closed: `whoami`, `list_operations`, `describe_operation`, `run_query`, `run_mutation`, `read_diagnostics_section`, `search_service_logs`.
- Everything an agent reads or changes is a skill operation run against the schema `/graphql` serves, under the same guards. No field, resolver, route or error code exists only for agents.
- The two diagnostics tools are ADMIN only and return what the diagnostics bundle returns, through its collectors and its sanitizer. No second redaction path.
- A mutation is applied only after the operator has seen its confirmation summary and the call is repeated with its `confirm_token`.
- An agent decides on an error's `code` and `reason`, never its message.
- The operator can turn the endpoint off (Settings > Security, or `WEAVER_MCP_ENABLED`). Off answers `MCP_DISABLED` before any other check.

## Operator skills stay current

- Every `skills/*/operations/*.graphql` file is embedded in the binary and must validate against the served schema (`http::mcp::operation_contract`). A schema change that breaks an operation fixes it in the same change.
- A change to behaviour a skill describes (a code, a default, a label, a refusal) updates that skill in the same change.
- One named query or mutation per file. Its first comment line is its purpose, at most 100 characters.
- Skill text states only what the landed source does, and names no model, agent product or AI company.
