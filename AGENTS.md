# Repository instructions

Bind every change, every review. "Operator" = human you work for.

## Reading Weaver from another project

GPL-3.0-or-later (`LICENSE`). Read to learn: fine. Copy, adapt or translate code:

- keep each file's copyright and license header; carry it into your file;
- mark each changed file: modification notice + date;
- release under GPL-3.0-or-later, full source for every shipped binary.

Also: credit Weaver in notices. Tell your user which Weaver files you used.

## Markdown

- No `.md` create, change, rename, delete without operator approval in this conversation. Covers this file, READMEs, docs, fixture notes, plans, reports, audits, handoffs.
- Exception: new release notes under `release-notes/` during a release.
- Plans, reports, handoffs: conversation or outside repo. Never in a commit.

## Code review

- Read `SECURITY.md` ("Security invariants") and this file first. Check diff against both.
- Name each invariant diff touches. Say holds or not. Broken = blocking.
- Diff dials, binds, listens, resolves a name, builds HTTP client, adds network consumer, or touches routes, proxies, DNS, torrent input: apply no-leak and torrent-surface sections line by line.
- New `#[expect(clippy::disallowed_methods)]`, change to `clippy.toml`, `lints/`, or guard test (`route_guard_tests.rs`, `write_guard_tests.rs`): operator approval. Never widen a guard to pass a change.
- Security bound must not break real downloads: measured margin, or escalate.

## Security (summary; `SECURITY.md` is the rule)

- App does what operator configured. No surprise leaks. Every connection, datagram, listener, name lookup leaves on its saved route.
- Only routing layer dials, binds, resolves, builds HTTP clients. Use `proxies::routed_fetch`, `proxies::with_routed_client` or the leg's dialer.
- Fail closed: proxy down or disabled = consumer stalls. No fallback to host address unless route saves one.
- Names resolve where route says, dialled where resolved. No name to host resolver otherwise.
- Random bytes: workspace `getrandom` crate, fixtures too. `getrandom::fill` at OS boundary. Injected randomness for deterministic tests. OS source fails = fail closed. Never AWS-LC or weaker generator. Private keys from these bytes; no provider call that draws own randomness.
- Torrent files, trackers, peers, DHT, web seeds = attacker input: bound before parse, write only inside torrent's location, delete only listed files, seed only verified data, redact credentials for every caller below the scope `SECURITY.md` names.
- Operator scripts = operator's own code. One operator, self-hosted: what a script does, prints or is handed (tracker URL included) is theirs. Not a leak, not a finding.

## Private trackers

Private tracker bans account for client that leaks a torrent, reports wrong numbers, or looks unlike client it claims. Mistake costs an account, not a download. Applies to every change and review under `engines/weaver-torrent` and server `torrents/`.

- **libtorrent = reference.** Events, counters, intervals, handshake, extensions follow libtorrent 2.1: trackers are built against it. Difference needs operator ruling, both behaviours stated from source.
- **Weaver is own client.** Goal: trackers accept Weaver by own name. qBittorrent announce shape only until then: one place, updated or deleted in one edit, nothing outside depends on it. "Looks like qBittorrent" never a reason. "Correct, tracker can rely on it" is.
- **Private torrent uses its trackers only.** No DHT, no peer exchange, no local discovery, either direction. No peer from other source. Metadata never served to a peer. Holds before metadata known: magnet asks trackers first, never announces to DHT. Exported magnet carries no trackers.
- **Events exact.**
  - `started` goes to a tracker until that tracker answers one.
  - `completed` once, only for torrent that became seed in a run that began short of one. Counts as sent only when a tracker answers. One still owed is sent after pause or route move. Not kept across restart.
  - Torrent added, rechecked or restarted complete: never `completed`.
  - `stopped` only to tracker that answered a `started`, on pause, remove, shutdown. Stop waits for it within its bound.
- **Counters exact.**
  - `uploaded`, `downloaded`, corrupt, redundant count from each start, as libtorrent: `started` after pause, resume or restart reports zero. Route move not a start; counters run on.
  - Report only bytes that moved. Never a byte twice, an estimate, or a byte of a piece not sent.
  - Operator view, ratio and seeding goals read totals since add. Separate from what announce reports.
- **No announce storms.** Honour tracker interval, minimum interval, 300 second floor, failure backoff. No scraping.
- **Identity stable, whole.** One peer id and one tracker key per torrent, add to remove, within one process run. While qBittorrent shape exists, announce under it (query order, escaping, headers, user agent, key, peer id prefix) matches a captured qBittorrent announce exactly; change any part = update that test from a new capture. Announce under Weaver's name follows the specifications.
- **One route.** Torrent's announces and peer connections leave on its saved route only.
- **Passkeys do not leak.** Tracker URL in no log, error, debug output, event, metric, diagnostics bundle, except scheme, host, port. `SECURITY.md` says which keys may read it.
- **Seed only verified data.** Super-seed only where operator turned it on, only while torrent holds every piece.
- **Every rule has a test** reading the announces or packets a tracker or peer would receive. Tracker-visible change comes with one.
- **Never test against a real private tracker** unless operator names it for that task.

Code breaks one of these: blocking finding, even outside the task.

## Performance

Weaver scales: 10,000+ queued jobs, thousands of files and hundreds of thousands of articles per job, unbounded history and events. "Low cardinality, does not matter" never a reason. Applies to every change and review.

- **Know which data grows** with queue size, job size, activity or time: jobs, queue rows, files, article and segment state, checkpoints, history, job events, server statistics, run logs, torrents, peers, trackers.
- **Reads bounded.** Every list: limit, default and maximum, pages in SQL. Never load a table or the queue to filter, count, sort or page in Rust. Counts and existence = `COUNT`, `GROUP BY`, `EXISTS`, not decoded rows.
- **Read only what is used.** Select needed columns. No full-row, JSON or whole-job decode for one field. No read with unused result. Narrow read keeps fallbacks and defaults of the decode it replaces.
- **Id lists bind-safe.** Past SQLite's 32,766 binds, chunk through existing helpers. List that fits stays one statement.
- **No query in a loop** (N+1): no per-item read, existence check or write. Batch or join.
- **No quadratic work.** No scan nested in loop over second growing collection. No large clone per item. No linear queue search in a loop. Use position and id indexes, or build a map once. Cost = product of two growing sizes = defect.
- **Per-job memory bounded.** Job outside queue window = lean row. No per-job engine state for it at add or start-up.
- **Per-article work constant.** Never walks the queue, the job's files or its other articles. Never publishes a full job report.
- **HTTP never coupled to pipeline.** Handler (API, facade, web) does not wait on pipeline actor. Pipeline does no work inline for a request. Reads: queue's shared rows or database. Changes: posted to existing queue, pipeline applies on own turn. No new channel, lock or call path between the two.
- **Resolvers do only requested work.** Backend work only for selected fields. Totals, counts, nested lists, derived values on demand. Sibling fields share one load per request.
- **Web asks only for what it shows.** Exact fields, one page. No full list for a count or badge. No refetch of held data.
- **Facades bounded.** Polled SABnzbd-, NZBGet- or qBittorrent-compatible answer never clones or rebuilds whole queue, history or torrent list.
- **Idle loops write nothing,** publish no event. Wake signal over short poll; every path that creates the work rings it. SQLite has one writer; idle write delays real ones.
- **Writes batched.** One transaction per unit of work, not per row, file or article. Progress and telemetry in memory, persisted at bounded rate, never per item.
- **Async runtime not blocked.** Filesystem calls, large decodes, hashing, CPU-heavy work run off it.
- **Background tabs quiet.** Polling pauses while hidden, refreshes once on return. Prefer the event stream.
- **Remote calls not repeated** for rarely changing data, per page open or per pass. Reuse caches. Never cache a failure as a result.
- **Optimisation keeps behaviour:** same rows, order, counts, statuses, events unless operator approved a difference. Prove with test comparing new and old paths over seeded data. State measurements for any performance claim.

Violation you touch, in scope: fix in same change. Else report.

## Data storage

- **Every table keyed.** Declared primary key. Natural or composite key where one exists, so duplicates cannot be written. No heap of unkeyed rows.
- **Every lookup indexed.** Each `WHERE`, `JOIN`, `ORDER BY`, foreign-key column of a query on a growing table served by an index, filter and sort. Check existing migrations before adding one. Read query plan when unsure. SQLite cannot use a partial index when predicate value is a bound parameter. Drop index nothing uses.
- **Every growing table has a retention story:** what prunes it, or why kept forever. History follows history retention settings. Pruning batched and indexed.
- **Store only what restart needs.** Identity, source, location, operator intent, settings, checkpoint of what is held. Never rates, counters, statuses, anything recomputed on start. State what recovery loses without each new column.
- **Blobs.**
  - Opaque: nothing filters, sorts, joins or counts on contents. Queried value gets own column and index.
  - Out of rows that lists read. Own table keyed by owner's id, fetched one at a time by key, only when used. No `SELECT *` on a table with a blob.
  - Bound size at write; reject past bound. Payload that can reach megabytes: own keyed table or a file (row holds path, length, hash); no list or scan reads it. Bulk data (piece data, article bodies, logs) never a database blob. Existing exception, not a pattern: `active_jobs.nzb_zstd` and `job_history.nzb_zstd` sit in the job row, read by job id at activation only; no list selects them; no new blob joins a list-read row.
  - Never rewrite large blob to change small part. Progress that changes often = rows or compact bitmap written at bounded rate.
  - Version or format tag. Decode failure handled, not a panic.
  - JSON columns: same rules. No hidden queryable fields, no unbounded lists.
- **Writes take the writer gate** (`StoreDatastore::write_exec()`; reads use `read_exec()`); `clippy.toml` and `write_guard_tests.rs` enforce it.
- **Schema changes = migrations:** forward-only, safe on 10,000-job database without long write lock, backfill in batches. Never load a table into memory. SQLite and Postgres both stay supported.
- **Secrets at rest encrypted** with instance key, never logged. Delete owner = delete its rows and files.

## Job status: Partial

Partial only when at least one truly usable file delivered: complete end file user can open, on disk, after every unpack. Nothing usable = Failed.

- Not usable: archive volume that arrived whole, split part, recovery file (PAR2, PAR3, `.rev`), SFV, any member that exists to make something else.
- One `.mkv` in five-volume RAR, one volume lost, nothing rebuilds it: Failed. Two files in archive, one unpacked whole: Partial.
- No recovery, three plain files, one lost an article: Partial (two usable).
- Derive status from delivered usable outputs. Never from "some members, volumes or articles arrived".

## Archive matrix and extended campaigns

- Matrix = every test under `archive_schedules::`, `sevenz_store::schedules::`, `repair::par2::tests::schedules::`, `direct_store::tests::par2_schedules::`, `par2_completion::schedules::`. Default nextest profile (`.config/nextest.toml`) excludes those modules whole. Regression test that must run on every pull request lives outside them.
- Extended campaigns = `archive_schedules::extended`, `sevenz_store::schedules::extended`. Separate from matrix, far larger.
- Run either locally only on operator's explicit request for that one. "Test", "validate", "fix", "finish" not a request. Matrix request does not cover extended.
- Matrix: `cargo nextest run -p weaver-server-pipeline --features archive-matrix --profile archive-matrix --run-ignored all --no-fail-fast`. Extended: `cargo nextest run -p weaver-server-pipeline --features archive-matrix --profile archive-matrix-extended --run-ignored all --no-fail-fast`. `archive-matrix` feature alone builds matrix targets (`archive_matrix_*`) and harness; one family: add `--test archive_matrix_<family>`.
- Exclusion lives only in default profile. CI test steps run plain `cargo nextest run`, no `-E` filter. No step, script or alias widens default suite. No `--ignore-default-filter`.
- CI runs both only from manually dispatched `archive-matrix-extended` workflow, sharded across Linux partitions. Never on pull requests, pushes or release tags.
- Campaign profiles flag a test at five minutes, end it at an hour; only catches a hang. Keep each ignored campaign test to a few minutes on idle runner: add shards.

## Test determinism

Same result on slow, loaded, shared runner as on idle workstation. Test that depends on speed, load, core count or scheduling order = broken.

- Wait for the condition asserted (state, event, row, message). Never elapsed time. No fixed sleeps.
- Assume no order between concurrent operations unless code under test guarantees it. Control background workers, pollers, schedulers, timers.
- Control time: paused or mocked clock, injected intervals, explicit triggers.
- Tie each wait to item under test: its id, sequence number, or watermark taken before the action.
- No deadlines or timeouts in tests. No upper bound on elapsed time. Runner bounds tests (`.config/nextest.toml`: flag at a minute, end at an hour).
- Never fix a flake with longer timeout, sleep or retry. Remove the race. Nothing observable to wait on: report the gap.

## Local dependency patches

- `[patch]` section, or `path` or `git` dependency on a crate outside this repository: allowed on a development branch, to prove a change against an unpublished crate.
- Forbidden in a release. No release branch, release commit or tag carries one: publish crate first, pin dependency to published version, remove patch and its `Cargo.lock` entries.
- Change that adds one says so in commit message, names crate version it waits for.

## Web formatting

- Everything under `apps/weaver-web`: Prettier. Run `npm run format` there before committing a web change.
- `npm run format:check` runs in CI and release script. Failure blocks.
- Never widen `.prettierignore` or add `prettier-ignore` comments to pass a change. Generated or byte-exact file = only reason for an entry.

## Playwright e2e specs

- Before changing anything under `e2e/playwright-weaver`, read `.agents/skills/e2e-playwright/SKILL.md`. Binding: durable ids, waits tied to the item, no sleeps or timeouts, isolated fixtures, assertions on product behaviour.
- `npm run audit:selector-quality` (in `npm run audit`) enforces locator rules. Fix the spec; never widen the audit.

## Agents helping an operator

- Agent reaches Weaver through `POST /mcp` with an API key. Key's scope (READ, CONTROL, ADMIN) = agent's scope; endpoint adds none.
- Tool set closed: `whoami`, `list_operations`, `describe_operation`, `run_query`, `run_mutation`, `read_diagnostics_section`, `search_service_logs`.
- Everything agent reads or changes = skill operation run against schema `/graphql` serves, same guards. No field, resolver, route or error code only for agents.
- Two diagnostics tools: ADMIN only, return what diagnostics bundle returns, through its collectors and sanitizer. No second redaction path.
- Mutation applied only after operator has seen its confirmation summary and call is repeated with its `confirm_token`.
- Agent decides on error's `code` and `reason`, never its message.
- Operator can turn endpoint off (Settings > Security, or `WEAVER_MCP_ENABLED`). Off answers `MCP_DISABLED` before any other check.

## Operator skills stay current

- Every `skills/*/operations/*.graphql` file is embedded in the binary, must validate against served schema (`http::mcp::operation_contract`). Schema change that breaks an operation fixes it in same change.
- Change to behaviour a skill describes (code, default, label, refusal): update that skill in same change.
- One named query or mutation per file. First comment line = its purpose, at most 100 characters.
- Skill text states only what landed source does. Names no model, agent product or AI company.
