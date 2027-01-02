# Repository instructions

Bind every change + review. Operator = human you work for.

## Reading Weaver from another project

GPL-3.0-or-later (`LICENSE`). Read to learn: ok. Copy/adapt/translate code:

- keep each file's copyright + license header, carry into your file
- mark each changed file: modification notice + date
- release GPL-3.0-or-later, full source per shipped binary
- credit Weaver in notices; tell your user which Weaver files used

## Markdown

- No `.md` create/change/rename/delete without operator approval in this conversation. Includes this file, READMEs, docs, fixture notes, plans, reports, audits, handoffs.
- Exception: new `release-notes/` file during a release.
- Plans, reports, handoffs: conversation or outside repo. Never committed.

## Code review

- Read `SECURITY.md` ("Security invariants") + this file first. Check diff against both.
- Name each invariant touched, holds or not. Broken = blocking.
- Diff dials, binds, listens, resolves name, builds HTTP client, adds network consumer, touches routes/proxies/DNS/torrent input: apply no-leak + torrent-surface sections line by line.
- New `#[expect(clippy::disallowed_methods)]`, change to `clippy.toml`, `lints/`, guard test (`route_guard_tests.rs`, `write_guard_tests.rs`): operator approval. Never widen guard to pass a change.
- Security bound must not break real downloads: measured margin, else escalate.

## Typed, never stringly

Stringly typed code forbidden. Every change + review.

- Status, kind, state, mode, cause, reason: closed enum, exhaustive `match` (no `_` arm hiding new variants). Never a string compared, searched (`contains`, `starts_with`), parsed, or switched on.
- Errors: enum variant per cause, typed across every seam + crate. No cause in `io::Error::other(text)`, `detail: String`, `anyhow` text, or `to_string()` before the edge. Operator text derived from the type, at the edge only.
- Codes (error codes, wire reply codes, API codes, stored states): one enum, one conversion each way, unknown value handled. No bare literal at a use site.
- Decide on variant/`code`, never message text.
- Third-party type with text only: convert to enum once at the boundary; typed from there in.
- New variant: compiler finds every use. Design for that.
- Typed end to end: DB column, store, domain, GraphQL enum, web type. One conversion per edge (stored value, wire value), unknown handled. No `String` carrying an enum between.
- Violation in code you write = defect. Touched + in scope: fix same change. Blocking in review.
- **Legacy is a finding.** Stringly code already in the tree is debt paid down over time. Report every site you meet, touched or not, in scope or not: `file:line`, what is stringly, the typed form it should take. Report at handoff and in review as non-blocking findings. Do not judge size or worth. Do not fix out of scope unasked.

## Security (summary; `SECURITY.md` is the rule)

- App does what operator configured, no surprise leaks. Every connection, datagram, listener, name lookup leaves on saved route.
- Only routing layer dials, binds, resolves, builds HTTP clients. Use `proxies::routed_fetch`, `proxies::with_routed_client`, or leg's dialer.
- Fail closed: proxy down/disabled -> consumer stalls. No host-address fallback unless route saves one.
- Names resolve where route says, dialled where resolved. Else no name to host resolver.
- Random bytes: workspace `getrandom`, fixtures too. `getrandom::fill` at OS boundary. Deterministic tests: injected randomness. OS source fails -> fail closed. Never AWS-LC or weaker generator. Scope: first-party draws only. Randomness inside a library call (ML-KEM, signing): library's, leave as is, not a finding.
- Torrent files, trackers, peers, DHT, web seeds = attacker input: bound before parse, write only inside torrent location, delete only listed files, seed only verified data, redact credentials for callers below scope `SECURITY.md` names.
- Operator scripts = operator's code. What script does, prints, is handed (tracker URL too) is theirs: not leak, not finding.

## Access (summary; `SECURITY.md` "Access" is the rule)

- One operator. Sign-in, sessions, API keys with scope (READ, CONTROL, ADMIN): one path, no second check, parser, hash routine or scope test elsewhere.
- Every entry point guarded (resolver, mutation, subscription, REST, facade, socket, `/mcp` tool), default deny, guard declared beside definition.
- Scopes closed enum. Web hides, server decides. Credentials hashed, shown once, revocable. Changes audited. Fail closed. Tests: allowed + denied.
- Ways in = closed set: password (+ one-time code), passkey, saved provider, API key, linked app token, paired device token. New one -> `SECURITY.md` change.
- Local admin always exists; provider linked after setup, never the only way in.
- Provider: one, secret sealed, return checked (state, nonce, issuer). No token, code, claim in any browser address.
- Linked apps: code + challenge only, rotating refresh token, reuse refused, stored hashed. Consent page never yields API key.
- Passkey ceremony: in memory, bounded, short-lived, taken once. No answer reveals a login or passkey exists.
- Paired device: access until removed. Other devices off -> same refusal on every route they could use.
- Every guessable secret: failure limit, bounded memory. Android app: no sign-in path.

## Private trackers

Tracker bans account for leak, wrong numbers, or client unlike its claim. Cost = account. Scope: every change + review under `engines/weaver-torrent`, server `torrents/`.

- Reference = libtorrent 2.1 (trackers built against it): events, counters, intervals, handshake, extensions. Difference -> operator ruling, both behaviours from source.
- Weaver = own client; goal: trackers accept its name. qBittorrent announce shape temporary: one place, one-edit update/delete, nothing outside depends on it. "Looks like qBittorrent" never a reason; "correct, tracker can rely on it" is.
- Private torrent: its trackers only. No DHT, PEX, local discovery, either direction; no peer from other source. Metadata never served to peer. Holds before metadata known: magnet asks trackers first, never announces to DHT. Exported magnet: no trackers. Magnet's peers from DHT, local discovery or PEX stay until a tracker answers, then leave; the rule, not a leak.
- Events:
  - `started` to a tracker until that tracker answers one.
  - `completed` once, only if torrent became seed in run that began short of one. Sent = tracker answered. Owed one sent after pause or route move. Not kept across restart.
  - Added/rechecked/restarted complete: never `completed`.
  - `stopped` only to tracker that answered `started`; on pause, remove, shutdown, and for a WebSocket tracker also on route move; stop waits for it within bound.
- Counters:
  - `uploaded`, `downloaded`, corrupt, redundant count from each start (as libtorrent): `started` after pause/resume/restart = zero. Route move != start; counters run on.
  - Report only bytes moved. Never twice, never estimate, never byte of unsent piece.
  - Operator view, ratio, seeding goals = totals since add. Separate from announce values.
- No announce storms: honour interval, min interval, 300 s floor (60 s for a WebSocket tracker), failure backoff. No scrape.
- Identity: one peer id + one tracker key per torrent, add to remove, per process run. Under qBittorrent shape: query order, escaping, headers, user agent, key, peer id prefix match captured qBittorrent announce exactly; any change -> test updated from new capture. Under Weaver name: follow specs.
- One route: announces + peer connections on torrent's saved route only.
- Passkeys: tracker URL in no log, error, debug output, event, metric, diagnostics bundle; scheme+host+port only. `SECURITY.md` names keys that may read it.
- Seed only verified data. Super-seed only if operator enabled it + torrent holds every piece.
- Every rule has test reading announces/packets tracker or peer receives. Tracker-visible change ships with one.
- Never test against real private tracker unless operator names it for that task.

Violation found: blocking finding, even outside task.

## Performance

Scale target: 10,000 active torrents at once (BitTorrent, WebTorrent, I2P together) and 10,000 queued NZBs; thousands of files, hundreds of thousands of articles per job; history + events unbounded. Design and test for that. "Low cardinality" never a reason. Every change + review.

- Growing data (queue size, job size, activity, time): jobs, queue rows, files, article + segment state, checkpoints, history, job events, server statistics, run logs, torrents, peers, trackers.
- Reads bounded: every list has limit (default + max), pages in SQL. Every resolver whose result can grow is paginated, same way as rest of schema, whatever size expected today. Never load table/queue to filter, count, sort, page in Rust. Count/existence = `COUNT`, `GROUP BY`, `EXISTS`, not decoded rows.
- Read only what is used: needed columns. No full-row/JSON/whole-job decode for one field. No unused read. Narrow read keeps fallbacks + defaults of decode it replaces.
- Id lists bind-safe: past SQLite 32,766 binds, chunk via existing helpers. Fits -> one statement.
- No query in loop (N+1): no per-item read, existence check, write. Batch or join.
- No quadratic work: no scan nested in loop over second growing collection, no large clone per item, no linear queue search in loop. Use position + id indexes or build map once. Cost = product of two growing sizes -> defect.
- Data structures match the use: map/set for lookup, sorted structure for range + order, bitset for small closed set, queue for queue. No list scanned for membership. State growth of each collection added.
- Per-job memory bounded: job outside queue window = lean row. No per-job engine state at add or start-up.
- Per-article work constant: never walks queue, job's files, other articles; never publishes full job report.
- HTTP not coupled to pipeline: handler (API, facade, web) never waits on pipeline actor; pipeline does no inline work for request. Reads: queue's shared rows or DB. Changes: post to existing queue, applied on pipeline's turn. No new channel, lock, call path between them.
- Resolvers: backend work only for selected fields. Totals, counts, nested lists, derived values on demand. Sibling fields share one load per request.
- Web: exact fields shown, one page. No full list for count/badge. No refetch of held data.
- Facades: polled SABnzbd/NZBGet/qBittorrent answer never clones or rebuilds whole queue, history, torrent list.
- Idle loops: no write, no event. Wake signal over short poll; every path creating work rings it. SQLite = one writer.
- Writes batched: one transaction per unit of work, not per row/file/article. Progress + telemetry in memory, persisted at bounded rate.
- Async runtime never blocked: filesystem, large decode, hashing, CPU-heavy work off it.
- No blocking that can deadlock: nothing blocks main thread or async worker; no lock held across await; no sync wait on work needing same runtime or lock.
- Background tabs: polling pauses hidden, one refresh on return. Prefer event stream.
- Remote calls not repeated per page open/pass for rarely changing data. Reuse caches. Never cache failure as result.
- Optimisation keeps behaviour: same rows, order, counts, statuses, events unless operator approved. Prove: test comparing new vs old path on seeded data. Perf claim -> measurements.

Violation touched + in scope: fix same change. Else report.

## Data storage

- Every table: declared primary key; natural/composite key where one exists (no duplicate writes). No unkeyed heap.
- Every lookup indexed: each `WHERE`, `JOIN`, `ORDER BY`, foreign-key column on growing table, filter + sort. Check migrations before adding. Unsure -> read query plan. SQLite can't use partial index when predicate value is bound parameter. Drop unused index.
- Every growing table: retention stated (what prunes, or why forever). History follows history retention settings. Pruning batched + indexed.
- Store only what restart needs: identity, source, location, operator intent, settings, checkpoint of what is held. Never rates, counters, statuses, anything recomputed on start. Per new column: state what recovery loses without it.
- Blobs:
  - Opaque: no filter, sort, join, count on contents. Queried value -> own column + index.
  - Not in rows lists read. Own table keyed by owner id, fetched one by key, only when used. No `SELECT *` on blob table.
  - Size bounded at write, reject past bound. Megabyte-capable payload: own keyed table or file (row holds path, length, hash); no list/scan reads it. Bulk data (piece data, article bodies, logs) never DB blob. Existing exception, not pattern: `active_jobs.nzb_zstd`, `job_history.nzb_zstd` in job row, read by job id at activation only; no list selects them; no new blob in list-read row.
  - No large-blob rewrite for small change. Frequent progress = rows or compact bitmap at bounded rate.
  - Version/format tag. Decode failure handled, no panic.
  - JSON columns: same rules, and must earn keep: demonstrable value over columns/rows, stated in the change. No hidden queryable fields, no enums, no unbounded lists.
- Writes take writer gate (`StoreDatastore::write_exec()`; reads `read_exec()`); enforced by `clippy.toml` + `write_guard_tests.rs`.
- No read inside write transaction, except freshness check on value being updated. Gather inputs first.
- Schema change = migration: forward-only, safe on 10,000-job DB without long write lock, batched backfill, never loads table into memory. SQLite + Postgres both supported.
- Online migration shows status: one that runs while the instance waits (start-up or blocking, not background backfill) reports what it is doing + how far, where the user sees it. No silent wait.
- Secrets at rest: encrypted with instance key, never logged. Delete owner -> delete its rows + files.

## Architecture

- Clean architecture: engines + domain logic independent of transport, storage, UI. Dependencies point inward.
- Seams earn keep: trait where two implementations exist or are coming, where boundary needs test double, where dependency must stay swappable. Trait-based, object-oriented where it adds value. No interface with one caller and no second use in sight.
- DRY, one canonical path: reuse existing helper. New functionality -> one canonical path. New requirement extends existing canonical path, never a parallel one. Two paths for one job -> report.
- GraphQL additions match schema conventions: naming, nullability, input + payload shapes, enums, coded errors, pagination. Read neighbouring types first.

## Reliability

- No panics in product code: no `unwrap`, `expect`, `panic!`, unchecked index, unchecked arithmetic on external values outside tests. Error returned typed; never swallowed, never logged-and-dropped.
- Every remote call has timeout. Retries bounded, backoff + jitter, idempotent operations only.
- Concurrency owned + bounded: every channel/queue has bound + backpressure answer. Every spawned task has owner that cancels it on shutdown; no detached task. State cancel-safety for anything raced in `select!`.
- Crash safe: multi-step operation survives kill at any point; resumes or rolls back on restart. File = temp name, sync, rename.
- Memory follows use: never pre-allocate because a limit allows it. No table, buffer, pool, arena or channel sized to a cap, a setting or a budget up front. A structure starts small, grows as the feature is used, and gives memory back to the host when use falls. A limit is a ceiling, not a reservation. An idle or unused feature costs near nothing at any configured size. State what does not shrink and why.
- Memory bounded: stream, not buffer. Every cache has size bound + eviction. No collection sized by external input.
- Untrusted input bounded before parse: NZB, article headers, archives, PAR2, indexer + provider responses (torrent input: see Security).
- Time: store UTC; durations by monotonic clock; clock injected.
- Bug fix carries regression test that fails before the fix.

## Paths

- Handle non-UTF-8 names, case-insensitive filesystems, Unicode normalization, symlinks, long paths, cross-device moves.
- Never follow a path out of its managed root. Resolve + check before acting.
- Compare paths as the filesystem does, not as strings.

## Compatibility and dependencies

- Released API kept: GraphQL fields, enum values, codes, facade answers + their meanings. Deprecate, never remove or repurpose. Never break what Scryer's client uses.
- New dependency earns place: stated reason, licence checked, maintained.
- `unsafe`: written safety argument at the block.

## Web

- Every view: loading, empty, error states.
- Accessible: keyboard reachable, labelled, sufficient contrast.
- Design-system components only.
- No explanatory helper text on screens: data, labels, actions.

## Logging

- No PII in logs, errors, events, metrics, diagnostics: no names, emails, addresses, account ids, tokens, credentials, bodies carrying them. Identities and tracker URLs: see Security + Private trackers.
- Log volume bounded: no line per item in hot loop (article, piece, packet, peer); repeated lines throttled. New background work ships with metrics.

## Job status: Partial

Partial = at least one truly usable file delivered: complete end file user can open, on disk, after every unpack. None usable = Failed.

- Not usable: archive volume arrived whole, split part, recovery file (PAR2, PAR3, `.rev`), SFV, any member that exists to make something else.
- One `.mkv` in five-volume RAR, one volume lost, no rebuild: Failed. Two files in archive, one unpacked whole: Partial.
- No recovery, three plain files, one lost an article: Partial (two usable).
- Derive from delivered usable outputs. Never from "some members/volumes/articles arrived".

## Archive matrix and extended campaigns

- Matrix = every test under `archive_schedules::`, `sevenz_store::schedules::`, `repair::par2::tests::schedules::`, `direct_store::tests::par2_schedules::`, `par2_completion::schedules::`. Default nextest profile (`.config/nextest.toml`) excludes those modules whole. Regression test needed on every PR lives outside them.
- Extended = `archive_schedules::extended`, `sevenz_store::schedules::extended`. Separate from matrix, far larger.
- Run locally only on operator's explicit request for that one. "Test", "validate", "fix", "finish" != request. Matrix request != extended.
- Matrix: `cargo nextest run -p weaver-server-pipeline --features archive-matrix --profile archive-matrix --run-ignored all --no-fail-fast`. Extended: `cargo nextest run -p weaver-server-pipeline --features archive-matrix --profile archive-matrix-extended --run-ignored all --no-fail-fast`. `archive-matrix` feature alone builds matrix targets (`archive_matrix_*`) + harness; one family: add `--test archive_matrix_<family>`.
- Exclusion only in default profile. CI test steps: plain `cargo nextest run`, no `-E`. No step, script, alias widens default suite. No `--ignore-default-filter`.
- CI runs both only from manually dispatched `archive-matrix-extended` workflow, sharded across Linux partitions. Never on PRs, pushes, release tags.
- Campaign profiles: flag at 5 min, end at 1 h (hang catch only). Keep each ignored campaign test to few minutes on idle runner: add shards.

## Test determinism

Same result on slow, loaded, shared runner as idle workstation. Depends on speed, load, core count, scheduling order = broken.

- Wait for asserted condition (state, event, row, message). Never elapsed time. No fixed sleeps.
- No assumed order between concurrent operations unless code under test guarantees it. Control background workers, pollers, schedulers, timers.
- Control time: paused/mocked clock, injected intervals, explicit triggers.
- Tie each wait to item under test: id, sequence number, or watermark taken before action.
- No deadlines/timeouts in tests, no elapsed upper bound. Runner bounds tests (`.config/nextest.toml`: flag 1 min, end 1 h).
- Flake: never longer timeout, sleep, retry. Remove race. Nothing observable to wait on -> report gap.

## Local dependency patches

- `[patch]`, or `path`/`git` dependency on crate outside repo: dev branch only, to prove change against unpublished crate.
- Forbidden in release branch, release commit, tag: publish crate, pin published version, remove patch + its `Cargo.lock` entries.
- Change adding one: say so in commit message, name crate version awaited.
- Exception: `artifact-trust`, `smb-share`, `scryer-media-auth`, `application-updater`. Not on crates.io and never will be. `git` dependency pinned by `tag` allowed in release branch, release commit, tag. Never `branch`, `rev` or `path` there. New crate on this list: operator approval.

## aws-lc-sys follows aws-lc-rs

- `aws-lc-rs` is the crypto library. A direct `aws-lc-sys` dependency is only for a raw call `aws-lc-rs` does not expose; prefer the `aws-lc-rs` API when one exists.
- The direct `aws-lc-sys` version is exactly the one the workspace's `aws-lc-rs` requires. Bump both in one change, never one alone.
- `Cargo.lock` holds one `aws-lc-sys`. A second version is a blocking finding.
- No `aws-lc-sys` feature that `aws-lc-rs` does not turn on (`all-bindings`, `bindgen`): several shipped targets have no prebuilt full bindings and would need bindgen. A raw function outside the default bindings is declared locally under the pinned version's symbol prefix.
- The release link compiles aws-lc to bitcode through `AWS_LC_SYS_CFLAGS` (`xtask/src/cross_lto.rs`). A raw call adds no C, no build script and no flag of its own.
- Each raw call: one small wrapper, its own `#[allow(unsafe_code)]` and SAFETY note, tested against a second implementation or published vectors.

## Web formatting

- `apps/weaver-web`: Prettier. `npm run format` there before committing web change.
- `npm run format:check` in CI + release script. Failure blocks.
- Never widen `.prettierignore` or add `prettier-ignore` to pass a change. Only generated or byte-exact file gets entry.

## Playwright e2e specs

- Before any change under `e2e/playwright-weaver`: read `.agents/skills/e2e-playwright/SKILL.md`. Binding: durable ids, waits tied to item, no sleeps/timeouts, isolated fixtures, assert product behaviour.
- `npm run audit:selector-quality` (in `npm run audit`) enforces locator rules. Fix spec; never widen audit.

## Agents helping an operator

- Agent reaches Weaver via `POST /mcp` + API key. Key scope (READ, CONTROL, ADMIN) = agent scope; endpoint adds none.
- Closed tool set: `whoami`, `list_operations`, `describe_operation`, `run_query`, `run_mutation`, `read_diagnostics_section`, `search_service_logs`.
- All agent reads/changes = skill operation against schema `/graphql` serves, same guards. No agent-only field, resolver, route, error code.
- Two diagnostics tools: ADMIN only; return diagnostics bundle content via its collectors + sanitizer. No second redaction path.
- Mutation applied only after operator saw confirmation summary + call repeated with `confirm_token`.
- Agent decides on error `code` + `reason`, never message.
- Operator can disable endpoint (Settings > Security, or `WEAVER_MCP_ENABLED`). Off -> `MCP_DISABLED` before any other check.

## Operator skills stay current

- Every `skills/*/operations/*.graphql` embedded in binary, must validate against served schema (`http::mcp::operation_contract`). Schema change breaking an operation fixes it same change.
- Behaviour a skill describes changes (code, default, label, refusal): update skill same change.
- One named query/mutation per file. First comment line = purpose, max 100 chars.
- Skill text: only what landed source does. No model, agent product, AI company named.
