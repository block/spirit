# AGENTS.md

This file provides guidance for AI coding agents working on the Spirit codebase.

## Project Overview

Spirit is an **online schema change tool for MySQL 8.0+**, reimplementing [gh-ost](https://github.com/github/gh-ost). It applies `ALTER TABLE` statements to large tables without blocking reads or writes by creating a shadow copy, streaming binlog changes, and performing an atomic cutover via `RENAME TABLE`.

Spirit is designed for **speed** — it is multi-threaded in both row-copying and binlog-applying phases. The internal goal is to migrate a 10 TiB table in under 5 days. It has been demonstrated on a real 10 TiB table in ~65 hours.

**Key tradeoffs vs gh-ost:**
- Only supports MySQL 8.0+
- Does not support keeping read replicas within <10s lag
- Targets AWS Aurora environments (InnoDB only, no read-replica fidelity)

## Build & Run

```bash
# Build the spirit binary
cd cmd/spirit && go build

# Run a schema change
./spirit migrate --host=<host> --username=<user> --password=<pass> --database=<db> --statement="<ddl statement>"

# Other subcommands
./spirit move --help
./spirit lint --help
./spirit diff --help
./spirit fmt --help
./spirit archive --help
```

Spirit uses [Kong](https://github.com/alecthomas/kong) for CLI argument parsing with subcommands. The CLI structs are defined in `pkg/migration/`, `pkg/move/`, and `pkg/lint/` respectively.

## Requirements

- **Go 1.26+**
- **MySQL 8.0+** for running tests and performing schema changes
- **golangci-lint v2** for linting

## Testing

Tests require a running MySQL server. Provide the DSN via environment variable:

```bash
MYSQL_DSN="root:mypassword@tcp(127.0.0.1:3306)/test" go test -v ./...
```

If `MYSQL_DSN` is not set, it defaults to `spirit:spirit@tcp(127.0.0.1:3306)/test`.

### Running tests with Docker

```bash
cd compose/
docker compose -f compose.yml -f 8.0.42.yml down --volumes
docker compose -f compose.yml -f 8.0.42.yml up mysql test --abort-on-container-exit
```

### Test utilities

The `pkg/testutils/` package provides helpers used across all test files:

- `DSN()` / `DSNForDatabase(dbName)` — returns the MySQL DSN from the environment or default
- `NewTestTable(t, name, createSQL)` — creates a test table with automatic cleanup (see below)
- `CreateUniqueTestDatabase(t)` — creates a unique temporary database with automatic cleanup via `t.Cleanup()`
- `RunSQL(t, stmt)` / `RunSQLInDatabase(t, dbName, stmt)` — execute SQL against the test MySQL

#### `NewTestTable` — preferred way to create test tables

`NewTestTable` handles the full lifecycle of a test table: drops any pre-existing table and Spirit artifacts (`_new`, `_old`, `_chkpnt`), runs the CREATE TABLE, provides a `*sql.DB` connection for verification queries, and registers `t.Cleanup()` to drop everything when the test finishes.

```go
tt := testutils.NewTestTable(t, "mytable",
    `CREATE TABLE mytable (
        id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
        name VARCHAR(255) NOT NULL
    )`)

// Seed with ~1000 rows using INSERT...SELECT doubling
tt.SeedRows(t, "INSERT INTO mytable (name) SELECT 'a'", 1000)

// Use tt.DB for verification queries after migration
var count int
tt.DB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM mytable").Scan(&count)
```

**`SeedRows` API:** The `insertSelectSQL` argument is an `INSERT INTO ... SELECT` statement **without a FROM clause**. `SeedRows` appends `FROM dual` for the initial insert, then `FROM <table>` for each doubling iteration until the target row count is reached. This design means the same SQL expression works for both the seed and the doubling, and SQL functions like `RANDOM_BYTES()` or `UUID()` can be used naturally.

```go
// Simple seeding — produces ~4096 identical rows (different auto-increment IDs)
tt.SeedRows(t, "INSERT INTO mytable (name, val) SELECT 'seed', 1", 4096)

// With SQL functions — each row gets unique random data
tt.SeedRows(t, "INSERT INTO mytable (pad) SELECT RANDOM_BYTES(1024)", 100000)
```

**When NOT to use `SeedRows`:**
- Tables with composite PKs where you need unique key pairs — use a loop with `RunSQL`
- Rows with specific distinct values needed for the test logic (e.g., inserting specific data that will violate a constraint)
- A second seed of the same table: the target counts every existing row, so `SeedRows` fails on a table that already holds `targetRows` rows. To seed several values, seed once and `UPDATE` the rows (e.g. `SET status = ELT(1 + id % 3, 'a', 'b', 'c')`)

#### `NewTestRunner` — preferred way to create migration runners (migration package only)

`NewTestRunner` is defined in `pkg/migration/helpers_test.go` (only available within the `migration` package tests). It eliminates the repeated `mysql.ParseDSN` / `NewRunner(&Migration{...})` boilerplate:

```go
// Simple migration
m := NewTestRunner(t, "mytable", "ENGINE=InnoDB")
require.NoError(t, m.Run(t.Context()))
assert.NoError(t, m.Close())

// With options
m := NewTestRunner(t, "mytable", "ADD INDEX idx_a (a)",
    WithThreads(1),
    WithTestThrottler(),
)
```

For tests that use full SQL statements (e.g., `ALTER TABLE ... ADD KEY ... SECONDARY_ENGINE_ATTRIBUTE=...`), use `NewTestRunnerFromStatement`:

```go
m := NewTestRunnerFromStatement(t, "ALTER TABLE mytable ADD COLUMN c INT", WithThreads(1))
require.NoError(t, m.Run(t.Context()))
assert.NoError(t, m.Close())
```

For tests that need to call `Migration.Run()` directly (e.g., testing error paths, replica DSN, or the `Migration` struct API), use `NewTestMigration`:

```go
m := NewTestMigration(t, WithThreads(1), WithStatement("ALTER TABLE mytable ENGINE=InnoDB"))
require.NoError(t, m.Run())
```

Available options: `WithThreads(n)`, `WithWriteThreads(n)`, `WithSkipAutoscaling()`, `WithStatement(sql)`, `WithTestThrottler()` (paces the copy at 1s per chunk), `WithCopyStalledAfterChunks(n)` (copies n chunks, then holds the copy until cancel), `WithDeferCutOver()`, `WithDBName(name)`, `WithHost(host)`, `WithReplicaDSN(dsn)`, `WithReplicaMaxLag(d)`, `WithSkipDropAfterCutover()`.

**General test patterns:**
- Integration tests connect to real MySQL — there are no mocked database tests for core logic
- Use `CreateUniqueTestDatabase(t)` only for tests that run concurrent migrations or need full database isolation (e.g., `TestPreventConcurrentRuns`, `TestDeferCutOverE2E`)
- The `table` package provides a `MockChunker` for testing copier/applier without real chunking
- Test files live alongside their source files (e.g., `mysql_applier.go` / `mysql_applier_test.go`)
- Use `wg.Go()` (Go 1.26+) instead of `wg.Add(1)` + `go func() { defer wg.Done(); ... }()`
- Use `tt.DB` for DML in concurrent goroutines — no need to open a separate `*sql.DB` connection
- To wait for a statement to reach the server, or to check whether a session is still there, poll `performance_schema.processlist`, not `information_schema.processlist`. From MySQL 9.7, `information_schema.processlist` fails with error 3854 while any running statement's text holds a 4-byte character ([MySQL bug 121434](https://bugs.mysql.com/bug.php?id=121434)); other packages' tests run such statements concurrently. `performance_schema.processlist` was added in MySQL 8.0.22, so it exists on every version CI tests (the oldest is 8.0.42); revisit this if an older version is ever supported. Its `state` column reports stage names for some statements (an in-place `ALTER` shows `alter table (read PK and internal sort)`, not `altering table`); `Waiting for table metadata lock` matches in both tables. On 8.0.43 and 26.7, a killed session left `performance_schema.processlist` no later than it left the server's thread list in every measured try; MySQL does not document this, so re-measure before relying on it for another version; `performance_schema.threads` can keep a killed session for a few hundred milliseconds longer, so do not use it to confirm a session is gone. Absence from `performance_schema.processlist` proves a session exited only if performance_schema recorded that session: it omits sessions it has no thread instance for, and every session when performance_schema is disabled. So a test asserting a session is gone should first have seen that session listed (the CI servers run with performance_schema on and its instances autosized). Production code reads neither table: `dbconn.KillSessionAndWait` repeats the `KILL` instead

## Linting

```bash
golangci-lint run
```

The project uses golangci-lint v2 with `gofmt` and `goimports` formatters enabled (see `.golangci.yaml`).

## Architecture

```
cmd/
  spirit/     → Single CLI entry point with subcommands: migrate, move, sync, lint, diff, fmt, archive

pkg/
  migration/  → Orchestrator for single-table schema changes (main entry point)
  move/       → Orchestrator for multi-table cross-server migrations
  change/     → change.Source abstraction + binlog implementation (acts as MySQL replica)
  copier/     → Parallel row copying (DBLog-style buffered algorithm)
  applier/    → Write layer for target tables (single-target and sharded)
  table/      → Chunking strategies (optimistic, composite, multi)
  checksum/   → Post-copy data verification (CRC32 + BIT_XOR)
  check/      → Pre-run, preflight, post-setup and cutover checks, by phase and runtime (migration, move, datasync)
  dbconn/     → MySQL connection management, TLS, retries, locking, kill logic
  statement/  → SQL parsing via pkg/parser (ALTER, CREATE, DROP, RENAME)
  lint/       → Static analysis framework for schemas and DDL (built-in linters)
  fmt/        → Schema file formatter (canonicalize CREATE TABLE .sql files)
  archive/    → Row archiver (experimental): moves the rows a query matches into a staging table, one chunk per transaction, then renames it to the destination
  throttler/  → Rate limiting interface (noop, mock, replica-lag based)
  status/     → State machine and progress reporting
  runtime/    → Runner pieces shared by the triplet: status block, Progress report, fatal change-feed handler, Run lifecycle
  metrics/    → Metric types for observability
  buildinfo/  → Build version and metadata
  utils/      → Shared helpers with no spirit dependencies (see "Shared helpers" below)
  testutils/  → Test helpers (DSN, database creation, SQL execution)

compose/      → Docker Compose configs for MySQL test environments
scripts/      → Build and run helper scripts
```

### Data flow (schema change lifecycle)

1. **Attempt Instant/Inplace DDL** — if the change is metadata-only, apply directly
2. **Create shadow table** (`_<table>_new`) with the altered schema
3. **Start change source** — subscribe to row events for the source table (binlog today; VStream / other backends can plug in via `change.Source`)
4. **Copy rows** — parallel chunked copying from source to shadow table
5. **Post-copy phase** — drain binlog backlog, run `ANALYZE TABLE`, run the **initial checksum** (correctness gate for cutover)
6. **Sentinel wait** (optional, `--defer-cutover`) — block before cutover until `_spirit_sentinel` is dropped; a **continuous checksum** loop runs in the background and re-verifies the data, interrupted on sentinel drop. It never repairs: a divergence aborts the run, and the resumed run's initial checksum repairs it
7. **Cutover** — atomic `RENAME TABLE` swap (source ↔ shadow)

### Key design decisions

- **Dynamic chunking**: chunk size auto-adjusts against a target based on the 90th percentile of the last 10 chunks, rather than a fixed row count. The copier targets an in-memory *byte budget* (`--target-chunk-size`, default `table.DefaultTargetChunkBytes` = 16 MiB); the checksum targets a *chunk time* (`table.ChunkerDefaultTarget` = 5s, a constant — there is no `--target-chunk-time` flag).
- **Change row map**: binlog changes are deduplicated in a map before flushing, so a row updated 10 times is only copied once.
- **High watermark optimization**: binlog changes above the copier's current position are discarded (only for auto-increment PKs).
- **Checkpoint/resume**: progress is saved periodically; interrupted migrations resume automatically with ~1 minute of lost progress.

## Package Details

Each package has its own `README.md` with detailed documentation. Key packages to understand:

### `pkg/migration`
The main orchestrator. `runner.go` contains the core migration loop. `Migration` struct is the Kong CLI binding. The `Run()` method drives the full lifecycle. See `cutover.go` for the atomic rename logic.

**Concurrency:** migrations serialize per-table via `dbconn.AdvisoryLock` (a `GET_LOCK` per table) — two migrations on the same table block each other, but different tables run concurrently. Atomic multi-table migrations (`--statement` with several `ALTER`s) additionally take a **schema-scoped** lock (`dbconn.WithMultiTableSchemaLock`), so only one runs per schema at a time: they all coordinate through one fixed-name `_spirit_checkpoint`/`_spirit_sentinel` and must not overlap. A second one fails fast in `Run`. Single-table migrations are unaffected. (User-facing: README "Atomic Multi-table changes".)

### `pkg/change`
Defines the `change.Source` interface — the abstraction spirit uses to consume row changes — and the binlog-backed implementation behind `NewBinlogClient`. The binlog backend acts as a MySQL replica using [go-mysql](https://github.com/go-mysql-org/go-mysql); future backends (e.g. Vitess VStream) can plug in by implementing `Source`. Resume positions are opaque strings (`Position` / `StartFromPosition`) so callers never parse implementation-specific formats. One subscription type — the **bufferedMap** — stores the full row image from the change feed and writes via the applier. It has two internal flush modes:
- **Map mode** (default for memory-comparable PKs) — keeps one entry per PK in a map; multiple events on the same PK dedupe to the latest image. Used for integer/binary PKs where Go map-key equality matches MySQL row identity.
- **Queue mode** (post-copy for non-memory-comparable PKs like `VARCHAR` collations) — FIFO queue preserving binlog order. Required because case-insensitive collations break the map-key-equality assumption. Slower; only entered after `SetWatermarkOptimization(false)`.

The applier issues `REPLACE INTO target VALUES (...)` from inline row images (not `SELECT FROM source`), which sidesteps the binlog/visibility race that motivated `binlog_row_image=FULL` (see #746) and makes flushes order-independent for swap-pair workloads (see #847). REPLACE may delete rows on unique-key conflicts as well as PK conflicts — those rows are re-inserted by their own events in subsequent batches, so the destination is *eventually consistent* between batches and converges once every event for each affected PK has been applied.

### `pkg/copier`
One algorithm: a DBLog-style **buffered** producer/consumer pattern, used for both single-server schema changes and cross-server migrations (`pkg/move`). Reads rows into Spirit and writes them through the applier (`CopierConfig.Applier`, required non-nil), taking no locks on the source. The legacy *unbuffered* copier (`INSERT IGNORE INTO ... SELECT` directly in MySQL, behind `--unbuffered`) has been removed.

### `pkg/table`
Three chunker implementations:
- **OptimisticChunker** — for `AUTO_INCREMENT` single-column PKs (fast path)
- **CompositeChunker** — for composite or non-auto-increment PKs
- **MultiChunker** — wraps multiple child chunkers for multi-table operations

### `pkg/statement`
Uses [pkg/parser](pkg/parser/README.md) (Spirit's MySQL-only fork of the TiDB parser) for SQL parsing. If a DDL cannot be parsed, Spirit cannot execute it. `create_table.go` provides structured `CREATE TABLE` parsing (the `CreateTable` struct and its parse/diff methods).

**Canonicalization pipeline:** MySQL rewrites many constructs when it stores a table (inline `PRIMARY KEY`/`UNIQUE` → table-level, column `CHECK` hoisted to table-level, `int(11)` → `int`, the legacy `BINARY` attribute → a `_bin` collation). To stop a hand-written schema from diffing spuriously against a live `SHOW CREATE TABLE`, `ParseCreateTable` runs a registry of **canonicalization rules** over the parsed `CreateTable` before returning it. Each rule is a `Canonicalizer` (`canonicalize.go`) that self-registers via `init()` in its own `canonicalize_*.go` file and rewrites the struct's fields in place (never `Raw`). Rules run after the struct is fully parsed, so they are order-independent. Consequence: `CreateTable.Diff` **assumes canonicalized input**. The parser already folds most type *aliases* (`BOOL`→`tinyint(1)`, `SERIAL`→`bigint unsigned … UNIQUE`, `INTEGER`→`int`), so rules only handle what the parser leaves alone. See `pkg/statement/README.md` for the full concept and rule list.

### `pkg/lint`
Built-in linters auto-register via `init()`. Each linter is in its own file (`lint_<name>.go`). To add a new linter, create a new file following the existing pattern and implement the `Linter` interface from `linter.go`.

### `pkg/dbconn`
Handles connection management including:
- Retry logic for transient errors (`RetryableTransaction`)
- TLS auto-configuration (including RDS CA auto-detection)
- Advisory locking (`GET_LOCK`) and table locking (`LOCK TABLES`)
- Force-kill mechanism via `performance_schema` to unblock metadata locks

## Keeping the runner triplet in sync

`pkg/migration`, `pkg/move`, and `pkg/datasync` each have a `runner.go` that drives the **same lifecycle skeleton**:

> setup (connect, resolve tables, create checkpoint table) → copy rows → post-copy (drain binlog, restore deferred indexes, ANALYZE, initial checksum) → *[migration/move: sentinel wait + atomic cutover] / [datasync: run continuously]* → close (teardown + checkpoint quiesce).

These three runners began as copy-paste forks and **drift silently** — a safety fix applied to one is easy to forget in the others, and nothing fails to compile when it's missed. The standing rule:

> **When you add or change anything in a runner's lifecycle, check whether it applies to the other two and port it — or, better, extract it into a shared package.** If a difference is genuine and can't be unified, *parameterize* it (pass a callback/config) rather than re-forking the surrounding logic.

### What is already shared (don't re-implement these)

| Concern | Shared home | Used by |
|---|---|---|
| Status + checkpoint loops (`WatchTask`) and the `State` machine | `pkg/status` (`Task` interface: `Progress`/`Status`/`DumpCheckpoint`/`Cancel`) | migration, move, datasync |
| The periodic `Status()` block, `Progress()` and its throttle status | `pkg/runtime` (`Snapshot`, built per call; subsystems read lazily through `Source`) | migration, move (datasync has its own states) |
| Which fatal change-feed reasons keep the checkpoint, and the operator message | `contract.FatalReason.PreservesCheckpoint` / `change.FatalAdvice` | migration, move (datasync keeps its checkpoint) |
| The fatal change-feed handler (`change.ClientConfig.CancelFunc`): the `>= CutOver` no-op guard, `ErrCleanup`, the checkpoint drop, the `status.FatalAbort` cause (marked on the `Lifecycle` before the drop, so `Run` names it even if a phase fails on the dropped table before the cancel), all once | `pkg/runtime` (`FatalGate.Trip`; the runner supplies its noun, checkpoint drop and `Lifecycle` in `FatalTarget`) | migration, move (datasync records the cause and keeps its checkpoint: `recordFatal`) |
| A Run invocation's cancel function (`Begin` derives the context and returns the deferred `end`, which puts the first recorded fatal-abort cause in the result before it cancels: in place of `context.Canceled`, and ahead of any other error; `Cancel` with a nil cause is an operator cancel) and its `status.WorkflowResult` evidence | `pkg/runtime` (`Lifecycle`, a named field — the runner forwards `Cancel`/`Abort`/`Result`, so its public API does not grow the evidence setters) | migration, move, datasync (datasync reports no `Result`) |
| The throttler setup resolves while `Progress` and the feed's `UnderLoad` already read it | `pkg/runtime` (`SharedThrottler`) | migration, move (datasync reads its load signal under `progMu`) |
| The copy aggregate reported when the copy ends, net of the rows restored on resume | `pkg/runtime` (`RecordCopyCompleted`) | migration, move, datasync |
| The cutover attempt loop: attempt count (`dbconn.DBConfig.MaxRetries`; below 1 is one attempt), exponential backoff (`CutoverInitialBackoff` 100ms doubling to `CutoverMaxBackoff` 10s), every failed attempt's error kept as `attempt N: …` and joined, cancel checks before each attempt and during the backoff. Which failures stop the loop is the runner's: its `StopFunc` classifies only the current attempt's error, and it supplies its own cancel and exhausted results (migration re-checks whether its rename committed in each) | `pkg/runtime` (`RetryCutover`) | migration, move (datasync has no cutover) |
| Fitting the checksum's read bounds (start and ceiling) to `--max-connections` | `dbconn.ReadBoundsForPool` (the runner supplies its reserve and how many connections one reader holds on the busiest pool) | migration, move, datasync |
| Checkpoint table (one schema + create/drop/exists/write/read) | `pkg/checkpoint` (`Table` + `Mode`) | migration, move, datasync |
| Checks: configuration, privileges, version, table and schema-object refusals. Each check registers once with a `Phase` mask and a `Runtime` mask (`check.Migration`, `check.Move`, `check.Sync`); `RunChecks` runs only the caller's. `Resources` describes the run as sources and targets, so a shared check is written once; a runner-specific rule is a runtime test inside the check (e.g. sync's `configuration` skips `performance_schema`), and a different *policy* is a different check (move refuses source schema objects in `source_schema_objects`, sync logs them in `unsynced_source_objects`). A new check goes in `pkg/check`, registered for every runtime it applies to | `pkg/check` (`RunChecks`, `Resources`, `Checks`) | migration, move, datasync (datasync skips `configuration` for an injected `change.Source`) |
| Sentinel cutover gate (`Create`/`Exists`/`Wait`) | `pkg/sentinel` | migration, move (datasync has no cutover) |
| Lockless (optimistic) checksum, N sources × M targets | `pkg/checksum` `LocklessChecker` | move (always), datasync (always), migration (default; `--legacy-checksum` selects `SingleChecker`) |
| Row copy, write layer, chunking, change feed, connections, throttling | `pkg/copier`, `pkg/applier`, `pkg/table`, `pkg/change`, `pkg/dbconn`, `pkg/throttler` | all |
| Aurora load throttling, always on when the watched server is Aurora (`throttler.AuroraSetup`: threads + commit-latency throttlers and their monitor pool; `--max-commit-latency`, default `100ms`, `0` disables — same semantics in all three). Open the monitor pool with `dbconn.MonitorOpener`, build with `throttler.BuildAurora` (the probe field tests replace), release a result with `AuroraResult.Close` | `pkg/throttler`, `pkg/dbconn` | migration (its source), move (every target), datasync (its target) |
| Shared CLI flags: `--threads`, `--write-threads`, `--max-connections`, `--target-chunk-size`, `--max-commit-latency`, `--skip-autoscaling`, `--checkpoint-max-age`, `--tls-mode`, `--tls-ca` (one Kong struct embedded anonymously in `Migration`/`Move`/`Sync`; `Validate`, `Normalize` for programmatic zero values, `ApplyTo` for the `dbconn.DBConfig`) | `pkg/flags` (`Common`) | migration, move, datasync |
| Cutover CLI flags: `--force-kill-after`, `--lock-wait-timeout`, `--defer-cutover` (`Validate`, `ApplyTo`, and `WaitsOnSentinel` — `DeferCutOver` — which decides whether the run blocks on the sentinel; only a deferred run waits, so a sentinel left behind by another run never holds a cutover nobody deferred) | `pkg/flags` (`Cutover`) | migration, move (datasync has no cutover and takes no table locks) |
| Aurora autoscaling setup: the engage/disable decision, bounds derivation and logging, sized from the same `AuroraResult` that built the throttlers | `pkg/concurrency` (`Engage`, `Derive`, `Plan`) | migration, move, datasync |
| `Close` teardown order: cancel, wait for the checkpoint dumper, run every step and join the errors | `pkg/runtime` (`Lifecycle.Teardown`; the runner supplies its steps) | migration, move, datasync |
| Aurora autoscaling (on by default; `--skip-autoscaling` disables it) building blocks: instance-derived bounds (`autoscale.MinVCPUs`/`IsSmallInstance`/`ReadBounds`/`WriteStart`/`FlushBounds`/`ClientCeiling`), write-ceiling rule (`throttler.ResolveMaxWriteThreads`, fed by `AuroraResult.RedoAware`), copy-phase read/write controller (`copier.AutoscaleConfig`), checksum controller (`checksum.AutoscaleConfig`), feed flush narrowing (`throttler.GradualOnly` → `change.ClientConfig.UnderLoad`), throttle status (`throttler.Describe`) | `pkg/autoscale`, `pkg/throttler`, `pkg/copier`, `pkg/checksum`, `pkg/change` | migration, move, datasync |

How the recently-unified pieces handle per-tool differences, as patterns to copy:

- **`sentinel.Wait`** takes the two genuinely runner-specific steps as callbacks (`RunChecksum`, `InvalidateWatermark`) — e.g. migration scopes its watermark `UPDATE` by `statement` (its checkpoint table is shared across multi-table migrations) while move blanks the whole per-move table. The poll/timeout/continuous-checksum-lifecycle orchestration is shared; only the divergent bits are injected.
- **`status.WatchTask`** is consumed via a small interface (`status.Task`); each runner keeps a `var _ status.Task = (*Runner)(nil)` assertion so a signature drift fails the build. A checkpoint-write failure is **fatal** here: it calls `Abort(status.FatalAbort(err))` when the runner implements `status.Aborter` (migration and move do, each with a `var _ status.Aborter = (*Runner)(nil)` assertion), so `Run` returns the checkpoint error instead of `context.Canceled`; otherwise it calls `Cancel()` (datasync, which records the fatal cause inside its own `DumpCheckpoint`). Don't reintroduce a loop that swallows it, and implement `Aborter` in a new runner.
- **`checksum.NewChecker`** is the one construction path for both checkers — there is no per-checker constructor. `CheckerConfig.Lockless` selects `LocklessChecker`, false selects `SingleChecker`; nothing else does (the applier is only the repair write path, and for lockless the source of the target list via `GetTargets`). `SingleChecker` is one source against one server; `LocklessChecker` is N sources against M targets, each chunk's CRCs XORed and counts summed across every server. **Lockless is intended to replace Single**: keep Single-only code in `pkg/checksum/single*.go` and new shared code off concrete checker types, so removing Single stays a deletion. Whether a confirmed stable divergence *aborts* or *self-heals* is decided by the method, not by configuration: **`Run` repairs, `RunContinuous` never does**, for both checkers and every runner. `Applier` is therefore required — the factory builds the `Recopier` from it. `Run` (the initial checksum of migration, move and datasync) repairs a mismatched chunk and gives up only once repeated passes keep re-finding one — with `ErrVerificationUnresolved` at `MaxPasses` for the lockless finite gate. `RunContinuous` (the sentinel wait for migration and move; everything after the first clean pass for datasync) returns `ErrPermanentDivergence` (fail loud), and the resumed run's initial checksum repairs it. Each runner reuses its one checker for both. Do not reintroduce a policy field (`FixDifferences`, `DivergenceIsFatal`, block/spirit#994): each was a way to misuse the API. Only the *shape* of the repair varies: `mysqlRecopier` when `CheckerConfig.TargetDB` names a second server (datasync), `chunkRepairer` otherwise — it deletes the range on every target and reads it from every source (migration, which is also the only one with a `ColumnMapping` to honour, and move). `TargetDB` is lockless-only because `SingleChecker` locks and snapshots exactly one server — not because a cross-server serialization point is impossible: it can be manufactured by locking every source and target, draining every feed to empty under those locks, and opening a `REPEATABLE READ` transaction per server inside that window, which is what the removed `DistributedChecker` did. Its cost scales with the topology, which is why block/spirit#1281 replaced it with lockless aggregation rather than reviving it. A checker owns the feed's periodic flush for the duration of a run unless the caller sets `ExternalFlushLoop`, which datasync does because its flush loop runs for the whole process. Pacing is not configurable either: `RunContinuous` paces passes with `LocklessMinPassInterval`, and the finite gate with `RetryDelay`, because a cut-over is waiting on the answer.
- **`pkg/sentinel`** takes the schema from the connection (`DATABASE()` / unqualified DDL), not a passed-in schema name, so it works under Vitess. Prefer this pattern for new helpers — point the `*sql.DB` at the right schema rather than threading a schema string. `pkg/checkpoint` follows it too.
- **`pkg/checkpoint`** owns the one checkpoint-table schema and its create/drop/exists/write/read, keyed on the connection's selected schema (`DATABASE()` / unqualified, like sentinel). `Write` keeps a **single row** (`REPLACE` on `id=1` — atomic, so a crash never leaves no checkpoint, and bounded). Two `Mode`s differ only in `Create`: `Transient` (DROP+CREATE — a checkpoint for one finite run: single-table & atomic multi-table migration, move) vs `Persistent` (CREATE IF NOT EXISTS, never cleared — a continuous run: datasync, whose existence is its resume signal). Resume *policy* stays per-runner (statement match, collision, max-age, multi-source positions, datasync's three-state `Exists` routing); the package interprets no watermarks. `checkpoint.IsIncompatible` tells an unreadable cross-version checkpoint apart from a transient read error, so recovery never fires on a blip — migration falls back to a fresh run; datasync recovers under `--force` (drops the target DB).

- **`concurrency.Engage`** is the one autoscaling setup. Every runner builds one `AuroraSetup.Build` result per watched server and passes it to `Engage` (migration in `setupAutoscaling` before resume/fresh setup, move and datasync in `setupThrottling` → `setupAutoscaling`), so the signal they scale against is the one throttling them. The engage rule is one rule for all three, skipped entirely under `--skip-autoscaling`: one Aurora target below `autoscale.MinVCPUs` (`autoscale.IsSmallInstance`; checked before the every-target signal rule, so a non-Aurora sibling cannot bypass it) selects small-instance mode (`Plan.SmallInstance`): fixed single read/write threads, a 1 MiB `TargetChunkSize` and a flush width of 1, with no controllers; otherwise autoscaling engages when every target has a usable Aurora signal, and nothing changes when one does not. So on Aurora the thread counts always come from the instance. Move and datasync must take the plan's flush shape when `SmallInstance` is set even though `Engaged` is not. Topology is parameterized, not forked: `concurrency.Target.Shards` (move's co-located schemas) and `Request.Sources` (move's feeds). With several targets `Derive` sizes from the smallest and splits the client write budget across them; move scales every shard in lockstep on one composite signal (the busiest host). Shards sharing a server divide its checksum read and write bounds, but not the copier's read bounds (`Plan.CopyReadStart`/`MaxCopyReadThreads`): a copy reader reads only the sources, so move keeps a separate copier start count from the checksum's `--threads`. Bounds are derived once at startup (including resume), so a target instance resize needs a restart. After `Engage`, each runner fits its read bounds to its pool with `dbconn.ReadBoundsForPool`, supplying its own reserve (datasync's covers the flush it runs for the whole process and its repair writes) and how many connections one reader holds (move's source and target may share a handle). Write ceilings are not fitted: above the pool, workers wait for connections. No write controller runs after the copy: repairs are serialized one chunk at a time by both repairers and write at the applier's starting count.
- **`Lifecycle.Teardown`** is the shape of every `Close`: cancel the run, wait for `watchTaskWait`, then run every step in order and `errors.Join` the errors. The steps are each runner's, because each owns different resources (migration and move stop the applier; datasync leaves it to the copier and its checksum and does not own an injected applier, target or change source). Close a runner's change feeds before the throttler their `UnderLoad` callback reads, a throttler before its monitor pool, and the main pools last. Close each pool the runner owns with `dbconn.ClosePool`, which reports a connection still checked out: `sql.DB.Close` leaves it open, so its session and its locks would outlive the runner. This holds wherever the pool is closed, not only in `Close`: move closes its sources at the end of `Run`, and migration its replicas in `closeReplicas`, from `Close` and from the setup paths that fail after opening them.

### Deliberate differences (not drift)

These were reviewed and are intentional. Re-decide only if the reason stops holding.

- **Move's reverse window** writes with the configured `--write-threads` and has no monitor or autoscaling. It replays the live target's writes back to the old source after cutover, with no copy phase; throttling it would only make the fallback lag.
- **New-host mode is move-only.** Move treats its targets as new hosts when every target server holds under `dbconn.NewHostDataLimit` outside the move's tables (`Runner.detectNewHosts`; there is no flag); it then defers secondary indexes and floors writers at `autoscale.NewHostMinWriteThreads` (`concurrency.Request.NewHosts`). Migration writes to a serving source. Datasync's target may start serving while the sync continues, so datasync keeps `--defer-secondary-indexes` as an explicit option.
- **The copy's read workers scale on target load only in migration.** A migration's readers read the server its throttler watches. Move and datasync throttle on their targets while their readers read the sources, so they set `copier.AutoscaleConfig.IndependentReads` (`host.Disjoint` of the source and target endpoints). The read pool then scales on the applier queue alone, and target load sheds only writers. A source that is also a target server keeps the migration law. Because target capacity says nothing about a separate source, those runners also pass the sources to `concurrency.Engage` (`Request.ReadSources`), one `concurrency.Source` per source server: each server's budget is its `autoscale.ReadBounds` when Aurora with at least `MinVCPUs`, `SmallInstanceThreads` when Aurora below it, else the configured `Threads` (not Aurora, or a failed probe, which warns). The copy is capped by a budget whole; the checksum by the budget divided by `Source.Handles` (a checksum worker queries every source handle at once). The lowest bounds across servers apply, and caps only lower bounds.
- **Datasync's injected `change.Source`** (only datasync accepts one) must wire `Runner.TargetUnderLoad` as its `UnderLoad` callback itself; the built-in feeds of all three runners already wire theirs. Do not confuse the applier's copy/repair workers with synchronous change-feed flush concurrency.

When you add a checkpoint field, add it to `pkg/checkpoint`'s schema — it is shared by all three. When you add a teardown step, a new lifecycle phase, or a safety gate, grep all three `runner.go` files and decide explicitly: port, or extract. A difference you decide to keep goes in "Deliberate differences" with its reason.

## Contributing Philosophy

**Read [CONTRIBUTING.md](.github/CONTRIBUTING.md) before making changes.**

Key principles:
- **Safety over speed**: Consequences of bugs are serious (data loss in financial systems). Features must be *safe* and *designed to be enabled by default*.
- **Decisions, not options**: Non-default configuration options are poorly tested. Prefer sensible defaults over configuration knobs.
- **Conservative feature additions**: Features outside the core use case (AWS, MySQL 8.0/Aurora, InnoDB, no read-replicas) may not be accepted.
- **Tests are mandatory**: All PRs must include tests. Integration tests against real MySQL are the norm.

## Unsupported Features (Do Not Implement)

- **RENAME column** — some rename operations are intentionally not supported. Renaming primary key columns and dangerous overlap patterns (e.g., `RENAME COLUMN c1 TO n1, ADD COLUMN c1 ...`) are blocked. Simple non-PK column renames are supported.
- **ALTER/DROP PRIMARY KEY** — primary key must remain unchanged
- **Lossy conversions** (e.g., shortening VARCHAR below max data length)
- **FOREIGN KEYS or TRIGGERS** on migrated tables. Exception: `--enable-experimental-foreign-keys` (MySQL 9.7+, where cascades are in the binary log) supports a table's own foreign keys in `pkg/migration` only. A table other foreign keys reference stays unsupported, and so does `ADD FOREIGN KEY`. The `_new` table must have no foreign keys until the cutover lock adds them (see `pkg/migration/foreignkeys.go`): one on it would make parent-table deletes fail against the copy's rows
- **Read-replica fidelity** (<10s lag guarantees)

## Common Patterns

### Adding a new linter
1. Create `pkg/lint/lint_<name>.go` implementing the `Linter` interface
2. Register it in an `init()` function using `Register()` (defined in `registry.go`)
3. Create `pkg/lint/lint_<name>_test.go` with comprehensive test cases
4. Follow the pattern of existing linters (e.g., `lint_has_fk.go`)

### Adding a canonicalization rule
Canonicalization rewrites a parsed `CreateTable` so a user-written schema matches what MySQL stores (and reports via `SHOW CREATE TABLE`), preventing spurious diffs. It mirrors the linter registration pattern.

**All MySQL canonical-form handling belongs in this layer.** When the desired schema and the live `SHOW CREATE TABLE` disagree only in representation — parenthesization, display widths, inline vs table-level declarations, auto-generated names — fix it by adding a `Canonicalizer` rule, never by special-casing `Diff`, the parse helpers, or restore functions. Keeping every MySQL-ism in the registry is what keeps the rest of the code free of per-exception complexity: `Diff` and the parser assume canonical input and stay simple.
1. Create `pkg/statement/canonicalize_<name>.go` with a type implementing the `Canonicalizer` interface (`Name() string` + `Canonicalize(*CreateTable) *CreateTable`)
2. Register it in an `init()` function using `registerCanonicalizer()` (defined in `canonicalize.go`)
3. Mutate the **structured** fields of `CreateTable` (`Columns`, `Indexes`, …) and return the same instance — never touch `Raw`
4. Keep the rule order-independent (it runs after the struct is fully parsed) and follow an existing rule (e.g., `canonicalize_integer_display_width.go`)

### Shared helpers: look in `pkg/utils` first
Before writing a small helper (a percentile, a string/grant parser, an ENUM/SET element parser, …), check `pkg/utils/` for an existing one. If none exists and the helper has few dependencies — the standard library only, no other spirit package — add it to `pkg/utils` and export it, rather than as a private function in the package that first needs it. A private helper gets copied the second time another package needs it, and the copies then drift apart.

`pkg/utils` imports nothing from spirit, so every package can use it without an import cycle. Keep it that way. A helper that needs another spirit package belongs in that package instead:
- Identifier quoting goes in `pkg/dbconn/sqlescape` (`EscapeIdentifier`, `EscapeIdentifierList`).
- Helpers that run a query go in `pkg/dbconn`.
- MySQL error numbers come from `pkg/parser/mysql` (`ErrNoSuchTable`, …). Do not define local constants for them.

### Methods live in the file that defines their type
All methods (receivers) of a type go in the same file as the type's declaration. Do not split them into topic files such as `autoscale.go` or `helpers.go`. If a group of methods is a coherent unit with its own dependencies and wants its own file, give it its own type there (e.g. `rowSettler` in `pkg/checksum/lockless_settle.go`) instead of adding more methods to the original type. Some existing code does not follow this yet; do not add to it, and move methods back when you touch them.

### Working with the parser
All SQL parsing goes through `pkg/statement/` (built on `pkg/parser`, Spirit's fork of the TiDB parser). Do not parse SQL manually. The `Statement` type wraps parsed DDL and provides safety analysis methods.

### Database connections
Always use `pkg/dbconn` for MySQL connections. Never create raw `sql.Open()` calls in production code (test utilities are the exception). The `DBConn` type handles retries, TLS, and connection pooling.

### Error handling
Spirit is designed to fail safely. When in doubt:
- Return an error rather than silently continuing
- The checksum phase catches data inconsistencies — never skip it
- Prefer `assert.NoError(t, err)` in tests (from `testify`)

## CI/CD

GitHub Actions workflows (`.github/workflows/`):
- **linter.yml** — runs `golangci-lint` v2.14.0 on Go 1.27 (push to main + PRs)
- **mysql8.0.42-docker.yml** — integration tests against MySQL 8.0.42 (Aurora 3.10 LTS) with replication
- **mysql8.0.42-nogtid-docker.yml** — integration tests against a standalone MySQL 8.0.42 with GTIDs off (`nogtid.yml`): the only full-suite coverage of the binlog file+offset change source. Aurora MySQL also defaults to GTIDs off
- **mysql8.0.46-docker.yml** — integration tests against MySQL 8.0.46, the latest 8.0 release, with replication
- **mysql84-docker.yml** — integration tests against MySQL 8.4 with replication
- **mysql97-docker.yml** — integration tests against MySQL 9.7 with replication
- **mysql267-docker.yml** — integration tests against MySQL 26.7 with replication
- **mysql84-singleversion-docker.yml** — runs the version-agnostic "single-version" suite (build tag `singleversion`) once, against MySQL 8.4. It selects tests with a `-run` regex defined in the `singleversion-test` service in `compose/compose.yml`, so a new `singleversion` test must either match that pattern by name or be added to it — `go test` exits 0 when `-run` matches nothing, so a mismatch silently skips the test.
- **mysql-semisync-docker.yml** — integration tests against MySQL 8.4 with semi-sync replication and a delayed replica
- **mysql-xa-docker.yml** — XA transaction tests against MySQL 8.4 and 8.0.46, on their own server (XA events are visible to every change stream on the server)

Version-agnostic jobs (single-version, semi-sync, build-and-run) run on MySQL 8.4, the default image in `compose/compose.yml`, `compose/semisync.yml` and `compose/replication-tls/replication-ci.yml`. A job that targets a specific version adds an overlay file (`8.0.42.yml`, `8.0.46.yml`, `26.7.yml`, ...). Non-Aurora MySQL 8.0 is end of life; 8.0 releases are tested because Aurora MySQL 3 is based on them.
- **govulncheck.yml** — scans dependencies for known vulnerabilities
- **buildandrun-docker.yml** — build and run smoke test
- **release.yml** — release automation
