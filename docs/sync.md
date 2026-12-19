# Sync subcommand

> **Experimental.** `spirit sync` is under active development. The flags,
> behavior, and on-disk checkpoint format may change between releases. Today it
> supports **MySQL → MySQL** only.

The `sync` command performs an initial copy of a source schema into a target
and then **continuously applies the source's change stream** to the target
until it is interrupted (Ctrl-C / SIGTERM). Unlike [`move`](move.md), it does
**not** cut over — it is meant for keeping a target continuously up to date
(e.g. seeding and then tailing a replica of a dataset).

Basic usage:

```bash
spirit sync --source-dsn "user:pass@tcp(source-host:3306)/mydb" \
            --target-dsn "user:pass@tcp(target-host:3306)/mydb"
```

This copies all tables from the source database to the target database
(creating the target database and tables if they do not exist), then streams
changes until the process is signalled. On a clean shutdown it drains the
outstanding changes and records a checkpoint; a re-run resumes from that
checkpoint rather than re-copying from scratch.

The checkpoint also records how far verification has got, and whether a pass
has been clean yet, so a re-run resumes the verification instead of starting
it again:

- Before the first clean pass, a re-run continues the initial verification,
  which repairs what it finds, from where the last run stopped.
- After it, a re-run continues continuous verification from where the last
  run stopped, and reports the earlier clean pass as its own, so the sync is
  not set back to unverified by a restart. Continuous verification does not
  repair: a divergence it finds stops the sync and records that the next run
  must verify, and repair, from the beginning.

The rows below the recorded point were observed equal, and the resumed change
feed replays every change made since, including changes made while the sync
was stopped, so they stay verified.

That argument covers changes that reach the target through the sync, and only
those. What a resume does not do:

- It does not read the recorded prefix again, so a target row changed out of
  band (by something other than the sync) below that point is not found
  until the next pass that starts at the beginning of the table. After the
  first clean pass that is the next continuous pass; how long that takes
  depends on the size of the tables and the pass interval.
- A restart after the first clean pass does not repair. If the target has
  diverged, the sync stops instead, and the run after that verifies and
  repairs from the beginning.
- The copy is not run again: a resumed verification means the copy had
  finished, and the change feed keeps the copied rows current.

If the recorded point cannot be used, for example because a table's key has
changed, the run verifies, and repairs, from the beginning.

## How it differs from `move`

| | `move` | `sync` |
|---|---|---|
| Initial copy | yes | yes |
| Continuous replication | until cutover | until interrupted (no cutover) |
| Cutover | atomic rename | none |
| Source | MySQL | MySQL (a pluggable `change.Source` allows other producers) |

`sync` never writes to the source's tables, runs no `ANALYZE`, acquires no
source locks, and performs no cutover, so it can run against a replica. (It
can create a session-local temporary table, which a read-only server allows;
see [Requirements](#requirements).) The exact
source privileges depend on the change feed:

- **Built-in MySQL source** (default, from `--source-dsn`): needs `SELECT`
  on the source schema and `REPLICATION SLAVE` + `REPLICATION CLIENT` for
  the change stream. When the source does **not** have GTIDs enabled, the
  feed uses binlog file+offset coordinates and additionally needs `RELOAD` —
  that reader runs `FLUSH BINARY LOGS` to establish/advance its start
  position, so it is not a pure `SELECT`-only role even though it never
  modifies your data. See [GTID auto-detection](#gtid-auto-detection).
- **Injected `change.Source`** (e.g. a Vitess VStream supplied by
  a programmatic caller): the feed is driven entirely by that source, so the
  built-in binlog privileges (`REPLICATION *`, `RELOAD`) do not apply — only
  `SELECT` on the source schema is required for the initial copy. GTID
  auto-detection does not apply to an injected source.

With either feed, a source table with an `ENUM` or `SET` member reported with
a `?` also needs `CREATE TEMPORARY TABLES` on the source schema, including a
member that really is `?` (see [Requirements](#requirements)).

## Requirements

- **MySQL 8.0+** on both ends, checked at startup
- Source (built-in feed): `SELECT` + `REPLICATION SLAVE` + `REPLICATION
  CLIENT` privileges; plus `RELOAD` when the source does not have GTIDs
  enabled (the file+offset reader issues `FLUSH BINARY LOGS`). At startup sync
  checks the source's binary log configuration, the same check migrate and
  move run: `log_bin=ON`, `log_slave_updates=ON`, `binlog_format=ROW`,
  `binlog_row_image=FULL`, an empty `binlog_row_value_options`,
  `binlog_transaction_compression=OFF` and `binlog_order_commits=ON`. The
  check is skipped for an injected `change.Source`.
- Target: `TRIGGER` and `EVENT` on the target schema, so that sync can see the
  triggers and events it refuses (see [Schema objects](#schema-objects)).
- No `ENUM` or `SET` member with a character outside `utf8mb3` (such as a
  4-byte emoji). MySQL reports each such character as `?` in `SHOW CREATE
  TABLE`, which sync replays to create the target table, so sync refuses the
  table. A target table that exists already and stores such a member is
  refused too. Reading the members MySQL stores needs `CREATE TEMPORARY
  TABLES` on the schema whenever a member is reported with a `?`.

A source that cannot grant the built-in feed privileges must use a
programmatically injected `change.Source`; the CLI no longer has a mode that
runs without a change stream.

## Schema objects

Sync copies base tables only. Other schema objects are handled as follows:

| Object | Source | Target |
|---|---|---|
| View | skipped, logged | allowed |
| Procedure, function | logged | allowed |
| Trigger | logged | refused if it is on a table sync writes to |
| Event | logged | refused |

- **Source views** are skipped. They have no primary key and hold no data of
  their own.
- **Source triggers, procedures, functions and events** do not stop the sync.
  They are logged once at startup as not synced. The source stays live, and
  rows that they write on the source reach the change stream as ordinary row
  events (the built-in feed requires `binlog_format=ROW`), so the target still
  receives those rows. Sync does not refuse them: there is no cutover, so
  nothing is lost when sync stops. The startup log is
  best-effort. If a query fails, for example on a source endpoint that is not
  MySQL, sync logs the error at debug level and continues.
- **Target triggers** on a synced table or on the sync checkpoint table are
  refused. A trigger fires on every row sync applies, so rows could be written
  twice or diverge from the source, and the checksum's repairs would then
  contend with it. A trigger on a target table that sync does not write to is
  ignored.
- **Target events** in the target schema are refused. An event runs on its own
  schedule and can write to the tables sync owns.
- **Target views, procedures and functions** are allowed. They only run when
  something invokes them, and sync never does.

The target check runs at every start, a fresh sync and a resume, before sync
creates, drops or writes any target table. `--force` does not bypass it: drop
the trigger or event on the target and re-run. There is no re-check while the
sync runs; the continuous checksum is the backstop for an object added later.

The checks read `information_schema`, which lists only the objects the
connecting user has a privilege on: a trigger needs `TRIGGER` on its table, an
event needs `EVENT` on the schema, and a routine needs a routine privilege or
global `SELECT`. On the target, sync requires `TRIGGER` and `EVENT` on the
target schema and refuses to start without them, so a trigger or an event it
must refuse cannot be hidden from it. On the source, sync requires none of
them: an object the user cannot see is not logged.

## Autoscaling

On an Aurora target, sync chooses the thread counts from the instance size
and replaces `--threads` and `--write-threads`: with at least four vCPUs it
autoscales them; with fewer it runs in small-instance mode: 1 read thread, 1 write
thread, 1 concurrent change-feed flush, a 1 MiB `--target-chunk-size`, and no
scaling. See [migrate's small-instance mode](migrate.md#skip-autoscaling). A
non-Aurora target, `--skip-autoscaling`, a failed Aurora probe, or a
connection pool too small for the derived bounds keeps the configured counts.
The target's load and commit latency are sampled through a separate two-connection
monitor pool. That monitoring, and the throttling it drives, runs with
`--skip-autoscaling` too (see [max-commit-latency](#max-commit-latency)); the
flag only removes thread-count scaling. Source load is not measured.

During the initial copy, the shared copier controller adjusts write workers
using target load and the applier queue, and read workers using the applier
queue alone: a reader reads only the source, which the target load does not
measure. While the target is throttled, the readers are paused, and their
count holds. When the source and target are one server, the read workers
follow its load as in `migrate`. Otherwise the source also bounds the read
workers, copy and checksum alike: an Aurora source with at least four vCPUs
caps them at its own read bounds (a quarter to half of its vCPUs), an Aurora
source below four vCPUs caps them at one, and a source whose capacity is
unknown (not Aurora, for example a Vitess vtgate, or a failed probe, which is
logged as a warning) caps them at `--threads`, which they then start at most
and never grow past. These caps only lower the target-derived bounds. After copying, the continuous
checksum controller adjusts concurrent checks using target load and change-feed
backlog. Target overload pauses new checks, while in-flight repairs finish.
A write controller also remains active for the initial verification's repairs.
Cancellation joins
these controllers before the applier is stopped.

Replication flushes are separate from the applier's copy/repair worker pool.
The built-in change feed uses the target load signal to narrow its flushes under
load; it continues making progress rather than pausing replication. Injected
feeds must use `Runner.TargetUnderLoad` as their `ClientConfig.UnderLoad` callback
and set the matching capacity-derived `FlushConcurrency`/`BatchSize` to get the
same behavior. That method is safe to call before `Run`. An injected
single-target `MySQLApplier` using the supplied target is supported; custom or
multi-target appliers retain their configured concurrency.

Worker ceilings are derived at startup from target capacity, client CPU capacity,
and the fixed `--max-connections` budget. Fresh and resumed runs use the same
setup. Restart the sync after changing the target instance size to rederive
those ceilings and monitoring thresholds. Independent syncs sharing a host each
observe its load but do not share a single worker budget.

## Configuration

- [source-dsn](#source-dsn)
- [target-dsn](#target-dsn)
- [target-chunk-size](#target-chunk-size)
- [threads](#threads)
- [write-threads](#write-threads)
- [flush-interval](#flush-interval)
- [max-commit-latency](#max-commit-latency)
- [max-connections](#max-connections)
- [defer-secondary-indexes](#defer-secondary-indexes)
- [force](#force)
- [checkpoint-max-age](#checkpoint-max-age)
- [interpolate-params](#interpolate-params)
- [require-pq-tls](#require-pq-tls)
- [tls-ca](#tls-ca)
- [tls-mode](#tls-mode)

### source-dsn

- Type: String
- Default value: `spirit:spirit@tcp(127.0.0.1:3306)/src`

A Go MySQL DSN for the source database. All tables in this database are copied
and then followed on the change stream.

### target-dsn

- Type: String
- Default value: `spirit:spirit@tcp(127.0.0.1:3306)/dest`

A Go MySQL DSN for the target database. The database and tables are created
automatically from the source schema if they do not already exist.

### target-chunk-size

- Type: Integer (bytes)
- Default value: `16777216` (16 MiB)

The in-memory byte budget the buffered copier sizes each copy chunk against.
Sync always uses the buffered copier, so this is the knob that governs copy
chunk sizing. See the [migrate documentation](migrate.md#target-chunk-size) for
details. Most
users should not need to change it.

### threads

- Type: Integer
- Default value: `4`

How many chunks to copy in parallel from the source during the initial copy, and how many checksum workers to run.

Replaced on an Aurora target, by autoscaling or, below 4 vCPUs, by small-instance mode. Set `--skip-autoscaling` to keep it.

When autoscaling engages and the source is a separate server whose capacity is unknown (not Aurora, for example a Vitess vtgate, or its Aurora probe failed), `--threads` caps the read threads instead: they start at most at `--threads` and never grow past it. An Aurora source below four vCPUs runs one reader whatever `--threads` says. See [Autoscaling](#autoscaling).

### write-threads

- Type: Integer
- Default value: `4`

How many concurrent write threads to use on the target.

These counts are replaced on an Aurora target, by autoscaling or, below 4 vCPUs, by small-instance mode. Set `--skip-autoscaling` to keep them.

### flush-interval

- Type: Duration
- Default value: `30s`

How often buffered changes are applied to the target during continuous sync —
the replication-latency vs. batching trade-off.

### max-commit-latency

- Type: Duration
- Default value: `100ms`

Throttles the sync when the Aurora target's average commit latency exceeds this threshold, as [migrate's max-commit-latency](migrate.md#max-commit-latency) does for its source. The target is monitored whether or not [autoscaling](#autoscaling) is enabled, alongside the Aurora threads throttler: the initial copy pauses and replication flushes narrow while it is overloaded. A target that is not Aurora, a target whose Aurora probe fails (for example, `performance_schema` is not readable), and a custom applier that writes somewhere other than the target are not monitored. A failed probe is logged at debug level only, as in `migrate`, unless autoscaling is enabled, which warns.

The default of `100ms` is intentionally a high upper bound, so it trims only the most extreme tail latencies. Setting `--max-commit-latency=0` disables it, as in `migrate`. That also removes the backstop autoscaling needs to grow write threads above their starting count while the target runs the redo-aware threads signal; in that combination the pool can shed threads but not grow. In the Go API the zero value is also "disabled", so a programmatic caller must set the field to keep the backstop.

### max-connections

`--max-connections` sets the fixed size of each source and target SQL pool (default `128`, matching `migrate` and `move`). Checksum reads are fitted to the target pool, as in `migrate` and `move`: the sync reserves the replication flush width, six connections for checkpoints and metadata, and `--write-threads` for repair writes, and caps the read threads (and, under autoscaling, the read ceiling) to what is left, keeping at least one. Copy write workers are not fitted; above the budget they wait for connections. It also applies to a supplied target handle; additional connections owned by a custom applier are outside this limit. Zero in the Go API selects the default; negative values are rejected.

Sync’s continuous checker uses ordinary reads rather than pinned snapshot pools, and sync has no cutover. It therefore does not require move’s checksum/cutover headroom or lower configured read concurrency to fit that headroom.

### defer-secondary-indexes

- Type: Boolean
- Default value: `false`

When set to `true`, the target tables are created **with deferrable regular
secondary indexes omitted**, and the indexes are added back in a single `ALTER` per
table once the initial copy has completed, before the continuous phase begins.
Bulk-loading a table with fewer indexes is faster and lighter on temporary space; only
regular secondary indexes are deferred — `PRIMARY`, `UNIQUE`, `FULLTEXT` and
`SPATIAL` indexes are kept on the initial `CREATE`. If no retained primary or
unique key starts with the `AUTO_INCREMENT` column, one regular supporting
index is also kept, preferring the fewest key parts. Every regular index a
foreign key can use (its leading columns are the foreign key's columns, in
order) is kept too. This mirrors
the index deferral of [`move` on new target hosts](move.md#new-target-hosts).

Use it only when the target is **not yet serving reads**: the tables briefly
lack their secondary indexes during the copy, so queries against the target in
that window would do full scans (and optimizer statistics are not yet
representative). Adding the indexes also needs enough temporary space on the
target to build them. The restore is resume-safe and idempotent — a re-run
(even without the flag) detects any indexes still missing on the target and
adds them, so an interrupted run finishes the job on the next start.

### force

- Type: Boolean
- Default value: `false`

Drop and recreate the target tables corresponding to the source tables, plus
the sync checkpoint table, **unless** a resumable
checkpoint exists. A resumable run (checkpoint present) is left intact and
resumes as normal; this only resets a target that is non-empty with no usable
checkpoint, which would otherwise trip the fresh-sync target-empty guard.
Unrelated tables in the target database are preserved. Source and target
connections must refer to different databases, including when `--force` is set.
The source table list defines what Sync owns: if a table copied by an earlier
run has since been dropped from the source, `--force` does not discover or
remove that stale target table. Remove such tables manually if they are no
longer wanted. Intended for testing/iterating. `--force` does not bypass the
refusal of target triggers and events (see [Schema objects](#schema-objects)).

### checkpoint-max-age

- Type: Duration
- Default value: `168h` (7 days)

The maximum age of a checkpoint before Sync refuses to resume from it. A checkpoint's age is the time since it was last written, which for a stopped sync is how long it has been stopped. Catching up that much change stream can be slower than re-copying, and the source may have purged the binary logs in the meantime.

Like [move](move.md#checkpoint-max-age), and unlike [migrate](migrate.md#checkpoint-max-age), Sync does **not** fall back to a fresh copy on its own: the target already holds data. The sync fails with a `checkpoint is too old to safely resume` error. To proceed, either re-run with a larger `--checkpoint-max-age`, or re-run with [`--force`](#force), which treats the checkpoint as unresumable and re-copies.

### interpolate-params

- Type: Boolean
- Default value: `false`

Interpolates query arguments into the statement text in the client, instead of preparing the statement on the server, so no query needs one of the server's `max_prepared_stmt_count` slots. Shared with `migrate`; see [migrate's interpolate-params](migrate.md#interpolate-params).

### require-pq-tls

- Type: Boolean
- Default value: `false`

Refuses every source and target connection Spirit opens, SQL and binary log alike, that does not negotiate a post-quantum TLS key exchange. A `requirePQTLS=true` in the source DSN applies the same requirement to every source connection, the binary log stream included, and one in the target DSN to every target connection. Either also needs `--tls-mode REQUIRED` (RDS host, without `--tls-ca`), `VERIFY_CA` or `VERIFY_IDENTITY`, because the binary log connection takes its TLS from `--tls-mode`, not from the DSN's `tls=`. A target `*sql.DB` a library caller passes in `Target` is used as given, so the caller is responsible for opening it with the requirement. Shared with `migrate`; see [migrate's require-pq-tls](migrate.md#require-pq-tls).

### tls-ca

- Type: String
- Default value: ``

Path to a custom TLS CA certificate file (PEM format), applied to every source and target connection. Shared with `migrate`; see [migrate's tls-ca](migrate.md#tls-ca).

### tls-mode

- Type: Enumeration
- Default value: `PREFERRED`

The TLS mode applied to every source and target connection: `DISABLED`, `PREFERRED`, `REQUIRED`, `VERIFY_CA` or `VERIFY_IDENTITY`. A DSN's own `tls=` parameter takes precedence. Shared with `migrate`; see [migrate's tls-mode](migrate.md#tls-mode).

## GTID auto-detection

Like `migrate` and `move`, Sync selects the built-in MySQL feed's coordinate
scheme automatically — there is no flag. A source with GTIDs enabled
(`gtid_mode=ON` and `enforce_gtid_consistency=ON`) is followed by **GTID set**
coordinates; one without, by binlog **file + offset**. See the
[migrate GTID auto-detection documentation](migrate.md#gtid-auto-detection)
for the behavioural differences and the resume rules.

Sync-specific notes:

- **Does not apply to an injected `Source`** (e.g. a programmatic caller
  passing a Vitess VStream `change.Source`) — auto-detection only
  controls how Sync constructs its own MySQL client.
- **No `RELOAD` / `FLUSH BINARY LOGS` requirement in GTID mode.** The GTID
  feed reads `@@GLOBAL.gtid_executed` to discover positions, so the source
  role can drop `RELOAD`, and `FLUSH BINARY LOGS` calls disappear from the
  run. The other built-in feed privileges (`SELECT`, `REPLICATION SLAVE`,
  `REPLICATION CLIENT`) still apply, and sources without GTIDs still need
  `RELOAD` for the file+offset reader.
- **Resume keeps the checkpoint's scheme.** A file+offset checkpoint resumes
  on the file+offset client even after GTIDs are enabled on the source, and a
  GTID checkpoint fails with a clear error if the source no longer has GTIDs
  enabled.
- **Legacy copy-only checkpoints have no stream position.** Sync refuses to
  resume one because starting at the current source head could miss intervening
  writes. Use `--force` to discard that partial copy and start fresh.

File+offset checkpoints also record the source's `@@server_uuid`. Resume refuses
coordinates from a different server or an older checkpoint without identity;
use `--force` to discard the partial copy and start fresh. GTID checkpoints
remain portable across servers, subject to the normal GTID resume checks.

## Verification and repair

After the initial copy, sync verifies the target in two stages:

1. **Initial verification** repeats passes until one is clean. A range that
   still differs once the change stream has caught up is repaired from the
   source and re-verified. Verification gives up after ten passes with none
   clean, and the sync fails with a "verification did not converge" error rather
   than looping forever. That happens when a range keeps diverging after each
   repair, or when it changes too often to be compared in any of the ten
   passes. A restart runs the initial verification again from the start.
2. **Continuous verification** then re-checks the target about once an hour
   until the sync is stopped. It never repairs: the initial verification already
   found the target consistent, so a range that differs after that is
   unexpected. Sync stops with a "permanent divergence" error that names the
   range, and leaves the target as it found it. Restarting the sync runs the
   initial verification again, which repairs the range.

Pass numbers in the status restart at 1 when continuous verification begins.

## Verification of hot ranges

When a mismatching checksum range changes on two successive retries, sync
splits it around observed source primary keys. Large ranges produce up to eleven
children: five point reads and six surrounding ranges. The last pivot is the
observed tuple maximum, leaving an initially empty tail for future inserts.
Mismatching descendants above 128 source rows subdivide immediately without
waiting for more source-change observations; smaller descendants use normal
verification and retries. Small roots retain a three-child split. The surrounding ranges remain covered even where the source
currently has no rows, so target-only rows and missing inserts are not skipped.
Composite and textual keys use MySQL's ordering rather than numeric midpoints.

Children are independently verified in the same pass, without restarting ranges
that already passed or inheriting their parent's checksum. Split children do not
feed the main chunker's walk-progress estimate. Status separates the scan from
remaining verification, for example:

```text
verify  pass=1  scan complete
        remaining: 1 retrying (0 hot), 0 in flight, 0 deferred
        pass activity: 63 chunks mismatched: 49 split, 0 recopied
```

The mismatch count records each chunk's initial mismatch once; split and recopy
counts describe outcomes within that count. Raw `ChunksThisPass` includes split
parents and children, while `ChunksPassedThisPass` excludes split parents, so
they are not a completion ratio. Estimated scan progress can reach 100% before
the walker finishes, and finishing the scan does not verify unresolved ranges.
Between passes, status shows the completed pass and scheduled next start.
`first clean pass` reports historical verification evidence when available;
repairs and deferred ranges still require verification in a later pass.

A failed split query logs a warning and retains the normal bounded retries;
it cannot mark a range verified. Cancelling the sync still stops verification.

Splitting is bounded to 32 levels, 128 attempts per original walker range
(shared by all its descendants), and 1,024 attempts per pass. A large lagging
range therefore cannot consume the entire pass budget. Each pivot lookup,
including its stale-count fallback, has a 30-second timeout; a wide split can
perform up to five such lookups, all cancellable by the parent context. A single-row
range, an empty source range, or an exhausted split budget continues through the
normal bounded retry/deferral path. A deferred range still prevents the pass
from being verified. This improves convergence when a large range contains a few
hot rows; it does not establish a common source/target stream position for a row
that changes continuously.
