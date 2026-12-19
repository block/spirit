# Move subcommand

The `move` command copies whole schemas (or a subset of tables) between different MySQL servers. It uses the buffered copy algorithm internally and streams binlog changes to keep the target in sync until cutover.

Basic usage:

```bash
spirit move --source-dsn "user:pass@tcp(source-host:3306)/mydb" \
            --target-dsn "user:pass@tcp(target-host:3306)/mydb"
```

This will copy all tables from the source database to the target database, verify them with a checksum, and then complete.

Move copies base tables only. It refuses a source schema that contains triggers, views, stored procedures, stored functions or events, because it does not copy them to the target; drop them before moving. The whole schema is checked, also when only some tables are moved. The check runs before tables are discovered (so a schema with only views, routines or events is refused rather than moved as empty), before the copy, on resume, and again under the cutover's table locks before traffic is switched. Under the cutover's locks, only finding objects (or missing grants, below) refuses the cutover without a retry; a failed query, or a failure to read the grants, is retried like any other failed cutover attempt.

During the reverse window, the check is narrower. When the window is entered (after the cutover, or when a killed move resumes into it) and again before a reverse cutover (a rollback), move refuses triggers on any table in the source schema and events in the source schema. They run on their own and can write to the retired `<table>_old` tables without passing through the reverse feed, so a rollback could make live data that differs from the target; a trigger on an `_old` table would also go live with it. Views, stored procedures and stored functions are not refused there: they run only when a client invokes them, like any direct write, so they do not block a rollback. Move does not verify that the `_old` tables still match the target.

`information_schema` only shows a user the objects it has privileges on, so the move user needs these grants on each source schema, in addition to the privileges listed in the [README](../README.md). Each one counts if it is granted on the schema or on `*.*`:

* `SELECT`, to see views.
* `TRIGGER`, to see triggers.
* `EVENT`, to see events (new: not needed by `migrate`; not yet required, see below).
* `SHOW_ROUTINE` on `*.*` (MySQL 8.0.20+), or `SELECT` on `*.*`, to see stored procedures and functions (new; not yet required, see below). `EXECUTE`, `ALTER ROUTINE` or `CREATE ROUTINE` on the schema also works.

`SELECT` and `TRIGGER` on the schema are already required. Table-level grants do not count. When more than one database-level grant matches the schema, for example one on `app_1` and one on `app\_%`, MySQL applies only one of them, and `SHOW GRANTS` does not say which, so move requires the privilege on every matching grant. Grants through an active role, such as a default role, count. On RDS, `rds_superuser_role` with `activate_all_roles_on_login=ON` is active on every connection, so its `SELECT`, `TRIGGER` and `EVENT` on `*.*` count through the role; the role's name alone is not accepted in place of these grants, nor in place of the force-kill privileges.

The move is refused if `SELECT` or `TRIGGER` is missing. Every run of the check reads the grants again before it trusts an empty result, so a grant revoked during a move refuses the next check. The reverse window's check needs only the grants for the object types it looks for: `TRIGGER`, and `EVENT` (not yet required, below).

The `EVENT` and stored routine grants are not yet required, on the source or on the targets. Requiring them broke moves by users provisioned before the requirement was added, and the case they protect against, an event or a stored routine in a schema being moved, is unlikely, so the requirement is relaxed until the grants are rolled out. Without them, the privileges check logs a warning naming the missing grants, and the checks cannot find the events and routines that `information_schema` hides: a hidden event or routine is not refused, and is left behind on the retired source. A future release will refuse the move again.

Move also refuses a target that has a trigger on a table move writes to, or an event, on any target:

* A trigger on a moved table. A target table that already exists is used when it is empty and matches the source (see [target-dsn](#target-dsn)), and it may carry a trigger. Move writes every copied row and every replayed change through it, so the trigger fires once per copied row and again for each replayed change.
* A trigger on move's checkpoint table (`_spirit_move_checkpoint`, on the first target).
* An event in the target schema. It runs on its own schedule and can write to the moved tables.

A trigger on a target table that move does not write to is not refused, and neither are views, stored procedures and stored functions: they run only when something else writes to that table or invokes them. Table names are compared the way the target compares them: case-insensitively when its `lower_case_table_names` is nonzero.

The target check runs before the copy and on resume, before move writes anything to the target (with no tables to move, before the cutover callback), and again under the cutover's table locks before traffic is switched: a trigger or an event created on a target during the copy has already run for the rows written since, and would go live with the target. The cutover locks only the source tables, so a trigger or an event created on a target after that last check and before traffic is switched is not found. The target check reads each target DSN directly, so each target must be a single MySQL server (one per shard), not a Vitess vtgate in front of a sharded keyspace: a vtgate answers the `information_schema` and `SHOW GRANTS` queries from one shard only. [force](#force) does not bypass it: move checks before it wipes the target, and the wipe does not drop events. To see triggers and events, the move user needs `TRIGGER` and `EVENT` on each target schema (or on `*.*`), with the same rules for table-level grants, multiple matching grants and roles as above. The move is refused if `TRIGGER` is missing: the privileges check requires it before the move starts, and every run of the target check reads the grants again. `EVENT` is not yet required (see above): without it, the warning names it, and a target's events are not found.

## Configuration

- [checkpoint-max-age](#checkpoint-max-age)
- [cutover-lock-timeout](#cutover-lock-timeout)
- [defer-cutover](#defer-cutover)
- [force](#force)
- [force-kill-after](#force-kill-after)
- [interpolate-params](#interpolate-params)
- [lock-wait-timeout](#lock-wait-timeout)
- [max-commit-latency](#max-commit-latency)
- [max-connections](#max-connections)
- [require-pq-tls](#require-pq-tls)
- [reverse-feed-memory-budget](#reverse-feed-memory-budget)
- [reverse-window](#reverse-window)
- [source-dsn](#source-dsn)
- [target-chunk-size](#target-chunk-size)
- [target-dsn](#target-dsn)
- [threads](#threads)
- [tls-ca](#tls-ca)
- [tls-mode](#tls-mode)
- [write-threads](#write-threads)
- [skip-autoscaling](#skip-autoscaling)

### checkpoint-max-age

- Type: Duration
- Default value: `168h` (7 days)

The maximum age of a checkpoint before Move refuses to resume from it. Replaying many days of accumulated binary logs can be slower than re-copying, and the binary logs may have been purged in the meantime.

Unlike [migrate](migrate.md#checkpoint-max-age), Move does **not** fall back to a fresh copy when the checkpoint is too old: the target tables already contain rows (which is why the resume path was selected), so silently restarting is not possible. Instead the move fails with a `checkpoint is too old to safely resume` error. To proceed, either re-run with a larger `--checkpoint-max-age`, or wipe the target tables (including the `_spirit_move_checkpoint` table) and restart the move from scratch.

The same caveats about [resuming across Spirit binary versions](migrate.md#resuming-across-spirit-binary-versions) apply to Move, with one difference: where migrate silently discards an unreadable checkpoint and starts fresh, Move fails the run.

### cutover-lock-timeout

- Type: Duration
- Default value: `1m`

How long, per cutover attempt, the work under the table locks may take before traffic switches. The timer starts once every lock is held, and covers the final flush, the checks under the lock, and the work that prepares the switch. An attempt that runs past the timeout releases its locks without switching traffic and is retried, up to the retry limit.

This is not a bound on how long the tables are blocked. New reads and writes of the locked tables wait from the first `LOCK TABLES` until the locks are released, and that includes:

- the wait for the other locks, each bounded by [lock-wait-timeout](#lock-wait-timeout);
- the traffic switch and the renames after it, which are not bounded, because cancelling them could leave them half applied;
- every retried attempt.

A rollback's reverse cutover uses the same bound for its work under the target locks before it stops the reverse feed. An attempt that runs past it releases the locks, the reverse window stays open, and the rollback is tried again after a backoff that starts at 2 seconds and doubles up to 10 seconds. After the feed is stopped, the `AUTO_INCREMENT` carry is retried in place under the locks, each try bounded by the same timeout.

Every attempt logs how long it waited for its locks, how long it held them, how long the tables were blocked before traffic switched, and the time spent in each step.

### defer-cutover

- Type: Boolean
- Default value: `false`

When set to `true`, a sentinel table (`_spirit_sentinel`) is created on the first **target** database (targets[0], alongside the checkpoint) during setup, before the row copy starts. Move continues through copy and the initial checksum, then blocks before cutover until the sentinel table is manually dropped, giving the operator a chance to verify the copy before proceeding.

`defer-cutover` must be passed when the move starts; it cannot be turned on for a move already in progress. Only a move started with it waits on the sentinel, and it waits for as long as the table exists. After 720 hours (30 days) of waiting it exits with an error. A move without it cuts over even if `_spirit_sentinel` exists on the first target, whether an operator created it by hand during the move or an earlier deferred move that was cancelled left it behind. This applies to programmatic callers that leave `DeferCutOver` unset as well as to the CLI. A resumed move does not create the sentinel: a resumed deferred move waits only if the table still exists.

#### Two-checksum model

When `defer-cutover` is in use Move runs two checksums:

1. The **initial checksum** runs after copy-rows completes and before Move starts waiting on the sentinel. This is the correctness gate; the cutover will not proceed unless the initial checksum succeeds.
2. The **continuous checksum** runs in a loop *while* Move is waiting on the sentinel to be dropped. It is a best-effort consistency re-check so that the data is re-verified close to the moment of cutover, even if the sentinel sits for hours. The continuous loop is interrupted as soon as the sentinel is dropped, and Move proceeds to cutover.

Move order (with `defer-cutover`):

```
copy rows → initial checksum → wait on sentinel (continuous checksum loop) → cutover
```

Both checksums are lockless: they take no table lock and hold no long-lived snapshot. Each chunk is read from every source and every target with ordinary reads and aggregated across them, and a chunk that does not match yet — the targets are still applying replicated changes — is re-read after a delay rather than treated as a difference. The initial checksum repairs a chunk that keeps mismatching after the change feeds are drained, and fails the move only if repeated passes keep finding one.

The continuous checksum reuses the initial checksum's checker, so it runs at `--threads`, or is autoscaled when autoscaling engages (see [skip-autoscaling](#skip-autoscaling)). The first continuous-checksum iteration starts **one hour after the initial checksum completes**, so it does not re-read the tables straight after the pass that just verified them. Subsequent iterations run **at most once per hour**: after each pass finishes, Move waits one hour minus the duration of the just-finished pass before starting the next one (so passes that themselves take longer than an hour proceed immediately). The wait is interrupted immediately when the sentinel is dropped. It is enabled automatically whenever the sentinel is in effect — there is no separate flag.

The continuous checksum does not repair. If a chunk still differs after the change feeds have been drained, the move is aborted with a "permanent divergence" error that names the chunk. The checksum watermark is cleared when the sentinel wait starts, so re-running the move resumes from the checkpoint and the initial checksum re-verifies every chunk and repairs the one that diverged. The intent is "fail loud, investigate" — since the initial checksum already passed, any difference detected during the sentinel wait is unexpected. A chunk that mismatches only until the feeds catch up is lag, not a difference, and does not abort the move. Because the watermark is cleared unconditionally, a move restarted at any point during the sentinel wait re-runs the full initial checksum.

### force

- Type: Boolean
- Default value: `false`

When Move cannot resume from an existing checkpoint — for example the checkpoint was written by an incompatible Spirit version, or the target is in a state the resume path cannot validate — it fails rather than risk corrupting a partially-copied target (see [checkpoint-max-age](#checkpoint-max-age)).

Passing `--force` changes that recovery behaviour: instead of failing, Move wipes the target tables and starts the copy fresh, checking for source-side failures before wiping and re-running the full post-setup checks against the cleaned target. Expired checkpoints and malformed or missing source positions are eligible for forced recovery; transient read or connection failures are not. Source and target must refer to different databases, even if different hostnames or credentials are used. Use it only when the target's current contents can safely be discarded.

### force-kill-after

- Type: Duration
- Default value: `0s` (i.e. 90% of [lock-wait-timeout](#lock-wait-timeout))

How long Spirit waits before it starts killing the connections that are blocking a metadata lock. Shared with `migrate`; see [migrate's force-kill-after](migrate.md#force-kill-after).

### interpolate-params

- Type: Boolean
- Default value: `false`

Interpolates query arguments into the statement text in the client, instead of preparing the statement on the server, so no query needs one of the server's `max_prepared_stmt_count` slots. Shared with `migrate`; see [migrate's interpolate-params](migrate.md#interpolate-params).

### lock-wait-timeout

- Type: Duration
- Default value: `30s`

The `lock_wait_timeout` Spirit sets on its connections, bounding how long its DDL and table locks wait. Shared with `migrate`; see [migrate's lock-wait-timeout](migrate.md#lock-wait-timeout) for the force-kill rules.

### max-commit-latency

- Type: Duration
- Default value: `100ms`

Throttles the copy when any Aurora target's average commit latency exceeds this threshold, as [migrate's max-commit-latency](migrate.md#max-commit-latency) does for its source. Every Aurora target is monitored whether or not [autoscaling](#skip-autoscaling) is skipped, alongside the Aurora threads throttler, and any one overloaded target pauses the copy. Targets that are not Aurora, and targets whose Aurora probe fails (for example, `performance_schema` is not readable), are not monitored. A failed probe warns, as in `migrate`, unless `--skip-autoscaling` is set, in which case it is logged at debug level only.

The default of `100ms` is intentionally a high upper bound, so it trims only the most extreme tail latencies. Setting `--max-commit-latency=0` disables it, as in `migrate`. That also removes the backstop autoscaling needs to grow write threads above their starting count while a target runs the redo-aware threads signal; in that combination the pools can shed threads but not grow. In the Go API the zero value is also "disabled", so a programmatic caller must set the field to keep the backstop.

### max-connections

- Type: Integer
- Default value: `128`

Sets the fixed size of each source and target connection pool, matching `migrate`. Read and write workers share these pools; increasing worker counts does not grow them. Dedicated monitoring and advisory-lock connections are separate.

The explicit budget must cover `--threads` plus six connections of checksum headroom. During setup, the reserve grows by one connection per source table beyond the first. For example, 20 tables reserve 25 connections, and a smaller pool lowers read concurrency to a minimum of one, allowing background queries to queue. Reusing a connection handle across targets also requires room for each target’s checksum snapshots and locks. Any reduction in read concurrency is logged at INFO. Write workers may wait for a connection. This is a per-pool limit, not a total across the move.

### require-pq-tls

- Type: Boolean
- Default value: `false`

Refuses every source and target connection Spirit opens, SQL and binary log alike, that does not negotiate a post-quantum TLS key exchange. A `requirePQTLS=true` in a source or target DSN applies the same requirement to the whole move, binary log streams included. It also needs `--tls-mode REQUIRED` (RDS host, without `--tls-ca`), `VERIFY_CA` or `VERIFY_IDENTITY`, because the binary log connections take their TLS from `--tls-mode`, not from the DSN's `tls=`. Target `*sql.DB` handles a library caller passes in `Targets` are used as given, so the caller is responsible for opening them with the requirement. Shared with `migrate`; see [migrate's require-pq-tls](migrate.md#require-pq-tls).

### reverse-feed-memory-budget

- Type: Integer (bytes)
- Default value: `4294967296` (4 GiB)

During a [`--reverse-window`](#reverse-window), bounds the memory the reverse feed uses to buffer changes from the targets before it applies them to the source. The reverse feed tails every target and buffers each moved table separately, so without a total bound its memory would grow with targets × tables — a move with 128 target shards and 17 tables has 2,176 buffers. The budget is divided evenly across them, with each buffer's share capped at the 256 MiB a buffer has on its own, so a move with up to 16 buffers (for example 4 targets × 4 tables) is unaffected by the default. No buffer is given less than 1 MiB; when the budget divided by the number of buffers is below that, the reverse feed may use more than the budget, and logs a warning saying how much.

A buffer that reaches its share pauses reading that target's binary log until part of it has been applied. A smaller budget therefore makes the reverse feed slower to catch up — for example after a resume — but it does not skip or lose changes. A negative value removes the total bound and gives every buffer 256 MiB.

The bound covers buffered changes, not all of the process's memory. Each target's binary log reader also holds up to 256 decoded events of its own.

### reverse-window

- Type: Duration
- Default value: `0` (disabled)

A normal Move ends with a one-way cutover: traffic moves to the target and the source tables are renamed to `_old`. `--reverse-window` makes that cutover **reversible** for a bounded period. Given a non-zero duration, Move does not exit after cutover — it stays running and, in change-only mode, streams writes from the target(s) *back* to the source's now-retired `_old` tables, keeping the source current so the move can be rolled back.

While the window is open the run reports the `reverseWindow` state. The reverse feed streams from the target servers, so its change-source coordinate (binlog file+offset vs. GTID) is auto-detected from each *target*, independently of the forward move (see [GTID auto-detection](#gtid-auto-detection)). One of three things ends the window:

1. **It elapses.** Move finalizes forward exactly as a normal cutover would — the source stays retired as `_old`, the checkpoint is dropped — and exits.
2. **A rollback is requested** (see below). Move rolls back to the source and exits.
3. **The reverse feed dies on a condition after which rollback is no longer safe** (a schema change on a target, an XA transaction, a wrapped binlog position). Move finalizes forward and exits, logging the reason.

A reverse feed that stops because a flush to the source failed (for example, the source refused new connections), or because a binlog stream failed, does **not** end the window. Neither changes the watched tables, so Move restarts the feed from its last checkpointed position and replays the changes it had not applied. Restarts are spaced by a backoff that doubles up to 30 seconds and resets once a restarted feed has stayed up for longer than a flush interval. A rollback requested while the feed is stopped is logged and waits until the feed is running again. Before it locks anything, a rollback also flushes the reverse feed. If the source still refuses the writes, or the backlog does not apply within `--cutover-lock-timeout`, the rollback is deferred and retried. A deferred rollback locks no tables and does not count against the retry limit. If the window elapses while the feed is stopped or the source is still behind, Move finalizes forward and logs that it discarded the pending rollback request.

#### Reverse feed progress

The run's periodic status block stops at cutover. While the window is open, Move logs the reverse feed's progress instead, once a minute:

```
msg="reverse feed progress" sources=128 caught_up=120 idle=2 behind=6 read_behind_max=2h14m0s read_behind_median=3s applied_behind_max=2h20m0s applied_unknown=1 pending_changes=214120 parked=1 slowest=host-b:3306/db_42_44
msg="reverse feed source behind" source=host-b:3306/db_42_44 read_behind=2h14m0s applied_behind=unknown pending_changes=118000 parked=true last_flush="10s ago" last_complete_flush="35m0s ago" last_received="0s ago" last_heartbeat="never"
```

- `read_behind` is how far the reader is behind the source's clock: now, minus the commit time of the newest event it has read from that target's binlog. `applied_behind` is the same for the newest change written to the source's `_old` tables, and is what a rollback started now would be missing. It is `unknown` until the first flush in this process that applies everything buffered (a resumed window does not know the commit time of the position it resumed from).
- A source is `caught-up` when `read_behind` is under a minute and what it read has been applied: nothing is pending, or a flush applied everything buffered within the last 2 minutes. A reader at the head whose flushes keep deferring is `behind`, because a rollback waits on what is applied, not on what is read. `last_complete_flush` on its line says when everything was last applied.
- A source is `idle`, and left out of the lag figures, when its newest event is older than a minute, its position has not moved since the previous report, nothing is buffered or parked, and the target sent a binlog heartbeat within the last minute. The reverse feed asks each target for a heartbeat every 10 seconds of quiet, so a quiet target keeps sending them; a target writing events the feed does not apply (another table, a long transaction) sends none. Other events are not enough: a reconnect loop also delivers events without the source being at its head. A source without a recent heartbeat is reported `behind`; its line's `last_received` and `last_heartbeat` say when the stream last delivered anything and when it last sent a heartbeat. On a GTID stream a heartbeat also arrives right after each connect, while the target skips transactions the feed already has, so one recent heartbeat after a restart does not by itself mean the source was quiet.
- `pending_changes` is what has been read and not yet applied. `parked` counts sources whose reader is held back because its buffer is full.
- Up to five `reverse feed source behind` lines follow, slowest first. `reverse feed caught up` is logged once every source is caught up or idle, and `reverse feed fell behind` (a warning) if one falls behind again afterwards. While the reverse feed is stopped and the window is restarting it, the progress line is replaced by a `reverse feed stopped; progress is not tracked until it restarts` warning, and tracking starts over when the feed restarts.

The reverse feed also logs `reverse feed started; catching up from each source's start position` once every source's stream is open. It does not wait for the sources to catch up; the progress lines report that.

#### Requesting a rollback

A rollback is triggered out of band by creating a table named `_spirit_move_revert` on the **first target** database — the same database that holds the checkpoint. (The log line printed when the window opens names the exact host and database.) The window loop polls for the marker; on seeing it, Move:

1. locks the target tables on every target at the same time;
2. flushes the reverse feed so the source reflects every target write, then stops it;
3. renames the source's `_old` tables back to their real names, un-retiring the source;
4. runs the reverse-cutover hook if the embedding application registered one (the `spirit` CLI does not — programmatic callers use it to switch routing back to the source); and
5. retires the former target tables to a `_revert` suffix — distinct from `_old`, so a later move can recognize and clean them up. Each target's tables are renamed in one statement.

A failure before the reverse feed is stopped in step 2 moves no ownership: the locks are released, the reverse feed keeps running, and the rollback is tried again after a backoff, up to the retry limit (see [cutover-lock-timeout](#cutover-lock-timeout)). The `AUTO_INCREMENT` carry after step 2, and a hook that fails without reporting a change, are retried under the locks.

The marker and the checkpoint are dropped once the rollback completes.

#### Constraints and resume

- **Unsharded source only.** `--reverse-window` requires a single source (a 1→M move). A sharded source would need an M:N reverse and is rejected at startup.
- **Stale marker.** If `_spirit_move_revert` already exists when a move starts, or when it reaches cutover — e.g. left over from a prior interrupted rollback — the move refuses to run, so a leftover marker is never mistaken for a fresh request.
- **Resume.** The checkpoint records that the move entered its reverse window (via a `move_phase` column and the cutover time), so a move killed *during* the window resumes back into it rather than re-copying. While the window is open, the checkpoint also records how far the reverse feed has applied the target's binary log, so a resumed window continues from there rather than from the cutover, and needs only the target's binary logs from that point on. A move killed *mid-rollback* is not auto-resumed and must be completed manually.

```bash
spirit move --reverse-window 30m \
            --source-dsn "user:pass@tcp(source-host:3306)/mydb" \
            --target-dsn "user:pass@tcp(target-host:3306)/mydb"
```

### source-dsn

- Type: String
- Default value: `spirit:spirit@tcp(127.0.0.1:3306)/src`

A Go MySQL DSN for the source database. All tables in this database will be copied.

### target-chunk-size

- Type: Integer (bytes)
- Default value: `16777216` (16 MiB)

The in-memory byte budget the buffered copier sizes each copy chunk against. Move always uses the buffered copier, so this is the knob that governs copy chunk sizing. See the [migrate documentation](migrate.md#target-chunk-size) for details. Most users should not need to change it.

### target-dsn

- Type: String
- Default value: `spirit:spirit@tcp(127.0.0.1:3306)/dest`

A Go MySQL DSN for the target database. Tables will be created here automatically from the source schema.

A table that already exists on the target is used as-is, provided it is empty, its schema matches the source, and it has no triggers (see the target check at the top of this page). "Matches" permits the target to be *stricter* in two specific ways, so a declaratively-managed target does not have to mirror artifacts of its unsharded source:

- the source's column-level `AUTO_INCREMENT` may be absent on the target (its ids come from elsewhere, e.g. a Vitess sequence);
- a column the source declares nullable may be `NOT NULL` on the target — for example a shard key, which cannot be NULL in a sharded keyspace.

The reverse of either — a target looser than its source — is still a mismatch and fails pre-flight, as does any other difference (column types, charset, collation, indexes, constraints). The error reports the `ALTER` that would reconcile the target.

A `NOT NULL` target column does not make Move filter or rewrite source rows. If the source data does contain a NULL there, the move fails rather than silently substituting a value — at row-hashing time for a sharded target, and otherwise on the copy batch carrying the row: MySQL coerces the NULL to the column's implicit default and raises a warning, and Move fails on warnings it does not explicitly tolerate, precisely because on an `INSERT IGNORE` the warning is the only evidence a row was not stored as read.

The failure is therefore immediate, but it still arrives later than it needs to: not until the copy reaches the chunk holding that row, which on a table large enough to be worth moving this way is hours, and reported as a MySQL warning code against a batch rather than as "this column has NULLs". A single `SELECT 1 FROM <table> WHERE <column> IS NULL LIMIT 1` per tightened column answers it up front. Confirm the column holds no NULLs before starting the copy.

### threads

- Type: Integer
- Default value: `4` (`2` before these flags were shared with `migrate` and `sync`)

How many chunks to copy in parallel from the source, and how many checksum workers to run.

Replaced on Aurora targets, by autoscaling or, below 4 vCPUs, by small-instance mode. Set `--skip-autoscaling` to keep it.

When autoscaling engages and the sources are on servers separate from the targets, the sources also cap the read threads (see [skip-autoscaling](#skip-autoscaling)). A source server whose capacity is unknown (not Aurora, for example a Vitess vtgate, or its Aurora probe failed) is capped at `--threads`: the read threads start at most at `--threads` and never grow past it, where without a separate source they could grow to the targets' bounds. The checksum divides that cap among the schemas on each source server, with at least one worker each. Sources reached through one address count as one server, so with sources behind one vtgate, `--threads 4` and eight source schemas, the checksum runs one worker. Raise `--threads` to give such a checksum more workers. An Aurora source below four vCPUs runs one reader whatever `--threads` says, as small-instance mode does for a target.

### tls-ca

- Type: String
- Default value: ``

Path to a custom TLS CA certificate file (PEM format), applied to every source and target connection. Shared with `migrate`; see [migrate's tls-ca](migrate.md#tls-ca).

### tls-mode

- Type: Enumeration
- Default value: `PREFERRED`

The TLS mode applied to every source and target connection: `DISABLED`, `PREFERRED`, `REQUIRED`, `VERIFY_CA` or `VERIFY_IDENTITY`. A DSN's own `tls=` parameter takes precedence. Shared with `migrate`; see [migrate's tls-mode](migrate.md#tls-mode).

### write-threads

- Type: Integer
- Default value: `4`

How many concurrent write threads to use per target when inserting rows. This controls the fan-out parallelism of the buffered copier's write side.

These counts are replaced on Aurora targets, by autoscaling or, below 4 vCPUs, by small-instance mode. Set `--skip-autoscaling` to keep them.

### skip-autoscaling

- type: `bool`
- default: `false`

By default, move derives copy, per-target write and checksum thread counts from Aurora target capacity and adjusts them using load feedback. `--skip-autoscaling` turns this off, so the pools run fixed at [threads](#threads) and [write-threads](#write-threads), and small-instance mode (below) does not apply:

```sh
spirit move --source-dsn=... --target-dsn=... --skip-autoscaling
```

The rest of this section describes the default (autoscaling) behavior.

For sharded moves, all write pools scale together using the **busiest target host's** utilization. A busy host slows the whole move; idle hosts do not offset its load. This conservative policy also handles skewed shard traffic, though it can leave capacity unused on quieter hosts.

The gradual multi-throttler reports the maximum utilization across hosts: all hosts must have headroom to permit growth; any host in the middle band holds scaling steady; any busy host can trigger a reduction. Which host is busiest can change from one sample to the next. Write-thread counts apply per shard. There is no additional fixed host concurrency guard.

The copier adds write threads when the applier queue is nearly full and queued work waits longer than a write takes. It reads the fullest shard's queue, not the total across shards. Write-thread counts change on every shard together, so one slow shard whose queue fills adds write threads on every target, up to the ceiling and while the load signal allows it. This applies to every sharded move, on new and serving hosts.

Target load does not scale the copy's read threads. A copy reader reads only the sources, which move does not monitor, so the copier adds a read thread when the applier queue is nearly empty and removes one when it is nearly full, whatever the targets' load. Target load sheds only write threads. While a target is throttled, the readers are paused, and their count holds. When a source is also one of the target servers, the copy's read threads follow that server's load as in migration.

The sources also bound the read threads, because target capacity says nothing about a separate source. When every source is Aurora with at least four vCPUs, the read threads start and stop at the bounds of the smallest source (a quarter to half of its vCPUs), if those are lower than the targets'. An Aurora source below four vCPUs caps them at one, as small-instance mode does for a target. Otherwise (a source that is not Aurora, such as a Vitess vtgate, or whose probe fails) the source's capacity is unknown, and [threads](#threads) caps both the starting count and the ceiling, so the readers never grow past it. A failed probe is logged as a warning, since it usually means the source user cannot read `performance_schema`. Each source server is capped separately. A copy reader reads one source per chunk, so the copy gets a server's cap whole. A checksum worker queries every source at once, so sources sharing a server divide its checksum cap between them (at least one each). The lowest caps across the source servers apply, and they only ever lower the read threads. The write threads still come from the targets.

As in migration, the copier owns throttling: it pauses before reading another chunk and its autoscaler adjusts the applier through `SetWriteWorkers`. Already-read and queued work continues draining. Moving throttler ownership into the applier is outside this change.

If any Aurora target has fewer than 4 vCPUs, the whole move runs in small-instance mode instead, whatever the other targets are: 1 read thread, 1 write thread per target, 1 concurrent change-feed flush per source, a 1 MiB [target-chunk-size](#target-chunk-size), and no scaling. See [migrate's small-instance mode](migrate.md#skip-autoscaling).

Targets sharing a host share one Aurora monitor. Initial counts and ceilings use the smallest target host and divide its budget by the largest number of target shards sharing a host, with at least one worker per shard. That division applies to the write threads and to the checksum's read threads, because a checksum worker reads every target. The copy's read threads are not divided: a copy reader reads only the sources, so it uses the smallest target host's read bounds whole. The client CPU budget also limits growth. Host identity includes the connection transport and address (including port), independently of database and credentials. Use consistent direct endpoints: DNS aliases and proxies are not resolved to physical hosts.

Autoscaling engages only when every target host is Aurora (with at least four vCPUs; a smaller one selects small-instance mode, above). A non-Aurora host or a failed Aurora probe keeps the configured fixed thread counts, unless another target selects small-instance mode, which takes precedence. Capacity-query and monitor-startup failures abort setup. Aurora monitoring uses thread utilization and the [max-commit-latency](#max-commit-latency) backstop; stale signals pause copying. That monitoring runs with `--skip-autoscaling` too; the flag only removes thread-count scaling. The initial and sentinel-wait checksums use the same load signal, and binlog draining narrows under load. Monitor connections are separate from the data pools.

Each source's binlog flush is also sized from the targets, as `migrate` and `sync` size theirs: the smallest target's flush width, divided by the number of sources and by the largest number of target shards sharing a host (every flush fans out to every shard), and never narrower than the default of 8 concurrent statements (except in small-instance mode, where it is 1). The batch size shrinks as the width grows, so the rows each flush has in flight stay the same.

This flag is experimental, as it is for `migrate`. It applies to forward copying and checksums; the reverse window does not acquire new monitors for its write destinations.

## New target hosts

A new host is a target server that serves nothing but this move. Move detects new hosts itself; there is no flag.

**Detection.** Every target server is measured before the copy starts, on a fresh move and on a resume. A server is a new host when the data and index length of its base tables, outside the system schemas and the tables this move writes, is under 100 MiB. The sizes are read with `information_schema_stats_expiry = 0`, which bypasses the one-day statistics cache. They are fresher, not exact: InnoDB's own size estimates can lag a bulk load that just finished. 100 MiB is a proxy for "serves nothing": a small server that is busy also counts as a new host. The move's own tables are left out, so a resumed move reaches the same answer as the fresh one. If any target server holds more, or cannot be measured, the move treats every target as a serving host.

`information_schema` lists only the tables the target user holds a privilege on. A user granted only the target schemas therefore measures only those, and a server whose other data sits in schemas the user cannot see counts as a new host. A global grant (for example `SELECT ON *.*`) makes the measurement cover the whole server.

On new hosts:

- Target tables are created without deferrable regular secondary indexes. PRIMARY, UNIQUE, FULLTEXT, and SPATIAL indexes are preserved, as is one regular index needed to support AUTO_INCREMENT (preferring the fewest key parts) and every regular index a foreign key can use (one whose leading columns are the foreign key's columns, in order). The deferred indexes are restored from the source schema after the copy, before the checksum. This can significantly speed up the initial data load for tables with many secondary indexes.
- A target table that already exists when the move starts (pre-created by a declarative schema workflow; it must be empty and match the source) has the same indexes dropped before the copy, and they are restored the same way. If the move stops before its first checkpoint, such a table is left without them. A re-run, and a resume, accept a target table that lacks some or all of the deferrable indexes and nothing else, and restore them; a target whose other indexes or columns differ from the source is still refused.
- A resumed move never drops indexes. A target table keeps the indexes it has, and the missing deferrable ones are restored before the initial checksum, as on a fresh move. A move that started on serving hosts and resumes on new hosts therefore copies the rest of its rows with the indexes in place.
- Autoscaling keeps at least two write threads per target. One write thread leaves a target idle while it prepares its next statement and waits on its commit. This is the only autoscaling change on new hosts today; later releases are likely to add more, since a server that serves no clients can be loaded harder.

## GTID auto-detection

Like `migrate`, Move selects each replication feed's coordinate scheme
automatically: a source with GTIDs enabled (`gtid_mode=ON` and
`enforce_gtid_consistency=ON`) is followed by GTID set, and one without by
binlog file+offset. See the
[migrate GTID auto-detection documentation](migrate.md#gtid-auto-detection)
for the behavioural differences and the resume rules (a checkpointed position
always resumes in the scheme it was written in, and a GTID checkpoint requires
the server to still have GTIDs enabled).

Move-specific notes:

- The selection is **per source**: an N:M move whose sources disagree on GTID
  support simply mixes schemes, since each source's coordinate is stored
  independently in the checkpoint table's `binlog_positions` JSON (keyed by
  source address+database) and classified independently on resume.
- During a [`--reverse-window`](#reverse-window), the reverse feed streams
  from the *targets*, so its scheme is auto-detected from each target server —
  a move from a non-GTID source to a GTID-enabled target reverses over GTIDs,
  and vice versa.
