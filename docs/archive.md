# Archive subcommand

> **Experimental.** `spirit archive` is new and not yet stable. Its flags, behavior,
> staging-table layout and checkpoint format may change between releases without a
> compatibility path, so a run stopped under one release may not resume under the
> next. Test it on a copy of your data before you run it on a table you cannot restore.

The `archive` command moves the rows a query matches out of a table and into a new table in the same database. Use it to remove old rows from a large table while keeping them, for example every order older than a year.

```bash
spirit archive \
  --host=127.0.0.1:3306 --username=spirit --password=spirit --database=shop \
  --query="SELECT * FROM orders WHERE created_at < NOW() - INTERVAL 1 YEAR" \
  --dest-table=orders_archive_2025
```

## How it works

The archive moves the rows into a staging table, `_<dest-table>_stage`, created like the source with an extra `try_num` column. When every row is moved, it drops `try_num` and renames the staging table to `--dest-table`, so the destination appears complete or not at all.

It walks the source table in the order of the index MySQL chooses for the query, in chunks sized to `--target-chunk-time`, with `--threads` chunks in flight. Each chunk is one transaction that:

1. Copies the chunk's rows to the staging table with `INSERT IGNORE INTO ... SELECT ... FOR SHARE`, stamping each with the run's `try_num`. The shared locks stop the rows from changing, and new rows from entering the chunk, until the transaction ends.
2. Compares a checksum and row count of the rows this run staged for the chunk against the source.
3. Deletes the chunk from the source, and checks that it deleted as many rows as it copied.
4. Commits.

A row is therefore always in exactly one of the two tables. A chunk that fails on a lock wait timeout, a deadlock or a lost connection is retried up to 5 times, with a growing wait between attempts. Any other failure, such as a checksum mismatch, stops the archive at once, and so does a failed `COMMIT`, which the server may have applied: the next run finds that chunk either moved or still in the source.

Time functions in the query, such as `NOW()` and `CURDATE()`, are evaluated once when the run starts, so every chunk uses the same cutoff. Each is replaced by a value of its own type, such as `TIMESTAMP('2026-12-18 12:14:54')`, so `NOW() + 1` is still a number. The archive runs the query in the server's global `time_zone`, as a default `mysql` session does, so `NOW()` and literals compared with `DATETIME` and `TIMESTAMP` columns match the same rows as the query would there. A call that reads a column, such as `UNIX_TIMESTAMP(created_at)`, stays in the query. A query that calls a function with a new value on every call, such as `RAND()`, `UUID()` or `RANDOM_BYTES()`, is refused.

## Requirements

- `--query` is a `SELECT` from one table in `--database`, with a `WHERE` clause. The table may be written as `<database>.<table>` when `<database>` is `--database`, spelled in the same case; any other database or spelling is refused, even where `lower_case_table_names` makes MySQL accept it. Joins and subqueries in `FROM` or in `WHERE` are refused, and so are `WITH`, `LIMIT`, `GROUP BY`, `HAVING` and `PARTITION (...)`, because the archive moves every row the `WHERE` clause matches.
- An index must serve the `WHERE` clause. A query that would scan the whole table is refused, and so is one MySQL plans as an index merge (add `FORCE INDEX`). A nullable column of the index is accepted only when the `WHERE` clause rules out NULL in it, with a comparison, `BETWEEN`, `IN` or `IS NOT NULL` that is ANDed with the rest of the clause: the walk cannot pass a `NULL` key. An index with a `TIMESTAMP` column is refused unless the server's `time_zone` is UTC or a fixed offset: in the hour a clock repeats, two instants read the same, and the walk would skip rows.
- The source and staging tables must be InnoDB, so that each chunk's copy and delete commit or roll back together.
- No foreign key may reference the source with `ON DELETE CASCADE`, `SET NULL` or `SET DEFAULT`: deleting archived rows would change the other table. A foreign key that restricts the delete stops the archive with the rows in the source.
- The source must not have a `DELETE` trigger, which would run for every archived row.
- `--dest-table` must not exist. The archive refuses to start if it does, because the rename at the end would fail after the rows had left the source.
- The source table must not have a column named `try_num`.

## Resuming

A run that stops leaves its rows in the staging table. The next run to the same `--dest-table` continues with that table, as a new try: its `try_num` is one more than the largest in the table. A staging table whose columns no longer match the source's (for example after a schema change) is refused. Do not drop it: it holds the only copy of the rows earlier tries moved. Alter it to match the source, then run the archive again.

The archive also records how far it got in `_<table>_archive_chkpnt` every 50 seconds, and when it fails. Running the same query again skips the key ranges below that point, and keeps the cutoff of the run that wrote the checkpoint: `NOW()` keeps the value it had then. The walk starts from the beginning instead if the query now walks another index, or the same index with other columns, or if the staging table no longer exists. A checkpoint written by a different query to the same `--dest-table` is ignored. A run to another `--dest-table` is refused while the checkpoint's own staging table still exists, because that table holds rows already moved out of the source: finish that archive first. The checkpoint only saves time: without it, the archive walks the ranges an earlier try moved and finds them empty. Those ranges are also why each try has a number: the staging table can hold rows an earlier try moved from a range this try walks again, and the checksum counts only this try's rows.

The checkpoint table is dropped when the archive succeeds.

## Concurrency and throttling

The archive takes the same advisory lock on the source table as `spirit migrate`, so an archive and a schema change never run on the same table at once. It also locks `--dest-table`, so two archives never share a staging table.

With `--replica-dsn`, chunks wait while the replica's lag exceeds `--replica-max-lag`, and the replica must be healthy (IO and SQL threads running) before the archive starts.

## Options

| Option | Default | Description |
|--------|---------|-------------|
| `--host`, `--username`, `--password`, `--database` | | Connection to the server holding the source table |
| `--query` | (required) | The `SELECT` whose matching rows are archived |
| `--dest-table` | (required) | The table the rows move to, in `--database`; must not exist |
| `--threads` | `4` | Chunks moved at once |
| `--target-chunk-time` | `500ms` | Target time to move one chunk |
| `--lock-wait-timeout` | `30s` | `lock_wait_timeout` for the archive's DDL |
| `--replica-dsn` | | A replica to watch for lag |
| `--replica-max-lag` | `120s` | Lag at which the archive pauses |

## Using it as a library

`archive.NewRunner(archive.Config{...})` returns a `Runner` whose `Run(ctx)` does the same as the command. `Config.DBConnFunc` replaces how the connection pool is opened, for example to add tracing. `archive.ParseQuery` and `archive.QueryIndex` validate a query before it is run. The Go API is experimental like the command, and may change in any release.
