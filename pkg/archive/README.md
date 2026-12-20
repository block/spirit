# archive

Package `archive` implements `spirit archive`: it moves the rows a `SELECT` matches out of a table and into a new table. User documentation is in [docs/archive.md](../../docs/archive.md).

The command is experimental: its flags, behavior, staging-table layout and checkpoint format may change between releases. Keep the experimental marking in `docs/archive.md`, `docs/README.md` and the `cmd/spirit` help text until it is declared stable.

## Files

| File | Contents |
|------|----------|
| `archive.go` | The Kong CLI binding (`Archive`) |
| `runner.go` | `Runner`: connects, takes the advisory lock, runs the checks, walks the source, and publishes the result. Implements `status.Task` so `status.WatchTask` writes the periodic status and checkpoint |
| `mover.go` | `mover`: the per-chunk transaction (copy with `try_num`, checksum, delete, commit) |
| `stage.go` | `stageTable`: the `_<dest>_stage` table's lifecycle — create or continue, `try_num` numbering, column checks, and the final rename |
| `query.go` | Query parsing and validation |
| `fold.go` | Folding of time functions such as `NOW()` into literals, in the AST |
| `resume.go` | The walk a checkpoint saves (folded query and index), and resuming it |
| `source.go` | Refusing sources the archive cannot move rows out of safely: non-InnoDB, cascading foreign keys, DELETE triggers, nullable walk keys the WHERE clause does not reject NULL in, TIMESTAMP walk keys in a zone that repeats an hour |
| `explain.go` | Choosing the index to walk from `EXPLAIN FORMAT=JSON` |

## Invariants

- A row is in exactly one of the source and the staging table at every commit: each chunk copies, verifies and deletes in one transaction, and fails if the delete count differs from the copy count.
- The checksum compares the source chunk with the staging rows of the current try only (`try_num`). The staging table can hold rows an earlier try moved from a key range this try walks again.
- The checkpoint (`pkg/checkpoint`, `_<table>_archive_chkpnt`) is an optimization. Ignoring it is always safe: the walk then finds the already-moved ranges empty. Its `Statement` holds the walk as JSON (configured query, destination, folded query, index and its columns); a watermark is only used by a run to the same destination, on the same index and columns, while the staging table it filled still exists.
- The main pool runs in the server's global `time_zone` (`dbconn.DBConfig.ServerTimeZone`), for the folding and every chunk statement alike, so the chunker's bounds and the query's literals agree. The checkpoint has its own pool in UTC, as `pkg/checkpoint` expects.
- The checksum uses the staging table's expression on both tables. `INSERT ... SELECT` copies values as stored, so the source side must not re-parse JSON through text.
- The destination is created only by the final `RENAME`, so it is complete or absent.

## Origin

This package replaces the standalone polt archiver. It keeps polt's per-chunk move and `try_num` design and drops its S3/Parquet destinations, its separate stage and archive commands, its run IDs and its audit database.
