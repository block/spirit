# Copier

The copier package is responsible for copying rows from a source table to a target table during schema change and move operations. It orchestrates the parallel execution of chunks, integrates with throttlers to manage system load, and provides progress tracking with ETA estimation.

## Design Philosophy

The copier was designed to be **simple and reliable**. It delegates the complexity of:
- **Chunking strategy** to `pkg/table` (see `table.Chunker` and `table.NewChunker`)
- **Throttling decisions** to `pkg/throttler`
- **Change application** to `pkg/applier`

This separation of concerns makes the copier easier to test and maintain. The copier's job is to:
1. Request chunks from the chunker
2. Check with the throttler before processing
3. Read the chunk's rows and hand them to the applier
4. Provide feedback to the chunker for adaptive sizing
5. Track progress and estimate completion time

## Algorithm

The copier implements a producer/consumer pattern inspired by [DBLog](https://netflixtechblog.com/dblog-a-generic-change-data-capture-framework-69351fb9099b). Multiple reader goroutines extract rows from the source table and send them to an applier, which breaks them into chunklets and writes them to the target.

Because rows are buffered through the client rather than copied server-side:
- Data can be copied between different MySQL servers, which move operations and sharded migrations require
- The reads are plain MVCC-consistent `SELECT`s — no shared row locks are taken on the source, so the copy does not contend with production DML

The trade-offs are higher network transfer and CPU for serialization, which the parallel pipeline more than compensates for in practice.

> **History:** older versions of Spirit copied with `INSERT IGNORE INTO ... SELECT` directly inside MySQL (the *unbuffered* copier, latterly behind `--unbuffered`). Its `SELECT` side took shared next-key locks on every row read, so each chunk contended with production writes. The buffered algorithm became the default in v0.15.0 ([#908](https://github.com/block/spirit/issues/908)) and the unbuffered implementation has since been removed.

## Interface

`NewCopier` returns an implementation of the `Copier` interface:

```go
type Copier interface {
    Run(ctx context.Context) error
    GetETA() string
    GetETAState() status.ETA
    GetChunker() table.Chunker
    SetThrottler(throttler throttler.Throttler)
    GetThrottler() throttler.Throttler
    CopyProgress() status.CopyProgress
    ChunkSize() uint64
}
```

The returned copier also implements `ChunkCopier`, the incremental counterpart of `Run`:

```go
type ChunkCopier interface {
    CopyChunk(ctx context.Context, chunk *table.Chunk) error
}
```

`CopyChunk` copies exactly one chunk, synchronously, with chunker feedback sent before it returns. It exists so that tests (checkpoint/resume, binlog interleaving) can step the copy one chunk at a time in a controlled order, which `Run`'s parallel pipeline cannot guarantee.

### Methods

- **`Run(ctx)`**: Starts the copy process and blocks until completion or error. Spawns multiple worker goroutines based on the configured concurrency level.
- **`GetETA()`**: Returns estimated time to completion as a human-readable string. Returns "TBD" during the initial warmup period (1 minute), "DUE" when >99.99% complete, or a duration like "2h30m15s".
- **`GetETAState()`**: The same estimate as a `status.ETA{State, Duration}`, for callers that branch on whether an estimate exists yet. `GetETA()` is its `String()`.
- **`CopyProgress()`**: Returns the copier's own progress as `status.CopyProgress{RowsCopied, RowsTotal}`. This is the measure the copier paces on: for the optimistic chunker on a dense key it is keyspace distance against the auto_increment max, not a row count. On a key space more than five times wider than the row estimate, it is settled rows against the row estimate, the same measure the composite chunker reports. The runners report settled rows from the chunker on every key (see `status.CopyFromTables`).
- **`ChunkSize()`**: Rows in the most recently claimed chunk, the `chunk-size=` field of the status log block. The chunker sizes chunks dynamically to hit the target byte budget, so this moves during a copy.
- **`GetChunker()`**: Returns the underlying chunker for accessing detailed progress information.
- **`SetThrottler(throttler)`**: Updates the throttler used to control copy rate.
- **`GetThrottler()`**: Returns the current throttler.

## Configuration

Create a copier using `NewCopier()` with a `CopierConfig`:

```go
type CopierConfig struct {
    Concurrency int
    Throttler   throttler.Throttler
    Logger      *slog.Logger
    MetricsSink metrics.Sink
    Applier     applier.Applier
    Autoscale   AutoscaleConfig
}
```

### Configuration Options

- **`Concurrency`** (default: 4): Number of parallel workers copying chunks. Higher values increase throughput but also increase load on MySQL.
- **`Throttler`** (default: `Noop`): Controls when copying should pause to protect system health. See `pkg/throttler` for implementations.
- **`Logger`** (default: `slog.Default()`): Structured logger for debugging and monitoring.
- **`MetricsSink`** (default: `NoopSink`): Destination for metrics like chunk processing time and row counts.
- **`Applier`**: Writes rows to the target. Required (non-nil). The migration runner shares one applier between the copier and the replication client, the copy uses its asynchronous workers and the binlog replay uses its synchronous methods.

Note that chunk sizing is **not** configured here — it lives entirely in the chunker. Configure it via `table.ChunkerConfig` when you build the chunker: `TargetChunkBytes` for the optimistic chunker's in-memory byte-budget signal, or `TargetChunkTime` (default `table.ChunkerDefaultTarget`) for the wall-clock signal. The composite chunker currently uses time-based sizing for both copying and checksumming.

- **`Autoscale`** (`AutoscaleConfig`, default: disabled): configures the read/write-thread autoscaler. The runners set it when autoscaling engages (on Aurora, unless `--skip-autoscaling` is set). When `Enabled`, it scales the applier's live write-worker count between `StartThreads` and `MaxThreads`, and its own read-worker count between `Concurrency` and `MaxReadThreads`, based on throttler utilization. Requires a dynamically-scalable applier. See [Autoscaling](#autoscaling) under Core Concepts.

## Usage

### Basic Example

```go
// Create TableInfo for source and target tables
sourceTable := table.NewTableInfo(db, "mydb", "mytable")
if err := sourceTable.SetInfo(ctx); err != nil {
    return err
}
targetTable := table.NewTableInfo(db, "mydb", "_mytable_new")
if err := targetTable.SetInfo(ctx); err != nil {
    return err
}

// Create a chunker for the table. TargetChunkBytes selects the copier's
// in-memory byte-budget signal for sizing chunks.
chunker, err := table.NewChunker(sourceTable, table.ChunkerConfig{
    NewTable:         targetTable,
    TargetChunkBytes: table.DefaultTargetChunkBytes,
    Logger:           slog.Default(),
})
if err != nil {
    return err
}

// Open the chunker before use
if err := chunker.Open(); err != nil {
    return err
}

// Create an applier: it owns the write side of the pipeline.
applierConfig := applier.NewApplierDefaultConfig()
rowApplier, err := applier.New([]applier.Target{{DB: db}}, applierConfig)
if err != nil {
    return err
}

config := copier.NewCopierDefaultConfig()
config.Applier = rowApplier
config.Concurrency = 8
config.Throttler = myThrottler

copier, err := copier.NewCopier(chunker, config)
if err != nil {
    return err
}

// Start copying
start := time.Now()
if err := copier.Run(ctx); err != nil {
    return err
}

fmt.Printf("Copy completed in %s\n", time.Since(start))
```

### Progress Monitoring

```go
// Start copier in background
go func() {
    if err := copier.Run(ctx); err != nil {
        log.Error("copy failed", "error", err)
    }
}()

// Monitor progress
ticker := time.NewTicker(5 * time.Second)
defer ticker.Stop()

for {
    select {
    case <-ctx.Done():
        return
    case <-ticker.C:
        // Settled rows against the row estimates, summed over the tables.
        // CopyProgress() is the copier's own pacing measure, which on a dense
        // auto_increment key is keyspace distance rather than a row count.
        progress := status.CopyFromTables(status.TablesFromChunker(copier.GetChunker()))
        eta := copier.GetETAState()
        fmt.Printf("Progress: %s, ETA: %s\n", progress, eta)
    }
}
```

## Core Concepts

### Chunker Integration

The copier is tightly integrated with the chunker in `pkg/table` (see `pkg/table/chunker.go` and related files):

1. **Chunk Requests**: The copier calls `chunker.Next()` to get the next chunk to process.
2. **Feedback Loop**: After a chunk is committed, the copier calls `chunker.Feedback(chunk, processingTime, affectedRows)`. It also records the estimated size of the rows it read on `chunk.ActualBytes` (`utils.EstimateRenderedChunkSize`: their rendered SQL length, a cheap approximation of their size in memory), which the chunker reads when it is sizing by bytes.
3. **Dynamic Sizing**: The chunker uses feedback to adjust chunk sizes, aiming for either an in-memory byte budget (the copier's default) or a target chunk time (the checksum's signal). See [`pkg/table`](../table/README.md#about-chunkers).
4. **Progress Tracking**: The copier delegates progress calculation to the chunker via `chunker.Progress()`.

This design allows the chunker to optimize chunk sizes based on actual performance, adapting to table characteristics and system load.

### Parallelism

The copier uses goroutines for parallel chunk processing:

- A pool of reader goroutines, starting at `concurrency` and resizable at runtime via `SetReadWorkers`
- Each reader goroutine reads chunks and sends rows to the applier
- The applier has its own internal parallelism for writing
- Callbacks notify readers when writes complete

### Autoscaling

When `AutoscaleConfig.Enabled` is set (the runners set it when autoscaling engages; `--skip-autoscaling` disables it), the copier runs a control loop that adjusts both of the pipeline's live worker pools — its own read workers (between `Concurrency` and `MaxReadThreads`, defaulting to 2× the start when the caller supplies none) and the applier's write workers (between `StartThreads` and `MaxThreads`) — based on a throttler's continuous **utilization** signal. It only engages when the throttler implements `throttler.GradualThrottler` (the Aurora throttlers do) and the applier implements the dynamic-scaling capability (the built-in MySQL applier does); otherwise it is skipped.

Each tick (5s, aligned to the throttler poll) it reads utilization — `0` = idle, `1.0` = the point the hard-stop trips — and steers toward a dead band. Utilization alone cannot decide *which* pool to move — both pools feed the same signal — so the applier queue between them arbitrates: near-empty with ~zero queue wait reads as **read-starved**, near-full with waits at/above write time reads as **write-limited**, anything else is **balanced**. A state must persist two consecutive ticks before it arbitrates, so chunk-size transients don't flap the controller.

- **below 40%**: grow the bottleneck pool by one thread (starved → reader, full → writer; balanced holds), cooldown-gated
- **40–70%**: hold
- **70–100%**: shed one thread from the side the queue blames (starved → reader, unless already at the reader floor; else writer), cooldown-gated
- **≥100%**: halve both pools (the first breach is immediate)

Steps are ±1 with a ~15s per-direction cooldown shared across the pools — one action per window, whichever side it lands on; only the panic zone is multiplicative. The shape is deliberately gentle because the signal is largely self-induced — the copy's own workers move `Threads_running` — so classic AIMD halving would sawtooth. Note one consequence of the starved test: on a well-provisioned target where writers always keep pace, an empty queue is indistinguishable from a read-starved one, so the read pool ratchets to its ceiling and rests there — `Concurrency` is effectively a floor for reads, and the utilization band plus the hard-stop remain the global brake. That is why the migration runner sets `MaxReadThreads` from the instance (`autoscale.ReadBounds`, half the vCPU count) rather than from the thread flag: the ceiling, not the band, is what the read pool usually ends up resting against. The autoscaler never touches the binary `BlockWait()` hard-stop, which remains the safety net underneath. See `autoscaler.go` and [issue #831](https://github.com/block/spirit/issues/831).

That law assumes the readers load the server the utilization describes, which holds for a migration: it reads and writes one server. Move and sync throttle on their targets while their readers read the sources, so they set `AutoscaleConfig.IndependentReads` (unless a source is also a target server). The read pool then scales on the queue alone, with its own cooldowns: starved → +1 reader, full → −1 reader, balanced holds. Utilization moves only the write pool: shed one writer at 70–100%, halve the writers at ≥100%, grow one writer below 40% only on a full queue. While the throttler is tripped or the writers are halved, the queue says nothing about the readers: it drains with the readers waiting in `BlockWait`, and fills with the writers halved. The read pool holds through both, neither growing into the stop nor shedding readers the writers need once it clears. Because nothing measures those sources, the runner also caps the read pool by them before the copy starts (`concurrency.Request.ReadSources`): at an Aurora source's own read bounds (one reader below four vCPUs), or at the configured `--threads` when the source's capacity is unknown. See [issue #1495](https://github.com/block/spirit/issues/1495).

### Error Handling

The copier fails fast on errors:
- Any error during chunk processing sets an `isInvalid` flag
- The flag causes all workers to stop requesting new chunks
- The error is returned from `Run()`
- No automatic retries at the copier level (writes retry in the applier: `dbconn.RetryableTransaction`, plus a retry until `chunkTaskTimeout` for chunklets that keep losing to lock contention; see the applier README)

### ETA Estimation

The copier provides sophisticated ETA estimation:

1. **Warmup Period**: Returns "TBD" for the first minute to allow for stabilization
2. **Rate Calculation**: Every 10 seconds, samples the rows copied in that interval and reports the rows/second averaged over the most recent 2 minutes of samples. Until the window fills it averages every sample so far, so the first estimate arrives at the end of the warmup period built from the whole period rather than from its last 10 seconds. If nothing was copied in the entire window (the copy has been paused for longer than the window covers), the rate holds the last value the window reported, so the ETA keeps reporting rather than reverting to "TBD". A pause therefore drains the rate one interval at a time and a resume refills it the same way, with no jump at either edge. During a long pause the ETA stops counting down, which together with the `throttled` column says the copy is not progressing.
3. **Remaining Time**: Divides remaining rows by the current rate
4. **Nearly Complete**: Returns "DUE" when >99.99% complete

The window exists because a single interval is too noisy to pace an ETA on: parallel threads land their chunks unevenly, and a throttler pausing the copy for part of an interval reads as a collapse in speed that the next interval reverses, swinging the ETA by hours between two status polls.

The estimate used to carry a relative comparison against an hour-old estimate (`2h30m (-15m from 1h ago)`). It was removed in [#329](https://github.com/block/spirit/issues/329): the sign convention read backwards to most people, and the estimate was then derived from a single unsmoothed 10-second sample, so the comparison mostly reported sampling noise.

The ETA adapts to changing conditions like throttling, system load, or chunk size adjustments.

### Metrics

The copier emits metrics for each chunk:

- **`chunk_processing_time`** (gauge): Time in milliseconds to process the chunk
- **`chunk_num_logical_rows`** (counter): Number of rows in the chunk range (may include gaps)
- **`chunk_num_affected_rows`** (counter): Actual number of rows copied

These metrics help monitor copy performance and identify bottlenecks.

## Implementation Details

The copier (`buffered.go`) uses a producer/consumer pattern:

1. **Reader Workers**: Multiple goroutines read chunks from the source table into memory
2. **Applier Queue**: Rows are sent to the applier with a callback
3. **Write Workers**: The applier's internal workers write chunklets in parallel
4. **Callback Invocation**: When all chunklets for a batch complete, the callback is invoked
5. **Feedback**: The callback sends feedback to the chunker and emits metrics

This architecture allows for:
- Overlapping read and write operations
- Cross-server copying (source and target can be different databases)
- Fine-grained control over write batch sizes via the applier

The copier must coordinate shutdown carefully:
1. Wait for all readers to finish
2. Wait for the applier to process all pending work
3. Stop the applier (but don't close DB connections)

### Throttler Integration

The copier checks the throttler before processing each chunk:

```go
c.throttler.BlockWait(ctx)
```

This call blocks if `throttler.IsThrottled()` returns true, pausing the copy operation until conditions improve. The throttler is pluggable. Built-in implementations protect against replica lag and Aurora load (running threads and commit latency); custom implementations can integrate an external service.

See `pkg/throttler` for details on throttler implementations.

## See Also

- [pkg/table](../table/README.md) - Chunking strategies and progress tracking
- [pkg/applier](../applier/README.md) - The copier's write layer
- [pkg/throttler](../throttler/README.md) - Rate limiting and system protection
- [pkg/autoscale](../autoscale/README.md) - The zone law, cooldown gate and resizable limiter shared with the checksum controller
- [DBLog Paper](https://netflixtechblog.com/dblog-a-generic-change-data-capture-framework-69351fb9099b) - Inspiration for the copier's design
