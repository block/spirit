package archive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/throttler"
	"golang.org/x/sync/errgroup"
)

// chunkRetries is how many times a chunk is tried before the archive fails.
const chunkRetries = 5

// errCommit marks a failed COMMIT. The server may have applied it before the
// error, so the chunk is not tried again in this try: the next try finds the
// chunk either still in the source, or moved.
var errCommit = errors.New("could not commit chunk")

// tryNumColumn is added to the staging table. Each run of an archive is a new
// try, and stamps the rows it stages with its try number. A resumed try walks
// again the key ranges above its checkpoint, where an earlier try may already
// have staged rows that are no longer in the source; the column lets the
// checksum compare only the rows this try staged.
const tryNumColumn = "try_num"

// mover moves the rows that match the WHERE clause from the source table to
// the staging table, one chunk per transaction. Each transaction copies the
// chunk, checks the copy against the source, and deletes the chunk from the
// source, so a row is always in exactly one of the two tables.
type mover struct {
	db        *sql.DB
	src       *table.TableInfo
	stage     *table.TableInfo
	tryNum    int
	chunker   table.MappedChunker
	key       string
	threads   int
	throttler throttler.Throttler
	logger    *slog.Logger

	// columns is the column list copied from source to stage. checksum is the
	// CONCAT() argument list of the checksum of either table.
	columns  string
	checksum string

	rowsMoved atomic.Uint64
	// rowsTotal is how many rows matched the WHERE clause when the run
	// started, or 0 when counting them would need a table scan.
	rowsTotal uint64
}

type moverConfig struct {
	db              *sql.DB
	src             *table.TableInfo
	stage           *table.TableInfo
	tryNum          int
	key             string
	where           string
	watermark       string // where an earlier run of the query stopped; "" for the start
	threads         int
	targetChunkTime time.Duration
	throttler       throttler.Throttler
	logger          *slog.Logger
}

// newMover returns a mover positioned at cfg.watermark.
func newMover(ctx context.Context, cfg moverConfig) (*mover, error) {
	// The mapping leaves out try_num, which the source does not have.
	mapping := table.NewColumnMapping(cfg.src, cfg.stage, nil)
	// INSERT ... SELECT copies each value as stored, and the staging table's
	// columns are defined like the source's, so the staging table's checksum
	// expression serves for both. The source's expression would re-parse JSON
	// through text, as a copy through the client does, and could differ.
	_, checksum, err := mapping.ChecksumExprs()
	if err != nil {
		return nil, err
	}
	columns, _ := mapping.Columns()
	m := &mover{
		db:        cfg.db,
		src:       cfg.src,
		stage:     cfg.stage,
		tryNum:    cfg.tryNum,
		key:       cfg.key,
		threads:   cfg.threads,
		throttler: cfg.throttler,
		logger:    cfg.logger,
		columns:   columns,
		checksum:  checksum,
	}
	if err := m.countRows(ctx, cfg.where); err != nil {
		return nil, err
	}
	return m, m.open(table.ChunkerConfig{
		Logger:          cfg.logger,
		Key:             cfg.key,
		Where:           cfg.where,
		TargetChunkTime: cfg.targetChunkTime,
	}, cfg.watermark)
}

// countRows counts the matching rows for progress reporting, but only when an
// index covers the count; otherwise the count would scan the table.
func (m *mover) countRows(ctx context.Context, where string) error {
	count := "SELECT COUNT(*) FROM " + m.src.QuotedTableName + " WHERE " + where
	_, covering, err := QueryIndex(ctx, m.db, count)
	if err != nil || !covering {
		return err
	}
	return m.db.QueryRowContext(ctx, count).Scan(&m.rowsTotal)
}

// open creates the chunker and starts the walk at watermark, or at the start
// of the key range when watermark is empty. A watermark the chunker cannot
// resume from is skipped with a warning: the walk then starts over, and finds
// the ranges an earlier run moved already empty.
func (m *mover) open(cfg table.ChunkerConfig, watermark string) error {
	var err error
	if watermark != "" {
		if m.chunker, err = table.NewChunker(m.src, cfg); err != nil {
			return err
		}
		if err = m.chunker.OpenAtWatermark(watermark); err == nil {
			return nil
		}
		m.logger.Warn("could not resume from checkpoint, starting from the beginning", "error", err)
	}
	// A chunker that failed to open at a watermark may be open already, so
	// the walk from the start gets a new one.
	if m.chunker, err = table.NewChunker(m.src, cfg); err != nil {
		return err
	}
	return m.chunker.Open()
}

// run moves every chunk. It returns the first error, after the chunks in
// flight finish.
func (m *mover) run(ctx context.Context) error {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(m.threads)
	for gctx.Err() == nil {
		chunk, err := m.chunker.Next()
		if errors.Is(err, table.ErrTableIsRead) {
			break
		}
		if err != nil {
			g.Go(func() error { return err })
			break
		}
		g.Go(func() error { return m.moveChunk(gctx, chunk) })
	}
	if err := g.Wait(); err != nil {
		return err
	}
	// The loop also stops when ctx is canceled, with chunks left to move.
	return ctx.Err()
}

// moveChunk moves one chunk. It retries a transaction that failed on a lock
// or a lost connection, with backoff. Any other failure, such as a checksum
// mismatch, would fail again, so it fails the chunk at once.
func (m *mover) moveChunk(ctx context.Context, chunk *table.Chunk) error {
	m.throttler.BlockWait(ctx)
	start := time.Now()
	var rows int64
	var err error
	for i := 1; ; i++ {
		if rows, err = m.moveChunkOnce(ctx, chunk); err == nil {
			break
		}
		if i == chunkRetries || !retryable(err) {
			return fmt.Errorf("could not move chunk %s (attempt %d): %w", chunk.String(), i, err)
		}
		m.logger.Warn("could not move chunk, retrying", "chunk", chunk.String(), "attempt", i, "error", err)
		if err := backoff(ctx, i); err != nil {
			return err
		}
	}
	m.rowsMoved.Add(uint64(rows))
	m.chunker.Feedback(chunk, time.Since(start), uint64(rows))
	return nil
}

func retryable(err error) bool {
	if errors.Is(err, errCommit) {
		return false
	}
	return dbconn.IsLockContentionError(err) || dbconn.IsConnectionLossError(err)
}

// backoff waits before the attempt after attempt: 100ms, then 400ms, 900ms
// and 1.6s, each plus up to 100ms of jitter so that two chunks that
// deadlocked retry apart.
func backoff(ctx context.Context, attempt int) error {
	wait := time.Duration(attempt*attempt*100+rand.IntN(100)) * time.Millisecond
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(wait):
		return nil
	}
}

// moveChunkOnce copies a chunk to the staging table, checks the copy, and
// deletes the chunk from the source, in one transaction. It returns the number
// of rows moved.
func (m *mover) moveChunkOnce(ctx context.Context, chunk *table.Chunk) (int64, error) {
	tx, err := m.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }() // a no-op after Commit
	// The shared next-key locks keep rows from changing or entering the chunk
	// until it is deleted. INSERT IGNORE leaves a row whose key is already
	// staged; the checksum, which counts only this try's rows, then fails.
	res, err := tx.ExecContext(ctx, fmt.Sprintf("INSERT IGNORE INTO %s (%s, %s) SELECT %s, %d FROM %s FORCE INDEX (%s) WHERE %s FOR SHARE",
		m.stage.QuotedTableName, m.columns, sqlescape.EscapeIdentifier(tryNumColumn),
		m.columns, m.tryNum, m.src.QuotedTableName, sqlescape.EscapeIdentifier(m.key), chunk.String(),
	))
	if err != nil {
		return 0, fmt.Errorf("could not copy chunk: %w", err)
	}
	copied, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if err := m.verifyChunk(ctx, tx, chunk); err != nil {
		return 0, err
	}
	if err := m.deleteChunk(ctx, tx, chunk, copied); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("%w: %w", errCommit, err)
	}
	return copied, nil
}

// deleteChunk deletes the chunk from the source, and checks that it deleted
// as many rows as were copied.
func (m *mover) deleteChunk(ctx context.Context, tx *sql.Tx, chunk *table.Chunk, copied int64) error {
	res, err := tx.ExecContext(ctx, "DELETE FROM "+m.src.QuotedTableName+" WHERE "+chunk.String())
	if err != nil {
		return fmt.Errorf("could not delete chunk from source: %w", err)
	}
	deleted, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if deleted != copied {
		return fmt.Errorf("chunk %s: copied %d rows but would delete %d", chunk.String(), copied, deleted)
	}
	return nil
}

// verifyChunk checks that the rows this try staged for the chunk match the
// chunk in the source.
func (m *mover) verifyChunk(ctx context.Context, tx *sql.Tx, chunk *table.Chunk) error {
	var srcSum, stageSum, srcCount, stageCount int64
	if err := tx.QueryRowContext(ctx, fmt.Sprintf("SELECT BIT_XOR(CRC32(CONCAT(%s))), COUNT(*) FROM %s WHERE %s",
		m.checksum, m.src.QuotedTableName, chunk.String(),
	)).Scan(&srcSum, &srcCount); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, fmt.Sprintf("SELECT BIT_XOR(CRC32(CONCAT(%s))), COUNT(*) FROM %s WHERE %s AND %s = %d",
		m.checksum, m.stage.QuotedTableName, chunk.String(), sqlescape.EscapeIdentifier(tryNumColumn), m.tryNum,
	)).Scan(&stageSum, &stageCount); err != nil {
		return err
	}
	if srcSum != stageSum || srcCount != stageCount {
		return fmt.Errorf("checksum mismatch for chunk %s: source %d (%d rows), staged %d (%d rows)",
			chunk.String(), srcSum, srcCount, stageSum, stageCount)
	}
	return nil
}

// lowWatermark returns the chunker's low watermark: every key below it is staged.
func (m *mover) lowWatermark() (string, error) {
	return m.chunker.GetLowWatermark()
}

// progress describes how many rows are moved.
func (m *mover) progress() string {
	moved := m.rowsMoved.Load()
	if m.rowsTotal == 0 {
		return fmt.Sprintf("%d rows moved", moved)
	}
	return fmt.Sprintf("%d/%d rows moved (%.2f%%)", moved, m.rowsTotal, float64(moved)/float64(m.rowsTotal)*100)
}
