package checksum

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sync/atomic"

	"github.com/block/spirit/pkg/table"
)

// classifyAttempts bounds how many snapshots divergenceInspector opens looking
// for one whose source rows still match the reference signature.
const classifyAttempts = 3

// divergenceInspector reads a confirmed divergence row by row, so a row the
// target lacks or holds alone can be told apart from a row whose values differ.
// They are different failures. The change feed's above-high-watermark discard
// loses an INSERT or a DELETE when the copier's read opens before the change is
// visible on the source (see pkg/change/README.md, "Above-watermark discard vs.
// binlog visibility"). A row held on both sides with different values means a
// value was written wrongly, for example by a column conversion.
//
// The rows are trusted only when they describe a settled range: both sides are
// read in one snapshot, and the source rows in it still have the signature that
// was read before the last drain of the feeds. Then the source did not change
// across the drain, so the target in the same snapshot holds every change to
// the range, and a difference between the two is not apply lag.
type divergenceInspector struct {
	db     *sql.DB
	drain  func(context.Context) error
	logger *slog.Logger
}

func newDivergenceInspector(db *sql.DB, drain func(context.Context) error, logger *slog.Logger) *divergenceInspector {
	return &divergenceInspector{db: db, drain: drain, logger: logger}
}

// inspect logs and returns the chunk's row differences. reference is the source
// signature read before the caller's last drain, or nil when there is none; the
// inspector then reads one and drains itself. classified is false when no
// snapshot in classifyAttempts matched its reference, because the source kept
// changing; the returned rows are then the last snapshot's, logged but not
// trusted.
func (d *divergenceInspector) inspect(ctx context.Context, chunk *table.Chunk, reference *chunkSig) (diffs rowDifferences, classified bool, err error) {
	for range classifyAttempts {
		if reference == nil {
			if reference, err = d.drainFrom(ctx, chunk); err != nil {
				return rowDifferences{}, false, err
			}
		}
		if diffs, err = d.readSnapshot(ctx, chunk); err != nil {
			return rowDifferences{}, false, err
		}
		if diffs.source == *reference {
			diffs.log(d.logger)
			return diffs, true, nil
		}
		reference = nil
	}
	d.logger.Info("inspection could not classify the chunk's differences: the source kept changing", "chunk", chunk.String())
	diffs.log(d.logger)
	return diffs, false, nil
}

// drainFrom reads the source signature of the chunk, then drains the feeds, and
// returns the signature as the reference for the next snapshot.
func (d *divergenceInspector) drainFrom(ctx context.Context, chunk *table.Chunk) (*chunkSig, error) {
	crc, _, count, _, err := readChunkCRC(ctx, []*sql.DB{d.db}, nil, chunk)
	if err != nil {
		return nil, fmt.Errorf("read source signature: %w", err)
	}
	if err := d.drain(ctx); err != nil {
		return nil, fmt.Errorf("drain change feed: %w", err)
	}
	return &chunkSig{crc: crc, count: count}, nil
}

// readSnapshot diffs the chunk inside one REPEATABLE READ transaction, so the
// source and target reads see the same point in time.
func (d *divergenceInspector) readSnapshot(ctx context.Context, chunk *table.Chunk) (rowDifferences, error) {
	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return rowDifferences{}, err
	}
	defer func() { _ = tx.Rollback() }()
	return diffRows(ctx, tx, chunk)
}

// confirmedRowCounters accumulates divergenceInspector's verdicts. Like
// LocklessChecker.confirmedDifferences it is never reset.
type confirmedRowCounters struct {
	classified      atomic.Uint64
	unclassified    atomic.Uint64
	missingOnTarget atomic.Uint64
	missingOnSource atomic.Uint64
	valueMismatches atomic.Uint64
}

// record counts one confirmed divergence. An unclassified one adds no rows: its
// rows were not read from a settled range. The rows are counted before the
// divergence, so a concurrent snapshot never shows a classified divergence
// without its rows.
func (c *confirmedRowCounters) record(diffs rowDifferences, classified bool) {
	if !classified {
		c.unclassified.Add(1)
		return
	}
	c.missingOnTarget.Add(diffs.count(rowMissingOnTarget))
	c.missingOnSource.Add(diffs.count(rowMissingOnSource))
	c.valueMismatches.Add(diffs.count(rowValueMismatch))
	c.classified.Add(1)
}

func (c *confirmedRowCounters) snapshot() ConfirmedRowDifferences {
	return ConfirmedRowDifferences{
		Classified:      c.classified.Load(),
		Unclassified:    c.unclassified.Load(),
		MissingOnTarget: c.missingOnTarget.Load(),
		MissingOnSource: c.missingOnSource.Load(),
		ValueMismatches: c.valueMismatches.Load(),
	}
}
