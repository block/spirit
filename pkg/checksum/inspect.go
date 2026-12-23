package checksum

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"

	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"
)

// queryTemplate selects a per-row checksum and PK. The first %s is the column
// expression list from table.ColumnMapping.ChecksumExprs(), which already
// interleaves a '#' separator between values so content cannot shift across
// column boundaries undetected. The second is the key list from
// table.ColumnMapping.KeyExprs(), cast like the checksum columns so both sides
// render a row's key the same way.
const queryTemplate = "SELECT CRC32(CONCAT(%s)) as row_checksum, CONCAT_WS(',', %s) as pk FROM %s WHERE %s"

// rowQuerier is the subset of *sql.DB / *sql.Tx that inspectDifferences needs.
// The snapshot checker hands it the REPEATABLE READ transaction the chunk
// mismatched under; the lockless checker has no snapshot to hand over and uses
// the pool directly.
type rowQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// rowDifferenceKind says how one row of a diverged chunk differs.
type rowDifferenceKind int

const (
	// rowValueMismatch is a row both sides hold, with different values.
	rowValueMismatch rowDifferenceKind = iota
	// rowMissingOnTarget is a row only the source holds.
	rowMissingOnTarget
	// rowMissingOnSource is a row only the target holds.
	rowMissingOnSource
)

// rowDifference is one diverged row: its key, how it differs, and the per-row
// checksum of each side that holds it.
type rowDifference struct {
	pk        string
	kind      rowDifferenceKind
	sourceCRC uint64
	targetCRC uint64
}

// rowDifferences is what diffRows found in a chunk. source is the aggregate
// signature of the source rows it read, computed as readChunkCRC computes it,
// so a caller can tell whether the read saw the state a verdict was reached on.
type rowDifferences struct {
	rows   []rowDifference
	source chunkSig
}

// count returns how many of the rows differ in the given way.
func (d rowDifferences) count(kind rowDifferenceKind) uint64 {
	var n uint64
	for _, row := range d.rows {
		if row.kind == kind {
			n++
		}
	}
	return n
}

// log writes one line per diverged row.
func (d rowDifferences) log(logger *slog.Logger) {
	for _, row := range d.rows {
		switch row.kind {
		case rowValueMismatch:
			logger.Warn("inspection revealed row checksum mismatch", "pk", row.pk, "sourceChecksum", row.sourceCRC, "targetChecksum", row.targetCRC)
		case rowMissingOnSource:
			logger.Warn("inspection revealed row does not exist in source", "pk", row.pk)
		case rowMissingOnTarget:
			logger.Warn("inspection revealed row does not exist in target", "pk", row.pk, "sourceChecksum", row.sourceCRC)
		}
	}
}

// inspectDifferences logs a line per diverged row in the chunk: mismatched
// checksum, missing on the target, or missing on the source. It is diagnostic
// only — the caller has already decided the chunk is diverged, and nothing here
// changes that verdict.
//
// The reads are per-row, so this is materially more expensive than the
// aggregate the checksum itself runs. It is only called on a chunk already
// known to be diverged, which is rare by construction.
func inspectDifferences(ctx context.Context, q rowQuerier, chunk *table.Chunk, logger *slog.Logger) error {
	diffs, err := diffRows(ctx, q, chunk)
	if err != nil {
		return err
	}
	diffs.log(logger)
	return nil
}

// diffRows reads every row of the chunk from both sides and returns the rows
// that differ. Both reads go through q, so when q is a REPEATABLE READ
// transaction they see one snapshot. Read outside a snapshot, rows that are
// merely changing concurrently can be reported.
func diffRows(ctx context.Context, q rowQuerier, chunk *table.Chunk) (rowDifferences, error) {
	sourceCols, targetCols, err := chunk.ColumnMapping.ChecksumExprs()
	if err != nil {
		return rowDifferences{}, err
	}
	sourceKey, targetKey, err := chunk.ColumnMapping.KeyExprs()
	if err != nil {
		return rowDifferences{}, err
	}
	source, err := readRowChecksums(ctx, q, rowChecksumQuery(rowExprs{checksum: sourceCols, key: sourceKey}, chunk.Table, chunk))
	if err != nil {
		return rowDifferences{}, fmt.Errorf("failed to query source rows: %w", err)
	}
	target, err := readRowChecksums(ctx, q, rowChecksumQuery(rowExprs{checksum: targetCols, key: targetKey}, chunk.NewTable, chunk))
	if err != nil {
		return rowDifferences{}, fmt.Errorf("failed to query target rows: %w", err)
	}
	return compareRowChecksums(source, target), nil
}

// compareRowChecksums returns the rows that differ between the two sides, each
// keyed by primary key, and the signature of the source side. It consumes
// target: what is left of it once every source row is matched is the rows only
// the target holds.
func compareRowChecksums(source, target map[string]uint64) rowDifferences {
	var diffs rowDifferences
	for pk, sourceCRC := range source {
		diffs.source.crc ^= int64(sourceCRC)
		diffs.source.count++
		targetCRC, exists := target[pk]
		delete(target, pk)
		if !exists {
			diffs.rows = append(diffs.rows, rowDifference{pk: pk, kind: rowMissingOnTarget, sourceCRC: sourceCRC})
		} else if targetCRC != sourceCRC {
			diffs.rows = append(diffs.rows, rowDifference{pk: pk, kind: rowValueMismatch, sourceCRC: sourceCRC, targetCRC: targetCRC})
		}
	}
	for pk, targetCRC := range target {
		diffs.rows = append(diffs.rows, rowDifference{pk: pk, kind: rowMissingOnSource, targetCRC: targetCRC})
	}
	return diffs
}

// rowExprs is one side's expressions for a rowChecksumQuery: the checksum
// column list and the key column list.
type rowExprs struct {
	checksum string
	key      string
}

// rowChecksumQuery selects the per-row checksum and primary key of every row of
// the chunk in tbl.
func rowChecksumQuery(exprs rowExprs, tbl *table.TableInfo, chunk *table.Chunk) string {
	return fmt.Sprintf(queryTemplate, exprs.checksum, exprs.key, tbl.QuotedTableName, chunk.String())
}

// readRowChecksums runs a rowChecksumQuery and returns each row's checksum,
// keyed by its primary key.
func readRowChecksums(ctx context.Context, q rowQuerier, query string) (map[string]uint64, error) {
	rows, err := q.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer utils.CloseAndLog(rows)
	checksums := make(map[string]uint64)
	for rows.Next() {
		var checksum uint64
		var pk string
		if err := rows.Scan(&checksum, &pk); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		checksums[pk] = checksum
	}
	return checksums, rows.Err()
}
