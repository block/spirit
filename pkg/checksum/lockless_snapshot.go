package checksum

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"
	"golang.org/x/sync/errgroup"
)

const hotSnapshotMaxBytes = 64 * 1024

// hotSnapshot is finite evidence, not a long-lived database transaction. Target
// membership and source images are independent point-in-time samples. The
// target census captures target-only keys; neither read order closes the window
// for changes between samples. Later changes remain replication's responsibility,
// just as they do after an ordinary chunk has passed.
// One worker owns the snapshot at a time; retries carry it through the queue.
type hotSnapshot struct {
	pending       map[string]hotSnapshotRow
	sourceDBs     []*sql.DB
	targetDBs     []*sql.DB
	chunk         *table.Chunk
	sourceColumns string
	targetColumns string
	attempts      int

	// settled records that the snapshot reached a verdict by comparing its
	// outstanding rows against the change stream's images of them, rather than
	// by waiting for the source to stop moving. See
	// rowSettler.settle in lockless_settle.go.
	settled bool
}

type hotSnapshotRow struct {
	key     []table.Datum
	crc     uint64
	present bool
	// source is the index of the server the row was read from, within the set
	// passed to readHotSnapshotRowsAcross. In a snapshot's pending set that is
	// the owning source, whose feed carries the row's next change (see
	// rowSettler.owner), or -1 for a row only the target holds.
	source int
}

// captureHotSnapshot reads at most 128 rows from each side. A nil snapshot means
// the range outgrew the fallback's row/byte budget; ordinary retries still apply.
func captureHotSnapshot(ctx context.Context, sourceDBs, targetDBs []*sql.DB, chunk *table.Chunk) (*hotSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	sourceColumns, targetColumns, err := chunk.ColumnMapping.ChecksumExprs()
	if err != nil {
		return nil, err
	}
	target, size, oversized, err := readHotSnapshotRowsAcross(ctx, targetDBs, chunk, chunk.NewTable, targetColumns, chunk.String(), int(hotSplitTargetRows))
	if err != nil || oversized {
		return nil, err
	}
	source, sourceSize, oversized, err := readHotSnapshotRowsAcross(ctx, sourceDBs, chunk, chunk.Table, sourceColumns, chunk.String(), int(hotSplitTargetRows))
	if err != nil || oversized {
		return nil, err
	}
	if size+sourceSize > hotSnapshotMaxBytes {
		return nil, nil
	}
	pending := make(map[string]hotSnapshotRow, len(target)+len(source))
	for key, row := range target {
		row.present = false // not in the source snapshot unless overwritten below
		row.source = -1
		pending[key] = row
	}
	maps.Copy(pending, source)
	return &hotSnapshot{
		pending:       pending,
		sourceDBs:     sourceDBs,
		targetDBs:     targetDBs,
		chunk:         chunk,
		sourceColumns: sourceColumns,
		targetColumns: targetColumns,
	}, nil
}

// pendingPredicate renders the outstanding obligations as a disjunction of
// point predicates, which is what the poll reads the target with. Empty when
// nothing is outstanding. The settle path builds its own single-row predicate
// instead (pointPredicate), because it resolves one row at a time.
func (s *hotSnapshot) pendingPredicate() string {
	predicates := make([]string, 0, len(s.pending))
	for _, row := range s.pending {
		point := *s.chunk
		point.LowerBound = &table.Boundary{Value: row.key, Inclusive: true}
		point.UpperBound = &table.Boundary{Value: row.key, Inclusive: true}
		predicates = append(predicates, "("+point.String()+")")
	}
	return strings.Join(predicates, " OR ")
}

// check removes only obligations actually observed satisfied on the target.
// It never adds rows to the work set. When obligations remain, it refreshes
// their source images (see refresh) for the next check.
func (s *hotSnapshot) check(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	s.attempts++
	if len(s.pending) == 0 {
		return true, nil
	}
	rows, _, oversized, err := readHotSnapshotRowsAcross(ctx, s.targetDBs, s.chunk, s.chunk.NewTable, s.targetColumns, s.pendingPredicate(), 2*int(hotSplitTargetRows))
	if err != nil {
		return false, err
	}
	// Point predicates bound row count, but changed key representations can
	// still exceed the byte budget. Never drop evidence on overflow.
	if oversized {
		return false, nil
	}
	// MySQL collation can match a predicate while returning a different byte
	// representation (e.g. a case-only key change). Never interpret that as
	// absence of a target-only key. Leave the snapshot unresolved instead.
	for key := range rows {
		if _, known := s.pending[key]; !known {
			return false, nil
		}
	}
	for key, expected := range s.pending {
		actual, exists := rows[key]
		if (!expected.present && !exists) || (expected.present && exists && actual.crc == expected.crc) {
			delete(s.pending, key)
		}
	}
	if len(s.pending) == 0 {
		return true, nil
	}
	return false, s.refresh(ctx)
}

// refresh re-reads the source image of every outstanding row, so the next
// check compares the target against what the source holds now rather than what
// it held at capture.
//
// Without it, a row that changed once after capture and then went quiet could
// never be verified: the change buffer keeps only a key's latest image between
// flushes, so the target moves straight past the captured image to the new one
// and never holds the captured one, and the settle path waits for a next
// change that never comes. The range was deferred, pass after pass, for a row
// that was not even busy any more.
//
// The criterion is the one every other read in this checker uses: the target
// equals a source image that was observed. Refreshing changes which observed
// image that is, not what counts as a match, and it changes neither the set of
// keys nor its size, so the work set stays the finite one captured.
//
// A key the read does not return is one no source holds now, so its
// obligation becomes absence, with no owning source: the same standard the
// settle path applies to a delete event. That is what verifies a row deleted
// after capture and then left alone, which would otherwise wait for a target
// image of a row that no longer exists. A key the source holds again replaces
// its absence obligation in the same way. A read that is oversized, or that
// returns a key that is not outstanding (a collation can match a predicate with
// different bytes), is no evidence, and every obligation is left as it was.
func (s *hotSnapshot) refresh(ctx context.Context) error {
	if len(s.sourceDBs) == 0 || len(s.pending) == 0 {
		return nil
	}
	rows, _, oversized, err := readHotSnapshotRowsAcross(ctx, s.sourceDBs, s.chunk, s.chunk.Table, s.sourceColumns, s.pendingPredicate(), 2*int(hotSplitTargetRows))
	if err != nil {
		return err
	}
	if oversized {
		return nil
	}
	for key := range rows {
		if _, known := s.pending[key]; !known {
			return nil
		}
	}
	for key, row := range s.pending {
		if _, held := rows[key]; !held {
			row.present, row.source = false, -1
			s.pending[key] = row
		}
	}
	maps.Copy(s.pending, rows)
	return nil
}

// readHotSnapshotRowsAcross is readHotSnapshotRows over the union of several
// servers holding slices of one side, under the same row and byte budget.
//
// The servers are read concurrently, so one caller deadline covers one round
// trip rather than one per server. Each read is individually bounded by the
// budget, and the union is checked against it once every read has returned,
// so what is held in memory is at most one budget per server. A read that
// overflows cancels the rest.
//
// A key read from two servers is reported as oversized, which every caller
// treats as "no evidence" rather than as a verdict. On the target side that is
// a row caught mid-move between shards; on the source side it is a
// disjointness violation, which the aggregate count already refuses to pass.
// Either way a per-key image cannot say which copy is the row.
func readHotSnapshotRowsAcross(ctx context.Context, dbs []*sql.DB, chunk *table.Chunk, info *table.TableInfo, columns, predicate string, limit int) (map[string]hotSnapshotRow, int, bool, error) {
	if len(dbs) == 1 {
		return readHotSnapshotRows(ctx, dbs[0], chunk, info, columns, predicate, limit)
	}
	results := make([]map[string]hotSnapshotRow, len(dbs))
	sizes := make([]int, len(dbs))
	g, gctx := errgroup.WithContext(ctx)
	for i, db := range dbs {
		g.Go(func() error {
			rows, size, oversized, err := readHotSnapshotRows(gctx, db, chunk, info, columns, predicate, limit)
			sizes[i] = size
			if err != nil {
				return err
			}
			if oversized {
				return errHotSnapshotOversized
			}
			results[i] = rows
			return nil
		})
	}
	err := g.Wait()
	total := 0
	for _, size := range sizes {
		total += size
	}
	if errors.Is(err, errHotSnapshotOversized) {
		return nil, total, true, nil
	}
	if err != nil {
		return nil, total, false, err
	}
	if total > hotSnapshotMaxBytes {
		return nil, total, true, nil
	}
	merged := make(map[string]hotSnapshotRow)
	for i, rows := range results {
		for key, row := range rows {
			if _, dup := merged[key]; dup {
				return nil, total, true, nil
			}
			row.source = i
			merged[key] = row
		}
		if len(merged) > limit {
			return nil, total, true, nil
		}
	}
	return merged, total, false, nil
}

// errHotSnapshotOversized is how one read in readHotSnapshotRowsAcross cancels
// its siblings on overflow. It never leaves this file: the caller reports it as
// oversized, which is not an error.
var errHotSnapshotOversized = errors.New("hot snapshot exceeds its budget")

// readHotSnapshotRows preserves tuple identity without delimiter collisions.
// Temporal keys are cast to their server representation to preserve fractional
// seconds/zero dates with parseTime=true; predicates still use native key types.
//
// It takes a rowQuerier (see inspect.go) rather than a *sql.DB so a caller can
// run the read inside a transaction. No caller does today — the settle path
// reads the target with its own point predicate and no transaction, because
// what it compares against is the stream's image rather than a frozen source.
func readHotSnapshotRows(ctx context.Context, db rowQuerier, chunk *table.Chunk, info *table.TableInfo, columns, predicate string, limit int) (map[string]hotSnapshotRow, int, bool, error) {
	if len(chunk.Key) == 0 {
		return nil, 0, false, fmt.Errorf("snapshot range has no key")
	}
	projections := make([]string, len(chunk.Key))
	types := make([]string, len(chunk.Key))
	for i, key := range chunk.Key {
		tp, ok := info.GetColumnMySQLType(key)
		if !ok {
			return nil, 0, false, fmt.Errorf("missing snapshot key type for %s", key)
		}
		types[i] = tp
		projections[i] = sqlescape.EscapeIdentifier(key)
		base, _, _ := strings.Cut(strings.ToUpper(tp), "(")
		switch base {
		case "DATE", "DATETIME", "TIMESTAMP", "TIME":
			projections[i] = "CAST(" + projections[i] + " AS CHAR)"
		}
	}
	query := fmt.Sprintf("SELECT %s, CRC32(CONCAT(%s)) FROM %s WHERE %s LIMIT %d", strings.Join(projections, ","), columns, info.QuotedTableName, predicate, limit+1)
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, 0, false, err
	}
	defer utils.CloseAndLog(rows)
	result := make(map[string]hotSnapshotRow)
	size, count := 0, 0
	for rows.Next() {
		count++
		if count > limit {
			return nil, size, true, nil
		}
		values := make([][]byte, len(chunk.Key))
		dest := make([]any, len(chunk.Key)+1)
		for i := range values {
			dest[i] = &values[i]
		}
		var crc uint64
		dest[len(values)] = &crc
		if err := rows.Scan(dest...); err != nil {
			return nil, size, false, err
		}
		key := make([]table.Datum, len(values))
		var identity []byte
		for i, value := range values {
			size += len(value) + 8
			if size > hotSnapshotMaxBytes {
				return nil, size, true, nil
			}
			identity = binary.BigEndian.AppendUint64(identity, uint64(len(value)))
			identity = append(identity, value...)
			key[i], err = table.NewDatumFromValue(value, types[i])
			if err != nil {
				return nil, size, false, err
			}
		}
		// Unique keys should make this impossible; reject an invariant violation
		// rather than overwrite evidence if that contract ever changes.
		if _, exists := result[string(identity)]; exists {
			return nil, size, false, fmt.Errorf("duplicate snapshot key")
		}
		result[string(identity)] = hotSnapshotRow{key: key, crc: crc, present: true}
	}
	return result, size, false, rows.Err()
}
