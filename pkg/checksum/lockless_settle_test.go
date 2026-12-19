package checksum

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/require"
)

// parkedEvent is one scripted change: the event the reader would have parked
// at. err, if set, is delivered instead, which is how a rewrite is expressed.
type parkedEvent struct {
	key     []any
	image   []any
	deleted bool
	err     error
}

// parkingFeed scripts the change.Source half of a verification, standing in for
// the real clients. Each call to VerifyRowAtNextChange consumes the scripted event whose
// key the watch recognises — order-independent, because which row the settler
// asks about first is map iteration order — and runs the feed's flush before
// handing it to the verifier, in the order change.RowParker.Verify does.
//
// Scripting no event at all is the row that went quiet: nothing arrives and the
// caller's budget ends the wait, which is the real shape of that case rather
// than a shortcut around it. Scripting one the watch does *not* recognise is a
// harness bug and says so, rather than looking like a quiet row.
type parkingFeed struct {
	change.MockSource

	mu     sync.Mutex
	events []parkedEvent
	// rewriteAfter, when positive, makes every verification past that many
	// deliveries report the row as rewritten.
	rewriteAfter int
	// applyFn, when set, runs after the flush on the parked-event path only. A
	// test that scripts the catch-up the parked event carries puts it here, not
	// in FlushFn: the checker also drains every feed in the background (a retry
	// waiting on its flush gate requests one), and a catch-up in FlushFn can then
	// land before the settle runs, leaving the snapshot to verify by polling.
	applyFn func(ctx context.Context) error
	watches []contract.RowWatch
}

var _ change.ParkableSource = (*parkingFeed)(nil)

func (f *parkingFeed) VerifyRowAtNextChange(ctx context.Context, watch contract.RowWatch, verify contract.RowVerifier) error {
	f.mu.Lock()
	f.watches = append(f.watches, watch)
	switch {
	case f.rewriteAfter > 0 && len(f.watches) > f.rewriteAfter:
		f.mu.Unlock()
		return contract.ErrRowRewritten
	case len(f.events) == 0:
		f.mu.Unlock()
		<-ctx.Done()
		return ctx.Err()
	}
	index := -1
	for i, ev := range f.events {
		if ev.err != nil || watch.Match(ev.key) {
			index = i
			break
		}
	}
	if index < 0 {
		f.mu.Unlock()
		return fmt.Errorf("no scripted event matches the watch on %s.%s", watch.Schema, watch.Table)
	}
	ev := f.events[index]
	f.events = append(f.events[:index], f.events[index+1:]...)
	f.mu.Unlock()

	if ev.err != nil {
		return ev.err
	}
	if err := f.Flush(ctx); err != nil {
		return err
	}
	if f.applyFn != nil {
		if err := f.applyFn(ctx); err != nil {
			return err
		}
	}
	return verify(ctx, ev.key, ev.image, ev.deleted)
}

func (f *parkingFeed) watchCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.watches)
}

// settleTestSettler builds the settler the checker would build: the source, the
// feed, and a logger. Everything else about a running check is irrelevant to it,
// which is the point of it being its own type.
func settleTestSettler(t *testing.T, db *sql.DB, feed change.Source) *rowSettler {
	t.Helper()
	cfg := CheckerConfig{}
	applySharedDefaults(&cfg)
	return newRowSettler([]*sql.DB{db}, []change.Source{feed}, cfg.Logger)
}

// pendingSnapshot captures a snapshot and asserts the fallback really did leave
// obligations outstanding, so a settle verdict is about the settle path rather
// than about an empty work set.
func pendingSnapshot(t *testing.T, db *sql.DB, chunk *table.Chunk, wantPending int) *hotSnapshot {
	t.Helper()
	snapshot, err := captureHotSnapshot(t.Context(), []*sql.DB{db}, []*sql.DB{db}, chunk)
	require.NoError(t, err)
	require.NotNil(t, snapshot)
	passed, err := snapshot.check(t.Context())
	require.NoError(t, err)
	require.False(t, passed)
	require.Len(t, snapshot.pending, wantPending)
	return snapshot
}

// TestSettleHotRowCleanAgainstStreamImage is the case the escalation exists
// for: the target was behind when the snapshot froze, and the change that
// brings it level is the very event the feed parks at. Polling could have found
// this too, eventually and only by luck — what matters is that comparing
// against the stream's image reaches the verdict without the source ever having
// to hold still.
func TestSettleHotRowCleanAgainstStreamImage(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	feed := &parkingFeed{events: []parkedEvent{{key: []any{int64(2)}, image: []any{int64(2), int64(20)}}}}
	feed.FlushFn = func(ctx context.Context) error {
		_, err := db.ExecContext(ctx, "REPLACE INTO dst VALUES (2,20)")
		return err
	}

	verdict, err := settleTestSettler(t, db, feed).settle(t.Context(), snapshot)
	require.NoError(t, err)
	require.Equal(t, settleClean, verdict)
	require.Empty(t, snapshot.pending, "a verified row must stop being an obligation")
}

// TestSettleHotRowDivergedAgainstStreamImage is the verdict polling can never
// reach. The feed delivered the source's value for the row and the flush
// applied everything up to it, so a target that still holds something else is
// wrong — there is no in-flight change left that could explain it.
func TestSettleHotRowDivergedAgainstStreamImage(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	feed := &parkingFeed{events: []parkedEvent{{key: []any{int64(2)}, image: []any{int64(2), int64(20)}}}}
	verdict, err := settleTestSettler(t, db, feed).settle(t.Context(), snapshot)
	require.NoError(t, err)
	require.Equal(t, settleDiverged, verdict)
}

// TestSettleHotRowMissingTargetRowDiverges covers the other divergence shape:
// the stream just wrote the row and the target has none.
func TestSettleHotRowMissingTargetRowDiverges(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	feed := &parkingFeed{events: []parkedEvent{{key: []any{int64(2)}, image: []any{int64(2), int64(20)}}}}
	verdict, err := settleTestSettler(t, db, feed).settle(t.Context(), snapshot)
	require.NoError(t, err)
	require.Equal(t, settleDiverged, verdict)
}

// TestSettleHotRowDeleteIsAVerdict is the case a source-side read cannot
// resolve at all. The obligation is an *absence* — a row the target holds and
// the source does not — and no SELECT can prove a row will stay absent, because
// there is nothing to hold. A delete event proves it directly: the stream said
// the row is gone and the flush carried that through, so the target must not
// have it.
func TestSettleHotRowDeleteIsAVerdict(t *testing.T) {
	for _, targetKeepsRow := range []bool{false, true} {
		t.Run(fmt.Sprint(targetKeepsRow), func(t *testing.T) {
			db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
			snapshotExec(t, db, "INSERT INTO src VALUES (1,10)")
			snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
			snapshot := pendingSnapshot(t, db, chunk, 1)
			for _, row := range snapshot.pending {
				require.False(t, row.present, "the outstanding obligation should be an absence")
			}

			feed := &parkingFeed{events: []parkedEvent{{key: []any{int64(2)}, deleted: true}}}
			if !targetKeepsRow {
				feed.FlushFn = func(ctx context.Context) error {
					_, err := db.ExecContext(ctx, "DELETE FROM dst WHERE id=2")
					return err
				}
			}

			verdict, err := settleTestSettler(t, db, feed).settle(t.Context(), snapshot)
			require.NoError(t, err)
			if targetKeepsRow {
				require.Equal(t, settleDiverged, verdict)
				return
			}
			require.Equal(t, settleClean, verdict)
		})
	}
}

// TestSettleHotRowRewrittenDefers: if the row changed again before the target
// could be read, the image handed over is no longer what the flush left behind,
// and the comparison would be against a value the target was never meant to
// hold. That is not a divergence and must not be reported as one.
func TestSettleHotRowRewrittenDefers(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	feed := &parkingFeed{events: []parkedEvent{{err: contract.ErrRowRewritten}}}
	verdict, err := settleTestSettler(t, db, feed).settle(t.Context(), snapshot)
	require.NoError(t, err)
	require.Equal(t, settleUnavailable, verdict)
}

// TestSettleHotRowQuietRowDefers: a row that produces no change inside its
// budget is not the case this exists for — the ordinary poll was already
// converging on it — so the range defers exactly as it did before settling
// existed.
func TestSettleHotRowQuietRowDefers(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	feed := &parkingFeed{} // no scripted change ever arrives
	start := time.Now()
	verdict, err := settleTestSettler(t, db, feed).settle(t.Context(), snapshot)
	require.NoError(t, err)
	require.Equal(t, settleUnavailable, verdict)
	require.Less(t, time.Since(start), settleBudget,
		"one quiet row must not be able to spend the whole range's budget")
}

// TestSettleHotSnapshotBanksProgress: rows are settled one at a time, so a run
// that gives up part way must keep what it proved. Otherwise a range with one
// stubborn row would re-verify every other row on every escalation.
func TestSettleHotSnapshotBanksProgress(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20),(3,30)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10)")
	snapshot := pendingSnapshot(t, db, chunk, 2)
	snapshotExec(t, db, "INSERT INTO dst VALUES (2,20),(3,30)")

	// Whichever row is settled first is verified; the second is rewritten
	// underneath us. Map iteration order picks which, and the assertion holds
	// either way.
	feed := &parkingFeed{
		events: []parkedEvent{
			{key: []any{int64(2)}, image: []any{int64(2), int64(20)}},
			{key: []any{int64(3)}, image: []any{int64(3), int64(30)}},
		},
		rewriteAfter: 1,
	}

	verdict, err := settleTestSettler(t, db, feed).settle(t.Context(), snapshot)
	require.NoError(t, err)
	require.Equal(t, settleUnavailable, verdict)
	require.Len(t, snapshot.pending, 1, "the row that was verified must not be waited for again")
}

// TestSettleHotSnapshotWithoutFeedIsUnavailable: the feed parking at the
// watched change is the whole mechanism, and library callers may have no feed.
// Without one the range stays exactly where it was before settling existed,
// rather than getting a verdict from a comparison nothing was holding still.
func TestSettleHotSnapshotWithoutFeedIsUnavailable(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	verdict, err := settleTestSettler(t, db, nil).settle(t.Context(), snapshot)
	require.NoError(t, err)
	require.Equal(t, settleUnavailable, verdict)
}

// TestSettleHotSnapshotWithoutParkingIsUnavailable: a feed that is not a
// change.ParkableSource cannot hold its reader at the watched change, so there
// is nothing to compare against. The range defers at once, without waiting out
// the budget for a change it could not be shown.
func TestSettleHotSnapshotWithoutParkingIsUnavailable(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	feed := &change.MockSource{}
	_, parks := change.Source(feed).(change.ParkableSource)
	require.False(t, parks, "the double must not be able to park for this test to mean anything")
	start := time.Now()
	verdict, err := settleTestSettler(t, db, feed).settle(t.Context(), snapshot)
	require.NoError(t, err)
	require.Equal(t, settleUnavailable, verdict)
	require.Less(t, time.Since(start), settleRowBudget, "nothing can arrive, so nothing is waited for")
	require.Len(t, snapshot.pending, 1, "no row is verified")
}

// TestSettleHotSnapshotPropagatesCancellation: the settle path swallows every
// timeout, because deferring is the right answer to all of them. It must not
// swallow the run being cancelled — that is not a verdict about the data.
func TestSettleHotSnapshotPropagatesCancellation(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := settleTestSettler(t, db, &parkingFeed{}).settle(ctx, snapshot)
	require.ErrorIs(t, err, context.Canceled)
}

// TestSettleRowKeyConversionBudgetDefers: a non-UTF-8 key is converted by a
// query that runs under the settle budget. That budget running out is a
// deferral, like every other internal timeout, and must not fail the checksum.
func TestSettleRowKeyConversionBudgetDefers(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id VARCHAR(10) CHARACTER SET latin1 PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES ('a',10),('é',20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES ('a',10),('é',99)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	var row hotSnapshotRow
	for _, r := range snapshot.pending {
		row = r
	}
	parent := t.Context()
	budget, cancel := context.WithDeadline(parent, time.Now().Add(-time.Second))
	defer cancel()
	verdict, err := settleTestSettler(t, db, &parkingFeed{}).settleRow(budget, parent, snapshot, row)
	require.NoError(t, err)
	require.Equal(t, settleUnavailable, verdict)
}

// TestExpectedImageCRCNonDefaultCollation: a string column whose collation is
// not its charset's default (and not _bin) must still evaluate. The image
// value merges with the column in a UNION, where two IMPLICIT collations of
// one charset are an illegal mix.
func TestExpectedImageCRCNonDefaultCollation(t *testing.T) {
	for _, tc := range []struct {
		name, ddl, insert string
		image             []any
	}{
		{"latin1_general_ci", "id INT PRIMARY KEY, s VARCHAR(20) CHARACTER SET latin1 COLLATE latin1_general_ci",
			"INSERT INTO src VALUES (1, 'abc')", []any{int32(1), "abc"}},
		{"latin1_german1_ci", "id INT PRIMARY KEY, s VARCHAR(20) CHARACTER SET latin1 COLLATE latin1_german1_ci",
			"INSERT INTO src VALUES (1, X'E9')", []any{int32(1), "\xe9"}},
		{"utf16_unicode_ci", "id INT PRIMARY KEY, s VARCHAR(20) CHARACTER SET utf16 COLLATE utf16_unicode_ci",
			"INSERT INTO src VALUES (1, X'004D')", []any{int32(1), "\x00M"}},
		{"enum_latin1_general_ci", "id INT PRIMARY KEY, e ENUM('x','y') CHARACTER SET latin1 COLLATE latin1_general_ci",
			"INSERT INTO src VALUES (1, 'y')", []any{int32(1), "y"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, chunk := snapshotTestTables(t, tc.ddl, []string{"id"})
			snapshotExec(t, db, tc.insert)
			sourceExprs, _, err := chunk.ColumnMapping.ChecksumExprs()
			require.NoError(t, err)
			var want uint64
			require.NoError(t, db.QueryRowContext(t.Context(),
				"SELECT CRC32(CONCAT("+sourceExprs+")) FROM src WHERE id=1").Scan(&want))
			got, err := expectedImageCRC(t.Context(), db, chunk, tc.image)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

// TestExpectedImageCRCMatchesRealRow is the load-bearing claim of the whole
// design: evaluating the checksum expressions over a row *image* gives the same
// answer as evaluating them over the row. If it did not, every settle verdict
// would be a comparison between two differently-normalised values, and the
// clean ones would be luck.
//
// It is checked over types whose text rendering differs from their storage —
// fractional-second temporals, decimals, binary, NULL — because those are where
// a mis-typed parameter would show up.
func TestExpectedImageCRCMatchesRealRow(t *testing.T) {
	for _, ddl := range []string{
		"id INT PRIMARY KEY, v INT, s VARCHAR(50), t DATETIME(6), b VARBINARY(20), d DECIMAL(10,3), n INT NULL",
		"id BIGINT PRIMARY KEY, v TINYINT, s TEXT, t TIMESTAMP(3) NULL, b BLOB, d DOUBLE, n DATE NULL",
	} {
		db, chunk := snapshotTestTables(t, ddl, []string{"id"})
		snapshotExec(t, db, `INSERT INTO src VALUES (1,-7,'héllo ''x''','2024-02-29 12:34:56.789012',x'00ff00',12.345,NULL)`)

		sourceExprs, _, err := chunk.ColumnMapping.ChecksumExprs()
		require.NoError(t, err)
		var want uint64
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT CRC32(CONCAT("+sourceExprs+")) FROM src WHERE id=1").Scan(&want))

		got, err := expectedImageCRC(t.Context(), db, chunk, readRowImage(t, db, "SELECT * FROM src WHERE id=1"))
		require.NoError(t, err)
		require.Equal(t, want, got, "ddl=%s", ddl)
	}
}

// TestExpectedImageCRCMatchesRealRowForBinlogTypes is the same equivalence over
// the two types where it is not free, with the image built from the Go types
// go-mysql decodes a row event into rather than from a SELECT.
//
// That distinction is the whole test. Reading the image back with SELECT hands
// back a FLOAT as a float64 already rounded to the column's precision and a BIT
// as []byte, so both happen to render correctly — and the real decoding, float32
// and int64, does not. UNION type merging widens, so the float32 (widened again
// to float64 by database/sql) merges to DOUBLE and renders every digit of its
// binary expansion, and a BIT(64) with its top bit set decodes to a negative
// int64 where the column's unsigned cast renders a value above MaxInt64.
// Neither fails the query: they return a CRC that is simply not the row's, so
// every hot row in such a table would settle to a false divergence.
func TestExpectedImageCRCMatchesRealRowForBinlogTypes(t *testing.T) {
	for _, tc := range []struct {
		ddl    string
		insert string
		image  []any
	}{
		// BIT casts to unsigned, so BIT(8)=5 and BIT(64)=5 both render as 5.
		{
			"id INT PRIMARY KEY, f FLOAT, b8 BIT(8), b64 BIT(64)",
			"INSERT INTO src VALUES (1, 0.1, b'00000101', 5)",
			[]any{int32(1), float32(0.1), int64(5), int64(5)},
		},
		// An all-ones BIT(64) decodes to int64(-1) but is 2^64-1 as unsigned.
		{
			"id INT PRIMARY KEY, b64 BIT(64)",
			"INSERT INTO src VALUES (1, 18446744073709551615)",
			[]any{int32(1), int64(-1)},
		},
		// A BIT with no declared width is BIT(1), and a negative float has to
		// survive the round trip back through the column's precision.
		{
			"id INT PRIMARY KEY, f FLOAT, b1 BIT, b17 BIT(17)",
			"INSERT INTO src VALUES (1, -3.4028234e+38, b'1', 131071)",
			[]any{int32(1), float32(-3.4028234e+38), int64(1), int64(131071)},
		},
		// NULL has no Go type to widen, and must stay NULL through the cast.
		{
			"id INT PRIMARY KEY, f FLOAT NULL, b8 BIT(8) NULL",
			"INSERT INTO src VALUES (1, NULL, NULL)",
			[]any{int32(1), nil, nil},
		},
		// A string column in another charset carries its own bytes: bound as
		// a plain parameter they would be read as utf8mb4, so latin1 C3 A9
		// ('Ã©') would render as 'é' and utf16 00 4D ('M') as two characters.
		{
			"id INT PRIMARY KEY, l1 VARCHAR(20) CHARACTER SET latin1, t TEXT CHARACTER SET latin1, gb VARCHAR(20) CHARACTER SET gbk, u16 VARCHAR(20) CHARACTER SET utf16, e ENUM('café') CHARACTER SET latin1",
			"INSERT INTO src VALUES (1, X'C3A9', X'636166E9', X'D0B0', X'004D', 'café')",
			[]any{int32(1), "\xc3\xa9", []byte("caf\xe9"), "\xd0\xb0", "\x00M", "café"},
		},
		{
			"id INT PRIMARY KEY, l1 VARCHAR(20) CHARACTER SET latin1, u16 VARCHAR(20) CHARACTER SET utf16",
			"INSERT INTO src VALUES (1, '', '')",
			[]any{int32(1), "", ""},
		},
	} {
		t.Run(tc.ddl, func(t *testing.T) {
			db, chunk := snapshotTestTables(t, tc.ddl, []string{"id"})
			snapshotExec(t, db, tc.insert)

			sourceExprs, _, err := chunk.ColumnMapping.ChecksumExprs()
			require.NoError(t, err)
			var want uint64
			require.NoError(t, db.QueryRowContext(t.Context(),
				"SELECT CRC32(CONCAT("+sourceExprs+")) FROM src WHERE id=1").Scan(&want))

			got, err := expectedImageCRC(t.Context(), db, chunk, tc.image)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

// TestExpectedImageCRCMatchesRealRowAcrossConversions is the same equivalence
// when the source and target column types differ. The checksum's cast comes
// from the target (see table.ColumnMapping.ChecksumCastTypes), so it can be a
// different type family from the source column the image is decoded from, and
// the binding has to follow the cast rather than the source type: a BIT renders
// its value under a numeric cast and its raw bytes under any other.
func TestExpectedImageCRCMatchesRealRowAcrossConversions(t *testing.T) {
	for _, tc := range []struct {
		name, src, dst, insert string
		image                  []any
	}{
		// cast to unsigned
		{"bit widening", "id INT PRIMARY KEY, b BIT(8)", "id INT PRIMARY KEY, b BIT(16)",
			"INSERT INTO src VALUES (1, b'00000101')", []any{int32(1), int64(5)}},
		{"bit64 all ones widening", "id INT PRIMARY KEY, b BIT(64)", "id INT PRIMARY KEY, b BIT(64)",
			"INSERT INTO src VALUES (1, 18446744073709551615)", []any{int32(1), int64(-1)}},
		// cast to signed and decimal: CAST(x'05' AS signed) would be 0
		{"bit to int", "id INT PRIMARY KEY, b BIT(8)", "id INT PRIMARY KEY, b INT",
			"INSERT INTO src VALUES (1, b'00000101')", []any{int32(1), int64(5)}},
		{"bit to decimal", "id INT PRIMARY KEY, b BIT(8)", "id INT PRIMARY KEY, b DECIMAL(10,2)",
			"INSERT INTO src VALUES (1, b'00000101')", []any{int32(1), int64(5)}},
		// cast to char and binary: a uint64 would render "5"
		{"bit to varchar", "id INT PRIMARY KEY, b BIT(8)", "id INT PRIMARY KEY, b VARCHAR(20)",
			"INSERT INTO src VALUES (1, b'00000101')", []any{int32(1), int64(5)}},
		{"bit17 to varbinary", "id INT PRIMARY KEY, b BIT(17)", "id INT PRIMARY KEY, b VARBINARY(20)",
			"INSERT INTO src VALUES (1, 131071)", []any{int32(1), int64(131071)}},
		// cast to double and float: CAST(x'05' AS ...) would not be 5
		{"bit to double", "id INT PRIMARY KEY, b BIT(8)", "id INT PRIMARY KEY, b DOUBLE",
			"INSERT INTO src VALUES (1, b'00000101')", []any{int32(1), int64(5)}},
		{"bit to float", "id INT PRIMARY KEY, b BIT(8)", "id INT PRIMARY KEY, b FLOAT",
			"INSERT INTO src VALUES (1, b'00000101')", []any{int32(1), int64(5)}},
		// narrowing to FLOAT: the source is rounded to FLOAT precision
		{"double to float", "id INT PRIMARY KEY, d DOUBLE", "id INT PRIMARY KEY, d FLOAT",
			"INSERT INTO src VALUES (1, 0.123456789)", []any{int32(1), float64(0.123456789)}},
		// string source into a BIT target: cast to binary, bound as-is
		{"varchar to bit", "id INT PRIMARY KEY, b VARCHAR(8)", "id INT PRIMARY KEY, b BIT(8)",
			"INSERT INTO src VALUES (1, '5')", []any{int32(1), "5"}},
		// a charset conversion: the image carries latin1 bytes, not utf8mb4
		{"latin1 to utf8mb4", "id INT PRIMARY KEY, s VARCHAR(20) CHARACTER SET latin1", "id INT PRIMARY KEY, s VARCHAR(20) CHARACTER SET utf8mb4",
			"INSERT INTO src VALUES (1, X'C3A920E9')", []any{int32(1), "\xc3\xa9 \xe9"}},
		// cast to the wider fractional precision, datetime(6)
		{"datetime narrowing", "id INT PRIMARY KEY, d DATETIME(6)", "id INT PRIMARY KEY, d DATETIME",
			"INSERT INTO src VALUES (1, '2026-01-01 10:00:00.999999')", []any{int32(1), "2026-01-01 10:00:00.999999"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, chunk := snapshotConversionTables(t, tc.src, tc.dst, []string{"id"})
			snapshotExec(t, db, tc.insert)

			sourceExprs, _, err := chunk.ColumnMapping.ChecksumExprs()
			require.NoError(t, err)
			var want uint64
			require.NoError(t, db.QueryRowContext(t.Context(),
				"SELECT CRC32(CONCAT("+sourceExprs+")) FROM src WHERE id=1").Scan(&want))

			got, err := expectedImageCRC(t.Context(), db, chunk, tc.image)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

// TestImageValueExpr covers the parts of the rendering that do not need a
// server: which types are special-cased, and that a BIT is bound as the value
// under a numeric cast and as its big-endian bytes under any other.
func TestImageValueExpr(t *testing.T) {
	for name, tc := range map[string]struct {
		tp, castTp string
		in         any
		wantExpr   string
		wantVal    any
	}{
		"int is bound as-is":     {"int", "signed", int32(7), "?", int32(7)},
		"varchar is bound as-is": {"varchar(20)", "char CHARACTER SET utf8mb4", "x", "?", "x"},
		"null short-circuits":    {"bit(8)", "unsigned", nil, "?", nil},
		"float is narrowed":      {"float", "char", float32(0.1), "CAST(? AS FLOAT)", float32(0.1)},
		"float with width":       {"float(10,2)", "char", float32(1), "CAST(? AS FLOAT)", float32(1)},
		"float unsigned":         {"float unsigned", "char", float32(1), "CAST(? AS FLOAT)", float32(1)},
		"double is not":          {"double", "char", float64(0.1), "?", float64(0.1)},
		// Numeric casts bind the value.
		"bit(1)":                {"bit(1)", "unsigned", int64(1), "?", uint64(1)},
		"bit with no width":     {"bit", "unsigned", int64(1), "?", uint64(1)},
		"bit(8)":                {"bit(8)", "unsigned", int64(5), "?", uint64(5)},
		"bit(64) all ones":      {"bit(64)", "unsigned", int64(-1), "?", uint64(18446744073709551615)},
		"bit decoded as uint64": {"bit(64)", "unsigned", uint64(7), "?", uint64(7)},
		"bit to signed":         {"bit(8)", "signed", int64(5), "?", uint64(5)},
		"bit to decimal":        {"bit(8)", "decimal(10,2)", int64(5), "?", uint64(5)},
		// Any other cast binds the big-endian bytes at the source width.
		"bit(8) to char":          {"bit(8)", "char CHARACTER SET utf8mb4", int64(5), "?", []byte{0x05}},
		"bit with no width, char": {"bit", "char CHARACTER SET utf8mb4", int64(1), "?", []byte{0x01}},
		"bit(9) rounds up":        {"bit(9)", "char CHARACTER SET utf8mb4", int64(257), "?", []byte{0x01, 0x01}},
		"bit(64) is big-endian":   {"bit(64)", "binary", int64(5), "?", []byte{0, 0, 0, 0, 0, 0, 0, 5}},
		"bit(64) all ones, bytes": {"bit(64)", "binary", int64(-1), "?", []byte{255, 255, 255, 255, 255, 255, 255, 255}},
	} {
		t.Run(name, func(t *testing.T) {
			expr, val, err := imageValueExpr(tc.tp, tc.castTp, tc.in)
			require.NoError(t, err)
			require.Equal(t, tc.wantExpr, expr)
			require.Equal(t, tc.wantVal, val)
		})
	}

	// A BIT column the stream did not decode to an integer is a mismatch
	// between what we believe the schema is and what arrived. Guessing would
	// mint a false divergence, so it is an error.
	_, _, err := imageValueExpr("bit(8)", "unsigned", "5")
	require.ErrorContains(t, err, "want an integer")

	_, _, err = imageValueExpr("bit(0)", "char CHARACTER SET utf8mb4", int64(1))
	require.ErrorContains(t, err, "malformed bit type")
}

// TestExpectedImageCRCRejectsShortImage: an image with fewer columns than the
// mapping expects would otherwise index out of range.
func TestExpectedImageCRCRejectsShortImage(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	_, err := expectedImageCRC(t.Context(), db, chunk, []any{int64(1)})
	require.ErrorContains(t, err, "binlog row image has 1 columns")
}

// readRowImage reads a row back as raw driver values, which is the shape a
// binlog after-image arrives in.
func readRowImage(t *testing.T, db *sql.DB, query string) []any {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), query)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck // test cleanup
	columns, err := rows.Columns()
	require.NoError(t, err)
	image := make([]any, len(columns))
	dest := make([]any, len(columns))
	for i := range dest {
		dest[i] = &image[i]
	}
	require.True(t, rows.Next())
	require.NoError(t, rows.Scan(dest...))
	require.NoError(t, rows.Err())
	return image
}

// TestKeyMatcher: the two sides of the comparison arrive by different routes —
// the stream decodes Go values, the snapshot holds Datums read back from MySQL
// — so the matcher has to put both through the column's declared type. It is
// only a matcher, so a value it cannot convert costs another wait rather than a
// wrong answer.
func TestKeyMatcher(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, name VARCHAR(20), value INT", []string{"id", "name"})
	snapshotExec(t, db, "INSERT INTO src VALUES (7,'abc',1)")

	// Build the snapshot's side through the production read, so this tests the
	// two real representations rather than two hand-built Datums.
	rows, _, _, err := readHotSnapshotRows(t.Context(), db, chunk, chunk.Table, "value", chunk.String(), 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	var want []table.Datum
	for _, row := range rows {
		want = row.key
	}

	match, err := keyMatcher(chunk.Table, chunk.Key, want)
	require.NoError(t, err)

	require.True(t, match([]any{int64(7), "abc"}), "the ordinary decoding must match")
	require.True(t, match([]any{int32(7), []byte("abc")}), "a narrower int and a byte-slice string are the same key")
	require.False(t, match([]any{int64(8), "abc"}))
	require.False(t, match([]any{int64(7), "abd"}))
	require.False(t, match([]any{int64(7)}), "a key of the wrong arity is not a match")
	require.False(t, match([]any{"not a number", "abc"}), "an unconvertible value must fail closed")

	_, err = keyMatcher(chunk.Table, chunk.Key, want[:1])
	require.Error(t, err, "a snapshot key that does not fit the chunk key is a bug, not a miss")
	_, err = keyMatcher(chunk.Table, []string{"nosuch"}, want[:1])
	require.Error(t, err)
}

// TestKeyMatcherNonUTF8Key: the snapshot reads a latin1 key back as utf8mb4,
// and the stream decodes it as the column's own bytes, so latin1 'é' is C3 A9
// on one side and E9 on the other. binlogKey converts the snapshot's side to
// the column's charset so the two can match; without it the watched row never
// matches and every settle of it defers.
func TestKeyMatcherNonUTF8Key(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id VARCHAR(10) CHARACTER SET latin1 PRIMARY KEY, n INT, u16 VARCHAR(10) CHARACTER SET utf16, value INT", []string{"id", "n", "u16"})
	snapshotExec(t, db, "INSERT INTO src VALUES (X'E9', 1, 'M', 1)")

	rows, _, _, err := readHotSnapshotRows(t.Context(), db, chunk, chunk.Table, "value", chunk.String(), 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	var snapshotKey []table.Datum
	for _, row := range rows {
		snapshotKey = row.key
	}
	require.Equal(t, "é", snapshotKey[0].Val, "the snapshot reads the key as utf8mb4")

	want, err := binlogKey(t.Context(), db, chunk.Table, chunk.Key, snapshotKey)
	require.NoError(t, err)
	require.Equal(t, "é", snapshotKey[0].Val, "the snapshot key is still what pointPredicate needs")
	match, err := keyMatcher(chunk.Table, chunk.Key, want)
	require.NoError(t, err)
	require.True(t, match([]any{"\xe9", int64(1), "\x00M"}), "the stream's bytes must match")
	require.False(t, match([]any{"é", int64(1), "\x00M"}), "utf8mb4 bytes are a different latin1 key")
	require.False(t, match([]any{"\xe9", int64(1), "M"}))
}

// TestCheckHotSnapshotEscalatesOnlyWhenExhausted: settling parks the change
// stream, which stops every other subscriber's progress for as long as it
// holds. It must therefore be the terminal step and not something every poll
// does. Below MaxHotAttempts the range keeps polling; at the limit it settles
// instead of deferring.
func TestCheckHotSnapshotEscalatesOnlyWhenExhausted(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	feed := &parkingFeed{events: []parkedEvent{{key: []any{int64(2)}, image: []any{int64(2), int64(20)}}}}
	cfg := CheckerConfig{MaxHotAttempts: 3}
	applySharedDefaults(&cfg)
	c := newLocklessChecker([]*sql.DB{db}, []*sql.DB{db}, nil, []change.Source{feed}, nil, &cfg)

	res := &workResult{item: &workItem{chunk: chunk}}
	// snapshot.check already consumed one attempt in pendingSnapshot.
	for snapshot.attempts < cfg.MaxHotAttempts-1 {
		c.checkHotSnapshot(t.Context(), res, snapshot)
		require.NoError(t, res.err)
		require.False(t, res.passed)
		require.False(t, res.deferHot)
		require.Zero(t, feed.watchCount(), "must not park the stream while ordinary polling is still allowed")
	}

	c.checkHotSnapshot(t.Context(), res, snapshot)
	require.NoError(t, res.err)
	require.Equal(t, 1, feed.watchCount())
	require.True(t, snapshot.settled)
	require.False(t, res.deferHot, "a settled divergence is a verdict, not a deferral")
	require.True(t, res.permanent, "no recopier configured, so a settled divergence is fatal")
	require.Equal(t, uint64(1), c.hotChunksSettledThisPass.Load())
	require.Equal(t, uint64(1), c.confirmedDifferences.Load(), "a settled divergence is a confirmed one")
}

// TestCheckHotSnapshotNotesAnUnparkableFeedOnce: from a feed that cannot park,
// every hot range defers, and the per-range info line is the same one a quiet
// row produces. The checker says why once, at the first escalation, so an
// operator can tell that retrying will not help — and does not repeat it per
// range. A feed that can park is not mentioned.
func TestCheckHotSnapshotNotesAnUnparkableFeedOnce(t *testing.T) {
	const notice = "lockless checksum: change feed cannot park, so its hot ranges will defer on every pass"
	for _, parkable := range []bool{false, true} {
		t.Run(fmt.Sprint("parkable=", parkable), func(t *testing.T) {
			db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
			snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
			snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
			snapshot := pendingSnapshot(t, db, chunk, 1)

			var feed change.Source = &change.MockSource{}
			if parkable {
				feed = &parkingFeed{} // parks, but no change arrives
			}
			logs := &settleLogRecorder{}
			cfg := CheckerConfig{MaxHotAttempts: 1, Logger: slog.New(logs)}
			applySharedDefaults(&cfg)
			c := newLocklessChecker([]*sql.DB{db}, []*sql.DB{db}, nil, []change.Source{feed}, nil, &cfg)

			for range 2 {
				res := &workResult{item: &workItem{chunk: chunk}}
				c.checkHotSnapshot(t.Context(), res, snapshot)
				require.NoError(t, res.err)
				require.True(t, res.deferHot)
			}
			want := 1
			if parkable {
				want = 0
			}
			require.Equal(t, want, logs.count(notice))
		})
	}
}

// settleLogRecorder counts log records by message.
type settleLogRecorder struct {
	mu       sync.Mutex
	messages []string
}

func (h *settleLogRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (h *settleLogRecorder) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.messages = append(h.messages, r.Message)
	return nil
}

func (h *settleLogRecorder) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *settleLogRecorder) WithGroup(string) slog.Handler      { return h }

func (h *settleLogRecorder) count(msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, m := range h.messages {
		if m == msg {
			n++
		}
	}
	return n
}

// TestLocklessSettlesHotChunkEndToEnd is the whole point of the escalation,
// driven through RunUntilClean rather than by calling settleHotSnapshot.
//
// The chunk's aggregate never matches — the source CRC changes on every read,
// which is what a continuously written range looks like — so the checker falls
// back to the row snapshot, and the snapshot never converges by polling either,
// because polling is passive: it reads the target and waits. Before settling,
// that combination had exactly one outcome regardless of whether the data was
// actually wrong. Now it reaches a verdict, and which verdict depends on the
// data:
//
//   - converge: the change the feed parks at is the one the target was missing,
//     so the flush lands it and the range verifies.
//   - diverge: the target holds a value the stream's image contradicts, so the
//     range is reported rather than deferred for the rest of the run.
func TestLocklessSettlesHotChunkEndToEnd(t *testing.T) {
	for _, converge := range []bool{true, false} {
		t.Run(fmt.Sprint(converge), func(t *testing.T) {
			db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
			snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
			snapshotExec(t, db, "INSERT INTO dst VALUES (1,10)")
			if !converge {
				// Present but wrong, which the stream's image contradicts.
				snapshotExec(t, db, "INSERT INTO dst VALUES (2,99)")
			}

			chunker := table.NewMockChunkerFromChunks(chunk)
			cfg := fastConfig()
			cfg.RetryDelay = time.Millisecond
			cfg.MaxHotAttempts = 3
			cfg.minPassInterval = time.Hour
			// No recopier: a settled divergence must be reported, which is the
			// clearest way to see that a verdict was reached at all.
			c := newTestChecker(t, chunker, cfg, func(_ context.Context, _ *table.Chunk, attempt int) (int64, int64, uint64, error) {
				return int64(attempt), 0, 1, nil // the source never stops moving
			})
			c.sourceDBs = []*sql.DB{db}
			c.snapshotChunk = func(ctx context.Context, chunk *table.Chunk) (*hotSnapshot, error) {
				return captureHotSnapshot(ctx, []*sql.DB{db}, []*sql.DB{db}, chunk)
			}
			// The feed parks at the next change to the outstanding row and
			// hands over its after-image; flushing carries every change up to
			// that event — including, when converging, the one the target was
			// missing.
			feed := &parkingFeed{events: []parkedEvent{{key: []any{int64(2)}, image: []any{int64(2), int64(20)}}}}
			if converge {
				feed.applyFn = func(ctx context.Context) error {
					_, err := db.ExecContext(ctx, "REPLACE INTO dst SELECT * FROM src")
					return err
				}
			}
			c.feeds = []change.Source{feed}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			err := c.RunUntilClean(ctx)

			stats := c.Stats()
			require.Equal(t, uint64(1), stats.HotChunksSettledThisPass, "the range must reach a verdict, not defer")
			require.Zero(t, stats.HotChunksDeferredThisPass)
			if converge {
				require.NoError(t, err)
				require.Zero(t, c.confirmedDifferences.Load(), "a settle that converged confirmed nothing")
				require.False(t, stats.FirstCleanPassAt.IsZero())
				var diffs int
				require.NoError(t, db.QueryRowContext(t.Context(),
					"SELECT COUNT(*) FROM src LEFT JOIN dst USING (id, value) WHERE dst.id IS NULL").Scan(&diffs))
				require.Zero(t, diffs, "the flush the settle path drove must have landed the missing row")
				return
			}
			require.ErrorIs(t, err, ErrPermanentDivergence,
				"a settled divergence is reported; before settling it was invisible")
			require.Equal(t, uint64(1), c.confirmedDifferences.Load())
			require.ErrorContains(t, err, "settled against the change stream",
				"a settled divergence names its own evidence, not aggregate CRCs it never read")
		})
	}
}

// A divergence settled against the change stream is reported by RunContinuous
// even when the run is cancelled straight after the verdict, and counted: the
// worker may drop its result on cancellation, so the verdict is latched,
// counted and logged where it is reached rather than in handleResult.
func TestLocklessContinuousSettledDivergenceSurvivesCancel(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)") // the stream's image contradicts row 2

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	chunker := table.NewMockChunkerFromChunks(chunk)
	cfg := fastConfig()
	cfg.RetryDelay = time.Millisecond
	cfg.MaxHotAttempts = 3
	cfg.minPassInterval = time.Hour
	cfg.Logger = slog.New(cancelOnInspect{Handler: slog.NewTextHandler(testWriter{}, nil), cancel: cancel})
	c := newTestChecker(t, chunker, cfg, func(_ context.Context, _ *table.Chunk, attempt int) (int64, int64, uint64, error) {
		return int64(attempt), 0, 1, nil // the source never stops moving
	})
	c.recopier = &fakeRecopier{recopyFn: func(context.Context, *table.Chunk) error {
		t.Error("RunContinuous must not repair")
		return nil
	}}
	c.sourceDBs = []*sql.DB{db}
	c.snapshotChunk = func(ctx context.Context, chunk *table.Chunk) (*hotSnapshot, error) {
		return captureHotSnapshot(ctx, []*sql.DB{db}, []*sql.DB{db}, chunk)
	}
	c.feeds = []change.Source{&parkingFeed{events: []parkedEvent{{key: []any{int64(2)}, image: []any{int64(2), int64(20)}}}}}

	err := c.RunContinuous(ctx)
	require.ErrorIs(t, err, ErrPermanentDivergence)
	require.ErrorContains(t, err, "settled against the change stream")
	require.ErrorIs(t, ctx.Err(), context.Canceled, "the run was cancelled after the verdict")
	require.Equal(t, uint64(1), c.Stats().PermanentFailures, "counted even if the worker dropped its result")
}

// TestCompareRowToImageRefusesAmbiguousTargetRead pins the guard that a point
// predicate must address exactly one target row before its value is read as a
// verdict.
//
// The predicate is rendered from the *source's* key, but it is evaluated by the
// target, under the target's collation. When those differ, one source key can
// address two target rows — here a case-sensitive source holding 'a' against a
// case-insensitive target holding both 'a' and 'A'. Neither of the two is "the"
// row, so whichever came back first would decide a verdict by accident. The
// range defers instead, and the ordinary retries carry it.
func TestCompareRowToImageRefusesAmbiguousTargetRead(t *testing.T) {
	schema, db := testutils.CreateUniqueTestDatabase(t)
	snapshotExec(t, db, "CREATE TABLE src (k VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs PRIMARY KEY, v INT)")
	// k alone is not unique on the target, which is what lets it hold both rows.
	snapshotExec(t, db, "CREATE TABLE dst (k VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci, v INT, PRIMARY KEY (k, v))")
	snapshotExec(t, db, "INSERT INTO src VALUES ('a',1)")
	snapshotExec(t, db, "INSERT INTO dst VALUES ('a',1),('A',2)")

	source, target := table.NewTableInfo(db, schema, "src"), table.NewTableInfo(db, schema, "dst")
	require.NoError(t, source.SetInfo(t.Context()))
	require.NoError(t, target.SetInfo(t.Context()))
	chunk := &table.Chunk{Key: []string{"k"}, Table: source, NewTable: target, ColumnMapping: table.NewColumnMapping(source, target, nil)}

	snapshot, err := captureHotSnapshot(t.Context(), []*sql.DB{db}, []*sql.DB{db}, chunk)
	require.NoError(t, err)
	require.NotNil(t, snapshot)

	var row hotSnapshotRow
	var found bool
	for _, pending := range snapshot.pending {
		if pending.present {
			row, found = pending, true
		}
	}
	require.True(t, found, "the source row should be an outstanding obligation")

	verdict, err := compareRowToImage(t.Context(), db, snapshot, row, []any{[]byte("a"), int32(1)}, false)
	require.NoError(t, err)
	require.Equal(t, settleUnavailable, verdict, "two target rows for one key is not a verdict")
}

// A move reads N sources, each with its own feed. A continuously updated row
// lives on exactly one of them, so its next change arrives on that source's
// feed and the range is settled there, as a one-source range is. The row here
// is on the second source, so settling on the first feed would wait out its
// budget and defer.
func TestLocklessSettlesHotRowOnTheFeedThatOwnsIt(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	other, _ := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10)")

	chunker := table.NewMockChunkerFromChunks(chunk)
	cfg := fastConfig()
	cfg.RetryDelay = time.Millisecond
	cfg.MaxHotAttempts = 3
	cfg.MaxPasses = 1
	cfg.minPassInterval = time.Hour
	c := newTestChecker(t, chunker, cfg, func(_ context.Context, _ *table.Chunk, attempt int) (int64, int64, uint64, error) {
		return int64(attempt), 0, 1, nil // the source never stops moving
	})
	sources := []*sql.DB{other, db}
	c.sourceDBs = sources
	c.snapshotChunk = func(ctx context.Context, chunk *table.Chunk) (*hotSnapshot, error) {
		return captureHotSnapshot(ctx, sources, []*sql.DB{db}, chunk)
	}
	owner := &parkingFeed{events: []parkedEvent{{key: []any{int64(2)}, image: []any{int64(2), int64(20)}}}}
	owner.applyFn = func(ctx context.Context) error {
		_, err := db.ExecContext(ctx, "REPLACE INTO dst SELECT * FROM src")
		return err
	}
	c.feeds = []change.Source{&parkingFeed{}, owner}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	err := c.RunUntilClean(ctx)

	stats := c.Stats()
	require.Equal(t, uint64(1), stats.HotChunksSettledThisPass, "the hot row must be settled on its own source's feed, not deferred")
	require.NoError(t, err)
}

// owner routes a row to the feed of the source it was read from. A row only
// the target holds has no source; with one feed that is still the only place
// its next change can arrive, and with several it has no owner.
func TestRowSettlerOwner(t *testing.T) {
	a, b := &sql.DB{}, &sql.DB{}
	fa, fb := &change.MockSource{}, &change.MockSource{}
	multi := newRowSettler([]*sql.DB{a, b}, []change.Source{fa, fb}, slog.Default())
	db, feed := multi.owner(hotSnapshotRow{source: 1})
	require.Same(t, b, db)
	require.Same(t, fb, feed)
	db, feed = multi.owner(hotSnapshotRow{source: -1})
	require.Nil(t, db)
	require.Nil(t, feed, "a target-only row has no owning source among several")

	single := newRowSettler([]*sql.DB{a}, []change.Source{fa}, slog.Default())
	db, feed = single.owner(hotSnapshotRow{source: -1})
	require.Same(t, a, db)
	require.Same(t, fa, feed)

	require.Nil(t, newRowSettler([]*sql.DB{a}, nil, slog.Default()), "no feed means no settler")
}

// TestCheckHotSnapshotDrainsBeforeDeferring: settling gives up on a row whose
// next change does not arrive, which is every row that has gone quiet. Before
// the range is deferred, the feed is drained in full and the snapshot checked
// once more, which verifies a quiet row the drain brought level. A drain that
// leaves the target wrong, or that cannot finish, still defers.
func TestCheckHotSnapshotDrainsBeforeDeferring(t *testing.T) {
	for _, tc := range []struct {
		name       string
		target     string // dst row 2 after the drain
		drainErr   error
		wantPassed bool
	}{
		{name: "drain brings the target level", target: "UPDATE dst SET value=20 WHERE id=2", wantPassed: true},
		{name: "target still wrong after the drain", target: "UPDATE dst SET value=98 WHERE id=2"},
		{name: "drain fails", target: "UPDATE dst SET value=20 WHERE id=2", drainErr: errors.New("reader is behind")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
			snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
			snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
			snapshot := pendingSnapshot(t, db, chunk, 1)

			feed := &parkingFeed{} // parks, but no change arrives: the row is quiet
			feed.FlushFn = func(ctx context.Context) error {
				if tc.drainErr != nil {
					return tc.drainErr
				}
				_, err := db.ExecContext(ctx, tc.target)
				return err
			}
			cfg := CheckerConfig{MaxHotAttempts: 1}
			applySharedDefaults(&cfg)
			c := newLocklessChecker([]*sql.DB{db}, []*sql.DB{db}, nil, []change.Source{feed}, nil, &cfg)

			res := &workResult{item: &workItem{chunk: chunk}}
			c.checkHotSnapshot(t.Context(), res, snapshot)
			require.NoError(t, res.err)
			require.Equal(t, 1, feed.watchCount(), "settling runs first")
			require.Equal(t, tc.wantPassed, res.passed)
			require.Equal(t, !tc.wantPassed, res.deferHot)
			require.Zero(t, c.hotChunksSettledThisPass.Load(), "a poll after a drain is not a settle")
		})
	}
}

// TestCheckHotSnapshotDrainPropagatesCancellation: a drain cut short by the run
// being cancelled is the run going away, not a deferral.
func TestCheckHotSnapshotDrainPropagatesCancellation(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")
	snapshot := pendingSnapshot(t, db, chunk, 1)

	ctx, cancel := context.WithCancel(t.Context())
	feed := &parkingFeed{}
	feed.FlushFn = func(context.Context) error {
		cancel()
		return context.Canceled
	}
	cfg := CheckerConfig{MaxHotAttempts: 1}
	applySharedDefaults(&cfg)
	c := newLocklessChecker([]*sql.DB{db}, []*sql.DB{db}, nil, []change.Source{feed}, nil, &cfg)

	res := &workResult{item: &workItem{chunk: chunk}}
	c.checkHotSnapshot(ctx, res, snapshot)
	require.ErrorIs(t, res.err, context.Canceled)
	require.False(t, res.passed)
	require.False(t, res.deferHot)
}

// TestCheckHotSnapshotDrainVerifiesRefreshedImage is the whole path the drain
// step exists for: a row changes once after capture and goes quiet, the target
// is still behind, settling finds no next change, and the drain brings the
// target to the new image. Only the refreshed image matches it, so this fails
// without either the refresh or the drain.
func TestCheckHotSnapshotDrainVerifiesRefreshedImage(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,5)")
	snapshot := pendingSnapshot(t, db, chunk, 1) // captured image of row 2 is 20
	// The source changes once after capture and goes quiet; the target skips 20.
	snapshotExec(t, db, "UPDATE src SET value=21 WHERE id=2")
	feed := &parkingFeed{}
	feed.FlushFn = func(ctx context.Context) error {
		_, err := db.ExecContext(ctx, "UPDATE dst SET value=21 WHERE id=2")
		return err
	}
	cfg := CheckerConfig{MaxHotAttempts: 1}
	applySharedDefaults(&cfg)
	c := newLocklessChecker([]*sql.DB{db}, []*sql.DB{db}, nil, []change.Source{feed}, nil, &cfg)

	res := &workResult{item: &workItem{chunk: chunk}}
	c.checkHotSnapshot(t.Context(), res, snapshot)
	require.NoError(t, res.err)
	require.True(t, res.passed)
	require.False(t, res.deferHot)
}

// TestCheckHotSnapshotDrainBudgetSpentSkipsLaterDrains: a feed that cannot
// drain within the budget defers the range without an error, and the rest of
// the pass's hot ranges defer without draining, so a feed that is not catching
// up costs the pass one budget rather than one per range.
func TestCheckHotSnapshotDrainBudgetSpentSkipsLaterDrains(t *testing.T) {
	db, chunk := snapshotTestTables(t, "id INT PRIMARY KEY, value INT", []string{"id"})
	snapshotExec(t, db, "INSERT INTO src VALUES (1,10),(2,20)")
	snapshotExec(t, db, "INSERT INTO dst VALUES (1,10),(2,99)")

	var drains atomic.Int32
	feed := &parkingFeed{}
	feed.FlushFn = func(ctx context.Context) error {
		drains.Add(1)
		<-ctx.Done() // never catches up
		return ctx.Err()
	}
	cfg := CheckerConfig{MaxHotAttempts: 1}
	applySharedDefaults(&cfg)
	c := newLocklessChecker([]*sql.DB{db}, []*sql.DB{db}, nil, []change.Source{feed}, nil, &cfg)
	c.drainBudget = 50 * time.Millisecond

	first := &workResult{item: &workItem{chunk: chunk}}
	c.checkHotSnapshot(t.Context(), first, pendingSnapshot(t, db, chunk, 1))
	require.NoError(t, first.err, "running out of the drain budget is not an error")
	require.True(t, first.deferHot)
	require.EqualValues(t, 1, drains.Load())
	require.True(t, c.drainBudgetSpent.Load())

	second := &workResult{item: &workItem{chunk: chunk}}
	c.checkHotSnapshot(t.Context(), second, pendingSnapshot(t, db, chunk, 1))
	require.NoError(t, second.err)
	require.True(t, second.deferHot)
	require.EqualValues(t, 1, drains.Load(), "a later range in the pass does not drain again")
}
