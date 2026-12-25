package checksum

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	mysql "github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
)

// The tests in this file pin what the checksum expression sees: which
// differences between a source row and its copy it must report, and which
// representation changes it must see through. Each one builds a source and a
// target table on one server, the way a migration does.

// sqlFixture is a source/target pair with a live change feed and an open
// chunker, ready to hand to NewChecker.
type sqlFixture struct {
	db      *sql.DB
	feed    change.Source
	chunker table.Chunker
}

// newSQLFixture opens a connection and starts a feed and chunker over the
// existing tables src and tgt. The caller creates and seeds both tables first.
func newSQLFixture(t *testing.T, src, tgt string) *sqlFixture {
	t.Helper()
	db, err := dbconn.New(testutils.DSN(), dbconn.NewDBConfig())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(db) })

	t1 := table.NewTableInfo(db, "test", src)
	require.NoError(t, t1.SetInfo(t.Context()))
	t2 := table.NewTableInfo(db, "test", tgt)
	require.NoError(t, t2.SetInfo(t.Context()))

	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	feed := change.NewBinlogClient(db, cfg.Addr, cfg.User, cfg.Passwd, applier.NewSingleTargetForTest(t, db), change.NewClientDefaultConfig())
	t.Cleanup(feed.Close)
	chunker, err := table.NewChunker(t1, table.ChunkerConfig{NewTable: t2})
	require.NoError(t, err)
	require.NoError(t, feed.AddSubscription(t1, t2, chunker))
	require.NoError(t, feed.Start(t.Context()))
	require.NoError(t, chunker.Open())
	return &sqlFixture{db: db, feed: feed, chunker: chunker}
}

// run builds a checker from config and runs it once, under a deadline long
// enough to confirm a stable divergence.
func (f *sqlFixture) run(t *testing.T, config *CheckerConfig) (*LocklessChecker, error) {
	t.Helper()
	checker, err := NewChecker([]*sql.DB{f.db}, f.chunker, []change.Source{f.feed}, config)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	return checker.(*LocklessChecker), checker.Run(ctx)
}

// detect runs a checker that does not repair, so a difference is reported as
// ErrPermanentDivergence.
func (f *sqlFixture) detect(t *testing.T) error {
	t.Helper()
	_, err := f.run(t, newDetectOnlyCheckerConfig(t, f.db))
	return err
}

func TestBasicValidation(t *testing.T) {
	testutils.RunSQL(t, "DROP TABLE IF EXISTS basic_validation, basic_validation2")
	testutils.RunSQL(t, "CREATE TABLE basic_validation (a INT NOT NULL, b INT, c INT, PRIMARY KEY (a))")
	testutils.RunSQL(t, "CREATE TABLE basic_validation2 (a INT NOT NULL, b INT, c INT, PRIMARY KEY (a))")
	f := newSQLFixture(t, "basic_validation", "basic_validation2")

	_, err := NewChecker(nil, f.chunker, []change.Source{f.feed}, newTestCheckerConfig(t, f.db))
	require.EqualError(t, err, "at least one source database must be provided")

	_, err = NewChecker([]*sql.DB{f.db}, nil, []change.Source{f.feed}, newTestCheckerConfig(t, f.db))
	require.EqualError(t, err, "chunker must be non-nil")

	_, err = NewChecker([]*sql.DB{f.db}, f.chunker, nil, newTestCheckerConfig(t, f.db))
	require.EqualError(t, err, "at least one feed must be provided")

	_, err = NewChecker([]*sql.DB{f.db}, f.chunker, []change.Source{f.feed}, nil)
	require.EqualError(t, err, "config must be non-nil")

	// A checker cannot repair without an applier, and Run always repairs, so
	// that has to fail here rather than on the first mismatch hours into a
	// migration.
	_, err = NewChecker([]*sql.DB{f.db}, f.chunker, []change.Source{f.feed}, NewCheckerDefaultConfig())
	require.EqualError(t, err, "applier must be non-nil: Run repairs the differences it finds")
}

// TestFixCorrupt: a row that exists only on the target is deleted by the
// repair, and a second checker over the repaired table finds nothing.
func TestFixCorrupt(t *testing.T) {
	testutils.RunSQL(t, "DROP TABLE IF EXISTS fixcorruption_t1, _fixcorruption_t1_new")
	testutils.RunSQL(t, "CREATE TABLE fixcorruption_t1 (a INT NOT NULL, b INT, c INT, PRIMARY KEY (a))")
	testutils.RunSQL(t, "CREATE TABLE _fixcorruption_t1_new (a INT NOT NULL, b INT, c INT, PRIMARY KEY (a))")
	testutils.RunSQL(t, "INSERT INTO fixcorruption_t1 VALUES (1, 2, 3)")
	testutils.RunSQL(t, "INSERT INTO _fixcorruption_t1_new VALUES (1, 2, 3)")
	testutils.RunSQL(t, "INSERT INTO _fixcorruption_t1_new VALUES (2, 2, 3)") // corrupt
	f := newSQLFixture(t, "fixcorruption_t1", "_fixcorruption_t1_new")

	checker, err := f.run(t, newTestCheckerConfig(t, f.db))
	require.NoError(t, err, "the extra row is repaired and the run passes")
	require.NotZero(t, checker.DifferencesFound())

	var n int
	require.NoError(t, f.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM _fixcorruption_t1_new").Scan(&n))
	require.Equal(t, 1, n, "the row only the target held was deleted")

	// A checker's first run continues from the chunker's position, so that a
	// resumed run keeps its watermark. The first checker left the chunker at
	// the end of the table: without a reset the second one would walk nothing.
	require.NoError(t, f.chunker.Reset())
	checker, err = f.run(t, newTestCheckerConfig(t, f.db))
	require.NoError(t, err)
	require.NotZero(t, checker.ChecksumStatus().Optimistic.ChunksPassedThisPass, "the second checker verified chunks")
	require.Zero(t, checker.DifferencesFound(), "the repaired table verifies clean")
}

// cancellingApplier cancels the run the first time the checksum repairs a
// chunk, so the cancellation lands inside an attempt, after chunks are in
// flight, rather than between two, where Run's own pre-attempt check would
// absorb it. What it does next decides how that attempt ends.
type cancellingApplier struct {
	applier.Applier
	cancel context.CancelFunc
	once   sync.Once
	// failWith fails the repair. Nil lets it succeed.
	failWith error
}

func (c *cancellingApplier) Apply(ctx context.Context, chunk *table.Chunk, rows [][]any, callback applier.ApplyCallback) error {
	c.once.Do(c.cancel)
	if c.failWith != nil {
		return c.failWith
	}
	return c.Applier.Apply(ctx, chunk, rows, callback)
}

// A continuous verification pass is cancelled when the operator drops the
// sentinel and the deferred cutover proceeds. sentinel.Wait requires its
// callback to render that shutdown as a benign cancellation, because any other
// error aborts the run. So a run interrupted part-way through its final
// attempt must report the cancellation itself rather than wrap it in something
// the caller cannot tell from a genuine failure, such as ErrAttemptsExhausted.
//
// Cancellation does not excuse a failure the run would have had anyway,
// though. A repair that failed on its own terms says something a cancellation
// does not, so it stays in the error, and a caller filtering benign shutdowns
// must not accept it as one.
//
// Each case runs with one attempt, where the cancellation lands in the last
// one and Run leaves its loop at the end, and with the default budget, where
// Run leaves at the check before the next attempt.
func TestChecksumCancelledMidAttempt(t *testing.T) {
	repairFailed := errors.New("repair rejected by the target")
	for i, tc := range []struct {
		name string
		// failWith is what the repair returns; nil lets it succeed.
		failWith error
		assert   func(t *testing.T, err error)
	}{
		{
			name: "the repair fails on the cancellation",
			// The shape any ctx-aware call downstream of the repair returns
			// once the run is cancelled.
			failWith: fmt.Errorf("apply chunk: %w", context.Canceled),
			assert: func(t *testing.T, err error) {
				require.ErrorIs(t, err, context.Canceled)
				require.True(t, checksumCanceled(err),
					"a cancelled run must be filterable as a benign shutdown")
				require.NotErrorIs(t, err, ErrAttemptsExhausted)
			},
		},
		{
			name:     "the repair fails on its own terms",
			failWith: repairFailed,
			assert: func(t *testing.T, err error) {
				require.ErrorIs(t, err, repairFailed, "the error that failed the repair stays triagable")
				require.False(t, checksumCanceled(err),
					"a caller filtering benign shutdowns must not accept this as one")
				require.ErrorIs(t, err, context.Canceled,
					"a caller that checks for a shutdown still sees the cancellation")
				require.NotErrorIs(t, err, ErrAttemptsExhausted, "the run was cancelled, not out of attempts")
			},
		},
		{
			// The repair lands, but the cancellation stops the pass that would
			// have confirmed it, so nothing was verified: the run reports the
			// cancellation, never success.
			name: "the repair succeeds and the run is cancelled before a clean pass",
			assert: func(t *testing.T, err error) {
				require.ErrorIs(t, err, context.Canceled)
				require.True(t, checksumCanceled(err))
				require.NotErrorIs(t, err, ErrAttemptsExhausted)
			},
		},
	} {
		for _, maxRetries := range []int{1, NewCheckerDefaultConfig().MaxRetries} {
			t.Run(fmt.Sprintf("%s/max_retries_%d", tc.name, maxRetries), func(t *testing.T) {
				runCancelledMidAttempt(t, fmt.Sprintf("cancelmid_%d_%d", i, maxRetries), maxRetries, tc.failWith, tc.assert)
			})
		}
	}
}

// runCancelledMidAttempt runs one case of TestChecksumCancelledMidAttempt on a
// fresh table whose only row diverged, so the first chunk is repaired.
func runCancelledMidAttempt(t *testing.T, tbl string, maxRetries int, failWith error, assert func(t *testing.T, err error)) {
	t.Helper()
	testutils.RunSQL(t, fmt.Sprintf("DROP TABLE IF EXISTS %s, _%s_new", tbl, tbl))
	testutils.RunSQL(t, fmt.Sprintf("CREATE TABLE %s (a INT NOT NULL, b INT, c INT, PRIMARY KEY (a))", tbl))
	testutils.RunSQL(t, fmt.Sprintf("CREATE TABLE _%s_new (a INT NOT NULL, b INT, c INT, PRIMARY KEY (a))", tbl))
	testutils.RunSQL(t, fmt.Sprintf("INSERT INTO %s VALUES (1, 2, 3)", tbl))
	testutils.RunSQL(t, fmt.Sprintf("INSERT INTO _%s_new VALUES (1, 2, 4)", tbl)) // diverged, so the chunk is repaired
	f := newSQLFixture(t, tbl, "_"+tbl+"_new")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	config := newTestCheckerConfig(t, f.db)
	config.MaxRetries = maxRetries
	config.Applier = &cancellingApplier{
		Applier:  applier.NewSingleTargetForTest(t, f.db),
		cancel:   cancel,
		failWith: failWith,
	}
	checker, err := NewChecker([]*sql.DB{f.db}, f.chunker, []change.Source{f.feed}, config)
	require.NoError(t, err)

	assert(t, checker.Run(ctx))
}

func TestCorruptChecksum(t *testing.T) {
	testutils.RunSQL(t, "DROP TABLE IF EXISTS chkpcorruptt1, _chkpcorruptt1_new")
	testutils.RunSQL(t, "CREATE TABLE chkpcorruptt1 (a INT NOT NULL, b INT, c INT, PRIMARY KEY (a))")
	testutils.RunSQL(t, "CREATE TABLE _chkpcorruptt1_new (a INT NOT NULL, b INT, c INT, PRIMARY KEY (a))")
	testutils.RunSQL(t, "INSERT INTO chkpcorruptt1 VALUES (1, 2, 3)")
	testutils.RunSQL(t, "INSERT INTO _chkpcorruptt1_new VALUES (1, 2, 3)")
	testutils.RunSQL(t, "INSERT INTO _chkpcorruptt1_new VALUES (2, 2, 3)") // corrupt
	f := newSQLFixture(t, "chkpcorruptt1", "_chkpcorruptt1_new")
	require.ErrorIs(t, f.detect(t), ErrPermanentDivergence)
}

// TestCorruptBinaryChecksum tests that the checksum detects corruption in a
// fixed-length BINARY(N) column. Previously the checksum cast binary columns
// to binary(0), which truncates every value to zero bytes — so any two values
// produced identical CRCs and the contents of BINARY(N) columns were
// completely invisible to the checksum.
func TestCorruptBinaryChecksum(t *testing.T) {
	testutils.RunSQL(t, "DROP TABLE IF EXISTS chkpcorruptbin1, _chkpcorruptbin1_new")
	testutils.RunSQL(t, "CREATE TABLE chkpcorruptbin1 (a INT NOT NULL, b BINARY(16) NOT NULL, PRIMARY KEY (a))")
	testutils.RunSQL(t, "CREATE TABLE _chkpcorruptbin1_new (a INT NOT NULL, b BINARY(16) NOT NULL, PRIMARY KEY (a))")
	testutils.RunSQL(t, "INSERT INTO chkpcorruptbin1 VALUES (1, UNHEX('00112233445566778899AABBCCDDEEFF'))")
	testutils.RunSQL(t, "INSERT INTO _chkpcorruptbin1_new SELECT * FROM chkpcorruptbin1")
	// Corrupt the binary value on the target: same length, different contents.
	testutils.RunSQL(t, "UPDATE _chkpcorruptbin1_new SET b = UNHEX('FFEEDDCCBBAA99887766554433221100') WHERE a = 1")
	f := newSQLFixture(t, "chkpcorruptbin1", "_chkpcorruptbin1_new")
	require.ErrorIs(t, f.detect(t), ErrPermanentDivergence)
}

// TestBoundaryCases: NULL and the empty string are different values.
func TestBoundaryCases(t *testing.T) {
	testutils.RunSQL(t, "DROP TABLE IF EXISTS checkert1, _checkert1_new")
	testutils.RunSQL(t, "CREATE TABLE checkert1 (a INT NOT NULL, b FLOAT, c VARCHAR(255), PRIMARY KEY (a))")
	testutils.RunSQL(t, "CREATE TABLE _checkert1_new (a INT NOT NULL, b FLOAT, c VARCHAR(255), PRIMARY KEY (a))")
	testutils.RunSQL(t, "INSERT INTO checkert1 VALUES (1, 2.2, '')")        // null vs empty string
	testutils.RunSQL(t, "INSERT INTO _checkert1_new VALUES (1, 2.2, NULL)") // should not compare
	f := newSQLFixture(t, "checkert1", "_checkert1_new")
	require.ErrorIs(t, f.detect(t), ErrPermanentDivergence)

	// UPDATE the source to also be NULL.
	testutils.RunSQL(t, "UPDATE checkert1 SET c = NULL")
	g := newSQLFixture(t, "checkert1", "_checkert1_new")
	require.NoError(t, g.detect(t))
}

// TestChangeDataTypeDatetime: widening TIMESTAMP to TIMESTAMP(6) loses
// nothing, so the checksum must see through it.
func TestChangeDataTypeDatetime(t *testing.T) {
	testutils.RunSQL(t, "DROP TABLE IF EXISTS tdatetime, _tdatetime_new")
	testutils.RunSQL(t, `CREATE TABLE tdatetime (
	id bigint NOT NULL AUTO_INCREMENT primary key,
	created_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
	updated_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
	issued_at timestamp NULL DEFAULT NULL,
	activated_at timestamp NULL DEFAULT NULL,
	deactivated_at timestamp NULL DEFAULT NULL
	)`)
	testutils.RunSQL(t, `CREATE TABLE _tdatetime_new (
	id bigint NOT NULL AUTO_INCREMENT primary key,
	created_at timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
	updated_at timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
	issued_at timestamp(6) NULL DEFAULT NULL,
	activated_at timestamp(6) NULL DEFAULT NULL,
	deactivated_at timestamp(6) NULL DEFAULT NULL
	)`)
	testutils.RunSQL(t, `INSERT INTO tdatetime (created_at, updated_at, issued_at, activated_at, deactivated_at) VALUES
	('2023-05-18 09:28:46', '2023-05-18 09:33:27', '2023-05-18 09:28:45', '2023-05-18 09:28:45', NULL               ),
	('2023-05-18 09:34:38', '2023-05-24 07:38:25', '2023-05-18 09:34:37', '2023-05-18 09:34:37', '2023-05-24 07:38:25'),
	('2023-05-24 07:34:36', '2023-05-24 07:34:36', '2023-05-24 07:34:35', NULL               , NULL               ),
	('2023-05-24 07:41:05', '2023-05-25 06:15:37', '2023-05-24 07:41:04', '2023-05-24 07:41:04', '2023-05-25 06:15:37'),
	('2023-05-25 06:17:30', '2023-05-25 06:17:30', '2023-05-25 06:17:29', '2023-05-25 06:17:29', NULL               ),
	('2023-05-25 06:18:33', '2023-05-25 06:41:13', '2023-05-25 06:18:32', '2023-05-25 06:18:32', '2023-05-25 06:41:13'),
	('2023-05-25 06:24:23', '2023-05-25 06:24:23', '2023-05-25 06:24:22', NULL               , NULL               ),
	('2023-05-25 06:41:35', '2023-05-28 23:45:09', '2023-05-25 06:41:34', '2023-05-25 06:41:34', '2023-05-28 23:45:09'),
	('2023-05-25 06:44:41', '2023-05-28 23:45:03', '2023-05-25 06:44:40', '2023-05-25 06:46:48', '2023-05-28 23:45:03'),
	('2023-05-26 06:24:24', '2023-05-28 23:45:01', '2023-05-26 06:24:23', '2023-05-26 06:24:42', '2023-05-28 23:45:01'),
	('2023-05-28 23:46:07', '2023-05-29 00:57:55', '2023-05-28 23:46:05', '2023-05-28 23:46:05', NULL               ),
	('2023-05-28 23:53:34', '2023-05-29 00:57:56', '2023-05-28 23:53:33', '2023-05-28 23:58:09', NULL               );`)
	testutils.RunSQL(t, `INSERT INTO _tdatetime_new SELECT * FROM tdatetime`)
	f := newSQLFixture(t, "tdatetime", "_tdatetime_new")
	checker, err := f.run(t, newTestCheckerConfig(t, f.db))
	require.NoError(t, err)
	require.Zero(t, checker.DifferencesFound())
}

// TestColumnBoundaryShift is a regression test for the missing inter-column
// separator in the checksum expression. Without a separator, CONCAT() lets
// content shift across adjacent column boundaries undetected: the rows
// ('x0', 'y') and ('x', '0y') concatenate to the same string ("x00y0",
// including the ISNULL digits) and therefore the same CRC32. The checksum
// must report these rows as different.
func TestColumnBoundaryShift(t *testing.T) {
	testutils.RunSQL(t, "DROP TABLE IF EXISTS colshift_t1, _colshift_t1_new")
	testutils.RunSQL(t, "CREATE TABLE colshift_t1 (id INT NOT NULL, a VARCHAR(255), b VARCHAR(255), PRIMARY KEY (id))")
	testutils.RunSQL(t, "CREATE TABLE _colshift_t1_new (id INT NOT NULL, a VARCHAR(255), b VARCHAR(255), PRIMARY KEY (id))")
	// The trailing '0' of column a has migrated to the front of column b
	// in the target table. The data is different, so the checksum must fail.
	testutils.RunSQL(t, "INSERT INTO colshift_t1 VALUES (1, 'x0', 'y')")
	testutils.RunSQL(t, "INSERT INTO _colshift_t1_new VALUES (1, 'x', '0y')")
	f := newSQLFixture(t, "colshift_t1", "_colshift_t1_new")
	require.ErrorIs(t, f.detect(t), ErrPermanentDivergence)
}

// TestChecksumTypeConversions checks that the checksum sees through
// value-preserving type conversions and still detects lossy ones. The target
// is populated with INSERT ... SELECT from the source, so it holds exactly
// what MySQL stores for the source value under the target's type (unless
// targetValue overrides it to simulate a divergence).
//
// The widening cases used to fall through castableTp's default branch and fail
// forever: an UNSIGNED DECIMAL never reached the "decimal" case (169.09 vs
// 169.0900), and BIT(N) was cast to char, which compares the raw bytes at
// each side's own width (0x01 vs 0x0001). The temporal cases used to be cast
// to a bare datetime, which rounds to the second: a TIMESTAMP(6) -> TIMESTAMP
// narrowing (which MySQL rounds without a warning) and a sub-second divergence
// both checksummed clean.
func TestChecksumTypeConversions(t *testing.T) {
	for _, tc := range []struct {
		name, srcType, tgtType, value, targetValue string
		wantMismatch                               bool
	}{
		{name: "decimal_unsigned_scale", srcType: "DECIMAL(10,2) UNSIGNED", tgtType: "DECIMAL(12,4) UNSIGNED", value: "169.09"},
		{name: "decimal_zerofill_scale", srcType: "DECIMAL(10,2) ZEROFILL", tgtType: "DECIMAL(12,4) ZEROFILL", value: "169.09"},
		{name: "bit_width", srcType: "BIT(8)", tgtType: "BIT(16)", value: "b'00000001'"},
		// A string or binary copied into BIT stores its bytes ('5' is 0x35),
		// everything else its numeric value.
		{name: "varchar_to_bit", srcType: "VARCHAR(8)", tgtType: "BIT(8)", value: "'5'"},
		{name: "latin1_varchar_to_bit", srcType: "VARCHAR(1) CHARACTER SET latin1", tgtType: "BIT(8)", value: "_latin1 x'E9'"},
		{name: "varbinary_to_bit", srcType: "VARBINARY(8)", tgtType: "BIT(8)", value: "x'05'"},
		{name: "json_to_bit", srcType: "JSON", tgtType: "BIT(8)", value: "'5'"},
		{name: "int_to_bit", srcType: "INT", tgtType: "BIT(8)", value: "5"},
		{name: "float_to_bit", srcType: "FLOAT", tgtType: "BIT(8)", value: "5"},
		{name: "enum_to_bit", srcType: "ENUM('a','b')", tgtType: "BIT(8)", value: "'b'"},
		{name: "timestamp_widening", srcType: "TIMESTAMP", tgtType: "TIMESTAMP(6)", value: "'2026-01-01 10:00:00'"},
		{name: "datetime_partial_widening", srcType: "DATETIME(3)", tgtType: "DATETIME(6)", value: "'2026-01-01 10:00:00.123'"},
		// Narrowing with no fractional data loses nothing, so it must pass.
		{name: "timestamp_narrowing_no_fraction", srcType: "TIMESTAMP(6)", tgtType: "TIMESTAMP", value: "'2026-01-01 10:00:00.000000'"},
		// MySQL rounds .999999 up to 10:00:01 with no warning.
		{name: "timestamp_narrowing_lossy", srcType: "TIMESTAMP(6)", tgtType: "TIMESTAMP", value: "'2026-01-01 10:00:00.999999'", wantMismatch: true},
		{name: "datetime_partial_narrowing_lossy", srcType: "DATETIME(6)", tgtType: "DATETIME(3)", value: "'2026-01-01 10:00:00.123456'", wantMismatch: true},
		{name: "datetime_subsecond_divergence", srcType: "DATETIME(6)", tgtType: "DATETIME(6)", value: "'2026-01-01 10:00:00.200000'", targetValue: "'2026-01-01 10:00:00.100000'", wantMismatch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, tgt := "chkconv_"+tc.name, "_chkconv_"+tc.name+"_new"
			testutils.RunSQL(t, "DROP TABLE IF EXISTS "+src+", "+tgt)
			testutils.RunSQL(t, "CREATE TABLE "+src+" (a INT NOT NULL PRIMARY KEY, v "+tc.srcType+" NOT NULL)")
			testutils.RunSQL(t, "CREATE TABLE "+tgt+" (a INT NOT NULL PRIMARY KEY, v "+tc.tgtType+" NOT NULL)")
			testutils.RunSQL(t, "INSERT INTO "+src+" VALUES (1, "+tc.value+")")
			if tc.targetValue != "" {
				testutils.RunSQL(t, "INSERT INTO "+tgt+" VALUES (1, "+tc.targetValue+")")
			} else {
				testutils.RunSQL(t, "INSERT INTO "+tgt+" SELECT a, v FROM "+src)
			}
			t.Cleanup(func() {
				testutils.RunSQL(t, "DROP TABLE IF EXISTS "+src+", "+tgt)
			})
			f := newSQLFixture(t, src, tgt)
			err := f.detect(t)
			if tc.wantMismatch {
				require.ErrorIs(t, err, ErrPermanentDivergence)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
