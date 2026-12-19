package archive

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/checkpoint"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ordersTable = `CREATE TABLE orders (
	id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
	created_at DATETIME NOT NULL,
	note VARCHAR(20) NULL,
	KEY created_at (created_at)
)`
	oldOrders = "SELECT * FROM orders WHERE created_at < '2010-01-01'"
)

// newOrdersDB creates a database holding the orders table, with 5000 rows from
// 2001 (enough for several chunks) and 1000 rows from 2021, and returns its
// name and a connection to it.
func newOrdersDB(t *testing.T) (string, *sql.DB) {
	t.Helper()
	dbName, db := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, ordersTable)
	testutils.RunSQLInDatabase(t, dbName, `INSERT INTO orders (created_at, note)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 1000)
		SELECT '2001-01-01' + INTERVAL (n + 1000 * k.k) MINUTE, IF(n % 7 = 0, NULL, 'x')
		FROM seq, (SELECT 0 AS k UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) AS k`)
	testutils.RunSQLInDatabase(t, dbName, `INSERT INTO orders (created_at, note)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 1000)
		SELECT '2021-01-01' + INTERVAL n MINUTE, 'x' FROM seq`)
	return dbName, db
}

func testConfig(t *testing.T, dbName, query string) Config {
	t.Helper()
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	return Config{
		Host:            cfg.Addr,
		Username:        cfg.User,
		Password:        cfg.Passwd,
		Database:        dbName,
		Query:           query,
		DestTable:       "orders_archive",
		Threads:         2,
		TargetChunkTime: 10 * time.Millisecond,
		LockWaitTimeout: 5 * time.Second,
	}
}

func runArchive(t *testing.T, cfg Config) error {
	t.Helper()
	r, err := NewRunner(cfg)
	require.NoError(t, err)
	defer func() { assert.NoError(t, r.Close()) }()
	return r.Run(t.Context())
}

func count(t *testing.T, db *sql.DB, query string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(), query).Scan(&n))
	return n
}

func hasTable(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	return count(t, db, fmt.Sprintf("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = '%s'", name)) == 1
}

// createdAtWalk is the walk of oldOrders to orders_archive.
var createdAtWalk = walk{Query: oldOrders, Dest: "orders_archive", Folded: oldOrders, Key: "created_at", Columns: []string{"created_at", "id"}}

// walkStatement returns the checkpoint Statement of w.
func walkStatement(t *testing.T, w walk) string {
	t.Helper()
	statement, err := w.checkpointStatement()
	require.NoError(t, err)
	return statement
}

// openMover returns a runner of cfg, connected, and its mover, ready to walk.
func openMover(t *testing.T, cfg Config) (*Runner, *mover) {
	t.Helper()
	r, err := NewRunner(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, r.Close()) })
	require.NoError(t, r.connect())
	src := table.NewTableInfo(r.db, cfg.Database, "orders")
	require.NoError(t, src.SetInfo(t.Context()))
	m, err := r.newMover(t.Context(), src)
	require.NoError(t, err)
	r.mover.Store(m)
	return r, m
}

// stopAfter moves the first n chunks of an archive of cfg with one thread,
// and writes its checkpoint: what a run that fails part-way leaves behind.
// It returns how many rows are in the staging table.
func stopAfter(t *testing.T, db *sql.DB, cfg Config, n int) int {
	t.Helper()
	cfg.Threads = 1
	r, m := openMover(t, cfg)
	for range n {
		chunk, err := m.chunker.Next()
		require.NoError(t, err)
		require.NoError(t, m.moveChunk(t.Context(), chunk))
	}
	require.NoError(t, r.DumpCheckpoint(t.Context()))
	staged := count(t, db, "SELECT COUNT(*) FROM _"+cfg.DestTable+"_stage")
	require.Positive(t, staged)
	return staged
}

// restoreStaged copies the staged rows back to orders, as an operator
// restoring them would.
func restoreStaged(t *testing.T, dbName string) {
	t.Helper()
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO orders SELECT id, created_at, note FROM _orders_archive_stage")
}

func writeCheckpoint(t *testing.T, db *sql.DB, rec checkpoint.Record) {
	t.Helper()
	tbl := checkpoint.NewTable(db, "_orders_archive_chkpnt", checkpoint.Persistent)
	require.NoError(t, tbl.Create(t.Context()))
	require.NoError(t, tbl.Write(t.Context(), rec))
}

func TestArchiveMovesMatchingRows(t *testing.T) {
	dbName, db := newOrdersDB(t)
	require.NoError(t, runArchive(t, testConfig(t, dbName, oldOrders)))

	assert.Equal(t, 1000, count(t, db, "SELECT COUNT(*) FROM orders"))
	assert.Equal(t, 0, count(t, db, "SELECT COUNT(*) FROM orders WHERE created_at < '2010-01-01'"))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive WHERE created_at < '2010-01-01'"))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
	assert.Equal(t, 710, count(t, db, "SELECT COUNT(*) FROM orders_archive WHERE note IS NULL"))
	// The archive has the source's columns, without try_num.
	assert.Equal(t, 3, count(t, db, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'orders_archive'"))
	assert.False(t, hasTable(t, db, "_orders_archive_stage"))
	assert.False(t, hasTable(t, db, "_orders_archive_chkpnt"))
}

// A query may name its table, and its columns, with the archive's database,
// as a query written for another tool often does. The archive runs the WHERE
// clause against the source and the staging table without the qualifiers.
func TestArchiveAcceptsTableInItsDatabase(t *testing.T) {
	for _, tc := range []struct{ name, query string }{
		{name: "table", query: "SELECT * FROM `{db}`.orders WHERE created_at < '2010-01-01'"},
		{name: "table and column", query: "SELECT * FROM `{db}`.orders WHERE `{db}`.orders.created_at < '2010-01-01'"},
		{name: "column with table only", query: "SELECT * FROM `{db}`.orders WHERE orders.created_at < '2010-01-01'"},
		{name: "alias", query: "SELECT * FROM `{db}`.orders AS o WHERE o.created_at < '2010-01-01'"},
		{name: "column only", query: "SELECT * FROM orders WHERE `{db}`.orders.created_at < '2010-01-01'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbName, db := newOrdersDB(t)
			require.NoError(t, runArchive(t, testConfig(t, dbName, strings.ReplaceAll(tc.query, "{db}", dbName))))
			assert.Equal(t, 1000, count(t, db, "SELECT COUNT(*) FROM orders"))
			assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
		})
	}
}

// Any other database is refused, before the run connects. The database is
// compared as written, so a qualifier in another case than Config.Database is
// refused too, even on a server where lower_case_table_names makes MySQL
// accept it.
func TestArchiveRefusesTableInOtherDatabase(t *testing.T) {
	for _, schema := range []string{"other_db", "TEST_DB"} {
		cfg := testConfig(t, "test_db", "SELECT * FROM "+schema+".orders WHERE created_at < '2010-01-01'")
		_, err := NewRunner(cfg)
		require.ErrorContains(t, err, `query reads `+schema+`.orders, but the archive's database is "test_db"`)
	}
}

func TestArchiveRefusesExistingDestination(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE orders_archive LIKE orders")

	require.ErrorContains(t, runArchive(t, testConfig(t, dbName, oldOrders)), "already exists")
	assert.Equal(t, 6000, count(t, db, "SELECT COUNT(*) FROM orders"))
}

func TestArchiveRefusesStageTableWithOtherColumns(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE _orders_archive_stage (id INT NOT NULL PRIMARY KEY, created_at DATETIME NOT NULL, try_num INT NOT NULL)")

	require.ErrorContains(t, runArchive(t, testConfig(t, dbName, oldOrders)), "staging table")
	assert.Equal(t, 6000, count(t, db, "SELECT COUNT(*) FROM orders"))
}

// TestArchiveContinuesStagingTableOfEarlierRun sets up what a run that stopped
// without a checkpoint leaves behind: a staging table holding try 1's rows,
// already deleted from the source. The next run is try 2. It walks those key
// ranges again, and its checksum must count only its own rows.
func TestArchiveContinuesStagingTableOfEarlierRun(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE _orders_archive_stage LIKE orders")
	testutils.RunSQLInDatabase(t, dbName, "ALTER TABLE _orders_archive_stage ADD COLUMN try_num INT NOT NULL")
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO _orders_archive_stage SELECT *, 1 FROM orders WHERE id % 3 = 0 AND created_at < '2010-01-01'")
	testutils.RunSQLInDatabase(t, dbName, "DELETE FROM orders WHERE id % 3 = 0 AND created_at < '2010-01-01'")

	require.NoError(t, runArchive(t, testConfig(t, dbName, oldOrders)))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(DISTINCT id) FROM orders_archive"))
	assert.Equal(t, 0, count(t, db, "SELECT COUNT(*) FROM orders WHERE created_at < '2010-01-01'"))
	assert.False(t, hasTable(t, db, "_orders_archive_stage"))
}

// TestArchiveFinishesAfterTryNumWasDropped covers a run that stopped between
// dropping try_num and renaming the staging table.
func TestArchiveFinishesAfterTryNumWasDropped(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE _orders_archive_stage LIKE orders")
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO _orders_archive_stage SELECT * FROM orders WHERE created_at < '2010-01-01'")
	testutils.RunSQLInDatabase(t, dbName, "DELETE FROM orders WHERE created_at < '2010-01-01'")

	require.NoError(t, runArchive(t, testConfig(t, dbName, oldOrders)))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
	assert.Equal(t, 3, count(t, db, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'orders_archive'"))
}

// TestArchiveFailsWhenRowIsAlreadyStaged checks that a row whose key is
// already in the staging table stays in the source: INSERT IGNORE skips it,
// the checksum of the try's rows fails, and so does the run.
func TestArchiveFailsWhenRowIsAlreadyStaged(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE _orders_archive_stage LIKE orders")
	testutils.RunSQLInDatabase(t, dbName, "ALTER TABLE _orders_archive_stage ADD COLUMN try_num INT NOT NULL")
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO _orders_archive_stage (id, created_at, try_num) VALUES (500, '1999-01-01', 1)")

	require.ErrorContains(t, runArchive(t, testConfig(t, dbName, oldOrders)), "checksum mismatch")
	assert.Equal(t, 1, count(t, db, "SELECT COUNT(*) FROM orders WHERE id = 500"))
	assert.False(t, hasTable(t, db, "orders_archive"))
	// Every row is in exactly one table.
	assert.Equal(t, 6000, count(t, db, "SELECT COUNT(*) FROM orders")+count(t, db, "SELECT COUNT(*) FROM _orders_archive_stage")-1)
}

// TestArchiveResumesFromCheckpoint moves a few chunks, checkpoints, and stops,
// as a failed run would. The next run of the query resumes from the checkpoint
// and moves the rest.
func TestArchiveResumesFromCheckpoint(t *testing.T) {
	dbName, db := newOrdersDB(t)
	cfg := testConfig(t, dbName, oldOrders)
	stopAfter(t, db, cfg, 3)

	var logs bytes.Buffer
	cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	require.NoError(t, runArchive(t, cfg))
	assert.Contains(t, logs.String(), "resuming from checkpoint")
	assert.NotContains(t, logs.String(), "could not resume")
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
	assert.Equal(t, 0, count(t, db, "SELECT COUNT(*) FROM orders WHERE created_at < '2010-01-01'"))
}

// TestArchiveResumeSkipsRangesBelowWatermark checks that a resumed run does
// not walk the ranges below the checkpoint: a matching row put there after
// the checkpoint stays in the source.
func TestArchiveResumeSkipsRangesBelowWatermark(t *testing.T) {
	dbName, db := newOrdersDB(t)
	cfg := testConfig(t, dbName, oldOrders)
	stopAfter(t, db, cfg, 3)
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO orders (id, created_at) VALUES (100000, '2000-06-01')")

	require.NoError(t, runArchive(t, cfg))
	assert.Equal(t, 1, count(t, db, "SELECT COUNT(*) FROM orders WHERE id = 100000"))
}

// TestArchiveIgnoresCheckpointOfOtherQuery and the tests after it restore
// the staged rows to the source, so a run that used the checkpoint would
// skip them and leave them there.
func TestArchiveIgnoresCheckpointOfOtherQuery(t *testing.T) {
	dbName, db := newOrdersDB(t)
	stopAfter(t, db, testConfig(t, dbName, "SELECT * FROM orders WHERE created_at < '2010-01-01' AND id > 0"), 3)
	restoreStaged(t, dbName)
	testutils.RunSQLInDatabase(t, dbName, "DELETE FROM _orders_archive_stage")

	require.NoError(t, runArchive(t, testConfig(t, dbName, oldOrders)))
	assert.Equal(t, 0, count(t, db, "SELECT COUNT(*) FROM orders WHERE created_at < '2010-01-01'"))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
}

func TestArchiveIgnoresCheckpointOfOtherDestination(t *testing.T) {
	dbName, db := newOrdersDB(t)
	cfg := testConfig(t, dbName, oldOrders)
	stopAfter(t, db, cfg, 3)
	restoreStaged(t, dbName)
	// So that the staging table is not new, which would also void the
	// checkpoint, and so that orders_archive has nothing left to finish.
	testutils.RunSQLInDatabase(t, dbName, "RENAME TABLE _orders_archive_stage TO _orders_archive_b_stage")
	testutils.RunSQLInDatabase(t, dbName, "DELETE FROM _orders_archive_b_stage")

	cfg.DestTable = "orders_archive_b"
	require.NoError(t, runArchive(t, cfg))
	assert.Equal(t, 0, count(t, db, "SELECT COUNT(*) FROM orders WHERE created_at < '2010-01-01'"))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive_b"))
}

// TestArchiveRefusesWhileOtherDestinationUnfinished checks that a run to
// another destination does not start while an archive of the source has rows
// in its staging table: it would drop the checkpoint that names them.
func TestArchiveRefusesWhileOtherDestinationUnfinished(t *testing.T) {
	dbName, db := newOrdersDB(t)
	cfg := testConfig(t, dbName, oldOrders)
	staged := stopAfter(t, db, cfg, 3)

	cfg.DestTable = "orders_archive_b"
	require.ErrorContains(t, runArchive(t, cfg), "the archive of \""+oldOrders+"\" to orders_archive is unfinished")
	assert.Equal(t, staged, count(t, db, "SELECT COUNT(*) FROM _orders_archive_stage"))
	assert.False(t, hasTable(t, db, "_orders_archive_b_stage"))
	assert.True(t, hasTable(t, db, "_orders_archive_chkpnt"))
}

// TestArchiveWritesCheckpointWhenFailing checks that a run that fails part
// way records how far it got, for the next run to skip.
func TestArchiveWritesCheckpointWhenFailing(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE _orders_archive_stage LIKE orders")
	testutils.RunSQLInDatabase(t, dbName, "ALTER TABLE _orders_archive_stage ADD COLUMN try_num INT NOT NULL")
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO _orders_archive_stage (id, created_at, try_num) VALUES (4500, '1999-01-01', 1)")
	cfg := testConfig(t, dbName, oldOrders)
	cfg.Threads = 1

	require.ErrorContains(t, runArchive(t, cfg), "checksum mismatch")
	rec, err := checkpoint.NewTable(db, "_orders_archive_chkpnt", checkpoint.Persistent).ReadLatest(t.Context())
	require.NoError(t, err)
	assert.NotEmpty(t, rec.CopierWatermark)
	assert.Contains(t, rec.Statement, `"dest":"orders_archive"`)
}

func TestArchiveRefusesNonInnoDBStagingTable(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE _orders_archive_stage LIKE orders")
	testutils.RunSQLInDatabase(t, dbName, "ALTER TABLE _orders_archive_stage ENGINE=MyISAM, ADD COLUMN try_num INT NOT NULL")

	require.ErrorContains(t, runArchive(t, testConfig(t, dbName, oldOrders)), "InnoDB")
	assert.Equal(t, 6000, count(t, db, "SELECT COUNT(*) FROM orders"))
}

// TestArchiveLocksDestination checks that an archive does not start while
// another holds the lock on its destination, and so on its staging table.
func TestArchiveLocksDestination(t *testing.T) {
	dbName, db := newOrdersDB(t)
	dsn, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	dsn.DBName = dbName
	lock, err := dbconn.NewAdvisoryLock(t.Context(), dsn.FormatDSN(), []*table.TableInfo{table.NewTableInfo(nil, dbName, "orders_archive")}, dbconn.NewDBConfig(), slog.Default())
	require.NoError(t, err)
	defer func() { assert.NoError(t, lock.Close()) }()

	require.ErrorIs(t, runArchive(t, testConfig(t, dbName, oldOrders)), dbconn.ErrLockHeld)
	assert.Equal(t, 6000, count(t, db, "SELECT COUNT(*) FROM orders"))
}

// TestArchiveFoldsToTypedValues checks that a folded call keeps its type: in a
// numeric context NOW() + 1 is a number like 20261218121455.
func TestArchiveFoldsToTypedValues(t *testing.T) {
	dbName, db := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE tn (id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, a INT NOT NULL, KEY ka (a))")
	testutils.RunSQLInDatabase(t, dbName, `INSERT INTO tn (a)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 1000)
		SELECT n + 1000 * k.k FROM seq, (SELECT 0 AS k UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) AS k`)
	query := "SELECT * FROM tn WHERE a < NOW() + 1"
	require.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM ("+query+") x"))

	cfg := testConfig(t, dbName, query)
	cfg.DestTable = "tn_archive"
	require.NoError(t, runArchive(t, cfg))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM tn_archive"))
}

// TestArchiveAcceptsTimestampKeyInUTC checks that a TIMESTAMP walk key is
// accepted in a time zone that never repeats an hour, as the test server's.
func TestArchiveAcceptsTimestampKeyInUTC(t *testing.T) {
	dbName, db := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE ev (id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, ts TIMESTAMP NOT NULL, KEY ts (ts))")
	testutils.RunSQLInDatabase(t, dbName, `INSERT INTO ev (ts)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 1000)
		SELECT FROM_UNIXTIME(1793516400 + n + 1000 * k.k) FROM seq, (SELECT 0 AS k UNION ALL SELECT 1 UNION ALL SELECT 2) AS k`)
	if !fixedZone(stringValue(t, db, "SELECT @@global.time_zone"), stringValue(t, db, "SELECT @@system_time_zone")) {
		t.Skip("the test server's time zone can repeat an hour")
	}
	cfg := testConfig(t, dbName, "SELECT * FROM ev WHERE ts < '2030-01-01'")
	cfg.DestTable = "ev_archive"
	require.NoError(t, runArchive(t, cfg))
	assert.Equal(t, 3000, count(t, db, "SELECT COUNT(*) FROM ev_archive"))
}

func stringValue(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	var s string
	require.NoError(t, db.QueryRowContext(t.Context(), query).Scan(&s))
	return s
}

func TestFixedZone(t *testing.T) {
	for _, tc := range []struct {
		timeZone, systemTimeZone string
		fixed                    bool
	}{
		{"+00:00", "", true},
		{"-08:00", "", true},
		{"UTC", "", true},
		{"SYSTEM", "UTC", true},
		{"SYSTEM", "PST", false},
		{"America/Los_Angeles", "UTC", false},
		{"Europe/London", "UTC", false},
	} {
		assert.Equal(t, tc.fixed, fixedZone(tc.timeZone, tc.systemTimeZone), "%s on a %s server", tc.timeZone, tc.systemTimeZone)
	}
}

func TestBackoffStopsWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	start := time.Now()
	require.ErrorIs(t, backoff(ctx, chunkRetries), context.Canceled)
	assert.Less(t, time.Since(start), 100*time.Millisecond)
}

func TestArchiveIgnoresCheckpointWhenStageWasDropped(t *testing.T) {
	dbName, db := newOrdersDB(t)
	cfg := testConfig(t, dbName, oldOrders)
	stopAfter(t, db, cfg, 3)
	restoreStaged(t, dbName)
	testutils.RunSQLInDatabase(t, dbName, "DROP TABLE _orders_archive_stage")

	require.NoError(t, runArchive(t, cfg))
	assert.Equal(t, 0, count(t, db, "SELECT COUNT(*) FROM orders WHERE created_at < '2010-01-01'"))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
}

// TestArchiveStartsOverWhenKeyColumnsChanged covers an index that keeps its
// name but gets other columns between runs.
func TestArchiveStartsOverWhenKeyColumnsChanged(t *testing.T) {
	dbName, db := newOrdersDB(t)
	cfg := testConfig(t, dbName, oldOrders)
	stopAfter(t, db, cfg, 3)
	testutils.RunSQLInDatabase(t, dbName, "ALTER TABLE orders DROP INDEX created_at, ADD INDEX created_at (created_at, id)")

	var logs bytes.Buffer
	cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	require.NoError(t, runArchive(t, cfg))
	assert.Contains(t, logs.String(), "walks another index than the checkpoint")
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
}

func TestMoverRunFailsWhenCanceled(t *testing.T) {
	dbName, _ := newOrdersDB(t)
	_, m := openMover(t, testConfig(t, dbName, oldOrders))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, m.run(ctx), context.Canceled)
}

func TestRetryable(t *testing.T) {
	deadlock := &mysql.MySQLError{Number: 1213}
	assert.True(t, retryable(deadlock))
	assert.True(t, retryable(fmt.Errorf("could not copy chunk: %w", mysql.ErrInvalidConn)))
	assert.False(t, retryable(fmt.Errorf("%w: %w", errCommit, mysql.ErrInvalidConn)), "a failed COMMIT may have been applied")
	assert.False(t, retryable(fmt.Errorf("checksum mismatch")))
}

// TestArchiveSessionTimeZones checks that the query runs in the server's time
// zone, as in a default session, and the checkpoint in UTC.
func TestArchiveSessionTimeZones(t *testing.T) {
	dbName, _ := newOrdersDB(t)
	r, err := NewRunner(testConfig(t, dbName, oldOrders))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, r.Close()) })
	require.NoError(t, r.connect())
	assert.Equal(t, 1, count(t, r.db, "SELECT @@session.time_zone = @@global.time_zone"))
	assert.Equal(t, 1, count(t, r.chkpntDB, "SELECT @@session.time_zone = '+00:00'"))
}

func TestArchiveStartsOverFromUnusableWatermark(t *testing.T) {
	for name, watermark := range map[string]string{
		"not JSON": "not a watermark",
		// The chunker opens before it reads the chunk, so the walk from the
		// start needs a new chunker.
		"bad chunk":      `{"ChunkJSON":"not a chunk","RowsCopied":0}`,
		"missing column": `{"ChunkJSON":"{\"Key\":[\"gone\"],\"ChunkSize\":1000,\"LowerBound\":{\"Value\":[\"1\"],\"Inclusive\":true},\"UpperBound\":{\"Value\":[\"2\"],\"Inclusive\":false}}","RowsCopied":5}`,
	} {
		t.Run(name, func(t *testing.T) {
			dbName, db := newOrdersDB(t)
			// The staging table the run that wrote the checkpoint left.
			testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE _orders_archive_stage LIKE orders")
			testutils.RunSQLInDatabase(t, dbName, "ALTER TABLE _orders_archive_stage ADD COLUMN try_num INT NOT NULL")
			writeCheckpoint(t, db, checkpoint.Record{Statement: walkStatement(t, createdAtWalk), CopierWatermark: watermark})

			var logs bytes.Buffer
			cfg := testConfig(t, dbName, oldOrders)
			cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			require.NoError(t, runArchive(t, cfg))
			assert.Contains(t, logs.String(), "could not resume from checkpoint")
			assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
		})
	}
}

// TestArchiveResumeKeepsCheckpointCutoff checks that a resumed run moves the
// rows the checkpoint's folded query matched, not the rows the configured
// query matches now.
func TestArchiveResumeKeepsCheckpointCutoff(t *testing.T) {
	dbName, db := newOrdersDB(t)
	query := "SELECT * FROM orders WHERE created_at < NOW() - INTERVAL 1 YEAR" // matches all 6000 rows today
	saved := createdAtWalk
	saved.Query = query
	writeCheckpoint(t, db, checkpoint.Record{Statement: walkStatement(t, saved)})

	require.NoError(t, runArchive(t, testConfig(t, dbName, query)))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
	assert.Equal(t, 1000, count(t, db, "SELECT COUNT(*) FROM orders"))
}

func TestArchiveStartsOverWhenIndexChanged(t *testing.T) {
	dbName, db := newOrdersDB(t)
	saved := createdAtWalk
	saved.Key, saved.Columns = "PRIMARY", []string{"id"}
	writeCheckpoint(t, db, checkpoint.Record{Statement: walkStatement(t, saved), CopierWatermark: "a PRIMARY watermark"})

	var logs bytes.Buffer
	cfg := testConfig(t, dbName, oldOrders)
	cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	require.NoError(t, runArchive(t, cfg))
	assert.Contains(t, logs.String(), "walks another index than the checkpoint")
	assert.NotContains(t, logs.String(), "could not resume")
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
}

func TestArchiveAcceptsQualifiedColumns(t *testing.T) {
	for _, query := range []string{
		"SELECT * FROM orders WHERE orders.created_at < '2010-01-01'",
		"SELECT * FROM orders AS o WHERE o.created_at < '2010-01-01'",
	} {
		t.Run(query, func(t *testing.T) {
			dbName, db := newOrdersDB(t)
			require.NoError(t, runArchive(t, testConfig(t, dbName, query)))
			assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
		})
	}
}

// TestArchiveRefusesUnsafeSource covers the sources whose rows the archive
// could lose or leave behind. A refused run creates no table.
func TestArchiveRefusesUnsafeSource(t *testing.T) {
	for _, tc := range []struct {
		name, setup, query, wantErr string
	}{
		{name: "MyISAM", setup: "ALTER TABLE orders ENGINE=MyISAM", query: oldOrders, wantErr: "InnoDB"},
		{
			name:    "cascading foreign key",
			setup:   "CREATE TABLE order_items (id INT NOT NULL PRIMARY KEY, order_id INT NOT NULL, FOREIGN KEY (order_id) REFERENCES orders (id) ON DELETE CASCADE)",
			query:   oldOrders,
			wantErr: "ON DELETE CASCADE",
		},
		{name: "delete trigger", setup: "CREATE TRIGGER orders_ad AFTER DELETE ON orders FOR EACH ROW SET @deleted = OLD.id", query: oldOrders, wantErr: "DELETE trigger orders_ad"},
		{name: "nullable key", setup: "ALTER TABLE orders ADD INDEX note (note)", query: "SELECT * FROM orders FORCE INDEX (note) WHERE note IS NULL", wantErr: "nullable"},
		{
			name:    "nullable key the WHERE clause does not reject NULL in",
			setup:   "ALTER TABLE orders ADD INDEX note (note)",
			query:   "SELECT * FROM orders FORCE INDEX (note) WHERE note = 'x' OR created_at < '2010-01-01'",
			wantErr: "does not rule out NULL in note",
		},
		{
			name:    "nullable second column of the index",
			setup:   "ALTER TABLE orders ADD INDEX created_note (created_at, note)",
			query:   "SELECT * FROM orders FORCE INDEX (created_note) WHERE created_at < '2010-01-01'",
			wantErr: "does not rule out NULL in note",
		},
		{name: "try_num column", setup: "ALTER TABLE orders ADD COLUMN try_num INT", query: oldOrders, wantErr: "try_num"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbName, db := newOrdersDB(t)
			testutils.RunSQLInDatabase(t, dbName, tc.setup)
			require.ErrorContains(t, runArchive(t, testConfig(t, dbName, tc.query)), tc.wantErr)
			assert.Equal(t, 6000, count(t, db, "SELECT COUNT(*) FROM orders"))
			assert.False(t, hasTable(t, db, "_orders_archive_stage"))
			assert.False(t, hasTable(t, db, "_orders_archive_chkpnt"))
		})
	}
}

// TestArchiveWalksNullableKeyWhereRejectsNull walks a nullable index whose
// rows with a NULL key come first in index order. The WHERE clause rejects
// NULL in the key, so the chunker's bounds, which it takes from rows the
// clause matches, hold no NULL, and every matching row is moved.
func TestArchiveWalksNullableKeyWhereRejectsNull(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "ALTER TABLE orders ADD INDEX note (note)")
	cfg := testConfig(t, dbName, "SELECT * FROM orders FORCE INDEX (note) WHERE note = 'x' AND created_at < '2010-01-01'")
	cfg.TargetChunkTime = time.Millisecond // many chunks
	require.NoError(t, runArchive(t, cfg))

	assert.Equal(t, 4290, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
	assert.Equal(t, 0, count(t, db, "SELECT COUNT(*) FROM orders WHERE note = 'x' AND created_at < '2010-01-01'"))
	assert.Equal(t, 710, count(t, db, "SELECT COUNT(*) FROM orders WHERE note IS NULL"))
	assert.Equal(t, 1710, count(t, db, "SELECT COUNT(*) FROM orders"))
}

// TestArchiveWalksNullableSecondColumn walks an index whose second column is
// nullable, with a WHERE clause that rejects NULL in it.
func TestArchiveWalksNullableSecondColumn(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "ALTER TABLE orders ADD INDEX created_note (created_at, note)")
	cfg := testConfig(t, dbName, "SELECT * FROM orders FORCE INDEX (created_note) WHERE created_at < '2010-01-01' AND note IS NOT NULL")
	cfg.TargetChunkTime = time.Millisecond // many chunks
	require.NoError(t, runArchive(t, cfg))

	assert.Equal(t, 4290, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
	assert.Equal(t, 0, count(t, db, "SELECT COUNT(*) FROM orders WHERE created_at < '2010-01-01' AND note IS NOT NULL"))
	assert.Equal(t, 1710, count(t, db, "SELECT COUNT(*) FROM orders"))
}

// TestArchiveAllowsRestrictingForeignKey checks that a foreign key without a
// cascade is allowed: a delete it blocks fails the run, with the rows in the
// source.
func TestArchiveAllowsRestrictingForeignKey(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE order_items (id INT NOT NULL PRIMARY KEY, order_id INT NOT NULL, FOREIGN KEY (order_id) REFERENCES orders (id))")
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO order_items VALUES (1, 4000)")

	require.ErrorContains(t, runArchive(t, testConfig(t, dbName, oldOrders)), "foreign key constraint fails")
	assert.Equal(t, 1, count(t, db, "SELECT COUNT(*) FROM orders WHERE id = 4000"))
	assert.Equal(t, 6000, count(t, db, "SELECT COUNT(*) FROM orders")+count(t, db, "SELECT COUNT(*) FROM _orders_archive_stage"))
}

// TestArchiveMovesJSONDecimals checks the checksum of a JSON document that
// holds a DECIMAL, which a round trip through text would turn into a DOUBLE.
func TestArchiveMovesJSONDecimals(t *testing.T) {
	dbName, db := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE docs (id INT NOT NULL PRIMARY KEY, created_at DATETIME NOT NULL, doc JSON, KEY created_at (created_at))")
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO docs VALUES (1, '2001-01-01', JSON_OBJECT('a', CAST(169.09 AS DECIMAL(12,6)))), (2, '2021-01-01', NULL)")

	cfg := testConfig(t, dbName, "SELECT * FROM docs WHERE created_at < '2010-01-01'")
	cfg.DestTable = "docs_archive"
	require.NoError(t, runArchive(t, cfg))
	assert.Equal(t, 1, count(t, db, "SELECT COUNT(*) FROM docs_archive WHERE doc = JSON_OBJECT('a', CAST(169.09 AS DECIMAL(12,6)))"))
}

func TestArchiveReplacesIncompatibleCheckpointTable(t *testing.T) {
	dbName, db := newOrdersDB(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE _orders_archive_chkpnt (id INT PRIMARY KEY)")

	require.NoError(t, runArchive(t, testConfig(t, dbName, oldOrders)))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
}

func TestArchiveRequiresIndex(t *testing.T) {
	dbName, db := newOrdersDB(t)
	require.ErrorIs(t, runArchive(t, testConfig(t, dbName, "SELECT * FROM orders WHERE note = 'x'")), ErrNoIndex)
	assert.Equal(t, 6000, count(t, db, "SELECT COUNT(*) FROM orders"))
}

func TestNewRunnerValidatesConfig(t *testing.T) {
	valid := Config{Query: "SELECT * FROM t1 WHERE id < 10", DestTable: "t1_archive", Threads: 1}
	for name, change := range map[string]func(*Config){
		"no threads":            func(c *Config) { c.Threads = 0 },
		"no destination":        func(c *Config) { c.DestTable = "" },
		"source as destination": func(c *Config) { c.DestTable = "T1" },
		"source as staging table": func(c *Config) {
			c.Query, c.DestTable = "SELECT * FROM _t1_stage WHERE id < 10", "t1"
		},
		"checkpoint as destination": func(c *Config) { c.DestTable = "_t1_archive_chkpnt" },
		"invalid query":             func(c *Config) { c.Query = "SELECT * FROM t1" },
		"long table name": func(c *Config) {
			c.Query = "SELECT * FROM a_table_name_long_enough_to_overflow_the_checkpoint WHERE id < 10"
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := valid
			change(&cfg)
			_, err := NewRunner(cfg)
			assert.Error(t, err)
		})
	}
	_, err := NewRunner(valid)
	assert.NoError(t, err)
}
