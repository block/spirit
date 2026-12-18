package archive

import (
	"bytes"
	"database/sql"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/checkpoint"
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
	cfg.Threads = 1
	first, err := NewRunner(cfg)
	require.NoError(t, err)
	require.NoError(t, first.connect())
	src, err := first.sourceTable(t.Context())
	require.NoError(t, err)
	m, err := first.newMover(t.Context(), src)
	require.NoError(t, err)
	first.mover.Store(m)
	for range 3 {
		chunk, err := m.chunker.Next()
		require.NoError(t, err)
		require.NoError(t, m.moveChunk(t.Context(), chunk))
	}
	require.NoError(t, first.DumpCheckpoint(t.Context()))
	require.Positive(t, count(t, db, "SELECT COUNT(*) FROM _orders_archive_stage"))
	require.NoError(t, first.Close())

	var logs bytes.Buffer
	cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	require.NoError(t, runArchive(t, cfg))
	assert.Contains(t, logs.String(), "resuming from checkpoint")
	assert.NotContains(t, logs.String(), "could not resume")
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
	assert.Equal(t, 0, count(t, db, "SELECT COUNT(*) FROM orders WHERE created_at < '2010-01-01'"))
}

func TestArchiveIgnoresCheckpointOfOtherQuery(t *testing.T) {
	dbName, db := newOrdersDB(t)
	writeCheckpoint(t, db, checkpoint.Record{Statement: "SELECT * FROM orders WHERE id < 5", CopierWatermark: "unused"})

	require.NoError(t, runArchive(t, testConfig(t, dbName, oldOrders)))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
}

func TestArchiveStartsOverFromUnusableWatermark(t *testing.T) {
	dbName, db := newOrdersDB(t)
	writeCheckpoint(t, db, checkpoint.Record{Statement: oldOrders, CopierWatermark: "not a watermark"})

	require.NoError(t, runArchive(t, testConfig(t, dbName, oldOrders)))
	assert.Equal(t, 5000, count(t, db, "SELECT COUNT(*) FROM orders_archive"))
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
		"invalid query":         func(c *Config) { c.Query = "SELECT * FROM t1" },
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
