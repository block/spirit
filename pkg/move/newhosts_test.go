package move

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"testing"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/autoscale"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/flags"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/throttler"
	"github.com/stretchr/testify/require"
)

// fixedServerData answers detectNewHosts with an empty server when newHosts
// is set and with a full one otherwise, so a test's mode does not depend on
// what other tests left on the shared server.
func fixedServerData(newHosts bool) func(context.Context, *sql.DB, func(schema, table string) bool) (int64, error) {
	bytes := int64(dbconn.NewHostDataLimit)
	if newHosts {
		bytes = 0
	}
	return func(context.Context, *sql.DB, func(schema, table string) bool) (int64, error) {
		return bytes, nil
	}
}

// newHostsRunner returns a runner moving table t1 to three targets: shard0
// and shard2 share server-a, and shard1 is on server-b. read answers each
// server's measurement.
func newHostsRunner(t *testing.T, read func(server string, exclude func(schema, table string) bool) (int64, error)) *Runner {
	t.Helper()
	r, err := NewRunner(&Move{})
	require.NoError(t, err)
	r.sourceTables = []*table.TableInfo{table.NewTableInfo(nil, "source", "t1")}
	dbs := map[*sql.DB]string{}
	for i, server := range []string{"server-a:3306", "server-b:3306", "server-a:3306"} {
		db := &sql.DB{} // never opened: read identifies the server by it
		dbs[db] = server
		r.targets = append(r.targets, applier.Target{
			DB:       db,
			KeyRange: string(rune('0' + i)),
			Config:   &mysql.Config{Net: "tcp", Addr: server, DBName: "shard" + string(rune('0'+i))},
		})
	}
	r.userDataBytes = func(_ context.Context, db *sql.DB, exclude func(schema, table string) bool) (int64, error) {
		return read(dbs[db], exclude)
	}
	return r
}

func TestDetectNewHosts(t *testing.T) {
	t.Parallel()
	const empty = 1 << 20

	// Every server measured once, leaving out only the move's own tables in
	// that server's target schemas.
	measured := map[string]int{}
	r := newHostsRunner(t, func(server string, exclude func(schema, table string) bool) (int64, error) {
		measured[server]++
		switch server {
		case "server-a:3306":
			require.True(t, exclude("shard0", "t1"))
			require.True(t, exclude("shard2", "t1"))
			require.False(t, exclude("shard1", "t1"), "shard1 is on server-b")
		case "server-b:3306":
			require.True(t, exclude("shard1", "t1"))
			require.False(t, exclude("shard0", "t1"))
		}
		require.False(t, exclude("shard0", "other"), "other tables in a target schema count")
		require.False(t, exclude("app", "t1"), "other schemas count")
		return empty, nil
	})
	require.True(t, r.detectNewHosts(t.Context()))
	require.Equal(t, map[string]int{"server-a:3306": 1, "server-b:3306": 1}, measured)

	// One server that holds data, or that cannot be measured, makes the move
	// treat every target as serving.
	for name, answer := range map[string]struct {
		bytes int64
		err   error
	}{
		"holds data":       {bytes: dbconn.NewHostDataLimit},
		"measurement fail": {err: errors.New("server gone")},
	} {
		r := newHostsRunner(t, func(server string, _ func(string, string) bool) (int64, error) {
			if server == "server-b:3306" {
				return answer.bytes, answer.err
			}
			return empty, nil
		})
		require.False(t, r.detectNewHosts(t.Context()), name)
	}
}

// On new hosts every target keeps at least two writers.
func TestMoveSetupThrottlingNewHosts(t *testing.T) {
	t.Parallel()
	config, err := mysql.ParseDSN("spirit:spirit@tcp(127.0.0.1:3306)/test")
	require.NoError(t, err)
	r, err := NewRunner(&Move{})
	require.NoError(t, err)
	for _, keyRange := range []string{"-40", "40-80", "80-c0", "c0-"} {
		r.targets = append(r.targets, applier.Target{Config: config, KeyRange: keyRange})
	}
	r.sources = []sourceInfo{{config: config}}
	r.newHosts = true
	var setups []throttler.AuroraSetup
	r.buildAurora = func(_ context.Context, setup throttler.AuroraSetup) (throttler.AuroraResult, error) {
		setups = append(setups, setup)
		return throttler.AuroraResult{Throttlers: []throttler.Throttler{&closeCountingThrottler{}}, RedoAware: true}, nil
	}
	// Four shards on one 8-vCPU server: WriteStart(8)/4 is 1 per shard.
	r.auroraVCPUs = func(context.Context, *sql.DB) (int, error) { return 8, nil }
	r.move.Common = flags.Common{MaxCommitLatency: 100}
	require.NoError(t, r.setupThrottling(t.Context()))
	t.Cleanup(func() { require.NoError(t, r.Close()) })

	require.Len(t, setups, 1)
	require.True(t, r.autoscale.Enabled)
	require.Equal(t, autoscale.NewHostMinWriteThreads, r.autoscale.MinThreads)
	require.GreaterOrEqual(t, r.autoscale.StartThreads, autoscale.NewHostMinWriteThreads)
}

// preCreatedIndexTables creates a source and a target schema that both hold
// table items, as a declarative schema workflow pre-creates it on the target:
// empty, with the source's indexes. It returns the source and target DSNs.
func preCreatedIndexTables(t *testing.T, srcName, dstName string) (string, string) {
	t.Helper()
	const ddl = "(id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, a INT, c VARCHAR(32), KEY a_idx (a), UNIQUE KEY c_uniq (c))"
	for _, name := range []string{srcName, dstName} {
		testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+name)
		testutils.RunSQL(t, "CREATE DATABASE "+name)
		testutils.RunSQL(t, "CREATE TABLE "+name+".items "+ddl)
		t.Cleanup(func() { testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+name) })
	}
	testutils.RunSQL(t, "INSERT INTO "+srcName+".items (a, c) VALUES (1, 'one'), (2, 'two'), (3, 'three')")
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src, dst := cfg.Clone(), cfg.Clone()
	src.DBName, dst.DBName = srcName, dstName
	return src.FormatDSN(), dst.FormatDSN()
}

func targetIndexes(t *testing.T, schema string) []string {
	t.Helper()
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	rows, err := db.QueryContext(t.Context(), "SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'items'", schema)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	var names []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		names = append(names, name)
	}
	require.NoError(t, rows.Err())
	slices.Sort(names)
	return names
}

// On new hosts a pre-created target table loses its deferrable secondary
// indexes before the copy, as a table the move creates is built without them.
func TestMoveDefersIndexesOfPreCreatedTables(t *testing.T) {
	t.Parallel()
	sourceDSN, targetDSN := preCreatedIndexTables(t, "precreated_defer_src", "precreated_defer_dst")
	r, err := NewRunner(&Move{
		SourceDSN:     sourceDSN,
		TargetDSN:     targetDSN,
		Common:        flags.Common{Threads: 1, WriteThreads: 1},
		userDataBytes: fixedServerData(true),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancelCause(t.Context())
	r.lifecycle.SetCancel(cancel)
	r.dbConfig = dbconn.NewDBConfig()
	srcDB, err := dbconn.New(sourceDSN, r.dbConfig)
	require.NoError(t, err)
	srcConfig, err := mysql.ParseDSN(sourceDSN)
	require.NoError(t, err)
	r.sources = []sourceInfo{{db: srcDB, config: srcConfig, dsn: sourceDSN}}
	targetDB, err := dbconn.New(targetDSN, r.dbConfig)
	require.NoError(t, err)
	targetConfig, err := mysql.ParseDSN(targetDSN)
	require.NoError(t, err)
	r.targets = []applier.Target{{KeyRange: "0", DB: targetDB, Config: targetConfig}}
	t.Cleanup(func() {
		r.lifecycle.Cancel(nil)
		require.NoError(t, srcDB.Close())
		require.NoError(t, r.Close())
	})
	require.NoError(t, r.setupDiscovery(ctx))
	require.NoError(t, r.setupUnderLocks(ctx))

	require.Equal(t, []string{"PRIMARY", "c_uniq"}, targetIndexes(t, "precreated_defer_dst"),
		"the regular index is deferred; the primary and unique keys stay")
}

// A move into a pre-created table on new hosts ends with the table's
// secondary indexes back, matching the source.
func TestMovePreCreatedTablesRestoresDeferredIndexes(t *testing.T) {
	t.Parallel()
	sourceDSN, targetDSN := preCreatedIndexTables(t, "precreated_restore_src", "precreated_restore_dst")
	move := &Move{
		SourceDSN:     sourceDSN,
		TargetDSN:     targetDSN,
		Common:        flags.Common{Threads: 1, WriteThreads: 1},
		userDataBytes: fixedServerData(true),
	}
	require.NoError(t, move.Run())
	require.Equal(t, []string{"PRIMARY", "a_idx", "c_uniq"}, targetIndexes(t, "precreated_restore_dst"))
}

// resumeWithIndexes stops a move into the items table after its copy and
// first checkpoint. The first run sees serving hosts, so the target keeps
// a_idx, as a move that started before spirit deferred its indexes would.
func resumeWithIndexes(t *testing.T, srcName, dstName string) *Move {
	t.Helper()
	sourceDSN, targetDSN := preCreatedIndexTables(t, srcName, dstName)
	move := &Move{
		SourceDSN:     sourceDSN,
		TargetDSN:     targetDSN,
		Common:        flags.Common{Threads: 1, WriteThreads: 1},
		userDataBytes: fixedServerData(false),
	}
	checkpointAndStop(t, move)
	require.Equal(t, []string{"PRIMARY", "a_idx", "c_uniq"}, targetIndexes(t, dstName))
	return move
}

// A resume on new hosts never drops the target's secondary indexes, even
// from a checkpoint with no checksum watermark: such a checkpoint is also
// written while, and after, restoreSecondaryIndexes runs, so a drop there
// could undo a finished restore.
func TestMoveResumeKeepsIndexes(t *testing.T) {
	t.Parallel()
	move := resumeWithIndexes(t, "resume_keep_src", "resume_keep_dst")
	move.userDataBytes = fixedServerData(true)
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	var checksumWatermark string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COALESCE(checksum_watermark, '') FROM resume_keep_dst."+checkpointTableName).Scan(&checksumWatermark))
	require.Empty(t, checksumWatermark, "the checkpoint was written before the checksum started")

	r, ctx := buildTestRunner(t, move)
	defer closeTestRunner(t, r)
	require.NoError(t, r.setupDiscovery(ctx))
	require.NoError(t, r.setupUnderLocks(ctx))
	require.True(t, r.newHosts)
	require.True(t, r.usedResumeFromCheckpoint.Load())
	require.Equal(t, []string{"PRIMARY", "a_idx", "c_uniq"}, targetIndexes(t, "resume_keep_dst"),
		"a resume keeps the indexes the target has")
}

// A move started on new hosts that stops after its copy leaves the target
// without the deferrable index. The resumed move keeps the target as it is
// and restores the index before its checksum.
func TestMoveResumeRestoresDeferredIndexes(t *testing.T) {
	t.Parallel()
	sourceDSN, targetDSN := preCreatedIndexTables(t, "resume_restore_src", "resume_restore_dst")
	move := &Move{
		SourceDSN:     sourceDSN,
		TargetDSN:     targetDSN,
		Common:        flags.Common{Threads: 1, WriteThreads: 1},
		userDataBytes: fixedServerData(true),
	}
	checkpointAndStop(t, move)
	require.Equal(t, []string{"PRIMARY", "c_uniq"}, targetIndexes(t, "resume_restore_dst"),
		"the first run deferred the regular index")

	r, err := NewRunner(move)
	require.NoError(t, err)
	require.NoError(t, r.Run(t.Context()))
	require.True(t, r.usedResumeFromCheckpoint.Load(), "the move must resume from the checkpoint, not start over")
	require.NoError(t, r.Close())

	require.Equal(t, []string{"PRIMARY", "a_idx", "c_uniq"}, targetIndexes(t, "resume_restore_dst"))
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	var count int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM resume_restore_dst.items").Scan(&count))
	require.Equal(t, 3, count)
}

// foreignKeyDSN returns the DSN of schema. MySQL 8.4 and later refuse a foreign
// key that references a non-unique key unless restrict_fk_on_non_standard_key
// is off, so the DSN turns it off where it exists.
func foreignKeyDSN(t *testing.T, schema string) string {
	t.Helper()
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	cfg.DBName = schema
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	var restrictable int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM performance_schema.session_variables WHERE VARIABLE_NAME = 'restrict_fk_on_non_standard_key'").Scan(&restrictable))
	if restrictable > 0 {
		if cfg.Params == nil {
			cfg.Params = map[string]string{}
		}
		cfg.Params["restrict_fk_on_non_standard_key"] = "OFF"
	}
	return cfg.FormatDSN()
}

// foreignKeySchemas creates an empty source and target schema and runs the
// given statements in each. It returns the source and target DSNs.
func foreignKeySchemas(t *testing.T, srcName, dstName string, source, target []string) (string, string) {
	t.Helper()
	dsns := map[string]string{}
	for name, stmts := range map[string][]string{srcName: source, dstName: target} {
		testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+name)
		testutils.RunSQL(t, "CREATE DATABASE "+name)
		t.Cleanup(func() { testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+name) })
		dsns[name] = foreignKeyDSN(t, name)
		db, err := sql.Open("block-mysql", dsns[name])
		require.NoError(t, err)
		for _, stmt := range stmts {
			_, err := db.ExecContext(t.Context(), stmt)
			require.NoError(t, err)
		}
		require.NoError(t, db.Close())
	}
	return dsns[srcName], dsns[dstName]
}

// setupForeignKeyMove runs a move to new hosts up to the start of its copy,
// which creates the target tables or defers the indexes of existing ones.
func setupForeignKeyMove(t *testing.T, sourceDSN, targetDSN string, tables ...string) error {
	t.Helper()
	r, ctx := buildTestRunner(t, &Move{
		SourceDSN:     sourceDSN,
		TargetDSN:     targetDSN,
		SourceTables:  tables,
		Common:        flags.Common{Threads: 1, WriteThreads: 1},
		userDataBytes: fixedServerData(true),
	})
	defer closeTestRunner(t, r)
	require.NoError(t, r.setupDiscovery(ctx))
	return r.setupUnderLocks(ctx)
}

const (
	fkParentDDL = "CREATE TABLE items (id INT NOT NULL PRIMARY KEY, code INT NOT NULL, a INT, KEY code_idx (code), KEY a_idx (a))"
	fkChildDDL  = "CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, code INT, KEY code_fk (code), CONSTRAINT orders_items FOREIGN KEY (code) REFERENCES items (code))"
)

// On new hosts a parent table keeps the index a foreign key references,
// whether the move creates the tables or finds them on the target, and whether
// or not the child table is part of the move.
func TestMoveKeepsIndexesForeignKeysReference(t *testing.T) {
	t.Parallel()
	both := []string{fkParentDDL, fkChildDDL}
	for _, tc := range []struct {
		name           string
		source, target []string
		tables         []string
	}{
		{"fresh", both, nil, nil},
		{"precreated", both, both, nil},
		{"child_only_on_target", []string{fkParentDDL}, both, []string{"items"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := "fk_parent_" + tc.name + "_dst"
			sourceDSN, targetDSN := foreignKeySchemas(t, "fk_parent_"+tc.name+"_src", dst, tc.source, tc.target)
			require.NoError(t, setupForeignKeyMove(t, sourceDSN, targetDSN, tc.tables...))
			require.Equal(t, []string{"PRIMARY", "code_idx"}, targetIndexes(t, dst),
				"the referenced index stays; the other regular index is deferred")
		})
	}
}

// The move creates tables in name order with foreign_key_checks on, so on a
// fresh target a child that sorts before its parent fails to create, loudly and
// before any row is copied. This does not depend on index deferral.
func TestMoveChildSortsBeforeParent(t *testing.T) {
	t.Parallel()
	sourceDSN, targetDSN := foreignKeySchemas(t, "fk_order_src", "fk_order_dst", []string{
		fkParentDDL,
		"CREATE TABLE children (id INT NOT NULL PRIMARY KEY, item_id INT, CONSTRAINT children_items FOREIGN KEY (item_id) REFERENCES items (id))",
	}, nil)
	err := setupForeignKeyMove(t, sourceDSN, targetDSN)
	var mysqlErr *mysql.MySQLError
	require.ErrorAs(t, err, &mysqlErr)
	require.Equal(t, uint16(1824), mysqlErr.Number, "failed to open the referenced table")
}
