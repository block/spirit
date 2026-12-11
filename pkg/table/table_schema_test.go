package table

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/block/mysql"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
)

// table.IsArchiveTable and utils.IsArchiveTable are one rule, checked without
// a database.
func TestIsArchiveTableMatchesUtils(t *testing.T) {
	for _, name := range []string{"users_archive_2024", "orders_archive_2024_01", "logs_archive_2024_01_15", "_archive_2024", "users", "users_archive_24", "users_ARCHIVE_2024"} {
		require.Equal(t, utils.IsArchiveTable(name), IsArchiveTable(name), name)
	}
	require.True(t, IsArchiveTable("users_archive_2024"))
	require.False(t, IsArchiveTable("users"))
}

func TestLoadSchemaFromDB(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (
		id bigint unsigned NOT NULL AUTO_INCREMENT,
		name varchar(100) DEFAULT NULL,
		PRIMARY KEY (id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE orders (
		id bigint unsigned NOT NULL AUTO_INCREMENT,
		user_id bigint unsigned NOT NULL,
		amount decimal(10,2) NOT NULL,
		PRIMARY KEY (id),
		KEY idx_user_id (user_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	tables, err := LoadSchemaFromDB(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, tables, 2)

	// Build a map for easier assertions
	byName := make(map[string]TableSchema)
	for _, ts := range tables {
		byName[ts.Name] = ts
	}

	require.Contains(t, byName, "users")
	require.Contains(t, byName, "orders")
	require.Contains(t, byName["users"].Schema, "CREATE TABLE")
	require.Contains(t, byName["users"].Schema, "`name` varchar(100)")
	require.Contains(t, byName["orders"].Schema, "`amount` decimal(10,2)")
}

func TestLoadSchemaFromDB_EmptyDatabase(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	tables, err := LoadSchemaFromDB(t.Context(), db)
	require.NoError(t, err)
	require.Empty(t, tables)
}

func TestLoadSchemaFromDB_PreservesAutoIncrement(t *testing.T) {
	// Verify that LoadSchemaFromDB returns the raw DDL including AUTO_INCREMENT
	// values. Consumers that need to strip it (e.g. for diffing) do so themselves.
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE counters (
		id bigint unsigned NOT NULL AUTO_INCREMENT,
		PRIMARY KEY (id)
	) ENGINE=InnoDB AUTO_INCREMENT=1000 DEFAULT CHARSET=utf8mb4`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	tables, err := LoadSchemaFromDB(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, tables, 1)
	require.Equal(t, "counters", tables[0].Name)
	require.Contains(t, tables[0].Schema, "AUTO_INCREMENT=")
}

func TestLoadSchemaFromDB_FilterUnderscoreTables(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE _vt_shadow (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE _pending_drops (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	// Without filter: all 3 tables returned.
	all, err := LoadSchemaFromDB(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, all, 3)

	// With underscore filter: only "users" returned.
	filtered, err := LoadSchemaFromDB(t.Context(), db, WithoutUnderscoreTables)
	require.NoError(t, err)
	require.Len(t, filtered, 1)
	require.Equal(t, "users", filtered[0].Name)
}

func TestLoadSchemaFromDB_FilterArchiveTables(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users_archive_2024 (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE orders_archive_2024_01 (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE logs_archive_2024_01_15 (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	// Without filter: all 4 tables returned.
	all, err := LoadSchemaFromDB(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, all, 4)

	// With archive filter: only "users" returned.
	filtered, err := LoadSchemaFromDB(t.Context(), db, WithoutArchiveTables)
	require.NoError(t, err)
	require.Len(t, filtered, 1)
	require.Equal(t, "users", filtered[0].Name)
}

// WithStrippedAutoIncrement must remove the counter and nothing else: a table
// that carries one and a table that does not have to come back in the same
// format, or one schema read returns two different formats. The DDL MySQL emits
// is multi-line, and it stays that way.
func TestLoadSchemaFromDB_StripAutoIncrement(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE counters (
		id bigint unsigned NOT NULL AUTO_INCREMENT,
		note varchar(64) DEFAULT 'auto_increment=999',
		PRIMARY KEY (id)
	) ENGINE=InnoDB AUTO_INCREMENT=1000 DEFAULT CHARSET=utf8mb4 COMMENT='keep auto_increment=999'`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE plain (
		id bigint unsigned NOT NULL,
		PRIMARY KEY (id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	raw, err := LoadSchemaFromDB(t.Context(), db)
	require.NoError(t, err)
	stripped, err := LoadSchemaFromDB(t.Context(), db, WithStrippedAutoIncrement)
	require.NoError(t, err)
	rawByName := schemasByName(raw)
	strippedByName := schemasByName(stripped)
	require.Len(t, strippedByName, 2)

	// The table with no counter round-trips byte for byte.
	require.Equal(t, rawByName["plain"], strippedByName["plain"])
	require.Contains(t, rawByName["plain"], "\n")

	// The table with a counter loses only AUTO_INCREMENT=N.
	counterRegexp := regexp.MustCompile(` AUTO_INCREMENT=\d+`)
	require.Contains(t, rawByName["counters"], " AUTO_INCREMENT=")
	require.Equal(t, counterRegexp.ReplaceAllString(rawByName["counters"], ""), strippedByName["counters"])

	// The column-level attribute and the literals spelling the counter survive,
	// and the DDL is still the multi-line form SHOW CREATE TABLE emitted.
	require.Contains(t, strippedByName["counters"], "`id` bigint unsigned NOT NULL AUTO_INCREMENT")
	require.Contains(t, strippedByName["counters"], "DEFAULT 'auto_increment=999'")
	require.Contains(t, strippedByName["counters"], "COMMENT='keep auto_increment=999'")
	require.Equal(t,
		strings.Count(rawByName["counters"], "\n"),
		strings.Count(strippedByName["counters"], "\n"))
}

func schemasByName(tables []TableSchema) map[string]string {
	byName := make(map[string]string, len(tables))
	for _, ts := range tables {
		byName[ts.Name] = ts.Schema
	}
	return byName
}

func TestLoadSchemaFromDB_CombinedFilters(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (
		id bigint unsigned NOT NULL AUTO_INCREMENT,
		PRIMARY KEY (id)
	) ENGINE=InnoDB AUTO_INCREMENT=500 DEFAULT CHARSET=utf8mb4`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE _shadow (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users_archive_2024 (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	filtered, err := LoadSchemaFromDB(t.Context(), db,
		WithoutUnderscoreTables,
		WithoutArchiveTables,
		WithStrippedAutoIncrement,
	)
	require.NoError(t, err)
	require.Len(t, filtered, 1)
	require.Equal(t, "users", filtered[0].Name)
	require.NotContains(t, filtered[0].Schema, "AUTO_INCREMENT=")
}

func TestLoadSchemaAndExcludedTablesFromDB(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (
		id bigint unsigned NOT NULL AUTO_INCREMENT,
		PRIMARY KEY (id)
	) ENGINE=InnoDB AUTO_INCREMENT=500 DEFAULT CHARSET=utf8mb4`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE _shadow (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users_archive_2024 (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	tables, excluded, err := LoadSchemaAndExcludedTablesFromDB(t.Context(), db,
		WithoutUnderscoreTables,
		WithoutArchiveTables,
		WithStrippedAutoIncrement,
	)
	require.NoError(t, err)
	require.Len(t, tables, 1)
	require.Equal(t, "users", tables[0].Name)
	require.NotContains(t, tables[0].Schema, "AUTO_INCREMENT=")

	// Each excluded table is named alongside the option that excluded it, so a
	// caller can word the two exclusions differently.
	require.Equal(t, []ExcludedTable{
		{Name: "_shadow", Filter: WithoutUnderscoreTables},
		{Name: "users_archive_2024", Filter: WithoutArchiveTables},
	}, excluded)
}

func TestLoadSchemaAndExcludedTablesFromDB_NoFilters(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE _shadow (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users_archive_2024 (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	tables, excluded, err := LoadSchemaAndExcludedTablesFromDB(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, tables, 3)
	require.Empty(t, excluded)
}

func TestLoadSchemaAndExcludedTablesFromDB_ReportsFirstMatchingFilter(t *testing.T) {
	// A name matching both conventions is excluded once, under the first
	// option that matched, so a caller never discloses one table twice.
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE _users_archive_2024 (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	tables, excluded, err := LoadSchemaAndExcludedTablesFromDB(t.Context(), db, WithoutUnderscoreTables, WithoutArchiveTables)
	require.NoError(t, err)
	require.Empty(t, tables)
	require.Equal(t, []ExcludedTable{{Name: "_users_archive_2024", Filter: WithoutUnderscoreTables}}, excluded)
}

// A kept table comes back as if no name filter applied to it: same DDL form as
// an unfiltered load, counter stripped by the same option, and not reported as
// excluded. Tables the filters match but nobody named stay excluded, and kept
// names that match no table, or match one only case-insensitively, are absent.
func TestLoadSchemaKeepingTablesFromDB(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (
		id bigint unsigned NOT NULL AUTO_INCREMENT,
		PRIMARY KEY (id)
	) ENGINE=InnoDB AUTO_INCREMENT=500 DEFAULT CHARSET=utf8mb4`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE _old_orders (
		id bigint unsigned NOT NULL AUTO_INCREMENT,
		PRIMARY KEY (id)
	) ENGINE=InnoDB AUTO_INCREMENT=700 DEFAULT CHARSET=utf8mb4`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE orders_archive_2024 (
		id bigint unsigned NOT NULL AUTO_INCREMENT,
		PRIMARY KEY (id)
	) ENGINE=InnoDB AUTO_INCREMENT=900 DEFAULT CHARSET=utf8mb4`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE _shadow (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users_archive_2023 (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	keep := []string{"_old_orders", "orders_archive_2024", "no_such_table", "_SHADOW"}

	// The unfiltered load is the reference form for every table's DDL.
	unfiltered, err := LoadSchemaFromDB(t.Context(), db, WithStrippedAutoIncrement)
	require.NoError(t, err)
	want := schemasByName(unfiltered)

	tables, excluded, err := LoadSchemaKeepingTablesFromDB(t.Context(), db, keep,
		WithoutUnderscoreTables,
		WithoutArchiveTables,
		WithStrippedAutoIncrement,
	)
	require.NoError(t, err)
	got := schemasByName(tables)
	require.Len(t, tables, 3)
	for _, name := range []string{"users", "_old_orders", "orders_archive_2024"} {
		require.Contains(t, got, name)
		require.Equal(t, want[name], got[name], name)
		require.NotContains(t, got[name], "AUTO_INCREMENT=", name)
		require.Contains(t, got[name], "`id` bigint unsigned NOT NULL AUTO_INCREMENT", name)
	}
	require.Equal(t, []ExcludedTable{
		{Name: "_shadow", Filter: WithoutUnderscoreTables},
		{Name: "users_archive_2023", Filter: WithoutArchiveTables},
	}, excluded)

	// Without WithStrippedAutoIncrement a kept table keeps its counter, as
	// every other table does.
	raw, _, err := LoadSchemaKeepingTablesFromDB(t.Context(), db, keep, WithoutUnderscoreTables, WithoutArchiveTables)
	require.NoError(t, err)
	rawByName := schemasByName(raw)
	require.Contains(t, rawByName["users"], "AUTO_INCREMENT=500")
	require.Contains(t, rawByName["_old_orders"], "AUTO_INCREMENT=700")
	require.Contains(t, rawByName["orders_archive_2024"], "AUTO_INCREMENT=900")
}

// An empty keep list, nil or not, loads exactly what
// LoadSchemaAndExcludedTablesFromDB does.
func TestLoadSchemaKeepingTablesFromDB_EmptyKeep(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	createManyTables(t, dbName)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	optionSets := [][]FilterOption{
		nil,
		{WithoutUnderscoreTables, WithoutArchiveTables},
		{WithoutUnderscoreTables, WithoutArchiveTables, WithStrippedAutoIncrement},
	}
	for _, opts := range optionSets {
		wantTables, wantExcluded, err := LoadSchemaAndExcludedTablesFromDB(t.Context(), db, opts...)
		require.NoError(t, err)
		for _, keep := range [][]string{nil, {}} {
			gotTables, gotExcluded, err := LoadSchemaKeepingTablesFromDB(t.Context(), db, keep, opts...)
			require.NoError(t, err)
			require.Equal(t, wantTables, gotTables, "keep %#v, options %v", keep, opts)
			require.Equal(t, wantExcluded, gotExcluded, "keep %#v, options %v", keep, opts)
		}
	}
}

func TestListBaseTables(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (id bigint NOT NULL, active tinyint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE orders (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabaseAsRoot(t, dbName, `CREATE VIEW active_users AS SELECT id FROM users WHERE active = 1`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	names, err := ListBaseTables(t.Context(), db)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"users", "orders"}, names)
}

func TestLoadSchemaAndExcludedTablesFromDB_SkipsViews(t *testing.T) {
	// A view is not a table: it is neither loaded nor reported as excluded,
	// even when its name matches a filter option. SHOW CREATE TABLE on a view
	// returns a different column set and needs the SHOW VIEW privilege, so
	// loading a schema that holds a view must never issue it.
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (
		id bigint unsigned NOT NULL AUTO_INCREMENT,
		active tinyint NOT NULL,
		PRIMARY KEY (id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	testutils.RunSQLInDatabaseAsRoot(t, dbName, `CREATE VIEW active_users AS SELECT id FROM users WHERE active = 1`)
	testutils.RunSQLInDatabaseAsRoot(t, dbName, `CREATE VIEW _users_view AS SELECT id FROM users`)
	testutils.RunSQLInDatabaseAsRoot(t, dbName, `CREATE VIEW users_archive_2024 AS SELECT id FROM users`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	tables, err := LoadSchemaFromDB(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, tables, 1)
	require.Equal(t, "users", tables[0].Name)
	require.Contains(t, tables[0].Schema, "CREATE TABLE `users`")

	tables, excluded, err := LoadSchemaAndExcludedTablesFromDB(t.Context(), db,
		WithoutUnderscoreTables,
		WithoutArchiveTables,
	)
	require.NoError(t, err)
	require.Len(t, tables, 1)
	require.Equal(t, "users", tables[0].Name)
	require.Empty(t, excluded)

	// Naming a view in the keep list does not load it: only base tables are
	// listed, so a kept view name is simply absent.
	tables, excluded, err = LoadSchemaKeepingTablesFromDB(t.Context(), db,
		[]string{"_users_view", "users_archive_2024", "active_users"},
		WithoutUnderscoreTables,
		WithoutArchiveTables,
	)
	require.NoError(t, err)
	require.Len(t, tables, 1)
	require.Equal(t, "users", tables[0].Name)
	require.Empty(t, excluded)
}

func TestListTableObjects(t *testing.T) {
	// ListTableObjects reports views alongside base tables, with their type,
	// while ListBaseTables keeps only the base tables.
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)
	testutils.RunSQLInDatabaseAsRoot(t, dbName, `CREATE VIEW user_ids AS SELECT id FROM users`)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	objects, err := ListTableObjects(t.Context(), db)
	require.NoError(t, err)
	require.ElementsMatch(t, []TableObject{{Name: "users", Type: "BASE TABLE"}, {Name: "user_ids", Type: "VIEW"}}, objects)
	for _, o := range objects {
		require.Equal(t, o.Name == "users", o.IsBaseTable(), o.Name)
	}

	tables, err := ListBaseTables(t.Context(), db)
	require.NoError(t, err)
	require.Equal(t, []string{"users"}, tables)
}

// hookConnector wraps the MySQL driver so a test can run code just before a
// matching statement is sent. It lets a test change the database between the
// table listing and a later read, which is otherwise a race to hit.
type hookConnector struct {
	drv   driver.Driver
	dsn   string
	match string
	hook  func(ctx context.Context, conn driver.Conn)
	// afterRows, when set, runs once a matching statement's rows have been
	// read and closed, so a test can act after a query has fully succeeded.
	afterRows func()
	// failQuery, when set, can fail a statement before it reaches the server,
	// as a driver does when it finds its connection already broken.
	failQuery func(query string) error
}

func (c *hookConnector) Connect(context.Context) (driver.Conn, error) {
	inner, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &hookConn{Conn: inner, c: c}, nil
}

func (c *hookConnector) Driver() driver.Driver { return c.drv }

type hookConn struct {
	driver.Conn
	c *hookConnector
}

func (h *hookConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if h.c.failQuery != nil {
		if err := h.c.failQuery(query); err != nil {
			return nil, err
		}
	}
	matched := strings.Contains(query, h.c.match)
	if matched && h.c.hook != nil {
		h.c.hook(ctx, h.Conn)
	}
	rows, err := h.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	if err != nil || !matched || h.c.afterRows == nil {
		return rows, err
	}
	return &afterCloseRows{Rows: rows, after: h.c.afterRows}, nil
}

// afterCloseRows runs after once the driver rows are closed. database/sql
// closes them as soon as Next reports the last row, so after runs before the
// caller sees the query's result.
type afterCloseRows struct {
	driver.Rows
	after func()
}

func (r *afterCloseRows) Close() error {
	err := r.Rows.Close()
	r.after()
	return err
}

func (h *hookConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return h.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

// openWithHook opens dbName through a connector that runs hook before any
// statement containing match.
func openWithHook(t *testing.T, dbName, match string, hook func(ctx context.Context, conn driver.Conn)) *sql.DB {
	t.Helper()
	dsn := testutils.DSNForDatabase(dbName)
	db := sql.OpenDB(&hookConnector{drv: mysqlDriver(t, dsn), dsn: dsn, match: match, hook: hook})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// mysqlDriver returns the MySQL driver, for a connector that wraps it.
func mysqlDriver(t *testing.T, dsn string) driver.Driver {
	t.Helper()
	plain, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err)
	drv := plain.Driver()
	require.NoError(t, plain.Close())
	return drv
}

// gatedConnector opens the first connection at once and holds back every
// later one: it fails them with refuse when that is set, and otherwise keeps
// them opening until the caller gives up. It stands in for a server that is
// slow to accept a further connection, or refuses one. Every table read waits
// until a further connection has been asked for, so a test can count on the
// load having tried for one however quickly the first connection reads.
type gatedConnector struct {
	hookConnector
	refuse    error
	opened    atomic.Int32
	attempted chan struct{}
}

func (c *gatedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if c.opened.Add(1) > 1 {
		if c.opened.Load() == 2 {
			close(c.attempted)
		}
		if c.refuse != nil {
			return nil, c.refuse
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.hookConnector.Connect(ctx)
}

func openGated(t *testing.T, dbName string, refuse error) (*sql.DB, *gatedConnector) {
	t.Helper()
	dsn := testutils.DSNForDatabase(dbName)
	c := &gatedConnector{refuse: refuse, attempted: make(chan struct{})}
	c.hookConnector = hookConnector{drv: mysqlDriver(t, dsn), dsn: dsn, match: "SHOW CREATE TABLE",
		hook: func(ctx context.Context, _ driver.Conn) {
			select {
			case <-c.attempted:
			case <-ctx.Done():
			}
		}}
	db := sql.OpenDB(c)
	t.Cleanup(func() { _ = db.Close() })
	return db, c
}

// loadDeadline bounds a load in a test whose failure mode is a load that
// never finishes.
const loadDeadline = 30 * time.Second

// createManyTables creates 40 tables with a spread of names so a listing mixes
// kept tables with underscore and archive tables the filters exclude. Every
// kept table has an AUTO_INCREMENT counter, and a few carry extra columns so
// the DDL differs between tables.
func createManyTables(t *testing.T, dbName string) {
	t.Helper()
	for i := range 30 {
		testutils.RunSQLInDatabase(t, dbName, fmt.Sprintf(`CREATE TABLE tbl_%02d (
			id bigint unsigned NOT NULL AUTO_INCREMENT,
			col_%d varchar(50) DEFAULT NULL,
			PRIMARY KEY (id)
		) ENGINE=InnoDB AUTO_INCREMENT=%d DEFAULT CHARSET=utf8mb4`, i, i, 100+i))
	}
	for i := range 5 {
		testutils.RunSQLInDatabase(t, dbName, fmt.Sprintf(`CREATE TABLE _internal_%d (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`, i))
		testutils.RunSQLInDatabase(t, dbName, fmt.Sprintf(`CREATE TABLE tbl_%02d_archive_2024_01 (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`, i))
	}
}

func TestLoadSchemaConcurrency_MatchesSerial(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	createManyTables(t, dbName)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	optionSets := [][]FilterOption{
		nil,
		{WithoutUnderscoreTables, WithoutArchiveTables},
		{WithoutUnderscoreTables, WithoutArchiveTables, WithStrippedAutoIncrement},
		{WithStrippedAutoIncrement},
	}
	for _, opts := range optionSets {
		wantTables, wantExcluded, err := loadSchema(t.Context(), db, 1, nil, opts...)
		require.NoError(t, err)

		// The exported loaders read concurrently by default and must return
		// exactly what the serial path does.
		defaultTables, defaultExcluded, err := LoadSchemaAndExcludedTablesFromDB(t.Context(), db, opts...)
		require.NoError(t, err)
		require.Equal(t, wantTables, defaultTables, "default loader, options %v", opts)
		require.Equal(t, wantExcluded, defaultExcluded, "default loader, options %v", opts)
		plainTables, err := LoadSchemaFromDB(t.Context(), db, opts...)
		require.NoError(t, err)
		require.Equal(t, wantTables, plainTables, "LoadSchemaFromDB, options %v", opts)
		for _, concurrency := range []int{-1, 0, 1, 2, 8, 100} {
			gotTables, gotExcluded, err := loadSchema(t.Context(), db, concurrency, nil, opts...)
			require.NoError(t, err, "concurrency %d, options %v", concurrency, opts)
			require.Equal(t, wantTables, gotTables, "concurrency %d, options %v", concurrency, opts)
			require.Equal(t, wantExcluded, gotExcluded, "concurrency %d, options %v", concurrency, opts)
		}
	}

	// Spot-check the filtered, concurrent result itself rather than only its
	// agreement with the serial path.
	tables, excluded, err := loadSchema(t.Context(), db, 8, nil,
		WithoutUnderscoreTables, WithoutArchiveTables, WithStrippedAutoIncrement)
	require.NoError(t, err)
	require.Len(t, tables, 30)
	require.Len(t, excluded, 10)
	for i, ts := range tables {
		require.Equal(t, fmt.Sprintf("tbl_%02d", i), ts.Name)
		require.Contains(t, ts.Schema, fmt.Sprintf("`col_%d` varchar(50)", i))
		require.NotContains(t, ts.Schema, "AUTO_INCREMENT=")
	}
}

func TestLoadSchemaConcurrency_PreservesAutoIncrement(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	createManyTables(t, dbName)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	tables, _, err := loadSchema(t.Context(), db, 8, nil, WithoutUnderscoreTables, WithoutArchiveTables)
	require.NoError(t, err)
	require.Len(t, tables, 30)
	for i, ts := range tables {
		require.Contains(t, ts.Schema, fmt.Sprintf("AUTO_INCREMENT=%d", 100+i))
	}
}

func TestLoadSchemaConcurrency_EmptyDatabase(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)

	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	tables, excluded, err := loadSchema(t.Context(), db, 8, nil)
	require.NoError(t, err)
	require.Empty(t, tables)
	require.Empty(t, excluded)
}

// A table dropped after it was listed and before it is read fails the load
// with an error naming that table, and no partial schema is returned.
func TestLoadSchemaConcurrency_TableDroppedAfterListing(t *testing.T) {
	for _, concurrency := range []int{1, 8} {
		t.Run(fmt.Sprintf("concurrency_%d", concurrency), func(t *testing.T) {
			dbName, _ := testutils.CreateUniqueTestDatabase(t)
			createManyTables(t, dbName)

			var once sync.Once
			var dropErr error
			db := openWithHook(t, dbName, "SHOW CREATE TABLE `tbl_17`", func(ctx context.Context, conn driver.Conn) {
				once.Do(func() {
					// This hook can run on a loader goroutine, where require's
					// FailNow is unsafe; the error is checked after the load.
					_, dropErr = conn.(driver.ExecerContext).ExecContext(ctx, "DROP TABLE `tbl_17`", nil)
				})
			})

			tables, excluded, err := loadSchema(t.Context(), db, concurrency, nil, WithoutUnderscoreTables)
			require.NoError(t, dropErr)
			require.Error(t, err)
			require.Contains(t, err.Error(), "failed to get CREATE TABLE for tbl_17")
			require.Nil(t, tables)
			require.Nil(t, excluded)
		})
	}
}

// Cancelling the context after the tables are listed and before any read is
// queued fails the load, and no partial schema is returned. No read fails in
// this case, so the cancellation itself has to surface as the error.
func TestLoadSchemaConcurrency_CancelledAfterListing(t *testing.T) {
	for _, concurrency := range []int{1, 8} {
		t.Run(fmt.Sprintf("concurrency_%d", concurrency), func(t *testing.T) {
			dbName, _ := testutils.CreateUniqueTestDatabase(t)
			createManyTables(t, dbName)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			dsn := testutils.DSNForDatabase(dbName)
			db := sql.OpenDB(&hookConnector{drv: mysqlDriver(t, dsn), dsn: dsn, match: "SHOW FULL TABLES", afterRows: cancel})
			t.Cleanup(func() { _ = db.Close() })

			tables, excluded, err := loadSchema(ctx, db, concurrency, nil, WithoutUnderscoreTables)
			require.Error(t, err)
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, tables)
			require.Nil(t, excluded)
		})
	}
}

// Cancelling the context while reads are in flight stops the load with an
// error naming a table, and no partial schema is returned.
func TestLoadSchemaConcurrency_ContextCancelled(t *testing.T) {
	for _, concurrency := range []int{1, 8} {
		t.Run(fmt.Sprintf("concurrency_%d", concurrency), func(t *testing.T) {
			dbName, _ := testutils.CreateUniqueTestDatabase(t)
			createManyTables(t, dbName)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var once sync.Once
			db := openWithHook(t, dbName, "SHOW CREATE TABLE", func(context.Context, driver.Conn) {
				once.Do(cancel)
			})

			tables, excluded, err := loadSchema(ctx, db, concurrency, nil, WithoutUnderscoreTables)
			require.Error(t, err)
			require.ErrorIs(t, err, context.Canceled)
			require.Contains(t, err.Error(), "failed to get CREATE TABLE for tbl_")
			require.Nil(t, tables)
			require.Nil(t, excluded)
		})
	}
}

// requireLoadedManyTables checks a load of createManyTables' database with the
// underscore and archive filters against a serial load of the same database.
func requireLoadedManyTables(t *testing.T, dbName string, tables []TableSchema, excluded []ExcludedTable) {
	t.Helper()
	plain, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = plain.Close() }()
	wantTables, wantExcluded, err := loadSchema(t.Context(), plain, 1, WithoutUnderscoreTables, WithoutArchiveTables)
	require.NoError(t, err)
	require.Len(t, wantTables, 30)
	require.Equal(t, wantTables, tables)
	require.Equal(t, wantExcluded, excluded)
}

// A server that is slow to open a further connection does not hold up the
// load: every table is read on the connection the listing used while the
// others are still opening, and the load returns without them.
func TestLoadSchemaConcurrency_ReadsNeverWaitForAConnectionToOpen(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	createManyTables(t, dbName)
	db, connector := openGated(t, dbName, nil)

	ctx, cancel := context.WithTimeout(t.Context(), loadDeadline)
	defer cancel()
	tables, excluded, err := loadSchema(ctx, db, 8, WithoutUnderscoreTables, WithoutArchiveTables)
	require.NoError(t, err)
	requireLoadedManyTables(t, dbName, tables, excluded)
	require.Greater(t, connector.opened.Load(), int32(1), "the load asked for further connections")
}

// A server that refuses a further connection, as one at its connection limit
// does, leaves the load to the connections it has rather than failing it.
func TestLoadSchemaConcurrency_RefusedConnectionDoesNotFailTheLoad(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	createManyTables(t, dbName)
	db, connector := openGated(t, dbName, errors.New("too many connections"))

	tables, excluded, err := loadSchema(t.Context(), db, 8, WithoutUnderscoreTables, WithoutArchiveTables)
	require.NoError(t, err)
	requireLoadedManyTables(t, dbName, tables, excluded)
	require.Greater(t, connector.opened.Load(), int32(1), "the load asked for further connections")
}

// A pool capped at one connection reads every table on it: the readers
// waiting for a second connection stop once every table is taken.
func TestLoadSchemaConcurrency_PoolCappedAtOneConnection(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	createManyTables(t, dbName)
	db, err := sql.Open("block-mysql", testutils.DSNForDatabase(dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)

	ctx, cancel := context.WithTimeout(t.Context(), loadDeadline)
	defer cancel()
	tables, excluded, err := loadSchema(ctx, db, 8, WithoutUnderscoreTables, WithoutArchiveTables)
	require.NoError(t, err)
	requireLoadedManyTables(t, dbName, tables, excluded)
}

// Once a further connection opens, it reads alongside the first: the first
// read is held until a second read is under way on another connection, which
// happens only if the load reads tables in parallel.
func TestLoadSchemaConcurrency_FurtherConnectionsReadInParallel(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	createManyTables(t, dbName)

	var inFlight atomic.Int32
	overlapped := make(chan struct{})
	var once sync.Once
	db := openWithHook(t, dbName, "SHOW CREATE TABLE", func(ctx context.Context, _ driver.Conn) {
		defer inFlight.Add(-1)
		if inFlight.Add(1) >= 2 {
			once.Do(func() { close(overlapped) })
		}
		select {
		case <-overlapped:
		case <-ctx.Done():
		}
	})

	ctx, cancel := context.WithTimeout(t.Context(), loadDeadline)
	defer cancel()
	tables, excluded, err := loadSchema(ctx, db, 8, WithoutUnderscoreTables, WithoutArchiveTables)
	require.NoError(t, err, "no second read ran while the first was held")
	requireLoadedManyTables(t, dbName, tables, excluded)
}

// A connection that turns out to be broken before a read reaches the server,
// such as one the server closed while it sat idle, does not fail the load: the
// pool retries that read on a fresh connection, as it does for any query.
func TestLoadSchemaConcurrency_BadConnectionIsRetried(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	createManyTables(t, dbName)
	var failed atomic.Bool
	dsn := testutils.DSNForDatabase(dbName)
	db := sql.OpenDB(&hookConnector{drv: mysqlDriver(t, dsn), dsn: dsn, failQuery: func(query string) error {
		if strings.Contains(query, "SHOW CREATE TABLE") && failed.CompareAndSwap(false, true) {
			return driver.ErrBadConn
		}
		return nil
	}})
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), loadDeadline)
	defer cancel()
	tables, excluded, err := loadSchema(ctx, db, 8, WithoutUnderscoreTables, WithoutArchiveTables)
	require.NoError(t, err)
	require.True(t, failed.Load(), "a read hit the broken connection")
	requireLoadedManyTables(t, dbName, tables, excluded)
}

// A load cancelled after the listing fails even when the filters leave no
// table to read, rather than reporting an empty schema as complete.
func TestLoadSchemaConcurrency_CancelledWithNothingToRead(t *testing.T) {
	dbName, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE _internal (id bigint NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB`)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dsn := testutils.DSNForDatabase(dbName)
	db := sql.OpenDB(&hookConnector{drv: mysqlDriver(t, dsn), dsn: dsn, match: "SHOW FULL TABLES", afterRows: cancel})
	t.Cleanup(func() { _ = db.Close() })

	tables, excluded, err := loadSchema(ctx, db, 8, WithoutUnderscoreTables)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, tables)
	require.Nil(t, excluded)
}
