package table

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/utils"
)

// TableSchema represents a table's name and its raw CREATE TABLE DDL statement.
// This is the common representation used across spirit, strata, and gap for
// passing schema information between components.
type TableSchema struct {
	Name   string // Table name
	Schema string // CREATE TABLE DDL statement
}

// FilterOption controls which tables are excluded and which DDL
// transformations are applied when loading schema from a database.
type FilterOption int

const (
	// WithoutUnderscoreTables filters out tables whose name begins with "_".
	// This is commonly used to exclude Spirit's internal shadow/checkpoint tables
	// and other tool-generated temporary tables.
	WithoutUnderscoreTables FilterOption = iota + 1

	// WithoutArchiveTables filters out tables matching the archive naming convention:
	// <name>_archive_YYYY, <name>_archive_YYYY_MM, or <name>_archive_YYYY_MM_DD.
	WithoutArchiveTables

	// WithStrippedAutoIncrement removes the AUTO_INCREMENT=N table option from
	// CREATE TABLE statements, leaving every other byte as MySQL emitted it, so
	// a table that carries a counter and one that does not come back in the same
	// format. Use it when the DDL text is itself the output — a schema file, a
	// stored snapshot — and one instance's counter must not be baked into it.
	//
	// It is not needed to compare two schemas. statement.Diff already ignores
	// the counter, via DiffOptions.IgnoreAutoIncrement (default true).
	//
	// See StripAutoIncrement.
	WithStrippedAutoIncrement
)

// IsArchiveTable returns true if the table name matches the archive naming
// convention: <name>_archive_YYYY, <name>_archive_YYYY_MM, or
// <name>_archive_YYYY_MM_DD. It delegates to utils.IsArchiveTable, which holds
// the convention for callers that cannot import this package.
func IsArchiveTable(name string) bool {
	return utils.IsArchiveTable(name)
}

// ExcludedTable is a table a filter option kept out of the schema
// LoadSchemaAndExcludedTablesFromDB returned, paired with the option that
// excluded it.
type ExcludedTable struct {
	Name   string       // Table name
	Filter FilterOption // The filter option that excluded the table
}

// TableObject is one entry SHOW FULL TABLES lists for a database: a base
// table, a view, or any other object type MySQL lists alongside tables.
type TableObject struct {
	Name string // Object name
	Type string // Table_type as MySQL reports it, e.g. BASE TABLE or VIEW
}

// IsBaseTable reports whether the object is a base table, as opposed to a
// view or another object type sharing the table namespace.
func (o TableObject) IsBaseTable() bool {
	return strings.EqualFold(o.Type, "BASE TABLE")
}

// ListTableObjects returns every object in the connection's selected database
// that occupies the table namespace, with its type, in the order SHOW FULL
// TABLES returns them. Callers that must know whether a name is free, rather
// than which base tables exist, need the views as well: a view blocks a
// CREATE TABLE of the same name and accepts writes aimed at it.
//
// The statement stays in the plain form that any MySQL-protocol endpoint
// supports; callers filter on Type in Go.
func ListTableObjects(ctx context.Context, db *sql.DB) ([]TableObject, error) {
	rows, err := db.QueryContext(ctx, "SHOW FULL TABLES")
	if err != nil {
		return nil, fmt.Errorf("failed to list tables: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var objects []TableObject
	for rows.Next() {
		var o TableObject
		if err := rows.Scan(&o.Name, &o.Type); err != nil {
			return nil, fmt.Errorf("failed to scan table name: %w", err)
		}
		objects = append(objects, o)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating tables: %w", err)
	}
	return objects, nil
}

// ListBaseTables returns the base tables in the connection's selected
// database, in the order SHOW FULL TABLES returns them. Views, and any other
// object type MySQL lists alongside tables, are skipped: they hold no rows of
// their own, and SHOW CREATE TABLE describes a view in a different shape
// (four columns instead of two) and requires the SHOW VIEW privilege.
func ListBaseTables(ctx context.Context, db *sql.DB) ([]string, error) {
	objects, err := ListTableObjects(ctx, db)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, o := range objects {
		if o.IsBaseTable() {
			names = append(names, o.Name)
		}
	}
	return names, nil
}

// LoadSchemaFromDB retrieves all table schemas from the database using the
// provided connection. Only base tables are loaded (see ListBaseTables):
// views are never returned, as tables or as exclusions. The returned tables
// and DDL are filtered according to the supplied options. With no options the
// raw DDL is returned unmodified.
//
// The SHOW CREATE TABLE reads run up to SchemaLoadConcurrency at a time, each
// on its own connection from db's pool, and the tables come back in the order
// ListBaseTables returned them. Reading starts at once on one connection, and
// each further connection joins only once it is open, so no read ever waits
// for a connection to be dialled: a nearby server whose reads are quick can
// finish on the first connection before the others open, and a distant one,
// where every read costs a round trip, gains a reader as each connection
// opens. This function never changes the pool's settings: a caller that wants
// fewer connections caps the pool, and a pool capped below
// SchemaLoadConcurrency, or a server that refuses a further connection, leaves
// the load fewer readers rather than failing it. The listing and the reads can
// each run on a different pooled
// connection, so every connection in the pool must have the same default
// database and session settings: set them in the DSN rather than with USE or
// SET SESSION on one connection, or a load can list one schema and read
// another, or quote DDL differently from table to table. Reads on separate
// connections are not a consistent snapshot across tables; neither is a
// serial read under autocommit, so a schema change that lands mid-load can be
// seen on some tables and not others either way.
func LoadSchemaFromDB(ctx context.Context, db *sql.DB, opts ...FilterOption) ([]TableSchema, error) {
	tables, _, err := LoadSchemaAndExcludedTablesFromDB(ctx, db, opts...)
	return tables, err
}

// LoadSchemaAndExcludedTablesFromDB is LoadSchemaFromDB, additionally
// reporting every table the filter options excluded and which option excluded
// it. A caller that has to account for what is missing from the schema it
// loaded — a declarative tool disclosing the tables it is declining to look
// at, say — cannot recover those names from the returned schema, and
// recovering them by re-implementing the predicates puts a second copy of them
// outside this package, to drift the next time a filter changes.
//
// A table is reported once, under the first option that excluded it, and the
// exclusions keep the order ListBaseTables returned them in. WithStrippedAutoIncrement
// rewrites DDL rather than excluding a table, so it never appears.
func LoadSchemaAndExcludedTablesFromDB(ctx context.Context, db *sql.DB, opts ...FilterOption) ([]TableSchema, []ExcludedTable, error) {
	return loadSchema(ctx, db, SchemaLoadConcurrency, nil, opts...)
}

// LoadSchemaKeepingTablesFromDB is LoadSchemaAndExcludedTablesFromDB with the
// tables named in keep exempt from the name filters, WithoutUnderscoreTables
// and WithoutArchiveTables. A kept table is loaded like any other table, its
// DDL rewritten by the same options, and it is never reported as excluded. A
// caller that must act on specific tables a name filter hides (dropping a
// named _old_orders while still excluding every other underscore table, say)
// gets their definitions from this one read path rather than from a second
// SHOW CREATE TABLE of its own.
//
// keep is for tables the caller means to act on. A kept table is not checked
// against Spirit's own naming, so a name such as _orders_new or _orders_chkpnt
// loads as ordinary schema if the caller lists it.
//
// Names match exactly and case-sensitively against the base table names
// ListBaseTables returns, so pass them as SHOW FULL TABLES reports them: on a
// server with lower_case_table_names=1, fold them to lower case first. A name
// that matches no base table, including the name of a view, is not an error:
// it is simply absent from the result, so a caller that requires a table to
// exist checks the returned names. An empty keep list loads exactly what
// LoadSchemaAndExcludedTablesFromDB does.
func LoadSchemaKeepingTablesFromDB(ctx context.Context, db *sql.DB, keep []string, opts ...FilterOption) ([]TableSchema, []ExcludedTable, error) {
	return loadSchema(ctx, db, SchemaLoadConcurrency, keep, opts...)
}

// SchemaLoadConcurrency bounds how many SHOW CREATE TABLE reads a load runs at
// once. A caller that wants every read to overlap sizes its pool to it.
// Reading a wide schema one table at a time costs one network round trip per
// table, which dominates when the server is far from the caller; a small bound
// overlaps those round trips without opening many connections. Against a
// nearby server the reads are quicker than opening a connection, so the load
// may finish before it uses more than one.
const SchemaLoadConcurrency = 8

// loadSchema is LoadSchemaKeepingTablesFromDB with an explicit bound on
// how many SHOW CREATE TABLE statements run at once. A concurrency of 1 or less
// reads the tables one at a time; a larger value runs up to that many reads in
// parallel. The result is the same either way: tables come back in listing
// order, the same tables are excluded, and WithStrippedAutoIncrement rewrites
// the same DDL. The first read to fail cancels the reads still waiting, and its
// error, which names the table, is returned with no partial schema. A load the
// caller cancels also returns an error and no partial schema, even when no read
// failed.
func loadSchema(ctx context.Context, db *sql.DB, concurrency int, keep []string, opts ...FilterOption) ([]TableSchema, []ExcludedTable, error) {
	optSet := make(map[FilterOption]bool, len(opts))
	for _, o := range opts {
		optSet[o] = true
	}
	keepSet := make(map[string]bool, len(keep))
	for _, name := range keep {
		keepSet[name] = true
	}

	tableNames, err := ListBaseTables(ctx, db)
	if err != nil {
		return nil, nil, err
	}
	var toLoad []string
	var excluded []ExcludedTable
	for _, name := range tableNames {
		if keepSet[name] {
			toLoad = append(toLoad, name)
			continue
		}
		if optSet[WithoutUnderscoreTables] && strings.HasPrefix(name, "_") {
			excluded = append(excluded, ExcludedTable{Name: name, Filter: WithoutUnderscoreTables})
			continue
		}
		if optSet[WithoutArchiveTables] && IsArchiveTable(name) {
			excluded = append(excluded, ExcludedTable{Name: name, Filter: WithoutArchiveTables})
			continue
		}
		toLoad = append(toLoad, name)
	}

	loadOne := func(ctx context.Context, q rowQuerier, name string) (TableSchema, error) {
		var tbl, createStmt string
		err := q.QueryRowContext(ctx, fmt.Sprintf("SHOW CREATE TABLE %s", sqlescape.EscapeIdentifier(name))).Scan(&tbl, &createStmt)
		if err != nil {
			return TableSchema{}, fmt.Errorf("failed to get CREATE TABLE for %s: %w", name, err)
		}
		if optSet[WithStrippedAutoIncrement] {
			createStmt, err = StripAutoIncrement(createStmt)
			if err != nil {
				return TableSchema{}, fmt.Errorf("failed to strip AUTO_INCREMENT from CREATE TABLE for %s: %w", name, err)
			}
		}
		return TableSchema{Name: tbl, Schema: createStmt}, nil
	}

	var tables []TableSchema
	if concurrency <= 1 {
		for _, name := range toLoad {
			ts, err := loadOne(ctx, db, name)
			if err != nil {
				return nil, nil, err
			}
			tables = append(tables, ts)
		}
		return tables, excluded, nil
	}

	results, err := readTables(ctx, db, toLoad, concurrency, loadOne)
	if err != nil {
		return nil, nil, err
	}
	if len(results) > 0 {
		tables = results
	}
	return tables, excluded, nil
}

// rowQuerier is what a table read runs on: the pool itself, or one connection
// held from it.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// readTables reads every table in names with read, up to concurrency at a time,
// and returns the results in the order of names. It never makes a read wait
// for a connection to open. The first reader starts at once on a connection
// the pool can hand over without dialling when it holds an idle one, such as
// the one the listing just used; every further reader first waits for a
// connection of its own and only then takes a table, so its dial runs
// alongside the reads already under way instead of in front of a table.
//
// A further reader that cannot get a connection, because the pool is capped,
// the server refuses one, or every table was taken before its connection
// opened, takes no table, and the readers that have one read its share. Only
// the first connection is required, and the load returns as soon as the
// readers holding a connection are done: one still opening is not waited for,
// and hands its connection back if it opens later. A reader whose connection
// goes bad before a read reaches the server, which the pool would have retried
// on a fresh connection, moves to the pool and lets it do so. The first read
// to fail stops the others and its error is returned; so does a cancelled ctx,
// even when no read failed, so the result never has an unread slot.
func readTables(ctx context.Context, db *sql.DB, names []string, concurrency int, read func(context.Context, rowQuerier, string) (TableSchema, error)) ([]TableSchema, error) {
	if len(names) == 0 {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("load table schemas: %w", err)
		}
		return nil, nil
	}
	readCtx, stopReading := context.WithCancel(ctx)
	defer stopReading()
	// Waiting for a further connection stops once every table is taken: a
	// connection still opening then has nothing left to read.
	connCtx, stopConnecting := context.WithCancel(readCtx)
	defer stopConnecting()

	// Each read writes only its own slot, so the result keeps listing order
	// without any locking.
	results := make([]TableSchema, len(names))
	var next atomic.Int64
	var failOnce sync.Once
	var readErr error
	// readOn reads tables on conn until none is left, and reports whether conn
	// is still open for the caller to hand back to the pool.
	readOn := func(conn *sql.Conn) bool {
		var q rowQuerier = conn
		open := true
		for readCtx.Err() == nil {
			i := int(next.Add(1) - 1)
			if i >= len(names) {
				break
			}
			if i == len(names)-1 {
				stopConnecting()
			}
			ts, err := read(readCtx, q, names[i])
			if open && errors.Is(err, driver.ErrBadConn) {
				// database/sql has already closed conn. The pool retries a
				// bad connection on a fresh one, so this table and the rest
				// of this reader's share go through the pool.
				open = false
				q = db
				ts, err = read(readCtx, q, names[i])
			}
			if err != nil {
				failOnce.Do(func() {
					readErr = err
					stopReading()
				})
				break
			}
			results[i] = ts
		}
		return open
	}

	first, err := db.Conn(readCtx)
	if err != nil {
		return nil, fmt.Errorf("get a connection to read table definitions: %w", err)
	}
	// A further reader joins only while the first is still reading or the
	// load is still collecting readers; once the load stops collecting them,
	// a connection that opens late is handed straight back.
	var joinMu sync.Mutex
	collecting := true
	var readers sync.WaitGroup
	join := func() bool {
		joinMu.Lock()
		defer joinMu.Unlock()
		if collecting {
			readers.Add(1)
		}
		return collecting
	}
	for range min(concurrency, len(names)) - 1 {
		go func() {
			conn, err := db.Conn(connCtx)
			if err != nil {
				// Not an error for the load: the readers that have a
				// connection read the tables this one would have.
				return
			}
			if !join() {
				utils.CloseAndLog(conn)
				return
			}
			defer readers.Done()
			if readOn(conn) {
				utils.CloseAndLog(conn)
			}
		}()
	}
	if readOn(first) {
		// Returning the first connection to the pool lets a reader still
		// waiting on a capped pool take it, find every table taken, and stop.
		utils.CloseAndLog(first)
	}
	joinMu.Lock()
	collecting = false
	joinMu.Unlock()
	readers.Wait()

	if readErr != nil {
		return nil, readErr
	}
	// A cancellation that stops the readers before any read fails leaves
	// nothing to report, and the unread slots are empty. Returning them would
	// hand back a schema missing tables as if it were complete.
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("load table schemas: %w", err)
	}
	return results, nil
}
