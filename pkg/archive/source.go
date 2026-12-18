package archive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"
)

// checkSource refuses a source table that the archive cannot move rows out of
// safely, walking the index of w.
func checkSource(ctx context.Context, db *sql.DB, src *table.TableInfo, w *walk) error {
	if err := checkEngine(ctx, db, src); err != nil {
		return err
	}
	if err := checkNoCascadingForeignKeys(ctx, db, src); err != nil {
		return err
	}
	if err := checkNoDeleteTriggers(ctx, db, src); err != nil {
		return err
	}
	if err := checkKeyNotNullable(ctx, db, src, w); err != nil {
		return err
	}
	return checkKeyTimeZone(ctx, db, src, w.Columns)
}

// checkEngine refuses a table that is not InnoDB. Each chunk is copied and
// deleted in one transaction, which a table without transactions does not
// roll back: a failed chunk could leave its rows in both tables, or in
// neither.
func checkEngine(ctx context.Context, db *sql.DB, tbl *table.TableInfo) error {
	var engine sql.NullString
	if err := db.QueryRowContext(ctx, "SELECT engine FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
		tbl.SchemaName, tbl.TableName).Scan(&engine); err != nil {
		return fmt.Errorf("could not read the engine of table %s: %w", tbl.TableName, err)
	}
	if !strings.EqualFold(engine.String, "InnoDB") {
		return fmt.Errorf("table %s uses engine %q: the archive only moves rows between InnoDB tables", tbl.TableName, engine.String)
	}
	return nil
}

// checkNoCascadingForeignKeys refuses a source that another table's foreign
// key references with ON DELETE CASCADE, SET NULL or SET DEFAULT. Deleting a
// chunk would then delete or change rows of the other table, which the
// archive does not copy. A RESTRICT or NO ACTION foreign key makes the
// delete fail instead, and the archive stops with the rows in the source.
func checkNoCascadingForeignKeys(ctx context.Context, db *sql.DB, src *table.TableInfo) error {
	var child, constraint, rule string
	err := db.QueryRowContext(ctx, `SELECT table_name, constraint_name, delete_rule FROM information_schema.referential_constraints
		WHERE unique_constraint_schema = ? AND referenced_table_name = ? AND delete_rule NOT IN ('RESTRICT', 'NO ACTION') LIMIT 1`,
		src.SchemaName, src.TableName).Scan(&child, &constraint, &rule)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("could not read the foreign keys that reference table %s: %w", src.TableName, err)
	}
	return fmt.Errorf("foreign key %s of table %s references %s with ON DELETE %s: deleting archived rows would change %s too",
		constraint, child, src.TableName, rule, child)
}

// checkNoDeleteTriggers refuses a source with a DELETE trigger, which would
// run for every archived row and could change other tables.
func checkNoDeleteTriggers(ctx context.Context, db *sql.DB, src *table.TableInfo) error {
	var trigger string
	err := db.QueryRowContext(ctx, `SELECT trigger_name FROM information_schema.triggers
		WHERE event_object_schema = ? AND event_object_table = ? AND event_manipulation = 'DELETE' LIMIT 1`,
		src.SchemaName, src.TableName).Scan(&trigger)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("could not read the triggers of table %s: %w", src.TableName, err)
	}
	return fmt.Errorf("table %s has DELETE trigger %s, which would run for every archived row", src.TableName, trigger)
}

// checkKeyNotNullable refuses to walk an index with a nullable column unless
// the WHERE clause rejects NULL in it. A chunk bound that holds a NULL
// compares as unknown, so the rows past it would be in no chunk, and stay in
// the source while the archive reports success. The chunker takes its bounds
// from rows the WHERE clause matches, so when the clause rejects NULL in
// every nullable column of the index, no bound holds a NULL. No row with a
// NULL there matches the clause either, so the walk leaves no row behind.
func checkKeyNotNullable(ctx context.Context, db *sql.DB, src *table.TableInfo, w *walk) error {
	columns, err := readIndexColumns(ctx, db, src, w.Key)
	if err != nil {
		return err
	}
	stmt, err := ParseQuery(w.Folded)
	if err != nil {
		return err
	}
	rejected := nullRejectedColumns(stmt.Where)
	for _, c := range columns {
		walkable := !c.nullable || rejected[strings.ToLower(c.name)]
		if !walkable {
			return fmt.Errorf("the query uses index %s, whose column %s is nullable, and its WHERE clause does not rule out NULL in %s: add a condition such as `%s IS NOT NULL`, or walk an index of NOT NULL columns",
				w.Key, c.name, c.name, c.name)
		}
	}
	return nil
}

// utcZones are the time zone names that never change their offset.
var (
	utcZones    = []string{"utc", "gmt", "etc/utc", "etc/gmt", "uct", "universal", "zulu", "coordinated universal time"}
	fixedOffset = regexp.MustCompile(`^[+-]\d{2}:\d{2}$`)
)

// checkKeyTimeZone refuses to walk a TIMESTAMP column in a session time zone
// that can repeat an hour. The chunker reads TIMESTAMP values as local time,
// and in the hour a clock falls back two instants print the same text, so a
// chunk bound there would leave rows in no chunk. A fixed offset or UTC
// never repeats an hour.
func checkKeyTimeZone(ctx context.Context, db *sql.DB, src *table.TableInfo, columns []string) error {
	var timeZone, systemTimeZone string
	if err := db.QueryRowContext(ctx, "SELECT @@session.time_zone, @@system_time_zone").Scan(&timeZone, &systemTimeZone); err != nil {
		return err
	}
	if fixedZone(timeZone, systemTimeZone) {
		return nil
	}
	column, err := firstTimestampColumn(ctx, db, src, columns)
	if err != nil || column == "" {
		return err
	}
	return fmt.Errorf("the walked index has TIMESTAMP column %s, and the server's time zone %s (system %s) can repeat an hour, where the walk would skip rows: use an index without a TIMESTAMP column, or a server time zone with a fixed offset",
		column, timeZone, systemTimeZone)
}

// fixedZone reports whether a session in timeZone, on a server whose system
// zone is systemTimeZone, always has the same offset from UTC.
func fixedZone(timeZone, systemTimeZone string) bool {
	if strings.EqualFold(timeZone, "SYSTEM") {
		timeZone = systemTimeZone
	}
	return fixedOffset.MatchString(timeZone) || slices.Contains(utcZones, strings.ToLower(timeZone))
}

// firstTimestampColumn returns the first of columns of src that is a
// TIMESTAMP, or "".
func firstTimestampColumn(ctx context.Context, db *sql.DB, src *table.TableInfo, columns []string) (string, error) {
	for _, column := range columns {
		var dataType string
		if err := db.QueryRowContext(ctx, "SELECT data_type FROM information_schema.columns WHERE table_schema = ? AND table_name = ? AND column_name = ?",
			src.SchemaName, src.TableName, column).Scan(&dataType); err != nil {
			return "", fmt.Errorf("could not read the type of column %s: %w", column, err)
		}
		if strings.EqualFold(dataType, "timestamp") {
			return column, nil
		}
	}
	return "", nil
}

// indexColumns returns the columns of index key of src, then the columns of
// its primary key: the columns a watermark of a walk of the index holds.
func indexColumns(ctx context.Context, db *sql.DB, src *table.TableInfo, key string) ([]string, error) {
	columns, err := readIndexColumns(ctx, db, src, key)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(columns)+len(src.KeyColumns))
	for _, c := range columns {
		names = append(names, c.name)
	}
	return append(names, src.KeyColumns...), nil
}

// indexColumn is a column of an index.
type indexColumn struct {
	name     string
	nullable bool
}

// readIndexColumns returns the columns of index key, in index order.
func readIndexColumns(ctx context.Context, db *sql.DB, src *table.TableInfo, key string) ([]indexColumn, error) {
	rows, err := db.QueryContext(ctx, `SELECT column_name, nullable = 'YES' FROM information_schema.statistics
		WHERE table_schema = ? AND table_name = ? AND index_name = ? ORDER BY seq_in_index`,
		src.SchemaName, src.TableName, key)
	if err != nil {
		return nil, fmt.Errorf("could not read the columns of index %s: %w", key, err)
	}
	defer utils.CloseAndLog(rows)
	var columns []indexColumn
	for rows.Next() {
		var c indexColumn
		if err := rows.Scan(&c.name, &c.nullable); err != nil {
			return nil, err
		}
		columns = append(columns, c)
	}
	return columns, rows.Err()
}
