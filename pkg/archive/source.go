package archive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"
)

// checkSource refuses a source table that the archive cannot move rows out of
// safely, walking the index key.
func checkSource(ctx context.Context, db *sql.DB, src *table.TableInfo, key string) error {
	if err := checkEngine(ctx, db, src); err != nil {
		return err
	}
	if err := checkNoCascadingForeignKeys(ctx, db, src); err != nil {
		return err
	}
	if err := checkNoDeleteTriggers(ctx, db, src); err != nil {
		return err
	}
	return checkKeyNotNullable(ctx, db, src, key)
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

// checkKeyNotNullable refuses to walk an index with a nullable column. The
// chunker's boundaries do not compare NULL, so the rows with a NULL key would
// be in no chunk, and stay in the source while the archive reports success.
func checkKeyNotNullable(ctx context.Context, db *sql.DB, src *table.TableInfo, key string) error {
	var column string
	err := db.QueryRowContext(ctx, `SELECT column_name FROM information_schema.statistics
		WHERE table_schema = ? AND table_name = ? AND index_name = ? AND nullable = 'YES' ORDER BY seq_in_index LIMIT 1`,
		src.SchemaName, src.TableName, key).Scan(&column)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("could not read the columns of index %s: %w", key, err)
	}
	return fmt.Errorf("the query uses index %s, whose column %s is nullable: the archive can only walk an index of NOT NULL columns", key, column)
}

// indexColumns returns the columns of index key of src, then the columns of
// its primary key: the columns a watermark of a walk of the index holds.
func indexColumns(ctx context.Context, db *sql.DB, src *table.TableInfo, key string) ([]string, error) {
	rows, err := db.QueryContext(ctx, `SELECT column_name FROM information_schema.statistics
		WHERE table_schema = ? AND table_name = ? AND index_name = ? ORDER BY seq_in_index`,
		src.SchemaName, src.TableName, key)
	if err != nil {
		return nil, fmt.Errorf("could not read the columns of index %s: %w", key, err)
	}
	defer utils.CloseAndLog(rows)
	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return nil, err
		}
		columns = append(columns, column)
	}
	return append(columns, src.KeyColumns...), rows.Err()
}
