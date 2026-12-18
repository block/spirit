package archive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"
)

// stageTable collects the rows an archive moves, until the archive renames it
// to the destination. The destination therefore appears complete, or not at
// all. The staging table's name depends only on the destination, so a run that
// stopped leaves its rows for the next run to the same destination.
type stageTable struct {
	db       *sql.DB
	database string
	name     string
	dest     string
	// created is set when prepare created the table, rather than continuing
	// one an earlier run left.
	created bool
}

// prepare creates the staging table like the source, unless an earlier run
// left one, and returns it with the try number for this run.
func (s *stageTable) prepare(ctx context.Context, src *table.TableInfo) (*table.TableInfo, int, error) {
	if err := s.checkDestAbsent(ctx); err != nil {
		return nil, 0, err
	}
	if slices.Contains(src.Columns, tryNumColumn) {
		return nil, 0, fmt.Errorf("table %s has a column named %s, which the archive needs for itself", src.TableName, tryNumColumn)
	}
	stage, err := s.createOrContinue(ctx, src)
	if err != nil {
		return nil, 0, err
	}
	if err := s.addTryNum(ctx); err != nil {
		return nil, 0, err
	}
	if err := s.checkColumns(ctx, src.TableName); err != nil {
		return nil, 0, err
	}
	var tryNum int
	if err := s.db.QueryRowContext(ctx, fmt.Sprintf("SELECT COALESCE(MAX(%s), 0) + 1 FROM %s.%s",
		sqlescape.EscapeIdentifier(tryNumColumn), sqlescape.EscapeIdentifier(s.database), sqlescape.EscapeIdentifier(s.name))).Scan(&tryNum); err != nil {
		return nil, 0, err
	}
	return stage, tryNum, stage.SetInfo(ctx)
}

// createOrContinue creates the staging table like the source, unless an
// earlier run left one, which must be InnoDB like the source.
func (s *stageTable) createOrContinue(ctx context.Context, src *table.TableInfo) (*table.TableInfo, error) {
	exists, err := tableExists(ctx, s.db, s.database, s.name)
	if err != nil {
		return nil, err
	}
	s.created = !exists
	if err := dbconn.Exec(ctx, s.db, "CREATE TABLE IF NOT EXISTS %n.%n LIKE %n.%n", s.database, s.name, s.database, src.TableName); err != nil {
		return nil, err
	}
	stage := table.NewTableInfo(s.db, s.database, s.name)
	return stage, checkEngine(ctx, s.db, stage)
}

// checkDestAbsent refuses to start when the destination exists: the rename at
// the end would fail, after the rows had been moved out of the source.
func (s *stageTable) checkDestAbsent(ctx context.Context) error {
	exists, err := tableExists(ctx, s.db, s.database, s.dest)
	if err != nil {
		return err
	}
	if exists {
		return fmt.Errorf("destination table %s already exists", s.dest)
	}
	return nil
}

// addTryNum adds the try_num column, unless the table has it. A run that
// stopped between dropping it and renaming the table leaves it without one.
func (s *stageTable) addTryNum(ctx context.Context) error {
	cols, err := columnDefinitions(ctx, s.db, s.database, s.name)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(cols, isTryNum) {
		return nil
	}
	return dbconn.Exec(ctx, s.db, "ALTER TABLE %n.%n ADD COLUMN %n INT NOT NULL", s.database, s.name, tryNumColumn)
}

// checkColumns checks that the staging table has the source's columns, plus
// try_num. A staging table left by an earlier run could predate a schema
// change of the source, and a column it lacks would be deleted from the
// source without being copied. Such a table holds the only copy of the rows
// that run moved, so the error asks to change it, never to drop it.
func (s *stageTable) checkColumns(ctx context.Context, src string) error {
	srcCols, err := columnDefinitions(ctx, s.db, s.database, src)
	if err != nil {
		return err
	}
	stageCols, err := columnDefinitions(ctx, s.db, s.database, s.name)
	if err != nil {
		return err
	}
	stageCols = slices.DeleteFunc(stageCols, isTryNum)
	if !slices.Equal(srcCols, stageCols) {
		return fmt.Errorf("staging table %s has columns %v, but %s has %v. It holds the only copy of rows an earlier run moved out of %s, so do not drop it: alter it to match %s, then run the archive again",
			s.name, stageCols, src, srcCols, src, src)
	}
	return nil
}

// publish drops the try_num column and renames the staging table to the
// destination.
func (s *stageTable) publish(ctx context.Context) error {
	if err := dbconn.Exec(ctx, s.db, "ALTER TABLE %n.%n DROP COLUMN %n", s.database, s.name, tryNumColumn); err != nil {
		return err
	}
	return dbconn.Exec(ctx, s.db, "RENAME TABLE %n.%n TO %n.%n", s.database, s.name, s.database, s.dest)
}

func isTryNum(def string) bool {
	return strings.HasPrefix(def, tryNumColumn+" ")
}

// columnDefinitions returns each column's name, type, nullability and
// generation expression, in column order.
func columnDefinitions(ctx context.Context, db *sql.DB, database, tbl string) ([]string, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT CONCAT_WS(' ', column_name, column_type, is_nullable, generation_expression) FROM information_schema.columns
		WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position`, database, tbl)
	if err != nil {
		return nil, err
	}
	defer utils.CloseAndLog(rows)
	var defs []string
	for rows.Next() {
		var def string
		if err := rows.Scan(&def); err != nil {
			return nil, err
		}
		defs = append(defs, def)
	}
	if len(defs) == 0 && rows.Err() == nil {
		return nil, errors.New("table " + tbl + " has no columns or does not exist")
	}
	return defs, rows.Err()
}

func tableExists(ctx context.Context, db *sql.DB, database, tbl string) (bool, error) {
	var exists bool
	err := db.QueryRowContext(ctx,
		"SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?)",
		database, tbl).Scan(&exists)
	return exists, err
}
