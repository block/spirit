package archive

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/block/mysql"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/utils"
)

var (
	// ErrNoIndex is returned when no index can serve the query's WHERE clause.
	// Archiving walks the table in index order, so it refuses a query that
	// would scan the whole table.
	ErrNoIndex = errors.New("no index available to satisfy the WHERE clause")
	errNoTable = errors.New("could not identify the table in the EXPLAIN output")
)

// QueryIndex returns the index MySQL uses for query, and whether that index
// covers the query.
func QueryIndex(ctx context.Context, db *sql.DB, query string) (index string, covering bool, err error) {
	plan, err := explainJSON(ctx, db, query)
	if err != nil {
		return "", false, err
	}
	var out explainOutput
	if err := json.Unmarshal([]byte(plan), &out); err != nil {
		return "", false, err
	}
	tbl := out.QueryBlock.Table
	if tbl == nil && out.QueryBlock.OrderingOperation != nil {
		tbl = out.QueryBlock.OrderingOperation.Table
	}
	if tbl == nil {
		return "", false, fmt.Errorf("%w: %s, message: %s", errNoTable, query, out.QueryBlock.Message)
	}
	index, err = tbl.planKey(query, out.QueryBlock.Message)
	return index, tbl.UsingIndex, err
}

// planKey returns the one index the plan reads the table by: the key MySQL
// chose, or the first it could have used when it chose a table scan.
func (tbl *explainTable) planKey(query, message string) (string, error) {
	switch {
	case tbl.AccessType == "index_merge":
		return "", fmt.Errorf("MySQL plans query %s as an index merge (%s), but the archive walks one index: add FORCE INDEX to the query", query, tbl.Key)
	case tbl.Key != "":
		return tbl.Key, nil
	case len(tbl.PossibleKeys) > 0:
		return tbl.PossibleKeys[0], nil
	}
	return "", fmt.Errorf("%w: %s, message: %s", ErrNoIndex, query, message)
}

// explainJSON returns the EXPLAIN FORMAT=JSON output of query in the
// version 1 layout. MySQL 8.3 added explain_json_format_version, and 9.x
// defaults it to 2, a tree with no possible_keys. Older servers do not know
// the variable and always use version 1. The variable can not be set with a
// SET_VAR hint, so this sets it on its own connection and resets it before
// the connection returns to the pool.
func explainJSON(ctx context.Context, db *sql.DB, query string) (string, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return "", err
	}
	defer utils.CloseAndLog(conn)
	if err := setExplainFormat(ctx, conn, "1"); err != nil {
		return "", err
	}
	defer func() {
		// Best effort: the EXPLAIN result is already read.
		_ = setExplainFormat(context.WithoutCancel(ctx), conn, "DEFAULT")
	}()
	var plan string
	err = conn.QueryRowContext(ctx, "EXPLAIN FORMAT=JSON "+query).Scan(&plan)
	return plan, err
}

func setExplainFormat(ctx context.Context, conn *sql.Conn, value string) error {
	_, err := conn.ExecContext(ctx, "SET SESSION explain_json_format_version = "+value)
	if myErr, ok := errors.AsType[*mysql.MySQLError](err); ok && myErr.Number == parsermysql.ErrUnknownSystemVariable {
		return nil
	}
	return err
}

type explainOutput struct {
	QueryBlock struct {
		Table             *explainTable `json:"table"`
		OrderingOperation *struct {
			Table *explainTable `json:"table"`
		} `json:"ordering_operation"`
		Message string `json:"message"`
	} `json:"query_block"`
}

type explainTable struct {
	AccessType   string   `json:"access_type"`
	PossibleKeys []string `json:"possible_keys"`
	Key          string   `json:"key"`
	UsingIndex   bool     `json:"using_index"`
}
