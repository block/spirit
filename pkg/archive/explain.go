package archive

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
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
	var plan string
	if err := db.QueryRowContext(ctx, "EXPLAIN FORMAT=JSON "+query).Scan(&plan); err != nil {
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
	if tbl.Key != "" {
		return tbl.Key, tbl.UsingIndex, nil
	}
	if len(tbl.PossibleKeys) > 0 {
		return tbl.PossibleKeys[0], tbl.UsingIndex, nil
	}
	return "", false, fmt.Errorf("%w: %s, message: %s", ErrNoIndex, query, out.QueryBlock.Message)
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
	PossibleKeys []string `json:"possible_keys"`
	Key          string   `json:"key"`
	UsingIndex   bool     `json:"using_index"`
}
