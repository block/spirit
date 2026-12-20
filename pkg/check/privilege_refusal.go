package check

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/statement"
)

// PrivilegeRefusal reports whether the user db connects as lacks a privilege
// stmt needs. refusal is the reason Spirit would give for refusing it, nil
// when the statement passes. It runs the
// PhasePrivileges checks, such as the REFERENCES a new foreign key needs on
// its parent table. schema is the database stmt runs in, for a statement that
// does not name one.
//
// It is for a caller that has a connection to the server and needs to know
// ahead of an apply that the statement cannot run, such as a planning tool.
// refusal is non-nil only when MySQL would refuse the statement for a missing
// privilege, whichever way it runs, so a caller may act on it. It matches
// ErrRefused, and errors.As finds the check's own error in it, such as
// *MissingReferencesError. Passing is not
// a promise that the user holds every privilege the statement needs. err
// reports an unparseable statement, more than one statement, or a failure to
// read the server, and is never itself a refusal.
//
// logger may be nil, in which case the checks' own logging is discarded.
func PrivilegeRefusal(ctx context.Context, db *sql.DB, schema, stmt string, logger *slog.Logger) (refusal error, err error) {
	if db == nil {
		return nil, errors.New("privilege refusal check requires a database connection")
	}
	stmts, err := statement.New(stmt)
	if err != nil {
		return nil, fmt.Errorf("parse statement to check its privileges: %w", err)
	}
	if len(stmts) != 1 {
		return nil, fmt.Errorf("privilege check requires exactly one statement, got %d", len(stmts))
	}
	resources := Resources{
		Runtime: Migration,
		Sources: []Endpoint{{DB: db, Config: &mysql.Config{DBName: schema}}},
		Change:  Change{Statement: stmts[0]},
	}
	if checkErr := RunChecks(ctx, resources, logger, PhasePrivileges); checkErr != nil {
		if errors.Is(checkErr, ErrRefused) {
			return checkErr, nil
		}
		return nil, fmt.Errorf("check the privileges the statement on table %s needs: %w", stmts[0].Table, checkErr)
	}
	return nil, nil
}
