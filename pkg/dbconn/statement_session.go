package dbconn

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/block/spirit/pkg/utils"
)

// statementSessionQuery reads one session from performance_schema.processlist.
// It needs SELECT on performance_schema.
const statementSessionQuery = `SELECT ID, COALESCE(DB, ''), COALESCE(COMMAND, ''), TIME, COALESCE(STATE, ''), COALESCE(INFO, '')
FROM performance_schema.processlist
WHERE ID = ?`

// DescribeStatementSession is best effort: a failure to read
// performance_schema is reported in the text rather than hiding the original
// error. A session still in the processlist was still known to the server, so
// its state names what the server was doing with the statement. A missing
// session cannot be treated as proof that the server finished it:
// performance_schema may be disabled or not track the session, so the
// diagnostic says it is inconclusive.
func DescribeStatementSession(ctx context.Context, db RowQuerier, sessionID int64) string {
	var id, ptime int64
	var dbName, command, state, info string
	err := db.QueryRowContext(ctx, statementSessionQuery, sessionID).Scan(&id, &dbName, &command, &ptime, &state, &info)
	if errors.Is(err, sql.ErrNoRows) {
		return utils.MissingStatementSessionDiagnostic(sessionID)
	}
	if err != nil {
		return fmt.Sprintf("  (could not read performance_schema.processlist: %v)", err)
	}
	return utils.FormatStatementSession(id, dbName, command, ptime, state, info)
}
