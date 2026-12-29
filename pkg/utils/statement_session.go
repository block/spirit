package utils

import (
	"fmt"
	"strings"
)

// FormatStatementSession renders one performance_schema.processlist row for
// failure diagnostics on one line. The server truncates info at 1024 bytes.
func FormatStatementSession(id int64, dbName, command string, ptime int64, state, info string) string {
	info = strings.ReplaceAll(strings.ReplaceAll(info, "\r", " "), "\n", " ")
	return fmt.Sprintf("  id=%d db=%s command=%s time=%ds state=%q info=%q", id, dbName, command, ptime, state, info)
}

// MissingStatementSessionDiagnostic explains why a session was not found in
// performance_schema.processlist. A missing row is inconclusive: the server may
// have finished or closed the session, or performance_schema may not track it.
func MissingStatementSessionDiagnostic(sessionID int64) string {
	return fmt.Sprintf("  (session %d is not present in performance_schema.processlist; this is inconclusive: the server may have finished or closed it, the reply may have been lost or the connection desynced, or performance_schema may be disabled or not track this session)", sessionID)
}
