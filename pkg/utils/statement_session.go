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
