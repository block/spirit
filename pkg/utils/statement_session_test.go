package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFormatStatementSession(t *testing.T) {
	got := FormatStatementSession(42, "test", "Query", 12, "User sleep", "SELECT SLEEP(6)\n")
	assert.Equal(t, `  id=42 db=test command=Query time=12s state="User sleep" info="SELECT SLEEP(6) "`, got)
}

func TestMissingStatementSessionDiagnosticIsInconclusive(t *testing.T) {
	got := MissingStatementSessionDiagnostic(7)
	assert.Contains(t, got, "session 7")
	assert.Contains(t, got, "inconclusive")
	assert.Contains(t, got, "performance_schema")
}
