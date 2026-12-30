package migration

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestConfParamsQuotesAndComments pins how values in an option file are read:
// surrounding quotes are removed, and `#` or `;` inside quotes is part of the
// value instead of the start of a comment.
func TestConfParamsQuotesAndComments(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		line     string
		password string
	}{
		{name: "double quoted", line: `password = "secret"`, password: "secret"},
		{name: "single quoted", line: `password = 'secret'`, password: "secret"},
		{name: "hash in double quotes", line: `password = "sec#ret"`, password: "sec#ret"},
		{name: "semicolon in single quotes", line: `password = 'sec;ret'`, password: "sec;ret"},
		{name: "comment after quoted value", line: `password = "sec#ret" # comment`, password: "sec#ret"},
		{name: "comment after unquoted value", line: `password = secret # comment`, password: "secret"},
		{name: "hash in unquoted value starts a comment", line: `password = sec#ret`, password: "sec"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			confPath := mkIniFile(t, "# comment\n; comment\n[client]\n"+test.line+"\nuser = fileuser\n")

			params, err := newConfParams(confPath)
			require.NoError(t, err)
			require.Equal(t, test.password, params.GetPassword())
			require.Equal(t, "fileuser", params.GetUser())
		})
	}
}
