// Copyright 2026 Block, Inc.

package ast_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestBangRestoreSpacing checks that Restore separates a ! from a <, = or >
// written before it. MySQL's lexer reads such a pair into one operator token
// and rejects it (a=!b fails with error 1064, a= !b does not).
func TestBangRestoreSpacing(t *testing.T) {
	cases := []struct{ in, want string }{
		{"SELECT a = !b", "SELECT `a`= !`b`"},
		{"SELECT a <> !b, a < !b, a > !b, a <= !b", "SELECT `a`!= !`b`,`a`< !`b`,`a`> !`b`,`a`<= !`b`"},
		{"SELECT a <=> !b, a << !b, a >> !b", "SELECT `a`<=> !`b`,`a`<< !`b`,`a`>> !`b`"},
		{"SELECT a = !b + 1", "SELECT `a`= !`b`+1"},
		{"UPDATE t SET a = !b", "UPDATE `t` SET `a`= !`b`"},
		// No space where MySQL needs none.
		{"SELECT !a, !!a, a + !b, - !a, NOT !a", "SELECT !`a`,!!`a`,`a`+!`b`,-!`a`,NOT !`a`"},
	}
	for _, c := range cases {
		got, _ := restoreRoundTrip(t, c.in)
		require.Equal(t, c.want, got, c.in)
	}
}
