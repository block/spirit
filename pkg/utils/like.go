package utils

import "strings"

// EscapeLike escapes the LIKE wildcards in s for a pattern whose escape
// character is !, as in `NAME LIKE ? ESCAPE '!'`. Unlike the default
// backslash, no sql_mode changes how ! is read.
func EscapeLike(s string) string {
	return strings.NewReplacer(`!`, `!!`, `%`, `!%`, `_`, `!_`).Replace(s)
}
