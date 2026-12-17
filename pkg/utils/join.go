package utils

import "strings"

// JoinWithAnd joins items as "a", "a and b", or "a, b and c". It returns an
// empty string for no items.
func JoinWithAnd(items []string) string {
	switch len(items) {
	case 0:
		return ""
	case 1:
		return items[0]
	}
	return strings.Join(items[:len(items)-1], ", ") + " and " + items[len(items)-1]
}
