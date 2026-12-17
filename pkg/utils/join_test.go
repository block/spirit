package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestJoinWithAnd(t *testing.T) {
	assert.Empty(t, JoinWithAnd(nil))
	assert.Equal(t, "a", JoinWithAnd([]string{"a"}))
	assert.Equal(t, "a and b", JoinWithAnd([]string{"a", "b"}))
	assert.Equal(t, "a, b and c", JoinWithAnd([]string{"a", "b", "c"}))
}
