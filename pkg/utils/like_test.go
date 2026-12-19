package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestEscapeLike(t *testing.T) {
	assert.Equal(t, "a!_b!%c!!", EscapeLike("a_b%c!"))
	assert.Equal(t, "plain", EscapeLike("plain"))
}
