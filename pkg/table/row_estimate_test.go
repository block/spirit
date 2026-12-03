package table

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A refresh that samples a row estimate three times the table's size, as
// InnoDB's page sampling can on a table whose rows vary widely in size, does
// not move the estimate a copy's progress is measured against.
func TestRowEstimateIgnoresOneOutlyingSample(t *testing.T) {
	ti := NewTableInfo(nil, "test", "orders")
	assert.Equal(t, uint64(9_341_967), ti.recordRowEstimate(9_341_967))
	assert.Equal(t, uint64(9_593_795), ti.recordRowEstimate(9_845_623))
	assert.Equal(t, uint64(9_845_623), ti.recordRowEstimate(30_607_311))
	assert.Equal(t, uint64(9_593_795), ti.recordRowEstimate(9_207_418))
}

// A table that keeps growing during a long copy moves the estimate with it once
// most of the window has seen the growth, and the oldest samples age out.
func TestRowEstimateFollowsSustainedGrowth(t *testing.T) {
	ti := NewTableInfo(nil, "test", "orders")
	for _, sample := range []uint64{1_000_000, 1_000_000, 1_000_000, 1_000_000, 1_000_000} {
		ti.recordRowEstimate(sample)
	}
	assert.Equal(t, uint64(1_000_000), ti.recordRowEstimate(2_000_000))
	assert.Equal(t, uint64(1_000_000), ti.recordRowEstimate(2_000_000))
	assert.Equal(t, uint64(2_000_000), ti.recordRowEstimate(2_000_000))
	assert.Len(t, ti.rowEstimateSamples, rowEstimateWindow)
	assert.Equal(t, uint64(2_000_000), ti.recordRowEstimate(2_000_000))
	assert.Equal(t, uint64(2_000_000), ti.recordRowEstimate(2_000_000))
	assert.Equal(t, []uint64{2_000_000, 2_000_000, 2_000_000, 2_000_000, 2_000_000}, ti.rowEstimateSamples)
}

func TestMedianRows(t *testing.T) {
	assert.Equal(t, uint64(0), medianRows(nil))
	assert.Equal(t, uint64(7), medianRows([]uint64{7}))
	assert.Equal(t, uint64(5), medianRows([]uint64{4, 7}))
	assert.Equal(t, uint64(4), medianRows([]uint64{9, 1, 4}))
	assert.Equal(t, uint64(1<<63), medianRows([]uint64{1 << 63, 1<<64 - 1, 1}), "the median of large samples does not overflow")
}
