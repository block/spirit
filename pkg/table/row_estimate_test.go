package table

import (
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// newDenseCopyChunker opens an optimistic chunker over a key from 1 to
// 1,000,000 whose row estimate is the given sample.
func newDenseCopyChunker(t *testing.T, estimatedRows uint64) *chunkerOptimistic {
	t.Helper()
	ti := newTableInfo4Test("test", "orders")
	ti.minValue = Datum{Val: int64(1), Tp: signedType}
	ti.maxValue = Datum{Val: int64(1_000_000), Tp: signedType}
	ti.EstimatedRows = estimatedRows
	ti.KeyColumns = []string{"id"}
	ti.keyColumnsMySQLTp = []string{"bigint"}
	ti.keyDatums = []datumTp{signedType}
	ti.KeyIsAutoInc = true
	ti.Columns = []string{"id", "name"}
	require.NoError(t, ti.PrimaryKeyIsMemoryComparable())
	chunker := &chunkerOptimistic{
		Ti:                ti,
		dynamicChunkSizer: dynamicChunkSizer{ChunkerTarget: ChunkerDefaultTarget},
		watermarkTracker:  watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)},
		logger:            slog.Default(),
	}
	chunker.SetDynamicChunking(false)
	require.NoError(t, chunker.Open())
	return chunker
}

// copyChunks walks n chunks, settling rowsPerChunk rows in each.
func copyChunks(t *testing.T, chunker *chunkerOptimistic, n int, rowsPerChunk uint64) {
	t.Helper()
	for range n {
		chunk, err := chunker.Next()
		require.NoError(t, err)
		chunker.Feedback(chunk, time.Millisecond, rowsPerChunk)
	}
}

// On a dense key the copy's total comes from the copy itself, so a row
// estimate three times the table's size moves neither the total nor the
// percentage read from it. Until the copy has crossed a hundredth of the key
// space in at least ten chunks, the row estimate stands.
func TestCopyRowCountsOnDenseKeyFollowTheCopy(t *testing.T) {
	chunker := newDenseCopyChunker(t, 30_607_311)

	copyChunks(t, chunker, 9, 1000)
	copied, total := CopyRowCounts(chunker)
	assert.Equal(t, uint64(9_000), copied)
	assert.Equal(t, uint64(30_607_311), total, "too little of the key space is copied to measure its density")

	copyChunks(t, chunker, 1, 1000)
	copied, total = CopyRowCounts(chunker)
	assert.Equal(t, uint64(10_000), copied)
	assert.InDelta(t, 1_000_000, total, 1)

	// A later sample far below the table's size does not move it either, so
	// the copy never reads as having passed its total.
	atomic.StoreUint64(&chunker.Ti.EstimatedRows, 7_000)
	_, total = CopyRowCounts(chunker)
	assert.InDelta(t, 1_000_000, total, 1)
}

// Where only some of the key space holds rows, the total is the rows the copy
// has settled plus the key space ahead at the density found so far.
func TestCopyRowCountsOnDenseKeyScaleByDensity(t *testing.T) {
	chunker := newDenseCopyChunker(t, 9_341_967)
	copyChunks(t, chunker, 9, 500)
	_, total := CopyRowCounts(chunker)
	assert.Equal(t, uint64(9_341_967), total, "fewer than ten chunks are copied")
	copyChunks(t, chunker, 11, 500)
	copied, total := CopyRowCounts(chunker)
	assert.Equal(t, uint64(10_000), copied)
	assert.InDelta(t, 500_000, total, 1)
}

// A table that grows during the copy grows the total with it, since the key
// space ahead is read from the live maximum.
func TestCopyRowCountsOnDenseKeyFollowGrowth(t *testing.T) {
	chunker := newDenseCopyChunker(t, 1_000_000)
	copyChunks(t, chunker, 15, 1000)
	chunker.Ti.statisticsLock.Lock()
	chunker.Ti.maxValue = Datum{Val: int64(1_500_000), Tp: signedType}
	chunker.Ti.statisticsLock.Unlock()
	_, total := CopyRowCounts(chunker)
	assert.InDelta(t, 1_500_000, total, 1)
}

// A resumed copy measures density over the run since the resume, from the
// counters it restored.
func TestCopyRowCountsOnDenseKeyAfterResume(t *testing.T) {
	chunker := newDenseCopyChunker(t, 30_607_311)
	chunker.rowsCopied.Store(500_000)
	chunker.actualRowsCopied.Store(500_000)
	chunker.markRunStart()
	_, total := CopyRowCounts(chunker)
	assert.Equal(t, uint64(30_607_311), total, "the resumed run has not copied anything yet")

	copyChunks(t, chunker, 10, 1000)
	copied, total := CopyRowCounts(chunker)
	assert.Equal(t, uint64(510_000), copied)
	assert.InDelta(t, 1_000_000, total, 1)
}

// A key space too sparse to pace the copy on keeps the row estimate.
func TestCopyRowCountsOnSparseKeyKeepTheEstimate(t *testing.T) {
	chunker := newDenseCopyChunker(t, 1_000)
	require.True(t, chunker.progressInRows.Load())
	copyChunks(t, chunker, 20, 1)
	_, total := CopyRowCounts(chunker)
	assert.Equal(t, uint64(1_000), total)
}
