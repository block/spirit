package table

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestBumpWatermarkInOrder verifies the happy path: chunks arrive in
// order, each becoming the new watermark immediately and not buffering.
func TestBumpWatermarkInOrder(t *testing.T) {
	w := &watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)}

	// First chunk has no LowerBound — it becomes the initial watermark.
	first := &Chunk{
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: false},
	}
	w.bumpWatermark(first, slog.Default())
	require.Equal(t, first, w.watermark)
	require.Empty(t, w.lowerBoundWatermarkMap)

	// Second chunk's LowerBound aligns with first.UpperBound — it
	// becomes the new watermark.
	second := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: false},
	}
	w.bumpWatermark(second, slog.Default())
	require.Equal(t, second, w.watermark)
	require.Empty(t, w.lowerBoundWatermarkMap)
}

// TestBumpWatermarkOutOfOrder verifies that an out-of-order chunk is
// buffered in lowerBoundWatermarkMap and applied later when a preceding
// chunk closes the gap.
func TestBumpWatermarkOutOfOrder(t *testing.T) {
	w := &watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)}

	// First chunk: 0..100.
	first := &Chunk{
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: false},
	}
	w.bumpWatermark(first, slog.Default())

	// Out-of-order: 200..300 arrives before 100..200. It's buffered.
	outOfOrder := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(300), Tp: unsignedType}}, Inclusive: false},
	}
	w.bumpWatermark(outOfOrder, slog.Default())
	require.Equal(t, first, w.watermark, "watermark must not advance for an unaligned chunk")
	require.Len(t, w.lowerBoundWatermarkMap, 1)

	// Gap-closer 100..200 arrives. It bumps the watermark, and then the
	// drain loop pulls the buffered 200..300 in.
	gap := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: false},
	}
	w.bumpWatermark(gap, slog.Default())
	require.Equal(t, outOfOrder, w.watermark, "drain must advance past the buffered chunk")
	require.Empty(t, w.lowerBoundWatermarkMap, "buffered chunk must be removed after drain")
}

// TestRetireChunkAtFrontierFreezesAndEvicts verifies that retiring the chunk
// immediately after the current watermark freezes the watermark, evicts
// already-buffered chunks behind it, and prevents subsequent chunks from
// growing lowerBoundWatermarkMap.
func TestRetireChunkAtFrontierFreezesAndEvicts(t *testing.T) {
	w := &watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)}

	c0 := &Chunk{
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: false},
	}
	c1 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: false},
	}
	c2 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(300), Tp: unsignedType}}, Inclusive: false},
	}
	c3 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(300), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(400), Tp: unsignedType}}, Inclusive: false},
	}

	w.bumpWatermark(c0, slog.Default())
	w.bumpWatermark(c2, slog.Default())
	require.Len(t, w.lowerBoundWatermarkMap, 1)

	// Retiring c1 (at the frontier) freezes watermark at c0 and evicts c2.
	w.retireChunk(c1)
	require.True(t, w.watermarkFrozen)
	require.Equal(t, c0, w.watermark)
	require.Empty(t, w.lowerBoundWatermarkMap)

	// Subsequent verified chunks must not advance watermark or buffer.
	w.bumpWatermark(c3, slog.Default())
	require.Equal(t, c0, w.watermark)
	require.Empty(t, w.lowerBoundWatermarkMap)
}

// TestRetireChunkOutOfOrderTombstone verifies that when a chunk is retired
// while a preceding chunk is still in flight, the preceding chunk can still
// advance the watermark up to the retired chunk, at which point the tombstone
// freezes the watermark and evicts all buffered chunks behind it.
func TestRetireChunkOutOfOrderTombstone(t *testing.T) {
	w := &watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)}

	c0 := &Chunk{
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: false},
	}
	c1 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: false},
	}
	c2 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(300), Tp: unsignedType}}, Inclusive: false},
	}
	c3 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(300), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(400), Tp: unsignedType}}, Inclusive: false},
	}

	// c1 is retired and c2 completes before c0 finishes.
	w.retireChunk(c1)
	w.bumpWatermark(c2, slog.Default())
	require.False(t, w.watermarkFrozen)
	require.Nil(t, w.watermark)

	// c0 finishes: watermark advances to c0, hits c1's tombstone, freezes, and evicts c2.
	w.bumpWatermark(c0, slog.Default())
	require.True(t, w.watermarkFrozen)
	require.Equal(t, c0, w.watermark)
	require.Empty(t, w.lowerBoundWatermarkMap)

	// Subsequent chunks do not buffer.
	w.bumpWatermark(c3, slog.Default())
	require.Equal(t, c0, w.watermark)
	require.Empty(t, w.lowerBoundWatermarkMap)
}

// TestRetireFirstChunkFreezesImmediately verifies that retiring the initial
// chunk (nil LowerBound) freezes the watermark at nil and drops buffered chunks.
func TestRetireFirstChunkFreezesImmediately(t *testing.T) {
	w := &watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)}

	c0 := &Chunk{
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: false},
	}
	c1 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: false},
	}

	w.bumpWatermark(c1, slog.Default())
	require.Len(t, w.lowerBoundWatermarkMap, 1)

	w.retireChunk(c0)
	require.True(t, w.watermarkFrozen)
	require.Nil(t, w.watermark)
	require.Empty(t, w.lowerBoundWatermarkMap)

	// Retiring nil is a safe no-op.
	w.retireChunk(nil)
	require.True(t, w.watermarkFrozen)
}

// TestRetireChunkOutOfOrderEvictsAndDiscardsLaterDispatched verifies that when
// a chunk with a dispatchSeq is retired while a preceding chunk (c0) is still
// in flight, already-buffered chunks dispatched after it are evicted immediately
// and later chunks are discarded without growing lowerBoundWatermarkMap.
func TestRetireChunkOutOfOrderEvictsAndDiscardsLaterDispatched(t *testing.T) {
	w := &watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)}

	c0 := &Chunk{
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: false},
	}
	c1 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: false},
	}
	c2 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(300), Tp: unsignedType}}, Inclusive: false},
	}
	c3 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(300), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(400), Tp: unsignedType}}, Inclusive: false},
	}
	w.chunkDispatched(c0)
	w.chunkDispatched(c1)
	w.chunkDispatched(c2)
	w.chunkDispatched(c3)

	// c2 arrives before c0 and c1: buffered.
	w.bumpWatermark(c2, slog.Default())
	require.Len(t, w.lowerBoundWatermarkMap, 1)

	// c1 is retired while c0 is still in flight: c2 is evicted immediately,
	// leaving only the nil tombstone for c1.
	w.retireChunk(c1)
	require.False(t, w.watermarkFrozen)
	require.True(t, w.hasRetiredChunks())
	require.Equal(t, c1.dispatchSeq, w.minRetiredSeq)
	require.Len(t, w.lowerBoundWatermarkMap, 1)
	require.Nil(t, w.lowerBoundWatermarkMap[c1.LowerBound.valuesString()])

	// c3 arrives while c0 is still in flight: discarded immediately.
	w.bumpWatermark(c3, slog.Default())
	require.Len(t, w.lowerBoundWatermarkMap, 1)

	// c0 finishes: watermark advances to c0, hits c1's tombstone, and freezes.
	w.bumpWatermark(c0, slog.Default())
	require.True(t, w.watermarkFrozen)
	require.Equal(t, c0, w.watermark)
	require.Empty(t, w.lowerBoundWatermarkMap)
	require.Empty(t, w.minRetiredKey)
}

// TestRetireChunkMultipleOutOfOrderKeepsSingleTombstone verifies that retiring
// multiple chunks while an earlier chunk is still in flight keeps only a single
// tombstone in lowerBoundWatermarkMap, in both ascending and descending order.
func TestRetireChunkMultipleOutOfOrderKeepsSingleTombstone(t *testing.T) {
	makeChunks := func() (*watermarkTracker, *Chunk, *Chunk, *Chunk, *Chunk) {
		w := &watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk)}
		c0 := &Chunk{
			UpperBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: false},
		}
		c1 := &Chunk{
			LowerBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: true},
			UpperBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: false},
		}
		c2 := &Chunk{
			LowerBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: true},
			UpperBound: &Boundary{Value: []Datum{{Val: uint64(300), Tp: unsignedType}}, Inclusive: false},
		}
		c3 := &Chunk{
			LowerBound: &Boundary{Value: []Datum{{Val: uint64(300), Tp: unsignedType}}, Inclusive: true},
			UpperBound: &Boundary{Value: []Datum{{Val: uint64(400), Tp: unsignedType}}, Inclusive: false},
		}
		w.chunkDispatched(c0)
		w.chunkDispatched(c1)
		w.chunkDispatched(c2)
		w.chunkDispatched(c3)
		return w, c0, c1, c2, c3
	}

	t.Run("ascending", func(t *testing.T) {
		w, c0, c1, c2, c3 := makeChunks()
		w.retireChunk(c1)
		w.retireChunk(c2)
		w.retireChunk(c3)

		require.Equal(t, c1.dispatchSeq, w.minRetiredSeq)
		require.Equal(t, c1.LowerBound.valuesString(), w.minRetiredKey)
		require.Len(t, w.lowerBoundWatermarkMap, 1)
		_, ok := w.lowerBoundWatermarkMap[c1.LowerBound.valuesString()]
		require.True(t, ok)

		w.bumpWatermark(c0, slog.Default())
		require.True(t, w.watermarkFrozen)
		require.Empty(t, w.lowerBoundWatermarkMap)
		require.Empty(t, w.minRetiredKey)
	})

	t.Run("descending", func(t *testing.T) {
		w, c0, c1, c2, c3 := makeChunks()
		w.retireChunk(c3)
		require.Len(t, w.lowerBoundWatermarkMap, 1)
		w.retireChunk(c2)
		require.Equal(t, c2.dispatchSeq, w.minRetiredSeq)
		require.Equal(t, c2.LowerBound.valuesString(), w.minRetiredKey)
		require.Len(t, w.lowerBoundWatermarkMap, 1)
		w.retireChunk(c1)
		require.Equal(t, c1.dispatchSeq, w.minRetiredSeq)
		require.Equal(t, c1.LowerBound.valuesString(), w.minRetiredKey)
		require.Len(t, w.lowerBoundWatermarkMap, 1)
		_, ok := w.lowerBoundWatermarkMap[c1.LowerBound.valuesString()]
		require.True(t, ok)

		w.bumpWatermark(c0, slog.Default())
		require.True(t, w.watermarkFrozen)
		require.Empty(t, w.lowerBoundWatermarkMap)
		require.Empty(t, w.minRetiredKey)
	})
}

// TestRetireOpenEndedRestoredChunkFreezesImmediately verifies that retiring
// an open-ended (UpperBound == nil) restored chunk whose LowerBound matches
// watermark.LowerBound freezes the watermark immediately.
func TestRetireOpenEndedRestoredChunkFreezesImmediately(t *testing.T) {
	w := &watermarkTracker{
		lowerBoundWatermarkMap: make(map[string]*Chunk),
		watermark: &Chunk{
			LowerBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: true},
			UpperBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: false},
		},
	}
	restoredOpenEnded := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: true},
		UpperBound: nil,
	}
	w.retireChunk(restoredOpenEnded)
	require.True(t, w.watermarkFrozen)
	require.Empty(t, w.lowerBoundWatermarkMap)
}

func TestMultiChunkerRetireForwardsToOwningTable(t *testing.T) {
	first := &chunkerOptimistic{Ti: &TableInfo{TableName: "first"}}
	second := &chunkerOptimistic{Ti: &TableInfo{TableName: "second"}}
	first.chunkDispatched(&Chunk{Table: first.Ti})
	chunk := &Chunk{Table: second.Ti}
	second.chunkDispatched(chunk)

	NewMultiChunker(first, second).Retire(chunk)

	require.Equal(t, uint64(1), first.inflightChunks)
	require.False(t, first.hasRetiredChunks())
	require.Zero(t, second.inflightChunks)
	require.True(t, second.hasRetiredChunks())
}

// TestMultiChunkerRetireNilIsNoOp verifies multiChunker.Retire(nil) does not panic.
func TestMultiChunkerRetireNilIsNoOp(t *testing.T) {
	m := &multiChunker{}
	require.NotPanics(t, func() {
		m.Retire(nil)
	})
}

// TestChunkerRetireUpdatesInflightAndResets verifies Retire on both
// chunkerOptimistic and chunkerComposite: inflightChunks drops to zero so
// MarkRead() succeeds, KeyBelowLowWatermark() stays false for keys at/above
// the retired chunk, lowerBoundWatermarkMap stays empty, and Reset()/open()
// unfreezes the watermark for the next pass.
func TestChunkerRetireUpdatesInflightAndResets(t *testing.T) {
	c0 := &Chunk{
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: false},
	}
	c1 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(100), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: false},
	}
	c2 := &Chunk{
		LowerBound: &Boundary{Value: []Datum{{Val: uint64(200), Tp: unsignedType}}, Inclusive: true},
		UpperBound: &Boundary{Value: []Datum{{Val: uint64(300), Tp: unsignedType}}, Inclusive: false},
	}

	t.Run("optimistic", func(t *testing.T) {
		opt := &chunkerOptimistic{
			isOpen:           true,
			finalChunkSent:   false,
			chunkPtr:         Datum{Val: uint64(300), Tp: unsignedType},
			logger:           slog.Default(),
			Ti:               &TableInfo{KeyColumns: []string{"id"}, keyColumnsMySQLTp: []string{"bigint unsigned"}, keyDatums: []datumTp{unsignedType}},
			watermarkTracker: watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk), inflightChunks: 3},
		}
		opt.Retire(nil)
		require.Equal(t, uint64(3), opt.inflightChunks, "Retire(nil) must not decrement inflightChunks")
		opt.Feedback(c0, 0, 0)
		opt.Retire(c1)
		opt.Feedback(c2, 0, 0)

		require.Zero(t, opt.inflightChunks, "inflightChunks must drop to zero once all dispatched chunks are fed back or retired")
		require.NoError(t, opt.MarkRead(), "MarkRead must succeed once all dispatched chunks are fed back or retired")
		require.True(t, opt.IsRead())
		require.False(t, opt.KeyBelowLowWatermark(uint64(150)), "KeyBelowLowWatermark must stay false for keys in a retired chunk")
		require.Equal(t, c0, opt.watermark)
		require.Empty(t, opt.lowerBoundWatermarkMap)

		require.NoError(t, opt.Reset())
		require.False(t, opt.watermarkFrozen)
		require.Zero(t, opt.minRetiredSeq)
		require.Empty(t, opt.minRetiredKey)
		opt.Feedback(c0, 0, 0)
		opt.Feedback(c1, 0, 0)
		require.Equal(t, c1, opt.watermark)

		// open() (used by OpenAtWatermark on yield/resume) must also clear watermarkFrozen.
		opt.Retire(c2)
		require.True(t, opt.watermarkFrozen)
		opt.isOpen = false
		require.NoError(t, opt.open())
		require.False(t, opt.watermarkFrozen)
		require.Empty(t, opt.lowerBoundWatermarkMap)
	})

	t.Run("composite", func(t *testing.T) {
		comp := &chunkerComposite{
			isOpen:           true,
			finalChunkSent:   false,
			logger:           slog.Default(),
			Ti:               &TableInfo{KeyColumns: []string{"id"}, keyDatums: []datumTp{unsignedType}},
			watermarkTracker: watermarkTracker{lowerBoundWatermarkMap: make(map[string]*Chunk), inflightChunks: 3},
		}
		comp.Retire(nil)
		require.Equal(t, uint64(3), comp.inflightChunks, "Retire(nil) must not decrement inflightChunks")
		comp.Feedback(c0, 0, 0)
		comp.Retire(c1)
		comp.Feedback(c2, 0, 0)

		require.Zero(t, comp.inflightChunks, "inflightChunks must drop to zero once all dispatched chunks are fed back or retired")
		require.NoError(t, comp.MarkRead(), "MarkRead must succeed once all dispatched chunks are fed back or retired")
		require.True(t, comp.IsRead())
		require.False(t, comp.KeyBelowLowWatermark(uint64(150)), "KeyBelowLowWatermark must stay false for keys in a retired chunk")
		require.True(t, comp.KeyBelowLowWatermark(uint64(50)), "KeyBelowLowWatermark must remain true for keys below the verified watermark")
		require.Equal(t, c0, comp.watermark)
		require.Empty(t, comp.lowerBoundWatermarkMap)

		require.NoError(t, comp.Reset())
		require.False(t, comp.watermarkFrozen)
		require.Zero(t, comp.minRetiredSeq)
		require.Empty(t, comp.minRetiredKey)
		comp.Feedback(c0, 0, 0)
		comp.Feedback(c1, 0, 0)
		require.Equal(t, c1, comp.watermark)

		// open() (used by OpenAtWatermark on yield/resume) must also clear watermarkFrozen.
		comp.Retire(c2)
		require.True(t, comp.watermarkFrozen)
		comp.isOpen = false
		require.NoError(t, comp.open())
		require.False(t, comp.watermarkFrozen)
		require.Empty(t, comp.lowerBoundWatermarkMap)
	})
}
