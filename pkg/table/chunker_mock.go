package table

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/block/spirit/pkg/contract"
)

// MockChunker provides a controllable chunker for tests. NewMockChunker
// generates chunks over a key space of totalRows; NewMockChunkerFromChunks
// hands out a fixed list of chunks instead, the same pointers on every pass.
type MockChunker struct {
	mu sync.Mutex

	// Configuration
	tableName     string
	totalRows     uint64
	chunkSize     uint64
	tableInfo     *TableInfo
	columnMapping *ColumnMapping
	// chunks, when set by NewMockChunkerFromChunks, is what Next hands out:
	// chunks[currentPosition], so currentPosition counts chunks rather than
	// rows, including where the key methods and GetLowWatermark read it. A
	// test can compare a dispatched chunk against it by pointer.
	chunks []*Chunk

	// State
	isOpen          bool
	currentPosition uint64
	rowsCopied      uint64
	isComplete      bool
	// bufferedHigh is the mock's bufferedHighPtr (see NoteBufferedKey);
	// hasBufferedHigh says whether it is set.
	bufferedHigh    uint64
	hasBufferedHigh bool

	// Control behavior
	openError      error
	closeError     error
	nextError      error
	watermarkError error

	// Tracking. Reset clears the counters Progress reports but keeps
	// feedbackCalls and counts itself in resets, so a test can see what
	// happened across passes.
	feedbackCalls []FeedbackCall
	retiredChunks []*Chunk
	nextCalls     int
	progressCalls int
	resets        int
}

type FeedbackCall struct {
	Chunk      *Chunk
	Duration   time.Duration
	ActualRows uint64
	Timestamp  time.Time
}

var (
	_ MappedChunker             = &MockChunker{}
	_ contract.BufferedKeyNoter = &MockChunker{}
)

// NewMockChunker creates a new mock chunker for testing
func NewMockChunker(tableName string, totalRows uint64) *MockChunker {
	tableInfo := &TableInfo{
		TableName:     tableName,
		SchemaName:    "test",
		EstimatedRows: totalRows,
	}

	return &MockChunker{
		tableName:     tableName,
		totalRows:     totalRows,
		chunkSize:     1000, // default chunk size
		tableInfo:     tableInfo,
		feedbackCalls: make([]FeedbackCall, 0),
	}
}

// NewMockChunkerFromChunks creates an open mock chunker whose Next hands out
// chunks in order, and the same chunks again after Reset. Its table is the
// first chunk's, or test.t when there are none. Progress counts chunks.
//
// Its position is a chunk index, not a key, and the key methods do not
// translate it: KeyAboveHighWatermark, KeyBelowLowWatermark,
// KeyNotYetDispatched and NoteBufferedKey compare a row key against the
// number of chunks handed out, and GetLowWatermark returns that number.
// Do not wire this mode to a change feed; use NewMockChunker, whose position
// is a key.
func NewMockChunkerFromChunks(chunks ...*Chunk) *MockChunker {
	tableInfo := &TableInfo{SchemaName: "test", TableName: "t"}
	if len(chunks) > 0 && chunks[0].Table != nil {
		tableInfo = chunks[0].Table
	}
	return &MockChunker{
		tableName:     tableInfo.TableName,
		totalRows:     uint64(len(chunks)),
		chunkSize:     1,
		tableInfo:     tableInfo,
		chunks:        chunks,
		isOpen:        true,
		feedbackCalls: make([]FeedbackCall, 0),
	}
}

// Configuration methods
func (m *MockChunker) SetOpenError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.openError = err
}

func (m *MockChunker) SetCloseError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closeError = err
}

func (m *MockChunker) SetNextError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextError = err
}

func (m *MockChunker) SetWatermarkError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.watermarkError = err
}

func (m *MockChunker) SetChunkSize(size uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.chunkSize = size
}

// Test helper methods
func (m *MockChunker) SimulateProgress(percentage float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if percentage >= 1.0 {
		m.currentPosition = m.totalRows
		m.isComplete = true
	} else {
		m.currentPosition = uint64(float64(m.totalRows) * percentage)
	}
}

func (m *MockChunker) MarkAsComplete() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.currentPosition = m.totalRows
	m.isComplete = true
}

// Chunks returns the chunks a mock from NewMockChunkerFromChunks hands out.
func (m *MockChunker) Chunks() []*Chunk {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.chunks
}

// ResetCount returns how many times Reset succeeded.
func (m *MockChunker) ResetCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.resets
}

func (m *MockChunker) GetFeedbackCalls() []FeedbackCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]FeedbackCall, len(m.feedbackCalls))
	copy(result, m.feedbackCalls)
	return result
}

func (m *MockChunker) GetCallCounts() (next, progress int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.nextCalls, m.progressCalls
}

// Chunker interface implementation
func (m *MockChunker) Open() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.openError != nil {
		return m.openError
	}

	if m.isOpen {
		return ErrChunkerAlreadyOpen
	}

	m.isOpen = true
	return nil
}

func (m *MockChunker) IsRead() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.isRead()
}

// MarkRead satisfies Chunker: an open mock reports itself read. Unlike
// MarkAsComplete it refuses a mock that is not open, like the real chunkers.
func (m *MockChunker) MarkRead() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.isOpen {
		return ErrChunkerNotOpen
	}
	m.isComplete = true
	return nil
}

func (m *MockChunker) isRead() bool {
	return m.isComplete || m.currentPosition >= m.totalRows
}

func (m *MockChunker) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closeError != nil {
		return m.closeError
	}

	m.isOpen = false
	return nil
}

func (m *MockChunker) Reset() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.isOpen {
		return ErrChunkerNotOpen
	}

	// Reset to initial state
	m.currentPosition = 0
	m.rowsCopied = 0
	m.isComplete = false
	m.nextCalls = 0
	m.progressCalls = 0
	m.resets++

	return nil
}

func (m *MockChunker) Next() (*Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.nextCalls++

	if m.nextError != nil {
		return nil, m.nextError
	}

	if !m.isOpen {
		return nil, ErrTableNotOpen
	}

	if m.isRead() {
		return nil, ErrTableIsRead
	}

	if m.chunks != nil {
		chunk := m.chunks[m.currentPosition]
		m.currentPosition++
		return chunk, nil
	}

	// Create a chunk
	lowerDatum, err := NewDatum(m.currentPosition, unsignedType)
	if err != nil {
		return nil, fmt.Errorf("failed to create lower bound datum: %w", err)
	}
	upperDatum, err := NewDatum(m.currentPosition+m.chunkSize, unsignedType)
	if err != nil {
		return nil, fmt.Errorf("failed to create upper bound datum: %w", err)
	}
	chunk := &Chunk{
		Table:     m.tableInfo,
		ChunkSize: m.chunkSize,
		LowerBound: &Boundary{
			Value:     []Datum{lowerDatum},
			Inclusive: true,
		},
		UpperBound: &Boundary{
			Value:     []Datum{upperDatum},
			Inclusive: false,
		},
	}

	// Advance position
	m.currentPosition += m.chunkSize
	if m.currentPosition >= m.totalRows {
		m.currentPosition = m.totalRows
		m.isComplete = true
	}

	return chunk, nil
}

func (m *MockChunker) Feedback(chunk *Chunk, duration time.Duration, actualRows uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.feedbackCalls = append(m.feedbackCalls, FeedbackCall{
		Chunk:      chunk,
		Duration:   duration,
		ActualRows: actualRows,
		Timestamp:  time.Now(),
	})
	m.rowsCopied += actualRows
}

func (m *MockChunker) Retire(chunk *Chunk) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.retiredChunks = append(m.retiredChunks, chunk)
}

func (m *MockChunker) GetRetiredChunks() []*Chunk {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]*Chunk, len(m.retiredChunks))
	copy(out, m.retiredChunks)
	return out
}

// KeyAboveHighWatermark returns true if the given key is above the current watermark
// It returns FALSE in cases that are difficult to determine (e.g. non-numeric keys)
func (m *MockChunker) KeyAboveHighWatermark(key any) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Convert key to uint64 for comparison
	var keyPos uint64
	switch v := key.(type) {
	case int:
		keyPos = uint64(v)
	case uint64:
		keyPos = v
	case int64:
		keyPos = uint64(v)
	default:
		// For non-numeric keys, return false (always process)
		return false
	}

	// A key the change stream may already have written to the target is
	// never discarded (see NoteBufferedKey).
	if m.hasBufferedHigh && keyPos <= m.bufferedHigh {
		return false
	}

	// Key is above high watermark if it's greater than current position
	return keyPos > m.currentPosition
}

// NoteBufferedKey records numeric keys that are not yet dispatched (by this
// mock's KeyNotYetDispatched definition), so KeyAboveHighWatermark stops
// discarding them. Non-numeric keys are ignored: KeyAboveHighWatermark never
// discards those.
func (m *MockChunker) NoteBufferedKey(key any) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var keyPos uint64
	switch v := key.(type) {
	case int:
		keyPos = uint64(v)
	case uint64:
		keyPos = v
	case int64:
		keyPos = uint64(v)
	default:
		return
	}
	if keyPos <= m.currentPosition {
		return
	}
	if !m.hasBufferedHigh || keyPos > m.bufferedHigh {
		m.bufferedHigh = keyPos
		m.hasBufferedHigh = true
	}
}

// KeyBelowLowWatermark returns true if the given key is below the current low watermark
// It returns TRUE in cases that are difficult to determine (e.g. non-numeric keys)
func (m *MockChunker) KeyBelowLowWatermark(key any) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	// For string keys (hashed keys), we need to handle differently
	// Since we can't easily convert hash back to position, return true
	// to allow processing (this matches the behavior of other chunkers
	// that return true to not block flushing when not supported)
	if _, ok := key.(string); ok {
		return true
	}

	// Convert key to uint64 for comparison
	var keyPos uint64
	switch v := key.(type) {
	case int:
		keyPos = uint64(v)
	case uint64:
		keyPos = v
	case int64:
		keyPos = uint64(v)
	default:
		// For non-numeric keys, return true (allow processing)
		return true
	}

	// Key is below low watermark if it's less than current position
	// This means the copier has already passed this key
	return keyPos < m.currentPosition
}

// KeyNotYetDispatched reports whether the mock chunker has yet to hand out a
// chunk covering key. Non-numeric keys return false so the caller keeps
// deferring.
//
// The strict `>` is deliberate, and differs from chunkerOptimistic's `>=`.
// The real chunkers track the dispatched-but-uncommitted band with two
// independent cursors (watermark.UpperBound and chunkPtr); this mock has only
// currentPosition, which it uses for both. Pairing `>` here with
// KeyBelowLowWatermark's `keyPos < currentPosition` leaves exactly one key —
// currentPosition itself — in the in-flight band, which is what lets
// mock-driven tests exercise the deferral branch of bufferedMap.mustDeferKey
// at all. With `>=` the two predicates would partition the key space with no
// gap and no MockChunker test could ever reach that branch.
//
// Tests that need the key to stop being deferred advance the chunker
// (SimulateProgress / SetPosition); the live-MySQL tests in pkg/change cover
// the real boundary semantics against real chunkers.
func (m *MockChunker) KeyNotYetDispatched(key any) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	var keyPos uint64
	switch v := key.(type) {
	case int:
		keyPos = uint64(v)
	case uint64:
		keyPos = v
	case int64:
		keyPos = uint64(v)
	default:
		return false
	}
	return keyPos > m.currentPosition
}

func (m *MockChunker) RowsCopied() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rowsCopied
}

func (m *MockChunker) Progress() (uint64, uint64, uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.progressCalls++

	// Return: rowsRead, chunksCopied, totalRowsExpected
	return m.currentPosition, uint64(m.nextCalls), m.totalRows
}

func (m *MockChunker) OpenAtWatermark(watermark string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.watermarkError != nil {
		return m.watermarkError
	}

	if m.isOpen {
		return ErrChunkerAlreadyOpen
	}

	// Simple watermark parsing - just extract position
	var pos uint64
	if err := json.Unmarshal([]byte(watermark), &pos); err != nil {
		return fmt.Errorf("invalid watermark: %w", err)
	}

	m.currentPosition = pos
	m.isOpen = true
	return nil
}

func (m *MockChunker) GetLowWatermark() (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.watermarkError != nil {
		return "", m.watermarkError
	}

	// Simple watermark - just return current position
	watermark, err := json.Marshal(m.currentPosition)
	if err != nil {
		return "", err
	}

	return string(watermark), nil
}

func (m *MockChunker) Tables() []*TableInfo {
	m.mu.Lock()
	defer m.mu.Unlock()
	return []*TableInfo{m.tableInfo}
}

func (m *MockChunker) SetColumnMapping(mapping *ColumnMapping) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.columnMapping = mapping
}

func (m *MockChunker) ColumnMapping() *ColumnMapping {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.columnMapping != nil {
		return m.columnMapping
	}
	return NewColumnMapping(m.tableInfo, m.tableInfo, nil)
}
