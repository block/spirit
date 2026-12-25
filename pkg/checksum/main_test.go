package checksum

import (
	"database/sql"
	"testing"
	"time"

	"github.com/block/spirit/pkg/applier"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	// Most tests here drive a feed nothing flushes on a timer (a MockSource, or
	// a real feed whose periodic flush is 30s), so waiting on a flush would
	// only stretch each retry to the cap. TestRetryWaitsForFeedFlush sets its
	// own RetryFlushWait to cover the gate itself.
	DefaultLocklessRetryFlushWait = time.Millisecond
	goleak.VerifyTestMain(m)
}

// newTestCheckerConfig is NewCheckerDefaultConfig plus the repair applier that
// repairs are written through (see CheckerConfig.Applier). The applier writes
// to db, which in these tests holds both tables. RetryDelay is shorter than
// DefaultLocklessRetryDelay so a stable divergence is confirmed within the
// test budget.
func newTestCheckerConfig(t *testing.T, db *sql.DB) *CheckerConfig {
	t.Helper()
	config := NewCheckerDefaultConfig()
	config.Applier = applier.NewSingleTargetForTest(t, db)
	config.RetryDelay = 100 * time.Millisecond
	return config
}

// newDetectOnlyCheckerConfig is newTestCheckerConfig without a repair path, so
// a mismatch surfaces as ErrPermanentDivergence instead of being rewritten.
func newDetectOnlyCheckerConfig(t *testing.T, db *sql.DB) *CheckerConfig {
	t.Helper()
	config := newTestCheckerConfig(t, db)
	config.noRepair = true
	return config
}
