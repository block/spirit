// Package checksum — lockless (optimistic) checker.
//
// LocklessChecker verifies live source/target tables with optimistic reads
// and retries. It does not acquire a table lock or hold a long-lived
// REPEATABLE READ snapshot. All reads are plain
// READ COMMITTED, issued directly through the source and target connections —
// one or more of each, since a move reads N sources and M targets and
// aggregates each chunk across them.
//
// One checker serves both halves of the Checker contract, over the same pass
// loop: Run returns once a pass has verified the whole table (retrying the run
// on transient failure, and bounded by MaxPasses when it will not converge),
// and RunContinuous keeps passing in the background until it is cancelled.
// RunUntilClean is a single attempt of Run, without the retry loop.
//
// # Convergence model
//
// A "pass" walks every chunk once, then drains a delayed-retry queue to
// empty. The pass completes only when every chunk has resolved — either
// READ-verified (its source and target CRCs observed equal on the initial
// read or on a retry), or repaired via a recopy when stable divergence is
// detected. A completed pass is "clean" only if it contained zero
// recopies; see the first-clean-pass section below.
//
// First-attempt failures are common — the target legitimately lags the
// source — so failures are not noisy events. They go through a retry queue:
//
//  1. On initial mismatch, record originalSrcCRC and
//     enqueue with a not-before time of now+RetryDelay. With a change feed,
//     the retry also waits (up to RetryFlushWait) for the feed to complete a
//     flush, since until then the target cannot have moved. This applies to
//     every re-enqueue below as well.
//  2. When the retry fires, re-read source and target (in parallel).
//     - If newTgtCRC == originalSrcCRC OR newTgtCRC == newSrcCRC → pass.
//       The target has caught up to a version of the source we have
//       witnessed. Remove from the queue.
//     - Else if newSrcCRC != originalSrcCRC → "hot chunk": the source kept
//       changing during the retry window. Replace originalSrcCRC with
//       newSrcCRC, increment consecutiveSrcChanged, re-enqueue at the tail
//       with a fresh not-before of now+RetryDelay.
//     - Else (newSrcCRC == originalSrcCRC, target still wrong) → stable
//       divergence. Before acting on it, if a change feed is present, the
//       checker drains it (Flush) and re-reads: a target merely behind on
//       applying buffered changes (apply lag) reconciles here and passes, so
//       only a mismatch that survives a full drain is acted on at all. Run
//       then logs the differing rows and invokes the Recopier to overwrite
//       the chunk on the target from the source; on success the chunk counts
//       as resolved for pass-completion purposes (in the per-pass "recopies"
//       bucket), but the pass is no longer clean — the repaired rows were
//       never observed equal, so they are re-verified by the next pass's
//       fresh walk. RunContinuous never repairs: it logs the rows and returns
//       ErrPermanentDivergence.
//
// Two successive source changes trigger subdivision.
// Large ranges yield up to eleven children; mismatching descendants above 128
// rows subdivide immediately without waiting for new source-change evidence.
// Every child needs fresh verification. Split parents never count as passed.
// Depth, per-root (shared by descendants), and per-pass budgets bound work.
// The per-pass budget is large enough for 512 roots to spend their whole
// per-root allowance, so a wide band of hot roots is not left unsplit behind
// the first few the walk reaches.
//
// Small unresolved hot ranges capture a finite source
// PK/CRC image after a target-key census. Retries require actual matching target
// reads for those images and absence for observed target-only keys. A failed
// retry refreshes the images of the keys the source still holds, so a row that
// changed once and went quiet is compared against its current value. Later
// inserts do not expand this work set. No stream-backed matches are accepted.
// Snapshots that exceed their row/byte budget fall back to normal retries.
// Before an unresolved snapshot is deferred (without making the pass clean),
// the feeds are drained in full and it is checked once more.
//
// Hot chunks slow but do not block pass completion: they cycle to the back
// of the FIFO while other entries resolve. After MaxHotAttempts observations,
// a still-changing chunk is deferred to the next pass. The pass is not clean
// and the chunk is never reported as verified, but a small number of hot rows
// cannot leave one pass open forever. MaxQueueSize independently applies
// backpressure when many chunks are awaiting retries.
//
// # First-clean-pass signal
//
// FirstCleanPass returns a channel that is closed the first time a pass
// completes with every chunk READ-verified equal AND zero recopies. A
// recopy is a repair, not a verification: the rewritten rows were never
// observed equal, and the recopy can race the live replication feed
// (re-inserting a row whose concurrent delete the feed already applied,
// leaving an orphan no future binlog event will remove). A pass that
// contained any recopy is therefore ineligible; the repaired ranges are
// re-read on the next pass's fresh walk, and the signal fires only once
// a full pass needs no repairs at all. The signal is monotonic: once
// fired it stays fired, even if subsequent passes detect new drift.
// Downstream consumers (e.g. the import feature that gates on "data is
// known consistent") read this channel; ongoing drift after that point is
// observable via Stats.
//
// # Concurrency
//
// N worker goroutines (default 4) consume work items via an internal
// channel. A single dispatcher goroutine — the pass driver — owns the
// retry queue and decides what to emit next: a fresh-walk chunk while the
// walker is producing, otherwise a retry entry whose not-before has
// elapsed. Workers do raw reads only; pass/retry policy lives in the
// driver so the FIFO and counters stay consistent.

package checksum

import (
	"container/list"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/block/spirit/pkg/autoscale"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/throttler"
	"github.com/block/spirit/pkg/utils"
	"golang.org/x/sync/errgroup"
)

// ErrVerificationUnresolved is returned by RunUntilClean when MaxPasses passes
// have completed and none of them was clean — every pass still ended with
// ranges that were repaired, or that were changing too fast to verify. Nothing
// is proven about those ranges, so the caller must not cut over; but neither is
// a divergence proven, so this is deliberately distinct from
// ErrPermanentDivergence. It is the optimistic counterpart of
// ErrDifferencesExhausted: a bound that makes the run terminate instead of
// re-walking the table forever. When the budget spans more than one pass and
// every pass repaired at least one range, the divergence reproduced after each
// repair, and the error wraps ErrDifferencesExhausted as well. Settling (lockless_settle.go) resolves most hot
// rows before they get that far; what reaches this bound is a range that could
// not even be settled — see "Continuously updated hot rows" in the package
// README for the cases where that happens.
var ErrVerificationUnresolved = errors.New("checksum: verification did not converge within the pass budget")

// Default values applied for zero-valued config fields. Exported so callers
// can reference them when tuning.
const (
	DefaultLocklessMaxQueueSize = 1024
	// DefaultLocklessMaxHotAttempts bounds how long one continuously
	// changing chunk can hold a pass open. The initial read counts as attempt
	// one. A deferred hot chunk makes the pass ineligible to be clean and is
	// visited again from a fresh chunk walk on the next pass.
	DefaultLocklessMaxHotAttempts = 10
	// DefaultLocklessMaxPasses bounds RunUntilClean. Ten full walks is well
	// past the point where a table that is going to converge has converged —
	// the common case is one pass, and a repair costs one more — so reaching
	// the bound means the table is not converging rather than that it needs
	// longer. Only the finite gate is bounded; continuous Run passes forever
	// by design.
	DefaultLocklessMaxPasses = 10
)

const (
	hotSplitDepthLimit = 32
	hotSplitRootLimit  = 128

	// hotSplitPassLimit bounds the split attempts of one pass, across all
	// roots. hotSplitRootLimit already bounds each root, so this binds only
	// once more than hotSplitPassLimit/hotSplitRootLimit (512) roots have
	// spent their whole allowance. It used to be 1024, which eight roots
	// could spend. On a table whose hot rows sit in a band wider than that,
	// such as recently inserted rows that keep being updated, the roots the
	// walk reached first spent all of it, and every hot root after them got
	// ordinary retries only. A root of more than hotSplitTargetRows rows can
	// never be snapshotted, so it could only be deferred, and every pass ended
	// unclean for a reason that had nothing to do with the data.
	//
	// Past the limit the same thing happens, at 64 times the scale: later hot
	// roots retry unsplit and may be deferred. The first refusal of a pass
	// logs a warning, and the pass summary counts every refusal
	// (hot_splits_denied). The limit stays as a bound on the work of a pass in
	// which most of a large table is hot: each attempt is up to five pivot
	// lookups on the source.
	hotSplitPassLimit = 64 * 1024

	splitLimitWarning = "lockless checksum: the split limit for this pass is spent; hot ranges too large to snapshot will be retried unsplit and may be deferred"
)

// Shared lockless-checksum pacing. Vars (not consts) so tests can shorten
// them; production never overrides them. Keeping them here makes the pacing
// identical across every caller (migrate, sync).
var (
	// LocklessMinPassInterval is RunContinuous's pacing: the minimum time
	// between passes, so a small table whose pass finishes in seconds doesn't
	// re-scan back-to-back during a possibly days-long sentinel wait. It is not
	// configurable: every caller runs continuous verification at the same pace.
	LocklessMinPassInterval = 1 * time.Hour
	// DefaultLocklessRetryDelay is the constructor default for RetryDelay: the
	// wait before re-reading a mismatched chunk. It is short because it is not
	// what keeps apply lag from being mistaken for divergence: a retry also
	// waits for the change feed to flush (see gateOnFlush), and a stable
	// mismatch drains the feed and re-reads before any verdict (see
	// executeWork). With a feed it is only a floor; without one it is the
	// whole wait.
	DefaultLocklessRetryDelay = 5 * time.Second
	// DefaultLocklessRetryFlushWait is the constructor default for
	// RetryFlushWait: two *default* flush intervals, so a periodic flush lands
	// inside it even when the flush before it ran long. A caller whose feeds
	// flush on another interval sets RetryFlushWait from it (spirit sync does,
	// from --flush-interval); otherwise the cap expires first and retries fall
	// back to RetryDelay alone.
	DefaultLocklessRetryFlushWait = 2 * change.DefaultFlushInterval
)

var _ Checker = (*LocklessChecker)(nil)

// LocklessChecker is the optimistic checker. It satisfies the whole Checker
// contract natively: Run verifies the table once and returns, RunContinuous
// verifies it forever in the background, and both drive the same pass loop.
// Construct it through NewChecker, naming a TargetDB when the copy being
// verified is on another server.
//
// Run and RunContinuous must not overlap; everything else — Stats,
// FirstCleanPass, ResumeWatermark, the status accessors — is safe to call
// concurrently with either.
type LocklessChecker struct {
	cfg        CheckerConfig
	splitChunk func(context.Context, *table.Chunk, uint64) ([]*table.Chunk, error)

	// sourceDBs and targetDBs are every server holding a slice of each side.
	// A migration has one of each, and it is the same handle; a sync has one
	// of each on different servers; a move has N sources and M targets, and
	// every read aggregates across all of them (BIT_XOR is associative, and
	// counts sum). feeds[i] carries sourceDBs[i]'s changes.
	sourceDBs []*sql.DB
	targetDBs []*sql.DB
	chunker   table.Chunker
	feeds     []change.Source

	// unparkableNoted makes noteUnparkableFeeds log once per checker.
	unparkableNoted sync.Once

	// recopier is the repair path Run uses. Read it through repairer, which
	// withholds it from RunContinuous: a confirmed divergence is repaired by
	// Run and returns ErrPermanentDivergence from RunContinuous. It is nil
	// only for the package's own tests (CheckerConfig.noRepair), which then
	// get ErrPermanentDivergence from Run too.
	recopier Recopier

	// ownsFeedFlush makes a run start and stop the feeds' periodic flush.
	// Set by NewChecker. It is off by default
	// because a caller that constructs the checker itself generally runs its
	// own flush loop for the whole process (datasync does), and stopping that
	// on the way out of a run would be stopping someone else's goroutine.
	ownsFeedFlush bool

	// hasRun records that a run has already driven this checker, which decides
	// two things a first run must not do: re-walking from wherever the previous
	// run left the chunker, and pacing the first continuous pass as though it
	// followed one.
	hasRun atomic.Bool
	// walkResumed is true while the chunker's walk is the one the checker
	// was opened at, from a checkpointed watermark. Any reset of the chunker
	// starts a walk at the beginning and clears it. It is what
	// PassSummary.Resumed reports.
	walkResumed atomic.Bool

	// continuous is sticky, unlike continuousActive: once the caller has
	// selected background verification there is no run to resume, so no resume
	// evidence may be published even between passes.
	continuous       atomic.Bool
	continuousActive atomic.Bool

	// atomically-updated counters. The "ThisPass" counters reset at the
	// start of each pass; lifetime counters accumulate forever.
	scanComplete           atomic.Bool
	passesCompleted        atomic.Uint64
	currentPass            atomic.Uint64
	chunksThisPass         atomic.Uint64
	hotChunksSplitThisPass atomic.Uint64
	splitAttempts          atomic.Uint64
	// splitPassLimit is hotSplitPassLimit; a field so tests can lower it.
	// hotSplitsDenied counts the attempts it refused this pass, and
	// splitBudgetLogged makes the first refusal of a pass log once.
	splitPassLimit       uint64
	hotSplitsDenied      atomic.Uint64
	splitBudgetLogged    atomic.Bool
	chunksPassedThisPass atomic.Uint64
	mismatchesThisPass   atomic.Uint64 // any chunk that needed >=1 retry
	mismatchesDetected   atomic.Uint64 // lifetime mismatches

	// Per-pass histogram of how many attempts each chunk needed before
	// it went clean. Buckets are non-overlapping. "attempts" counts every
	// read of the chunk (the initial fresh-walk read + each retry read).
	// recopiesThisPass is the count of chunks rewritten by the configured
	// Recopier (the stable-divergence self-heal path); rare 10+ attempt
	// retry outliers fold into passedUnder10AttemptsThisPass.
	passedFirstAttemptThisPass    atomic.Uint64 // 1 attempt
	passedSecondAttemptThisPass   atomic.Uint64 // 2 attempts
	passedUnder5AttemptsThisPass  atomic.Uint64 // 3-4 attempts
	passedUnder10AttemptsThisPass atomic.Uint64 // 5+ attempts via retry
	recopiesThisPass              atomic.Uint64 // chunks rewritten by Recopier
	hotChunksDeferredThisPass     atomic.Uint64 // unstable chunks revisited next pass
	hotChunksSettledThisPass      atomic.Uint64 // hot chunks settled against the change stream

	// drainBudget bounds each of checkHotSnapshotAfterDrain's drains. It is
	// hotSnapshotDrainBudget, held here so a test can shorten it.
	drainBudget time.Duration
	// drainBudgetSpent records that a drain in this pass ran out of
	// drainBudget, which means the feeds are not catching up. The remaining
	// hot ranges of the pass then defer without draining, so the pass is
	// extended by one budget rather than one budget per deferred range.
	drainBudgetSpent atomic.Bool

	permanentFailures atomic.Uint64
	// confirmedDifferences counts divergences that survived a drain of every
	// feed (or were settled against the change stream): each one is repaired
	// or reported. Unlike mismatchesDetected it excludes apply lag, and unlike
	// every other counter it is never reset. Tests read it to tell a
	// confirmed divergence apart from lag that reconciled on retry.
	confirmedDifferences atomic.Uint64
	// confirmedRows classifies each confirmed divergence row by row.
	confirmedRows confirmedRowCounters
	// divergence is the first divergence this run confirmed without repairing
	// it. Only a continuous run reads it. The verdict is reached before work
	// that a cancellation can interrupt (the row diagnostics, the hand-off
	// from a worker, a sibling worker's error winning the race to be
	// reported), so a continuous run reports it ahead of any cancellation: a
	// sentinel drop that races the report must not turn a known divergence
	// into a clean stop and a cutover.
	divergence errorLatch
	// repairFailure is the first repair this run attempted that failed for a
	// reason other than cancellation. Only a run that repairs reads it: a
	// cancellation that lands while a repair fails must not hide that failure.
	repairFailure   errorLatch
	retryQueueDepth atomic.Int64
	hotChunkCount   atomic.Int64
	inFlight        atomic.Int64
	walkerStalls    atomic.Uint64

	// passSequence numbers completed passes across runs; see
	// PassSummary.Sequence. Never reset.
	passSequence atomic.Uint64

	statsMu          sync.RWMutex
	firstCleanPassAt time.Time
	nextPassAt       time.Time
	// passStartedAt, passRowsVerified, passChunksByRows and passTables
	// describe the current pass; lastPass and lastCleanPass the completed
	// ones. All are written by the dispatcher goroutine and read by Stats,
	// under statsMu. The summaries are never modified once stored, so Stats
	// can hand out copies of them.
	passStartedAt    time.Time
	passRowsVerified uint64
	passChunksByRows uint64
	passTables       map[string]*TablePassSummary
	lastPass         *PassSummary
	lastCleanPass    *PassSummary
	// started/elapsed/finished time the current (or last) run, for the
	// StartTime and ExecTime accessors the Checker contract requires.
	started  time.Time
	elapsed  time.Duration
	finished bool

	// rate is the verification rate the ETA is paced on, sampled from the
	// chunker's Progress by sampleRateLoop while a run is active. It is kept
	// across runs, so a continuous run after the initial checksum starts with
	// the rate that one measured.
	rate status.Rate
	// paceWaiting is set while the checker deliberately waits between passes
	// (or before a continuous run's first pass), and paceWaited records that
	// such a wait happened since the last rate sample. A sample that covers
	// one is skipped, so a scheduled wait does not read as a slow checksum.
	paceWaiting atomic.Bool
	paceWaited  atomic.Bool
	// rollovers counts the chunker resets between passes, and
	// walkedAtRollover is how far the previous pass had walked when the last
	// one happened, so a sample that spans a reset still counts the end of
	// the previous pass. rolloverMu covers both and the reset itself (see
	// resetForPass), so a sample never sees the counter of a reset whose
	// chunker position it does not also see.
	rolloverMu       sync.Mutex
	rollovers        uint64
	walkedAtRollover uint64

	firstCleanPassOnce sync.Once
	firstCleanPassCh   chan struct{}

	// snapshotChunk captures bounded per-row evidence for a proven-hot range.
	snapshotChunk func(context.Context, *table.Chunk) (*hotSnapshot, error)

	// readChunk performs the source+target CRC read for a single chunk and
	// returns the new source CRC, new target CRC, source row count, and
	// target row count. The two counts are compared as a defense-in-depth
	// check alongside the CRC (a row whose CRC32 is 0 is invisible to the
	// XOR but visible to the count); tgtCount also feeds chunker feedback.
	// Production wires this to readChunkCRC against sourceDB/targetDB; tests
	// swap it to return deterministic CRCs/counts without standing up two
	// databases.
	readChunk func(ctx context.Context, chunk *table.Chunk) (srcCRC, tgtCRC int64, srcCount, tgtCount uint64, err error)
}

// newLocklessChecker wires a checker to its dependencies and fills in the
// defaults that are lockless-only — the shared ones are NewChecker's,
// which is the only caller. It validates nothing, because NewChecker has.
//
// sourceDBs and targetDBs are connections to the two copies being compared, and
// are the same single handle when one server holds both. chunker must be Open
// before a run; the checker Resets it between passes but does not close it.
// feeds may be empty; they are advisory. recopier is nil only in tests that
// want a confirmed divergence reported rather than repaired.
func newLocklessChecker(
	sourceDBs, targetDBs []*sql.DB,
	chunker table.Chunker,
	feeds []change.Source,
	recopier Recopier,
	config *CheckerConfig,
) *LocklessChecker {
	cfg := *config
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = DefaultLocklessRetryDelay
	}
	if cfg.RetryFlushWait <= 0 {
		cfg.RetryFlushWait = DefaultLocklessRetryFlushWait
	}
	if cfg.MaxQueueSize <= 0 {
		cfg.MaxQueueSize = DefaultLocklessMaxQueueSize
	}
	if cfg.MaxHotAttempts <= 0 {
		cfg.MaxHotAttempts = DefaultLocklessMaxHotAttempts
	}
	// Detecting that a chunk's source is changing under the reader takes an
	// initial read and at least one retry, so a positive value below two is a
	// setting that cannot do what it names.
	cfg.MaxHotAttempts = max(2, cfg.MaxHotAttempts)
	// Only the finite gate is bounded. A caller that goes on to RunContinuous
	// is unbounded by design, and that path ignores MaxPasses.
	if cfg.MaxPasses == 0 {
		cfg.MaxPasses = DefaultLocklessMaxPasses
	}
	c := &LocklessChecker{
		splitPassLimit:   hotSplitPassLimit,
		cfg:              cfg,
		recopier:         recopier,
		sourceDBs:        sourceDBs,
		targetDBs:        targetDBs,
		chunker:          chunker,
		feeds:            feeds,
		firstCleanPassCh: make(chan struct{}),
		drainBudget:      hotSnapshotDrainBudget,
	}
	// NewChecker opens the chunker at cfg.Watermark when there is one, so the
	// first walk starts there. It treats "{}" as none.
	c.walkResumed.Store(cfg.Watermark != "")
	c.snapshotChunk = func(ctx context.Context, chunk *table.Chunk) (*hotSnapshot, error) {
		return captureHotSnapshot(ctx, sourceDBs, targetDBs, chunk)
	}
	c.readChunk = func(ctx context.Context, chunk *table.Chunk) (int64, int64, uint64, uint64, error) {
		return readChunkCRC(ctx, sourceDBs, targetDBs, chunk)
	}
	// Pivots only need to be keys in SQL order, not balanced ones, so they come
	// from the first source. With several sources that can mean a lopsided
	// split (or none, if the first holds no rows in the range), which costs
	// retries rather than correctness: every child is still verified across
	// every source.
	c.splitChunk = func(ctx context.Context, chunk *table.Chunk, rows uint64) ([]*table.Chunk, error) {
		return splitHotChunk(ctx, sourceDBs[0], chunk, rows)
	}
	return c
}

// repairer returns the Recopier a confirmed divergence is rewritten through,
// or nil when it must be reported instead. That is decided by the mode, not by
// configuration: Run repairs and RunContinuous does not. continuous is sticky,
// and Run is never called after RunContinuous.
func (c *LocklessChecker) repairer() Recopier {
	if c.continuous.Load() {
		return nil
	}
	return c.recopier
}

// sameServer reports whether one handle holds both copies, which is what the
// row-level diff inspector needs: it compares both sides inside one session.
func (c *LocklessChecker) sameServer() bool {
	return len(c.sourceDBs) == 1 && len(c.targetDBs) == 1 && c.sourceDBs[0] == c.targetDBs[0]
}

// flushFeeds drains every feed, so a target merely behind on applying buffered
// changes is not judged diverged.
func (c *LocklessChecker) flushFeeds(ctx context.Context) error {
	for i, feed := range c.feeds {
		if err := feed.Flush(ctx); err != nil {
			return fmt.Errorf("feed %d: %w", i, err)
		}
	}
	return nil
}

// flushResidual aggregates change.Source.FlushResidual across every feed — the
// backlog signal the autoscaler sheds on. With N sources the relevant residual
// is the sum, since any one feed falling behind holds up cut-over.
//
// The flush counter is the *minimum* across feeds, so a residual is only
// compared once every feed has flushed again. Summing the counters instead
// would advance N times per round of flushes and invite comparing a sum in
// which only some terms had been refreshed. The cost of the minimum is that one
// feed which stops flushing freezes the aggregate signal; the scaler detects
// that as staleness and freezes growth rather than trusting the stale verdict
// (see checksumScaler.backlogStale).
func (c *LocklessChecker) flushResidual() (int, int) {
	total, flushes := 0, math.MaxInt
	for _, feed := range c.feeds {
		r, f := feed.FlushResidual()
		total += r
		flushes = min(flushes, f)
	}
	return total, flushes
}

// gateOnFlush makes a queued retry wait for the change feed as well as the
// clock: it is not due until every feed has completed a flush after this call,
// or until RetryFlushWait has passed.
//
// "Every feed" is tracked per feed, not as flushResidual's minimum. Feeds'
// counters drift apart (a forced drain re-flushes a busy feed several times),
// so the minimum belongs to the quietest feed, and one periodic flush of it
// would release the retry before the busier feed — where hot chunks live —
// had flushed at all. The minimum stays the right aggregate for the
// autoscaler's backlog signal; it is the wrong predicate here.
//
// This is what keeps a short RetryDelay from being mistaken for apply lag. The
// target only moves when a feed flushes, which is every DefaultFlushInterval
// (30s), so a retry that re-reads it sooner can only see the image it already
// saw. On the stable path that costs a forced drain, but on the hot and
// snapshot paths nothing drains: each such re-read spends one of the
// MaxHotAttempts on a target that had no chance to catch up, and the budget
// runs out after one or two flushes rather than the many it is sized for.
// Waiting for the flush makes every attempt one the target could have passed.
//
// The counts are taken when the retry is queued, after the read that
// mismatched. A flush counts once it completes, so the one case this cannot
// tell apart is a single flush that was already running before the read began
// and finished after it: it releases the retry with the target as of that
// flush's start, and the re-read spends one attempt. Requiring two flushes
// would close that, at the cost of doubling every gated wait.
//
// Waiting for the periodic flush would make every retry round cost up to a
// full flush interval, and a hot range that has to split needs several rounds
// in sequence. So once a retry has waited out RetryDelay and is held only by
// the flush, the dispatcher requests one (see runOnePass). The count moves
// with each batch a drain applies, not with the drain as a whole, so the
// drain's first batch releases the retry, before the drain waits for the
// binlog reader to catch up. A reader that lags by more than RetryDelay can
// therefore release the retry against a target still missing the change, and
// the re-read spends one attempt, the same cost as the race above.
//
// Without feeds there is nothing to wait for, so the entry is left ungated.
// The deadline covers a feed that has stopped flushing — the retry then
// proceeds on RetryDelay alone, as if ungated.
func (c *LocklessChecker) gateOnFlush(e *retryEntry) {
	if len(c.feeds) == 0 {
		return
	}
	e.flushes = make([]int, len(c.feeds))
	for i, feed := range c.feeds {
		_, e.flushes[i] = feed.FlushResidual()
	}
	e.flushDeadline = time.Now().Add(c.cfg.RetryFlushWait)
	e.flushRequested = false
}

// feedFlusher drains a checker's change feeds in the background, one drain at
// a time. A failed drain is logged, not returned: a gated retry whose drain
// failed falls back to the periodic flush and, failing that, to its
// RetryFlushWait deadline.
type feedFlusher struct {
	c      *LocklessChecker
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	busy   atomic.Bool
}

func newFeedFlusher(ctx context.Context, c *LocklessChecker) *feedFlusher {
	ctx, cancel := context.WithCancel(ctx)
	return &feedFlusher{c: c, ctx: ctx, cancel: cancel}
}

// request starts a drain and reports whether it did. It does not start one
// while another is running, and returns false so the caller asks again.
func (f *feedFlusher) request() bool {
	if !f.busy.CompareAndSwap(false, true) {
		return false
	}
	f.wg.Go(func() {
		defer f.busy.Store(false)
		if err := f.c.flushFeeds(f.ctx); err != nil && f.ctx.Err() == nil {
			f.c.cfg.Logger.Warn("lockless checksum: could not flush the change feed for a waiting retry",
				"error", err)
		}
	})
	return true
}

// close cancels a running drain and waits for it to return.
func (f *feedFlusher) close() {
	f.cancel()
	f.wg.Wait()
}

// retryFlushPoll is how often the dispatcher re-checks the flush count for a
// retry that is past its notBefore but still waiting on a flush. The check is
// a mutex read per feed, so this only bounds how late after a flush the retry
// is picked up.
const retryFlushPoll = 250 * time.Millisecond

// retryDue reports whether e may be retried at now and, if not, how long to
// wait before asking again. See gateOnFlush.
func (c *LocklessChecker) retryDue(e *retryEntry, now time.Time) (bool, time.Duration) {
	if wait := e.notBefore.Sub(now); wait > 0 {
		return false, wait
	}
	if e.flushDeadline.IsZero() || !now.Before(e.flushDeadline) {
		return true, 0
	}
	for i, feed := range c.feeds {
		if _, flushes := feed.FlushResidual(); flushes <= e.flushes[i] {
			return false, min(retryFlushPoll, e.flushDeadline.Sub(now))
		}
	}
	return true, 0
}

// SetThrottler installs pacing before a run. It is called during runner setup,
// because a runner usually opens its throttlers after it builds the checker.
func (c *LocklessChecker) SetThrottler(t throttler.Throttler) {
	c.cfg.Throttler = loadOnlyThrottler(t)
}

// Run verifies the whole table and returns, which is the finite half of the
// Checker contract. A nil result authorizes completion: it means a pass walked
// every chunk and needed no repairs and deferred nothing. Repairs and deferred
// ranges are not verification, so a pass containing either is followed by
// another one (bounded by MaxPasses, after which it gives up with
// ErrVerificationUnresolved).
//
// A failed attempt is retried up to MaxRetries times when a fresh attempt could
// plausibly survive the failure. A checksum is the last thing standing between
// a migration and a cut-over, and a pool of connections killed mid-pass (or any
// other transient infrastructure failure) should not fail the migration
// outright. The verdicts that are *about the data* (IsReproducible) are not
// retried, because repeating the read would reach the same conclusion, and
// neither is ErrVerificationUnresolved, whose attempt already spent the pass
// budget (see locklessRetryable).
func (c *LocklessChecker) Run(ctx context.Context) error {
	var lastErr error
	for attempt := 1; attempt <= c.cfg.MaxRetries; attempt++ {
		// A context that is already cancelled makes every remaining attempt
		// fail identically at the first ctx-aware call. Report the real reason
		// rather than the exhausted-attempts wrapper, keeping a failed repair
		// the previous attempt joined to it.
		if err := ctx.Err(); err != nil {
			if cancelledWithFailure(lastErr) {
				return lastErr
			}
			return err
		}
		if attempt > 1 {
			c.cfg.Logger.Error("lockless checksum failed, retrying",
				"attempt", attempt, "maxRetries", c.cfg.MaxRetries, "error", lastErr)
		}
		err := c.RunUntilClean(ctx)
		if err == nil {
			return nil
		}
		if !locklessRetryable(err) {
			return err
		}
		lastErr = err
	}
	// A cancellation that lands inside the final attempt leaves the loop here
	// rather than at the pre-attempt check above. Report it the way that check
	// does, so a caller can tell a clean shutdown from a verification failure.
	if ctx.Err() != nil {
		if checksumCanceled(lastErr) {
			return ctx.Err()
		}
		if cancelledWithFailure(lastErr) {
			return lastErr
		}
	}
	return fmt.Errorf("%w (%d/%d); last error: %w", ErrAttemptsExhausted, c.cfg.MaxRetries, c.cfg.MaxRetries, lastErr)
}

// cancelledWithFailure reports whether err is a cancellation joined to a
// failure that is not one, such as a repair that failed while the run was
// being cancelled (see run). It is reported as it is: not as a benign
// shutdown, and not as exhausted attempts, because the run was cancelled.
func cancelledWithFailure(err error) bool {
	return errors.Is(err, context.Canceled) && !checksumCanceled(err)
}

// locklessRetryable reports whether a failed attempt is worth repeating inside
// this Run. The verdicts about the data (IsReproducible) are excluded: retrying
// spends the whole table's worth of reads to reach the same answer. So is
// ErrVerificationUnresolved, although it is not reproducible: the attempt has
// already spent MaxPasses re-walking the table, and repeating that straight
// away is unlikely to find it any quieter. A caller can retry it later.
func locklessRetryable(err error) bool {
	return !IsReproducible(err) && !errors.Is(err, ErrVerificationUnresolved)
}

// RunUntilClean is one attempt of Run: it returns as soon as a complete pass
// has no repairs and no deferred ranges, without the whole-run retry loop. It
// joins all workers before returning. Cancellation is an error, never evidence
// of verification.
func (c *LocklessChecker) RunUntilClean(ctx context.Context) error {
	return c.run(ctx, true)
}

// RunContinuous verifies the table in the background for as long as ctx lives,
// which is the continuous half of the Checker contract. It is the same pass
// loop as Run with three differences: there is no pass budget, because the
// point is to keep verifying; nothing is repaired, so a confirmed divergence
// returns ErrPermanentDivergence; and a cancellation is reported as nil,
// because a background verifier being shut down is not a failure. Any error
// it returns should abort a cutover.
//
// Following a finite run, the first continuous pass waits
// LocklessMinPassInterval rather than re-walking the table immediately behind
// the pass that just verified it.
func (c *LocklessChecker) RunContinuous(ctx context.Context) error {
	c.continuous.Store(true)
	return c.run(ctx, false)
}

// ContinuousActive distinguishes a running pass from the interval pacing
// between passes.
func (c *LocklessChecker) ContinuousActive() bool {
	if !c.continuousActive.Load() {
		return false
	}
	return c.Stats().NextPassAt.IsZero()
}

// run drives the pass loop for either mode. untilClean is the finite contract:
// stop at the first pass that needs nothing, and stop with an error once
// MaxPasses passes have failed to produce one.
//
// On cancellation this returns ctx.Err() (typically context.Canceled or
// context.DeadlineExceeded) for a finite run, and nil for a continuous one.
// A permanent failure — a chunk that mismatched twice in a row with the source
// CRC unchanged, in a run that does not repair — returns ErrPermanentDivergence.
// Errors from the chunker walker (chunker.Next failures) are wrapped.
//
// MaxQueueSize is a soft backpressure threshold rather than a hard cap:
// when the retry queue reaches it, the dispatcher stops reading fresh
// chunks from the walker until existing retries drain enough to make
// room. The walker blocks on its send; workers continue draining.
// WalkerStalls in the stats snapshot counts how often this has fired.
func (c *LocklessChecker) run(ctx context.Context, untilClean bool) error {
	continuous := !untilClean
	// Sequential runs each require a complete pass, so never reuse the walker
	// position left by a previous clean, interrupted, or failed one.
	firstRun := !c.hasRun.Swap(true)
	if !firstRun {
		if err := c.chunker.Reset(); err != nil {
			return err
		}
		c.walkResumed.Store(false)
	}
	c.resetRunCounters()
	c.divergence.reset()
	c.repairFailure.reset()
	c.statsMu.Lock()
	c.started = time.Now()
	c.finished = false
	c.elapsed = 0
	c.statsMu.Unlock()
	defer func() {
		c.statsMu.Lock()
		c.elapsed = time.Since(c.started)
		c.finished = true
		c.statsMu.Unlock()
	}()

	sampleCtx, stopSampling := context.WithCancel(ctx)
	var sampler sync.WaitGroup
	sampler.Go(func() { c.sampleRateLoop(sampleCtx) })
	defer func() { stopSampling(); sampler.Wait() }()

	if c.ownsFeedFlush {
		for _, feed := range c.feeds {
			feed.StartPeriodicFlush(ctx, change.DefaultFlushInterval)
			defer feed.StopPeriodicFlush()
		}
	}

	minPassInterval := c.passInterval(continuous)
	if continuous {
		// A continuous run that follows a finite one is re-verifying a table
		// that was just verified, so it waits out the interval before its first
		// pass instead of re-walking back-to-back. A checker whose first run is
		// continuous (cross-server sync) has nothing to wait for.
		if !firstRun {
			c.setPaceWaiting(true)
			waited := waitForChecksum(ctx, minPassInterval)
			c.setPaceWaiting(false)
			if !waited {
				return nil
			}
		}
		c.continuousActive.Store(true)
		defer c.continuousActive.Store(false)
	}

	err := c.runPasses(ctx, untilClean, minPassInterval)
	if untilClean && ctx.Err() != nil && checksumCanceled(err) {
		// The worker that hit a failed repair dropped its result when the run
		// was cancelled. Join the failure to the cancellation: errors.Is still
		// finds context.Canceled, so a caller that checks for a shutdown sees
		// one, but checksumCanceled no longer accepts it as a benign one, and
		// the repair error stays in the chain for the operator.
		if failure := c.repairFailure.get(); failure != nil {
			return errors.Join(failure, err)
		}
	}
	if continuous {
		// A confirmed divergence outranks whatever error won the race to be
		// returned: a worker drops its result on cancellation.
		if divergence := c.divergence.get(); divergence != nil {
			return divergence
		}
		if ctx.Err() != nil && checksumCanceled(err) {
			// Nothing is repaired in continuous mode, so a cancellation leaves
			// the target as verified as it was. Never hide joined errors.
			return nil
		}
	}
	return err
}

// sampleRateLoop feeds the rate with how far the chunker advanced in each
// status.RateSampleInterval, the same sampling the copier does for its ETA.
// The chunker advances only on feedback for a chunk that resolved clean, so
// this is the verification rate.
func (c *LocklessChecker) sampleRateLoop(ctx context.Context) {
	sample := c.newRateSample()
	ticker := time.NewTicker(status.RateSampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.observeRate(&sample)
		}
	}
}

// rateSample is the reading the next rate sample is measured from: the
// chunker's position, the rollover count, and the position the last rollover
// left the previous pass at, all read together under rolloverMu.
type rateSample struct {
	walked           uint64
	rollovers        uint64
	walkedAtRollover uint64
}

func (c *LocklessChecker) newRateSample() rateSample {
	c.rolloverMu.Lock()
	defer c.rolloverMu.Unlock()
	walked, _, _ := c.chunker.Progress()
	return rateSample{walked: walked, rollovers: c.rollovers, walkedAtRollover: c.walkedAtRollover}
}

// resetForPass resets the chunker for the next pass, recording how far the
// previous one walked. The record and the reset happen under one lock, so a
// rate sample sees either neither or both: if it saw the new count with the
// old position, it would count the whole finished pass twice.
func (c *LocklessChecker) resetForPass() error {
	c.rolloverMu.Lock()
	defer c.rolloverMu.Unlock()
	c.walkedAtRollover, _, _ = c.chunker.Progress()
	c.rollovers++
	if err := c.chunker.Reset(); err != nil {
		return err
	}
	c.walkResumed.Store(false)
	return nil
}

// observeRate records how far the walk advanced since prev, and moves prev to
// the current reading. Each pass resets the chunker, so across a reset the
// advance is the rest of the previous pass plus the new pass's walk so far.
// An interval that covered a scheduled wait between passes is not observed:
// the rate measures the checksum while it works, and the wait is not part of
// the current pass, whose rest is what the ETA estimates.
func (c *LocklessChecker) observeRate(prev *rateSample) {
	cur := c.newRateSample()
	var advanced uint64
	if cur.rollovers != prev.rollovers {
		advanced = utils.SubFloor(cur.walkedAtRollover, prev.walked) + cur.walked
	} else {
		advanced = utils.SubFloor(cur.walked, prev.walked)
	}
	*prev = cur
	waited := c.paceWaited.Swap(false)
	if c.paceWaiting.Load() || waited {
		return
	}
	c.rate.Observe(advanced)
}

// setPaceWaiting marks the start or end of a scheduled wait between passes.
// Both edges mark the current sample interval as covering a wait: a wait
// longer than one interval has already had its earlier marks consumed by the
// time it ends, and the interval it ends in is still partly idle.
func (c *LocklessChecker) setPaceWaiting(waiting bool) {
	c.paceWaiting.Store(waiting)
	c.paceWaited.Store(true)
}

// passInterval is how long the pass loop waits between passes. Each mode has
// the interval that suits it: the continuous gate uses LocklessMinPassInterval,
// and the finite gate uses RetryDelay. Tests override both with the unexported
// CheckerConfig.minPassInterval. The finite gate re-walks only to re-verify what the previous pass
// repaired or deferred, and something is waiting on the answer (the cut-over),
// so pacing it in minutes would stall a migration that is otherwise ready.
// RetryDelay is short (DefaultLocklessRetryDelay), and that is enough here:
// waiting for the target to catch up happens inside a pass, where each retry
// is gated on a feed flush (see gateOnFlush), and a repair is re-verifiable as
// soon as it returns. This wait only paces the re-walk itself.
func (c *LocklessChecker) passInterval(continuous bool) time.Duration {
	if c.cfg.minPassInterval != 0 {
		return c.cfg.minPassInterval
	}
	if continuous {
		return LocklessMinPassInterval
	}
	return c.cfg.RetryDelay
}

// recordRepairFailure latches a failed repair, unless the repair failed only
// because the run was cancelled.
func (c *LocklessChecker) recordRepairFailure(err error) {
	if !checksumCanceled(err) {
		c.repairFailure.set(err)
	}
}

// resetRunCounters clears the counters a run owns. Sequential runs each start
// from nothing, so a retried attempt does not inherit the counts of the attempt
// that failed. The first-clean-pass signal is deliberately not reset: it
// records something that happened to this table, not to one run, and a caller
// may already be waiting on the channel.
func (c *LocklessChecker) resetRunCounters() {
	c.passesCompleted.Store(0)
	c.currentPass.Store(0)
	c.mismatchesDetected.Store(0)
	c.permanentFailures.Store(0)
	c.walkerStalls.Store(0)
	c.retryQueueDepth.Store(0)
	c.hotChunkCount.Store(0)
}

func (c *LocklessChecker) runPasses(ctx context.Context, untilClean bool, minPassInterval time.Duration) error {
	// Workers and dispatcher communicate through these channels; both are
	// buffered to Concurrency so the dispatcher's send/recv loop doesn't
	// stall on small lock-step delays.
	workers := c.cfg.Concurrency
	if c.cfg.Autoscale.Enabled {
		workers = max(workers, c.cfg.Autoscale.MaxThreads)
	}
	limiter := autoscale.NewLimiter(c.cfg.Concurrency)
	workCh := make(chan *workItem, workers)
	resultCh := make(chan *workResult, workers)

	// Cancellable sub-context so worker goroutines can be torn down on
	// Run return without depending on the parent ctx being cancelled.
	workerCtx, workerCancel := context.WithCancel(ctx)

	var workerWG sync.WaitGroup
	for range workers {
		workerWG.Go(func() { c.worker(workerCtx, workCh, resultCh, limiter) })
	}
	// Shutdown order matters on early error returns (ErrPermanentDivergence,
	// walker error): a worker that has just produced a result may be
	// blocked on `case resultCh <- res:` because the dispatcher returned
	// without draining. Closing workCh alone doesn't wake it — it's not
	// in the workCh recv arm. Wait() would then hang until the parent
	// ctx happens to cancel. Cancel workerCtx first so workers' inner
	// select's `<-ctx.Done()` arm fires; close workCh too for workers
	// idle on the recv arm; then Wait. (A queue-cap overflow no longer
	// short-circuits Run — back-pressure pauses the walker instead — so
	// this teardown path only runs on the two real error categories
	// above and on parent ctx cancellation.)
	defer func() {
		workerCancel()
		close(workCh)
		workerWG.Wait()
	}()

	if c.cfg.Autoscale.Enabled {
		var backlog func() (int, int)
		if len(c.feeds) != 0 {
			backlog = c.flushResidual
		}
		workerWG.Go(func() {
			newChecksumScaler(c.cfg.Throttler, limiter, backlog, c.cfg.Concurrency, workers, c.cfg.Logger, c.cfg.MetricsSink).run(workerCtx)
		})
	}

	var lastPassStart time.Time
	// everyPassRepaired stays true while each completed pass has needed at
	// least one repair. If the pass budget runs out after more than one pass
	// with it still true, every pass after a repair found differences again,
	// which is what ErrDifferencesExhausted means.
	everyPassRepaired := true
	for passNum := uint64(1); ; passNum++ {
		if passNum > 1 {
			// Pace passes: wait until passInterval has elapsed since the
			// previous pass STARTED (a pass that already ran longer incurs no
			// extra wait). The first pass is never delayed.
			if wait := minPassInterval - time.Since(lastPassStart); wait > 0 {
				c.cfg.Logger.Debug("lockless checksum waiting before next pass",
					"pass_number", passNum, "wait", wait.Round(time.Second).String())
				c.statsMu.Lock()
				c.nextPassAt = lastPassStart.Add(minPassInterval)
				c.statsMu.Unlock()
				c.setPaceWaiting(true)
				timer := time.NewTimer(wait)
				select {
				case <-ctx.Done():
					timer.Stop()
					c.setPaceWaiting(false)
					c.statsMu.Lock()
					c.nextPassAt = time.Time{}
					c.statsMu.Unlock()
					return ctx.Err()
				case <-timer.C:
				}
				c.setPaceWaiting(false)
				c.statsMu.Lock()
				c.nextPassAt = time.Time{}
				c.statsMu.Unlock()
			}
			// Note that this discards the resume evidence published so far:
			// ResumeWatermark reports the current walk's verified prefix, and
			// the new pass has not verified anything yet. That is deliberate —
			// see ResumeWatermark.
			if err := c.resetForPass(); err != nil {
				return fmt.Errorf("reset chunker for pass %d: %w", passNum, err)
			}
		}
		c.scanComplete.Store(false)
		c.currentPass.Store(passNum)
		c.chunksThisPass.Store(0)
		c.hotChunksSplitThisPass.Store(0)
		c.splitAttempts.Store(0)
		c.hotSplitsDenied.Store(0)
		c.splitBudgetLogged.Store(false)
		c.chunksPassedThisPass.Store(0)
		c.mismatchesThisPass.Store(0)
		c.passedFirstAttemptThisPass.Store(0)
		c.passedSecondAttemptThisPass.Store(0)
		c.passedUnder5AttemptsThisPass.Store(0)
		c.passedUnder10AttemptsThisPass.Store(0)
		c.recopiesThisPass.Store(0)
		c.hotChunksDeferredThisPass.Store(0)
		c.hotChunksSettledThisPass.Store(0)
		c.drainBudgetSpent.Store(false)
		c.inFlight.Store(0)

		// Debug-level so production logs aren't swamped on a many-pass
		// steady state — the pass-complete line at Info is the summary
		// most operators want.
		c.cfg.Logger.Debug("lockless checksum pass starting", "pass_number", passNum)
		passStart := time.Now()
		lastPassStart = passStart
		c.statsMu.Lock()
		c.passStartedAt = passStart
		c.passRowsVerified = 0
		c.passChunksByRows = 0
		c.passTables = make(map[string]*TablePassSummary)
		c.statsMu.Unlock()

		if err := c.runOnePass(ctx, workCh, resultCh); err != nil {
			return err
		}

		c.passesCompleted.Add(1)
		// A pass is "clean" — and eligible to fire FirstCleanPass — only if
		// it contained zero recopies. A recopy is a repair, not a
		// verification: the rewritten rows were never observed equal, and
		// the recopy itself can race the live replication feed (its source
		// SELECT can include a row whose concurrent delete the feed has
		// already applied to the target, re-inserting an orphan that no
		// future binlog event will remove). The repaired chunk's range is
		// re-read by the next pass's fresh walk, so the signal fires only
		// once a full pass needs no repairs at all.
		recopies := c.recopiesThisPass.Load()
		deferredHot := c.hotChunksDeferredThisPass.Load()
		summary := c.recordCompletedPass(passNum, passStart, recopies == 0 && deferredHot == 0)
		if summary.Clean {
			c.signalFirstCleanPass()
		}
		if recopies == 0 {
			everyPassRepaired = false
		}
		if recopies > 0 {
			c.cfg.Logger.Info("lockless checksum: pass contained recopies; repaired chunks will be re-verified next pass",
				"pass_number", passNum,
				"recopies", recopies,
			)
		}
		if deferredHot > 0 {
			c.cfg.Logger.Info("lockless checksum: pass contained continuously changing chunks; they will be retried next pass",
				"pass_number", passNum,
				"hot_chunks_deferred", deferredHot,
			)
		}
		c.cfg.Logger.Info("lockless checksum pass complete",
			"pass_number", passNum,
			"total_chunks", c.chunksThisPass.Load(),
			"first_attempt", c.passedFirstAttemptThisPass.Load(),
			"second_attempt", c.passedSecondAttemptThisPass.Load(),
			"under_5_attempts", c.passedUnder5AttemptsThisPass.Load(),
			"under_10_attempts", c.passedUnder10AttemptsThisPass.Load(),
			"recopies", c.recopiesThisPass.Load(),
			"hot_chunks_deferred", deferredHot,
			"hot_chunks_settled", c.hotChunksSettledThisPass.Load(),
			"hot_chunks_split", c.hotChunksSplitThisPass.Load(),
			"hot_splits_denied", c.hotSplitsDenied.Load(),
			"rows_verified", summary.RowsVerified,
			"clean", summary.Clean,
			"resumed", summary.Resumed,
			"sequence", summary.Sequence,
			"duration", summary.Duration().Round(time.Millisecond).String(),
		)
		if untilClean && recopies == 0 && deferredHot == 0 {
			return ctx.Err()
		}
		// Bound the finite gate. Without this a range that never converges —
		// a hot range that could not be settled against the change stream —
		// keeps the caller in a full-table re-walk loop with no error and no
		// end, which reads to an operator as a migration that has simply
		// stopped making progress.
		if untilClean && c.cfg.MaxPasses > 0 && passNum >= uint64(c.cfg.MaxPasses) {
			if everyPassRepaired && passNum > 1 {
				// Every pass found differences and repaired them, and the next
				// pass found differences again: the repairs cannot close the
				// divergence (a lossy ALTER, such as a UNIQUE index added to
				// non-unique data). Wrap ErrDifferencesExhausted too, so a
				// caller deciding whether to retry sees that it should not
				// (IsReproducible).
				return fmt.Errorf("%w: %w: %d passes, each repaired at least one range, last had %d repaired and %d unresolved range(s). %s",
					ErrVerificationUnresolved, ErrDifferencesExhausted, passNum, recopies, deferredHot, differencesExhaustedGuidance)
			}
			return fmt.Errorf("%w: %d passes, last had %d repaired and %d unresolved range(s)",
				ErrVerificationUnresolved, passNum, recopies, deferredHot)
		}
	}
}

// runOnePass walks the chunker once and drains the retry queue, returning
// nil only when both are exhausted (a clean pass). Returns ctx.Err() on
// cancellation or ErrPermanentDivergence on real drift. There is no
// queue-overflow return — when queue.Len() reaches MaxQueueSize the
// dispatcher disables the walker-receive arm so the walker blocks on
// its send, applying soft back-pressure rather than aborting the pass.
//
// The dispatcher uses a peek-then-commit pattern: it picks an emit
// candidate (a staged fresh item, or a due retry head) and lets the outer
// select arbitrate. The candidate is only mutated/popped on the arm that
// actually fires, so there's no restore-on-miss bookkeeping. Walker output
// is buffered through a single pendingFresh slot so chunker.Next() can run
// in its own goroutine without ever forcing the dispatcher into a blocking
// send inside another select arm — which would deadlock against workers
// blocked sending into resultCh.
func (c *LocklessChecker) runOnePass(ctx context.Context, workCh chan<- *workItem, resultCh <-chan *workResult) error {
	walkCh := make(chan *workItem)
	walkErrCh := make(chan error, 1)
	walkerCtx, walkerCancel := context.WithCancel(ctx)
	defer walkerCancel()
	go c.runWalker(walkerCtx, walkCh, walkErrCh)

	// The dispatcher starts one drain per gate, when the retry at the head of
	// the queue is due except for the flush it is gated on (see gateOnFlush).
	flusher := newFeedFlusher(ctx, c)
	defer flusher.close()

	queue := list.New() // FIFO of *retryEntry
	inFlight := 0
	walkerDone := false
	var pendingFresh *workItem // single-slot prefetch from walkCh
	// walkerStallActive tracks the edge into "queue full, walker stalled" so
	// we bump walkerStalls exactly once per stall episode (not on every
	// iteration we stay stalled).
	walkerStallActive := false

	// enqueueRetry never refuses a retry — back-pressure is applied on the
	// walker-receive side (walkRecv below), so once a result is in hand we
	// always carry the retry through. If the queue is briefly over
	// MaxQueueSize because a result came back during a stall, we'd rather
	// process the existing retry and re-stall the walker than drop the
	// chunk's divergence info.
	enqueueRetry := func(e *retryEntry) {
		if e.fresh {
			// A fresh entry is a first read (a split child), not a retry, so
			// it has nothing to wait for. Queue it ahead of the retries, which
			// may be waiting on a flush, rather than behind them.
			queue.PushFront(e)
		} else {
			c.gateOnFlush(e)
			queue.PushBack(e)
		}
		c.retryQueueDepth.Store(int64(queue.Len()))
		if e.consecutiveSrcChanged >= 2 {
			c.hotChunkCount.Add(1)
		}
	}

	// dueTimer wakes the dispatcher when the retry at the head of the queue
	// comes due. It is re-armed each iteration that waits on it; since Go
	// 1.23 a Reset or Stop discards any value from an earlier firing.
	dueTimer := time.NewTimer(time.Hour)
	dueTimer.Stop()
	defer dueTimer.Stop()

	for {
		// Termination: walker exhausted, retry queue empty, no in-flight items.
		if walkerDone && queue.Len() == 0 && inFlight == 0 && pendingFresh == nil {
			return nil
		}

		// Pick an emit candidate WITHOUT mutating queue/pendingFresh yet. The
		// arm that fires below commits the change.
		var emit *workItem
		emitFresh := false
		var dueHead *retryEntry
		var headWait time.Duration
		switch {
		case pendingFresh != nil:
			emit = pendingFresh
			emitFresh = true
		default:
			// Peek the retry queue head; emit if it's due. Only the head is
			// examined: entries are queued in order of both notBefore and
			// flush count, so nothing behind it is due any sooner. (Fresh
			// entries are ungated and go to the front.)
			if front := queue.Front(); front != nil {
				e := front.Value.(*retryEntry)
				now := time.Now()
				var due bool
				due, headWait = c.retryDue(e, now)
				if !due && !now.Before(e.notBefore) && !e.flushRequested {
					// Past RetryDelay, so only the flush gate holds it. A drain
					// already running may have started before this gate, so it
					// is not enough to release it: ask again on the next poll.
					e.flushRequested = flusher.request()
				}
				if due {
					dueHead = e
					emit = &workItem{
						chunk:                 e.chunk,
						snapshot:              e.snapshot,
						isRetry:               !e.fresh,
						splitDepth:            e.splitDepth,
						splitBudget:           e.splitBudget,
						point:                 e.point,
						originalSrc:           e.originalSrc,
						consecutiveSrcChanged: e.consecutiveSrcChanged,
						attempts:              e.attempts,
						readDuration:          e.readDuration,
						readRows:              e.readRows,
					}
				}
			}
		}

		// Compute timer for the queue head if it's not yet due. Armed even
		// during walking so a retry that comes due mid-pass is picked up
		// promptly (otherwise the dispatcher would block on walkCh/resultCh
		// until something else wakes it).
		var dueCh <-chan time.Time
		if emit == nil && queue.Front() != nil {
			dueTimer.Reset(headWait)
			dueCh = dueTimer.C
		} else {
			dueTimer.Stop()
		}

		// walkRecv is enabled only when we don't already have a staged
		// fresh item — keeps the walker pacing one-ahead of the dispatcher.
		// It is also disabled when the retry queue has hit MaxQueueSize:
		// that's the back-pressure path that pauses fresh chunk intake
		// until workers drain existing retries (the walker blocks on its
		// own send, so this naturally yields). Each transition into the
		// stalled state bumps WalkerStalls so operators can see pressure.
		var walkRecv <-chan *workItem
		stalled := queue.Len() >= c.cfg.MaxQueueSize
		if pendingFresh == nil && !walkerDone && !stalled {
			walkRecv = walkCh
		}
		if stalled && !walkerStallActive {
			c.walkerStalls.Add(1)
			c.cfg.Logger.Warn("lockless checksum: stalling walker; retry queue at MaxQueueSize",
				"queue_depth", queue.Len(),
				"max_queue_size", c.cfg.MaxQueueSize,
			)
		}
		walkerStallActive = stalled

		// Only enable the send arm if we have something to send.
		var emitTarget chan<- *workItem
		if emit != nil {
			emitTarget = workCh
		}

		select {
		case <-ctx.Done():
			return ctx.Err()

		case emitTarget <- emit:
			if emitFresh {
				// Commit the fresh emit: clear the slot and count it for
				// this pass. The worker itself times its read for Feedback;
				// we do not mutate emit after the send (the worker has
				// already received it, so any post-send write would race).
				c.chunksThisPass.Add(1)
				pendingFresh = nil
			} else {
				// Commit the retry emit: remove from queue head and adjust
				// hot-chunk counter if applicable.
				if dueHead.fresh {
					c.chunksThisPass.Add(1)
				}
				queue.Remove(queue.Front())
				c.retryQueueDepth.Store(int64(queue.Len()))
				if dueHead.consecutiveSrcChanged >= 2 {
					c.hotChunkCount.Add(-1)
				}
			}
			inFlight++
			c.inFlight.Store(int64(inFlight))

		case item, ok := <-walkRecv:
			if !ok {
				walkerDone = true
				// Walker closes walkCh on both clean exit and error. Only
				// on error does it populate walkErrCh first.
				select {
				case err := <-walkErrCh:
					if err != nil {
						return err
					}
				default:
				}
				// The walker also closes walkCh, without an error, when ctx
				// ends. That walk stopped part way, so the pass must not be
				// able to reach the termination check above and complete: a
				// partial pass with nothing recopied would read as clean and
				// fire FirstCleanPass.
				if err := ctx.Err(); err != nil {
					return err
				}
				c.scanComplete.Store(true)
				continue
			}
			pendingFresh = item

		case res := <-resultCh:
			inFlight--
			c.inFlight.Store(int64(inFlight))
			if err := c.handleResult(res, enqueueRetry); err != nil {
				return err
			}

		case <-dueCh:
			// Re-evaluate; the head is now due and will be picked on the
			// next iteration's emit-candidate selection.
		}
	}
}

// runWalker pulls chunks from the chunker and sends them as fresh workItems
// to walkCh. It closes walkCh when the chunker is exhausted; on error it
// sends to walkErrCh first, then closes walkCh.
func (c *LocklessChecker) runWalker(ctx context.Context, walkCh chan<- *workItem, walkErrCh chan<- error) {
	defer close(walkCh)
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		if c.chunker.IsRead() {
			return
		}
		chunk, err := c.chunker.Next()
		if err != nil {
			if errors.Is(err, table.ErrTableIsRead) {
				return
			}
			walkErrCh <- fmt.Errorf("chunker.Next: %w", err)
			return
		}
		select {
		case <-ctx.Done():
			return
		case walkCh <- &workItem{chunk: chunk, isRetry: false}:
		}
	}
}

// worker reads workItems and produces workResults. It exits on workCh close
// or ctx cancellation.
func (c *LocklessChecker) worker(
	ctx context.Context,
	workCh <-chan *workItem,
	resultCh chan<- *workResult,
	limiter *autoscale.Limiter,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case item, ok := <-workCh:
			if !ok {
				return
			}
			if err := limiter.Acquire(ctx); err != nil {
				return
			}
			if c.cfg.Throttler != nil {
				c.cfg.Throttler.BlockWait(ctx)
			}
			if ctx.Err() != nil {
				limiter.Release()
				return
			}
			res := c.executeWork(ctx, item)
			limiter.Release()
			select {
			case <-ctx.Done():
				return
			case resultCh <- res:
			}
		}
	}
}

// trySplitHot starts after two successive source changes, then immediately
// subdivides oversized descendants using their newly observed row counts.
// Splits are bounded independently of retries, so resetting child evidence cannot make a pass
// unbounded. A failed split keeps the normal retry/deferral policy; splitting
// is optional and never grants verification. Parent cancellation still aborts.
func (c *LocklessChecker) trySplitHot(ctx context.Context, res *workResult) bool {
	item := res.item
	if item.point || res.newSrc.count <= 1 || item.splitDepth >= hotSplitDepthLimit {
		return false
	}
	// Descendants already belong to a proven-hot range. Do not make each
	// level wait through another pair of hotness retries. Small descendants
	// use ordinary retries or the opt-in per-row snapshot drain; neither size
	// nor ancestry can make a range pass.
	if item.splitDepth > 0 {
		if res.newSrc.count <= hotSplitTargetRows {
			return false
		}
	} else if item.consecutiveSrcChanged < 1 {
		return false
	}
	if item.splitBudget == nil {
		item.splitBudget = &atomic.Uint64{}
	}
	// A lagging or divergent lineage must not spend the whole pass budget.
	// Charge failed attempts too; siblings share this counter across workers.
	if item.splitBudget.Add(1) > hotSplitRootLimit {
		return false
	}
	if attempts := c.splitAttempts.Add(1); attempts > c.splitPassLimit {
		c.hotSplitsDenied.Add(1)
		if c.splitBudgetLogged.CompareAndSwap(false, true) {
			c.cfg.Logger.Warn(splitLimitWarning,
				"pass_number", c.currentPass.Load(),
				"split_limit", c.splitPassLimit,
				"roots_at_full_allowance", c.splitPassLimit/hotSplitRootLimit,
			)
		}
		return false
	}
	res.children, res.err = c.splitChunk(ctx, item.chunk, res.newSrc.count)
	if res.err != nil {
		if ctx.Err() != nil {
			res.err = ctx.Err()
			return true
		}
		c.cfg.Logger.Warn("lockless checksum: split failed; retaining bounded retries", "error", res.err)
		res.children, res.err = nil, nil
		return false
	}
	return len(res.children) != 0
}

// tryHotSnapshot is reached only after aggregate reads establish a changing
// range and splitting declines it. Oversized ranges retain ordinary retries.
func (c *LocklessChecker) tryHotSnapshot(ctx context.Context, res *workResult) bool {
	if res.newSrc.count > hotSplitTargetRows || res.newTgt.count > hotSplitTargetRows {
		return false
	}
	if res.item.splitDepth == 0 && res.item.consecutiveSrcChanged < 1 {
		return false
	}
	snapshot, err := c.snapshotChunk(ctx, res.item.chunk)
	if err != nil {
		res.err = fmt.Errorf("capture hot range snapshot: %w", err)
		return true
	}
	if snapshot == nil {
		return false
	}
	c.cfg.Logger.Info("lockless checksum: draining hot range snapshot", "chunk", res.item.chunk.String(), "rows", len(snapshot.pending))
	c.checkHotSnapshot(ctx, res, snapshot)
	return true
}

func (c *LocklessChecker) checkHotSnapshot(ctx context.Context, res *workResult, snapshot *hotSnapshot) {
	res.snapshot = snapshot
	res.passed, res.err = snapshot.check(ctx)
	if res.err != nil {
		res.err = fmt.Errorf("verify hot range snapshot: %w", res.err)
		return
	}
	if res.passed {
		c.cfg.Logger.Info("lockless checksum: hot range snapshot verified", "chunk", res.item.chunk.String(), "attempts", snapshot.attempts)
		return
	}
	if snapshot.attempts < c.cfg.MaxHotAttempts {
		c.cfg.Logger.Debug("lockless checksum: hot range snapshot pending", "chunk", res.item.chunk.String(), "rows_remaining", len(snapshot.pending), "attempts", snapshot.attempts)
		return
	}

	// Waiting has not worked: this range has had its whole attempt budget and
	// its source is still moving. Before giving up on it for the pass, try to
	// settle each outstanding row against the change stream's own image of it —
	// see lockless_settle.go for why that verdict is trustworthy where a poll's
	// is not.
	c.noteUnparkableFeeds()
	verdict, err := newRowSettler(c.sourceDBs, c.feeds, c.cfg.Logger).settle(ctx, snapshot)
	if err != nil {
		res.err = fmt.Errorf("settle hot range: %w", err)
		return
	}
	switch verdict {
	case settleClean:
		snapshot.settled = true
		clear(snapshot.pending)
		res.passed = true
		c.hotChunksSettledThisPass.Add(1)
		c.cfg.Logger.Info("lockless checksum: hot range settled clean against the change stream",
			"chunk", res.item.chunk.String(), "attempts", snapshot.attempts)
	case settleDiverged:
		// The stream delivered that row's image and the flush applied it, so
		// this is not apply lag and not a read race. Hand it to the ordinary
		// divergence path,
		// which repairs it or reports it according to the configured policy.
		snapshot.settled = true
		c.hotChunksSettledThisPass.Add(1)
		c.cfg.Logger.Warn("lockless checksum: hot range diverged against the change stream",
			"chunk", res.item.chunk.String(), "rows_remaining", len(snapshot.pending), "attempts", snapshot.attempts)
		c.resolveSettledDivergence(ctx, res)
	case settleUnavailable:
		passed, err := c.checkHotSnapshotAfterDrain(ctx, snapshot)
		if err != nil {
			res.err = fmt.Errorf("verify hot range snapshot after draining the feed: %w", err)
			return
		}
		if passed {
			res.passed = true
			c.cfg.Logger.Info("lockless checksum: hot range snapshot verified after draining the feed",
				"chunk", res.item.chunk.String(), "attempts", snapshot.attempts)
			return
		}
		res.deferHot = true
		c.cfg.Logger.Info("lockless checksum: hot range could not be settled; deferring to the next pass",
			"chunk", res.item.chunk.String(), "rows_remaining", len(snapshot.pending), "attempts", snapshot.attempts)
	}
}

// hotSnapshotDrainBudget bounds checkHotSnapshotAfterDrain's drain, including
// any wait for another drain of the same feed to finish. It is separate from
// settleBudget because a full drain waits for the feed's reader to reach the
// source's current position, which takes as long as the feed lags — seconds
// for a local binlog reader, longer for a remote stream. The first drain in a
// pass to run out of it stops the rest of the pass from draining (see
// drainBudgetSpent), so this is also the most the step adds to a pass.
const hotSnapshotDrainBudget = 2 * time.Minute

// checkHotSnapshotAfterDrain is a hot range's last chance before it is
// deferred: drain every feed in full, then check the snapshot once more.
//
// Settling verifies a row only when its next change arrives within
// settleRowBudget, and gives up on the range at the first row that stays
// quiet. A row that has gone quiet is exactly the one an ordinary read can
// verify: the last failed check refreshed its source image (see
// hotSnapshot.refresh), and a full drain carries the target to at least the
// source position that image was read at. If the row has not changed since, the
// target now holds that image. If it has, the check fails and the range is
// deferred, as it was before this step existed.
//
// The drain is not part of the settle budget, and failing to drain within
// drainBudget is not an error: the range defers, and so does every later range
// of the pass that reaches this step, without draining (see drainBudgetSpent).
// A drain that fails for another reason also defers the range, and is logged
// at warn because a feed that is broken rather than slow is otherwise
// invisible. A cancelled run is still an error.
func (c *LocklessChecker) checkHotSnapshotAfterDrain(ctx context.Context, snapshot *hotSnapshot) (bool, error) {
	if len(c.feeds) == 0 || len(snapshot.pending) == 0 || c.drainBudgetSpent.Load() {
		return false, nil
	}
	drainCtx, cancel := context.WithTimeout(ctx, c.drainBudget)
	defer cancel()
	if err := c.flushFeeds(drainCtx); err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if errors.Is(drainCtx.Err(), context.DeadlineExceeded) {
			if c.drainBudgetSpent.CompareAndSwap(false, true) {
				c.cfg.Logger.Info("lockless checksum: the feed did not drain within its budget; the rest of this pass defers hot ranges without draining",
					"chunk", snapshot.chunk.String(), "pass_number", c.currentPass.Load(), "drain_budget", c.drainBudget)
			}
			return false, nil
		}
		c.cfg.Logger.Warn("lockless checksum: could not drain the feed before deferring a hot range",
			"chunk", snapshot.chunk.String(), "error", err)
		return false, nil
	}
	return snapshot.check(ctx)
}

// noteUnparkableFeeds logs, at info and once per checker, each feed that is not
// a change.ParkableSource. Settling a hot row needs the feed to park, so every
// hot range on such a feed defers on every pass, and the per-range "could not
// be settled" line is the same one a row that merely went quiet produces. This
// is the line that says retrying cannot help. It runs at the first escalation
// rather than at construction so a run with no hot range does not mention it.
func (c *LocklessChecker) noteUnparkableFeeds() {
	c.unparkableNoted.Do(func() {
		for i, feed := range c.feeds {
			if feed == nil {
				continue
			}
			if _, ok := feed.(change.ParkableSource); !ok {
				// reflect.TypeOf, not fmt.Sprintf("%T", feed): the feed holds the
				// replication password, and passing the value itself to a format
				// call is one edit away from logging it.
				c.cfg.Logger.Info("lockless checksum: change feed cannot park, so its hot ranges will defer on every pass",
					"source", i, "feed_type", reflect.TypeOf(feed).String())
			}
		}
	})
}

// resolveSettledDivergence applies the configured divergence policy to a range
// that settling proved wrong. It is deliberately the same policy the aggregate
// path uses (executeWork's stable-divergence branch): a settled verdict is a
// better-evidenced divergence, not a different kind of one, so it must not
// answer to a different rule. The difference is only that there is nothing left
// to drain first — settling already flushed the stream through the event it
// compared against.
func (c *LocklessChecker) resolveSettledDivergence(ctx context.Context, res *workResult) {
	chunk := res.item.chunk
	c.confirmedDifferences.Add(1) // before any repair
	recopier := c.repairer()
	if recopier == nil {
		res.permanentEvidence = fmt.Sprintf("settled against the change stream after %d attempts, %d rows still outstanding; see the logged row differences",
			res.snapshot.attempts, len(res.snapshot.pending))
		c.reportPermanent(res)
		c.logRowDifferences(ctx, chunk, nil, "hot chunk has diverged")
		return
	}
	c.logRowDifferences(ctx, chunk, nil, "recopying diverged hot chunk")
	if err := recopier.Recopy(ctx, chunk); err != nil {
		res.err = fmt.Errorf("recopy hot chunk %s: %w", chunk.String(), err)
		c.recordRepairFailure(res.err)
		return
	}
	res.passed = true
	res.recopied = true
}

// executeWork runs the source+target read for a single workItem and applies
// the pass criterion, returning a result that the dispatcher can act on
// without re-reading state.
func (c *LocklessChecker) executeWork(ctx context.Context, item *workItem) *workResult {
	res := &workResult{item: item}
	if item.snapshot != nil {
		c.checkHotSnapshot(ctx, res, item.snapshot)
		return res
	}

	start := time.Now()
	srcCRC, tgtCRC, srcCount, tgtCount, err := c.readChunk(ctx, item.chunk)
	if err != nil {
		res.err = fmt.Errorf("read chunk %s: %w", item.chunk.String(), err)
		return res
	}
	newSrc := chunkSig{crc: srcCRC, count: srcCount}
	newTgt := chunkSig{crc: tgtCRC, count: tgtCount}
	res.newSrc = newSrc
	res.newTgt = newTgt
	// Time is measured by the worker (not the dispatcher) so we time the actual
	// read, not the queue wait. The dispatcher decides what to do with it: only
	// the fresh-walk read of a walked chunk feeds the chunker, and only once
	// that chunk has resolved (see feedbackResolved).
	res.readDuration = time.Since(start)

	// Compare the full signatures (CRC AND row count), not the CRC alone.
	// A row-count mismatch is treated identically to a checksum mismatch:
	// it flows through the same retry/recopy machinery below.
	if newSrc == newTgt {
		res.passed = true
		return res
	}

	// Mismatch. Branch on whether this is the initial read or a retry.
	if !item.isRetry {
		if item.splitDepth > 0 && c.trySplitHot(ctx, res) {
			return res
		}
		// Will be enqueued as a new retry by the dispatcher.
		return res
	}

	// Retry: apply the pass criterion of pkg-doc step 2, comparing whole
	// signatures. The target passes if it has caught up to any witnessed
	// source signature (the original one, or the current one).
	if newTgt == item.originalSrc || newTgt == newSrc {
		// Target has caught up to a witnessed source version.
		res.passed = true
		return res
	}
	if newSrc != item.originalSrc {
		// Hot chunk — source kept changing. Re-enqueued with new state by
		// the dispatcher until the bounded attempt limit. At that point defer
		// it to the next pass without claiming it verified; a small number of
		// permanently hot chunks must not hold one pass open forever.
		if c.trySplitHot(ctx, res) {
			return res
		}
		if c.tryHotSnapshot(ctx, res) {
			return res
		}
		if item.attempts+1 >= c.cfg.MaxHotAttempts {
			res.deferHot = true
		}
		return res
	}

	// Source unchanged, target still wrong → stable divergence.
	//
	// Before acting on it, drain the change feed and re-read the chunk. A target
	// that is merely behind on applying buffered changes (apply lag) would
	// otherwise be misclassified — as a divergence that aborts the cutover, even
	// though the cutover's own FlushUnderTableLock reconciles exactly that lag
	// moments later, or as one that costs a needless recopy. Draining here
	// performs the same reconciliation before we judge, so only a mismatch that
	// survives a full drain (with the source still unchanged) is acted on at
	// all. The feed is advisory and may be nil for library callers; with nothing
	// to drain, the mismatch is taken at face value.
	if len(c.feeds) != 0 {
		if flushErr := c.flushFeeds(ctx); flushErr != nil {
			res.err = fmt.Errorf("drain change feed before divergence verdict for chunk %s: %w", item.chunk.String(), flushErr)
			return res
		}
		srcCRC, tgtCRC, srcCount, tgtCount, err = c.readChunk(ctx, item.chunk)
		if err != nil {
			res.err = fmt.Errorf("re-read chunk %s after feed drain: %w", item.chunk.String(), err)
			return res
		}
		newSrc = chunkSig{crc: srcCRC, count: srcCount}
		newTgt = chunkSig{crc: tgtCRC, count: tgtCount}
		res.newSrc = newSrc
		res.newTgt = newTgt
		if newTgt == newSrc || newTgt == item.originalSrc {
			// The target caught up once the feed drained: this was apply lag,
			// not divergence. Counts as a normal verified pass (not a recopy).
			res.passed = true
			return res
		}
		if newSrc != item.originalSrc {
			// Apply the same hot-chunk bound as the pre-drain comparison:
			// changes observed only during Flush must not bypass the limit.
			if c.trySplitHot(ctx, res) {
				return res
			}
			if c.tryHotSnapshot(ctx, res) {
				return res
			}
			res.deferHot = item.attempts+1 >= c.cfg.MaxHotAttempts
			return res
		}
		// Source still unchanged and target still wrong after a full drain →
		// genuine divergence. Fall through.
	}

	// Confirmed stable divergence. Run self-heals by recopying the chunk;
	// RunContinuous surfaces ErrPermanentDivergence so the caller aborts
	// rather than rewriting rows while a cutover may be imminent. Counted
	// before the repair, so a rewritten range is never reported as clean.
	c.confirmedDifferences.Add(1)
	if recopier := c.repairer(); recopier != nil {
		c.logRowDifferences(ctx, item.chunk, &newSrc, "recopying diverged chunk")
		if err := recopier.Recopy(ctx, item.chunk); err != nil {
			res.err = fmt.Errorf("recopy chunk %s: %w", item.chunk.String(), err)
			c.recordRepairFailure(res.err)
			return res
		}
		// The Recopier already logs the user-facing "chunk recopied" line
		// (with row count + elapsed). Add a Debug companion with the CRC +
		// count + attempt context that the recopier doesn't see.
		c.cfg.Logger.Debug("lockless checksum: recopy completed",
			"chunk", item.chunk.String(),
			"sourceCRC", newSrc.crc,
			"targetCRC", newTgt.crc,
			"sourceCount", newSrc.count,
			"targetCount", newTgt.count,
			"attempts_before_recopy", item.attempts+1,
		)
		res.passed = true
		res.recopied = true
		return res
	}

	c.reportPermanent(res)
	c.logRowDifferences(ctx, item.chunk, &newSrc, "chunk has diverged")
	return res
}

// reportPermanent records a divergence that will not be repaired, in the
// worker that confirmed it: it marks the result, counts and logs it, and
// latches it. Doing all of it here rather than in handleResult means a result
// the worker drops on cancellation is still counted, logged and reported.
func (c *LocklessChecker) reportPermanent(res *workResult) {
	res.permanent = true
	c.permanentFailures.Add(1)
	if res.permanentEvidence != "" {
		c.cfg.Logger.Error("lockless checksum: permanent divergence",
			"chunk", res.item.chunk.String(),
			"evidence", res.permanentEvidence,
		)
	} else {
		c.cfg.Logger.Error("lockless checksum: permanent divergence",
			"chunk", res.item.chunk.String(),
			"sourceCRC", res.newSrc.crc,
			"targetCRC", res.newTgt.crc,
			"sourceCount", res.newSrc.count,
			"targetCount", res.newTgt.count,
			"originalSourceCRC", res.item.originalSrc.crc,
		)
	}
	c.divergence.set(res.divergenceError())
}

// logRowDifferences logs one line per diverged row in the chunk, so an operator
// sees *which* rows are wrong and not merely that a range is, and records how
// they differ in confirmedRows.
//
// reference is the source signature the divergence was confirmed on, read
// before the last drain of the feeds, or nil when the caller has none; see
// divergenceInspector for why the rows are only classified against one.
//
// Best-effort: the verdict has already been reached, so an inspection that
// itself fails is logged and dropped rather than turned into the error the
// caller sees. It is then recorded as unclassified.
func (c *LocklessChecker) logRowDifferences(ctx context.Context, chunk *table.Chunk, reference *chunkSig, reason string) {
	c.cfg.Logger.Info("inspecting differences for chunk", "chunk", chunk.String(), "reason", reason)
	if !c.sameServer() {
		// Cross-server (`spirit sync`, `spirit move`): the inspector compares
		// both sides within one snapshot, which does not exist across servers.
		// The aggregate mismatch has already been logged by the caller.
		c.confirmedRows.record(rowDifferences{}, false)
		return
	}
	diffs, classified, err := newDivergenceInspector(c.sourceDBs[0], c.flushFeeds, c.cfg.Logger).inspect(ctx, chunk, reference)
	if err != nil {
		c.cfg.Logger.Warn("failed to inspect row differences", "chunk", chunk.String(), "error", err)
	}
	c.confirmedRows.record(diffs, classified)
}

// handleResult applies pass/retry policy in the dispatcher goroutine. enqueueRetry
// is supplied as a closure so the dispatcher's local queue state stays the
// single source of truth.
func (c *LocklessChecker) handleResult(res *workResult, enqueueRetry func(*retryEntry)) error {
	if res.err != nil {
		return res.err
	}
	if len(res.children) != 0 {
		c.hotChunksSplitThisPass.Add(1)
		if !res.item.isRetry {
			c.mismatchesDetected.Add(1)
			c.mismatchesThisPass.Add(1)
		}
		// Replace the unresolved parent with independently verified leaves.
		// The parent is recorded as split, never as passed.
		c.cfg.Logger.Info("lockless checksum: splitting hot range", "chunk", res.item.chunk.String(), "depth", res.item.splitDepth+1, "children", len(res.children))
		// Children are fresh, so enqueueRetry pushes each to the front; walk
		// them backwards so they are read in key order.
		for i, child := range slices.Backward(res.children) {
			enqueueRetry(&retryEntry{chunk: child, fresh: true, splitBudget: res.item.splitBudget, splitDepth: res.item.splitDepth + 1, point: i%2 == 1, notBefore: time.Now()})
		}
		return nil
	}

	if res.passed {
		c.chunksPassedThisPass.Add(1)
		c.bucketPassed(res.item, res.recopied)
		c.recordResolvedChunk(res)
		if !res.recopied {
			c.feedbackResolved(res)
		}
		return nil
	}
	if res.deferHot {
		if res.snapshot != nil {
			c.cfg.Logger.Info("lockless checksum: unresolved snapshot deferred", "chunk", res.item.chunk.String(), "rows_remaining", len(res.snapshot.pending), "attempts", res.snapshot.attempts)
		}
		c.hotChunksDeferredThisPass.Add(1)
		c.cfg.Logger.Info("lockless checksum: hot chunk deferred to next pass",
			"chunk", res.item.chunk.String(),
			"attempts", res.item.attempts+1,
			"sourceCRC", res.newSrc.crc,
			"targetCRC", res.newTgt.crc,
			"sourceCount", res.newSrc.count,
			"targetCount", res.newTgt.count,
		)
		return nil
	}
	// A verdict outranks a retry. This has to be checked before the snapshot
	// re-enqueue below, because a range that settled carries its snapshot on
	// the result: re-enqueueing it would poll a range whose answer is already
	// known, forever, and the run would never return the divergence.
	if res.permanent {
		// Counted and logged by the worker; see reportPermanent.
		return res.divergenceError()
	}
	if res.snapshot != nil {
		enqueueRetry(&retryEntry{chunk: res.item.chunk, snapshot: res.snapshot, splitBudget: res.item.splitBudget,
			splitDepth: res.item.splitDepth, point: res.item.point, attempts: res.item.attempts + 1,
			readDuration: res.item.readDuration, readRows: res.item.readRows,
			consecutiveSrcChanged: max(2, res.item.consecutiveSrcChanged), notBefore: time.Now().Add(c.cfg.RetryDelay)})
		return nil
	}

	// Mismatch — enqueue a retry. Either a fresh-walk first-time mismatch,
	// or a hot-chunk re-enqueue from a retry attempt. These are routine
	// during a busy sync (the target legitimately lags by replication
	// delay) so they log at Debug — operators see the per-pass summary
	// at Info instead.
	if !res.item.isRetry {
		c.mismatchesDetected.Add(1)
		c.mismatchesThisPass.Add(1)
		c.cfg.Logger.Debug("lockless checksum: chunk mismatch, queuing retry",
			"chunk", res.item.chunk.String(),
			"sourceCRC", res.newSrc.crc,
			"targetCRC", res.newTgt.crc,
			"sourceCount", res.newSrc.count,
			"targetCount", res.newTgt.count,
		)
		enqueueRetry(&retryEntry{
			chunk:        res.item.chunk,
			splitDepth:   res.item.splitDepth,
			splitBudget:  res.item.splitBudget,
			point:        res.item.point,
			originalSrc:  res.newSrc,
			notBefore:    time.Now().Add(c.cfg.RetryDelay),
			attempts:     1,
			readDuration: res.readDuration,
			readRows:     res.newTgt.count,
		})
		return nil
	}

	// Hot chunk: source changed across retry windows. Replace the
	// "original" with the current source signature so a future retry can
	// match against this newer witnessed version, and re-enqueue at the tail.
	newConsecutive := res.item.consecutiveSrcChanged + 1
	c.cfg.Logger.Debug("lockless checksum: hot chunk, re-queuing",
		"chunk", res.item.chunk.String(),
		"sourceCRC", res.newSrc.crc,
		"targetCRC", res.newTgt.crc,
		"sourceCount", res.newSrc.count,
		"targetCount", res.newTgt.count,
		"originalSourceCRC", res.item.originalSrc.crc,
		"consecutiveSourceChanged", newConsecutive,
		"attempts", res.item.attempts+1,
	)
	enqueueRetry(&retryEntry{
		chunk:                 res.item.chunk,
		splitDepth:            res.item.splitDepth,
		splitBudget:           res.item.splitBudget,
		point:                 res.item.point,
		originalSrc:           res.newSrc,
		notBefore:             time.Now().Add(c.cfg.RetryDelay),
		consecutiveSrcChanged: newConsecutive,
		attempts:              res.item.attempts + 1,
		readDuration:          res.item.readDuration,
		readRows:              res.item.readRows,
	})
	return nil
}

// feedbackResolved reports a resolved chunk to the chunker. It is the hinge the
// resume watermark hangs on: the chunker's watermark tracker advances over the
// contiguous prefix of chunks it has been given feedback for, so reporting a
// chunk only once it has been READ-verified makes chunker.GetLowWatermark()
// mean "every row below here was observed equal", which is exactly the evidence
// a resumed run may skip. A chunk that was repaired, deferred as hot, or split
// is deliberately never reported, so the watermark stops below it and a resume
// re-verifies from there. (Reporting at read time, as this did before, advanced
// the watermark over chunks that were still queued for retry.)
//
// Only walked chunks are reported. Split children are synthetic ranges the
// chunker never handed out, and feeding them back would corrupt its
// bookkeeping; splitting therefore parks the watermark at the parent, which is
// the conservative answer.
//
// The duration and row count are the fresh-walk read's, carried on the entry,
// so chunk sizing still sees the initial read rather than the slower retry
// path — just delivered later.
//
// Withholding feedback has a cost inside the chunker's watermark tracker: a
// chunk that is never fed back is never retired, so every chunk resolved after
// it stays buffered in the tracker's out-of-order map until the next Reset, and
// the tracker's in-flight count never returns to zero. The first repaired or
// deferred range in a large table therefore makes the pass's tracker memory
// O(remaining chunks), and chunker.IsRead() stays false for the rest of it.
// Nothing reads IsRead() on the checksum chunker today — the runner status
// block reads the copy chunker — but a future caller would be surprised. Both
// are consequences of the tracker having one signal for "this chunk is done"
// and "this chunk is verified"; separating them is tracked in block/spirit#1272
// rather than done here, because the watermark meaning above is what this
// change is for and it is correct as written.
func (c *LocklessChecker) feedbackResolved(res *workResult) {
	if res.item.splitDepth != 0 {
		return
	}
	duration, rows := res.item.readDuration, res.item.readRows
	if duration == 0 {
		duration, rows = res.readDuration, res.newTgt.count
	}
	c.chunker.Feedback(res.item.chunk, duration, rows)
}

// ResumeWatermark returns the verified-clean prefix of the table for the walk
// now in progress: every row below it was read on both sides and observed
// equal, so a resumed run may start there instead of at the beginning. It is
// the direct consequence of feedbackResolved — see that method for why the
// chunker's low watermark carries this meaning at all.
//
// A second pass resets the chunker and so resets this to nothing. The prefix
// the first pass verified is deliberately not carried over: the second pass
// exists because the first one repaired or deferred something, and if it now
// fails to re-verify a range the first pass verified, that range stopped being
// equal — exactly the case where reporting the older, further-along answer
// would let a resume skip the damage.
//
// Continuous verification reports nothing: it never finishes, so there is no
// run to resume, and a restart requires full initial verification.
//
// There is no "any difference found ⇒ no evidence" gate here, and there does
// not need to be. Optimistic reads mismatch routinely
// on a table taking writes, and almost all of those resolve on retry; gating on
// the mismatch counter would discard the watermark on essentially every real
// migration. What makes the prefix trustworthy instead is that a chunk is
// reported to the chunker only once it has resolved clean.
//
// A watermark that is not yet available (no chunk has resolved) is reported as
// an empty string rather than an error: nothing has resolved, so there is
// nothing to persist, and that must not stop the caller writing the rest of its
// checkpoint.
func (c *LocklessChecker) ResumeWatermark() (string, error) {
	if c.continuous.Load() {
		return "", nil
	}
	wm, err := c.chunker.GetLowWatermark()
	if err != nil {
		return "", nil
	}
	return wm, nil
}

// PassWatermark is the verified-clean prefix of the pass in progress, in
// either mode: what ResumeWatermark reports for a finite run, and the same
// prefix for a continuous pass, which ResumeWatermark withholds.
//
// It is for a caller that resumes continuous verification itself, by opening
// a new checker at this watermark and calling RunContinuous on it first. That
// is sound only where every chunk below the watermark still holds, which a
// caller replaying its change feed from a position read before this watermark
// can claim, and only while no divergence has been reported: a continuous run
// does not repair, so a caller that resumes one after ErrPermanentDivergence
// would skip the very range that diverged. ResumeWatermark stays empty in
// continuous mode because move and migrate resume with a repairing Run.
//
// Between continuous passes it reports the end of the pass that just
// finished, so a checker resumed there completes an empty pass at once. Like
// ResumeWatermark, a watermark that is not yet available is "".
func (c *LocklessChecker) PassWatermark() string {
	wm, err := c.chunker.GetLowWatermark()
	if err != nil {
		return ""
	}
	return wm
}

// bucketPassed records a passed chunk into the per-pass attempts histogram.
// For fresh-walk passes (isRetry=false) total attempts = 1. For retries,
// item.attempts counts reads completed BEFORE this one, so total = item.attempts + 1.
//
// recopied=true means the chunk was passed via a Recopy operation (the
// stable-divergence self-heal path) — it goes into the dedicated
// recopies bucket regardless of how many attempts preceded the recopy.
//
// mismatchesThisPass is NOT incremented here — it's already bumped once on
// the original first-time mismatch in handleResult, so the histogram retry
// + recopies buckets sum to MismatchesThisPass on a clean pass.
func (c *LocklessChecker) bucketPassed(item *workItem, recopied bool) {
	if recopied {
		c.recopiesThisPass.Add(1)
		return
	}
	if !item.isRetry {
		c.passedFirstAttemptThisPass.Add(1)
		return
	}
	total := item.attempts + 1
	switch {
	case total == 2:
		c.passedSecondAttemptThisPass.Add(1)
	case total < 5:
		c.passedUnder5AttemptsThisPass.Add(1)
	default:
		// 5+ retry attempts. Fold any 10+ outliers into the same bucket;
		// those are rare (stable divergence is resolved before then) and
		// the precision isn't worth a separate bucket.
		c.passedUnder10AttemptsThisPass.Add(1)
	}
}

// recordResolvedChunk adds a resolved chunk to the current pass's summary
// totals. Called by the dispatcher only, for results with passed set.
//
// Rows are counted only for a chunk verified by comparing aggregate
// signatures. On that path newTgt is the target's signature at the read that
// matched, and the match is on CRC and count, so its count is the number of
// rows that compared equal. A chunk resolved by a hot snapshot compared rows,
// not an aggregate, and its newTgt can still hold the aggregate read that
// disagreed before the snapshot was taken; a recopied chunk's newTgt is the
// read that disagreed. Neither counts.
func (c *LocklessChecker) recordResolvedChunk(res *workResult) {
	var rows uint64
	if !res.recopied && res.snapshot == nil {
		rows = res.newTgt.count
	}
	name := res.item.chunk.Table.TableName
	c.statsMu.Lock()
	defer c.statsMu.Unlock()
	t := c.passTables[name]
	if t == nil {
		// A nil map means a result arrived outside runPasses, which tests
		// that drive handleResult directly do; there is no pass to add to.
		if c.passTables == nil {
			return
		}
		t = &TablePassSummary{Table: name}
		c.passTables[name] = t
	}
	if res.recopied {
		t.ChunksRecopied++
		return
	}
	t.ChunksVerified++
	t.RowsVerified += rows
	c.passRowsVerified += rows
	if res.snapshot != nil {
		c.passChunksByRows++
	}
}

// recordCompletedPass builds the summary of the pass that has just completed,
// stores it as lastPass (and lastCleanPass when clean), and returns it. The
// first clean pass also sets firstCleanPassAt, under the same lock, so Stats
// never shows a LastCleanPass without a FirstCleanPassAt.
func (c *LocklessChecker) recordCompletedPass(passNum uint64, started time.Time, clean bool) PassSummary {
	recopied := c.recopiesThisPass.Load()
	summary := PassSummary{
		Sequence:              c.passSequence.Add(1),
		Pass:                  passNum,
		Continuous:            c.continuousActive.Load(),
		Resumed:               c.walkResumed.Load(),
		StartedAt:             started,
		CompletedAt:           time.Now(),
		Clean:                 clean,
		ChunksVerified:        c.chunksPassedThisPass.Load() - recopied,
		ChunksRecopied:        recopied,
		Mismatches:            c.mismatchesThisPass.Load(),
		PassedFirstAttempt:    c.passedFirstAttemptThisPass.Load(),
		PassedSecondAttempt:   c.passedSecondAttemptThisPass.Load(),
		PassedUnder5Attempts:  c.passedUnder5AttemptsThisPass.Load(),
		PassedUnder10Attempts: c.passedUnder10AttemptsThisPass.Load(),
		HotChunksSettled:      c.hotChunksSettledThisPass.Load(),
		HotChunksDeferred:     c.hotChunksDeferredThisPass.Load(),
		HotChunksSplit:        c.hotChunksSplitThisPass.Load(),
	}
	c.statsMu.Lock()
	defer c.statsMu.Unlock()
	summary.RowsVerified = c.passRowsVerified
	summary.ChunksVerifiedByRows = c.passChunksByRows
	summary.Tables = make([]TablePassSummary, 0, len(c.passTables))
	for _, t := range c.passTables {
		summary.Tables = append(summary.Tables, *t)
	}
	slices.SortFunc(summary.Tables, func(a, b TablePassSummary) int { return strings.Compare(a.Table, b.Table) })
	stored := summary
	c.lastPass = &stored
	if clean {
		c.lastCleanPass = &stored
		if c.firstCleanPassAt.IsZero() {
			c.firstCleanPassAt = summary.CompletedAt
		}
	}
	return summary
}

// copyPassSummary returns a copy of s that shares nothing with it, so a
// caller of Stats cannot modify a stored summary; nil stays nil.
func copyPassSummary(s *PassSummary) *PassSummary {
	if s == nil {
		return nil
	}
	cp := *s
	cp.Tables = slices.Clone(s.Tables)
	return &cp
}

// readChunkCRC issues the BIT_XOR(CRC32(...)) query against every source and
// every target in parallel, and aggregates each side: CRCs XOR together and
// counts sum, which gives exactly what one query over the union of the servers
// would. Returns the first error from any server.
//
// The count is what keeps the aggregate honest across servers. BIT_XOR is
// pair-cancelling, so a row present on two sources (a resharding bug that
// violates disjointness) contributes nothing to the XOR, and a target holding
// no copy of it would still match on the CRC alone; the summed counts differ.
//
// The reads are READ COMMITTED and not aligned with each other, so a row
// moving between target shards can be counted on both or neither. That is a
// first-attempt mismatch like any other, and the retry queue absorbs it.
func readChunkCRC(
	ctx context.Context,
	sourceDBs, targetDBs []*sql.DB,
	chunk *table.Chunk,
) (srcCRC, tgtCRC int64, srcCount, tgtCount uint64, err error) {
	sourceCols, targetCols, err := chunk.ColumnMapping.ChecksumExprs()
	if err != nil {
		return 0, 0, 0, 0, fmt.Errorf("ChecksumExprs: %w", err)
	}
	sourceQ := fmt.Sprintf(
		"SELECT BIT_XOR(CRC32(CONCAT(%s))) AS checksum, COUNT(*) AS c FROM %s WHERE %s",
		sourceCols, chunk.Table.QuotedTableName, chunk.String(),
	)
	targetQ := fmt.Sprintf(
		"SELECT BIT_XOR(CRC32(CONCAT(%s))) AS checksum, COUNT(*) AS c FROM %s WHERE %s",
		targetCols, chunk.NewTable.QuotedTableName, chunk.String(),
	)

	type sig struct {
		crc   int64
		count uint64
	}
	sources := make([]sig, len(sourceDBs))
	targets := make([]sig, len(targetDBs))
	g, gCtx := errgroup.WithContext(ctx)
	for i, db := range sourceDBs {
		g.Go(func() error {
			return db.QueryRowContext(gCtx, sourceQ).Scan(&sources[i].crc, &sources[i].count)
		})
	}
	for i, db := range targetDBs {
		g.Go(func() error {
			return db.QueryRowContext(gCtx, targetQ).Scan(&targets[i].crc, &targets[i].count)
		})
	}
	if err := g.Wait(); err != nil {
		return 0, 0, 0, 0, err
	}
	for _, s := range sources {
		srcCRC ^= s.crc
		srcCount += s.count
	}
	for _, t := range targets {
		tgtCRC ^= t.crc
		tgtCount += t.count
	}
	return srcCRC, tgtCRC, srcCount, tgtCount, nil
}

// signalFirstCleanPass closes firstCleanPassCh on the first call. Subsequent
// calls are no-ops. recordCompletedPass has already recorded FirstCleanPassAt,
// so a waiter that reads Stats once the channel closes sees it.
func (c *LocklessChecker) signalFirstCleanPass() {
	c.firstCleanPassOnce.Do(func() {
		close(c.firstCleanPassCh)
	})
}

// Stats returns a point-in-time snapshot of the checker's counters. Safe
// to call concurrently with Run.
func (c *LocklessChecker) Stats() LocklessCheckerStats {
	c.statsMu.RLock()
	firstAt := c.firstCleanPassAt
	nextAt := c.nextPassAt
	passStartedAt := c.passStartedAt
	rowsVerified := c.passRowsVerified
	lastPass := copyPassSummary(c.lastPass)
	lastCleanPass := copyPassSummary(c.lastCleanPass)
	c.statsMu.RUnlock()
	progress, _, total := c.chunker.Progress()
	var progressBasisPoints uint64
	if total > 0 {
		progressBasisPoints = min(uint64(float64(progress)/float64(total)*10000), 10000)
	}
	return LocklessCheckerStats{
		PassesCompleted:               c.passesCompleted.Load(),
		CurrentPass:                   c.currentPass.Load(),
		ChunksThisPass:                c.chunksThisPass.Load(),
		ChunksPassedThisPass:          c.chunksPassedThisPass.Load(),
		ProgressBasisPoints:           progressBasisPoints,
		ScanComplete:                  c.scanComplete.Load(),
		MismatchesThisPass:            c.mismatchesThisPass.Load(),
		PassedFirstAttemptThisPass:    c.passedFirstAttemptThisPass.Load(),
		PassedSecondAttemptThisPass:   c.passedSecondAttemptThisPass.Load(),
		PassedUnder5AttemptsThisPass:  c.passedUnder5AttemptsThisPass.Load(),
		PassedUnder10AttemptsThisPass: c.passedUnder10AttemptsThisPass.Load(),
		RecopiesThisPass:              c.recopiesThisPass.Load(),
		HotChunksDeferredThisPass:     c.hotChunksDeferredThisPass.Load(),
		HotChunksSettledThisPass:      c.hotChunksSettledThisPass.Load(),
		HotChunksSplitThisPass:        c.hotChunksSplitThisPass.Load(),
		RetryQueueDepth:               int(c.retryQueueDepth.Load()),
		HotChunkCount:                 int(c.hotChunkCount.Load()),
		InFlight:                      int(c.inFlight.Load()),
		WalkerStalls:                  c.walkerStalls.Load(),
		MismatchesDetected:            c.mismatchesDetected.Load(),
		PermanentFailures:             c.permanentFailures.Load(),
		ConfirmedDifferences:          c.confirmedDifferences.Load(),
		ConfirmedRows:                 c.confirmedRows.snapshot(),
		FirstCleanPassAt:              firstAt,
		NextPassAt:                    nextAt,
		PassStartedAt:                 passStartedAt,
		RowsVerifiedThisPass:          rowsVerified,
		LastPass:                      lastPass,
		LastCleanPass:                 lastCleanPass,
	}
}

// DifferencesFound returns the lifetime number of chunks that mismatched on
// their initial (fresh-walk) read — i.e. Stats().MismatchesDetected. It exists
// so a LocklessChecker can be consumed through the same minimal "has this
// checker observed any divergence?" view the migration runner uses to gate
// checkpoint-watermark persistence (DumpCheckpoint /
// invalidateChecksumWatermark). A transient mismatch that later reconciles on
// retry still counts here, so the gate stays conservative: any hint of
// divergence blanks the persisted watermark and forces re-verification on
// resume.
func (c *LocklessChecker) DifferencesFound() uint64 {
	return c.mismatchesDetected.Load()
}

// FirstCleanPass returns a channel that is closed the first time a pass
// completes with every chunk READ-verified equal and zero recopies. A
// pass containing a recopy does not qualify: the repaired rows were
// never observed equal, so the signal waits for a follow-up pass that
// re-reads them (and everything else) with no repairs needed. The signal
// is monotonic: once closed it stays closed. Callers that need a "data
// is known consistent" gate should select on this channel. Safe to call
// concurrently with Run.
//
// On a checker opened at a checkpointed watermark the first pass compares
// only the rows above it (PassSummary.Resumed), so the pass that fires this
// can be that tail; the rows below were verified by the run that wrote the
// watermark.
func (c *LocklessChecker) FirstCleanPass() <-chan struct{} {
	return c.firstCleanPassCh
}

// StartTime is when the current (or last) run began.
func (c *LocklessChecker) StartTime() time.Time {
	c.statsMu.RLock()
	defer c.statsMu.RUnlock()
	return c.started
}

// ExecTime is how long the current run has been going, or how long the last
// one took.
func (c *LocklessChecker) ExecTime() time.Duration {
	c.statsMu.RLock()
	defer c.statsMu.RUnlock()
	if c.started.IsZero() || c.finished {
		return c.elapsed
	}
	return time.Since(c.started)
}

func (c *LocklessChecker) GetProgress() status.ChecksumProgress {
	return c.ChecksumStatus().Progress
}

// ChecksumStatus reports rows verified rather than rows walked. The chunker
// advances on feedback, and this checker gives feedback only for a chunk that
// resolved clean (see feedbackResolved), so its progress is verification
// progress. Before that was so, this reported 0 until the first clean pass and
// then jumped to the whole table, which read as a stalled checksum for the
// entire run.
//
// The ETA is the current pass's: the rest of its walk at the rate sampled by
// sampleRateLoop. Like the copier's, it is in the chunker's unit, which for an
// auto-increment key is key-space distance, so a table statistics refresh does
// not move it.
func (c *LocklessChecker) ChecksumStatus() ChecksumStatus {
	stats := c.Stats()
	walked, _, total := c.chunker.Progress()
	verified := walked
	if !stats.FirstCleanPassAt.IsZero() {
		// A completed clean pass verified everything, including the ranges that
		// were repaired or deferred and so never fed back.
		verified = total
	}
	var pct float64
	if total > 0 {
		pct = float64(walked) / float64(total) * 100
	}
	eta := status.EstimateETA(walked, total, pct, c.rate.RowsPerSecond(), c.StartTime())
	return ChecksumStatus{
		Progress:   status.ChecksumProgress{RowsChecked: verified, RowsTotal: total},
		ETA:        eta,
		Optimistic: &stats,
	}
}
