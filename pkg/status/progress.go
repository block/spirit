package status

import (
	"fmt"
	"math"
	"time"

	"github.com/block/spirit/pkg/contract"
)

// Progress is returned as a struct because we may add more to it later.
// It is designed for wrappers (like a GUI) to be able to summarize the
// current status without parsing log output.
// ETAState describes the availability of the row-copy or checksum ETA estimate, so callers
// can distinguish "still measuring" from a real estimate without parsing the
// Summary string. It mirrors the cases GetETA renders as text.
type ETAState string

const (
	// ETANone means there is no ETA because the run is in neither the row-copy
	// nor the checksum phase, or its checker does not estimate one. Duration
	// is 0.
	ETANone ETAState = ""
	// ETAMeasuring means a copy or checksum is in progress but no rate has been
	// measured yet, so no estimate is available (Summary shows "ETA TBD" for
	// the copy, "eta=TBD" for the checksum). Duration is 0.
	ETAMeasuring ETAState = "measuring"
	// ETAReady means Duration holds a current remaining-time estimate.
	ETAReady ETAState = "ready"
	// ETADue means the copy, or the checksum's current pass, is essentially
	// complete (Summary shows "ETA DUE" / "eta=DUE"). Duration is 0.
	ETADue ETAState = "due"
)

// ETA is the structured form of the ETA embedded in Summary. State reports
// whether Duration is available yet — e.g. ETAMeasuring during the initial
// window before a copy rate is known — so callers can show "calculating" rather
// than a misleading 0. Duration is the estimated remaining row-copy time, or
// the remaining time of the checksum's current pass, valid only when State is
// ETAReady and 0 otherwise.
type ETA struct {
	State    ETAState
	Duration time.Duration
}

// String renders the ETA the way the copy summary shows it: "TBD" while the
// rate is still being measured, "DUE" once the copy has reached its estimated
// end, and otherwise the remaining duration.
func (e ETA) String() string {
	switch e.State {
	case ETADue:
		return "DUE"
	case ETAMeasuring:
		return "TBD"
	case ETAReady, ETANone:
		return e.Duration.String()
	}
	return e.Duration.String()
}

// etaInitialWaitTime is how long to wait before first estimating the copy
// ETA (to allow for fast start).
const etaInitialWaitTime = 1 * time.Minute

// EstimateETA returns the estimated remaining copy time and the state of that
// estimate. The duration is meaningful only when the state is ETAReady.
// No estimate is available before a copy rate has been measured (the first
// etaInitialWaitTime, or while no rows have been timed; ETAMeasuring) or once
// the copy is essentially complete (pct > 99.99; ETADue) — the callers present
// each case (GetETA renders "TBD"/"DUE", GetETAState returns the state and 0
// seconds).
func EstimateETA(copiedRows, totalRows uint64, pct float64, rowsPerSecond uint64, startTime time.Time) ETA {
	if pct > 99.99 {
		return ETA{State: ETADue}
	}
	if rowsPerSecond == 0 || time.Since(startTime) < etaInitialWaitTime {
		return ETA{State: ETAMeasuring}
	}
	// Divide the remaining rows by the copier's recent rate. "remainingRows"
	// might be the actual rows or the logical rows since the copier's
	// getCopyStats() and rowsPerSecond change estimation method when the PK is
	// auto-inc.
	remainingRows := totalRows - copiedRows
	remainingSeconds := math.Floor(float64(remainingRows) / float64(rowsPerSecond))
	return ETA{State: ETAReady, Duration: time.Duration(remainingSeconds * float64(time.Second))}
}

// ThrottleStatus reports whether the current phase is paused by a throttler,
// and why. Before this, throttling was only visible in the logs, so a wrapper
// polling status saw a migration that had gone quiet with no way to say why
// (issue #844).
type ThrottleStatus struct {
	// Throttled is true while a throttler is telling the current phase to
	// pause. This is the field to branch on.
	//
	// It is false in phases that do not pace themselves against a throttler at
	// all — which is every phase except the row copy and the checksum. A loaded
	// server is not reported as pausing a cutover or a sentinel wait, because
	// nothing there is reading that signal.
	Throttled bool

	// Reason names the signal and the comparison that tripped it, in the form
	// "<signal> <observed> <op> <threshold>" — e.g. "commit-latency 128ms >= 100ms"
	// or "redo-aware 24 > 17". When several signals throttle at once they are
	// joined with "; ", because clearing only one of them will not resume the
	// copy.
	//
	// It is intended for display, not for branching: it is "" when Throttled is
	// false, and may also be "" when the configured throttler cannot explain
	// itself (see throttler.ReasonedThrottler).
	//
	// It is also sampled independently of Throttled rather than atomically with
	// it, so on a signal that is changing underneath the poll the two can
	// disagree: a throttler that clears in between yields Throttled with an
	// empty Reason, and a reason can quote a comparison that has just stopped
	// holding. Both are display-level staleness on a value that is a snapshot
	// anyway — not a bug to report.
	Reason string

	// Utilization is load relative to the point at which throttling begins:
	// 1.0 is exactly at that point, >1.0 is over it, and lower values are
	// further below it. It lets a wrapper show "running at 40% of the load
	// limit" rather than only a long ETA.
	//
	// 0 is ambiguous and must not be rendered as idle. It is also what this
	// field reports when no continuous load signal exists at all — notably when
	// throttling is replica-lag-only, which is a budget rather than a load gauge
	// (see throttler.GradualThrottler). A copy paused on replica lag therefore
	// reports Throttled with Utilization 0, so a wrapper drawing a load gauge
	// should treat 0 as "unknown" and hide it rather than show an idle server.
	Utilization float64
}

type Progress struct {
	CurrentState State  // current state, i.e. CopyRows
	Summary      string // text based representation, i.e. "12.5% copyRows ETA 1h 30m"

	// Resume is true when this run resumed from a checkpoint left by an earlier
	// run, rather than starting the copy from scratch.
	//
	// It exists because a resumed run walks the whole state machine again
	// (CopyRows, Checksum, ...) even when those phases are near-instant, so a
	// wrapper watching CurrentState sees what looks like a migration starting
	// over. CurrentState is deliberately left alone — callers parse it for phase
	// display — and this reports the fact alongside it: pair it with
	// Tables/Checksum progress to decide whether to render the run as
	// "recovering" rather than "starting".
	Resume bool

	// Throttle reports whether the current phase is paused by a throttler, and
	// why. Which signals count depends on the phase: the copy honours all of
	// them, while a checksum only honours load signals (a read-only snapshot
	// pass cannot cause replica lag, so pausing it on lag would only hold the
	// snapshot open for longer).
	Throttle ThrottleStatus

	// ETA is the structured remaining-time estimate and its availability: of
	// the row copy while CurrentState is CopyRows, and of the checksum's
	// current pass while it is Checksum. A checksum pass that ends with
	// chunks still retrying or repaired is followed by another pass, so the
	// checksum can run past ETADue. It is ETANone in every other state.
	ETA ETA

	// Copy is the runner-wide row copy: the sum of Tables, so the two reconcile
	// by construction. Both count settled rows against the tables' cardinality
	// estimates, never the chunker's keyspace position, which is what the
	// copier itself paces on for an auto_increment key and what the ETA is
	// derived from. Copy is zero until the copy chunker exists and keeps its
	// final reading through the later phases, so a caller can read how much
	// the run copied at any point. RowsTotal is an estimate, so RowsCopied can
	// exceed it.
	//
	// Two consequences of that split follow. RowsCopied counts rows the copy
	// settled, so a row the binlog applier wrote before the copy reached it
	// is not counted (the copy inserts with INSERT IGNORE, which reports it
	// as unaffected), and on a busy table the copy finishes short of
	// RowsTotal. A resume restores the count from the checkpoint and
	// continues it; a move deletes and re-copies the rows at or above the
	// resume position, so the rows among them settled before the checkpoint
	// are counted again. And the ETA, including its DUE state, is paced on the
	// keyspace for an auto_increment key, so over a sparse key range the copy
	// can read close to complete here while the ETA is still counting down,
	// or the reverse. Summary carries both halves.
	Copy CopyProgress

	// Checksum is the structured progress of the post-copy checksum phase,
	// populated while CurrentState is Checksum and zero otherwise. It is the
	// structured form of the checksum progress embedded in Summary.
	Checksum ChecksumProgress

	// Tables contains per-table progress for multi-table migrations.
	// For single-table migrations, this will have one entry.
	Tables []TableProgress

	// Checkpoint reports the last checkpoint the run wrote, and how long a run
	// stopped now could wait before it can no longer resume from it.
	Checkpoint CheckpointProgress
}

// CheckpointProgress reports the last checkpoint a run wrote. A checkpoint
// write in flight when Run returns can still land until Close returns, so the
// report is final only after Close.
type CheckpointProgress struct {
	// At is when it was written, or the zero time before the first one.
	At time.Time
	// Resume is the resume window of the position it saved, read when it was
	// written. Its State is unknown before the first checkpoint, when the
	// window could not be read, and for runners that do not report one.
	Resume contract.ResumeWindow
}

// ChecksumProgress tracks progress of the checksum phase, where Spirit verifies
// the copied data against the source before cutover. RowsChecked and RowsTotal
// are 0 outside the checksum phase.
type ChecksumProgress struct {
	RowsChecked uint64 // rows verified so far
	RowsTotal   uint64 // total rows to verify
}

// String renders the checksum progress for the human-readable summary line,
// e.g. "71436/221193 32.30%".
func (c ChecksumProgress) String() string {
	return fmt.Sprintf("%d/%d %.2f%%", c.RowsChecked, c.RowsTotal, fraction(c.RowsChecked, c.RowsTotal)*100)
}

// Fraction returns progress in 0..1, for callers that need the ratio rather
// than the rendered percentage. 0 before the row estimate is known.
func (c ChecksumProgress) Fraction() float64 {
	return fraction(c.RowsChecked, c.RowsTotal)
}

// CopyProgress tracks progress of the row copy. It is the numeric form of what
// the copier used to report only as a preformatted string, so the status block
// can lay the percentage and the counts out as separate fields.
type CopyProgress struct {
	RowsCopied uint64 // rows copied so far
	RowsTotal  uint64 // estimated total rows to copy
}

// String renders the copy progress, e.g. "1031251/16370180 6.30%".
func (c CopyProgress) String() string {
	return fmt.Sprintf("%d/%d %.2f%%", c.RowsCopied, c.RowsTotal, fraction(c.RowsCopied, c.RowsTotal)*100)
}

// Fraction returns progress in 0..1, for callers that need the ratio rather
// than the rendered percentage. 0 before the row estimate is known.
func (c CopyProgress) Fraction() float64 {
	return fraction(c.RowsCopied, c.RowsTotal)
}

// fraction guards the divide: the row total comes from table statistics, which
// are 0 until the table has been opened.
func fraction(done, total uint64) float64 {
	if total == 0 {
		return 0
	}
	return float64(done) / float64(total)
}

// TableProgress tracks progress for a single table in the migration.
type TableProgress struct {
	TableName  string // name of the table being migrated
	RowsCopied uint64 // actual rows settled, carried forward across a resume
	RowsTotal  uint64 // estimated table cardinality, not an upper bound
	IsComplete bool   // true if this table's copy is complete
}
