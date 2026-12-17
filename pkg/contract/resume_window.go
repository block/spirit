package contract

import "time"

// ResumeWindowState says whether a checkpointed change-feed position can still
// be resumed from, and whether the source will eventually purge it.
type ResumeWindowState string

const (
	// ResumeWindowUnknown means the window could not be read: there is no
	// position yet, or the source does not report one.
	ResumeWindowUnknown ResumeWindowState = ""
	// ResumeWindowOpen means the position is still on the source and the
	// source purges old positions on a schedule. ResumeBy says when.
	ResumeWindowOpen ResumeWindowState = "open"
	// ResumeWindowNoExpiry means the position is still on the source and the
	// source never purges positions on its own. Only a manual purge removes it.
	ResumeWindowNoExpiry ResumeWindowState = "no_expiry"
	// ResumeWindowClosed means the position is gone from the source. A resume
	// from it starts the copy over.
	ResumeWindowClosed ResumeWindowState = "closed"
)

// ResumeWindow reports how long a stopped run can wait before it can no longer
// resume from its checkpoint. A run that waits past ResumeBy starts its copy
// over.
type ResumeWindow struct {
	State ResumeWindowState
	// Position is the change-feed position the window was read for, in the
	// opaque encoding Source.Position uses.
	Position string
	// PositionAt is the source's commit time of the newest change at or
	// before Position. Zero when unknown, for example on a checkpoint written
	// by a version of Spirit that did not record it.
	PositionAt time.Time
	// ResumeBy is the time after which a resume is no longer guaranteed. It is
	// set only when State is ResumeWindowOpen, and is zero there when it would
	// have to be counted from an unknown PositionAt. It is
	// never later than when the source's scheduled purge removes the position,
	// and it can be earlier, because it counts retention from the change's
	// commit time rather than from when the log file holding it was closed. It
	// cannot predict a manual purge or a retention setting changed later. It
	// can be in the past while State is still open: the position is present
	// now, but the source may purge it at any moment.
	ResumeBy time.Time
	// Retention is how long the source keeps change logs, when it purges them
	// on a schedule.
	Retention time.Duration
	// RetentionSource names the setting Retention was read from, such as
	// "binlog_expire_logs_seconds".
	RetentionSource string
}
