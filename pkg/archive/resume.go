package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/block/spirit/pkg/checkpoint"
)

// walk is what a run walks: the query with its time functions folded, and the
// index the chunks follow. The checkpoint saves it with the watermark, so a
// resumed run keeps the cutoff of the run it continues, and only reads a
// watermark of the index it was taken on.
type walk struct {
	Query  string `json:"query"` // as configured
	Folded string `json:"folded"`
	Key    string `json:"key"`
	where  string // Folded's WHERE clause, with unqualified column names
}

// resumeWalk returns the walk of this run, and the watermark to start it at:
// the checkpoint's, when an earlier run of the same query saved one on the
// same index, or "" to start from the beginning.
func (r *Runner) resumeWalk(ctx context.Context) (*walk, string, error) {
	saved, watermark, err := r.readCheckpoint(ctx)
	if err != nil {
		return nil, "", err
	}
	w, err := r.planWalk(ctx, saved)
	if err != nil {
		return nil, "", err
	}
	if saved != nil && saved.Key != w.Key {
		r.logger.Warn("the query now uses another index than the checkpoint, starting from the beginning", "checkpoint_index", saved.Key, "index", w.Key)
		watermark = ""
	}
	return w, watermark, nil
}

// planWalk returns the walk of this run: the saved walk's folded query when
// resuming, or the configured query folded now.
func (r *Runner) planWalk(ctx context.Context, saved *walk) (*walk, error) {
	w := &walk{Query: r.cfg.Query}
	var err error
	if saved != nil {
		w.Folded = saved.Folded
	} else if w.Folded, err = foldQuery(ctx, r.db, r.cfg.Query); err != nil {
		return nil, err
	}
	if w.where, err = whereClause(ctx, r.db, w.Folded); err != nil {
		return nil, err
	}
	if w.Key, _, err = QueryIndex(ctx, r.db, w.Folded); err != nil {
		return nil, err
	}
	return w, nil
}

// readCheckpoint returns the walk and the watermark of an earlier run of the
// same query, or a nil walk to start from the beginning. It leaves creating
// the checkpoint table to the caller, after the checks pass.
func (r *Runner) readCheckpoint(ctx context.Context) (*walk, string, error) {
	rec, err := r.chkpnt.ReadLatest(ctx)
	switch {
	case errors.Is(err, checkpoint.ErrNotFound):
		return nil, "", nil
	case checkpoint.IsIncompatible(err):
		// Missing, or written by another version: start over in a new table.
		return nil, "", r.chkpnt.Drop(ctx)
	case err != nil:
		return nil, "", fmt.Errorf("could not read checkpoint: %w", err)
	}
	var saved walk
	if json.Unmarshal([]byte(rec.Statement), &saved) != nil || saved.Query != r.cfg.Query {
		r.logger.Warn("ignoring the checkpoint of an archive with another query", "checkpoint_statement", rec.Statement)
		return nil, "", nil
	}
	r.logger.Info("resuming from checkpoint", "checkpoint_age", rec.Age().Round(time.Second), "query", saved.Folded)
	return &saved, rec.CopierWatermark, nil
}

// checkpointStatement encodes w for the checkpoint's Statement column.
func (w *walk) checkpointStatement() (string, error) {
	b, err := json.Marshal(w)
	return string(b), err
}
