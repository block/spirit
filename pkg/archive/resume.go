package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/block/spirit/pkg/checkpoint"
	"github.com/block/spirit/pkg/table"
)

// walk is what a run walks: the query with its time functions folded, and the
// index the chunks follow. The checkpoint saves it with the watermark, so a
// resumed run keeps the cutoff of the run it continues, and only reads a
// watermark of the index it was taken on. The destination is saved too: the
// ranges below the watermark were moved to its staging table, and to no
// other.
type walk struct {
	Query   string   `json:"query"` // as configured
	Dest    string   `json:"dest"`
	Folded  string   `json:"folded"`
	Key     string   `json:"key"`
	Columns []string `json:"columns"` // the key's columns, then the primary key's
	where   string   // Folded's WHERE clause, with unqualified column names
}

// resumeWalk returns the walk of this run, and the watermark to start it at:
// the checkpoint's, when an earlier run of the same query saved one on the
// same index, or "" to start from the beginning.
func (r *Runner) resumeWalk(ctx context.Context, src *table.TableInfo) (*walk, string, error) {
	saved, watermark, err := r.readCheckpoint(ctx)
	if err != nil {
		return nil, "", err
	}
	w, err := r.planWalk(ctx, saved, src)
	if err != nil {
		return nil, "", err
	}
	if saved != nil && !saved.sameIndex(w) {
		r.logger.Warn("the query now walks another index than the checkpoint, starting from the beginning",
			"checkpoint_index", saved.Key, "checkpoint_columns", saved.Columns, "index", w.Key, "columns", w.Columns)
		watermark = ""
	}
	return w, watermark, nil
}

// planWalk returns the walk of this run: the saved walk's folded query when
// resuming, or the configured query folded now.
func (r *Runner) planWalk(ctx context.Context, saved *walk, src *table.TableInfo) (*walk, error) {
	w := &walk{Query: r.cfg.Query, Dest: r.cfg.DestTable}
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
	w.Columns, err = indexColumns(ctx, r.db, src, w.Key)
	return w, err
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
	if err := json.Unmarshal([]byte(rec.Statement), &saved); err != nil {
		r.logger.Warn("ignoring a checkpoint this version cannot read", "checkpoint_statement", rec.Statement)
		return nil, "", nil
	}
	if err := r.checkNoUnfinishedArchive(ctx, &saved); err != nil {
		return nil, "", err
	}
	if !r.continues(&saved) {
		r.logger.Warn("ignoring the checkpoint of an archive with another query", "checkpoint_statement", rec.Statement)
		return nil, "", nil
	}
	r.logger.Info("resuming from checkpoint", "checkpoint_age", rec.Age().Round(time.Second), "query", saved.Folded)
	return &saved, rec.CopierWatermark, nil
}

// checkNoUnfinishedArchive refuses to start while saved, the checkpoint's
// walk, is of an archive to another destination whose staging table exists.
// That table holds the rows the archive moved so far, and this run would drop
// the checkpoint that names it on success. A staging table that no longer
// exists leaves nothing to finish.
func (r *Runner) checkNoUnfinishedArchive(ctx context.Context, saved *walk) error {
	if saved.Dest == r.cfg.DestTable {
		return nil
	}
	unfinished, err := tableExists(ctx, r.db, r.cfg.Database, stageName(saved.Dest))
	if err != nil || !unfinished {
		return err
	}
	return fmt.Errorf("the archive of %q to %s is unfinished: its staging table %s holds rows already moved out of %s. Run that archive to %s to finish it first",
		saved.Query, saved.Dest, stageName(saved.Dest), r.srcTable, saved.Dest)
}

// continues reports whether saved is a walk of this archive: the same query to
// the same destination.
func (r *Runner) continues(saved *walk) bool {
	return saved.Query == r.cfg.Query && saved.Dest == r.cfg.DestTable
}

// sameIndex reports whether w and other walk the same index, of the same
// columns, so that a watermark of one is one of the other.
func (w *walk) sameIndex(other *walk) bool {
	return w.Key == other.Key && slices.Equal(w.Columns, other.Columns)
}

// usableWatermark returns watermark, or "" when this run created the staging
// table: the rows below the watermark went to a staging table that is gone.
func (r *Runner) usableWatermark(watermark string) string {
	if watermark != "" && r.stage.created {
		r.logger.Warn("ignoring the checkpoint: its staging table no longer exists, starting from the beginning", "staging_table", r.stage.name)
		return ""
	}
	return watermark
}

// checkpointStatement encodes w for the checkpoint's Statement column.
func (w *walk) checkpointStatement() (string, error) {
	b, err := json.Marshal(w)
	return string(b), err
}
