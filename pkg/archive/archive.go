// Package archive moves the rows a query matches out of a table and into a
// new table, one chunk per transaction. See docs/archive.md.
package archive

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/block/spirit/pkg/utils"
)

// Archive is the archive subcommand.
type Archive struct {
	Host          string        `name:"host" help:"Hostname" optional:""`
	Username      string        `name:"username" help:"User" optional:""`
	Password      string        `name:"password" help:"Password" optional:""`
	Database      string        `name:"database" help:"Database of the source and destination tables" optional:""`
	Query         string        `name:"query" help:"A SELECT from the source table; the rows its WHERE clause matches are archived. Time functions such as NOW() are evaluated once, when the run starts." required:""`
	DestTable     string        `name:"dest-table" help:"The table the archived rows are moved to, in --database. It must not exist: the archive creates it when it finishes." required:""`
	Threads       int           `name:"threads" help:"Number of chunks moved at once" default:"4"`
	TargetChunk   time.Duration `name:"target-chunk-time" help:"The target time to move one chunk" default:"500ms"`
	LockWait      time.Duration `name:"lock-wait-timeout" help:"The lock_wait_timeout for the run's DDL" default:"30s"`
	ReplicaDSN    string        `name:"replica-dsn" help:"A replica DSN; the archive pauses while its lag exceeds --replica-max-lag" optional:""`
	ReplicaMaxLag time.Duration `name:"replica-max-lag" help:"The maximum replica lag before the archive pauses" default:"120s"`
}

// Run archives the rows. Blocks until the archive finishes, fails, or is
// interrupted.
func (a *Archive) Run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runner, err := NewRunner(Config{
		Host:            a.Host,
		Username:        a.Username,
		Password:        a.Password,
		Database:        a.Database,
		Query:           a.Query,
		DestTable:       a.DestTable,
		Threads:         a.Threads,
		TargetChunkTime: a.TargetChunk,
		LockWaitTimeout: a.LockWait,
		ReplicaDSN:      a.ReplicaDSN,
		ReplicaMaxLag:   a.ReplicaMaxLag,
	})
	if err != nil {
		return err
	}
	defer utils.CloseAndLog(runner)
	return runner.Run(ctx)
}
