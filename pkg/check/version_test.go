package check

import (
	"context"
	"database/sql"
	"log/slog"
	"testing"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
)

func TestVersion(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	r := Resources{
		Runtime:     Migration,
		Credentials: Credentials{Host: cfg.Addr, Username: cfg.User, Password: cfg.Passwd},
		phase:       PhasePreRun,
	}
	err = versionCheck(t.Context(), r, slog.Default())
	if requireMySQL8(t.Context(), db) == nil {
		require.NoError(t, err) // all looks good of course.
	} else {
		require.Error(t, err)
	}
}

// The pre-run version check connects with the run's credentials, so it carries
// RequirePQTLS: with a mode that allows plaintext it is refused before any
// dial, rather than connecting in the clear to a server that would accept it.
func TestVersionPreRunCarriesRequirePQTLS(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	r := Resources{
		Runtime: Migration,
		Credentials: Credentials{
			Host: cfg.Addr, Username: cfg.User, Password: cfg.Passwd,
			TLSMode: "PREFERRED", RequirePQTLS: true,
		},
		phase: PhasePreRun,
	}
	require.ErrorContains(t, versionCheck(t.Context(), r, slog.Default()), "require-pq-tls needs --tls-mode")
}

// TestVersionOnConnections covers the preflight registration, which a move and
// a sync run against every source and target they connected to.
func TestVersionOnConnections(t *testing.T) {
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(db) })
	if requireMySQL8(t.Context(), db) != nil {
		t.Skip("needs MySQL 8.0 or later")
	}
	for _, runtime := range []Runtime{Migration, Move, Sync} {
		require.Contains(t, Checks(runtime, PhasePreflight), "version", "runtime %d", runtime)
	}
	r := Resources{
		Runtime: Sync,
		Sources: []Endpoint{{DB: db}},
		Targets: []applier.Target{{DB: db}},
		phase:   PhasePreflight,
	}
	require.NoError(t, versionCheck(t.Context(), r, slog.Default()))

	// A closed pool cannot report a version. The check returns that error, not
	// errMySQLVersion: the server's version is unknown, not too old.
	closed, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	r.Targets = []applier.Target{{DB: db}, {DB: closed}}
	require.EqualError(t, versionCheck(t.Context(), r, slog.Default()), "target 1: could not read the MySQL version: sql: database is closed")
	r.Sources = []Endpoint{{DB: closed}}
	require.EqualError(t, versionCheck(t.Context(), r, slog.Default()), "source 0: could not read the MySQL version: sql: database is closed")

	// A run canceled during the check keeps context.Canceled in the chain, so
	// its caller can tell a cancel from a failure.
	r.Sources = []Endpoint{{DB: db}}
	r.Targets = nil
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	err = versionCheck(canceled, r, slog.Default())
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, errMySQLVersion)
	r.Sources = []Endpoint{{}}
	require.EqualError(t, versionCheck(t.Context(), r, slog.Default()), "source 0: database connection is not initialized")
}
