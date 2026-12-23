package archive

import (
	"database/sql"
	"testing"

	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/require"
)

// TestCloseReportsCheckedOutConnection pins that Close names a pool whose
// connection is still checked out: database/sql's Close leaves that
// connection open, so its session would outlive the runner.
func TestCloseReportsCheckedOutConnection(t *testing.T) {
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	leaked, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, leaked.Close()) }()

	r := &Runner{replica: db}
	require.ErrorContains(t, r.Close(), "replica pool: 1 connection(s) still checked out after close")
}
