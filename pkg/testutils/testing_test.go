package testutils

import (
	"database/sql"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The version skips run a test only on the side of the version they name, so
// a gate that points the wrong way or is off by one at the boundary fails here
// instead of passing as a quiet skip.
func TestVersionSkipsPointTheRightWay(t *testing.T) {
	db, err := sql.Open(driverName, DSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	var version string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT version()").Scan(&version))
	for _, tc := range []struct {
		name    string
		skip    func(t *testing.T, version, reason string)
		version string
		wantRun bool
	}{
		{"before newer", SkipBeforeMySQLVersion, "999.0.0", false},
		{"before own", SkipBeforeMySQLVersion, version, true},
		{"before older", SkipBeforeMySQLVersion, "0.0.1", true},
		{"from newer", SkipFromMySQLVersion, "999.0.0", true},
		{"from own", SkipFromMySQLVersion, version, false},
		{"from older", SkipFromMySQLVersion, "0.0.1", false},
	} {
		ran := false
		t.Run(tc.name, func(t *testing.T) {
			tc.skip(t, tc.version, "probe")
			ran = true
		})
		require.Equal(t, tc.wantRun, ran, "%s: server %s, version %s", tc.name, version, tc.version)
	}
}

func TestUniqueDatabaseName(t *testing.T) {
	// The same long test name in two packages (two processes) must not
	// collide: the pid has to survive truncation.
	long := "TestCutOverChecksUnderLockRetryPolicy/transient_error_is_retried"
	a := uniqueDatabaseName(long, 12345, 1)
	b := uniqueDatabaseName(long, 67890, 1)
	assert.NotEqual(t, a, b)
	assert.LessOrEqual(t, len(a), 64)
	assert.True(t, strings.HasSuffix(a, "_12345_1"), a)
	assert.True(t, strings.HasSuffix(b, "_67890_1"), b)

	// Within one process, the counter has to survive truncation.
	assert.NotEqual(t, uniqueDatabaseName(long, 12345, 1), uniqueDatabaseName(long, 12345, 2))

	// Two long names that differ only past the cut differ in the hash.
	prefix := "Test" + strings.Repeat("x", 80)
	c := uniqueDatabaseName(prefix+"/one", 12345, 1)
	d := uniqueDatabaseName(prefix+"/two", 12345, 1)
	assert.NotEqual(t, c, d)
	assert.Len(t, c, 64)
	assert.Len(t, d, 64)

	// The largest pid and counter still fit.
	assert.LessOrEqual(t, len(uniqueDatabaseName(long, math.MaxInt32, math.MaxUint64)), 64)

	// Short names are kept whole; characters that would need quoting are
	// replaced.
	e := uniqueDatabaseName("TestFoo/sub-test#01", 12345, 7)
	assert.Regexp(t, `^t_testfoo_sub_test_01_[0-9a-f]{8}_12345_7$`, e)
}

// TestCreateUniqueTestDatabaseRefusesExistingName: if the generated name
// already exists (a live database from another process, or one left behind
// by a killed run whose pid has been reused), the helper must not hand that
// database to this test.
func TestCreateUniqueTestDatabaseRefusesExistingName(t *testing.T) {
	next := uniqueDatabaseName(t.Name(), os.Getpid(), dbCounter.Load()+1)
	RunSQL(t, "CREATE DATABASE "+next)
	t.Cleanup(func() { RunSQL(t, "DROP DATABASE IF EXISTS "+next) })
	RunSQL(t, "CREATE TABLE "+next+".left_behind (id INT PRIMARY KEY)")

	name, db := CreateUniqueTestDatabase(t)
	assert.NotEqual(t, next, name)
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?", name).Scan(&n))
	require.Zero(t, n, "CreateUniqueTestDatabase returned %s, which already held another run's tables", name)
}

func TestSanitizeIdentifier(t *testing.T) {
	assert.Equal(t, "testfoo_sub_test_01", SanitizeIdentifier("TestFoo/sub-test#01"))
	assert.Equal(t, "a_b_c", SanitizeIdentifier("a b.c"))
	assert.Equal(t, "_", SanitizeIdentifier("é"))
}

// TestDSNInterpolatesParams pins block/spirit#1614: test pools send ?
// arguments the way spirit's own pools do, interpolated on the client, so a
// query never passes or fails in a test for a reason production never sees.
func TestDSNInterpolatesParams(t *testing.T) {
	t.Run("unset MYSQL_DSN", func(t *testing.T) {
		t.Setenv("MYSQL_DSN", "")
		assert.Equal(t, "spirit:spirit@tcp(127.0.0.1:3306)/test?interpolateParams=true", DSN())
	})
	t.Run("parameters kept, explicit false overridden", func(t *testing.T) {
		// dbconn overrides interpolateParams=false in a user DSN, so the
		// test pools do too.
		t.Setenv("MYSQL_DSN", "u:p@tcp(127.0.0.1:3306)/test?interpolateParams=false&lock_wait_timeout=5")
		assert.Equal(t, "u:p@tcp(127.0.0.1:3306)/test?interpolateParams=true&lock_wait_timeout=5", DSN())
	})
	t.Run("malformed MYSQL_DSN returned as given", func(t *testing.T) {
		t.Setenv("MYSQL_DSN", "not a dsn")
		assert.Equal(t, "not a dsn", DSN())
	})
}

// TestDSNPoolDoesNotPrepare checks the server side of the same contract: a
// query with ? arguments on a pool opened from DSN() leaves the session's
// Com_stmt_prepare unchanged.
func TestDSNPoolDoesNotPrepare(t *testing.T) {
	db, err := sql.Open(driverName, DSN())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	db.SetMaxOpenConns(1)
	prepares := func() uint64 {
		var name string
		var count uint64
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SHOW SESSION STATUS LIKE 'Com_stmt_prepare'").Scan(&name, &count))
		return count
	}
	before := prepares()
	var got int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT ? + 1", 41).Scan(&got))
	assert.Equal(t, 42, got)
	assert.Equal(t, before, prepares())
}

// TestDSNForUser checks that only the user, password and database change, so
// a pool for a test-created user still interpolates.
func TestDSNForUser(t *testing.T) {
	t.Setenv("MYSQL_DSN", "u:p@tcp(127.0.0.1:3306)/test?lock_wait_timeout=5")
	assert.Equal(t, "v@tcp(127.0.0.1:3306)/other?interpolateParams=true&lock_wait_timeout=5", DSNForUser("v", "", "other"))
	assert.Equal(t, "root:pw@tcp(127.0.0.1:3306)/test?interpolateParams=true&lock_wait_timeout=5", DSNForUser("root", "pw", "test"))
}
