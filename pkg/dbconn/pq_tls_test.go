package dbconn

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const pqRDSDSN = "u:p@tcp(db.cluster-abc.us-east-1.rds.amazonaws.com:3306)/app"

// RequirePQTLS is refused, before any dial, with a TLS mode that could connect
// in plaintext, on both the SQL and the binlog path. The modes that verify the
// server are accepted.
func TestRequirePQTLSRejectsModesThatAllowPlaintext(t *testing.T) {
	for _, mode := range []string{"PREFERRED", "preferred", "DISABLED", ""} {
		cfg := &DBConfig{TLSMode: mode, RequirePQTLS: true}
		_, err := New(pqRDSDSN, cfg)
		require.ErrorIs(t, err, errPQTLSMode, "SQL connection with --tls-mode %q", mode)
		_, err = GetTLSConfigForBinlog(cfg, "db.cluster-abc.us-east-1.rds.amazonaws.com")
		require.ErrorIs(t, err, errPQTLSMode, "binlog connection with --tls-mode %q", mode)
	}
	for _, mode := range []string{"REQUIRED", "VERIFY_CA", "verify_identity"} {
		assert.NoError(t, checkPQTLSMode(&DBConfig{TLSMode: mode, RequirePQTLS: true}), "--tls-mode %q", mode)
	}
}

// The SQL DSN carries requirePQTLS only when it is asked for, so the driver
// enforces it; and the driver accepts the TLS config spirit picks for an RDS
// host under REQUIRED.
func TestNewDSNCarriesRequirePQTLS(t *testing.T) {
	dsn, err := newDSN(pqRDSDSN, &DBConfig{TLSMode: "REQUIRED", RequirePQTLS: true})
	require.NoError(t, err)
	cfg, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	assert.True(t, cfg.RequirePQTLS)

	dsn, err = newDSN(pqRDSDSN, &DBConfig{TLSMode: "REQUIRED"})
	require.NoError(t, err)
	cfg, err = mysql.ParseDSN(dsn)
	require.NoError(t, err)
	assert.False(t, cfg.RequirePQTLS)
}

// REQUIRED against a host that is not RDS encrypts without verifying the
// server, so it cannot carry a post-quantum requirement on either path.
func TestRequirePQTLSRejectsUnverifiedServer(t *testing.T) {
	cfg := &DBConfig{TLSMode: "REQUIRED", RequirePQTLS: true}
	_, err := GetTLSConfigForBinlog(cfg, "mysql.internal.example")
	require.ErrorIs(t, err, errPQTLSMode)

	dsn, err := newDSN("u:p@tcp(mysql.internal.example:3306)/app", cfg)
	require.NoError(t, err)
	_, err = mysql.ParseDSN(dsn)
	require.Error(t, err, "the driver accepted requirePQTLS over a TLS config that skips verification")
}

// The binlog TLS config completes a handshake with a server that supports
// X25519MLKEM768 and refuses one that offers only classical key exchange.
func TestBinlogTLSConfigRequiresPostQuantumHandshake(t *testing.T) {
	handshake := func(t *testing.T, serverCurves []tls.CurveID) (tls.ConnectionState, error) {
		t.Helper()
		srv := httptest.NewUnstartedServer(http.NotFoundHandler())
		srv.TLS = &tls.Config{CurvePreferences: serverCurves}
		srv.StartTLS()
		t.Cleanup(srv.Close)

		base := srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
		base.ServerName = "127.0.0.1"
		client, err := requirePQTLS(base)
		require.NoError(t, err)
		assert.Equal(t, []tls.CurveID{tls.X25519MLKEM768}, client.CurvePreferences)
		assert.Equal(t, uint16(tls.VersionTLS13), client.MinVersion)

		dialer := &tls.Dialer{Config: client}
		conn, err := dialer.DialContext(t.Context(), "tcp", srv.Listener.Addr().String())
		if err != nil {
			return tls.ConnectionState{}, err
		}
		defer utils.CloseAndLog(conn)
		return conn.(*tls.Conn).ConnectionState(), nil
	}

	state, err := handshake(t, nil)
	require.NoError(t, err)
	assert.Equal(t, tls.X25519MLKEM768, state.CurveID)

	_, err = handshake(t, []tls.CurveID{tls.X25519, tls.CurveP256})
	require.Error(t, err, "connected to a server without post-quantum key exchange")
	// crypto/tls reports only the server's alert; the binlog client explains it
	// as the driver does a refused SQL handshake.
	require.NotErrorIs(t, err, mysql.ErrNoPQTLS)
	explained := ExplainPQTLSError(&DBConfig{RequirePQTLS: true}, err)
	require.ErrorIs(t, explained, mysql.ErrNoPQTLS)
	require.ErrorIs(t, explained, err)
	require.ErrorContains(t, explained, "it may not support post-quantum key exchange")
	require.Equal(t, err, ExplainPQTLSError(&DBConfig{}, err), "explained without RequirePQTLS")
}

// The binlog config re-checks the negotiated curve after the handshake, so a
// handshake that completed on a classical curve is refused even if
// CurvePreferences were not honoured.
func TestBinlogTLSConfigVerifyConnectionRefusesClassicalCurve(t *testing.T) {
	client, err := requirePQTLS(&tls.Config{ServerName: "db.example.test"})
	require.NoError(t, err)
	require.ErrorIs(t, client.VerifyConnection(tls.ConnectionState{CurveID: tls.X25519}), mysql.ErrNoPQTLS)
	require.NoError(t, client.VerifyConnection(tls.ConnectionState{CurveID: tls.X25519MLKEM768}))
}

// REQUIRED with a custom CA does not verify the server on the SQL path, so it
// is refused before any dial, on both paths, naming the two flags.
func TestRequirePQTLSRejectsRequiredWithCustomCA(t *testing.T) {
	cfg := &DBConfig{TLSMode: "required", TLSCertificatePath: "/ca.pem", RequirePQTLS: true}
	_, err := New(pqRDSDSN, cfg)
	require.ErrorIs(t, err, errPQTLSMode)
	require.ErrorContains(t, err, "--tls-mode REQUIRED with --tls-ca")
	_, err = GetTLSConfigForBinlog(cfg, "db.cluster-abc.us-east-1.rds.amazonaws.com")
	require.ErrorIs(t, err, errPQTLSMode)
	require.ErrorContains(t, err, "--tls-mode REQUIRED with --tls-ca")
	// The verifying modes take a custom CA.
	assert.NoError(t, checkPQTLSMode(&DBConfig{TLSMode: "VERIFY_CA", TLSCertificatePath: "/ca.pem", RequirePQTLS: true}))
}

func TestDSNRequiresPQTLS(t *testing.T) {
	assert.True(t, DSNRequiresPQTLS(pqRDSDSN+"?requirePQTLS=true"))
	assert.False(t, DSNRequiresPQTLS(pqRDSDSN))
	assert.False(t, DSNRequiresPQTLS(""))
	assert.False(t, DSNRequiresPQTLS("not a dsn?requirePQTLS=true"))
}
