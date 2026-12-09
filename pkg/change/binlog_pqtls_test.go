package change

import (
	"crypto/tls"
	"database/sql"
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	mysql2 "github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
	"github.com/stretchr/testify/require"
)

// A binlog connection under RequirePQTLS that a server without post-quantum
// key exchange refuses names the cause, as the driver does for a refused SQL
// connection, rather than returning crypto/tls's bare handshake_failure alert.
func TestBinlogStartExplainsRefusedPQTLSHandshake(t *testing.T) {
	// A MySQL protocol endpoint whose TLS offers only classical key exchange,
	// with a certificate the client's VERIFY_CA trusts.
	hs := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(hs.Close)
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: hs.Certificate().Raw}), 0o600))
	srv := server.NewServer("8.0.33", mysql.DEFAULT_COLLATION_ID, mysql.AUTH_NATIVE_PASSWORD, nil, &tls.Config{
		Certificates:     hs.TLS.Certificates,
		CurvePreferences: []tls.CurveID{tls.X25519, tls.CurveP256},
	})
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan struct{})
	t.Cleanup(func() {
		utils.CloseAndLog(ln)
		<-done
	})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			// The TLS handshake fails; the client reports it.
			_, _ = srv.NewConn(conn, "u", "p", &server.EmptyHandler{})
			utils.CloseAndLog(conn)
		}
	}()

	// The start position is read from the real test server.
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(db) })

	for name, newClient := range map[string]func(*sql.DB, string, string, string, applier.StreamedChangesWriter, *ClientConfig) Source{
		"file and position": NewBinlogClient,
		"GTID":              NewGTIDClient,
	} {
		t.Run(name, func(t *testing.T) {
			conf := NewClientDefaultConfig()
			conf.DBConfig = &dbconn.DBConfig{TLSMode: "VERIFY_CA", TLSCertificatePath: caPath, RequirePQTLS: true}
			client := newClient(db, ln.Addr().String(), "u", "p", nil, conf)
			defer client.Close()
			requireExplained := func(err error) {
				t.Helper()
				require.ErrorIs(t, err, mysql2.ErrNoPQTLS)
				require.ErrorContains(t, err, "it may not support post-quantum key exchange")
				require.ErrorContains(t, err, "handshake failure")
			}
			requireExplained(client.Start(t.Context()))
			// A reconnect after a stream failure reuses the config Start
			// prepared and must explain the refusal the same way.
			requireExplained(client.(interface{ recreateStreamer() error }).recreateStreamer())
		})
	}
}
