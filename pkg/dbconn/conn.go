package dbconn

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/block/mysql"
)

// DriverName is the database/sql driver spirit opens every connection with.
//
// It is exported because it is part of this package's contract, not an
// implementation detail: EnhanceDSNWithTLS returns a DSN whose tls= name
// refers to an entry this package registered, and a driver's TLS registry is
// a package-level global. A consumer that opens such a DSN with a different
// driver gets "invalid value / unknown config name: rds" at connect time —
// an error that says nothing about drivers. Open it with sql.Open(
// dbconn.DriverName, ...) and that stays correct through any future move.
const DriverName = "block-mysql"

const (
	rdsTLSConfigName      = "rds"
	customTLSConfigName   = "custom"
	requiredTLSConfigName = "required"
	verifyCATLSConfigName = "verify_ca"
	verifyIDTLSConfigName = "verify_identity"

	// tlsDisabledConfigName is the DSN's explicit "no TLS" value. Unlike the
	// names above it is not something this package registers — the driver
	// understands it directly — and unlike an empty tls= it survives the
	// driver's RDS auto-TLS. See the DISABLED branch of newDSN.
	tlsDisabledConfigName = "false"
)

// maxConnLifetime is the default maximum lifetime for pooled connections.
// It is a var (not a const) only so tests can shorten it; production code
// must not modify it. Note that pools holding session-scoped state (such as
// the advisory lock's GET_LOCK) are deliberately exempted from this limit —
// see NewAdvisoryLock.
var maxConnLifetime = time.Minute * 3

// connectTimeout bounds the ping that New uses to validate a new pool. That
// ping opens the first connection, so it covers the whole connection phase:
// dial, TLS, authentication and the session variables set from the DSN. The
// driver's own timeout= and readTimeout= DSN options are off unless the DSN
// sets them, and timeout= only covers the dial, so without this a server that
// accepts the TCP connection but never completes the handshake blocks New
// forever. A live server completes the handshake in milliseconds, so 30s
// only fires on a server that is stalled or unreachable. A DSN that sets
// timeout= gets that value added on top: the dial runs under the same context,
// so without the addition a slow dial would eat into the handshake's budget.
const connectTimeout = 30 * time.Second

// sessionWaitTimeout is the wait_timeout, in seconds, set on every spirit
// connection. The server default is 8 hours, so a spirit process that froze or
// lost its network while holding LOCK TABLES could keep the tables locked that
// long. With 10 minutes MySQL closes the idle session, and releases its locks,
// much sooner. Pooled connections are recycled after maxConnLifetime, the
// checksum's snapshot transactions ping at an interval derived from
// wait_timeout (see NewTrxPool), and the advisory lock is refreshed every
// minute. A TableLock session is not refreshed: it is idle from LOCK TABLES
// until the next statement sent on it. A move's cutover sends nothing on its
// source lock sessions while it flushes the change feeds and runs the caller's
// traffic switch, and the reverse cutover does the same with its target locks.
// If that takes longer than 10 minutes, MySQL closes the session and releases
// the locks. This limit is documented on move's cutover callbacks.
const sessionWaitTimeout = 600

// SetPoolSize sets a pool's connection limit, keeping the idle limit equal to
// it. Both must move together: database/sql closes a connection returned to a
// pool whose free list already holds MaxIdleConns entries, so an idle limit
// below the open limit turns every release past that point into a close and
// every subsequent acquire into a fresh dial, TLS handshake and MySQL auth.
// The copy phase is exactly that workload — up to a few hundred write and read
// workers cycling connections continuously — and the churn is invisible in the
// status block, which does not report pool internals at all.
//
// Holding the connections idle instead costs nothing the caller has not
// already reserved: SetMaxOpenConns is the budget, and this only stops the pool
// from throwing away what it is entitled to keep. Note that connections are
// still recycled on maxConnLifetime, which this does not change.
//
// n <= 0 means unlimited to SetMaxOpenConns; pass it through unchanged (and
// leave the idle limit alone, since "unlimited idle" is not expressible) rather
// than silently reinterpreting it.
func SetPoolSize(db *sql.DB, n int) {
	db.SetMaxOpenConns(n)
	if n > 0 {
		db.SetMaxIdleConns(n)
	}
}

// ClosePool closes db and reports connections still checked out of it, naming
// the pool. database/sql's Close closes only idle connections: one that a
// caller has not returned keeps its server session, and any lock that session
// holds, until it is returned. A runner's Close joins every goroutine that uses
// its pools before closing them, so a connection still checked out afterwards
// was leaked, and whatever the session holds would otherwise surface later as
// another statement's lock wait.
func ClosePool(db *sql.DB, name string) error {
	err := db.Close()
	if inUse := db.Stats().InUse; inUse > 0 {
		err = errors.Join(err, fmt.Errorf("%s pool: %d connection(s) still checked out after close; their sessions outlive it", name, inUse))
	}
	return err
}

var once sync.Once

// IsRDSHost reports whether host is an Amazon RDS or Aurora endpoint.
//
// [DriverName] applies verified TLS to such a host by itself, so the
// database/sql paths in this package no longer need to ask. It stays exported
// and in use for two reasons: [GetTLSConfigForBinlog] serves the go-mysql
// binlog client, which is not a database/sql connection and so is not covered
// by the driver; and block/schemabot calls it to decide a TLS mode.
//
// Two things changed by delegating. The match is now case-insensitive, which is
// a fix — DNS is case-insensitive, nothing normalizes the host, and a
// hostname that arrives uppercased is the same endpoint. And GovCloud and
// China endpoints now report false, because the bundle behind
// [NewTLSConfig] contains no roots for either partition, so verifying against
// it could only ever fail. Reach those with --tls-certificate-path and that
// partition's own bundle.
func IsRDSHost(host string) bool {
	return mysql.IsRDSAddr(host)
}

// NewTLSConfig returns a TLS config that verifies an Amazon RDS or Aurora
// server against the RDS root bundle.
//
// The bundle and the pool behind this used to be spirit's own — an embedded
// copy of global-bundle.pem plus an x509.CertPool built from it. Both now come
// from [DriverName], which carries the same bundle for its own auto-TLS, so
// there is one copy to refresh instead of two that can drift apart.
//
// Each call returns a config with its own RootCAs, so callers may modify the
// result (GetTLSConfigForBinlog sets ServerName on it). It also pins
// MinVersion to TLS 1.2, which spirit's version did not.
func NewTLSConfig() *tls.Config {
	return mysql.RDSTLSConfig()
}

// NewCustomTLSConfig creates a TLS config based on SSL mode and certificate data.
//
// An empty certData means "use the RDS roots", which is the fallback for a
// host that is not recognizably RDS and for which no --tls-certificate-path was
// given. That fallback is inherited behaviour and is rarely what anyone wants:
// a non-RDS server will not present an RDS-issued certificate, so VERIFY_CA
// and VERIFY_IDENTITY against it fail by construction. It is preserved here
// rather than changed, because tightening it is a behaviour change that
// belongs in its own commit.
func NewCustomTLSConfig(certData []byte, sslMode string) *tls.Config {
	var caCertPool *x509.CertPool
	if len(certData) == 0 {
		// The driver's RDS roots, and a private copy of the pool: the switch
		// below hands it to callers who may append to it, and x509.CertPool has
		// no copy-on-write.
		caCertPool = mysql.RDSTLSConfig().RootCAs
	} else {
		caCertPool = x509.NewCertPool()
		caCertPool.AppendCertsFromPEM(certData)
	}

	switch strings.ToUpper(sslMode) {
	case "DISABLED":
		// This shouldn't be called for DISABLED mode, but handle gracefully
		return nil
	case "PREFERRED":
		// Encryption only - no certificate verification at all
		return &tls.Config{
			InsecureSkipVerify: true,
		}
	case "REQUIRED":
		// Encryption only - no certificate verification but could use RootCAs for fallback
		return &tls.Config{
			RootCAs:            caCertPool,
			InsecureSkipVerify: true,
		}
	case "VERIFY_CA":
		// Verify certificate against CA, but allow hostname mismatches
		return &tls.Config{
			RootCAs:            caCertPool,
			InsecureSkipVerify: true, // Skip all default verification
			VerifyPeerCertificate: func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
				// Custom verification that validates certificate chain but skips hostname
				if len(rawCerts) == 0 {
					return errors.New("no certificates provided")
				}

				// Parse all certificates in the chain
				var certs []*x509.Certificate
				for _, rawCert := range rawCerts {
					cert, err := x509.ParseCertificate(rawCert)
					if err != nil {
						return fmt.Errorf("failed to parse certificate: %w", err)
					}
					certs = append(certs, cert)
				}

				// Create intermediate pool from the chain (excluding leaf)
				intermediates := x509.NewCertPool()
				for _, cert := range certs[1:] {
					intermediates.AddCert(cert)
				}

				// Verify the certificate chain against our CA pool
				opts := x509.VerifyOptions{
					Roots:         caCertPool,
					Intermediates: intermediates,
					// Don't set DNSName to skip hostname verification
				}

				_, err := certs[0].Verify(opts)
				if err != nil {
					return fmt.Errorf("certificate verification failed: %w", err)
				}

				return nil // Certificate is valid
			},
		}
	case "VERIFY_IDENTITY":
		// Full verification including hostname
		return &tls.Config{
			RootCAs:            caCertPool,
			InsecureSkipVerify: false,
		}
	default:
		// Default to PREFERRED behavior - encryption only, no certificate verification
		return &tls.Config{
			InsecureSkipVerify: true,
		}
	}
}

// LoadCertificateFromFile loads certificate data from a file
func LoadCertificateFromFile(filePath string) ([]byte, error) {
	return os.ReadFile(filePath)
}

// initRDSTLS registers the RDS trust store under rdsTLSConfigName.
//
// The registration survives the driver's own auto-TLS because the name is part
// of this package's contract, not an internal detail: EnhanceDSNWithTLS returns
// DSNs carrying tls=rds, so a consumer must open them with [DriverName].
//
// That is a requirement, not a reassurance. A TLS registry is a package global
// of whichever driver package registered it, so a consumer that opens a
// tls=rds DSN with upstream go-sql-driver fails in ParseDSN with "invalid value
// / unknown config name: rds" — before any dial, on every RDS host. Since this
// package moved to github.com/block/mysql, "the same driver" means block/mysql.
// block/schemabot is the consumer that does this; it is switching to
// block/mysql alongside this change, which is what keeps it working.
func initRDSTLS() error {
	var err error
	once.Do(func() {
		err = mysql.RegisterTLSConfig(rdsTLSConfigName, NewTLSConfig())
	})
	return err
}

// initCustomTLS initializes a custom TLS configuration based on SSL mode
func initCustomTLS(config *DBConfig) error {
	var certData []byte
	var err error

	if config.TLSCertificatePath != "" {
		certData, err = LoadCertificateFromFile(config.TLSCertificatePath)
		if err != nil {
			return err
		}
		// An empty file is an error, not a fallback. NewCustomTLSConfig reads
		// no bytes as "use the RDS roots", which is right for a caller that
		// named no path but wrong for one that named a path to a truncated or
		// not-yet-populated private CA: that operator asked to verify against
		// their own root and would silently get Amazon's instead, with a
		// connection that succeeds. Only the path is distinguishable from the
		// bytes, so this has to be caught here.
		if len(certData) == 0 {
			return fmt.Errorf("TLS certificate file %q is empty; expected PEM-encoded CA certificates", config.TLSCertificatePath)
		}
	}
	// Otherwise certData stays nil, which NewCustomTLSConfig reads as "use the
	// RDS roots" — the same fallback as before, now sourced from the driver.

	tlsConfig := NewCustomTLSConfig(certData, config.TLSMode)
	if tlsConfig != nil {
		// Use mode-specific config names to avoid conflicts
		configName := getTLSConfigName(config.TLSMode)
		err = mysql.RegisterTLSConfig(configName, tlsConfig)
		// Ignore "TLS config already registered" errors for tests
		if err != nil && strings.Contains(err.Error(), "already registered") {
			err = nil
		}
	}
	return err
}

// getTLSConfigName returns the appropriate TLS config name for the mode
func getTLSConfigName(mode string) string {
	switch strings.ToUpper(mode) {
	case "DISABLED":
		// This should never be called for DISABLED mode, but handle gracefully
		return ""
	case "PREFERRED":
		return customTLSConfigName
	case "REQUIRED":
		return requiredTLSConfigName
	case "VERIFY_CA":
		return verifyCATLSConfigName
	case "VERIFY_IDENTITY":
		return verifyIDTLSConfigName
	default:
		// Unknown modes default to custom behavior
		return customTLSConfigName
	}
}

// sqlMode is the sql_mode of every spirit session, and strictSQLMode the
// modes DBConfig.StrictSQLMode adds to it. See newDSN for why spirit sets
// sql_mode at all, and DBConfig.StrictSQLMode for when a caller wants strict.
const (
	sqlMode       = "NO_AUTO_VALUE_ON_ZERO"
	strictSQLMode = "STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION"
)

// sessionSQLMode returns the quoted sql_mode value newDSN sets for config.
func sessionSQLMode(config *DBConfig) string {
	if config.StrictSQLMode {
		return `"` + sqlMode + "," + strictSQLMode + `"`
	}
	return `"` + sqlMode + `"`
}

// newDSN returns a new DSN to be used to connect to MySQL.
// It accepts a DSN as input and appends TLS configuration
// based on the provided configuration and host detection.
func newDSN(dsn string, config *DBConfig) (string, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", err
	}

	// Determine TLS configuration strategy based on SSL mode,
	// but only if the DSN doesn't already have explicit TLS configuration.
	if cfg.TLSConfig == "" {
		switch strings.ToUpper(config.TLSMode) {
		case "DISABLED":
			// No TLS — and it has to be said out loud rather than left blank.
			//
			// [DriverName] applies verified TLS to an RDS address when the DSN
			// asks for nothing, so leaving TLSConfig empty here would hand
			// --tls-mode=DISABLED users on RDS a TLS connection: exactly the
			// opposite of what they asked for, from a driver upgrade, with no
			// error to notice. "false" is the DSN's explicit off switch, which
			// the driver honours and its auto-TLS declines to override.
			cfg.TLSConfig = tlsDisabledConfigName

		case "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY":
			// TLS with certificate selection - determine which certificate to use
			switch {
			case config.TLSCertificatePath != "":
				// Use custom certificate
				if err = initCustomTLS(config); err != nil {
					return "", err
				}
				cfg.TLSConfig = getTLSConfigName(config.TLSMode)
			case IsRDSHost(cfg.Addr):
				// Use RDS certificate for RDS hosts
				if err = initRDSTLS(); err != nil {
					return "", err
				}
				cfg.TLSConfig = rdsTLSConfigName
			default:
				// Use the RDS roots as fallback for non-RDS hosts
				if err = initCustomTLS(config); err != nil {
					return "", err
				}
				cfg.TLSConfig = getTLSConfigName(config.TLSMode)
			}

		case "PREFERRED":
			fallthrough // Use same logic as default case

		default:
			// PREFERRED and unknown modes - use permissive TLS behavior
			// For RDS hosts, use RDS certificate. For others, use the RDS roots as fallback
			if IsRDSHost(cfg.Addr) {
				if err = initRDSTLS(); err != nil {
					return "", err
				}
				cfg.TLSConfig = rdsTLSConfigName
			} else {
				// Use the RDS roots as fallback for non-RDS hosts
				if err = initCustomTLS(config); err != nil {
					return "", err
				}
				cfg.TLSConfig = getTLSConfigName(config.TLSMode)
			}
		}
	} // end if cfg.TLSConfig == ""

	// Set session variables via Params map.
	//
	// Spirit overrides sql_mode on every connection. This looks ill-advised
	// at first glance — but the user may have inserted data with a more
	// permissive mode than the server's current default, and we need to be
	// able to reproduce that data exactly when copying. Standard tools take
	// the same approach: WordPress / Drupal change sql_mode, mysqldump
	// overrides it, etc. Historically Spirit set it to the empty string for
	// the most permissive copy possible.
	//
	// We now set it to exactly one mode: NO_AUTO_VALUE_ON_ZERO. Without
	// this mode, MySQL rewrites a literal 0 in an AUTO_INCREMENT column to
	// the next sequence value on INSERT/REPLACE. That silently corrupts a
	// MODIFY ... AUTO_INCREMENT migration of a column whose source data
	// already contains 0: the row at pk=0 ends up at a different pk in the
	// new table, and neither the copier's INSERT IGNORE nor the
	// checksum recopy can undo it (each retry re-allocates a fresh
	// auto-inc value). NO_AUTO_VALUE_ON_ZERO is otherwise a no-op (it
	// only affects literal-0 inserts into AUTO_INCREMENT columns), so it
	// is safe to enable on every connection — copier, checksum recopy,
	// binlog applier. A caller that runs native DDL with whatever algorithm
	// the server picks adds strict mode with DBConfig.StrictSQLMode.
	if cfg.Params == nil {
		cfg.Params = make(map[string]string)
	}
	cfg.Params["sql_mode"] = sessionSQLMode(config)
	cfg.Params["time_zone"] = `"+00:00"`
	if config.ServerTimeZone {
		// The driver sends each param as SET name=value, so this copies
		// the global value into the session.
		cfg.Params["time_zone"] = "@@GLOBAL.time_zone"
	}
	cfg.Params["innodb_lock_wait_timeout"] = strconv.Itoa(config.InnodbLockWaitTimeout)
	cfg.Params["lock_wait_timeout"] = strconv.Itoa(config.LockWaitTimeout)
	cfg.Params["range_optimizer_max_mem_size"] = strconv.FormatInt(config.RangeOptimizerMaxMemSize, 10)
	cfg.Params["transaction_isolation"] = `"read-committed"`
	cfg.Params["wait_timeout"] = strconv.Itoa(sessionWaitTimeout)
	// go driver charset option, sets:
	// character_set_client, character_set_connection, character_set_results
	cfg.Params["charset"] = "utf8mb4"

	// Set driver options directly on the config struct.
	cfg.Collation = "utf8mb4_bin"
	// Note: there is no rejectReadOnly to set. [DriverName] recycles a
	// connection that reports a read-only error unconditionally — the option
	// and its default-off are gone — so the blue/green and Aurora-failover
	// protection spirit used to opt into is now simply how the driver behaves.
	// Always interpolate query arguments in the client. A query that passes
	// "?" arguments is then sent as one text query, and never prepared on
	// the server, where each prepared statement holds one of the server's
	// max_prepared_stmt_count slots. While other clients hold every slot, a
	// server-side PREPARE fails with error 1461. The driver still prepares on
	// the server when it cannot interpolate (see interpolateParams in
	// github.com/block/mysql): a "?" count that does not match the
	// arguments, an argument type it does not handle, or a result larger
	// than max_allowed_packet.
	cfg.InterpolateParams = true
	// Use the server's max_allowed_packet as the driver's packet limit
	// instead of the driver's fixed 64 MiB default, unless the DSN sets a
	// different value. A DSN that sets exactly the default (67108864) cannot
	// be told apart from one that sets nothing, so it also reads the server's.
	// Spirit writes a row as one VALUES tuple, so a row with a large blob can
	// render a statement over 64 MiB that the server would accept, and the
	// driver refused it with ErrPktTooLarge on every retry whatever the server
	// was set to. With 0 the driver reads @@max_allowed_packet when it
	// connects (one query per new connection), so raising the server variable
	// is the whole remedy, and a statement over it still fails fast in the
	// driver with ErrPktTooLarge rather than as a connection the server
	// closed mid-write.
	if cfg.MaxAllowedPacket == mysql.NewConfig().MaxAllowedPacket {
		cfg.MaxAllowedPacket = 0
	}
	// Allow cleartext password authentication only when the connection is
	// actually encrypted (required for AWS RDS IAM auth, safe because the
	// connection uses TLS).
	//
	// Checking against tlsDisabledConfigName as well as "" is load-bearing:
	// DISABLED now writes tls=false rather than leaving the field empty, and a
	// bare `!= ""` would read that as "TLS is on" and start sending passwords
	// in the clear over a plaintext connection.
	cfg.AllowCleartextPasswords = cfg.TLSConfig != "" && cfg.TLSConfig != tlsDisabledConfigName
	cfg.AllowNativePasswords = true
	// The driver enforces the requirement, and rejects the DSN when its TLS
	// settings could connect without it. A DSN that already asks for it keeps
	// it whatever the config says.
	if config.RequirePQTLS {
		cfg.RequirePQTLS = true
	}

	return cfg.FormatDSN(), nil
}

// isTLSUnsupportedByServer reports whether err indicates that the MySQL server
// does not support TLS at all — i.e. the server's handshake advertised no
// CLIENT_SSL capability while the client requested TLS. go-sql-driver returns
// the sentinel mysql.ErrNoTLS ("TLS requested but server does not support TLS")
// in exactly this case (see packets.go handleAuthResult / readHandshakePacket).
//
// This is the ONLY condition under which PREFERRED mode is allowed to silently
// downgrade the connection to plaintext. Every other failure — a network
// timeout, max_connections exhaustion, bad credentials (1045), or a
// certificate-verification failure (which is how PREFERRED behaves against RDS
// hosts, where it uses the fully-verifying rds config) — is a genuine error
// that must propagate, not be papered over with an unencrypted connection.
func isTLSUnsupportedByServer(err error) bool {
	return errors.Is(err, mysql.ErrNoTLS)
}

// pingWithTimeout validates db by opening its first connection, giving up
// after timeout or when ctx is done. See connectTimeout.
func pingWithTimeout(ctx context.Context, db *sql.DB, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return db.PingContext(ctx)
}

// New is similar to sql.Open except we take the inputDSN and
// append additional options to it to standardize the connection.
// It will also ping the connection to ensure it is valid.
func New(inputDSN string, config *DBConfig) (db *sql.DB, err error) {
	return NewWithConnectionType(inputDSN, config, "main database")
}

// NewWithConnectionType is like New but includes context about the connection type for better error messages
func NewWithConnectionType(inputDSN string, config *DBConfig, connectionType string) (db *sql.DB, err error) {
	return newWithConnectTimeout(context.Background(), inputDSN, config, connectionType, connectTimeout)
}

// MonitorPoolSize is the pool size MonitorOpener gives the Aurora monitor
// pool: both Aurora throttlers poll concurrently without serializing on one
// connection.
const MonitorPoolSize = 2

// MonitorOpener returns the throttler.AuroraSetup.OpenMonitor closure: it
// opens a MonitorPoolSize pool on dsn from a copy of cfg (cfg is never
// mutated), labelled label in connect errors. The throttler package does not
// import dbconn, so the runners pass it this.
func MonitorOpener(dsn string, cfg *DBConfig, label string) func() (*sql.DB, error) {
	return func() (*sql.DB, error) {
		monitorCfg := *cfg // shallow copy; MaxOpenConnections is value-typed
		monitorCfg.MaxOpenConnections = MonitorPoolSize
		return NewWithConnectionType(dsn, &monitorCfg, label)
	}
}

// NewContext is like New, but the connect-time ping also ends when ctx is
// done, so a caller that is shutting down is not held for up to
// connectTimeout by a server that never completes the handshake.
func NewContext(ctx context.Context, inputDSN string, config *DBConfig) (db *sql.DB, err error) {
	return newWithConnectTimeout(ctx, inputDSN, config, "main database", connectTimeout)
}

// newWithConnectTimeout is NewWithConnectionType with the ping's parent
// context and deadline as parameters, so tests can shorten the deadline
// without mutating shared state.
func newWithConnectTimeout(ctx context.Context, inputDSN string, config *DBConfig, connectionType string, timeout time.Duration) (db *sql.DB, err error) {
	// Normalize the TLS mode once, up front, so every comparison and switch
	// below (and in newDSN) is case-insensitive. The CLI documents --tls-mode
	// as case-insensitive, so e.g. "preferred" must behave exactly like
	// "PREFERRED" rather than falling through to a default branch.
	if config != nil {
		configNorm := *config
		configNorm.TLSMode = strings.ToUpper(config.TLSMode)
		config = &configNorm
	}
	if err := checkPQTLSMode(config); err != nil {
		return nil, err
	}
	dsn, err := newDSN(inputDSN, config)
	if err != nil {
		return nil, err
	}
	// The dial runs under the ping's context, and a DSN timeout= only bounds
	// the dial. Add it on top of the handshake budget rather than taking the
	// larger of the two, so a slow dial cannot use up the time the handshake
	// needs.
	if cfg, err := mysql.ParseDSN(dsn); err == nil && cfg.Timeout > 0 {
		timeout += cfg.Timeout
	}
	defer func() {
		if db != nil && err == nil { // successful connection
			// There are many different ways we create a DB connection.
			// Ensure we change conn settings in all code paths.
			SetPoolSize(db, config.MaxOpenConnections)
			db.SetConnMaxLifetime(maxConnLifetime)
		}
	}()
	// For PREFERRED mode, implement fallback behavior
	if config.TLSMode == "PREFERRED" {
		// First try with TLS
		db, err := openPool(dsn)
		if err == nil {
			if pingErr := pingWithTimeout(ctx, db, timeout); pingErr == nil {
				// TLS connection successful
				return db, nil
			} else {
				_ = db.Close()
				// Only fall back to plaintext when the server genuinely does
				// not support TLS. Any other ping failure (timeout, auth,
				// max_connections, certificate verification) must propagate —
				// silently downgrading the whole pool to plaintext on those
				// would be a security regression and would mask real errors.
				if !isTLSUnsupportedByServer(pingErr) {
					return nil, fmt.Errorf("[%s-CONNECTION] ping failed: %w", strings.ToUpper(strings.ReplaceAll(connectionType, " ", "-")), pingErr)
				}
				slog.Warn("server does not support TLS; PREFERRED mode is downgrading this connection to plaintext",
					"connection_type", connectionType)
			}
		} else {
			// openPool only parses the DSN; a non-nil error here means the
			// DSN itself is bad, so there is nothing to ping or fall back to.
			return nil, fmt.Errorf("failed to open %s connection: %w", connectionType, err)
		}

		// TLS is unsupported by the server, try without TLS by rebuilding the
		// DSN with TLS disabled.
		// We must use newDSN (not createFallbackDSN on the raw inputDSN) so that
		// all critical session variables (sql_mode, time_zone, charset, rejectReadOnly, etc.)
		// are included in the fallback connection.
		configCopy := *config
		configCopy.TLSMode = "DISABLED"

		fallbackDSN, err := newDSN(inputDSN, &configCopy)
		if err != nil {
			return nil, fmt.Errorf("failed to create fallback DSN for %s connection: %w", connectionType, err)
		}

		db, err = openPool(fallbackDSN)
		if err != nil {
			return nil, fmt.Errorf("failed to open fallback %s connection: %w", connectionType, err)
		}
		if err := pingWithTimeout(ctx, db, timeout); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("[%s-CONNECTION-FALLBACK] ping failed: %w", strings.ToUpper(strings.ReplaceAll(connectionType, " ", "-")), err)
		}
		return db, nil
	}

	// For all other modes, use standard connection
	db, err = openPool(dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open %s connection: %w", connectionType, err)
	}
	if err := pingWithTimeout(ctx, db, timeout); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("[%s-CONNECTION] ping failed: %w", strings.ToUpper(strings.ReplaceAll(connectionType, " ", "-")), err)
	}
	return db, nil
}

// EnhanceDSNWithTLS enhances a DSN with TLS settings from the provided config
// if the DSN doesn't already contain TLS parameters.
// This allows replica connections to inherit TLS settings from the main connection
// while still respecting explicit TLS configuration in the DSN.
//
// The returned DSN names a TLS configuration registered in [DriverName]'s
// registry. Open it with that driver: a caller that hands the result to a
// different one fails at connect time with "invalid value / unknown config
// name", because TLS registries are per-driver package globals rather than
// anything the DSN carries.
//
// This settles TLS and nothing else. The settings a spirit connection also
// needs — interpolation, cleartext-password gating, session variables — are
// applied by newDSN, so they reach a connection only via [New]. Spirit's own
// replica path passes this result to [NewWithConnectionType] for exactly that
// reason; a consumer that opens the result directly owns the rest itself.
func EnhanceDSNWithTLS(inputDSN string, config *DBConfig) (string, error) {
	// A nil config is "the caller said nothing about TLS", which is not the
	// same as asking for none: leave the DSN alone and let whatever opens it
	// decide. DISABLED is an explicit request and is handled below, because on
	// an RDS host it now takes a positive `tls=false` to be honored.
	if config == nil {
		return inputDSN, nil
	}

	// Handle empty DSN
	if inputDSN == "" {
		return inputDSN, nil
	}

	cfg, err := mysql.ParseDSN(inputDSN)
	if err != nil {
		// Return original DSN for graceful degradation when parsing fails
		return inputDSN, nil //nolint:nilerr // Intentional graceful degradation
	}

	// If DSN already has TLS configuration, respect it. This outranks
	// DISABLED, matching addTLSParametersToDSN: the DSN is the more specific
	// statement of intent.
	if cfg.TLSConfig != "" {
		return inputDSN, nil
	}

	// TLSMode is documented as case-insensitive; compare on the upper-cased
	// value so a lowercase "disabled" is honored here too.
	//
	// DISABLED used to return inputDSN untouched. That is no longer the same
	// thing as "no TLS": the driver applies TLS to an RDS address when the DSN
	// asked for nothing, so returning a DSN with no `tls=` at all handed
	// DISABLED callers the opposite of what they requested. Say it positively.
	// See newDSN, which carries the same fix for the other DSN producer.
	if strings.ToUpper(config.TLSMode) == "DISABLED" {
		cfg.TLSConfig = tlsDisabledConfigName
		return cfg.FormatDSN(), nil
	}

	// Enhance DSN with TLS settings from main config
	return addTLSParametersToDSN(inputDSN, config)
}

// addTLSParametersToDSN adds TLS parameters to a DSN based on the provided config
func addTLSParametersToDSN(dsn string, config *DBConfig) (string, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return dsn, err // Return original DSN with error if parsing fails
	}

	// If DSN already has explicit TLS configuration, preserve it
	if cfg.TLSConfig != "" {
		return cfg.FormatDSN(), nil
	}

	// Initialize TLS configurations if needed
	var tlsParam string
	switch strings.ToUpper(config.TLSMode) {
	case "DISABLED":
		// tls=false, not an untouched DSN: the driver reads "no tls= at all"
		// as permission to apply RDS auto-TLS, so silence here would enable
		// TLS on exactly the hosts DISABLED matters for.
		cfg.TLSConfig = tlsDisabledConfigName
		return cfg.FormatDSN(), nil
	case "PREFERRED":
		// For PREFERRED mode, we need to setup custom TLS config
		if err := initCustomTLS(config); err != nil {
			return dsn, err
		}
		tlsParam = customTLSConfigName
	case "REQUIRED":
		if IsRDSHost(cfg.Addr) {
			if err := initRDSTLS(); err != nil {
				return dsn, err
			}
			tlsParam = rdsTLSConfigName
		} else {
			if err := initCustomTLS(config); err != nil {
				return dsn, err
			}
			tlsParam = requiredTLSConfigName
		}
	case "VERIFY_CA":
		if err := initCustomTLS(config); err != nil {
			return dsn, err
		}
		tlsParam = verifyCATLSConfigName
	case "VERIFY_IDENTITY":
		if err := initCustomTLS(config); err != nil {
			return dsn, err
		}
		tlsParam = verifyIDTLSConfigName
	default:
		// For unknown modes, use PREFERRED logic
		if err := initCustomTLS(config); err != nil {
			return dsn, err
		}
		tlsParam = customTLSConfigName
	}

	// Add TLS parameter to DSN via parsed config to avoid issues with
	// special characters (e.g. ? or &) in the password
	cfg.TLSConfig = tlsParam
	return cfg.FormatDSN(), nil
}

// GetTLSConfigForBinlog creates a TLS config for binary log connections
// using the same logic as main database connections
func GetTLSConfigForBinlog(config *DBConfig, host string) (*tls.Config, error) {
	// TLSMode is documented as case-insensitive, so compare on the
	// upper-cased value. A lowercase "disabled" previously fell through the
	// exact "DISABLED" check below and into the default branch, which built a
	// PREFERRED-style TLS config for the binlog connection — that then failed
	// confusingly against a TLS-less server while the main pool worked.
	if err := checkPQTLSMode(config); err != nil {
		return nil, err
	}
	if config == nil || strings.ToUpper(config.TLSMode) == "DISABLED" {
		return nil, nil
	}

	var tlsConfig *tls.Config
	if strings.ToUpper(config.TLSMode) == "REQUIRED" && IsRDSHost(host) {
		if err := initRDSTLS(); err != nil {
			return nil, err
		}
		tlsConfig = NewTLSConfig()
	} else {
		// PREFERRED, VERIFY_CA, VERIFY_IDENTITY, REQUIRED against a non-RDS
		// host, and any unknown mode (treated as PREFERRED) all use the
		// custom config.
		if err := initCustomTLS(config); err != nil {
			return nil, err
		}
		var certData []byte
		if config.TLSCertificatePath != "" {
			var err error
			certData, err = LoadCertificateFromFile(config.TLSCertificatePath)
			if err != nil {
				return nil, fmt.Errorf("failed to load TLS certificate: %w", err)
			}
		}
		tlsConfig = NewCustomTLSConfig(certData, config.TLSMode)
	}

	// Special handling for RDS hosts when TLS config is disabled or nil
	if tlsConfig == nil && IsRDSHost(host) {
		tlsConfig = NewTLSConfig()
	}

	// Set ServerName for certificate verification if we have a TLS config
	if tlsConfig != nil {
		tlsConfig.ServerName = host
	}

	if config.RequirePQTLS {
		return requirePQTLS(tlsConfig)
	}
	return tlsConfig, nil
}

// errPQTLSMode is returned when DBConfig.RequirePQTLS is set with a TLSMode
// that allows plaintext or does not verify the server.
var errPQTLSMode = errors.New("require-pq-tls needs --tls-mode REQUIRED (against an RDS host), VERIFY_CA or VERIFY_IDENTITY")

// checkPQTLSMode rejects DBConfig.RequirePQTLS with a TLSMode that could
// connect without TLS. PREFERRED falls back to plaintext when the server has
// no TLS, and DISABLED never uses it. REQUIRED against a host that is not RDS
// does not verify the server, which the driver and requirePQTLS reject.
// REQUIRED with a custom CA does not verify the server on the SQL path even
// against an RDS host, while the binlog path verifies against the RDS roots,
// so it is refused here with the flags the operator typed.
func checkPQTLSMode(config *DBConfig) error {
	if config == nil || !config.RequirePQTLS {
		return nil
	}
	switch strings.ToUpper(config.TLSMode) {
	case "REQUIRED":
		if config.TLSCertificatePath != "" {
			return fmt.Errorf("%w; --tls-mode REQUIRED with --tls-ca does not verify the server, use --tls-mode VERIFY_CA or VERIFY_IDENTITY with --tls-ca", errPQTLSMode)
		}
		return nil
	case "VERIFY_CA", "VERIFY_IDENTITY":
		return nil
	}
	return fmt.Errorf("%w; got %q", errPQTLSMode, config.TLSMode)
}

// DSNRequiresPQTLS reports whether dsn asks for requirePQTLS itself. The
// driver enforces it on the SQL connections opened with that DSN, but the
// binlog connection's TLS config is built from DBConfig alone, so a runner
// that opens a binlog client for a DSN carries it into DBConfig.RequirePQTLS.
// A DSN that does not parse reports false; the caller's own parse reports it.
func DSNRequiresPQTLS(dsn string) bool {
	cfg, err := mysql.ParseDSN(dsn)
	return err == nil && cfg.RequirePQTLS
}

// pqCurves are the key exchanges a connection under RequirePQTLS offers.
var pqCurves = []tls.CurveID{tls.X25519MLKEM768}

// ExplainPQTLSError explains a binlog connection failure under
// DBConfig.RequirePQTLS the way the driver explains a refused SQL handshake:
// a server without post-quantum key exchange answers with a bare
// handshake_failure or protocol_version alert, which names neither cause. The
// returned error wraps mysql.ErrNoPQTLS and err. Any other error, or any error
// without RequirePQTLS, is returned unchanged.
func ExplainPQTLSError(config *DBConfig, err error) error {
	if err == nil || config == nil || !config.RequirePQTLS || errors.Is(err, mysql.ErrNoPQTLS) {
		return err
	}
	// crypto/tls creates this with errors.New before sending anything, when
	// none of the configured groups is enabled in this process.
	if strings.Contains(err.Error(), "tls: no supported elliptic curves for ECDHE") {
		return fmt.Errorf("%w (crypto/tls in this process has none of %v enabled; check GODEBUG=tlsmlkem and the Go version): %w", mysql.ErrNoPQTLS, pqCurves, err)
	}
	var opErr *net.OpError
	if !errors.As(err, &opErr) || opErr.Op != "remote error" || opErr.Err == nil {
		return err
	}
	// crypto/tls reports a received alert with an unexported type whose text
	// comes from the same table as the exported AlertError's.
	switch opErr.Err.Error() {
	case tls.AlertError(40).Error(), // handshake_failure
		tls.AlertError(70).Error(), // protocol_version
		tls.AlertError(71).Error(): // insufficient_security
		return fmt.Errorf("%w (server refused a TLS 1.3 handshake offering only %v; it may not support post-quantum key exchange): %w", mysql.ErrNoPQTLS, pqCurves, err)
	}
	return err
}

// requirePQTLS restricts the binlog connection's TLS config to post-quantum
// key exchanges, as the driver's requirePQTLS does for SQL connections, and
// confirms after the handshake that one was negotiated. The binlog client
// refuses to connect to a server without TLS once it has a TLS config.
func requirePQTLS(c *tls.Config) (*tls.Config, error) {
	if c == nil {
		return nil, errPQTLSMode
	}
	// Without server authentication an active attacker could terminate TLS
	// with a post-quantum handshake of its own.
	if c.InsecureSkipVerify && c.VerifyPeerCertificate == nil && c.VerifyConnection == nil {
		return nil, fmt.Errorf("%w: the binlog connection's TLS config does not verify the server", errPQTLSMode)
	}
	c = c.Clone()
	c.CurvePreferences = pqCurves
	c.MinVersion = tls.VersionTLS13
	verify := c.VerifyConnection
	c.VerifyConnection = func(cs tls.ConnectionState) error {
		if cs.CurveID != tls.X25519MLKEM768 {
			return fmt.Errorf("%w (binlog connection negotiated %v)", mysql.ErrNoPQTLS, cs.CurveID)
		}
		if verify != nil {
			return verify(cs)
		}
		return nil
	}
	return c, nil
}

// SplitDSNs splits a comma-separated list of DSNs into a slice, trimming
// surrounding whitespace and dropping empty entries. An empty input returns
// nil. (Used for the replica DSN list, but takes no position on what the
// individual DSNs mean.)
func SplitDSNs(dsnList string) []string {
	if dsnList == "" {
		return nil
	}
	parts := strings.Split(dsnList, ",")
	dsns := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			dsns = append(dsns, trimmed)
		}
	}
	return dsns
}

// RedactDSN returns dsn with the password masked, safe for logging. It keeps
// the username, host and parameters so logs stay useful, masking only the
// password and only when one was actually present. If the driver can't parse
// the DSN it still never echoes a password: it redacts the credentials section
// before '@', or — lacking '@' — masks from the first ':' (a malformed
// "user:password" still has its password hidden).
func RedactDSN(dsn string) string {
	if dsn == "" {
		return dsn
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		// Unparseable — never risk echoing a password. If there's a credentials
		// separator ('@'), redact everything up to it. Otherwise a ':' may still
		// separate a "user:password" pair whose tail is malformed (no host), so
		// mask from the first ':'. Only a string with neither '@' nor ':' has
		// nothing credential-shaped to leak.
		if i := strings.LastIndex(dsn, "@"); i >= 0 {
			return "<redacted>" + dsn[i:]
		}
		if user, _, found := strings.Cut(dsn, ":"); found {
			return user + ":***"
		}
		return dsn
	}
	// Mask only when the DSN actually carried a password field (user:pass@ or
	// user:@), so a password-less "user@host" DSN is left untouched. The first
	// colon must precede the first '@' (a colon inside host:port comes after).
	at := strings.Index(dsn, "@")
	colon := strings.Index(dsn, ":")
	if colon != -1 && at != -1 && colon < at {
		cfg.Passwd = "***"
	}
	return cfg.FormatDSN()
}
