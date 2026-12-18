package check

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/utils"
)

func init() {
	// A migration checks the version at PhasePreRun, before it has a
	// connection of its own. A move and a sync have no PhasePreRun: they
	// check every source and target they connected to at PhasePreflight. A
	// migration runs the preflight registration too, against its source.
	register(check{name: "version", run: versionCheck, phases: PhasePreRun | PhasePreflight, runtimes: Migration | Move | Sync | Archive})
}

// versionCheck requires MySQL 8.0 or later on every server the run uses.
func versionCheck(ctx context.Context, r Resources, logger *slog.Logger) error {
	if r.phase == PhasePreRun {
		return preRunVersionCheck(ctx, r)
	}
	for i, src := range r.Sources {
		if src.DB == nil {
			return r.sourceError(i, errors.New("database connection is not initialized"))
		}
		if err := requireMySQL8(ctx, src.DB); err != nil {
			return r.sourceError(i, err)
		}
	}
	for i, target := range r.Targets {
		if target.DB == nil {
			return fmt.Errorf("target %d: database connection is not initialized", i)
		}
		if err := requireMySQL8(ctx, target.DB); err != nil {
			return fmt.Errorf("target %d: %w", i, err)
		}
	}
	return nil
}

var errMySQLVersion = errors.New("MySQL 8.0 or later is required")

// preRunVersionCheck connects with r.Credentials, because a migration has no
// connection yet at PhasePreRun.
func preRunVersionCheck(ctx context.Context, r Resources) error {
	// Use the go-sql-driver/mysql.Config to properly escape the DSN
	// For version check, we try to connect without specifying a database first,
	// but if that fails due to permissions, we can still check the version
	cfg := mysql.Config{
		User:   r.Credentials.Username,
		Passwd: r.Credentials.Password,
		Net:    "tcp",
		Addr:   r.Credentials.Host,
		// Don't specify DBName - connect without selecting a database
	}
	dsn := cfg.FormatDSN()

	// Create DBConfig with TLS settings from the migration
	dbConfig := dbconn.NewDBConfig()
	dbConfig.TLSMode = r.Credentials.TLSMode
	dbConfig.TLSCertificatePath = r.Credentials.TLSCertificatePath
	dbConfig.RequirePQTLS = r.Credentials.RequirePQTLS

	db, err := dbconn.New(dsn, dbConfig)
	if err != nil {
		return err
	}
	defer utils.CloseAndLog(db)
	// This ensures that we first return an error like
	// connection refused if the host is unreachable,
	// rather than "MySQL 8.0 is required."
	if err := db.PingContext(ctx); err != nil {
		return err
	}
	return requireMySQL8(ctx, db)
}

// requireMySQL8 returns errMySQLVersion unless the server is MySQL 8.0 or
// later (including 8.4, 9.x, etc.). When the version cannot be read, it
// returns that error instead, so a canceled context or a lost connection is
// not reported as an old server.
func requireMySQL8(ctx context.Context, db *sql.DB) error {
	var majorVersion int
	if err := db.QueryRowContext(ctx, "SELECT SUBSTRING_INDEX(version(), '.', 1)").Scan(&majorVersion); err != nil {
		return fmt.Errorf("could not read the MySQL version: %w", err)
	}
	return supportedMajor(majorVersion)
}

// supportedMajor returns errMySQLVersion for a major version before 8.
func supportedMajor(major int) error {
	if major < 8 {
		return errMySQLVersion
	}
	return nil
}
