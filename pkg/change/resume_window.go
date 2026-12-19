package change

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/contract"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
)

// BinlogRetention is how long a server keeps binary logs before it purges them
// on its own.
type BinlogRetention struct {
	// Known is false when Spirit cannot read the retention that applies, as
	// on Amazon RDS and Aurora, which purge binary logs by a setting of their
	// own rather than by binlog_expire_logs_seconds.
	Known bool
	// Expires is false when the server never purges binary logs on its own:
	// only a manual purge removes them.
	Expires bool
	// Duration is how long the server keeps a binary log, when Expires.
	Duration time.Duration
}

// rdsBaseDir is how @@basedir starts on Amazon RDS for MySQL and on Aurora
// MySQL.
const rdsBaseDir = "/rdsdbbin/"

// ReadBinlogRetention reads how long db's server keeps binary logs, from
// binlog_expire_logs_seconds and binlog_expire_logs_auto_purge. On Amazon RDS
// and Aurora the retention is unknown, because a setting of their own decides
// when binary logs are purged.
func ReadBinlogRetention(ctx context.Context, db *sql.DB) (BinlogRetention, error) {
	var baseDir string
	if err := db.QueryRowContext(ctx, "SELECT @@GLOBAL.basedir").Scan(&baseDir); err != nil {
		return BinlogRetention{}, fmt.Errorf("could not read @@GLOBAL.basedir: %w", err)
	}
	if strings.HasPrefix(baseDir, rdsBaseDir) {
		return BinlogRetention{}, nil
	}
	var expireSeconds int64
	if err := db.QueryRowContext(ctx, "SELECT @@GLOBAL.binlog_expire_logs_seconds").Scan(&expireSeconds); err != nil {
		return BinlogRetention{}, fmt.Errorf("could not read @@GLOBAL.binlog_expire_logs_seconds: %w", err)
	}
	autoPurge, err := readAutoPurge(ctx, db)
	if err != nil {
		return BinlogRetention{}, err
	}
	if !autoPurge || expireSeconds <= 0 {
		return BinlogRetention{Known: true}, nil
	}
	return BinlogRetention{Known: true, Expires: true, Duration: time.Duration(expireSeconds) * time.Second}, nil
}

// readAutoPurge reads binlog_expire_logs_auto_purge. Versions that do not have
// it purge on schedule, as if it were ON.
func readAutoPurge(ctx context.Context, db *sql.DB) (bool, error) {
	var autoPurge int64
	err := db.QueryRowContext(ctx, "SELECT CAST(@@GLOBAL.binlog_expire_logs_auto_purge AS SIGNED)").Scan(&autoPurge)
	if isMySQLError(err, parsermysql.ErrUnknownSystemVariable) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("could not read @@GLOBAL.binlog_expire_logs_auto_purge: %w", err)
	}
	return autoPurge != 0, nil
}

// PositionIsPresent reports whether a resume from position, a value that
// Source.Position returned, would still find it on db's server. It makes the
// checks a resume makes: a binlog file:offset is present while SHOW BINARY
// LOGS lists its file, and a GTID set while it covers @@GLOBAL.gtid_purged and
// @@GLOBAL.gtid_executed contains it.
func PositionIsPresent(ctx context.Context, db *sql.DB, position string) (bool, error) {
	if !IsGTIDPosition(position) {
		pos, err := parseBinlogPositionString(position)
		if err != nil {
			return false, err
		}
		impossible, err := binlogPositionIsImpossible(ctx, db, pos.Name)
		if err != nil {
			return false, fmt.Errorf("could not check whether binlog %q is on the server: %w", pos.Name, err)
		}
		return !impossible, nil
	}
	requested, err := gomysql.ParseMysqlGTIDSet(normalizeGTIDString(position))
	if err != nil {
		return false, fmt.Errorf("could not parse GTID set %q: %w", position, err)
	}
	client := &gtidClient{feedCore: feedCore{db: db}}
	executed, err := client.getCurrentGTIDSet(ctx)
	if err != nil {
		return false, err
	}
	purged, err := client.getPurgedGTIDSet(ctx)
	if err != nil {
		return false, err
	}
	err = validateResumeGTIDSet(requested, executed, purged)
	if errors.Is(err, contract.ErrPositionNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func isMySQLError(err error, number uint16) bool {
	myErr, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && myErr.Number == number
}
