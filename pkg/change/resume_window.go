package change

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/contract"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/utils"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
)

// BinlogRetention is how long a server keeps binary logs before it purges them
// on its own. The zero value is an unknown retention: ReadResumeWindow then
// reports a present position with no deadline.
type BinlogRetention struct {
	known bool
	// duration is the retention when the server purges on a schedule.
	duration time.Duration
	// source names the setting duration was read from.
	source string
	// expires is false when the server never purges binary logs on its own.
	expires bool
}

// ReadBinlogRetention reads db's server's binlog retention. On Amazon RDS and
// Aurora, which manage purging themselves, that retention is the
// 'binlog retention hours' setting, and reading it needs EXECUTE on
// mysql.rds_show_configuration. An error says the retention could not be read;
// the caller may pass the zero BinlogRetention on to ReadResumeWindow.
//
// The retention rarely changes, so a caller that reads many windows, such as a
// run that reads one after each checkpoint, can read it once and pass it to
// each.
func ReadBinlogRetention(ctx context.Context, db *sql.DB) (BinlogRetention, error) {
	settings, err := readBinlogRetentionSettings(ctx, db)
	if err != nil {
		return BinlogRetention{}, err
	}
	duration, source, expires := settings.retention()
	return BinlogRetention{known: true, duration: duration, source: source, expires: expires}, nil
}

// ReadResumeWindow reports whether position can still be resumed from on db's
// server, and until when. position is a value Source.Position returned: a
// binlog file:offset or a GTID set. positionAt is the source's commit time of
// the newest change at or before position, or zero when unknown. A running
// feed's FeedStats().FlushedEventAt, read before Position, is such a time, and
// so is checkpoint.Record.PositionAt.
//
// The checks are the ones a resume makes: a binlog file:offset is present
// while its file is listed by SHOW BINARY LOGS, and a GTID set while it covers
// @@GLOBAL.gtid_purged and is contained in @@GLOBAL.gtid_executed. The deadline
// is positionAt plus retention, which ReadBinlogRetention reads. An error says
// whether the position is present could not be read.
func ReadResumeWindow(ctx context.Context, db *sql.DB, position string, positionAt time.Time, retention BinlogRetention) (contract.ResumeWindow, error) {
	window := contract.ResumeWindow{Position: position, PositionAt: positionAt}
	if position == "" {
		return window, nil
	}
	present, err := positionIsPresent(ctx, db, position)
	if err != nil {
		return contract.ResumeWindow{}, err
	}
	if !present {
		window.State = contract.ResumeWindowClosed
		return window, nil
	}
	return presentWindow(window, retention), nil
}

// presentWindow fills in window, for a position that is present on the
// source, from the source's retention.
func presentWindow(window contract.ResumeWindow, retention BinlogRetention) contract.ResumeWindow {
	if !retention.known {
		window.State = contract.ResumeWindowNoDeadline
		return window
	}
	window.RetentionSource = retention.source
	switch {
	case !retention.expires:
		window.State = contract.ResumeWindowNoExpiry
	case retention.duration <= 0:
		window.State = contract.ResumeWindowAtRisk
	case window.PositionAt.IsZero():
		window.State = contract.ResumeWindowNoDeadline
		window.Retention = retention.duration
	default:
		window.State = contract.ResumeWindowOpen
		window.Retention = retention.duration
		window.ResumeBy = window.PositionAt.Add(retention.duration)
	}
	return window
}

// positionIsPresent reports whether a resume from position would find it on
// the server, with the same checks StartFromPosition makes.
func positionIsPresent(ctx context.Context, db *sql.DB, position string) (bool, error) {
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
	executed, err := readExecutedGTIDSet(ctx, db)
	if err != nil {
		return false, err
	}
	purged, err := readPurgedGTIDSet(ctx, db)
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

// rdsRetentionSetting is the mysql.rds_show_configuration row that holds the
// binlog retention on Amazon RDS and Aurora.
const rdsRetentionSetting = "binlog retention hours"

// binlogRetentionSettings are the server settings that decide when MySQL
// purges binary logs on its own.
type binlogRetentionSettings struct {
	// rdsManaged is true on Amazon RDS and Aurora, where the server has
	// mysql.rds_show_configuration.
	rdsManaged bool
	// rdsRetentionHours is the 'binlog retention hours' setting there. NULL
	// means RDS purges each binary log as soon as nothing needs it.
	rdsRetentionHours sql.NullInt64
	expireLogsSeconds int64
	// expireLogsDays is the MySQL 8.0 setting that applies when
	// binlog_expire_logs_seconds is 0. It does not exist on later versions.
	expireLogsDays int64
	// autoPurge is binlog_expire_logs_auto_purge, which is ON on versions
	// that do not have it.
	autoPurge bool
}

// retention returns how long the server keeps binary logs, the setting that
// says so, and whether it purges them on its own at all. On RDS and Aurora
// both the RDS setting and MySQL's own expiry can apply, so the shorter one
// wins: a deadline taken from it is never later than the real purge.
func (s binlogRetentionSettings) retention() (time.Duration, string, bool) {
	mysqlRetention, mysqlSource, mysqlExpires := s.mysqlRetention()
	if !s.rdsManaged {
		return mysqlRetention, mysqlSource, mysqlExpires
	}
	rdsRetention := time.Duration(s.rdsRetentionHours.Int64) * time.Hour // zero when NULL
	if mysqlExpires && mysqlRetention < rdsRetention {
		return mysqlRetention, mysqlSource, true
	}
	return rdsRetention, rdsRetentionSetting, true
}

// mysqlRetention is retention as MySQL's own settings decide it.
func (s binlogRetentionSettings) mysqlRetention() (time.Duration, string, bool) {
	switch {
	case !s.autoPurge:
		return 0, "binlog_expire_logs_auto_purge", false
	case s.expireLogsSeconds > 0:
		return time.Duration(s.expireLogsSeconds) * time.Second, "binlog_expire_logs_seconds", true
	case s.expireLogsDays > 0:
		return time.Duration(s.expireLogsDays) * 24 * time.Hour, "expire_logs_days", true
	default:
		return 0, "binlog_expire_logs_seconds", false
	}
}

// readBinlogRetentionSettings reads binlogRetentionSettings from the server.
func readBinlogRetentionSettings(ctx context.Context, db *sql.DB) (binlogRetentionSettings, error) {
	settings := binlogRetentionSettings{autoPurge: true}
	var err error
	if settings.expireLogsSeconds, _, err = readOptionalGlobalInt(ctx, db, "binlog_expire_logs_seconds"); err != nil {
		return settings, err
	}
	if settings.expireLogsDays, _, err = readOptionalGlobalInt(ctx, db, "expire_logs_days"); err != nil {
		return settings, err
	}
	autoPurge, found, err := readOptionalGlobalInt(ctx, db, "binlog_expire_logs_auto_purge")
	if err != nil {
		return settings, err
	}
	if found {
		settings.autoPurge = autoPurge != 0
	}
	settings.rdsManaged, settings.rdsRetentionHours, err = readRDSRetentionHours(ctx, db)
	return settings, err
}

// readOptionalGlobalInt reads a global system variable that not every server
// version has. found is false when the server does not know the variable.
func readOptionalGlobalInt(ctx context.Context, db *sql.DB, name string) (value int64, found bool, err error) {
	err = db.QueryRowContext(ctx, "SELECT CAST(@@GLOBAL."+name+" AS SIGNED)").Scan(&value)
	if isMySQLError(err, parsermysql.ErrUnknownSystemVariable) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("could not read @@GLOBAL.%s: %w", name, err)
	}
	return value, true, nil
}

// rdsBaseDir is the start of @@basedir on Amazon RDS for MySQL and on Aurora
// MySQL. Neither the procedure below nor its absence can tell them apart from
// other servers: MySQL checks the privilege before it looks for a routine, so
// an account without access to the mysql schema is denied a procedure that
// does not exist.
const rdsBaseDir = "/rdsdbbin/"

// readRDSRetentionHours reads 'binlog retention hours' from
// mysql.rds_show_configuration. managed is false on a server that is not RDS or
// Aurora.
func readRDSRetentionHours(ctx context.Context, db *sql.DB) (managed bool, hours sql.NullInt64, err error) {
	var baseDir string
	if err := db.QueryRowContext(ctx, "SELECT @@GLOBAL.basedir").Scan(&baseDir); err != nil {
		return false, hours, fmt.Errorf("could not read @@GLOBAL.basedir: %w", err)
	}
	if !strings.HasPrefix(baseDir, rdsBaseDir) {
		return false, hours, nil
	}
	rows, err := db.QueryContext(ctx, "CALL mysql.rds_show_configuration")
	if err != nil {
		return false, hours, fmt.Errorf("could not read the binlog retention with CALL mysql.rds_show_configuration (needs EXECUTE on the procedure): %w", err)
	}
	defer utils.CloseAndLog(rows)
	for rows.Next() {
		var name string
		var value, description sql.NullString
		if err := rows.Scan(&name, &value, &description); err != nil {
			return true, hours, fmt.Errorf("could not scan mysql.rds_show_configuration: %w", err)
		}
		if name != rdsRetentionSetting || !value.Valid {
			continue
		}
		parsed, err := strconv.ParseInt(value.String, 10, 64)
		if err != nil {
			return true, hours, fmt.Errorf("could not parse %q value %q: %w", rdsRetentionSetting, value.String, err)
		}
		hours = sql.NullInt64{Int64: parsed, Valid: true}
	}
	if err := rows.Err(); err != nil {
		return true, hours, fmt.Errorf("could not read mysql.rds_show_configuration: %w", err)
	}
	return true, hours, nil
}

func isMySQLError(err error, number uint16) bool {
	myErr, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && myErr.Number == number
}
