// Copyright 2026 Block, Inc.

package privs

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type testCase struct {
	description string
	expected    []string
	observed    []string
	diffs       []Change
	err         bool
}

func TestDiff(t *testing.T) {
	var tests = []testCase{
		{
			description: "Read only user with no changes",
			expected:    []string{"GRANT SELECT,SHOW VIEW ON `shop`.* TO `shop_ro`"},
			observed: []string{
				"GRANT USAGE ON *.* TO `shop_ro`@`%`",
				"GRANT SELECT, SHOW VIEW ON `shop`.* TO `shop_ro`@`%`",
			},
			diffs: nil,
			err:   false,
		},
		{
			description: "Read only user with a hypothetical new privilege",
			expected:    []string{"GRANT SELECT,SHOW VIEW,CREATE ON `shop`.* TO `shop_ro`"},
			observed: []string{
				"GRANT USAGE ON *.* TO `shop_ro`@`%`",
				"GRANT SELECT, SHOW VIEW ON `shop`.* TO `shop_ro`@`%`",
			},
			diffs: []Change{
				{
					Description: "Missing privilege: Create on `shop`.*",
					Stmt:        "GRANT Create ON `shop`.* TO `shop_ro`@`%`",
				}, // in tidb parser it is lower case.
			},
			err: false,
		},
		{
			description: "Read write user as observed",
			expected: []string{
				"GRANT PROCESS,RELOAD,REPLICATION CLIENT,REPLICATION SLAVE,SHOW DATABASES ON *.* TO `app_rw`",
				"GRANT CREATE TEMPORARY TABLES,DELETE,EXECUTE,INSERT,SELECT,SHOW VIEW,TRIGGER,UPDATE ON `appdb`.* TO `app_rw`",
			},
			observed: []string{
				"GRANT RELOAD, PROCESS, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `app_rw`@`%`",
				"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE TEMPORARY TABLES, EXECUTE, SHOW VIEW, TRIGGER ON `appdb`.* TO `app_rw`@`%`",
			},
			diffs: nil, // no diffs
			err:   false,
		},
		{
			description: "service user as observed",
			expected: []string{
				"GRANT PROCESS,RELOAD,REPLICATION CLIENT,REPLICATION SLAVE,SHOW DATABASES ON *.* TO `app_svc`",
				"GRANT CREATE TEMPORARY TABLES,DELETE,DROP,EXECUTE,INSERT,LOCK TABLES,SELECT,SHOW VIEW,TRIGGER,UPDATE ON `appdb`.* TO `app_svc`",
			},
			observed: []string{
				"GRANT RELOAD, PROCESS, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `app_svc`@`%` ",
				"GRANT SELECT, INSERT, UPDATE, DELETE, DROP, CREATE TEMPORARY TABLES, LOCK TABLES, EXECUTE, SHOW VIEW, TRIGGER ON `appdb`.* TO `app_svc`@`%`",
			},
			diffs: nil, // no diffs
			err:   false,
		},
		{
			description: "CDC meta user as observed",
			expected: []string{
				"GRANT LOCK TABLES,RELOAD,SELECT,SHOW DATABASES ON *.* TO `cdc_meta`",
				"GRANT SELECT ON `appdb`.* TO `cdc_meta`",
			},
			observed: []string{
				"GRANT SELECT, RELOAD, SHOW DATABASES, LOCK TABLES ON *.* TO `cdc_meta`@`%`",
				"GRANT SELECT ON `appdb`.* TO `cdc_meta`@`%`",
			},
			diffs: nil, // no diffs
			err:   false,
		},
		{
			description: "CDC repl user as observed",
			expected: []string{
				"GRANT REPLICATION CLIENT,REPLICATION SLAVE,LOCK TABLES,RELOAD,SELECT,SHOW DATABASES ON *.* TO `cdc_repl`",
				"GRANT SELECT ON `appdb`.* TO `cdc_repl`",
			},
			observed: []string{
				"GRANT SELECT, RELOAD, SHOW DATABASES, LOCK TABLES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `cdc_repl`@`%`",
				"GRANT SELECT ON `appdb`.* TO `cdc_repl`@`%`",
			},
			diffs: nil, // no diffs
			err:   false,
		},
		{
			description: "Admin user as observed",
			expected: []string{
				"GRANT SELECT,INSERT,UPDATE,DELETE,CREATE,DROP,RELOAD,PROCESS,REFERENCES,INDEX,ALTER,SHOW DATABASES,CREATE TEMPORARY TABLES,LOCK TABLES, EXECUTE,REPLICATION SLAVE,REPLICATION CLIENT,CREATE VIEW,SHOW VIEW,CREATE ROUTINE,ALTER ROUTINE,CREATE USER,EVENT,TRIGGER ON *.* TO `app_adm`",
				"GRANT AWS_SELECT_S3_ACCESS,AWS_LOAD_S3_ACCESS TO `app_adm`",
			},
			observed: []string{
				"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, RELOAD, PROCESS, REFERENCES, INDEX, ALTER, SHOW DATABASES, CREATE TEMPORARY TABLES, LOCK TABLES, EXECUTE, REPLICATION SLAVE, REPLICATION CLIENT, CREATE VIEW, SHOW VIEW, CREATE ROUTINE, ALTER ROUTINE, CREATE USER, EVENT, TRIGGER ON *.* TO `app_adm`@`%`",
				"GRANT `AWS_LOAD_S3_ACCESS`@`%`,`AWS_SELECT_S3_ACCESS`@`%` TO `app_adm`@`%`",
			},
			diffs: nil, // no diffs
			err:   false,
		},
		{
			description: "DDL user with RELOAD and archive schema privileges pending",
			expected: []string{
				"GRANT REPLICATION CLIENT,REPLICATION SLAVE,RELOAD ON *.* TO `app_ddl`",
				"GRANT ALTER,CREATE,DELETE,DROP,INDEX,INSERT,LOCK TABLES,SELECT,TRIGGER,UPDATE ON `appdb`.* TO `app_ddl`",
				"GRANT ALTER,CREATE,DELETE,DROP,INDEX,INSERT,LOCK TABLES,SELECT,TRIGGER,UPDATE ON `_skeema_tmp`.* TO `app_ddl`",
				"GRANT ALTER,CREATE,DELETE,DROP,INDEX,INSERT,LOCK TABLES,SELECT,TRIGGER,UPDATE ON `archive`.* TO `app_ddl`",
				"GRANT AWS_SELECT_S3_ACCESS,AWS_LOAD_S3_ACCESS TO `app_ddl`",
				"GRANT SELECT ON `performance_schema`.`replication_applier_status_by_worker` TO `app_ddl`",
				"GRANT SELECT ON `performance_schema`.`replication_connection_status` TO `app_ddl`",
			},
			observed: []string{
				"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `app_ddl`@`%`                                                        ",
				"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER, LOCK TABLES, TRIGGER ON `_skeema_tmp`.* TO `app_ddl`@`%` ",
				"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER, LOCK TABLES, TRIGGER ON `appdb`.* TO `app_ddl`@`%`    ",
				"GRANT SELECT ON `performance_schema`.`replication_applier_status_by_worker` TO `app_ddl`@`%`                               ",
				"GRANT SELECT ON `performance_schema`.`replication_connection_status` TO `app_ddl`@`%`                                      ",
			},
			diffs: []Change{
				{
					Description: "Missing privilege: RELOAD on *.*",
					Stmt:        "GRANT RELOAD ON *.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing privilege: Alter on `archive`.*",
					Stmt:        "GRANT Alter ON `archive`.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing privilege: Create on `archive`.*",
					Stmt:        "GRANT Create ON `archive`.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing privilege: Delete on `archive`.*",
					Stmt:        "GRANT Delete ON `archive`.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing privilege: Drop on `archive`.*",
					Stmt:        "GRANT Drop ON `archive`.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing privilege: Index on `archive`.*",
					Stmt:        "GRANT Index ON `archive`.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing privilege: Insert on `archive`.*",
					Stmt:        "GRANT Insert ON `archive`.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing privilege: LOCK TABLES on `archive`.*",
					Stmt:        "GRANT LOCK TABLES ON `archive`.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing privilege: Select on `archive`.*",
					Stmt:        "GRANT Select ON `archive`.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing privilege: Trigger on `archive`.*",
					Stmt:        "GRANT Trigger ON `archive`.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing privilege: Update on `archive`.*",
					Stmt:        "GRANT Update ON `archive`.* TO `app_ddl`@`%`",
				},
				{
					Description: "Missing role: `AWS_LOAD_S3_ACCESS`@`%`",
					Stmt:        "GRANT `AWS_LOAD_S3_ACCESS`@`%` TO `app_ddl`@`%`",
				},
				{
					Description: "Missing role: `AWS_SELECT_S3_ACCESS`@`%`",
					Stmt:        "GRANT `AWS_SELECT_S3_ACCESS`@`%` TO `app_ddl`@`%`",
				},
			},
			err: false,
		},
		{
			description: "metrics user as observed",
			expected: []string{
				"GRANT PROCESS,REPLICATION CLIENT,SELECT ON *.* TO `app_metrics`",
			},
			observed: []string{
				"GRANT SELECT, PROCESS, REPLICATION CLIENT ON *.* TO `app_metrics`@`%`",
			},
			diffs: nil, // no diffs
			err:   false,
		},
		{
			description: "rep user as observed",
			expected: []string{
				"GRANT REPLICATION CLIENT,REPLICATION SLAVE ON *.* TO `app_rep`",
				"GRANT SELECT ON `appdb`.* TO `app_rep`",
			},
			observed: []string{
				"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `app_rep`@`%`",
				"GRANT SELECT ON `appdb`.* TO `app_rep`@`%`",
			},
			diffs: nil, // no diffs
			err:   false,
		},
		{
			description: "evt user as observed",
			expected: []string{
				"GRANT CREATE,SELECT,DELETE ON `appdb`.`cdc_events` TO `app_evt`",
				"GRANT CREATE,SELECT,UPDATE,DELETE ON `appdb`.`cdc_event_markers` TO `app_evt`",
			},
			observed: []string{
				"GRANT USAGE ON *.* TO `app_evt`@`%`",
				"GRANT SELECT, UPDATE, DELETE, CREATE ON `appdb`.`cdc_event_markers` TO `app_evt`@`%`",
				"GRANT SELECT, DELETE, CREATE ON `appdb`.`cdc_events` TO `app_evt`@`%`",
			},
			diffs: nil, // no diffs
			err:   false,
		},
		{
			description: "failover user as observed",
			expected: []string{
				"GRANT SHOW DATABASES,SELECT,RELOAD,EXECUTE,EVENT,PROCESS,REFERENCES,REPLICATION CLIENT ON *.* TO `failover`",
			},
			observed: []string{
				"GRANT SELECT, RELOAD, PROCESS, REFERENCES, SHOW DATABASES, EXECUTE, REPLICATION CLIENT, EVENT ON *.* TO `failover`@`%`",
			},
			diffs: nil, // no diffs
			err:   false,
		},
		{
			description: "monitoring user as observed",
			expected: []string{
				"GRANT ALTER,CREATE,DELETE,DROP,INDEX,INSERT,LOCK TABLES,SELECT,TRIGGER,UPDATE ON `_skeema_tmp`.* TO `monitor`",
				"GRANT INDEX ON `appdb`.* TO `monitor`",
				"GRANT SELECT ON `mysql`.`innodb_table_stats` TO `monitor`",
				"GRANT SELECT ON `sys`.* TO `monitor`",
				"GRANT SELECT ON `performance_schema`.* TO `monitor`",
			},
			observed: []string{
				"GRANT USAGE ON *.* TO `monitor`@`%`",
				"GRANT SELECT ON `sys`.* TO `monitor`@`%`",
				"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER, LOCK TABLES, TRIGGER ON `_skeema_tmp`.* TO `monitor`@`%`",
				"GRANT INDEX ON `appdb`.* TO `monitor`@`%`",
				"GRANT SELECT ON `performance_schema`.* TO `monitor`@`%`",
				"GRANT SELECT ON `mysql`.`innodb_table_stats` TO `monitor`@`%`",
			},
			diffs: nil, // no diffs
			err:   false,
		},
		{
			description: "service user hypothetically not wanting PROCESS",
			expected: []string{
				"GRANT RELOAD,REPLICATION CLIENT,REPLICATION SLAVE,SHOW DATABASES ON *.* TO `app_svc`",
				"GRANT CREATE TEMPORARY TABLES,DELETE,DROP,EXECUTE,INSERT,LOCK TABLES,SELECT,SHOW VIEW,TRIGGER,UPDATE ON `appdb`.* TO `app_svc`",
			},
			observed: []string{
				"GRANT RELOAD, PROCESS, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `app_svc`@`%` ",
				"GRANT SELECT, INSERT, UPDATE, DELETE, DROP, CREATE TEMPORARY TABLES, LOCK TABLES, EXECUTE, SHOW VIEW, TRIGGER ON `appdb`.* TO `app_svc`@`%`",
			},
			diffs: []Change{
				{
					Description: "Has extra privilege: Process on *.*",
					Stmt:        "REVOKE Process ON *.* FROM `app_svc`@`%`",
				},
			},
			err: false,
		},
		{
			description: "observed scenario with metrics user and empty privilege name",
			expected: []string{
				"GRANT PROCESS,REPLICATION CLIENT,SELECT ON *.* TO `metrics_reader`",
			},
			observed: []string{
				"GRANT SELECT, PROCESS, REPLICATION CLIENT ON *.* TO `metrics_reader`@`%`",
				"GRANT SHOW_ROUTINE ON *.* TO `metrics_reader`@`%`",
			},
			diffs: []Change{
				{
					Description: "Has extra privilege: SHOW_ROUTINE on *.*",
					Stmt:        "REVOKE SHOW_ROUTINE ON *.* FROM `metrics_reader`@`%`",
				},
			},
			err: false,
		},
		{
			description: "hypothetical case, individual privileges not in observed",
			expected: []string{
				"GRANT PROCESS,REPLICATION CLIENT,SELECT ON *.* TO `metrics_reader`",
				"GRANT INSERT ON `fakedb`.* TO `metrics_reader`",
			},
			observed: []string{
				"GRANT PROCESS,REPLICATION CLIENT,SELECT ON *.* TO `metrics_reader`",
			},
			diffs: []Change{
				{
					Description: "Missing privilege: Insert on `fakedb`.*",
					Stmt:        "GRANT Insert ON `fakedb`.* TO `metrics_reader`@`%`",
				},
			},
			err: false,
		},
		{
			description: "hypothetical case, individual privileges not in expected",
			expected: []string{
				"GRANT PROCESS,REPLICATION CLIENT,SELECT ON *.* TO `metrics_reader`",
			},
			observed: []string{
				"GRANT PROCESS,REPLICATION CLIENT,SELECT ON *.* TO `metrics_reader`",
				"GRANT INSERT ON `fakedb`.test TO `metrics_reader`",
			},
			diffs: []Change{
				{
					Description: "Has extra privilege: Insert on `fakedb`.`test`",
					Stmt:        "REVOKE Insert ON `fakedb`.`test` FROM `metrics_reader`@`%`",
				},
			},
			err: false,
		},
		{
			description: "handle EXECUTE ON PROCEDURE diff",
			expected: []string{
				"GRANT EXECUTE ON PROCEDURE `sys`.`create_synonym_db` TO `metrics_reader`",
			},
			observed: []string{
				"GRANT EXECUTE ON `sys`.* TO `metrics_reader`",
			},
			diffs: []Change{
				{
					Description: "Missing privilege: Execute on PROCEDURE `sys`.`create_synonym_db`",
					Stmt:        "GRANT Execute ON PROCEDURE `sys`.`create_synonym_db` TO `metrics_reader`@`%`",
				},
				{
					Description: "Has extra privilege: Execute on `sys`.*",
					Stmt:        "REVOKE Execute ON `sys`.* FROM `metrics_reader`@`%`",
				},
			},
		},
		{
			description: "account with no privileges yet",
			expected:    []string{"GRANT SELECT ON `shop`.* TO `shop_ro`"},
			observed:    []string{"GRANT USAGE ON *.* TO `shop_ro`@`%`"},
			diffs: []Change{
				{
					Description: "Missing privilege: Select on `shop`.*",
					Stmt:        "GRANT Select ON `shop`.* TO `shop_ro`@`%`",
				},
			},
		},
		{
			description: "remove every privilege",
			expected:    []string{"GRANT USAGE ON *.* TO `shop_ro`"},
			observed: []string{
				"GRANT USAGE ON *.* TO `shop_ro`@`%`",
				"GRANT SELECT ON `shop`.* TO `shop_ro`@`%`",
			},
			diffs: []Change{
				{
					Description: "Has extra privilege: Select on `shop`.*",
					Stmt:        "REVOKE Select ON `shop`.* FROM `shop_ro`@`%`",
				},
			},
		},
		{
			description: "a leading USAGE grant for another user is still rejected as multiple users",
			expected:    []string{"GRANT SELECT ON `shop`.* TO `b`"},
			observed: []string{
				"GRANT USAGE ON *.* TO `a`@`%`",
				"GRANT SELECT ON `shop`.* TO `b`@`%`",
			},
			err: true,
		},
		{
			description: "column-level grant matches regardless of column order and case",
			expected:    []string{"GRANT SELECT (b, A) ON `db`.`t` TO `u`"},
			observed:    []string{"GRANT SELECT (`a`, `b`) ON `db`.`t` TO `u`@`%`"},
			diffs:       nil,
		},
		{
			description: "dynamic privileges match regardless of case",
			expected:    []string{"GRANT show_routine ON *.* TO `u`"},
			observed:    []string{"GRANT SHOW_ROUTINE ON *.* TO `u`@`%`"},
			diffs:       nil,
		},
		{
			description: "routine names match regardless of case",
			expected:    []string{"GRANT EXECUTE ON PROCEDURE `db`.`P` TO `u`"},
			observed:    []string{"GRANT EXECUTE ON PROCEDURE `db`.`p` TO `u`@`%`"},
			diffs:       nil,
		},
		{
			description: "backticks inside role names are escaped",
			expected:    []string{"GRANT `r``x`@`%` TO `u`"},
			observed:    []string{"GRANT USAGE ON *.* TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Missing role: `r``x`@`%`",
					Stmt:        "GRANT `r``x`@`%` TO `u`@`%`",
				},
			},
		},
		{
			description: "a table-level revoke is followed by grants for the column privileges it removes",
			expected:    []string{"GRANT SELECT (a) ON `db`.`t` TO `u`"},
			observed: []string{
				"GRANT SELECT ON `db`.`t` TO `u`@`%`",
				"GRANT SELECT (`a`) ON `db`.`t` TO `u`@`%`",
			},
			diffs: []Change{
				{
					Description: "Has extra privilege: Select on `db`.`t`",
					Stmt:        "REVOKE Select ON `db`.`t` FROM `u`@`%`",
				},
				{
					Description: "Privilege removed by the table-level revoke: Select (`a`) on `db`.`t`",
					Stmt:        "GRANT Select (`a`) ON `db`.`t` TO `u`@`%`",
				},
			},
		},
		{
			description: "a privilege granted twice is not reported as extra",
			expected:    []string{"GRANT SELECT ON `db`.* TO `u`"},
			observed: []string{
				"GRANT SELECT ON `db`.* TO `u`@`%`",
				"GRANT SELECT ON `db`.* TO `u`@`%`",
			},
			diffs: nil,
		},
		{
			description: "backticks inside identifiers are escaped in generated statements",
			expected:    []string{"GRANT SELECT ON `d``b`.`t``1` TO `u``x`"},
			observed:    []string{"GRANT USAGE ON *.* TO `u``x`@`%`"},
			diffs: []Change{
				{
					Description: "Missing privilege: Select on `d``b`.`t``1`",
					Stmt:        "GRANT Select ON `d``b`.`t``1` TO `u``x`@`%`",
				},
			},
		},
		{
			description: "column-level grants are diffed per column",
			expected:    []string{"GRANT SELECT (a, b) ON `db`.`t` TO `u`"},
			observed:    []string{"GRANT SELECT (a, c) ON `db`.`t` TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Missing privilege: Select (`b`) on `db`.`t`",
					Stmt:        "GRANT Select (`b`) ON `db`.`t` TO `u`@`%`",
				},
				{
					Description: "Has extra privilege: Select (`c`) on `db`.`t`",
					Stmt:        "REVOKE Select (`c`) ON `db`.`t` FROM `u`@`%`",
				},
			},
		},
		{
			description: "ON TABLE is the same grant as a plain table grant",
			expected:    []string{"GRANT SELECT ON TABLE `db`.`t` TO `u`"},
			observed:    []string{"GRANT SELECT ON `db`.`t` TO `u`@`%`"},
			diffs:       nil,
		},
		{
			description: "table-wide grant is not mistaken for a column-level grant",
			expected:    []string{"GRANT SELECT (public_col) ON `db`.`t` TO `u`"},
			observed:    []string{"GRANT SELECT ON `db`.`t` TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Has extra privilege: Select on `db`.`t`",
					Stmt:        "REVOKE Select ON `db`.`t` FROM `u`@`%`",
				},
				{
					Description: "Missing privilege: Select (`public_col`) on `db`.`t`",
					Stmt:        "GRANT Select (`public_col`) ON `db`.`t` TO `u`@`%`",
				},
			},
		},
		{
			description: "column revokes covered by a table-level revoke of the same privilege are skipped",
			expected:    []string{"GRANT INSERT ON `db`.`t` TO `u`"},
			observed:    []string{"GRANT SELECT, SELECT (a, b), INSERT ON `db`.`t` TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Has extra privilege: Select on `db`.`t`",
					Stmt:        "REVOKE Select ON `db`.`t` FROM `u`@`%`",
				},
			},
		},
		{
			description: "USAGE listed with other privileges is ignored",
			expected:    []string{"GRANT USAGE, SELECT ON `db`.* TO `u`"},
			observed:    []string{"GRANT SELECT ON `db`.* TO `u`@`%`"},
			diffs:       nil,
		},
		{
			description: "GRANT OPTION as a privilege is rejected",
			expected:    []string{"GRANT SELECT, GRANT OPTION ON `db`.* TO `u`"},
			observed:    []string{"GRANT SELECT ON `db`.* TO `u`@`%`"},
			err:         true,
		},
		{
			description: "a database-level grant without a database name is rejected",
			expected:    []string{"GRANT SELECT ON * TO `u`"},
			observed:    []string{"GRANT SELECT ON `db`.* TO `u`@`%`"},
			err:         true,
		},
		{
			description: "a table-level grant without a database name is rejected",
			expected:    []string{"GRANT SELECT ON `t` TO `u`"},
			observed:    []string{"GRANT SELECT ON `db`.`t` TO `u`@`%`"},
			err:         true,
		},
		{
			description: "changes across several objects come out in key order",
			expected:    []string{"GRANT SELECT ON `b`.* TO `u`", "GRANT SELECT ON `a`.* TO `u`", "GRANT SELECT ON `c`.* TO `u`"},
			observed:    []string{"GRANT USAGE ON *.* TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Missing privilege: Select on `a`.*",
					Stmt:        "GRANT Select ON `a`.* TO `u`@`%`",
				},
				{
					Description: "Missing privilege: Select on `b`.*",
					Stmt:        "GRANT Select ON `b`.* TO `u`@`%`",
				},
				{
					Description: "Missing privilege: Select on `c`.*",
					Stmt:        "GRANT Select ON `c`.* TO `u`@`%`",
				},
			},
		},
		{
			description: "a routine grant without a database name is rejected",
			expected:    []string{"GRANT EXECUTE ON PROCEDURE `p` TO `u`"},
			observed:    []string{"GRANT EXECUTE ON PROCEDURE `db`.`p` TO `u`@`%`"},
			err:         true,
		},
	}
	runDiffCases(t, tests)
}

// TestDiffAllPrivileges covers ALL PRIVILEGES below the global level, which is expanded
// into the privileges it stands for at the grant's level.
func TestDiffAllPrivileges(t *testing.T) {
	const (
		// The lists are in the order SHOW GRANTS uses.
		dbPrivs    = "SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, REFERENCES, INDEX, ALTER, CREATE TEMPORARY TABLES, LOCK TABLES, EXECUTE, CREATE VIEW, SHOW VIEW, CREATE ROUTINE, ALTER ROUTINE, EVENT, TRIGGER"
		tablePrivs = "SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, REFERENCES, INDEX, ALTER, CREATE VIEW, SHOW VIEW, TRIGGER"
	)
	var tests = []testCase{
		{
			description: "expected ALL on a database matches the full list",
			expected:    []string{"GRANT ALL PRIVILEGES ON `db`.* TO `u`"},
			observed:    []string{"GRANT " + dbPrivs + " ON `db`.* TO `u`@`%`"},
			diffs:       nil,
		},
		{
			description: "observed ALL on a database matches the full list",
			expected:    []string{"GRANT " + dbPrivs + " ON `db`.* TO `u`"},
			observed:    []string{"GRANT ALL PRIVILEGES ON `db`.* TO `u`@`%`"},
			diffs:       nil,
		},
		{
			description: "expected ALL on a table matches the full list",
			expected:    []string{"GRANT ALL ON TABLE `db`.`t` TO `u`"},
			observed:    []string{"GRANT " + tablePrivs + " ON `db`.`t` TO `u`@`%`"},
			diffs:       nil,
		},
		{
			description: "observed ALL on a table matches the full list",
			expected:    []string{"GRANT " + tablePrivs + " ON `db`.`t` TO `u`"},
			observed:    []string{"GRANT ALL PRIVILEGES ON `db`.`t` TO `u`@`%`"},
			diffs:       nil,
		},
		{
			description: "expected ALL on a database grants only what is missing",
			expected:    []string{"GRANT ALL PRIVILEGES ON `db`.* TO `u`"},
			observed:    []string{"GRANT " + strings.Replace(dbPrivs, "EVENT, ", "", 1) + " ON `db`.* TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Missing privilege: EVENT on `db`.*",
					Stmt:        "GRANT EVENT ON `db`.* TO `u`@`%`",
				},
			},
		},
		{
			description: "observed ALL on a database revokes only what is extra",
			expected:    []string{"GRANT " + strings.Replace(dbPrivs, "EVENT, ", "", 1) + " ON `db`.* TO `u`"},
			observed:    []string{"GRANT ALL PRIVILEGES ON `db`.* TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Has extra privilege: EVENT on `db`.*",
					Stmt:        "REVOKE EVENT ON `db`.* FROM `u`@`%`",
				},
			},
		},
		{
			description: "expected ALL on a table grants only what is missing",
			expected:    []string{"GRANT ALL PRIVILEGES ON `db`.`t` TO `u`"},
			observed:    []string{"GRANT " + strings.Replace(tablePrivs, "INDEX, ", "", 1) + " ON `db`.`t` TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Missing privilege: Index on `db`.`t`",
					Stmt:        "GRANT Index ON `db`.`t` TO `u`@`%`",
				},
			},
		},
		{
			description: "observed ALL on a table revokes only what is extra",
			expected:    []string{"GRANT " + strings.Replace(tablePrivs, "INDEX, ", "", 1) + " ON `db`.`t` TO `u`"},
			observed:    []string{"GRANT ALL PRIVILEGES ON `db`.`t` TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Has extra privilege: Index on `db`.`t`",
					Stmt:        "REVOKE Index ON `db`.`t` FROM `u`@`%`",
				},
			},
		},
		{
			description: "ALL WITH GRANT OPTION matches the full list WITH GRANT OPTION",
			expected:    []string{"GRANT ALL PRIVILEGES ON `db`.* TO `u` WITH GRANT OPTION"},
			observed:    []string{"GRANT " + dbPrivs + " ON `db`.* TO `u`@`%` WITH GRANT OPTION"},
			diffs:       nil,
		},
		{
			description: "ALL does not include GRANT OPTION, so a missing one is granted",
			expected:    []string{"GRANT ALL PRIVILEGES ON `db`.* TO `u` WITH GRANT OPTION"},
			observed:    []string{"GRANT ALL PRIVILEGES ON `db`.* TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Missing grant option on `db`.*",
					Stmt:        "GRANT USAGE ON `db`.* TO `u`@`%` WITH GRANT OPTION",
				},
			},
		},
		{
			description: "ALL does not include GRANT OPTION, so an extra one is revoked",
			expected:    []string{"GRANT ALL PRIVILEGES ON `db`.`t` TO `u`"},
			observed:    []string{"GRANT ALL PRIVILEGES ON `db`.`t` TO `u`@`%` WITH GRANT OPTION"},
			diffs: []Change{
				{
					Description: "Has extra grant option on `db`.`t`",
					Stmt:        "REVOKE GRANT OPTION ON `db`.`t` FROM `u`@`%`",
				},
			},
		},
		{
			description: "expected ALL on routines matches how SHOW GRANTS lists it",
			expected: []string{
				"GRANT ALL PRIVILEGES ON PROCEDURE `db`.`p` TO `u`",
				"GRANT ALL PRIVILEGES ON FUNCTION `db`.`f` TO `u`",
				"GRANT ALL PRIVILEGES ON LIBRARY `db`.`l` TO `u`",
			},
			observed: []string{
				"GRANT EXECUTE, ALTER ROUTINE ON PROCEDURE `db`.`p` TO `u`@`%`",
				"GRANT EXECUTE, ALTER ROUTINE ON FUNCTION `db`.`f` TO `u`@`%`",
				"GRANT EXECUTE, ALTER ROUTINE ON LIBRARY `db`.`l` TO `u`@`%`",
			},
			diffs: nil,
		},
		{
			description: "ALL on a procedure and a function returns only the differences",
			expected: []string{
				"GRANT ALL PRIVILEGES ON PROCEDURE `db`.`p` TO `u`",
				"GRANT EXECUTE ON FUNCTION `db`.`f` TO `u`",
			},
			observed: []string{
				"GRANT EXECUTE ON PROCEDURE `db`.`p` TO `u`@`%`",
				"GRANT ALL PRIVILEGES ON FUNCTION `db`.`f` TO `u`@`%`",
			},
			diffs: []Change{
				{
					Description: "Has extra privilege: ALTER ROUTINE on FUNCTION `db`.`f`",
					Stmt:        "REVOKE ALTER ROUTINE ON FUNCTION `db`.`f` FROM `u`@`%`",
				},
				{
					Description: "Missing privilege: ALTER ROUTINE on PROCEDURE `db`.`p`",
					Stmt:        "GRANT ALTER ROUTINE ON PROCEDURE `db`.`p` TO `u`@`%`",
				},
			},
		},
		{
			description: "a column privilege is granted after ALL's table-level revoke of the same type",
			expected:    []string{"GRANT SELECT (a), " + strings.Replace(tablePrivs, "SELECT, ", "", 1) + " ON `db`.`t` TO `u`"},
			observed:    []string{"GRANT ALL PRIVILEGES ON `db`.`t` TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Has extra privilege: Select on `db`.`t`",
					Stmt:        "REVOKE Select ON `db`.`t` FROM `u`@`%`",
				},
				{
					Description: "Missing privilege: Select (`a`) on `db`.`t`",
					Stmt:        "GRANT Select (`a`) ON `db`.`t` TO `u`@`%`",
				},
			},
		},
		{
			description: "a column privilege listed next to ALL is restored after the table-level revoke",
			expected:    []string{"GRANT SELECT (a), " + strings.Replace(tablePrivs, "SELECT, ", "", 1) + " ON `db`.`t` TO `u`"},
			observed: []string{
				"GRANT ALL PRIVILEGES ON `db`.`t` TO `u`@`%`",
				"GRANT SELECT (`a`) ON `db`.`t` TO `u`@`%`",
			},
			diffs: []Change{
				{
					Description: "Has extra privilege: Select on `db`.`t`",
					Stmt:        "REVOKE Select ON `db`.`t` FROM `u`@`%`",
				},
				{
					Description: "Privilege removed by the table-level revoke: Select (`a`) on `db`.`t`",
					Stmt:        "GRANT Select (`a`) ON `db`.`t` TO `u`@`%`",
				},
			},
		},
		{
			description: "a column privilege that SHOW GRANTS hides behind ALL is not reported as missing",
			expected: []string{
				"GRANT ALL PRIVILEGES ON `db`.`t` TO `u`",
				"GRANT SELECT (a) ON `db`.`t` TO `u`",
			},
			observed: []string{"GRANT ALL PRIVILEGES ON `db`.`t` TO `u`@`%`"},
			diffs:    nil,
		},
	}
	runDiffCases(t, tests)
}

// TestDiffRejectsAllPrivileges covers the forms of ALL PRIVILEGES that Diff does not
// expand, on both sides.
func TestDiffRejectsAllPrivileges(t *testing.T) {
	tests := []struct {
		grant string
		err   string
	}{
		{grant: "GRANT ALL PRIVILEGES ON *.* TO `u`", err: "not supported at the global level"},
		{grant: "GRANT ALL PRIVILEGES ON *.* TO `u` WITH GRANT OPTION", err: "not supported at the global level"},
		{grant: "GRANT ALL PRIVILEGES (a) ON `db`.`t` TO `u`", err: "cannot be combined"},
		{grant: "GRANT ALL PRIVILEGES, SELECT ON `db`.`t` TO `u`", err: "cannot be combined"},
		{grant: "GRANT ALL PRIVILEGES ON * TO `u`", err: "must name the database"},
	}
	other := []string{"GRANT USAGE ON *.* TO `u`"}
	for _, tt := range tests {
		t.Run(tt.grant, func(t *testing.T) {
			_, err := Diff([]string{tt.grant}, other)
			require.ErrorContains(t, err, tt.err)
			_, err = Diff(other, []string{tt.grant})
			require.ErrorContains(t, err, tt.err)
		})
	}
}

// TestDiffGrantOption covers WITH GRANT OPTION, which MySQL keeps once per level for
// static privileges and once per dynamic privilege.
func TestDiffGrantOption(t *testing.T) {
	var tests = []testCase{
		{
			description: "static and dynamic privileges WITH GRANT OPTION match SHOW GRANTS",
			expected:    []string{"GRANT SELECT, PROCESS, CONNECTION_ADMIN, XA_RECOVER_ADMIN ON *.* TO `u` WITH GRANT OPTION"},
			observed: []string{
				"GRANT SELECT, PROCESS ON *.* TO `u`@`%` WITH GRANT OPTION",
				"GRANT CONNECTION_ADMIN,XA_RECOVER_ADMIN ON *.* TO `u`@`%` WITH GRANT OPTION",
			},
			diffs: nil,
		},
		{
			description: "a dynamic privilege WITH GRANT OPTION does not give the static privileges GRANT OPTION",
			expected: []string{
				"GRANT SELECT ON *.* TO `u`",
				"GRANT CONNECTION_ADMIN ON *.* TO `u` WITH GRANT OPTION",
			},
			observed: []string{
				"GRANT SELECT ON *.* TO `u`@`%`",
				"GRANT CONNECTION_ADMIN ON *.* TO `u`@`%` WITH GRANT OPTION",
			},
			diffs: nil,
		},
		{
			description: "missing global grant option is granted without changing dynamic privileges",
			expected:    []string{"GRANT SELECT ON *.* TO `u` WITH GRANT OPTION", "GRANT CONNECTION_ADMIN ON *.* TO `u`"},
			observed: []string{
				"GRANT SELECT ON *.* TO `u`@`%`",
				"GRANT CONNECTION_ADMIN ON *.* TO `u`@`%`",
			},
			diffs: []Change{
				{
					Description: "Missing grant option on *.*",
					Stmt:        "GRANT USAGE ON *.* TO `u`@`%` WITH GRANT OPTION",
				},
			},
		},
		{
			description: "extra database grant option is revoked",
			expected:    []string{"GRANT SELECT ON `db`.* TO `u`"},
			observed:    []string{"GRANT SELECT ON `db`.* TO `u`@`%` WITH GRANT OPTION"},
			diffs: []Change{
				{
					Description: "Has extra grant option on `db`.*",
					Stmt:        "REVOKE GRANT OPTION ON `db`.* FROM `u`@`%`",
				},
			},
		},
		{
			description: "grant option left on a level with no privileges is revoked",
			expected:    []string{"GRANT USAGE ON *.* TO `u`"},
			observed: []string{
				"GRANT USAGE ON *.* TO `u`@`%`",
				"GRANT USAGE ON `db`.* TO `u`@`%` WITH GRANT OPTION",
			},
			diffs: []Change{
				{
					Description: "Has extra grant option on `db`.*",
					Stmt:        "REVOKE GRANT OPTION ON `db`.* FROM `u`@`%`",
				},
			},
		},
		{
			description: "grant option on a table covers its column privileges",
			expected:    []string{"GRANT SELECT (a), INSERT ON `db`.`t` TO `u` WITH GRANT OPTION"},
			observed:    []string{"GRANT SELECT (`a`) ON `db`.`t` TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Missing privilege: Insert on `db`.`t`",
					Stmt:        "GRANT Insert ON `db`.`t` TO `u`@`%`",
				},
				{
					Description: "Missing grant option on `db`.`t`",
					Stmt:        "GRANT USAGE ON `db`.`t` TO `u`@`%` WITH GRANT OPTION",
				},
			},
		},
		{
			description: "missing routine grant option is granted",
			expected:    []string{"GRANT EXECUTE ON PROCEDURE `db`.`p` TO `u` WITH GRANT OPTION"},
			observed:    []string{"GRANT EXECUTE ON PROCEDURE `db`.`p` TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Missing grant option on PROCEDURE `db`.`p`",
					Stmt:        "GRANT USAGE ON PROCEDURE `db`.`p` TO `u`@`%` WITH GRANT OPTION",
				},
			},
		},
		{
			description: "a missing dynamic privilege is granted with its grant option",
			expected:    []string{"GRANT SELECT, CONNECTION_ADMIN ON *.* TO `u` WITH GRANT OPTION"},
			observed:    []string{"GRANT SELECT ON *.* TO `u`@`%` WITH GRANT OPTION"},
			diffs: []Change{
				{
					Description: "Missing privilege: CONNECTION_ADMIN on *.*",
					Stmt:        "GRANT CONNECTION_ADMIN ON *.* TO `u`@`%` WITH GRANT OPTION",
				},
			},
		},
		{
			description: "missing grant option on a held dynamic privilege is granted",
			expected:    []string{"GRANT CONNECTION_ADMIN ON *.* TO `u` WITH GRANT OPTION"},
			observed:    []string{"GRANT USAGE ON *.* TO `u`@`%`", "GRANT CONNECTION_ADMIN ON *.* TO `u`@`%`"},
			diffs: []Change{
				{
					Description: "Missing grant option: CONNECTION_ADMIN on *.*",
					Stmt:        "GRANT CONNECTION_ADMIN ON *.* TO `u`@`%` WITH GRANT OPTION",
				},
			},
		},
		{
			description: "extra grant option on a dynamic privilege is cleared by revoking and granting it again",
			expected:    []string{"GRANT SELECT ON *.* TO `u` WITH GRANT OPTION", "GRANT CONNECTION_ADMIN ON *.* TO `u`"},
			observed: []string{
				"GRANT SELECT ON *.* TO `u`@`%` WITH GRANT OPTION",
				"GRANT CONNECTION_ADMIN ON *.* TO `u`@`%` WITH GRANT OPTION",
			},
			diffs: []Change{
				{
					Description: "Has extra grant option: CONNECTION_ADMIN on *.*",
					Stmt:        "REVOKE CONNECTION_ADMIN ON *.* FROM `u`@`%`",
				},
				{
					Description: "Privilege removed to clear its grant option: CONNECTION_ADMIN on *.*",
					Stmt:        "GRANT CONNECTION_ADMIN ON *.* TO `u`@`%`",
				},
			},
		},
		{
			description: "an extra dynamic privilege WITH GRANT OPTION is revoked once",
			expected:    []string{"GRANT SELECT ON *.* TO `u`"},
			observed:    []string{"GRANT SELECT ON *.* TO `u`@`%`", "GRANT CONNECTION_ADMIN ON *.* TO `u`@`%` WITH GRANT OPTION"},
			diffs: []Change{
				{
					Description: "Has extra privilege: CONNECTION_ADMIN on *.*",
					Stmt:        "REVOKE CONNECTION_ADMIN ON *.* FROM `u`@`%`",
				},
			},
		},
		{
			description: "revoking the global GRANT OPTION is followed by granting the expected dynamic one again",
			expected:    []string{"GRANT SELECT ON *.* TO `u`", "GRANT CONNECTION_ADMIN ON *.* TO `u` WITH GRANT OPTION"},
			observed: []string{
				"GRANT SELECT ON *.* TO `u`@`%` WITH GRANT OPTION",
				"GRANT CONNECTION_ADMIN,XA_RECOVER_ADMIN ON *.* TO `u`@`%` WITH GRANT OPTION",
			},
			diffs: []Change{
				{Description: "Has extra privilege: XA_RECOVER_ADMIN on *.*", Stmt: "REVOKE XA_RECOVER_ADMIN ON *.* FROM `u`@`%`"},
				{Description: "Has extra grant option on *.*", Stmt: "REVOKE GRANT OPTION ON *.* FROM `u`@`%`"},
				{
					Description: "Grant option removed by the revoke on *.*: CONNECTION_ADMIN on *.*",
					Stmt:        "GRANT CONNECTION_ADMIN ON *.* TO `u`@`%` WITH GRANT OPTION",
				},
			},
		},
	}
	runDiffCases(t, tests)
}

// TestDiffRoles covers roles held with and without WITH ADMIN OPTION.
func TestDiffRoles(t *testing.T) {
	runDiffCases(t, []testCase{
		{
			description: "the same admin option on both sides has no changes",
			expected:    []string{"GRANT `reader`, `writer` TO `u` WITH ADMIN OPTION"},
			observed:    []string{"GRANT `reader`@`%`,`writer`@`%` TO `u`@`%` WITH ADMIN OPTION"},
		},
		{
			description: "a missing role is granted with its admin option",
			expected:    []string{"GRANT `reader` TO `u` WITH ADMIN OPTION"},
			observed:    []string{"GRANT USAGE ON *.* TO `u`@`%`"},
			diffs: []Change{{
				Description: "Missing role: `reader`@`%`",
				Stmt:        "GRANT `reader`@`%` TO `u`@`%` WITH ADMIN OPTION",
			}},
		},
		{
			description: "a held role gains the admin option",
			expected:    []string{"GRANT `reader` TO `u` WITH ADMIN OPTION"},
			observed:    []string{"GRANT `reader`@`%` TO `u`@`%`"},
			diffs: []Change{{
				Description: "Missing admin option on role: `reader`@`%`",
				Stmt:        "GRANT `reader`@`%` TO `u`@`%` WITH ADMIN OPTION",
			}},
		},
		{
			description: "an extra role with the admin option is revoked",
			expected:    []string{"GRANT USAGE ON *.* TO `u`"},
			observed:    []string{"GRANT `reader`@`%` TO `u`@`%` WITH ADMIN OPTION"},
			diffs: []Change{{
				Description: "Has extra role: `reader`@`%`",
				Stmt:        "REVOKE `reader`@`%` FROM `u`@`%`",
			}},
		},
		{
			description: "a later grant without the admin option does not remove it",
			expected:    []string{"GRANT `reader` TO `u` WITH ADMIN OPTION", "GRANT `reader` TO `u`"},
			observed:    []string{"GRANT `reader`@`%` TO `u`@`%` WITH ADMIN OPTION"},
		},
	})
}

// TestDiffProxies covers GRANT PROXY and the global GRANT OPTION that it can set.
func TestDiffProxies(t *testing.T) {
	runDiffCases(t, []testCase{
		{
			description: "the same proxies on both sides have no changes",
			expected:    []string{"GRANT PROXY ON `app`@`LOCALHOST` TO `u`", "GRANT PROXY ON ''@'' TO `u`"},
			observed: []string{
				"GRANT USAGE ON *.* TO `u`@`%`",
				"GRANT PROXY ON `app`@`localhost` TO `u`@`%`",
				"GRANT PROXY ON ``@`` TO `u`@`%`",
			},
		},
		{
			description: "missing proxies are granted and extra ones are revoked",
			expected:    []string{"GRANT PROXY ON `app` TO `u`"},
			observed:    []string{"GRANT PROXY ON `old`@`%` TO `u`@`%` WITH GRANT OPTION"},
			diffs: []Change{
				{Description: "Missing proxy: `app`@`%`", Stmt: "GRANT PROXY ON `app`@`%` TO `u`@`%`"},
				{Description: "Has extra proxy: `old`@`%`", Stmt: "REVOKE PROXY ON `old`@`%` FROM `u`@`%`"},
			},
		},
		{
			description: "a proxy loses its grant option by being granted again",
			expected:    []string{"GRANT PROXY ON `app` TO `u`"},
			observed:    []string{"GRANT PROXY ON `app`@`%` TO `u`@`%` WITH GRANT OPTION"},
			diffs: []Change{{
				Description: "Has extra grant option on proxy: `app`@`%`",
				Stmt:        "GRANT PROXY ON `app`@`%` TO `u`@`%`",
			}},
		},
		{
			description: "the global grant option that granting proxies adds is revoked once",
			expected:    []string{"GRANT PROXY ON `a` TO `u` WITH GRANT OPTION", "GRANT PROXY ON `b` TO `u` WITH GRANT OPTION"},
			observed:    []string{"GRANT PROXY ON `a`@`%` TO `u`@`%`"},
			diffs: []Change{
				{Description: "Missing grant option on proxy: `a`@`%`", Stmt: "GRANT PROXY ON `a`@`%` TO `u`@`%` WITH GRANT OPTION"},
				{Description: "Missing proxy: `b`@`%`", Stmt: "GRANT PROXY ON `b`@`%` TO `u`@`%` WITH GRANT OPTION"},
				{Description: "Grant option on *.* added by granting a proxy WITH GRANT OPTION", Stmt: "REVOKE GRANT OPTION ON *.* FROM `u`@`%`"},
			},
		},
		{
			description: "an extra global grant option is revoked once, after the proxy is granted",
			expected:    []string{"GRANT PROXY ON `a` TO `u` WITH GRANT OPTION"},
			observed:    []string{"GRANT USAGE ON *.* TO `u`@`%` WITH GRANT OPTION"},
			diffs: []Change{
				{Description: "Missing proxy: `a`@`%`", Stmt: "GRANT PROXY ON `a`@`%` TO `u`@`%` WITH GRANT OPTION"},
				{Description: "Has extra grant option on *.*", Stmt: "REVOKE GRANT OPTION ON *.* FROM `u`@`%`"},
			},
		},
		{
			description: "an expected global grant option is not revoked",
			expected:    []string{"GRANT USAGE ON *.* TO `u` WITH GRANT OPTION", "GRANT PROXY ON `a` TO `u` WITH GRANT OPTION"},
			observed:    []string{"GRANT USAGE ON *.* TO `u`@`%` WITH GRANT OPTION"},
			diffs: []Change{
				{Description: "Missing proxy: `a`@`%`", Stmt: "GRANT PROXY ON `a`@`%` TO `u`@`%` WITH GRANT OPTION"},
			},
		},
		{
			description: "the last grant for a proxied account decides its grant option",
			expected:    []string{"GRANT PROXY ON `a` TO `u` WITH GRANT OPTION", "GRANT PROXY ON `a` TO `u`"},
			observed:    []string{"GRANT PROXY ON `a`@`%` TO `u`@`%`"},
		},
	})
}

// TestDiffRejects covers statements that Diff cannot represent or cannot change safely.
// Each error has to say what is wrong, because the caller sees nothing else.
func TestDiffRejects(t *testing.T) {
	const usage = "GRANT USAGE ON *.* TO `u`@`%`"
	tests := []struct {
		name     string
		expected string
		observed string
		err      string
	}{
		{
			name:     "removing the admin option from a role",
			expected: "GRANT `reader` TO `u`",
			observed: "GRANT `reader`@`%` TO `u`@`%` WITH ADMIN OPTION",
			err:      "removing WITH ADMIN OPTION is not supported: `u`@`%` has it on role `reader`@`%`",
		},
		{
			name:     "GRANT AS",
			expected: "GRANT SELECT ON *.* TO `u` AS `root`",
			observed: usage,
			err:      "GRANT ... AS is not supported: `u`@`%`",
		},
		{
			name:     "GRANT AS with a role",
			expected: "GRANT SELECT ON *.* TO `u` AS `root` WITH ROLE NONE",
			observed: usage,
			err:      "GRANT ... AS is not supported: `u`@`%`",
		},
		{
			name:     "a partial revoke",
			expected: usage,
			observed: "REVOKE INSERT ON `mysql`.* FROM `u`@`%`",
			err:      "REVOKE statements (partial revokes) are not supported: REVOKE INSERT ON `mysql`.* FROM `u`@`%`",
		},
		{
			name:     "a statement that is not a grant",
			expected: "CREATE USER `u` IDENTIFIED BY 'secret'",
			observed: usage,
			err:      "not a GRANT statement: *ast.CreateUserStmt",
		},
		{
			name:     "a proxy grant on CURRENT_USER",
			expected: "GRANT PROXY ON CURRENT_USER() TO `u`",
			observed: usage,
			err:      "GRANT PROXY ON CURRENT_USER is not supported, name the account: `u`@`%`",
		},
		{
			name:     "a proxy grant to CURRENT_USER, which is not the anonymous account",
			expected: "GRANT PROXY ON `app` TO CURRENT_USER()",
			observed: "GRANT USAGE ON *.* TO ``@``",
			err:      "grants to CURRENT_USER are not supported",
		},
		{
			name:     "a privilege grant to CURRENT_USER",
			expected: "GRANT SELECT ON *.* TO CURRENT_USER()",
			observed: "GRANT USAGE ON *.* TO ``@``",
			err:      "grants to CURRENT_USER are not supported",
		},
		{
			name:     "a role grant to CURRENT_USER",
			expected: "GRANT `reader` TO CURRENT_USER",
			observed: "GRANT USAGE ON *.* TO ``@``",
			err:      "grants to CURRENT_USER are not supported",
		},
		{
			name:     "a proxy grant to several users",
			expected: "GRANT PROXY ON `app` TO `u`, `v`",
			observed: usage,
			err:      "multiple users in privileges",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			changes, err := Diff([]string{tt.expected}, []string{tt.observed})
			require.ErrorContains(t, err, tt.err)
			require.NotContains(t, err.Error(), "secret")
			require.Empty(t, changes)
		})
	}
}

func runDiffCases(t *testing.T, tests []testCase) {
	t.Helper()
	for _, test := range tests {
		diffs, err := Diff(test.expected, test.observed)
		if test.err {
			require.Error(t, err, test.description)
		} else {
			require.NoError(t, err, test.description)
			require.Equal(t, test.diffs, diffs, test.description)
		}
	}
}
