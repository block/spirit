// Package lint provides a framework for static analysis of MySQL schema definitions
// and DDL statements. It enables validation and best-practice enforcement beyond
// the runtime checks provided by the check package.
//
// The linter framework operates on parsed CREATE TABLE statements rather than live
// database connections.
//
// # Basic Usage
//
// Linters are registered via init() functions and executed via RunLinters():
//
//	package naming
//
//	func init() {
//	    lint.Register(TableNameLinter{})
//	}
//
//	// Later, run all linters:
//	violations := lint.RunLinters(tables, stmts, config)
//
// # Creating a Linter
//
// To create a custom linter, implement the Linter interface:
//
//	type MyLinter struct{}
//
//	func (l *MyLinter) Name() string { return "my_linter" }
//	func (l *MyLinter) Category() string { return "custom" }
//	func (l *MyLinter) Description() string { return "My custom linter" }
//	func (l *MyLinter) Lint(createTables []*statement.CreateTable, statements []*statement.AbstractStatement) []lint.Violation {
//	    // Perform linting logic
//	    return violations
//	}
//
// # Configuration
//
// Linters can be enabled/disabled via the Config.Enabled map:
//
//	config := lint.Config{
//	    Enabled: map[string]bool{
//	        "table_name": true,
//	        "column_name": false,
//	    },
//	}
//
// Configurable linters can implement the ConfigurableLinter interface to accept
// custom settings via Config.Settings. Settings must be provided as map[string]string:
//
//	config := lint.Config{
//	    Settings: map[string]map[string]string{
//	        "my_linter": {
//	            "option1": "value1",
//	            "option2": "value2",
//	        },
//	    },
//	}
package lint

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/statement"
)

// Config holds linter configuration
type Config struct {
	// Enabled maps linter names to whether they are enabled
	// If a linter is not in this map, it runs
	Enabled map[string]bool

	// Settings maps linter names to their configuration as map[string]string
	// Each linter's settings are provided as key-value string pairs
	Settings map[string]map[string]string

	// LintOnlyChanges indicates whether to lint only the changes
	// or all of the existing schema plus the changes.
	LintOnlyChanges bool

	// IgnoreTables can be used to discard violations for specific tables
	IgnoreTables map[string]bool
}

// RunLinters runs all enabled linters and returns any violations found.
// Linters are executed in an undefined order.
//
// Every registered linter runs unless config.Enabled maps its name to false.
//
// If a linter implements ConfigurableLinter and has settings in config.Settings,
// those settings are applied before running the linter.
func RunLinters(existingSchema []*statement.CreateTable, changes []*statement.AbstractStatement, config Config) ([]Violation, error) {
	var errs []error

	// Acquired as a writer (not a reader) because Configure() mutates the
	// globally-registered linter singletons. Concurrent RunLinters calls
	// would otherwise race on those fields — see issue #747.
	lock.Lock()
	defer lock.Unlock()

	var violations []Violation

	for name, linter := range linters {
		// Skip a linter the config explicitly disables
		if enabled, ok := config.Enabled[name]; ok && !enabled {
			continue
		}

		// Apply configuration if available
		if configurableLinter, ok := linter.l.(ConfigurableLinter); ok {
			// Start with default config
			defaultConfig := configurableLinter.DefaultConfig()

			// Merge user settings with defaults (user settings override defaults)
			finalConfig := make(map[string]string)
			maps.Copy(finalConfig, defaultConfig)
			maps.Copy(finalConfig, config.Settings[name])

			// Apply the merged configuration
			err := configurableLinter.Configure(finalConfig)
			if err != nil {
				// Configuration error - skip this linter
				fmt.Fprintf(os.Stderr, "Error configuring %s: %s\n", name, err)
				errs = append(errs, err)

				continue
			}
		}

		// Run the linter
		lintViolations := linter.l.Lint(existingSchema, changes)
		violations = append(violations, lowerPreExistingErrors(linter.l, existingSchema, changes, lintViolations)...)
	}

	// The linters are agnostic to this, but depending on how RunLinters is called,
	// we may remove the violations that pertain to tables which are unchanged.
	if config.LintOnlyChanges {
		var filtered []Violation
		tables := extractTablesFromChanges(changes)
		for _, v := range violations {
			if v.Location != nil {
				if _, ok := tables[v.Location.Table]; ok {
					filtered = append(filtered, v)
				}
			}
		}
		violations = filtered
	}

	if len(config.IgnoreTables) > 0 {
		var filtered []Violation
		for _, v := range violations {
			if v.Location == nil || !config.IgnoreTables[v.Location.Table] {
				filtered = append(filtered, v)
			}
		}
		violations = filtered
	}

	return violations, errors.Join(errs...)
}

// lowerPreExistingErrors reports as a warning each error that the linter
// also finds in the existing schema on its own, before any change. Such a
// finding is about what a table already has, such as a VARCHAR primary key
// that a change only adds a comment to. Only what a change introduces is an
// error, so a change is never blocked by a finding it did not cause. A
// finding about a statement, such as an unsafe DROP COLUMN, has no
// counterpart in the existing schema and keeps its severity, and so does a
// finding on a table or column the changes create, even one that reuses a
// dropped name.
func lowerPreExistingErrors(l Linter, existingSchema []*statement.CreateTable, changes []*statement.AbstractStatement, violations []Violation) []Violation {
	if len(changes) == 0 || !HasErrors(violations) {
		return violations
	}
	// A linter may return the same slice on every call, so lower severities
	// on a copy that the existing-schema run below cannot touch.
	violations = slices.Clone(violations)
	created := createdInChanges(changes)
	before := make(map[findingKey]bool)
	for _, v := range l.Lint(existingSchema, nil) {
		before[keyOfFinding(v)] = true
	}
	for i, v := range violations {
		if v.Severity != SeverityError || created.has(v.Location) {
			continue
		}
		if before[keyOfFinding(v)] {
			violations[i].Severity = SeverityWarning
		}
	}
	return violations
}

// findingKey identifies a finding apart from its severity: what it says and
// where. A finding the existing schema already has carries the same key in a
// change's post-state. The table is kept as the linter reports it, because
// table names can be case-sensitive. Columns never are, so the column and
// the message, which spells the column as each schema does, are lowercased.
type findingKey struct {
	table, column, message string
}

func keyOfFinding(v Violation) findingKey {
	key := findingKey{message: strings.ToLower(v.Message)}
	if v.Location == nil {
		return key
	}
	key.table = v.Location.Table
	if v.Location.Column != nil {
		key.column = strings.ToLower(*v.Location.Column)
	}
	return key
}

// createdObjects holds the tables and columns that changes create, by
// lowercased name. Lowercasing errs toward treating a table as created, which
// keeps a finding's severity rather than lowering it.
type createdObjects struct {
	tables  map[string]bool
	columns map[string]map[string]bool
}

// createdInChanges returns the tables that changes create or rename into,
// and the columns they add or rename into. A column only modified, or renamed
// to a different letter case of its own name, is not created.
func createdInChanges(changes []*statement.AbstractStatement) createdObjects {
	created := createdObjects{tables: newTablesInChanges(changes), columns: make(map[string]map[string]bool)}
	addColumn := func(table, column string) {
		t := strings.ToLower(table)
		if created.columns[t] == nil {
			created.columns[t] = make(map[string]bool)
		}
		created.columns[t][strings.ToLower(column)] = true
	}
	for _, change := range changes {
		if change == nil {
			continue
		}
		if rename, ok := (*change.StmtNode).(*ast.RenameTableStmt); ok {
			for _, t := range rename.TableToTables {
				created.tables[strings.ToLower(t.NewTable.Name.O)] = true
			}
			continue
		}
		at, ok := change.AsAlterTable()
		if !ok {
			continue
		}
		for _, spec := range at.Specs {
			if spec.Tp == ast.AlterTableRenameTable && spec.NewTable != nil {
				created.tables[strings.ToLower(spec.NewTable.Name.O)] = true
			}
			for _, col := range spec.NewColumns {
				if col.Name != nil && columnCreatedBy(spec, col.Name.Name.O) {
					addColumn(change.Table, col.Name.Name.O)
				}
			}
		}
	}
	return created
}

// columnCreatedBy reports whether an ALTER TABLE spec creates the named
// column: ADD COLUMN does, and so does CHANGE COLUMN when it renames the
// column to anything other than a different letter case of its own name.
func columnCreatedBy(spec *ast.AlterTableSpec, column string) bool {
	if spec.Tp == ast.AlterTableAddColumns {
		return true
	}
	return spec.Tp == ast.AlterTableChangeColumn && spec.OldColumnName != nil && !strings.EqualFold(column, spec.OldColumnName.Name.O)
}

// has reports whether a finding's location is a table or column that the
// changes create.
func (c createdObjects) has(loc *Location) bool {
	if loc == nil {
		return false
	}
	table := strings.ToLower(loc.Table)
	if c.tables[table] {
		return true
	}
	return loc.Column != nil && c.columns[table][strings.ToLower(*loc.Column)]
}

func extractTablesFromChanges(changes []*statement.AbstractStatement) map[string]struct{} {
	tables := make(map[string]struct{})
	for _, stmt := range changes {
		tables[stmt.Table] = struct{}{}
		// PostState reports a table renamed by ALTER TABLE ... RENAME under
		// its new name.
		at, ok := stmt.AsAlterTable()
		if !ok {
			continue
		}
		for _, spec := range at.Specs {
			if spec.Tp == ast.AlterTableRenameTable && spec.NewTable != nil {
				tables[spec.NewTable.Name.O] = struct{}{}
			}
		}
	}
	return tables
}

// HasErrors returns true if any violations have ERROR severity.
func HasErrors(violations []Violation) bool {
	for _, v := range violations {
		if v.Severity == SeverityError {
			return true
		}
	}

	return false
}

// AlterTableTypeToString converts an AlterTableType constant to a human-readable string
func AlterTableTypeToString(tp ast.AlterTableType) string {
	switch tp { //nolint:exhaustive
	case ast.AlterTableOption:
		return "ALTER TABLE OPTION"
	case ast.AlterTableAddColumns:
		return "ADD COLUMN"
	case ast.AlterTableAddConstraint:
		return "ADD CONSTRAINT"
	case ast.AlterTableDropColumn:
		return "DROP COLUMN"
	case ast.AlterTableDropPrimaryKey:
		return "DROP PRIMARY KEY"
	case ast.AlterTableDropIndex:
		return "DROP INDEX"
	case ast.AlterTableDropForeignKey:
		return "DROP FOREIGN KEY"
	case ast.AlterTableModifyColumn:
		return "MODIFY COLUMN"
	case ast.AlterTableChangeColumn:
		return "CHANGE COLUMN"
	case ast.AlterTableRenameColumn:
		return "RENAME COLUMN"
	case ast.AlterTableRenameTable:
		return "RENAME TABLE"
	case ast.AlterTableAlterColumn:
		return "ALTER COLUMN"
	case ast.AlterTableLock:
		return "LOCK"
	case ast.AlterTableAlgorithm:
		return "ALGORITHM"
	case ast.AlterTableRenameIndex:
		return "RENAME INDEX"
	case ast.AlterTableForce:
		return "FORCE"
	case ast.AlterTableAddPartitions:
		return "ADD PARTITION"
	case ast.AlterTableCoalescePartitions:
		return "COALESCE PARTITION"
	case ast.AlterTableDropPartition:
		return "DROP PARTITION"
	case ast.AlterTableTruncatePartition:
		return "TRUNCATE PARTITION"
	case ast.AlterTablePartition:
		return "PARTITION BY"
	case ast.AlterTableEnableKeys:
		return "ENABLE KEYS"
	case ast.AlterTableDisableKeys:
		return "DISABLE KEYS"
	case ast.AlterTableRemovePartitioning:
		return "REMOVE PARTITIONING"
	case ast.AlterTableWithValidation:
		return "WITH VALIDATION"
	case ast.AlterTableWithoutValidation:
		return "WITHOUT VALIDATION"
	case ast.AlterTableSecondaryLoad:
		return "SECONDARY_LOAD"
	case ast.AlterTableSecondaryUnload:
		return "SECONDARY_UNLOAD"
	case ast.AlterTableRebuildPartition:
		return "REBUILD PARTITION"
	case ast.AlterTableReorganizePartition:
		return "REORGANIZE PARTITION"
	case ast.AlterTableCheckPartitions:
		return "CHECK PARTITION"
	case ast.AlterTableExchangePartition:
		return "EXCHANGE PARTITION"
	case ast.AlterTableOptimizePartition:
		return "OPTIMIZE PARTITION"
	case ast.AlterTableRepairPartition:
		return "REPAIR PARTITION"
	case ast.AlterTableImportPartitionTablespace:
		return "IMPORT PARTITION TABLESPACE"
	case ast.AlterTableDiscardPartitionTablespace:
		return "DISCARD PARTITION TABLESPACE"
	case ast.AlterTableAlterCheck:
		return "ALTER CHECK"
	case ast.AlterTableDropCheck:
		return "DROP CHECK"
	case ast.AlterTableDropConstraint:
		return "DROP CONSTRAINT"
	case ast.AlterTableImportTablespace:
		return "IMPORT TABLESPACE"
	case ast.AlterTableDiscardTablespace:
		return "DISCARD TABLESPACE"
	case ast.AlterTableIndexInvisible:
		return "ALTER INDEX INVISIBLE"
	case ast.AlterTableOrderByColumns:
		return "ORDER BY"
	default:
		return fmt.Sprintf("ALTER TABLE (type %d)", tp)
	}
}
