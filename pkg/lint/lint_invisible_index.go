package lint

import (
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/statement"
)

func init() {
	Register(&InvisibleIndexBeforeDropLinter{})
}

// InvisibleIndexBeforeDropLinter checks that indexes are made invisible before dropping.
// This is a safety practice to ensure the index is not needed before permanently removing it.
type InvisibleIndexBeforeDropLinter struct {
	raiseError bool
}

func (l *InvisibleIndexBeforeDropLinter) String() string {
	return Stringer(l)
}

func (l *InvisibleIndexBeforeDropLinter) Name() string {
	return "invisible_index_before_drop"
}

func (l *InvisibleIndexBeforeDropLinter) Description() string {
	return "Requires indexes to be made invisible before dropping them as a safety measure"
}

func (l *InvisibleIndexBeforeDropLinter) Configure(config map[string]string) error {
	for k, v := range config {
		switch k {
		case "raiseError":
			boolVal, err := ConfigBool(v, k)
			if err != nil {
				return err
			}

			l.raiseError = boolVal
		default:
			return fmt.Errorf("unknown config key for %s: %s", l.Name(), k)
		}
	}

	return nil
}

func (l *InvisibleIndexBeforeDropLinter) DefaultConfig() map[string]string {
	return map[string]string{
		"raiseError": "true",
	}
}

var _ ConfigurableLinter = &InvisibleIndexBeforeDropLinter{}

func (l *InvisibleIndexBeforeDropLinter) Lint(existingTables []*statement.CreateTable, changes []*statement.AbstractStatement) []Violation {
	severity := SeverityWarning
	if l.raiseError {
		severity = SeverityError
	}

	var violations []Violation

	for _, stmt := range changes {
		// Only check ALTER TABLE statements
		if !stmt.IsAlterTable() {
			continue
		}

		alterStmt, ok := (*stmt.StmtNode).(*ast.AlterTableStmt)
		if !ok {
			continue
		}

		tableName := stmt.Table

		// Check each ALTER specification
		for _, spec := range alterStmt.Specs {
			if spec.Tp != ast.AlterTableDropIndex {
				continue
			}

			indexName := spec.Name

			// Check whether the index is already invisible in the pre-state.
			// MySQL treats table and index identifiers case-insensitively, so
			// match with EqualFold — otherwise a DROP INDEX whose letter-case
			// differs from the CREATE TABLE definition would falsely flag an
			// index that is already invisible.
			var existing *statement.CreateTable
			madeInvisible := false
			for _, ct := range existingTables {
				if !strings.EqualFold(ct.GetTableName(), tableName) {
					continue
				}
				existing = ct
				for _, idx := range ct.GetIndexes() {
					if strings.EqualFold(idx.Name, indexName) && idx.Invisible != nil && *idx.Invisible {
						madeInvisible = true
						break
					}
				}
			}
			if madeInvisible {
				continue
			}

			location := &Location{Table: tableName, Index: &indexName}
			replacement, known := replacementFor(existing, alterStmt, indexName)
			if known && replacement.covering != nil {
				violations = append(violations, Violation{
					Linter:   l,
					Severity: SeverityInfo,
					Message:  coveredDropMessage(indexName, replacement),
					Location: location,
				})
				continue
			}
			if known && replacement.rebuilt != nil {
				suggestion := fmt.Sprintf("Add the new index under another name, make %s invisible, and drop it once no query needs it", indexName)
				violations = append(violations, Violation{
					Linter:     l,
					Severity:   severity,
					Message:    narrowedRebuildMessage(indexName, replacement),
					Location:   location,
					Suggestion: &suggestion,
				})
				continue
			}

			suggestion := fmt.Sprintf("First make the index invisible: ALTER TABLE %s ALTER INDEX %s INVISIBLE", tableName, indexName)
			violations = append(violations, Violation{
				Linter:     l,
				Severity:   severity,
				Message:    fmt.Sprintf("Index %q should be made invisible before dropping to ensure it's not needed", indexName),
				Location:   location,
				Suggestion: &suggestion,
			})
		}
	}

	return violations
}

// coveredDropMessage explains why dropping an index that another index covers
// needs no invisible step: every query that uses it can use the other index.
func coveredDropMessage(indexName string, r indexReplacement) string {
	covering := r.covering
	if strings.EqualFold(covering.name, indexName) {
		if sameColumns(covering.parts, r.dropped.parts) {
			return fmt.Sprintf("Index %q is rebuilt on the same columns %s, so queries that use it now can still use it. It does not need to be made invisible first.",
				indexName, columnList(covering.parts))
		}
		return fmt.Sprintf("Index %q is rebuilt as %s, which starts with its current columns %s followed by the primary key, the order it already keeps rows in. Queries that use it now can still use it, so it does not need to be made invisible first.",
			indexName, columnList(covering.parts), columnList(r.dropped.parts))
	}
	if sameColumns(covering.parts, r.dropped.parts) {
		return fmt.Sprintf("Index %q has the same columns %s as index %q, which the table keeps, so queries that use it now can use %q. It does not need to be made invisible first.",
			indexName, columnList(r.dropped.parts), covering.name, covering.name)
	}
	return fmt.Sprintf("Index %q is covered by index %q %s, which starts with its columns %s followed by the primary key, the order it already keeps rows in. Queries that use it now can use %q, so it does not need to be made invisible first.",
		indexName, covering.name, columnList(covering.parts), columnList(r.dropped.parts), covering.name)
}

// narrowedRebuildMessage says what changes when an ALTER TABLE drops an index
// and adds one under the same name that does not cover it. Making the old
// index invisible first is not possible here, because both have the same name.
func narrowedRebuildMessage(indexName string, r indexReplacement) string {
	if missing := missingColumns(r.dropped.parts, r.rebuilt.parts); len(missing) > 0 {
		columns := joinWithAnd(missing)
		return fmt.Sprintf("Index %q is rebuilt as %s without %s, so queries that use it to filter or sort on %s will read more rows.",
			indexName, columnList(r.rebuilt.parts), columns, columns)
	}
	return fmt.Sprintf("Index %q is rebuilt as %s instead of %s, which changes the order it keeps rows in, so queries that rely on its current order will have to sort.",
		indexName, columnList(r.rebuilt.parts), columnList(r.dropped.parts))
}
