package statement

import (
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/parser/mysql"
)

// NativeDDLMightComplete reports whether MySQL's native DDL might complete the
// statement, the way Spirit attempts it before falling back to its copy
// process: ALGORITHM=INSTANT first, then ALGORITHM=INPLACE, LOCK=NONE when
// AlgorithmInplaceConsideredSafe accepts the statement.
//
// It answers false only when neither can succeed: the statement is not one
// Spirit sends to INPLACE, and it has a clause MySQL never performs as
// INSTANT on any version Spirit supports. MySQL applies ALGORITHM=INSTANT to
// the whole statement, so one such clause is enough. blocker then describes
// that clause in a few words, naming the column or index as the statement
// spells it ("moves column `status`"), for a caller to show whoever wrote the
// statement. A caller that also knows the copy process refuses the table, such
// as from check.TableRefusal, can then report the statement's failure as
// certain before running anything.
//
// The answer is conservative: true means "might complete", not "will". A
// clause whose effect depends on something the inputs do not carry counts as
// one that might be INSTANT, and so does every clause not listed below, so a
// false answer never blocks a statement MySQL could complete natively.
//
// Two things the inputs do not carry are why a true answer can still fail.
// One is the server's minor version: INSTANT DROP COLUMN, and INSTANT ADD
// COLUMN anywhere other than the end of the table, need MySQL 8.0.29 or later,
// so they fail on Aurora 3.04, which is 8.0.28. The other is how many instant
// row versions the table has used: once a table reaches the version-dependent
// maximum of INSTANT ADD and DROP COLUMN operations (counted in
// INFORMATION_SCHEMA.INNODB_TABLES.TOTAL_ROW_VERSIONS; see
// TestForNonInstantBurn in pkg/migration), MySQL requires a rebuild, and
// INSTANT fails even for a clause that is otherwise eligible. Neither can turn
// a false answer into a success.
//
// The clauses that answer false:
//
//   - ADD of an index, unique key, primary key, or foreign key, and DROP
//     PRIMARY KEY.
//   - ADD COLUMN of a column that is AUTO_INCREMENT, a STORED generated column,
//     or one declared PRIMARY KEY or UNIQUE.
//   - The table options ENGINE, ROW_FORMAT and KEY_BLOCK_SIZE, and FORCE,
//     each of which rebuilds the table.
//
// With current, the table's definition as it stands (normally its SHOW CREATE
// TABLE), these also answer false:
//
//   - MODIFY or CHANGE COLUMN that moves an existing column with FIRST or AFTER
//     to a position other than the one it has, in a statement that adds and
//     drops no column. MySQL 8.0.29 and later reorder columns as INSTANT
//     alongside an ADD or DROP COLUMN.
//   - MODIFY or CHANGE COLUMN that changes a column's data type, other than
//     between the same base type (a VARCHAR length change, or new ENUM or SET
//     members, can be native), or its signedness.
//   - MODIFY or CHANGE COLUMN that makes a nullable column NOT NULL.
//   - MODIFY or CHANGE COLUMN, or CONVERT TO CHARACTER SET, that changes the
//     character set or collation a column compares under. A change that
//     depends on a default the inputs do not carry, such as the server's
//     default collation for utf8mb4, is not judged.
//
// current may be nil, in which case only the statement-only clauses above are
// judged. A clause naming a column current does not describe is not judged.
// A statement that is not an ALTER TABLE answers true: Spirit runs CREATE
// TABLE, DROP TABLE and RENAME TABLE as native DDL.
func (a *AbstractStatement) NativeDDLMightComplete(current *CreateTable) (might bool, blocker string) {
	alter, ok := a.AsAlterTable()
	if !ok {
		return true, ""
	}
	if a.AlgorithmInplaceConsideredSafe() == nil {
		return true, ""
	}
	for _, spec := range alter.Specs {
		if blocker := neverInstantClause(spec); blocker != "" {
			return false, blocker
		}
	}
	if current == nil {
		return true, ""
	}
	for _, spec := range alter.Specs {
		if blocker := redefinitionNeverInstant(a, spec, current); blocker != "" {
			return false, blocker
		}
	}
	if !addsOrDropsColumns(alter) {
		if column, moved := columnOrderChanges(alter, current); moved {
			return false, fmt.Sprintf("moves column `%s`", column)
		}
	}
	if blocker := conversionNeverInstant(a, alter, current); blocker != "" {
		return false, blocker
	}
	return true, ""
}

// neverInstantClause describes spec when MySQL never performs it as INSTANT,
// judged from the statement alone, and returns "" otherwise.
func neverInstantClause(spec *ast.AlterTableSpec) string {
	switch spec.Tp { //nolint:exhaustive
	case ast.AlterTableAddConstraint:
		return addedConstraintNeverInstant(spec.Constraint)
	case ast.AlterTableDropPrimaryKey:
		return "drops the primary key"
	case ast.AlterTableForce:
		return "forces a table rebuild"
	case ast.AlterTableAddColumns:
		for _, col := range spec.NewColumns {
			if blocker := addedColumnNeverInstant(col); blocker != "" {
				return blocker
			}
		}
	case ast.AlterTableOption:
		for _, opt := range spec.Options {
			switch opt.Tp { //nolint:exhaustive
			case ast.TableOptionEngine:
				return "sets ENGINE"
			case ast.TableOptionRowFormat:
				return "sets ROW_FORMAT"
			case ast.TableOptionKeyBlockSize:
				return "sets KEY_BLOCK_SIZE"
			}
		}
	}
	return ""
}

// addedConstraintNeverInstant describes an added index or key, which MySQL
// builds in place at best and never as INSTANT. A CHECK constraint is not
// judged.
func addedConstraintNeverInstant(c *ast.Constraint) string {
	if c == nil {
		return ""
	}
	switch c.Tp { //nolint:exhaustive
	case ast.ConstraintPrimaryKey:
		return "adds a primary key"
	case ast.ConstraintForeignKey:
		return named("adds foreign key", c.Name, "adds a foreign key")
	case ast.ConstraintUniq, ast.ConstraintUniqKey, ast.ConstraintUniqIndex:
		return named("adds unique key", c.Name, "adds a unique key")
	case ast.ConstraintKey, ast.ConstraintIndex, ast.ConstraintFulltext, ast.ConstraintSpatial:
		return named("adds index", c.Name, "adds an index")
	}
	return ""
}

// addedColumnNeverInstant describes an added column MySQL can only add by
// rebuilding the table, or alongside a new index.
func addedColumnNeverInstant(col *ast.ColumnDef) string {
	name := col.Name.Name.O
	for _, opt := range col.Options {
		switch opt.Tp { //nolint:exhaustive
		case ast.ColumnOptionAutoIncrement:
			return fmt.Sprintf("adds auto-increment column `%s`", name)
		case ast.ColumnOptionGenerated:
			if opt.Stored {
				return fmt.Sprintf("adds stored generated column `%s`", name)
			}
		case ast.ColumnOptionPrimaryKey:
			return fmt.Sprintf("adds column `%s` as a primary key", name)
		case ast.ColumnOptionUniqKey:
			return fmt.Sprintf("adds column `%s` with a unique key", name)
		}
	}
	return ""
}

// redefinitionNeverInstant describes a MODIFY or CHANGE COLUMN that changes
// the column's data type, signedness, nullability or character set as current
// has them, and returns "" for any other spec.
func redefinitionNeverInstant(a *AbstractStatement, spec *ast.AlterTableSpec, current *CreateTable) string {
	if spec.Tp != ast.AlterTableModifyColumn && spec.Tp != ast.AlterTableChangeColumn {
		return ""
	}
	if len(spec.NewColumns) == 0 || spec.NewColumns[0].Tp == nil {
		return ""
	}
	newDef := spec.NewColumns[0]
	name := newDef.Name.Name.O
	if spec.Tp == ast.AlterTableChangeColumn {
		if spec.OldColumnName == nil {
			return ""
		}
		name = spec.OldColumnName.Name.O
	}
	existing := current.Columns.ByName(name)
	if existing == nil || existing.Raw == nil || existing.Raw.Tp == nil {
		return ""
	}
	if dataTypeChanges(existing.Raw, newDef) {
		return fmt.Sprintf("changes the type of column `%s`", name)
	}
	if existing.Nullable && columnDeclaredNotNull(newDef) {
		return fmt.Sprintf("makes column `%s` NOT NULL", name)
	}
	switch collationChange(a, existing, current) {
	case charsetChanged:
		return fmt.Sprintf("changes the character set of column `%s`", name)
	case collationChanged:
		return fmt.Sprintf("changes the collation of column `%s`", name)
	case collationUnchanged:
	}
	return ""
}

// conversionNeverInstant describes a CONVERT TO CHARACTER SET that changes
// the character set or collation of an existing column.
func conversionNeverInstant(a *AbstractStatement, alter *ast.AlterTableStmt, current *CreateTable) string {
	if _, convert := alteredTableDefaults(alter, CharsetCollation{}); !convert {
		return ""
	}
	for i := range current.Columns {
		if collationChange(a, &current.Columns[i], current) != collationUnchanged {
			return "converts the table to another character set or collation"
		}
	}
	return ""
}

// dataTypeChanges reports whether a redeclaration changes a column's base data
// type or its signedness. Widths, precisions and member lists are not
// compared: a VARCHAR length change or new ENUM members can be native.
//
// A TEXT or BLOB written with a length is not judged against another TEXT or
// BLOB size: MySQL picks the size from the length, which SHOW CREATE TABLE
// reports as the size's own type name.
func dataTypeChanges(existing, redeclared *ast.ColumnDef) bool {
	before, after := baseType(existing.Tp.GetType()), baseType(redeclared.Tp.GetType())
	if before != after {
		if isBlobType(before) && isBlobType(after) && redeclared.Tp.GetFlen() > 0 {
			return false
		}
		return true
	}
	return unsigned(existing.Tp.GetFlag()) != unsigned(redeclared.Tp.GetFlag())
}

// baseType folds the parser's two variable-length string codes together.
func baseType(tp byte) byte {
	if tp == mysql.TypeVarString {
		return mysql.TypeVarchar
	}
	return tp
}

func isBlobType(tp byte) bool {
	switch tp {
	case mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		return true
	}
	return false
}

// unsigned reports whether a numeric column is unsigned. ZEROFILL implies
// UNSIGNED, whether or not the definition also spells it.
func unsigned(flag uint) bool {
	return mysql.HasUnsignedFlag(flag) || mysql.HasZerofillFlag(flag)
}

// columnCollation is how a statement changes the collation one column
// compares under.
type columnCollation int

const (
	collationUnchanged columnCollation = iota // unchanged, or not known to change
	collationChanged                          // another collation of the same character set
	charsetChanged                            // another character set
)

// collationChange reports how the statement changes the collation column
// compares under in current. A column that carries no charset, one whose
// current charset is not known, and a change that depends on a default the
// inputs do not carry all answer collationUnchanged. A change between a
// character and a non-character type is a type change, which
// redefinitionNeverInstant reports first.
func collationChange(a *AbstractStatement, column *Column, current *CreateTable) columnCollation {
	if !column.CarriesCharset() {
		return collationUnchanged
	}
	cs, collation := column.determinedCharsetCollation(current)
	if cs == "" {
		return collationUnchanged
	}
	change, determined, err := a.ColumnCollationChange(column.Name, CharsetCollation{Charset: cs, Collation: collation}, current.TableDefault())
	if err != nil || !determined || !change.Changed() {
		return collationUnchanged
	}
	if change.After.Charset == "" {
		return collationUnchanged
	}
	if change.Before.Charset != change.After.Charset {
		return charsetChanged
	}
	return collationChanged
}

// addsOrDropsColumns reports whether the statement adds or drops a column.
func addsOrDropsColumns(alter *ast.AlterTableStmt) bool {
	for _, spec := range alter.Specs {
		if spec.Tp == ast.AlterTableAddColumns || spec.Tp == ast.AlterTableDropColumn {
			return true
		}
	}
	return false
}

// orderedColumn is one column in the column order columnOrderChanges
// simulates. original is its name in current, or "" for a column the
// statement adds.
type orderedColumn struct {
	name, original string
}

// columnOrderChanges reports whether the statement changes the relative order
// of the columns current has and the statement keeps, and names the first
// column it moves with FIRST or AFTER. It applies the statement's column
// clauses in order to current's column order. A clause it cannot place — a
// column or AFTER reference it does not find — makes the answer false, as
// does a statement that only adds or drops columns.
func columnOrderChanges(alter *ast.AlterTableStmt, current *CreateTable) (column string, changed bool) {
	order := make([]orderedColumn, 0, len(current.Columns))
	for _, col := range current.Columns {
		order = append(order, orderedColumn{name: col.Name, original: col.Name})
	}
	find := func(name string) int {
		for i, col := range order {
			if strings.EqualFold(col.name, name) {
				return i
			}
		}
		return -1
	}
	// insert places col at pos, returning false when an AFTER reference is
	// not a column of the simulated order.
	insert := func(col orderedColumn, pos *ast.ColumnPosition) bool {
		at := len(order)
		if pos != nil {
			switch pos.Tp {
			case ast.ColumnPositionFirst:
				at = 0
			case ast.ColumnPositionAfter:
				if pos.RelativeColumn == nil {
					return false
				}
				ref := find(pos.RelativeColumn.Name.O)
				if ref < 0 {
					return false
				}
				at = ref + 1
			case ast.ColumnPositionNone:
			}
		}
		order = append(order[:at], append([]orderedColumn{col}, order[at:]...)...)
		return true
	}
	moved := ""
	for _, spec := range alter.Specs {
		switch spec.Tp { //nolint:exhaustive
		case ast.AlterTableDropColumn:
			if spec.OldColumnName == nil {
				return "", false
			}
			i := find(spec.OldColumnName.Name.O)
			if i < 0 {
				return "", false
			}
			order = append(order[:i], order[i+1:]...)
		case ast.AlterTableAddColumns:
			for _, col := range spec.NewColumns {
				if !insert(orderedColumn{name: col.Name.Name.O}, spec.Position) {
					return "", false
				}
			}
		case ast.AlterTableRenameColumn:
			if spec.OldColumnName == nil || spec.NewColumnName == nil {
				return "", false
			}
			i := find(spec.OldColumnName.Name.O)
			if i < 0 {
				return "", false
			}
			order[i].name = spec.NewColumnName.Name.O
		case ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
			if len(spec.NewColumns) == 0 {
				return "", false
			}
			oldName := spec.NewColumns[0].Name.Name.O
			if spec.Tp == ast.AlterTableChangeColumn {
				if spec.OldColumnName == nil {
					return "", false
				}
				oldName = spec.OldColumnName.Name.O
			}
			i := find(oldName)
			if i < 0 {
				return "", false
			}
			col := order[i]
			col.name = spec.NewColumns[0].Name.Name.O
			if !columnReordered(spec) {
				order[i] = col
				continue
			}
			order = append(order[:i], order[i+1:]...)
			if !insert(col, spec.Position) {
				return "", false
			}
			if moved == "" && col.original != "" {
				moved = col.name
			}
		}
	}
	if moved == "" {
		return "", false
	}
	var after []string
	for _, col := range order {
		if col.original != "" {
			after = append(after, strings.ToLower(col.original))
		}
	}
	kept := make(map[string]bool, len(after))
	for _, name := range after {
		kept[name] = true
	}
	var before []string
	for _, col := range current.Columns {
		if name := strings.ToLower(col.Name); kept[name] {
			before = append(before, name)
		}
	}
	for i := range before {
		if before[i] != after[i] {
			return moved, true
		}
	}
	return "", false
}

// named describes a clause by the identifier it names, or with fallback when
// the statement leaves it unnamed.
func named(prefix, name, fallback string) string {
	if name == "" {
		return fallback
	}
	return fmt.Sprintf("%s `%s`", prefix, name)
}
