package statement

import (
	"reflect"
	"slices"
	"strings"

	"github.com/block/spirit/pkg/utils"
)

// This file holds the comparison helpers used by Diff to decide whether two
// parsed schema elements (columns, indexes, constraints, partitions) are
// equivalent. They are free functions rather than CreateTable methods; the
// CreateTable receivers that drive the diff live in create_table.go.

// columnExtendedAttributesEqual compares the column attributes beyond the
// basic type/nullability/default set: ON UPDATE (TIMESTAMP/DATETIME
// auto-update), GENERATED ALWAYS AS expressions (including STORED vs
// VIRTUAL), SRID, INVISIBLE, NOT SECONDARY, COLUMN_FORMAT, STORAGE and
// SECONDARY_ENGINE_ATTRIBUTE. These are semantically critical — omitting them
// from a MODIFY COLUMN silently removes the behavior from the live table.
//
// Column-level CHECK constraints are intentionally NOT compared here: the
// parser hoists them into table-level CreateTable.Constraints (see
// columnCheckCanonicalizer), so they are diffed by diffConstraints instead. This
// matches MySQL's SHOW CREATE TABLE, which always reports CHECKs at table
// level, and keeps a re-diff convergent.
func columnExtendedAttributesEqual(a, b *Column) bool {
	if !ptrEqual(a.OnUpdate, b.OnUpdate) {
		return false
	}
	if !ptrEqual(a.GeneratedExpr, b.GeneratedExpr) {
		return false
	}
	if a.GeneratedExpr != nil && a.GeneratedStored != b.GeneratedStored {
		return false
	}
	if !ptrEqual(a.SRID, b.SRID) {
		return false
	}
	if a.Invisible != b.Invisible || a.NotSecondary != b.NotSecondary {
		return false
	}
	if !ptrEqual(a.ColumnFormat, b.ColumnFormat) || !ptrEqual(a.Storage, b.Storage) {
		return false
	}
	return engineAttributeEqual(a.SecondaryEngineAttribute, b.SecondaryEngineAttribute)
}

// engineAttributeEqual compares two SECONDARY_ENGINE_ATTRIBUTE values. MySQL
// stores the attribute as a JSON document and reports it re-serialized — keys
// reordered, a space after every colon and comma, 1e2 as 100.0 — so the text
// a user wrote rarely matches SHOW CREATE TABLE byte for byte. Two values are
// equal when they are the same JSON document, with numbers compared as MySQL
// stores them (utils.JSONEqual): an integer exactly, so a change from
// 9007199254740992 to 9007199254740993, which MySQL stores and reports, is a
// change here too, rather than two equal float64s. A value that is not valid
// JSON (MySQL rejects it, but the parser does not) is compared as text.
func engineAttributeEqual(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if *a == *b {
		return true
	}
	equal, valid := utils.JSONEqual(*a, *b)
	return valid && equal
}

// indexesEqual checks if two indexes are equal
func indexesEqual(a, b *Index) bool {
	return indexesEqualIgnoreVisibility(a, b) && ptrEqual(a.Invisible, b.Invisible)
}

// indexesEqualIgnoreVisibility checks if two indexes are equal, ignoring the
// Invisible attribute: visibility alone is changed in place with ALTER INDEX,
// every other difference rebuilds the index.
func indexesEqualIgnoreVisibility(a, b *Index) bool {
	if a.Name != b.Name {
		return false
	}
	if a.Type != b.Type {
		return false
	}
	// Compare using ColumnList if available, otherwise fall back to Columns.
	// Referenced column names are matched case-insensitively to mirror
	// MySQL's column-identifier semantics.
	if len(a.ColumnList) > 0 && len(b.ColumnList) > 0 {
		if !indexColumnListsEqual(a.ColumnList, b.ColumnList) {
			return false
		}
	} else if !slices.EqualFunc(a.Columns, b.Columns, strings.EqualFold) {
		return false
	}
	if !ptrEqual(a.Using, b.Using) {
		return false
	}
	if !ptrEqual(a.Comment, b.Comment) {
		return false
	}
	if !ptrEqual(a.KeyBlockSize, b.KeyBlockSize) {
		return false
	}
	if !ptrEqual(a.ParserName, b.ParserName) {
		return false
	}
	return engineAttributeEqual(a.SecondaryEngineAttribute, b.SecondaryEngineAttribute)
}

// indexColumnListIdentical reports whether two indexes have the same name,
// type, and column list — regardless of their options.
func indexColumnListIdentical(a, b *Index) bool {
	if a.Name != b.Name {
		return false
	}
	return indexColumnsIdenticalIgnoreName(a, b)
}

// indexColumnsIdenticalIgnoreName reports whether two indexes have the same
// type and column list, regardless of their names or options. Used to pair a
// unique index synthesized from an inline column-level UNIQUE (whose name is
// only a guess at the server-assigned one) with an equivalent live index.
func indexColumnsIdenticalIgnoreName(a, b *Index) bool {
	if a.Type != b.Type {
		return false
	}
	if len(a.ColumnList) > 0 && len(b.ColumnList) > 0 {
		return indexColumnListsEqual(a.ColumnList, b.ColumnList)
	}
	return slices.EqualFunc(a.Columns, b.Columns, strings.EqualFold)
}

// indexNeedsSeparateRebuild reports whether a changed index must be emitted as
// two separate ALTER statements (DROP then ADD) rather than combined into one.
//
// When the column list is unchanged, MySQL pairs a combined `DROP INDEX x, ADD
// INDEX x (<same cols>)` up and keeps the existing index — but only some
// options are silently ignored this way. Verified against MySQL 8.0:
//   - WITH PARSER  → ignored by the combined ALTER (must split)
//   - KEY_BLOCK_SIZE → ignored by the combined ALTER (must split)
//   - COMMENT      → applied by the combined ALTER (no split needed)
//   - visibility   → never reaches here; handled via ALTER INDEX VISIBLE/INVISIBLE
//
// If the column list itself changes, MySQL really rebuilds the index, so a
// combined ALTER is fine and this returns false.
func indexNeedsSeparateRebuild(source, target *Index) bool {
	if !indexColumnListIdentical(source, target) {
		return false
	}
	if !ptrEqual(source.ParserName, target.ParserName) {
		return true
	}
	if !ptrEqual(source.KeyBlockSize, target.KeyBlockSize) {
		return true
	}
	// Same no-op: a combined DROP+ADD that only adds the attribute leaves the
	// index without it.
	return !engineAttributeEqual(source.SecondaryEngineAttribute, target.SecondaryEngineAttribute)
}

// indexColumnListsEqual checks if two index column lists are equal
func indexColumnListsEqual(a, b []IndexColumn) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !indexColumnsEqual(&a[i], &b[i]) {
			return false
		}
	}
	return true
}

// indexColumnsEqual checks if two index columns are equal
func indexColumnsEqual(a, b *IndexColumn) bool {
	// Column identifiers are case-insensitive in MySQL.
	if !strings.EqualFold(a.Name, b.Name) {
		return false
	}
	if !ptrEqual(a.Expression, b.Expression) {
		return false
	}
	if !ptrEqual(a.Length, b.Length) {
		return false
	}
	// KEY (a) and KEY (a DESC) are physically different indexes.
	if a.Desc != b.Desc {
		return false
	}
	return true
}

// constraintsEqual checks if two constraints are equal. defaultSchema is
// DiffOptions.DefaultSchema, the schema an unqualified foreign key reference
// resolves to; "" leaves an unqualified reference matching any schema.
func constraintsEqual(a, b *Constraint, defaultSchema string) bool {
	if a.Name != b.Name {
		return false
	}
	return constraintsEqualIgnoreName(a, b, defaultSchema)
}

// constraintsEqualIgnoreName compares two constraints on everything except their name.
// This is used to detect constraints that are logically identical but have different
// auto-generated names (e.g., MySQL generates different CHECK constraint names when
// the original expression text differs only in charset introducers like _utf8mb3).
func constraintsEqualIgnoreName(a, b *Constraint, defaultSchema string) bool {
	// CHECK constraint enforcement state ([NOT] ENFORCED)
	if a.NotEnforced != b.NotEnforced {
		return false
	}
	return constraintsEqualIgnoreNameAndEnforcement(a, b, defaultSchema)
}

// constraintsEqualExceptEnforcement reports whether two same-named CHECK
// constraints are identical apart from their [NOT] ENFORCED state. Such a
// pair is applied with a targeted ALTER CHECK clause instead of DROP+ADD.
func constraintsEqualExceptEnforcement(a, b *Constraint, defaultSchema string) bool {
	if a.Type != "CHECK" || b.Type != "CHECK" {
		return false
	}
	if a.NotEnforced == b.NotEnforced {
		return false // not an enforcement change
	}
	return a.Name == b.Name && constraintsEqualIgnoreNameAndEnforcement(a, b, defaultSchema)
}

// constraintsEqualIgnoreNameAndEnforcement compares all constraint attributes
// except the name and the CHECK enforcement state.
func constraintsEqualIgnoreNameAndEnforcement(a, b *Constraint, defaultSchema string) bool {
	if a.Type != b.Type {
		return false
	}
	if !slices.Equal(a.Columns, b.Columns) {
		return false
	}
	if !ptrEqual(a.Expression, b.Expression) {
		return false
	}
	// Compare foreign key references
	if (a.References == nil) != (b.References == nil) {
		return false
	}
	if a.References != nil {
		if a.References.Table != b.References.Table {
			return false
		}
		if !referencedSchemasEqual(a.References.Schema, b.References.Schema, defaultSchema) {
			return false
		}
		if !slices.Equal(a.References.Columns, b.References.Columns) {
			return false
		}
		// Compare ON DELETE and ON UPDATE actions
		if !ptrEqual(a.References.OnDelete, b.References.OnDelete) {
			return false
		}
		if !ptrEqual(a.References.OnUpdate, b.References.OnUpdate) {
			return false
		}
	}
	return true
}

// referencedSchemasEqual compares the schemas two foreign key references
// name. An unqualified reference means the table's own schema, which a parsed
// CREATE TABLE does not know (see ForeignKeyReference). When defaultSchema is
// set (DiffOptions.DefaultSchema) an unqualified reference resolves to it, so
// `parent` equals `<defaultSchema>.parent` and differs from `other.parent`.
// When it is empty an unqualified reference matches any schema, and two
// references differ only when both are qualified with different schemas.
// Schemas are compared exactly, as the referenced table names are.
func referencedSchemasEqual(a, b, defaultSchema string) bool {
	if defaultSchema != "" {
		if a == "" {
			a = defaultSchema
		}
		if b == "" {
			b = defaultSchema
		}
		return a == b
	}
	return a == "" || b == "" || a == b
}

// isPartitionCountOnlyChange checks if only the partition count changed for HASH/KEY partitions
// Returns true if this is a count-only change, along with the difference in count
func isPartitionCountOnlyChange(source, target *PartitionOptions) (bool, int) {
	// Must be same partition type
	if source.Type != target.Type {
		return false, 0
	}

	// Only applies to HASH and KEY partitions
	if source.Type != "HASH" && source.Type != "KEY" {
		return false, 0
	}

	// Must have same expression/columns
	if !ptrEqual(source.Expression, target.Expression) {
		return false, 0
	}
	if !slices.Equal(source.Columns, target.Columns) {
		return false, 0
	}

	// Must have same linear flag and KEY algorithm
	if source.Linear != target.Linear || source.KeyAlgorithm != target.KeyAlgorithm {
		return false, 0
	}

	// Both must not have explicit definitions (just partition count)
	if len(source.Definitions) > 0 || len(target.Definitions) > 0 {
		return false, 0
	}

	// Subpartitioning cannot be reached by ADD/COALESCE PARTITION. MySQL only
	// allows subpartitions under RANGE/LIST, so this is unreachable today; the
	// guard is here so a subpartitioning difference can never be silently
	// swallowed by a partition-count ALTER.
	if source.SubPartition != nil || target.SubPartition != nil {
		return false, 0
	}

	// Only the partition count differs
	if source.Partitions == target.Partitions {
		return false, 0
	}

	return true, int(target.Partitions) - int(source.Partitions)
}

// sameRangeOrListScheme reports whether source and target are the same RANGE
// or LIST partitioning (type, expression, columns, subpartitioning), so they
// can differ only in their partition definitions.
func sameRangeOrListScheme(source, target *PartitionOptions) bool {
	if source.Type != target.Type || (source.Type != "RANGE" && source.Type != "LIST") {
		return false
	}
	if !ptrEqual(source.Expression, target.Expression) ||
		!slices.Equal(source.Columns, target.Columns) ||
		source.Linear != target.Linear ||
		!subPartitionOptionsEqual(source.SubPartition, target.SubPartition) {
		return false
	}
	// A PARTITIONS n count, if written at all, must agree with the
	// definitions on each side. SHOW CREATE TABLE never prints it for RANGE
	// or LIST.
	return partitionCountMatchesDefinitions(source) && partitionCountMatchesDefinitions(target) &&
		len(source.Definitions) > 0 && len(target.Definitions) > 0
}

func partitionCountMatchesDefinitions(p *PartitionOptions) bool {
	return p.Partitions == 0 || p.Partitions == uint64(len(p.Definitions))
}

// appendedPartitions returns the partition definitions target appends to
// source when that is the only difference: the same RANGE/LIST partitioning,
// with source's definitions an unchanged prefix of target's. It returns nil
// for any other change.
func appendedPartitions(source, target *PartitionOptions) []PartitionDefinition {
	if !sameRangeOrListScheme(source, target) || len(target.Definitions) <= len(source.Definitions) {
		return nil
	}
	for i := range source.Definitions {
		if !partitionDefinitionEqual(&source.Definitions[i], &target.Definitions[i]) {
			return nil
		}
	}
	return target.Definitions[len(source.Definitions):]
}

// reorganizedPartitions describes target as source with one contiguous run of
// RANGE/LIST partitions replaced: the names of the source partitions in the
// run, and the target definitions that replace them. It returns nil when the
// change is anything else, or when REORGANIZE PARTITION can't express it
// without changing which rows the table can hold:
//   - RANGE: the run must end at the same upper bound on both sides. MySQL
//     rejects anything else (error 1520), apart from extending the last
//     partition, which is not detected here.
//   - LIST: the run must hold the same set of values on both sides. MySQL
//     does not check this: a REORGANIZE that leaves a value out silently
//     deletes the rows holding it, where a PARTITION BY fails with 1526.
func reorganizedPartitions(source, target *PartitionOptions) ([]string, []PartitionDefinition) {
	if !sameRangeOrListScheme(source, target) {
		return nil, nil
	}
	src, tgt := source.Definitions, target.Definitions
	shorter := min(len(src), len(tgt))
	prefix := 0
	for prefix < shorter && partitionDefinitionEqual(&src[prefix], &tgt[prefix]) {
		prefix++
	}
	suffix := 0
	for suffix < shorter-prefix && partitionDefinitionEqual(&src[len(src)-1-suffix], &tgt[len(tgt)-1-suffix]) {
		suffix++
	}
	// A partition inserted or removed between two unchanged ones leaves one
	// side of the run empty. Widen the run by the next partition, which takes
	// the rows of the inserted or removed range.
	if (len(src)-prefix-suffix == 0 || len(tgt)-prefix-suffix == 0) && suffix > 0 {
		suffix--
	}
	// A RANGE run whose last boundary moved is widened by the next
	// partition, so that it ends at a boundary both sides share.
	if source.Type == "RANGE" && suffix > 0 && len(src)-prefix-suffix > 0 && len(tgt)-prefix-suffix > 0 &&
		!partitionValuesEqual(src[len(src)-suffix-1].Values, tgt[len(tgt)-suffix-1].Values) {
		suffix--
	}
	from := src[prefix : len(src)-suffix]
	into := tgt[prefix : len(tgt)-suffix]
	if len(from) == 0 || len(into) == 0 {
		return nil, nil
	}
	switch source.Type {
	case "RANGE":
		if !partitionValuesEqual(from[len(from)-1].Values, into[len(into)-1].Values) {
			return nil, nil
		}
	case "LIST":
		if !listValuesEqual(from, into) {
			return nil, nil
		}
	}
	names := make([]string, 0, len(from))
	for i := range from {
		names = append(names, from[i].Name)
	}
	return names, into
}

// listValuesEqual reports whether two runs of LIST partitions hold the same
// set of values, regardless of which partition holds each one. A
// multi-column LIST COLUMNS value counts as one value (its whole tuple).
//
// A value left as an expression (one partitionBoundConstantCanonicalizer could
// not fold) disqualifies the run. Its text says nothing about the value
// MySQL stored: UNIX_TIMESTAMP('2030-01-01 00:00:00') evaluates by the
// session time zone, so the same text can name a different value when the
// REORGANIZE runs, and a LIST REORGANIZE silently deletes the rows of a
// value it leaves out. PARTITION BY fails with error 1526 instead.
func listValuesEqual(a, b []PartitionDefinition) bool {
	counts := make(map[string]int)
	for i := range a {
		if a[i].Values == nil || a[i].Values.Type != "IN" {
			return false
		}
		for _, v := range a[i].Values.Values {
			if isUnresolvedPartitionValue(v) {
				return false
			}
			counts[formatPartitionValue(v)]++
		}
	}
	for i := range b {
		if b[i].Values == nil || b[i].Values.Type != "IN" {
			return false
		}
		for _, v := range b[i].Values.Values {
			if isUnresolvedPartitionValue(v) {
				return false
			}
			k := formatPartitionValue(v)
			if counts[k] == 0 {
				return false
			}
			counts[k]--
		}
	}
	for _, n := range counts {
		if n != 0 {
			return false
		}
	}
	return true
}

// partitionOptionsEqual checks if two partition options are equal
func partitionOptionsEqual(a, b *PartitionOptions) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}

	// Compare partition type
	if a.Type != b.Type {
		return false
	}

	// Compare expression (for HASH and RANGE)
	if !ptrEqual(a.Expression, b.Expression) {
		return false
	}

	// Compare columns (for KEY, RANGE COLUMNS, LIST COLUMNS)
	if !slices.Equal(a.Columns, b.Columns) {
		return false
	}

	// Compare linear flag and KEY algorithm
	if a.Linear != b.Linear || a.KeyAlgorithm != b.KeyAlgorithm {
		return false
	}

	// Compare number of partitions (for HASH/KEY without explicit definitions)
	if a.Partitions != b.Partitions {
		return false
	}

	// Compare partition definitions
	if len(a.Definitions) != len(b.Definitions) {
		return false
	}

	for i := range a.Definitions {
		if !partitionDefinitionEqual(&a.Definitions[i], &b.Definitions[i]) {
			return false
		}
	}

	// Compare subpartitioning
	if !subPartitionOptionsEqual(a.SubPartition, b.SubPartition) {
		return false
	}

	return true
}

// partitionDefinitionEqual checks if two partition definitions are equal
func partitionDefinitionEqual(a, b *PartitionDefinition) bool {
	if a.Name != b.Name {
		return false
	}

	// Compare partition values
	if !partitionValuesEqual(a.Values, b.Values) {
		return false
	}

	// Compare comment
	if !ptrEqual(a.Comment, b.Comment) {
		return false
	}
	if !partitionStorageEqual(&a.PartitionStorage, &b.PartitionStorage) {
		return false
	}

	// The per-partition ENGINE clause is deliberately not compared. MySQL
	// requires every partition to use the table's storage engine, so the clause
	// carries no information beyond the table-level ENGINE — but SHOW CREATE
	// TABLE always prints it (`PARTITION p0 VALUES LESS THAN (2020) ENGINE =
	// InnoDB`) while human-authored SQL almost never does. Comparing it made
	// every partitioned table diff against its own live definition, emitting a
	// repartition on every run.

	// Compare explicitly named subpartitions. This is symmetric: MySQL echoes
	// subpartition names back from SHOW CREATE TABLE when, and only when, they
	// were named explicitly, so a named-on-both-sides table compares names and
	// an auto-named one compares empty lists.
	if len(a.SubPartitions) != len(b.SubPartitions) {
		return false
	}

	for i := range a.SubPartitions {
		if !subPartitionDefinitionEqual(&a.SubPartitions[i], &b.SubPartitions[i]) {
			return false
		}
	}

	return true
}

// subPartitionDefinitionEqual checks if two named subpartitions are equal. Like
// partitions, a subpartition's ENGINE is not compared (see
// partitionDefinitionEqual).
func subPartitionDefinitionEqual(a, b *SubPartitionDefinition) bool {
	return a.Name == b.Name && ptrEqual(a.Comment, b.Comment) &&
		partitionStorageEqual(&a.PartitionStorage, &b.PartitionStorage)
}

// partitionStorageEqual checks if two partitions' storage options are equal.
func partitionStorageEqual(a, b *PartitionStorage) bool {
	return ptrEqual(a.DataDirectory, b.DataDirectory) &&
		ptrEqual(a.IndexDirectory, b.IndexDirectory) &&
		ptrEqual(a.MaxRows, b.MaxRows) &&
		ptrEqual(a.MinRows, b.MinRows) &&
		ptrEqual(a.Tablespace, b.Tablespace) &&
		ptrEqual(a.Nodegroup, b.Nodegroup)
}

// isUnresolvedPartitionValue reports whether a partition value, or any
// element of a LIST COLUMNS tuple, is an expression rather than a constant.
func isUnresolvedPartitionValue(v any) bool {
	switch v := v.(type) {
	case partitionExprValue:
		return true
	case partitionValueTuple:
		return slices.ContainsFunc(v, isUnresolvedPartitionValue)
	}
	return false
}

// partitionValuesEqual checks if two partition values are equal
func partitionValuesEqual(a, b *PartitionValues) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}

	if a.Type != b.Type {
		return false
	}

	if len(a.Values) != len(b.Values) {
		return false
	}

	// A value's Go type carries its kind: a plain string is a number,
	// partitionStringLiteral a quoted string, partitionNullValue NULL,
	// partitionMaxValue MAXVALUE, partitionExprValue an unfolded
	// expression and partitionValueTuple a LIST COLUMNS tuple.
	// reflect.DeepEqual compares kind and value, so 1, '1' and NULL stay
	// distinct, and tuples compare element by element.
	for i := range a.Values {
		if !reflect.DeepEqual(a.Values[i], b.Values[i]) {
			return false
		}
	}

	return true
}

// subPartitionOptionsEqual checks if two subpartition options are equal
func subPartitionOptionsEqual(a, b *SubPartitionOptions) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}

	if a.Type != b.Type {
		return false
	}

	if !ptrEqual(a.Expression, b.Expression) {
		return false
	}

	if !slices.Equal(a.Columns, b.Columns) {
		return false
	}

	if a.Linear != b.Linear || a.KeyAlgorithm != b.KeyAlgorithm {
		return false
	}

	if a.Count != b.Count {
		return false
	}

	return true
}
