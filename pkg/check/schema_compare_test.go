package check

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestSchemaDiffIgnoresColumnAutoIncrement locks in the behavior that the
// move-tables schema comparisons treat a column-level AUTO_INCREMENT
// difference as equivalent. This is the unsharded-source → sharded-target
// case: the source carries AUTO_INCREMENT on its primary key, while the
// sharded target intentionally drops it in favor of a Vitess sequence. That
// difference does not affect copy correctness and must not block the move
// (target_state / resume_state checks), which previously reported a spurious
// "schema does not match source" mismatch.
//
// The relaxation lives in the shared base options, so it holds for both the
// source↔source and the source→target comparison.
func TestSchemaDiffIgnoresColumnAutoIncrement(t *testing.T) {
	source := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
		"  `customer_id` bigint DEFAULT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"
	target := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL,\n" +
		"  `customer_id` bigint DEFAULT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"

	diff, err := schemaDiff("corder", source, target)
	require.NoError(t, err)
	require.Empty(t, diff, "a column-level AUTO_INCREMENT difference must not be reported as a schema mismatch")

	diff, err = TargetSchemaDiff("corder", source, target)
	require.NoError(t, err)
	require.Empty(t, diff, "the source→target comparison must ignore column AUTO_INCREMENT too")
}

// TestTargetSchemaDiffIgnoresNotNullOnTarget covers the other way a sharded
// target is deliberately stricter than its unsharded source: the shard key is
// NOT NULL on the target because a Vitess primary vindex cannot map NULL to a
// keyspace id, while the source still permits NULL because the ALTER to
// tighten it was never affordable on a multi-terabyte table. The move must be
// allowed to proceed into that target.
func TestTargetSchemaDiffIgnoresNotNullOnTarget(t *testing.T) {
	source := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
		"  `customer_id` bigint DEFAULT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"
	target := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL,\n" +
		"  `customer_id` bigint NOT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"

	diff, err := TargetSchemaDiff("corder", source, target)
	require.NoError(t, err)
	require.Empty(t, diff, "a target that tightens a nullable source column must not be reported as a mismatch")
}

// TestTargetSchemaDiffRejectsNullableTarget pins the direction. Forgiving a
// stricter target must not become forgiving a weaker one: a target that lost a
// NOT NULL the source had can accept rows the source never could, and that is
// a real mismatch the check has to keep reporting.
func TestTargetSchemaDiffRejectsNullableTarget(t *testing.T) {
	source := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL,\n" +
		"  `customer_id` bigint NOT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"
	target := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL,\n" +
		"  `customer_id` bigint DEFAULT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"

	diff, err := TargetSchemaDiff("corder", source, target)
	require.NoError(t, err)
	require.NotEmpty(t, diff, "a target that drops a NOT NULL the source had must still be reported")
	require.Contains(t, diff, "customer_id", "the reported diff should name the mismatched column")
}

// TestSchemaDiffRejectsNullabilityBetweenSources keeps the nullability
// relaxation out of the source↔source comparison. Sources of one move must be
// identical — tolerating a tightening there would make the verdict depend on
// which source happened to sort first, and would let genuine drift between
// shards pass as expected divergence.
func TestSchemaDiffRejectsNullabilityBetweenSources(t *testing.T) {
	nullable := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL,\n" +
		"  `customer_id` bigint DEFAULT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"
	notNull := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL,\n" +
		"  `customer_id` bigint NOT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"

	diff, err := schemaDiff("corder", nullable, notNull)
	require.NoError(t, err)
	require.NotEmpty(t, diff, "nullability drift between sources must be reported")

	diff, err = schemaDiff("corder", notNull, nullable)
	require.NoError(t, err)
	require.NotEmpty(t, diff, "nullability drift between sources must be reported in either order")
}

// TestTargetSchemaDiffNarrowNotNullRelaxation ensures the nullability
// relaxation cannot smuggle anything else past the check: a tightened column
// that also changes type is still a mismatch.
func TestTargetSchemaDiffNarrowNotNullRelaxation(t *testing.T) {
	source := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL,\n" +
		"  `customer_id` bigint DEFAULT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"
	target := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL,\n" +
		"  `customer_id` int NOT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"

	diff, err := TargetSchemaDiff("corder", source, target)
	require.NoError(t, err)
	require.NotEmpty(t, diff, "a type change on a tightened column must still be reported")
	require.Contains(t, diff, "customer_id", "the reported diff should name the mismatched column")
}

// TestTargetSchemaDiffPublicContract pins what TargetSchemaDiff promises now
// that it is exported: an empty diff means "the move will accept this target",
// and the tolerated set is exactly three divergences. External callers preview a
// move by calling this and testing the result against "" — strata's
// `keyspace move-tables` does, before the operator confirms — so a tolerance
// added or removed here changes their verdict too, and a case moving between
// these two lists is a deliberate public behaviour change, not a refactor.
func TestTargetSchemaDiffPublicContract(t *testing.T) {
	const source = "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
		"  `customer_id` bigint DEFAULT NULL,\n" +
		"  `sku` varchar(128) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`order_id`),\n" +
		"  KEY `idx_customer_id` (`customer_id`)\n" +
		") ENGINE=InnoDB"

	tests := []struct {
		name     string
		source   string // empty means the shared source above
		target   string
		accepted bool
	}{
		{
			name:     "identical",
			target:   source,
			accepted: true,
		},
		{
			name: "target drops column AUTO_INCREMENT",
			target: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL,\n" +
				"  `customer_id` bigint DEFAULT NULL,\n" +
				"  `sku` varchar(128) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`),\n" +
				"  KEY `idx_customer_id` (`customer_id`)\n" +
				") ENGINE=InnoDB",
			accepted: true,
		},
		{
			name: "target tightens a nullable column",
			target: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"  `customer_id` bigint NOT NULL,\n" +
				"  `sku` varchar(128) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`),\n" +
				"  KEY `idx_customer_id` (`customer_id`)\n" +
				") ENGINE=InnoDB",
			accepted: true,
		},
		{
			// The move this whole relaxation exists for: a sharded target
			// takes its ids from a sequence and its shard key cannot be NULL.
			name: "target does both at once",
			target: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL,\n" +
				"  `customer_id` bigint NOT NULL,\n" +
				"  `sku` varchar(128) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`),\n" +
				"  KEY `idx_customer_id` (`customer_id`)\n" +
				") ENGINE=InnoDB",
			accepted: true,
		},
		{
			name: "target changes a column type",
			target: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"  `customer_id` bigint DEFAULT NULL,\n" +
				"  `sku` varbinary(128) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`),\n" +
				"  KEY `idx_customer_id` (`customer_id`)\n" +
				") ENGINE=InnoDB",
			accepted: false,
		},
		{
			name: "target drops a column",
			target: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"  `customer_id` bigint DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`),\n" +
				"  KEY `idx_customer_id` (`customer_id`)\n" +
				") ENGINE=InnoDB",
			accepted: false,
		},
		{
			name: "target adds a column",
			target: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"  `customer_id` bigint DEFAULT NULL,\n" +
				"  `sku` varchar(128) DEFAULT NULL,\n" +
				"  `note` varchar(64) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`),\n" +
				"  KEY `idx_customer_id` (`customer_id`)\n" +
				") ENGINE=InnoDB",
			accepted: false,
		},
		{
			// A move defers this index on new hosts and restores it before
			// the checksum, so a retried or resumed move must accept it.
			name: "target lacks a deferrable secondary index",
			target: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"  `customer_id` bigint DEFAULT NULL,\n" +
				"  `sku` varchar(128) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`)\n" +
				") ENGINE=InnoDB",
			accepted: true,
		},
		{
			name: "target redefines an index",
			target: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"  `customer_id` bigint DEFAULT NULL,\n" +
				"  `sku` varchar(128) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`),\n" +
				"  KEY `idx_customer_id` (`sku`)\n" +
				") ENGINE=InnoDB",
			accepted: false,
		},
		{
			name: "target adds an index",
			target: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"  `customer_id` bigint DEFAULT NULL,\n" +
				"  `sku` varchar(128) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`),\n" +
				"  KEY `idx_customer_id` (`customer_id`),\n" +
				"  KEY `idx_sku` (`sku`)\n" +
				") ENGINE=InnoDB",
			accepted: false,
		},
		{
			name: "target lacks a unique index",
			source: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"  `customer_id` bigint DEFAULT NULL,\n" +
				"  `sku` varchar(128) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`),\n" +
				"  UNIQUE KEY `uk_sku` (`sku`),\n" +
				"  KEY `idx_customer_id` (`customer_id`)\n" +
				") ENGINE=InnoDB",
			target: "CREATE TABLE `corder` (\n" +
				"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"  `customer_id` bigint DEFAULT NULL,\n" +
				"  `sku` varchar(128) DEFAULT NULL,\n" +
				"  PRIMARY KEY (`order_id`)\n" +
				") ENGINE=InnoDB",
			accepted: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := source
			if tt.source != "" {
				src = tt.source
			}
			diff, err := TargetSchemaDiff("corder", src, tt.target)
			require.NoError(t, err)
			if tt.accepted {
				require.Empty(t, diff, "the move must accept this target")
			} else {
				require.NotEmpty(t, diff, "the move must reject this target")
			}
		})
	}
}

// TestSchemaDiffDetectsRealMismatch ensures the AUTO_INCREMENT relaxation is
// narrow: a genuine column difference (here a type change, the dangerous case
// the check exists to catch) is still reported even when AUTO_INCREMENT also
// differs.
func TestSchemaDiffDetectsRealMismatch(t *testing.T) {
	source := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL AUTO_INCREMENT,\n" +
		"  `sku` varbinary(128) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"
	target := "CREATE TABLE `corder` (\n" +
		"  `order_id` bigint NOT NULL,\n" +
		"  `sku` varchar(128) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`order_id`)\n" +
		") ENGINE=InnoDB"

	diff, err := schemaDiff("corder", source, target)
	require.NoError(t, err)
	require.NotEmpty(t, diff, "a genuine column type mismatch must still be reported")
	require.Contains(t, diff, "sku", "the reported diff should name the mismatched column")
}

func TestCompareTargetSchema(t *testing.T) {
	const source = "CREATE TABLE src (id BIGINT NOT NULL PRIMARY KEY, zeta INT, alpha INT, KEY idx_alpha (alpha))"
	tests := []struct {
		name      string
		source    string
		target    string
		tightened []string
		deferred  bool
		reject    bool
	}{
		{
			name:   "identical",
			source: source,
			target: source,
		},
		{
			name:      "case-insensitive columns use target spelling and sort order",
			source:    "CREATE TABLE src (id BIGINT NOT NULL PRIMARY KEY, Alpha INT, zeta INT)",
			target:    "CREATE TABLE dst (id BIGINT NOT NULL PRIMARY KEY, alpha INT NOT NULL, Zeta INT NOT NULL)",
			tightened: []string{"Zeta", "alpha"},
		},
		{
			name:   "implicit primary key nullability is canonicalized",
			source: "CREATE TABLE src (id BIGINT, PRIMARY KEY (id))",
			target: "CREATE TABLE dst (id BIGINT NOT NULL, PRIMARY KEY (id))",
		},
		{
			name:     "deferred index only",
			source:   source,
			target:   "CREATE TABLE dst (id BIGINT NOT NULL PRIMARY KEY, zeta INT, alpha INT)",
			deferred: true,
		},
		{
			name:      "deferred index with tightened column",
			source:    source,
			target:    "CREATE TABLE dst (id BIGINT NOT NULL PRIMARY KEY, zeta INT, alpha INT NOT NULL)",
			tightened: []string{"alpha"},
			deferred:  true,
		},
		{
			name:   "mismatch reports only alter",
			source: source,
			target: "CREATE TABLE dst (id BIGINT NOT NULL PRIMARY KEY, zeta BIGINT, alpha INT NOT NULL)",
			reject: true,
		},
		{
			name:   "loosened nullability is rejected",
			source: "CREATE TABLE src (id BIGINT NOT NULL PRIMARY KEY, alpha INT NOT NULL)",
			target: "CREATE TABLE dst (id BIGINT NOT NULL PRIMARY KEY, alpha INT)",
			reject: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			comparison, err := CompareTargetSchema("t", tc.source, tc.target)
			require.NoError(t, err)
			alter, err := TargetSchemaDiff("t", tc.source, tc.target)
			require.NoError(t, err)
			require.Equal(t, alter, comparison.Alter)
			require.Equal(t, tc.reject, comparison.Alter != "")
			require.Equal(t, tc.tightened, comparison.TightenedColumns)
			require.Equal(t, tc.deferred, comparison.DeferredIndexes)
		})
	}
}

func TestCompareTargetSchemaMalformedDDL(t *testing.T) {
	const valid = "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY)"
	const malformed = "CREATE TABLE t ("
	for _, tc := range []struct {
		name   string
		source string
		target string
	}{
		{name: "source", source: malformed, target: valid},
		{name: "target", source: valid, target: malformed},
		{name: "missing source", target: valid},
		{name: "missing target", source: valid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			comparison, err := CompareTargetSchema("t", tc.source, tc.target)
			require.Error(t, err)
			require.Zero(t, comparison)
			_, legacyErr := TargetSchemaDiff("t", tc.source, tc.target)
			require.Error(t, legacyErr)
			require.EqualError(t, err, legacyErr.Error())
		})
	}
}
