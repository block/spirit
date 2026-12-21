# Linter Framework

The `lint` package provides a framework for static analysis of MySQL schema definitions and DDL statements. It enables validation and best-practice enforcement beyond the runtime checks provided by the `check` package.

## Architecture

All built-in linters are automatically registered and enabled when the `lint` package is imported. The framework uses a flat package structure:

- **Core framework files**: `lint.go`, `linter.go`, `registry.go`, `violation.go`
- **Linter implementations**: `lint_*.go` (e.g., `lint_invisible_index.go`)

## Quick Start

### Using the Linter Framework

```go
import (
    "github.com/block/spirit/pkg/lint"
)

// All built-in linters are automatically registered!
violations, err := lint.RunLinters(tables, stmts, lint.Config{})
if err != nil {
    // Handle configuration errors
}

// Check for errors
if lint.HasErrors(violations) {
    // Handle errors
}
```

### Creating a Custom Linter

Custom linters can be 
1. added directly to the `lint` package (in new files with the `lint_` prefix, for consistency)
2. added to your own package and registered by blank import that relies on the `init()` function
3. added to your own code and registered explicitly using `lint.Register()`

```go
// lint_my_custom.go
package lint

import (
    "github.com/block/spirit/pkg/statement"
)

// Register your linter in init()
func init() {
    Register(&MyCustomLinter{})
}

// MyCustomLinter checks custom rules
type MyCustomLinter struct{}

func (l *MyCustomLinter) Name() string        { return "my_custom" }
func (l *MyCustomLinter) Description() string { return "Checks naming conventions" }
func (l *MyCustomLinter) String() string      { return l.Name() }

func (l *MyCustomLinter) Lint(existingTables []*statement.CreateTable, changes []*statement.AbstractStatement) []Violation {
    var violations []Violation
    
    for _, ct := range existingTables {
        // Check table properties
        if /* condition */ {
            violations = append(violations, Violation{
                Linter:   l,
                Severity: SeverityWarning,
                Message:  "Table name issue",
                Location: &Location{
                    Table: ct.GetTableName(),
                },
            })
        }
    }
    
    return violations
}
```

### Configuring Linters

#### Enabling/Disabling Linters

```go
// Disable specific linters
violations, err := lint.RunLinters(tables, stmts, lint.Config{
    Enabled: map[string]bool{
        "invisible_index_before_drop": false,
        "primary_key":                 true,
    },
})
if err != nil {
    // Handle configuration errors
}
```

#### Configurable Linters

Some linters support additional configuration options via the `Settings` field. Linters that implement the `ConfigurableLinter` interface accept settings as `map[string]string`:

```go
violations, err := lint.RunLinters(tables, stmts, lint.Config{
    Settings: map[string]map[string]string{
        "invisible_index_before_drop": {
            "raiseError": "false",  // Demote violations from errors to warnings (default is "true")
        },
    },
})
if err != nil {
    // Handle configuration errors (e.g., invalid settings)
}
```

Each configurable linter defines its own settings keys and values. See the individual linter documentation below for available options.

## Core Types

### Severity Levels

- **ERROR**: Will cause actual problems (data loss, inconsistency, MySQL limitations)
- **WARNING**: Best practice violations, potential issues
- **INFO**: Suggestions, style preferences

An error is only for what the changes introduce. `RunLinters` also runs each linter on the existing schema alone, and reports as a warning any error that the existing schema already has: the same message on the same table and column. A change that only adds a comment to a `VARCHAR` primary key, or to a `TIMESTAMP` column, reports a warning for that column, because the change did not create the problem. A finding about a statement, such as an unsafe `DROP COLUMN`, has no counterpart in the existing schema and stays an error. So does a finding on a table or column the changes create or rename into, even when it reuses a name the changes drop.

### Violation

```go
type Violation struct {
    Linter     Linter              // The linter that produced this violation
    Severity   Severity            // ERROR, WARNING, or INFO
    Message    string              // Human-readable message
    Location   *Location           // Where the violation occurred
    Suggestion *string             // Optional fix suggestion
    Context    map[string]any      // Additional context
}
```

### Location

```go
type Location struct {
    Table      string   // Table name
    Column     *string  // Column name (if applicable)
    Index      *string  // Index name (if applicable)
    Constraint *string  // Constraint name (if applicable)
}
```

## API Functions

### Registration

- `Register(l Linter)` - Register a linter (call from init())

Linters are enabled when registered; enable or disable them per run with `Config.Enabled`.

### Execution

- `RunLinters(createTables, alterStatements, config) ([]Violation, error)` - Run all enabled linters, returns violations and any configuration errors
- `HasErrors(violations)` - Check if any violations are errors

## Built-in Linters

The `lint` package includes 19 built-in linters covering schema design, data types, and safety best practices.

### allow_charset

**Severity**: Warning  
**Configurable**: Yes  
**Checks**: CREATE TABLE, ALTER TABLE (ADD/MODIFY/CHANGE COLUMN)

Restricts which character sets are allowed for tables and columns. Helps enforce consistent encoding across your database.

**Configuration Options:**

- `charsets` (string): Comma-separated list of allowed character sets. Default: `"utf8mb4,binary"`. The `binary` charset covers JSON, BLOB, and spatial columns, which MySQL reports as having the `binary` character set.

**Examples:**

```sql
-- ❌ Violation (latin1 not allowed by default)
CREATE TABLE users (
  id INT PRIMARY KEY,
  name VARCHAR(100) CHARACTER SET latin1
) CHARACTER SET latin1;

-- ✅ Correct
CREATE TABLE users (
  id INT PRIMARY KEY,
  name VARCHAR(100) CHARACTER SET utf8mb4
) CHARACTER SET utf8mb4;

-- ❌ Violation in ALTER TABLE
ALTER TABLE users ADD COLUMN legacy VARCHAR(100) CHARACTER SET latin1;
```

**Configuration Example:**

```go
violations, err := lint.RunLinters(tables, stmts, lint.Config{
    Settings: map[string]map[string]string{
        "allow_charset": {
            "charsets": "utf8mb4,utf8mb3",  // Allow multiple charsets
        },
    },
})
```

---

### allow_engine

**Severity**: Warning  
**Configurable**: Yes  
**Checks**: CREATE TABLE, ALTER TABLE ENGINE

Restricts which storage engines are allowed. Helps ensure consistent engine usage and avoid problematic engines like MyISAM.

**Configuration Options:**

- `allowed_engines` (string): Comma-separated list of allowed engines. Default: `"innodb"`.

**Examples:**

```sql
-- ❌ Violation (MyISAM not allowed by default)
CREATE TABLE users (
  id INT PRIMARY KEY
) ENGINE=MyISAM;

-- ✅ Correct
CREATE TABLE users (
  id INT PRIMARY KEY
) ENGINE=InnoDB;

-- ❌ Violation in ALTER TABLE
ALTER TABLE users ENGINE=MyISAM;
```

**Configuration Example:**

```go
violations, err := lint.RunLinters(tables, stmts, lint.Config{
    Settings: map[string]map[string]string{
        "allow_engine": {
            "allowed_engines": "innodb,rocksdb",  // Allow multiple engines
        },
    },
})
```

---

### auto_inc_capacity

**Severity**: Error  
**Configurable**: Yes  
**Checks**: CREATE TABLE

Ensures that AUTO_INCREMENT values are not within a dangerous percentage of the column type's maximum capacity. Approaching the capacity ceiling will eventually cause INSERTs to fail.

**Configuration Options:**

- `threshold` (string): Percentage threshold (1-100). Default: `"85"`.

**Examples:**

```sql
-- ❌ Violation (90% of INT UNSIGNED capacity)
CREATE TABLE users (
  id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT
) AUTO_INCREMENT=4000000000;

-- ✅ Correct (low value)
CREATE TABLE users (
  id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT
) AUTO_INCREMENT=100;
```

**Configuration Example:**

```go
violations, err := lint.RunLinters(tables, stmts, lint.Config{
    Settings: map[string]map[string]string{
        "auto_inc_capacity": {
            "threshold": "90",  // Warn at 90% capacity
        },
    },
})
```

---

### datetime_index_position

**Severity**: Warning  
**Configurable**: No  
**Checks**: CREATE TABLE, ALTER TABLE (ADD INDEX, ADD CONSTRAINT)

Detects composite indexes where a `DATETIME`, `TIMESTAMP`, or `DATE` column appears in any non-last position. Date/time columns are overwhelmingly queried with range predicates (`>`, `>=`, `<`, `<=`, `BETWEEN`), and once the optimizer hits a range predicate on a column inside a composite index, the columns that follow can no longer be used for sorted access.

This is a heuristic with no visibility into the actual query workload, so it always emits Warnings. Suppress or ignore the warning when the column is known to be queried with equality predicates only, or when the trailing columns exist to make this a covering index.

**Examples:**

```sql
-- ❌ Violation: range scans on updated_at make `attempt` unusable for sorted access
CREATE TABLE jobs (
  id INT PRIMARY KEY,
  updated_at DATETIME NOT NULL,
  attempt INT NOT NULL,
  KEY updated_at_attempt (updated_at, attempt)
);

-- ✅ Correct: equality column first, range column last
CREATE TABLE jobs (
  id INT PRIMARY KEY,
  updated_at DATETIME NOT NULL,
  attempt INT NOT NULL,
  KEY attempt_updated (attempt, updated_at)
);

-- ❌ Violation in ALTER TABLE
ALTER TABLE jobs ADD INDEX bad_idx (updated_at, attempt);
```

`FULLTEXT` and `SPATIAL` indexes are excluded (they don't behave like B-tree indexes for ranges). Single-column indexes are not flagged.

---

### has_foreign_key

**Severity**: Warning  
**Configurable**: No  
**Checks**: CREATE TABLE, ALTER TABLE (ADD CONSTRAINT)

Detects foreign key constraints, which can cause performance issues and operational complexity in large-scale systems.

**Examples:**

```sql
-- ❌ Violation (foreign key detected)
CREATE TABLE orders (
  id INT PRIMARY KEY,
  user_id INT,
  FOREIGN KEY (user_id) REFERENCES users(id)
);

-- ✅ Correct (no foreign key)
CREATE TABLE orders (
  id INT PRIMARY KEY,
  user_id INT,
  INDEX idx_user_id (user_id)
);

-- ❌ Violation in ALTER TABLE
ALTER TABLE orders ADD CONSTRAINT fk_user 
  FOREIGN KEY (user_id) REFERENCES users(id);
```

---

### has_float

**Severity**: Warning  
**Configurable**: No  
**Checks**: CREATE TABLE, ALTER TABLE (ADD/MODIFY/CHANGE COLUMN)

Detects FLOAT and DOUBLE columns, which can have precision issues. Recommends DECIMAL for exact numeric values.

**Examples:**

```sql
-- ❌ Violation (FLOAT has precision issues)
CREATE TABLE products (
  id INT PRIMARY KEY,
  price FLOAT
);

-- ✅ Correct (DECIMAL for exact values)
CREATE TABLE products (
  id INT PRIMARY KEY,
  price DECIMAL(10,2)
);

-- ❌ Violation in ALTER TABLE
ALTER TABLE products ADD COLUMN discount DOUBLE;
```

---

### index_visibility_mixed

**Severity**: Warning  
**Configurable**: No  
**Checks**: ALTER TABLE (ALTER INDEX ... VISIBLE/INVISIBLE)

Detects index visibility changes combined with table-rebuilding operations in the same `ALTER TABLE`. Making an index invisible is normally an experiment — hide the index, observe the workload, then either drop the index or make it visible again. A rebuild in the same statement changes query plans and statistics on its own, so there is no clean before/after to compare against, and the metadata-only visibility flip turns into a full copy.

Mixing with other metadata-only clauses (`DROP INDEX`, `RENAME INDEX`, partition maintenance, VARCHAR length changes) is not flagged, since the statement stays metadata-only.

This rule was previously a hard preflight check that refused the migration ([issue #283](https://github.com/block/spirit/issues/283)). It is a warning now: declarative workflows generate the ALTER from a schema diff, so the user doesn't control which clauses get batched together.

**Examples:**

```sql
-- ❌ Violation (visibility change mixed with a rebuild)
ALTER TABLE users ALTER INDEX idx_email INVISIBLE, ADD COLUMN age INT;

-- ✅ Correct (split into two statements)
ALTER TABLE users ALTER INDEX idx_email INVISIBLE;
ALTER TABLE users ADD COLUMN age INT;

-- ✅ Not flagged (all clauses are metadata-only)
ALTER TABLE users ALTER INDEX idx_email INVISIBLE, DROP INDEX idx_old;
```

---

### invisible_index_before_drop

**Severity**: Error (default), Warning (configurable)  
**Configurable**: Yes  
**Checks**: ALTER TABLE (DROP INDEX)

Requires indexes to be made invisible before dropping them as a safety measure. This ensures the index isn't needed before permanently removing it.

A drop that another index covers is reported as Info instead, with the reason it is safe. An index covers the dropped one when the table keeps it visible, or the same ALTER TABLE adds it visible, and its columns with the primary key appended start with the dropped index's columns with the primary key appended. That is the order InnoDB keeps secondary index entries in, so every query that uses the dropped index can use the covering one. This includes rebuilding an index under the same name on the same columns, or on its columns followed by the primary key. A unique index is covered only by a unique index on the same columns, because making an index invisible keeps its constraint in force. When an index serves a unique index's queries but not its uniqueness, the violation keeps the configured severity and says the table will accept duplicate values. No coverage is claimed when the table has no primary key, the ALTER TABLE changes the primary key, the changes hold more than one ALTER TABLE for the table, or the existing table definition is not available.

The violation names the dropped index's columns, and says when it is unique, because a `DROP INDEX` statement names only the index. It reads from the existing table definition, so a drop on a table whose definition is not available names only the index:

```
Unique index "uk_email" on columns ("tenant_id", "email") should be made invisible before dropping to ensure it's not needed
```

When an ALTER TABLE drops an index and adds a narrower one under the same name, the violation names the columns the index loses. The index cannot be made invisible first in that case, because the new index has the same name, so the suggestion is to add the new index under another name.

**Configuration Options:**

- `raiseError` (string): Set to `"false"` to demote violations to warnings instead of errors. Default: `"true"`.

**Examples:**

```sql
-- ❌ Violation
ALTER TABLE users DROP INDEX idx_email;

-- ✅ Correct
ALTER TABLE users ALTER INDEX idx_email INVISIBLE;
-- Wait and monitor performance
ALTER TABLE users DROP INDEX idx_email;

-- ℹ️ Info: idx_email_id covers idx_email, so no invisible step is needed
-- (users has PRIMARY KEY (id) and keeps INDEX idx_email_id (email, id))
ALTER TABLE users DROP INDEX idx_email;
```

**Configuration Example:**

```go
violations, err := lint.RunLinters(tables, stmts, lint.Config{
    Settings: map[string]map[string]string{
        "invisible_index_before_drop": {
            "raiseError": "false",  // Demote violations to warnings (default is "true")
        },
    },
})
```

---

### multiple_alter_table

**Severity**: Info  
**Configurable**: No  
**Checks**: ALTER TABLE

Detects multiple ALTER TABLE statements on the same table that could be combined into one for better performance and fewer table rebuilds. This is an optimization suggestion, not a correctness issue.

**Examples:**

```sql
-- ❌ Violation (multiple ALTERs on same table)
ALTER TABLE users ADD COLUMN age INT;
ALTER TABLE users ADD INDEX idx_age (age);

-- ✅ Better (combined into one)
ALTER TABLE users 
  ADD COLUMN age INT,
  ADD INDEX idx_age (age);
```

---

### name_case

**Severity**: Warning  
**Configurable**: No  
**Checks**: CREATE TABLE, ALTER TABLE (RENAME)

Ensures that table names are all lowercase to avoid case-sensitivity issues across different operating systems.

**Examples:**

```sql
-- ❌ Violation (mixed case)
CREATE TABLE UserAccounts (
  id INT PRIMARY KEY
);

-- ✅ Correct (lowercase)
CREATE TABLE user_accounts (
  id INT PRIMARY KEY
);

-- ❌ Violation in ALTER TABLE
ALTER TABLE users RENAME TO UserAccounts;
```

---

### primary_key

**Severity**: Warning for untouched existing primary key columns; Error for new tables and primary key columns added or modified by changes<br>
**Configurable**: Yes  
**Checks**: CREATE TABLE, ALTER TABLE (post-state)

Ensures primary keys are defined and use allowed data types (BIGINT, BINARY, or VARBINARY by default). Signed BIGINT is allowed too. The linter evaluates the schema after changes: untouched legacy primary key columns produce warnings, while a new table or a primary key column added or modified by the changes produces errors. An ALTER that fixes the key clears the old violation.

**Configuration Options:**

- `allowedTypes` (string): Comma-separated list of allowed types. Default: `"BIGINT,BINARY,VARBINARY"`.
- Supported types: `BINARY`, `VARBINARY`, `BIGINT`, `CHAR`, `VARCHAR`, `BIT`, `DECIMAL`, `ENUM`, `SET`, `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `TIME`, `TIMESTAMP`, `YEAR`, `DATE`, `DATETIME`

**Examples:**

```sql
-- ❌ Error in a new CREATE TABLE / ⚠️ Warning if the table already exists (no primary key)
CREATE TABLE users (
  id INT,
  name VARCHAR(100)
);

-- ❌ Error in a new CREATE TABLE / ⚠️ Warning if the table already exists (INT not allowed by default)
CREATE TABLE users (
  id INT PRIMARY KEY
);

-- ✅ Correct
CREATE TABLE users (
  id BIGINT UNSIGNED PRIMARY KEY
);
```

**Configuration Example:**

```go
violations, err := lint.RunLinters(tables, stmts, lint.Config{
    Settings: map[string]map[string]string{
        "primary_key": {
            "allowedTypes": "BIGINT,INT,VARCHAR",  // Allow additional types
        },
    },
})
```

---

### type_pedantic

**Severity**: Warning for all three rules — each configurable separately  
**Configurable**: Yes  
**Checks**: CREATE TABLE, ALTER TABLE (ADD/MODIFY/CHANGE/DROP COLUMN, ADD/DROP INDEX)

Cross-table column type and collation consistency checks. Unlike most linters in this package, `type_pedantic` looks at the entire schema rather than a single table — it needs the full set of `existingTables` to spot inconsistencies. The linter operates on a **post-state view** of the schema: existing tables with pending CREATE TABLE and ALTER TABLE changes applied, so it's useful both for whole-schema audits (`spirit lint --source-dir`) and for ALTER-driven migration flows. Three rules are bundled:

**Rule 1 — Same-name columns must match types.** Columns sharing a name across tables (e.g. `customer_id` in both `orders` and `returns`) should use the same MySQL type, including signedness and width. When one type clearly dominates the schema, the minority occurrences are flagged against that majority. When the top counts are tied (e.g. 2 BIGINT vs 2 INT), every occurrence is flagged as "inconsistent" with the conflicting types listed — the linter doesn't silently pick a winner by alphabet. By default `id` is excluded, since `id` is intentionally typed differently across unrelated tables in many schemas — use the `primary_key` linter for PK type enforcement. By default Rule 1 also fires only when at least one table in the column-name group indexes the column (see `requireIndexed` below for the rationale).

**Rule 2 — Inferred foreign keys must match the referenced `id` type.** A column named `{table}_id` is treated as an implicit foreign key to `{table}.id`. The linter tries the literal base name and English pluralizations: `base+s`, `base+es` for sibilant- and o-stems (so `address_id → addresses`, `process_id → processes`, `bus_id → buses`, `tomato_id → tomatoes`), and `base[:-1]+ies` for y-stems (so `category_id → categories`). Mismatches are flagged because JOINs across mismatched types force implicit casts and prevent index use. `requireIndexed` does not gate this rule — the referenced `id` is always indexed. The suggestion advises growing the smaller side rather than shrinking the larger, since the underlying problem is often an undersized PK on the target. Note that `ignoreColumns` applies to the *referencing* column (`customer_id`), not to the target's `id` — an ignored `id` is still compared against as an FK target.

**Rule 3 — Text columns compared across tables must collate the same way.** Both rules above also compare the *effective* collation of text columns (`CHAR`, `VARCHAR`, `TEXT`, `ENUM`, `SET`), reported under the rule names `same_name_collation` and `inferred_fk_collation`. A collation difference breaks a join just as thoroughly as a type difference, and in two distinct ways, which the message distinguishes:

- **Different charsets, one convertible to the other** (`latin1` vs `utf8mb4`): MySQL converts the narrower side, so the index on *that* side goes unused — the same cost as a type-width mismatch. The wider side's index still gets used.
- **Different charsets, neither convertible** (`latin1` vs `latin2`): there is no common charset to convert to, so the comparison fails outright with `ERROR 1267 (Illegal mix of collations)` — the same hard failure as the case below, not a performance problem.
- **Same charset, different collations** (`utf8mb4_general_ci` vs `utf8mb4_0900_ai_ci`): the comparison fails with `ERROR 1267`, since two equally-coercible column references cannot be unified.

Which of the first two applies depends on MySQL's charset-superset table, which the linter doesn't reproduce, so a charset mismatch is reported with wording that names both outcomes rather than claiming the milder one.

One vote covers both, because collation names are charset-prefixed: a charset difference always shows up as a collation difference too. Effective collation is resolved the way MySQL resolves it — an explicit column `COLLATE` wins, an explicit column `CHARACTER SET` takes that charset's default collation, and a column with neither inherits the table's options — and then the charset's *default* collation is filled in when no `COLLATE` was written anywhere. That last step is what makes the rule useful: `SHOW CREATE TABLE` omits `COLLATE` whenever it is the charset default, so `DEFAULT CHARSET=utf8mb4` really means `utf8mb4_0900_ai_ci` and must compare unequal to a table that spells `COLLATE=utf8mb4_general_ci`. This needs no server round-trip — a charset used without a collation takes that charset's default, and `collation_server` does not enter into it.

Hand-written DDL that declares no charset at all (only reachable via `--source-dir`; `SHOW CREATE TABLE` always emits one) is compared as if it declared `assumeCharset`, `utf8mb4` by default. **Why:** without a stand-in, such a table drops out of its comparison group, so *deleting* a table's `DEFAULT CHARSET` line silences the warning the schema had a moment ago — a group left with one determined column has nothing to disagree about. Set `assumeCharset` to your schema's real default, or to `""` to compare only what the DDL states. Columns that carry no charset (numeric, date, binary, JSON, spatial) are always skipped, as are text columns whose declared charset the parser doesn't recognize — there is no default to look up for those, and assuming one would compare a real declaration against a guess.

When one collation in a group replaces every other one in use, by following each collation's `DeprecatedByCollationID` (`utf8mb4_general_ci` → `utf8mb4_unicode_520_ci` → `utf8mb4_0900_ai_ci`, and each utf8mb3 collation → its utf8mb4 counterpart), the linter recommends that collation even when it is outnumbered or tied. **Why:** converging on the majority would move the newer columns back onto an obsolete collation. Otherwise the majority decides, as for types, and a tie reports every column. The suggestion says when the recommended collation replaces the column's own. For an inferred FK whose `id` is on the collation the referencing column's collation replaces, the suggestion converts the `id` column instead.

A column can be flagged on both axes at once — a `VARCHAR(32) CHARACTER SET latin1` pointing at a `VARCHAR(64)` utf8mb4 `id` produces one type violation and one collation violation, each precise about its own axis.

**Configuration Options:**

- `checkSameName` (string `"true"`/`"false"`): Enable Rule 1. Default: `"true"`.
- `checkInferredFK` (string `"true"`/`"false"`): Enable Rule 2. Default: `"true"`.
- `checkCollation` (string `"true"`/`"false"`): Enable Rule 3, the collation comparison inside whichever of Rules 1 and 2 are enabled. Default: `"true"`.
- `assumeCharset` (string): Charset to compare a table by when its DDL declares neither a charset nor a collation. Default: `"utf8mb4"`, MySQL 8.0's own compiled-in default. `""` disables the fallback and skips such tables; an unknown charset name is a configuration error.
- `requireIndexed` (string `"true"`/`"false"`): Restrict Rule 1 to column-name groups where at least one occurrence is indexed (any position in any index, including inline column-level `PRIMARY KEY`/`UNIQUE`). Default: `"true"`. **Why:** the real cost of a type mismatch is on JOINs and lookups, where mismatched types force implicit casts and prevent index use. On unindexed columns the schema isn't paying that cost in the first place, so flagging them is mostly false positives — incidental name collisions on scalars like `status`, `name`, or `value` that happen to share a name across unrelated tables. This gates Rule 3's same-name comparison too.
- `ignoreColumns` (string): Comma-separated column names (case-insensitive) excluded from **both** rules. Default: `"id"`.
- `fkSeverity` (string `"error"`/`"warning"`/`"info"`): Severity for Rule 2 violations. Default: `"warning"`.
- `sameNameSeverity` (string `"error"`/`"warning"`/`"info"`): Severity for Rule 1 violations. Default: `"warning"`.
- `collationSeverity` (string `"error"`/`"warning"`/`"info"`): Severity for Rule 3 violations, from either rule. Default: `"warning"`.

**Examples:**

```sql
-- Rule 1: same-name mismatch (at least one occurrence must be indexed)
CREATE TABLE orders   (id BIGINT UNSIGNED PRIMARY KEY, customer_id BIGINT UNSIGNED, KEY (customer_id));
CREATE TABLE invoices (id BIGINT UNSIGNED PRIMARY KEY, customer_id BIGINT UNSIGNED);
CREATE TABLE returns  (id BIGINT UNSIGNED PRIMARY KEY, customer_id INT);
-- ⚠️ returns.customer_id (INT) doesn't match the majority type (BIGINT UNSIGNED)

-- Rule 2: inferred FK mismatch
CREATE TABLE customers (id BIGINT UNSIGNED PRIMARY KEY);
CREATE TABLE orders    (id BIGINT UNSIGNED PRIMARY KEY, customer_id INT UNSIGNED);
-- ⚠️ orders.customer_id (INT UNSIGNED) doesn't match customers.id (BIGINT UNSIGNED)

-- Rule 3: collation mismatch with identical types
CREATE TABLE customers (id VARCHAR(64) PRIMARY KEY) DEFAULT CHARSET=utf8mb4;
CREATE TABLE orders    (id BIGINT UNSIGNED PRIMARY KEY, customer_id VARCHAR(64))
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;
-- ⚠️ orders.customer_id collates utf8mb4_general_ci, customers.id utf8mb4_0900_ai_ci
--    → the join fails with ERROR 1267 even though both are VARCHAR(64)
```

**Configuration Example:**

```go
violations, err := lint.RunLinters(tables, stmts, lint.Config{
    Settings: map[string]map[string]string{
        "type_pedantic": {
            "ignoreColumns":     "id,created_at,updated_at",
            "fkSeverity":        "error",   // upgrade FK rule to an error
            "requireIndexed":    "false",   // also lint unindexed columns (noisier)
            "checkSameName":     "false",   // disable Rule 1 entirely
            "checkCollation":    "false",   // skip collation comparisons
            "collationSeverity": "info",    // or just quieten them
            "assumeCharset":     "latin1",  // what a table with no DEFAULT CHARSET means
        },
    },
})
```

---

### reserved_words

**Severity**: Warning  
**Configurable**: No  
**Checks**: CREATE TABLE, ALTER TABLE (ADD/MODIFY/CHANGE COLUMN, RENAME)

Checks for usage of MySQL reserved words in table and column names. Using reserved words as identifiers can cause syntax errors and requires backtick quoting. The linter uses a static union of 266 words reserved in at least one of the supported MySQL release lines (8.0, 8.4, 9.7 and 26.7). `TestReservedWordsCoverServer` checks coverage against each CI server.

**Examples:**

```sql
-- ❌ Violation (SELECT is reserved)
CREATE TABLE `select` (
  id INT PRIMARY KEY
);

-- ❌ Violation (ORDER is reserved)
CREATE TABLE `order` (
  id INT PRIMARY KEY,
  `where` VARCHAR(100)  -- WHERE is also reserved
);

-- ✅ Correct (non-reserved words)
CREATE TABLE orders (
  id INT PRIMARY KEY,
  location VARCHAR(100)
);

-- ❌ Violation in ALTER TABLE
ALTER TABLE users ADD COLUMN `select` VARCHAR(100);
ALTER TABLE users RENAME TO `table`;
```

**Note:** While MySQL allows reserved words as identifiers when quoted with backticks, it's better practice to avoid them entirely to prevent confusion and potential issues. The list comes from `information_schema.KEYWORDS` on the tested patch releases. A word may be flagged even if it is not reserved on the particular server in use.

---

### spirit_compatible

**Severity**: Error  
**Configurable**: No  
**Checks**: CREATE TABLE (and ALTER TABLE statements in the same changes that modify the new table)

Ensures a new table can be altered by Spirit later. Each rule mirrors a runtime check that refuses every ALTER against such a table, so without this linter the problem is only found at the first schema change:

- The table has no primary key.
- A primary key column is a `FLOAT` or a `BIT`.
- The table has a foreign key. This also makes the referenced (parent) table unalterable by Spirit. An inline column `REFERENCES` counts, because MySQL 9.0 and later create a foreign key for it.
- An existing table's foreign key references the new table.
- The table or schema name contains a `.` or a backtick.

Only tables created by the changes are checked, in their post-state: an `ALTER TABLE` later in the same changes that fixes the table clears the violation, and one that renames it is checked under the new name. `CREATE TABLE ... LIKE` is checked as a copy of its source table, without the source's foreign keys, which `LIKE` does not copy. If the source is not in the schema, the table is skipped. Existing tables are not reported, so a legacy table does not block unrelated changes. `CREATE TEMPORARY TABLE` is not checked.

A server with `sql_generate_invisible_primary_key=ON` adds a primary key to a table created without one. The linter does not know the server's settings, so it still reports the table.

**Examples:**

```sql
-- ❌ Error (no primary key)
CREATE TABLE events (
  created_at DATETIME,
  payload JSON
);

-- ❌ Error (FLOAT primary key)
CREATE TABLE readings (
  value FLOAT NOT NULL PRIMARY KEY
);

-- ❌ Error (foreign key: neither orders nor customers can be altered by Spirit)
CREATE TABLE orders (
  id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
  customer_id BIGINT UNSIGNED,
  FOREIGN KEY (customer_id) REFERENCES customers (id)
);

-- ✅ Correct
CREATE TABLE orders (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  customer_id BIGINT UNSIGNED,
  KEY (customer_id)
);
```

---

### unsafe

**Severity**: Warning  
**Configurable**: Yes  
**Checks**: ALTER TABLE, DROP TABLE, TRUNCATE TABLE, DROP DATABASE

Detects unsafe operations that can cause data loss or service disruption, such as DROP COLUMN, DROP TABLE, TRUNCATE, and DROP DATABASE.

**Configuration Options:**

- `allowUnsafe` (string): Set to `"true"` to disable this linter. Default: `"false"`.

**Examples:**

```sql
-- ❌ Violation (drops data)
ALTER TABLE users DROP COLUMN email;

-- ❌ Violation (drops table)
DROP TABLE users;

-- ❌ Violation (truncates data)
TRUNCATE TABLE users;

-- ✅ Safe operations
ALTER TABLE users ADD COLUMN email VARCHAR(255);
ALTER TABLE users ADD INDEX idx_email (email);
```

**Configuration Example:**

```go
violations, err := lint.RunLinters(tables, stmts, lint.Config{
    Settings: map[string]map[string]string{
        "unsafe": {
            "allowUnsafe": "true",  // Disable unsafe checks (not recommended)
        },
    },
})
```

---

### zero_date

**Severity**: Warning  
**Configurable**: No  
**Checks**: CREATE TABLE, ALTER TABLE (ADD/MODIFY/CHANGE COLUMN)

Checks for columns with zero-date default values (`0000-00-00` or `0000-00-00 00:00:00`) and NOT NULL date columns without defaults, which can cause issues with strict SQL modes.

**Examples:**

```sql
-- ❌ Violation (zero-date default)
CREATE TABLE users (
  id INT PRIMARY KEY,
  created_at DATETIME DEFAULT '0000-00-00 00:00:00'
);

-- ❌ Violation (NOT NULL without default)
CREATE TABLE users (
  id INT PRIMARY KEY,
  created_at DATETIME NOT NULL
);

-- ✅ Correct
CREATE TABLE users (
  id INT PRIMARY KEY,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- ❌ Violation in ALTER TABLE
ALTER TABLE users ADD COLUMN legacy_date DATETIME DEFAULT '0000-00-00 00:00:00';
```

### has_timestamp

**Severity**: Warning for existing tables, Error for new tables (CREATE TABLE in changes) and for ALTER TABLE statements that add/modify TIMESTAMP columns  
**Configurable**: No  
**Checks**: CREATE TABLE, ALTER TABLE (ADD/MODIFY/CHANGE COLUMN)

Detects TIMESTAMP columns, which have problematic behavior in MySQL (automatic initialization, timezone conversion, limited range to 2038). Recommends using DATETIME instead.

### redundant_indexes

**Severity**: Warning  
**Configurable**: No  
**Checks**: CREATE TABLE, ALTER TABLE (post-state)

Detects duplicate indexes, indexes covered by another index's prefix, and redundant primary key prefixes or suffixes in secondary indexes. It evaluates the schema after changes, so adding a redundant index warns and removing one clears the warning.

A UNIQUE index never gets a primary key prefix or suffix warning. If it leads with the whole primary key, or its trailing primary key columns complete it, `unique_implied_by_primary_key` reports it instead. Otherwise the trailing columns are part of what must be unique.

### unique_implied_by_primary_key

**Severity**: Warning  
**Configurable**: No  
**Checks**: CREATE TABLE, ALTER TABLE (post-state)

Detects a UNIQUE index that holds every primary key column. The primary key already makes every row unique, so the UNIQUE constraint can never reject a row, and the index is at most a secondary index. This is about meaning, not performance: with the change buffer off (the default since MySQL 8.4), a UNIQUE and a non-unique secondary index cost the same to maintain. Such indexes are often left behind by refactors that widen the primary key.

A part holds a primary key column when it indexes the whole column, or a prefix at least as long as the primary key's. Direction does not matter. An index with the same key parts as the primary key is reported by `redundant_indexes` as a duplicate.

The suggested non-unique index drops the primary key columns `redundant_indexes` would report next: the whole primary key at the start, or trailing primary key columns InnoDB appends anyway. The linter sees one table, so it cannot tell whether a foreign key in another table references the index. MySQL refuses to drop an index a foreign key needs, so check other tables first.

```sql
-- ⚠️ Warning: PRIMARY KEY (a, b, c) already makes (c, a, b, n) unique
CREATE TABLE t (a INT, b INT, c INT, n INT, PRIMARY KEY (a, b, c), UNIQUE KEY ux (c, a, b, n));

-- ✅ Same index, without the constraint the primary key already enforces
CREATE TABLE t (a INT, b INT, c INT, n INT, PRIMARY KEY (a, b, c), INDEX ix (c, a, b, n));
```

### rename_column

**Severity**: Error (rename), Warning (case change)  
**Configurable**: No  
**Checks**: ALTER TABLE

Detects column renames via RENAME COLUMN or CHANGE COLUMN. Column renames cannot be done atomically across application pods and break ORMs that generate column names at compile time. Recommends using ADD COLUMN + DROP COLUMN instead.

A new name differing only in case is reported apart from a rename, as a warning with its own message. MySQL resolves the column identifier under either case, so no query stops matching, but result-set metadata returns the new case: a client that indexes returned rows by column name in a language whose keys are case-sensitive stops finding the column under the name it asked for. That is a narrower exposure than a rename no client resolves at all, and the rename advice about atomicity across pods does not apply to it.

```sql
-- ❌ Error (no client resolves the old name)
ALTER TABLE users RENAME COLUMN phone TO phone_number;
ALTER TABLE users CHANGE COLUMN phone phone_number VARCHAR(40);

-- ⚠️ Warning (queries keep matching; returned column name changes)
ALTER TABLE users CHANGE COLUMN phone PHONE VARCHAR(40);
ALTER TABLE users RENAME COLUMN phone TO PHONE;
```

---

## Linter Summary Table

| Linter | Configurable | CREATE TABLE | ALTER TABLE | Severity |
|--------|--------------|--------------|-------------|----------|
| `allow_charset` | ✅ | ✅ | ✅ | Warning |
| `allow_engine` | ✅ | ✅ | ✅ | Warning |
| `auto_inc_capacity` | ✅ | ✅ | ❌ | Error |
| `datetime_index_position` | ❌ | ✅ | ✅ | Warning |
| `has_foreign_key` | ❌ | ✅ | ✅ | Warning |
| `has_float` | ❌ | ✅ | ✅ | Warning |
| `has_timestamp` | ❌ | ✅ | ✅ | Warning (untouched existing) / Error (new or modified column) |
| `index_visibility_mixed` | ❌ | ❌ | ✅ | Warning |
| `invisible_index_before_drop` | ✅ | ❌ | ✅ | Error (default), Warning (configurable) |
| `multiple_alter_table` | ❌ | ❌ | ✅ | Info |
| `name_case` | ❌ | ✅ | ✅ | Warning |
| `primary_key` | ✅ | ✅ | ✅ | Warning (untouched existing) / Error (new or modified PK column) |
| `redundant_indexes` | ❌ | ✅ | ✅ | Warning |
| `rename_column` | ❌ | ❌ | ✅ | Error (rename) / Warning (case change) |
| `reserved_words` | ❌ | ✅ | ✅ | Warning |
| `spirit_compatible` | ❌ | ✅ | ❌ | Error |
| `type_pedantic` | ✅ | ✅ | ✅ | Warning |
| `unique_implied_by_primary_key` | ❌ | ✅ | ✅ | Warning |
| `unsafe` | ✅ | ❌ | ✅ | Warning |
| `zero_date` | ❌ | ✅ | ✅ | Warning |

## Example Linters

The `example` package provides demonstration linters for learning purposes:

### TableNameLengthLinter

A demonstration of a configurable linter, not a built-in Spirit rule. Its illustrative 58-character default does not constrain migrations: Spirit supports MySQL's 64-character table names and truncates auxiliary names with `utils.AuxTableName`. Only the example package's tests register this linter; the CLI does not enable it.

### DuplicateColumnLinter

Detects duplicate column definitions in CREATE TABLE statements.

See `pkg/lint/example/` for reference implementations.

## Contributing

When adding new linters to the `lint` package:

1. **Create a new file** with the `lint_` prefix (e.g., `lint_my_rule.go`)
2. **Implement the `Linter` interface** with all required methods
3. **Register in `init()`** function to enable automatic registration
4. **Add comprehensive tests** in a corresponding `lint_my_rule_test.go` file
5. **Document the linter** with clear comments and examples
6. **Choose appropriate severity levels**:
   - `SeverityError` for violations that will cause actual problems
   - `SeverityWarning` for best practice violations
   - `SeverityInfo` for suggestions and style preferences
7. **Provide helpful messages** with actionable suggestions when possible
8. **Update this README** with documentation for the new linter

### File Naming Convention

- Linter implementation: `lint_<name>.go`
- Linter tests: `lint_<name>_test.go`

### Example Structure

```
pkg/lint/
├── lint.go                      # Core API
├── linter.go                    # Interface definition
├── registry.go                  # Registration system
├── violation.go                 # Violation types
├── lint_invisible_index.go      # Built-in linter
├── lint_multiple_alter.go       # Built-in linter
├── lint_primary_key_type.go     # Built-in linter
├── lint_my_new_rule.go          # Your new linter
└── lint_my_new_rule_test.go     # Your tests
```
