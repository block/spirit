// Copyright 2026 Block, Inc.

package normalize_test

import (
	"testing"

	"github.com/block/spirit/pkg/parser"
	"github.com/block/spirit/pkg/parser/normalize"
)

const sysbenchSelect = "SELECT pad FROM sbtest1 WHERE id=1;"

// BenchmarkSysbenchSelectParse is the baseline for
// BenchmarkSysbenchSelectNormalize: it is parser.BenchmarkSysbenchSelect.
func BenchmarkSysbenchSelectParse(b *testing.B) {
	p := parser.New()
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := p.Parse(sysbenchSelect, "", ""); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkSysbenchSelectNormalize parses and normalizes the statement.
func BenchmarkSysbenchSelectNormalize(b *testing.B) {
	p := parser.New()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := normalize.SQL(p, sysbenchSelect); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkNormalizeComplex normalizes a statement with many literals, an IN
// list and a LIMIT.
func BenchmarkNormalizeComplex(b *testing.B) {
	const sql = "SELECT a.id, b.name, COUNT(*) FROM orders a JOIN customers b ON a.customer_id = b.id " +
		"WHERE a.status IN ('new', 'paid', 'shipped') AND a.created_at > DATE '2026-01-01' AND a.total BETWEEN 10.5 AND 999.99 " +
		"AND b.region = 'west' AND a.flags & 0x04 = 0 GROUP BY 1, 2 HAVING COUNT(*) > 3 ORDER BY 3 DESC LIMIT 50 OFFSET 100"
	p := parser.New()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := normalize.SQL(p, sql); err != nil {
			b.Fatal(err)
		}
	}
}
