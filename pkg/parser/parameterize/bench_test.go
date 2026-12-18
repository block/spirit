// Copyright 2026 Block, Inc.

package parameterize_test

import (
	"testing"

	"github.com/block/spirit/pkg/parser"
	"github.com/block/spirit/pkg/parser/parameterize"
)

const sysbenchSelect = "SELECT pad FROM sbtest1 WHERE id=1;"

// BenchmarkSysbenchSelectParse is the baseline for
// BenchmarkSysbenchSelectParameterize: it is parser.BenchmarkSysbenchSelect.
func BenchmarkSysbenchSelectParse(b *testing.B) {
	p := parser.New()
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := p.Parse(sysbenchSelect, "", ""); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkSysbenchSelectParameterize parses and parameterizes the statement.
func BenchmarkSysbenchSelectParameterize(b *testing.B) {
	p := parser.New()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := parameterize.SQL(p, sysbenchSelect); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkParameterizeComplex parameterizes a statement with many literals, an IN
// list and a LIMIT.
func BenchmarkParameterizeComplex(b *testing.B) {
	const sql = "SELECT a.id, b.name, COUNT(*) FROM orders a JOIN customers b ON a.customer_id = b.id " +
		"WHERE a.status IN ('new', 'paid', 'shipped') AND a.created_at > DATE '2026-01-01' AND a.total BETWEEN 10.5 AND 999.99 " +
		"AND b.region = 'west' AND a.flags & 0x04 = 0 GROUP BY 1, 2 HAVING COUNT(*) > 3 ORDER BY 3 DESC LIMIT 50 OFFSET 100"
	p := parser.New()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := parameterize.SQL(p, sql); err != nil {
			b.Fatal(err)
		}
	}
}
