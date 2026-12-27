package sqlx

import (
	"math/rand"
	"testing"
)

func oldBindType(driverName string) int {
	switch driverName {
	case "postgres", "pgx", "pq-timeouts", "cloudsqlpostgres", "ql":
		return DOLLAR
	case "mysql":
		return QUESTION
	case "sqlite3":
		return QUESTION
	case "oci8", "ora", "goracle", "godror":
		return NAMED
	case "sqlserver":
		return AT
	}
	return UNKNOWN
}

/*
sync.Map implementation:

goos: linux
goarch: amd64
pkg: github.com/jmoiron/sqlx
BenchmarkBindSpeed/old-4         	100000000	        11.0 ns/op
BenchmarkBindSpeed/new-4         	24575726	        50.8 ns/op


async.Value map implementation:

goos: linux
goarch: amd64
pkg: github.com/jmoiron/sqlx
BenchmarkBindSpeed/old-4         	100000000	        11.0 ns/op
BenchmarkBindSpeed/new-4         	42535839	        27.5 ns/op
*/

func BenchmarkBindSpeed(b *testing.B) {
	testDrivers := []string{
		"postgres", "pgx", "mysql", "sqlite3", "ora", "sqlserver",
	}

	b.Run("old", func(b *testing.B) {
		b.StopTimer()
		var seq []int
		for i := 0; i < b.N; i++ {
			seq = append(seq, rand.Intn(len(testDrivers)))
		}
		b.StartTimer()
		for i := 0; i < b.N; i++ {
			s := oldBindType(testDrivers[seq[i]])
			if s == UNKNOWN {
				b.Error("unknown driver")
			}
		}

	})

	b.Run("new", func(b *testing.B) {
		b.StopTimer()
		var seq []int
		for i := 0; i < b.N; i++ {
			seq = append(seq, rand.Intn(len(testDrivers)))
		}
		b.StartTimer()
		for i := 0; i < b.N; i++ {
			s := BindType(testDrivers[seq[i]])
			if s == UNKNOWN {
				b.Error("unknown driver")
			}
		}

	})
}

func TestInIgnoresPlaceholdersInCommentsAndQuotedStrings(t *testing.T) {
	tests := []struct {
		name      string
		query     string
		args      []interface{}
		wantQuery string
		wantArgs  int
	}{
		{
			name:      "line comment",
			query:     "SELECT * -- field names?\nFROM students WHERE id IN (?)",
			args:      []interface{}{[]int{1, 2, 3}},
			wantQuery: "SELECT * -- field names?\nFROM students WHERE id IN (?, ?, ?)",
			wantArgs:  3,
		},
		{
			name:      "block comment",
			query:     "SELECT /* is? */ * FROM t WHERE /* nested /* ? */ ? */ id IN (?)",
			args:      []interface{}{[]int{1, 2, 3}},
			wantQuery: "SELECT /* is? */ * FROM t WHERE /* nested /* ? */ ? */ id IN (?, ?, ?)",
			wantArgs:  3,
		},
		{
			name:      "quoted strings and identifiers",
			query:     "SELECT 'a?b''c?', \"what?col\", `what?col` FROM t WHERE id IN (?)",
			args:      []interface{}{[]int{1, 2, 3}},
			wantQuery: "SELECT 'a?b''c?', \"what?col\", `what?col` FROM t WHERE id IN (?, ?, ?)",
			wantArgs:  3,
		},
		{
			name:      "dollar quoted string",
			query:     "SELECT $$what?$$, $tag$a?b$tag$ FROM t WHERE id IN (?)",
			args:      []interface{}{[]int{1, 2, 3}},
			wantQuery: "SELECT $$what?$$, $tag$a?b$tag$ FROM t WHERE id IN (?, ?, ?)",
			wantArgs:  3,
		},
		{
			name:      "non-slice placeholder before comment",
			query:     "SELECT * FROM t WHERE a = ? AND -- why?\n id IN (?)",
			args:      []interface{}{"x", []string{"y", "z"}},
			wantQuery: "SELECT * FROM t WHERE a = ? AND -- why?\n id IN (?, ?)",
			wantArgs:  3,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			q, a, err := In(test.query, test.args...)
			if err != nil {
				t.Fatalf("In returned error: %v", err)
			}
			if q != test.wantQuery {
				t.Errorf("query = %q, want %q", q, test.wantQuery)
			}
			if len(a) != test.wantArgs {
				t.Errorf("len(args) = %d, want %d", len(a), test.wantArgs)
			}
		})
	}
}
