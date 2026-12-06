package parquet

import "testing"

type pointerBenchRow struct {
	I *int64
	F *float64
	S *string
	B *bool
}

func pointerBenchRows(n int, pattern string) []pointerBenchRow {
	rows := make([]pointerBenchRow, n)
	for i := range rows {
		if pattern == "Null" || (pattern == "Alternating" && i%2 == 0) || (pattern == "Mixed" && i%10 == 0) {
			continue
		}
		x, f, s, b := int64(i), float64(i)/3, "nullable value", i%3 == 0
		rows[i] = pointerBenchRow{&x, &f, &s, &b}
	}
	return rows
}

func BenchmarkPointerBuffer(b *testing.B) {
	for _, tc := range []struct {
		name    string
		n       int
		pattern string
	}{
		{"Present", 4096, "Present"}, {"Null", 4096, "Null"}, {"Mixed", 4096, "Mixed"},
		{"Alternating", 4096, "Alternating"}, {"SinglePresent", 1, "Present"}, {"SingleNull", 1, "Null"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			rows := pointerBenchRows(tc.n, tc.pattern)
			buf := NewGenericBuffer[pointerBenchRow]()
			b.ReportAllocs()
			for b.Loop() {
				buf.Reset()
				if _, err := buf.Write(rows); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
