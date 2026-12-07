package parquet

import (
	"bytes"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func TestRepeatedPointerSliceRoundTrip(t *testing.T) {
	n := int64(3)
	z := int64(0)
	n32 := int32(3)
	s := "hi"
	empty := ""
	type point struct {
		N int32 `parquet:"n"`
	}
	pt := point{N: 9}
	raw := []byte("ab")
	when := time.Unix(10, 0).UTC()
	epoch := time.Unix(0, 0).UTC()
	b := true
	f := float64(1.5)

	// A repeated field has one definition level. Nil and a pointer to the
	// zero value are the same column value, so a nil element reads back as a
	// pointer to that zero. A list element is optional, so nil stays nil and
	// a pointer to zero stays a pointer to zero.
	t.Run("repeated", func(t *testing.T) {
		type row struct {
			Int64   []*int64
			Int32   []*int32
			String  []*string
			Struct  []*point
			Bytes   []*[]byte
			Time    []*time.Time
			Bool    []*bool
			Float64 []*float64
		}
		rows := []row{
			{
				Int64:   []*int64{&n, nil, &z},
				Int32:   []*int32{&n32, nil},
				String:  []*string{&s, nil, &empty},
				Struct:  []*point{&pt, nil},
				Bytes:   []*[]byte{&raw, nil},
				Time:    []*time.Time{&when, nil, &epoch},
				Bool:    []*bool{&b, nil},
				Float64: []*float64{&f, nil},
			},
			{Int64: []*int64{nil}, Int32: []*int32{nil}, String: []*string{nil}, Struct: []*point{nil}, Bytes: []*[]byte{nil}, Time: []*time.Time{nil}, Bool: []*bool{nil}, Float64: []*float64{nil}},
			{},
			{Int64: []*int64{}, Int32: []*int32{}, String: []*string{}, Struct: []*point{}, Bytes: []*[]byte{}, Time: []*time.Time{}, Bool: []*bool{}, Float64: []*float64{}},
		}
		for _, got := range roundTripBoth(t, rows) {
			assertInt64Ptrs(t, []*int64{&n, &z, &z}, got[0].Int64)
			assertInt32Ptrs(t, []*int32{&n32, nilPtr[int32]()}, got[0].Int32)
			assertStringPtrs(t, []*string{&s, &empty, &empty}, got[0].String)
			if len(got[0].Struct) != 2 || got[0].Struct[0] == nil || *got[0].Struct[0] != pt || got[0].Struct[1] == nil || *got[0].Struct[1] != (point{}) {
				t.Fatalf("struct: %#v", got[0].Struct)
			}
			assertBytePtrs(t, []*[]byte{&raw, bytesPtr(nil)}, got[0].Bytes)
			zeroTime := time.Unix(0, time.Time{}.UnixNano()).UTC()
			assertTimePtrs(t, []*time.Time{&when, &zeroTime, &epoch}, got[0].Time)
			assertBoolPtrs(t, []*bool{&b, new(false)}, got[0].Bool)
			assertFloatPtrs(t, []*float64{&f, floatPtr(0)}, got[0].Float64)

			assertInt64Ptrs(t, []*int64{&z}, got[1].Int64)
			assertInt32Ptrs(t, []*int32{nilPtr[int32]()}, got[1].Int32)
			assertStringPtrs(t, []*string{&empty}, got[1].String)
			if len(got[1].Struct) != 1 || got[1].Struct[0] == nil || *got[1].Struct[0] != (point{}) {
				t.Fatalf("struct nil element: %#v", got[1].Struct)
			}
			zeroTime = time.Unix(0, time.Time{}.UnixNano()).UTC()
			assertTimePtrs(t, []*time.Time{&zeroTime}, got[1].Time)
			if len(got[2].Int64) != 0 || len(got[2].Time) != 0 || len(got[3].Int64) != 0 {
				t.Fatalf("empty slices: %#v %#v", got[2].Int64, got[3].Int64)
			}
		}
	})

	t.Run("list", func(t *testing.T) {
		type row struct {
			Int64   []*int64     `parquet:"int64,list"`
			Int32   []*int32     `parquet:"int32,list"`
			String  []*string    `parquet:"string,list"`
			Struct  []*point     `parquet:"struct,list"`
			Bytes   []*[]byte    `parquet:"bytes,list"`
			Time    []*time.Time `parquet:"time,list"`
			Bool    []*bool      `parquet:"bool,list"`
			Float64 []*float64   `parquet:"float64,list"`
		}
		rows := []row{
			{
				Int64:   []*int64{&n, nil, &z},
				Int32:   []*int32{nil, &n32},
				String:  []*string{nil, &s, &empty},
				Struct:  []*point{nil, &pt},
				Bytes:   []*[]byte{nil, &raw},
				Time:    []*time.Time{nil, &when, &epoch},
				Bool:    []*bool{nil, &b},
				Float64: []*float64{nil, &f},
			},
			{Int64: []*int64{nil}, Int32: []*int32{nil}, String: []*string{nil}, Struct: []*point{nil}, Bytes: []*[]byte{nil}, Time: []*time.Time{nil}, Bool: []*bool{nil}, Float64: []*float64{nil}},
			{},
			{Int64: []*int64{}, String: []*string{}},
		}
		for _, got := range roundTripBoth(t, rows) {
			assertInt64Ptrs(t, rows[0].Int64, got[0].Int64)
			assertInt32Ptrs(t, rows[0].Int32, got[0].Int32)
			assertStringPtrs(t, rows[0].String, got[0].String)
			if len(got[0].Struct) != 2 || got[0].Struct[0] != nil || got[0].Struct[1] == nil || *got[0].Struct[1] != pt {
				t.Fatalf("list struct: %#v", got[0].Struct)
			}
			assertBytePtrs(t, rows[0].Bytes, got[0].Bytes)
			assertTimePtrs(t, rows[0].Time, got[0].Time)
			assertBoolPtrs(t, rows[0].Bool, got[0].Bool)
			assertFloatPtrs(t, rows[0].Float64, got[0].Float64)
			assertInt64Ptrs(t, []*int64{nil}, got[1].Int64)
			assertTimePtrs(t, []*time.Time{nil}, got[1].Time)
			if len(got[2].Int64) != 0 || len(got[3].Int64) != 0 {
				t.Fatalf("empty list: %#v %#v", got[2].Int64, got[3].Int64)
			}
		}
	})
}

func TestNestedPointerListLevels(t *testing.T) {
	p := int32(4)
	q := int32(5)
	type row struct {
		V [][]*int32 `parquet:"v,list"`
	}
	cases := []struct {
		name string
		rows []row
	}{
		{name: "zero rows", rows: nil},
		{name: "one nil list", rows: []row{{}}},
		{name: "one empty list", rows: []row{{V: [][]*int32{}}}},
		{name: "one nil inner", rows: []row{{V: [][]*int32{nil}}}},
		{name: "one empty inner", rows: []row{{V: [][]*int32{{}}}}},
		{name: "one nil element", rows: []row{{V: [][]*int32{{nil}}}}},
		{name: "one value", rows: []row{{V: [][]*int32{{&p}}}}},
		{name: "one value and nil", rows: []row{{V: [][]*int32{{&p, nil}}}}},
		{name: "many mixed", rows: []row{
			{V: [][]*int32{{&p, nil}, nil, {&q}}},
			{},
			{V: [][]*int32{}},
			{V: [][]*int32{{nil}}},
			{V: [][]*int32{nil, nil}},
			{V: [][]*int32{{}}},
		}},
		{name: "many all present", rows: []row{
			{V: [][]*int32{{&p, &q}, {&p}}},
			{V: [][]*int32{{&q}}},
			{V: [][]*int32{{&p}, {&q, &p}}},
		}},
		{name: "many all null", rows: []row{
			{},
			{V: [][]*int32{nil, nil}},
			{V: [][]*int32{{nil, nil}}},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			generic := writeGeneric(t, tc.rows)
			reflected := writeReflected(t, tc.rows)
			if gs, rs := readStats(t, generic), readStats(t, reflected); !statsEqual(gs, rs) {
				t.Fatalf("size stats\ngeneric   %+v\nreflected %+v", gs, rs)
			}
			got := readTypedRows[row](t, generic)
			if len(got) != len(tc.rows) {
				t.Fatalf("read %d rows, want %d", len(got), len(tc.rows))
			}
			for i := range tc.rows {
				if !nestedPtrEqual(got[i].V, tc.rows[i].V) {
					t.Fatalf("row %d:\ngot  %s\nwant %s", i, formatNested(got[i].V), formatNested(tc.rows[i].V))
				}
			}
			// No definition level past the schema max of 3, and a present
			// value is counted at level 3. Both are the reflected writer's levels.
			if len(tc.rows) == 1 && len(tc.rows[0].V) == 1 && len(tc.rows[0].V[0]) == 2 && tc.rows[0].V[0][0] != nil && tc.rows[0].V[0][1] == nil {
				st := readStats(t, generic)
				if len(st) != 1 {
					t.Fatalf("columns: %d", len(st))
				}
				wantDef := []int64{0, 0, 1, 1}
				wantRep := []int64{1, 0, 1}
				if !reflect.DeepEqual([]int64(st[0].def), wantDef) || !reflect.DeepEqual([]int64(st[0].rep), wantRep) {
					t.Fatalf("def %v rep %v", st[0].def, st[0].rep)
				}
				if !reflect.DeepEqual([]int64(st[0].pageDef), wantDef) || !reflect.DeepEqual([]int64(st[0].pageRep), wantRep) {
					t.Fatalf("page def %v rep %v", st[0].pageDef, st[0].pageRep)
				}
			}
		})
	}

	// A nested list of plain int32 already agreed with the schema. Its
	// histograms stay on definition level 2.
	t.Run("plain nested list unchanged", func(t *testing.T) {
		type plain struct {
			V [][]int32 `parquet:"v,list"`
		}
		rows := []plain{
			{},
			{V: [][]int32{{7, 0}, {9}}},
			{V: [][]int32{nil, {}, {1}}},
		}
		generic := writeGeneric(t, rows)
		reflected := writeReflected(t, rows)
		if gs, rs := readStats(t, generic), readStats(t, reflected); !statsEqual(gs, rs) {
			t.Fatalf("plain stats\ngeneric   %+v\nreflected %+v", gs, rs)
		}
		st := readStats(t, generic)
		// Three rows, one column. The value row contributes three level-2
		// entries. Nothing is counted at level 3.
		var level2, above int64
		for _, s := range st {
			if len(s.def) > 2 {
				level2 += s.def[2]
			}
			if len(s.def) > 3 {
				for _, n := range s.def[3:] {
					above += n
				}
			}
		}
		if level2 == 0 || above != 0 {
			t.Fatalf("plain def histogram %+v", st)
		}
		got := readTypedRows[plain](t, generic)
		if len(got) != len(rows) {
			t.Fatalf("read %d", len(got))
		}
		for i := range rows {
			if !plainNestedEqual(got[i].V, rows[i].V) {
				t.Fatalf("row %d: got %#v want %#v", i, got[i].V, rows[i].V)
			}
		}
	})
}

func TestEmbeddedStructPointerRoundTrip(t *testing.T) {
	type inner struct {
		N *int64  `parquet:"n,optional"`
		R int64   `parquet:"r"`
		L []int64 `parquet:"l,list"`
	}
	type mid struct {
		*inner
		M int64 `parquet:"m"`
	}
	type outer struct {
		*mid
		B int64 `parquet:"b"`
	}
	five := int64(5)
	zero := int64(0)

	t.Run("schema", func(t *testing.T) {
		schema := SchemaOf(outer{})
		text := schema.String()
		for _, name := range []string{"n", "r", "l", "m", "b"} {
			if !bytes.Contains([]byte(text), []byte(name)) {
				t.Fatalf("schema missing %s:\n%s", name, text)
			}
		}
		NewGenericWriter[outer](new(bytes.Buffer))
	})

	rows := []outer{
		{B: 1},
		{mid: &mid{M: 5}, B: 2},
		{mid: &mid{inner: &inner{N: &five, R: 7, L: []int64{1, 2}}, M: 3}, B: 4},
		{mid: &mid{inner: &inner{N: &zero}, M: 0}, B: 6},
		{B: 8},
	}
	// A nil embedded pointer and a pointer to the zero value of every
	// promoted field are the same column values.
	want := []outer{
		{B: 1},
		{mid: &mid{M: 5}, B: 2},
		{mid: &mid{inner: &inner{N: &five, R: 7, L: []int64{1, 2}}, M: 3}, B: 4},
		// A nil list reads back as an empty slice.
		{mid: &mid{inner: &inner{N: &zero, L: []int64{}}, M: 0}, B: 6},
		{B: 8},
	}
	before := append([]outer(nil), rows...)
	for _, got := range roundTripBoth(t, rows) {
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %#v\nwant %#v", got, want)
		}
	}
	if !reflect.DeepEqual(rows, before) {
		t.Fatalf("write mutated rows: %#v", rows)
	}
	if rows[0].mid != nil || rows[1].inner != nil {
		t.Fatal("write allocated a nil embedded pointer")
	}

	t.Run("same name", func(t *testing.T) {
		type named struct {
			A int64 `parquet:"a"`
			C int64 `parquet:"c"`
		}
		type row struct {
			*named
			A int64 `parquet:"a"`
			B int64 `parquet:"b"`
		}
		in := []row{
			{B: 1},
			{named: &named{A: 2, C: 3}, A: 4, B: 5},
			{A: 6, B: 7},
		}
		// The outer A shadows the promoted A. C stays promoted.
		want := []row{
			{B: 1},
			{named: &named{C: 3}, A: 4, B: 5},
			{A: 6, B: 7},
		}
		for _, got := range roundTripBoth(t, in) {
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %#v\nwant %#v", got, want)
			}
		}
	})

	t.Run("embedded value still direct", func(t *testing.T) {
		type named struct {
			A int64 `parquet:"a"`
			C int64 `parquet:"c"`
		}
		type row struct {
			named
			A int64 `parquet:"a"`
			B int64 `parquet:"b"`
		}
		in := []row{{named: named{A: 2, C: 3}, A: 4, B: 5}, {B: 1}}
		want := []row{{named: named{C: 3}, A: 4, B: 5}, {B: 1}}
		for _, got := range roundTripBoth(t, in) {
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %#v\nwant %#v", got, want)
			}
		}
	})

	// A missing parent is an empty batch. Every column, including fields
	// promoted through an embedded pointer, has to record that null or the
	// next row lands in the wrong column.
	t.Run("missing parent", func(t *testing.T) {
		type box struct {
			P *outer `parquet:"p,optional"`
		}
		b := int64(9)
		n := int64(4)
		rows := []box{
			{},
			{P: &outer{B: b, mid: &mid{M: 1, inner: &inner{N: &n, R: 3, L: []int64{8}}}}},
			{},
			{P: &outer{B: b}},
			{},
		}
		want := []box{
			{},
			{P: &outer{B: b, mid: &mid{M: 1, inner: &inner{N: &n, R: 3, L: []int64{8}}}}},
			{},
			{P: &outer{B: b}},
			{},
		}
		for _, got := range roundTripBoth(t, rows) {
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %#v\nwant %#v", got, want)
			}
		}
	})

	t.Run("missing list element", func(t *testing.T) {
		type box struct {
			L []*outer `parquet:"l,list"`
		}
		b := int64(2)
		rows := []box{
			{},
			{L: []*outer{nil}},
			{L: []*outer{nil, {B: b}, nil, {B: b, mid: &mid{M: 6}}}},
			{L: []*outer{}},
		}
		want := []box{
			{L: []*outer{}},
			{L: []*outer{nil}},
			{L: []*outer{nil, {B: b}, nil, {B: b, mid: &mid{M: 6}}}},
			{L: []*outer{}},
		}
		for _, got := range roundTripBoth(t, rows) {
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %#v\nwant %#v", got, want)
			}
		}
	})

	t.Run("zero rows", func(t *testing.T) {
		generic := writeGeneric[outer](t, nil)
		reflected := writeReflected[outer](t, nil)
		if n := len(readTypedRows[outer](t, generic)); n != 0 {
			t.Fatalf("generic read %d rows", n)
		}
		if n := len(readTypedRows[outer](t, reflected)); n != 0 {
			t.Fatalf("reflected read %d rows", n)
		}
		if gs, rs := readStats(t, generic), readStats(t, reflected); !statsEqual(gs, rs) {
			t.Fatalf("zero-row stats\ngeneric %+v\nreflected %+v", gs, rs)
		}
	})
}

func roundTripBoth[T any](t *testing.T, rows []T) [][]T {
	t.Helper()
	return [][]T{readTypedRows[T](t, writeGeneric(t, rows)), readTypedRows[T](t, writeReflected(t, rows))}
}

func writeGeneric[T any](t *testing.T, rows []T) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewGenericWriter[T](&buf)
	if len(rows) > 0 {
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func writeReflected[T any](t *testing.T, rows []T) []byte {
	t.Helper()
	var zero T
	schema := SchemaOf(zero)
	var buf bytes.Buffer
	w := NewWriter(&buf, schema)
	for i := range rows {
		if err := w.Write(&rows[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func readTypedRows[T any](t *testing.T, data []byte) []T {
	t.Helper()
	got, err := Read[T](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return got
}

type colStats struct {
	values  int64
	nulls   int64
	def     []int64
	rep     []int64
	pageDef []int64
	pageRep []int64
}

func readStats(t *testing.T, data []byte) []colStats {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	indexes := f.ColumnIndexes()
	var stats []colStats
	meta := f.Metadata()
	n := 0
	for _, rg := range meta.RowGroups {
		for _, col := range rg.Columns {
			st := colStats{
				values: col.MetaData.NumValues,
				nulls:  col.MetaData.Statistics.NullCount,
				def:    append([]int64(nil), col.MetaData.SizeStatistics.DefinitionLevelHistogram...),
				rep:    append([]int64(nil), col.MetaData.SizeStatistics.RepetitionLevelHistogram...),
			}
			if n < len(indexes) {
				st.pageDef = append([]int64(nil), indexes[n].DefinitionLevelHistogram...)
				st.pageRep = append([]int64(nil), indexes[n].RepetitionLevelHistogram...)
			}
			stats = append(stats, st)
			n++
		}
	}
	return stats
}

func statsEqual(a, b []colStats) bool {
	return reflect.DeepEqual(a, b)
}

func nestedPtrEqual(got, want [][]*int32) bool {
	if len(got) == 0 && len(want) == 0 {
		return true
	}
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		gi, wi := got[i], want[i]
		if len(gi) == 0 && len(wi) == 0 {
			continue
		}
		if len(gi) != len(wi) {
			return false
		}
		for j := range wi {
			switch {
			case wi[j] == nil && gi[j] == nil:
			case wi[j] == nil || gi[j] == nil || *wi[j] != *gi[j]:
				return false
			}
		}
	}
	return true
}

func plainNestedEqual(got, want [][]int32) bool {
	if len(got) == 0 && len(want) == 0 {
		return true
	}
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if len(got[i]) == 0 && len(want[i]) == 0 {
			continue
		}
		if !reflect.DeepEqual(got[i], want[i]) {
			return false
		}
	}
	return true
}

func formatNested(v [][]*int32) string {
	return sprintPtrs(v)
}

func sprintPtrs(v [][]*int32) string {
	parts := make([]string, len(v))
	for i, inner := range v {
		elem := make([]string, len(inner))
		for j, p := range inner {
			if p == nil {
				elem[j] = "nil"
			} else {
				elem[j] = fmtInt(*p)
			}
		}
		if inner == nil {
			parts[i] = "nil"
		} else {
			parts[i] = "[" + join(elem) + "]"
		}
	}
	if v == nil {
		return "nil"
	}
	return "[" + join(parts) + "]"
}

func fmtInt(v int32) string {
	return strconv.FormatInt(int64(v), 10)
}

func join(parts []string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += " "
		}
		out += p
	}
	return out
}

func assertInt64Ptrs(t *testing.T, want, got []*int64) {
	t.Helper()
	if !int64PtrSliceEqual(want, got) {
		t.Fatalf("int64 got %s want %s", formatInt64(got), formatInt64(want))
	}
}

func int64PtrSliceEqual(want, got []*int64) bool {
	if len(want) == 0 && len(got) == 0 {
		return true
	}
	if len(want) != len(got) {
		return false
	}
	for i := range want {
		switch {
		case want[i] == nil && got[i] == nil:
		case want[i] == nil || got[i] == nil || *want[i] != *got[i]:
			return false
		}
	}
	return true
}

func formatInt64(s []*int64) string {
	parts := make([]string, len(s))
	for i, p := range s {
		if p == nil {
			parts[i] = "nil"
		} else {
			parts[i] = uitoa(uint64(*p))
		}
	}
	return "[" + join(parts) + "]"
}

func uitoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	u := v
	if int64(v) < 0 {
		u = uint64(-int64(v))
	}
	for u > 0 {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	if int64(v) < 0 {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func assertInt32Ptrs(t *testing.T, want, got []*int32) { t.Helper(); assertPtr(t, want, got) }
func assertStringPtrs(t *testing.T, want, got []*string) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("string len %d want %d", len(got), len(want))
	}
	for i := range want {
		switch {
		case want[i] == nil && got[i] == nil:
		case want[i] == nil || got[i] == nil || *want[i] != *got[i]:
			t.Fatalf("string[%d] got %v want %v", i, got[i], want[i])
		}
	}
}
func assertBoolPtrs(t *testing.T, want, got []*bool) { t.Helper(); assertPtr(t, want, got) }
func assertFloatPtrs(t *testing.T, want, got []*float64) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("float len %d want %d", len(got), len(want))
	}
	for i := range want {
		switch {
		case want[i] == nil && got[i] == nil:
		case want[i] == nil || got[i] == nil || *want[i] != *got[i]:
			t.Fatalf("float[%d] got %v want %v", i, got[i], want[i])
		}
	}
}
func assertBytePtrs(t *testing.T, want, got []*[]byte) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("bytes len %d want %d", len(got), len(want))
	}
	for i := range want {
		switch {
		case want[i] == nil && got[i] == nil:
		case want[i] == nil || got[i] == nil || !bytes.Equal(*want[i], *got[i]):
			t.Fatalf("bytes[%d] got %v want %v", i, derefBytes(got[i]), derefBytes(want[i]))
		}
	}
}
func assertTimePtrs(t *testing.T, want, got []*time.Time) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("time len %d want %d (%v)", len(got), len(want), got)
	}
	for i := range want {
		switch {
		case want[i] == nil && got[i] == nil:
		case want[i] == nil || got[i] == nil || !want[i].Equal(*got[i]):
			t.Fatalf("time[%d] got %v want %v", i, derefTime(got[i]), derefTime(want[i]))
		}
	}
}

func derefBytes(p *[]byte) any {
	if p == nil {
		return nil
	}
	return *p
}
func derefTime(p *time.Time) any {
	if p == nil {
		return nil
	}
	return p.UTC().Format(time.RFC3339Nano)
}

func assertPtr[T comparable](t *testing.T, want, got []*T) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("len %d want %d", len(got), len(want))
	}
	for i := range want {
		switch {
		case want[i] == nil && got[i] == nil:
		case want[i] == nil || got[i] == nil || *want[i] != *got[i]:
			t.Fatalf("[%d] got %v want %v", i, got[i], want[i])
		}
	}
}

func nilPtr[T any]() *T {
	var zero T
	return &zero
}

//go:fix inline
func bytesPtr(b []byte) *[]byte { return new(b) }

//go:fix inline
func floatPtr(v float64) *float64 {
	return new(v)
}
