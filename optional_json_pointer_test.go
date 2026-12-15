package parquet_test

import (
	"bytes"
	"encoding/json"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// optJSONInner is the composite value stored in a JSON column.
type optJSONInner struct {
	Name  string
	Count int
}

func optJSONPtr(name string, count int) *optJSONInner {
	v := optJSONInner{Name: name, Count: count}
	return &v
}

type optJSONRow struct {
	ID      int64         `parquet:"id"`
	Data    optJSONInner  `parquet:"data,json"`
	OptData *optJSONInner `parquet:"opt_data,json,optional"`
}

// TestOptionalJSONPointerRoundTrip is the report from issue 919: a non-nil
// pointer field tagged json,optional was written as a null column value.
// A nil pointer stays null. A required JSON field, with or without a pointer,
// keeps the value it writes today, including a nil pointer as the JSON text
// "null".
func TestOptionalJSONPointerRoundTrip(t *testing.T) {
	schema := parquet.SchemaOf(optJSONRow{})
	text := schema.String()
	for _, want := range []string{
		"required binary data (JSON)",
		"optional binary opt_data (JSON)",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("schema missing %q\n%s", want, text)
		}
	}
	optCol, ok := schema.Lookup("opt_data")
	if !ok || !optCol.Node.Optional() || optCol.MaxDefinitionLevel != 1 {
		t.Fatalf("opt_data column = %+v", optCol)
	}
	dataCol, ok := schema.Lookup("data")
	if !ok || dataCol.Node.Optional() || dataCol.MaxDefinitionLevel != 0 {
		t.Fatalf("data column = %+v", dataCol)
	}

	sample := optJSONInner{Name: "test", Count: 42}
	alt := optJSONPtr("test3", 43)
	zero := optJSONPtr("", 0)
	html := optJSONPtr(`a<b>&"c`, 7)

	mixed := make([]optJSONRow, 32)
	for i := range mixed {
		mixed[i].ID = int64(i)
		mixed[i].Data = optJSONInner{Name: "row", Count: i}
		switch i % 3 {
		case 0:
		case 1:
			mixed[i].OptData = optJSONPtr("v", i)
		default:
			mixed[i].OptData = optJSONPtr("", 0)
		}
	}

	cases := []struct {
		name string
		rows []optJSONRow
	}{
		{name: "nil slice", rows: nil},
		{name: "empty slice", rows: []optJSONRow{}},
		{name: "one nil pointer", rows: []optJSONRow{{ID: 1, Data: sample}}},
		{name: "one value", rows: []optJSONRow{{ID: 1, Data: sample, OptData: alt}}},
		{name: "one pointer to zero", rows: []optJSONRow{{ID: 1, Data: sample, OptData: zero}}},
		{name: "one escaped string", rows: []optJSONRow{{ID: 1, Data: sample, OptData: html}}},
		{name: "many mixed", rows: mixed},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, method := range []string{"Write", "GenericWriter", "GenericBuffer"} {
				t.Run(method, func(t *testing.T) {
					data := fileBy(t, method, tc.rows)
					got := readOptJSON[optJSONRow](t, method, data, len(tc.rows))
					if !equalRows(tc.rows, got) {
						t.Fatalf("round trip\n got %s\nwant %s", dumpJSON(got), dumpJSON(tc.rows))
					}
					assertOptJSONColumns(t, data, tc.rows)
				})
			}
		})
	}

	t.Run("append", func(t *testing.T) {
		// Each Write changes the column levels. An empty write adds nothing.
		parts := [][]optJSONRow{
			nil,
			{{ID: 1, Data: sample}},
			{},
			{{ID: 2, Data: sample, OptData: alt}, {ID: 3, Data: sample, OptData: zero}},
			{{ID: 4, Data: sample}},
			nil,
		}
		var want []optJSONRow
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[optJSONRow](&buf)
		for _, part := range parts {
			if _, err := w.Write(part); err != nil {
				t.Fatal(err)
			}
			want = append(want, part...)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		got := readOptJSON[optJSONRow](t, "GenericReader", buf.Bytes(), len(want))
		if !equalRows(want, got) {
			t.Fatalf("append\n got %s\nwant %s", dumpJSON(got), dumpJSON(want))
		}
		assertOptJSONColumns(t, buf.Bytes(), want)

		// One row at a time, the other order: values, then nulls, then a value.
		buf.Reset()
		w = parquet.NewGenericWriter[optJSONRow](&buf)
		oneByOne := []optJSONRow{
			{ID: 1, Data: sample, OptData: alt},
			{ID: 2, Data: sample},
			{ID: 3, Data: sample, OptData: zero},
			{ID: 4, Data: sample},
			{ID: 5, Data: sample, OptData: html},
		}
		for i := range oneByOne {
			if _, err := w.Write(oneByOne[i : i+1]); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		got = readOptJSON[optJSONRow](t, "GenericReader", buf.Bytes(), len(oneByOne))
		if !equalRows(oneByOne, got) {
			t.Fatalf("one by one\n got %s\nwant %s", dumpJSON(got), dumpJSON(oneByOne))
		}
		assertOptJSONColumns(t, buf.Bytes(), oneByOne)
	})
}

// TestOptionalJSONRequiredPointerUnchanged locks the required JSON pointer
// path: the column has no definition level, and a nil pointer is the JSON
// text "null", not a parquet null.
func TestOptionalJSONRequiredPointerUnchanged(t *testing.T) {
	type row struct {
		P *optJSONInner `parquet:"p,json"`
		V optJSONInner  `parquet:"v,json"`
	}
	schema := parquet.SchemaOf(row{})
	text := schema.String()
	for _, want := range []string{
		"required binary p (JSON)",
		"required binary v (JSON)",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("schema missing %q\n%s", want, text)
		}
	}

	value := optJSONPtr("test", 42)
	zero := optJSONPtr("", 0)
	rows := []row{
		{},
		{P: value, V: optJSONInner{Name: "test", Count: 42}},
		{P: zero, V: optJSONInner{}},
	}
	many := make([]row, 24)
	for i := range many {
		many[i].V = optJSONInner{Name: "n", Count: i}
		if i%2 == 0 {
			many[i].P = optJSONPtr("n", i)
		}
	}
	cases := [][]row{nil, {}, rows[:1], rows[1:2], rows, many}
	for _, in := range cases {
		for _, method := range []string{"Write", "GenericWriter"} {
			data := fileBy(t, method, in)
			got := readOptJSON[row](t, method, data, len(in))
			if !equalRows(in, got) {
				t.Fatalf("%s\n got %s\nwant %s", method, dumpJSON(got), dumpJSON(in))
			}
			fileRows := parquetRows(t, data)
			if len(fileRows) != len(in) {
				t.Fatalf("%s file rows %d", method, len(fileRows))
			}
			pCol, _ := schema.Lookup("p")
			vCol, _ := schema.Lookup("v")
			for i, r := range fileRows {
				pv := r[pCol.ColumnIndex]
				if pv.IsNull() || pv.DefinitionLevel() != 0 {
					t.Fatalf("row %d required pointer stored as null def=%d", i, pv.DefinitionLevel())
				}
				if in[i].P == nil {
					if string(pv.ByteArray()) != "null" {
						t.Fatalf("row %d nil pointer bytes %q", i, pv.ByteArray())
					}
				} else if !jsonEqual(pv.ByteArray(), in[i].P) {
					t.Fatalf("row %d bytes %s", i, pv.ByteArray())
				}
				vv := r[vCol.ColumnIndex]
				if vv.IsNull() || !jsonEqual(vv.ByteArray(), &in[i].V) {
					t.Fatalf("row %d value %s null=%v", i, vv.ByteArray(), vv.IsNull())
				}
			}
		}
	}
}

// TestOptionalJSONValueRoundTrip covers non-pointer optional JSON columns.
// A nil slice or map is null. An empty slice or map is present. A struct
// value is always present, including the zero struct, because a struct has
// no nil state.
func TestOptionalJSONValueRoundTrip(t *testing.T) {
	type row struct {
		S optJSONInner   `parquet:"s,json,optional"`
		M map[string]int `parquet:"m,json,optional"`
		L []optJSONInner `parquet:"l,json,optional"`
		A []string       `parquet:"a,json,optional"`
	}
	schema := parquet.SchemaOf(row{})
	for _, name := range []string{"s", "m", "l", "a"} {
		col, ok := schema.Lookup(name)
		if !ok || !col.Node.Optional() || col.MaxDefinitionLevel != 1 {
			t.Fatalf("%s column = %+v", name, col)
		}
	}

	rows := []row{
		{},
		{M: map[string]int{}, L: []optJSONInner{}, A: []string{}},
		{
			S: optJSONInner{Name: "test", Count: 42},
			M: map[string]int{"a": 1},
			L: []optJSONInner{{Name: "test", Count: 42}},
			A: []string{"x", ""},
		},
	}
	many := make([]row, 16)
	for i := range many {
		switch i % 3 {
		case 0:
		case 1:
			many[i] = row{M: map[string]int{}, L: []optJSONInner{}, A: []string{}}
		default:
			many[i] = rows[2]
			many[i].S.Count = i
		}
	}

	for _, in := range [][]row{nil, {}, rows[:1], rows[1:2], rows[2:3], rows, many} {
		for _, method := range []string{"Write", "GenericWriter"} {
			data := fileBy(t, method, in)
			got := readOptJSON[row](t, method, data, len(in))
			if !equalRows(in, got) {
				t.Fatalf("%s len %d\n got %s\nwant %s", method, len(in), dumpJSON(got), dumpJSON(in))
			}
			fileRows := parquetRows(t, data)
			if len(fileRows) != len(in) {
				t.Fatalf("file rows %d", len(fileRows))
			}
			for i, r := range fileRows {
				assertValueJSON(t, r, 0, true, &in[i].S) // struct is never null
				assertValueJSON(t, r, 1, in[i].M != nil, in[i].M)
				assertValueJSON(t, r, 2, in[i].L != nil, in[i].L)
				assertValueJSON(t, r, 3, in[i].A != nil, in[i].A)
			}
		}
	}
}

// TestOptionalJSONPointerContainers covers the same optional pointer once it
// is nested in a group, a list element, or a map value. Levels are relative
// to the parent: a nil pointer is null, a non-nil pointer is the JSON value.
func TestOptionalJSONPointerContainers(t *testing.T) {
	v := optJSONPtr("test3", 43)
	z := optJSONPtr("", 0)

	t.Run("group", func(t *testing.T) {
		type group struct {
			Opt *optJSONInner `parquet:"opt,json,optional"`
		}
		type row struct {
			G *group `parquet:"g,optional"`
		}
		rows := []row{
			{},
			{G: &group{}},
			{G: &group{Opt: v}},
			{G: &group{Opt: z}},
		}
		many := make([]row, 16)
		for i := range many {
			switch i % 4 {
			case 0:
			case 1:
				many[i] = row{G: &group{}}
			case 2:
				many[i] = row{G: &group{Opt: optJSONPtr("n", i)}}
			default:
				many[i] = row{G: &group{Opt: optJSONPtr("", 0)}}
			}
		}
		for _, in := range [][]row{nil, {}, rows[:1], rows, many} {
			assertRoundTrip(t, in)
		}
	})

	t.Run("list", func(t *testing.T) {
		type row struct {
			L []*optJSONInner `parquet:"l,list" parquet-element:",json,optional"`
		}
		rows := []row{
			{},
			{L: []*optJSONInner{}},
			{L: []*optJSONInner{nil}},
			{L: []*optJSONInner{v}},
			{L: []*optJSONInner{v, nil, z}},
		}
		many := make([]row, 12)
		for i := range many {
			switch i % 4 {
			case 0:
			case 1:
				many[i].L = []*optJSONInner{}
			case 2:
				many[i].L = []*optJSONInner{nil, optJSONPtr("n", i)}
			default:
				many[i].L = []*optJSONInner{optJSONPtr("n", i), nil, optJSONPtr("", 0)}
			}
		}
		// A nil list and an empty list have the same column shape. Both read
		// back as an empty slice. Nil and non-nil elements stay distinct.
		for _, in := range [][]row{nil, {}, rows, many} {
			want := append([]row(nil), in...)
			for i := range want {
				if want[i].L == nil {
					want[i].L = []*optJSONInner{}
				}
			}
			assertWrote(t, in, want)
		}
	})

	t.Run("map", func(t *testing.T) {
		type row struct {
			M map[string]*optJSONInner `parquet:"m" parquet-value:",json,optional"`
		}
		rows := []row{
			{},
			{M: map[string]*optJSONInner{}},
			{M: map[string]*optJSONInner{"a": nil}},
			{M: map[string]*optJSONInner{"a": v, "b": nil, "c": z}},
		}
		// A nil map and an empty map both read back empty. Pointer values do not.
		for _, in := range [][]row{nil, {}, rows} {
			want := append([]row(nil), in...)
			for i := range want {
				if want[i].M == nil {
					want[i].M = map[string]*optJSONInner{}
				}
			}
			assertWrote(t, in, want)
		}
	})

	t.Run("list of structs", func(t *testing.T) {
		type row struct {
			L []optJSONInner `parquet:"l,list" parquet-element:",json,optional"`
		}
		rows := []row{
			{},
			{L: []optJSONInner{}},
			{L: []optJSONInner{{Name: "test", Count: 42}, {}}},
		}
		many := make([]row, 8)
		for i := range many {
			if i%2 == 0 {
				many[i].L = []optJSONInner{{Name: "n", Count: i}}
			}
		}
		for _, in := range [][]row{nil, {}, rows, many} {
			want := append([]row(nil), in...)
			for i := range want {
				if want[i].L == nil {
					want[i].L = []optJSONInner{}
				}
			}
			assertWrote(t, in, want)
		}
	})

	t.Run("pointer to slice", func(t *testing.T) {
		type row struct {
			L *[]optJSONInner `parquet:"l,json,optional"`
		}
		empty := []optJSONInner{}
		vals := []optJSONInner{{Name: "test", Count: 42}}
		var nilSlice []optJSONInner
		rows := []row{
			{},
			{L: &nilSlice},
			{L: &empty},
			{L: &vals},
		}
		for _, in := range [][]row{nil, {}, rows} {
			assertRoundTrip(t, in)
		}
	})

	t.Run("reporter shape", func(t *testing.T) {
		type redirect struct {
			Namespace int    `json:"namespace"`
			Title     string `json:"title"`
		}
		type page struct {
			Title    string    `parquet:"title"`
			Redirect *redirect `parquet:"redirect,json,optional"`
		}
		r := &redirect{Namespace: 3, Title: "other"}
		rows := []page{
			{Title: "home"},
			{Title: "away", Redirect: r},
			{Title: "zero", Redirect: &redirect{}},
		}
		assertRoundTrip(t, rows)
	})
}

func assertRoundTrip[T any](t *testing.T, rows []T) {
	t.Helper()
	assertWrote(t, rows, rows)
}

func assertWrote[T any](t *testing.T, wrote, want []T) {
	t.Helper()
	for _, method := range []string{"Write", "GenericWriter"} {
		t.Run(method, func(t *testing.T) {
			data := fileBy(t, method, wrote)
			got := readOptJSON[T](t, method, data, len(want))
			if !equalRows(want, got) {
				t.Fatalf("round trip\n got %s\nwant %s", dumpJSON(got), dumpJSON(want))
			}
		})
	}
}

func equalRows[T any](want, got []T) bool {
	if len(want) == 0 && len(got) == 0 {
		return true
	}
	return reflect.DeepEqual(want, got)
}

func assertOptJSONColumns(t *testing.T, data []byte, rows []optJSONRow) {
	t.Helper()
	fileRows := parquetRows(t, data)
	if len(fileRows) != len(rows) {
		t.Fatalf("file rows %d want %d", len(fileRows), len(rows))
	}
	if len(rows) == 0 {
		f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		if f.NumRows() != 0 {
			t.Fatalf("empty write stored %d rows", f.NumRows())
		}
		return
	}
	for i, r := range fileRows {
		if len(r) != 3 {
			t.Fatalf("row %d has %d values", i, len(r))
		}
		id := r[0]
		if id.IsNull() || id.Int64() != rows[i].ID {
			t.Fatalf("row %d id %v null=%v", i, id.Int64(), id.IsNull())
		}
		dataVal := r[1]
		if dataVal.IsNull() || dataVal.DefinitionLevel() != 0 || !jsonEqual(dataVal.ByteArray(), &rows[i].Data) {
			t.Fatalf("row %d data null=%v def=%d bytes=%s", i, dataVal.IsNull(), dataVal.DefinitionLevel(), dataVal.ByteArray())
		}
		opt := r[2]
		if rows[i].OptData == nil {
			if !opt.IsNull() || opt.DefinitionLevel() != 0 {
				t.Fatalf("row %d opt nil stored null=%v def=%d bytes=%s", i, opt.IsNull(), opt.DefinitionLevel(), opt.ByteArray())
			}
			continue
		}
		if opt.IsNull() || opt.DefinitionLevel() != 1 || !jsonEqual(opt.ByteArray(), rows[i].OptData) {
			t.Fatalf("row %d opt stored null=%v def=%d bytes=%s", i, opt.IsNull(), opt.DefinitionLevel(), opt.ByteArray())
		}
	}
}

func assertValueJSON(t *testing.T, row parquet.Row, col int, present bool, want any) {
	t.Helper()
	v := row[col]
	if !present {
		if !v.IsNull() || v.DefinitionLevel() != 0 {
			t.Fatalf("col %d null=%v def=%d bytes=%s", col, v.IsNull(), v.DefinitionLevel(), v.ByteArray())
		}
		return
	}
	if v.IsNull() || v.DefinitionLevel() != 1 || !jsonEqual(v.ByteArray(), want) {
		t.Fatalf("col %d null=%v def=%d bytes=%s", col, v.IsNull(), v.DefinitionLevel(), v.ByteArray())
	}
}

func jsonEqual(b []byte, want any) bool {
	got := reflect.New(reflect.TypeOf(want))
	if err := json.Unmarshal(b, got.Interface()); err != nil {
		return false
	}
	return reflect.DeepEqual(got.Elem().Interface(), want)
}

func readOptJSON[T any](t *testing.T, method string, data []byte, n int) []T {
	t.Helper()
	if method == "GenericWriter" || method == "GenericReader" {
		return readGeneric[T](t, data, n)
	}
	got, err := parquet.Read[T](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != n {
		t.Fatalf("read %d rows, want %d", len(got), n)
	}
	return got
}

func readGeneric[T any](t *testing.T, data []byte, n int) []T {
	t.Helper()
	r := parquet.NewGenericReader[T](bytes.NewReader(data))
	t.Cleanup(func() { r.Close() })
	if n == 0 {
		var one [1]T
		got, err := r.Read(one[:])
		if got != 0 || (err != nil && err != io.EOF) {
			t.Fatalf("empty read n=%d err=%v", got, err)
		}
		return nil
	}
	out := make([]T, n)
	var read int
	for read < n {
		nn, err := r.Read(out[read:])
		read += nn
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if nn == 0 {
			t.Fatal("short read")
		}
	}
	if read != n {
		t.Fatalf("generic read %d want %d", read, n)
	}
	return out
}

func dumpJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return err.Error()
	}
	return string(b)
}
