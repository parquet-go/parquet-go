package parquet_test

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// dateMapRow is a map of DATE-tagged time.Time values. The stored value is the
// epoch day, the same encoding as a DATE struct field.
type dateMapRow struct {
	M map[string]time.Time `parquet:"m" parquet-value:",date"`
}

// dateMapInt is the int32 form of the same DATE map. The physical value is the
// day count the caller already computed.
type dateMapInt struct {
	M map[string]int32 `parquet:"m" parquet-value:",date"`
}

type dateFieldRow struct {
	D time.Time `parquet:"d,date"`
}

func TestDateMapDeconstruct(t *testing.T) {
	schema := parquet.SchemaOf(dateMapRow{})
	intSchema := parquet.SchemaOf(dateMapInt{})

	for _, test := range []struct {
		name string
		in   time.Time
		day  int32
	}{
		{"late", time.Date(2025, 3, 15, 23, 59, 59, 999999999, time.UTC), 20162},
		{"zero", time.Time{}, -719162},
		{"pre-1970", time.Date(1960, 1, 1, 0, 0, 0, 0, time.UTC), -3653},
		// Instants before the epoch inside a time.Duration keep the historical
		// truncation toward zero, so 1969-12-31 23:00 is stored as day 0.
		{"pre-1970 non-midnight", time.Date(1969, 12, 31, 23, 0, 0, 0, time.UTC), 0},
		{"epoch", time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC), 0},
		{"max day", time.Unix(int64(math.MaxInt32)*86400, 0).UTC(), math.MaxInt32},
		// Past the int32 day range, writes keep the saturated-duration fallback.
		{"overflow day", time.Unix((int64(math.MaxInt32)+1)*86400, 0).UTC(), 106751},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := schema.Deconstruct(nil, dateMapRow{M: map[string]time.Time{"a": test.in}})
			want := parquet.Row{
				parquet.ByteArrayValue([]byte("a")).Level(0, 1, 0),
				parquet.Int32Value(test.day).Level(0, 1, 1),
			}
			if !got.Equal(want) {
				t.Fatalf("deconstruct:\n got %s\nwant %s", formatDateRow(got), formatDateRow(want))
			}
			// The int32 DATE map is the physical encoding. A time.Time value
			// must produce the same row as that day count.
			asInt := intSchema.Deconstruct(nil, dateMapInt{M: map[string]int32{"a": test.day}})
			if !got.Equal(asInt) {
				t.Fatalf("time.Time row differs from int32 day row:\n time %s\n int  %s", formatDateRow(got), formatDateRow(asInt))
			}

			var out dateMapRow
			if err := schema.Reconstruct(&out, got); err != nil {
				t.Fatal(err)
			}
			wantTime := dateAsStored(t, test.in)
			if gotTime, ok := out.M["a"]; !ok || !gotTime.Equal(wantTime) {
				t.Fatalf("reconstruct = %v, want %v", out.M, wantTime)
			}
		})
	}

	t.Run("empty and nil", func(t *testing.T) {
		want := parquet.Row{
			parquet.NullValue().Level(0, 0, 0),
			parquet.NullValue().Level(0, 0, 1),
		}
		for _, in := range []dateMapRow{{}, {M: map[string]time.Time{}}} {
			got := schema.Deconstruct(nil, in)
			if !got.Equal(want) {
				t.Fatalf("empty deconstruct %v:\n got %s\nwant %s", in.M, formatDateRow(got), formatDateRow(want))
			}
			var out dateMapRow
			if err := schema.Reconstruct(&out, got); err != nil {
				t.Fatal(err)
			}
			if out.M == nil || len(out.M) != 0 {
				t.Fatalf("reconstruct empty = %#v, want empty map", out.M)
			}
		}
		// Nil and empty int32 DATE maps stay null rows, not a zero day.
		for _, in := range []dateMapInt{{}, {M: map[string]int32{}}} {
			got := intSchema.Deconstruct(nil, in)
			if !got.Equal(want) {
				t.Fatalf("int32 empty deconstruct %v:\n got %s\nwant %s", in.M, formatDateRow(got), formatDateRow(want))
			}
		}
	})

	t.Run("two keys", func(t *testing.T) {
		in := dateMapRow{M: map[string]time.Time{
			"a": time.Date(2025, 3, 15, 23, 59, 59, 999999999, time.UTC),
			"b": time.Date(1960, 1, 1, 0, 0, 0, 0, time.UTC),
		}}
		got := schema.Deconstruct(nil, in)
		days := dateMapDays(got)
		slices.Sort(days)
		if !slices.Equal(days, []int32{-3653, 20162}) {
			t.Fatalf("days = %v, want [-3653 20162]; row %s", days, formatDateRow(got))
		}
		var out dateMapRow
		if err := schema.Reconstruct(&out, got); err != nil {
			t.Fatal(err)
		}
		assertDateMap(t, out.M, map[string]time.Time{
			"a": dateAsStored(t, in.M["a"]),
			"b": dateAsStored(t, in.M["b"]),
		})
	})
}

func TestDateMapRoundTrip(t *testing.T) {
	t.Run("untyped", func(t *testing.T) {
		var buf bytes.Buffer
		if err := parquet.Write(&buf, []dateMapRow{{M: map[string]time.Time{"a": time.Date(1970, 1, 2, 0, 0, 0, 0, time.UTC)}}}); err != nil {
			t.Fatal(err)
		}
		rows, err := parquet.Read[any](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}
		m := rows[0].(map[string]any)["m"].(map[string]any)
		if day, ok := m["a"].(int32); !ok || day != 1 {
			t.Fatalf("DATE map value = %#v, want int32(1)", m["a"])
		}
	})

	late := time.Date(2025, 3, 15, 23, 59, 59, 999999999, time.UTC)
	pre := time.Date(1960, 1, 1, 0, 0, 0, 0, time.UTC)
	evening := time.Date(1969, 12, 31, 23, 0, 0, 0, time.UTC)

	rows := []dateMapRow{
		{},
		{M: map[string]time.Time{}},
		{M: map[string]time.Time{"a": late}},
		{M: map[string]time.Time{"a": time.Time{}}},
		{M: map[string]time.Time{"a": pre}},
		{M: map[string]time.Time{"a": evening}},
		{M: map[string]time.Time{"a": time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)}},
		{M: map[string]time.Time{"a": late, "b": pre, "c": time.Time{}}},
	}
	// A longer batch still round-trips one row at a time, so an empty map
	// cannot keep keys from the row before it.
	many := make([]dateMapRow, 0, 24)
	for range 8 {
		many = append(many, rows...)
	}

	wantOne := expectedDateMaps(t, rows)
	wantMany := expectedDateMaps(t, many)

	for _, method := range []string{"Write", "GenericWriter", "Writer", "GenericBuffer"} {
		t.Run(method, func(t *testing.T) {
			t.Run("zero rows", func(t *testing.T) {
				got := roundTripDateMaps(t, method, nil)
				if len(got) != 0 {
					t.Fatalf("read %d rows from an empty write", len(got))
				}
			})
			t.Run("rows", func(t *testing.T) {
				got := roundTripDateMaps(t, method, rows)
				assertDateMapRows(t, got, wantOne)
			})
			t.Run("many rows", func(t *testing.T) {
				got := roundTripDateMaps(t, method, many)
				assertDateMapRows(t, got, wantMany)
			})
		})
	}
}

func TestDateMapBesideOtherColumns(t *testing.T) {
	type row struct {
		N int32                `parquet:"n"`
		M map[string]time.Time `parquet:"m" parquet-value:",date"`
		S string               `parquet:"s"`
	}
	in := []row{{
		N: 7,
		M: map[string]time.Time{"a": time.Date(2025, 3, 15, 23, 59, 59, 999999999, time.UTC)},
		S: "z",
	}, {
		N: 0,
		S: "",
	}}
	wantM := map[string]time.Time{"a": time.Date(2025, 3, 15, 0, 0, 0, 0, time.UTC)}

	check := func(t *testing.T, got []row) {
		t.Helper()
		if len(got) != len(in) {
			t.Fatalf("len = %d, want %d", len(got), len(in))
		}
		if got[0].N != 7 || got[0].S != "z" {
			t.Fatalf("scalar fields = (%d, %q)", got[0].N, got[0].S)
		}
		assertDateMap(t, got[0].M, wantM)
		if got[1].N != 0 || got[1].S != "" {
			t.Fatalf("second scalars = (%d, %q)", got[1].N, got[1].S)
		}
		if got[1].M == nil || len(got[1].M) != 0 {
			t.Fatalf("empty map = %#v", got[1].M)
		}
	}

	var buf bytes.Buffer
	if err := parquet.Write(&buf, in); err != nil {
		t.Fatal(err)
	}
	got, err := parquet.Read[row](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	check(t, got)

	buf.Reset()
	w := parquet.NewWriter(&buf, parquet.SchemaOf(row{}))
	for _, row := range in {
		if err := w.Write(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err = parquet.Read[row](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	check(t, got)

	buf.Reset()
	gw := parquet.NewGenericWriter[any](&buf, parquet.SchemaOf(row{}))
	if _, err := gw.Write([]any{in[0], in[1]}); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	got, err = parquet.Read[row](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	check(t, got)

	// The value column is not column 0. Its stored day is still 20162.
	schema := parquet.SchemaOf(row{})
	leaf, ok := schema.Lookup("m", "key_value", "value")
	if !ok || leaf.ColumnIndex == 0 {
		t.Fatalf("value column index = %d", leaf.ColumnIndex)
	}
	deconstructed := schema.Deconstruct(nil, in[0])
	var day int32
	var found bool
	for _, v := range deconstructed {
		if v.Column() == leaf.ColumnIndex && !v.IsNull() {
			day = v.Int32()
			found = true
		}
	}
	if !found || day != 20162 {
		t.Fatalf("day = %d found=%v, want 20162; row %s", day, found, formatDateRow(deconstructed))
	}
}

func TestDateMapPointerValue(t *testing.T) {
	type row struct {
		M map[string]*time.Time `parquet:"m" parquet-value:",date"`
	}
	late := time.Date(2025, 3, 15, 23, 59, 59, 999999999, time.UTC)
	zero := time.Time{}
	in := row{M: map[string]*time.Time{"late": &late, "zero": &zero, "nil": nil}}
	schema := parquet.SchemaOf(row{})
	values := schema.Deconstruct(nil, in)
	var out row
	if err := schema.Reconstruct(&out, values); err != nil {
		t.Fatal(err)
	}
	nilValue, ok := out.M["nil"]
	if !ok || nilValue != nil {
		t.Fatalf("nil value present=%v value=%v", ok, nilValue)
	}
	zeroValue, ok := out.M["zero"]
	if !ok || zeroValue == nil || !zeroValue.Equal(time.Time{}) {
		t.Fatalf("zero value present=%v value=%v", ok, zeroValue)
	}
	wantLate := time.Date(2025, 3, 15, 0, 0, 0, 0, time.UTC)
	lateValue, ok := out.M["late"]
	if !ok || lateValue == nil || !lateValue.Equal(wantLate) {
		t.Fatalf("late value present=%v value=%v, want %v", ok, lateValue, wantLate)
	}
}

func TestUntaggedTimeMapStaysTimestamp(t *testing.T) {
	type row struct {
		M map[string]time.Time `parquet:"m"`
	}
	when := time.Date(2025, 3, 15, 0, 0, 0, 0, time.UTC)
	got := parquet.SchemaOf(row{}).Deconstruct(nil, row{M: map[string]time.Time{"a": when}})
	if len(got) != 2 || got[1].Kind() != parquet.Int64 || got[1].Int64() != when.UnixNano() {
		t.Fatalf("untagged time map = %s, want unix nanos %d", formatDateRow(got), when.UnixNano())
	}
}

func TestDateMapInt32(t *testing.T) {
	rows := []dateMapInt{
		{},
		{M: map[string]int32{}},
		{M: map[string]int32{"a": 20162}},
		{M: map[string]int32{"a": 0}},
		{M: map[string]int32{"a": -3653}},
		{M: map[string]int32{"a": -719162, "b": 20162}},
	}
	schema := parquet.SchemaOf(dateMapInt{})
	for _, row := range rows {
		got := schema.Deconstruct(nil, row)
		var out dateMapInt
		if err := schema.Reconstruct(&out, got); err != nil {
			t.Fatal(err)
		}
		assertIntMap(t, out.M, row.M)
	}

	for _, method := range []string{"Write", "GenericWriter", "Writer", "GenericBuffer"} {
		t.Run(method, func(t *testing.T) {
			got := roundTripIntMaps(t, method, rows)
			if len(got) != len(rows) {
				t.Fatalf("read %d rows, want %d", len(got), len(rows))
			}
			for i := range rows {
				assertIntMap(t, got[i].M, rows[i].M)
			}
		})
	}
}

// dateAsStored is the time.Time a DATE struct field reads back for in.
func dateAsStored(t *testing.T, in time.Time) time.Time {
	t.Helper()
	var buf bytes.Buffer
	if err := parquet.Write(&buf, []dateFieldRow{{D: in}}); err != nil {
		t.Fatal(err)
	}
	got, err := parquet.Read[dateFieldRow](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("struct read len = %d", len(got))
	}
	return got[0].D
}

func expectedDateMaps(t *testing.T, rows []dateMapRow) []dateMapRow {
	t.Helper()
	out := make([]dateMapRow, len(rows))
	for i, row := range rows {
		if row.M == nil || len(row.M) == 0 {
			out[i].M = map[string]time.Time{}
			continue
		}
		out[i].M = make(map[string]time.Time, len(row.M))
		for k, v := range row.M {
			out[i].M[k] = dateAsStored(t, v)
		}
	}
	return out
}

func roundTripDateMaps(t *testing.T, method string, rows []dateMapRow) []dateMapRow {
	t.Helper()
	switch method {
	case "Write":
		var buf bytes.Buffer
		if err := parquet.Write(&buf, rows); err != nil {
			t.Fatal(err)
		}
		assertDateColumn(t, buf.Bytes())
		return readDateMapFile(t, buf.Bytes())
	case "GenericWriter":
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[any](&buf, parquet.SchemaOf(dateMapRow{}))
		vals := make([]any, len(rows))
		for i := range rows {
			vals[i] = rows[i]
		}
		if len(vals) > 0 {
			if _, err := w.Write(vals); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		assertDateColumn(t, buf.Bytes())
		return readDateMapFile(t, buf.Bytes())
	case "Writer":
		var buf bytes.Buffer
		w := parquet.NewWriter(&buf, parquet.SchemaOf(dateMapRow{}))
		for _, row := range rows {
			if err := w.Write(row); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		assertDateColumn(t, buf.Bytes())
		return readDateMapFile(t, buf.Bytes())
	case "GenericBuffer":
		buf := parquet.NewGenericBuffer[dateMapRow]()
		if len(rows) > 0 {
			if _, err := buf.Write(rows); err != nil {
				t.Fatal(err)
			}
		}
		assertDateNode(t, buf.Schema())
		return readDateMapGroup(t, buf)
	default:
		t.Fatalf("unknown method %s", method)
		return nil
	}
}

func roundTripIntMaps(t *testing.T, method string, rows []dateMapInt) []dateMapInt {
	t.Helper()
	readFile := func(b []byte) []dateMapInt {
		t.Helper()
		got, err := parquet.Read[dateMapInt](bytes.NewReader(b), int64(len(b)))
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	switch method {
	case "Write":
		var buf bytes.Buffer
		if err := parquet.Write(&buf, rows); err != nil {
			t.Fatal(err)
		}
		return readFile(buf.Bytes())
	case "GenericWriter":
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[any](&buf, parquet.SchemaOf(dateMapInt{}))
		vals := make([]any, len(rows))
		for i := range rows {
			vals[i] = rows[i]
		}
		if _, err := w.Write(vals); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return readFile(buf.Bytes())
	case "Writer":
		var buf bytes.Buffer
		w := parquet.NewWriter(&buf, parquet.SchemaOf(dateMapInt{}))
		for _, row := range rows {
			if err := w.Write(row); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return readFile(buf.Bytes())
	case "GenericBuffer":
		buf := parquet.NewGenericBuffer[dateMapInt]()
		if _, err := buf.Write(rows); err != nil {
			t.Fatal(err)
		}
		r := parquet.NewGenericRowGroupReader[dateMapInt](buf)
		defer r.Close()
		return readAll(t, r)
	default:
		t.Fatalf("unknown method %s", method)
		return nil
	}
}

func readDateMapFile(t *testing.T, b []byte) []dateMapRow {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	if f.NumRows() == 0 {
		got, err := parquet.Read[dateMapRow](bytes.NewReader(b), int64(len(b)))
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	// Check the stored days against the rows before typed reconstruction.
	rows := f.RowGroups()[0].Rows()
	defer rows.Close()
	raw := make([]parquet.Row, f.NumRows())
	n, err := rows.ReadRows(raw)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	raw = raw[:n]
	for i, row := range raw {
		for _, v := range row {
			if v.Column() != 1 || v.IsNull() {
				continue
			}
			if v.Kind() != parquet.Int32 {
				t.Fatalf("row %d value kind = %s, want INT32; row %s", i, v.Kind(), formatDateRow(row))
			}
		}
	}
	r := parquet.NewGenericReader[dateMapRow](bytes.NewReader(b))
	defer r.Close()
	return readAll(t, r)
}

func readDateMapGroup(t *testing.T, group parquet.RowGroup) []dateMapRow {
	t.Helper()
	r := parquet.NewGenericRowGroupReader[dateMapRow](group)
	defer r.Close()
	return readAll(t, r)
}

func readAll[T any](t *testing.T, r *parquet.GenericReader[T]) []T {
	t.Helper()
	var out []T
	buf := make([]T, 1)
	for {
		n, err := r.Read(buf)
		out = append(out, buf[:n]...)
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			t.Fatal("read stalled")
		}
	}
}

func assertDateColumn(t *testing.T, b []byte) {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	assertDateNode(t, f.Schema())
}

func assertDateNode(t *testing.T, schema *parquet.Schema) {
	t.Helper()
	leaf, ok := schema.Lookup("m", "key_value", "value")
	if !ok {
		t.Fatalf("missing value column in %s", schema)
	}
	lt := leaf.Node.Type().LogicalType()
	if lt == nil {
		t.Fatal("value column has no logical type")
	}
	if _, ok := lt.Value.(*format.DateType); !ok {
		t.Fatalf("value logical type = %T, want DATE", lt.Value)
	}
}

func assertDateMapRows(t *testing.T, got, want []dateMapRow) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d", len(got), len(want))
	}
	for i := range want {
		assertDateMap(t, got[i].M, want[i].M)
	}
}

func assertDateMap(t *testing.T, got, want map[string]time.Time) {
	t.Helper()
	if got == nil {
		t.Fatal("got nil map, want empty or populated map")
	}
	if len(got) != len(want) {
		t.Fatalf("map len = %d, want %d (%v vs %v)", len(got), len(want), got, want)
	}
	for k, wv := range want {
		gv, ok := got[k]
		if !ok || !gv.Equal(wv) {
			t.Fatalf("key %q = %v, want %v (map %v)", k, gv, wv, got)
		}
	}
}

func assertIntMap(t *testing.T, got, want map[string]int32) {
	t.Helper()
	if len(want) == 0 {
		if got == nil || len(got) != 0 {
			t.Fatalf("got %#v, want empty map", got)
		}
		return
	}
	if len(got) != len(want) {
		t.Fatalf("map len = %d, want %d (%v vs %v)", len(got), len(want), got, want)
	}
	for k, wv := range want {
		if gv, ok := got[k]; !ok || gv != wv {
			t.Fatalf("key %q = %v, want %v (map %v)", k, gv, wv, got)
		}
	}
}

func dateMapDays(row parquet.Row) []int32 {
	var days []int32
	for _, v := range row {
		if v.Column() == 1 && !v.IsNull() {
			days = append(days, v.Int32())
		}
	}
	return days
}

func formatDateRow(row parquet.Row) string {
	var b strings.Builder
	for _, v := range row {
		fmt.Fprintf(&b, "{%s rep=%d def=%d col=%d} ", v, v.RepetitionLevel(), v.DefinitionLevel(), v.Column())
	}
	return b.String()
}
