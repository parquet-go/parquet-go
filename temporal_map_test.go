package parquet_test

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

var (
	temporalLate = time.Date(2025, 3, 15, 23, 59, 59, 999999999, time.UTC)
	temporalPre  = time.Date(1960, 1, 1, 0, 0, 0, 0, time.UTC)
	temporalEve  = time.Date(1969, 12, 31, 23, 0, 0, 0, time.UTC)
)

func TestTimestampMapValueUnit(t *testing.T) {
	cases := []struct {
		name   string
		column func(time.Time) (parquet.Kind, int64, bool)
		want   func(time.Time) int64
	}{
		{"millisecond", millisMapValue, func(ts time.Time) int64 { return ts.UnixMilli() }},
		{"microsecond", microsMapValue, func(ts time.Time) int64 { return ts.UnixMicro() }},
		{"nanosecond", nanosMapValue, func(ts time.Time) int64 { return ts.UnixNano() }},
		{"untagged", untaggedMapValue, func(ts time.Time) int64 { return ts.UnixNano() }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			for _, when := range []time.Time{temporalLate, temporalPre, time.Time{}, time.Unix(0, 0).UTC()} {
				kind, got, null := test.column(when)
				if null || kind != parquet.Int64 || got != test.want(when) {
					t.Fatalf("%s stored kind=%s null=%v %d, want %d", when, kind, null, got, test.want(when))
				}
				skind, sbits, snull := scalarTimestamp(t, test.name, when)
				if skind != kind || sbits != got || snull {
					t.Fatalf("map (%s %d) != scalar (%s %d null=%v)", kind, got, skind, sbits, snull)
				}
			}
		})
	}
}

func TestTimestampMapValueWriters(t *testing.T) {
	type row struct {
		M map[string]time.Time `parquet:"m" parquet-value:",timestamp(millisecond)"`
	}
	one := row{M: map[string]time.Time{"a": temporalLate}}
	many := row{M: map[string]time.Time{"b": temporalLate, "a": temporalPre, "c": time.Time{}}}
	stored := func(ts time.Time) time.Time { return time.UnixMilli(ts.UnixMilli()).UTC() }
	for _, method := range []string{"Write", "GenericWriter", "GenericWriterAny", "Writer", "Buffer", "GenericBuffer", "GenericBufferAny"} {
		t.Run(method, func(t *testing.T) {
			for _, batch := range [][]row{nil, {{}}, {one}, {many}} {
				got := temporalRoundTrip(t, method, batch)
				if len(got) != len(batch) {
					t.Fatalf("len %d want %d", len(got), len(batch))
				}
				for i := range batch {
					assertTimeMap(t, got[i].M, storeTimeMap(batch[i].M, stored))
				}
			}
		})
	}
}

func TestDateMapKeyTyped(t *testing.T) {
	type row struct {
		M map[time.Time]string `parquet:"m" parquet-key:",date"`
	}
	in := row{M: map[time.Time]string{temporalLate: "late", temporalPre: "pre", temporalEve: "eve", time.Time{}: "zero"}}
	for _, method := range []string{"Write", "GenericWriter", "GenericWriterAny", "Writer", "Buffer", "GenericBuffer"} {
		t.Run(method, func(t *testing.T) {
			got := temporalRoundTrip(t, method, []row{{}, {M: map[time.Time]string{}}, in})
			if len(got) != 3 || len(got[0].M) != 0 || len(got[1].M) != 0 {
				t.Fatalf("empty = %#v %#v", got[0].M, got[1].M)
			}
			assertTimeKeyMap(t, got[2].M, map[time.Time]string{
				time.Date(2025, 3, 15, 0, 0, 0, 0, time.UTC): "late",
				temporalPre:           "pre",
				time.Unix(0, 0).UTC(): "eve",
				time.Unix(int64(dayCount(t, time.Time{}))*86400, 0).UTC(): "zero",
			})
		})
	}
	_, day, null := dateMapKey(temporalLate)
	if null || day != 20162 {
		t.Fatalf("day %d null=%v, want 20162", day, null)
	}
	if _, day, _ := dateMapKey(temporalEve); day != 0 {
		t.Fatalf("evening day %d, want 0", day)
	}
	if _, day, _ := dateMapKey(temporalPre); day != -3653 {
		t.Fatalf("1960 day %d, want -3653", day)
	}
}

func TestTimestampMapKeyTyped(t *testing.T) {
	type row struct {
		M map[time.Time]string `parquet:"m" parquet-key:",timestamp(millisecond)"`
	}
	in := row{M: map[time.Time]string{temporalLate: "late", temporalPre: "pre"}}
	want := map[time.Time]string{
		time.UnixMilli(temporalLate.UnixMilli()).UTC(): "late",
		time.UnixMilli(temporalPre.UnixMilli()).UTC():  "pre",
	}
	for _, method := range []string{"Write", "GenericWriterAny", "Writer", "Buffer", "GenericBuffer"} {
		t.Run(method, func(t *testing.T) {
			got := temporalRoundTrip(t, method, []row{in})
			assertTimeKeyMap(t, got[0].M, want)
		})
	}
	_, bits, null := millisMapKey(temporalLate)
	if null || bits != temporalLate.UnixMilli() {
		t.Fatalf("key %d null=%v, want %d", bits, null, temporalLate.UnixMilli())
	}
}

func TestUntypedTemporalMapKeyUnchanged(t *testing.T) {
	type dateRow struct {
		M map[time.Time]string `parquet:"m" parquet-key:",date"`
	}
	type tsRow struct {
		M map[time.Time]string `parquet:"m" parquet-key:",timestamp(millisecond)"`
	}
	dateAny := readAnyOf(t, []dateRow{{M: map[time.Time]string{temporalLate: "late"}}})
	dateMap := dateAny[0].(map[string]any)["m"].(map[string]any)
	if _, ok := dateMap[string(rune(20162))]; !ok || len(dateMap) != 1 {
		t.Fatalf("date any keys = %#v, want rune %q", dateMap, string(rune(20162)))
	}
	tsAny := readAnyOf(t, []tsRow{{M: map[time.Time]string{temporalLate: "late"}}})
	tsMap := tsAny[0].(map[string]any)["m"].(map[string]any)
	if _, ok := tsMap["\uFFFD"]; !ok || len(tsMap) != 1 {
		t.Fatalf("timestamp any keys = %#v", tsMap)
	}
}

func TestOptionalTimestampListElement(t *testing.T) {
	type row struct {
		T []time.Time `parquet:"t,list" parquet-element:",optional,timestamp(millisecond)"`
	}
	stored := time.UnixMilli(temporalLate.UnixMilli()).UTC()
	rows := []row{
		{},
		{T: []time.Time{}},
		{T: nil},
		{T: []time.Time{temporalLate}},
		{T: []time.Time{time.Time{}}},
		{T: []time.Time{temporalLate, time.Time{}, temporalLate}},
	}
	got := temporalRoundTrip(t, "Write", rows)
	if len(got[3].T) != 1 || !got[3].T[0].Equal(stored) {
		t.Fatalf("one = %v", got[3].T)
	}
	if len(got[4].T) != 1 || !got[4].T[0].IsZero() {
		t.Fatalf("zero = %v", got[4].T)
	}
	if len(got[5].T) != 3 || !got[5].T[0].Equal(stored) || !got[5].T[1].IsZero() || !got[5].T[2].Equal(stored) {
		t.Fatalf("mixed = %v", got[5].T)
	}
}

func TestNestedOptionalTimeUnchanged(t *testing.T) {
	type inner struct {
		T time.Time `parquet:"t,optional,timestamp(millisecond)"`
	}
	type row struct {
		P *inner `parquet:"p,optional"`
	}
	when := time.Date(2025, 3, 15, 12, 0, 0, 0, time.UTC)
	in := []row{{P: &inner{T: when}}}
	got := temporalRoundTrip(t, "Write", in)
	if got[0].P == nil || !got[0].P.T.IsZero() {
		t.Fatalf("Write nested optional = %+v, want zero time", got[0].P)
	}
	gotW := temporalRoundTrip(t, "Writer", in)
	if gotW[0].P == nil || !gotW[0].P.T.Equal(time.UnixMilli(when.UnixMilli()).UTC()) {
		t.Fatalf("NewWriter nested optional = %+v", gotW[0].P)
	}
}

// TestOptionalTimeColumnsMatchMain locks the column values main already
// writes. Optional list elements stay present. A time.Time under a pointer
// struct stays null from Write and present from NewWriter.
func TestOptionalTimeColumnsMatchMain(t *testing.T) {
	when := temporalLate
	millis := when.UnixMilli()
	type listRow struct {
		T []time.Time `parquet:"t,list" parquet-element:",optional,timestamp(millisecond)"`
	}
	list := []listRow{
		{},
		{T: []time.Time{}},
		{T: nil},
		{T: []time.Time{when}},
		{T: []time.Time{time.Time{}}},
		{T: []time.Time{when, time.Time{}, when}},
	}
	listWant := [][]physCell{
		{{def: 0, null: true}},
		{{def: 0, null: true}},
		{{def: 0, null: true}},
		{{def: 2, bits: millis}},
		{{def: 1, null: true}},
		{{def: 2, bits: millis}, {rep: 1, def: 1, null: true}, {rep: 1, def: 2, bits: millis}},
	}
	for _, method := range []string{"Write", "GenericWriter", "GenericBuffer", "Writer", "Buffer"} {
		t.Run("list/"+method, func(t *testing.T) {
			assertPhys(t, fileOf(t, method, list), listWant)
		})
	}

	type inner struct {
		T time.Time `parquet:"t,optional,timestamp(millisecond)"`
	}
	type nest struct {
		P *inner `parquet:"p,optional"`
	}
	nested := []nest{{}, {P: &inner{}}, {P: &inner{T: when}}}
	nullWant := [][]physCell{
		{{def: 0, null: true}},
		{{def: 1, null: true}},
		{{def: 1, null: true}},
	}
	presentWant := [][]physCell{
		{{def: 0, null: true}},
		{{def: 1, null: true}},
		{{def: 2, bits: millis}},
	}
	for _, method := range []string{"Write", "GenericWriter", "GenericBuffer"} {
		t.Run("nested/"+method, func(t *testing.T) {
			assertPhys(t, fileOf(t, method, nested), nullWant)
		})
	}
	for _, method := range []string{"Writer", "Buffer"} {
		t.Run("nested/"+method, func(t *testing.T) {
			assertPhys(t, fileOf(t, method, nested), presentWant)
		})
	}
}

type physCell struct {
	rep  int
	def  int
	null bool
	bits int64
}

func assertPhys(t *testing.T, data []byte, want [][]physCell) {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]parquet.Row, f.NumRows())
	r := f.RowGroups()[0].Rows()
	defer r.Close()
	n, err := r.ReadRows(rows)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	rows = rows[:n]
	if len(rows) != len(want) {
		t.Fatalf("rows %d, want %d", len(rows), len(want))
	}
	for i := range want {
		if len(rows[i]) != len(want[i]) {
			t.Fatalf("row %d len %d, want %d", i, len(rows[i]), len(want[i]))
		}
		for j, cell := range want[i] {
			v := rows[i][j]
			if v.Column() != 0 || int(v.RepetitionLevel()) != cell.rep || int(v.DefinitionLevel()) != cell.def || v.IsNull() != cell.null {
				t.Fatalf("row %d col %d = c=%d r=%d d=%d null=%v", i, j, v.Column(), v.RepetitionLevel(), v.DefinitionLevel(), v.IsNull())
			}
			if !cell.null && v.Int64() != cell.bits {
				t.Fatalf("row %d col %d = %d, want %d", i, j, v.Int64(), cell.bits)
			}
		}
	}
}

func TestTemporalMapWorkingBytes(t *testing.T) {
	type plain struct {
		M map[string]int64 `parquet:"m"`
	}
	type untagged struct {
		M map[string]time.Time `parquet:"m"`
	}
	type dateVal struct {
		M map[string]time.Time `parquet:"m" parquet-value:",date"`
	}
	type dateInt struct {
		M map[string]int32 `parquet:"m" parquet-value:",date"`
	}
	type tsKey struct {
		M map[int64]string `parquet:"m" parquet-key:",timestamp(microsecond)"`
	}
	type tsVal struct {
		M map[string]int64 `parquet:"m" parquet-value:",timestamp(millisecond)"`
	}
	type strings struct {
		M map[string]string `parquet:"m"`
	}
	when := time.Date(2025, 3, 15, 1, 2, 3, 4, time.UTC)
	methods := []string{"Write", "GenericWriter", "GenericWriterAny", "Writer", "Buffer", "GenericBuffer"}
	check := func(t *testing.T, files [][]byte) {
		t.Helper()
		for i := 1; i < len(files); i++ {
			if !bytes.Equal(files[0], files[i]) {
				t.Fatalf("writer %d bytes differ (%d vs %d)", i, len(files[i]), len(files[0]))
			}
		}
	}
	t.Run("string", func(t *testing.T) {
		check(t, filesOf(t, methods, []strings{{M: map[string]string{"a": "b"}}}))
	})
	t.Run("int64", func(t *testing.T) {
		check(t, filesOf(t, methods, []plain{{M: map[string]int64{"a": 1114112}}}))
	})
	t.Run("untagged", func(t *testing.T) {
		check(t, filesOf(t, methods, []untagged{{M: map[string]time.Time{"a": when}}}))
		_, bits, null := untaggedMapValue(when)
		if null || bits != when.UnixNano() {
			t.Fatalf("untagged %d null=%v", bits, null)
		}
	})
	t.Run("date time", func(t *testing.T) {
		check(t, filesOf(t, methods, []dateVal{{M: map[string]time.Time{"a": temporalLate}}}))
	})
	t.Run("date int32", func(t *testing.T) {
		check(t, filesOf(t, methods, []dateInt{{M: map[string]int32{"a": 20162}}}))
	})
	t.Run("timestamp int64 key", func(t *testing.T) {
		check(t, filesOf(t, methods, []tsKey{{M: map[int64]string{1114112: "a"}}}))
	})
	t.Run("timestamp int64 value", func(t *testing.T) {
		check(t, filesOf(t, methods, []tsVal{{M: map[string]int64{"a": 1114112}}}))
	})
}

type millisMap struct {
	M map[string]time.Time `parquet:"m" parquet-value:",timestamp(millisecond)"`
}
type microsMap struct {
	M map[string]time.Time `parquet:"m" parquet-value:",timestamp(microsecond)"`
}
type nanosMap struct {
	M map[string]time.Time `parquet:"m" parquet-value:",timestamp(nanosecond)"`
}
type untaggedMap struct {
	M map[string]time.Time `parquet:"m"`
}
type dateKeyMap struct {
	M map[time.Time]string `parquet:"m" parquet-key:",date"`
}
type millisKeyMap struct {
	M map[time.Time]string `parquet:"m" parquet-key:",timestamp(millisecond)"`
}

func millisMapValue(ts time.Time) (parquet.Kind, int64, bool) {
	return timeValue(parquet.SchemaOf(millisMap{}).Deconstruct(nil, millisMap{M: map[string]time.Time{"a": ts}}), 1)
}
func microsMapValue(ts time.Time) (parquet.Kind, int64, bool) {
	return timeValue(parquet.SchemaOf(microsMap{}).Deconstruct(nil, microsMap{M: map[string]time.Time{"a": ts}}), 1)
}
func nanosMapValue(ts time.Time) (parquet.Kind, int64, bool) {
	return timeValue(parquet.SchemaOf(nanosMap{}).Deconstruct(nil, nanosMap{M: map[string]time.Time{"a": ts}}), 1)
}
func untaggedMapValue(ts time.Time) (parquet.Kind, int64, bool) {
	return timeValue(parquet.SchemaOf(untaggedMap{}).Deconstruct(nil, untaggedMap{M: map[string]time.Time{"a": ts}}), 1)
}
func dateMapKey(ts time.Time) (parquet.Kind, int32, bool) {
	kind, bits, null := timeValue(parquet.SchemaOf(dateKeyMap{}).Deconstruct(nil, dateKeyMap{M: map[time.Time]string{ts: "v"}}), 0)
	return kind, int32(bits), null
}
func millisMapKey(ts time.Time) (parquet.Kind, int64, bool) {
	return timeValue(parquet.SchemaOf(millisKeyMap{}).Deconstruct(nil, millisKeyMap{M: map[time.Time]string{ts: "v"}}), 0)
}

func timeValue(row parquet.Row, column int) (parquet.Kind, int64, bool) {
	for _, v := range row {
		if int(v.Column()) != column {
			continue
		}
		if v.IsNull() {
			return v.Kind(), 0, true
		}
		if v.Kind() == parquet.Int32 {
			return v.Kind(), int64(v.Int32()), false
		}
		return v.Kind(), v.Int64(), false
	}
	return 0, 0, true
}

type scalarMillis struct {
	V time.Time `parquet:"v,timestamp(millisecond)"`
}
type scalarMicros struct {
	V time.Time `parquet:"v,timestamp(microsecond)"`
}
type scalarNanos struct {
	V time.Time `parquet:"v,timestamp(nanosecond)"`
}
type scalarPlainTime struct {
	V time.Time `parquet:"v"`
}

func scalarTimestamp(t *testing.T, unit string, ts time.Time) (parquet.Kind, int64, bool) {
	t.Helper()
	var row parquet.Row
	switch unit {
	case "millisecond":
		row = parquet.SchemaOf(scalarMillis{}).Deconstruct(nil, scalarMillis{V: ts})
	case "microsecond":
		row = parquet.SchemaOf(scalarMicros{}).Deconstruct(nil, scalarMicros{V: ts})
	case "nanosecond":
		row = parquet.SchemaOf(scalarNanos{}).Deconstruct(nil, scalarNanos{V: ts})
	default:
		row = parquet.SchemaOf(scalarPlainTime{}).Deconstruct(nil, scalarPlainTime{V: ts})
	}
	return timeValue(row, 0)
}

func dayCount(t *testing.T, ts time.Time) int32 {
	t.Helper()
	_, day, null := dateMapKey(ts)
	if null {
		t.Fatal("null day")
	}
	return day
}

func storeTimeMap(in map[string]time.Time, store func(time.Time) time.Time) map[string]time.Time {
	out := make(map[string]time.Time, len(in))
	for k, v := range in {
		out[k] = store(v)
	}
	return out
}

func assertTimeMap(t *testing.T, got, want map[string]time.Time) {
	t.Helper()
	if got == nil {
		t.Fatal("nil map")
	}
	if len(got) != len(want) {
		t.Fatalf("len %d want %d (%v vs %v)", len(got), len(want), got, want)
	}
	for k, wv := range want {
		gv, ok := got[k]
		if !ok || !gv.Equal(wv) {
			t.Fatalf("key %q = %v, want %v", k, gv, wv)
		}
	}
}

func assertTimeKeyMap(t *testing.T, got, want map[time.Time]string) {
	t.Helper()
	if got == nil {
		t.Fatal("nil map")
	}
	if len(got) != len(want) {
		t.Fatalf("len %d want %d (%v vs %v)", len(got), len(want), got, want)
	}
	for k, wv := range want {
		found := false
		for gk, gv := range got {
			if gk.Equal(k) && gv == wv {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing %v=%q in %v", k, wv, got)
		}
	}
}

func temporalRoundTrip[T any](t *testing.T, method string, rows []T) []T {
	t.Helper()
	switch method {
	case "GenericBuffer":
		b := parquet.NewGenericBuffer[T]()
		if len(rows) > 0 {
			if _, err := b.Write(rows); err != nil {
				t.Fatal(err)
			}
		}
		r := parquet.NewGenericRowGroupReader[T](b)
		defer r.Close()
		return readAll(t, r)
	case "GenericBufferAny":
		var zero T
		b := parquet.NewGenericBuffer[any](parquet.SchemaOf(zero))
		vals := make([]any, len(rows))
		for i := range rows {
			vals[i] = rows[i]
		}
		if len(vals) > 0 {
			if _, err := b.Write(vals); err != nil {
				t.Fatal(err)
			}
		}
		r := parquet.NewGenericRowGroupReader[T](b)
		defer r.Close()
		return readAll(t, r)
	case "Buffer":
		var zero T
		b := parquet.NewBuffer(parquet.SchemaOf(zero))
		for _, row := range rows {
			if err := b.Write(row); err != nil {
				t.Fatal(err)
			}
		}
		r := parquet.NewGenericRowGroupReader[T](b)
		defer r.Close()
		return readAll(t, r)
	default:
		f := fileOf(t, method, rows)
		got, err := parquet.Read[T](bytes.NewReader(f), int64(len(f)))
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
}

func readAnyOf[T any](t *testing.T, rows []T) []any {
	t.Helper()
	f := fileOf(t, "Write", rows)
	got, err := parquet.Read[any](bytes.NewReader(f), int64(len(f)))
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func fileOf[T any](t *testing.T, method string, rows []T) []byte {
	t.Helper()
	var zero T
	schema := parquet.SchemaOf(zero)
	var buf bytes.Buffer
	switch method {
	case "Write":
		if err := parquet.Write(&buf, rows); err != nil {
			t.Fatal(err)
		}
	case "GenericWriter":
		w := parquet.NewGenericWriter[T](&buf)
		if len(rows) > 0 {
			if _, err := w.Write(rows); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	case "GenericWriterAny":
		w := parquet.NewGenericWriter[any](&buf, schema)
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
	case "Writer":
		w := parquet.NewWriter(&buf, schema)
		for _, row := range rows {
			if err := w.Write(row); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	case "Buffer":
		b := parquet.NewBuffer(schema)
		for _, row := range rows {
			if err := b.Write(row); err != nil {
				t.Fatal(err)
			}
		}
		w := parquet.NewWriter(&buf, schema)
		if _, err := w.WriteRowGroup(b); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	case "GenericBuffer":
		b := parquet.NewGenericBuffer[T]()
		if len(rows) > 0 {
			if _, err := b.Write(rows); err != nil {
				t.Fatal(err)
			}
		}
		w := parquet.NewGenericWriter[T](&buf)
		if _, err := w.WriteRowGroup(b); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("method %s", method)
	}
	return buf.Bytes()
}

func filesOf[T any](t *testing.T, methods []string, rows []T) [][]byte {
	t.Helper()
	out := make([][]byte, len(methods))
	for i, method := range methods {
		out[i] = fileOf(t, method, rows)
	}
	return out
}
