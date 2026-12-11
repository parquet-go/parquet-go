package parquet_test

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

func TestOptionalTimeMatchesNewWriter(t *testing.T) {
	when := time.Date(2025, 3, 15, 12, 0, 0, 123000000, time.UTC)
	stored := time.UnixMilli(when.UnixMilli()).UTC()

	t.Run("pointer struct", func(t *testing.T) {
		type inner struct {
			T time.Time `parquet:"t,optional,timestamp(millisecond)"`
		}
		type row struct {
			P *inner `parquet:"p,optional"`
		}
		rows := []row{
			{},
			{P: &inner{}},
			{P: &inner{T: when}},
			{P: &inner{T: when}},
		}
		rows = append(rows, rows...)
		assertMatchesWriter(t, rows, func(got row) time.Time {
			if got.P == nil {
				return time.Time{}
			}
			return got.P.T
		}, []time.Time{{}, {}, stored, stored, {}, {}, stored, stored})
	})

	t.Run("slice of struct", func(t *testing.T) {
		type inner struct {
			T time.Time `parquet:"t,optional,timestamp(millisecond)"`
		}
		type row struct {
			S []inner `parquet:"s,list"`
		}
		rows := []row{
			{},
			{S: []inner{}},
			{S: []inner{{}}},
			{S: []inner{{T: when}}},
			{S: []inner{{T: when}, {}, {T: when}}},
		}
		assertMatchesWriter(t, rows, func(got row) time.Time {
			if len(got.S) == 0 {
				return time.Time{}
			}
			return got.S[0].T
		}, []time.Time{{}, {}, {}, stored, stored})
	})

	t.Run("slice of pointer struct", func(t *testing.T) {
		type inner struct {
			T time.Time `parquet:"t,optional,timestamp(millisecond)"`
		}
		type row struct {
			S []*inner `parquet:"s,list"`
		}
		rows := []row{
			{},
			{S: []*inner{}},
			{S: []*inner{nil}},
			{S: []*inner{{}}},
			{S: []*inner{{T: when}}},
			{S: []*inner{{T: when}, nil, {}}},
		}
		got := writtenBy[row](t, "Write", rows)
		if len(got) != len(rows) || len(got[4].S) != 1 || !got[4].S[0].T.Equal(stored) {
			t.Fatalf("slice pointer = %#v", got)
		}
		if got[5].S[0] == nil || !got[5].S[0].T.Equal(stored) || got[5].S[1] != nil || got[5].S[2] == nil || !got[5].S[2].T.IsZero() {
			t.Fatalf("mixed = %#v", got[5].S)
		}
		assertRowsEqualWriter(t, rows)
	})

	t.Run("map of struct", func(t *testing.T) {
		type inner struct {
			T time.Time `parquet:"t,optional,timestamp(millisecond)"`
		}
		type row struct {
			M map[string]inner `parquet:"m"`
		}
		rows := []row{
			{},
			{M: map[string]inner{}},
			{M: map[string]inner{"a": {}}},
			{M: map[string]inner{"a": {T: when}}},
			{M: map[string]inner{"a": {T: when}, "b": {}}},
		}
		got := writtenBy(t, "Write", rows)
		if !got[3].M["a"].T.Equal(stored) {
			t.Fatalf("map struct = %+v", got[3].M)
		}
		if !got[4].M["a"].T.Equal(stored) || !got[4].M["b"].T.IsZero() || len(got[4].M) != 2 {
			t.Fatalf("mixed map = %+v", got[4].M)
		}
		assertRowsEqualWriter(t, rows[:4])
	})

	t.Run("optional group", func(t *testing.T) {
		type inner struct {
			T time.Time `parquet:"t,optional,timestamp(millisecond)"`
		}
		type row struct {
			G inner `parquet:"g,optional"`
		}
		rows := []row{{}, {G: inner{}}, {G: inner{T: when}}}
		got := writtenBy(t, "Write", rows)
		if !got[2].G.T.Equal(stored) {
			t.Fatalf("group = %+v", got[2].G)
		}
		// An empty optional group already differs by one definition level
		// between the two writers. The present time is the behavior under test.
		assertRowsEqualWriter(t, rows[2:])
	})

	t.Run("optional map value", func(t *testing.T) {
		type row struct {
			M map[string]time.Time `parquet:"m" parquet-value:",optional,timestamp(millisecond)"`
		}
		rows := []row{
			{},
			{M: map[string]time.Time{}},
			{M: map[string]time.Time{"a": time.Time{}}},
			{M: map[string]time.Time{"a": when}},
		}
		got := writtenBy(t, "Write", rows)
		if len(got[3].M) != 1 || !got[3].M["a"].Equal(stored) {
			t.Fatalf("map value = %+v", got[3].M)
		}
		assertRowsEqualWriter(t, rows)
	})

	t.Run("optional list element", func(t *testing.T) {
		type row struct {
			T []time.Time `parquet:"t,list" parquet-element:",optional,timestamp(millisecond)"`
		}
		rows := []row{
			{},
			{T: nil},
			{T: []time.Time{}},
			{T: []time.Time{when}},
			{T: []time.Time{time.Time{}}},
			{T: []time.Time{when, time.Time{}, when}},
		}
		got := writtenBy(t, "Write", rows)
		if len(got[3].T) != 1 || !got[3].T[0].Equal(stored) {
			t.Fatalf("list = %v", got[3].T)
		}
		if len(got[5].T) != 3 || !got[5].T[0].Equal(stored) || !got[5].T[1].IsZero() || !got[5].T[2].Equal(stored) {
			t.Fatalf("mixed list = %v", got[5].T)
		}
		assertRowsEqualWriter(t, rows)
	})
}

func TestPointerTimeStillMatchesWriter(t *testing.T) {
	type row struct {
		T *time.Time `parquet:"t,timestamp(millisecond)"`
	}
	when := time.Date(2025, 3, 15, 12, 0, 0, 0, time.UTC)
	zero := time.Time{}
	rows := []row{{}, {T: &zero}, {T: &when}}
	got := writtenBy(t, "Write", rows)
	if got[0].T != nil || got[1].T == nil || !got[1].T.IsZero() {
		t.Fatalf("pointer = %v %v", got[0].T, got[1].T)
	}
	if got[2].T == nil || !got[2].T.Equal(when) {
		t.Fatalf("present = %v", got[2].T)
	}
	assertRowsEqualWriter(t, rows)
}

func assertMatchesWriter[T any](t *testing.T, rows []T, timeOf func(T) time.Time, want []time.Time) {
	t.Helper()
	got := writtenBy(t, "Write", rows)
	if len(got) != len(want) {
		t.Fatalf("len %d", len(got))
	}
	for i := range want {
		if !timeOf(got[i]).Equal(want[i]) {
			t.Fatalf("row %d = %v, want %v", i, timeOf(got[i]), want[i])
		}
	}
	assertRowsEqualWriter(t, rows)
}

func assertRowsEqualWriter[T any](t *testing.T, rows []T) {
	t.Helper()
	oracle := parquetRows(t, fileBy(t, "Writer", rows))
	for _, method := range []string{"Write", "GenericWriter", "GenericBuffer"} {
		got := parquetRows(t, fileBy(t, method, rows))
		if len(got) != len(oracle) {
			t.Fatalf("%s rows %d want %d", method, len(got), len(oracle))
		}
		for i := range oracle {
			if !rowsEqualish(got[i], oracle[i]) {
				t.Fatalf("%s row %d\n got %s\nwant %s", method, i, describeRow(got[i]), describeRow(oracle[i]))
			}
		}
	}
}

func describeRow(row parquet.Row) string {
	var b strings.Builder
	for _, v := range row {
		fmt.Fprintf(&b, "{%s c=%d r=%d d=%d null=%v} ", v, v.Column(), v.RepetitionLevel(), v.DefinitionLevel(), v.IsNull())
	}
	return b.String()
}

func rowsEqualish(a, b parquet.Row) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Column() != b[i].Column() || a[i].RepetitionLevel() != b[i].RepetitionLevel() || a[i].DefinitionLevel() != b[i].DefinitionLevel() || a[i].IsNull() != b[i].IsNull() {
			return false
		}
		if a[i].IsNull() {
			continue
		}
		if a[i].Kind() != b[i].Kind() {
			return false
		}
		switch a[i].Kind() {
		case parquet.Int64:
			if a[i].Int64() != b[i].Int64() {
				return false
			}
		case parquet.Int32:
			if a[i].Int32() != b[i].Int32() {
				return false
			}
		case parquet.ByteArray:
			if !slices.Equal(a[i].ByteArray(), b[i].ByteArray()) {
				return false
			}
		default:
			if a[i].String() != b[i].String() {
				return false
			}
		}
	}
	return true
}

func writtenBy[T any](t *testing.T, method string, rows []T) []T {
	t.Helper()
	data := fileBy(t, method, rows)
	got, err := parquet.Read[T](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func fileBy[T any](t *testing.T, method string, rows []T) []byte {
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

func parquetRows(t *testing.T, data []byte) []parquet.Row {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if f.NumRows() == 0 {
		return nil
	}
	r := f.RowGroups()[0].Rows()
	defer r.Close()
	out := make([]parquet.Row, f.NumRows())
	n, err := r.ReadRows(out)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	return out[:n]
}
