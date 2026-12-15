package parquet

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"reflect"
	"runtime/debug"
	"strings"
	"testing"
)

func isInvalidMapShape(err error) bool {
	return err != nil &&
		strings.Contains(err.Error(), "malformed schema") &&
		strings.Contains(err.Error(), "logical type MAP")
}

// TestReadMapShape covers MAP groups mapKeyValue rejects. A single repeated
// field is read as a key, and a second field is read as the value, including
// when those fields are not named key and value. Optional and repeated keys
// stay rejected. Null rows are enough to build the reconstructor. Zero rows
// never reconstruct; one row and many rows do.
func TestReadMapShape(t *testing.T) {
	tests := []struct {
		name      string
		node      Node
		malformed bool
		// empty is the row NewGenericReader[any] and Reader.Read produce for a
		// null row of a valid shape.
		empty any
	}{
		{
			name:      "optional_key_and_value",
			node:      mapNode{Group{"key_value": Repeated(Group{"key": Optional(Int(32)), "value": Int(32)})}},
			malformed: true,
		},
		{
			name:      "optional_key",
			node:      mapNode{Group{"key_value": Repeated(Group{"key": Optional(Int(32))})}},
			malformed: true,
		},
		{
			name:      "repeated_key",
			node:      mapNode{Group{"key_value": Repeated(Group{"key": Repeated(Int(32))})}},
			malformed: true,
		},
		{
			// A single field is the key, whatever it is called.
			name:  "value_only",
			node:  mapNode{Group{"key_value": Repeated(Group{"value": Int(32)})}},
			empty: map[string]any{"m": []any{}},
		},
		{
			// The second field is the value when it is not named value.
			name:  "key_and_extra_field",
			node:  mapNode{Group{"key_value": Repeated(Group{"key": Int(32), "other": Int(32)})}},
			empty: map[string]any{"m": map[string]any{}},
		},
		{
			name:  "valid_map",
			node:  Map(String(), Int(32)),
			empty: map[string]any{"m": map[string]any{}},
		},
		{
			name:  "valid_key_only_map",
			node:  mapNode{Group{"key_value": Repeated(Group{"key": Int(32)})}},
			empty: map[string]any{"m": []any{}},
		},
	}

	// 2 is the small file; 5 is many rows.
	for _, n := range []int{0, 1, 2, 5} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s/rows=%d", test.name, n), func(t *testing.T) {
				defer func() {
					if rec := recover(); rec != nil {
						t.Errorf("panicked: %v\n%s", rec, debug.Stack())
					}
				}()

				root := Group{"m": test.node}
				schema := NewSchema("schema", root)
				f := writeTestFile(t, root, nullRows(schema, n))
				if got := f.NumRows(); got != int64(n) {
					t.Fatalf("OpenFile NumRows = %d, want %d", got, n)
				}
				data := fileBytes(t, f)

				t.Run("ReadRows", func(t *testing.T) {
					assertNullReadRows(t, data, n)
				})
				t.Run("GenericReader", func(t *testing.T) {
					assertGenericMapRead(t, data, n, test.malformed, test.empty)
				})
				t.Run("Reader", func(t *testing.T) {
					assertClassicMapRead(t, data, n, test.malformed, test.empty)
				})
			})
		}
	}
}

// TestReadValidMapEntries checks that a valid MAP and a valid key-only MAP
// still reconstruct entries, not only the null rows covered above.
func TestReadValidMapEntries(t *testing.T) {
	t.Run("map", func(t *testing.T) {
		root := Group{"m": Map(String(), Int(32))}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "key_value", "key")
		value := mustLeaf(t, schema, "m", "key_value", "value")
		one := Row{
			ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			Int32Value(1).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
		}
		many := []Row{
			one,
			{
				ByteArrayValue([]byte("b")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
				ByteArrayValue([]byte("c")).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
				Int32Value(2).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				Int32Value(3).Level(1, value.MaxDefinitionLevel, value.ColumnIndex),
			},
			{
				NullValue().Level(0, 0, key.ColumnIndex),
				NullValue().Level(0, 0, value.ColumnIndex),
			},
		}
		wantMany := []any{
			map[string]any{"m": map[string]any{"a": int32(1)}},
			map[string]any{"m": map[string]any{"b": int32(2), "c": int32(3)}},
			map[string]any{"m": map[string]any{}},
		}
		assertValidMapFile(t, root, []Row{one}, wantMany[:1])
		assertValidMapFile(t, root, many, wantMany)
	})

	t.Run("key_only", func(t *testing.T) {
		root := Group{"m": mapNode{Group{"key_value": Repeated(Group{"key": Int(32)})}}}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "key_value", "key")
		one := Row{Int32Value(1).Level(0, key.MaxDefinitionLevel, key.ColumnIndex)}
		many := []Row{
			one,
			{
				Int32Value(4).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
				Int32Value(5).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
				Int32Value(6).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
			},
			{NullValue().Level(0, 0, key.ColumnIndex)},
		}
		wantMany := []any{
			map[string]any{"m": []any{int32(1)}},
			map[string]any{"m": []any{int32(4), int32(5), int32(6)}},
			map[string]any{"m": []any{}},
		}
		assertValidMapFile(t, root, []Row{one}, wantMany[:1])
		assertValidMapFile(t, root, many, wantMany)
	})
}

func assertValidMapFile(t *testing.T, root Node, rows []Row, want []any) {
	t.Helper()
	defer func() {
		if rec := recover(); rec != nil {
			t.Errorf("panicked: %v\n%s", rec, debug.Stack())
		}
	}()
	f := writeTestFile(t, root, rows)
	if got := f.NumRows(); got != int64(len(want)) {
		t.Fatalf("OpenFile NumRows = %d, want %d", got, len(want))
	}
	data := fileBytes(t, f)
	t.Run(fmt.Sprintf("rows=%d", len(want)), func(t *testing.T) {
		r := NewGenericReader[any](bytes.NewReader(data))
		t.Cleanup(func() { r.Close() })
		buf := make([]any, len(want))
		nn, err := r.Read(buf)
		if nn != len(want) || (err != nil && !errors.Is(err, io.EOF)) || !reflect.DeepEqual(buf[:nn], want) {
			t.Errorf("NewGenericReader[any].Read: n=%d err=%v got %#v, want %#v", nn, err, buf[:nn], want)
		}
		if got := readGenericRows(t, data); !reflect.DeepEqual(got, want) {
			t.Errorf("NewGenericReader[any].Read one row at a time = %#v, want %#v", got, want)
		}
		if got := readClassicRows(t, data); !reflect.DeepEqual(got, want) {
			t.Errorf("Reader.Read = %#v, want %#v", got, want)
		}
		var v any
		if err := f.Schema().Reconstruct(&v, readMapShapeRows(t, data)[0].Clone()); err != nil {
			t.Errorf("Schema.Reconstruct: %v", err)
		} else if !reflect.DeepEqual(v, want[0]) {
			t.Errorf("Schema.Reconstruct = %#v, want %#v", v, want[0])
		}
	})
}

func nullRows(schema *Schema, n int) []Row {
	cols := len(schema.Columns())
	rows := make([]Row, n)
	for i := range rows {
		row := make(Row, cols)
		for c := range row {
			row[c] = NullValue().Level(0, 0, c)
		}
		rows[i] = row
	}
	return rows
}

func assertNullReadRows(t *testing.T, data []byte, n int) {
	t.Helper()
	for _, read := range []struct {
		name string
		fn   func() (int, error, []Row)
	}{
		{"Reader.ReadRows", func() (int, error, []Row) {
			r := NewReader(bytes.NewReader(data))
			t.Cleanup(func() { r.Close() })
			buf := make([]Row, n+1)
			nn, err := r.ReadRows(buf)
			return nn, err, buf[:nn]
		}},
		{"GenericReader.ReadRows", func() (int, error, []Row) {
			r := NewGenericReader[any](bytes.NewReader(data))
			t.Cleanup(func() { r.Close() })
			buf := make([]Row, n+1)
			nn, err := r.ReadRows(buf)
			return nn, err, buf[:nn]
		}},
	} {
		t.Run(read.name, func(t *testing.T) {
			nn, err, rows := read.fn()
			if nn != n || (err != nil && !errors.Is(err, io.EOF)) {
				t.Fatalf("%s: n=%d err=%v, want %d rows", read.name, nn, err, n)
			}
			cols := 0
			if n > 0 {
				f, openErr := OpenFile(bytes.NewReader(data), int64(len(data)))
				if openErr != nil {
					t.Fatal(openErr)
				}
				cols = len(f.Schema().Columns())
			}
			for i, row := range rows {
				if cols > 0 && len(row) != cols {
					t.Errorf("row %d has %d values, want %d", i, len(row), cols)
				}
				for _, v := range row {
					if !v.IsNull() || v.DefinitionLevel() != 0 {
						t.Errorf("row %d value = %v, want a null at definition level 0", i, v)
					}
				}
			}
		})
	}
}

func assertGenericMapRead(t *testing.T, data []byte, n int, malformed bool, empty any) {
	t.Helper()
	r := NewGenericReader[any](bytes.NewReader(data))
	t.Cleanup(func() { r.Close() })
	buf := make([]any, n)
	if n == 0 {
		buf = make([]any, 1)
	}
	nn, err := r.Read(buf)
	if n == 0 {
		if nn != 0 || !errors.Is(err, io.EOF) || isInvalidMapShape(err) {
			t.Fatalf("Read empty file: n=%d err=%v, want EOF", nn, err)
		}
		return
	}
	if malformed {
		if nn != 0 || !isInvalidMapShape(err) {
			t.Fatalf("Read: n=%d err=%v, want no rows and a malformed schema error", nn, err)
		}
		assertEachGenericRowErrors(t, data, n)
		assertReconstructErrors(t, data, n)
		return
	}
	want := repeatEmpty(n, empty)
	if nn != n || (err != nil && !errors.Is(err, io.EOF)) || !reflect.DeepEqual(buf[:nn], want) {
		t.Fatalf("Read: n=%d err=%v got %#v, want %#v", nn, err, buf[:nn], want)
	}
	if got := readGenericRows(t, data); !reflect.DeepEqual(got, want) {
		t.Fatalf("reading one row at a time: got %#v, want %#v", got, want)
	}
}

func assertClassicMapRead(t *testing.T, data []byte, n int, malformed bool, empty any) {
	t.Helper()
	if n == 0 {
		r := NewReader(bytes.NewReader(data))
		t.Cleanup(func() { r.Close() })
		var row any
		err := r.Read(&row)
		if !errors.Is(err, io.EOF) || isInvalidMapShape(err) {
			t.Fatalf("Read empty file: err=%v, want EOF", err)
		}
		return
	}
	if malformed {
		assertEachClassicRowErrors(t, data, n)
		return
	}
	if got := readClassicRows(t, data); !reflect.DeepEqual(got, repeatEmpty(n, empty)) {
		t.Fatalf("Read: got %#v, want %#v", got, repeatEmpty(n, empty))
	}
}

func assertEachGenericRowErrors(t *testing.T, data []byte, n int) {
	t.Helper()
	r := NewGenericReader[any](bytes.NewReader(data))
	t.Cleanup(func() { r.Close() })
	errs := 0
	for {
		buf := make([]any, 1)
		nn, err := r.Read(buf)
		if errors.Is(err, io.EOF) {
			break
		}
		if nn != 0 || !isInvalidMapShape(err) {
			t.Fatalf("row %d: n=%d err=%v, want a malformed schema error", errs, nn, err)
		}
		errs++
		if errs > n {
			t.Fatalf("got more than %d errors", n)
		}
	}
	if errs != n {
		t.Fatalf("errors = %d, want one per row (%d)", errs, n)
	}
}

func assertEachClassicRowErrors(t *testing.T, data []byte, n int) {
	t.Helper()
	r := NewReader(bytes.NewReader(data))
	t.Cleanup(func() { r.Close() })
	errs := 0
	for {
		var row any
		err := r.Read(&row)
		if errors.Is(err, io.EOF) {
			break
		}
		if !isInvalidMapShape(err) {
			t.Fatalf("row %d: err=%v, want a malformed schema error", errs, err)
		}
		errs++
		if errs > n {
			t.Fatalf("got more than %d errors", n)
		}
	}
	if errs != n {
		t.Fatalf("errors = %d, want one per row (%d)", errs, n)
	}
}

func assertReconstructErrors(t *testing.T, data []byte, n int) {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	rows := readMapShapeRows(t, data)
	if len(rows) != n {
		t.Fatalf("ReadRows returned %d rows, want %d", len(rows), n)
	}
	for i, row := range rows {
		var v any
		err := f.Schema().Reconstruct(&v, row.Clone())
		if !isInvalidMapShape(err) {
			t.Errorf("Schema.Reconstruct row %d: %v, want a malformed schema error", i, err)
		}
	}
}

func repeatEmpty(n int, empty any) []any {
	want := make([]any, n)
	for i := range want {
		want[i] = empty
	}
	return want
}

func readGenericRows(t *testing.T, data []byte) []any {
	t.Helper()
	r := NewGenericReader[any](bytes.NewReader(data))
	t.Cleanup(func() { r.Close() })
	var got []any
	buf := make([]any, 1)
	for {
		nn, err := r.Read(buf)
		got = append(got, buf[:nn]...)
		if errors.Is(err, io.EOF) {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		if nn == 0 {
			t.Fatal("Read returned no rows and no error")
		}
	}
}

func readClassicRows(t *testing.T, data []byte) []any {
	t.Helper()
	r := NewReader(bytes.NewReader(data))
	t.Cleanup(func() { r.Close() })
	var got []any
	for {
		var row any
		err := r.Read(&row)
		if errors.Is(err, io.EOF) {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
}

func readMapShapeRows(t *testing.T, data []byte) []Row {
	t.Helper()
	r := NewReader(bytes.NewReader(data))
	t.Cleanup(func() { r.Close() })
	var got []Row
	buf := make([]Row, 8)
	for {
		nn, err := r.ReadRows(buf)
		for _, row := range buf[:nn] {
			got = append(got, row.Clone())
		}
		if errors.Is(err, io.EOF) {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		if nn == 0 {
			t.Fatal("ReadRows returned no rows and no error")
		}
	}
}
