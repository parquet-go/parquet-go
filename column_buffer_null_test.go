package parquet_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestNullColumnBuffer(t *testing.T) {
	// Create a null type
	nullType := parquet.NullType

	// Create a column buffer
	columnIndex := 0
	buffer := nullType.NewColumnBuffer(columnIndex, 0)

	// Test Type
	if buffer.Type() != nullType {
		t.Errorf("Type() = %v, want %v", buffer.Type(), nullType)
	}

	// Test Column
	if buffer.Column() != columnIndex {
		t.Errorf("Column() = %d, want %d", buffer.Column(), columnIndex)
	}

	// Test Dictionary
	if buffer.Dictionary() != nil {
		t.Errorf("Dictionary() = %v, want nil", buffer.Dictionary())
	}

	// Test initial Len
	if buffer.Len() != 0 {
		t.Errorf("Len() = %d, want 0", buffer.Len())
	}

	// Test initial Cap
	if buffer.Cap() != 0 {
		t.Errorf("Cap() = %d, want 0", buffer.Cap())
	}

	// Test Size
	if buffer.Size() != 0 {
		t.Errorf("Size() = %d, want 0", buffer.Size())
	}

	// Test WriteValues
	values := make([]parquet.Value, 5)
	for i := range values {
		values[i] = parquet.NullValue()
	}
	n, err := buffer.WriteValues(values)
	if err != nil {
		t.Fatalf("WriteValues() error = %v", err)
	}
	if n != 5 {
		t.Errorf("WriteValues() = %d, want 5", n)
	}

	// Test Len after WriteValues
	if buffer.Len() != 5 {
		t.Errorf("Len() after WriteValues = %d, want 5", buffer.Len())
	}

	// Test Clone
	cloned := buffer.Clone()
	if cloned.Type() != nullType {
		t.Errorf("Clone().Type() = %v, want %v", cloned.Type(), nullType)
	}
	if cloned.Len() != buffer.Len() {
		t.Errorf("Clone().Len() = %d, want %d", cloned.Len(), buffer.Len())
	}

	// Test Reset
	buffer.Reset()
	if buffer.Len() != 0 {
		t.Errorf("Len() after Reset = %d, want 0", buffer.Len())
	}

	// Write some values to test Page and Pages
	values2 := make([]parquet.Value, 3)
	for i := range values2 {
		values2[i] = parquet.NullValue()
	}
	buffer.WriteValues(values2)

	// Test Page
	page := buffer.Page()
	if page.Type() != nullType {
		t.Errorf("Page().Type() = %v, want %v", page.Type(), nullType)
	}
	if page.NumValues() != 3 {
		t.Errorf("Page().NumValues() = %d, want 3", page.NumValues())
	}

	// Test Pages
	pages := buffer.Pages()
	page2, err := pages.ReadPage()
	if err != nil {
		t.Fatalf("Pages().ReadPage() error = %v", err)
	}
	if page2.Type() != nullType {
		t.Errorf("Pages().ReadPage().Type() = %v, want %v", page2.Type(), nullType)
	}
}

func TestNullColumnBufferReadValuesAt(t *testing.T) {
	nullType := parquet.NullType
	buffer := nullType.NewColumnBuffer(0, 0)

	// Write some values
	values := make([]parquet.Value, 3)
	for i := range values {
		values[i] = parquet.NullValue()
	}
	buffer.WriteValues(values)

	// Read them back
	readValues := make([]parquet.Value, 3)
	n, err := buffer.ReadValuesAt(readValues, 0)
	if err != nil {
		t.Fatalf("ReadValuesAt() error = %v", err)
	}
	if n != 3 {
		t.Errorf("ReadValuesAt() = %d, want 3", n)
	}

	// Check all values are null
	for i := range readValues {
		if !readValues[i].IsNull() {
			t.Errorf("readValues[%d].IsNull() = false, want true", i)
		}
	}

	// Test reading beyond bounds
	readValues2 := make([]parquet.Value, 1)
	_, err = buffer.ReadValuesAt(readValues2, 3)
	if err == nil {
		t.Error("ReadValuesAt() at offset 3 should return error, got nil")
	}

	// Test reading with offset
	readValues3 := make([]parquet.Value, 2)
	n, err = buffer.ReadValuesAt(readValues3, 1)
	if err != nil {
		t.Fatalf("ReadValuesAt() with offset 1 error = %v", err)
	}
	if n != 2 {
		t.Errorf("ReadValuesAt() with offset 1 = %d, want 2", n)
	}
}

func TestNullColumnBufferLessAndSwap(t *testing.T) {
	nullType := parquet.NullType
	buffer := nullType.NewColumnBuffer(0, 0)

	// Write some values
	values := make([]parquet.Value, 3)
	for i := range values {
		values[i] = parquet.NullValue()
	}
	buffer.WriteValues(values)

	// Test Less - all nulls are equal
	if buffer.Less(0, 1) {
		t.Error("Less(0, 1) = true, want false")
	}
	if buffer.Less(1, 0) {
		t.Error("Less(1, 0) = true, want false")
	}

	// Test Swap - should not panic
	buffer.Swap(0, 2)
	// No way to verify swap worked since all values are null, but it shouldn't panic
}

func TestNullColumnBufferMissingIndexes(t *testing.T) {
	for _, n := range []int{0, 1, 8} {
		t.Run(fmt.Sprintf("values=%d", n), func(t *testing.T) {
			buffer := parquet.NullType.NewColumnBuffer(0, 0)
			if n > 0 {
				values := make([]parquet.Value, n)
				for i := range values {
					values[i] = parquet.NullValue()
				}
				if _, err := buffer.WriteValues(values); err != nil {
					t.Fatal(err)
				}
			}

			index, err := buffer.ColumnIndex()
			if index != nil || !errors.Is(err, parquet.ErrMissingColumnIndex) {
				t.Fatalf("ColumnIndex returned %v, %v; want nil, ErrMissingColumnIndex", index, err)
			}
			offsetIndex, err := buffer.OffsetIndex()
			if offsetIndex != nil || !errors.Is(err, parquet.ErrMissingOffsetIndex) {
				t.Fatalf("OffsetIndex returned %v, %v; want nil, ErrMissingOffsetIndex", offsetIndex, err)
			}

			if n == 0 {
				return
			}
			got := make([]parquet.Value, n)
			read, err := buffer.ReadValuesAt(got, 0)
			if err != nil && err != io.EOF {
				t.Fatal(err)
			}
			if read != n {
				t.Fatalf("ReadValuesAt read %d values, want %d", read, n)
			}
			for i, value := range got {
				if !value.IsNull() {
					t.Fatalf("value %d is not null", i)
				}
			}
		})
	}
}

func TestGenericBufferNullMissingIndexes(t *testing.T) {
	schema := parquet.NewSchema("record", parquet.Group{
		"n": parquet.Leaf(parquet.NullType),
		"o": parquet.Optional(parquet.Leaf(parquet.NullType)),
		"v": parquet.Int(64),
	})

	for _, n := range []int{0, 1, 8} {
		t.Run(fmt.Sprintf("rows=%d", n), func(t *testing.T) {
			buf := parquet.NewGenericBuffer[map[string]any](schema)
			rows := make([]map[string]any, n)
			for i := range rows {
				rows[i] = map[string]any{"n": nil, "o": nil, "v": int64(i + 1)}
			}
			if n > 0 {
				if _, err := buf.Write(rows); err != nil {
					t.Fatal(err)
				}
			}

			groups := []parquet.RowGroup{buf, parquet.MultiRowGroup(buf, buf)}
			for _, group := range groups {
				for i, chunk := range group.ColumnChunks()[:2] {
					index, err := chunk.ColumnIndex()
					if index != nil || !errors.Is(err, parquet.ErrMissingColumnIndex) {
						t.Fatalf("%T column %d: ColumnIndex returned %v, %v; want nil, ErrMissingColumnIndex", group, i, index, err)
					}
					offsetIndex, err := chunk.OffsetIndex()
					if offsetIndex != nil || !errors.Is(err, parquet.ErrMissingOffsetIndex) {
						t.Fatalf("%T column %d: OffsetIndex returned %v, %v; want nil, ErrMissingOffsetIndex", group, i, offsetIndex, err)
					}
				}
			}
		})
	}
}

func TestGenericBufferOptionalNullReadWrite(t *testing.T) {
	schema := parquet.NewSchema("record", parquet.Group{
		"o": parquet.Optional(parquet.Leaf(parquet.NullType)),
		"v": parquet.Int(64),
	})

	for _, n := range []int{0, 1, 8} {
		t.Run(fmt.Sprintf("rows=%d", n), func(t *testing.T) {
			buf := parquet.NewGenericBuffer[map[string]any](schema)
			rows := make([]map[string]any, n)
			for i := range rows {
				rows[i] = map[string]any{"o": nil, "v": int64(i + 1)}
			}
			if n > 0 {
				if _, err := buf.Write(rows); err != nil {
					t.Fatal(err)
				}
			}
			if buf.NumRows() != int64(n) {
				t.Fatalf("NumRows = %d, want %d", buf.NumRows(), n)
			}

			for _, group := range []parquet.RowGroup{buf, parquet.MultiRowGroup(buf, buf)} {
				index, err := group.ColumnChunks()[0].ColumnIndex()
				if index != nil || !errors.Is(err, parquet.ErrMissingColumnIndex) {
					t.Fatalf("%T: ColumnIndex returned %v, %v; want nil, ErrMissingColumnIndex", group, index, err)
				}
				offsetIndex, err := group.ColumnChunks()[0].OffsetIndex()
				if offsetIndex != nil || !errors.Is(err, parquet.ErrMissingOffsetIndex) {
					t.Fatalf("%T: OffsetIndex returned %v, %v; want nil, ErrMissingOffsetIndex", group, offsetIndex, err)
				}
			}

			if n == 0 {
				if got := readRowGroupRows(t, buf); len(got) != 0 {
					t.Fatalf("empty buffer read %d rows, want 0", len(got))
				}
				return
			}

			merged, err := parquet.MergeRowGroups([]parquet.RowGroup{buf, buf})
			if err != nil {
				t.Fatal(err)
			}
			got := readRowGroupRows(t, merged)
			if len(got) != 2*n {
				t.Fatalf("merged %d rows, want %d", len(got), 2*n)
			}
			for i, row := range got {
				want := int64((i % n) + 1)
				if row[1].Int64() != want {
					t.Fatalf("merged row %d v=%d, want %d", i, row[1].Int64(), want)
				}
				if !row[0].IsNull() {
					t.Fatalf("merged row %d optional null = %v", i, row[0])
				}
			}

			var output bytes.Buffer
			writer := parquet.NewGenericWriter[map[string]any](&output, schema)
			if _, err := writer.Write(rows); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			file, err := parquet.OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()))
			if err != nil {
				t.Fatal(err)
			}
			fileRows := readRowGroupRows(t, file.RowGroups()[0])
			if len(fileRows) != n {
				t.Fatalf("file read %d rows, want %d", len(fileRows), n)
			}
			for i, row := range fileRows {
				if row[1].Int64() != int64(i+1) {
					t.Fatalf("file row %d v=%d, want %d", i, row[1].Int64(), i+1)
				}
			}
		})
	}
}

func TestNullColumnBufferStartsEmpty(t *testing.T) {
	for _, hint := range []int{0, 1, 16384} {
		t.Run(fmt.Sprintf("hint=%d", hint), func(t *testing.T) {
			buffer := parquet.NullType.NewColumnBuffer(0, hint)
			if buffer.Len() != 0 {
				t.Fatalf("Len() = %d, want 0", buffer.Len())
			}
			if buffer.Cap() != 0 {
				t.Fatalf("Cap() = %d, want 0", buffer.Cap())
			}

			if n, err := buffer.WriteValues(nil); err != nil || n != 0 {
				t.Fatalf("WriteValues(nil) = %d, %v; want 0, nil", n, err)
			}
			if buffer.Len() != 0 {
				t.Fatalf("Len() after writing zero values = %d, want 0", buffer.Len())
			}

			for _, n := range []int{1, 8} {
				values := make([]parquet.Value, n)
				for i := range values {
					values[i] = parquet.NullValue()
				}
				wrote, err := buffer.WriteValues(values)
				if err != nil {
					t.Fatal(err)
				}
				if wrote != n {
					t.Fatalf("WriteValues wrote %d, want %d", wrote, n)
				}
			}
			if buffer.Len() != 9 {
				t.Fatalf("Len() after writes = %d, want 9", buffer.Len())
			}
			if buffer.Cap() != buffer.Len() {
				t.Fatalf("Cap() = %d, want %d", buffer.Cap(), buffer.Len())
			}

			cloned := buffer.Clone()
			if cloned.Len() != buffer.Len() {
				t.Fatalf("Clone().Len() = %d, want %d", cloned.Len(), buffer.Len())
			}

			got := make([]parquet.Value, buffer.Len())
			read, err := buffer.ReadValuesAt(got, 0)
			if err != nil && err != io.EOF {
				t.Fatal(err)
			}
			if read != buffer.Len() {
				t.Fatalf("ReadValuesAt read %d, want %d", read, buffer.Len())
			}

			buffer.Reset()
			if buffer.Len() != 0 {
				t.Fatalf("Len() after Reset = %d, want 0", buffer.Len())
			}
			if buffer.Cap() != 0 {
				t.Fatalf("Cap() after Reset = %d, want 0", buffer.Cap())
			}
			if cloned.Len() != 9 {
				t.Fatalf("Clone().Len() after original Reset = %d, want 9", cloned.Len())
			}
		})
	}
}

func TestRequiredNullColumnBufferRows(t *testing.T) {
	schemas := []struct {
		name   string
		schema *parquet.Schema
		nullAt int
	}{
		{
			name: "null-first",
			schema: parquet.NewSchema("record", parquet.Group{
				"n": parquet.Leaf(parquet.NullType),
				"v": parquet.Int(64),
			}),
			nullAt: 0,
		},
		{
			name: "null-second",
			schema: parquet.NewSchema("record", parquet.Group{
				"a": parquet.Int(64),
				"n": parquet.Leaf(parquet.NullType),
			}),
			nullAt: 1,
		},
	}

	for _, schema := range schemas {
		for _, n := range []int{0, 1, 8} {
			t.Run(fmt.Sprintf("%s/rows=%d", schema.name, n), func(t *testing.T) {
				rows := make([]map[string]any, n)
				for i := range rows {
					if schema.nullAt == 0 {
						rows[i] = map[string]any{"n": nil, "v": int64(i + 1)}
					} else {
						rows[i] = map[string]any{"a": int64(i + 1), "n": nil}
					}
				}

				generic := parquet.NewGenericBuffer[map[string]any](schema.schema)
				plain := parquet.NewBuffer(schema.schema)
				assertEmptyRequiredNullBuffer(t, generic, schema.nullAt)
				assertEmptyRequiredNullBuffer(t, plain, schema.nullAt)

				if n > 0 {
					if _, err := generic.Write(rows); err != nil {
						t.Fatal(err)
					}
					for _, row := range rows {
						if err := plain.Write(row); err != nil {
							t.Fatal(err)
						}
					}
				} else if _, err := generic.Write(nil); err != nil {
					t.Fatal(err)
				}

				assertRequiredNullBufferRows(t, generic, schema.nullAt, n)
				assertRequiredNullBufferRows(t, plain, schema.nullAt, n)

				copied := parquet.NewGenericBuffer[map[string]any](schema.schema)
				written, err := copied.WriteRowGroup(generic)
				if err != nil {
					t.Fatal(err)
				}
				if written != int64(n) {
					t.Fatalf("WriteRowGroup wrote %d rows, want %d", written, n)
				}
				assertRequiredNullBufferRows(t, copied, schema.nullAt, n)

				empty := parquet.NewGenericBuffer[map[string]any](schema.schema)
				before := copied.NumRows()
				if _, err := copied.WriteRowGroup(empty); err != nil {
					t.Fatal(err)
				}
				if copied.NumRows() != before {
					t.Fatalf("WriteRowGroup of empty source changed NumRows from %d to %d", before, copied.NumRows())
				}

				generic.Reset()
				plain.Reset()
				assertEmptyRequiredNullBuffer(t, generic, schema.nullAt)
				assertEmptyRequiredNullBuffer(t, plain, schema.nullAt)
			})
		}
	}
}

func TestOptionalAndRepeatedNullColumnRows(t *testing.T) {
	schemas := []struct {
		name   string
		schema *parquet.Schema
		row    func(i int) map[string]any
	}{
		{
			name: "optional",
			schema: parquet.NewSchema("record", parquet.Group{
				"o": parquet.Optional(parquet.Leaf(parquet.NullType)),
				"v": parquet.Int(64),
			}),
			row: func(i int) map[string]any {
				return map[string]any{"o": nil, "v": int64(i + 1)}
			},
		},
		{
			name: "repeated",
			schema: parquet.NewSchema("record", parquet.Group{
				"r": parquet.Repeated(parquet.Leaf(parquet.NullType)),
				"v": parquet.Int(64),
			}),
			row: func(i int) map[string]any {
				return map[string]any{"r": []any{nil}, "v": int64(i + 1)}
			},
		},
	}

	for _, schema := range schemas {
		for _, n := range []int{0, 1, 8} {
			t.Run(fmt.Sprintf("%s/rows=%d", schema.name, n), func(t *testing.T) {
				buf := parquet.NewGenericBuffer[map[string]any](schema.schema)
				if buf.NumRows() != 0 {
					t.Fatalf("NumRows = %d, want 0", buf.NumRows())
				}
				if buf.ColumnBuffers()[0].Len() != 0 {
					t.Fatalf("null column Len = %d, want 0", buf.ColumnBuffers()[0].Len())
				}

				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = schema.row(i)
				}
				if n > 0 {
					if _, err := buf.Write(rows); err != nil {
						t.Fatal(err)
					}
				}
				if buf.NumRows() != int64(n) {
					t.Fatalf("NumRows = %d, want %d", buf.NumRows(), n)
				}
				got := readRowGroupRows(t, buf)
				if len(got) != n {
					t.Fatalf("read %d rows, want %d", len(got), n)
				}

				copied := parquet.NewGenericBuffer[map[string]any](schema.schema)
				written, err := copied.WriteRowGroup(buf)
				if err != nil {
					t.Fatal(err)
				}
				if written != int64(n) {
					t.Fatalf("WriteRowGroup wrote %d rows, want %d", written, n)
				}
				if got := readRowGroupRows(t, copied); len(got) != n {
					t.Fatalf("copied read %d rows, want %d", len(got), n)
				}

				buf.Reset()
				if buf.NumRows() != 0 {
					t.Fatalf("NumRows after Reset = %d, want 0", buf.NumRows())
				}
			})
		}
	}
}

type columnBufferRowGroup interface {
	parquet.RowGroup
	ColumnBuffers() []parquet.ColumnBuffer
}

func assertEmptyRequiredNullBuffer(t *testing.T, group columnBufferRowGroup, nullAt int) {
	t.Helper()
	if group.NumRows() != 0 {
		t.Fatalf("NumRows = %d, want 0", group.NumRows())
	}
	col := group.ColumnBuffers()[nullAt]
	if col.Len() != 0 {
		t.Fatalf("null column Len = %d, want 0", col.Len())
	}
	if col.Cap() != 0 {
		t.Fatalf("null column Cap = %d, want 0", col.Cap())
	}
}

func assertRequiredNullBufferRows(t *testing.T, group columnBufferRowGroup, nullAt, n int) {
	t.Helper()
	if group.NumRows() != int64(n) {
		t.Fatalf("NumRows = %d, want %d", group.NumRows(), n)
	}
	if group.ColumnBuffers()[nullAt].Len() != n {
		t.Fatalf("null column Len = %d, want %d", group.ColumnBuffers()[nullAt].Len(), n)
	}
	got := readRowGroupRows(t, group)
	if len(got) != n {
		t.Fatalf("read %d rows, want %d", len(got), n)
	}
	for i, row := range got {
		if !row[nullAt].IsNull() {
			t.Fatalf("row %d null column = %v, want null", i, row[nullAt])
		}
	}
}

func readRowGroupRows(t *testing.T, group parquet.RowGroup) []parquet.Row {
	t.Helper()
	reader := group.Rows()
	defer reader.Close()
	var got []parquet.Row
	buf := make([]parquet.Row, 4)
	for {
		n, err := reader.ReadRows(buf)
		for i := range n {
			got = append(got, buf[i].Clone())
		}
		if err != nil {
			if err != io.EOF {
				t.Fatal(err)
			}
			return got
		}
		if n == 0 {
			t.Fatal("read stalled")
		}
	}
}
