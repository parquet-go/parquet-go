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
