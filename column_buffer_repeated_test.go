package parquet

import (
	"io"
	"slices"
	"sort"
	"testing"
)

func TestRepeatedColumnBufferReadValuesAt(t *testing.T) {
	t.Run("AllNonNull", func(t *testing.T) {
		// Create a repeated column buffer with all non-null int32 values
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		// Write values: row with repetition levels [0, 1, 1]
		// This represents a single row with 3 values
		values := []Value{
			makeInt32Value(10, 0, 1, 0), // repetitionLevel=0, definitionLevel=1
			makeInt32Value(20, 1, 1, 0), // repetitionLevel=1, definitionLevel=1
			makeInt32Value(30, 1, 1, 0), // repetitionLevel=1, definitionLevel=1
		}
		n, err := col.WriteValues(values)
		if err != nil {
			t.Fatal(err)
		}
		if n != 3 {
			t.Fatalf("expected to write 3 values, wrote %d", n)
		}

		// Read all values starting from offset 0
		readBuf := make([]Value, 3)
		n, err = col.ReadValuesAt(readBuf, 0)
		if err != nil {
			t.Fatalf("ReadValuesAt failed: %v", err)
		}
		if n != 3 {
			t.Fatalf("expected to read 3 values, got %d", n)
		}

		// Verify values and levels
		expected := []struct {
			value           int32
			repetitionLevel int
			definitionLevel int
		}{
			{10, 0, 1},
			{20, 1, 1},
			{30, 1, 1},
		}

		for i, exp := range expected {
			if readBuf[i].Int32() != exp.value {
				t.Errorf("value[%d]: expected %d, got %d", i, exp.value, readBuf[i].Int32())
			}
			if readBuf[i].RepetitionLevel() != exp.repetitionLevel {
				t.Errorf("value[%d]: expected repetition level %d, got %d", i, exp.repetitionLevel, readBuf[i].RepetitionLevel())
			}
			if readBuf[i].DefinitionLevel() != exp.definitionLevel {
				t.Errorf("value[%d]: expected definition level %d, got %d", i, exp.definitionLevel, readBuf[i].DefinitionLevel())
			}
		}
	})

	t.Run("MixOfNullAndNonNull", func(t *testing.T) {
		// Create a repeated column buffer with mix of null and non-null values
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		// Write values: [non-null(10), null, non-null(20), null, non-null(30)]
		// with repetition levels [0, 1, 1, 1, 1]
		values := []Value{
			makeInt32Value(10, 0, 1, 0), // repetitionLevel=0, definitionLevel=1 (non-null)
			makeNullValue(1, 0, 0),      // repetitionLevel=1, definitionLevel=0 (null)
			makeInt32Value(20, 1, 1, 0), // repetitionLevel=1, definitionLevel=1 (non-null)
			makeNullValue(1, 0, 0),      // repetitionLevel=1, definitionLevel=0 (null)
			makeInt32Value(30, 1, 1, 0), // repetitionLevel=1, definitionLevel=1 (non-null)
		}
		n, err := col.WriteValues(values)
		if err != nil {
			t.Fatal(err)
		}
		if n != 5 {
			t.Fatalf("expected to write 5 values, wrote %d", n)
		}

		// Read all values
		readBuf := make([]Value, 5)
		n, err = col.ReadValuesAt(readBuf, 0)
		if err != nil {
			t.Fatalf("ReadValuesAt failed: %v", err)
		}
		if n != 5 {
			t.Fatalf("expected to read 5 values, got %d", n)
		}

		// Verify values and levels
		expected := []struct {
			isNull          bool
			value           int32
			repetitionLevel int
			definitionLevel int
		}{
			{false, 10, 0, 1},
			{true, 0, 1, 0},
			{false, 20, 1, 1},
			{true, 0, 1, 0},
			{false, 30, 1, 1},
		}

		for i, exp := range expected {
			if readBuf[i].IsNull() != exp.isNull {
				t.Errorf("value[%d]: expected isNull=%v, got %v", i, exp.isNull, readBuf[i].IsNull())
			}
			if !exp.isNull && readBuf[i].Int32() != exp.value {
				t.Errorf("value[%d]: expected %d, got %d", i, exp.value, readBuf[i].Int32())
			}
			if readBuf[i].RepetitionLevel() != exp.repetitionLevel {
				t.Errorf("value[%d]: expected repetition level %d, got %d", i, exp.repetitionLevel, readBuf[i].RepetitionLevel())
			}
			if readBuf[i].DefinitionLevel() != exp.definitionLevel {
				t.Errorf("value[%d]: expected definition level %d, got %d", i, exp.definitionLevel, readBuf[i].DefinitionLevel())
			}
		}
	})

	t.Run("AllNull", func(t *testing.T) {
		// Create a repeated column buffer with all null values
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		// Write null values with repetition levels [0, 1, 1]
		values := []Value{
			makeNullValue(0, 0, 0), // repetitionLevel=0, definitionLevel=0 (null)
			makeNullValue(1, 0, 0), // repetitionLevel=1, definitionLevel=0 (null)
			makeNullValue(1, 0, 0), // repetitionLevel=1, definitionLevel=0 (null)
		}
		n, err := col.WriteValues(values)
		if err != nil {
			t.Fatal(err)
		}
		if n != 3 {
			t.Fatalf("expected to write 3 values, wrote %d", n)
		}

		// Read all values
		readBuf := make([]Value, 3)
		n, err = col.ReadValuesAt(readBuf, 0)
		if err != nil {
			t.Fatalf("ReadValuesAt failed: %v", err)
		}
		if n != 3 {
			t.Fatalf("expected to read 3 values, got %d", n)
		}

		// Verify all are null with correct levels
		expected := []struct {
			repetitionLevel int
			definitionLevel int
		}{
			{0, 0},
			{1, 0},
			{1, 0},
		}

		for i, exp := range expected {
			if !readBuf[i].IsNull() {
				t.Errorf("value[%d]: expected null", i)
			}
			if readBuf[i].RepetitionLevel() != exp.repetitionLevel {
				t.Errorf("value[%d]: expected repetition level %d, got %d", i, exp.repetitionLevel, readBuf[i].RepetitionLevel())
			}
			if readBuf[i].DefinitionLevel() != exp.definitionLevel {
				t.Errorf("value[%d]: expected definition level %d, got %d", i, exp.definitionLevel, readBuf[i].DefinitionLevel())
			}
		}
	})

	t.Run("ReadFromMiddleOffset", func(t *testing.T) {
		// Test reading from a non-zero offset
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		// Write 5 values
		values := []Value{
			makeInt32Value(10, 0, 1, 0),
			makeInt32Value(20, 1, 1, 0),
			makeInt32Value(30, 1, 1, 0),
			makeInt32Value(40, 1, 1, 0),
			makeInt32Value(50, 1, 1, 0),
		}
		n, err := col.WriteValues(values)
		if err != nil {
			t.Fatal(err)
		}
		if n != 5 {
			t.Fatalf("expected to write 5 values, wrote %d", n)
		}

		// Read 3 values starting from offset 2
		readBuf := make([]Value, 3)
		n, err = col.ReadValuesAt(readBuf, 2)
		if err != nil {
			t.Fatalf("ReadValuesAt failed: %v", err)
		}
		if n != 3 {
			t.Fatalf("expected to read 3 values, got %d", n)
		}

		// Verify we got values at indices 2, 3, 4
		expected := []int32{30, 40, 50}
		for i, exp := range expected {
			if readBuf[i].Int32() != exp {
				t.Errorf("value[%d]: expected %d, got %d", i, exp, readBuf[i].Int32())
			}
		}
	})

	t.Run("ReadPartial", func(t *testing.T) {
		// Test reading when buffer is smaller than available values
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		values := []Value{
			makeInt32Value(10, 0, 1, 0),
			makeInt32Value(20, 1, 1, 0),
			makeInt32Value(30, 1, 1, 0),
			makeInt32Value(40, 1, 1, 0),
			makeInt32Value(50, 1, 1, 0),
		}
		n, err := col.WriteValues(values)
		if err != nil {
			t.Fatal(err)
		}
		if n != 5 {
			t.Fatalf("expected to write 5 values, wrote %d", n)
		}

		// Read only 2 values with a buffer that could hold more
		readBuf := make([]Value, 10)
		n, err = col.ReadValuesAt(readBuf, 0)
		if err != nil {
			t.Fatalf("ReadValuesAt failed: %v", err)
		}
		if n != 5 {
			t.Fatalf("expected to read 5 values, got %d", n)
		}
	})

	t.Run("ReadAtEnd", func(t *testing.T) {
		// Test reading at the end of buffer returns EOF
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		values := []Value{
			makeInt32Value(10, 0, 1, 0),
			makeInt32Value(20, 1, 1, 0),
		}
		n, err := col.WriteValues(values)
		if err != nil {
			t.Fatal(err)
		}
		if n != 2 {
			t.Fatalf("expected to write 2 values, wrote %d", n)
		}

		// Try to read at offset equal to length
		readBuf := make([]Value, 1)
		n, err = col.ReadValuesAt(readBuf, 2)
		if err != io.EOF {
			t.Fatalf("expected io.EOF, got %v", err)
		}
		if n != 0 {
			t.Fatalf("expected 0 values, got %d", n)
		}
	})

	t.Run("ReadPastEnd", func(t *testing.T) {
		// Test reading past the end returns EOF
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		values := []Value{
			makeInt32Value(10, 0, 1, 0),
		}
		n, err := col.WriteValues(values)
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("expected to write 1 value, wrote %d", n)
		}

		// Try to read past the end
		readBuf := make([]Value, 1)
		n, err = col.ReadValuesAt(readBuf, 10)
		if err != io.EOF {
			t.Fatalf("expected io.EOF, got %v", err)
		}
		if n != 0 {
			t.Fatalf("expected 0 values, got %d", n)
		}
	})

	t.Run("NegativeOffset", func(t *testing.T) {
		// Test negative offset returns error
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		values := []Value{
			makeInt32Value(10, 0, 1, 0),
		}
		n, err := col.WriteValues(values)
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("expected to write 1 value, wrote %d", n)
		}

		// Try to read with negative offset
		readBuf := make([]Value, 1)
		n, err = col.ReadValuesAt(readBuf, -1)
		if err == nil {
			t.Fatal("expected error for negative offset, got nil")
		}
		if n != 0 {
			t.Fatalf("expected 0 values, got %d", n)
		}
	})

	t.Run("EmptyBuffer", func(t *testing.T) {
		// Test reading from empty buffer returns EOF
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		readBuf := make([]Value, 1)
		n, err := col.ReadValuesAt(readBuf, 0)
		if err != io.EOF {
			t.Fatalf("expected io.EOF for empty buffer, got %v", err)
		}
		if n != 0 {
			t.Fatalf("expected 0 values, got %d", n)
		}
	})

	t.Run("MultipleRows", func(t *testing.T) {
		// Test reading across multiple rows
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		// Write two rows, each with repeated values
		// Row 1: [10, 20] (repetition levels: 0, 1)
		// Row 2: [30, 40, 50] (repetition levels: 0, 1, 1)
		values := []Value{
			makeInt32Value(10, 0, 1, 0),
			makeInt32Value(20, 1, 1, 0),
			makeInt32Value(30, 0, 1, 0),
			makeInt32Value(40, 1, 1, 0),
			makeInt32Value(50, 1, 1, 0),
		}
		n, err := col.WriteValues(values)
		if err != nil {
			t.Fatal(err)
		}
		if n != 5 {
			t.Fatalf("expected to write 5 values, wrote %d", n)
		}

		// Read all values
		readBuf := make([]Value, 5)
		n, err = col.ReadValuesAt(readBuf, 0)
		if err != nil {
			t.Fatalf("ReadValuesAt failed: %v", err)
		}
		if n != 5 {
			t.Fatalf("expected to read 5 values, got %d", n)
		}

		// Verify repetition levels correctly identify row boundaries
		expected := []struct {
			value           int32
			repetitionLevel int
		}{
			{10, 0}, // Start of row 1
			{20, 1},
			{30, 0}, // Start of row 2
			{40, 1},
			{50, 1},
		}

		for i, exp := range expected {
			if readBuf[i].Int32() != exp.value {
				t.Errorf("value[%d]: expected %d, got %d", i, exp.value, readBuf[i].Int32())
			}
			if readBuf[i].RepetitionLevel() != exp.repetitionLevel {
				t.Errorf("value[%d]: expected repetition level %d, got %d", i, exp.repetitionLevel, readBuf[i].RepetitionLevel())
			}
		}
	})

	t.Run("MixOfNullsAcrossRows", func(t *testing.T) {
		// Test reading mix of nulls across multiple rows
		base := newInt32ColumnBuffer(Int32Type, 0, 100)
		col := newRepeatedColumnBuffer(base, 1, 1, nil)

		// Row 1: [10, null, 20]
		// Row 2: [null, 30]
		values := []Value{
			makeInt32Value(10, 0, 1, 0),
			makeNullValue(1, 0, 0),
			makeInt32Value(20, 1, 1, 0),
			makeNullValue(0, 0, 0),
			makeInt32Value(30, 1, 1, 0),
		}
		n, err := col.WriteValues(values)
		if err != nil {
			t.Fatal(err)
		}
		if n != 5 {
			t.Fatalf("expected to write 5 values, wrote %d", n)
		}

		// Read from offset 1 (should get: null, 20, null, 30)
		readBuf := make([]Value, 4)
		n, err = col.ReadValuesAt(readBuf, 1)
		if err != nil {
			t.Fatalf("ReadValuesAt failed: %v", err)
		}
		if n != 4 {
			t.Fatalf("expected to read 4 values, got %d", n)
		}

		// Verify values
		if !readBuf[0].IsNull() || readBuf[0].RepetitionLevel() != 1 {
			t.Errorf("value[0]: expected null with repetition level 1")
		}
		if readBuf[1].Int32() != 20 || readBuf[1].RepetitionLevel() != 1 {
			t.Errorf("value[1]: expected 20 with repetition level 1")
		}
		if !readBuf[2].IsNull() || readBuf[2].RepetitionLevel() != 0 {
			t.Errorf("value[2]: expected null with repetition level 0")
		}
		if readBuf[3].Int32() != 30 || readBuf[3].RepetitionLevel() != 1 {
			t.Errorf("value[3]: expected 30 with repetition level 1")
		}
	})
}

func TestBufferReadValuesAtReordered(t *testing.T) {
	type element struct{ Value *int32 }
	type group struct{ Values []int64 }
	type row struct {
		Key    int64
		Values []element
		Words  []string `parquet:",dict"`
		Groups []group
	}
	x, y := int32(10), int32(20)
	rows := []row{
		{Key: 4, Values: []element{{&y}, {}, {&x}}, Words: []string{"four", ""}, Groups: []group{{[]int64{40, 41}}, {}}},
		{Key: 1},
		{Key: 3, Values: []element{{}, {&x}}, Words: []string{"three"}, Groups: []group{{}, {[]int64{30}}}},
		{Key: 2, Values: []element{{}}, Words: []string{"", "two"}, Groups: []group{{[]int64{20, 21, 22}}}},
	}
	equal := func(a, b Value) bool {
		return Equal(a, b) && a.Kind() == b.Kind() && a.Column() == b.Column() &&
			a.RepetitionLevel() == b.RepetitionLevel() && a.DefinitionLevel() == b.DefinitionLevel()
	}
	schema := SchemaOf(new(row))
	for _, api := range []string{"Buffer", "GenericBuffer"} {
		for _, order := range []string{"written", "ascending", "descending"} {
			t.Run(api+"/"+order, func(t *testing.T) {
				var buf interface {
					sort.Interface
					ColumnBuffers() []ColumnBuffer
				}
				config := SortingRowGroupConfig(SortingColumns(Ascending("Key")))
				if api == "Buffer" {
					b := NewBuffer(schema, config)
					for i := range rows {
						if err := b.Write(&rows[i]); err != nil {
							t.Fatal(err)
						}
					}
					buf = b
				} else {
					b := NewGenericBuffer[row](config)
					if _, err := b.Write(rows); err != nil {
						t.Fatal(err)
					}
					buf = b
				}
				expected := slices.Clone(rows)
				if order != "written" {
					direction := 1
					if order == "descending" {
						direction = -1
						sort.Sort(sort.Reverse(buf))
					} else {
						sort.Sort(buf)
					}
					slices.SortFunc(expected, func(a, b row) int { return direction * int(a.Key-b.Key) })
				}
				want := make([][]Value, len(buf.ColumnBuffers()))
				for i := range expected {
					for _, v := range schema.Deconstruct(nil, &expected[i]) {
						want[v.Column()] = append(want[v.Column()], v)
					}
				}
				columns := buf.ColumnBuffers()
				before := make([]*repeatedColumnBuffer, len(columns))
				bases := make([]ColumnBuffer, len(columns))
				for i, col := range columns[1:] {
					before[i+1] = col.Clone().(*repeatedColumnBuffer)
					bases[i+1] = col.(*repeatedColumnBuffer).base
				}
				// Parallel readers must not materialize a page on the shared buffer.
				t.Run("readers", func(t *testing.T) {
					for range 2 {
						t.Run("read", func(t *testing.T) {
							t.Parallel()
							for column, col := range buf.ColumnBuffers() {
								if column == 0 {
									continue // The required sorting key is not repeated.
								}
								for offset := -1; offset <= len(want[column])+1; offset++ {
									for length := 0; length <= len(want[column])+1; length++ {
										sentinel := Int32Value(-1)
										values := make([]Value, length+1)
										for i := range values {
											values[i] = sentinel
										}
										n, err := col.ReadValuesAt(values[:length], int64(offset))
										count := 0
										switch {
										case offset < 0:
											if err == nil || err == io.EOF {
												t.Fatalf("ReadValuesAt negative offset: %v", err)
											}
										case offset >= len(want[column]):
											if err != io.EOF {
												t.Fatalf("ReadValuesAt end offset: %v", err)
											}
										default:
											count = min(length, len(want[column])-offset)
											if err != nil {
												t.Fatalf("ReadValuesAt: %v", err)
											}
										}
										if n != count {
											t.Fatalf("ReadValuesAt count: got %d, want %d", n, count)
										}
										for i, got := range values {
											expected := sentinel
											if i < count {
												expected = want[column][offset+i]
											}
											if !equal(got, expected) {
												t.Fatalf("ReadValuesAt column=%d offset=%d length=%d value=%d: got %#v, want %#v", column, offset, length, i, got, expected)
											}
										}
									}
								}
							}
						})
					}
				})
				for column, col := range columns {
					if column > 0 {
						col := col.(*repeatedColumnBuffer)
						old := before[column]
						if col.base != bases[column] || col.reordering != nil || col.reordered != old.reordered ||
							!slices.Equal(col.rows, old.rows) ||
							!slices.Equal(col.repetitionLevels.Slice(), old.repetitionLevels.Slice()) ||
							!slices.Equal(col.definitionLevels.Slice(), old.definitionLevels.Slice()) {
							t.Fatal("ReadValuesAt materialized or changed the column")
						}
					}
					values := make([]Value, len(want[column]))
					if n, err := col.Page().Values().ReadValues(values); n != len(values) || (err != nil && err != io.EOF) {
						t.Fatalf("page read: n=%d err=%v", n, err)
					}
					for i, got := range values {
						if !equal(got, want[column][i]) {
							t.Fatalf("page column=%d value=%d: got %#v, want %#v", column, i, got, want[column][i])
						}
					}
				}
			})
		}
	}
}

// Helper function to create an int32 value with levels
func makeInt32Value(v int32, repetitionLevel, definitionLevel, columnIndex int) Value {
	val := ValueOf(v)
	val = val.Level(repetitionLevel, definitionLevel, columnIndex)
	return val
}

// Helper function to create a null value with levels
func makeNullValue(repetitionLevel, definitionLevel, columnIndex int) Value {
	val := Value{}
	val = val.Level(repetitionLevel, definitionLevel, columnIndex)
	return val
}
