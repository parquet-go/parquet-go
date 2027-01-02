package parquet

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"math/rand/v2"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/parquet-go/jsonlite"
	"github.com/parquet-go/parquet-go/deprecated"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestWriteValueFuncOfPrimitives tests writing primitive types
func TestWriteValueFuncOfPrimitives(t *testing.T) {
	tests := []struct {
		name     string
		schema   Node
		value    any
		expected any
	}{
		{
			name:     "bool",
			schema:   Leaf(BooleanType),
			value:    true,
			expected: true,
		},
		{
			name:     "int32",
			schema:   Leaf(Int32Type),
			value:    int32(42),
			expected: int32(42),
		},
		{
			name:     "int64",
			schema:   Leaf(Int64Type),
			value:    int64(123456789),
			expected: int64(123456789),
		},
		{
			name:     "float32",
			schema:   Leaf(FloatType),
			value:    float32(3.14),
			expected: float32(3.14),
		},
		{
			name:     "float64",
			schema:   Leaf(DoubleType),
			value:    float64(2.718),
			expected: float64(2.718),
		},
		{
			name:     "string",
			schema:   Leaf(ByteArrayType),
			value:    "hello",
			expected: "hello",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			columns := []ColumnBuffer{makeColumnBuffer(tt.schema, 0, 10)}
			_, writeFunc := writeValueFuncOf(0, tt.schema)

			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			if columns[0].Len() != 1 {
				t.Fatalf("expected 1 value, got %d", columns[0].Len())
			}

			values := make([]Value, 1)
			n, err := columns[0].ReadValuesAt(values, 0)
			if err != nil || n != 1 {
				t.Fatalf("failed to read value: %v", err)
			}

			checkValue(t, values[0], tt.expected)
		})
	}
}

func TestGenericWriterUint32Conversions(t *testing.T) {
	values := []uint32{0, 1, 1<<24 - 1, 1 << 24, 1<<24 + 1, 1<<31 - 1, 1 << 31, 1<<31 + 1, 1<<32 - 1}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 100 {
		values = append(values, rng.Uint32())
	}
	forms := []struct {
		name string
		row  func(uint32) any
	}{
		{"map", func(v uint32) any { return map[string]any{"value": v} }},
		{"pointer", func(v uint32) any { return map[string]any{"value": new(v)} }},
		{"wrapper", func(v uint32) any { return map[string]any{"value": wrapperspb.UInt32(v)} }},
		{"struct", func(v uint32) any {
			return struct {
				Value uint32 `parquet:"value"`
			}{v}
		}},
	}
	type target struct {
		name string
		node Node
		want func(uint32) Value
	}
	targets := []target{
		{"int32", Int(32), func(v uint32) Value { return Int32Value(int32(v)) }},
		{"uint32", Uint(32), func(v uint32) Value { return Int32Value(int32(v)) }},
		{"int64", Int(64), func(v uint32) Value { return Int64Value(int64(v)) }},
		{"uint64", Uint(64), func(v uint32) Value { return Int64Value(int64(v)) }},
		{"float", Leaf(FloatType), func(v uint32) Value { return FloatValue(float32(v)) }},
		{"double", Leaf(DoubleType), func(v uint32) Value { return DoubleValue(float64(v)) }},
		{"string", String(), func(v uint32) Value { return ByteArrayValue([]byte(strconv.FormatUint(uint64(v), 10))) }},
		{"int96", Leaf(Int96Type), func(v uint32) Value { return Int96Value(deprecated.Int96{v, 0, 0}) }},
	}
	// A fixed-length target keeps the four-byte unsigned representation,
	// including when the target is too short for an eight-byte integer.
	for _, size := range []int{4, 5, 6, 7, 8, 16} {
		targets = append(targets, target{
			"fixed" + strconv.Itoa(size), Leaf(FixedLenByteArrayType(size)),
			func(v uint32) Value {
				b := make([]byte, size)
				binary.BigEndian.PutUint32(b[size-4:], v)
				return FixedLenByteArrayValue(b)
			},
		})
	}
	for _, target := range targets {
		for _, form := range forms {
			for _, encoding := range []string{"plain", "dict"} {
				t.Run(target.name+"/"+form.name+"/"+encoding, func(t *testing.T) {
					node := target.node
					if encoding == "dict" {
						node = Encoded(node, &RLEDictionary)
					}
					var buf bytes.Buffer
					writer := NewGenericWriter[any](&buf, NewSchema("row", Group{"value": node}))
					for _, v := range values {
						if n, err := writer.Write([]any{form.row(v)}); n != 1 || err != nil {
							t.Fatalf("write: got (%d, %v), want (1, nil)", n, err)
						}
					}
					if err := writer.Close(); err != nil {
						t.Fatal(err)
					}
					rows := readRawRows(t, &buf, len(values))
					if len(rows) != len(values) {
						t.Fatalf("row count: got %d, want %d", len(rows), len(values))
					}
					for i, v := range values {
						want := Row{target.want(v).Level(0, 0, 0)}
						if !rows[i].Equal(want) {
							t.Fatalf("row %d (uint32 %d): got %v, want %v", i, v, rows[i], want)
						}
					}
				})
			}
		}
	}
}

// TestWriteValueFuncOfOptional tests optional fields
func TestWriteValueFuncOfOptional(t *testing.T) {
	tests := []struct {
		name       string
		value      any
		expectNull bool
		expected   any
	}{
		{
			name:       "nil pointer",
			value:      (*int32)(nil),
			expectNull: true,
		},
		{
			name:       "valid pointer",
			value:      new(int32(42)),
			expectNull: false,
			expected:   int32(42),
		},
		{
			name:       "zero value",
			value:      int32(0),
			expectNull: true,
		},
		{
			name:       "non zero value",
			value:      int32(42),
			expectNull: false,
			expected:   int32(42),
		},
		{
			name:       "pointer to zero value",
			value:      new(int32(0)),
			expectNull: false,
			expected:   int32(0),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := Optional(Leaf(Int32Type))
			columns := []ColumnBuffer{makeColumnBuffer(schema, 0, 10)}
			_, writeFunc := writeValueFuncOf(0, schema)

			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			optCol := columns[0].(*optionalColumnBuffer)
			if optCol.Len() != 1 {
				t.Fatalf("expected 1 row, got %d", optCol.Len())
			}

			isNull := optCol.rows.Slice()[0] == -1
			if isNull != tt.expectNull {
				t.Errorf("expected null=%v, got null=%v", tt.expectNull, isNull)
			}

			if !tt.expectNull {
				values := make([]Value, 1)
				n, err := optCol.base.ReadValuesAt(values, 0)
				if err != nil || n != 1 {
					t.Fatalf("failed to read value: %v", err)
				}
				checkValue(t, values[0], tt.expected)
			}
		})
	}
}

// TestWriteValueFuncOfOptionalGroup tests optional groups with missing fields
func TestWriteValueFuncOfOptionalGroup(t *testing.T) {
	type Point struct {
		X float64 `parquet:",optional"`
		Y float64 `parquet:",optional"`
	}
	type Record struct {
		Point *Point `parquet:",optional"`
		ID    string `parquet:",optional"`
	}

	schema := SchemaOf(Record{})

	tests := []struct {
		name        string
		value       any
		expectNulls [3]bool // [Point.X, Point.Y, ID]
		expectX     float64
		expectY     float64
		expectID    string
	}{
		{
			name:        "all present",
			value:       Record{Point: &Point{X: 1.5, Y: 2.5}, ID: "test"},
			expectNulls: [3]bool{false, false, false},
			expectX:     1.5,
			expectY:     2.5,
			expectID:    "test",
		},
		{
			name:        "nil point",
			value:       Record{Point: nil, ID: "test"},
			expectNulls: [3]bool{true, true, false},
			expectID:    "test",
		},
		{
			name:        "empty id",
			value:       Record{Point: &Point{X: 3.5, Y: 4.5}, ID: ""},
			expectNulls: [3]bool{false, false, true},
			expectX:     3.5,
			expectY:     4.5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Use proper schema walking to get columns with correct max levels
			columns := makeColumnBuffersForSchema(schema)
			if len(columns) != 3 {
				t.Fatalf("expected 3 columns, got %d", len(columns))
			}

			_, writeFunc := writeValueFuncOf(0, schema)

			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			// Verify all columns have one row
			for i := range 3 {
				if columns[i].Len() != 1 {
					t.Errorf("column %d expected 1 row, got %d", i, columns[i].Len())
				}
			}

			// Check values
			checkOptionalColumn(t, "X", columns[0].(*optionalColumnBuffer), tt.expectNulls[0], tt.expectX)
			checkOptionalColumn(t, "Y", columns[1].(*optionalColumnBuffer), tt.expectNulls[1], tt.expectY)
			checkOptionalColumn(t, "ID", columns[2].(*optionalColumnBuffer), tt.expectNulls[2], tt.expectID)
		})
	}
}

// TestWriteValueFuncOfMapToGroup tests writing maps to group schemas
func TestWriteValueFuncOfMapToGroup(t *testing.T) {
	type Point struct {
		X float64 `parquet:",optional"`
		Y float64 `parquet:",optional"`
	}
	schema := SchemaOf(Point{})

	tests := []struct {
		name        string
		value       any
		expectX     float64
		expectY     float64
		expectNulls [2]bool // [X is null, Y is null]
	}{
		{
			name:        "map with both keys",
			value:       map[string]float64{"X": 1.5, "Y": 2.5},
			expectX:     1.5,
			expectY:     2.5,
			expectNulls: [2]bool{false, false},
		},
		{
			name:        "map with missing Y",
			value:       map[string]float64{"X": 1.5},
			expectX:     1.5,
			expectNulls: [2]bool{false, true},
		},
		{
			name:        "map with missing X",
			value:       map[string]float64{"Y": 2.5},
			expectY:     2.5,
			expectNulls: [2]bool{true, false},
		},
		{
			name:        "empty map",
			value:       map[string]float64{},
			expectNulls: [2]bool{true, true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Use proper schema walking to get columns with correct max levels
			columns := makeColumnBuffersForSchema(schema)
			if len(columns) != 2 {
				t.Fatalf("expected 2 columns, got %d", len(columns))
			}

			_, writeFunc := writeValueFuncOf(0, schema)

			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			// Verify both columns have one row
			for i := range 2 {
				if columns[i].Len() != 1 {
					t.Errorf("column %d expected 1 row, got %d", i, columns[i].Len())
				}
			}

			// Check values
			checkOptionalColumn(t, "X", columns[0].(*optionalColumnBuffer), tt.expectNulls[0], tt.expectX)
			checkOptionalColumn(t, "Y", columns[1].(*optionalColumnBuffer), tt.expectNulls[1], tt.expectY)
		})
	}
}

// TestWriteValueFuncOfNestedMapToGroup tests nested maps to nested groups
func TestWriteValueFuncOfNestedMapToGroup(t *testing.T) {
	type Record struct {
		Nested struct {
			Coordinates struct {
				X float64 `parquet:",optional"`
				Y float64 `parquet:",optional"`
			} `parquet:",optional"`
			ID string `parquet:",optional"`
		}
	}
	schema := SchemaOf(Record{})

	tests := []struct {
		name        string
		value       any
		expectX     float64
		expectY     float64
		expectID    string
		expectNulls [3]bool // [X, Y, ID]
	}{
		{
			name: "all present",
			value: map[string]any{
				"Nested": map[string]any{
					"Coordinates": map[string]float64{"X": 1.5, "Y": 2.5},
					"ID":          "test123",
				},
			},
			expectX:     1.5,
			expectY:     2.5,
			expectID:    "test123",
			expectNulls: [3]bool{false, false, false},
		},
		{
			name: "missing coordinates",
			value: map[string]any{
				"Nested": map[string]any{
					"ID": "test456",
				},
			},
			expectID:    "test456",
			expectNulls: [3]bool{true, true, false},
		},
		{
			name: "missing id",
			value: map[string]any{
				"Nested": map[string]any{
					"Coordinates": map[string]float64{"X": 3.5, "Y": 4.5},
				},
			},
			expectX:     3.5,
			expectY:     4.5,
			expectNulls: [3]bool{false, false, true},
		},
		{
			name: "missing coord X",
			value: map[string]any{
				"Nested": map[string]any{
					"Coordinates": map[string]float64{"Y": 5.5},
					"ID":          "test789",
				},
			},
			expectY:     5.5,
			expectID:    "test789",
			expectNulls: [3]bool{true, false, false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Use proper schema walking to get columns with correct max levels
			columns := makeColumnBuffersForSchema(schema)
			if len(columns) != 3 {
				t.Fatalf("expected 3 columns, got %d", len(columns))
			}

			_, writeFunc := writeValueFuncOf(0, schema)

			val := reflect.ValueOf(tt.value)
			t.Logf("Input value: %v (type: %T, kind: %v)", tt.value, tt.value, val.Kind())
			writeFunc(columns, columnLevels{}, val)

			// Verify all columns have one row
			for i := range 3 {
				if columns[i].Len() != 1 {
					t.Errorf("column %d expected 1 row, got %d", i, columns[i].Len())
				}
			}

			// Check values
			optCol0 := columns[0].(*optionalColumnBuffer)
			optCol1 := columns[1].(*optionalColumnBuffer)
			optCol2 := columns[2].(*optionalColumnBuffer)
			t.Logf("Column 0 (X): rows=%v, defLevels=%v, baseLen=%d", optCol0.rows, optCol0.definitionLevels, optCol0.base.Len())
			t.Logf("Column 1 (Y): rows=%v, defLevels=%v, baseLen=%d", optCol1.rows, optCol1.definitionLevels, optCol1.base.Len())
			t.Logf("Column 2 (ID): rows=%v, defLevels=%v, baseLen=%d", optCol2.rows, optCol2.definitionLevels, optCol2.base.Len())

			checkOptionalColumn(t, "X", optCol0, tt.expectNulls[0], tt.expectX)
			checkOptionalColumn(t, "Y", optCol1, tt.expectNulls[1], tt.expectY)
			checkOptionalColumn(t, "ID", optCol2, tt.expectNulls[2], tt.expectID)
		})
	}
}

// TestWriteValueFuncOfRepeated tests repeated/slice fields
func TestWriteValueFuncOfRepeated(t *testing.T) {
	schema := Repeated(Leaf(Int32Type))

	tests := []struct {
		name          string
		value         []int32
		expectedCount int
	}{
		{
			name:          "empty slice",
			value:         []int32{},
			expectedCount: 0,
		},
		{
			name:          "single element",
			value:         []int32{42},
			expectedCount: 1,
		},
		{
			name:          "multiple elements",
			value:         []int32{1, 2, 3, 4, 5},
			expectedCount: 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			columns := []ColumnBuffer{makeColumnBuffer(schema, 0, 10)}
			_, writeFunc := writeValueFuncOf(0, schema)

			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			repCol := columns[0].(*repeatedColumnBuffer)
			if repCol.Len() != 1 {
				t.Fatalf("expected 1 row, got %d", repCol.Len())
			}

			if int(repCol.base.NumValues()) != tt.expectedCount {
				t.Errorf("expected %d values, got %d", tt.expectedCount, repCol.base.NumValues())
			}
		})
	}
}

func TestWriteValueFuncOfRepeatedStruct(t *testing.T) {
	// Test: repeated struct (slice of structs)
	// Schema: repeated group point { required int32 x; required int32 y; }
	schema := Repeated(Group{
		"X": Leaf(Int32Type),
		"Y": Leaf(Int32Type),
	})

	type Point struct {
		X int32
		Y int32
	}

	tests := []struct {
		name           string
		value          []Point
		expectedRows   int
		expectedXCount int
		expectedYCount int
	}{
		{
			name:           "empty slice",
			value:          []Point{},
			expectedRows:   1,
			expectedXCount: 0,
			expectedYCount: 0,
		},
		{
			name:           "single struct",
			value:          []Point{{X: 10, Y: 20}},
			expectedRows:   1,
			expectedXCount: 1,
			expectedYCount: 1,
		},
		{
			name:           "multiple structs",
			value:          []Point{{X: 1, Y: 2}, {X: 3, Y: 4}, {X: 5, Y: 6}},
			expectedRows:   1,
			expectedXCount: 3,
			expectedYCount: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			columns := makeColumnBuffersForSchema(schema)
			if len(columns) != 2 {
				t.Fatalf("expected 2 columns, got %d", len(columns))
			}

			_, writeFunc := writeValueFuncOf(0, schema)

			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			xCol := columns[0].(*repeatedColumnBuffer)
			yCol := columns[1].(*repeatedColumnBuffer)

			if xCol.Len() != tt.expectedRows {
				t.Errorf("X column: expected %d rows, got %d", tt.expectedRows, xCol.Len())
			}
			if yCol.Len() != tt.expectedRows {
				t.Errorf("Y column: expected %d rows, got %d", tt.expectedRows, yCol.Len())
			}

			if int(xCol.base.NumValues()) != tt.expectedXCount {
				t.Errorf("X column: expected %d values, got %d", tt.expectedXCount, xCol.base.NumValues())
			}
			if int(yCol.base.NumValues()) != tt.expectedYCount {
				t.Errorf("Y column: expected %d values, got %d", tt.expectedYCount, yCol.base.NumValues())
			}
		})
	}
}

func TestWriteValueFuncOfStructWithRepeated(t *testing.T) {
	// Test: struct containing a repeated field
	// Schema: group record { required string id; repeated int32 values; }
	schema := Group{
		"ID":     Leaf(ByteArrayType),
		"Values": Repeated(Leaf(Int32Type)),
	}

	type Record struct {
		ID     string
		Values []int32
	}

	tests := []struct {
		name               string
		value              Record
		expectedRows       int
		expectedIDCount    int
		expectedValueCount int
	}{
		{
			name:               "empty values",
			value:              Record{ID: "test1", Values: []int32{}},
			expectedRows:       1,
			expectedIDCount:    1,
			expectedValueCount: 0,
		},
		{
			name:               "single value",
			value:              Record{ID: "test2", Values: []int32{42}},
			expectedRows:       1,
			expectedIDCount:    1,
			expectedValueCount: 1,
		},
		{
			name:               "multiple values",
			value:              Record{ID: "test3", Values: []int32{10, 20, 30, 40}},
			expectedRows:       1,
			expectedIDCount:    1,
			expectedValueCount: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			columns := makeColumnBuffersForSchema(schema)
			if len(columns) != 2 {
				t.Fatalf("expected 2 columns, got %d", len(columns))
			}

			_, writeFunc := writeValueFuncOf(0, schema)

			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			idCol := columns[0]
			valCol := columns[1].(*repeatedColumnBuffer)

			if idCol.Len() != tt.expectedRows {
				t.Errorf("ID column: expected %d rows, got %d", tt.expectedRows, idCol.Len())
			}
			if valCol.Len() != tt.expectedRows {
				t.Errorf("Values column: expected %d rows, got %d", tt.expectedRows, valCol.Len())
			}

			if int(idCol.NumValues()) != tt.expectedIDCount {
				t.Errorf("ID column: expected %d values, got %d", tt.expectedIDCount, idCol.NumValues())
			}
			if int(valCol.base.NumValues()) != tt.expectedValueCount {
				t.Errorf("Values column: expected %d values, got %d", tt.expectedValueCount, valCol.base.NumValues())
			}
		})
	}
}

// TestWriteValueFuncOfMapWithSliceValues tests map[string]any where values include slices
// This reproduces the production panic where []any values were not handled correctly
func TestWriteValueFuncOfMapWithSliceValues(t *testing.T) {
	type Record struct {
		Name   string   `parquet:",optional"`
		Values []string `parquet:",optional"`
	}
	schema := SchemaOf(Record{})

	tests := []struct {
		name              string
		value             any
		expectName        string
		expectValues      []string
		expectNameNull    bool
		expectValuesCount int
	}{
		{
			name: "map with slice value",
			value: map[string]any{
				"Name":   "test",
				"Values": []any{"a", "b", "c"},
			},
			expectName:        "test",
			expectValues:      []string{"a", "b", "c"},
			expectNameNull:    false,
			expectValuesCount: 3,
		},
		{
			name: "map with empty slice",
			value: map[string]any{
				"Name":   "test",
				"Values": []any{},
			},
			expectName:        "test",
			expectNameNull:    false,
			expectValuesCount: 0,
		},
		{
			name: "map with nil slice",
			value: map[string]any{
				"Name":   "test",
				"Values": nil,
			},
			expectName:        "test",
			expectNameNull:    false,
			expectValuesCount: 0,
		},
		{
			name: "map missing slice field",
			value: map[string]any{
				"Name": "test",
			},
			expectName:        "test",
			expectNameNull:    false,
			expectValuesCount: 0,
		},
		{
			name: "map with interface slice of any",
			value: map[string]any{
				"Name":   "test",
				"Values": []any{"x", "y"},
			},
			expectName:        "test",
			expectValues:      []string{"x", "y"},
			expectNameNull:    false,
			expectValuesCount: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			columns := makeColumnBuffersForSchema(schema)
			if len(columns) != 2 {
				t.Fatalf("expected 2 columns, got %d", len(columns))
			}

			_, writeFunc := writeValueFuncOf(0, schema)
			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			// Check Name column
			nameCol := columns[0].(*optionalColumnBuffer)
			if nameCol.Len() != 1 {
				t.Fatalf("Name column: expected 1 row, got %d", nameCol.Len())
			}
			checkOptionalColumn(t, "Name", nameCol, tt.expectNameNull, tt.expectName)

			// Check Values column (repeated)
			valuesCol := columns[1].(*repeatedColumnBuffer)
			if valuesCol.Len() != 1 {
				t.Fatalf("Values column: expected 1 row, got %d", valuesCol.Len())
			}
			if int(valuesCol.base.NumValues()) != tt.expectValuesCount {
				t.Errorf("Values column: expected %d values, got %d", tt.expectValuesCount, valuesCol.base.NumValues())
			}

			// If we have values, verify them
			if tt.expectValuesCount > 0 && len(tt.expectValues) > 0 {
				baseCol := valuesCol.base.(*byteArrayColumnBuffer)
				for i, expectedVal := range tt.expectValues {
					actualVal := string(baseCol.index(i))
					if actualVal != expectedVal {
						t.Errorf("Values[%d]: expected %q, got %q", i, expectedVal, actualVal)
					}
				}
			}
		})
	}
}

// Helper functions

//go:fix inline
func intPtr(v int32) *int32 {
	return new(v)
}

// makeColumnBuffersForSchema creates column buffers for all leaf columns in a schema
// with properly calculated maxRepetitionLevel and maxDefinitionLevel
func makeColumnBuffersForSchema(schema Node) []ColumnBuffer {
	var columns []ColumnBuffer
	forEachLeafColumnOf(schema, func(leaf leafColumn) {
		typ := leaf.node.Type()
		column := typ.NewColumnBuffer(int(leaf.columnIndex), 10)

		switch {
		case leaf.maxRepetitionLevel > 0:
			column = newRepeatedColumnBuffer(column, leaf.maxRepetitionLevel, leaf.maxDefinitionLevel, nullsGoFirst)
		case leaf.maxDefinitionLevel > 0:
			column = newOptionalColumnBuffer(column, leaf.maxDefinitionLevel, nullsGoFirst)
		}
		columns = append(columns, column)
	})
	return columns
}

// Legacy makeColumnBuffer for simple tests where levels are known
func makeColumnBuffer(node Node, columnIndex int16, bufferCap int) ColumnBuffer {
	typ := node.Type()
	column := typ.NewColumnBuffer(int(columnIndex), bufferCap)

	maxRepLevel := byte(0)
	maxDefLevel := byte(0)

	if node.Repeated() {
		maxRepLevel = 1
		maxDefLevel = 1
	}
	if node.Optional() {
		maxDefLevel++
	}

	switch {
	case maxRepLevel > 0:
		return newRepeatedColumnBuffer(column, maxRepLevel, maxDefLevel, nullsGoFirst)
	case maxDefLevel > 0:
		return newOptionalColumnBuffer(column, maxDefLevel, nullsGoFirst)
	default:
		return column
	}
}

//go:fix inline
func ptrTo[T any](v T) *T {
	return new(v)
}

func checkValue(t *testing.T, got Value, expected any) {
	t.Helper()
	switch v := expected.(type) {
	case bool:
		if got.Boolean() != v {
			t.Errorf("expected %v, got %v", v, got.Boolean())
		}
	case int32:
		if got.Int32() != v {
			t.Errorf("expected %v, got %v", v, got.Int32())
		}
	case int64:
		if got.Int64() != v {
			t.Errorf("expected %v, got %v", v, got.Int64())
		}
	case float32:
		if got.Float() != v {
			t.Errorf("expected %v, got %v", v, got.Float())
		}
	case float64:
		if got.Double() != v {
			t.Errorf("expected %v, got %v", v, got.Double())
		}
	case string:
		if string(got.ByteArray()) != v {
			t.Errorf("expected %q, got %q", v, string(got.ByteArray()))
		}
	}
}

func checkOptionalColumn(t *testing.T, name string, col *optionalColumnBuffer, expectNull bool, expectedValue any) {
	t.Helper()
	isNull := col.rows.Slice()[0] == -1
	if isNull != expectNull {
		t.Errorf("%s: expected null=%v, got null=%v", name, expectNull, isNull)
		return
	}

	if !expectNull {
		values := make([]Value, 1)
		n, err := col.base.ReadValuesAt(values, 0)
		if err != nil || n != 1 {
			t.Errorf("%s: failed to read value from base column: %v", name, err)
			return
		}
		checkValue(t, values[0], expectedValue)
	}
}

// TestWriteValueFuncOfSingleValueRepeatedGroup tests writing single scalar values
// to repeated groups with a single field. This allows writing individual values
// that get wrapped into single-element repeated columns.
func TestWriteValueFuncOfSingleValueRepeatedGroup(t *testing.T) {
	// Schema: repeated group value { required string Element; }
	schema := Repeated(Group{
		"Element": Leaf(ByteArrayType),
	})

	tests := []struct {
		name          string
		value         any
		expectedCount int
		expectedValue string
	}{
		{
			name:          "single string value",
			value:         "hello",
			expectedCount: 1,
			expectedValue: "hello",
		},
		{
			name:          "empty string",
			value:         "",
			expectedCount: 1,
			expectedValue: "",
		},
		{
			name:          "struct with element field",
			value:         struct{ Element string }{Element: "world"},
			expectedCount: 1,
			expectedValue: "world",
		},
		{
			name: "slice of structs",
			value: []struct{ Element string }{
				{Element: "one"},
				{Element: "two"},
			},
			expectedCount: 2,
			expectedValue: "one", // We'll check the first value
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			columns := makeColumnBuffersForSchema(schema)
			if len(columns) != 1 {
				t.Fatalf("expected 1 column, got %d", len(columns))
			}

			_, writeFunc := writeValueFuncOf(0, schema)
			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			col := columns[0].(*repeatedColumnBuffer)
			if col.Len() != 1 {
				t.Errorf("expected 1 row, got %d", col.Len())
			}

			if int(col.base.NumValues()) != tt.expectedCount {
				t.Errorf("expected %d values, got %d", tt.expectedCount, col.base.NumValues())
			}

			// Check the first value
			if col.base.NumValues() > 0 {
				values := make([]Value, 1)
				n, err := col.base.ReadValuesAt(values, 0)
				if err != nil || n != 1 {
					t.Fatalf("failed to read value: %v", err)
				}
				if string(values[0].ByteArray()) != tt.expectedValue {
					t.Errorf("expected value %q, got %q", tt.expectedValue, string(values[0].ByteArray()))
				}
			}
		})
	}
}

// TestWriteValueFuncOfSingleValueRepeatedGroupMultipleTypes tests writing
// single scalar values to repeated groups with different field types.
func TestWriteValueFuncOfSingleValueRepeatedGroupMultipleTypes(t *testing.T) {
	tests := []struct {
		name          string
		schema        Node
		value         any
		expectedCount int
		checkValue    func(t *testing.T, val Value)
	}{
		{
			name:          "int32 value",
			schema:        Repeated(Group{"Num": Leaf(Int32Type)}),
			value:         int32(42),
			expectedCount: 1,
			checkValue: func(t *testing.T, val Value) {
				if val.Int32() != 42 {
					t.Errorf("expected 42, got %d", val.Int32())
				}
			},
		},
		{
			name:          "int64 value",
			schema:        Repeated(Group{"Num": Leaf(Int64Type)}),
			value:         int64(999),
			expectedCount: 1,
			checkValue: func(t *testing.T, val Value) {
				if val.Int64() != 999 {
					t.Errorf("expected 999, got %d", val.Int64())
				}
			},
		},
		{
			name:          "float64 value",
			schema:        Repeated(Group{"Val": Leaf(DoubleType)}),
			value:         float64(3.14),
			expectedCount: 1,
			checkValue: func(t *testing.T, val Value) {
				if val.Double() != 3.14 {
					t.Errorf("expected 3.14, got %f", val.Double())
				}
			},
		},
		{
			name:          "bool value",
			schema:        Repeated(Group{"Flag": Leaf(BooleanType)}),
			value:         true,
			expectedCount: 1,
			checkValue: func(t *testing.T, val Value) {
				if !val.Boolean() {
					t.Errorf("expected true, got false")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			columns := makeColumnBuffersForSchema(tt.schema)
			if len(columns) != 1 {
				t.Fatalf("expected 1 column, got %d", len(columns))
			}

			_, writeFunc := writeValueFuncOf(0, tt.schema)
			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			col := columns[0].(*repeatedColumnBuffer)
			if col.Len() != 1 {
				t.Errorf("expected 1 row, got %d", col.Len())
			}

			if int(col.base.NumValues()) != tt.expectedCount {
				t.Errorf("expected %d values, got %d", tt.expectedCount, col.base.NumValues())
			}

			if col.base.NumValues() > 0 {
				values := make([]Value, 1)
				n, err := col.base.ReadValuesAt(values, 0)
				if err != nil || n != 1 {
					t.Fatalf("failed to read value: %v", err)
				}
				tt.checkValue(t, values[0])
			}
		})
	}
}

// TestWriteValueFuncOfSingleValueInStruct tests the full use case:
// a struct field mapped to a repeated group, where a single value creates
// a single-element repeated column.
func TestWriteValueFuncOfSingleValueInStruct(t *testing.T) {
	// Schema matching: message { repeated group Value { required string Element; } }
	schema := Group{
		"Value": Repeated(Group{
			"Element": Leaf(ByteArrayType),
		}),
	}

	type Row struct {
		Value string
	}

	tests := []struct {
		name          string
		row           Row
		expectedCount int
		expectedValue string
	}{
		{
			name:          "single value",
			row:           Row{Value: "test"},
			expectedCount: 1,
			expectedValue: "test",
		},
		{
			name:          "empty string",
			row:           Row{Value: ""},
			expectedCount: 1,
			expectedValue: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			columns := makeColumnBuffersForSchema(schema)
			if len(columns) != 1 {
				t.Fatalf("expected 1 column, got %d", len(columns))
			}

			_, writeFunc := writeValueFuncOf(0, schema)
			val := reflect.ValueOf(tt.row)
			writeFunc(columns, columnLevels{}, val)

			col := columns[0].(*repeatedColumnBuffer)
			if col.Len() != 1 {
				t.Errorf("expected 1 row, got %d", col.Len())
			}

			if int(col.base.NumValues()) != tt.expectedCount {
				t.Errorf("expected %d values, got %d", tt.expectedCount, col.base.NumValues())
			}

			if col.base.NumValues() > 0 {
				values := make([]Value, 1)
				n, err := col.base.ReadValuesAt(values, 0)
				if err != nil || n != 1 {
					t.Fatalf("failed to read value: %v", err)
				}
				if string(values[0].ByteArray()) != tt.expectedValue {
					t.Errorf("expected value %q, got %q", tt.expectedValue, string(values[0].ByteArray()))
				}
			}
		})
	}
}

// TestMapStringAnyToRepeatedGroupDirect tests writeValueFuncOf directly
// to debug what's happening with map[string]any values.
func TestMapStringAnyToRepeatedGroupDirect(t *testing.T) {
	// Schema: repeated group value { required string element; }
	schema := Repeated(Group{
		"Element": Leaf(ByteArrayType),
	})

	columns := makeColumnBuffersForSchema(schema)
	_, writeFunc := writeValueFuncOf(0, schema)

	// Test 1: Direct string value
	t.Run("direct string", func(t *testing.T) {
		val := reflect.ValueOf("hello")
		writeFunc(columns, columnLevels{}, val)

		col := columns[0].(*repeatedColumnBuffer)
		if col.base.NumValues() != 1 {
			t.Errorf("expected 1 value, got %d", col.base.NumValues())
		}
	})

	// Test 2: String from map[string]any
	t.Run("string from map any", func(t *testing.T) {
		columns := makeColumnBuffersForSchema(schema)
		_, writeFunc := writeValueFuncOf(0, schema)

		m := map[string]any{"key": "world"}
		v := m["key"]
		val := reflect.ValueOf(v)

		writeFunc(columns, columnLevels{}, val)

		col := columns[0].(*repeatedColumnBuffer)
		if col.base.NumValues() != 1 {
			t.Errorf("expected 1 value, got %d", col.base.NumValues())
		}
	})
}

// TestMapStringAnyToRepeatedGroup tests the dynamic map[string]any code path
// where scalar values should be automatically wrapped into repeated lists.
func TestMapStringAnyToRepeatedGroup(t *testing.T) {
	// Simplified: no optional wrapper, just repeated group
	type SchemaStruct struct {
		Value []struct {
			Element string
		}
	}

	// Define the input type with map[string]any
	type Row struct {
		Value any // Should accept either string or []string
	}

	// Define the expected output type
	type ExpectedRow struct {
		Value []struct {
			Element string
		}
	}

	schema := SchemaOf(SchemaStruct{})

	tests := []struct {
		name     string
		input    Row
		expected ExpectedRow
	}{
		{
			name: "scalar string",
			input: Row{
				Value: "hello, world!",
			},
			expected: ExpectedRow{
				Value: []struct{ Element string }{
					{Element: "hello, world!"},
				},
			},
		},
		{
			name: "empty string",
			input: Row{
				Value: "",
			},
			expected: ExpectedRow{
				Value: []struct{ Element string }{
					{Element: ""},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := new(bytes.Buffer)
			writer := NewGenericWriter[Row](buf, schema)

			n, err := writer.Write([]Row{tt.input})
			if err != nil {
				t.Fatalf("failed to write: %v", err)
			}
			if n != 1 {
				t.Fatalf("expected to write 1 row, wrote %d", n)
			}

			if err := writer.Close(); err != nil {
				t.Fatalf("failed to close writer: %v", err)
			}

			if buf.Len() == 0 {
				t.Fatal("no data was written to buffer")
			}

			reader := NewReader(bytes.NewReader(buf.Bytes()))
			defer reader.Close()

			var got ExpectedRow
			err = reader.Read(&got)
			if err != nil {
				t.Fatalf("failed to read: %v", err)
			}

			if len(got.Value) != len(tt.expected.Value) {
				t.Fatalf("expected %d values, got %d", len(tt.expected.Value), len(got.Value))
			}

			for i, expectedVal := range tt.expected.Value {
				if got.Value[i].Element != expectedVal.Element {
					t.Errorf("value[%d]: expected %q, got %q", i, expectedVal.Element, got.Value[i].Element)
				}
			}
		})
	}
}

// TestTimeTimeRoundTrip tests end-to-end writing and reading of time.Time values
func TestTimeTimeRoundTrip(t *testing.T) {
	type Row struct {
		Time time.Time
	}

	testTime := time.Date(2024, 1, 15, 14, 30, 45, 123456789, time.UTC)

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[Row](buf)

	rows := []Row{{Time: testTime}}
	n, err := writer.Write(rows)
	if err != nil {
		t.Fatalf("failed to write: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected to write 1 row, wrote %d", n)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewReader(bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	var got Row
	if err := reader.Read(&got); err != nil {
		t.Fatalf("failed to read: %v", err)
	}

	if !got.Time.Equal(testTime) {
		t.Errorf("expected %v, got %v", testTime, got.Time)
	}
}

// TestTimeDurationRoundTrip tests end-to-end writing and reading of time.Duration values
func TestTimeDurationRoundTrip(t *testing.T) {
	type Row struct {
		Duration time.Duration
	}

	testDuration := 14*time.Hour + 30*time.Minute + 45*time.Second + 123456789*time.Nanosecond

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[Row](buf)

	rows := []Row{{Duration: testDuration}}
	n, err := writer.Write(rows)
	if err != nil {
		t.Fatalf("failed to write: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected to write 1 row, wrote %d", n)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewReader(bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	var got Row
	if err := reader.Read(&got); err != nil {
		t.Fatalf("failed to read: %v", err)
	}

	if got.Duration != testDuration {
		t.Errorf("expected %v, got %v", testDuration, got.Duration)
	}
}

// TestTimeDurationPointerRoundTrip tests that *time.Duration with time tag roundtrips correctly (issue #442)
func TestTimeDurationPointerRoundTrip(t *testing.T) {
	type Row struct {
		Duration *time.Duration `parquet:",time"`
	}

	testDuration := 14*time.Hour + 30*time.Minute + 45*time.Second + 123456789*time.Nanosecond

	// Test with non-nil value
	t.Run("non-nil", func(t *testing.T) {
		buf := new(bytes.Buffer)
		writer := NewGenericWriter[Row](buf)

		rows := []Row{{Duration: &testDuration}}
		n, err := writer.Write(rows)
		if err != nil {
			t.Fatalf("failed to write: %v", err)
		}
		if n != 1 {
			t.Fatalf("expected to write 1 row, wrote %d", n)
		}

		if err := writer.Close(); err != nil {
			t.Fatalf("failed to close writer: %v", err)
		}

		reader := NewReader(bytes.NewReader(buf.Bytes()))
		defer reader.Close()

		var got Row
		if err := reader.Read(&got); err != nil {
			t.Fatalf("failed to read: %v", err)
		}

		if got.Duration == nil {
			t.Fatal("expected non-nil duration, got nil")
		}
		if *got.Duration != testDuration {
			t.Errorf("expected %v, got %v", testDuration, *got.Duration)
		}
	})

	// Test with nil value
	t.Run("nil", func(t *testing.T) {
		buf := new(bytes.Buffer)
		writer := NewGenericWriter[Row](buf)

		rows := []Row{{Duration: nil}}
		n, err := writer.Write(rows)
		if err != nil {
			t.Fatalf("failed to write: %v", err)
		}
		if n != 1 {
			t.Fatalf("expected to write 1 row, wrote %d", n)
		}

		if err := writer.Close(); err != nil {
			t.Fatalf("failed to close writer: %v", err)
		}

		reader := NewReader(bytes.NewReader(buf.Bytes()))
		defer reader.Close()

		var got Row
		if err := reader.Read(&got); err != nil {
			t.Fatalf("failed to read: %v", err)
		}

		if got.Duration != nil {
			t.Errorf("expected nil duration, got %v", *got.Duration)
		}
	})

	// Test with mixed nil and non-nil values
	t.Run("mixed", func(t *testing.T) {
		buf := new(bytes.Buffer)
		writer := NewGenericWriter[Row](buf)

		dur1 := 5 * time.Minute
		dur2 := 10 * time.Hour

		rows := []Row{
			{Duration: &dur1},
			{Duration: nil},
			{Duration: &dur2},
		}
		n, err := writer.Write(rows)
		if err != nil {
			t.Fatalf("failed to write: %v", err)
		}
		if n != 3 {
			t.Fatalf("expected to write 3 rows, wrote %d", n)
		}

		if err := writer.Close(); err != nil {
			t.Fatalf("failed to close writer: %v", err)
		}

		reader := NewReader(bytes.NewReader(buf.Bytes()))
		defer reader.Close()

		// Row 0: non-nil
		var got0 Row
		if err := reader.Read(&got0); err != nil {
			t.Fatalf("failed to read row 0: %v", err)
		}
		if got0.Duration == nil || *got0.Duration != dur1 {
			t.Errorf("row 0: expected %v, got %v", dur1, got0.Duration)
		}

		// Row 1: nil
		var got1 Row
		if err := reader.Read(&got1); err != nil {
			t.Fatalf("failed to read row 1: %v", err)
		}
		if got1.Duration != nil {
			t.Errorf("row 1: expected nil, got %v", *got1.Duration)
		}

		// Row 2: non-nil
		var got2 Row
		if err := reader.Read(&got2); err != nil {
			t.Fatalf("failed to read row 2: %v", err)
		}
		if got2.Duration == nil || *got2.Duration != dur2 {
			t.Errorf("row 2: expected %v, got %v", dur2, got2.Duration)
		}
	})
}

// TestTimeTypesWithMultipleRows tests writing and reading multiple rows with time types
func TestTimeTypesWithMultipleRows(t *testing.T) {
	type Event struct {
		Timestamp time.Time
		Duration  time.Duration
		Name      string
	}

	events := []Event{
		{
			Timestamp: time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC),
			Duration:  5 * time.Minute,
			Name:      "event1",
		},
		{
			Timestamp: time.Date(2024, 1, 2, 15, 30, 0, 0, time.UTC),
			Duration:  10 * time.Hour,
			Name:      "event2",
		},
		{
			Timestamp: time.Date(2024, 1, 3, 9, 15, 30, 500000000, time.UTC),
			Duration:  2*time.Hour + 30*time.Minute,
			Name:      "event3",
		},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[Event](buf)

	n, err := writer.Write(events)
	if err != nil {
		t.Fatalf("failed to write: %v", err)
	}
	if n != len(events) {
		t.Fatalf("expected to write %d rows, wrote %d", len(events), n)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewReader(bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	for i, expected := range events {
		var got Event
		if err := reader.Read(&got); err != nil {
			t.Fatalf("failed to read row %d: %v", i, err)
		}

		if !got.Timestamp.Equal(expected.Timestamp) {
			t.Errorf("row %d: expected timestamp %v, got %v", i, expected.Timestamp, got.Timestamp)
		}
		if got.Duration != expected.Duration {
			t.Errorf("row %d: expected duration %v, got %v", i, expected.Duration, got.Duration)
		}
		if got.Name != expected.Name {
			t.Errorf("row %d: expected name %q, got %q", i, expected.Name, got.Name)
		}
	}
}

// TestTimeTypesWithMapIndirection tests the indirection case where we write
// map[string]any but the schema expects concrete time.Time and time.Duration types.
// This exercises the writeTime and writeDuration functions in writeValueFuncOfLeaf.
func TestTimeTypesWithMapIndirection(t *testing.T) {
	type Metadata struct {
		CreatedAt time.Time
		UpdatedAt time.Time
	}

	type Row struct {
		Metadata Metadata
	}

	type DynamicRow struct {
		Metadata map[string]any
	}

	schema := SchemaOf(new(Row))

	testTime1 := time.Date(2024, 1, 15, 10, 30, 45, 123456789, time.UTC)
	testTime2 := time.Date(2024, 2, 20, 15, 45, 30, 987654321, time.UTC)

	dynamicRows := []DynamicRow{
		{
			Metadata: map[string]any{
				"CreatedAt": testTime1,
				"UpdatedAt": testTime2,
			},
		},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[DynamicRow](buf, schema)

	n, err := writer.Write(dynamicRows)
	if err != nil {
		t.Fatalf("failed to write: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected to write 1 row, wrote %d", n)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewReader(bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	var got Row
	if err := reader.Read(&got); err != nil {
		t.Fatalf("failed to read: %v", err)
	}

	if !got.Metadata.CreatedAt.Equal(testTime1) {
		t.Errorf("expected CreatedAt %v, got %v", testTime1, got.Metadata.CreatedAt)
	}
	if !got.Metadata.UpdatedAt.Equal(testTime2) {
		t.Errorf("expected UpdatedAt %v, got %v", testTime2, got.Metadata.UpdatedAt)
	}
}

// TestDurationTypesWithMapIndirection tests time.Duration with map indirection
func TestDurationTypesWithMapIndirection(t *testing.T) {
	type Metrics struct {
		RequestDuration  time.Duration
		ProcessDuration  time.Duration
		ResponseDuration time.Duration
	}

	type Row struct {
		Metrics Metrics
	}

	type DynamicRow struct {
		Metrics map[string]any
	}

	schema := SchemaOf(new(Row))

	dynamicRows := []DynamicRow{
		{
			Metrics: map[string]any{
				"RequestDuration":  5 * time.Second,
				"ProcessDuration":  250 * time.Millisecond,
				"ResponseDuration": 10 * time.Millisecond,
			},
		},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[DynamicRow](buf, schema)

	n, err := writer.Write(dynamicRows)
	if err != nil {
		t.Fatalf("failed to write: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected to write 1 row, wrote %d", n)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewReader(bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	var got Row
	if err := reader.Read(&got); err != nil {
		t.Fatalf("failed to read: %v", err)
	}

	if got.Metrics.RequestDuration != 5*time.Second {
		t.Errorf("expected RequestDuration %v, got %v", 5*time.Second, got.Metrics.RequestDuration)
	}
	if got.Metrics.ProcessDuration != 250*time.Millisecond {
		t.Errorf("expected ProcessDuration %v, got %v", 250*time.Millisecond, got.Metrics.ProcessDuration)
	}
	if got.Metrics.ResponseDuration != 10*time.Millisecond {
		t.Errorf("expected ResponseDuration %v, got %v", 10*time.Millisecond, got.Metrics.ResponseDuration)
	}
}

// TestTimeAndDurationWithMapIndirection tests both time.Time and time.Duration together
func TestTimeAndDurationWithMapIndirection(t *testing.T) {
	type Event struct {
		Timestamp time.Time
		Duration  time.Duration
		Name      string
	}

	type Row struct {
		Event Event
	}

	type DynamicRow struct {
		Event map[string]any
	}

	schema := SchemaOf(new(Row))

	testTime := time.Date(2024, 3, 10, 14, 30, 0, 0, time.UTC)
	testDuration := 2*time.Hour + 15*time.Minute

	dynamicRows := []DynamicRow{
		{
			Event: map[string]any{
				"Timestamp": testTime,
				"Duration":  testDuration,
				"Name":      "test-event",
			},
		},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[DynamicRow](buf, schema)

	n, err := writer.Write(dynamicRows)
	if err != nil {
		t.Fatalf("failed to write: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected to write 1 row, wrote %d", n)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewReader(bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	var got Row
	if err := reader.Read(&got); err != nil {
		t.Fatalf("failed to read: %v", err)
	}

	if !got.Event.Timestamp.Equal(testTime) {
		t.Errorf("expected Timestamp %v, got %v", testTime, got.Event.Timestamp)
	}
	if got.Event.Duration != testDuration {
		t.Errorf("expected Duration %v, got %v", testDuration, got.Event.Duration)
	}
	if got.Event.Name != "test-event" {
		t.Errorf("expected Name %q, got %q", "test-event", got.Event.Name)
	}
}

// TestTimeWithDifferentTimestampUnits tests time.Time with different timestamp units (millis, micros, nanos)
func TestTimeWithDifferentTimestampUnits(t *testing.T) {
	testTime := time.Date(2024, 1, 15, 10, 30, 45, 123456789, time.UTC)

	tests := []struct {
		name    string
		schema  *Schema
		checkFn func(t *testing.T, got time.Time)
	}{
		{
			name:   "timestamp millis",
			schema: NewSchema("Row", Group{"Time": Timestamp(Millisecond)}),
			checkFn: func(t *testing.T, got time.Time) {
				// Millis precision loses sub-millisecond precision
				expected := testTime.Truncate(time.Millisecond)
				if !got.Equal(expected) {
					t.Errorf("expected %v, got %v", expected, got)
				}
			},
		},
		{
			name:   "timestamp micros",
			schema: NewSchema("Row", Group{"Time": Timestamp(Microsecond)}),
			checkFn: func(t *testing.T, got time.Time) {
				// Micros precision loses sub-microsecond precision
				expected := testTime.Truncate(time.Microsecond)
				if !got.Equal(expected) {
					t.Errorf("expected %v, got %v", expected, got)
				}
			},
		},
		{
			name:   "timestamp nanos",
			schema: NewSchema("Row", Group{"Time": Timestamp(Nanosecond)}),
			checkFn: func(t *testing.T, got time.Time) {
				if !got.Equal(testTime) {
					t.Errorf("expected %v, got %v", testTime, got)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			type Row struct {
				Time time.Time
			}

			type DynamicRow struct {
				Time any
			}

			buf := new(bytes.Buffer)
			writer := NewGenericWriter[DynamicRow](buf, tt.schema)

			n, err := writer.Write([]DynamicRow{{Time: testTime}})
			if err != nil {
				t.Fatalf("failed to write: %v", err)
			}
			if n != 1 {
				t.Fatalf("expected to write 1 row, wrote %d", n)
			}

			if err := writer.Close(); err != nil {
				t.Fatalf("failed to close writer: %v", err)
			}

			reader := NewReader(bytes.NewReader(buf.Bytes()))
			defer reader.Close()

			var got Row
			if err := reader.Read(&got); err != nil {
				t.Fatalf("failed to read: %v", err)
			}

			tt.checkFn(t, got.Time)
		})
	}
}

// TestTimeWithDateLogicalType tests time.Time with DATE logical type
func TestTimeWithDateLogicalType(t *testing.T) {
	testTime := time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC)

	type Row struct {
		Date time.Time
	}

	type DynamicRow struct {
		Date any
	}

	schema := NewSchema("Row", Group{"Date": Date()})

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[DynamicRow](buf, schema)

	n, err := writer.Write([]DynamicRow{{Date: testTime}})
	if err != nil {
		t.Fatalf("failed to write: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected to write 1 row, wrote %d", n)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewReader(bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	var got Row
	if err := reader.Read(&got); err != nil {
		t.Fatalf("failed to read: %v", err)
	}

	// DATE type only stores the date part, not time
	expected := time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC)
	if !got.Date.Equal(expected) {
		t.Errorf("expected %v, got %v", expected, got.Date)
	}
}

// TestTimeWithTimeLogicalType tests time.Time with TIME logical type
// Note: TIME type stores time-of-day only and doesn't round-trip well with time.Time.
// This test verifies that writing works without error. Reading TIME as time.Time
// is not a primary use case (use time.Duration or int64 instead).
func TestTimeWithTimeLogicalType(t *testing.T) {
	testTime := time.Date(2024, 1, 15, 14, 30, 45, 123456789, time.UTC)

	tests := []struct {
		name   string
		schema *Schema
	}{
		{
			name:   "time millis",
			schema: NewSchema("Row", Group{"Time": Time(Millisecond)}),
		},
		{
			name:   "time micros",
			schema: NewSchema("Row", Group{"Time": Time(Microsecond)}),
		},
		{
			name:   "time nanos",
			schema: NewSchema("Row", Group{"Time": Time(Nanosecond)}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			type DynamicRow struct {
				Time any
			}

			buf := new(bytes.Buffer)
			writer := NewGenericWriter[DynamicRow](buf, tt.schema)

			n, err := writer.Write([]DynamicRow{{Time: testTime}})
			if err != nil {
				t.Fatalf("failed to write: %v", err)
			}
			if n != 1 {
				t.Fatalf("expected to write 1 row, wrote %d", n)
			}

			if err := writer.Close(); err != nil {
				t.Fatalf("failed to close writer: %v", err)
			}

			// Verify the file was written successfully (has non-zero size)
			if buf.Len() == 0 {
				t.Fatal("no data was written")
			}
		})
	}
}

// TestDurationWithTimeLogicalType tests time.Duration with TIME logical type
// Note: Only TIME(NANOS) round-trips correctly with time.Duration. TIME(MILLIS) and TIME(MICROS)
// use INT32/INT64 which don't automatically convert units when reading back.
func TestDurationWithTimeLogicalType(t *testing.T) {
	testDuration := 14*time.Hour + 30*time.Minute + 45*time.Second + 123456789*time.Nanosecond

	tests := []struct {
		name          string
		schema        *Schema
		expected      time.Duration
		testRoundtrip bool
	}{
		{
			name:          "time millis",
			schema:        NewSchema("Row", Group{"Duration": Time(Millisecond)}),
			testRoundtrip: false, // INT32 doesn't round-trip with time.Duration
		},
		{
			name:          "time micros",
			schema:        NewSchema("Row", Group{"Duration": Time(Microsecond)}),
			testRoundtrip: false, // INT64 microseconds don't round-trip with time.Duration
		},
		{
			name:          "time nanos",
			schema:        NewSchema("Row", Group{"Duration": Time(Nanosecond)}),
			expected:      testDuration,
			testRoundtrip: true, // INT64 nanoseconds == time.Duration
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			type Row struct {
				Duration time.Duration
			}

			type DynamicRow struct {
				Duration any
			}

			buf := new(bytes.Buffer)
			writer := NewGenericWriter[DynamicRow](buf, tt.schema)

			n, err := writer.Write([]DynamicRow{{Duration: testDuration}})
			if err != nil {
				t.Fatalf("failed to write: %v", err)
			}
			if n != 1 {
				t.Fatalf("expected to write 1 row, wrote %d", n)
			}

			if err := writer.Close(); err != nil {
				t.Fatalf("failed to close writer: %v", err)
			}

			if !tt.testRoundtrip {
				// Just verify writing succeeded
				if buf.Len() == 0 {
					t.Fatal("no data was written")
				}
				return
			}

			reader := NewReader(bytes.NewReader(buf.Bytes()))
			defer reader.Close()

			var got Row
			if err := reader.Read(&got); err != nil {
				t.Fatalf("failed to read: %v", err)
			}

			if got.Duration != tt.expected {
				t.Errorf("expected %v, got %v", tt.expected, got.Duration)
			}
		})
	}
}

// TestIssue316WriteValueFuncOfMapWithInvalidValue tests that writeValueFuncOfMap
// handles invalid reflect.Value correctly (i.e., does not panic).
// This is a regression test for https://github.com/parquet-go/parquet-go/issues/316
func TestIssue316WriteValueFuncOfMapWithInvalidValue(t *testing.T) {
	// Create a MAP schema
	schema := NewSchema("test", Group{
		"data": Map(String(), String()),
	})

	columns := makeColumnBuffersForSchema(schema)

	_, writeFunc := writeValueFuncOf(0, schema.Fields()[0])

	// Test with invalid reflect.Value - this should not panic
	// Prior to the fix, this would panic with "reflect: call of reflect.Value.Len on zero Value"
	writeFunc(columns, columnLevels{}, reflect.Value{})

	// Verify that a null was written (empty map representation)
	if columns[0].Len() != 1 {
		t.Errorf("expected 1 row, got %d", columns[0].Len())
	}
}

func TestGenericWriterNilEmbeddedStructPointer(t *testing.T) {
	type Point struct {
		X int64 `parquet:"x"`
	}
	type Fields struct {
		Count    *int64           `parquet:"count,optional"`
		Name     *string          `parquet:"name,optional"`
		Point    *Point           `parquet:"point,optional"`
		List     []int64          `parquet:"list,list,optional"`
		Map      map[string]int64 `parquet:"map,optional"`
		Repeated []int64          `parquet:"repeated"`
		Required int64            `parquet:"required"`
	}
	type Embedded struct{ *Fields }
	type Record struct {
		ID int64 `parquet:"id"`
		*Embedded
	}
	type Direct struct {
		ID int64 `parquet:"id"`
		*Fields
	}
	type Result struct {
		ID int64 `parquet:"id"`
		Fields
	}

	full := Fields{
		Count: new(int64(42)), Name: new("hello"), Point: &Point{X: 3},
		List: []int64{1, 2}, Map: map[string]int64{"a": 4},
		Repeated: []int64{5, 6}, Required: 7,
	}
	zero := Fields{Count: new(int64(0)), Name: new(""), Point: &Point{}}
	rows := []any{
		Record{ID: 1, Embedded: &Embedded{Fields: &full}},
		Record{ID: 2},
		&Record{ID: 3, Embedded: &Embedded{}},
		Record{ID: 4, Embedded: &Embedded{Fields: &zero}},
		Record{ID: 5, Embedded: &Embedded{Fields: &Fields{Name: new("next")}}},
		Record{ID: 6},
		map[string]any{"id": int64(7)},
		Direct{ID: 8},
		Direct{ID: 9, Fields: &full},
	}
	want := []Result{
		{ID: 1, Fields: full},
		{ID: 2},
		{ID: 3},
		{ID: 4, Fields: zero},
		{ID: 5, Fields: Fields{Name: new("next")}},
		{ID: 6},
		{ID: 7},
		{ID: 8},
		{ID: 9, Fields: full},
	}
	// A repeated column has no null/empty distinction on readback.
	for i := range want {
		if want[i].Repeated == nil {
			want[i].Repeated = []int64{}
		}
	}

	var buf bytes.Buffer
	writer := NewGenericWriter[any](&buf, SchemaOf(Result{}))
	// A nil embedded pointer is a missing field group, not a reflection panic.
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("writing embedded struct pointers panicked: %v", p)
		}
	}()
	for _, row := range rows {
		if n, err := writer.Write([]any{row}); err != nil || n != 1 {
			t.Fatalf("Write: got (%d, %v), want (1, nil)", n, err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := Read[Result](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("round trip: got %#v, want %#v", got, want)
	}
	if rows[1].(Record).Embedded != nil || rows[2].(*Record).Fields != nil {
		t.Error("writing allocated a nil embedded pointer")
	}
	if full.Count == nil || *full.Count != 42 || zero.Count == nil || *zero.Count != 0 {
		t.Error("writing changed a promoted pointer field")
	}
}

func TestGenericWriterAnyPointerVsOptionalTag(t *testing.T) {
	tests := []struct {
		name   string
		schema *Schema
		data   any
	}{
		{
			name: "string_nil",
			schema: SchemaOf(struct {
				V string `parquet:"v,optional"`
			}{}),
			data: struct {
				V *string `parquet:"v"`
			}{V: nil},
		},
		{
			name: "string_value",
			schema: SchemaOf(struct {
				V string `parquet:"v,optional"`
			}{}),
			data: struct {
				V *string `parquet:"v"`
			}{V: new("hello")},
		},
		{
			name: "int32_nil",
			schema: SchemaOf(struct {
				V int32 `parquet:"v,optional"`
			}{}),
			data: struct {
				V *int32 `parquet:"v"`
			}{V: nil},
		},
		{
			name: "int32_value",
			schema: SchemaOf(struct {
				V int32 `parquet:"v,optional"`
			}{}),
			data: struct {
				V *int32 `parquet:"v"`
			}{V: new(int32(42))},
		},
		{
			name: "map_nil",
			schema: SchemaOf(struct {
				V map[string]string `parquet:"v,optional"`
			}{}),
			data: struct {
				V *map[string]string `parquet:"v"`
			}{V: nil},
		},
		{
			name: "map_value",
			schema: SchemaOf(struct {
				V map[string]string `parquet:"v,optional"`
			}{}),
			data: struct {
				V *map[string]string `parquet:"v"`
			}{V: &map[string]string{"k": "v"}},
		},
		{
			name: "map_non_nil_pointer_to_nil_map",
			schema: SchemaOf(struct {
				V map[string]string `parquet:"v,optional"`
			}{}),
			data: struct {
				V *map[string]string `parquet:"v"`
			}{V: new(map[string]string)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := new(bytes.Buffer)
			writer := NewGenericWriter[any](buf, tt.schema)
			_, err := writer.Write([]any{tt.data})
			if err != nil {
				t.Fatalf("error writing: %v", err)
			}
			if err := writer.Close(); err != nil {
				t.Fatalf("error closing writer: %v", err)
			}

			rows, err := Read[any](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatalf("error reading: %v", err)
			}
			if len(rows) != 1 {
				t.Fatalf("expected 1 row read, got %d", len(rows))
			}
		})
	}
}

// TestWriteOptionalZeroValues verifies the nullability of optional columns:
// value-type zeros are written as null, non-nil pointers to zero values are
// written as non-null values, and nil pointers are written as null.
func TestWriteOptionalZeroValues(t *testing.T) {
	tests := []struct {
		name       string
		schema     Node
		value      any
		expectNull bool
		expected   any
	}{
		{
			name:       "bool false",
			schema:     Optional(Leaf(BooleanType)),
			value:      false,
			expectNull: true,
		},
		{
			name:       "int32 zero",
			schema:     Optional(Leaf(Int32Type)),
			value:      int32(0),
			expectNull: true,
		},
		{
			name:       "int64 zero",
			schema:     Optional(Leaf(Int64Type)),
			value:      int64(0),
			expectNull: true,
		},
		{
			name:       "float32 zero",
			schema:     Optional(Leaf(FloatType)),
			value:      float32(0),
			expectNull: true,
		},
		{
			name:       "float64 zero",
			schema:     Optional(Leaf(DoubleType)),
			value:      float64(0),
			expectNull: true,
		},
		{
			name:       "empty string",
			schema:     Optional(Leaf(ByteArrayType)),
			value:      "",
			expectNull: true,
		},
		{
			name:       "empty byte slice",
			schema:     Optional(Leaf(ByteArrayType)),
			value:      []byte{},
			expectNull: false,
			expected:   "",
		},
		{
			name:       "nil pointer is null",
			schema:     Optional(Leaf(Int32Type)),
			value:      (*int32)(nil),
			expectNull: true,
		},
		{
			name:       "pointer to zero is not null",
			schema:     Optional(Leaf(Int32Type)),
			value:      new(int32(0)),
			expectNull: false,
			expected:   int32(0),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			columns := []ColumnBuffer{makeColumnBuffer(tt.schema, 0, 10)}
			_, writeFunc := writeValueFuncOf(0, tt.schema)

			val := reflect.ValueOf(tt.value)
			writeFunc(columns, columnLevels{}, val)

			optCol := columns[0].(*optionalColumnBuffer)
			if optCol.Len() != 1 {
				t.Fatalf("expected 1 row, got %d", optCol.Len())
			}

			isNull := optCol.rows.Slice()[0] == -1
			if isNull != tt.expectNull {
				t.Errorf("expected null=%v, got null=%v", tt.expectNull, isNull)
			}

			if !tt.expectNull {
				values := make([]Value, 1)
				n, err := optCol.base.ReadValuesAt(values, 0)
				if err != nil || n != 1 {
					t.Fatalf("failed to read value: %v", err)
				}
				checkValue(t, values[0], tt.expected)
			}
		})
	}
}

// TestGenericWriterStructOptionalZeroValues is an end-to-end test verifying
// that zero-valued optional value-type fields are written as null, while
// non-nil pointers to zero values are written as non-null.
func TestGenericWriterStructOptionalZeroValues(t *testing.T) {
	type ValueRecord struct {
		Bool    bool    `parquet:"bool,optional"`
		Int32   int32   `parquet:"int32,optional"`
		Int64   int64   `parquet:"int64,optional"`
		Float32 float32 `parquet:"float32,optional"`
		Float64 float64 `parquet:"float64,optional"`
		String  string  `parquet:"string,optional"`
	}
	type PtrRecord struct {
		Bool    *bool    `parquet:"bool,optional"`
		Int32   *int32   `parquet:"int32,optional"`
		Int64   *int64   `parquet:"int64,optional"`
		Float32 *float32 `parquet:"float32,optional"`
		Float64 *float64 `parquet:"float64,optional"`
		String  *string  `parquet:"string,optional"`
	}

	// Part 1: write zero values via value-type fields -> all written as null.
	buf := new(bytes.Buffer)
	writer := NewGenericWriter[ValueRecord](buf)
	if _, err := writer.Write([]ValueRecord{{}}); err != nil {
		t.Fatalf("error writing: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("error closing writer: %v", err)
	}

	ptrRows, err := Read[PtrRecord](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("error reading as PtrRecord: %v", err)
	}
	if len(ptrRows) != 1 {
		t.Fatalf("expected 1 PtrRecord row, got %d", len(ptrRows))
	}
	prow := ptrRows[0]
	if prow.Bool != nil {
		t.Errorf("Bool: expected nil (null), got %v", *prow.Bool)
	}
	if prow.Int32 != nil {
		t.Errorf("Int32: expected nil (null), got %v", *prow.Int32)
	}
	if prow.Int64 != nil {
		t.Errorf("Int64: expected nil (null), got %v", *prow.Int64)
	}
	if prow.Float32 != nil {
		t.Errorf("Float32: expected nil (null), got %v", *prow.Float32)
	}
	if prow.Float64 != nil {
		t.Errorf("Float64: expected nil (null), got %v", *prow.Float64)
	}
	if prow.String != nil {
		t.Errorf("String: expected nil (null), got %v", *prow.String)
	}

	// Part 2: write non-nil pointers to zero values -> all written as non-null.
	buf2 := new(bytes.Buffer)
	writer2 := NewGenericWriter[PtrRecord](buf2)
	if _, err := writer2.Write([]PtrRecord{{
		Bool:    new(false),
		Int32:   new(int32(0)),
		Int64:   new(int64(0)),
		Float32: new(float32(0)),
		Float64: new(float64(0)),
		String:  new(""),
	}}); err != nil {
		t.Fatalf("error writing PtrRecord: %v", err)
	}
	if err := writer2.Close(); err != nil {
		t.Fatalf("error closing PtrRecord writer: %v", err)
	}

	ptrRows2, err := Read[PtrRecord](bytes.NewReader(buf2.Bytes()), int64(buf2.Len()))
	if err != nil {
		t.Fatalf("error reading PtrRecord: %v", err)
	}
	if len(ptrRows2) != 1 {
		t.Fatalf("expected 1 PtrRecord row, got %d", len(ptrRows2))
	}
	prow2 := ptrRows2[0]
	if prow2.Bool == nil || *prow2.Bool != false {
		t.Errorf("Bool: expected false (non-null), got %v", prow2.Bool)
	}
	if prow2.Int32 == nil || *prow2.Int32 != 0 {
		t.Errorf("Int32: expected 0 (non-null), got %v", prow2.Int32)
	}
	if prow2.Int64 == nil || *prow2.Int64 != 0 {
		t.Errorf("Int64: expected 0 (non-null), got %v", prow2.Int64)
	}
	if prow2.Float32 == nil || *prow2.Float32 != 0 {
		t.Errorf("Float32: expected 0 (non-null), got %v", prow2.Float32)
	}
	if prow2.Float64 == nil || *prow2.Float64 != 0 {
		t.Errorf("Float64: expected 0 (non-null), got %v", prow2.Float64)
	}
	if prow2.String == nil || *prow2.String != "" {
		t.Errorf("String: expected empty (non-null), got %v", prow2.String)
	}
}

// TestGenericWriterMapStringAnyOptionalZeroValues verifies that values written
// via map[string]any to optional columns follow the same nullability rule as
// value-typed struct fields: zero values are null, non-zero values round-trip.
func TestGenericWriterMapStringAnyOptionalZeroValues(t *testing.T) {
	type Record struct {
		Bool    bool    `parquet:"bool,optional"`
		Int32   int32   `parquet:"int32,optional"`
		Float64 float64 `parquet:"float64,optional"`
		String  string  `parquet:"string,optional"`
	}

	schema := SchemaOf(Record{})

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[any](buf, schema)

	// Row 0: present zero values -> all written as null.
	_, err := writer.Write([]any{map[string]any{
		"bool":    false,
		"int32":   int32(0),
		"float64": float64(0),
		"string":  "",
	}})
	if err != nil {
		t.Fatalf("error writing zero values: %v", err)
	}

	// Row 1: only "bool":true present, rest missing -> bool is true, rest null.
	_, err = writer.Write([]any{map[string]any{
		"bool": true,
	}})
	if err != nil {
		t.Fatalf("error writing partial row: %v", err)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("error closing writer: %v", err)
	}

	type PtrRecord struct {
		Bool    *bool    `parquet:"bool,optional"`
		Int32   *int32   `parquet:"int32,optional"`
		Float64 *float64 `parquet:"float64,optional"`
		String  *string  `parquet:"string,optional"`
	}

	rows, err := Read[PtrRecord](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("error reading: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(rows))
	}

	// Row 0: zero values -> null
	r0 := rows[0]
	if r0.Bool != nil {
		t.Errorf("row 0 Bool: expected nil, got %v", *r0.Bool)
	}
	if r0.Int32 != nil {
		t.Errorf("row 0 Int32: expected nil, got %v", *r0.Int32)
	}
	if r0.Float64 != nil {
		t.Errorf("row 0 Float64: expected nil, got %v", *r0.Float64)
	}
	if r0.String != nil {
		t.Errorf("row 0 String: expected nil, got %v", *r0.String)
	}

	// Row 1: bool present (non-zero) round-trips, rest are null.
	r1 := rows[1]
	if r1.Bool == nil || *r1.Bool != true {
		t.Errorf("row 1 Bool: expected true, got %v", r1.Bool)
	}
	if r1.Int32 != nil {
		t.Errorf("row 1 Int32: expected nil, got %v", *r1.Int32)
	}
	if r1.Float64 != nil {
		t.Errorf("row 1 Float64: expected nil, got %v", *r1.Float64)
	}
	if r1.String != nil {
		t.Errorf("row 1 String: expected nil, got %v", *r1.String)
	}
}

func readRawRows(t *testing.T, buf *bytes.Buffer, n int) []Row {
	t.Helper()
	reader := NewReader(bytes.NewReader(buf.Bytes()))
	defer reader.Close()
	rows := make([]Row, n+1)
	got, err := reader.ReadRows(rows)
	if err != nil && err != io.EOF {
		t.Fatalf("read rows: %v", err)
	}
	for i := range rows[:got] {
		rows[i] = rows[i].Clone()
	}
	return rows[:got]
}

func TestGenericWriterMapStringAnyListOptionalNilPointer(t *testing.T) {
	schema := NewSchema("row", Group{"x": List(Optional(Int(32)))})
	buf := new(bytes.Buffer)
	writer := NewGenericWriter[map[string]any](buf, schema)
	if _, err := writer.Write([]map[string]any{{"x": []any{ptr(int32(7)), (*int32)(nil), ptr(int32(0))}}}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	want := []Row{{
		Int32Value(7).Level(0, 2, 0),
		NullValue().Level(1, 1, 0),
		Int32Value(0).Level(1, 2, 0),
	}}
	got := readRawRows(t, buf, len(want))
	if len(got) != len(want) || !got[0].Equal(want[0]) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestGenericWriterAnyFieldOptionalNilPointer(t *testing.T) {
	type Record struct {
		X any `parquet:"x"`
	}
	schema := NewSchema("row", Group{"x": Optional(Int(32))})
	buf := new(bytes.Buffer)
	writer := NewGenericWriter[Record](buf, schema)
	if _, err := writer.Write([]Record{{X: (*int32)(nil)}, {X: ptr(int32(5))}}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	want := []Row{
		{NullValue().Level(0, 0, 0)},
		{Int32Value(5).Level(0, 1, 0)},
	}
	got := readRawRows(t, buf, len(want))
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			t.Errorf("row %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestDeconstructInterfaceValues(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  Value
	}{
		{"optional zero", int32(0), Int32Value(0).Level(0, 1, 0)},
		{"optional nil pointer", (*int32)(nil), NullValue().Level(0, 0, 0)},
	}
	schema := NewSchema("row", Group{"x": Optional(Int(32))})
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := schema.Deconstruct(nil, map[string]any{"x": tt.value})
			if want := (Row{tt.want}); !got.Equal(want) {
				t.Errorf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestGenericWriterNilFieldOptionalShreddedVariant(t *testing.T) {
	type Record struct {
		X any `parquet:"x"`
	}
	shredded, err := ShreddedVariant(Int(32))
	if err != nil {
		t.Fatalf("shredded variant: %v", err)
	}
	schema := NewSchema("row", Group{"x": Optional(shredded)})
	buf := new(bytes.Buffer)
	writer := NewGenericWriter[Record](buf, schema)
	if _, err := writer.Write([]Record{{}}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	want := Row{
		NullValue().Level(0, 0, 0),
		NullValue().Level(0, 0, 1),
		NullValue().Level(0, 0, 2),
	}
	got := readRawRows(t, buf, 1)
	if len(got) != 1 || !got[0].Equal(want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestGenericWriterRawMessageNullOptionalList(t *testing.T) {
	type Record struct {
		X json.RawMessage `parquet:"x"`
	}
	schema := NewSchema("row", Group{"x": Optional(List(Int(32)))})
	buf := new(bytes.Buffer)
	writer := NewGenericWriter[Record](buf, schema)
	if _, err := writer.Write([]Record{{X: json.RawMessage("null")}}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	want := Row{
		NullValue().Level(0, 0, 0),
	}
	got := readRawRows(t, buf, 1)
	if len(got) != 1 || !got[0].Equal(want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestGenericWriterRawMessageNullOptionalMap(t *testing.T) {
	type Record struct {
		X json.RawMessage `parquet:"x"`
	}
	schema := NewSchema("row", Group{"x": Optional(Map(String(), Int(32)))})
	buf := new(bytes.Buffer)
	writer := NewGenericWriter[Record](buf, schema)
	if _, err := writer.Write([]Record{{X: json.RawMessage("null")}}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	want := Row{
		NullValue().Level(0, 0, 0),
		NullValue().Level(0, 0, 1),
	}
	got := readRawRows(t, buf, 1)
	if len(got) != 1 || !got[0].Equal(want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestGenericWriterAnyFieldOptionalShreddedVariantNilPointer(t *testing.T) {
	type Record struct {
		X any `parquet:"x"`
	}
	shredded, err := ShreddedVariant(Int(32))
	if err != nil {
		t.Fatalf("shredded variant: %v", err)
	}
	schema := NewSchema("row", Group{"x": Optional(shredded)})
	buf := new(bytes.Buffer)
	writer := NewGenericWriter[Record](buf, schema)
	if _, err := writer.Write([]Record{{X: (*int32)(nil)}}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	want := Row{
		NullValue().Level(0, 0, 0),
		NullValue().Level(0, 0, 1),
		NullValue().Level(0, 0, 2),
	}
	got := readRawRows(t, buf, 1)
	if len(got) != 1 || !got[0].Equal(want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestGenericWriterAnyFieldOptionalJSONNilPointer(t *testing.T) {
	type Record struct {
		X any `parquet:"x"`
	}
	schema := NewSchema("row", Group{"x": Optional(JSON())})
	buf := new(bytes.Buffer)
	writer := NewGenericWriter[Record](buf, schema)
	if _, err := writer.Write([]Record{{X: (*jsonlite.Value)(nil)}}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	want := Row{NullValue().Level(0, 0, 0)}
	got := readRawRows(t, buf, 1)
	if len(got) != 1 || !got[0].Equal(want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

// TestGenericWriterMapStringStringOptionalMissingKeys tests that map[string]string
// values written to optional string columns follow the same nullability rule as
// value-typed struct fields: both missing keys and present empty strings produce
// null; present non-empty strings round-trip as values.
func TestGenericWriterMapStringStringOptionalMissingKeys(t *testing.T) {
	type Record struct {
		Name  string `parquet:"name,optional"`
		Value string `parquet:"value,optional"`
	}

	schema := SchemaOf(Record{})

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[map[string]string](buf, schema)

	// Row 0: both keys present, value is empty string -> empty collapses to null
	_, err := writer.Write([]map[string]string{
		{"name": "test", "value": ""},
	})
	if err != nil {
		t.Fatalf("error writing: %v", err)
	}

	// Row 1: missing key -> null
	_, err = writer.Write([]map[string]string{
		{"name": "test2"},
	})
	if err != nil {
		t.Fatalf("error writing: %v", err)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("error closing writer: %v", err)
	}

	type PtrRecord struct {
		Name  *string `parquet:"name,optional"`
		Value *string `parquet:"value,optional"`
	}

	rows, err := Read[PtrRecord](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("error reading: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(rows))
	}

	// Row 0: name round-trips, present empty value is null.
	if rows[0].Name == nil || *rows[0].Name != "test" {
		t.Errorf("row 0 Name: expected 'test', got %v", rows[0].Name)
	}
	if rows[0].Value != nil {
		t.Errorf("row 0 Value: expected nil (null), got %q", *rows[0].Value)
	}

	// Row 1: missing key -> null
	if rows[1].Name == nil || *rows[1].Name != "test2" {
		t.Errorf("row 1 Name: expected 'test2', got %v", rows[1].Name)
	}
	if rows[1].Value != nil {
		t.Errorf("row 1 Value: expected nil (null), got %q", *rows[1].Value)
	}
}

// TestDeconstructOptionalZeroValues verifies row deconstruction nullability:
// value-type zero fields deconstruct as null (definitionLevel=0); non-nil
// pointers to zero values deconstruct as non-null (definitionLevel=1).
func TestDeconstructOptionalZeroValues(t *testing.T) {
	type ValueRecord struct {
		Bool    bool    `parquet:"bool,optional"`
		Int32   int32   `parquet:"int32,optional"`
		Float64 float64 `parquet:"float64,optional"`
		String  string  `parquet:"string,optional"`
	}

	schema := SchemaOf(ValueRecord{})
	deconstructed := schema.Deconstruct(make([]Value, 0, 4), ValueRecord{})
	if len(deconstructed) != 4 {
		t.Fatalf("expected 4 values, got %d", len(deconstructed))
	}
	for i, v := range deconstructed {
		if v.DefinitionLevel() != 0 {
			t.Errorf("value %d: expected definitionLevel=0 (null), got %d", i, v.DefinitionLevel())
		}
	}

	type PtrRecord struct {
		Bool    *bool    `parquet:"bool,optional"`
		Int32   *int32   `parquet:"int32,optional"`
		Float64 *float64 `parquet:"float64,optional"`
		String  *string  `parquet:"string,optional"`
	}

	ptrSchema := SchemaOf(PtrRecord{})
	ptrDeconstructed := ptrSchema.Deconstruct(make([]Value, 0, 4), PtrRecord{
		Bool:    new(false),
		Int32:   new(int32(0)),
		Float64: new(float64(0)),
		String:  new(""),
	})
	if len(ptrDeconstructed) != 4 {
		t.Fatalf("expected 4 values, got %d", len(ptrDeconstructed))
	}
	for i, v := range ptrDeconstructed {
		if v.DefinitionLevel() != 1 {
			t.Errorf("ptr value %d: expected definitionLevel=1 (non-null), got %d", i, v.DefinitionLevel())
		}
	}
	if ptrDeconstructed[0].Boolean() != false {
		t.Errorf("Bool: expected false, got %v", ptrDeconstructed[0].Boolean())
	}
	if ptrDeconstructed[1].Int32() != 0 {
		t.Errorf("Int32: expected 0, got %v", ptrDeconstructed[1].Int32())
	}
	if ptrDeconstructed[2].Double() != 0 {
		t.Errorf("Float64: expected 0, got %v", ptrDeconstructed[2].Double())
	}
	if string(ptrDeconstructed[3].ByteArray()) != "" {
		t.Errorf("String: expected empty, got %q", string(ptrDeconstructed[3].ByteArray()))
	}
}

func TestDeconstructOptionalListElements(t *testing.T) {
	tests := []struct {
		name  string
		elem  Node
		value any
		want  Row
	}{
		{
			name:  "leaf",
			elem:  Optional(Int(32)),
			value: []int32{7, 0, 9},
			want: Row{
				Int32Value(7).Level(0, 2, 0),
				NullValue().Level(1, 1, 0),
				Int32Value(9).Level(1, 2, 0),
			},
		},
		{
			name:  "group",
			elem:  Optional(Group{"a": Int(32), "b": String()}),
			value: []map[string]any{{"a": int32(1), "b": "x"}, nil, {"a": int32(3), "b": "z"}},
			want: Row{
				Int32Value(1).Level(0, 2, 0),
				NullValue().Level(1, 1, 0),
				Int32Value(3).Level(1, 2, 0),
				ByteArrayValue([]byte("x")).Level(0, 2, 1),
				NullValue().Level(1, 1, 1),
				ByteArrayValue([]byte("z")).Level(1, 2, 1),
			},
		},
		{
			name:  "list",
			elem:  Optional(List(Int(32))),
			value: [][]int32{{1, 2}, nil, {3}},
			want: Row{
				Int32Value(1).Level(0, 3, 0),
				Int32Value(2).Level(2, 3, 0),
				NullValue().Level(1, 1, 0),
				Int32Value(3).Level(1, 3, 0),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := NewSchema("row", Group{"x": List(tt.elem)})
			got := schema.Deconstruct(nil, map[string]any{"x": tt.value})
			if !got.Equal(tt.want) {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

//go:fix inline
func ptr[T any](v T) *T {
	return new(v)
}

// TestOptionalZeroValueIsNullValueType locks in the v0.27.0 contract: when an
// optional struct field has a Go value type (not a pointer) and is set to its
// zero value, the column writes null (definitionLevel=0). This test exists to
// prevent silent re-introduction of the regression that landed in v0.29.0
// (PR #480), where value-type zeros began round-tripping as non-null values.
func TestOptionalZeroValueIsNullValueType(t *testing.T) {
	t.Run("int32", func(t *testing.T) {
		type Record struct {
			V int32 `parquet:"v,optional"`
		}
		assertOptionalZeroIsNull[Record](t, Record{})
	})
	t.Run("int64", func(t *testing.T) {
		type Record struct {
			V int64 `parquet:"v,optional"`
		}
		assertOptionalZeroIsNull[Record](t, Record{})
	})
	t.Run("bool", func(t *testing.T) {
		type Record struct {
			V bool `parquet:"v,optional"`
		}
		assertOptionalZeroIsNull[Record](t, Record{})
	})
	t.Run("float64", func(t *testing.T) {
		type Record struct {
			V float64 `parquet:"v,optional"`
		}
		assertOptionalZeroIsNull[Record](t, Record{})
	})
	t.Run("string", func(t *testing.T) {
		type Record struct {
			V string `parquet:"v,optional"`
		}
		assertOptionalZeroIsNull[Record](t, Record{})
	})
	t.Run("time.Time", func(t *testing.T) {
		type Record struct {
			V time.Time `parquet:"v,optional,timestamp(microsecond)"`
		}
		assertOptionalZeroIsNull[Record](t, Record{})
	})
}

func assertOptionalZeroIsNull[T any](t *testing.T, row T) {
	t.Helper()
	buf := new(bytes.Buffer)
	writer := NewGenericWriter[T](buf)
	if _, err := writer.Write([]T{row}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	reader := NewReader(bytes.NewReader(buf.Bytes()))
	defer reader.Close()
	rows := make([]Row, 1)
	if _, err := reader.ReadRows(rows); err != nil && err != io.EOF {
		t.Fatalf("read rows: %v", err)
	}
	if len(rows[0]) != 1 {
		t.Fatalf("expected 1 column, got %d", len(rows[0]))
	}
	v := rows[0][0]
	if !v.IsNull() {
		t.Errorf("expected null, got definitionLevel=%d value=%v", v.DefinitionLevel(), v)
	}
}

// TestIssue417MapStructOptionalField tests that GenericWriter[any] can write
// maps with struct values where the schema uses value fields with optional tag
// but the data uses pointer fields for the same purpose.
// See https://github.com/parquet-go/parquet-go/issues/417
func TestIssue417MapStructOptionalField(t *testing.T) {
	type SchemaNestedStruct struct {
		NestedInt32 int32 `parquet:"nested_int32,optional"`
	}
	type SchemaRow struct {
		Data map[string]SchemaNestedStruct `parquet:"data"`
	}

	type DataNestedStruct struct {
		NestedInt32 *int32 `parquet:"nested_int32"`
	}
	type DataRow struct {
		Data map[string]DataNestedStruct `parquet:"data"`
	}

	schema := SchemaOf(SchemaRow{})

	intVal := int32(42)
	data := []any{
		&DataRow{
			Data: map[string]DataNestedStruct{
				"key1": {NestedInt32: &intVal},
				"key2": {NestedInt32: nil},
			},
		},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[any](buf, schema)
	_, err := writer.Write(data)
	if err != nil {
		t.Fatalf("error writing: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("error closing writer: %v", err)
	}

	rows, err := Read[SchemaRow](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("error reading: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}

	row := rows[0]
	if len(row.Data) != 2 {
		t.Fatalf("expected 2 map entries, got %d", len(row.Data))
	}

	if key1, ok := row.Data["key1"]; !ok {
		t.Errorf("expected key1 to exist")
	} else if key1.NestedInt32 != 42 {
		t.Errorf("expected key1.NestedInt32 = 42, got %v", key1.NestedInt32)
	}

	if key2, ok := row.Data["key2"]; !ok {
		t.Errorf("expected key2 to exist")
	} else if key2.NestedInt32 != 0 {
		t.Errorf("expected key2.NestedInt32 = 0 (nil value), got %v", key2.NestedInt32)
	}
}

// TestGenericWriterNilInRequiredRepeatedValues tests that nil values written to
// the required elements of a list or the required values of a map are written
// as zero values, and that the values of the following rows are not shifted.
func TestGenericWriterNilInRequiredRepeatedValues(t *testing.T) {
	type Record struct {
		List []int64          `parquet:"list,list"`
		Map  map[string]int64 `parquet:"map"`
	}

	schema := SchemaOf(Record{})

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[any](buf, schema)
	_, err := writer.Write([]any{
		map[string]any{
			"list": []any{nil},
			"map":  map[string]any{"a": nil},
		},
		map[string]any{
			"list": []any{int64(1), int64(2)},
			"map":  map[string]any{"b": int64(3)},
		},
	})
	if err != nil {
		t.Fatalf("failed to write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	rows, err := Read[Record](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("failed to read: %v", err)
	}

	expected := []Record{
		{List: []int64{0}, Map: map[string]int64{"a": 0}},
		{List: []int64{1, 2}, Map: map[string]int64{"b": 3}},
	}
	if !reflect.DeepEqual(expected, rows) {
		t.Errorf("rows mismatch:\nexpected: %+v\ngot: %+v", expected, rows)
	}
}

// TestUnaddressableByteArray tests that [N]byte values written through
// GenericWriter[any] with map[string]any rows do not panic. Values extracted
// from an interface or a map are unaddressable, and reflect.Value.Bytes
// panics on unaddressable arrays.
//
// https://github.com/parquet-go/parquet-go/issues/593
func TestUnaddressableByteArray(t *testing.T) {
	tests := []struct {
		name   string
		node   Node
		value  any
		expect []byte
	}{
		{
			name:   "uuid",
			node:   UUID(),
			value:  [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
			expect: []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		},
		{
			name:   "fixed length byte array",
			node:   Leaf(FixedLenByteArrayType(4)),
			value:  [4]byte{1, 2, 3, 4},
			expect: []byte{1, 2, 3, 4},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := NewSchema("t", Group{"v": Optional(tt.node)})

			buf := new(bytes.Buffer)
			writer := NewGenericWriter[any](buf, schema)
			if _, err := writer.Write([]any{map[string]any{"v": tt.value}}); err != nil {
				t.Fatalf("failed to write: %v", err)
			}
			if err := writer.Close(); err != nil {
				t.Fatalf("failed to close writer: %v", err)
			}

			type Row struct {
				V []byte `parquet:"v,optional"`
			}
			rows, err := Read[Row](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatalf("failed to read: %v", err)
			}
			if len(rows) != 1 {
				t.Fatalf("expected 1 row, got %d", len(rows))
			}
			if !bytes.Equal(rows[0].V, tt.expect) {
				t.Errorf("expected %v, got %v", tt.expect, rows[0].V)
			}
		})
	}
}

// TestWriteMapWithCollectionValues tests that slices and maps nested in the
// values of an untyped map are written to LIST and MAP columns.
func TestWriteMapWithCollectionValues(t *testing.T) {
	integers := List(Leaf(Int64Type))

	tests := []struct {
		name  string
		node  Node
		value map[string]any
	}{
		{
			name:  "list",
			node:  integers,
			value: map[string]any{"a": []any{int64(1), int64(2)}, "b": []any{}, "c": []any{int64(3)}},
		},
		{
			name:  "optional list",
			node:  Optional(List(Optional(Leaf(Int64Type)))),
			value: map[string]any{"a": []any{int64(1), nil, int64(2)}, "b": []any{}, "c": nil},
		},
		{
			name:  "list of lists",
			node:  List(integers),
			value: map[string]any{"a": []any{[]any{int64(1), int64(2)}, []any{int64(3)}}},
		},
		{
			name:  "list of groups",
			node:  List(Group{"x": Leaf(Int64Type), "y": Optional(String())}),
			value: map[string]any{"a": []any{map[string]any{"x": int64(1), "y": "z"}, map[string]any{"x": int64(2), "y": nil}}},
		},
		{
			name:  "list in group",
			node:  Group{"x": Leaf(Int64Type), "y": integers},
			value: map[string]any{"a": map[string]any{"x": int64(1), "y": []any{int64(2), int64(3)}}},
		},
		{
			name:  "map",
			node:  Map(String(), Leaf(Int64Type)),
			value: map[string]any{"a": map[string]any{"x": int64(1), "y": int64(2)}, "b": map[string]any{}},
		},
		{
			name:  "no lists",
			node:  integers,
			value: map[string]any{},
		},
		{
			name:  "no maps",
			node:  Map(String(), Leaf(Int64Type)),
			value: map[string]any{},
		},
		{
			name:  "no groups with maps",
			node:  Group{"x": Map(String(), String())},
			value: map[string]any{},
		},
		{
			name:  "map of lists",
			node:  Map(String(), integers),
			value: map[string]any{"a": map[string]any{"x": []any{int64(1), int64(2)}}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := NewSchema("test", Group{"m": Map(String(), test.node)})
			want := map[string]any{"m": test.value}

			writers := map[string]func(io.Writer) error{
				"GenericWriter": func(w io.Writer) error {
					writer := NewGenericWriter[any](w, schema)
					if _, err := writer.Write([]any{want}); err != nil {
						return err
					}
					return writer.Close()
				},
				"Writer": func(w io.Writer) error {
					writer := NewWriter(w, schema)
					if err := writer.Write(want); err != nil {
						return err
					}
					return writer.Close()
				},
			}

			for name, write := range writers {
				t.Run(name, func(t *testing.T) {
					buf := new(bytes.Buffer)
					if err := write(buf); err != nil {
						t.Fatal(err)
					}
					rows, err := Read[any](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
					if err != nil {
						t.Fatal(err)
					}
					if len(rows) != 1 || !reflect.DeepEqual(rows[0], any(want)) {
						t.Errorf("got  %v\nwant %v", rows, want)
					}
				})
			}
		})
	}
}

// TestWriteMapWithListValuesOfStruct tests that map values of a Go slice type
// are written to a LIST column by Writer.
func TestWriteMapWithListValuesOfStruct(t *testing.T) {
	type model struct {
		M map[string][]float64 `parquet:"m" parquet-value:",list"`
	}
	want := model{M: map[string][]float64{"a": {1.5, 2.5}, "b": {3.5}}}

	buf := new(bytes.Buffer)
	writer := NewWriter(buf, SchemaOf(want))
	if err := writer.Write(want); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	rows, err := Read[model](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || !reflect.DeepEqual(rows[0], want) {
		t.Errorf("got  %v\nwant %v", rows, want)
	}
}

// TestWriteMapWithSchemaStructValues tests that a nested map can be given in
// the Go type of its schema node, a struct holding a slice of entries.
func TestWriteMapWithSchemaStructValues(t *testing.T) {
	type entry struct {
		Key   string `parquet:"key"`
		Value int64  `parquet:"value"`
	}
	type entries struct {
		KeyValue []entry `parquet:"key_value"`
	}
	type entryPointers struct {
		KeyValue []*entry `parquet:"key_value"`
	}
	type key struct {
		Key string `parquet:"key"`
	}
	type keys struct {
		KeyValue []key `parquet:"key_value"`
	}

	type mapEntries struct {
		KeyValue []map[string]any `parquet:"key_value"`
	}
	type interfaceEntries struct {
		KeyValue []any `parquet:"key_value"`
		Extra    int
	}
	type keyArray struct {
		KeyValue [1]key `parquet:"key_value"`
	}
	type untaggedEntries struct {
		KeyValue []entry
	}

	integers := Map(String(), Leaf(Int64Type))
	tests := []struct {
		name  string
		node  Node
		value any
		want  map[string]any
	}{
		{
			name:  "entries",
			node:  integers,
			value: map[string]entries{"a": {KeyValue: []entry{{"x", 1}, {"y", 2}}}, "b": {}},
			want:  map[string]any{"a": map[string]any{"x": int64(1), "y": int64(2)}, "b": map[string]any{}},
		},
		{
			name:  "entry pointers",
			node:  integers,
			value: map[string]entryPointers{"a": {KeyValue: []*entry{{"x", 1}, {"y", 2}}}},
			want:  map[string]any{"a": map[string]any{"x": int64(1), "y": int64(2)}},
		},
		{
			name:  "entries as maps",
			node:  integers,
			value: map[string]mapEntries{"a": {KeyValue: []map[string]any{{"key": "x", "value": int64(3)}}}},
			want:  map[string]any{"a": map[string]any{"x": int64(3)}},
		},
		{
			name:  "entries as interfaces",
			node:  integers,
			value: map[string]interfaceEntries{"a": {KeyValue: []any{entry{"x", 3}}}},
			want:  map[string]any{"a": map[string]any{"x": int64(3)}},
		},
		{
			name:  "untagged entries",
			node:  integers,
			value: map[string]untaggedEntries{"a": {KeyValue: []entry{{"x", 3}}}},
			want:  map[string]any{"a": map[string]any{"x": int64(3)}},
		},
		{
			name:  "key array",
			node:  mapNode{Group{"key_value": Repeated(Group{"key": String()})}},
			value: map[string]keyArray{"a": {KeyValue: [1]key{{"x"}}}},
			want:  map[string]any{"a": []any{"x"}},
		},
		{
			name:  "keys only",
			node:  mapNode{Group{"key_value": Repeated(Group{"key": String()})}},
			value: map[string]keys{"a": {KeyValue: []key{{"x"}, {"y"}}}, "b": {}},
			want:  map[string]any{"a": []any{"x", "y"}, "b": []any{}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := NewSchema("test", Group{"m": Map(String(), test.node)})
			row := map[string]any{"m": test.value}

			writers := map[string]func(io.Writer) error{
				"GenericWriter": func(w io.Writer) error {
					writer := NewGenericWriter[any](w, schema)
					if _, err := writer.Write([]any{row}); err != nil {
						return err
					}
					return writer.Close()
				},
				"Writer": func(w io.Writer) error {
					writer := NewWriter(w, schema)
					if err := writer.Write(row); err != nil {
						return err
					}
					return writer.Close()
				},
			}

			for name, write := range writers {
				t.Run(name, func(t *testing.T) {
					buf := new(bytes.Buffer)
					if err := write(buf); err != nil {
						t.Fatal(err)
					}
					rows, err := Read[any](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
					if err != nil {
						t.Fatal(err)
					}
					if want := map[string]any{"m": test.want}; len(rows) != 1 || !reflect.DeepEqual(rows[0], any(want)) {
						t.Errorf("got  %v\nwant %v", rows, want)
					}
				})
			}
		})
	}
}

// TestWriteMapWithLogicalTypesNextToList tests that values stored next to a
// list in a map value are converted to the logical type of their column.
func TestWriteMapWithLogicalTypesNextToList(t *testing.T) {
	schema := NewSchema("test", Group{"m": Map(String(), Group{
		"list":  List(Leaf(Int64Type)),
		"time":  Timestamp(Millisecond),
		"price": Decimal(2, 18, Int64Type),
	})})
	at := time.Date(2026, 1, 2, 3, 4, 5, 678e6, time.UTC)

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[any](buf, schema)
	if _, err := writer.Write([]any{map[string]any{"m": map[string]any{
		"a": map[string]any{"list": []any{int64(1)}, "time": at, "price": 12.34},
	}}}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	type value struct {
		List  []int64 `parquet:"list,list"`
		Time  int64   `parquet:"time,timestamp(millisecond)"`
		Price int64   `parquet:"price,decimal(2:18)"`
	}
	type model struct {
		M map[string]value `parquet:"m"`
	}
	rows, err := Read[model](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	want := []model{{M: map[string]value{"a": {List: []int64{1}, Time: at.UnixMilli(), Price: 1234}}}}
	if !reflect.DeepEqual(rows, want) {
		t.Errorf("got  %+v\nwant %+v", rows, want)
	}
}
