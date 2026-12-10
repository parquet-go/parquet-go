package parquet_test

import (
	"bytes"
	"io"
	"reflect"
	"slices"
	"sort"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestBufferReadValuesAt(t *testing.T) {
	type element struct{ Value *int32 }
	type row struct {
		Optional *int32
		Repeated []element
	}
	schema := parquet.SchemaOf(new(row))
	for _, api := range []string{"Buffer", "GenericBuffer"} {
		for column, name := range []string{"optional", "repeated"} {
			t.Run(api+"/"+name, func(t *testing.T) {
				for size := 1; size <= 6; size++ {
					for mask := 0; mask < 1<<size; mask++ {
						rows := make([]row, size)
						var want []parquet.Value
						for i := range rows {
							if mask&(1<<i) != 0 {
								value := int32(11 * (i + 1))
								rows[i].Optional = &value
							}
							rows[i].Repeated = []element{{rows[i].Optional}, {rows[i].Optional}}
							for _, v := range schema.Deconstruct(nil, &rows[i]) {
								if v.Column() == column {
									want = append(want, v)
								}
							}
						}
						var columns []parquet.ColumnBuffer
						if api == "Buffer" {
							buf := parquet.NewBuffer(schema)
							for i := range rows {
								if err := buf.Write(&rows[i]); err != nil {
									t.Fatal(err)
								}
							}
							columns = buf.ColumnBuffers()
						} else {
							buf := parquet.NewGenericBuffer[row]()
							if _, err := buf.Write(rows); err != nil {
								t.Fatal(err)
							}
							columns = buf.ColumnBuffers()
						}
						for offset := 0; offset < len(want); offset++ {
							for length := 0; length <= len(want)+1; length++ {
								sentinel := parquet.Int32Value(-1).Level(0, 0, column)
								values := make([]parquet.Value, length+1)
								for i := range values {
									values[i] = sentinel
								}
								var n int
								var err error
								func() {
									defer func() {
										if p := recover(); p != nil {
											t.Fatalf("size=%d mask=%b offset=%d length=%d: ReadValuesAt panicked: %v", size, mask, offset, length, p)
										}
									}()
									n, err = columns[column].ReadValuesAt(values[:length], int64(offset))
								}()
								count := min(length, len(want)-offset)
								if n != count || err != nil {
									t.Fatalf("size=%d mask=%b offset=%d length=%d: read (%d, %v), want (%d, nil)", size, mask, offset, length, n, err, count)
								}
								for i, got := range values {
									expected := sentinel
									if i < count {
										expected = want[offset+i]
									}
									if !reflect.DeepEqual(got, expected) {
										t.Fatalf("size=%d mask=%b offset=%d length=%d value[%d]: got %#v, want %#v", size, mask, offset, length, i, got, expected)
									}
								}
							}
						}
					}
				}
			})
		}
	}
}

func TestOptionalReadValuesAtShapes(t *testing.T) {
	type inner struct {
		Name *string
	}
	type row struct {
		Nested *inner
		Flag   *bool
		Name   *string `parquet:"name,dict,optional"`
		Fixed  *[8]byte
	}
	present := "here"
	empty := ""
	fixed := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	flag := true
	rows := []row{
		{Nested: &inner{Name: &present}, Flag: &flag, Name: &present, Fixed: &fixed},
		{},
		{Nested: &inner{}, Name: &empty},
		{Nested: &inner{Name: &present}, Flag: &flag, Name: &present, Fixed: &fixed},
	}
	schema := parquet.SchemaOf(new(row))
	buf := parquet.NewGenericBuffer[row]()
	if _, err := buf.Write(rows); err != nil {
		t.Fatal(err)
	}
	columns := buf.ColumnBuffers()
	for column := range columns {
		var want []parquet.Value
		for i := range rows {
			for _, v := range schema.Deconstruct(nil, &rows[i]) {
				if v.Column() == column {
					want = append(want, v)
				}
			}
		}
		got := make([]parquet.Value, len(want))
		n, err := columns[column].ReadValuesAt(got, 0)
		if err != nil || n != len(want) {
			t.Fatalf("column %d: read (%d,%v), want %d", column, n, err, len(want))
		}
		for i := range got {
			if !sameReadValue(got[i], want[i]) {
				t.Fatalf("column %d value %d\ngot  %#v\nwant %#v", column, i, got[i], want[i])
			}
		}
		if len(want) < 2 {
			continue
		}
		tail := make([]parquet.Value, len(want)-1)
		n, err = columns[column].ReadValuesAt(tail, 1)
		if err != nil || n != len(tail) {
			t.Fatalf("column %d tail: n=%d err=%v", column, n, err)
		}
		for i := range tail {
			if !sameReadValue(tail[i], want[1+i]) {
				t.Fatalf("column %d tail value %d\ngot  %#v\nwant %#v", column, i, tail[i], want[1+i])
			}
		}
	}
}

func sameReadValue(a, b parquet.Value) bool {
	if a.Kind() != b.Kind() || a.DefinitionLevel() != b.DefinitionLevel() || a.RepetitionLevel() != b.RepetitionLevel() || a.Column() != b.Column() || a.IsNull() != b.IsNull() {
		return false
	}
	if a.IsNull() {
		return true
	}
	switch a.Kind() {
	case parquet.Boolean:
		return a.Boolean() == b.Boolean()
	case parquet.Int32:
		return a.Int32() == b.Int32()
	case parquet.Int64:
		return a.Int64() == b.Int64()
	case parquet.Float:
		return a.Float() == b.Float()
	case parquet.Double:
		return a.Double() == b.Double()
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return bytes.Equal(a.ByteArray(), b.ByteArray())
	default:
		return reflect.DeepEqual(a, b)
	}
}

func BenchmarkBufferReadValuesAt(b *testing.B) {
	type row struct {
		Optional *int32
		Repeated []int32
	}
	rows := make([]row, 100_000)
	for i := range rows {
		value := int32(i)
		rows[i] = row{Optional: &value, Repeated: []int32{value}}
	}
	buf := parquet.NewGenericBuffer[row]()
	if _, err := buf.Write(rows); err != nil {
		b.Fatal(err)
	}
	for column, name := range []string{"optional", "repeated"} {
		for _, mode := range []string{"whole-column", "tail"} {
			b.Run(name+"/"+mode, func(b *testing.B) {
				col := buf.ColumnBuffers()[column]
				length := int(col.NumValues())
				if mode == "tail" {
					length = 1024
				}
				values := make([]parquet.Value, length)
				offset := col.NumValues() - int64(length)
				b.ReportAllocs()
				for b.Loop() {
					if n, err := col.ReadValuesAt(values, offset); n != len(values) || err != nil {
						b.Fatalf("read (%d,%v)", n, err)
					}
				}
			})
		}
	}
}

func TestBufferReadValuesAtReordered(t *testing.T) {
	type element struct{ Value *int32 }
	type group struct{ Values []int64 }
	type row struct {
		Key      int64
		Optional *element
		Name     *string `parquet:",dict"`
		Values   []element
		Words    []string `parquet:",dict"`
		Groups   []group
	}
	x, y := int32(10), int32(20)
	name, empty := "name", ""
	rows := []row{
		{Key: 4, Optional: &element{&y}, Name: &name, Values: []element{{&y}, {}, {&x}}, Words: []string{"four", ""}, Groups: []group{{[]int64{40, 41}}, {}}},
		{Key: 1},
		{Key: 3, Optional: &element{}, Name: &empty, Values: []element{{}, {&x}}, Words: []string{"three"}, Groups: []group{{}, {[]int64{30}}}},
		{Key: 2, Optional: &element{&x}, Values: []element{{}}, Words: []string{"", "two"}, Groups: []group{{[]int64{20, 21, 22}}}},
	}
	schema := parquet.SchemaOf(new(row))
	for _, api := range []string{"Buffer", "GenericBuffer"} {
		for _, order := range []string{"written", "ascending", "descending"} {
			t.Run(api+"/"+order, func(t *testing.T) {
				var buf interface {
					sort.Interface
					ColumnBuffers() []parquet.ColumnBuffer
				}
				config := parquet.SortingRowGroupConfig(parquet.SortingColumns(parquet.Ascending("Key")))
				if api == "Buffer" {
					b := parquet.NewBuffer(schema, config)
					for i := range rows {
						if err := b.Write(&rows[i]); err != nil {
							t.Fatal(err)
						}
					}
					buf = b
				} else {
					b := parquet.NewGenericBuffer[row](config)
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
				want := make([][]parquet.Value, len(buf.ColumnBuffers()))
				for i := range expected {
					for _, v := range schema.Deconstruct(nil, &expected[i]) {
						want[v.Column()] = append(want[v.Column()], v)
					}
				}
				columns := buf.ColumnBuffers()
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
										sentinel := parquet.Int32Value(-1)
										values := make([]parquet.Value, length+1)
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
											if !sameReadValue(got, expected) {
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
					values := make([]parquet.Value, len(want[column]))
					if n, err := col.Page().Values().ReadValues(values); n != len(values) || (err != nil && err != io.EOF) {
						t.Fatalf("page read: n=%d err=%v", n, err)
					}
					for i, got := range values {
						if !sameReadValue(got, want[column][i]) {
							t.Fatalf("page column=%d value=%d: got %#v, want %#v", column, i, got, want[column][i])
						}
					}
				}
			})
		}
	}
}
