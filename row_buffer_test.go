package parquet_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"reflect"
	"sort"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding"
)

func TestRowBuffer(t *testing.T) {
	testRowBuffer[booleanColumn](t)
	testRowBuffer[int8Column](t)
	testRowBuffer[int16Column](t)
	testRowBuffer[int32Column](t)
	testRowBuffer[uint8Column](t)
	testRowBuffer[uint16Column](t)
	testRowBuffer[int64Column](t)
	testRowBuffer[int96Column](t)
	testRowBuffer[floatColumn](t)
	testRowBuffer[doubleColumn](t)
	testRowBuffer[byteArrayColumn](t)
	testRowBuffer[fixedLenByteArrayColumn](t)
	testRowBuffer[stringColumn](t)
	testRowBuffer[indexedStringColumn](t)
	testRowBuffer[uuidColumn](t)
	testRowBuffer[timeColumn](t)
	testRowBuffer[timeInMillisColumn](t)
	testRowBuffer[mapColumn](t)
	testRowBuffer[decimalColumn](t)
	testRowBuffer[addressBook](t)
	testRowBuffer[contact](t)
	testRowBuffer[listColumn2](t)
	testRowBuffer[listColumn1](t)
	testRowBuffer[listColumn0](t)
	testRowBuffer[nestedListColumn1](t)
	testRowBuffer[nestedListColumn](t)
	testRowBuffer[*contact](t)
	testRowBuffer[paddedBooleanColumn](t)
	testRowBuffer[optionalInt32Column](t)
	testRowBuffer[repeatedInt32Column](t)

	for _, test := range bufferTests {
		t.Run(test.scenario, func(t *testing.T) {
			for _, mod := range [...]struct {
				scenario string
				function func(parquet.Node) parquet.Node
			}{
				{scenario: "optional", function: parquet.Optional},
				{scenario: "repeated", function: parquet.Repeated},
				{scenario: "required", function: parquet.Required},
			} {
				t.Run(mod.scenario, func(t *testing.T) {
					for _, ordering := range [...]struct {
						scenario string
						sorting  parquet.SortingColumn
						sortFunc func(parquet.Type, []parquet.Value)
					}{
						{scenario: "unordered", sorting: nil, sortFunc: unordered},
						{scenario: "ascending", sorting: parquet.Ascending("data"), sortFunc: ascending},
						{scenario: "descending", sorting: parquet.Descending("data"), sortFunc: descending},
					} {
						t.Run(ordering.scenario, func(t *testing.T) {
							schema := parquet.NewSchema("test", parquet.Group{
								"data": mod.function(parquet.Leaf(test.typ)),
							})

							options := []parquet.RowGroupOption{
								schema,
							}

							if ordering.sorting != nil {
								options = append(options,
									parquet.SortingRowGroupConfig(
										parquet.SortingColumns(ordering.sorting),
									),
								)
							}

							content := new(bytes.Buffer)
							buffer := parquet.NewRowBuffer[any](options...)

							for _, values := range test.values {
								t.Run("", func(t *testing.T) {
									defer content.Reset()
									defer buffer.Reset()
									fields := schema.Fields()
									testRowBufferAny(t, fields[0], buffer, &parquet.Plain, values, ordering.sortFunc)
								})
							}
						})
					}
				})
			}
		})
	}
}

func testRowBuffer[Row any](t *testing.T) {
	var model Row
	t.Run(reflect.TypeOf(model).Name(), func(t *testing.T) {
		err := quickCheck(func(rows []Row) bool {
			if err := testRowBufferRows(rows); err != nil {
				t.Error(err)
				return false
			}
			return true
		})
		if err != nil {
			t.Error(err)
		}
	})
}

func testRowBufferRows[Row any](rows []Row) error {
	setNullPointers(rows)
	buffer := parquet.NewRowBuffer[Row]()
	_, err := buffer.Write(rows)
	if err != nil {
		return err
	}
	reader := parquet.NewGenericRowGroupReader[Row](buffer)
	result := make([]Row, len(rows))
	n, err := reader.Read(result)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if n < len(rows) {
		return fmt.Errorf("not enough values were read: want=%d got=%d", len(rows), n)
	}
	if !reflect.DeepEqual(rows, result) {
		return fmt.Errorf("rows mismatch:\nwant: %#v\ngot:  %#v", rows, result)
	}
	return nil
}

func testRowBufferAny(t *testing.T, node parquet.Node, buffer *parquet.RowBuffer[any], encoding encoding.Encoding, values []any, sortFunc sortFunc) {
	repetitionLevel := 0
	definitionLevel := 0
	if !node.Required() {
		definitionLevel = 1
	}

	minValue := parquet.Value{}
	maxValue := parquet.Value{}
	batch := make([]parquet.Value, len(values))
	for i := range values {
		batch[i] = parquet.ValueOf(values[i]).Level(repetitionLevel, definitionLevel, 0)
	}

	for i := range batch {
		_, err := buffer.WriteRows([]parquet.Row{batch[i : i+1]})
		if err != nil {
			t.Fatalf("writing value to row group: %v", err)
		}
	}

	numRows := buffer.NumRows()
	if numRows != int64(len(batch)) {
		t.Fatalf("number of rows mismatch: want=%d got=%d", len(batch), numRows)
	}

	typ := node.Type()
	for _, value := range batch {
		if minValue.IsNull() || typ.Compare(value, minValue) < 0 {
			minValue = value
		}
		if maxValue.IsNull() || typ.Compare(value, maxValue) > 0 {
			maxValue = value
		}
	}

	sortFunc(typ, batch)
	sort.Sort(buffer)

	pages := buffer.ColumnChunks()[0].Pages()
	page, err := pages.ReadPage()
	defer pages.Close()

	if err == io.EOF {
		if numRows != 0 {
			t.Fatalf("no pages found in row buffer despite having %d rows", numRows)
		} else {
			return
		}
	}

	numValues := page.NumValues()
	if numValues != int64(len(batch)) {
		t.Fatalf("number of values mistmatch: want=%d got=%d", len(batch), numValues)
	}

	numNulls := page.NumNulls()
	if numNulls != 0 {
		t.Fatalf("number of nulls mismatch: want=0 got=%d", numNulls)
	}

	min, max, hasBounds := page.Bounds()
	if !hasBounds && numRows > 0 {
		t.Fatal("page bounds are missing")
	}
	if !parquet.Equal(min, minValue) {
		t.Fatalf("min value mismatch: want=%v got=%v", minValue, min)
	}
	if !parquet.Equal(max, maxValue) {
		t.Fatalf("max value mismatch: want=%v got=%v", maxValue, max)
	}

	// We write a single value per row, so num values = num rows for all pages
	// including repeated ones, which makes it OK to slice the pages using the
	// number of values as a proxy for the row indexes.
	halfValues := numValues / 2

	for _, test := range [...]struct {
		scenario string
		values   []parquet.Value
		reader   parquet.ValueReader
	}{
		{"page", batch, page.Values()},
		{"head", batch[:halfValues], page.Slice(0, halfValues).Values()},
		{"tail", batch[halfValues:], page.Slice(halfValues, numValues).Values()},
	} {
		v := [1]parquet.Value{}
		i := 0

		for {
			n, err := test.reader.ReadValues(v[:])
			if n > 0 {
				if n != 1 {
					t.Fatalf("reading value from %q reader returned the wrong count: want=1 got=%d", test.scenario, n)
				}
				if i < len(test.values) {
					if !parquet.Equal(v[0], test.values[i]) {
						t.Fatalf("%q value at index %d mismatches: want=%v got=%v", test.scenario, i, test.values[i], v[0])
					}
				}
				i++
			}
			if err != nil {
				if err == io.EOF {
					break
				}
				t.Fatalf("reading value from %q reader: %v", test.scenario, err)
			}
		}

		if i != len(test.values) {
			t.Errorf("wrong number of values read from %q reader: want=%d got=%d", test.scenario, len(test.values), i)
		}
	}
}

func TestRowBufferReadValues(t *testing.T) {
	type row struct {
		Head   int32
		Values []int32
		Tail   string
	}
	for _, numRows := range []int{1, 2, 5, 100} {
		for _, length := range []int{0, 1, 2, 3, 5} {
			buffer := parquet.NewRowBuffer[row]()
			var rows []parquet.Row
			for i := range numRows {
				r := row{Head: int32(i), Tail: fmt.Sprint(i)}
				for j := range length {
					r.Values = append(r.Values, int32(10*i+j))
				}
				rows = append(rows, buffer.Schema().Deconstruct(nil, &r))
			}
			if _, err := buffer.WriteRows(rows); err != nil {
				t.Fatal(err)
			}
			for column, chunk := range buffer.ColumnChunks() {
				var want []parquet.Value
				for _, r := range rows {
					for _, v := range r {
						if v.Column() == column {
							want = append(want, v)
						}
					}
				}
				pages := chunk.Pages()
				page, err := pages.ReadPage()
				if err != nil {
					t.Fatal(err)
				}
				pages.Close()
				for _, size := range []int{1, 2, 3, 4, 7, 16, 42, 64, 170} {
					reader := page.Values()
					values := make([]parquet.Value, size)
					var got []parquet.Value
					for {
						n, err := reader.ReadValues(values)
						got = append(got, values[:n]...)
						if err == io.EOF {
							break
						}
						if err != nil || n == 0 {
							t.Fatalf("ReadValues: got %d, %v before EOF", n, err)
						}
					}
					if len(got) != len(want) {
						t.Fatalf("rows=%d length=%d buffer=%d column=%d: got %d values, want %d", numRows, length, size, column, len(got), len(want))
					}
					assertEqualValues(t, column, want, got)
				}
			}
		}
	}
}

func TestRowBufferRepeatedRowGroupReader(t *testing.T) {
	rows := make([]repeatedInt32Column, 100)
	for i := range rows {
		rows[i].Values = []int32{int32(10 * i), int32(10*i + 1), int32(10*i + 2)}
	}
	buffer := parquet.NewRowBuffer[repeatedInt32Column]()
	if _, err := buffer.Write(rows); err != nil {
		t.Fatal(err)
	}

	t.Run("row-group", func(t *testing.T) {
		reader := parquet.NewRowGroupRowReader(buffer)
		defer reader.Close()
		got := make([]parquet.Row, len(rows))
		n, err := reader.ReadRows(got)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		want := make([]parquet.Row, len(rows))
		for i := range rows {
			want[i] = buffer.Schema().Deconstruct(nil, &rows[i])
		}
		assertEqualRows(t, want, got[:n])
	})

	t.Run("async", func(t *testing.T) {
		reader := parquet.NewGenericRowGroupReader[repeatedInt32Column](parquet.AsyncRowGroup(buffer))
		defer reader.Close()
		got := make([]repeatedInt32Column, len(rows))
		n, err := reader.Read(got)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(rows, got[:n]) {
			t.Fatalf("rows mismatch: want=%v got=%v", rows, got[:n])
		}
	})
	t.Run("seek", func(t *testing.T) {
		for _, group := range []parquet.RowGroup{buffer, parquet.AsyncRowGroup(buffer)} {
			reader := parquet.NewGenericRowGroupReader[repeatedInt32Column](group)
			for _, index := range []int64{1, 56, 100, 0} {
				if err := reader.SeekToRow(index); err != nil {
					t.Fatal(err)
				}
				got := make([]repeatedInt32Column, len(rows))
				n, err := reader.Read(got)
				if err != nil && err != io.EOF {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(rows[index:], got[:n]) {
					t.Fatalf("row %d: want=%v got=%v", index, rows[index:], got[:n])
				}
			}
			if err := reader.Close(); err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestRowBufferReadValuesViews(t *testing.T) {
	type row struct {
		Head []int32
		Tail int32
	}
	buffer := parquet.NewRowBuffer[row]()
	if _, err := buffer.Write([]row{
		{Head: []int32{1}, Tail: 2},
		{Head: []int32{3}, Tail: 4},
		{Head: []int32{5}, Tail: 6},
	}); err != nil {
		t.Fatal(err)
	}
	rowSnapshot := buffer.Rows()
	defer rowSnapshot.Close()
	pages := buffer.ColumnChunks()[0].Pages()
	snapshot, err := pages.ReadPage()
	if err != nil {
		t.Fatal(err)
	}
	defer pages.Close()
	snapshot = snapshot.Slice(0, 1)

	values := buffer.Schema().Deconstruct(nil, &row{Head: []int32{10, 11}, Tail: 12})
	if _, err := buffer.WriteRows([]parquet.Row{{values[0], values[2], values[1]}}); err != nil {
		t.Fatal(err)
	}
	buffer.Swap(0, 3)
	var expected [1]parquet.Row
	if _, err := rowSnapshot.ReadRows(expected[:]); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	var want []parquet.Value
	for _, value := range expected[0] {
		if value.Column() == 0 {
			want = append(want, value)
		}
	}
	clone := snapshot.(interface{ Clone() parquet.Page }).Clone()
	for _, test := range []struct {
		name string
		page parquet.Page
	}{
		{"snapshot", snapshot},
		{"slice", snapshot.Slice(0, 1)},
		{"clone", clone},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.name == "clone" {
				buffer.Reset()
			}
			var repetitionLevels, definitionLevels []byte
			for _, value := range want {
				repetitionLevels = append(repetitionLevels, byte(value.RepetitionLevel()))
				definitionLevels = append(definitionLevels, byte(value.DefinitionLevel()))
			}
			if !bytes.Equal(repetitionLevels, test.page.RepetitionLevels()) {
				t.Fatal("repetition levels mismatch")
			}
			if !bytes.Equal(definitionLevels, test.page.DefinitionLevels()) {
				t.Fatal("definition levels mismatch")
			}
			reader := test.page.Values()
			var got []parquet.Value
			var dst [1]parquet.Value
			for {
				n, err := reader.ReadValues(dst[:])
				got = append(got, dst[:n]...)
				if err == io.EOF {
					break
				}
				if err != nil || n == 0 {
					t.Fatalf("ReadValues: got %d, %v before EOF", n, err)
				}
			}
			assertEqualValues(t, 0, want, got)
		})
	}
}

func TestRowBufferReadValuesAfterSwap(t *testing.T) {
	buffer := parquet.NewRowBuffer[repeatedInt32Column]()
	rows := []repeatedInt32Column{{Values: []int32{10, 11, 12, 13, 14}}, {Values: []int32{20}}}
	if _, err := buffer.Write(rows); err != nil {
		t.Fatal(err)
	}
	pages := buffer.ColumnChunks()[0].Pages()
	defer pages.Close()
	page, err := pages.ReadPage()
	if err != nil {
		t.Fatal(err)
	}
	reader := page.Values()
	var values [3]parquet.Value
	if n, err := reader.ReadValues(values[:]); n != len(values) || err != nil {
		t.Fatalf("first read: %d, %v", n, err)
	}
	buffer.Swap(0, 1)
	n, err := reader.ReadValues(values[:])
	if n != len(values) || (err != nil && err != io.EOF) {
		t.Fatalf("read after Swap: %d, %v", n, err)
	}
	want := buffer.Schema().Deconstruct(nil, &rows[0])
	assertEqualValues(t, 0, want[:len(values)], values[:n])
}

func TestRowBufferZeroValue(t *testing.T) {
	var buffer parquet.RowBuffer[any]
	want := []parquet.Row{{parquet.Int32Value(1).Level(0, 0, 0), parquet.Int32Value(2).Level(0, 0, 1)}}
	for range 2 {
		if _, err := buffer.WriteRows(want); err != nil {
			t.Fatal(err)
		}
		reader := buffer.Rows()
		got := make([]parquet.Row, len(want))
		n, err := reader.ReadRows(got)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		assertEqualRows(t, want, got[:n])
		reader.Close()
		buffer.Reset()
	}
}

func TestRowBufferWriteRowsCopiesUnorderedValues(t *testing.T) {
	type rowType struct {
		Head [][]byte
		Tail [][2]byte
	}
	buffer := parquet.NewRowBuffer[rowType]()
	data := [][]byte{[]byte("a0"), []byte("b0"), []byte("a1"), []byte("b1")}
	row := parquet.Row{
		parquet.ByteArrayValue(data[0]).Level(0, 1, 0),
		parquet.FixedLenByteArrayValue(data[1]).Level(0, 1, 1),
		parquet.ByteArrayValue(data[2]).Level(1, 1, 0),
		parquet.FixedLenByteArrayValue(data[3]).Level(1, 1, 1),
	}
	want := []parquet.Row{row.Clone(), row.Clone()}
	if _, err := buffer.WriteRows([]parquet.Row{row, row}); err != nil {
		t.Fatal(err)
	}
	for _, value := range data {
		for i := range value {
			value[i] = 'x'
		}
	}
	reader := buffer.Rows()
	defer reader.Close()
	got := make([]parquet.Row, len(want))
	n, err := reader.ReadRows(got)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	assertEqualRows(t, want, got[:n])
}

func TestRowBufferReadValuesUnordered(t *testing.T) {
	buffer := parquet.NewRowBuffer[any](parquet.NewSchema("row", parquet.Group{
		"head": parquet.Repeated(parquet.Int(32)),
		"tail": parquet.Repeated(parquet.Int(32)),
	}))
	rows := []parquet.Row{
		{parquet.Int32Value(10).Level(0, 1, 0), parquet.Int32Value(20).Level(0, 1, 1), parquet.Int32Value(11).Level(1, 1, 0)},
		{parquet.Int32Value(30).Level(0, 1, 1), parquet.Int32Value(40).Level(0, 1, 0), parquet.Int32Value(31).Level(1, 1, 1)},
	}
	if _, err := buffer.WriteRows(rows); err != nil {
		t.Fatal(err)
	}
	for column, chunk := range buffer.ColumnChunks() {
		reader := parquet.NewColumnChunkValueReader(chunk)
		defer reader.Close()
		var got, want []parquet.Value
		for _, row := range rows {
			for _, value := range row {
				if value.Column() == column {
					want = append(want, value)
				}
			}
		}
		var values [1]parquet.Value
		for {
			n, err := reader.ReadValues(values[:])
			got = append(got, values[:n]...)
			if err == io.EOF {
				break
			}
			if err != nil || n == 0 {
				t.Fatalf("ReadValues: got %d, %v before EOF", n, err)
			}
		}
		assertEqualValues(t, column, want, got)
	}
}

func TestRowBufferReadValuesUnorderedRun(t *testing.T) {
	buffer := parquet.NewRowBuffer[any](parquet.NewSchema("row", parquet.Group{
		"head": parquet.Repeated(parquet.Int(32)),
		"tail": parquet.Repeated(parquet.Int(32)),
	}))
	row := parquet.Row{
		parquet.Int32Value(10).Level(0, 1, 0),
		parquet.Int32Value(20).Level(0, 1, 1),
		parquet.Int32Value(21).Level(1, 1, 1),
		parquet.Int32Value(11).Level(1, 1, 0),
		parquet.Int32Value(22).Level(1, 1, 1),
		parquet.Int32Value(23).Level(1, 1, 1),
	}
	if _, err := buffer.WriteRows([]parquet.Row{row}); err != nil {
		t.Fatal(err)
	}
	reader := parquet.NewColumnChunkValueReader(buffer.ColumnChunks()[0])
	defer reader.Close()
	var values [1]parquet.Value
	for _, want := range []parquet.Value{row[0], row[3]} {
		n, err := reader.ReadValues(values[:])
		if n != 1 || (err != nil && err != io.EOF) {
			t.Fatalf("ReadValues: got %d, %v", n, err)
		}
		assertEqualValues(t, 0, []parquet.Value{want}, values[:n])
	}
	if n, err := reader.ReadValues(values[:]); n != 0 || err != io.EOF {
		t.Fatalf("ReadValues: got %d, %v; want EOF", n, err)
	}
}

func BenchmarkSortRowBuffer(b *testing.B) {
	type Row struct {
		I0 int64
		I1 int64
		I2 int64
		I3 int64
		I4 int64
		I5 int64
		I6 int64
		I7 int64
		I8 int64
		I9 int64
		ID [16]byte
	}

	buffer := parquet.NewRowBuffer[Row](
		parquet.SortingRowGroupConfig(
			parquet.SortingColumns(
				parquet.Ascending("ID"),
			),
		),
	)

	rows := make([]Row, 10e3)
	prng := rand.New(rand.NewSource(0))

	for i := range rows {
		binary.LittleEndian.PutUint64(rows[i].ID[:8], uint64(i))
		binary.LittleEndian.PutUint64(rows[i].ID[8:], ^uint64(i))
	}

	buffer.Write(rows)

	for b.Loop() {
		for range 10 {
			buffer.Swap(prng.Intn(len(rows)), prng.Intn(len(rows)))
		}

		sort.Sort(buffer)
	}
}

func BenchmarkMergeRowBuffers(b *testing.B) {
	type Row struct {
		ID int64 `parquet:"id"`
	}

	const (
		numBuffers       = 100
		numRowsPerBuffer = 10000
	)

	rows := [numBuffers][numRowsPerBuffer]Row{}
	nextID := int64(0)
	for i := range numRowsPerBuffer {
		for j := range numBuffers {
			rows[j][i].ID = nextID
			nextID++
		}
	}

	options := []parquet.RowGroupOption{
		parquet.SortingRowGroupConfig(
			parquet.SortingColumns(
				parquet.Ascending("id"),
			),
		),
	}

	rowGroups := make([]parquet.RowGroup, numBuffers)
	for i := range rowGroups {
		buffer := parquet.NewRowBuffer[Row](options...)
		buffer.Write(rows[i][:])
		rowGroups[i] = buffer
	}

	merge, err := parquet.MergeRowGroups(rowGroups, options...)
	if err != nil {
		b.Fatal(err)
	}

	for b.Loop() {
		rows := merge.Rows()
		_, err := parquet.CopyRows(discardRows{}, rows)
		rows.Close()
		if err != nil {
			b.Fatal(err)
		}
	}
}

type discardRows struct{}

func (discardRows) WriteRows(rows []parquet.Row) (int, error) {
	return len(rows), nil
}
