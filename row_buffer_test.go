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

func TestRowBufferMissingColumnIndex(t *testing.T) {
	type row struct {
		K int64
		V int32
	}
	sorting := parquet.SortingRowGroupConfig(parquet.SortingColumns(parquet.Ascending("K")))
	buffer := parquet.NewRowBuffer[row](sorting)
	if _, err := buffer.Write([]row{{1, 2}}); err != nil {
		t.Fatal(err)
	}

	for _, group := range []parquet.RowGroup{buffer, parquet.MultiRowGroup(buffer, buffer)} {
		index, err := group.ColumnChunks()[0].ColumnIndex()
		if index != nil || !errors.Is(err, parquet.ErrMissingColumnIndex) {
			t.Fatalf("%T: ColumnIndex returned %v, %v; want nil, ErrMissingColumnIndex", group, index, err)
		}
	}

	merged, err := parquet.MergeRowGroups([]parquet.RowGroup{buffer, buffer}, sorting)
	if err != nil {
		t.Fatal(err)
	}
	merged, err = parquet.MergeRowGroups([]parquet.RowGroup{merged, buffer}, sorting)
	if err != nil {
		t.Fatal(err)
	}
	reader := parquet.NewGenericRowGroupReader[row](merged)
	defer reader.Close()
	want := []row{{1, 2}, {1, 2}, {1, 2}}
	if got := readAll(t, reader); !reflect.DeepEqual(got, want) {
		t.Fatalf("merged rows: got %v, want %v", got, want)
	}
}

func TestRowBufferCopyRowsAfterClose(t *testing.T) {
	type row struct{ V int64 }
	src := parquet.NewRowBuffer[row]()
	if _, err := src.Write([]row{{1}, {2}}); err != nil {
		t.Fatal(err)
	}
	rows := src.Rows()
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}

	dst := parquet.NewRowBuffer[row]()
	if n, err := parquet.CopyRows(dst, rows); n != 0 || err != nil {
		t.Fatalf("CopyRows from closed rows returned %d, %v; want 0, nil", n, err)
	}
	if n := dst.NumRows(); n != 0 {
		t.Fatalf("CopyRows from closed rows wrote %d rows", n)
	}
}

func TestRowBufferMissingOffsetIndex(t *testing.T) {
	type row struct {
		K int64
		V int32
	}

	for _, n := range []int{0, 1, 8} {
		t.Run(fmt.Sprintf("rows=%d", n), func(t *testing.T) {
			buffer := parquet.NewRowBuffer[row]()
			rows := make([]row, n)
			for i := range rows {
				rows[i] = row{K: int64(i), V: int32(i)}
			}
			if n > 0 {
				if _, err := buffer.Write(rows); err != nil {
					t.Fatal(err)
				}
			}

			for _, group := range []parquet.RowGroup{buffer, parquet.MultiRowGroup(buffer, buffer)} {
				index, err := group.ColumnChunks()[0].OffsetIndex()
				if index != nil || !errors.Is(err, parquet.ErrMissingOffsetIndex) {
					t.Fatalf("%T: OffsetIndex returned %v, %v; want nil, ErrMissingOffsetIndex", group, index, err)
				}
			}

			if n == 0 {
				return
			}
			reader := parquet.NewGenericRowGroupReader[row](buffer)
			defer reader.Close()
			if got := readAll(t, reader); !reflect.DeepEqual(got, rows) {
				t.Fatalf("buffer rows: got %v, want %v", got, rows)
			}
		})
	}
}

func TestRowBufferRepeatedBooleanData(t *testing.T) {
	type row struct{ Values []bool }
	buffer := parquet.NewRowBuffer[row]()
	_, err := buffer.Write([]row{
		{Values: []bool{true, false, true, true}},
		{},
		{Values: []bool{false, true, false, true, true}},
		{Values: make([]bool, 15)},
		{Values: []bool{true}},
		{Values: make([]bool, 8)},
	})
	if err != nil {
		t.Fatal(err)
	}
	pages := buffer.ColumnChunks()[0].Pages()
	defer pages.Close()
	page, err := pages.ReadPage()
	if err != nil {
		t.Fatal(err)
	}
	defer parquet.Release(page)
	data := page.Data()
	if got, want := data.Boolean(), []byte{0xad, 0x01, 0x00, 0x01, 0x00}; !bytes.Equal(got, want) {
		t.Fatalf("packed booleans: got %x, want %x", got, want)
	}
}

func TestRowBufferReadValues(t *testing.T) {
	type row struct {
		Head   int32
		Values []int32
		Tail   string
	}
	t.Run("repeated", func(t *testing.T) {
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
	})
	for _, api := range []string{"page", "chunk"} {
		t.Run(api, func(t *testing.T) {
			type row struct {
				Prefix []int32
				Value  int32
				Tail   int32
			}
			buffer := parquet.NewRowBuffer[row]()
			buffer.Write([]row{{[]int32{1}, 7, 9}, {[]int32{2, 3, 4}, 7, 9}})
			chunk := buffer.ColumnChunks()[1]
			pages := chunk.Pages()
			defer pages.Close()
			page, err := pages.ReadPage()
			if err != nil {
				t.Fatal(err)
			}
			reader := page.Values()
			if api == "chunk" {
				r := parquet.NewColumnChunkValueReader(chunk)
				defer r.Close()
				reader = r
			}
			var values [1]parquet.Value
			n, err := reader.ReadValues(values[:])
			if n != 1 || err != nil {
				t.Fatalf("ReadValues: got %d, %v before EOF", n, err)
			}
			got := append(parquet.Row(nil), values[:n]...)

			// The retained reader must finish this column before returning,
			// rather than resume its offset in the row swapped into its place.
			ready, resume := make(chan struct{}), make(chan struct{})
			type result struct {
				values parquet.Row
				err    error
			}
			done := make(chan result)
			go func(r parquet.ValueReader) {
				close(ready)
				<-resume
				var dst [8]parquet.Value
				n, err := r.ReadValues(dst[:])
				done <- result{dst[:n], err}
			}(reader)
			<-ready
			buffer.Swap(0, 1)
			close(resume)
			next := <-done
			if next.err != nil && next.err != io.EOF {
				t.Fatal(next.err)
			}
			got = append(got, next.values...)
			want := parquet.Int32Value(7).Level(0, 0, 1)
			assertEqualValues(t, 1, []parquet.Value{want, want}, got)
			if n, err := reader.ReadValues(values[:]); n != 0 || err != io.EOF {
				t.Fatalf("ReadValues: got %d, %v after EOF", n, err)
			}
		})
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

func TestRowBufferReadValuesUnordered(t *testing.T) {
	buffer := parquet.NewRowBuffer[any](parquet.NewSchema("row", parquet.Group{
		"head": parquet.Repeated(parquet.Int(32)),
		"tail": parquet.Repeated(parquet.Int(32)),
	}))
	rows := []parquet.Row{
		{parquet.Int32Value(10).Level(0, 1, 0), parquet.Int32Value(20).Level(0, 1, 1), parquet.Int32Value(11).Level(1, 1, 0)},
		{parquet.Int32Value(30).Level(0, 1, 1), parquet.Int32Value(40).Level(0, 1, 0), parquet.Int32Value(31).Level(1, 1, 1)},
	}
	// Resume repeatedly through a longer run of interleaved columns.
	var interleaved parquet.Row
	for i := range 32 {
		repetition := min(i, 1)
		interleaved = append(interleaved,
			parquet.Int32Value(int32(i)).Level(repetition, 1, 0),
			parquet.Int32Value(int32(100+i)).Level(repetition, 1, 1))
	}
	rows = append(rows, interleaved)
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
