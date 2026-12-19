package parquet_test

import (
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding"
)

var dictionaryTypes = [...]parquet.Type{
	parquet.BooleanType,
	parquet.Int32Type,
	parquet.Int64Type,
	parquet.Int96Type,
	parquet.FloatType,
	parquet.DoubleType,
	parquet.ByteArrayType,
	parquet.FixedLenByteArrayType(10),
	parquet.FixedLenByteArrayType(16),
	parquet.Uint(32).Type(),
	parquet.Uint(64).Type(),
}

func TestDictionary(t *testing.T) {
	for _, typ := range dictionaryTypes {
		for _, numValues := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 17, 1e2, 1e3, 1e4} {
			t.Run(fmt.Sprintf("%s/N=%d", typ, numValues), func(t *testing.T) {
				testDictionary(t, typ, numValues)
			})
		}
	}
}

func testDictionary(t *testing.T, typ parquet.Type, numValues int) {
	const columnIndex = 1

	dict := typ.NewDictionary(columnIndex, 0, typ.NewValues(nil, nil))
	values := make([]parquet.Value, numValues)
	indexes := make([]int32, numValues)
	lookups := make([]parquet.Value, numValues)

	f := randValueFuncOf(typ)
	r := rand.New(rand.NewSource(int64(numValues)))

	for i := range values {
		values[i] = f(r)
		values[i] = values[i].Level(0, 0, columnIndex)
	}

	mapping := make(map[int32]parquet.Value, numValues)

	for i := 0; i < numValues; {
		j := min(i+((numValues-i)/2+1), numValues)

		dict.Insert(indexes[i:j], values[i:j])

		for k, v := range values[i:j] {
			mapping[indexes[i+k]] = v
		}

		for _, index := range indexes[i:j] {
			if index < 0 || index >= int32(dict.Len()) {
				t.Fatalf("index out of bounds: %d", index)
			}
		}

		// second insert is a no-op since all the values are already in the dictionary
		lastDictLen := dict.Len()
		dict.Insert(indexes[i:j], values[i:j])

		if dict.Len() != lastDictLen {
			for k, index := range indexes[i:j] {
				if index >= int32(len(mapping)) {
					t.Log(values[i+k])
				}
			}

			t.Fatalf("%d values were inserted on the second pass", dict.Len()-len(mapping))
		}

		r.Shuffle(j-i, func(a, b int) {
			indexes[a+i], indexes[b+i] = indexes[b+i], indexes[a+i]
		})

		dict.Lookup(indexes[i:j], lookups[i:j])

		for lookupIndex, valueIndex := range indexes[i:j] {
			want := mapping[valueIndex]
			got := lookups[lookupIndex+i]

			if !parquet.DeepEqual(want, got) {
				t.Fatalf("wrong value looked up at index %d: want=%#v got=%#v", valueIndex, want, got)
			}
		}

		minValue := values[i]
		maxValue := values[i]

		for _, value := range values[i+1 : j] {
			switch {
			case typ.Compare(value, minValue) < 0:
				minValue = value
			case typ.Compare(value, maxValue) > 0:
				maxValue = value
			}
		}

		lowerBound, upperBound := dict.Bounds(indexes[i:j])
		if !parquet.DeepEqual(lowerBound, minValue) {
			t.Errorf("wrong lower bound between indexes %d and %d: want=%#v got=%#v", i, j, minValue, lowerBound)
		}
		if !parquet.DeepEqual(upperBound, maxValue) {
			t.Errorf("wrong upper bound between indexes %d and %d: want=%#v got=%#v", i, j, maxValue, upperBound)
		}

		i = j
	}

	for i := range lookups {
		lookups[i] = parquet.Value{}
	}

	dict.Lookup(indexes, lookups)

	for lookupIndex, valueIndex := range indexes {
		want := mapping[valueIndex]
		got := lookups[lookupIndex]

		if !parquet.Equal(want, got) {
			t.Fatalf("wrong value looked up at index %d: want=%+v got=%+v", valueIndex, want, got)
		}
	}
}

func BenchmarkDictionary(b *testing.B) {
	tests := []struct {
		scenario string
		init     func(parquet.Dictionary, []int32, []parquet.Value)
		test     func(parquet.Dictionary, []int32, []parquet.Value)
	}{
		{
			scenario: "Bounds",
			init:     parquet.Dictionary.Insert,
			test: func(dict parquet.Dictionary, indexes []int32, _ []parquet.Value) {
				dict.Bounds(indexes)
			},
		},

		{
			scenario: "Insert",
			test:     parquet.Dictionary.Insert,
		},

		{
			scenario: "Lookup",
			init:     parquet.Dictionary.Insert,
			test:     parquet.Dictionary.Lookup,
		},
	}

	for i, test := range tests {
		b.Run(test.scenario, func(b *testing.B) {
			for j, typ := range dictionaryTypes {
				for _, numValues := range []int{1e2, 1e3, 1e4, 1e5, 1e6} {
					buf := typ.NewValues(make([]byte, 0, 4*numValues), nil)
					dict := typ.NewDictionary(0, 0, buf)
					values := make([]parquet.Value, numValues)

					f := randValueFuncOf(typ)
					r := rand.New(rand.NewSource(int64(i * j * numValues)))

					for i := range values {
						values[i] = f(r)
					}

					indexes := make([]int32, len(values))
					if test.init != nil {
						test.init(dict, indexes, values)
					}

					b.Run(fmt.Sprintf("%s/N=%d", typ, numValues), func(b *testing.B) {
						start := time.Now()

						for b.Loop() {
							test.test(dict, indexes, values)
						}

						seconds := time.Since(start).Seconds()
						b.ReportMetric(float64(numValues*b.N)/seconds, "value/s")
					})
				}
			}
		})
	}
}

func TestIssueSegmentio312(t *testing.T) {
	node := parquet.String()
	node = parquet.Encoded(node, &parquet.RLEDictionary)
	g := parquet.Group{}
	g["mystring"] = node
	schema := parquet.NewSchema("test", g)

	rows := []parquet.Row{[]parquet.Value{parquet.ValueOf("hello").Level(0, 0, 0)}}

	var storage bytes.Buffer

	tests := []struct {
		name        string
		getRowGroup func(t *testing.T) parquet.RowGroup
	}{
		{
			name: "Writer",
			getRowGroup: func(t *testing.T) parquet.RowGroup {
				t.Helper()

				w := parquet.NewWriter(&storage, schema)
				_, err := w.WriteRows(rows)
				if err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}

				r := bytes.NewReader(storage.Bytes())
				f, err := parquet.OpenFile(r, int64(storage.Len()))
				if err != nil {
					t.Fatal(err)
				}
				return f.RowGroups()[0]
			},
		},
		{
			name: "Buffer",
			getRowGroup: func(t *testing.T) parquet.RowGroup {
				t.Helper()

				b := parquet.NewBuffer(schema)
				_, err := b.WriteRows(rows)
				if err != nil {
					t.Fatal(err)
				}
				return b
			},
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			rowGroup := testCase.getRowGroup(t)

			chunk := rowGroup.ColumnChunks()[0]
			idx, _ := chunk.ColumnIndex()
			val := idx.MinValue(0)
			columnType := chunk.Type()
			values := columnType.NewValues(val.Bytes(), []uint32{0, uint32(len(val.Bytes()))})

			// This test ensures that the dictionary type created by column
			// chunks of parquet readers and buffers are the same. We want the
			// column chunk type to be the actual value type, even when the
			// schema uses a dictionary encoding.
			//
			// https://github.com/segmentio/parquet-go/issues/312
			_ = columnType.NewDictionary(0, 1, values)
		})
	}
}

func TestNullDictionary(t *testing.T) {
	// Since we cannot create a NULL type directly through the public API,
	// we obtain one from a test file containing a NULL type column
	const numValues = 4

	f, err := os.Open("testdata/null_columns.parquet")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	stat, _ := f.Stat()
	file, err := parquet.OpenFile(f, stat.Size())
	if err != nil {
		t.Fatal(err)
	}

	// Get the NULL type from the second column
	nullType := file.RowGroups()[0].ColumnChunks()[1].Type()
	if nullType.Kind() != -1 { // NULL type has Kind() == -1
		t.Fatalf("expected NULL type, got %v", nullType)
	}

	// Test dictionary creation and methods
	const columnIndex = 1
	dict := nullType.NewDictionary(columnIndex, numValues, encoding.Values{})

	// Test Len
	if got := dict.Len(); got != numValues {
		t.Errorf("Len() = %d, want %d", got, numValues)
	}

	// Test Index - all values should be null
	for i := range int32(numValues) {
		if val := dict.Index(i); !val.IsNull() {
			t.Errorf("Index(%d) = %v, want null", i, val)
		}
	}

	// Test Insert (should be no-op for null dictionary)
	indexes := []int32{0, 1}
	values := []parquet.Value{parquet.NullValue(), parquet.NullValue()}
	dict.Insert(indexes, values)

	// Test Lookup
	lookups := make([]parquet.Value, len(indexes))
	dict.Lookup(indexes, lookups)
	for i, val := range lookups {
		if !val.IsNull() {
			t.Errorf("Lookup[%d] = %v, want null", i, val)
		}
	}

	// Test Bounds - should return null values
	lower, upper := dict.Bounds(indexes)
	if !lower.IsNull() || !upper.IsNull() {
		t.Errorf("Bounds() = (%v, %v), want (null, null)", lower, upper)
	}

	// Test Reset and Page
	dict.Reset()
	if got := dict.Len(); got != 0 {
		t.Errorf("Len() after Reset = %d, want 0", got)
	}

	page := dict.Page()
	if got := page.NumValues(); got != 0 {
		t.Errorf("Page().NumValues() after Reset = %d, want 0", got)
	}
}

func TestNewIndexedPage(t *testing.T) {
	// Reproduces a slice arithmetic bug in newIndexedPage that
	// could cause a panic when cap(vals) >= size and len(vals)+size > cap(vals).
	dict := parquet.ByteArrayType.NewDictionary(1, 1, encoding.ByteArrayValues([]byte("foobar"), []uint32{0}))
	// cap(vals) = 100; size = 100; len(vals) = 50  ==> boom!
	dict.Type().NewPage(1, 100, encoding.Int32Values(make([]int32, 50, 100)))
}

func TestIndexedTypeEstimateNumValues(t *testing.T) {
	const pageSize = 1 << 20
	cases := []struct {
		name string
		typ  parquet.Type
		size int
		want int
	}{
		{"boolean", parquet.BooleanType, pageSize, pageSize / 4},
		{"int32", parquet.Int32Type, pageSize, pageSize / 4},
		{"int64", parquet.Int64Type, pageSize, pageSize / 8},
		{"byte_array", parquet.ByteArrayType, pageSize, parquet.ByteArrayType.EstimateNumValues(pageSize)},
		{"fixed_len_2", parquet.FixedLenByteArrayType(2), pageSize, pageSize / 4},
		{"null", parquet.NullType, pageSize, 0},
		{"zero_size", parquet.BooleanType, 0, 0},
		{"negative_size", parquet.BooleanType, -16, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dict := tc.typ.NewDictionary(0, 0, tc.typ.NewValues(nil, nil))
			if got := dict.Type().EstimateNumValues(tc.size); got != tc.want {
				t.Fatalf("EstimateNumValues(%d) = %d, want %d", tc.size, got, tc.want)
			}
		})
	}
}

func TestIndexedColumnBufferPoolLifecycle(t *testing.T) {
	dict := parquet.ByteArrayType.NewDictionary(0, 0, parquet.ByteArrayType.NewValues(nil, nil))
	col := dict.Type().NewColumnBuffer(0, 0)

	if n, err := col.WriteValues(nil); err != nil || n != 0 || col.Cap() != 0 {
		t.Fatalf("WriteValues(nil) = (%d, %v), cap=%d, want (0, nil), cap=0", n, err, col.Cap())
	}
	if _, _, ok := col.Page().Bounds(); ok {
		t.Fatal("empty Bounds() returned ok=true")
	}
	if n, err := col.ReadValuesAt(make([]parquet.Value, 1), 0); n != 0 || err != io.EOF {
		t.Fatalf("empty ReadValuesAt(0) = (%d, %v), want (0, io.EOF)", n, err)
	}
	if _, err := col.ReadValuesAt(make([]parquet.Value, 1), -1); err == nil {
		t.Fatal("empty ReadValuesAt(-1) returned nil error")
	}
	if col.Clone().Cap() != 0 || col.Page().Slice(0, 0).NumValues() != 0 {
		t.Fatal("unexpected non-empty empty Clone or Slice(0, 0)")
	}
	col.Reset()

	input := []parquet.Value{
		parquet.ValueOf("delta"), parquet.ValueOf("alpha"),
		parquet.ValueOf("charlie"), parquet.ValueOf("bravo"),
	}
	if n, err := col.WriteValues(input); err != nil || n != len(input) {
		t.Fatalf("WriteValues() = (%d, %v), want (%d, nil)", n, err, len(input))
	}
	sort.Sort(col)

	origData := col.Page().Data()
	origInts := origData.Int32()
	sliced := col.Page().Slice(1, 3)
	slicedData := sliced.Data()
	slicedInts := slicedData.Int32()
	if len(slicedInts) != 2 || cap(slicedInts) != 2 || &slicedInts[0] != &origInts[1] {
		t.Fatalf("Slice(1, 3) len=%d cap=%d aliased=%v", len(slicedInts), cap(slicedInts), len(slicedInts) > 0 && &slicedInts[0] == &origInts[1])
	}
	if minV, maxV, ok := sliced.Bounds(); !ok || minV.String() != "bravo" || maxV.String() != "charlie" {
		t.Fatalf("Slice(1, 3) Bounds = (%q, %q, %v)", minV.String(), maxV.String(), ok)
	}

	cloned := col.Clone()
	defer cloned.Reset()
	col.Swap(0, 3)
	col.Reset()
	if col.Len() != 0 || col.Cap() != 0 {
		t.Fatalf("after Reset: Len=%d Cap=%d, want 0, 0", col.Len(), col.Cap())
	}

	wantSorted := []string{"alpha", "bravo", "charlie", "delta"}
	clonedVals := make([]parquet.Value, len(wantSorted))
	if n, err := cloned.ReadValuesAt(clonedVals, 0); err != nil || n != len(wantSorted) {
		t.Fatalf("cloned.ReadValuesAt() = (%d, %v)", n, err)
	}
	for i, want := range wantSorted {
		if clonedVals[i].String() != want {
			t.Fatalf("cloned[%d] = %q, want %q", i, clonedVals[i].String(), want)
		}
	}

	const growCount = 2500
	growBatch := make([]parquet.Value, growCount)
	for i := range growBatch {
		growBatch[i] = parquet.ValueOf(fmt.Sprintf("v-%d", i%16))
	}
	for start := 0; start < growCount; start += 500 {
		if _, err := col.WriteValues(growBatch[start : start+500]); err != nil {
			t.Fatalf("WriteValues(%d): %v", start, err)
		}
	}
	readBack := make([]parquet.Value, growCount)
	if n, err := col.ReadValuesAt(readBack, 0); err != nil || n != growCount {
		t.Fatalf("ReadValuesAt(%d) = (%d, %v)", growCount, n, err)
	}
	for i := range growBatch {
		if readBack[i].String() != growBatch[i].String() {
			t.Fatalf("readBack[%d] = %q, want %q", i, readBack[i].String(), growBatch[i].String())
		}
	}
	col.Reset()
	if col.Len() != 0 || col.Cap() != 0 {
		t.Fatalf("after growth Reset: Len=%d Cap=%d, want 0, 0", col.Len(), col.Cap())
	}
}
