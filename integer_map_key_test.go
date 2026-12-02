package parquet_test

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"reflect"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// decimalKey is the set of integer types a Go map may use as a key that this
// package stores as an INT32 or INT64 column.
type decimalKey interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

type keyString string

// integerKeyRow is written with integer map keys and read back as any.
// S is a string-key map so the same file shows that string keys stay text.
type integerKeyRow struct {
	I8  map[int8]int64
	I16 map[int16]int64
	I32 map[int32]int64
	I64 map[int64]int64
	U8  map[uint8]int64
	U16 map[uint16]int64
	U32 map[uint32]int64
	U64 map[uint64]int64
	S   map[string]int64
}

// anyKeyRow has the same field positions as integerKeyRow. Reconstruct uses
// those positions, and each any field receives a map[string]any.
type anyKeyRow struct {
	I8, I16, I32, I64, U8, U16, U32, U64, S any
}

// namedKeyRow has the same field positions as integerKeyRow. I8 uses a plain
// string key; the other maps use a named string type.
type namedKeyRow struct {
	I8  map[string]int64
	I16 map[keyString]int64
	I32 map[keyString]int64
	I64 map[keyString]int64
	U8  map[keyString]int64
	U16 map[keyString]int64
	U32 map[keyString]int64
	U64 map[keyString]int64
	S   map[keyString]int64
}

func decimalAnyMap[K decimalKey](m map[K]int64) map[string]any {
	out := make(map[string]any, len(m))
	for key, value := range m {
		out[fmt.Sprint(key)] = value
	}
	return out
}

func decimalStringMap[K decimalKey](m map[K]int64) map[string]int64 {
	out := make(map[string]int64, len(m))
	for key, value := range m {
		out[fmt.Sprint(key)] = value
	}
	return out
}

func decimalNamedMap[K decimalKey](m map[K]int64) map[keyString]int64 {
	out := make(map[keyString]int64, len(m))
	for key, value := range m {
		out[keyString(fmt.Sprint(key))] = value
	}
	return out
}

func stringAnyMap(m map[string]int64) map[string]any {
	out := make(map[string]any, len(m))
	for key, value := range m {
		out[key] = value
	}
	return out
}

func namedStringMap(m map[string]int64) map[keyString]int64 {
	out := make(map[keyString]int64, len(m))
	for key, value := range m {
		out[keyString(key)] = value
	}
	return out
}

func integerKeyRowAsAny(row integerKeyRow) map[string]any {
	return map[string]any{
		"I8":  decimalAnyMap(row.I8),
		"I16": decimalAnyMap(row.I16),
		"I32": decimalAnyMap(row.I32),
		"I64": decimalAnyMap(row.I64),
		"U8":  decimalAnyMap(row.U8),
		"U16": decimalAnyMap(row.U16),
		"U32": decimalAnyMap(row.U32),
		"U64": decimalAnyMap(row.U64),
		"S":   stringAnyMap(row.S),
	}
}

func integerKeyRowAsAnyStruct(row integerKeyRow) anyKeyRow {
	m := integerKeyRowAsAny(row)
	return anyKeyRow{
		I8: m["I8"], I16: m["I16"], I32: m["I32"], I64: m["I64"],
		U8: m["U8"], U16: m["U16"], U32: m["U32"], U64: m["U64"],
		S: m["S"],
	}
}

func integerKeyRowAsNamed(row integerKeyRow) namedKeyRow {
	return namedKeyRow{
		I8:  decimalStringMap(row.I8),
		I16: decimalNamedMap(row.I16),
		I32: decimalNamedMap(row.I32),
		I64: decimalNamedMap(row.I64),
		U8:  decimalNamedMap(row.U8),
		U16: decimalNamedMap(row.U16),
		U32: decimalNamedMap(row.U32),
		U64: decimalNamedMap(row.U64),
		S:   namedStringMap(row.S),
	}
}

func normalizeIntegerKeyRow(row integerKeyRow) integerKeyRow {
	if row.I8 == nil {
		row.I8 = map[int8]int64{}
	}
	if row.I16 == nil {
		row.I16 = map[int16]int64{}
	}
	if row.I32 == nil {
		row.I32 = map[int32]int64{}
	}
	if row.I64 == nil {
		row.I64 = map[int64]int64{}
	}
	if row.U8 == nil {
		row.U8 = map[uint8]int64{}
	}
	if row.U16 == nil {
		row.U16 = map[uint16]int64{}
	}
	if row.U32 == nil {
		row.U32 = map[uint32]int64{}
	}
	if row.U64 == nil {
		row.U64 = map[uint64]int64{}
	}
	if row.S == nil {
		row.S = map[string]int64{}
	}
	return row
}

func integerKeyRows() []integerKeyRow {
	return []integerKeyRow{
		{},
		{
			I8:  map[int8]int64{},
			I16: map[int16]int64{},
			I32: map[int32]int64{},
			I64: map[int64]int64{},
			U8:  map[uint8]int64{},
			U16: map[uint16]int64{},
			U32: map[uint32]int64{},
			U64: map[uint64]int64{},
			S:   map[string]int64{},
		},
		{
			I8:  map[int8]int64{65: 1},
			I16: map[int16]int64{65: 1},
			I32: map[int32]int64{1114112: 1},
			I64: map[int64]int64{1114112: 1},
			U8:  map[uint8]int64{255: 1},
			U16: map[uint16]int64{65535: 1},
			U32: map[uint32]int64{math.MaxUint32: 1},
			U64: map[uint64]int64{math.MaxUint64: 1},
			S:   map[string]int64{"65": 1},
		},
		{
			I8:  map[int8]int64{-128: 1, -1: 2, 0: 3, 65: 4, 127: 5},
			I16: map[int16]int64{-32768: 1, -1: 2, 0: 3, 65: 4, 32767: 5},
			I32: map[int32]int64{math.MinInt32: 1, -2: 2, -1: 3, 0: 4, 65: 5, 1114112: 6, 1114113: 7, math.MaxInt32: 8},
			I64: map[int64]int64{math.MinInt64: 1, -2: 2, -1: 3, 0: 4, 65: 5, 1114112: 6, 1114113: 7, math.MaxInt64: 8},
			U8:  map[uint8]int64{0: 1, 65: 2, 255: 3},
			U16: map[uint16]int64{0: 1, 65: 2, 65535: 3},
			U32: map[uint32]int64{0: 1, 65: 2, 1114112: 3, 1114113: 4, math.MaxUint32: 5},
			U64: map[uint64]int64{0: 1, 65: 2, 1114112: 3, uint64(math.MaxInt64) + 1: 4, math.MaxUint64: 5},
			S:   map[string]int64{"": 1, "A": 2, "65": 3, "1114112": 4},
		},
		{
			I8:  map[int8]int64{},
			I32: map[int32]int64{1114112: 1, 1114113: 2, -1: 3},
			U64: map[uint64]int64{math.MaxUint64: 1},
			S:   map[string]int64{},
		},
	}
}

func writeIntegerKeyRows(t *testing.T, rows []integerKeyRow) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := parquet.Write(&buf, rows); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func readAnyRows(t *testing.T, data []byte) []any {
	t.Helper()
	rows, err := parquet.Read[any](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func readGenericAnyRows(t *testing.T, data []byte) []any {
	t.Helper()
	reader := parquet.NewGenericReader[any](bytes.NewReader(data))
	defer closeParquetReader(t, reader)
	var got []any
	batch := make([]any, 1)
	for {
		n, err := reader.Read(batch)
		got = append(got, batch[:n]...)
		if err == io.EOF {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			t.Fatal("generic reader returned no rows and no error")
		}
	}
}

func readClassicAnyRows(t *testing.T, data []byte) []any {
	t.Helper()
	reader := parquet.NewReader(bytes.NewReader(data))
	defer closeParquetReader(t, reader)
	var got []any
	for {
		var row any
		err := reader.Read(&row)
		if err == io.EOF {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
}

func readReconstructedAnyRows(t *testing.T, data []byte) []any {
	t.Helper()
	reader := parquet.NewReader(bytes.NewReader(data))
	defer closeParquetReader(t, reader)
	schema := reader.Schema()
	buf := make([]parquet.Row, 3)
	var got []any
	for {
		n, err := reader.ReadRows(buf)
		for i := range n {
			var row any
			if recErr := schema.Reconstruct(&row, buf[i]); recErr != nil {
				t.Fatal(recErr)
			}
			got = append(got, row)
		}
		if err == io.EOF {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			t.Fatal("reader returned no rows and no error")
		}
	}
}

func closeParquetReader(t *testing.T, c io.Closer) {
	t.Helper()
	if err := c.Close(); err != nil {
		t.Error(err)
	}
}

func integerKeyRowsAsAny(rows []integerKeyRow) []any {
	got := make([]any, len(rows))
	for i, row := range rows {
		got[i] = integerKeyRowAsAny(row)
	}
	return got
}

// TestReadIntegerMapKeysAsAny covers issue 815. Untyped maps stay
// map[string]any, and each integer key is its decimal text. Typed numeric
// maps keep the original keys. Nil and empty maps read back as empty maps.
func TestReadIntegerMapKeysAsAny(t *testing.T) {
	rows := integerKeyRows()
	data := writeIntegerKeyRows(t, rows)
	wantAny := integerKeyRowsAsAny(rows)
	wantTyped := make([]integerKeyRow, len(rows))
	for i, row := range rows {
		wantTyped[i] = normalizeIntegerKeyRow(row)
	}

	t.Run("typed", func(t *testing.T) {
		got, err := parquet.Read[integerKeyRow](bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, wantTyped) {
			t.Errorf("typed rows:\ngot  %#v\nwant %#v", got, wantTyped)
		}
	})

	readers := []struct {
		name string
		read func(*testing.T, []byte) []any
	}{
		{"Read", readAnyRows},
		{"GenericReader", readGenericAnyRows},
		{"Reader", readClassicAnyRows},
		{"Reconstruct", readReconstructedAnyRows},
	}
	for _, reader := range readers {
		t.Run(reader.name, func(t *testing.T) {
			got := reader.read(t, data)
			if !reflect.DeepEqual(got, wantAny) {
				t.Errorf("%s rows:\ngot  %#v\nwant %#v", reader.name, got, wantAny)
			}
		})
	}

	t.Run("go schema", func(t *testing.T) {
		schema := parquet.SchemaOf(integerKeyRow{})
		for i, row := range rows {
			rec := schema.Deconstruct(nil, row)
			var got anyKeyRow
			if err := schema.Reconstruct(&got, rec); err != nil {
				t.Fatalf("row %d: %v", i, err)
			}
			want := integerKeyRowAsAnyStruct(row)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("row %d:\ngot  %#v\nwant %#v", i, got, want)
			}
			var named namedKeyRow
			if err := schema.Reconstruct(&named, rec); err != nil {
				t.Fatalf("row %d named: %v", i, err)
			}
			wantNamed := integerKeyRowAsNamed(row)
			if !reflect.DeepEqual(named, wantNamed) {
				t.Errorf("row %d named:\ngot  %#v\nwant %#v", i, named, wantNamed)
			}
		}
	})

	t.Run("zero rows", func(t *testing.T) {
		data := writeIntegerKeyRows(t, nil)
		for _, reader := range readers {
			t.Run(reader.name, func(t *testing.T) {
				got := reader.read(t, data)
				if len(got) != 0 {
					t.Errorf("got %#v, want no rows", got)
				}
			})
		}
		got, err := parquet.Read[integerKeyRow](bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 {
			t.Errorf("typed got %#v, want no rows", got)
		}
	})

	t.Run("logical type", func(t *testing.T) {
		testLogicalIntegerMapKeys[int32](t, "signed", parquet.Int(32), map[int32]int64{
			math.MinInt32: 1,
			-1:            2,
			65:            3,
			1114112:       4,
			1114113:       5,
		}, map[string]any{
			"-2147483648": int64(1),
			"-1":          int64(2),
			"65":          int64(3),
			"1114112":     int64(4),
			"1114113":     int64(5),
		})
		testLogicalIntegerMapKeys[int32](t, "signed one", parquet.Int(32), map[int32]int64{65: 1}, map[string]any{"65": int64(1)})
		testLogicalIntegerMapKeys[int32](t, "unsigned", parquet.Uint(32), map[int32]int64{
			-1:      1,
			65:      2,
			255:     3,
			1114112: 4,
			1114113: 5,
		}, map[string]any{
			"4294967295": int64(1),
			"65":         int64(2),
			"255":        int64(3),
			"1114112":    int64(4),
			"1114113":    int64(5),
		})
		testLogicalIntegerMapKeys[int32](t, "unsigned one", parquet.Uint(32), map[int32]int64{-1: 1}, map[string]any{"4294967295": int64(1)})
		testLogicalIntegerMapKeys[int64](t, "unsigned64", parquet.Uint(64), map[int64]int64{
			-1:            1,
			math.MinInt64: 2,
			65:            3,
		}, map[string]any{
			"18446744073709551615": int64(1),
			"9223372036854775808":  int64(2),
			"65":                   int64(3),
		})
		testLogicalIntegerMapKeys[int64](t, "signed64", parquet.Int(64), map[int64]int64{
			-1:            1,
			math.MinInt64: 2,
			65:            3,
		}, map[string]any{
			"-1":                   int64(1),
			"-9223372036854775808": int64(2),
			"65":                   int64(3),
		})
		testLogicalIntegerMapKeys[int32](t, "physical", parquet.Leaf(parquet.Int32Type), map[int32]int64{
			-1:      1,
			65:      2,
			1114112: 3,
			1114113: 4,
		}, map[string]any{
			"-1":      int64(1),
			"65":      int64(2),
			"1114112": int64(3),
			"1114113": int64(4),
		})
	})
}

func testLogicalIntegerMapKeys[K decimalKey](t *testing.T, name string, key parquet.Node, src map[K]int64, want map[string]any) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		schema := parquet.NewSchema("row", parquet.Group{
			"M": parquet.Map(key, parquet.Int(64)),
		})
		type source struct{ M map[K]int64 }
		type plain struct{ M any }
		type named struct{ M map[keyString]int64 }
		namedWant := make(map[keyString]int64, len(want))
		for text, value := range want {
			namedWant[keyString(text)] = value.(int64)
		}
		cases := []source{{M: src}, {M: map[K]int64{}}, {}}
		wants := []map[string]any{want, {}, {}}
		namedWants := []map[keyString]int64{namedWant, {}, {}}
		for i, in := range cases {
			rec := schema.Deconstruct(nil, in)
			var got plain
			if err := schema.Reconstruct(&got, rec); err != nil {
				t.Fatalf("case %d: %v", i, err)
			}
			if !reflect.DeepEqual(got.M, wants[i]) {
				t.Errorf("case %d:\ngot  %#v\nwant %#v", i, got.M, wants[i])
			}
			var gotNamed named
			if err := schema.Reconstruct(&gotNamed, rec); err != nil {
				t.Fatalf("case %d named: %v", i, err)
			}
			if !reflect.DeepEqual(gotNamed.M, namedWants[i]) {
				t.Errorf("case %d named:\ngot  %#v\nwant %#v", i, gotNamed.M, namedWants[i])
			}
		}
	})
}
