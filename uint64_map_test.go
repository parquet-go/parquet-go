package parquet_test

import (
	"bytes"
	"io"
	"math"
	"reflect"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// uint64MapSamples are the value bit patterns an untyped UINT_64 map must
// preserve. Values at or above 2^63 are negative when read as int64.
func uint64MapSamples() map[string]uint64 {
	return map[string]uint64{
		"zero":  0,
		"one":   1,
		"small": 42,
		"max63": uint64(math.MaxInt64),
		"high":  uint64(math.MaxInt64) + 1,
		"max":   math.MaxUint64,
	}
}

func uint64AnyMap(m map[string]uint64) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func writeParquet[T any](t *testing.T, rows []T, opts ...parquet.WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := parquet.Write(&buf, rows, opts...); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func writeAny(t *testing.T, rows []any, schema *parquet.Schema) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[any](&buf, schema)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func openUint64MapFile(t *testing.T, data []byte) *parquet.File {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func readAllAny(t *testing.T, data []byte) []any {
	t.Helper()
	rows, err := parquet.Read[any](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// readRetainedAny reads one row at a time and keeps every row. A map reused
// across reads would make an earlier row change when a later row is read.
func readRetainedAny(t *testing.T, data []byte, schema *parquet.Schema) []any {
	t.Helper()
	var opts []parquet.ReaderOption
	if schema != nil {
		opts = append(opts, schema)
	}
	r := parquet.NewGenericReader[any](bytes.NewReader(data), opts...)
	defer r.Close()
	batch := make([]any, 1)
	var got []any
	for {
		n, err := r.Read(batch)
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

func reconstructAny(t *testing.T, schema *parquet.Schema, data []byte) []any {
	t.Helper()
	r := parquet.NewGenericReader[any](bytes.NewReader(data), schema)
	defer r.Close()
	raw := make([]parquet.Row, 1)
	var got []any
	for {
		n, err := r.ReadRows(raw)
		for _, row := range raw[:n] {
			var dst any
			if err := schema.Reconstruct(&dst, row); err != nil {
				t.Fatal(err)
			}
			got = append(got, dst)
		}
		if err == io.EOF {
			return got
		}
		if err != nil || n == 0 {
			t.Fatalf("read rows: n=%d err=%v", n, err)
		}
	}
}

func assertRows(t *testing.T, got, want []any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %#v\nwant %#v", got, want)
	}
}

func TestUint64MapUntypedValues(t *testing.T) {
	samples := uint64MapSamples()
	one := map[string]uint64{"only": 0}
	high := map[string]uint64{"only": math.MaxUint64}

	type required struct {
		M map[string]uint64
	}
	rows := []required{
		{},
		{M: map[string]uint64{}},
		{M: one},
		{M: samples},
		{M: high},
	}
	want := []any{
		map[string]any{"M": map[string]any{}},
		map[string]any{"M": map[string]any{}},
		map[string]any{"M": uint64AnyMap(one)},
		map[string]any{"M": uint64AnyMap(samples)},
		map[string]any{"M": uint64AnyMap(high)},
	}
	data := writeParquet(t, rows)
	file := openUint64MapFile(t, data)

	t.Run("Read", func(t *testing.T) {
		assertRows(t, readAllAny(t, data), want)
	})
	t.Run("GenericReader", func(t *testing.T) {
		assertRows(t, readRetainedAny(t, data, nil), want)
	})
	t.Run("Reconstruct", func(t *testing.T) {
		assertRows(t, reconstructAny(t, file.Schema(), data), want)
	})
	t.Run("map field", func(t *testing.T) {
		type dst struct {
			M map[string]any
		}
		got := reconstructTyped[dst](t, file.Schema(), data)
		for i, row := range got {
			if !reflect.DeepEqual(row.M, want[i].(map[string]any)["M"]) {
				t.Errorf("row %d: got %#v, want %#v", i, row.M, want[i].(map[string]any)["M"])
			}
		}
	})
	t.Run("any field", func(t *testing.T) {
		type dst struct {
			M any
		}
		got := reconstructTyped[dst](t, file.Schema(), data)
		for i, row := range got {
			if !reflect.DeepEqual(row.M, want[i].(map[string]any)["M"]) {
				t.Errorf("row %d: got %#v, want %#v", i, row.M, want[i].(map[string]any)["M"])
			}
		}
	})
	t.Run("node schema", func(t *testing.T) {
		schema := parquet.NewSchema("row", parquet.Group{
			"M": parquet.Map(parquet.String(), parquet.Uint(64)),
		})
		input := []any{
			map[string]any{"M": map[string]any{}},
			map[string]any{"M": uint64AnyMap(one)},
			map[string]any{"M": uint64AnyMap(samples)},
		}
		data := writeAny(t, input, schema)
		assertRows(t, readAllAny(t, data), input)
		assertRows(t, reconstructAny(t, schema, data), input)
	})
	t.Run("dictionary", func(t *testing.T) {
		schema := parquet.NewSchema("row", parquet.Group{
			"M": parquet.Map(parquet.String(), parquet.Encoded(parquet.Uint(64), &parquet.RLEDictionary)),
		})
		input := []any{
			map[string]any{"M": map[string]any{}},
			map[string]any{"M": uint64AnyMap(one)},
			map[string]any{"M": uint64AnyMap(samples)},
			map[string]any{"M": uint64AnyMap(samples)},
		}
		data := writeAny(t, input, schema)
		f := openUint64MapFile(t, data)
		pages := f.RowGroups()[0].ColumnChunks()[1].Pages()
		defer pages.Close()
		page, err := pages.ReadPage()
		if err != nil {
			t.Fatal(err)
		}
		if page.Dictionary() == nil {
			t.Fatal("value column page has no dictionary")
		}
		assertRows(t, readAllAny(t, data), input)
	})
	t.Run("zero rows", func(t *testing.T) {
		data := writeParquet(t, []required{})
		got := readAllAny(t, data)
		if len(got) != 0 {
			t.Fatalf("zero rows: got %#v", got)
		}
		if got := readRetainedAny(t, data, nil); len(got) != 0 {
			t.Fatalf("zero rows retained: got %#v", got)
		}
	})
	t.Run("retained map is not reused", func(t *testing.T) {
		schema := file.Schema()
		row := schema.Deconstruct(nil, rows[3])
		first := map[string]any{"stale": int64(1)}
		retained := first
		if err := schema.Reconstruct(&first, row); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(retained, map[string]any{"stale": int64(1)}) {
			t.Errorf("previous map mutated: %#v", retained)
		}
		wantRow := map[string]any{"M": uint64AnyMap(samples)}
		if !reflect.DeepEqual(first, wantRow) {
			t.Errorf("reconstructed map: got %#v, want %#v", first, wantRow)
		}
	})
	t.Run("scalar and map", func(t *testing.T) {
		type mixed struct {
			N uint64
			M map[string]uint64
		}
		in := []mixed{{N: math.MaxUint64, M: high}, {N: 0, M: map[string]uint64{}}}
		data := writeParquet(t, in)
		want := []any{
			map[string]any{"N": uint64(math.MaxUint64), "M": uint64AnyMap(high)},
			map[string]any{"N": uint64(0), "M": map[string]any{}},
		}
		assertRows(t, readAllAny(t, data), want)
	})
}

func TestUint64MapOptionalUntypedValues(t *testing.T) {
	p := func(v uint64) *uint64 { return &v }
	samples := uint64MapSamples()
	optSamples := make(map[string]*uint64, len(samples)+1)
	wantSamples := make(map[string]any, len(samples)+1)
	for k, v := range samples {
		optSamples[k] = p(v)
		wantSamples[k] = v
	}
	optSamples["null"] = nil
	wantSamples["null"] = nil

	type optional struct {
		M map[string]*uint64 `parquet:",optional"`
	}
	rows := []optional{
		{},
		{M: map[string]*uint64{}},
		{M: map[string]*uint64{"only": nil}},
		{M: map[string]*uint64{"only": p(0)}},
		{M: map[string]*uint64{"only": p(math.MaxUint64)}},
		{M: optSamples},
	}
	want := []any{
		map[string]any{"M": nil},
		map[string]any{"M": map[string]any{}},
		map[string]any{"M": map[string]any{"only": nil}},
		map[string]any{"M": map[string]any{"only": uint64(0)}},
		map[string]any{"M": map[string]any{"only": uint64(math.MaxUint64)}},
		map[string]any{"M": wantSamples},
	}
	data := writeParquet(t, rows)
	file := openUint64MapFile(t, data)

	t.Run("Read", func(t *testing.T) {
		assertRows(t, readAllAny(t, data), want)
	})
	t.Run("GenericReader", func(t *testing.T) {
		assertRows(t, readRetainedAny(t, data, nil), want)
	})
	t.Run("Reconstruct", func(t *testing.T) {
		assertRows(t, reconstructAny(t, file.Schema(), data), want)
	})
	t.Run("map field", func(t *testing.T) {
		type dst struct {
			M map[string]any `parquet:",optional"`
		}
		got := reconstructTyped[dst](t, file.Schema(), data)
		for i, row := range got {
			assertNullableMap(t, i, row.M, want[i].(map[string]any)["M"])
		}
	})
	t.Run("node schema", func(t *testing.T) {
		schema := parquet.NewSchema("row", parquet.Group{
			"M": parquet.Optional(parquet.Map(parquet.String(), parquet.Optional(parquet.Uint(64)))),
		})
		input := []any{
			map[string]any{"M": nil},
			map[string]any{"M": map[string]any{}},
			map[string]any{"M": map[string]any{"only": nil, "high": uint64(math.MaxUint64)}},
		}
		data := writeAny(t, input, schema)
		assertRows(t, readAllAny(t, data), input)
		assertRows(t, reconstructAny(t, schema, data), input)
	})
	t.Run("zero rows", func(t *testing.T) {
		data := writeParquet(t, []optional{})
		if got := readAllAny(t, data); len(got) != 0 {
			t.Fatalf("zero rows: got %#v", got)
		}
	})
}

func TestUint64MapTypedValuesUnchanged(t *testing.T) {
	samples := uint64MapSamples()
	type required struct {
		M map[string]uint64
	}
	rows := []required{{}, {M: map[string]uint64{}}, {M: map[string]uint64{"only": 0}}, {M: samples}}
	data := writeParquet(t, rows)

	t.Run("uint64", func(t *testing.T) {
		got, err := parquet.Read[required](bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		want := []required{{M: map[string]uint64{}}, {M: map[string]uint64{}}, {M: map[string]uint64{"only": 0}}, {M: samples}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %#v, want %#v", got, want)
		}
	})
	t.Run("int64", func(t *testing.T) {
		type dst struct {
			M map[string]int64
		}
		got, err := parquet.Read[dst](bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		wantValues := map[string]int64{}
		for k, v := range samples {
			wantValues[k] = int64(v)
		}
		want := []dst{{M: map[string]int64{}}, {M: map[string]int64{}}, {M: map[string]int64{"only": 0}}, {M: wantValues}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %#v, want %#v", got, want)
		}
	})

	p := func(v uint64) *uint64 { return &v }
	n := func(v uint64) *int64 {
		i := int64(v)
		return &i
	}
	type optional struct {
		M map[string]*uint64 `parquet:",optional"`
	}
	optRows := []optional{
		{},
		{M: map[string]*uint64{}},
		{M: map[string]*uint64{"null": nil, "zero": p(0), "high": p(uint64(math.MaxInt64) + 1), "max": p(math.MaxUint64)}},
	}
	optData := writeParquet(t, optRows)
	t.Run("pointer uint64", func(t *testing.T) {
		got, err := parquet.Read[optional](bytes.NewReader(optData), int64(len(optData)))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, optRows) {
			t.Errorf("got %#v, want %#v", got, optRows)
		}
	})
	t.Run("pointer int64", func(t *testing.T) {
		type dst struct {
			M map[string]*int64 `parquet:",optional"`
		}
		got, err := parquet.Read[dst](bytes.NewReader(optData), int64(len(optData)))
		if err != nil {
			t.Fatal(err)
		}
		want := []dst{
			{},
			{M: map[string]*int64{}},
			{M: map[string]*int64{"null": nil, "zero": n(0), "high": n(uint64(math.MaxInt64) + 1), "max": n(math.MaxUint64)}},
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %#v, want %#v", got, want)
		}
	})
}

func TestUint64MapOtherTypesUnchanged(t *testing.T) {
	t.Run("int64 values", func(t *testing.T) {
		type row struct {
			M map[string]int64
		}
		in := []row{{}, {M: map[string]int64{}}, {M: map[string]int64{"neg": -1, "zero": 0, "pos": 2}}}
		data := writeParquet(t, in)
		want := []any{
			map[string]any{"M": map[string]any{}},
			map[string]any{"M": map[string]any{}},
			map[string]any{"M": map[string]any{"neg": int64(-1), "zero": int64(0), "pos": int64(2)}},
		}
		assertRows(t, readAllAny(t, data), want)
	})
	t.Run("uint32 values", func(t *testing.T) {
		type row struct {
			M map[string]uint32
		}
		in := []row{{M: map[string]uint32{"max": math.MaxUint32, "zero": 0}}}
		data := writeParquet(t, in)
		// UINT_32 map values keep the physical int32 Go type.
		want := []any{map[string]any{"M": map[string]any{"max": int32(-1), "zero": int32(0)}}}
		assertRows(t, readAllAny(t, data), want)
	})
	t.Run("string values", func(t *testing.T) {
		type row struct {
			M map[string]string
		}
		in := []row{{}, {M: map[string]string{}}, {M: map[string]string{"a": "hi"}}}
		data := writeParquet(t, in)
		want := []any{
			map[string]any{"M": map[string]any{}},
			map[string]any{"M": map[string]any{}},
			map[string]any{"M": map[string]any{"a": []byte("hi")}},
		}
		assertRows(t, readAllAny(t, data), want)
	})
	t.Run("list values", func(t *testing.T) {
		type row struct {
			M map[string][]uint64
		}
		in := []row{{M: map[string][]uint64{"a": {0, uint64(math.MaxInt64) + 1, math.MaxUint64}}}}
		data := writeParquet(t, in)
		// A list stored as a map value is not a scalar UINT_64 value.
		want := []any{map[string]any{"M": map[string]any{"a": []int64{0, math.MinInt64, -1}}}}
		assertRows(t, readAllAny(t, data), want)
	})
}

func TestUint64MapKeysStayDecimalStrings(t *testing.T) {
	type row struct {
		M map[uint64]int64
	}
	in := []row{
		{},
		{M: map[uint64]int64{}},
		{M: map[uint64]int64{0: 1}},
		{M: map[uint64]int64{0: 1, 42: 2, uint64(math.MaxInt64) + 1: 3, math.MaxUint64: 4}},
	}
	data := writeParquet(t, in)
	want := []any{
		map[string]any{"M": map[string]any{}},
		map[string]any{"M": map[string]any{}},
		map[string]any{"M": map[string]any{"0": int64(1)}},
		map[string]any{"M": map[string]any{
			"0":                    int64(1),
			"42":                   int64(2),
			"9223372036854775808":  int64(3),
			"18446744073709551615": int64(4),
		}},
	}
	assertRows(t, readAllAny(t, data), want)

	got, err := parquet.Read[row](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	typed := []row{
		{M: map[uint64]int64{}},
		{M: map[uint64]int64{}},
		in[2],
		in[3],
	}
	if !reflect.DeepEqual(got, typed) {
		t.Errorf("typed keys: got %#v, want %#v", got, typed)
	}
}

func TestUint64MapWrittenBits(t *testing.T) {
	samples := uint64MapSamples()
	type required struct {
		M map[string]uint64
	}
	type optional struct {
		M map[string]*uint64 `parquet:",optional"`
	}
	opt := make(map[string]*uint64, len(samples)+1)
	for k, v := range samples {
		opt[k] = &v
	}
	opt["null"] = nil

	for _, test := range []struct {
		name    string
		data    []byte
		present []uint64
		nulls   int
	}{
		{name: "required empty", data: writeParquet(t, []required{{}}), present: nil, nulls: 1},
		{name: "required one", data: writeParquet(t, []required{{M: map[string]uint64{"only": 0}}}), present: []uint64{0}},
		{name: "required many", data: writeParquet(t, []required{{M: samples}}), present: mapValues(samples)},
		{name: "optional nulls", data: writeParquet(t, []optional{{M: opt}}), present: mapValues(samples), nulls: 1},
		{name: "optional absent", data: writeParquet(t, []optional{{}}), present: nil, nulls: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, nulls := uint64ValueColumn(t, test.data)
			if nulls != test.nulls {
				t.Errorf("null values: got %d, want %d", nulls, test.nulls)
			}
			if !sameU64s(got, test.present) {
				t.Errorf("stored bits: got %v, want %v", got, test.present)
			}
		})
	}
}

func reconstructTyped[T any](t *testing.T, schema *parquet.Schema, data []byte) []T {
	t.Helper()
	r := parquet.NewGenericReader[T](bytes.NewReader(data), schema)
	defer r.Close()
	raw := make([]parquet.Row, 1)
	var got []T
	for {
		n, err := r.ReadRows(raw)
		for _, row := range raw[:n] {
			var dst T
			if err := schema.Reconstruct(&dst, row); err != nil {
				t.Fatal(err)
			}
			got = append(got, dst)
		}
		if err == io.EOF {
			return got
		}
		if err != nil || n == 0 {
			t.Fatalf("read rows: n=%d err=%v", n, err)
		}
	}
}

func mapValues(m map[string]uint64) []uint64 {
	out := make([]uint64, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	return out
}

func uint64ValueColumn(t *testing.T, data []byte) (present []uint64, nulls int) {
	t.Helper()
	r := parquet.NewReader(bytes.NewReader(data))
	defer r.Close()
	buf := make([]parquet.Row, 8)
	for {
		n, err := r.ReadRows(buf)
		for _, row := range buf[:n] {
			row.Range(func(col int, values []parquet.Value) bool {
				if col != 1 {
					return true
				}
				for _, v := range values {
					if v.IsNull() {
						nulls++
						continue
					}
					present = append(present, v.Uint64())
				}
				return true
			})
		}
		if err == io.EOF {
			return present, nulls
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

func sameU64s(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	count := map[uint64]int{}
	for _, v := range a {
		count[v]++
	}
	for _, v := range b {
		count[v]--
		if count[v] < 0 {
			return false
		}
	}
	return true
}

func TestUint64MapGoSchemaAlreadyUint64(t *testing.T) {
	// A Go schema whose value type is uint64 already boxes uint64. File and
	// node schemas do not, and that is the case the other tests cover.
	type row struct {
		M map[string]uint64
	}
	samples := uint64MapSamples()
	schema := parquet.SchemaOf(row{})
	in := row{M: samples}
	var dst any
	if err := schema.Reconstruct(&dst, schema.Deconstruct(nil, in)); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"M": uint64AnyMap(samples)}
	if !reflect.DeepEqual(dst, want) {
		t.Fatalf("got %#v, want %#v", dst, want)
	}

	type optional struct {
		M map[string]*uint64 `parquet:",optional"`
	}
	high := uint64(math.MaxUint64)
	optSchema := parquet.SchemaOf(optional{})
	optIn := optional{M: map[string]*uint64{"high": &high, "null": nil}}
	var optDst any
	if err := optSchema.Reconstruct(&optDst, optSchema.Deconstruct(nil, optIn)); err != nil {
		t.Fatal(err)
	}
	optWant := map[string]any{"M": map[string]any{"high": high, "null": nil}}
	if !reflect.DeepEqual(optDst, optWant) {
		t.Fatalf("optional go schema: got %#v, want %#v", optDst, optWant)
	}

	type ID uint64
	type named struct {
		V ID
		M map[string]ID
	}
	namedSchema := parquet.SchemaOf(named{})
	namedIn := named{V: ID(high), M: map[string]ID{"high": ID(high), "zero": 0}}
	var namedDst any
	if err := namedSchema.Reconstruct(&namedDst, namedSchema.Deconstruct(nil, namedIn)); err != nil {
		t.Fatal(err)
	}
	namedWant := map[string]any{
		"V": high,
		"M": map[string]any{"high": high, "zero": uint64(0)},
	}
	if !reflect.DeepEqual(namedDst, namedWant) {
		t.Fatalf("named uint64: got %#v, want %#v", namedDst, namedWant)
	}
}

func TestUint64NestedMapUntypedValues(t *testing.T) {
	high := uint64(math.MaxUint64)
	type row struct {
		M map[string]map[string]uint64
	}
	rows := []row{
		{},
		{M: map[string]map[string]uint64{}},
		{M: map[string]map[string]uint64{"a": nil}},
		{M: map[string]map[string]uint64{"a": {}}},
		{M: map[string]map[string]uint64{"a": {"only": 0}}},
		{M: map[string]map[string]uint64{"a": {"zero": 0, "high": high}, "b": {"only": 1}}},
	}
	data := writeParquet(t, rows)
	got := readAllAny(t, data)
	// Nil and empty inner maps are written the same way as a missing map.
	innerEmpty := map[string]any{}
	want := []any{
		map[string]any{"M": map[string]any{}},
		map[string]any{"M": map[string]any{}},
		map[string]any{"M": map[string]any{"a": innerEmpty}},
		map[string]any{"M": map[string]any{"a": innerEmpty}},
		map[string]any{"M": map[string]any{"a": map[string]any{"only": uint64(0)}}},
		map[string]any{"M": map[string]any{
			"a": map[string]any{"zero": uint64(0), "high": high},
			"b": map[string]any{"only": uint64(1)},
		}},
	}
	assertRows(t, got, want)
	assertRows(t, readRetainedAny(t, data, nil), want)
}

func assertNullableMap(t *testing.T, i int, got, want any) {
	t.Helper()
	if want == nil {
		rv := reflect.ValueOf(got)
		if got == nil || (rv.IsValid() && rv.Kind() == reflect.Map && rv.IsNil()) {
			return
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("row %d: got %#v, want %#v", i, got, want)
	}
}
