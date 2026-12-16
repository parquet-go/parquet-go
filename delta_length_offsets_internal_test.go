package parquet

import (
	"bytes"
	"errors"
	"io"
	"math"
	"runtime"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/delta"
	"github.com/parquet-go/parquet-go/format"
	"github.com/parquet-go/parquet-go/internal/deltalength"
	"github.com/parquet-go/parquet-go/internal/memory"
)

func TestDeltaLengthPageOffsets(t *testing.T) {
	cases := []struct {
		name   string
		values [][]byte
	}{
		{name: "zero", values: nil},
		{name: "one_empty", values: [][]byte{{}}},
		{name: "one", values: [][]byte{[]byte("a")}},
		{name: "many", values: [][]byte{{}, []byte("a"), nil, []byte("hello"), {9, 9}}},
	}
	pages := []struct {
		name string
		read func(t *testing.T, payload []byte, numValues int32) (Page, error)
	}{
		{name: "data_v1", read: readDeltaLengthDataV1},
		{name: "data_v2", read: readDeltaLengthDataV2},
		{name: "dictionary", read: readDeltaLengthDictionary},
	}
	for _, tc := range cases {
		payload := deltaLengthPayload(tc.values)
		for _, pageKind := range pages {
			t.Run(tc.name+"/"+pageKind.name, func(t *testing.T) {
				t.Run("matching_header", func(t *testing.T) {
					page, err := pageKind.read(t, payload, int32(len(tc.values)))
					if err != nil {
						t.Fatal(err)
					}
					defer Release(page)
					assertByteArrays(t, page, tc.values)
				})
				t.Run("larger_header", func(t *testing.T) {
					// The header count is not the allocation size. The page
					// still exposes the values the payload decoded to.
					header := int32(len(tc.values)) + 50
					if header < 50 {
						header = 50
					}
					page, err := pageKind.read(t, payload, header)
					if err != nil {
						t.Fatal(err)
					}
					defer Release(page)
					assertByteArrays(t, page, tc.values)
				})
				if len(tc.values) > 1 {
					t.Run("shorter_header", func(t *testing.T) {
						page, err := pageKind.read(t, payload, 1)
						if err != nil {
							t.Fatal(err)
						}
						defer Release(page)
						// Data pages keep a shorter header count. A dictionary
						// page's length follows the decoded offsets.
						want := tc.values[:1]
						if pageKind.name == "dictionary" {
							want = tc.values
						}
						assertByteArrays(t, page, want)
					})
				}
			})
		}
	}
}

func TestDeltaLengthHeaderDoesNotSizeOffsets(t *testing.T) {
	values := [][]byte{[]byte("a"), {}, []byte("zz")}
	payload := deltaLengthPayload(values)
	const header int32 = 2_000_000 // 8 MiB if offsets were sized from the header
	for _, kind := range []string{"data_v1", "data_v2", "dictionary", "dictionary_pooled"} {
		t.Run(kind, func(t *testing.T) {
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			var page Page
			var err error
			switch kind {
			case "data_v1":
				page, err = readDeltaLengthDataV1(t, payload, header)
			case "data_v2":
				page, err = readDeltaLengthDataV2(t, payload, header)
			case "dictionary":
				page, err = readDeltaLengthDictionary(t, payload, header)
			case "dictionary_pooled":
				page, err = readDeltaLengthDictionaryPooled(t, payload, header)
			}
			runtime.ReadMemStats(&after)
			if page != nil {
				defer Release(page)
			}
			if err != nil {
				t.Fatal(err)
			}
			assertByteArrays(t, page, values)
			if delta := after.TotalAlloc - before.TotalAlloc; delta > 1<<20 {
				t.Fatalf("allocated %d bytes for a %d-value page with header %d", delta, len(values), header)
			}
		})
	}
}

func TestOffsetPoolOverflow(t *testing.T) {
	// Size is the element count. (MaxInt/4+1)*4 does not fit in an int, so
	// the pool returns an error instead of panicking on the wrapped product.
	size := math.MaxInt/4 + 1
	buf, err := offsets.get(size)
	if buf != nil {
		buf.unref()
		t.Fatal("pool returned a buffer")
	}
	if !errors.Is(err, memory.ErrOverflow) {
		t.Fatalf("get(%d) = %v, want %v", size, err, memory.ErrOverflow)
	}

	if _, ok := deltalength.OffsetLen(math.MaxInt / 4); ok {
		t.Fatal("OffsetLen(MaxInt/4) fit")
	}
	if n, ok := deltalength.OffsetLen(0); !ok || n != 1 {
		t.Fatalf("OffsetLen(0) = %d, %v", n, ok)
	}
}

func TestByteArrayOffsetCount(t *testing.T) {
	n, err := byteArrayOffsetCount(0)
	if err != nil || n != 1 {
		t.Fatalf("zero = %d, %v", n, err)
	}
	n, err = byteArrayOffsetCount(1)
	if err != nil || n != 2 {
		t.Fatalf("one = %d, %v", n, err)
	}
	n, err = byteArrayOffsetCount(1000)
	if err != nil || n != 1001 {
		t.Fatalf("many = %d, %v", n, err)
	}
	if _, err := byteArrayOffsetCount(-1); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("negative = %v", err)
	}
	if _, err := byteArrayOffsetCount(math.MaxInt); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("MaxInt = %v", err)
	}
	if _, err := byteArrayOffsetCount(math.MaxInt / 4); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("MaxInt/4 = %v", err)
	}
}

func readDeltaLengthDataV1(t *testing.T, payload []byte, numValues int32) (Page, error) {
	t.Helper()
	col := byteArrayColumnForTest()
	return col.DecodeDataPageV1(DataPageHeaderV1{header: &format.DataPageHeader{
		NumValues: numValues,
		Encoding:  format.DeltaLengthByteArray,
	}}, bytes.Clone(payload), nil)
}

func readDeltaLengthDataV2(t *testing.T, payload []byte, numValues int32) (Page, error) {
	t.Helper()
	col := byteArrayColumnForTest()
	return col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
		NumValues: numValues,
		NumRows:   numValues,
		Encoding:  format.DeltaLengthByteArray,
	}}, bytes.Clone(payload), nil)
}

func readDeltaLengthDictionary(t *testing.T, payload []byte, numValues int32) (Page, error) {
	t.Helper()
	col := byteArrayColumnForTest()
	dict, err := col.DecodeDictionary(DictionaryPageHeader{header: &format.DictionaryPageHeader{
		NumValues: numValues,
		Encoding:  format.DeltaLengthByteArray,
	}}, bytes.Clone(payload))
	if err != nil {
		return nil, err
	}
	return dict.Page(), nil
}

func readDeltaLengthDictionaryPooled(t *testing.T, payload []byte, numValues int32) (Page, error) {
	t.Helper()
	col := byteArrayColumnForTest()
	dict, _, _, err := col.decodeDictionaryBuffers(DictionaryPageHeader{header: &format.DictionaryPageHeader{
		NumValues: numValues,
		Encoding:  format.DeltaLengthByteArray,
	}}, newBuffer(bytes.Clone(payload)), -1, true)
	if err != nil {
		return nil, err
	}
	return dict.Page(), nil
}

func byteArrayColumnForTest() *Column {
	return &Column{
		typ:    ByteArrayType,
		schema: &format.SchemaElement{Name: "value"},
	}
}

func deltaLengthPayload(values [][]byte) []byte {
	if len(values) == 0 {
		return encodeEmptyDeltaLengths()
	}
	enc := &delta.LengthByteArrayEncoding{}
	data := make([]byte, 0)
	offsets := make([]uint32, 1, len(values)+1)
	for _, v := range values {
		data = append(data, v...)
		offsets = append(offsets, uint32(len(data)))
	}
	encoded, err := enc.EncodeByteArray(nil, data, offsets)
	if err != nil {
		panic(err)
	}
	return encoded
}

func encodeEmptyDeltaLengths() []byte {
	// DELTA_BINARY_PACKED header: block size 128, 4 mini blocks, 0 values, first value 0.
	return []byte{0x80, 0x01, 0x04, 0x00, 0x00}
}

func assertByteArrays(t *testing.T, page Page, want [][]byte) {
	t.Helper()
	if page == nil {
		t.Fatal("nil page")
	}
	if got := int(page.NumValues()); got != len(want) {
		t.Fatalf("NumValues = %d, want %d", got, len(want))
	}
	if len(want) == 0 {
		return
	}
	vals := make([]Value, len(want))
	n, err := page.Values().ReadValues(vals)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != len(want) {
		t.Fatalf("read %d values, want %d", n, len(want))
	}
	for i, w := range want {
		if !bytes.Equal(vals[i].ByteArray(), w) {
			t.Fatalf("value %d = %q, want %q", i, vals[i].ByteArray(), w)
		}
	}
}
