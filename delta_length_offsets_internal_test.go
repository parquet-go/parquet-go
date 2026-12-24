package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"reflect"
	"runtime"
	"strconv"
	"testing"

	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/encoding/thrift"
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
	pages := []byteArrayPageReader{
		{name: "data_v1", read: readByteArrayDataV1},
		{name: "data_v2", read: readByteArrayDataV2},
		{name: "dictionary", read: readByteArrayDictionary},
	}
	for _, tc := range cases {
		payload := encodeByteArrayPayload(t, &DeltaLengthByteArray, tc.values)
		for _, pageKind := range pages {
			t.Run(tc.name+"/"+pageKind.name, func(t *testing.T) {
				t.Run("matching_header", func(t *testing.T) {
					page, err := pageKind.read(t, format.DeltaLengthByteArray, payload, int32(len(tc.values)))
					if err != nil {
						t.Fatal(err)
					}
					defer Release(page)
					assertByteArrays(t, page, tc.values)
				})
				t.Run("larger_header", func(t *testing.T) {
					// The header count is not the allocation size. The page
					// still exposes the values the payload decoded to.
					header := max(int32(len(tc.values))+50, 50)
					page, err := pageKind.read(t, format.DeltaLengthByteArray, payload, header)
					if err != nil {
						t.Fatal(err)
					}
					defer Release(page)
					assertByteArrays(t, page, tc.values)
				})
				if len(tc.values) > 1 {
					t.Run("shorter_header", func(t *testing.T) {
						page, err := pageKind.read(t, format.DeltaLengthByteArray, payload, 1)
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
	encodings := []struct {
		name    string
		enc     format.Encoding
		payload []byte
		data    bool
		wantErr error
	}{
		{
			name:    "plain",
			enc:     format.Plain,
			payload: encodeByteArrayPayload(t, &Plain, values),
			data:    true,
		},
		{
			name:    "plain_dictionary",
			enc:     format.PlainDictionary,
			payload: encodeByteArrayPayload(t, &Plain, values),
		},
		{
			name:    "delta_length",
			enc:     format.DeltaLengthByteArray,
			payload: encodeByteArrayPayload(t, &DeltaLengthByteArray, values),
			data:    true,
		},
		{
			name:    "delta_byte_array",
			enc:     format.DeltaByteArray,
			payload: encodeByteArrayPayload(t, &DeltaByteArray, values),
			data:    true,
		},
		{
			name:    "unsupported_rle",
			enc:     format.RLE,
			payload: encodeByteArrayPayload(t, &Plain, values),
			data:    true,
			wantErr: encoding.ErrNotSupported,
		},
	}

	const header int32 = math.MaxInt32
	for _, ec := range encodings {
		readers := byteArrayDictReaders
		if ec.data {
			readers = append(append([]byteArrayPageReader(nil), byteArrayDataReaders...), byteArrayDictReaders...)
		}
		for _, r := range readers {
			t.Run(ec.name+"/"+r.name, func(t *testing.T) {
				var page Page
				var err error
				assertSmallAlloc(t, func() {
					page, err = r.read(t, ec.enc, ec.payload, header)
				})
				if page != nil {
					defer Release(page)
				}
				if ec.wantErr != nil {
					if !errors.Is(err, ec.wantErr) {
						t.Fatalf("got err = %v, want %v", err, ec.wantErr)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				assertByteArrays(t, page, values)
			})
		}
	}
}

func TestByteArrayMalformedPayloadsBoundAllocs(t *testing.T) {
	truncatedPlain := []byte{0x10, 0x00, 0x00, 0x00, 'a'}
	oversizedDelta := makeDeltaHeader(65536, 1, 1<<24, 0)
	// Valid 1-value prefix list followed by an empty/mismatched suffix list.
	prefixOne := makeDeltaHeader(128, 4, 1, 0)
	prefixSuffixMismatch := append(bytes.Clone(prefixOne), encodeEmptyDeltaLengths()...)
	truncatedSuffix := append(bytes.Clone(prefixOne), []byte{0x80}...)

	cases := []struct {
		name    string
		enc     format.Encoding
		payload []byte
		wantErr error
	}{
		{name: "plain/truncated", enc: format.Plain, payload: truncatedPlain, wantErr: io.ErrUnexpectedEOF},
		{name: "delta_byte_array/empty", enc: format.DeltaByteArray, payload: nil, wantErr: io.ErrUnexpectedEOF},
		{name: "delta_byte_array/oversized_header", enc: format.DeltaByteArray, payload: oversizedDelta, wantErr: io.ErrUnexpectedEOF},
		{name: "delta_byte_array/truncated_suffix", enc: format.DeltaByteArray, payload: truncatedSuffix, wantErr: io.ErrUnexpectedEOF},
		{name: "delta_byte_array/prefix_suffix_mismatch", enc: format.DeltaByteArray, payload: prefixSuffixMismatch},
	}

	for _, tc := range cases {
		for _, r := range byteArrayMalformedReaders {
			t.Run(tc.name+"/"+r.name, func(t *testing.T) {
				var page Page
				var err error
				assertSmallAlloc(t, func() {
					page, err = r.read(t, tc.enc, tc.payload, math.MaxInt32)
				})
				if page != nil {
					defer Release(page)
				}
				if tc.wantErr != nil {
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("got err = %v, want %v", err, tc.wantErr)
					}
				} else if err == nil {
					t.Fatal("got nil error, want non-nil error")
				}
			})
		}
	}
}

func TestByteArrayPageRoundTrip(t *testing.T) {
	items := [][]byte{{}, []byte("a"), []byte("alpha"), []byte("alpine"), []byte("beta"), {}}
	for _, enc := range []encoding.Encoding{&Plain, &DeltaLengthByteArray, &DeltaByteArray} {
		t.Run(enc.String(), func(t *testing.T) {
			payload := encodeByteArrayPayload(t, enc, items)
			page, err := readByteArrayDataV1(t, enc.Encoding(), payload, int32(len(items)))
			if err != nil {
				t.Fatal(err)
			}
			defer Release(page)
			assertByteArrays(t, page, items)
		})
	}
}

func TestNewByteArrayPageMaxInt32DoesNotOverflow(t *testing.T) {
	values := encoding.ByteArrayValues([]byte("ab"), []uint32{0, 1, 2})
	page := newByteArrayPage(ByteArrayType, 0, math.MaxInt32, values)
	assertByteArrays(t, page, [][]byte{[]byte("a"), []byte("b")})
}

func TestByteArrayColumnOverflowOn32Bit(t *testing.T) {
	const total = 536870911
	if _, ok := deltalength.OffsetLen(total); ok {
		t.Skip("offset buffer fits in int")
	}
	overflow := zeroWidthDeltaPayload(total)
	asymmetricSuffix := append(encodeEmptyDeltaLengths(), overflow...)

	cases := []struct {
		name    string
		enc     format.Encoding
		payload []byte
	}{
		{name: "delta_length", enc: format.DeltaLengthByteArray, payload: overflow},
		{name: "delta_byte_array/prefix", enc: format.DeltaByteArray, payload: overflow},
		{name: "delta_byte_array/suffix", enc: format.DeltaByteArray, payload: asymmetricSuffix},
	}

	for _, tc := range cases {
		for _, r := range byteArrayMalformedReaders {
			t.Run(tc.name+"/"+r.name, func(t *testing.T) {
				var page Page
				var err error
				assertSmallAlloc(t, func() {
					page, err = r.read(t, tc.enc, tc.payload, 1)
				})
				if page != nil {
					defer Release(page)
				}
				if err == nil {
					t.Fatal("expected overflow error")
				}
			})
		}
	}
}

func TestNegativePageAndDictionaryCounts(t *testing.T) {
	col := &Column{typ: Int64Type}
	raw := make([]byte, 16)

	cases := []struct {
		name string
		call func() (Page, error)
	}{
		{
			name: "v1/negative_numValues",
			call: func() (Page, error) {
				return col.DecodeDataPageV1(DataPageHeaderV1{header: &format.DataPageHeader{
					NumValues: -1,
					Encoding:  format.Plain,
				}}, bytes.Clone(raw), nil)
			},
		},
		{
			name: "v2/negative_numValues",
			call: func() (Page, error) {
				return col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
					NumValues: -1,
					NumRows:   1,
					Encoding:  format.Plain,
				}}, bytes.Clone(raw), nil)
			},
		},
		{
			name: "v2/negative_numNulls",
			call: func() (Page, error) {
				return col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
					NumValues: 1,
					NumNulls:  -1,
					NumRows:   1,
					Encoding:  format.Plain,
				}}, bytes.Clone(raw), nil)
			},
		},
		{
			name: "v2/numNulls_exceeds_numValues",
			call: func() (Page, error) {
				return col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
					NumValues: 1,
					NumNulls:  5,
					NumRows:   1,
					Encoding:  format.Plain,
				}}, bytes.Clone(raw), nil)
			},
		},
		{
			name: "dictionary/negative_numValues",
			call: func() (Page, error) {
				dict, err := col.DecodeDictionary(DictionaryPageHeader{header: &format.DictionaryPageHeader{
					NumValues: -1,
					Encoding:  format.Plain,
				}}, bytes.Clone(raw))
				if dict != nil {
					return dict.Page(), err
				}
				return nil, err
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			page, err := tc.call()
			if page != nil {
				Release(page)
			}
			if !errors.Is(err, ErrCorrupted) {
				t.Fatalf("got err = %v, want %v", err, ErrCorrupted)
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

func TestByteArrayOffsetsBounds(t *testing.T) {
	t.Run("delta_byte_array/truncated_prefix_zero_alloc", func(t *testing.T) {
		const (
			blockSize   = 65536
			blocks      = 2048
			totalValues = blocks*blockSize + 1
		)
		payload := makeDeltaHeader(blockSize, 1, totalValues, 0)
		for range blocks {
			payload = append(payload, 0, 1)
		}

		for _, pooled := range []bool{false, true} {
			allocs := testing.AllocsPerRun(10, func() {
				b, o, e := byteArrayOffsets(format.DeltaByteArray, 1, payload, pooled)
				if b != nil || o != nil || e != nil {
					t.Fatalf("pooled=%v: got (%v, %v, %v), want (nil, nil, nil)", pooled, b, o, e)
				}
			})
			if allocs != 0 {
				t.Fatalf("pooled=%v: allocs = %v, want 0", pooled, allocs)
			}
		}
	})

	t.Run("delta_byte_array/reuses_pooled_offsets", func(t *testing.T) {
		many := make([][]byte, 300)
		for i := range many {
			many[i] = []byte("prefix-value-" + string(rune('a'+i%26)))
		}
		cases := []struct {
			name   string
			values [][]byte
		}{
			{name: "zero", values: nil},
			{name: "one", values: [][]byte{[]byte("alpha")}},
			{name: "multi_block", values: many},
		}

		for _, tc := range cases {
			payload := encodeByteArrayPayload(t, &DeltaByteArray, tc.values)
			numValues := int32(len(tc.values))

			for _, r := range byteArrayDataReaders {
				t.Run(tc.name+"/"+r.name, func(t *testing.T) {
					page, err := r.read(t, format.DeltaByteArray, payload, numValues)
					if err != nil {
						t.Fatal(err)
					}
					defer Release(page)
					assertByteArrays(t, page, tc.values)

					bp, ok := page.(*bufferedPage)
					if !ok {
						t.Fatalf("page type = %T, want *bufferedPage", page)
					}
					if bp.offsets == nil {
						t.Fatal("bufferedPage.offsets is nil, want pooled offset buffer")
					}
					bap, ok := bp.Page.(*byteArrayPage)
					if !ok {
						t.Fatalf("inner page type = %T, want *byteArrayPage", bp.Page)
					}
					if !sameUint32Backing(bap.offsets.Slice(), bp.offsets.data.Slice()) {
						t.Fatal("byteArrayPage offsets do not share pooled buffer backing array")
					}
				})
			}

			t.Run(tc.name+"/dictionary_pooled", func(t *testing.T) {
				col := byteArrayColumnForTest()
				dict, vbuf, obuf, err := col.decodeDictionaryBuffers(col.compression, DictionaryPageHeader{header: &format.DictionaryPageHeader{
					NumValues: numValues,
					Encoding:  format.DeltaByteArray,
				}}, newBuffer(bytes.Clone(payload)), -1, true)
				defer bufferUnref(vbuf)
				defer bufferUnref(obuf)
				if err != nil {
					t.Fatal(err)
				}
				assertByteArrays(t, dict.Page(), tc.values)
				if obuf == nil {
					t.Fatal("dictionary obuf is nil, want pooled offset buffer")
				}
				bad, ok := dict.(*byteArrayDictionary)
				if !ok {
					t.Fatalf("dictionary type = %T, want *byteArrayDictionary", dict)
				}
				if !sameUint32Backing(bad.offsets.Slice(), obuf.data.Slice()) {
					t.Fatal("byteArrayDictionary offsets do not share pooled buffer backing array")
				}
			})
		}
	})
}

func assertSmallAlloc(t *testing.T, fn func()) {
	t.Helper()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	if delta := after.TotalAlloc - before.TotalAlloc; delta > 1<<20 {
		t.Fatalf("allocated %d bytes, want <= %d bytes", delta, 1<<20)
	}
}

type byteArrayPageReader struct {
	name string
	read func(t *testing.T, enc format.Encoding, payload []byte, numValues int32) (Page, error)
}

var (
	byteArrayDataReaders = []byteArrayPageReader{
		{name: "data_v1", read: readByteArrayDataV1},
		{name: "data_v2", read: readByteArrayDataV2},
	}
	byteArrayDictReaders = []byteArrayPageReader{
		{name: "dictionary", read: readByteArrayDictionary},
		{name: "dictionary_pooled", read: readByteArrayDictionaryPooled},
	}
	byteArrayMalformedReaders = []byteArrayPageReader{
		{name: "data_v1", read: readByteArrayDataV1},
		{name: "dictionary", read: readByteArrayDictionary},
		{name: "dictionary_pooled", read: readByteArrayDictionaryPooled},
	}
)

func readByteArrayDataV1(t *testing.T, enc format.Encoding, payload []byte, numValues int32) (Page, error) {
	t.Helper()
	col := byteArrayColumnForTest()
	return col.DecodeDataPageV1(DataPageHeaderV1{header: &format.DataPageHeader{
		NumValues: numValues,
		Encoding:  enc,
	}}, bytes.Clone(payload), nil)
}

func readByteArrayDataV2(t *testing.T, enc format.Encoding, payload []byte, numValues int32) (Page, error) {
	t.Helper()
	col := byteArrayColumnForTest()
	return col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
		NumValues: numValues,
		NumRows:   numValues,
		Encoding:  enc,
	}}, bytes.Clone(payload), nil)
}

func readByteArrayDictionary(t *testing.T, enc format.Encoding, payload []byte, numValues int32) (Page, error) {
	t.Helper()
	col := byteArrayColumnForTest()
	dict, err := col.DecodeDictionary(DictionaryPageHeader{header: &format.DictionaryPageHeader{
		NumValues: numValues,
		Encoding:  enc,
	}}, bytes.Clone(payload))
	if err != nil {
		return nil, err
	}
	return dict.Page(), nil
}

func readByteArrayDictionaryPooled(t *testing.T, enc format.Encoding, payload []byte, numValues int32) (Page, error) {
	t.Helper()
	col := byteArrayColumnForTest()
	dict, vbuf, obuf, err := col.decodeDictionaryBuffers(col.compression, DictionaryPageHeader{header: &format.DictionaryPageHeader{
		NumValues: numValues,
		Encoding:  enc,
	}}, newBuffer(bytes.Clone(payload)), -1, true)
	t.Cleanup(func() {
		bufferUnref(vbuf)
		bufferUnref(obuf)
	})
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

func encodeByteArrayPayload(t *testing.T, enc encoding.Encoding, values [][]byte) []byte {
	t.Helper()
	if len(values) == 0 && enc.Encoding() == format.DeltaLengthByteArray {
		return encodeEmptyDeltaLengths()
	}
	data := make([]byte, 0)
	offs := make([]uint32, 1, len(values)+1)
	for _, v := range values {
		data = append(data, v...)
		offs = append(offs, uint32(len(data)))
	}
	encoded, err := enc.EncodeByteArray(nil, data, offs)
	if err != nil {
		t.Fatalf("EncodeByteArray(%s): %v", enc, err)
	}
	return encoded
}

func makeDeltaHeader(blockSize, numMiniBlocks, totalValues uint64, firstValue int64) []byte {
	var buf [4 * binary.MaxVarintLen64]byte
	n := 0
	n += binary.PutUvarint(buf[n:], blockSize)
	n += binary.PutUvarint(buf[n:], numMiniBlocks)
	n += binary.PutUvarint(buf[n:], totalValues)
	n += binary.PutVarint(buf[n:], firstValue)
	return append([]byte(nil), buf[:n]...)
}

func zeroWidthDeltaPayload(total int) []byte {
	const blockSize = 65536
	dst := makeDeltaHeader(blockSize, 1, uint64(total), 0)
	if total <= 1 {
		return dst
	}
	remaining := total - 1
	blocks := (remaining + blockSize - 1) / blockSize
	for range blocks {
		dst = binary.AppendVarint(dst, 0)
		dst = append(dst, 0)
	}
	return dst
}

func encodeEmptyDeltaLengths() []byte {
	// DELTA_BINARY_PACKED header: block size 128, 4 mini blocks, 0 values, first value 0.
	return []byte{0x80, 0x01, 0x04, 0x00, 0x00}
}

// wideDeltaValues is a zero-width stream large enough that its offset buffer
// is bigger than the smallest pooled size class. NumValues of 0 or 1 must
// not pre-allocate that buffer.
const wideDeltaValues = 100_000

func TestDeltaOffsetPreallocBoundedByNumValues(t *testing.T) {
	many := [][]byte{{}, []byte("a"), nil, []byte("hello"), {9, 9}, []byte("zz"), {}, []byte("world")}
	encodings := []encoding.Encoding{&DeltaLengthByteArray, &DeltaByteArray}

	payloads := []struct {
		name   string
		values [][]byte
		wide   int
	}{
		{name: "zero", values: nil},
		{name: "one_empty", values: [][]byte{{}}},
		{name: "one", values: [][]byte{[]byte("a")}},
		{name: "many", values: many},
		{name: "zero_width_many", wide: wideDeltaValues},
	}

	for _, enc := range encodings {
		for _, pc := range payloads {
			payload, count := deltaPayloadForTest(t, enc, pc.values, pc.wide)
			// The wide stream is only checked with a short header. Sizing it
			// at the stream count would allocate the buffer this test bounds.
			headers := []int{0, 1, count, count + 50}
			if pc.wide > 0 {
				headers = []int{0, 1}
			}
			seen := map[int]struct{}{}
			for _, numValues := range headers {
				if _, ok := seen[numValues]; ok {
					continue
				}
				seen[numValues] = struct{}{}
				for _, pooled := range []bool{false, true} {
					name := enc.String() + "/" + pc.name + "/numValues=" + strconv.Itoa(numValues) + "/pooled=" + boolName(pooled)
					t.Run(name, func(t *testing.T) {
						buf, offsets, err := byteArrayOffsets(enc.Encoding(), numValues, payload, pooled)
						if buf != nil {
							defer buf.unref()
						}
						if err != nil {
							t.Fatal(err)
						}
						want := min(numValues, count) + 1
						if len(offsets) != want {
							t.Fatalf("len(offsets) = %d, want %d (numValues=%d stream=%d)", len(offsets), want, numValues, count)
						}
						if pooled {
							if buf == nil || !sameUint32Backing(offsets, buf.data.Slice()) {
								t.Fatal("pooled offsets do not share the buffer backing array")
							}
						} else if buf != nil {
							t.Fatal("unpooled call returned a buffer")
						}
						// Size-class capacity can exceed the requested length.
						// It must not be large enough for the unbounded stream
						// when the header is shorter.
						if pc.wide > 0 && numValues < count && cap(offsets) >= count+1 {
							t.Fatalf("cap(offsets) = %d covers stream count %d", cap(offsets), count)
						}
					})
				}
			}
		}
	}

	t.Run("untrusted_source_allocates_nothing", func(t *testing.T) {
		sources := []struct {
			name    string
			payload []byte
		}{
			{name: "empty", payload: nil},
			{name: "truncated", payload: []byte{0xff}},
		}
		for _, enc := range encodings {
			for _, src := range sources {
				for _, pooled := range []bool{false, true} {
					t.Run(enc.String()+"/"+src.name+"/pooled="+boolName(pooled), func(t *testing.T) {
						buf, offsets, err := byteArrayOffsets(enc.Encoding(), 1, src.payload, pooled)
						if buf != nil {
							buf.unref()
						}
						if buf != nil || offsets != nil || err != nil {
							t.Fatalf("got (%v, %v, %v), want (nil, nil, nil)", buf, offsets, err)
						}
					})
				}
			}
		}
	})

	t.Run("unsupported_encoding_allocates_nothing", func(t *testing.T) {
		payload := encodeByteArrayPayload(t, &Plain, many)
		for _, numValues := range []int{0, 1, len(many)} {
			for _, pooled := range []bool{false, true} {
				buf, offsets, err := byteArrayOffsets(format.RLE, numValues, payload, pooled)
				if buf != nil {
					buf.unref()
				}
				if buf != nil || offsets != nil || err != nil {
					t.Fatalf("numValues=%d pooled=%v: got (%v, %v, %v), want (nil, nil, nil)", numValues, pooled, buf, offsets, err)
				}
			}
		}
	})
}

func TestDeltaShortHeaderDecodesAndValidPagesReuseOffsets(t *testing.T) {
	many := [][]byte{{}, []byte("a"), nil, []byte("hello"), {9, 9}, []byte("zz"), {}, []byte("world")}
	modestWide := 130
	encodings := []encoding.Encoding{&DeltaLengthByteArray, &DeltaByteArray}
	cases := []struct {
		name   string
		values [][]byte
		wide   int
	}{
		{name: "zero", values: nil},
		{name: "one_empty", values: [][]byte{{}}},
		{name: "one", values: [][]byte{[]byte("a")}},
		{name: "many", values: many},
		{name: "zero_width", wide: modestWide},
	}

	for _, enc := range encodings {
		for _, tc := range cases {
			payload, count := deltaPayloadForTest(t, enc, tc.values, tc.wide)
			values := tc.values
			if tc.wide > 0 {
				values = make([][]byte, tc.wide)
			}
			headers := []int{0, 1, count, count + 7}
			seen := map[int]bool{}
			for _, numValues := range headers {
				if seen[numValues] {
					continue
				}
				seen[numValues] = true
				t.Run(enc.String()+"/"+tc.name+"/numValues="+strconv.Itoa(numValues), func(t *testing.T) {
					assertDeltaPageHeader(t, enc.Encoding(), payload, values, int32(numValues), 0)
				})
			}
		}
	}

	t.Run("v2_nulls", func(t *testing.T) {
		nulls := []int32{0, 1, 5}
		bodies := []struct {
			name   string
			values [][]byte
		}{
			{name: "zero", values: nil},
			{name: "one_empty", values: [][]byte{{}}},
			{name: "one", values: [][]byte{[]byte("a")}},
			{name: "many", values: many},
		}
		for _, enc := range encodings {
			for _, body := range bodies {
				payload := encodeByteArrayPayload(t, enc, body.values)
				for _, n := range nulls {
					t.Run(enc.String()+"/"+body.name+"/nulls="+strconv.Itoa(int(n)), func(t *testing.T) {
						assertDeltaPageHeader(t, enc.Encoding(), payload, body.values, int32(len(body.values)), n)
					})
				}
			}
		}
	})
}

func TestValidWrittenDeltaPagesValueCountWithinHeader(t *testing.T) {
	encodings := []struct {
		name string
		enc  format.Encoding
		opt  WriterOption
	}{
		{name: "delta_length", enc: format.DeltaLengthByteArray},
		{name: "delta_byte_array", enc: format.DeltaByteArray, opt: DefaultEncodingFor(ByteArray, &DeltaByteArray)},
	}
	versions := []int{1, 2}

	type written struct {
		name    string
		nonNull int
		nulls   int
		write   func(t *testing.T, opts ...WriterOption) []byte
	}
	sp := func(s string) *string { return &s }
	optRows := []struct {
		name string
		rows []optByteArrayRow
	}{
		{name: "zero", rows: nil},
		{name: "one_null", rows: []optByteArrayRow{{}}},
		{name: "one_empty", rows: []optByteArrayRow{{V: sp("")}}},
		{name: "one", rows: []optByteArrayRow{{V: sp("a")}}},
		{name: "many_mixed", rows: []optByteArrayRow{{}, {V: sp("")}, {V: sp("a")}, {}, {V: sp("hello")}, {V: sp("")}}},
		{name: "many_null", rows: []optByteArrayRow{{}, {}, {}}},
		{name: "many", rows: []optByteArrayRow{{V: sp("a")}, {V: sp("")}, {V: sp("bb")}, {V: sp("ccc")}}},
	}
	reqRows := []struct {
		name string
		rows []reqByteArrayRow
	}{
		{name: "zero", rows: nil},
		{name: "one_empty", rows: []reqByteArrayRow{{}}},
		{name: "one", rows: []reqByteArrayRow{{V: "a"}}},
		{name: "many_mixed", rows: []reqByteArrayRow{{}, {V: "a"}, {V: ""}, {V: "hello"}, {}}},
		{name: "many", rows: []reqByteArrayRow{{V: "a"}, {V: "bb"}, {V: "ccc"}}},
	}

	var cases []written
	for _, tc := range optRows {
		rows := tc.rows
		nonNull, nulls := 0, 0
		for _, row := range rows {
			if row.V == nil {
				nulls++
			} else {
				nonNull++
			}
		}
		cases = append(cases, written{
			name:    "optional/" + tc.name,
			nonNull: nonNull,
			nulls:   nulls,
			write: func(t *testing.T, opts ...WriterOption) []byte {
				t.Helper()
				return writeByteArrayRows(t, rows, opts...)
			},
		})
	}
	for _, tc := range reqRows {
		rows := tc.rows
		cases = append(cases, written{
			name:    "required/" + tc.name,
			nonNull: len(rows),
			write: func(t *testing.T, opts ...WriterOption) []byte {
				t.Helper()
				return writeByteArrayRows(t, rows, opts...)
			},
		})
	}

	for _, enc := range encodings {
		for _, version := range versions {
			for _, tc := range cases {
				t.Run(enc.name+"/v"+strconv.Itoa(version)+"/"+tc.name, func(t *testing.T) {
					opts := []WriterOption{DataPageVersion(version)}
					if enc.opt != nil {
						opts = append(opts, enc.opt)
					}
					data := tc.write(t, opts...)
					assertWrittenDeltaValueCount(t, data, enc.enc, tc.nonNull, tc.nulls)
				})
			}
		}
	}
}

type optByteArrayRow struct {
	V *string `parquet:"v,optional"`
}

type reqByteArrayRow struct {
	V string `parquet:"v"`
}

func assertDeltaPageHeader(t *testing.T, enc format.Encoding, payload []byte, values [][]byte, numValues, numNulls int32) {
	t.Helper()
	count := len(values)
	stream, ok, err := deltaStreamCount(enc, payload)
	if err != nil || !ok || stream != count {
		t.Fatalf("stream count = %d, %v, %v; want %d, true, nil", stream, ok, err, count)
	}

	readers := append(append([]byteArrayPageReader(nil), byteArrayDataReaders...), byteArrayDictReaders...)
	if numNulls > 0 {
		readers = []byteArrayPageReader{{name: "data_v2_nulls", read: func(t *testing.T, enc format.Encoding, payload []byte, numValues int32) (Page, error) {
			return readByteArrayDataV2Nulls(t, enc, payload, numValues, numNulls)
		}}}
	}
	for _, r := range readers {
		t.Run(r.name, func(t *testing.T) {
			page, readErr := r.read(t, enc, payload, numValues)
			if readErr != nil {
				t.Fatal(readErr)
			}
			defer Release(page)

			want := values
			switch {
			case r.name == "dictionary" || r.name == "dictionary_pooled":
				// A dictionary page's length follows the decoded offsets.
			case int(numValues) < count:
				if numValues <= 0 {
					want = nil
				} else {
					want = values[:numValues]
				}
			}
			assertByteArrays(t, page, want)

			// A header at least as long as the stream passes that stream's
			// count (V2 subtracts NumNulls first), so Decode keeps the pooled
			// buffer.
			if r.name != "dictionary" && r.name != "dictionary_pooled" && int(numValues) >= count {
				assertPooledDataPageOffsets(t, page)
			}
			if r.name == "dictionary_pooled" && int(numValues) >= count {
				assertPooledDictionaryOffsets(t, enc, payload, numValues)
			}
		})
	}
}

func assertPooledDataPageOffsets(t *testing.T, page Page) {
	t.Helper()
	bp, ok := page.(*bufferedPage)
	if !ok {
		t.Fatalf("page type = %T, want *bufferedPage", page)
	}
	if bp.offsets == nil {
		t.Fatal("bufferedPage.offsets is nil, want pooled offset buffer")
	}
	bap, ok := bp.Page.(*byteArrayPage)
	if !ok {
		t.Fatalf("inner page type = %T, want *byteArrayPage", bp.Page)
	}
	if !sameUint32Backing(bap.offsets.Slice(), bp.offsets.data.Slice()) {
		t.Fatal("byteArrayPage offsets do not share pooled buffer backing array")
	}
}

func assertPooledDictionaryOffsets(t *testing.T, enc format.Encoding, payload []byte, numValues int32) {
	t.Helper()
	col := byteArrayColumnForTest()
	dict, vbuf, obuf, err := col.decodeDictionaryBuffers(col.compression, DictionaryPageHeader{header: &format.DictionaryPageHeader{
		NumValues: numValues,
		Encoding:  enc,
	}}, newBuffer(bytes.Clone(payload)), -1, true)
	defer bufferUnref(vbuf)
	defer bufferUnref(obuf)
	if err != nil {
		t.Fatal(err)
	}
	if obuf == nil {
		t.Fatal("dictionary obuf is nil, want pooled offset buffer")
	}
	bad, ok := dict.(*byteArrayDictionary)
	if !ok {
		t.Fatalf("dictionary type = %T, want *byteArrayDictionary", dict)
	}
	if !sameUint32Backing(bad.offsets.Slice(), obuf.data.Slice()) {
		t.Fatal("byteArrayDictionary offsets do not share pooled buffer backing array")
	}
}

func readByteArrayDataV2Nulls(t *testing.T, enc format.Encoding, payload []byte, numValues, numNulls int32) (Page, error) {
	t.Helper()
	col := byteArrayColumnForTest()
	return col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
		NumValues: numValues + numNulls,
		NumNulls:  numNulls,
		NumRows:   numValues + numNulls,
		Encoding:  enc,
	}}, bytes.Clone(payload), nil)
}

func writeByteArrayRows[T any](t *testing.T, rows []T, opts ...WriterOption) []byte {
	t.Helper()
	buf := new(bytes.Buffer)
	w := NewGenericWriter[T](buf, opts...)
	if len(rows) > 0 {
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()

	r := NewGenericReader[T](bytes.NewReader(data))
	defer r.Close()
	got := make([]T, len(rows))
	n, err := r.Read(got)
	if len(rows) == 0 {
		if n != 0 || (err != nil && err != io.EOF) {
			t.Fatalf("empty read = %d, %v", n, err)
		}
		return data
	}
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != len(rows) || !reflect.DeepEqual(got[:n], rows) {
		t.Fatalf("read %d rows\ngot:  %#v\nwant: %#v", n, got[:n], rows)
	}
	return data
}

func assertWrittenDeltaValueCount(t *testing.T, data []byte, wantEnc format.Encoding, nonNull, nulls int) {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Root().Columns()) != 1 {
		t.Fatalf("columns = %d, want 1", len(f.Root().Columns()))
	}
	col := f.Root().Columns()[0]
	var gotValues, gotNulls int
	for _, rg := range f.Metadata().RowGroups {
		for _, chunk := range rg.Columns {
			offset := chunk.MetaData.DataPageOffset
			if chunk.MetaData.DictionaryPageOffset != 0 {
				offset = chunk.MetaData.DictionaryPageOffset
			}
			end := offset + chunk.MetaData.TotalCompressedSize
			body := data[offset:end]
			r := bytes.NewReader(body)
			var protocol thrift.CompactProtocol
			decoder := thrift.NewDecoder(protocol.NewReader(r))
			for r.Len() > 0 {
				var header format.PageHeader
				if err := decoder.Decode(&header); err != nil {
					t.Fatal(err)
				}
				page := make([]byte, header.CompressedPageSize)
				if _, err := io.ReadFull(r, page); err != nil {
					t.Fatal(err)
				}
				payload, adjusted, nullCount, enc := deltaPagePayload(t, col, header, page)
				if enc != wantEnc {
					t.Fatalf("page encoding = %s, want %s", enc, wantEnc)
				}
				n, ok, err := deltaStreamCount(enc, payload)
				if err != nil {
					t.Fatal(err)
				}
				if !ok {
					// A page with no non-null values can carry an empty body.
					// Every other untrusted stream is a broken page.
					if len(payload) != 0 || adjusted != 0 {
						t.Fatalf("stream count = %d, ok=%v, header values after nulls = %d, payload=%d bytes", n, ok, adjusted, len(payload))
					}
					n = 0
				}
				if n > adjusted {
					t.Fatalf("stream count = %d, header values after nulls = %d", n, adjusted)
				}
				gotValues += n
				gotNulls += nullCount
			}
		}
	}
	if gotValues != nonNull || gotNulls != nulls {
		t.Fatalf("pages decoded %d values and %d nulls, want %d values and %d nulls", gotValues, gotNulls, nonNull, nulls)
	}
}

func deltaPagePayload(t *testing.T, col *Column, header format.PageHeader, page []byte) (payload []byte, adjusted, nulls int, enc format.Encoding) {
	t.Helper()
	switch header.Type {
	case format.DictionaryPage:
		h := header.DictionaryPageHeader.V
		return page, int(h.NumValues), 0, h.Encoding
	case format.DataPage:
		h := header.DataPageHeader.V
		adjusted = int(h.NumValues)
		payload = page
		if col.MaxRepetitionLevel() > 0 {
			levels, rest, err := decodeLevelsV1(lookupLevelEncoding(h.RepetitionLevelEncoding, byte(col.MaxRepetitionLevel())), adjusted, payload)
			if err != nil {
				t.Fatal(err)
			}
			levels.unref()
			payload = rest
		}
		if col.MaxDefinitionLevel() > 0 {
			levels, rest, err := decodeLevelsV1(lookupLevelEncoding(h.DefinitionLevelEncoding, byte(col.MaxDefinitionLevel())), adjusted, payload)
			if err != nil {
				t.Fatal(err)
			}
			nulls = countLevelsNotEqual(levels.data.Slice(), byte(col.MaxDefinitionLevel()))
			levels.unref()
			adjusted -= nulls
			payload = rest
		}
		return payload, adjusted, nulls, h.Encoding
	case format.DataPageV2:
		h := header.DataPageHeaderV2.V
		rep := int(h.RepetitionLevelsByteLength)
		def := int(h.DefinitionLevelsByteLength)
		if rep < 0 || def < 0 || rep+def > len(page) {
			t.Fatalf("level lengths rep=%d def=%d page=%d", rep, def, len(page))
		}
		nulls = int(h.NumNulls)
		return page[rep+def:], int(h.NumValues) - nulls, nulls, h.Encoding
	default:
		t.Fatalf("page type %s", header.Type)
		return nil, 0, 0, 0
	}
}

func deltaPayloadForTest(t *testing.T, enc encoding.Encoding, values [][]byte, wide int) ([]byte, int) {
	t.Helper()
	if wide > 0 {
		payload := zeroWidthDeltaStreams(enc.Encoding(), wide)
		n, ok, err := deltaStreamCount(enc.Encoding(), payload)
		if err != nil || !ok || n != wide {
			t.Fatalf("zero-width %s count = %d, %v, %v; want %d", enc, n, ok, err, wide)
		}
		return payload, wide
	}
	payload := encodeByteArrayPayload(t, enc, values)
	n, ok, err := deltaStreamCount(enc.Encoding(), payload)
	if err != nil || !ok || n != len(values) {
		t.Fatalf("%s count = %d, %v, %v; want %d", enc, n, ok, err, len(values))
	}
	return payload, len(values)
}

func deltaStreamCount(enc format.Encoding, data []byte) (int, bool, error) {
	switch enc {
	case format.DeltaLengthByteArray:
		return deltalength.ValueCount(data)
	case format.DeltaByteArray:
		return deltalength.ByteArrayValueCount(data)
	default:
		return 0, false, errors.New("not a delta byte array encoding")
	}
}

func zeroWidthDeltaStreams(enc format.Encoding, total int) []byte {
	stream := zeroWidthDeltaPayload(total)
	if enc != format.DeltaByteArray {
		return stream
	}
	return append(stream, zeroWidthDeltaPayload(total)...)
}

func boolName(v bool) string {
	if v {
		return "true"
	}
	return "false"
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
