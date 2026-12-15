package parquet

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/compress/zstd"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	"github.com/parquet-go/parquet-go/internal/thriftcompact"
)

type pageHeaderFixture struct {
	name   string
	header format.PageHeader
}

func pageHeaderFixtures() []pageHeaderFixture {
	stats := format.Statistics{
		Max:             []byte("zzzz"),
		Min:             []byte("aaaa"),
		NullCount:       7,
		DistinctCount:   42,
		MaxValue:        []byte("max-val"),
		MinValue:        []byte("min-val"),
		IsMaxValueExact: thrift.New(true),
		IsMinValueExact: thrift.New(false),
		NaNCount:        thrift.New[int64](3),
	}
	return []pageHeaderFixture{
		{
			name: "v1_no_stats",
			header: format.PageHeader{
				Type:                 format.DataPage,
				UncompressedPageSize: 1024,
				CompressedPageSize:   512,
				DataPageHeader: thrift.New(format.DataPageHeader{
					NumValues:               100,
					Encoding:                format.Plain,
					DefinitionLevelEncoding: format.RLE,
					RepetitionLevelEncoding: format.RLE,
				}),
			},
		},
		{
			name: "v1_with_stats_and_crc",
			header: format.PageHeader{
				Type:                 format.DataPage,
				UncompressedPageSize: 4096,
				CompressedPageSize:   2048,
				CRC:                  -123456789,
				DataPageHeader: thrift.New(format.DataPageHeader{
					NumValues:               500,
					Encoding:                format.RLEDictionary,
					DefinitionLevelEncoding: format.RLE,
					RepetitionLevelEncoding: format.BitPacked,
					Statistics:              stats,
				}),
			},
		},
		{
			name: "v2_is_compressed_omitted",
			header: format.PageHeader{
				Type:                 format.DataPageV2,
				UncompressedPageSize: 8192,
				CompressedPageSize:   1024,
				DataPageHeaderV2: thrift.New(format.DataPageHeaderV2{
					NumValues:                  200,
					NumNulls:                   10,
					NumRows:                    150,
					Encoding:                   format.DeltaBinaryPacked,
					DefinitionLevelsByteLength: 12,
					RepetitionLevelsByteLength: 8,
					Statistics:                 stats,
				}),
			},
		},
		{
			name: "v2_is_compressed_true",
			header: format.PageHeader{
				Type:                 format.DataPageV2,
				UncompressedPageSize: 4096,
				CompressedPageSize:   1000,
				CRC:                  0x7fffffff,
				DataPageHeaderV2: thrift.New(format.DataPageHeaderV2{
					NumValues:                  64,
					NumNulls:                   0,
					NumRows:                    64,
					Encoding:                   format.Plain,
					DefinitionLevelsByteLength: 0,
					RepetitionLevelsByteLength: 0,
					IsCompressed:               thrift.New(true),
					Statistics:                 stats,
				}),
			},
		},
		{
			name: "v2_is_compressed_false",
			header: format.PageHeader{
				Type:                 format.DataPageV2,
				UncompressedPageSize: 256,
				CompressedPageSize:   256,
				DataPageHeaderV2: thrift.New(format.DataPageHeaderV2{
					NumValues:                  32,
					NumNulls:                   5,
					NumRows:                    32,
					Encoding:                   format.ByteStreamSplit,
					DefinitionLevelsByteLength: 4,
					RepetitionLevelsByteLength: 0,
					IsCompressed:               thrift.New(false),
				}),
			},
		},
		{
			name: "dictionary_sorted_true",
			header: format.PageHeader{
				Type:                 format.DictionaryPage,
				UncompressedPageSize: 512,
				CompressedPageSize:   256,
				DictionaryPageHeader: thrift.New(format.DictionaryPageHeader{
					NumValues: 128,
					Encoding:  format.Plain,
					IsSorted:  true,
				}),
			},
		},
		{
			name: "dictionary_sorted_false",
			header: format.PageHeader{
				Type:                 format.DictionaryPage,
				UncompressedPageSize: 512,
				CompressedPageSize:   256,
				DictionaryPageHeader: thrift.New(format.DictionaryPageHeader{
					NumValues: 128,
					Encoding:  format.PlainDictionary,
					IsSorted:  false,
				}),
			},
		},
		{
			name: "index_page",
			header: format.PageHeader{
				Type:                 format.IndexPage,
				UncompressedPageSize: 64,
				CompressedPageSize:   64,
				IndexPageHeader:      thrift.New(format.IndexPageHeader{}),
			},
		},
	}
}

func marshalCompactPageHeader(tb testing.TB, h *format.PageHeader) []byte {
	tb.Helper()
	b, err := thrift.Marshal(&thrift.CompactProtocol{}, h)
	if err != nil {
		tb.Fatalf("thrift.Marshal(PageHeader): %v", err)
	}
	return b
}

func appendCompactFieldHeader(dst []byte, lastID, id int16, typ thrift.Type) []byte {
	delta := int(id) - int(lastID)
	if delta > 0 && delta <= 15 {
		return append(dst, byte(delta<<4)|byte(typ))
	}
	dst = append(dst, byte(typ))
	return binary.AppendVarint(dst, int64(id))
}

func TestDecodePageHeaderParity(t *testing.T) {
	fixtures := pageHeaderFixtures()

	assertEqual := func(t *testing.T, raw []byte) format.PageHeader {
		t.Helper()
		var want format.PageHeader
		if err := thrift.Unmarshal(&thrift.CompactProtocol{}, raw, &want); err != nil {
			t.Fatalf("thrift.Unmarshal failed: %v", err)
		}
		// decodePageHeader intentionally skips page-level Statistics.
		want.DataPageHeader.V.Statistics = format.Statistics{}
		want.DataPageHeaderV2.V.Statistics = format.Statistics{}

		var got format.PageHeader
		br := bufio.NewReader(bytes.NewReader(raw))
		if err := decodePageHeader(br, &got); err != nil {
			t.Fatalf("decodePageHeader failed: %v", err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("decodePageHeader mismatch:\n got: %+v\nwant: %+v", got, want)
		}
		if _, err := br.ReadByte(); err != io.EOF {
			t.Fatalf("decodePageHeader left trailing bytes: err=%v", err)
		}
		return got
	}

	for _, tc := range fixtures {
		t.Run(tc.name, func(t *testing.T) {
			raw := marshalCompactPageHeader(t, &tc.header)
			got := assertEqual(t, raw)

			if tc.name == "v2_is_compressed_omitted" {
				if !(DataPageHeaderV2{&got.DataPageHeaderV2.V}).IsCompressed() {
					t.Fatal("expected IsCompressed() == true when omitted")
				}
			}
			if tc.name == "v2_is_compressed_false" {
				if (DataPageHeaderV2{&got.DataPageHeaderV2.V}).IsCompressed() {
					t.Fatal("expected IsCompressed() == false when explicitly false")
				}
			}

			for cut := range len(raw) {
				var h format.PageHeader
				err := decodePageHeader(bufio.NewReader(bytes.NewReader(raw[:cut])), &h)
				if cut == 0 {
					if !errors.Is(err, io.EOF) {
						t.Fatalf("cut=0: got %v, want io.EOF", err)
					}
					continue
				}
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("cut=%d: got %v, want io.ErrUnexpectedEOF", cut, err)
				}
			}
		})
	}

	t.Run("unknown_fields_all_wire_types_and_explicit_ids", func(t *testing.T) {
		var raw []byte
		var last int16
		// Out-of-order required fields exercising explicit zigzag int16 field IDs.
		raw = appendCompactFieldHeader(raw, last, 3, thrift.I32)
		last = 3
		raw = binary.AppendVarint(raw, 200)
		raw = appendCompactFieldHeader(raw, last, 1, thrift.I32)
		last = 1
		raw = binary.AppendVarint(raw, int64(format.DataPage))
		raw = appendCompactFieldHeader(raw, last, 2, thrift.I32)
		last = 2
		raw = binary.AppendVarint(raw, 400)

		// Unknown fields covering every Thrift Compact Protocol wire type.
		raw = appendCompactFieldHeader(raw, last, 20, thrift.TRUE)
		last = 20
		raw = appendCompactFieldHeader(raw, last, 21, thrift.FALSE)
		last = 21
		raw = appendCompactFieldHeader(raw, last, 22, thrift.I8)
		last = 22
		raw = append(raw, 0x7f)
		raw = appendCompactFieldHeader(raw, last, 23, thrift.I16)
		last = 23
		raw = binary.AppendVarint(raw, math.MinInt16)
		raw = appendCompactFieldHeader(raw, last, 24, thrift.I32)
		last = 24
		raw = binary.AppendVarint(raw, math.MinInt32)
		raw = appendCompactFieldHeader(raw, last, 25, thrift.I64)
		last = 25
		raw = binary.AppendVarint(raw, math.MinInt64)
		raw = appendCompactFieldHeader(raw, last, 26, thrift.DOUBLE)
		last = 26
		raw = append(raw, 1, 2, 3, 4, 5, 6, 7, 8)
		raw = appendCompactFieldHeader(raw, last, 27, thrift.BINARY)
		last = 27
		raw = binary.AppendUvarint(raw, 5)
		raw = append(raw, "hello"...)
		// LIST with BOOL (2) and TRUE (1) element types: each occupies 1 byte.
		raw = appendCompactFieldHeader(raw, last, 28, thrift.LIST)
		last = 28
		raw = append(raw, byte(2<<4)|byte(thrift.BOOL), 1, 0)
		raw = appendCompactFieldHeader(raw, last, 29, thrift.LIST)
		last = 29
		raw = append(raw, byte(2<<4)|byte(thrift.TRUE), 1, 1)
		// LIST extended (>= 15 elements).
		raw = appendCompactFieldHeader(raw, last, 30, thrift.LIST)
		last = 30
		raw = append(raw, 0xF0|byte(thrift.I32))
		raw = binary.AppendUvarint(raw, 16)
		for i := range 16 {
			raw = binary.AppendVarint(raw, int64(i))
		}
		// SET of binary.
		raw = appendCompactFieldHeader(raw, last, 31, thrift.SET)
		last = 31
		raw = append(raw, byte(1<<4)|byte(thrift.BINARY))
		raw = binary.AppendUvarint(raw, 2)
		raw = append(raw, 'a', 'b')
		// Empty MAP (no key/value type byte).
		raw = appendCompactFieldHeader(raw, last, 32, thrift.MAP)
		last = 32
		raw = binary.AppendUvarint(raw, 0)
		// Non-empty MAP (i32 -> TRUE) where value type is thrift.TRUE (1 byte per value).
		raw = appendCompactFieldHeader(raw, last, 33, thrift.MAP)
		last = 33
		raw = binary.AppendUvarint(raw, 2)
		raw = append(raw, byte(thrift.I32<<4)|byte(thrift.TRUE))
		raw = binary.AppendVarint(raw, 1)
		raw = append(raw, 1)
		raw = binary.AppendVarint(raw, 2)
		raw = append(raw, 0)
		// Nested STRUCT.
		raw = appendCompactFieldHeader(raw, last, 34, thrift.STRUCT)
		last = 34
		raw = appendCompactFieldHeader(raw, 0, 1, thrift.BINARY)
		raw = binary.AppendUvarint(raw, 3)
		raw = append(raw, 'x', 'y', 'z')
		raw = append(raw, byte(thrift.STOP))
		// UUID (16 bytes).
		raw = appendCompactFieldHeader(raw, last, 35, thrift.UUID)
		last = 35
		raw = append(raw, make([]byte, 16)...)
		// Optional field with wrong wire type (CRC as BINARY -> skipped, left 0).
		raw = appendCompactFieldHeader(raw, last, 4, thrift.BINARY)
		last = 4
		raw = binary.AppendUvarint(raw, 2)
		raw = append(raw, 'o', 'k')
		// Valid DataPageHeader after all unknown fields.
		raw = appendCompactFieldHeader(raw, last, 5, thrift.STRUCT)
		raw = appendCompactFieldHeader(raw, 0, 1, thrift.I32)
		raw = binary.AppendVarint(raw, 77)
		raw = appendCompactFieldHeader(raw, 1, 2, thrift.I32)
		raw = binary.AppendVarint(raw, int64(format.Plain))
		raw = appendCompactFieldHeader(raw, 2, 3, thrift.I32)
		raw = binary.AppendVarint(raw, int64(format.RLE))
		raw = appendCompactFieldHeader(raw, 3, 4, thrift.I32)
		raw = binary.AppendVarint(raw, int64(format.RLE))
		raw = append(raw, byte(thrift.STOP), byte(thrift.STOP))

		assertEqual(t, raw)
	})

	t.Run("back_to_back_stream_and_reuse_clears_stale_fields", func(t *testing.T) {
		var stream bytes.Buffer
		for _, tc := range fixtures {
			stream.Write(marshalCompactPageHeader(t, &tc.header))
		}
		br := bufio.NewReader(&stream)
		// Reuse a single PageHeader across V1 (with CRC) -> V2 (without CRC) -> etc.
		var reused format.PageHeader
		for _, tc := range fixtures {
			if err := decodePageHeader(br, &reused); err != nil {
				t.Fatalf("%s: decodePageHeader failed: %v", tc.name, err)
			}
			want := tc.header
			want.DataPageHeader.V.Statistics = format.Statistics{}
			want.DataPageHeaderV2.V.Statistics = format.Statistics{}
			if !reflect.DeepEqual(reused, want) {
				t.Fatalf("%s: mismatch:\n got: %+v\nwant: %+v", tc.name, reused, want)
			}
		}
		if err := decodePageHeader(br, &reused); !errors.Is(err, io.EOF) {
			t.Fatalf("expected io.EOF after stream, got %v", err)
		}
	})
}

func TestDecodePageHeaderErrors(t *testing.T) {
	decode := func(raw []byte) error {
		var h format.PageHeader
		return decodePageHeader(bufio.NewReader(bytes.NewReader(raw)), &h)
	}

	assertMissingField := func(t *testing.T, raw []byte, wantID int16) {
		t.Helper()
		var want format.PageHeader
		wantErr := thrift.Unmarshal(&thrift.CompactProtocol{}, raw, &want)
		var wantMissing *thrift.MissingField
		if !errors.As(wantErr, &wantMissing) || wantMissing.Field.ID != wantID {
			t.Fatalf("thrift.Unmarshal: got %v, want MissingField ID %d", wantErr, wantID)
		}
		err := decode(raw)
		var missing *thrift.MissingField
		if !errors.As(err, &missing) || missing.Field != wantMissing.Field {
			t.Fatalf("decodePageHeader: got %v, want MissingField %v", err, wantMissing.Field)
		}
	}

	t.Run("required_field_wrong_wire_type", func(t *testing.T) {
		var raw []byte
		raw = appendCompactFieldHeader(raw, 0, 1, thrift.BINARY)
		raw = binary.AppendUvarint(raw, 3)
		raw = append(raw, "bad"...)
		raw = appendCompactFieldHeader(raw, 1, 2, thrift.I32)
		raw = binary.AppendVarint(raw, 100)
		raw = appendCompactFieldHeader(raw, 2, 3, thrift.I32)
		raw = binary.AppendVarint(raw, 50)
		raw = append(raw, byte(thrift.STOP))
		assertMissingField(t, raw, 1)
	})

	t.Run("missing_required_substruct_fields", func(t *testing.T) {
		baseHeader := func(subFieldID int16, subBody []byte) []byte {
			var raw []byte
			raw = appendCompactFieldHeader(raw, 0, 1, thrift.I32)
			raw = binary.AppendVarint(raw, int64(format.DataPage))
			raw = appendCompactFieldHeader(raw, 1, 2, thrift.I32)
			raw = binary.AppendVarint(raw, 100)
			raw = appendCompactFieldHeader(raw, 2, 3, thrift.I32)
			raw = binary.AppendVarint(raw, 50)
			raw = appendCompactFieldHeader(raw, 3, subFieldID, thrift.STRUCT)
			raw = append(raw, subBody...)
			raw = append(raw, byte(thrift.STOP), byte(thrift.STOP))
			return raw
		}
		// DataPageHeader missing field 4 (RepetitionLevelEncoding).
		var dph []byte
		dph = appendCompactFieldHeader(dph, 0, 1, thrift.I32)
		dph = binary.AppendVarint(dph, 10)
		dph = appendCompactFieldHeader(dph, 1, 2, thrift.I32)
		dph = binary.AppendVarint(dph, 0)
		dph = appendCompactFieldHeader(dph, 2, 3, thrift.I32)
		dph = binary.AppendVarint(dph, 3)
		assertMissingField(t, baseHeader(5, dph), 4)

		// DictionaryPageHeader missing field 2 (Encoding).
		var dict []byte
		dict = appendCompactFieldHeader(dict, 0, 1, thrift.I32)
		dict = binary.AppendVarint(dict, 10)
		assertMissingField(t, baseHeader(7, dict), 2)

		// DataPageHeaderV2 missing field 6 (RepetitionLevelsByteLength).
		var v2 []byte
		for id := int16(1); id <= 5; id++ {
			v2 = appendCompactFieldHeader(v2, id-1, id, thrift.I32)
			v2 = binary.AppendVarint(v2, 1)
		}
		assertMissingField(t, baseHeader(8, v2), 6)
	})

	t.Run("range_and_overflow_errors", func(t *testing.T) {
		cases := []struct {
			name    string
			raw     []byte
			wantSub string
		}{
			{
				name: "int16_field_id_overflow",
				raw: func() []byte {
					raw := []byte{byte(thrift.I32)}
					return binary.AppendVarint(raw, math.MaxInt16+1)
				}(),
				wantSub: "int16 varint out of range",
			},
			{
				name: "int32_max_overflow",
				raw: func() []byte {
					raw := appendCompactFieldHeader(nil, 0, 1, thrift.I32)
					return binary.AppendVarint(raw, math.MaxInt32+1)
				}(),
				wantSub: "int32 varint out of range",
			},
			{
				name: "int32_min_underflow",
				raw: func() []byte {
					raw := appendCompactFieldHeader(nil, 0, 1, thrift.I32)
					return binary.AppendVarint(raw, math.MinInt32-1)
				}(),
				wantSub: "int32 varint out of range",
			},
			{
				name:    "varint_64bit_overflow",
				raw:     []byte{byte(1<<4) | byte(thrift.I32), 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01},
				wantSub: "varint overflows",
			},
			{
				name: "binary_length_out_of_range",
				raw: func() []byte {
					raw := appendCompactFieldHeader(nil, 0, 20, thrift.BINARY)
					return binary.AppendUvarint(raw, uint64(math.MaxInt32)+1)
				}(),
				wantSub: "length varint out of range",
			},
			{
				name:    "unsupported_wire_type",
				raw:     []byte{byte(1<<4) | 15, byte(thrift.STOP)},
				wantSub: "unsupported thrift type 15",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := decode(tc.raw)
				if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
					t.Fatalf("got %v, want error containing %q", err, tc.wantSub)
				}
			})
		}
	})

	t.Run("huge_declared_sizes_short_input", func(t *testing.T) {
		// Binary length larger than remaining input.
		bin := appendCompactFieldHeader(nil, 0, 20, thrift.BINARY)
		bin = binary.AppendUvarint(bin, 100)
		bin = append(bin, "short"...)
		if err := decode(bin); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("binary: got %v, want io.ErrUnexpectedEOF", err)
		}

		// Huge declared LIST size (MaxInt32) on short input must fail immediately with EOF.
		lst := appendCompactFieldHeader(nil, 0, 20, thrift.LIST)
		lst = append(lst, 0xF0|byte(thrift.I8))
		lst = binary.AppendUvarint(lst, math.MaxInt32)
		lst = append(lst, 1, 2)
		if err := decode(lst); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("list: got %v, want io.ErrUnexpectedEOF", err)
		}

		// Huge declared MAP size (MaxInt32) on short input must fail immediately with EOF.
		mp := appendCompactFieldHeader(nil, 0, 20, thrift.MAP)
		mp = binary.AppendUvarint(mp, math.MaxInt32)
		mp = append(mp, byte(thrift.I8<<4)|byte(thrift.I8), 1, 2)
		if err := decode(mp); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("map: got %v, want io.ErrUnexpectedEOF", err)
		}
	})

	t.Run("deep_nesting_guards", func(t *testing.T) {
		var nestedStruct []byte
		for range thriftcompact.MaxSkipDepth + 5 {
			nestedStruct = append(nestedStruct, byte(1<<4)|byte(thrift.STRUCT))
		}
		for range thriftcompact.MaxSkipDepth + 5 {
			nestedStruct = append(nestedStruct, byte(thrift.STOP))
		}
		if err := decode(nestedStruct); !errors.Is(err, thriftcompact.ErrNestingTooDeep) {
			t.Fatalf("struct: got %v, want thriftcompact.ErrNestingTooDeep", err)
		}

		nestedList := appendCompactFieldHeader(nil, 0, 20, thrift.LIST)
		for range thriftcompact.MaxSkipDepth + 5 {
			nestedList = append(nestedList, byte(1<<4)|byte(thrift.LIST))
		}
		nestedList = append(nestedList, byte(0<<4)|byte(thrift.I32))
		if err := decode(nestedList); !errors.Is(err, thriftcompact.ErrNestingTooDeep) {
			t.Fatalf("list: got %v, want thriftcompact.ErrNestingTooDeep", err)
		}

		nestedMap := appendCompactFieldHeader(nil, 0, 20, thrift.MAP)
		for range thriftcompact.MaxSkipDepth + 5 {
			nestedMap = binary.AppendUvarint(nestedMap, 1)
			nestedMap = append(nestedMap, byte(thrift.I8<<4)|byte(thrift.MAP), 0)
		}
		nestedMap = binary.AppendUvarint(nestedMap, 0)
		if err := decode(nestedMap); !errors.Is(err, thriftcompact.ErrNestingTooDeep) {
			t.Fatalf("map: got %v, want thriftcompact.ErrNestingTooDeep", err)
		}
	})
}

func TestDecodePageHeaderZeroAllocs(t *testing.T) {
	for _, tc := range pageHeaderFixtures() {
		t.Run(tc.name, func(t *testing.T) {
			raw := marshalCompactPageHeader(t, &tc.header)
			sr := bytes.NewReader(raw)
			br := bufio.NewReaderSize(sr, 256)

			allocs := testing.AllocsPerRun(100, func() {
				var h format.PageHeader
				sr.Reset(raw)
				br.Reset(sr)
				if err := decodePageHeader(br, &h); err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("decodePageHeader: got %.0f allocs/op, want 0", allocs)
			}
		})
	}
}

func BenchmarkDecodePageHeader(b *testing.B) {
	wanted := map[string]bool{
		"v1_with_stats_and_crc":    true,
		"v2_is_compressed_omitted": true,
		"dictionary_sorted_true":   true,
	}
	for _, tc := range pageHeaderFixtures() {
		if !wanted[tc.name] {
			continue
		}
		raw := marshalCompactPageHeader(b, &tc.header)
		b.Run(tc.name, func(b *testing.B) {
			sr := bytes.NewReader(raw)
			br := bufio.NewReaderSize(sr, 256)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var h format.PageHeader
				sr.Reset(raw)
				br.Reset(sr)
				if err := decodePageHeader(br, &h); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkFilePagesReadPage(b *testing.B) {
	type benchRow struct {
		Tag string `parquet:"tag,dict"`
		Val int64  `parquet:"val"`
	}

	rows := make([]benchRow, 5000)
	tags := []string{"alpha", "beta", "gamma", "delta", "epsilon"}
	for i := range rows {
		rows[i] = benchRow{
			Tag: tags[i%len(tags)],
			Val: int64(i),
		}
	}

	for _, tc := range []struct {
		name string
		opts []WriterOption
	}{
		{
			name: "v1_zstd",
			opts: []WriterOption{
				DataPageVersion(1),
				Compression(&zstd.Codec{}),
				PageBufferSize(1024),
			},
		},
		{
			name: "v2_zstd",
			opts: []WriterOption{
				DataPageVersion(2),
				Compression(&zstd.Codec{}),
				PageBufferSize(1024),
			},
		},
	} {
		var buf bytes.Buffer
		w := NewGenericWriter[benchRow](&buf, tc.opts...)
		if _, err := w.Write(rows); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		raw := buf.Bytes()
		f, err := OpenFile(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			b.Fatal(err)
		}
		rg := f.RowGroups()[0]

		for _, col := range []struct {
			name string
			idx  int
		}{
			{name: "dict_tag", idx: 0},
			{name: "multi_page_int64", idx: 1},
		} {
			chunk := rg.ColumnChunks()[col.idx]
			b.Run(tc.name+"/"+col.name, func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					pages := chunk.Pages()
					for {
						p, err := pages.ReadPage()
						if err == io.EOF {
							break
						}
						if err != nil {
							b.Fatal(err)
						}
						Release(p)
					}
					if err := pages.Close(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
