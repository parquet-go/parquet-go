package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/encoding/bitpacked"
	"github.com/parquet-go/parquet-go/format"
)

func TestDecodeLevelsV1Length(t *testing.T) {
	enc := &levelEncodingsRLE[0]
	levels := []byte{1, 0, 1, 1, 0}
	payload := encodeLevelPayload(t, enc, levels)

	tests := []struct {
		name    string
		data    []byte
		num     int
		want    []byte
		rest    []byte
		wantErr bool
	}{
		{name: "length 0x80000000", data: levelPrefix(0x80000000, []byte{0}), wantErr: true},
		{name: "length 0xFFFFFFFF", data: levelPrefix(0xFFFFFFFF, []byte{0}), wantErr: true},
		{name: "one past remaining", data: levelPrefix(1, nil), wantErr: true},
		{name: "one past remaining with a byte", data: levelPrefix(2, []byte{0}), wantErr: true},
		{name: "exact fit empty", data: levelPrefix(0, nil), want: []byte{}, rest: []byte{}},
		{
			name: "exact fit",
			data: append(levelPrefix(uint32(len(payload)), payload), 0x5a),
			num:  len(levels),
			want: levels,
			rest: []byte{0x5a},
		},
		{name: "empty input", data: nil, wantErr: true},
		{name: "truncated 1", data: []byte{0x01}, wantErr: true},
		{name: "truncated 2", data: []byte{0x01, 0x00}, wantErr: true},
		{name: "truncated 3", data: []byte{0x01, 0x00, 0x00}, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, rest, err := decodeLevelsV1(enc, test.num, test.data)
			if got != nil {
				defer got.unref()
			}
			if test.wantErr {
				if got != nil {
					t.Fatalf("levels buffer = %d bytes, want nil", got.data.Len())
				}
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("err = %v, want %v", err, io.ErrUnexpectedEOF)
				}
				if !bytes.Equal(rest, test.data) {
					t.Fatalf("rest = %x, want the input unchanged", rest)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got == nil {
				t.Fatal("levels buffer is nil")
			}
			if !bytes.Equal(got.data.Slice(), test.want) {
				t.Fatalf("levels = %x, want %x", got.data.Slice(), test.want)
			}
			if !bytes.Equal(rest, test.rest) {
				t.Fatalf("rest = %x, want %x", rest, test.rest)
			}
		})
	}
}

func TestLevelBlockEnd(t *testing.T) {
	// These are the lengths a uint32 prefix becomes. On 32-bit the
	// conversion is negative, which is the case a 64-bit int does not
	// produce for the same bits. On 64-bit the conversion is a large
	// positive length that still has to be rejected.
	for _, length := range []uint32{0x80000000, 0xFFFFFFFF} {
		n := int(length)
		if bits.UintSize == 32 && n >= 0 {
			t.Fatalf("int(%#x) = %d, want a negative length", length, n)
		}
		if end, ok := levelBlockEnd(8, n); ok {
			t.Fatalf("levelBlockEnd(8, int(%#x)=%d) = %d, want rejected", length, n, end)
		}
	}

	// Force the negative int a 32-bit conversion of those prefixes produces,
	// including on platforms where int(uint32) cannot be negative.
	for _, n := range []int{-1, math.MinInt32, math.MinInt} {
		if end, ok := levelBlockEnd(8, n); ok {
			t.Fatalf("levelBlockEnd(8, %d) = %d, want rejected", n, end)
		}
	}

	end, ok := levelBlockEnd(8, 4)
	if !ok || end != 8 {
		t.Fatalf("levelBlockEnd(8, 4) = %d, %v, want 8, true", end, ok)
	}
	if end, ok := levelBlockEnd(8, 5); ok {
		t.Fatalf("levelBlockEnd(8, 5) = %d, want rejected", end)
	}
	if end, ok := levelBlockEnd(4, 0); !ok || end != 4 {
		t.Fatalf("levelBlockEnd(4, 0) = %d, %v, want 4, true", end, ok)
	}
	if end, ok := levelBlockEnd(3, 0); ok {
		t.Fatalf("levelBlockEnd(3, 0) = %d, want rejected", end)
	}
	if end, ok := levelBlockEnd(0, 0); ok {
		t.Fatalf("levelBlockEnd(0, 0) = %d, want rejected", end)
	}
}

func encodeLevelPayload(t *testing.T, enc encoding.Encoding, levels []byte) []byte {
	t.Helper()
	payload, err := enc.EncodeLevels(nil, levels)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func levelPrefix(length uint32, payload []byte) []byte {
	buf := make([]byte, 4+len(payload))
	binary.LittleEndian.PutUint32(buf, length)
	copy(buf[4:], payload)
	return buf
}

func TestBitPackedDataPageLevels(t *testing.T) {
	for _, kind := range []string{"definition", "repetition"} {
		for _, maxLevel := range []byte{1, 4} {
			t.Run(fmt.Sprintf("%s/max=%d", kind, maxLevel), func(t *testing.T) {
				col := &Column{typ: Int32Type, maxDefinitionLevel: maxLevel,
					schema: &format.SchemaElement{Name: "value"}}
				if kind == "repetition" {
					col.maxRepetitionLevel = maxLevel
				}
				enc := &bitpacked.Encoding{BitWidth: bits.Len8(maxLevel)}
				n := 1
				if maxLevel == 4 {
					n = 3 // Nine bits: one byte cannot hold the third level.
				}
				rep := encodeLevelPayload(t, enc, make([]byte, n))
				def := encodeLevelPayload(t, enc, bytes.Repeat([]byte{maxLevel}, n))
				header := DataPageHeaderV1{header: &format.DataPageHeader{
					NumValues: int32(n), Encoding: format.Plain,
					DefinitionLevelEncoding: format.BitPacked,
					RepetitionLevelEncoding: format.BitPacked,
				}}
				for _, truncated := range []bool{false, true} {
					t.Run(fmt.Sprintf("truncated=%t", truncated), func(t *testing.T) {
						r, d := rep, def
						if truncated {
							if kind == "repetition" {
								r = r[:len(r)-1]
							} else {
								d = d[:len(d)-1]
							}
						}
						var data []byte
						if col.maxRepetitionLevel > 0 {
							data = levelPrefix(uint32(len(r)), r)
						}
						data = append(data, levelPrefix(uint32(len(d)), d)...)
						for i := range n {
							data = binary.LittleEndian.AppendUint32(data, uint32(i+10))
						}
						page, err := col.DecodeDataPageV1(header, data, nil)
						if page != nil {
							defer Release(page)
						}
						if truncated {
							if err == nil || !strings.Contains(err.Error(), "decoding "+kind+" levels") {
								t.Fatalf("truncated %s levels: got %v, want a level decode error", kind, err)
							}
							return
						}
						if err != nil {
							t.Fatal(err)
						}
						values := make([]Value, n+1)
						count, err := page.Values().ReadValues(values)
						if count != n || (err != nil && err != io.EOF) {
							t.Fatalf("ReadValues = %d, %v; want %d values", count, err, n)
						}
						for i, value := range values[:count] {
							if value.IsNull() || value.Int32() != int32(i+10) || value.DefinitionLevel() != int(maxLevel) || value.RepetitionLevel() != 0 {
								t.Errorf("value[%d] = %+v", i, value)
							}
						}
					})
				}
			})
		}
	}
}

func TestDecodeLevelsShort(t *testing.T) {
	for _, enc := range []encoding.Encoding{&levelEncodingsBitPacked[2], &levelEncodingsRLE[0]} {
		t.Run(enc.String(), func(t *testing.T) {
			// Empty input cannot provide any of the declared levels.
			levels, err := decodeLevels(enc, 1, nil)
			if levels != nil {
				defer levels.unref()
			}
			if err == nil || levels != nil {
				t.Fatalf("decodeLevels(short) = %v, %v; want nil levels and an error", levels, err)
			}
		})
	}
}

func TestShortLevelPages(t *testing.T) {
	const numValues = 3
	// Full payloads contain three zero repetition levels or three definition
	// levels of four. Each short payload has only two complete levels.
	for _, codec := range []struct {
		name               string
		encoding           format.Encoding
		version            int
		rep, def           []byte
		shortRep, shortDef []byte
	}{
		{"BIT_PACKED V1", format.BitPacked, 1, []byte{0, 0}, []byte{0x92, 0}, []byte{0}, []byte{0x92}},
		{"RLE V1", format.RLE, 1, []byte{6, 0}, []byte{6, 4}, []byte{4, 0}, []byte{4, 4}},
		{"RLE V2", format.RLE, 2, []byte{6, 0}, []byte{6, 4}, []byte{4, 0}, []byte{4, 4}},
	} {
		for _, kind := range []string{"repetition", "definition"} {
			t.Run(codec.name+"/"+kind, func(t *testing.T) {
				col := &Column{typ: Int32Type, maxDefinitionLevel: 4, maxRepetitionLevel: 4,
					schema: &format.SchemaElement{Name: "value"}}
				rep, def := codec.rep, codec.def
				if kind == "repetition" {
					rep = codec.shortRep
				} else {
					def = codec.shortDef
				}
				var data []byte
				var page Page
				var err error
				if codec.version == 1 {
					data = append(levelPrefix(uint32(len(rep)), rep), levelPrefix(uint32(len(def)), def)...)
				} else {
					data = append(append(data, rep...), def...)
				}
				for i := range numValues {
					data = binary.LittleEndian.AppendUint32(data, uint32(i+10))
				}
				if codec.version == 1 {
					page, err = col.DecodeDataPageV1(DataPageHeaderV1{header: &format.DataPageHeader{
						NumValues: numValues, Encoding: format.Plain, DefinitionLevelEncoding: codec.encoding,
						RepetitionLevelEncoding: codec.encoding,
					}}, data, nil)
				} else {
					page, err = col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
						NumValues: numValues, NumRows: numValues, Encoding: format.Plain,
						RepetitionLevelsByteLength: int32(len(rep)), DefinitionLevelsByteLength: int32(len(def)),
					}}, data, nil)
				}
				if page != nil {
					defer Release(page)
				}
				if page != nil || err == nil || !strings.Contains(err.Error(), "decoding "+kind+" levels") {
					t.Fatalf("short %s levels: page=%v err=%v, want no page and a level decode error", kind, page, err)
				}
			})
		}
	}
}
