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

func TestDecodeLevelsV2Length(t *testing.T) {
	enc := &levelEncodingsRLE[0]
	levels := []byte{1, 0, 1, 1, 0}
	payload := encodeLevelPayload(t, enc, levels)

	for _, length := range []int64{-1, math.MinInt32, int64(len(payload)) + 1, math.MaxInt32} {
		t.Run(fmt.Sprintf("length %d of %d bytes", length, len(payload)), func(t *testing.T) {
			got, rest, err := decodeLevelsV2(enc, len(levels), payload, length)
			if got != nil {
				defer got.unref()
				t.Fatalf("levels buffer = %d bytes, want nil", got.data.Len())
			}
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("err = %v, want %v", err, io.ErrUnexpectedEOF)
			}
			if !bytes.Equal(rest, payload) {
				t.Fatalf("rest = %x, want the input unchanged", rest)
			}
		})
	}

	data := append(append([]byte{}, payload...), 0x5a)
	got, rest, err := decodeLevelsV2(enc, len(levels), data, int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	defer got.unref()
	if !bytes.Equal(got.data.Slice(), levels) {
		t.Fatalf("levels = %x, want %x", got.data.Slice(), levels)
	}
	if !bytes.Equal(rest, []byte{0x5a}) {
		t.Fatalf("rest = %x, want 5a", rest)
	}
}

func TestSkipLevelsV2Length(t *testing.T) {
	data := []byte{1, 2, 3, 4}
	for _, length := range []int64{-1, math.MinInt32, int64(len(data)), int64(len(data)) + 1} {
		t.Run(fmt.Sprintf("length %d of %d bytes", length, len(data)), func(t *testing.T) {
			rest, err := skipLevelsV2(data, length)
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("err = %v, want %v", err, io.ErrUnexpectedEOF)
			}
			if !bytes.Equal(rest, data) {
				t.Fatalf("rest = %x, want the input unchanged", rest)
			}
		})
	}

	rest, err := skipLevelsV2(data, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rest, []byte{3, 4}) {
		t.Fatalf("rest = %x, want 0304", rest)
	}
}

func TestDecodeDataPageV2LevelLengthPastPage(t *testing.T) {
	// A data page v2 header declares the byte length of its level sections.
	// A corrupted header can declare more bytes than the page holds, which
	// must be reported as an error instead of slicing past the page.
	for _, kind := range []string{"repetition", "definition"} {
		t.Run(kind, func(t *testing.T) {
			col := &Column{typ: Int32Type, maxDefinitionLevel: 1, maxRepetitionLevel: 1,
				schema: &format.SchemaElement{Name: "value"}}
			data := []byte{2, 0, 2, 1, 10, 0, 0, 0}
			header := &format.DataPageHeaderV2{
				NumValues: 1, NumRows: 1, Encoding: format.Plain,
				RepetitionLevelsByteLength: 2, DefinitionLevelsByteLength: 2,
			}
			if kind == "repetition" {
				header.RepetitionLevelsByteLength = 24
			} else {
				header.DefinitionLevelsByteLength = 24
			}
			page, err := col.DecodeDataPageV2(DataPageHeaderV2{header: header}, data, nil)
			if page != nil {
				defer Release(page)
			}
			if page != nil || !errors.Is(err, io.ErrUnexpectedEOF) || !strings.Contains(err.Error(), "decoding "+kind+" levels") {
				t.Fatalf("%s levels past the page: page=%v err=%v, want no page and an unexpected EOF", kind, page, err)
			}
		})
	}
}

func TestDecodeDataPageV2NegativeLevelLength(t *testing.T) {
	// DataPageHeaderV2 stores level byte lengths as int32. A negative
	// length is not a valid slice bound, and must be reported as an error
	// instead of panicking.
	for _, kind := range []string{"repetition", "definition"} {
		t.Run(kind, func(t *testing.T) {
			col := &Column{typ: Int32Type, maxDefinitionLevel: 1, maxRepetitionLevel: 1,
				schema: &format.SchemaElement{Name: "value"}}
			data := []byte{2, 0, 2, 1, 10, 0, 0, 0}
			header := &format.DataPageHeaderV2{
				NumValues: 1, NumRows: 1, Encoding: format.Plain,
				RepetitionLevelsByteLength: 2, DefinitionLevelsByteLength: 2,
			}
			if kind == "repetition" {
				header.RepetitionLevelsByteLength = -1
			} else {
				header.DefinitionLevelsByteLength = -1
			}
			page, err := col.DecodeDataPageV2(DataPageHeaderV2{header: header}, data, nil)
			if page != nil {
				defer Release(page)
			}
			if page != nil || !errors.Is(err, io.ErrUnexpectedEOF) || !strings.Contains(err.Error(), "decoding "+kind+" levels") {
				t.Fatalf("%s levels with a negative length: page=%v err=%v, want no page and an unexpected EOF", kind, page, err)
			}
		})
	}
}

func TestDecodeDataPageV2WithoutLevels(t *testing.T) {
	// PyArrow can write data pages v2 that have no values, and no level data.
	columns := map[string]*Column{
		"optional": {typ: Int32Type, maxDefinitionLevel: 1, schema: &format.SchemaElement{Name: "value"}},
		"repeated": {typ: Int32Type, maxDefinitionLevel: 1, maxRepetitionLevel: 1, schema: &format.SchemaElement{Name: "value"}},
	}
	for name, col := range columns {
		t.Run(name, func(t *testing.T) {
			header := &format.DataPageHeaderV2{Encoding: format.Plain}
			page, err := col.DecodeDataPageV2(DataPageHeaderV2{header: header}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer Release(page)
			if page.NumValues() != 0 || page.NumRows() != 0 {
				t.Fatalf("got %d values and %d rows, want none", page.NumValues(), page.NumRows())
			}

			// The levels are required if the page has values.
			header.NumValues, header.NumRows = 1, 1
			data := []byte{10, 0, 0, 0}
			page, err = col.DecodeDataPageV2(DataPageHeaderV2{header: header}, data, nil)
			if page != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("missing levels: page=%v err=%v, want no page and an unexpected EOF", page, err)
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

func TestBitPackedLevelCount(t *testing.T) {
	// Test the level payload independently of page framing.
	for _, test := range []struct {
		name          string
		maxLevel      byte
		payload, want []byte
	}{
		{"present", 1, []byte{0x80}, []byte{1}},
		{"null", 1, []byte{0}, []byte{0}},
		{"three levels", 4, []byte{0x90, 0x80}, []byte{4, 4, 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			enc := lookupLevelEncoding(format.BitPacked, test.maxLevel)
			n := len(test.want)
			levels, err := decodeLevels(enc, n, test.payload)
			if err != nil {
				t.Fatal(err)
			}
			defer levels.unref()
			if !bytes.Equal(levels.data.Slice(), test.want) {
				t.Errorf("levels = %v, want %v", levels.data.Slice(), test.want)
			}
			short := test.payload[:len(test.payload)-1]
			got, err := decodeLevels(enc, n, short)
			if got != nil {
				defer got.unref()
			}
			if got != nil || err == nil {
				t.Errorf("decodeLevels(%x): non-nil buffer=%t, err=%v; want nil levels and an error", short, got != nil, err)
			}
		})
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

// CheckShortLevelPages exercises both RLE page versions under the buffer leak check.
func CheckShortLevelPages(t *testing.T) {
	const numValues = 3
	for _, version := range []int{1, 2} {
		for _, kind := range []string{"repetition", "definition"} {
			t.Run(fmt.Sprintf("RLE V%d/%s", version, kind), func(t *testing.T) {
				col := &Column{typ: Int32Type, maxDefinitionLevel: 4, maxRepetitionLevel: 4,
					schema: &format.SchemaElement{Name: "value"}}
				// Shorten one run from three levels to two.
				rep, def := []byte{6, 0}, []byte{6, 4}
				if kind == "repetition" {
					rep[0] = 4
				} else {
					def[0] = 4
				}
				var data []byte
				var page Page
				var err error
				if version == 1 {
					data = append(levelPrefix(uint32(len(rep)), rep), levelPrefix(uint32(len(def)), def)...)
				} else {
					data = append(append(data, rep...), def...)
				}
				for i := range numValues {
					data = binary.LittleEndian.AppendUint32(data, uint32(i+10))
				}
				if version == 1 {
					page, err = col.DecodeDataPageV1(DataPageHeaderV1{header: &format.DataPageHeader{
						NumValues: numValues, Encoding: format.Plain, DefinitionLevelEncoding: format.RLE,
						RepetitionLevelEncoding: format.RLE,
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
