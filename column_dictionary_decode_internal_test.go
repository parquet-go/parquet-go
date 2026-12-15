package parquet

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"
)

func encodePlainBytes(ss ...string) []byte {
	var raw []byte
	for _, s := range ss {
		raw = binary.LittleEndian.AppendUint32(raw, uint32(len(s)))
		raw = append(raw, s...)
	}
	return raw
}

func TestDecodeDictionary(t *testing.T) {
	mustAppend := func(v any) []byte {
		b, err := binary.Append(nil, binary.LittleEndian, v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	int96Vals := []deprecated.Int96{{1, 2, 3}, {4, 5, 6}}
	flba8a, flba8b := bytes.Repeat([]byte{0x01}, 8), bytes.Repeat([]byte{0xfe}, 8)
	flba16a, flba16b := bytes.Repeat([]byte{0x02}, 16), bytes.Repeat([]byte{0xfd}, 16)

	tests := []struct {
		name string
		typ  Type
		enc  format.Encoding
		raw  []byte
		want []Value
	}{
		{
			name: "Boolean",
			typ:  BooleanType,
			enc:  format.PlainDictionary,
			raw:  []byte{0b00000101},
			want: []Value{BooleanValue(true), BooleanValue(false), BooleanValue(true)},
		},
		{
			name: "Int32",
			typ:  Int32Type,
			enc:  format.PlainDictionary,
			raw:  mustAppend([]int32{-100, 0, 42, math.MaxInt32}),
			want: []Value{Int32Value(-100), Int32Value(0), Int32Value(42), Int32Value(math.MaxInt32)},
		},
		{
			name: "Int64",
			typ:  Int64Type,
			enc:  format.Plain,
			raw:  mustAppend([]int64{math.MinInt64, -1, 0, 1234567890123}),
			want: []Value{Int64Value(math.MinInt64), Int64Value(-1), Int64Value(0), Int64Value(1234567890123)},
		},
		{
			name: "Int96",
			typ:  Int96Type,
			enc:  format.PlainDictionary,
			raw:  mustAppend(int96Vals),
			want: []Value{Int96Value(int96Vals[0]), Int96Value(int96Vals[1])},
		},
		{
			name: "Float",
			typ:  FloatType,
			enc:  format.PlainDictionary,
			raw:  mustAppend([]float32{-1.5, 0, 3.25, math.MaxFloat32}),
			want: []Value{FloatValue(-1.5), FloatValue(0), FloatValue(3.25), FloatValue(math.MaxFloat32)},
		},
		{
			name: "Double",
			typ:  DoubleType,
			enc:  format.Plain,
			raw:  mustAppend([]float64{-2.5, 0, math.Pi, math.MaxFloat64}),
			want: []Value{DoubleValue(-2.5), DoubleValue(0), DoubleValue(math.Pi), DoubleValue(math.MaxFloat64)},
		},
		{
			name: "FixedLenByteArray8",
			typ:  FixedLenByteArrayType(8),
			enc:  format.PlainDictionary,
			raw:  append(append([]byte(nil), flba8a...), flba8b...),
			want: []Value{FixedLenByteArrayValue(flba8a), FixedLenByteArrayValue(flba8b)},
		},
		{
			name: "FixedLenByteArray16",
			typ:  FixedLenByteArrayType(16),
			enc:  format.PlainDictionary,
			raw:  append(append([]byte(nil), flba16a...), flba16b...),
			want: []Value{FixedLenByteArrayValue(flba16a), FixedLenByteArrayValue(flba16b)},
		},
		{
			name: "ByteArray",
			typ:  ByteArrayType,
			enc:  format.PlainDictionary,
			raw:  encodePlainBytes("", "alpha", "beta", "gamma-delta"),
			want: []Value{ByteArrayValue(nil), ByteArrayValue([]byte("alpha")), ByteArrayValue([]byte("beta")), ByteArrayValue([]byte("gamma-delta"))},
		},
		{
			name: "String",
			typ:  String().Type(),
			enc:  format.Plain,
			raw:  encodePlainBytes("", "hello", "world"),
			want: []Value{ByteArrayValue(nil), ByteArrayValue([]byte("hello")), ByteArrayValue([]byte("world"))},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			hdr := DictionaryPageHeader{header: &format.DictionaryPageHeader{
				NumValues: int32(len(tc.want)),
				Encoding:  tc.enc,
			}}
			dict, err := (&Column{typ: tc.typ}).DecodeDictionary(hdr, tc.raw)
			if err != nil {
				t.Fatal(err)
			}
			if dict.Len() != len(tc.want) {
				t.Fatalf("dict.Len() = %d, want %d", dict.Len(), len(tc.want))
			}
			indexes := make([]int32, len(tc.want))
			for i := range indexes {
				indexes[i] = int32(i)
			}
			got := make([]Value, len(tc.want))
			dict.Lookup(indexes, got)
			for i, w := range tc.want {
				if !Equal(got[i], w) {
					t.Fatalf("Lookup(%d) = %v, want %v", i, got[i], w)
				}
			}
		})
	}
}

func BenchmarkDecodeDictionary(b *testing.B) {
	const numValues = 4096
	hdr := DictionaryPageHeader{header: &format.DictionaryPageHeader{
		NumValues: numValues,
		Encoding:  format.PlainDictionary,
	}}

	raw32 := make([]byte, numValues*4)
	raw64 := make([]byte, numValues*8)
	raw16 := make([]byte, numValues*16)
	var rawBA []byte
	for i := range numValues {
		binary.LittleEndian.PutUint32(raw32[i*4:], uint32(i))
		binary.LittleEndian.PutUint64(raw64[i*8:], uint64(i))
		binary.LittleEndian.PutUint64(raw16[i*16:], uint64(i))
		s := fmt.Sprintf("value-%06d", i)
		rawBA = binary.LittleEndian.AppendUint32(rawBA, uint32(len(s)))
		rawBA = append(rawBA, s...)
	}

	cases := []struct {
		name string
		typ  Type
		raw  []byte
	}{
		{"Int32", Int32Type, raw32},
		{"Int64", Int64Type, raw64},
		{"FixedLenByteArray16", FixedLenByteArrayType(16), raw16},
		{"ByteArray", ByteArrayType, rawBA},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			col := &Column{typ: tc.typ}
			b.ReportAllocs()
			for b.Loop() {
				dict, err := col.DecodeDictionary(hdr, tc.raw)
				if err != nil {
					b.Fatal(err)
				}
				if dict.Len() != numValues {
					b.Fatalf("dict.Len() = %d", dict.Len())
				}
			}
		})
	}
}
