package thriftcompact_test

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	"github.com/parquet-go/parquet-go/internal/thriftcompact"
)

func TestAppendMatchesMarshal(t *testing.T) {
	h := format.PageHeader{Type: format.DataPage, UncompressedPageSize: 300, CompressedPageSize: 200, CRC: 7}
	h.DataPageHeader = thrift.New(format.DataPageHeader{NumValues: 5, Encoding: format.Plain, DefinitionLevelEncoding: format.RLE, RepetitionLevelEncoding: format.RLE})
	want, err := thrift.Marshal(&thrift.CompactProtocol{}, &h)
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	got = thriftcompact.AppendInt32Field(got, 0, 1, int32(h.Type))
	got = thriftcompact.AppendInt32Field(got, 1, 2, h.UncompressedPageSize)
	got = thriftcompact.AppendInt32Field(got, 2, 3, h.CompressedPageSize)
	got = thriftcompact.AppendInt32Field(got, 3, 4, h.CRC)
	got = thriftcompact.AppendFieldHeader(got, 4, 5, thrift.STRUCT)
	d := h.DataPageHeader.V
	got = thriftcompact.AppendInt32Field(got, 0, 1, d.NumValues)
	got = thriftcompact.AppendInt32Field(got, 1, 2, int32(d.Encoding))
	got = thriftcompact.AppendInt32Field(got, 2, 3, int32(d.DefinitionLevelEncoding))
	got = thriftcompact.AppendInt32Field(got, 3, 4, int32(d.RepetitionLevelEncoding))
	// Statistics is optional,writezero: Marshal writes the empty struct.
	got = thriftcompact.AppendFieldHeader(got, 4, 5, thrift.STRUCT)
	got = thriftcompact.AppendInt64Field(got, 0, 3, 0) // NullCount, writezero
	got = thriftcompact.AppendStop(got)
	got = thriftcompact.AppendStop(got)
	got = thriftcompact.AppendStop(got)
	if !bytes.Equal(got, want) {
		t.Fatalf("got %x want %x", got, want)
	}

	// Both readers must agree with each other and consume the whole input.
	sr := thriftcompact.StreamReader{R: bufio.NewReader(bytes.NewReader(want))}
	br := &thriftcompact.BytesReader{B: want}
	var last int16
	for {
		id1, t1, err1 := sr.ReadField(last, false)
		id2, t2, err2 := br.ReadField(last, false)
		if err1 != nil || err2 != nil || id1 != id2 || t1 != t2 {
			t.Fatalf("mismatch %d/%v/%v vs %d/%v/%v", id1, t1, err1, id2, t2, err2)
		}
		if t1 == thrift.STOP {
			break
		}
		last = id1
		if err := sr.Skip(t1, 1); err != nil {
			t.Fatal(err)
		}
		if err := br.Skip(t2, 1); err != nil {
			t.Fatal(err)
		}
	}
	if br.I != len(want) {
		t.Fatalf("bytes reader consumed %d of %d", br.I, len(want))
	}
	if _, err := sr.ReadByte(); err != io.EOF {
		t.Fatalf("stream reader left bytes: %v", err)
	}

	t.Run("bool", func(t *testing.T) {
		in := thriftBools{Yes: true, No: false}
		want := mustMarshalCompact(t, &in)
		var got []byte
		got = thriftcompact.AppendBoolField(got, 0, 1, in.Yes)
		got = thriftcompact.AppendBoolField(got, 1, 2, in.No)
		got = thriftcompact.AppendStop(got)
		if !bytes.Equal(got, want) {
			t.Fatalf("got %x want %x", got, want)
		}
	})

	t.Run("binary", func(t *testing.T) {
		in := thriftBinary{Nil: nil, Empty: []byte{}, Word: []byte("parquet"), Text: "header"}
		want := mustMarshalCompact(t, &in)
		var got []byte
		got = thriftcompact.AppendBinaryField(got, 0, 1, in.Nil)
		got = thriftcompact.AppendBinaryField(got, 1, 2, in.Empty)
		got = thriftcompact.AppendBinaryField(got, 2, 3, in.Word)
		got = thriftcompact.AppendBinaryField(got, 3, 4, []byte(in.Text))
		got = thriftcompact.AppendStop(got)
		if !bytes.Equal(got, want) {
			t.Fatalf("got %x want %x", got, want)
		}
	})

	t.Run("list", func(t *testing.T) {
		in := thriftLists{
			Ints:  []int32{1, -2, 3},
			Bools: []bool{true, false, true},
			Empty: []int32{},
			Long:  []int8{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		}
		want := mustMarshalCompact(t, &in)
		var got []byte
		got = thriftcompact.AppendFieldHeader(got, 0, 1, thrift.LIST)
		got = thriftcompact.AppendListHeader(got, len(in.Ints), thrift.I32)
		for _, v := range in.Ints {
			got = binary.AppendVarint(got, int64(v))
		}
		got = thriftcompact.AppendFieldHeader(got, 1, 2, thrift.LIST)
		got = thriftcompact.AppendListHeader(got, len(in.Bools), thrift.BOOL)
		for _, v := range in.Bools {
			if v {
				got = append(got, 1)
			} else {
				got = append(got, 0)
			}
		}
		got = thriftcompact.AppendFieldHeader(got, 2, 3, thrift.LIST)
		got = thriftcompact.AppendListHeader(got, len(in.Empty), thrift.I32)
		got = thriftcompact.AppendFieldHeader(got, 3, 4, thrift.LIST)
		got = thriftcompact.AppendListHeader(got, len(in.Long), thrift.I8)
		for _, v := range in.Long {
			// Compact protocol encodes i8 as a raw byte, not a zigzag varint.
			got = append(got, byte(v))
		}
		got = thriftcompact.AppendStop(got)
		if !bytes.Equal(got, want) {
			t.Fatalf("got %x want %x", got, want)
		}
	})

	t.Run("map", func(t *testing.T) {
		in := thriftMaps{
			One:   map[int32]int64{10: 100},
			Empty: map[string][]byte{},
		}
		want := mustMarshalCompact(t, &in)
		var got []byte
		got = thriftcompact.AppendFieldHeader(got, 0, 1, thrift.MAP)
		got = thriftcompact.AppendMapHeader(got, 1, thrift.I32, thrift.I64)
		got = binary.AppendVarint(got, 10)
		got = binary.AppendVarint(got, 100)
		got = thriftcompact.AppendFieldHeader(got, 1, 2, thrift.MAP)
		got = thriftcompact.AppendMapHeader(got, 0, thrift.BINARY, thrift.BINARY)
		got = thriftcompact.AppendStop(got)
		if !bytes.Equal(got, want) {
			t.Fatalf("got %x want %x", got, want)
		}
	})
}

type thriftBools struct {
	Yes bool `thrift:"1,required"`
	No  bool `thrift:"2,required"`
}

type thriftBinary struct {
	Nil   []byte `thrift:"1,required"`
	Empty []byte `thrift:"2,required"`
	Word  []byte `thrift:"3,required"`
	Text  string `thrift:"4,required"`
}

type thriftLists struct {
	Ints  []int32 `thrift:"1,required"`
	Bools []bool  `thrift:"2,required"`
	Empty []int32 `thrift:"3,required"`
	Long  []int8  `thrift:"4,required"`
}

type thriftMaps struct {
	One   map[int32]int64   `thrift:"1,required"`
	Empty map[string][]byte `thrift:"2,required"`
}

func mustMarshalCompact(t *testing.T, v any) []byte {
	t.Helper()
	b, err := thrift.Marshal(&thrift.CompactProtocol{}, v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRoundTripScalars(t *testing.T) {
	int32s := []int32{0, 1, -1, 127, 128, -128, math.MaxInt32, math.MinInt32}
	int64s := []int64{0, 1, -1, math.MaxInt32, math.MinInt32, math.MaxInt64, math.MinInt64}
	blobs := [][]byte{nil, {}, []byte("a"), []byte("parquet")}

	var buf []byte
	var want32 []int32
	var want64 []int64
	var wantBool []bool
	var wantBlob [][]byte
	last := int16(0)
	next := int16(1)
	for _, v := range int32s {
		buf = thriftcompact.AppendInt32Field(buf, last, next, v)
		want32 = append(want32, v)
		last, next = next, next+1
	}
	for _, v := range int64s {
		buf = thriftcompact.AppendInt64Field(buf, last, next, v)
		want64 = append(want64, v)
		last, next = next, next+1
	}
	for _, v := range []bool{false, true, false} {
		buf = thriftcompact.AppendBoolField(buf, last, next, v)
		wantBool = append(wantBool, v)
		last, next = next, next+1
	}
	for _, v := range blobs {
		buf = thriftcompact.AppendBinaryField(buf, last, next, v)
		wantBlob = append(wantBlob, append([]byte(nil), v...))
		last, next = next, next+1
	}
	// Absolute id: gap larger than 15, and a negative id.
	buf = thriftcompact.AppendInt32Field(buf, last, last+16, 99)
	buf = thriftcompact.AppendInt32Field(buf, last+16, -4, -5)
	buf = thriftcompact.AppendStop(buf)

	check := func(t *testing.T, readField func(int16, bool) (int16, thrift.Type, error), read32 func() (int32, error), read64 func() (int64, error), readLen func() (int, error), readN func(int) ([]byte, error)) {
		t.Helper()
		last := int16(0)
		for i, want := range want32 {
			id, typ, err := readField(last, false)
			if err != nil || typ != thrift.I32 || id != int16(i+1) {
				t.Fatalf("int32[%d]: id=%d typ=%v err=%v", i, id, typ, err)
			}
			got, err := read32()
			if err != nil || got != want {
				t.Fatalf("int32[%d]: got %d err=%v want %d", i, got, err, want)
			}
			last = id
		}
		for i, want := range want64 {
			id, typ, err := readField(last, false)
			if err != nil || typ != thrift.I64 {
				t.Fatalf("int64[%d]: id=%d typ=%v err=%v", i, id, typ, err)
			}
			got, err := read64()
			if err != nil || got != want {
				t.Fatalf("int64[%d]: got %d err=%v want %d", i, got, err, want)
			}
			last = id
		}
		for i, want := range wantBool {
			id, typ, err := readField(last, false)
			if err != nil {
				t.Fatal(err)
			}
			if want && typ != thrift.TRUE || !want && typ != thrift.FALSE {
				t.Fatalf("bool[%d]: typ=%v want %v", i, typ, want)
			}
			last = id
		}
		for i, want := range wantBlob {
			id, typ, err := readField(last, false)
			if err != nil || typ != thrift.BINARY {
				t.Fatalf("binary[%d]: typ=%v err=%v", i, typ, err)
			}
			n, err := readLen()
			if err != nil {
				t.Fatal(err)
			}
			got, err := readN(n)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("binary[%d]: got %q err=%v want %q", i, got, err, want)
			}
			last = id
		}
		id, typ, err := readField(last, false)
		if err != nil || typ != thrift.I32 || id != last+16 {
			t.Fatalf("wide delta: id=%d typ=%v err=%v", id, typ, err)
		}
		if got, err := read32(); err != nil || got != 99 {
			t.Fatalf("wide delta value: %d %v", got, err)
		}
		last = id
		id, typ, err = readField(last, false)
		if err != nil || typ != thrift.I32 || id != -4 {
			t.Fatalf("negative id: id=%d typ=%v err=%v", id, typ, err)
		}
		if got, err := read32(); err != nil || got != -5 {
			t.Fatalf("negative id value: %d %v", got, err)
		}
		if _, typ, err = readField(id, false); err != nil || typ != thrift.STOP {
			t.Fatalf("stop: typ=%v err=%v", typ, err)
		}
	}

	t.Run("bytes", func(t *testing.T) {
		br := &thriftcompact.BytesReader{B: buf}
		check(t, br.ReadField, br.ReadInt32, br.ReadInt64, br.ReadLength, func(n int) ([]byte, error) {
			if br.I+n > len(br.B) {
				return nil, io.ErrUnexpectedEOF
			}
			b := br.B[br.I : br.I+n]
			br.I += n
			return b, nil
		})
		if br.I != len(buf) {
			t.Fatalf("consumed %d of %d", br.I, len(buf))
		}
	})
	t.Run("stream", func(t *testing.T) {
		sr := thriftcompact.StreamReader{R: bufio.NewReader(bytes.NewReader(buf))}
		check(t, sr.ReadField, sr.ReadInt32, sr.ReadInt64, sr.ReadLength, func(n int) ([]byte, error) {
			b := make([]byte, n)
			for i := range b {
				c, err := sr.ReadByte()
				if err != nil {
					return nil, err
				}
				b[i] = c
			}
			return b, nil
		})
		if _, err := sr.ReadByte(); err != io.EOF {
			t.Fatalf("trailing: %v", err)
		}
	})
}

func TestRoundTripContainers(t *testing.T) {
	// struct {
	//   1: list<i32> of 3 and of 15
	//   3: list<bool>
	//   4: map<i32,i64> of 2
	//   5: empty map
	//   6: struct { 1: bool, 2: i32 }
	// }
	var buf []byte
	buf = thriftcompact.AppendFieldHeader(buf, 0, 1, thrift.LIST)
	buf = thriftcompact.AppendListHeader(buf, 3, thrift.I32)
	for _, v := range []int32{1, -2, 3} {
		buf = binary.AppendVarint(buf, int64(v))
	}
	buf = thriftcompact.AppendFieldHeader(buf, 1, 2, thrift.LIST)
	buf = thriftcompact.AppendListHeader(buf, 15, thrift.I8)
	buf = append(buf, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 1, 2, 3, 4, 5)
	buf = thriftcompact.AppendFieldHeader(buf, 2, 3, thrift.LIST)
	buf = thriftcompact.AppendListHeader(buf, 3, thrift.BOOL)
	buf = append(buf, 1, 0, 1) // container bools are bytes, not header types
	buf = thriftcompact.AppendFieldHeader(buf, 3, 4, thrift.MAP)
	buf = thriftcompact.AppendMapHeader(buf, 2, thrift.I32, thrift.I64)
	buf = binary.AppendVarint(buf, 10)
	buf = binary.AppendVarint(buf, 100)
	buf = binary.AppendVarint(buf, 11)
	buf = binary.AppendVarint(buf, -100)
	buf = thriftcompact.AppendFieldHeader(buf, 4, 5, thrift.MAP)
	buf = thriftcompact.AppendMapHeader(buf, 0, thrift.I32, thrift.I32)
	buf = thriftcompact.AppendFieldHeader(buf, 5, 6, thrift.STRUCT)
	buf = thriftcompact.AppendBoolField(buf, 0, 1, true)
	buf = thriftcompact.AppendInt32Field(buf, 1, 2, 42)
	buf = thriftcompact.AppendStop(buf)
	buf = thriftcompact.AppendStop(buf)

	check := func(t *testing.T, r interface {
		ReadField(int16, bool) (int16, thrift.Type, error)
		ReadListHeader() (int, thrift.Type, error)
		ReadMapHeader() (int, thrift.Type, thrift.Type, error)
		ReadInt32() (int32, error)
		ReadInt64() (int64, error)
		ReadByte() (byte, error)
	}) {
		t.Helper()
		id, typ, err := r.ReadField(0, false)
		if err != nil || id != 1 || typ != thrift.LIST {
			t.Fatalf("list field: %d %v %v", id, typ, err)
		}
		n, elem, err := r.ReadListHeader()
		if err != nil || n != 3 || elem != thrift.I32 {
			t.Fatalf("list header: n=%d elem=%v err=%v", n, elem, err)
		}
		for _, want := range []int32{1, -2, 3} {
			got, err := r.ReadInt32()
			if err != nil || got != want {
				t.Fatalf("list elem: got %d err=%v want %d", got, err, want)
			}
		}
		id, typ, err = r.ReadField(id, false)
		if err != nil || id != 2 || typ != thrift.LIST {
			t.Fatalf("long list field: %d %v %v", id, typ, err)
		}
		n, elem, err = r.ReadListHeader()
		if err != nil || n != 15 || elem != thrift.I8 {
			t.Fatalf("long list header: n=%d elem=%v err=%v", n, elem, err)
		}
		var gotBytes []byte
		for range n {
			b, err := r.ReadByte()
			if err != nil {
				t.Fatal(err)
			}
			gotBytes = append(gotBytes, b)
		}
		if !bytes.Equal(gotBytes, []byte{9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 1, 2, 3, 4, 5}) {
			t.Fatalf("long list bytes: %v", gotBytes)
		}
		id, typ, err = r.ReadField(id, false)
		if err != nil || id != 3 || typ != thrift.LIST {
			t.Fatalf("bool list field: %d %v %v", id, typ, err)
		}
		n, elem, err = r.ReadListHeader()
		if err != nil || n != 3 || elem != thrift.BOOL {
			t.Fatalf("bool list header: n=%d elem=%v err=%v", n, elem, err)
		}
		for _, want := range []byte{1, 0, 1} {
			b, err := r.ReadByte()
			if err != nil || b != want {
				t.Fatalf("bool elem: %d %v want %d", b, err, want)
			}
		}
		id, typ, err = r.ReadField(id, false)
		if err != nil || id != 4 || typ != thrift.MAP {
			t.Fatalf("map field: %d %v %v", id, typ, err)
		}
		n, key, val, err := r.ReadMapHeader()
		if err != nil || n != 2 || key != thrift.I32 || val != thrift.I64 {
			t.Fatalf("map header: n=%d key=%v val=%v err=%v", n, key, val, err)
		}
		k1, err1 := r.ReadInt32()
		v1, err2 := r.ReadInt64()
		k2, err3 := r.ReadInt32()
		v2, err4 := r.ReadInt64()
		if err1 != nil || err2 != nil || err3 != nil || err4 != nil || k1 != 10 || v1 != 100 || k2 != 11 || v2 != -100 {
			t.Fatalf("map pairs: %d->%d %d->%d errs=%v %v %v %v", k1, v1, k2, v2, err1, err2, err3, err4)
		}
		id, typ, err = r.ReadField(id, false)
		if err != nil || id != 5 || typ != thrift.MAP {
			t.Fatalf("empty map field: %d %v %v", id, typ, err)
		}
		n, key, val, err = r.ReadMapHeader()
		if err != nil || n != 0 || key != 0 || val != 0 {
			t.Fatalf("empty map: n=%d key=%v val=%v err=%v", n, key, val, err)
		}
		id, typ, err = r.ReadField(id, false)
		if err != nil || id != 6 || typ != thrift.STRUCT {
			t.Fatalf("struct field: %d %v %v", id, typ, err)
		}
		id2, typ, err := r.ReadField(0, false)
		if err != nil || id2 != 1 || typ != thrift.TRUE {
			t.Fatalf("inner bool: id=%d typ=%v err=%v", id2, typ, err)
		}
		id2, typ, err = r.ReadField(id2, false)
		if err != nil || id2 != 2 || typ != thrift.I32 {
			t.Fatalf("inner i32: id=%d typ=%v err=%v", id2, typ, err)
		}
		if got, err := r.ReadInt32(); err != nil || got != 42 {
			t.Fatalf("inner value: %d %v", got, err)
		}
		if _, typ, err = r.ReadField(id2, false); err != nil || typ != thrift.STOP {
			t.Fatalf("inner stop: %v %v", typ, err)
		}
		if _, typ, err = r.ReadField(id, false); err != nil || typ != thrift.STOP {
			t.Fatalf("outer stop: %v %v", typ, err)
		}
	}

	t.Run("bytes", func(t *testing.T) {
		br := &thriftcompact.BytesReader{B: buf}
		check(t, br)
		if br.I != len(buf) {
			t.Fatalf("consumed %d of %d", br.I, len(buf))
		}
	})
	t.Run("stream", func(t *testing.T) {
		sr := thriftcompact.StreamReader{R: bufio.NewReader(bytes.NewReader(buf))}
		check(t, sr)
		if _, err := sr.ReadByte(); err != io.EOF {
			t.Fatalf("trailing: %v", err)
		}
	})
}

func TestTruncationNestingAndOverflow(t *testing.T) {
	overflowVarint := []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01}

	type readerCase struct {
		name string
		new  func([]byte) probe
	}
	cases := []readerCase{
		{name: "bytes", new: func(b []byte) probe { return &thriftcompact.BytesReader{B: b} }},
		{name: "stream", new: func(b []byte) probe {
			return thriftcompact.StreamReader{R: bufio.NewReader(bytes.NewReader(b))}
		}},
	}
	for _, rc := range cases {
		t.Run(rc.name, func(t *testing.T) {
			t.Run("eof_before_first_field", func(t *testing.T) {
				if _, _, err := rc.new(nil).ReadField(0, true); err != io.EOF {
					t.Fatalf("allow: %v", err)
				}
				if _, _, err := rc.new(nil).ReadField(0, false); !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("deny: %v", err)
				}
			})
			t.Run("truncated_field_id", func(t *testing.T) {
				raw := []byte{byte(thrift.I32), 0x80}
				_, _, err := rc.new(raw).ReadField(0, true)
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("got %v", err)
				}
			})
			t.Run("truncated_values", func(t *testing.T) {
				payloads := [][]byte{
					append([]byte{byte(1<<4) | byte(thrift.I32)}, 0x80),
					append([]byte{byte(1<<4) | byte(thrift.I64)}, 0x80),
					append([]byte{byte(1<<4) | byte(thrift.BINARY)}, 0x05, 'a', 'b'),
					append([]byte{byte(1<<4) | byte(thrift.DOUBLE)}, 1, 2, 3),
					append([]byte{byte(1<<4) | byte(thrift.UUID)}, bytes.Repeat([]byte{1}, 10)...),
					append([]byte{byte(1<<4) | byte(thrift.LIST)}, 0xF0|byte(thrift.I8), 0x80),
					append([]byte{byte(1<<4) | byte(thrift.MAP)}, 0x80),
					{byte(1<<4) | byte(thrift.STRUCT), byte(1<<4) | byte(thrift.I32)},
				}
				for i, raw := range payloads {
					err := skipStruct(rc.new(raw))
					if !errors.Is(err, io.ErrUnexpectedEOF) {
						t.Fatalf("payload %d: got %v, want unexpected EOF", i, err)
					}
				}
			})
			t.Run("range_and_overflow", func(t *testing.T) {
				checks := []struct {
					name string
					raw  []byte
					want string
				}{
					{
						name: "int16",
						raw:  append([]byte{byte(thrift.I32)}, binary.AppendVarint(nil, math.MaxInt16+1)...),
						want: "int16 varint out of range: 32768 not in [-32768;32767]",
					},
					{
						name: "int32_high",
						raw:  append([]byte{byte(1<<4) | byte(thrift.I32)}, binary.AppendVarint(nil, math.MaxInt32+1)...),
						want: "int32 varint out of range: 2147483648 not in [-2147483648;2147483647]",
					},
					{
						name: "int32_low",
						raw:  append([]byte{byte(1<<4) | byte(thrift.I32)}, binary.AppendVarint(nil, math.MinInt32-1)...),
						want: "int32 varint out of range: -2147483649 not in [-2147483648;2147483647]",
					},
					{
						name: "length",
						raw:  append([]byte{byte(1<<4) | byte(thrift.BINARY)}, binary.AppendUvarint(nil, uint64(math.MaxInt32)+1)...),
						want: "length varint out of range: 2147483648 > 2147483647",
					},
				}
				for _, tc := range checks {
					err := skipStruct(rc.new(append(append([]byte(nil), tc.raw...), byte(thrift.STOP))))
					if err == nil || !strings.Contains(err.Error(), tc.want) {
						t.Fatalf("%s: got %v, want substring %q", tc.name, err, tc.want)
					}
				}
				err := skipStruct(rc.new(append(append([]byte{byte(1<<4) | byte(thrift.I32)}, overflowVarint...), byte(thrift.STOP))))
				if err == nil || !strings.Contains(err.Error(), "varint overflow") {
					t.Fatalf("overflow: got %v", err)
				}
			})
			t.Run("unsupported_type", func(t *testing.T) {
				err := skipStruct(rc.new([]byte{byte(1<<4) | 15, byte(thrift.STOP)}))
				if err == nil || !strings.Contains(err.Error(), "unsupported thrift type 15") {
					t.Fatalf("got %v", err)
				}
			})
			t.Run("nesting", func(t *testing.T) {
				if err := rc.new([]byte{byte(thrift.STOP)}).SkipStruct(thriftcompact.MaxSkipDepth); !errors.Is(err, thriftcompact.ErrNestingTooDeep) {
					t.Fatalf("struct at cap: %v", err)
				}
				if err := rc.new([]byte{byte(thrift.STOP)}).SkipStruct(thriftcompact.MaxSkipDepth - 1); err != nil {
					t.Fatalf("struct under cap: %v", err)
				}
				// N struct fields put the deepest SkipStruct call at depth N.
				// Depth MaxSkipDepth is rejected; MaxSkipDepth-1 must still parse,
				// which needs one STOP per entered struct plus the top-level STOP.
				pushStruct := func(b []byte) []byte { return append(b, byte(1<<4)|byte(thrift.STRUCT)) }
				popStop := func(b []byte) []byte { return append(b, byte(thrift.STOP)) }
				if err := skipStruct(rc.new(nest(thriftcompact.MaxSkipDepth, pushStruct, popStop))); !errors.Is(err, thriftcompact.ErrNestingTooDeep) {
					t.Fatalf("nested struct: %v", err)
				}
				okStruct := append(nest(thriftcompact.MaxSkipDepth-1, pushStruct, popStop), byte(thrift.STOP))
				if err := skipStruct(rc.new(okStruct)); err != nil {
					t.Fatalf("nested struct under cap: %v", err)
				}

				if err := rc.new([]byte{byte(0 << 4)}).Skip(thrift.LIST, thriftcompact.MaxSkipDepth); !errors.Is(err, thriftcompact.ErrNestingTooDeep) {
					t.Fatalf("list at cap: %v", err)
				}
				if err := rc.new([]byte{byte(0 << 4)}).Skip(thrift.LIST, thriftcompact.MaxSkipDepth-1); err != nil {
					t.Fatalf("empty list under cap: %v", err)
				}
				deepList := append([]byte{byte(1<<4) | byte(thrift.LIST)}, nest(thriftcompact.MaxSkipDepth, func(b []byte) []byte {
					return append(b, byte(1<<4)|byte(thrift.LIST))
				}, func(b []byte) []byte { return b })...)
				deepList = append(deepList, byte(0<<4)|byte(thrift.I32))
				if err := skipStruct(rc.new(deepList)); !errors.Is(err, thriftcompact.ErrNestingTooDeep) {
					t.Fatalf("nested list: %v", err)
				}

				if err := rc.new([]byte{0}).Skip(thrift.MAP, thriftcompact.MaxSkipDepth); !errors.Is(err, thriftcompact.ErrNestingTooDeep) {
					t.Fatalf("map at cap: %v", err)
				}
				if err := rc.new([]byte{0}).Skip(thrift.MAP, thriftcompact.MaxSkipDepth-1); err != nil {
					t.Fatalf("empty map under cap: %v", err)
				}
				var deepMap []byte
				deepMap = append(deepMap, byte(1<<4)|byte(thrift.MAP))
				for range thriftcompact.MaxSkipDepth {
					deepMap = binary.AppendUvarint(deepMap, 1)
					deepMap = append(deepMap, byte(thrift.I8<<4)|byte(thrift.MAP), 0)
				}
				deepMap = binary.AppendUvarint(deepMap, 0)
				if err := skipStruct(rc.new(deepMap)); !errors.Is(err, thriftcompact.ErrNestingTooDeep) {
					t.Fatalf("nested map: %v", err)
				}
			})
			t.Run("bool_field_consumes_nothing", func(t *testing.T) {
				raw := []byte{byte(1<<4) | byte(thrift.TRUE), byte(1<<4) | byte(thrift.I32), 7, byte(thrift.STOP)}
				r := rc.new(raw)
				if err := skipStruct(r); err != nil {
					t.Fatal(err)
				}
			})
			t.Run("bool_element_consumes_byte", func(t *testing.T) {
				// One-element list of bool, then the element byte is missing.
				raw := []byte{byte(1<<4) | byte(thrift.LIST), byte(1<<4) | byte(thrift.BOOL)}
				if err := skipStruct(rc.new(raw)); !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("got %v", err)
				}
			})
		})
	}

	t.Run("bytes_length_past_buffer", func(t *testing.T) {
		// StreamReader.ReadLength does not know the remaining size; BytesReader does.
		raw := binary.AppendUvarint(nil, 10)
		br := &thriftcompact.BytesReader{B: append(raw, 1, 2, 3)}
		if _, err := br.ReadLength(); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("bytes: %v", err)
		}
		sr := thriftcompact.StreamReader{R: bufio.NewReader(bytes.NewReader(append(raw, 1, 2, 3)))}
		n, err := sr.ReadLength()
		if err != nil || n != 10 {
			t.Fatalf("stream length: n=%d err=%v", n, err)
		}
		if err := sr.Discard(n); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("stream discard: %v", err)
		}
	})
}

// probe is the subset of reader methods the error tests call.
type probe interface {
	ReadField(lastID int16, allowEOF bool) (int16, thrift.Type, error)
	ReadByte() (byte, error)
	Skip(typ thrift.Type, depth int) error
	SkipStruct(depth int) error
}

func skipStruct(r probe) error {
	var last int16
	for {
		id, typ, err := r.ReadField(last, false)
		if err != nil {
			return err
		}
		if typ == thrift.STOP {
			return nil
		}
		last = id
		if err := r.Skip(typ, 1); err != nil {
			return err
		}
	}
}

func nest(n int, push, pop func([]byte) []byte) []byte {
	var b []byte
	for range n {
		b = push(b)
	}
	for range n {
		b = pop(b)
	}
	return b
}

func TestSkipSet(t *testing.T) {
	var buf []byte
	buf = thriftcompact.AppendFieldHeader(buf, 0, 1, thrift.SET)
	buf = thriftcompact.AppendListHeader(buf, 2, thrift.I8)
	buf = append(buf, 4, 5)
	buf = thriftcompact.AppendStop(buf)

	br := &thriftcompact.BytesReader{B: buf}
	if err := skipStruct(br); err != nil || br.I != len(buf) {
		t.Fatalf("bytes: err=%v consumed %d of %d", err, br.I, len(buf))
	}
	sr := thriftcompact.StreamReader{R: bufio.NewReader(bytes.NewReader(buf))}
	if err := skipStruct(sr); err != nil {
		t.Fatalf("stream: %v", err)
	}
	if _, err := sr.ReadByte(); err != io.EOF {
		t.Fatalf("stream trailing: %v", err)
	}
}

func TestReadersAllocateNothing(t *testing.T) {
	raw, err := thrift.Marshal(&thrift.CompactProtocol{}, &format.PageHeader{
		Type:                 format.DataPage,
		UncompressedPageSize: 300,
		CompressedPageSize:   200,
		CRC:                  7,
		DataPageHeader: thrift.New(format.DataPageHeader{
			NumValues:               5,
			Encoding:                format.Plain,
			DefinitionLevelEncoding: format.RLE,
			RepetitionLevelEncoding: format.RLE,
			Statistics: format.Statistics{
				NullCount: 3,
				Max:       []byte("zz"),
				Min:       []byte("aa"),
			},
		}),
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("stream", func(t *testing.T) {
		sr := bytes.NewReader(raw)
		br := bufio.NewReaderSize(sr, 256)
		allocs := testing.AllocsPerRun(100, func() {
			sr.Reset(raw)
			br.Reset(sr)
			r := thriftcompact.StreamReader{R: br}
			var last int16
			for {
				id, typ, err := r.ReadField(last, false)
				if err != nil {
					t.Fatal(err)
				}
				if typ == thrift.STOP {
					return
				}
				last = id
				if err := r.Skip(typ, 1); err != nil {
					t.Fatal(err)
				}
			}
		})
		if allocs != 0 {
			t.Fatalf("got %.0f allocs/op, want 0", allocs)
		}
	})
	t.Run("bytes", func(t *testing.T) {
		allocs := testing.AllocsPerRun(100, func() {
			r := thriftcompact.BytesReader{B: raw}
			var last int16
			for {
				id, typ, err := r.ReadField(last, false)
				if err != nil {
					t.Fatal(err)
				}
				if typ == thrift.STOP {
					return
				}
				last = id
				if err := r.Skip(typ, 1); err != nil {
					t.Fatal(err)
				}
			}
		})
		if allocs != 0 {
			t.Fatalf("got %.0f allocs/op, want 0", allocs)
		}
	})
}
