package rle

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/bits"
	"strings"
	"testing"
)

func TestDecodeBooleanLengthPrefix(t *testing.T) {
	enc := &Encoding{BitWidth: 1}
	encoded, err := enc.EncodeBoolean(nil, []byte{0xA5})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name    string
		src     []byte
		want    []byte
		wantErr bool
		wantMsg string
	}{
		{name: "length 0x80000000", src: append(u32le(0x80000000), 0x00), wantErr: true, wantMsg: "1 < 2147483648"},
		{name: "length 0xFFFFFFFF", src: append(u32le(0xFFFFFFFF), 0x00), wantErr: true, wantMsg: "1 < 4294967295"},
		{name: "one past remaining", src: u32le(1), wantErr: true},
		{name: "one past remaining with a byte", src: append(u32le(2), 0x00), wantErr: true},
		{name: "exact fit empty", src: u32le(0), want: []byte{}},
		{name: "exact fit", src: encoded, want: []byte{0xA5}},
		{name: "empty input", src: nil, wantErr: true},
		{name: "truncated 1", src: []byte{0x01}, wantErr: true},
		{name: "truncated 2", src: []byte{0x01, 0x00}, wantErr: true},
		{name: "truncated 3", src: []byte{0x01, 0x00, 0x00}, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := enc.DecodeBoolean(nil, test.src)
			if test.wantErr {
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("DecodeBoolean(%x) = %x, %v; want an error wrapping %v", test.src, got, err, io.ErrUnexpectedEOF)
				}
				if test.wantMsg != "" && !strings.Contains(err.Error(), test.wantMsg) {
					t.Fatalf("DecodeBoolean(%x) err = %q, want substring %q", test.src, err, test.wantMsg)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, test.want) {
				t.Fatalf("DecodeBoolean(%x) = %x, want %x", test.src, got, test.want)
			}
		})
	}
}

func TestBooleanRunLength(t *testing.T) {
	// These are the lengths a uint32 prefix becomes. On 32-bit the
	// conversion is negative, which is the case a 64-bit int does not
	// produce for the same bits. On 64-bit the conversion is a large
	// positive length that still has to be rejected.
	for _, length := range []uint32{0x80000000, 0xFFFFFFFF} {
		n := int(length)
		if bits.UintSize == 32 && n >= 0 {
			t.Fatalf("int(%#x) = %d, want a negative length", length, n)
		}
		if got, ok := booleanRunLength(8, n); ok {
			t.Fatalf("booleanRunLength(8, int(%#x)=%d) = %d, want rejected", length, n, got)
		}
	}

	// Force the negative int a 32-bit conversion of those prefixes produces,
	// including on platforms where int(uint32) cannot be negative.
	for _, n := range []int{-1, math.MinInt32, math.MinInt} {
		if got, ok := booleanRunLength(8, n); ok {
			t.Fatalf("booleanRunLength(8, %d) = %d, want rejected", n, got)
		}
	}

	got, ok := booleanRunLength(8, 4)
	if !ok || got != 4 {
		t.Fatalf("booleanRunLength(8, 4) = %d, %v, want 4, true", got, ok)
	}
	if got, ok := booleanRunLength(8, 5); ok {
		t.Fatalf("booleanRunLength(8, 5) = %d, want rejected", got)
	}
	got, ok = booleanRunLength(4, 0)
	if !ok || got != 0 {
		t.Fatalf("booleanRunLength(4, 0) = %d, %v, want 0, true", got, ok)
	}
	if got, ok := booleanRunLength(3, 0); ok {
		t.Fatalf("booleanRunLength(3, 0) = %d, want rejected", got)
	}
	if got, ok := booleanRunLength(0, 0); ok {
		t.Fatalf("booleanRunLength(0, 0) = %d, want rejected", got)
	}
}

func u32le(n uint32) []byte {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], n)
	return buf[:]
}
