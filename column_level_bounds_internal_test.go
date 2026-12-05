package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/bits"
	"testing"

	"github.com/parquet-go/parquet-go/encoding"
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
