package plain_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math/bits"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/plain"
)

// sentinel marks spare slice capacity. A decoder that slices past len(src)
// copies these bytes into the result.
const boundsSentinel byte = 0xA5

type byteArrayBoundsCase struct {
	name    string
	src     []byte
	spare   int
	values  [][]byte
	wantErr bool
	// partial is the values decoded before a malformed length, when wantErr.
	partial [][]byte
}

func TestDecodeByteArrayBounds(t *testing.T) {
	enc := new(plain.Encoding)
	for _, tc := range byteArrayBoundsCases() {
		t.Run(tc.name, func(t *testing.T) {
			src := boundsInput(tc)
			dst, offsets, err := enc.DecodeByteArray(nil, src, nil)
			assertByteArrayBoundsResult(t, tc, dst, offsets, err)
		})
	}

	t.Run("int length of 0xFFFFFFFF", func(t *testing.T) {
		// ByteArrayLength converts the uint32 prefix with int(). On 64-bit
		// that is a large positive length. On 32-bit it is negative. Both
		// have to be rejected before the decoder slices the page.
		prefix := []byte{0xff, 0xff, 0xff, 0xff}
		n := plain.ByteArrayLength(prefix)
		// Not a constant conversion: int(0xffffffff) does not fit on 32-bit.
		var prefixBits uint32 = 0xffffffff
		nFromBits := int(prefixBits)
		if n != nFromBits {
			t.Fatalf("ByteArrayLength(%x) = %d, want int(%#x) = %d", prefix, n, prefixBits, nFromBits)
		}
		if bits.UintSize == 32 && n >= 0 {
			t.Fatalf("ByteArrayLength(%x) = %d, want a negative int", prefix, n)
		}
		src := spareCap(prefix, 32, boundsSentinel)
		dst, _, err := enc.DecodeByteArray(nil, src, nil)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("DecodeByteArray err = %v, want a wrap of %v", err, io.ErrUnexpectedEOF)
		}
		if bytes.Contains(dst, []byte{boundsSentinel}) {
			t.Fatalf("decoded spare capacity: %x", dst)
		}
	})
}

func TestNextByteArrayBounds(t *testing.T) {
	for _, tc := range byteArrayBoundsCases() {
		t.Run(tc.name, func(t *testing.T) {
			src := boundsInput(tc)
			var got [][]byte
			var err error
			for len(src) > 0 {
				var v []byte
				v, src, err = plain.NextByteArray(src)
				if err != nil {
					break
				}
				got = append(got, append([]byte(nil), v...))
			}
			assertWalkedByteArrays(t, tc, got, err)
		})
	}
}

func TestRangeByteArrayBounds(t *testing.T) {
	for _, tc := range byteArrayBoundsCases() {
		t.Run(tc.name, func(t *testing.T) {
			src := boundsInput(tc)
			var got [][]byte
			err := plain.RangeByteArray(src, func(v []byte) error {
				got = append(got, append([]byte(nil), v...))
				return nil
			})
			assertWalkedByteArrays(t, tc, got, err)
		})
	}
}

func byteArrayBoundsCases() []byteArrayBoundsCase {
	one := []byte("ab")
	many := [][]byte{[]byte("A"), {}, []byte("BB")}
	return []byteArrayBoundsCase{
		{name: "zero values", src: nil, values: [][]byte{}},
		{name: "zero values empty slice", src: []byte{}, values: [][]byte{}},
		{name: "one value", src: plain.AppendByteArray(nil, one), values: [][]byte{one}},
		{name: "one zero-length value", src: plain.AppendByteArray(nil, nil), values: [][]byte{{}}},
		{name: "many values", src: appendByteArrays(many...), values: many},
		{name: "many zero-length values", src: appendByteArrays(nil, nil, nil), values: [][]byte{{}, {}, {}}},
		{
			name:   "length exactly fits",
			src:    appendByteArrays([]byte("A"), []byte("BC")),
			spare:  16,
			values: [][]byte{[]byte("A"), []byte("BC")},
		},
		{
			name:   "zero-length between values exactly fits",
			src:    appendByteArrays([]byte("A"), nil, []byte("B")),
			spare:  16,
			values: [][]byte{[]byte("A"), {}, []byte("B")},
		},
		{name: "truncated length prefix 1", src: []byte{0x01}, wantErr: true},
		{name: "truncated length prefix 2", src: []byte{0x01, 0x00}, wantErr: true},
		{name: "truncated length prefix 3", src: []byte{0x01, 0x00, 0x00}, wantErr: true},
		{
			name:    "truncated length prefix after one value",
			src:     append(plain.AppendByteArray(nil, one), 0x01, 0x00),
			wantErr: true,
			partial: [][]byte{one},
		},
		{
			name:    "truncated length prefix after many values",
			src:     append(appendByteArrays(many...), 0x02),
			wantErr: true,
			partial: many,
		},
		{
			name:    "first value overruns remainder",
			src:     append(putLen(5), 'a', 'b'),
			wantErr: true,
		},
		{
			name:    "later value overruns remainder",
			src:     laterOverrun(),
			wantErr: true,
			partial: [][]byte{[]byte("A")},
		},
		{
			name:    "later value overruns remainder with spare capacity",
			src:     laterOverrun(),
			spare:   32,
			wantErr: true,
			partial: [][]byte{[]byte("A")},
		},
		{
			name:    "overrun after zero-length value",
			src:     overrunAfterEmpty(),
			spare:   32,
			wantErr: true,
			partial: [][]byte{{}},
		},
		{
			name:    "overrun after many values",
			src:     append(appendByteArrays(many...), putLen(8)...),
			spare:   32,
			wantErr: true,
			partial: many,
		},
		{
			name:    "negative length prefix",
			src:     []byte{0xff, 0xff, 0xff, 0xff},
			spare:   32,
			wantErr: true,
		},
		{
			name:    "negative length prefix after one value",
			src:     append(plain.AppendByteArray(nil, one), 0xff, 0xff, 0xff, 0xff),
			spare:   32,
			wantErr: true,
			partial: [][]byte{one},
		},
		{
			name:    "negative length prefix after many values",
			src:     append(appendByteArrays(many...), 0xff, 0xff, 0xff, 0xff),
			spare:   32,
			wantErr: true,
			partial: many,
		},
	}
}

// laterOverrun is one value "A" followed by a length prefix of 4 and a single
// data byte. The declared length fits in len(src)-4 and overruns the bytes
// remaining after the first value.
func laterOverrun() []byte {
	buf := plain.AppendByteArray(nil, []byte("A"))
	buf = append(buf, putLen(4)...)
	buf = append(buf, 'X')
	return buf
}

// overrunAfterEmpty is a zero-length value followed by a length prefix of 2
// and no data bytes. The declared length fits in len(src)-4.
func overrunAfterEmpty() []byte {
	buf := plain.AppendByteArray(nil, nil)
	return append(buf, putLen(2)...)
}

func putLen(n uint32) []byte {
	var b [plain.ByteArrayLengthSize]byte
	binary.LittleEndian.PutUint32(b[:], n)
	return b[:]
}

func appendByteArrays(values ...[]byte) []byte {
	var buf []byte
	for _, v := range values {
		buf = plain.AppendByteArray(buf, v)
	}
	return buf
}

func boundsInput(tc byteArrayBoundsCase) []byte {
	if tc.spare > 0 {
		return spareCap(tc.src, tc.spare, boundsSentinel)
	}
	if tc.src == nil {
		return nil
	}
	return exactCap(tc.src)
}

func exactCap(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func spareCap(b []byte, spare int, fill byte) []byte {
	out := make([]byte, len(b)+spare)
	for i := range out {
		out[i] = fill
	}
	copy(out, b)
	return out[:len(b)]
}

func assertByteArrayBoundsResult(t *testing.T, tc byteArrayBoundsCase, dst []byte, offsets []uint32, err error) {
	t.Helper()
	if bytes.Contains(dst, []byte{boundsSentinel}) {
		t.Fatalf("result contains spare-capacity sentinel %x: %x", boundsSentinel, dst)
	}
	for _, off := range offsets {
		if int(off) > len(dst) {
			t.Fatalf("offset %d past decoded length %d", off, len(dst))
		}
	}
	if tc.wantErr {
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v, want a wrap of %v (dst=%q offsets=%v)", err, io.ErrUnexpectedEOF, dst, offsets)
		}
		if tc.partial != nil && !bytes.Equal(dst, concatByteArrays(tc.partial)) {
			t.Fatalf("partial values %q, want %q", dst, concatByteArrays(tc.partial))
		}
		return
	}
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	want, wantOffsets := concatByteArraysOffsets(tc.values)
	if !bytes.Equal(dst, want) {
		t.Fatalf("values %q, want %q", dst, want)
	}
	if !slices.Equal(offsets, wantOffsets) {
		t.Fatalf("offsets %v, want %v", offsets, wantOffsets)
	}
}

func assertWalkedByteArrays(t *testing.T, tc byteArrayBoundsCase, got [][]byte, err error) {
	t.Helper()
	for _, v := range got {
		if bytes.Contains(v, []byte{boundsSentinel}) {
			t.Fatalf("value contains spare-capacity sentinel %x: %x", boundsSentinel, v)
		}
	}
	if tc.wantErr {
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v, want a wrap of %v (values=%q)", err, io.ErrUnexpectedEOF, got)
		}
		if tc.partial != nil && !equalByteArrays(got, tc.partial) {
			t.Fatalf("partial values %q, want %q", got, tc.partial)
		}
		return
	}
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	if !equalByteArrays(got, tc.values) {
		t.Fatalf("values %q, want %q", got, tc.values)
	}
}

func concatByteArrays(values [][]byte) []byte {
	data, _ := concatByteArraysOffsets(values)
	return data
}

func concatByteArraysOffsets(values [][]byte) ([]byte, []uint32) {
	offsets := make([]uint32, 0, len(values)+1)
	var data []byte
	for _, v := range values {
		offsets = append(offsets, uint32(len(data)))
		data = append(data, v...)
	}
	offsets = append(offsets, uint32(len(data)))
	return data, offsets
}

func equalByteArrays(a, b [][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}
