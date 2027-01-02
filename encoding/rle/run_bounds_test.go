package rle

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-go/bitpack/unsafecast"
)

const runSentinel = byte(0xA5)

type runKind int

const (
	kindInt32 runKind = iota
	kindLevels
	kindBoolean
)

type runDecoder struct {
	name   string
	kind   runKind
	widths []int
	page   func(width int, payload []byte) []byte
	decode func(width int, src []byte) ([]byte, error)
}

type runCase struct {
	name     string
	payload  []byte
	want     []byte
	wantErr  bool
	eof      bool
	maxCount bool
	sentinel bool
}

func TestRejectShortRLERuns(t *testing.T) {
	int32Decode := func(width int, src []byte) ([]byte, error) {
		vals, err := (&Encoding{BitWidth: width}).DecodeInt32(nil, src)
		return int32Bytes(vals...), err
	}
	decoders := []runDecoder{
		{
			name:   "DecodeInt32",
			kind:   kindInt32,
			widths: []int{1, 8, 32},
			page:   func(_ int, payload []byte) []byte { return payload },
			decode: int32Decode,
		},
		{
			name:   "DecodeLevels",
			kind:   kindLevels,
			widths: []int{1, 8},
			page:   func(_ int, payload []byte) []byte { return payload },
			decode: func(width int, src []byte) ([]byte, error) {
				return (&Encoding{BitWidth: width}).DecodeLevels(nil, src)
			},
		},
		{
			name:   "DecodeBoolean",
			kind:   kindBoolean,
			widths: []int{1},
			page: func(_ int, payload []byte) []byte {
				if payload == nil {
					return nil
				}
				page := make([]byte, 4+len(payload))
				binary.LittleEndian.PutUint32(page, uint32(len(payload)))
				copy(page[4:], payload)
				return page
			},
			decode: func(_ int, src []byte) ([]byte, error) {
				return (&Encoding{BitWidth: 1}).DecodeBoolean(nil, src)
			},
		},
		{
			name:   "DictionaryEncoding.DecodeInt32",
			kind:   kindInt32,
			widths: []int{1, 8, 32},
			page: func(width int, payload []byte) []byte {
				if payload == nil {
					return nil
				}
				return append([]byte{byte(width)}, payload...)
			},
			decode: func(_ int, src []byte) ([]byte, error) {
				vals, err := (&DictionaryEncoding{}).DecodeInt32(nil, src)
				return int32Bytes(vals...), err
			},
		},
	}

	for _, dec := range decoders {
		t.Run(dec.name, func(t *testing.T) {
			for _, width := range dec.widths {
				t.Run(fmt.Sprintf("bitWidth=%d", width), func(t *testing.T) {
					for _, tc := range casesFor(dec.kind, width) {
						t.Run(tc.name, func(t *testing.T) {
							src := dec.page(width, tc.payload)
							if tc.sentinel {
								src = withSentinel(src, runSentinel)
							}
							got, err := dec.decode(width, src)
							if tc.wantErr {
								if err == nil {
									t.Fatalf("Decode(%x) = %x, nil; want an error", src, got)
								}
								if tc.eof && !errors.Is(err, io.ErrUnexpectedEOF) {
									t.Fatalf("err = %v, want an error wrapping %v", err, io.ErrUnexpectedEOF)
								}
								if tc.maxCount && errors.Is(err, io.ErrUnexpectedEOF) {
									t.Fatalf("err = %v, want the max-count error", err)
								}
							} else if err != nil {
								t.Fatalf("Decode(%x) = %x, %v", src, got, err)
							}
							if !bytes.Equal(got, tc.want) {
								t.Fatalf("Decode(%x) = %x, want %x (err=%v)", src, got, tc.want, err)
							}
							if tc.sentinel && bytes.Contains(got, []byte{runSentinel}) {
								t.Fatalf("sentinel %#x leaked into %x", runSentinel, got)
							}
						})
					}
				})
			}
		})
	}
}

func TestDecodeLevelsRejectsWideBitWidth(t *testing.T) {
	got, err := (&Encoding{BitWidth: 32}).DecodeLevels(nil, []byte{9, 1, 2})
	if err == nil {
		t.Fatalf("DecodeLevels bit width 32 = %x, nil; want an error", got)
	}
	if len(got) != 0 {
		t.Fatalf("output = %x, want empty", got)
	}
}

func TestDecodeLevelsZeroBitWidthBitPacked(t *testing.T) {
	enc := &Encoding{BitWidth: 0}
	for _, groups := range []int{1, 2, 7, 8, 9, 16} {
		src := packHead(uint64(groups))
		dst := bytes.Repeat([]byte{0xAA}, groups*8)
		got, err := enc.DecodeLevels(dst[:0], src)
		if err != nil {
			t.Fatalf("groups=%d: DecodeLevels(%x) error: %v", groups, src, err)
		}
		want := make([]byte, groups*8)
		if !bytes.Equal(got, want) {
			t.Fatalf("groups=%d: DecodeLevels(%x) = %x, want all zeros", groups, src, got)
		}
	}

	// Mixed RLE + bit-packed runs at bitWidth=0 with dirty reused dst.
	mixed := append(rleHead(5), packHead(2)...)
	dst := bytes.Repeat([]byte{0xAA}, 21)
	got, err := enc.DecodeLevels(dst[:0], mixed)
	if err != nil {
		t.Fatalf("mixed DecodeLevels(%x) error: %v", mixed, err)
	}
	if !bytes.Equal(got, make([]byte, 21)) {
		t.Fatalf("mixed DecodeLevels(%x) = %x, want 21 zero bytes", mixed, got)
	}
}

func TestDecodeBytesBitpackMatchesDefault(t *testing.T) {
	groupCounts := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15, 16, 128}
	for bitWidth := uint(0); bitWidth <= 8; bitWidth++ {
		for _, groups := range groupCounts {
			count := uint(groups * 8)
			src := make([]byte, groups*int(bitWidth))
			for i := range src {
				src[i] = byte(i*37 + int(bitWidth)*13 + 0x5A)
			}
			src = slices.Clip(src)

			got := bytes.Repeat([]byte{0xAA}, int(count))
			want := bytes.Repeat([]byte{0xAA}, int(count))
			decodeBytesBitpack(got, src, count, bitWidth)
			decodeBytesBitpackDefault(want, src, count, bitWidth)
			if !bytes.Equal(got, want) {
				t.Fatalf("bitWidth=%d groups=%d: got %x, want %x", bitWidth, groups, got, want)
			}
		}
	}
}

func TestBitPackedRunLen(t *testing.T) {
	tests := []struct {
		name     string
		src      []byte
		i        int
		count    uint64
		bitWidth uint64
		want     int
		ok       bool
	}{
		{name: "exact", src: make([]byte, 32), count: 4, bitWidth: 8, want: 32, ok: true},
		{name: "one past the end", src: make([]byte, 31), count: 4, bitWidth: 8},
		{name: "at the end bit width 0", src: make([]byte, 8), i: 8, count: 3, bitWidth: 0, want: 0, ok: true},
		{name: "past the end", src: make([]byte, 8), i: 8, count: 1, bitWidth: 1},
		{name: "middle exact", src: make([]byte, 10), i: 2, count: 1, bitWidth: 8, want: 8, ok: true},
		{name: "uint64 product overflows", src: []byte{0}, count: math.MaxUint64, bitWidth: 2},
		{name: "product exceeds int and the buffer", src: []byte{0}, count: uint64(math.MaxInt32), bitWidth: 8},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := bitPackedRunLen(test.src, test.i, test.count, test.bitWidth)
			if ok != test.ok || got != test.want {
				t.Fatalf("bitPackedRunLen(%d bytes at %d, count=%d, bitWidth=%d) = %d, %v; want %d, %v",
					len(test.src), test.i, test.count, test.bitWidth, got, ok, test.want, test.ok)
			}
		})
	}
}

func TestMulFit(t *testing.T) {
	n, ok := mulFit(0, 4, 32)
	if !ok || n != 128 {
		t.Fatalf("mulFit(0, 4, 32) = %d, %v; want 128, true", n, ok)
	}
	if _, ok := mulFit(0, math.MaxUint64, 2); ok {
		t.Fatal("mulFit accepted a product that overflows uint64")
	}
	if _, ok := mulFit(math.MaxInt, 1, 1); ok {
		t.Fatal("mulFit accepted a sum past MaxInt")
	}
	if n, ok := mulFit(math.MaxInt, 0, 32); !ok || n != math.MaxInt {
		t.Fatalf("mulFit(MaxInt, 0, 32) = %d, %v; want MaxInt, true", n, ok)
	}

	// MaxInt32 groups of 32 output bytes is 64GiB-32. That fits in an int
	// on 64-bit and does not on 32-bit, which is the multiply the old
	// int(count*bitWidth) wrapped.
	_, ok = mulFit(0, uint64(math.MaxInt32), 32)
	if bits.UintSize == 32 {
		if ok {
			t.Fatal("mulFit accepted a 32-bit length that overflows int")
		}
	} else if !ok {
		t.Fatal("mulFit rejected a 64-bit length that fits in int")
	}
}

func casesFor(kind runKind, width int) []runCase {
	exactPack, exactPackOut := exactBitPacked(kind, width)
	exactRLE, exactRLEOut := exactRepeated(kind, width, 3)
	twoByte, twoByteOut := twoByteRepeated(kind, width)
	later, laterOut := laterRun(kind, width)
	zeroThen, zeroThenOut := zeroThenExact(kind, width)

	cases := []runCase{
		{
			name:    "bit-packed first run",
			payload: []byte{9, 1, 2},
			wantErr: true,
			eof:     true,
		},
		{
			name:     "bit-packed first run spare capacity",
			payload:  []byte{9, 1, 2},
			wantErr:  true,
			eof:      true,
			sentinel: true,
		},
		{
			name:    "bit-packed later run",
			payload: later,
			want:    laterOut,
			wantErr: true,
			eof:     true,
		},
		{
			name:     "bit-packed later run spare capacity",
			payload:  later,
			want:     laterOut,
			wantErr:  true,
			eof:      true,
			sentinel: true,
		},
		{
			name:    "rle value truncated",
			payload: rleHead(4),
			wantErr: true,
			eof:     true,
		},
		{
			name:    "exact-fit bit-packed",
			payload: exactPack,
			want:    exactPackOut,
		},
		{
			name:     "exact-fit bit-packed spare capacity",
			payload:  exactPack,
			want:     exactPackOut,
			sentinel: true,
		},
		{
			name:    "exact-fit rle",
			payload: exactRLE,
			want:    exactRLEOut,
		},
		{
			name:    "two-byte rle header",
			payload: twoByte,
			want:    twoByteOut,
		},
		{
			name:    "zero-count rle",
			payload: rleHead(0),
		},
		{
			name:    "zero-count bit-packed",
			payload: packHead(0),
		},
		{
			name:    "zero-count before rle",
			payload: zeroThen,
			want:    zeroThenOut,
		},
		{
			name:    "empty input",
			payload: nil,
			wantErr: kind == kindBoolean,
			eof:     kind == kindBoolean,
		},
		{
			name:    "uvarint count overflows count*bitWidth",
			payload: packHead(uint64(1) << 29),
			wantErr: true,
			eof:     true,
		},
		{
			name:     "uvarint count above max",
			payload:  packHead(uint64(math.MaxInt32) + 1),
			wantErr:  true,
			maxCount: true,
		},
		{
			// Low 32 bits are 0, so a uint(u>>1) truncation treats this as a
			// zero-length run and skips it.
			name:     "uvarint count truncated to zero on 32-bit",
			payload:  packHead(uint64(1) << 32),
			wantErr:  true,
			maxCount: true,
		},
		{
			name:    "truncated header",
			payload: []byte{0x80},
			wantErr: true,
			eof:     true,
		},
	}
	if kind == kindInt32 && width == 32 {
		cases = append(cases, runCase{
			name:    "rle value truncated to two bytes",
			payload: append(rleHead(4), 0x01, 0x02),
			wantErr: true,
			eof:     true,
		})
	}
	return cases
}

func exactBitPacked(kind runKind, width int) (payload, want []byte) {
	switch {
	case kind == kindBoolean:
		return append(packHead(1), 0x01), []byte{0x01}
	case width == 32:
		values := []int32{1, 2, 3, 4, 5, 6, 7, 8}
		return append(packHead(1), packInt32(values...)...), int32Bytes(values...)
	case width == 8 && kind == kindLevels:
		raw := []byte{1, 2, 3, 4, 5, 6, 7, 8}
		return append(packHead(1), raw...), append([]byte(nil), raw...)
	case width == 8:
		values := []int32{1, 2, 3, 4, 5, 6, 7, 8}
		raw := []byte{1, 2, 3, 4, 5, 6, 7, 8}
		return append(packHead(1), raw...), int32Bytes(values...)
	default:
		// bit width 1, one group, low bit set.
		values := []int32{1, 0, 0, 0, 0, 0, 0, 0}
		if kind == kindLevels {
			raw := []byte{1, 0, 0, 0, 0, 0, 0, 0}
			return append(packHead(1), 0x01), raw
		}
		return append(packHead(1), 0x01), int32Bytes(values...)
	}
}

func exactRepeated(kind runKind, width, n int) (payload, want []byte) {
	if kind == kindBoolean {
		// Eight true bits fill one byte. n is ignored; boolean runs are bit counts.
		return append(rleHead(8), 0x01), []byte{0xFF}
	}
	value := repeatedValue(width)
	payload = append(rleHead(uint64(n)), value...)
	switch kind {
	case kindLevels:
		want = bytes.Repeat([]byte{value[0]}, n)
	default:
		want = int32Bytes(repeatInt32(n, repeatedInt(width))...)
	}
	return payload, want
}

func twoByteRepeated(kind runKind, width int) (payload, want []byte) {
	const n = 100 // 100<<1 is 200, a two-byte uvarint
	if kind == kindBoolean {
		want = bytes.Repeat([]byte{0xFF}, n/8)
		want = append(want, byte((1<<(n%8))-1))
		return append(rleHead(n), 0x01), want
	}
	return exactRepeated(kind, width, n)
}

func laterRun(kind runKind, width int) (payload, want []byte) {
	if kind == kindBoolean {
		payload = append(rleHead(8), 0x01)
		payload = append(payload, 9, 1)
		return payload, []byte{0xFF}
	}
	payload = append(rleHead(2), repeatedValue(width)...)
	payload = append(payload, 9, 1)
	switch kind {
	case kindLevels:
		want = bytes.Repeat([]byte{0x01}, 2)
	default:
		want = int32Bytes(repeatInt32(2, repeatedInt(width))...)
	}
	return payload, want
}

func zeroThenExact(kind runKind, width int) (payload, want []byte) {
	exact, want := exactRepeated(kind, width, 3)
	return append(rleHead(0), exact...), want
}

func repeatedValue(width int) []byte {
	if width == 32 {
		return le32(1)
	}
	return []byte{0x01}
}

func repeatedInt(width int) int32 {
	return 1
}

func repeatInt32(n int, v int32) []int32 {
	out := make([]int32, n)
	for i := range out {
		out[i] = v
	}
	return out
}

func rleHead(count uint64) []byte {
	return putUvarint(count << 1)
}

func packHead(groups uint64) []byte {
	return putUvarint((groups << 1) | 1)
}

func putUvarint(u uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], u)
	return append([]byte(nil), buf[:n]...)
}

func le32(v uint32) []byte {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], v)
	return buf[:]
}

func packInt32(values ...int32) []byte {
	buf := make([]byte, 4*len(values))
	for i, v := range values {
		binary.LittleEndian.PutUint32(buf[4*i:], uint32(v))
	}
	return buf
}

func int32Bytes(vals ...int32) []byte {
	if len(vals) == 0 {
		return nil
	}
	return unsafecast.Slice[byte](append([]int32(nil), vals...))
}

// TestDecodeBooleanRejectsRunCountOverflowingInt covers RLE and bit-packed
// boolean runs that fit in the page but not in the platform int used for the
// bitmap length. On a 32-bit int, int(count) or nbits+bits+7 wraps and
// appendBooleanRun or appendBooleanPacked slices with a negative length.
func TestDecodeBooleanRejectsRunCountOverflowingInt(t *testing.T) {
	two := booleanPageOf(append(append(rleHead(uint64(1)<<30), 0x01), append(rleHead(uint64(1)<<30), 0x01)...))
	fits := booleanPageOf(append(append(rleHead(8), 0x01), append(rleHead(8), 0x01)...))
	rleThenPackedFits := booleanPageOf(append(append(rleHead(10), 0x00), append(packHead(1), 0xA5)...))
	type overflowCase struct {
		name         string
		src          []byte
		prealloc     int
		want64       []byte
		want64Len    int
		wantLastByte byte
		overflows    int
	}
	tests := []overflowCase{
		{
			name:      "max int32 rle run",
			src:       []byte{6, 0, 0, 0, 0xfe, 0xff, 0xff, 0xff, 0x0f, 0x01},
			want64Len: (math.MaxInt32 + 7) / 8,
			overflows: 32,
		},
		{
			name:      "two 1<<30 rle runs",
			src:       two,
			want64Len: (2 << 30) / 8,
			overflows: 32,
		},
		{
			name:   "two runs that fit",
			src:    fits,
			want64: []byte{0xFF, 0xFF},
		},
		{
			name:   "rle then bit-packed fits",
			src:    rleThenPackedFits,
			want64: []byte{0x00, 0x94, 0x02},
		},
	}
	if bits.UintSize == 32 {
		// On 32-bit, these exercise the exact int32 rounding and bit-count
		// boundaries for appendBooleanPacked without doubling a 256 MiB
		// destination buffer on 64-bit -race runs.
		rleThenPackedRounded := booleanPageOf(append(append(rleHead(math.MaxInt32-14), 0x00), append(packHead(1), 0xFF)...))
		rleThenPackedBitCount := booleanPageOf(append(append(rleHead(math.MaxInt32-7), 0x00), append(packHead(1), 0xFF)...))
		rleThenPackedBoundary := booleanPageOf(append(append(rleHead(math.MaxInt32-15), 0x00), append(packHead(1), 0xA5)...))
		tests = append(tests,
			overflowCase{
				name:      "rle then bit-packed overflows rounded length",
				src:       rleThenPackedRounded,
				overflows: 32,
			},
			overflowCase{
				name:      "rle then bit-packed overflows bit count",
				src:       rleThenPackedBitCount,
				overflows: 32,
			},
			overflowCase{
				name:         "rle then bit-packed at max int-7 boundary",
				src:          rleThenPackedBoundary,
				prealloc:     (math.MaxInt32 - 7) / 8,
				want64Len:    (math.MaxInt32 - 7) / 8,
				wantLastByte: 0xA5,
			},
		)
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var dst []byte
			if test.prealloc > 0 {
				dst = make([]byte, 0, test.prealloc)
			}
			var got []byte
			var err error
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("DecodeBoolean(%x) panicked: %v", test.src, r)
					}
				}()
				got, err = (&Encoding{BitWidth: 1}).DecodeBoolean(dst, test.src)
			}()
			if bits.UintSize == test.overflows {
				if err == nil {
					t.Fatalf("DecodeBoolean(%x) = %d bytes, nil; want an error", test.src, len(got))
				}
				if errors.Is(err, io.ErrUnexpectedEOF) || !strings.Contains(err.Error(), "cannot have more than") {
					t.Fatalf("err = %v, want the max-count error", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("DecodeBoolean(%x): %v", test.src, err)
			}
			if test.want64 != nil {
				if !bytes.Equal(got, test.want64) {
					t.Fatalf("DecodeBoolean(%x) = %x, want %x", test.src, got, test.want64)
				}
				return
			}
			if len(got) != test.want64Len {
				t.Fatalf("len = %d, want %d", len(got), test.want64Len)
			}
			if test.wantLastByte != 0 && got[len(got)-1] != test.wantLastByte {
				t.Fatalf("last byte = %#x, want %#x", got[len(got)-1], test.wantLastByte)
			}
		})
	}
}

func booleanPageOf(payload []byte) []byte {
	page := make([]byte, 4+len(payload))
	binary.LittleEndian.PutUint32(page, uint32(len(payload)))
	copy(page[4:], payload)
	return page
}

func withSentinel(src []byte, sentinel byte) []byte {
	buf := make([]byte, len(src), len(src)+64)
	copy(buf, src)
	for i := len(buf); i < cap(buf); i++ {
		buf[:cap(buf)][i] = sentinel
	}
	return buf
}
