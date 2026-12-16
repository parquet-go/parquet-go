package deltalength

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestOffsetLen(t *testing.T) {
	tests := []struct {
		name string
		n    int
		want int
		ok   bool
	}{
		{name: "zero", n: 0, want: 1, ok: true},
		{name: "one", n: 1, want: 2, ok: true},
		{name: "many", n: 1000, want: 1001, ok: true},
		{name: "last_fit", n: math.MaxInt/4 - 1, want: math.MaxInt / 4, ok: true},
		{name: "overflow", n: math.MaxInt / 4, ok: false},
		{name: "negative", n: -1, ok: false},
		{name: "max_int", n: math.MaxInt, ok: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := OffsetLen(tt.n)
			if ok != tt.ok || (ok && got != tt.want) {
				t.Fatalf("OffsetLen(%d) = %d, %v; want %d, %v", tt.n, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestValueCount(t *testing.T) {
	// A header of zero lengths is a real empty page, not a missing header.
	zero := appendUvarint(nil, 128)
	zero = appendUvarint(zero, 4)
	zero = appendUvarint(zero, 0)
	zero = binary.AppendVarint(zero, 0)
	n, ok, err := ValueCount(zero)
	if err != nil || !ok || n != 0 {
		t.Fatalf("zero header = %d, %v, %v", n, ok, err)
	}

	one := appendUvarint(nil, 128)
	one = appendUvarint(one, 4)
	one = appendUvarint(one, 1)
	one = binary.AppendVarint(one, 0)
	n, ok, err = ValueCount(one)
	if err != nil || !ok || n != 1 {
		t.Fatalf("one header = %d, %v, %v", n, ok, err)
	}

	// Block size 65536, one mini block, bit width 0: two bytes per block.
	wide := zeroWidthLengths(130)
	n, ok, err = ValueCount(wide)
	if err != nil || !ok || n != 130 {
		t.Fatalf("wide = %d, %v, %v", n, ok, err)
	}

	if _, ok, err := ValueCount(nil); err != nil || ok {
		t.Fatalf("empty = ok %v err %v", ok, err)
	}
	if _, ok, err := ValueCount([]byte{0xff}); err != nil || ok {
		t.Fatalf("truncated = ok %v err %v", ok, err)
	}

	// Length list bytes fit only through MaxInt/4. The next offset does not.
	// Build the zero-width payload only when it stays a few kilobytes; on a
	// 64-bit int MaxInt/4 values would be an enormous block list.
	overflowN := math.MaxInt / 4
	if blocks := (overflowN + 65535) / 65536; blocks <= 20000 {
		src := zeroWidthLengths(overflowN)
		n, ok, err = ValueCount(src)
		if _, fit := OffsetLen(overflowN); fit {
			if err != nil || !ok || n != overflowN {
				t.Fatalf("fitting count %d = %d, %v, %v", overflowN, n, ok, err)
			}
		} else if err == nil || ok || n != overflowN {
			t.Fatalf("overflow count %d = %d, %v, %v", overflowN, n, ok, err)
		}
	}
}

func appendUvarint(dst []byte, u uint64) []byte {
	return binary.AppendUvarint(dst, u)
}

func zeroWidthLengths(total int) []byte {
	const blockSize = 65536
	dst := appendUvarint(nil, blockSize)
	dst = appendUvarint(dst, 1)
	dst = appendUvarint(dst, uint64(total))
	dst = binary.AppendVarint(dst, 0)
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
