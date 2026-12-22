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
	for _, tc := range []struct {
		name      string
		blockSize uint64
		mini      uint64
		wantOK    bool
	}{
		{name: "zero_mini_block_size", blockSize: 128, mini: 129, wantOK: false},
		{name: "mini_block_not_multiple_of_32", blockSize: 128, mini: 8, wantOK: false},
		{name: "uneven_mini_blocks", blockSize: 1152, mini: 35, wantOK: false},
		{name: "non_power_of_two_mini_blocks", blockSize: 1152, mini: 36, wantOK: true},
	} {
		h := appendUvarint(nil, tc.blockSize)
		h = appendUvarint(h, tc.mini)
		h = appendUvarint(h, 1)
		h = binary.AppendVarint(h, 0)
		n, ok, err := ValueCount(h)
		if err != nil || ok != tc.wantOK || (tc.wantOK && n != 1) || (!tc.wantOK && n != 0) {
			t.Fatalf("%s = %d, %v, %v", tc.name, n, ok, err)
		}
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

func TestByteArrayValueCount(t *testing.T) {
	headerOnly := func(total uint64) []byte {
		dst := appendUvarint(nil, 128)
		dst = appendUvarint(dst, 4)
		dst = appendUvarint(dst, total)
		return binary.AppendVarint(dst, 0)
	}

	// Build a valid DELTA_BINARY_PACKED int32 stream with explicit blockSize,
	// numMiniBlocks, and per-mini-block bit widths.
	packedStream := func(blockSize, numMiniBlocks, total int, bitWidth byte) []byte {
		dst := appendUvarint(nil, uint64(blockSize))
		dst = appendUvarint(dst, uint64(numMiniBlocks))
		dst = appendUvarint(dst, uint64(total))
		dst = binary.AppendVarint(dst, 0)
		if total <= 1 {
			return dst
		}
		miniValues := blockSize / numMiniBlocks
		remaining := total - 1
		for remaining > 0 {
			dst = binary.AppendVarint(dst, 0)
			for range numMiniBlocks {
				dst = append(dst, bitWidth)
			}
			for range numMiniBlocks {
				if bitWidth != 0 {
					size := (miniValues * int(bitWidth)) / 8
					dst = append(dst, make([]byte, size)...)
				}
				remaining -= min(miniValues, remaining)
				if remaining == 0 {
					break
				}
			}
		}
		return dst
	}

	t.Run("empty", func(t *testing.T) {
		src := append(headerOnly(0), headerOnly(0)...)
		n, ok, err := ByteArrayValueCount(src)
		if err != nil || !ok || n != 0 {
			t.Fatalf("got (%d, %v, %v), want (0, true, nil)", n, ok, err)
		}
	})

	t.Run("one_value", func(t *testing.T) {
		src := append(headerOnly(1), headerOnly(1)...)
		src = append(src, []byte("payload")...)
		n, ok, err := ByteArrayValueCount(src)
		if err != nil || !ok || n != 1 {
			t.Fatalf("got (%d, %v, %v), want (1, true, nil)", n, ok, err)
		}
	})

	t.Run("multi_block", func(t *testing.T) {
		prefix := packedStream(128, 4, 300, 2)
		suffix := packedStream(128, 4, 300, 5)
		src := append(append(prefix, suffix...), []byte("suffix-bytes")...)
		n, ok, err := ByteArrayValueCount(src)
		if err != nil || !ok || n != 300 {
			t.Fatalf("got (%d, %v, %v), want (300, true, nil)", n, ok, err)
		}
	})

	t.Run("partial_last_block_ignores_trailing_miniblocks", func(t *testing.T) {
		// 10 values => 9 remaining in one block of 128 (4 mini-blocks of 32).
		// Only the first mini-block is consumed; trailing bit widths are ignored.
		makePartial := func() []byte {
			dst := headerOnly(10)
			dst = binary.AppendVarint(dst, 0)
			dst = append(dst, 1, 8, 8, 8)         // only first mini-block (bw=1 -> 4 bytes) is used
			dst = append(dst, make([]byte, 4)...) // 32 * 1 / 8
			return dst
		}
		src := append(makePartial(), makePartial()...)
		n, ok, err := ByteArrayValueCount(src)
		if err != nil || !ok || n != 10 {
			t.Fatalf("got (%d, %v, %v), want (10, true, nil)", n, ok, err)
		}
	})

	t.Run("truncated_prefix_bw1", func(t *testing.T) {
		const (
			blockSize   = 65536
			blocks      = 2048
			totalValues = blocks*blockSize + 1
		)
		src := appendUvarint(nil, blockSize)
		src = appendUvarint(src, 1)
		src = appendUvarint(src, totalValues)
		src = binary.AppendVarint(src, 0)
		for range blocks {
			src = append(src, 0, 1)
		}
		allocs := testing.AllocsPerRun(10, func() {
			n, ok, err := ByteArrayValueCount(src)
			if err != nil || ok || n != 0 {
				t.Fatalf("got (%d, %v, %v), want (0, false, nil)", n, ok, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("truncated_suffix", func(t *testing.T) {
		prefix := packedStream(128, 4, 40, 1)
		suffix := packedStream(128, 4, 40, 1)
		src := append(prefix, suffix[:len(suffix)-1]...)
		if n, ok, err := ByteArrayValueCount(src); err != nil || ok || n != 0 {
			t.Fatalf("got (%d, %v, %v), want (0, false, nil)", n, ok, err)
		}
	})

	t.Run("prefix_suffix_mismatch", func(t *testing.T) {
		src := append(packedStream(128, 4, 40, 1), packedStream(128, 4, 39, 1)...)
		if n, ok, err := ByteArrayValueCount(src); err != nil || ok || n != 0 {
			t.Fatalf("got (%d, %v, %v), want (0, false, nil)", n, ok, err)
		}
	})

	// A single-value stream: blockSize 128, 4 mini-blocks, one value, first.
	oneValue := func(first int64) []byte {
		dst := appendUvarint(nil, 128)
		dst = appendUvarint(dst, 4)
		dst = appendUvarint(dst, 1)
		return binary.AppendVarint(dst, first)
	}

	t.Run("nonzero_first_prefix", func(t *testing.T) {
		src := append(oneValue(1), oneValue(0)...)
		allocs := testing.AllocsPerRun(10, func() {
			n, ok, err := ByteArrayValueCount(src)
			if err != nil || ok || n != 0 {
				t.Fatalf("got (%d, %v, %v), want (0, false, nil)", n, ok, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("truncated_suffix_payload", func(t *testing.T) {
		src := append(oneValue(0), oneValue(10)...)
		src = append(src, []byte("abc")...)
		allocs := testing.AllocsPerRun(10, func() {
			n, ok, err := ByteArrayValueCount(src)
			if err != nil || ok || n != 0 {
				t.Fatalf("got (%d, %v, %v), want (0, false, nil)", n, ok, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("zero_mini_block_size", func(t *testing.T) {
		src := append(headerOnly(1), packedStream(128, 129, 1, 0)...)
		if n, ok, err := ByteArrayValueCount(src); err != nil || ok || n != 0 {
			t.Fatalf("got (%d, %v, %v), want (0, false, nil)", n, ok, err)
		}
	})

	t.Run("mini_block_not_multiple_of_32", func(t *testing.T) {
		src := append(headerOnly(1), packedStream(128, 8, 1, 0)...)
		if n, ok, err := ByteArrayValueCount(src); err != nil || ok || n != 0 {
			t.Fatalf("got (%d, %v, %v), want (0, false, nil)", n, ok, err)
		}
	})

	t.Run("uneven_mini_blocks", func(t *testing.T) {
		// 1152 / 35 rounds down to 32 but leaves 32 values unaccounted for.
		src := append(headerOnly(1), packedStream(1152, 35, 1, 0)...)
		if n, ok, err := ByteArrayValueCount(src); err != nil || ok || n != 0 {
			t.Fatalf("got (%d, %v, %v), want (0, false, nil)", n, ok, err)
		}
	})

	t.Run("non_power_of_two_mini_blocks", func(t *testing.T) {
		// 1152 / 36 == 32 is a valid layout whose mini-block count is not a power of two.
		src := append(packedStream(1152, 36, 1, 0), packedStream(1152, 36, 1, 0)...)
		if n, ok, err := ByteArrayValueCount(src); err != nil || !ok || n != 1 {
			t.Fatalf("got (%d, %v, %v), want (1, true, nil)", n, ok, err)
		}
	})

	t.Run("invalid_bit_width", func(t *testing.T) {
		bad := headerOnly(10)
		bad = binary.AppendVarint(bad, 0)
		bad = append(bad, 33, 0, 0, 0)
		bad = append(bad, make([]byte, 256)...)
		if n, ok, err := ByteArrayValueCount(append(bad, bad...)); err != nil || ok || n != 0 {
			t.Fatalf("got (%d, %v, %v), want (0, false, nil)", n, ok, err)
		}
	})

	t.Run("overflow_32bit", func(t *testing.T) {
		overflowN := math.MaxInt / 4
		if blocks := (overflowN + 65535) / 65536; blocks > 20000 {
			t.Skip("payload too large to build in a test")
		}
		if _, fit := OffsetLen(overflowN); fit {
			t.Skip("offset buffer fits in int on 64-bit")
		}
		stream := zeroWidthLengths(overflowN)
		src := append(stream, stream...)
		n, ok, err := ByteArrayValueCount(src)
		if err == nil || ok || n != overflowN {
			t.Fatalf("overflow count %d = %d, %v, %v", overflowN, n, ok, err)
		}
	})
}
