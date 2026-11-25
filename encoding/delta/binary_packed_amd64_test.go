//go:build amd64 && !purego && (!goexperiment.simd || go1.27)

package delta

import (
	"math"
	"slices"
	"testing"

	"golang.org/x/sys/cpu"
)

func requireAVX2(t testing.TB) {
	if !cpu.X86.HasAVX2 {
		t.Skip("CPU does not support AVX2")
	}
}

func TestBlockDeltaInt32AVX2(t *testing.T) {
	requireAVX2(t)
	testBlockDeltaInt32(t, blockDeltaInt32AVX2)
}

func TestBlockMinInt32AVX2(t *testing.T) {
	requireAVX2(t)
	testBlockMinInt32(t, blockMinInt32AVX2)
}

func TestBlockSubInt32AVX2(t *testing.T) {
	requireAVX2(t)
	testBlockSubInt32(t, blockSubInt32AVX2)
}

func TestBlockBitWidthsInt32AVX2(t *testing.T) {
	requireAVX2(t)
	testBlockBitWidthsInt32(t, blockBitWidthsInt32AVX2)

	for width := range 33 {
		for lane := range blockSize {
			var block [blockSize]int32
			block[lane] = int32((uint64(1) << width) >> 1)
			var got, want [numMiniBlocks]byte
			want[lane/miniBlockSize] = byte(width)
			blockBitWidthsInt32AVX2(&got, &block)
			if got != want {
				t.Fatalf("width=%d lane=%d: want=%v got=%v", width, lane, want, got)
			}
		}
	}
}

func TestEncodeMiniBlockInt32AVX2(t *testing.T) {
	requireAVX2(t)
	testEncodeMiniBlockInt32(t,
		func(dst []byte, src *[miniBlockSize]int32, bitWidth uint) {
			encodeMiniBlockInt32AVX2(&dst[0], src, bitWidth)
		},
	)
}

func BenchmarkBlockDeltaInt32AVX2(b *testing.B) {
	requireAVX2(b)
	benchmarkBlockDeltaInt32(b, blockDeltaInt32AVX2)
}

func BenchmarkBlockMinInt32AVX2(b *testing.B) {
	requireAVX2(b)
	benchmarkBlockMinInt32(b, blockMinInt32AVX2)
}

func BenchmarkBlockSubInt32AVX2(b *testing.B) {
	requireAVX2(b)
	benchmarkBlockSubInt32(b, blockSubInt32AVX2)
}

func BenchmarkBlockBitWidthsInt32AVX2(b *testing.B) {
	requireAVX2(b)
	benchmarkBlockBitWidthsInt32(b, blockBitWidthsInt32AVX2)
}

func BenchmarkEncodeMiniBlockInt32AVX2(b *testing.B) {
	requireAVX2(b)
	benchmarkEncodeMiniBlockInt32(b,
		func(dst []byte, src *[miniBlockSize]int32, bitWidth uint) {
			encodeMiniBlockInt32AVX2(&dst[0], src, bitWidth)
		},
	)
}

func TestBlockDeltaInt64AVX2(t *testing.T) {
	requireAVX2(t)
	testBlockDeltaInt64(t, blockDeltaInt64AVX2)
}

func TestBlockMinInt64AVX2(t *testing.T) {
	requireAVX2(t)
	testBlockMinInt64(t, blockMinInt64AVX2)
}

func TestBlockSubInt64AVX2(t *testing.T) {
	requireAVX2(t)
	testBlockSubInt64(t, blockSubInt64AVX2)
}

func TestBlockBitWidthsInt64AVX2(t *testing.T) {
	requireAVX2(t)
	testBlockBitWidthsInt64(t, blockBitWidthsInt64AVX2)

	for i := range miniBlockSize {
		var block [blockSize]int64
		block[i] = 1
		var got [numMiniBlocks]byte
		want := [numMiniBlocks]byte{1, 0, 0, 0}
		blockBitWidthsInt64AVX2(&got, &block)
		if got != want {
			t.Fatalf("lane %d: got %v, want %v", i, got, want)
		}
	}
}

func TestEncodeMiniBlockInt64AVX2(t *testing.T) {
	requireAVX2(t)
	testEncodeMiniBlockInt64(t,
		func(dst []byte, src *[miniBlockSize]int64, bitWidth uint) {
			encodeMiniBlockInt64AVX2(&dst[0], src, bitWidth)
		},
	)
}

func BenchmarkBlockDeltaInt64AVX2(b *testing.B) {
	requireAVX2(b)
	benchmarkBlockDeltaInt64(b, blockDeltaInt64AVX2)
}

func BenchmarkBlockMinInt64AVX2(b *testing.B) {
	requireAVX2(b)
	benchmarkBlockMinInt64(b, blockMinInt64AVX2)
}

func BenchmarkBlockSubInt64AVX2(b *testing.B) {
	requireAVX2(b)
	benchmarkBlockSubInt64(b, blockSubInt64AVX2)
}

func BenchmarkBlockBitWidthsInt64AVX2(b *testing.B) {
	requireAVX2(b)
	benchmarkBlockBitWidthsInt64(b, blockBitWidthsInt64AVX2)
}

func BenchmarkEncodeMiniBlockInt64AVX2(b *testing.B) {
	requireAVX2(b)
	benchmarkEncodeMiniBlockInt64(b,
		func(dst []byte, src *[miniBlockSize]int64, bitWidth uint) {
			encodeMiniBlockInt64AVX2(&dst[0], src, bitWidth)
		},
	)
}

// Each vector must carry into both 128-bit halves and into the scalar tail.
func TestDecodeBlockInt32AVX2(t *testing.T) {
	requireAVX2(t)
	edges := []int32{0, 1, -1, math.MinInt32, math.MaxInt32}
	for n := 0; n <= 1025; n++ {
		for _, minDelta := range edges {
			for _, lastValue := range edges {
				want := make([]int32, n+2)
				for i := range want {
					want[i] = int32(uint32(i) * 0x9e3779b9)
				}
				got := slices.Clone(want)
				wantLast := decodeBlockInt32Default(want[1:n+1:n+1], minDelta, lastValue)
				gotLast := decodeBlockInt32AVX2(got[1:n+1:n+1], minDelta, lastValue)
				if gotLast != wantLast || !slices.Equal(got, want) {
					t.Fatalf("length=%d minDelta=%d lastValue=%d: got last=%d, want %d; values equal=%t", n, minDelta, lastValue, gotLast, wantLast, slices.Equal(got, want))
				}
			}
		}
	}
}
