package delta

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"testing"
)

func TestCorruptZeroWidthDeltaLengthsRejectWithoutHugeAlloc(t *testing.T) {
	const declared = 150_000_000

	lengthSrc := zeroWidthDeltaStream(declared, 0, 1)
	if len(lengthSrc) < 4<<10 || len(lengthSrc) > 8<<10 {
		t.Fatalf("DELTA_LENGTH_BYTE_ARRAY payload = %d bytes, want 4-8 KiB", len(lengthSrc))
	}

	prefix := zeroWidthDeltaStream(declared, 0, 0)
	suffix := zeroWidthDeltaStream(declared, 1, 1)
	byteArraySrc := append(append([]byte{}, prefix...), suffix...)
	if len(byteArraySrc) < 4<<10 || len(byteArraySrc) > 16<<10 {
		t.Fatalf("DELTA_BYTE_ARRAY payload = %d bytes, want a small page", len(byteArraySrc))
	}

	t.Run("DELTA_LENGTH_BYTE_ARRAY", func(t *testing.T) {
		enc := &LengthByteArrayEncoding{}
		assertCorruptDeltaPageBounded(t, lengthSrc, enc.EstimateDecodeByteArraySize, func(src []byte) error {
			_, _, err := enc.DecodeByteArray(nil, src, nil)
			return err
		})
	})
	t.Run("DELTA_BYTE_ARRAY", func(t *testing.T) {
		enc := &ByteArrayEncoding{}
		assertCorruptDeltaPageBounded(t, byteArraySrc, enc.EstimateDecodeByteArraySize, func(src []byte) error {
			_, _, err := enc.DecodeByteArray(nil, src, nil)
			return err
		})
		assertCorruptDeltaPageBounded(t, byteArraySrc, enc.EstimateDecodeByteArraySize, func(src []byte) error {
			_, err := enc.DecodeFixedLenByteArray(nil, src, 1)
			return err
		})

		prefixNegative := append(zeroWidthDeltaStream(declared, -1, 0), zeroWidthDeltaStream(declared, 0, 0)...)
		assertCorruptDeltaPageBounded(t, prefixNegative, enc.EstimateDecodeByteArraySize, func(src []byte) error {
			_, _, err := enc.DecodeByteArray(nil, src, nil)
			return err
		})
		assertCorruptDeltaPageBounded(t, prefixNegative, enc.EstimateDecodeByteArraySize, func(src []byte) error {
			_, err := enc.DecodeFixedLenByteArray(nil, src, 1)
			return err
		})
	})
}

func TestDeltaLengthLateFailureDoesNotAllocateDeclaredCount(t *testing.T) {
	const declared = 150_000_000
	src := zeroWidthDeltaStreamLateGrowth(declared)
	enc := &LengthByteArrayEncoding{}
	assertCorruptDeltaPageBounded(t, src, enc.EstimateDecodeByteArraySize, func(src []byte) error {
		_, _, err := enc.DecodeByteArray(nil, src, nil)
		return err
	})
}

func TestDeltaLengthDecodeValidPages(t *testing.T) {
	lengthEnc := &LengthByteArrayEncoding{}
	byteEnc := &ByteArrayEncoding{}

	for _, n := range []int{0, 1, 8, 1024, 65536, 70000, 200000} {
		values := make([][]byte, n)
		for i := range values {
			if i%17 == 0 {
				continue
			}
			values[i] = []byte{byte(i), byte(i >> 8)}
		}
		packed, offsets := packByteArrays(values)

		lengthPage, err := lengthEnc.EncodeByteArray(nil, packed, offsets)
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if n == 0 {
			lengthPage = encodeInt32(nil, nil)
		}
		if got, want := lengthEnc.EstimateDecodeByteArraySize(lengthPage), len(packed); got != want {
			t.Fatalf("n=%d length estimate = %d, want %d", n, got, want)
		}
		decoded, decodedOffsets, err := lengthEnc.DecodeByteArray(nil, lengthPage, nil)
		if err != nil {
			t.Fatalf("n=%d length decode: %v", n, err)
		}
		if !bytes.Equal(decoded, packed) || len(decodedOffsets) != n+1 {
			t.Fatalf("n=%d length decode mismatch: %d bytes, %d offsets", n, len(decoded), len(decodedOffsets))
		}

		bytePage, err := byteEnc.EncodeByteArray(nil, packed, offsets)
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if n == 0 {
			bytePage = append(encodeInt32(nil, nil), encodeInt32(nil, nil)...)
		}
		if got, want := byteEnc.EstimateDecodeByteArraySize(bytePage), len(packed); got != want {
			t.Fatalf("n=%d byte array estimate = %d, want %d", n, got, want)
		}
		decoded, decodedOffsets, err = byteEnc.DecodeByteArray(bytes.Repeat([]byte{0x5a}, 8), bytePage, []uint32{9, 9})
		if err != nil {
			t.Fatalf("n=%d byte array decode: %v", n, err)
		}
		if !bytes.Equal(decoded, packed) || len(decodedOffsets) != n+1 {
			t.Fatalf("n=%d byte array decode mismatch: %d bytes, %d offsets", n, len(decoded), len(decodedOffsets))
		}
	}
}

func TestDeltaLengthDecodeRejectsInvalidLengths(t *testing.T) {
	lengthEnc := &LengthByteArrayEncoding{}
	byteEnc := &ByteArrayEncoding{}

	cases := []struct {
		name string
		src  []byte
		enc  interface {
			DecodeByteArray([]byte, []byte, []uint32) ([]byte, []uint32, error)
			EstimateDecodeByteArraySize([]byte) int
		}
	}{
		{name: "length_negative", enc: lengthEnc, src: encodeInt32(nil, []int32{1, -2, 3})},
		{name: "length_past_payload", enc: lengthEnc, src: encodeInt32(nil, []int32{4})},
		{name: "byte_array_negative_prefix", enc: byteEnc, src: append(encodeInt32(nil, []int32{-1}), encodeInt32(nil, []int32{0})...)},
		{name: "byte_array_negative_suffix", enc: byteEnc, src: append(encodeInt32(nil, []int32{0}), encodeInt32(nil, []int32{-1})...)},
		{name: "byte_array_suffix_past_payload", enc: byteEnc, src: append(encodeInt32(nil, []int32{0}), encodeInt32(nil, []int32{3})...)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.enc.EstimateDecodeByteArraySize(tc.src); got != 0 {
				t.Fatalf("estimate = %d, want 0", got)
			}
			if _, _, err := tc.enc.DecodeByteArray(nil, tc.src, nil); err == nil {
				t.Fatal("decode returned nil error")
			}
			if _, _, err := tc.enc.DecodeByteArray([]byte("dst"), tc.src, []uint32{1}); err == nil {
				t.Fatal("decode with non-empty buffers returned nil error")
			}
		})
	}
}

func assertCorruptDeltaPageBounded(t *testing.T, src []byte, estimate func([]byte) int, decode func([]byte) error) {
	t.Helper()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	est := estimate(src)
	err := decode(src)
	runtime.ReadMemStats(&after)
	if est != 0 {
		t.Fatalf("EstimateDecodeByteArraySize = %d, want 0", est)
	}
	if err == nil {
		t.Fatal("decode returned nil error")
	}
	if delta := after.TotalAlloc - before.TotalAlloc; delta > 2<<20 {
		t.Fatalf("corrupt page allocated %d bytes", delta)
	}
}

func zeroWidthDeltaStream(total int, first, minDelta int64) []byte {
	const blockSize = 65536
	dst := binary.AppendUvarint(nil, blockSize)
	dst = binary.AppendUvarint(dst, 1)
	dst = binary.AppendUvarint(dst, uint64(total))
	dst = binary.AppendVarint(dst, first)
	if total <= 1 {
		return dst
	}
	remaining := total - 1
	blocks := (remaining + blockSize - 1) / blockSize
	for range blocks {
		dst = binary.AppendVarint(dst, minDelta)
		dst = append(dst, 0)
	}
	return dst
}

// zeroWidthDeltaStreamLateGrowth keeps the first blocks at length 0, then
// switches to minDelta 1. The declared count is large enough that the bounded
// decoder must grow past its first buffer before the later blocks fail.
func zeroWidthDeltaStreamLateGrowth(total int) []byte {
	const blockSize = 65536
	dst := binary.AppendUvarint(nil, blockSize)
	dst = binary.AppendUvarint(dst, 1)
	dst = binary.AppendUvarint(dst, uint64(total))
	dst = binary.AppendVarint(dst, 0)
	remaining := total - 1
	blocks := (remaining + blockSize - 1) / blockSize
	for i := range blocks {
		minDelta := int64(0)
		if i > 0 {
			minDelta = 1
		}
		dst = binary.AppendVarint(dst, minDelta)
		dst = append(dst, 0)
	}
	return dst
}
