package delta

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"testing"
)

func TestCorruptZeroWidthDeltaLengthsRejectWithoutHugeAlloc(t *testing.T) {
	const declared = 150_000_000 // 150e6 * 4 bytes ≈ 572 MiB per length buffer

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
	})
	t.Run("DELTA_BYTE_ARRAY/suffix_only", func(t *testing.T) {
		// Prefix stays small so the suffix header is what forces the bound.
		smallPrefix := zeroWidthDeltaStream(1, 0, 0)
		hugeSuffix := zeroWidthDeltaStream(declared, 1, 1)
		src := append(append([]byte{}, smallPrefix...), hugeSuffix...)
		enc := &ByteArrayEncoding{}
		assertCorruptDeltaPageBounded(t, src, enc.EstimateDecodeByteArraySize, func(src []byte) error {
			_, _, err := enc.DecodeByteArray(nil, src, nil)
			return err
		})
	})
}

func TestDeltaLengthScanMatchesDecodeOnValidPages(t *testing.T) {
	lengthEnc := &LengthByteArrayEncoding{}
	byteEnc := &ByteArrayEncoding{}

	values, offsets := packByteArrays([][]byte{
		[]byte("alpha"),
		[]byte("beta"),
		nil,
		[]byte("gamma-delta"),
	})
	lengthPage, err := lengthEnc.EncodeByteArray(nil, values, offsets)
	if err != nil {
		t.Fatal(err)
	}
	bytePage, err := byteEnc.EncodeByteArray(nil, values, offsets)
	if err != nil {
		t.Fatal(err)
	}

	if got, want := lengthEnc.EstimateDecodeByteArraySize(lengthPage), len(values); got != want {
		t.Fatalf("length estimate = %d, want %d", got, want)
	}
	if got, want := byteEnc.EstimateDecodeByteArraySize(bytePage), len(values); got != want {
		t.Fatalf("byte array estimate = %d, want %d", got, want)
	}

	decoded, decodedOffsets, err := lengthEnc.DecodeByteArray(nil, lengthPage, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, values) {
		t.Fatalf("length decode = %q, want %q", decoded, values)
	}
	if len(decodedOffsets) != len(offsets) {
		t.Fatalf("length offsets = %d, want %d", len(decodedOffsets), len(offsets))
	}

	decoded, decodedOffsets, err = byteEnc.DecodeByteArray(nil, bytePage, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, values) {
		t.Fatalf("byte array decode = %q, want %q", decoded, values)
	}
	if len(decodedOffsets) != len(offsets) {
		t.Fatalf("byte array offsets = %d, want %d", len(decodedOffsets), len(offsets))
	}
}

func TestLargeValidZeroWidthEmptyValuesStillDecode(t *testing.T) {
	// Cross the eager allocation threshold with a valid page of empty values
	// so the bounded scan is used on a successful decode, not only on corrupt
	// input.
	const n = maxEagerDeltaLengthValues + 128
	empties := make([][]byte, n)
	values, offsets := packByteArrays(empties)

	lengthEnc := &LengthByteArrayEncoding{}
	lengthPage, err := lengthEnc.EncodeByteArray(nil, values, offsets)
	if err != nil {
		t.Fatal(err)
	}
	if !deltaLengthCountExceeds(lengthPage, maxEagerDeltaLengthValues) {
		t.Fatal("encoded empty page did not exceed the eager length-count threshold")
	}
	if got := lengthEnc.EstimateDecodeByteArraySize(lengthPage); got != 0 {
		t.Fatalf("empty length estimate = %d, want 0", got)
	}
	decoded, decodedOffsets, err := lengthEnc.DecodeByteArray(nil, lengthPage, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 0 || len(decodedOffsets) != n+1 {
		t.Fatalf("empty length decode: %d bytes, %d offsets", len(decoded), len(decodedOffsets))
	}

	byteEnc := &ByteArrayEncoding{}
	bytePage, err := byteEnc.EncodeByteArray(nil, values, offsets)
	if err != nil {
		t.Fatal(err)
	}
	if !deltaLengthCountExceeds(bytePage, maxEagerDeltaLengthValues) {
		t.Fatal("encoded empty DELTA_BYTE_ARRAY page did not exceed the eager length-count threshold")
	}
	if got := byteEnc.EstimateDecodeByteArraySize(bytePage); got != 0 {
		t.Fatalf("empty byte array estimate = %d, want 0", got)
	}
	decoded, decodedOffsets, err = byteEnc.DecodeByteArray(nil, bytePage, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 0 || len(decodedOffsets) != n+1 {
		t.Fatalf("empty byte array decode: %d bytes, %d offsets", len(decoded), len(decodedOffsets))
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
	if delta := after.TotalAlloc - before.TotalAlloc; delta > 8<<20 {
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
