package parquet

import (
	"fmt"
	"unsafe"

	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/internal/deltalength"
)

// declaredByteArrayOffsets allocates n+1 offsets for a byte array page whose
// value count comes from the page header. n+1 and (n+1)*4 must fit in an int;
// on a 32-bit platform the product overflows for counts at or above
// math.MaxInt/4 and used to panic inside the buffer pool.
func declaredByteArrayOffsets(numValues int, pooled bool) (*buffer[uint32], []uint32, error) {
	count, err := byteArrayOffsetCount(numValues)
	if err != nil {
		return nil, nil, err
	}
	return allocByteArrayOffsets(count, pooled)
}

// deltaLengthOffsets allocates one offset per decoded length, plus the
// closing offset. The page header's NumValues is not used: a header can name
// hundreds of millions of values while the payload holds a short length list.
// When the payload's count cannot be trusted, the returned buffers are nil
// and the decoder sizes the offsets after it has decoded the lengths.
func deltaLengthOffsets(data []byte, pooled bool) (*buffer[uint32], []uint32, error) {
	n, ok, err := deltalength.ValueCount(data)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", err, ErrCorrupted)
	}
	if !ok {
		return nil, nil, nil
	}
	count, err := byteArrayOffsetCount(n)
	if err != nil {
		return nil, nil, err
	}
	return allocByteArrayOffsets(count, pooled)
}

func byteArrayOffsetCount(numValues int) (int, error) {
	count, ok := deltalength.OffsetLen(numValues)
	if !ok {
		return 0, fmt.Errorf("byte array offset count for %d values overflows: %w", numValues, ErrCorrupted)
	}
	return count, nil
}

func allocByteArrayOffsets(count int, pooled bool) (*buffer[uint32], []uint32, error) {
	if pooled {
		buf, err := offsets.get(count)
		if err != nil {
			return nil, nil, fmt.Errorf("allocating byte array offsets: %w: %w", err, ErrCorrupted)
		}
		return buf, buf.data.Slice(), nil
	}
	return nil, make([]uint32, count), nil
}

func pageOffsetsOf(values encoding.Values) []uint32 {
	_, offsets := values.ByteArray()
	return offsets
}

func sameUint32Backing(a, b []uint32) bool {
	if cap(a) == 0 || cap(b) == 0 {
		return false
	}
	return unsafe.SliceData(a) == unsafe.SliceData(b)
}
