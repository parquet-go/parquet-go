package delta

import (
	"fmt"
	"io"
	"math"

	"github.com/parquet-go/bitpack"
)

// maxEagerDeltaLengthValues is the largest DELTA_BINARY_PACKED length count
// that may be expanded into an int32 buffer without a bounded pre-scan.
// 65536 values occupy 256 KiB; larger declared counts are checked first so a
// tiny zero-width page cannot force a multi-hundred-megabyte allocation.
const maxEagerDeltaLengthValues = 1 << 16

// int32BlockReader walks a DELTA_BINARY_PACKED int32 stream one block at a
// time. Values are written into a scratch buffer of at most one block, so the
// reader never allocates in proportion to the declared value count.
type int32BlockReader struct {
	src           []byte
	blockSize     int
	numMiniBlocks int
	remaining     int
	lastValue     int32
	total         int
	first         int32
	started       bool
	miniBlockTemp []byte
	scratch       []int32
}

func newInt32BlockReader(src []byte) (*int32BlockReader, error) {
	blockSize, numMiniBlocks, totalValues, firstValue, rest, err := decodeBinaryPackedHeader(src)
	if err != nil {
		return nil, err
	}
	if totalValues == 0 {
		return &int32BlockReader{src: rest}, nil
	}
	if firstValue < math.MinInt32 || firstValue > math.MaxInt32 {
		return nil, fmt.Errorf("first value out of range: %d", firstValue)
	}
	if err := checkBinaryPackedSize(totalValues, blockSize, numMiniBlocks, len(rest), 0, 4); err != nil {
		return nil, err
	}
	scratchLen := blockSize
	if scratchLen < 1 {
		scratchLen = 1
	}
	return &int32BlockReader{
		src:           rest,
		blockSize:     blockSize,
		numMiniBlocks: numMiniBlocks,
		remaining:     totalValues - 1,
		lastValue:     int32(firstValue),
		total:         totalValues,
		first:         int32(firstValue),
		miniBlockTemp: make([]byte, 256+16),
		scratch:       make([]int32, scratchLen),
	}, nil
}

// next decodes the next group of values into r.scratch and returns that slice.
// The first call yields the header's first value. Later calls yield one
// parquet block. A zero length with a nil error means the stream is exhausted.
// The returned slice is reused by the following call.
func (r *int32BlockReader) next() ([]int32, error) {
	if !r.started {
		r.started = true
		if r.total == 0 {
			return nil, nil
		}
		r.scratch[0] = r.first
		return r.scratch[:1], nil
	}
	if r.remaining == 0 {
		return nil, nil
	}
	if len(r.src) == 0 {
		return nil, fmt.Errorf("%d missing values: %w", r.remaining, io.ErrUnexpectedEOF)
	}

	minDelta, bitWidths, src, err := decodeBinaryPackedBlock(r.src, r.numMiniBlocks)
	if err != nil {
		return nil, err
	}
	r.src = src

	numValuesInMiniBlock := r.blockSize / r.numMiniBlocks
	writeOffset := 0
	blockRemaining := r.remaining
	for _, bitWidth := range bitWidths {
		n := min(numValuesInMiniBlock, blockRemaining)
		clear(r.scratch[writeOffset : writeOffset+n])
		if bitWidth != 0 {
			miniBlockSize := (numValuesInMiniBlock * int(bitWidth)) / 8
			if len(r.src) < miniBlockSize {
				return nil, io.ErrUnexpectedEOF
			}
			miniBlockData := r.src[:miniBlockSize]
			r.src = r.src[miniBlockSize:]
			if cap(miniBlockData) < miniBlockSize+bitpack.PaddingInt32 {
				r.miniBlockTemp = resize(r.miniBlockTemp[:0], miniBlockSize+bitpack.PaddingInt32)
				miniBlockData = r.miniBlockTemp[:copy(r.miniBlockTemp, miniBlockData)]
			}
			miniBlockData = miniBlockData[:miniBlockSize]
			bitpack.Unpack(r.scratch[writeOffset:writeOffset+n], miniBlockData, uint(bitWidth))
		}
		writeOffset += n
		blockRemaining -= n
		if blockRemaining == 0 {
			break
		}
	}

	r.lastValue = decodeBlockInt32(r.scratch[:writeOffset], int32(minDelta), r.lastValue)
	r.remaining = blockRemaining
	return r.scratch[:writeOffset], nil
}

func deltaPackedValueCount(src []byte) (int, bool) {
	_, _, totalValues, _, _, err := decodeBinaryPackedHeader(src)
	if err != nil {
		return 0, false
	}
	return totalValues, true
}

func deltaLengthCountExceeds(src []byte, limit int) bool {
	n, ok := deltaPackedValueCount(src)
	return ok && n > limit
}

// byteArrayLengthCountExceeds reports whether either DELTA_BYTE_ARRAY length
// stream declares more than limit values. The prefix stream is walked with a
// bounded scratch buffer so the suffix header can be read without expanding
// either length list.
func byteArrayLengthCountExceeds(src []byte, limit int) bool {
	if deltaLengthCountExceeds(src, limit) {
		return true
	}
	rest, err := skipInt32Stream(src)
	if err != nil {
		return true
	}
	return deltaLengthCountExceeds(rest, limit)
}

func skipInt32Stream(src []byte) ([]byte, error) {
	r, err := newInt32BlockReader(src)
	if err != nil {
		return src, err
	}
	for {
		values, err := r.next()
		if err != nil {
			return r.src, err
		}
		if len(values) == 0 {
			return r.src, nil
		}
	}
}

// checkDeltaLengthByteArrayBounds walks a DELTA_LENGTH_BYTE_ARRAY length
// stream without allocating the full length list. It rejects negative lengths
// and totals that cannot fit in the payload that follows the stream.
func checkDeltaLengthByteArrayBounds(src []byte) error {
	_, err := scanDeltaLengthByteArray(src)
	return err
}

func scanDeltaLengthByteArray(src []byte) (int, error) {
	r, err := newInt32BlockReader(src)
	if err != nil {
		return 0, err
	}
	var sum uint64
	for {
		values, err := r.next()
		if err != nil {
			return 0, err
		}
		if len(values) == 0 {
			break
		}
		for _, n := range values {
			if n < 0 {
				return 0, errInvalidNegativeValueLength(int(n))
			}
			sum += uint64(n)
		}
	}
	if sum > uint64(len(r.src)) || sum > math.MaxUint32 {
		return 0, errValueLengthOutOfBounds(sum, len(r.src))
	}
	if sum > uint64(math.MaxInt) {
		return 0, errValueLengthOutOfBounds(sum, len(r.src))
	}
	return int(sum), nil
}

func estimateDeltaLengthByteArraySize(src []byte) (int, bool) {
	n, err := scanDeltaLengthByteArray(src)
	if err != nil {
		return 0, false
	}
	return n, true
}

func checkDeltaByteArrayBounds(src []byte) error {
	_, err := scanDeltaByteArray(src)
	return err
}

func estimateDeltaByteArraySize(src []byte) (int, bool) {
	n, err := scanDeltaByteArray(src)
	if err != nil {
		return 0, false
	}
	return n, true
}

func scanDeltaByteArray(src []byte) (int, error) {
	prefix, err := newInt32BlockReader(src)
	if err != nil {
		return 0, fmt.Errorf("decoding prefix lengths: %w", err)
	}
	prefixRest, prefixCount, err := drainInt32Reader(prefix)
	if err != nil {
		return 0, fmt.Errorf("decoding prefix lengths: %w", err)
	}

	suffix, err := newInt32BlockReader(prefixRest)
	if err != nil {
		return 0, fmt.Errorf("decoding suffix lengths: %w", err)
	}
	payload, suffixCount, err := drainInt32Reader(suffix)
	if err != nil {
		return 0, fmt.Errorf("decoding suffix lengths: %w", err)
	}
	if prefixCount != suffixCount {
		return 0, errPrefixAndSuffixLengthMismatch(prefixCount, suffixCount)
	}

	prefix, err = newInt32BlockReader(src)
	if err != nil {
		return 0, fmt.Errorf("decoding prefix lengths: %w", err)
	}
	suffix, err = newInt32BlockReader(prefixRest)
	if err != nil {
		return 0, fmt.Errorf("decoding suffix lengths: %w", err)
	}

	holdP := make([]int32, 0, prefix.blockSize)
	holdS := make([]int32, 0, suffix.blockSize)
	var pbuf, sbuf []int32
	var total, suffixTotal, last int64
	srcLen := int64(len(payload))

	for {
		if len(pbuf) == 0 {
			next, err := prefix.next()
			if err != nil {
				return 0, fmt.Errorf("decoding prefix lengths: %w", err)
			}
			holdP = append(holdP[:0], next...)
			pbuf = holdP
		}
		if len(sbuf) == 0 {
			next, err := suffix.next()
			if err != nil {
				return 0, fmt.Errorf("decoding suffix lengths: %w", err)
			}
			holdS = append(holdS[:0], next...)
			sbuf = holdS
		}
		if len(pbuf) == 0 && len(sbuf) == 0 {
			break
		}
		if len(pbuf) == 0 || len(sbuf) == 0 {
			return 0, errPrefixAndSuffixLengthMismatch(prefixCount, suffixCount)
		}
		n := min(len(pbuf), len(sbuf))
		if err := accumulateByteArrayBlock(pbuf[:n], sbuf[:n], &total, &suffixTotal, &last, srcLen); err != nil {
			return 0, err
		}
		pbuf = pbuf[n:]
		sbuf = sbuf[n:]
	}
	if total > int64(math.MaxInt) {
		return 0, errValueLengthOutOfBounds(math.MaxInt, len(payload))
	}
	return int(total), nil
}

func drainInt32Reader(r *int32BlockReader) ([]byte, int, error) {
	n := 0
	for {
		values, err := r.next()
		if err != nil {
			return r.src, n, err
		}
		if len(values) == 0 {
			return r.src, n, nil
		}
		n += len(values)
	}
}

func accumulateByteArrayBlock(prefix, suffix []int32, total, suffixTotal, last *int64, srcLen int64) error {
	for i := range prefix {
		p := int64(prefix[i])
		s := int64(suffix[i])
		if p < 0 {
			return errInvalidNegativePrefixLength(int(p))
		}
		if s < 0 {
			return errInvalidNegativeValueLength(int(s))
		}
		if p > *last {
			return errPrefixLengthOutOfBounds(int(p), int(*last))
		}
		if s > srcLen-*suffixTotal {
			reported := *suffixTotal + s
			if reported > int64(math.MaxInt) {
				return errValueLengthOutOfBounds(math.MaxInt, int(srcLen))
			}
			return errValueLengthOutOfBounds(int(reported), int(srcLen))
		}
		*suffixTotal += s
		*total += p + s
		*last = p + s
	}
	return nil
}
