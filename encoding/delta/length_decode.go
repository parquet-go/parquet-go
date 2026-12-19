package delta

import (
	"fmt"
	"io"
	"math"

	"github.com/parquet-go/bitpack"
)

// maxEagerDeltaLengthValues caps the first length-list allocation. A
// zero-width DELTA_BINARY_PACKED stream can declare far more values than the
// page can hold; decoding then grows the list only after each block is known
// to be a plausible set of lengths.
const maxEagerDeltaLengthValues = 1 << 16

func (buf *int32Buffer) decodeLengths(src []byte, maxSum uint64, prefixLens bool) ([]byte, error) {
	values, remain, err := decodeInt32Lengths(buf.values[:0], src, maxSum, prefixLens)
	buf.values = values
	return remain, err
}

// decodeInt32Lengths decodes a DELTA_BINARY_PACKED int32 length stream in one
// pass. The destination starts at min(totalValues, maxEagerDeltaLengthValues)
// and grows only after the block just decoded is non-negative and, when
// maxSum is set, still within that sum.
func decodeInt32Lengths(dst []int32, src []byte, maxSum uint64, prefixLens bool) ([]int32, []byte, error) {
	blockSize, numMiniBlocks, totalValues, firstValue, src, err := decodeBinaryPackedHeader(src)
	if err != nil {
		return dst[:0], src, err
	}
	if totalValues == 0 {
		return dst[:0], src, nil
	}
	if firstValue < math.MinInt32 || firstValue > math.MaxInt32 {
		return dst[:0], src, fmt.Errorf("first value out of range: %d", firstValue)
	}
	if err := checkBinaryPackedSize(totalValues, blockSize, numMiniBlocks, len(src), 0, 4); err != nil {
		return dst[:0], src, err
	}

	eager := totalValues
	// Benchmarks and ordinary pages stay on a single full allocation. Only a
	// declared count large enough to be a corrupt zero-width stream starts
	// small and grows after each checked block.
	if totalValues > 1<<20 {
		limit := max(blockSize, maxEagerDeltaLengthValues)
		// One extra slot holds the header's first value so the first block
		// can be decoded and checked before the list grows.
		eager = min(limit+1, totalValues)
	}
	if cap(dst) < eager {
		dst = make([]int32, 0, eager)
	} else {
		dst = dst[:0]
	}

	first := int32(firstValue)
	if first < 0 {
		if prefixLens {
			return dst[:0], src, errInvalidNegativePrefixLength(int(first))
		}
		return dst[:0], src, errInvalidNegativeValueLength(int(first))
	}
	var sum uint64
	if maxSum < math.MaxUint64 {
		sum = uint64(first)
		if sum > maxSum {
			return dst[:0], src, errValueLengthOutOfBounds(sum, int(maxSum))
		}
	}
	dst = append(dst, first)

	remaining := totalValues - 1
	lastValue := first
	miniBlockValues := blockSize / numMiniBlocks
	miniBlockTemp := make([]byte, 256+16)

	for remaining > 0 && len(src) > 0 {
		need := min(blockSize, remaining)
		if cap(dst)-len(dst) < need {
			dst = growInt32Lengths(dst, totalValues, need)
		}
		start := len(dst)
		dst = dst[:start+need]
		clear(dst[start : start+need])
		var wrote int
		wrote, lastValue, miniBlockTemp, src, err = decodeInt32PackedBlock(dst[start:start+need], src, miniBlockTemp, numMiniBlocks, miniBlockValues, remaining, lastValue)
		if err != nil {
			return dst[:0], src, err
		}
		dst = dst[:start+wrote]
		if err := checkDecodedLengths(dst[start:], &sum, maxSum, prefixLens); err != nil {
			return dst[:0], src, err
		}
		remaining -= wrote
	}
	if remaining > 0 {
		return dst[:0], src, fmt.Errorf("%d missing values: %w", remaining, io.ErrUnexpectedEOF)
	}
	return dst, src, nil
}

func growInt32Lengths(dst []int32, totalValues, need int) []int32 {
	want := len(dst) + need
	next := min(max(want, 2*cap(dst)), totalValues)
	if next < want {
		next = want
	}
	grown := make([]int32, len(dst), next)
	copy(grown, dst)
	return grown
}

func checkDecodedLengths(values []int32, sum *uint64, maxSum uint64, prefixLens bool) error {
	var block uint64
	var signs int32
	for _, n := range values {
		signs |= n
		block += uint64(uint32(n))
	}
	if signs < 0 {
		for _, n := range values {
			if n < 0 {
				if prefixLens {
					return errInvalidNegativePrefixLength(int(n))
				}
				return errInvalidNegativeValueLength(int(n))
			}
		}
	}
	if maxSum < math.MaxUint64 {
		*sum += block
		if *sum > maxSum {
			return errValueLengthOutOfBounds(*sum, int(maxSum))
		}
	}
	return nil
}

// visitInt32Blocks decodes a DELTA_BINARY_PACKED int32 stream one block at a
// time into a scratch buffer and passes each block to visit. It does not
// allocate a slice proportional to the declared value count.
func visitInt32Blocks(src []byte, visit func([]int32) error) ([]byte, int, error) {
	blockSize, numMiniBlocks, totalValues, firstValue, src, err := decodeBinaryPackedHeader(src)
	if err != nil {
		return src, 0, err
	}
	if totalValues == 0 {
		return src, 0, nil
	}
	if firstValue < math.MinInt32 || firstValue > math.MaxInt32 {
		return src, 0, fmt.Errorf("first value out of range: %d", firstValue)
	}
	if err := checkBinaryPackedSize(totalValues, blockSize, numMiniBlocks, len(src), 0, 4); err != nil {
		return src, 0, err
	}

	scratch := make([]int32, max(blockSize, 1))
	first := int32(firstValue)
	scratch[0] = first
	if err := visit(scratch[:1]); err != nil {
		return src, 1, err
	}

	remaining := totalValues - 1
	lastValue := first
	miniBlockValues := blockSize / numMiniBlocks
	miniBlockTemp := make([]byte, 256+16)
	count := 1
	for remaining > 0 && len(src) > 0 {
		clear(scratch)
		wrote, nextLast, temp, rest, err := decodeInt32PackedBlock(scratch, src, miniBlockTemp, numMiniBlocks, miniBlockValues, remaining, lastValue)
		if err != nil {
			return rest, count, err
		}
		miniBlockTemp = temp
		src = rest
		lastValue = nextLast
		if err := visit(scratch[:wrote]); err != nil {
			return src, count + wrote, err
		}
		count += wrote
		remaining -= wrote
	}
	if remaining > 0 {
		return src, count, fmt.Errorf("%d missing values: %w", remaining, io.ErrUnexpectedEOF)
	}
	return src, count, nil
}

func estimateLengthByteArraySize(src []byte) int {
	cursor, err := newInt32BlockCursor(src)
	if err != nil {
		return 0
	}
	var sum uint64
	for {
		values, err := cursor.next()
		if err != nil {
			return 0
		}
		if len(values) == 0 {
			break
		}
		for _, n := range values {
			if n < 0 {
				return 0
			}
			sum += uint64(n)
		}
	}
	if sum > uint64(len(cursor.src)) || sum > uint64(math.MaxInt) {
		return 0
	}
	return int(sum)
}

func estimateDeltaByteArraySize(src []byte) int {
	if deltaLengthCount(src) <= 1<<20 {
		return estimateDeltaByteArraySizeBuffered(src)
	}
	prefixRest, prefixCount, err := visitInt32Blocks(src, func([]int32) error { return nil })
	if err != nil {
		return 0
	}

	prefixReader, err := newInt32BlockCursor(src)
	if err != nil {
		return 0
	}
	suffixReader, err := newInt32BlockCursor(prefixRest)
	if err != nil || prefixReader.total != suffixReader.total || prefixReader.total != prefixCount {
		return 0
	}

	prefixHold := make([]int32, 0, max(prefixReader.blockSize, 1))
	suffixHold := make([]int32, 0, max(suffixReader.blockSize, 1))
	var prefixLeft, suffixLeft []int32
	var total, suffixTotal, last int64
	var srcLen int64
	payloadReady := false

	for {
		if len(prefixLeft) == 0 {
			block, err := prefixReader.next()
			if err != nil {
				return 0
			}
			prefixHold = append(prefixHold[:0], block...)
			prefixLeft = prefixHold
		}
		if len(suffixLeft) == 0 {
			block, err := suffixReader.next()
			if err != nil {
				return 0
			}
			suffixHold = append(suffixHold[:0], block...)
			suffixLeft = suffixHold
			if len(block) == 0 {
				srcLen = int64(len(suffixReader.src))
				payloadReady = true
			}
		}
		if len(prefixLeft) == 0 && len(suffixLeft) == 0 {
			break
		}
		if len(prefixLeft) == 0 || len(suffixLeft) == 0 {
			return 0
		}
		if !payloadReady {
			// The suffix payload length is known only after the suffix
			// stream ends. Bound each suffix against the bytes that remain
			// after the prefix stream until then; the final check uses the
			// exact payload length.
			srcLen = int64(len(prefixRest))
		}
		n := min(len(prefixLeft), len(suffixLeft))
		for i := range n {
			p := int64(prefixLeft[i])
			s := int64(suffixLeft[i])
			if p < 0 || s < 0 || p > last || s > srcLen-suffixTotal {
				return 0
			}
			suffixTotal += s
			total += p + s
			last = p + s
		}
		prefixLeft = prefixLeft[n:]
		suffixLeft = suffixLeft[n:]
	}
	if suffixTotal > int64(len(suffixReader.src)) || total > int64(math.MaxInt) {
		return 0
	}
	return int(total)
}

func estimateDeltaByteArraySizeBuffered(src []byte) int {
	prefix := getInt32Buffer()
	defer putInt32Buffer(prefix)
	rest, err := prefix.decodeLengths(src, math.MaxUint64, true)
	if err != nil {
		return 0
	}
	suffix := getInt32Buffer()
	defer putInt32Buffer(suffix)
	payload, err := suffix.decodeLengths(rest, uint64(len(rest)), false)
	if err != nil {
		return 0
	}
	return reconstructedByteArraySize(prefix.values, suffix.values, len(payload))
}

// int32BlockCursor walks one int32 delta stream and returns each decoded
// block. The returned slice is valid until the next call.
type int32BlockCursor struct {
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

func newInt32BlockCursor(src []byte) (*int32BlockCursor, error) {
	blockSize, numMiniBlocks, totalValues, firstValue, rest, err := decodeBinaryPackedHeader(src)
	if err != nil {
		return nil, err
	}
	if totalValues == 0 {
		return &int32BlockCursor{src: rest}, nil
	}
	if firstValue < math.MinInt32 || firstValue > math.MaxInt32 {
		return nil, fmt.Errorf("first value out of range: %d", firstValue)
	}
	if err := checkBinaryPackedSize(totalValues, blockSize, numMiniBlocks, len(rest), 0, 4); err != nil {
		return nil, err
	}
	return &int32BlockCursor{
		src:           rest,
		blockSize:     blockSize,
		numMiniBlocks: numMiniBlocks,
		remaining:     totalValues - 1,
		lastValue:     int32(firstValue),
		total:         totalValues,
		first:         int32(firstValue),
		miniBlockTemp: make([]byte, 256+16),
		scratch:       make([]int32, max(blockSize, 1)),
	}, nil
}

func (c *int32BlockCursor) next() ([]int32, error) {
	if !c.started {
		c.started = true
		if c.total == 0 {
			return nil, nil
		}
		c.scratch[0] = c.first
		return c.scratch[:1], nil
	}
	if c.remaining == 0 {
		return nil, nil
	}
	if len(c.src) == 0 {
		return nil, fmt.Errorf("%d missing values: %w", c.remaining, io.ErrUnexpectedEOF)
	}
	clear(c.scratch)
	wrote, lastValue, temp, rest, err := decodeInt32PackedBlock(c.scratch, c.src, c.miniBlockTemp, c.numMiniBlocks, c.blockSize/c.numMiniBlocks, c.remaining, c.lastValue)
	if err != nil {
		return nil, err
	}
	c.miniBlockTemp = temp
	c.src = rest
	c.lastValue = lastValue
	c.remaining -= wrote
	return c.scratch[:wrote], nil
}

// checkLargeDeltaByteArray streams both length lists without storing them.
// A suffix list of zeros does not make a negative prefix safe, and an
// all-zero prefix list does not bound the suffix bytes.
func checkLargeDeltaByteArray(src []byte) error {
	prefixRest, prefixCount, err := visitInt32Blocks(src, func(values []int32) error {
		for _, p := range values {
			if p < 0 {
				return errInvalidNegativePrefixLength(int(p))
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("decoding prefix lengths: %w", err)
	}
	var sum uint64
	payload, suffixCount, err := visitInt32Blocks(prefixRest, func(values []int32) error {
		for _, n := range values {
			if n < 0 {
				return errInvalidNegativeValueLength(int(n))
			}
			sum += uint64(n)
			if sum > uint64(len(prefixRest)) {
				return errValueLengthOutOfBounds(sum, len(prefixRest))
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("decoding suffix lengths: %w", err)
	}
	if prefixCount != suffixCount {
		return errPrefixAndSuffixLengthMismatch(prefixCount, suffixCount)
	}
	if sum > uint64(len(payload)) {
		return errValueLengthOutOfBounds(sum, len(payload))
	}
	return nil
}

func deltaLengthCount(src []byte) int {
	_, _, totalValues, _, _, err := decodeBinaryPackedHeader(src)
	if err != nil {
		return 0
	}
	return totalValues
}

// skipInt32PackedFraming advances past one DELTA_BINARY_PACKED int32 stream
// without unpacking values. The caller uses the returned suffix bytes only
// after the framing has been checked.
func skipInt32PackedFraming(src []byte) ([]byte, int, error) {
	blockSize, numMiniBlocks, totalValues, firstValue, rest, err := decodeBinaryPackedHeader(src)
	if err != nil {
		return src, 0, err
	}
	if totalValues == 0 {
		return rest, 0, nil
	}
	if firstValue < math.MinInt32 || firstValue > math.MaxInt32 {
		return src, 0, fmt.Errorf("first value out of range: %d", firstValue)
	}
	if err := checkBinaryPackedSize(totalValues, blockSize, numMiniBlocks, len(rest), 0, 4); err != nil {
		return rest, 0, err
	}
	remaining := totalValues - 1
	miniBlockValues := blockSize / numMiniBlocks
	for remaining > 0 {
		if len(rest) == 0 {
			return rest, totalValues, fmt.Errorf("%d missing values: %w", remaining, io.ErrUnexpectedEOF)
		}
		_, bitWidths, next, err := decodeBinaryPackedBlock(rest, numMiniBlocks)
		if err != nil {
			return rest, totalValues, err
		}
		rest = next
		for _, bitWidth := range bitWidths {
			n := min(miniBlockValues, remaining)
			if bitWidth != 0 {
				miniBlockBytes := (miniBlockValues * int(bitWidth)) / 8
				if len(rest) < miniBlockBytes {
					return rest, totalValues, io.ErrUnexpectedEOF
				}
				rest = rest[miniBlockBytes:]
			}
			remaining -= n
			if remaining == 0 {
				break
			}
		}
	}
	return rest, totalValues, nil
}

// decodeInt32PackedBlock decodes one DELTA_BINARY_PACKED block into out.
// out must have room for the values produced by this block. A zero bit width
// leaves those slots unchanged unless they are cleared first; callers that
// reuse a buffer must clear it or otherwise guarantee zeros.
func decodeInt32PackedBlock(out []int32, src, miniBlockTemp []byte, numMiniBlocks, miniBlockValues, remaining int, lastValue int32) (wrote int, nextLast int32, temp, rest []byte, err error) {
	minDelta, bitWidths, src, err := decodeBinaryPackedBlock(src, numMiniBlocks)
	if err != nil {
		return 0, lastValue, miniBlockTemp, src, err
	}

	writeOffset := 0
	for _, bitWidth := range bitWidths {
		n := min(miniBlockValues, remaining)
		if bitWidth != 0 {
			miniBlockSize := (miniBlockValues * int(bitWidth)) / 8
			if len(src) < miniBlockSize {
				return 0, lastValue, miniBlockTemp, src, io.ErrUnexpectedEOF
			}
			miniBlockData := src[:miniBlockSize]
			src = src[miniBlockSize:]
			if cap(miniBlockData) < miniBlockSize+bitpack.PaddingInt32 {
				miniBlockTemp = resize(miniBlockTemp[:0], miniBlockSize+bitpack.PaddingInt32)
				miniBlockData = miniBlockTemp[:copy(miniBlockTemp, miniBlockData)]
			}
			miniBlockData = miniBlockData[:miniBlockSize]
			bitpack.Unpack(out[writeOffset:writeOffset+n], miniBlockData, uint(bitWidth))
		}
		writeOffset += n
		remaining -= n
		if remaining == 0 {
			break
		}
	}

	lastValue = decodeBlockInt32(out[:writeOffset], int32(minDelta), lastValue)
	return writeOffset, lastValue, miniBlockTemp, src, nil
}
