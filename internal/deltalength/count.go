// Package deltalength reports how many values a DELTA_LENGTH_BYTE_ARRAY
// payload will decode to, before the length list is expanded.
package deltalength

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"

	"github.com/parquet-go/parquet-go/internal/memory"
)

// maxBlockSize matches the decoder limit in encoding/delta. A larger block
// size is rejected there before any length list is allocated.
const maxBlockSize = 65536

// ValueCount reports the number of lengths in a DELTA_LENGTH_BYTE_ARRAY
// payload.
//
// ok is true when that count will be decoded and an offset buffer of n+1
// uint32 values fits in an int. The caller can size the offset buffer from n
// before decoding. ok is false, with a nil error, when the header cannot be
// trusted; the decoder then reports the problem itself and no offset buffer
// should be sized from this count. A non-nil error means the lengths would
// decode but the offset buffer does not fit in an int.
func ValueCount(src []byte) (n int, ok bool, err error) {
	blockSize, numMiniBlocks, total, rest, trusted := header(src)
	if !trusted {
		return 0, false, nil
	}
	if !outputBytesFit(total) || !payloadFits(total, blockSize, numMiniBlocks, len(rest)) {
		return 0, false, nil
	}
	if _, fit := offsetLen(total); !fit {
		return total, false, fmt.Errorf("byte array offset count %d overflows", total)
	}
	return total, true, nil
}

// OffsetLen returns the number of uint32 offsets for n lengths (n+1) when
// that buffer's byte length fits in an int.
func OffsetLen(n int) (int, bool) {
	return offsetLen(n)
}

func offsetLen(n int) (int, bool) {
	size, ok := memory.AddSize(n, 1)
	if !ok {
		return 0, false
	}
	if _, ok := memory.MulSize(size, 4); !ok {
		return 0, false
	}
	return size, true
}

func header(src []byte) (blockSize, numMiniBlocks, total int, rest []byte, ok bool) {
	i := 0
	readU := func() (uint64, bool) {
		if i > len(src) {
			return 0, false
		}
		u, n := binary.Uvarint(src[i:])
		if n <= 0 {
			return 0, false
		}
		i += n
		return u, true
	}
	blockSizeU, ok1 := readU()
	miniU, ok2 := readU()
	totalU, ok3 := readU()
	if !ok1 || !ok2 || !ok3 || i > len(src) {
		return 0, 0, 0, nil, false
	}
	first, n := binary.Varint(src[i:])
	if n <= 0 {
		return 0, 0, 0, nil, false
	}
	i += n
	if i > len(src) {
		return 0, 0, 0, nil, false
	}
	switch {
	case miniU == 0 || blockSizeU == 0 || blockSizeU%128 != 0 || blockSizeU > maxBlockSize:
		return 0, 0, 0, nil, false
	case miniU > uint64(math.MaxInt):
		return 0, 0, 0, nil, false
	}
	mini := blockSizeU / miniU
	if mini == 0 || mini%32 != 0 || totalU > math.MaxInt32 {
		return 0, 0, 0, nil, false
	}
	if first < math.MinInt32 || first > math.MaxInt32 {
		return 0, 0, 0, nil, false
	}
	return int(blockSizeU), int(miniU), int(totalU), src[i:], true
}

// outputBytesFit reports whether total int32 lengths fit in an int-sized
// byte buffer. This is the same bound the length decoder uses before it grows
// the output.
func outputBytesFit(total int) bool {
	if total < 0 {
		return false
	}
	if total == 0 {
		return true
	}
	return total <= math.MaxInt/4
}

// payloadFits reports whether srcLen can hold the length-list blocks for
// total values. The first value lives in the header. Every later block takes
// at least one byte of min-delta and one byte of bit width per mini block.
func payloadFits(total, blockSize, numMiniBlocks, srcLen int) bool {
	if total <= 1 {
		return true
	}
	if blockSize <= 0 || numMiniBlocks < 0 || srcLen < 0 {
		return false
	}
	remaining := uint64(total - 1)
	blocks := (remaining + uint64(blockSize) - 1) / uint64(blockSize)
	per := uint64(numMiniBlocks) + 1
	hi, need := bits.Mul64(blocks, per)
	if hi != 0 {
		return false
	}
	return need <= uint64(srcLen)
}
