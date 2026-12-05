package delta

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// scalarPrefixSuffixTotals is the 64-bit length check used as the reference
// for the accelerated validators. A negative length, a prefix longer than the
// previous value, or a suffix total above maxLength is rejected. Totals are
// the full sums, including sums that do not fit in an int32.
func scalarPrefixSuffixTotals(prefix, suffix []int32, maxLength int) (int, int, error) {
	if len(prefix) != len(suffix) {
		return 0, 0, errPrefixAndSuffixLengthMismatch(len(prefix), len(suffix))
	}
	var sumP, sumS, last int64
	for i := range prefix {
		p := int64(prefix[i])
		n := int64(suffix[i])
		if p < 0 {
			return 0, 0, errInvalidNegativePrefixLength(int(p))
		}
		if n < 0 {
			return 0, 0, errInvalidNegativeValueLength(int(n))
		}
		if p > last {
			return 0, 0, errPrefixLengthOutOfBounds(int(p), int(last))
		}
		sumP += p
		sumS += n
		last = p + n
	}
	if sumS > int64(maxLength) {
		reported := int(sumS)
		if sumS > int64(math.MaxInt) {
			reported = math.MaxInt
		}
		return 0, 0, errValueLengthOutOfBounds(reported, maxLength)
	}
	if sumP > int64(math.MaxInt) || sumS > int64(math.MaxInt) {
		return 0, 0, errValueLengthOutOfBounds(math.MaxInt, maxLength)
	}
	return int(sumP), int(sumS), nil
}

func deltaByteArrayPage(prefix, suffix []int32, payload []byte) []byte {
	buf := encodeInt32(nil, prefix)
	buf = encodeInt32(buf, suffix)
	return append(buf, payload...)
}

func TestDecodeByteArrayRejectsOverflowingLengthTotal(t *testing.T) {
	e := new(ByteArrayEncoding)
	for _, tc := range overflowingLengthCases() {
		t.Run(tc.name, func(t *testing.T) {
			page := deltaByteArrayPage(tc.prefix, tc.suffix, tc.payload)
			_, _, err := e.DecodeByteArray(nil, page, nil)
			if err == nil {
				t.Fatal("DecodeByteArray returned nil error")
			}
			_, err = e.DecodeFixedLenByteArray(nil, page, 1)
			if err == nil {
				t.Fatal("DecodeFixedLenByteArray returned nil error")
			}
		})
	}
}

func TestDecodeByteArrayRoundTripMod8(t *testing.T) {
	e := new(ByteArrayEncoding)
	for _, n := range []int{0, 1, 7, 8, 9, 15, 16, 17, 31, 32} {
		values := make([]byte, 0, n*8)
		offsets := []uint32{0}
		var last []byte
		for i := range n {
			value := append(append([]byte{}, last[:min(len(last), 3)]...), byte('a'+byte(i%26)))
			if i%5 == 0 {
				value = []byte{byte('A' + byte(i%26))}
			}
			values = append(values, value...)
			offsets = append(offsets, uint32(len(values)))
			last = values[offsets[len(offsets)-2]:]
		}
		encoded, err := e.EncodeByteArray(nil, values, offsets)
		if err != nil {
			t.Fatal(err)
		}
		for _, trailing := range []int{0, 1, 65} {
			src := append(bytes.Clone(encoded), bytes.Repeat([]byte{0xee}, trailing)...)
			decoded, decodedOffsets, err := e.DecodeByteArray(nil, src, nil)
			if err != nil {
				t.Fatalf("n=%d trailing=%d: %v", n, trailing, err)
			}
			if !bytes.Equal(decoded, values) {
				t.Fatalf("n=%d trailing=%d: decoded %d bytes, want %d", n, trailing, len(decoded), len(values))
			}
			if !slices.Equal(decodedOffsets, offsets) {
				t.Fatalf("n=%d trailing=%d: offsets = %v, want %v", n, trailing, decodedOffsets, offsets)
			}
		}

		fixed := make([]byte, n*4)
		for i := range fixed {
			fixed[i] = byte(i)
		}
		if n == 0 {
			continue
		}
		encoded, err = e.EncodeFixedLenByteArray(nil, fixed, 4)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := e.DecodeFixedLenByteArray(nil, append(bytes.Clone(encoded), 0xee), 4)
		if err != nil {
			t.Fatalf("fixed n=%d: %v", n, err)
		}
		if !bytes.Equal(decoded, fixed) {
			t.Fatalf("fixed n=%d: decoded values differ", n)
		}
	}
}

type lengthTotalCase struct {
	name    string
	prefix  []int32
	suffix  []int32
	payload []byte
	// maxLength is passed to the validators. Decode tests ignore it and use
	// the payload length.
	maxLength int
}

func overflowingLengthCases() []lengthTotalCase {
	eight := func(v int32) []int32 {
		out := make([]int32, 8)
		for i := range out {
			out[i] = v
		}
		return out
	}
	zeros := make([]int32, 8)
	return []lengthTotalCase{
		{name: "eight suffixes of 1<<28", prefix: zeros, suffix: eight(1 << 28), payload: []byte{1}},
		{name: "sixteen suffixes of 1<<28", prefix: make([]int32, 16), suffix: repeatInt32(1<<28, 16), payload: []byte{2}},
		{name: "128 suffixes of 1<<28", prefix: make([]int32, 128), suffix: repeatInt32(1<<28, 128), payload: []byte{3}},
		{name: "eight max int32 suffixes", prefix: zeros, suffix: eight(math.MaxInt32), payload: nil},
		{name: "suffix total wraps past 2^32", prefix: []int32{0, 0, 0}, suffix: []int32{math.MaxInt32, math.MaxInt32, 2}, payload: []byte{9, 9, 9}},
	}
}

func prefixSuffixLengthCases() []lengthTotalCase {
	cases := []lengthTotalCase{
		{name: "empty", prefix: []int32{}, suffix: []int32{}, maxLength: 0},
		{name: "one zero", prefix: []int32{0}, suffix: []int32{0}, maxLength: 0},
		{name: "one value exact", prefix: []int32{0}, suffix: []int32{5}, maxLength: 5},
		{name: "one value over", prefix: []int32{0}, suffix: []int32{5}, maxLength: 4},
		{name: "negative prefix", prefix: []int32{-1}, suffix: []int32{0}, maxLength: 0},
		{name: "negative suffix", prefix: []int32{0}, suffix: []int32{-3}, maxLength: 0},
		{name: "prefix longer than previous", prefix: []int32{0, 2}, suffix: []int32{1, 0}, maxLength: 1},
		{name: "seven small", prefix: []int32{0, 1, 1, 0, 2, 2, 0}, suffix: []int32{2, 1, 0, 3, 0, 1, 4}, maxLength: 20},
		{name: "nine with tail prefix", prefix: []int32{0, 1, 1, 1, 1, 1, 1, 1, 1}, suffix: []int32{2, 1, 0, 1, 0, 1, 0, 1, 1}, maxLength: 10},
	}
	// Sums around 2^31 spread across lanes, where a 32-bit reduction wraps
	// but each lane stays below 2^31.
	cases = append(cases,
		lengthTotalCase{name: "eight 1<<28 just under max", prefix: repeatInt32(0, 8), suffix: repeatInt32(1<<28, 8), maxLength: 1<<31 - 1},
		lengthTotalCase{name: "eight 1<<28 small max", prefix: repeatInt32(0, 8), suffix: repeatInt32(1<<28, 8), maxLength: 8},
		lengthTotalCase{name: "eight max int32", prefix: repeatInt32(0, 8), suffix: repeatInt32(math.MaxInt32, 8), maxLength: math.MaxInt},
		lengthTotalCase{name: "sum just below 2^31", prefix: repeatInt32(0, 8), suffix: []int32{1<<28 - 1, 1<<28 - 1, 1<<28 - 1, 1<<28 - 1, 1<<28 - 1, 1<<28 - 1, 1<<28 - 1, 1<<28 - 1}, maxLength: math.MaxInt},
		lengthTotalCase{name: "sixteen 1<<28", prefix: repeatInt32(0, 16), suffix: repeatInt32(1<<28, 16), maxLength: math.MaxInt},
		lengthTotalCase{name: "nine 1<<28", prefix: repeatInt32(0, 9), suffix: repeatInt32(1<<28, 9), maxLength: math.MaxInt},
		lengthTotalCase{name: "56 of 1<<28", prefix: repeatInt32(0, 56), suffix: repeatInt32(1<<28, 56), maxLength: math.MaxInt},
		lengthTotalCase{name: "64 of 1<<28 lane at 2^31", prefix: repeatInt32(0, 64), suffix: repeatInt32(1<<28, 64), maxLength: math.MaxInt},
		lengthTotalCase{name: "64 of 1<<28 small max", prefix: repeatInt32(0, 64), suffix: repeatInt32(1<<28, 64), maxLength: 0},
		// Sixteen adds of 1<<28 in one lane. The lane passes through 1<<31
		// and wraps back to 0. The accelerated total must not be that 0.
		lengthTotalCase{name: "128 of 1<<28 lane wraps to 0", prefix: repeatInt32(0, 128), suffix: repeatInt32(1<<28, 128), maxLength: math.MaxInt},
		lengthTotalCase{name: "128 of 1<<28 small max", prefix: repeatInt32(0, 128), suffix: repeatInt32(1<<28, 128), maxLength: 0},
	)
	// Repeated prefixes: the suffix total stays small while the prefix total
	// crosses 2^31.
	prefix := make([]int32, 16)
	suffix := make([]int32, 16)
	suffix[0] = 1 << 28
	for i := 1; i < len(prefix); i++ {
		prefix[i] = 1 << 28
	}
	cases = append(cases, lengthTotalCase{name: "prefix total crosses 2^31", prefix: prefix, suffix: suffix, maxLength: 1 << 28})

	r := rand.New(rand.NewSource(1))
	for _, n := range []int{0, 1, 3, 8, 9, 15, 17, 32} {
		prefix := make([]int32, n)
		suffix := make([]int32, n)
		var last int32
		var sumS int32
		for i := range n {
			if last > 0 {
				prefix[i] = int32(r.Intn(int(last) + 1))
			}
			suffix[i] = int32(r.Intn(32))
			last = prefix[i] + suffix[i]
			sumS += suffix[i]
		}
		cases = append(cases, lengthTotalCase{
			name: fmt.Sprintf("random small n=%d", n), prefix: prefix, suffix: suffix, maxLength: int(sumS),
		})
		if sumS == 0 {
			continue
		}
		cases = append(cases, lengthTotalCase{
			name: fmt.Sprintf("random small over n=%d", n), prefix: prefix, suffix: suffix, maxLength: int(sumS) - 1,
		})
	}
	return append(cases, prefixPreviousLengthCases()...)
}

// lanesStayBelow31 reports whether every 8-wide lane sum stays below 2^31
// and no value length at or above 2^31 is followed by another value that the
// vector loop compares with a signed 32-bit length. Those inputs are decided
// entirely by the accelerated check.
func lanesStayBelow31(prefix, suffix []int32) bool {
	if len(prefix) != len(suffix) {
		return false
	}
	var laneP, laneS [8]int64
	for i := range prefix {
		p := int64(prefix[i])
		n := int64(suffix[i])
		if p < 0 || n < 0 {
			return true
		}
		laneP[i%8] += p
		laneS[i%8] += n
		if laneP[i%8] >= 1<<31 || laneS[i%8] >= 1<<31 {
			return false
		}
		if p+n >= 1<<31 && i+1 < len(prefix) && (i%8 != 7 || i+8 < len(prefix)) {
			return false
		}
	}
	return true
}

// prefixPreviousLengthCases checks prefix[i] against the length of value i-1.
// maxLength is large enough that a rejection comes from the prefix check.
// Value length is prefix+suffix. Inside an 8-wide block, lane 0 is the first
// value of the block and lane 7 is the last.
func prefixPreviousLengthCases() []lengthTotalCase {
	caseOf := func(name string, prefix, suffix []int32) lengthTotalCase {
		return lengthTotalCase{name: name, prefix: prefix, suffix: suffix, maxLength: math.MaxInt}
	}
	// n values of length 4. When at >= 0, prefix[at] is the previous length plus delta.
	withDelta := func(n, at int, delta int32) ([]int32, []int32) {
		prefix := make([]int32, n)
		suffix := make([]int32, n)
		var last int32
		for i := range n {
			suffix[i] = 4
			if i == at {
				prefix[i] = last + delta
			}
			last = prefix[i] + suffix[i]
		}
		return prefix, suffix
	}
	// 16 values. Value 7 has length 10, so a prefix of 10 at index 8 is legal
	// only because that length is carried into the next block.
	crossBlock := func(prefixAt8 int32) ([]int32, []int32) {
		prefix := make([]int32, 16)
		suffix := repeatInt32(1, 16)
		suffix[7] = 10
		prefix[8] = prefixAt8
		return prefix, suffix
	}
	// Value 7 (last of the first block) has length 3. Value 8 has length 20.
	// A prefix of 20 at index 9 is legal because of value 8, and is longer
	// than the previous block's last length.
	inBlock := func(prefixAt9 int32) ([]int32, []int32) {
		prefix := make([]int32, 16)
		suffix := repeatInt32(1, 16)
		suffix[7] = 3
		suffix[8] = 20
		prefix[9] = prefixAt9
		return prefix, suffix
	}
	// The value before the tail has length 2. The value before that has length
	// 7, so a tail check that reads the wrong lane disagrees with the scalar check.
	tail := func(n int, prefixAtLast int32) ([]int32, []int32) {
		prefix := make([]int32, n)
		suffix := repeatInt32(1, n)
		suffix[n-3] = 7
		suffix[n-2] = 2
		prefix[n-1] = prefixAtLast
		return prefix, suffix
	}
	many := func(n int) ([]int32, []int32) {
		prefix := make([]int32, n)
		suffix := make([]int32, n)
		var last int32
		for i := range n {
			if last > 0 && i%2 == 0 {
				prefix[i] = last
			}
			suffix[i] = int32(1 + i%3)
			last = prefix[i] + suffix[i]
		}
		return prefix, suffix
	}

	zeroPrefix, zeroSuffix := withDelta(0, -1, 0)
	onePrefix, oneSuffix := withDelta(1, -1, 0)
	oneBadPrefix, oneBadSuffix := withDelta(1, 0, 1)
	sevenPrefix, sevenSuffix := withDelta(7, -1, 0)
	sevenBadPrefix, sevenBadSuffix := withDelta(7, 3, 1)
	eightPrefix, eightSuffix := withDelta(8, -1, 0)
	lane0Prefix, lane0Suffix := withDelta(8, 0, 1)
	lane1EqPrefix, lane1EqSuffix := withDelta(8, 1, 0)
	lane1Prefix, lane1Suffix := withDelta(8, 1, 1)
	lane3Prefix, lane3Suffix := withDelta(8, 3, 1)
	lane7EqPrefix, lane7EqSuffix := withDelta(8, 7, 0)
	lane7Prefix, lane7Suffix := withDelta(8, 7, 1)
	crossEqPrefix, crossEqSuffix := crossBlock(10)
	crossBadPrefix, crossBadSuffix := crossBlock(11)
	inEqPrefix, inEqSuffix := inBlock(20)
	inBadPrefix, inBadSuffix := inBlock(21)
	tailEqPrefix, tailEqSuffix := tail(9, 2)
	tailBadPrefix, tailBadSuffix := tail(9, 3)
	secondPrefix, secondSuffix := withDelta(16, 9, 1)
	manyPrefix, manySuffix := many(32)
	manyTailPrefix, manyTailSuffix := tail(17, 3)
	threePrefix, threeSuffix := withDelta(3, 2, 1)
	tailSecondPrefix, tailSecondSuffix := withDelta(10, 9, 1)
	tailSecondEqPrefix, tailSecondEqSuffix := withDelta(10, 9, 0)
	zeroLenPrefix := repeatInt32(0, 8)
	zeroLenBad := repeatInt32(0, 8)
	zeroLenBad[3] = 1

	return []lengthTotalCase{
		caseOf("zero rows", zeroPrefix, zeroSuffix),
		caseOf("one row prefix zero", onePrefix, oneSuffix),
		caseOf("one row prefix nonzero", oneBadPrefix, oneBadSuffix),
		caseOf("three rows prefix one past previous length", threePrefix, threeSuffix),
		caseOf("seven rows prefix within previous", sevenPrefix, sevenSuffix),
		caseOf("seven rows prefix one past previous length", sevenBadPrefix, sevenBadSuffix),
		caseOf("eight rows prefix within previous", eightPrefix, eightSuffix),
		caseOf("eight zero lengths", repeatInt32(0, 8), repeatInt32(0, 8)),
		caseOf("zero length then nonzero prefix", zeroLenBad, zeroLenPrefix),
		caseOf("prefix longer than previous inside block", []int32{0, 1048576, 0, 0, 0, 0, 0, 0}, []int32{8, 0, 4, 4, 4, 4, 4, 4}),
		caseOf("lane 0 prefix longer than previous", lane0Prefix, lane0Suffix),
		caseOf("lane 1 prefix equal to previous length", lane1EqPrefix, lane1EqSuffix),
		caseOf("lane 1 prefix one past previous length", lane1Prefix, lane1Suffix),
		caseOf("lane 3 prefix longer than previous", lane3Prefix, lane3Suffix),
		caseOf("lane 7 prefix equal to previous length", lane7EqPrefix, lane7EqSuffix),
		caseOf("lane 7 prefix longer than previous", lane7Prefix, lane7Suffix),
		caseOf("cross block prefix equal to previous length", crossEqPrefix, crossEqSuffix),
		caseOf("cross block prefix one past previous length", crossBadPrefix, crossBadSuffix),
		caseOf("prefix equal to in-block previous and longer than previous block", inEqPrefix, inEqSuffix),
		caseOf("in block prefix one past previous length", inBadPrefix, inBadSuffix),
		caseOf("tail prefix equal to previous block last length", tailEqPrefix, tailEqSuffix),
		caseOf("tail prefix one past previous block last length", tailBadPrefix, tailBadSuffix),
		caseOf("second tail value prefix equal to previous length", tailSecondEqPrefix, tailSecondEqSuffix),
		caseOf("second tail value prefix one past previous length", tailSecondPrefix, tailSecondSuffix),
		caseOf("second block lane 1 prefix one past previous length", secondPrefix, secondSuffix),
		caseOf("many rows prefix within previous length", manyPrefix, manySuffix),
		caseOf("many rows tail prefix one past previous length", manyTailPrefix, manyTailSuffix),
	}
}

// prefixErrorMustMatch reports whether a rejected page has enough payload
// bytes for every suffix. A short payload can be rejected for the suffix
// length before the prefix length, depending on the decoder.
func prefixErrorMustMatch(err error, payloadLen, suffixSum int) bool {
	return err != nil && payloadLen >= suffixSum && strings.Contains(err.Error(), "prefix length")
}

func suffixTotal(suffix []int32) int {
	total := 0
	for _, n := range suffix {
		total += int(n)
	}
	return total
}

func reconstructDeltaByteArray(prefix, suffix []int32, payload []byte) ([]byte, []uint32) {
	values := []byte{}
	offsets := []uint32{0}
	var last []byte
	j := 0
	for i := range prefix {
		p := int(prefix[i])
		n := int(suffix[i])
		values = append(values, last[:p]...)
		values = append(values, payload[j:j+n]...)
		j += n
		last = values[int(offsets[len(offsets)-1]):]
		offsets = append(offsets, uint32(len(values)))
	}
	return values, offsets
}

// TestDecodeByteArrayPrefixCheckedAgainstPreviousValue rejects a prefix longer
// than the previous value and accepts a prefix equal to that length. Empty and
// non-empty payloads and destination buffers take the same accept or reject
// decision. A payload longer than the suffix total still rejects when the
// prefix is past the previous length, which is the case the block check has
// to catch on its own.
func TestDecodeByteArrayPrefixCheckedAgainstPreviousValue(t *testing.T) {
	e := new(ByteArrayEncoding)
	for _, tc := range prefixPreviousLengthCases() {
		t.Run(tc.name, func(t *testing.T) {
			sum := suffixTotal(tc.suffix)
			payloads := []struct {
				name    string
				payload []byte
			}{
				{name: "empty src", payload: nil},
				{name: "exact src", payload: bytes.Repeat([]byte{0x11}, sum)},
				{name: "long src", payload: bytes.Repeat([]byte{0x11}, sum+65)},
			}
			dsts := []struct {
				name string
				dst  []byte
			}{
				{name: "nil dst", dst: nil},
				{name: "nonempty dst", dst: bytes.Repeat([]byte{0x5a}, sum+128)},
			}
			for _, src := range payloads {
				for _, dst := range dsts {
					t.Run(src.name+" "+dst.name, func(t *testing.T) {
						_, _, wantErr := scalarPrefixSuffixTotals(tc.prefix, tc.suffix, len(src.payload))
						var wantValues []byte
						var wantOffsets []uint32
						if wantErr == nil {
							wantValues, wantOffsets = reconstructDeltaByteArray(tc.prefix, tc.suffix, src.payload)
						}
						page := deltaByteArrayPage(tc.prefix, tc.suffix, src.payload)
						got, gotOffsets, err := e.DecodeByteArray(bytes.Clone(dst.dst), page, []uint32{99, 99, 99})
						if wantErr == nil {
							if err != nil {
								t.Fatalf("DecodeByteArray: %v", err)
							}
							if !bytes.Equal(got, wantValues) {
								t.Fatalf("DecodeByteArray decoded %d bytes, want %d", len(got), len(wantValues))
							}
							if !slices.Equal(gotOffsets, wantOffsets) {
								t.Fatalf("DecodeByteArray offsets = %v, want %v", gotOffsets, wantOffsets)
							}
						} else if err == nil {
							t.Fatal("DecodeByteArray returned nil error")
						} else if prefixErrorMustMatch(wantErr, len(src.payload), sum) && err.Error() != wantErr.Error() {
							t.Fatalf("DecodeByteArray err = %v, want %v", err, wantErr)
						}

						got, err = e.DecodeFixedLenByteArray(bytes.Clone(dst.dst), page, 1)
						if wantErr == nil {
							if err != nil {
								t.Fatalf("DecodeFixedLenByteArray: %v", err)
							}
							if !bytes.Equal(got, wantValues) {
								t.Fatalf("DecodeFixedLenByteArray decoded %d bytes, want %d", len(got), len(wantValues))
							}
							return
						}
						if err == nil {
							t.Fatal("DecodeFixedLenByteArray returned nil error")
						}
						if prefixErrorMustMatch(wantErr, len(src.payload), sum) && err.Error() != wantErr.Error() {
							t.Fatalf("DecodeFixedLenByteArray err = %v, want %v", err, wantErr)
						}
					})
				}
			}
		})
	}
}
