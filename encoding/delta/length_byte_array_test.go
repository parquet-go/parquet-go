package delta

import (
	"math"
	"math/rand"
	"testing"
)

func TestDecodeByteArrayLengths(t *testing.T) {
	lengths := make([]int32, 999)
	offsets := make([]uint32, len(lengths)+1)

	totalLength := uint32(0)
	for i := range lengths {
		lengths[i] = int32(i)
		totalLength += uint32(i)
	}

	lastOffset, invalidLength, large := decodeByteArrayLengths(offsets, lengths)
	if invalidLength != 0 {
		t.Fatal("wrong invalid length:", invalidLength)
	}
	if large {
		t.Fatal("unexpected large prefix sum")
	}
	if lastOffset != totalLength {
		t.Fatalf("wrong last offset: want=%d got=%d", lastOffset, totalLength)
	}

	expectOffset := uint32(0)
	for i, offset := range offsets[:len(lengths)] {
		if offset != expectOffset {
			t.Fatalf("wrong offset at index %d: want=%d got=%d", i, expectOffset, offset)
		}
		expectOffset += uint32(lengths[i])
	}

	if offsets[len(lengths)] != lastOffset {
		t.Fatalf("wrong last offset: want=%d got=%d", lastOffset, offsets[len(lengths)])
	}
}

func TestEstimateDecodeLengthByteArraySize(t *testing.T) {
	e := &LengthByteArrayEncoding{}
	values, offsets := generatePrefixHeavyByteArrays(1000, rand.New(rand.NewSource(1)))
	encoded, err := e.EncodeByteArray(nil, values, offsets)
	if err != nil {
		t.Fatal(err)
	}
	decoded, _, err := e.DecodeByteArray(nil, encoded, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := e.EstimateDecodeByteArraySize(encoded); got != len(decoded) {
		t.Fatalf("valid page: estimate = %d, decoded = %d", got, len(decoded))
	}

	for _, src := range [][]byte{
		nil,
		{0xff, 0xff, 0xff, 0xff, 0xff},
		encodeInt32(nil, []int32{-1}),
		encodeInt32(nil, []int32{math.MaxInt32, math.MaxInt32}),
	} {
		if got := e.EstimateDecodeByteArraySize(src); got != 0 {
			t.Fatalf("corrupt page %x: estimate = %d, want 0", src, got)
		}
	}

	// One claimed byte and no payload. The length fits in the encoded page
	// and not in the bytes that follow the length list.
	page := encodeInt32(nil, []int32{1})
	if got := e.EstimateDecodeByteArraySize(page); got != 0 {
		t.Fatalf("length past payload: estimate = %d, page = %d, want 0", got, len(page))
	}
}

func TestDecodeByteArrayLengthsLarge(t *testing.T) {
	// The flag must be set wherever the prefix sum reaches 2^31, in the vector
	// loops as well as in the scalar tail, including when it wraps afterwards.
	for _, size := range []int{2, 3, 4, 7, 8, 9, 16, 17, 35} {
		for i := range size {
			lengths := make([]int32, size)
			offsets := make([]uint32, size+1)
			lengths[i] = math.MaxInt32
			if _, _, large := decodeByteArrayLengths(offsets, lengths); large {
				t.Fatalf("size=%d index=%d: sum of MaxInt32 reported as large", size, i)
			}
			lengths[(i+1)%size]++
			if _, _, large := decodeByteArrayLengths(offsets, lengths); !large {
				t.Fatalf("size=%d index=%d: sum of 2^31 not reported as large", size, i)
			}
		}
	}
}

func TestDecodeLengthByteArrayOverflowAtBlockBoundary(t *testing.T) {
	// The first sum to reach 2^31 is the one at the end of a vector block, and
	// the next length, in the scalar tail, wraps it around.
	e := &LengthByteArrayEncoding{}

	for _, block := range []int{4, 8, 16, 32} {
		lengths := make([]int32, block+1)
		lengths[0] = 1 << 30
		lengths[block-1] = 1<<30 + 2
		lengths[block] = math.MaxInt32

		offsets := make([]uint32, len(lengths)+1)
		if _, _, large := decodeByteArrayLengths(offsets, lengths); !large {
			t.Errorf("block=%d: wrapped prefix sum not reported as large", block)
		}
		src := append(encodeInt32(nil, lengths), 'a')
		if _, _, err := e.DecodeByteArray(nil, src, nil); err == nil {
			t.Errorf("block=%d: expected error for overflowing lengths, got nil", block)
		}
	}
}

func TestDecodeLengthByteArrayOverflow(t *testing.T) {
	e := &LengthByteArrayEncoding{}

	cases := []struct {
		name    string
		lengths []int32
		payload []byte
	}{
		{
			name:    "scalar_wrap_to_zero",
			lengths: []int32{math.MaxInt32, math.MaxInt32, 2},
		},
		{
			name:    "sse2_wrap_to_zero",
			lengths: []int32{math.MaxInt32, math.MaxInt32, 2, 0},
		},
		{
			name:    "avx2_wrap_to_zero",
			lengths: []int32{math.MaxInt32, math.MaxInt32, 2, 0, 0, 0, 0, 0},
		},
		{
			name: "avx512_wrap_to_zero",
			lengths: []int32{
				math.MaxInt32, math.MaxInt32, 2, 0,
				0, 0, 0, 0,
				0, 0, 0, 0,
				0, 0, 0, 0,
			},
		},
		{
			name:    "wrap_within_payload",
			lengths: []int32{math.MaxInt32, math.MaxInt32, 5, 0},
			payload: []byte("abc"),
		},
		{
			name:    "wrap_after_vector_blocks",
			lengths: append(make([]int32, 32), math.MaxInt32, math.MaxInt32, 2),
		},
		{
			name:    "wrap_before_tail",
			lengths: append([]int32{math.MaxInt32, math.MaxInt32, 2}, make([]int32, 32)...),
		},
		{
			name:    "exceeds_max_int32",
			lengths: []int32{math.MaxInt32, 1},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := append(encodeInt32(nil, tc.lengths), tc.payload...)
			if _, _, err := e.DecodeByteArray(nil, src, nil); err == nil {
				t.Fatalf("DecodeByteArray(%s): expected error for overflowing lengths %v, got nil", tc.name, tc.lengths)
			}
		})
	}
}

func BenchmarkEncodeByteArrayLengths(b *testing.B) {
	offsets := make([]uint32, 1001)
	lengths := make([]int32, 1000)
	for i := range offsets {
		offsets[i] = uint32(i * 3)
	}
	b.SetBytes(int64(len(lengths) * 4))
	for b.Loop() {
		encodeByteArrayLengths(lengths, offsets)
	}
}

func BenchmarkEstimateDecodeLengthByteArraySize(b *testing.B) {
	e := &LengthByteArrayEncoding{}
	values, offsets := generatePrefixHeavyByteArrays(10000, rand.New(rand.NewSource(1)))
	encoded, err := e.EncodeByteArray(nil, values, offsets)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(values)))
	for b.Loop() {
		_ = e.EstimateDecodeByteArraySize(encoded)
	}
}

func BenchmarkDecodeByteArrayLengths(b *testing.B) {
	offsets := make([]uint32, 1001)
	lengths := make([]int32, 1000)
	for i := range lengths {
		lengths[i] = int32(i % 100)
	}
	b.SetBytes(int64(len(lengths) * 4))
	for b.Loop() {
		decodeByteArrayLengths(offsets, lengths)
	}
}
