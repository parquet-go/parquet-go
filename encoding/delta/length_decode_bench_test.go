package delta

import (
	"fmt"
	"math/rand"
	"testing"
)

func BenchmarkDeltaByteArrayPages(b *testing.B) {
	for _, n := range []int{1024, 65536, 70000, 200000} {
		b.Run(fmt.Sprintf("values=%d", n), func(b *testing.B) {
			values, offsets := generatePrefixHeavyByteArrays(n, rand.New(rand.NewSource(1)))

			b.Run("DELTA_LENGTH_BYTE_ARRAY/Decode", func(b *testing.B) {
				benchmarkLengthByteArrayDecode(b, values, offsets)
			})
			b.Run("DELTA_LENGTH_BYTE_ARRAY/Estimate", func(b *testing.B) {
				benchmarkLengthByteArrayEstimate(b, values, offsets)
			})
			b.Run("DELTA_BYTE_ARRAY/Decode", func(b *testing.B) {
				benchmarkDeltaByteArrayDecode(b, values, offsets)
			})
			b.Run("DELTA_BYTE_ARRAY/Estimate", func(b *testing.B) {
				benchmarkDeltaByteArrayEstimate(b, values, offsets)
			})
		})
	}
}

func benchmarkLengthByteArrayDecode(b *testing.B, values []byte, offsets []uint32) {
	e := &LengthByteArrayEncoding{}
	encoded, err := e.EncodeByteArray(nil, values, offsets)
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, 0, len(values))
	dstOffsets := make([]uint32, 0, len(offsets))
	b.SetBytes(int64(len(values)))
	for b.Loop() {
		dst, dstOffsets, _ = e.DecodeByteArray(dst, encoded, dstOffsets)
	}
}

func benchmarkLengthByteArrayEstimate(b *testing.B, values []byte, offsets []uint32) {
	e := &LengthByteArrayEncoding{}
	encoded, err := e.EncodeByteArray(nil, values, offsets)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(values)))
	for b.Loop() {
		_ = e.EstimateDecodeByteArraySize(encoded)
	}
}

func benchmarkDeltaByteArrayDecode(b *testing.B, values []byte, offsets []uint32) {
	e := &ByteArrayEncoding{}
	encoded, err := e.EncodeByteArray(nil, values, offsets)
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, 0, len(values))
	dstOffsets := make([]uint32, 0, len(offsets))
	b.SetBytes(int64(len(values)))
	for b.Loop() {
		dst, dstOffsets, _ = e.DecodeByteArray(dst, encoded, dstOffsets)
	}
}

func benchmarkDeltaByteArrayEstimate(b *testing.B, values []byte, offsets []uint32) {
	e := &ByteArrayEncoding{}
	encoded, err := e.EncodeByteArray(nil, values, offsets)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(values)))
	for b.Loop() {
		_ = e.EstimateDecodeByteArraySize(encoded)
	}
}
