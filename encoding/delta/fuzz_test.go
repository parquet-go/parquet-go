package delta_test

import (
	"encoding/binary"
	"testing"

	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/encoding/delta"
	"github.com/parquet-go/parquet-go/encoding/internal/fuzz"
)

func FuzzDecodeBinaryPackedInt32(f *testing.F) {
	enc := new(delta.BinaryPackedEncoding)
	fuzz.AddSeeds(f, int32Pages(f, enc)...)
	f.Add(deltaHeader(128, 4, 100000, 0))
	f.Add(deltaHeader(65536, 1, 100000, 1))
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]int32, error) {
			return enc.DecodeInt32(nil, src)
		})
	})
}

func FuzzDecodeBinaryPackedInt64(f *testing.F) {
	enc := new(delta.BinaryPackedEncoding)
	fuzz.AddSeeds(f, int64Pages(f, enc)...)
	f.Add(deltaHeader(128, 4, 100000, 0))
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]int64, error) {
			return enc.DecodeInt64(nil, src)
		})
	})
}

func FuzzDecodeLengthByteArray(f *testing.F) {
	enc := new(delta.LengthByteArrayEncoding)
	fuzz.AddSeeds(f, byteArrayPages(f, enc)...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckByteArray(t, src, func(src []byte) ([]byte, []uint32, error) {
			return enc.DecodeByteArray(nil, src, nil)
		})
	})
}

func FuzzDecodeByteArray(f *testing.F) {
	enc := new(delta.ByteArrayEncoding)
	fuzz.AddSeeds(f, byteArrayPages(f, enc)...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckByteArray(t, src, func(src []byte) ([]byte, []uint32, error) {
			return enc.DecodeByteArray(nil, src, nil)
		})
	})
}

func FuzzDecodeFixedLenByteArray(f *testing.F) {
	enc := new(delta.ByteArrayEncoding)
	src := []byte("abcdefghijklmnop")
	for _, size := range []int{0, -1, 1, 4, 8, 16, encoding.MaxFixedLenByteArraySize, encoding.MaxFixedLenByteArraySize + 1} {
		f.Add([]byte(nil), size)
		f.Add([]byte{}, size)
		if size > 1 && size*2 <= len(src) && len(src)%size == 0 {
			b, err := enc.EncodeFixedLenByteArray(nil, src[:size*2], size)
			if err != nil {
				f.Fatal(err)
			}
			f.Add(b, size)
			for _, p := range fuzz.Truncations(b) {
				f.Add(p, size)
			}
		}
	}
	f.Fuzz(func(t *testing.T, src []byte, size int) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]byte, error) {
			return enc.DecodeFixedLenByteArray(nil, src, size)
		})
	})
}

func int32Pages(f *testing.F, enc *delta.BinaryPackedEncoding) [][]byte {
	f.Helper()
	var out [][]byte
	for _, vals := range [][]int32{nil, {0}, {7}, {1, 2, 3, 4}, repeat32(5, 129), repeat32(9, 300)} {
		b, err := enc.EncodeInt32(nil, vals)
		if err != nil {
			f.Fatal(err)
		}
		out = append(out, b)
		out = append(out, fuzz.Truncations(b)...)
	}
	return out
}

func int64Pages(f *testing.F, enc *delta.BinaryPackedEncoding) [][]byte {
	f.Helper()
	var out [][]byte
	for _, vals := range [][]int64{nil, {0}, {7}, {1, 2, 3, 4}, repeat64(5, 129)} {
		b, err := enc.EncodeInt64(nil, vals)
		if err != nil {
			f.Fatal(err)
		}
		out = append(out, b)
		out = append(out, fuzz.Truncations(b)...)
	}
	return out
}

func byteArrayPages(f *testing.F, enc interface {
	EncodeByteArray([]byte, []byte, []uint32) ([]byte, error)
}) [][]byte {
	f.Helper()
	var out [][]byte
	for _, vals := range [][][]byte{nil, {{}}, {[]byte("a")}, {[]byte("a"), {}, []byte("bb")}} {
		values, offsets := packByteArray(vals)
		b, err := enc.EncodeByteArray(nil, values, offsets)
		if err != nil {
			f.Fatal(err)
		}
		out = append(out, b)
		out = append(out, fuzz.Truncations(b)...)
	}
	return out
}

func packByteArray(vals [][]byte) ([]byte, []uint32) {
	offsets := make([]uint32, 0, len(vals)+1)
	var values []byte
	for _, v := range vals {
		offsets = append(offsets, uint32(len(values)))
		values = append(values, v...)
	}
	offsets = append(offsets, uint32(len(values)))
	return values, offsets
}

func deltaHeader(blockSize, numMiniBlocks, totalValues uint64, first int64) []byte {
	var buf []byte
	var tmp [binary.MaxVarintLen64]byte
	putU := func(u uint64) {
		n := binary.PutUvarint(tmp[:], u)
		buf = append(buf, tmp[:n]...)
	}
	putU(blockSize)
	putU(numMiniBlocks)
	putU(totalValues)
	n := binary.PutVarint(tmp[:], first)
	return append(buf, tmp[:n]...)
}

func repeat32(v int32, n int) []int32 {
	out := make([]int32, n)
	for i := range out {
		out[i] = v
	}
	return out
}

func repeat64(v int64, n int) []int64 {
	out := make([]int64, n)
	for i := range out {
		out[i] = v
	}
	return out
}
