package bytestreamsplit_test

import (
	"testing"

	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/encoding/bytestreamsplit"
	"github.com/parquet-go/parquet-go/encoding/internal/fuzz"
)

func FuzzDecodeFloat(f *testing.F) {
	enc := new(bytestreamsplit.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeFloat, nil, []float32{0}, []float32{1, -2}, []float32{1, 2, 3, 4})...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]float32, error) {
			return enc.DecodeFloat(nil, src)
		})
	})
}

func FuzzDecodeDouble(f *testing.F) {
	enc := new(bytestreamsplit.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeDouble, nil, []float64{0}, []float64{1, -2}, []float64{1, 2, 3, 4})...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]float64, error) {
			return enc.DecodeDouble(nil, src)
		})
	})
}

func FuzzDecodeInt32(f *testing.F) {
	enc := new(bytestreamsplit.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeInt32, nil, []int32{0}, []int32{1, -2}, []int32{1, 2, 3, 4})...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]int32, error) {
			return enc.DecodeInt32(nil, src)
		})
	})
}

func FuzzDecodeInt64(f *testing.F) {
	enc := new(bytestreamsplit.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeInt64, nil, []int64{0}, []int64{1, -2}, []int64{1, 2, 3, 4})...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]int64, error) {
			return enc.DecodeInt64(nil, src)
		})
	})
}

func FuzzDecodeFixedLenByteArray(f *testing.F) {
	enc := new(bytestreamsplit.Encoding)
	raw := []byte("abcdefghijklmnopqrstuvwxyz012345")
	for _, size := range []int{0, -1, 1, 2, 4, 8, 16, encoding.MaxFixedLenByteArraySize, encoding.MaxFixedLenByteArraySize + 1} {
		f.Add([]byte(nil), size)
		f.Add([]byte{}, size)
		f.Add([]byte{0x01}, size)
		if size > 0 && size <= len(raw) && len(raw)%size == 0 {
			b, err := enc.EncodeFixedLenByteArray(nil, raw[:size*2], size)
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

func encoded[T any](f *testing.F, encode func([]byte, []T) ([]byte, error), values ...[]T) [][]byte {
	f.Helper()
	var out [][]byte
	for _, v := range values {
		b, err := encode(nil, v)
		if err != nil {
			f.Fatal(err)
		}
		out = append(out, b)
		out = append(out, fuzz.Truncations(b)...)
	}
	return out
}
