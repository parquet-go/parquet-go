package plain_test

import (
	"math"
	"testing"

	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/encoding/internal/fuzz"
	"github.com/parquet-go/parquet-go/encoding/plain"
)

func FuzzDecodeBoolean(f *testing.F) {
	enc := new(plain.Encoding)
	fuzz.AddSeeds(f, encodedBytes(f, func(vals []byte) ([]byte, error) {
		return enc.EncodeBoolean(nil, vals)
	}, nil, []byte{0}, []byte{0xA5}, []byte{0xA5, 0x5A}, []byte{0, 1, 2, 3, 4, 5, 6, 7})...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]byte, error) {
			return enc.DecodeBoolean(nil, src)
		})
	})
}

func FuzzDecodeInt32(f *testing.F) {
	enc := new(plain.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeInt32, nil, []int32{0}, []int32{1, -1}, []int32{0, math.MaxInt32, math.MinInt32})...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]int32, error) {
			return enc.DecodeInt32(nil, src)
		})
	})
}

func FuzzDecodeInt64(f *testing.F) {
	enc := new(plain.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeInt64, nil, []int64{0}, []int64{1, -1}, []int64{math.MaxInt64, math.MinInt64})...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]int64, error) {
			return enc.DecodeInt64(nil, src)
		})
	})
}

func FuzzDecodeInt96(f *testing.F) {
	enc := new(plain.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeInt96,
		nil,
		[]deprecated.Int96{{}},
		[]deprecated.Int96{{1, 2, 3}},
		[]deprecated.Int96{{0, 0, 0}, {math.MaxUint32, 1, 2}},
	)...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]deprecated.Int96, error) {
			return enc.DecodeInt96(nil, src)
		})
	})
}

func FuzzDecodeFloat(f *testing.F) {
	enc := new(plain.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeFloat, nil, []float32{0}, []float32{1, -1}, []float32{float32(math.NaN()), float32(math.Inf(1))})...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]float32, error) {
			return enc.DecodeFloat(nil, src)
		})
	})
}

func FuzzDecodeDouble(f *testing.F) {
	enc := new(plain.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeDouble, nil, []float64{0}, []float64{1, -1}, []float64{math.NaN(), math.Inf(-1)})...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]float64, error) {
			return enc.DecodeDouble(nil, src)
		})
	})
}

func FuzzDecodeByteArray(f *testing.F) {
	enc := new(plain.Encoding)
	one := plain.ByteArray([]byte("ab"))
	many := plain.AppendByteArray(plain.AppendByteArray(plain.AppendByteArray(nil, []byte("A")), nil), []byte("BB"))
	fuzz.AddSeeds(f, withTrunc(one, many)...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckByteArray(t, src, func(src []byte) ([]byte, []uint32, error) {
			return enc.DecodeByteArray(nil, src, nil)
		})
	})
}

func FuzzDecodeFixedLenByteArray(f *testing.F) {
	addFixedLenSeeds(f, []byte{1, 2, 3, 4, 5, 6, 7, 8})
	enc := new(plain.Encoding)
	f.Fuzz(func(t *testing.T, src []byte, size int) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]byte, error) {
			return enc.DecodeFixedLenByteArray(nil, src, size)
		})
	})
}

func FuzzDecodeDictionaryInt32(f *testing.F) {
	enc := new(plain.DictionaryEncoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeInt32, nil, []int32{0}, []int32{1, 2, 3}, []int32{0, 0, 4})...)
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]int32, error) {
			return enc.DecodeInt32(nil, src)
		})
	})
}

func addFixedLenSeeds(f *testing.F, src []byte) {
	f.Helper()
	for _, size := range []int{0, -1, 1, 2, 3, 4, 8, 16, encoding.MaxFixedLenByteArraySize, encoding.MaxFixedLenByteArraySize + 1} {
		f.Add([]byte(nil), size)
		f.Add([]byte{}, size)
		f.Add(append([]byte(nil), src...), size)
		if size > 0 && size < len(src) {
			f.Add(append([]byte(nil), src[:size]...), size)
			f.Add(append([]byte(nil), src[:size-1]...), size)
		}
	}
}

func encoded[T any](f *testing.F, encode func([]byte, []T) ([]byte, error), values ...[]T) [][]byte {
	f.Helper()
	var out [][]byte
	for _, v := range values {
		b, err := encode(nil, v)
		if err != nil {
			f.Fatal(err)
		}
		out = append(out, withTrunc(b)...)
	}
	return out
}

func encodedBytes(f *testing.F, encode func([]byte) ([]byte, error), values ...[]byte) [][]byte {
	f.Helper()
	var out [][]byte
	for _, v := range values {
		b, err := encode(v)
		if err != nil {
			f.Fatal(err)
		}
		out = append(out, withTrunc(b)...)
	}
	return out
}

func withTrunc(in ...[]byte) [][]byte {
	var out [][]byte
	for _, b := range in {
		out = append(out, b)
		out = append(out, fuzz.Truncations(b)...)
	}
	return out
}
