package alp_test

import (
	"math"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/alp"
	"github.com/parquet-go/parquet-go/encoding/internal/fuzz"
)

func FuzzDecodeFloat(f *testing.F) {
	enc := new(alp.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeFloat,
		nil,
		[]float32{0},
		[]float32{1},
		[]float32{1, 2, 3, 4},
		[]float32{0.1, 0.2, -1.5, 10},
		[]float32{float32(math.NaN()), float32(math.Inf(1)), 0},
	)...)
	f.Add([]byte{0, 0, 10, 0, 0, 0, 0})
	f.Add([]byte{0, 0, 10, 0, 0, 0})
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]float32, error) {
			return enc.DecodeFloat(nil, src)
		})
	})
}

func FuzzDecodeDouble(f *testing.F) {
	enc := new(alp.Encoding)
	fuzz.AddSeeds(f, encoded(f, enc.EncodeDouble,
		nil,
		[]float64{0},
		[]float64{1},
		[]float64{1, 2, 3, 4},
		[]float64{0.1, 0.2, -1.5, 10},
		[]float64{math.NaN(), math.Inf(-1), 0},
	)...)
	f.Add([]byte{0, 0, 10, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]float64, error) {
			return enc.DecodeDouble(nil, src)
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
