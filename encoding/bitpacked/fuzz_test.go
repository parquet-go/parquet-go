package bitpacked_test

import (
	"testing"

	"github.com/parquet-go/parquet-go/encoding/bitpacked"
	"github.com/parquet-go/parquet-go/encoding/internal/fuzz"
)

func FuzzDecodeLevels(f *testing.F) {
	f.Add([]byte(nil), 0)
	f.Add([]byte{}, 1)
	f.Add([]byte{0x00}, 1)
	f.Add([]byte{0xff}, 8)
	f.Add([]byte{0x01, 0x02}, 3)
	f.Add([]byte{0x01, 0x02, 0x03}, 16)
	for _, bw := range []int{0, 1, 3, 7, 8} {
		enc := &bitpacked.Encoding{BitWidth: bw}
		for _, vals := range [][]byte{nil, {0}, {1}, {0, 1, 2, 3, 4, 5, 6, 7}} {
			b, err := enc.EncodeLevels(nil, vals)
			if err != nil {
				continue
			}
			f.Add(b, bw)
			for _, p := range fuzz.Truncations(b) {
				f.Add(p, bw)
			}
		}
	}
	f.Fuzz(func(t *testing.T, src []byte, bitWidth int) {
		enc := &bitpacked.Encoding{BitWidth: bitWidth}
		fuzz.CheckSlice(t, src, func(src []byte) ([]byte, error) {
			return enc.DecodeLevels(nil, src)
		})
	})
}
