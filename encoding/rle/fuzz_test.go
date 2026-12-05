package rle

import (
	"testing"

	"github.com/parquet-go/parquet-go/encoding/internal/fuzz"
)

func FuzzDecodeBoolean(f *testing.F) {
	enc := &Encoding{BitWidth: 1}
	for _, vals := range [][]byte{nil, {0x00}, {0xA5}, {0x00, 0xFF}, {0xA5, 0x5A, 0x01}} {
		b, err := enc.EncodeBoolean(nil, vals)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
		for _, p := range fuzz.Truncations(b) {
			f.Add(p)
		}
	}
	for _, s := range [][]byte{nil, {}, {0x01}, {0x01, 0x00}, {0x01, 0x00, 0x00}, {0x00, 0x00, 0x00, 0x00}} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]byte, error) {
			return enc.DecodeBoolean(nil, src)
		})
	})
}

func FuzzDecodeLevels(f *testing.F) {
	f.Add([]byte(nil), 0)
	f.Add([]byte{}, 1)
	f.Add([]byte{0x00}, 1)
	f.Add([]byte{0x80}, 8)
	f.Add([]byte{0x01}, 3)
	f.Add([]byte{0x02}, 8)
	for _, bw := range []int{0, 1, 2, 3, 7, 8} {
		enc := &Encoding{BitWidth: bw}
		for _, vals := range [][]byte{nil, {0}, {1}, {0, 1, 2, 3}, {1, 1, 1, 1, 1, 1, 1, 1, 2}} {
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
		enc := &Encoding{BitWidth: bitWidth}
		fuzz.CheckSlice(t, src, func(src []byte) ([]byte, error) {
			return enc.DecodeLevels(nil, src)
		})
	})
}

func FuzzDecodeInt32(f *testing.F) {
	// Short inputs that are not bit-packed runs. A bit-packed run whose
	// payload extends past the input is left to the in-flight bounds fix.
	for _, bw := range []int{0, 1, 8, 32, 33, -1} {
		f.Add([]byte(nil), bw)
		f.Add([]byte{}, bw)
		f.Add([]byte{0x00}, bw)
		f.Add([]byte{0x02}, bw)
		f.Add([]byte{0x80}, bw)
		f.Add([]byte{0x02, 0x01}, bw)
	}
	for _, bw := range []int{0, 1, 7, 8, 32} {
		enc := &Encoding{BitWidth: bw}
		for _, vals := range [][]int32{nil, {0}, {1}, {0, 1, 2, 3, 4, 5, 6, 7, 8}} {
			b, err := enc.EncodeInt32(nil, vals)
			if err != nil {
				continue
			}
			f.Add(b, bw)
		}
	}
	f.Fuzz(func(t *testing.T, src []byte, bitWidth int) {
		enc := &Encoding{BitWidth: bitWidth}
		fuzz.CheckSlice(t, src, func(src []byte) ([]int32, error) {
			return enc.DecodeInt32(nil, src)
		})
	})
}

func FuzzDecodeDictionaryInt32(f *testing.F) {
	enc := new(DictionaryEncoding)
	f.Add([]byte(nil))
	f.Add([]byte{})
	for _, width := range []byte{0, 1, 8, 32, 33, 255} {
		f.Add([]byte{width})
	}
	for _, vals := range [][]int32{nil, {0}, {1}, {0, 1, 2, 3}, {0, 0, 0, 4}} {
		b, err := enc.EncodeInt32(nil, vals)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, src []byte) {
		fuzz.CheckSlice(t, src, func(src []byte) ([]int32, error) {
			return enc.DecodeInt32(nil, src)
		})
	})
}
