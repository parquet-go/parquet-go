package plain_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/encoding/internal/fuzz"
	"github.com/parquet-go/parquet-go/encoding/plain"
)

func TestDecodeFixedLenByteArraySize(t *testing.T) {
	enc := new(plain.Encoding)
	dirty := []byte{9, 8, 7, 6, 5}

	t.Run("reject", func(t *testing.T) {
		for _, size := range []int{0, -1, encoding.MaxFixedLenByteArraySize + 1} {
			for _, src := range [][]byte{nil, {}, {1}, {1, 2, 3, 4}} {
				got, err := enc.DecodeFixedLenByteArray(dirty, src, size)
				if !errors.Is(err, encoding.ErrInvalidArgument) {
					t.Fatalf("size %d src %x: err = %v", size, src, err)
				}
				if !bytes.Equal(got, dirty) {
					t.Fatalf("size %d src %x: destination = %x, want %x", size, src, got, dirty)
				}
			}
		}
		got, err := enc.DecodeFixedLenByteArray(dirty, []byte{1, 2, 3}, 2)
		if err == nil || !bytes.Equal(got, dirty) {
			t.Fatalf("non-multiple: got %x, %v", got, err)
		}
	})

	t.Run("accept", func(t *testing.T) {
		tests := []struct {
			name string
			src  []byte
			dst  []byte
			size int
			want []byte
		}{
			{name: "zero values", src: nil, dst: dirty, size: 1, want: []byte{}},
			{name: "zero values empty slice", src: []byte{}, dst: dirty, size: 4, want: []byte{}},
			{name: "one value", src: []byte{1, 2}, dst: nil, size: 2, want: []byte{1, 2}},
			{name: "one value dirty destination", src: []byte{1, 2}, dst: dirty, size: 2, want: []byte{1, 2}},
			{name: "many values", src: []byte{1, 2, 3, 4, 5, 6}, dst: dirty, size: 3, want: []byte{1, 2, 3, 4, 5, 6}},
			{name: "size one", src: []byte{7}, size: 1, want: []byte{7}},
			{name: "max size empty", src: []byte{}, dst: dirty, size: encoding.MaxFixedLenByteArraySize, want: []byte{}},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				got, err := enc.DecodeFixedLenByteArray(test.dst, test.src, test.size)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, test.want) {
					t.Fatalf("got %x, want %x", got, test.want)
				}
			})
		}
	})

	t.Run("sentinel", func(t *testing.T) {
		fuzz.CheckSlice(t, []byte{1, 2, 3, 4}, func(src []byte) ([]byte, error) {
			return enc.DecodeFixedLenByteArray(dirty, src, 2)
		})
		fuzz.CheckSlice(t, []byte{1, 2, 3}, func(src []byte) ([]byte, error) {
			return enc.DecodeFixedLenByteArray(dirty, src, 2)
		})
		fuzz.CheckSlice(t, []byte{1, 2, 3, 4}, func(src []byte) ([]byte, error) {
			return enc.DecodeFixedLenByteArray(dirty, src, 0)
		})
	})
}
