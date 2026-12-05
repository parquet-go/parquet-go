package delta_test

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/delta"
	"github.com/parquet-go/parquet-go/encoding/fuzz"
	"github.com/parquet-go/parquet-go/encoding/test"
)

func FuzzDeltaBinaryPackedInt32(f *testing.F) {
	fuzz.EncodeInt32(f, new(delta.BinaryPackedEncoding))
}

func FuzzDeltaBinaryPackedInt64(f *testing.F) {
	fuzz.EncodeInt64(f, new(delta.BinaryPackedEncoding))
}

func FuzzDeltaLengthByteArray(f *testing.F) {
	fuzz.EncodeByteArray(f, new(delta.LengthByteArrayEncoding))
}

func FuzzDeltaByteArray(f *testing.F) {
	fuzz.EncodeByteArray(f, new(delta.ByteArrayEncoding))
}

const (
	encodeMinNumValues = 0
	encodeMaxNumValues = 200
)

func TestEncodeInt32(t *testing.T) {
	for bitWidth := uint(0); bitWidth <= 32; bitWidth++ {
		t.Run(fmt.Sprintf("bitWidth=%d", bitWidth), func(t *testing.T) {
			test.EncodeInt32(t,
				new(delta.BinaryPackedEncoding),
				encodeMinNumValues,
				encodeMaxNumValues,
				bitWidth,
			)
		})
	}
}

func TestEncodeInt64(t *testing.T) {
	for bitWidth := uint(0); bitWidth <= 64; bitWidth++ {
		t.Run(fmt.Sprintf("bitWidth=%d", bitWidth), func(t *testing.T) {
			test.EncodeInt64(t,
				new(delta.BinaryPackedEncoding),
				encodeMinNumValues,
				encodeMaxNumValues,
				bitWidth,
			)
		})
	}
}

func TestDecodeInt32ShortBufferDirtyCapacity(t *testing.T) {
	values := make([]int32, 200)
	r := rand.New(rand.NewSource(1))
	for i := range values {
		values[i] = r.Int31()
	}
	enc := new(delta.BinaryPackedEncoding)
	encoded, err := enc.EncodeInt32(nil, values)
	if err != nil {
		t.Fatal(err)
	}
	testShortBufferDirtyCapacity(t, encoded, func(src []byte) ([]int32, error) {
		return enc.DecodeInt32(nil, src)
	})
}

func TestDecodeInt64ShortBufferDirtyCapacity(t *testing.T) {
	values := make([]int64, 200)
	r := rand.New(rand.NewSource(1))
	for i := range values {
		values[i] = r.Int63()
	}
	enc := new(delta.BinaryPackedEncoding)
	encoded, err := enc.EncodeInt64(nil, values)
	if err != nil {
		t.Fatal(err)
	}
	testShortBufferDirtyCapacity(t, encoded, func(src []byte) ([]int64, error) {
		return enc.DecodeInt64(nil, src)
	})
}

func testShortBufferDirtyCapacity[T comparable](t *testing.T, encoded []byte, decode func([]byte) ([]T, error)) {
	const spare = 64
	for drop := 1; drop < len(encoded); drop++ {
		n := len(encoded) - drop
		clean := make([]byte, n, n+spare)
		copy(clean, encoded)
		dirty := slices.Repeat([]byte{0xFF}, n+spare)[:n]
		copy(dirty, encoded)

		want, wantErr := decode(clean)
		got, gotErr := decode(dirty)
		if (wantErr == nil) != (gotErr == nil) {
			t.Fatalf("drop=%d: errors differ: clean=%v dirty=%v", drop, wantErr, gotErr)
		}
		if !slices.Equal(want, got) {
			t.Fatalf("drop=%d: dirty capacity changed decoded values", drop)
		}
	}
}

func TestBinaryPackedTruncated(t *testing.T) {
	enc := new(delta.BinaryPackedEncoding)
	t.Run("int32", func(t *testing.T) {
		testBinaryPackedTruncated(t, enc.EncodeInt32, enc.DecodeInt32, func(r *rand.Rand) int32 { return r.Int31() })
	})
	t.Run("int64", func(t *testing.T) {
		testBinaryPackedTruncated(t, enc.EncodeInt64, enc.DecodeInt64, func(r *rand.Rand) int64 { return r.Int63() })
	})
}

func testBinaryPackedTruncated[T comparable](t *testing.T, encode func([]byte, []T) ([]byte, error), decode func([]T, []byte) ([]T, error), value func(*rand.Rand) T) {
	t.Helper()
	for _, count := range []int{3, 33, 65, 129, 161} {
		t.Run(fmt.Sprintf("values=%d", count), func(t *testing.T) {
			r := rand.New(rand.NewSource(1))
			values := make([]T, count)
			for i := range values {
				values[i] = value(r)
			}
			encoded, err := encode(nil, values)
			if err != nil {
				t.Fatal(err)
			}
			got, err := decode(nil, encoded[:len(encoded):len(encoded)])
			if err != nil || !slices.Equal(got, values) {
				t.Fatalf("valid stream: values=%v error=%v", got, err)
			}
			for drop := 1; drop <= 16; drop++ {
				if _, err := decode(nil, encoded[:len(encoded)-drop]); !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Errorf("drop=%d: expected unexpected EOF, got %v", drop, err)
				}
			}
		})
	}
	t.Run("bit widths", func(t *testing.T) {
		// Block size 128, four mini-blocks, two values, first value 0,
		// minimum delta 0, and four zero bit widths (no packed bytes).
		src := []byte{0x80, 0x01, 4, 2, 0, 0, 0, 0, 0, 0}
		for drop := 1; drop <= 4; drop++ {
			if _, err := decode(nil, src[:len(src)-drop]); !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Errorf("drop=%d: expected unexpected EOF, got %v", drop, err)
			}
		}
	})
}
