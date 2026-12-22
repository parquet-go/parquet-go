package delta

import (
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/bits"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/internal/fuzz"
)

func TestBinaryPackedDecodeCount(t *testing.T) {
	enc := new(BinaryPackedEncoding)

	t.Run("int32", func(t *testing.T) {
		testBinaryPackedInt32(t, enc)
	})
	t.Run("int64", func(t *testing.T) {
		testBinaryPackedInt64(t, enc)
	})
}

func testBinaryPackedInt32(t *testing.T, enc *BinaryPackedEncoding) {
	t.Helper()

	zero := binaryPackedHeader(128, 4, 0, 0)
	one := binaryPackedHeader(128, 4, 1, 42)
	oneTrailing := append(append([]byte{}, one...), 0xFF, 0xFF)
	exact := append(binaryPackedHeader(128, 4, 129, 7), 0, 0, 0, 0, 0)
	short := append(binaryPackedHeader(128, 4, 129, 7), 0, 0, 0, 0)
	wideBlock := append(binaryPackedHeader(65536, 1, 65537, 3), 0, 0)
	beyond := binaryPackedHeader(128, 4, 100000, 0)
	wideBlockShort := binaryPackedHeader(65536, 1, 1000000, 0)

	many := make([]int32, 200)
	for i := range many {
		many[i] = int32(i)
	}
	manySrc, err := enc.EncodeInt32(nil, many)
	if err != nil {
		t.Fatal(err)
	}
	oneSrc, err := enc.EncodeInt32(nil, []int32{42})
	if err != nil {
		t.Fatal(err)
	}
	zeroSrc, err := enc.EncodeInt32(nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	dirty := []int32{9, 8, 7, 6}

	tests := []struct {
		name    string
		src     []byte
		dst     []int32
		want    []int32
		wantErr string
	}{
		{name: "zero values", src: zero, want: []int32{}},
		{name: "zero values empty slice", src: []byte{}, wantErr: "unexpected EOF"},
		{name: "zero values from encoder", src: zeroSrc, want: []int32{}},
		{name: "zero values dirty destination", src: zero, dst: dirty, want: []int32{}},
		{name: "zero values trailing bytes", src: append(append([]byte{}, zero...), 1, 2, 3), want: []int32{}},
		{name: "one value", src: one, want: []int32{42}},
		{name: "one value from encoder", src: oneSrc, want: []int32{42}},
		{name: "one value dirty destination", src: one, dst: dirty, want: []int32{42}},
		{name: "one value trailing bytes", src: oneTrailing, want: []int32{42}},
		{name: "many values", src: manySrc, want: many},
		{name: "many values dirty destination", src: manySrc, dst: dirty, want: many},
		{name: "exact minimum bit width zero", src: exact, want: repeatInt32(7, 129)},
		{name: "wide block exact minimum", src: wideBlock, want: repeatInt32(3, 65537)},
		{name: "one byte short of minimum", src: short, wantErr: "129 missing values"},
		{name: "count beyond input", src: beyond, dst: dirty, wantErr: "100000 missing values"},
		{name: "wide block count beyond input", src: wideBlockShort, wantErr: "1000000 missing values"},
		{name: "empty input", src: nil, dst: dirty, wantErr: "unexpected EOF"},
		{name: "invalid block size", src: binaryPackedHeader(100, 4, 10, 0), wantErr: "block size"},
		{name: "zero mini blocks", src: binaryPackedHeader(128, 0, 10, 0), wantErr: "mini block"},
		{name: "zero mini block size", src: binaryPackedHeader(128, 129, 1, 42), wantErr: "mini block"},
		{name: "mini block size not multiple of 32", src: binaryPackedHeader(128, 8, 1, 42), wantErr: "mini block"},
		{name: "uneven mini blocks", src: binaryPackedHeader(1152, 35, 1, 42), wantErr: "mini block"},
		{name: "uneven mini blocks payload", src: append(binaryPackedHeader(1152, 35, 1121, 7), make([]byte, 36)...), wantErr: "mini block"},
		{name: "non-power-of-two mini blocks", src: append(binaryPackedHeader(1152, 36, 1153, 7), make([]byte, 37)...), want: repeatInt32(7, 1153)},
		{name: "first value out of range", src: binaryPackedHeader(128, 4, 1, math.MaxInt32+1), dst: dirty, wantErr: "out of range"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := enc.DecodeInt32(test.dst, test.src)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("DecodeInt32 err = %v, want %q", err, test.wantErr)
				}
				if strings.Contains(test.wantErr, "missing values") && !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("DecodeInt32 err = %v, want a wrap of %v", err, io.ErrUnexpectedEOF)
				}
				if len(got) != 0 {
					t.Fatalf("DecodeInt32 len = %d, want 0", len(got))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, test.want) {
				t.Fatalf("DecodeInt32 = %v, want %v", got, test.want)
			}
		})
	}

	t.Run("sentinel", func(t *testing.T) {
		fuzz.CheckSlice(t, exact, func(src []byte) ([]int32, error) {
			return enc.DecodeInt32(nil, src)
		})
		fuzz.CheckSlice(t, short, func(src []byte) ([]int32, error) {
			return enc.DecodeInt32(dirty, src)
		})
		fuzz.CheckSlice(t, beyond, func(src []byte) ([]int32, error) {
			return enc.DecodeInt32(nil, src)
		})
	})
}

func testBinaryPackedInt64(t *testing.T, enc *BinaryPackedEncoding) {
	t.Helper()

	zero := binaryPackedHeader(128, 4, 0, 0)
	one := binaryPackedHeader(128, 4, 1, 42)
	exact := append(binaryPackedHeader(128, 4, 129, 7), 0, 0, 0, 0, 0)
	short := append(binaryPackedHeader(128, 4, 129, 7), 0, 0, 0, 0)
	beyond := binaryPackedHeader(128, 4, 100000, 0)
	dirty := []int64{9, 8, 7}

	many := make([]int64, 180)
	for i := range many {
		many[i] = int64(i) * 10
	}
	manySrc, err := enc.EncodeInt64(nil, many)
	if err != nil {
		t.Fatal(err)
	}

	if got, err := enc.DecodeInt64(nil, zero); err != nil || len(got) != 0 {
		t.Fatalf("zero values: got %v, %v", got, err)
	}
	if got, err := enc.DecodeInt64(dirty, zero); err != nil || len(got) != 0 {
		t.Fatalf("zero values dirty destination: got %v, %v", got, err)
	}
	got, err := enc.DecodeInt64(dirty, one)
	if err != nil || !slices.Equal(got, []int64{42}) {
		t.Fatalf("one value: got %v, %v", got, err)
	}
	got, err = enc.DecodeInt64(nil, append(append([]byte{}, one...), 1, 2))
	if err != nil || !slices.Equal(got, []int64{42}) {
		t.Fatalf("one value trailing bytes: got %v, %v", got, err)
	}
	got, err = enc.DecodeInt64(dirty, manySrc)
	if err != nil || !slices.Equal(got, many) {
		t.Fatalf("many values: got %v, %v", got, err)
	}
	got, err = enc.DecodeInt64(nil, exact)
	if err != nil || !slices.Equal(got, repeatInt64(7, 129)) {
		t.Fatalf("exact minimum: got len %d, %v", len(got), err)
	}
	got, err = enc.DecodeInt64(dirty, short)
	if err == nil || !errors.Is(err, io.ErrUnexpectedEOF) || len(got) != 0 {
		t.Fatalf("short input: got len %d, %v", len(got), err)
	}
	got, err = enc.DecodeInt64(nil, beyond)
	if err == nil || !errors.Is(err, io.ErrUnexpectedEOF) || len(got) != 0 {
		t.Fatalf("count beyond input: got len %d, %v", len(got), err)
	}
	if _, err := enc.DecodeInt64(nil, nil); err == nil {
		t.Fatal("empty input: want error")
	}
	if got, err := enc.DecodeInt64(dirty, binaryPackedHeader(128, 129, 1, 42)); err == nil || len(got) != 0 {
		t.Fatalf("zero mini block size: got len %d, %v", len(got), err)
	}
	if got, err := enc.DecodeInt64(dirty, binaryPackedHeader(128, 8, 1, 42)); err == nil || len(got) != 0 {
		t.Fatalf("mini block size not multiple of 32: got len %d, %v", len(got), err)
	}
	if got, err := enc.DecodeInt64(dirty, append(binaryPackedHeader(1152, 35, 1121, 7), make([]byte, 36)...)); err == nil || len(got) != 0 {
		t.Fatalf("uneven mini blocks: got len %d, %v", len(got), err)
	}
	if got, err := enc.DecodeInt64(nil, append(binaryPackedHeader(1152, 36, 1153, 7), make([]byte, 37)...)); err != nil || !slices.Equal(got, repeatInt64(7, 1153)) {
		t.Fatalf("non-power-of-two mini blocks: got len %d, %v", len(got), err)
	}
}

func TestBinaryPackedHeaderRejectsWideCounts(t *testing.T) {
	enc := new(BinaryPackedEncoding)
	for _, total := range []uint64{
		uint64(math.MaxInt32) + 1,
		1 << 32,
		math.MaxUint32,
		math.MaxUint64,
	} {
		src := binaryPackedHeader(128, 4, total, 0)
		got, err := enc.DecodeInt32(nil, src)
		if err == nil || !strings.Contains(err.Error(), "too many values") || len(got) != 0 {
			t.Fatalf("int32 total %d: got len %d, %v", total, len(got), err)
		}
		got64, err := enc.DecodeInt64(nil, src)
		if err == nil || !strings.Contains(err.Error(), "too many values") || len(got64) != 0 {
			t.Fatalf("int64 total %d: got len %d, %v", total, len(got64), err)
		}
	}
}

func TestOutputBytesFit(t *testing.T) {
	if !outputBytesFit(0, 0, 4) || !outputBytesFit(0, 1, 4) {
		t.Fatal("small counts must fit")
	}
	if !outputBytesFit(0, math.MaxInt/4, 4) {
		t.Fatal("MaxInt/4 int32 values must fit")
	}
	if outputBytesFit(0, math.MaxInt/4+1, 4) {
		t.Fatal("MaxInt/4+1 int32 values must not fit")
	}
	if !outputBytesFit(0, math.MaxInt/8, 8) {
		t.Fatal("MaxInt/8 int64 values must fit")
	}
	if outputBytesFit(0, math.MaxInt/8+1, 8) {
		t.Fatal("MaxInt/8+1 int64 values must not fit")
	}
	if outputBytesFit(math.MaxInt, 1, 4) || outputBytesFit(-1, 1, 4) || outputBytesFit(0, 1, 0) {
		t.Fatal("full or invalid lengths must not fit")
	}
	if outputBytesFit(0, -1, 4) {
		t.Fatal("negative count must not fit")
	}
}

func TestBinaryPackedOutputOverflow(t *testing.T) {
	if bits.UintSize != 32 {
		t.Skip("output length overflows int only on 32-bit platforms")
	}
	enc := new(BinaryPackedEncoding)
	count := math.MaxInt/4 + 1
	src := binaryPackedHeader(128, 4, uint64(count), 0)
	got, err := enc.DecodeInt32([]int32{1}, src)
	if err == nil || !strings.Contains(err.Error(), "too many values") || len(got) != 0 {
		t.Fatalf("int32: got len %d, %v", len(got), err)
	}
	count = math.MaxInt/8 + 1
	src = binaryPackedHeader(128, 4, uint64(count), 0)
	got64, err := enc.DecodeInt64([]int64{1}, src)
	if err == nil || !strings.Contains(err.Error(), "too many values") || len(got64) != 0 {
		t.Fatalf("int64: got len %d, %v", len(got64), err)
	}
}

func TestBinaryPackedPayloadFits(t *testing.T) {
	if !binaryPackedPayloadFits(0, 128, 4, 0) || !binaryPackedPayloadFits(1, 128, 4, 0) {
		t.Fatal("zero and one value do not need a block")
	}
	if !binaryPackedPayloadFits(129, 128, 4, 5) {
		t.Fatal("one bit-width-zero block is 5 bytes")
	}
	if binaryPackedPayloadFits(129, 128, 4, 4) {
		t.Fatal("4 bytes cannot hold one block")
	}
	if !binaryPackedPayloadFits(65537, 65536, 1, 2) {
		t.Fatal("one wide block is 2 bytes")
	}
	if binaryPackedPayloadFits(65537, 65536, 1, 1) {
		t.Fatal("1 byte cannot hold a wide block")
	}
	if binaryPackedPayloadFits(100000, 128, 4, 0) {
		t.Fatal("empty payload cannot hold 100000 values")
	}
	if binaryPackedPayloadFits(10, 0, 4, 100) || binaryPackedPayloadFits(10, 128, -1, 100) {
		t.Fatal("invalid block shape must not fit")
	}
}

func binaryPackedHeader(blockSize, numMiniBlocks, totalValues uint64, first int64) []byte {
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

func repeatInt32(v int32, n int) []int32 {
	out := make([]int32, n)
	for i := range out {
		out[i] = v
	}
	return out
}

func repeatInt64(v int64, n int) []int64 {
	out := make([]int64, n)
	for i := range out {
		out[i] = v
	}
	return out
}
