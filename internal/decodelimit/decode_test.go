package decodelimit

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/format"
)

type unboundedCodec struct{}

func (unboundedCodec) String() string { return "UNBOUNDED" }
func (unboundedCodec) CompressionCodec() format.CompressionCodec {
	return format.Uncompressed
}
func (unboundedCodec) Encode(dst, src []byte) ([]byte, error) {
	return append(dst[:0], src...), nil
}
func (unboundedCodec) Decode(dst, src []byte) ([]byte, error) {
	return append(dst[:0], src...), nil
}

type registeredCodec struct {
	unboundedCodec
	limited int
}

func (c *registeredCodec) decodeLimit(dst, src []byte, maxDecodedSize int) ([]byte, error) {
	c.limited++
	if len(src) > maxDecodedSize {
		return nil, fmt.Errorf("decoded length %d exceeds limit of %d bytes", len(src), maxDecodedSize)
	}
	return append(dst[:0], src...), nil
}

func TestDecodeFallsBackForUnregisteredCodec(t *testing.T) {
	plain := []byte("fallback codec")
	got, err := Decode(unboundedCodec{}, nil, plain, len(plain))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatal("decoded payload differs from the original")
	}
	if _, err := Decode(unboundedCodec{}, nil, plain, len(plain)-1); err == nil {
		t.Fatal("expected fallback decode to reject output larger than the limit")
	}
}

func TestDecodeUsesRegisteredLimiter(t *testing.T) {
	codec := new(registeredCodec)
	Register(codec, func(c compress.Codec, dst, src []byte, maxDecodedSize int) ([]byte, error) {
		return c.(*registeredCodec).decodeLimit(dst, src, maxDecodedSize)
	})

	plain := []byte("registered codec")
	got, err := Decode(codec, nil, plain, len(plain))
	if err != nil {
		t.Fatal(err)
	}
	if codec.limited != 1 {
		t.Fatalf("decodeLimit called %d times, want 1", codec.limited)
	}
	if !bytes.Equal(got, plain) {
		t.Fatal("decoded payload differs from the original")
	}

	if _, err := Decode(codec, nil, plain, len(plain)-1); err == nil {
		t.Fatal("expected registered limiter to reject oversized output")
	}
	if codec.limited != 2 {
		t.Fatalf("decodeLimit called %d times, want 2", codec.limited)
	}
}

func TestDecodeNegativeLimitUsesDecode(t *testing.T) {
	plain := []byte("negative limit")
	got, err := Decode(unboundedCodec{}, nil, plain, -1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatal("decoded payload differs from the original")
	}
}
