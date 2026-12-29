package decodelimit

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/compress"
)

type nopReader struct{ io.Reader }

func (*nopReader) Close() error { return nil }
func (r *nopReader) Reset(rr io.Reader) error {
	r.Reader = rr
	return nil
}

func TestDecodeLimitRejectsOversizedStream(t *testing.T) {
	plain := bytes.Repeat([]byte("bounded stream "), 64)
	var d Decoder
	newReader := func(r io.Reader) (compress.Reader, error) {
		return &nopReader{Reader: r}, nil
	}

	got, err := d.DecodeLimit(nil, plain, len(plain), newReader)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatal("decoded payload differs from the original")
	}

	if _, err := d.DecodeLimit(nil, plain, len(plain)-1, newReader); err == nil {
		t.Fatal("expected error when decoded output exceeds the limit")
	}

	got, err = d.DecodeLimit(nil, plain, -1, newReader)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatal("negative limit changed Decode behavior")
	}
}

func TestDecodeLimitExactSize(t *testing.T) {
	plain := []byte("exact")
	var d Decoder
	got, err := d.DecodeLimit(make([]byte, 0, 1), plain, len(plain), func(r io.Reader) (compress.Reader, error) {
		return &nopReader{Reader: r}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(plain) {
		t.Fatalf("got %q, want %q", got, plain)
	}
}

func TestDecodeRoundTrip(t *testing.T) {
	plain := []byte("hello decoder")
	var d Decoder
	got, err := d.Decode(nil, plain, func(r io.Reader) (compress.Reader, error) {
		return &nopReader{Reader: strings.NewReader(string(plain))}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatal("decoded payload differs from the original")
	}
}
