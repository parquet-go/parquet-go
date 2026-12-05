package rle_test

import (
	"testing"

	"github.com/parquet-go/parquet-go/encoding/rle"
)

func TestReuseLevels(t *testing.T) {
	e := &rle.Encoding{BitWidth: 1}
	big := make([]byte, 100)
	for i := range big {
		big[i] = 1
	}
	var buf, out []byte
	buf, _ = e.EncodeLevels(buf[:0], []byte{1})
	out, _ = e.DecodeLevels(out, buf)
	buf, _ = e.EncodeLevels(buf[:0], big)
	out, err := e.DecodeLevels(out, buf)
	if err != nil || len(out) != 100 {
		t.Fatalf("got %d levels, want 100 (err=%v)", len(out), err)
	}
}

func TestReuseInt32(t *testing.T) {
	e := &rle.Encoding{BitWidth: 3}
	big := make([]int32, 64)
	for i := range big {
		big[i] = 5
	}
	buf, _ := e.EncodeInt32(nil, big)
	out, err := e.DecodeInt32(make([]int32, 0, 8), buf)
	if err != nil || len(out) != 64 {
		t.Fatalf("got %d values, want 64", len(out))
	}
}
