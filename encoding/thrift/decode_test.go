package thrift_test

import (
	"bufio"
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
)

func TestDecodeEOF(t *testing.T) {
	p := thrift.CompactProtocol{}
	d := thrift.NewDecoder(p.NewReader(bytes.NewReader(nil)))
	v := struct{ Name string }{}

	if err := d.Decode(&v); err != io.EOF {
		t.Errorf("unexpected error returned: %v", err)
	}
}

func TestSkipUUIDField(t *testing.T) {
	// Compact protocol bytes for a flat struct:
	//   field 1 (I32) = 42
	//   field 5 (UUID) = 16 bytes
	//   field 6 (I32) = 99
	//   STOP
	data := []byte{
		0x15, // field 1, delta=1, type=I32(5)
		0x54, // zigzag(42) = 84
		0x4D, // field 5, delta=4, type=UUID(13)
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
		0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10,
		0x15,       // field 6, delta=1, type=I32(5)
		0xC6, 0x01, // zigzag(99) = 198
		0x00, // STOP
	}

	type S struct {
		A int32 `thrift:"1"`
		// field 5 (UUID) is NOT defined → must be skipped
		B int32 `thrift:"6"`
	}

	var result S
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, data, &result); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}

	if result.A != 42 {
		t.Errorf("A = %d, want 42", result.A)
	}
	if result.B != 99 {
		t.Errorf("B = %d, want 99 (stream corrupted by UUID skip)", result.B)
	}
}

func TestStreamingBytesRead(t *testing.T) {
	type record struct {
		Skip string  `thrift:"1"`
		V    int32   `thrift:"2"`
		S    string  `thrift:"3"`
		F    float64 `thrift:"4"`
	}
	v := record{"skip me", -1234, "hello", 1.5}
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			data := mustMarshal(t, p.proto, &v)
			// Count actual consumption even when a read or skip ends early.
			for n := len(data); n >= 0; n-- {
				for _, src := range []io.Reader{bytes.NewReader(data[:n]), bufio.NewReader(bytes.NewReader(data[:n]))} {
					var dst struct {
						V int32   `thrift:"2"`
						S string  `thrift:"3"`
						F float64 `thrift:"4"`
					}
					r := p.proto.NewReader(src)
					err := thrift.NewDecoder(r).Decode(&dst)
					if n == len(data) {
						if err != nil || dst.V != v.V || dst.S != v.S || dst.F != v.F {
							t.Fatalf("%T: decoded %+v, %v", src, dst, err)
						}
					} else if err == nil {
						t.Fatalf("%T: decoded truncated input of %d bytes", src, n)
					}
					rest, err := io.ReadAll(src)
					if err != nil {
						t.Fatal(err)
					}
					if got, want := r.BytesRead(), n-len(rest); got != want {
						t.Fatalf("%T with %d bytes: BytesRead() = %d, want %d", src, n, got, want)
					}
				}
			}
		})
	}
}

func TestReadMessageBytesRead(t *testing.T) {
	p := &thrift.BinaryProtocol{NonStrict: true}
	want := thrift.Message{Type: thrift.Call, Name: strings.Repeat("x", 9000), SeqID: 10}
	data := containerBytes(t, p, func(w thrift.Writer) error { return w.WriteMessage(want) })
	// Exercise both the known-length and chunked payload reads.
	for _, src := range []io.Reader{bytes.NewReader(data), bufio.NewReader(bytes.NewReader(data))} {
		r := p.NewReader(src)
		got, err := r.ReadMessage()
		if err != nil || got != want {
			t.Fatalf("%T: message did not round trip: %v", src, err)
		}
		if n := r.BytesRead(); n != len(data) {
			t.Errorf("%T: BytesRead() = %d, want %d", src, n, len(data))
		}
	}
}
