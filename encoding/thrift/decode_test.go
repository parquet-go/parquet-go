package thrift_test

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"maps"
	"strings"
	"testing"
	"testing/iotest"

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
			// Interrupt the skip after two payload bytes. A later EOF must not
			// mask the error returned by Discard.
			n := bytes.Index(data, []byte(v.Skip)) + 2
			src := bufio.NewReader(iotest.TimeoutReader(bytes.NewReader(data[:n])))
			r := p.proto.NewReader(src)
			err := thrift.NewDecoder(r).Decode(new(struct{}))
			if !errors.Is(err, iotest.ErrTimeout) || r.BytesRead() != n {
				t.Fatalf("interrupted skip: got %v after %d bytes, want timeout after %d", err, r.BytesRead(), n)
			}

			// Count actual consumption even when a read or skip ends early.
			for n := len(data); n >= 0; n-- {
				for _, src := range []io.Reader{
					bytes.NewReader(data[:n]), bufio.NewReader(bytes.NewReader(data[:n])),
					struct{ io.Reader }{bytes.NewReader(data[:n])},
				} {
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

	// End partway through the second chunk of the name.
	const short = 5000
	r := p.NewReader(bufio.NewReader(bytes.NewReader(data[:short])))
	if _, err := r.ReadMessage(); err != io.ErrUnexpectedEOF {
		t.Fatalf("truncated message: got %v, want unexpected EOF", err)
	}
	if n := r.BytesRead(); n != short {
		t.Errorf("truncated message: BytesRead() = %d, want %d", n, short)
	}
}

func TestCompactVarintBytesRead(t *testing.T) {
	p := &thrift.CompactProtocol{}
	for _, data := range [][]byte{
		{0x81}, {}, {2}, {0xc1, 1}, {0x81, 0}, // includes a non-minimal encoding
		{0x7f, 2}, {0xff, 0x7f, 2},
		{0x80, 0x80}, {0x80, 0x80, 1},
		binary.AppendVarint(nil, -1<<63),
		bytes.Repeat([]byte{0xff}, 10),
		append(bytes.Repeat([]byte{0x80}, 10), 2),
		append(bytes.Repeat([]byte{0xff}, 9), 2, 2), // overflow followed by 1
	} {
		ref := bytes.NewReader(data)
		want, wantErr := binary.ReadVarint(ref)
		n := len(data) - ref.Len()
		buffered := bufio.NewReader(bytes.NewReader(data))
		if _, err := buffered.Peek(len(data)); err != nil {
			t.Fatal(err)
		}
		for _, src := range []io.Reader{
			bytes.NewReader(data), bytes.NewBuffer(data), byteErrorReader{bytes.NewReader(data), io.EOF},
			buffered, bufio.NewReader(bytes.NewReader(data)),
			struct{ io.Reader }{bytes.NewReader(data)},
			iotest.DataErrReader(bytes.NewReader(data)),
		} {
			r := p.NewReader(src)
			if v, err := r.ReadInt64(); v != want || err != wantErr || r.BytesRead() != n {
				t.Fatalf("%T on %x: got (%d, %v) after %d bytes, want (%d, %v) after %d", src, data, v, err, r.BytesRead(), want, wantErr, n)
			}
			if src == buffered && wantErr == nil {
				if err := buffered.UnreadByte(); err != nil {
					t.Fatal(err)
				}
				if b, err := buffered.ReadByte(); err != nil || b != data[n-1] {
					t.Fatalf("last byte of %x: got %x, %v", data, b, err)
				}
			}
			if ref.Len() > 0 {
				if v, err := r.ReadInt64(); err != nil || v != 1 || r.BytesRead() != len(data) {
					t.Fatalf("%T after first varint: got (%d, %v) after %d bytes", src, v, err, r.BytesRead())
				}
			}
		}
	}

	for _, src := range []io.Reader{
		byteErrorReader{bytes.NewReader([]byte{0x81}), io.ErrClosedPipe},
		bufio.NewReader(io.MultiReader(bytes.NewReader([]byte{0x81}), iotest.ErrReader(io.ErrClosedPipe))),
	} {
		r := p.NewReader(src)
		if v, err := r.ReadInt64(); v != -1 || err != io.ErrClosedPipe || r.BytesRead() != 1 {
			t.Fatalf("%T: interrupted varint: got (%d, %v) after %d bytes", src, v, err, r.BytesRead())
		}
	}
}

func TestCompactVarintAllocations(t *testing.T) {
	// A valid ten-byte integer must not take the overflow path.
	data := binary.AppendVarint(nil, -1<<63)
	src := bytes.NewReader(data)
	r := new(thrift.CompactProtocol).NewReader(src)
	if n := testing.AllocsPerRun(100, func() {
		src.Reset(data)
		if v, err := r.ReadInt64(); err != nil || v != -1<<63 {
			t.Fatalf("got (%d, %v)", v, err)
		}
	}); n != 0 {
		t.Fatalf("ReadInt64 allocated %g times, want 0", n)
	}
}

// A ByteReader need not return a zero byte on error.
type byteErrorReader struct {
	*bytes.Reader
	err error
}

func (r byteErrorReader) ReadByte() (byte, error) {
	b, err := r.Reader.ReadByte()
	if err != nil {
		return 0xff, r.err
	}
	return b, nil
}

func TestSkipBinaryWithoutDiscard(t *testing.T) {
	// Forward just the Reader interface, without the optional Discard method.
	type reader = thrift.Reader
	for _, p := range protocols {
		data := mustMarshal(t, p.proto, &struct {
			Skip string `thrift:"1"`
			V    int32  `thrift:"2"`
		}{"hello", 42})
		for _, src := range []io.Reader{bytes.NewReader(data), bufio.NewReader(bytes.NewReader(data))} {
			r := struct{ reader }{p.proto.NewReader(src)}
			var dst struct {
				V int32 `thrift:"2"`
			}
			if err := thrift.NewDecoder(r).Decode(&dst); err != nil || dst.V != 42 {
				t.Errorf("%s %T: got %d, %v, want 42", p.name, src, dst.V, err)
			}
		}
	}
}

func TestDecodeCompactBoolMap(t *testing.T) {
	p := thrift.CompactProtocol{}
	want := map[bool]bool{true: false, false: true}
	// Each type nibble can be TRUE or BOOL. The entries still carry the values.
	for _, types := range []byte{0x11, 0x12, 0x21, 0x22} {
		data := []byte{2, types, 1, 2, 2, 1}
		for _, strict := range []bool{false, true} {
			d := thrift.NewDecoder(p.NewReaderFromBytes(data))
			d.SetStrict(strict)
			var got map[bool]bool
			if err := d.Decode(&got); err != nil {
				t.Errorf("types=%#x strict=%t: %v", types, strict, err)
			} else if !maps.Equal(got, want) {
				t.Errorf("types=%#x strict=%t: got %v, want %v", types, strict, got, want)
			}
		}
	}
}

func TestDecodeBinaryBoolMapMismatch(t *testing.T) {
	p := thrift.BinaryProtocol{}
	// Unlike Compact, Binary only uses type 2 for booleans.
	for _, data := range [][]byte{{1, 2, 0, 0, 0, 1, 1, 0}, {2, 1, 0, 0, 0, 1, 1, 0}} {
		d := thrift.NewDecoder(p.NewReaderFromBytes(data))
		d.SetStrict(true)
		var got map[bool]bool
		err := d.Decode(&got)
		if _, ok := err.(*thrift.TypeMismatch); !ok {
			t.Errorf("types=%x: got %v, %v; want type mismatch", data[:2], got, err)
		}
	}
}

type wrappedCompactReader struct{ thrift.BytesReader }

func (r wrappedCompactReader) Protocol() thrift.Protocol {
	return struct{ thrift.Protocol }{r.BytesReader.Protocol()}
}

func TestDecodeWrappedCompactBoolMap(t *testing.T) {
	p := thrift.CompactProtocol{}
	for _, strict := range []bool{false, true} {
		r := wrappedCompactReader{p.NewReaderFromBytes([]byte{1, 0x11, 2, 1})}
		d := thrift.NewDecoder(r)
		d.SetStrict(strict)
		var got map[bool]bool
		if err := d.Decode(&got); err != nil || !maps.Equal(got, map[bool]bool{false: true}) {
			t.Errorf("strict=%t: got %v, %v; want map[false:true]", strict, got, err)
		}
	}
}
