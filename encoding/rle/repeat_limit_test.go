package rle

import (
	"bytes"
	"testing"

	"github.com/parquet-go/bitpack/unsafecast"
)

// TestDecodeAppendsIntoShortDestination proves the exported decoders keep
// main's append behavior. A short reused buffer, a zero-length buffer with
// spare capacity, and a nil buffer all return the full valid run.
func TestDecodeAppendsIntoShortDestination(t *testing.T) {
	const n = 100
	for _, op := range []appendOp{levelsAppend(), booleanAppend(), dictAppend()} {
		t.Run(op.name, func(t *testing.T) {
			payload := op.encoded(t, n)
			full := op.must(t, func() ([]byte, error) { return op.decode(nil, nil, payload) })
			if op.count(full) != n && op.name != "boolean" {
				t.Fatalf("unbounded len = %d, want %d values", op.count(full), n)
			}

			short := op.must(t, func() ([]byte, error) { return op.decodeCap(10, 10, payload) })
			spare := op.must(t, func() ([]byte, error) { return op.decodeCap(0, 10, payload) })
			if !bytes.Equal(full, short) {
				t.Fatalf("len-10 dst = %d bytes, unbounded = %d", len(short), len(full))
			}
			if !bytes.Equal(full, spare) {
				t.Fatalf("cap-10 dst = %d bytes, unbounded = %d", len(spare), len(full))
			}

			run := op.run(n)
			fullRun := op.must(t, func() ([]byte, error) { return op.decode(nil, nil, run) })
			again := op.must(t, func() ([]byte, error) { return op.decodeCap(10, 10, run) })
			if !bytes.Equal(fullRun, again) {
				t.Fatalf("repeated run into len-10 dst = %d bytes, nil dst = %d", len(again), len(fullRun))
			}
		})
	}
}

type appendOp struct {
	name string
	kind int // 0 levels, 1 boolean, 2 dictionary
}

func levelsAppend() appendOp { return appendOp{name: "levels", kind: 0} }

func booleanAppend() appendOp { return appendOp{name: "boolean", kind: 1} }

func dictAppend() appendOp { return appendOp{name: "dictionary", kind: 2} }

func (op appendOp) encoded(t *testing.T, n int) []byte {
	t.Helper()
	switch op.kind {
	case 1:
		raw := make([]byte, (n+7)/8)
		for i := range n {
			raw[i/8] |= 1 << uint(i%8)
		}
		got, err := (&Encoding{BitWidth: 1}).EncodeBoolean(nil, raw)
		if err != nil {
			t.Fatal(err)
		}
		return got
	case 2:
		vals := make([]int32, n)
		for i := range vals {
			vals[i] = 1
		}
		got, err := (&DictionaryEncoding{}).EncodeInt32(nil, vals)
		if err != nil {
			t.Fatal(err)
		}
		return got
	default:
		got, err := (&Encoding{BitWidth: 8}).EncodeLevels(nil, bytes.Repeat([]byte{1}, n))
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
}

func (op appendOp) run(n int) []byte {
	body := append(rleHead(uint64(n)), 1)
	switch op.kind {
	case 1:
		return booleanPageOf(body)
	case 2:
		return append([]byte{8}, body...)
	default:
		return body
	}
}

func (op appendOp) decodeCap(n, c int, src []byte) ([]byte, error) {
	if c < n {
		c = n
	}
	switch op.kind {
	case 2:
		dst := make([]int32, n, c)
		return op.decode(nil, dst, src)
	case 1:
		dst := make([]byte, n, c)
		return op.decode(dst, nil, src)
	default:
		dst := make([]byte, n, c)
		return op.decode(dst, nil, src)
	}
}

func (op appendOp) decode(b []byte, i []int32, src []byte) ([]byte, error) {
	switch op.kind {
	case 1:
		return (&Encoding{BitWidth: 1}).DecodeBoolean(b, src)
	case 2:
		vals, err := (&DictionaryEncoding{}).DecodeInt32(i, src)
		if len(vals) == 0 {
			return nil, err
		}
		return unsafecast.Slice[byte](vals), err
	default:
		return (&Encoding{BitWidth: 8}).DecodeLevels(b, src)
	}
}

func (op appendOp) must(t *testing.T, decode func() ([]byte, error)) []byte {
	t.Helper()
	got, err := decode()
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func (op appendOp) count(buf []byte) int {
	if op.kind == 2 {
		return len(buf) / 4
	}
	if op.kind == 1 {
		return len(buf) * 8
	}
	return len(buf)
}
