package rle

import (
	"bytes"
	"errors"
	"io"
	"math"
	"testing"

	"github.com/parquet-go/bitpack/unsafecast"
)

// A sized destination is the page's declared value count. DecodeLevels,
// dictionary-index RLE, and boolean RLE must not allocate or write a repeated
// run past that count. A nil destination stays unbounded.
func TestRepeatLimit(t *testing.T) {
	const large = 1 << 20
	for _, op := range repeatOps() {
		t.Run(op.name, func(t *testing.T) {
			for _, tc := range []struct {
				name string
				n    int
			}{
				{name: "zero", n: 0},
				{name: "one", n: 1},
				{name: "many", n: 24},
			} {
				t.Run(tc.name, func(t *testing.T) {
					payload := op.encoded(t, tc.n)
					full := op.must(t, func() ([]byte, error) { return op.decodeNil(payload) })
					if tc.n == 0 {
						if len(full) != 0 {
							t.Fatalf("len = %d, want 0", len(full))
						}
						return
					}
					sized := op.must(t, func() ([]byte, error) { return op.decodeSized(full, payload) })
					if !bytes.Equal(full, sized) {
						t.Fatalf("sized = %x, unbounded = %x", sized, full)
					}
				})
			}

			t.Run("empty src nil dst", func(t *testing.T) {
				got, err := op.decodeNil(nil)
				op.wantEmpty(t, got, err)
			})
			t.Run("empty src sized dst", func(t *testing.T) {
				got, err := op.decodeCap(4, 4, nil)
				op.wantEmpty(t, got, err)
			})
			t.Run("nil dst keeps the run", func(t *testing.T) {
				const n = 6
				got := op.must(t, func() ([]byte, error) { return op.decodeNil(op.run(n, 1)) })
				op.want(t, got, 1, n)
			})
			t.Run("exact", func(t *testing.T) {
				const n = 4
				got := op.must(t, func() ([]byte, error) { return op.decodeCap(n, n+8, op.run(n, 1)) })
				op.want(t, got, 1, n)
				op.wantCap(t, n, n+8, got)
			})
			t.Run("one over", func(t *testing.T) {
				const n = 4
				got := op.must(t, func() ([]byte, error) { return op.decodeCap(n, n+8, op.run(op.past(n), 1)) })
				op.want(t, got, 1, n)
				op.wantCap(t, n, n+8, got)
			})
			t.Run("spare cap is not a larger limit", func(t *testing.T) {
				const n = 4
				got := op.must(t, func() ([]byte, error) { return op.decodeCap(n, 64, op.run(op.past(n), 1)) })
				op.want(t, got, 1, n)
				op.wantCap(t, n, 64, got)
			})
			t.Run("zero-length cap", func(t *testing.T) {
				const n = 4
				got := op.must(t, func() ([]byte, error) { return op.decodeCap(0, n, op.run(10, 1)) })
				op.want(t, got, 1, n)
				op.wantCap(t, 0, n, got)
			})
			t.Run("non-empty dst shorter run", func(t *testing.T) {
				got := op.must(t, func() ([]byte, error) { return op.decodeCap(4, 4, op.run(2, 1)) })
				op.want(t, got, 1, 2)
			})
			t.Run("two runs fill the limit", func(t *testing.T) {
				const n = 4
				payload := op.wrap(append(op.runBody(2, 1), op.runBody(2, op.alt())...))
				got := op.must(t, func() ([]byte, error) { return op.decodeCap(n, n, payload) })
				op.wantPrefix(t, got, 1, 2)
				op.wantSuffix(t, got, op.alt(), 2, 2)
			})
			t.Run("second run is cut", func(t *testing.T) {
				const n = 4
				first, extra := 3, 3
				keep := 1
				if op.kind == repBoolean {
					// Four values occupy one byte, which holds eight bits.
					first, extra, keep = 6, 6, 2
				}
				payload := op.wrap(append(op.runBody(first, 1), op.runBody(extra, op.alt())...))
				got := op.must(t, func() ([]byte, error) { return op.decodeCap(n, n+8, payload) })
				if len(got) != op.nbytes(n) {
					t.Fatalf("len = %d, want %d", len(got), op.nbytes(n))
				}
				op.wantPrefix(t, got, 1, first)
				op.wantSuffix(t, got, op.alt(), keep, first)
			})
			t.Run("large", func(t *testing.T) {
				const n = 4
				got := op.must(t, func() ([]byte, error) { return op.decodeCap(n, n, op.run(large, 1)) })
				op.want(t, got, 1, n)
				op.wantCap(t, n, n, got)
			})
			t.Run("three large runs", func(t *testing.T) {
				const n = 4
				body := append(append(op.runBody(large, 1), op.runBody(large, 1)...), op.runBody(large, 1)...)
				got := op.must(t, func() ([]byte, error) { return op.decodeCap(n, n, op.wrap(body)) })
				op.want(t, got, 1, n)
				op.wantCap(t, n, n, got)
			})
			if op.width != 0 {
				t.Run("missing value byte", func(t *testing.T) {
					_, err := op.decodeCap(4, 4, op.wrap(rleHead(10)))
					if !errors.Is(err, io.ErrUnexpectedEOF) {
						t.Fatalf("err = %v, want %v", err, io.ErrUnexpectedEOF)
					}
				})
				t.Run("full then truncated", func(t *testing.T) {
					// The run that fills the destination is followed by a header
					// with no value byte. That is still a short input.
					fill := 4
					if op.kind == repBoolean {
						fill = 8
					}
					payload := op.wrap(append(op.runBody(fill, 1), rleHead(3)...))
					_, err := op.decodeCap(4, 4, payload)
					if !errors.Is(err, io.ErrUnexpectedEOF) {
						t.Fatalf("err = %v, want %v", err, io.ErrUnexpectedEOF)
					}
				})
			}
		})
	}
}

// TestRepeatLimitMaxInt32 feeds three math.MaxInt32 runs, 18 bytes at bit
// width 1, into a four-value destination. Expanding them would allocate
// several gigabytes per run.
func TestRepeatLimitMaxInt32(t *testing.T) {
	for _, op := range repeatOps() {
		t.Run(op.name, func(t *testing.T) {
			const n = 4
			one := op.runBody(int(math.MaxInt32), 1)
			payload := op.wrap(append(append(append([]byte{}, one...), one...), one...))
			if op.name == "levels/1" && len(payload) != 18 {
				t.Fatalf("three MaxInt32 level runs = %d bytes, want 18", len(payload))
			}
			got, err := op.decodeCap(n, n, payload)
			if err != nil {
				t.Fatal(err)
			}
			op.want(t, got, 1, n)
			op.wantCap(t, n, n, got)
		})
	}
}

type repeatKind int

const (
	repLevels repeatKind = iota
	repBoolean
	repInt32
	repDict
)

type repeatOp struct {
	name  string
	kind  repeatKind
	width int
}

func repeatOps() []repeatOp {
	return []repeatOp{
		{name: "levels/1", kind: repLevels, width: 1},
		{name: "levels/8", kind: repLevels, width: 8},
		{name: "levels/0", kind: repLevels, width: 0},
		{name: "boolean", kind: repBoolean, width: 1},
		{name: "int32/8", kind: repInt32, width: 8},
		{name: "int32/0", kind: repInt32, width: 0},
		{name: "dictionary/8", kind: repDict, width: 8},
		{name: "dictionary/1", kind: repDict, width: 1},
		{name: "dictionary/0", kind: repDict, width: 0},
	}
}

func (op repeatOp) run(count int, value byte) []byte {
	return op.wrap(op.runBody(count, value))
}

func (op repeatOp) wrap(body []byte) []byte {
	switch op.kind {
	case repBoolean:
		return booleanPageOf(body)
	case repDict:
		return append([]byte{byte(op.width)}, body...)
	default:
		return body
	}
}

// past is one value more than n, or one bit more than the bitmap byte that
// holds n boolean values. A boolean run of n+1 bits still fits in the byte
// the page sized for n values.
func (op repeatOp) past(n int) int {
	if op.kind == repBoolean {
		return ((n+7)/8)*8 + 1
	}
	return n + 1
}

func (op repeatOp) alt() byte {
	if op.kind == repBoolean || op.width <= 1 {
		return 0
	}
	return 2
}

func (op repeatOp) runBody(count int, value byte) []byte {
	body := rleHead(uint64(count))
	if op.kind == repBoolean || op.width != 0 {
		b := value
		if op.kind == repBoolean || op.width == 1 {
			b = value & 1
		}
		body = append(body, b)
	}
	return body
}

func (op repeatOp) encoded(t *testing.T, n int) []byte {
	t.Helper()
	switch op.kind {
	case repBoolean:
		raw := make([]byte, (n+7)/8)
		for i := range n {
			raw[i/8] |= 1 << uint(i%8)
		}
		got, err := (&Encoding{BitWidth: 1}).EncodeBoolean(nil, raw)
		if err != nil {
			t.Fatal(err)
		}
		return got
	case repDict:
		got, err := (&DictionaryEncoding{}).EncodeInt32(nil, op.plain(n))
		if err != nil {
			t.Fatal(err)
		}
		return got
	case repInt32:
		got, err := (&Encoding{BitWidth: op.width}).EncodeInt32(nil, op.plain(n))
		if err != nil {
			t.Fatal(err)
		}
		return got
	default:
		raw := bytes.Repeat([]byte{1}, n)
		if op.width == 0 {
			raw = make([]byte, n)
		}
		got, err := (&Encoding{BitWidth: op.width}).EncodeLevels(nil, raw)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
}

func (op repeatOp) plain(n int) []int32 {
	out := make([]int32, n)
	if op.width == 0 {
		return out
	}
	for i := range out {
		out[i] = 1
	}
	return out
}

func (op repeatOp) decodeNil(src []byte) ([]byte, error) {
	return op.decode(nil, nil, src)
}

func (op repeatOp) decodeCap(n, c int, src []byte) ([]byte, error) {
	if c < n {
		c = n
	}
	switch op.kind {
	case repInt32, repDict:
		dst := make([]int32, n, c)
		for i := range dst {
			dst[i] = 0x7F
		}
		return op.decode(nil, dst, src)
	case repBoolean:
		nb := (n + 7) / 8
		cb := (c + 7) / 8
		if cb < nb {
			cb = nb
		}
		dst := make([]byte, nb, cb)
		for i := range dst {
			dst[i] = 0x7F
		}
		return op.decode(dst, nil, src)
	default:
		dst := make([]byte, n, c)
		for i := range dst {
			dst[i] = 0x7F
		}
		return op.decode(dst, nil, src)
	}
}

func (op repeatOp) decodeSized(full, src []byte) ([]byte, error) {
	switch op.kind {
	case repInt32, repDict:
		n := len(full) / 4
		return op.decodeCap(n, n+8, src)
	case repBoolean:
		// full is the bitmap. Size the destination to that many bytes.
		dst := make([]byte, len(full), len(full)+8)
		return op.decode(dst, nil, src)
	default:
		dst := make([]byte, len(full), len(full)+8)
		return op.decode(dst, nil, src)
	}
}

func (op repeatOp) decode(b []byte, i []int32, src []byte) ([]byte, error) {
	switch op.kind {
	case repBoolean:
		return (&Encoding{BitWidth: 1}).DecodeBoolean(b, src)
	case repDict:
		vals, err := (&DictionaryEncoding{}).DecodeInt32(i, src)
		if len(vals) == 0 {
			return nil, err
		}
		return unsafecast.Slice[byte](vals), err
	case repInt32:
		vals, err := (&Encoding{BitWidth: op.width}).DecodeInt32(i, src)
		if len(vals) == 0 {
			return nil, err
		}
		return unsafecast.Slice[byte](vals), err
	default:
		return (&Encoding{BitWidth: op.width}).DecodeLevels(b, src)
	}
}

func (op repeatOp) must(t *testing.T, decode func() ([]byte, error)) []byte {
	t.Helper()
	got, err := decode()
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func (op repeatOp) wantEmpty(t *testing.T, got []byte, err error) {
	t.Helper()
	if op.kind == repBoolean {
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v, want %v", err, io.ErrUnexpectedEOF)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("len = %d, want 0", len(got))
	}
}

func (op repeatOp) want(t *testing.T, got []byte, value byte, n int) {
	t.Helper()
	if len(got) != op.nbytes(n) {
		t.Fatalf("len = %d, want %d", len(got), op.nbytes(n))
	}
	op.wantPrefix(t, got, value, n)
}

func (op repeatOp) wantPrefix(t *testing.T, got []byte, value byte, n int) {
	t.Helper()
	switch op.kind {
	case repBoolean:
		for i := range n {
			bit := got[i/8]>>uint(i%8)&1 != 0
			if bit != (value != 0) {
				t.Fatalf("bit %d = %v", i, bit)
			}
		}
	case repInt32, repDict:
		vals := unsafecast.Slice[int32](got)
		want := int32(value)
		if op.width == 0 {
			want = 0
		}
		if len(vals) < n {
			t.Fatalf("values = %d, want at least %d", len(vals), n)
		}
		for i := range n {
			if vals[i] != want {
				t.Fatalf("value[%d] = %d, want %d", i, vals[i], want)
			}
		}
	default:
		want := value
		if op.width == 0 {
			want = 0
		}
		for i := range n {
			if got[i] != want {
				t.Fatalf("value[%d] = %d, want %d", i, got[i], want)
			}
		}
	}
}

func (op repeatOp) wantSuffix(t *testing.T, got []byte, value byte, n, skip int) {
	t.Helper()
	switch op.kind {
	case repBoolean:
		for i := skip; i < skip+n; i++ {
			bit := got[i/8]>>uint(i%8)&1 != 0
			if bit != (value != 0) {
				t.Fatalf("bit %d = %v, want %v", i, bit, value != 0)
			}
		}
	default:
		op.wantPrefix(t, got[op.nbytes(skip):], value, n)
	}
}

func (op repeatOp) wantCap(t *testing.T, n, c int, got []byte) {
	t.Helper()
	if len(got) == 0 {
		return
	}
	if c < n {
		c = n
	}
	limit := c
	switch op.kind {
	case repInt32, repDict:
		limit = c * 4
	case repBoolean:
		limit = (c + 7) / 8
		if nb := (n + 7) / 8; limit < nb {
			limit = nb
		}
	}
	if cap(got) > limit {
		t.Fatalf("cap = %d, want at most %d", cap(got), limit)
	}
}

func (op repeatOp) nbytes(n int) int {
	switch op.kind {
	case repBoolean:
		return (n + 7) / 8
	case repInt32, repDict:
		return n * 4
	default:
		return n
	}
}
