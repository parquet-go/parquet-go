package delta

import (
	"bytes"
	"runtime"
	"testing"
	"unsafe"

	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/internal/deltalength"
)

func TestDeltaLengthByteArrayOffsets(t *testing.T) {
	enc := &LengthByteArrayEncoding{}
	cases := []struct {
		name   string
		values [][]byte
	}{
		{name: "zero", values: nil},
		{name: "one_empty", values: [][]byte{{}}},
		{name: "one", values: [][]byte{[]byte("a")}},
		{name: "many", values: [][]byte{nil, []byte("a"), {}, []byte("hello"), {1, 2, 3}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			values, offsets := packByteArrays(tc.values)
			var encoded []byte
			if len(tc.values) == 0 {
				// No offsets is an empty buffer. A length header of count zero
				// is the decodable empty page.
				empty, err := enc.EncodeByteArray(nil, nil, nil)
				if err != nil || len(empty) != 0 {
					t.Fatalf("encode with no offsets = %q, %v", empty, err)
				}
				encoded = encodeInt32(nil, nil)
			} else {
				var err error
				encoded, err = enc.EncodeByteArray(nil, values, offsets)
				if err != nil {
					t.Fatal(err)
				}
			}

			n, ok, err := deltalength.ValueCount(encoded)
			if err != nil || !ok || n != len(tc.values) {
				t.Fatalf("ValueCount = %d, %v, %v; want %d", n, ok, err, len(tc.values))
			}

			checkDecode := func(t *testing.T, dst []byte, off []uint32) ([]byte, []uint32) {
				t.Helper()
				got, gotOff, err := enc.DecodeByteArray(dst, encoded, off)
				if err != nil {
					t.Fatal(err)
				}
				if len(gotOff) != len(tc.values)+1 {
					t.Fatalf("offsets len = %d, want %d", len(gotOff), len(tc.values)+1)
				}
				if !bytes.Equal(got, values) {
					t.Fatalf("values = %q, want %q", got, values)
				}
				for i, v := range tc.values {
					if !bytes.Equal(got[gotOff[i]:gotOff[i+1]], v) {
						t.Fatalf("value %d = %q, want %q", i, got[gotOff[i]:gotOff[i+1]], v)
					}
				}
				return got, gotOff
			}

			t.Run("nil_buffers", func(t *testing.T) {
				_, gotOff := checkDecode(t, nil, nil)
				if cap(gotOff) != len(gotOff) {
					t.Fatalf("cap = %d, len = %d; fresh offsets are sized to the decoded lengths", cap(gotOff), len(gotOff))
				}
			})
			t.Run("empty_buffers", func(t *testing.T) {
				_, gotOff := checkDecode(t, []byte{}, []uint32{})
				if cap(gotOff) != len(gotOff) {
					t.Fatalf("cap = %d, len = %d", cap(gotOff), len(gotOff))
				}
			})
			t.Run("short_offsets", func(t *testing.T) {
				short := make([]uint32, 1, 1)
				_, gotOff := checkDecode(t, []byte("junk"), short)
				if unsafe.SliceData(gotOff) == unsafe.SliceData(short) && cap(short) < len(tc.values)+1 {
					t.Fatal("short offset buffer was reused")
				}
				if cap(gotOff) != len(gotOff) {
					t.Fatalf("cap = %d, len = %d", cap(gotOff), len(gotOff))
				}
			})
			t.Run("reuse", func(t *testing.T) {
				buf := make([]uint32, 4, len(tc.values)+8)
				for i := range buf {
					buf[i] = 99
				}
				_, gotOff := checkDecode(t, bytes.Repeat([]byte{7}, 32), buf)
				if unsafe.SliceData(gotOff) != unsafe.SliceData(buf) {
					t.Fatal("offset buffer with enough capacity was not reused")
				}
				if len(gotOff) != len(tc.values)+1 {
					t.Fatalf("len = %d", len(gotOff))
				}
			})
		})
	}
}

func TestDeltaLengthByteArrayOffsetCountOverflow(t *testing.T) {
	// 536,870,911 lengths need 536,870,912 offsets. (n+1)*4 overflows a
	// 32-bit int. The payload is a few kilobytes of zero-width blocks.
	const total = 536870911
	if _, ok := deltalength.OffsetLen(total); ok {
		t.Skip("offset buffer fits in int")
	}
	overflow := zeroWidthLengthPayload(total)
	asymmetricSuffix := append(encodeInt32(nil, nil), overflow...)

	cases := []struct {
		name string
		enc  encoding.Encoding
		src  []byte
	}{
		{name: "DELTA_LENGTH_BYTE_ARRAY", enc: &LengthByteArrayEncoding{}, src: overflow},
		{name: "DELTA_BYTE_ARRAY/prefix", enc: &ByteArrayEncoding{}, src: overflow},
		{name: "DELTA_BYTE_ARRAY/suffix", enc: &ByteArrayEncoding{}, src: asymmetricSuffix},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			est := tc.enc.EstimateDecodeByteArraySize(tc.src)
			got, offsets, err := tc.enc.DecodeByteArray(nil, tc.src, nil)
			runtime.ReadMemStats(&after)
			if est != 0 {
				t.Fatalf("EstimateDecodeByteArraySize = %d, want 0", est)
			}
			if err == nil {
				t.Fatal("expected overflow error")
			}
			if len(got) != 0 || len(offsets) != 0 {
				t.Fatalf("got %d bytes and %d offsets", len(got), len(offsets))
			}
			if delta := after.TotalAlloc - before.TotalAlloc; delta > 1<<20 {
				t.Fatalf("decode allocated %d bytes", delta)
			}
		})
	}
}

func packByteArrays(values [][]byte) ([]byte, []uint32) {
	offsets := make([]uint32, len(values)+1)
	var data []byte
	for i, v := range values {
		data = append(data, v...)
		offsets[i+1] = uint32(len(data))
	}
	return data, offsets
}

func zeroWidthLengthPayload(total int) []byte {
	const blockSize = 65536
	dst := binaryAppendUvarint(nil, blockSize)
	dst = binaryAppendUvarint(dst, 1)
	dst = binaryAppendUvarint(dst, uint64(total))
	dst = appendVarint(dst, 0)
	if total <= 1 {
		return dst
	}
	remaining := total - 1
	blocks := (remaining + blockSize - 1) / blockSize
	for range blocks {
		dst = appendVarint(dst, 0)
		dst = append(dst, 0)
	}
	return dst
}

func binaryAppendUvarint(dst []byte, u uint64) []byte {
	var buf [10]byte
	n := putUvarint(buf[:], u)
	return append(dst, buf[:n]...)
}

func putUvarint(buf []byte, u uint64) int {
	i := 0
	for u >= 0x80 {
		buf[i] = byte(u) | 0x80
		u >>= 7
		i++
	}
	buf[i] = byte(u)
	return i + 1
}

func appendVarint(dst []byte, v int64) []byte {
	uv := uint64(v) << 1
	if v < 0 {
		uv = ^uv
	}
	return binaryAppendUvarint(dst, uv)
}
