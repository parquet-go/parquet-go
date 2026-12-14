package parquet

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/encoding/plain"
)

// PLAIN byte-array length prefixes are also walked by column-buffer writes
// and column-index splitting. Both go through plain.RangeByteArray.
func TestWriteByteArraysLengthPrefixBounds(t *testing.T) {
	for _, tc := range plainLengthPrefixCases() {
		t.Run(tc.name, func(t *testing.T) {
			col := newByteArrayColumnBuffer(ByteArrayType, 0, 8)
			src := plainBoundsInput(tc.src, tc.spare)
			n, err := col.WriteByteArrays(src)
			if bytes.Contains(col.values.Slice(), []byte{plainBoundsSentinel}) {
				t.Fatalf("buffer contains spare-capacity sentinel: %x", col.values.Slice())
			}
			if tc.wantErr {
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("WriteByteArrays err = %v, want a wrap of %v", err, io.ErrUnexpectedEOF)
				}
			} else if err != nil {
				t.Fatalf("WriteByteArrays: %v", err)
			}
			if n != len(tc.want) {
				t.Fatalf("wrote %d values, want %d", n, len(tc.want))
			}
			page := col.page()
			if page.len() != len(tc.want) {
				t.Fatalf("page length %d, want %d", page.len(), len(tc.want))
			}
			for i, want := range tc.want {
				got := page.index(i)
				if bytes.Contains(got, []byte{plainBoundsSentinel}) {
					t.Fatalf("value %d contains sentinel: %x", i, got)
				}
				if !bytes.Equal(got, []byte(want)) {
					t.Fatalf("value %d = %q, want %q", i, got, want)
				}
			}
		})
	}
}

func TestSplitByteArraysLengthPrefixBounds(t *testing.T) {
	for _, tc := range plainLengthPrefixCases() {
		t.Run(tc.name, func(t *testing.T) {
			src := plainBoundsInput(tc.src, tc.spare)
			got := splitByteArrays(src)
			if len(got) != len(tc.want) {
				t.Fatalf("split %d values %q, want %d %q", len(got), got, len(tc.want), tc.want)
			}
			for i, want := range tc.want {
				if bytes.Contains(got[i], []byte{plainBoundsSentinel}) {
					t.Fatalf("value %d contains sentinel: %x", i, got[i])
				}
				if !bytes.Equal(got[i], []byte(want)) {
					t.Fatalf("value %d = %q, want %q", i, got[i], want)
				}
			}
		})
	}
}

const plainBoundsSentinel byte = 0xA5

type plainLengthPrefixCase struct {
	name    string
	src     []byte
	spare   int
	want    []string
	wantErr bool
}

func plainLengthPrefixCases() []plainLengthPrefixCase {
	many := append(plain.AppendByteArray(nil, []byte("A")), plain.AppendByteArray(nil, nil)...)
	many = plain.AppendByteArray(many, []byte("BB"))
	overrun := append(plain.AppendByteArray(nil, []byte("A")), 0x04, 0x00, 0x00, 0x00, 'X')
	return []plainLengthPrefixCase{
		{name: "zero values", want: nil},
		{name: "one value", src: plain.AppendByteArray(nil, []byte("ab")), want: []string{"ab"}},
		{name: "one zero-length value", src: plain.AppendByteArray(nil, nil), want: []string{""}},
		{name: "many values", src: many, want: []string{"A", "", "BB"}},
		{
			name:  "length exactly fits",
			src:   append(plain.AppendByteArray(nil, []byte("A")), plain.AppendByteArray(nil, []byte("BC"))...),
			spare: 16,
			want:  []string{"A", "BC"},
		},
		{name: "truncated length prefix", src: []byte{0x01, 0x00, 0x00}, wantErr: true},
		{
			name:    "later value overruns remainder",
			src:     overrun,
			spare:   32,
			want:    []string{"A"},
			wantErr: true,
		},
		{
			name:    "negative length prefix",
			src:     append(plain.AppendByteArray(nil, []byte("ab")), 0xff, 0xff, 0xff, 0xff),
			spare:   32,
			want:    []string{"ab"},
			wantErr: true,
		},
	}
}

func plainBoundsInput(b []byte, spare int) []byte {
	if spare <= 0 {
		if b == nil {
			return nil
		}
		out := make([]byte, len(b))
		copy(out, b)
		return out
	}
	out := make([]byte, len(b)+spare)
	for i := range out {
		out[i] = plainBoundsSentinel
	}
	copy(out, b)
	return out[:len(b)]
}

func TestByteArrayPageReadValuesBounds(t *testing.T) {
	for _, offsets := range [][]uint32{
		{0, 1, 2, 1}, // reversed final value
		{0, 1, 2, 4}, // final value exceeds the backing slice
	} {
		page := ByteArrayType.NewPage(7, len(offsets)-1, encoding.ByteArrayValues([]byte("ABC")[:3:3], offsets))
		reader := page.Values()
		values := make([]Value, len(offsets))
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("ReadValues did not reject invalid offsets")
				}
			}()
			reader.ReadValues(values)
		}()
		if string(values[0].ByteArray()) != "A" || string(values[1].ByteArray()) != "B" {
			t.Fatalf("ReadValues lost the valid prefix: %v", values)
		}
		// Completed values remain consumed when a later offset is invalid.
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("ReadValues repeated a completed value after invalid offsets")
				}
			}()
			reader.ReadValues(values[:1])
		}()
	}
}
