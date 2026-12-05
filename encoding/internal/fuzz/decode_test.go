package fuzz

import (
	"bytes"
	"testing"
)

func TestTruncationsCopyPrefixes(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
		want [][]byte
	}{
		{name: "zero bytes", in: nil, want: nil},
		{name: "zero bytes empty slice", in: []byte{}, want: nil},
		{name: "one byte", in: []byte{1}, want: [][]byte{{1}}},
		{name: "two bytes", in: []byte{1, 2}, want: [][]byte{{1}, {1}}},
		{name: "many bytes", in: []byte{1, 2, 3, 4}, want: [][]byte{{1}, {1, 2}, {1, 2, 3}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := Truncations(test.in)
			if len(got) != len(test.want) {
				t.Fatalf("len = %d, want %d", len(got), len(test.want))
			}
			for i := range got {
				if !bytes.Equal(got[i], test.want[i]) {
					t.Fatalf("prefix %d = %x, want %x", i, got[i], test.want[i])
				}
			}
			if len(test.in) == 0 {
				return
			}
			// Mutating the source must not change a returned prefix.
			test.in[0] = 0xFF
			if got[0][0] == 0xFF {
				t.Fatal("first prefix aliases the input")
			}
		})
	}
}
