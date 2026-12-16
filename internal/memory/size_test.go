package memory

import (
	"errors"
	"math"
	"math/bits"
	"testing"
)

func TestAddSize(t *testing.T) {
	tests := []struct {
		name string
		a, b int
		want int
		ok   bool
	}{
		{name: "zero", a: 0, b: 0, want: 0, ok: true},
		{name: "one", a: 0, b: 1, want: 1, ok: true},
		{name: "many", a: 1000, b: 24, want: 1024, ok: true},
		{name: "max", a: math.MaxInt - 1, b: 1, want: math.MaxInt, ok: true},
		{name: "negative_left", a: -1, b: 1, ok: false},
		{name: "negative_right", a: 1, b: -1, ok: false},
		{name: "size_plus_one", a: math.MaxInt, b: 1, ok: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := AddSize(tt.a, tt.b)
			if ok != tt.ok || (ok && got != tt.want) {
				t.Fatalf("AddSize(%d, %d) = %d, %v; want %d, %v", tt.a, tt.b, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestMulSize(t *testing.T) {
	tests := []struct {
		name    string
		n, elem int
		want    int
		ok      bool
	}{
		{name: "zero_count", n: 0, elem: 4, want: 0, ok: true},
		{name: "one_uint32", n: 1, elem: 4, want: 4, ok: true},
		{name: "many_uint32", n: 1024, elem: 4, want: 4096, ok: true},
		{name: "max_fit_uint32", n: math.MaxInt / 4, elem: 4, want: (math.MaxInt / 4) * 4, ok: true},
		{name: "uint32_overflow", n: math.MaxInt/4 + 1, elem: 4, ok: false},
		{name: "negative_count", n: -1, elem: 4, ok: false},
		{name: "zero_elem", n: 1, elem: 0, ok: false},
		{name: "negative_elem", n: 1, elem: -4, ok: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := MulSize(tt.n, tt.elem)
			if ok != tt.ok || (ok && got != tt.want) {
				t.Fatalf("MulSize(%d, %d) = %d, %v; want %d, %v", tt.n, tt.elem, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestSliceBufferResizeOverflow(t *testing.T) {
	// (MaxInt/4+1) uint32 values do not fit in an int on either word size.
	// The check returns before make, including on 64-bit where that count is
	// far past anything the test process could allocate.
	var buf SliceBuffer[uint32]
	err := buf.TryResize(math.MaxInt/4 + 1)
	if !errors.Is(err, ErrOverflow) {
		t.Fatalf("resize = %v, want %v", err, ErrOverflow)
	}
	if buf.Len() != 0 || buf.Cap() != 0 {
		t.Fatalf("buffer changed to len %d cap %d", buf.Len(), buf.Cap())
	}

	if err := buf.TryResize(0); err != nil {
		t.Fatalf("resize(0) = %v", err)
	}
	if err := buf.TryResize(1); err != nil {
		t.Fatalf("resize(1) = %v", err)
	}
	if buf.Len() != 1 {
		t.Fatalf("len = %d, want 1", buf.Len())
	}
	if err := buf.TryResize(8); err != nil {
		t.Fatalf("resize(8) = %v", err)
	}
	if buf.Len() != 8 || buf.Cap() < 8 {
		t.Fatalf("len %d cap %d", buf.Len(), buf.Cap())
	}

	if bits.UintSize == 32 {
		// The reported panic: 536,870,912 uint32 offsets, (n)*4 == 1<<31.
		err := buf.TryResize(536870912)
		if !errors.Is(err, ErrOverflow) {
			t.Fatalf("32-bit resize = %v, want %v", err, ErrOverflow)
		}
	}
}
