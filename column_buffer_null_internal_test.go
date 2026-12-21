package parquet

import (
	"errors"
	"fmt"
	"testing"

	"github.com/parquet-go/parquet-go/deprecated"
)

func TestNullColumnBufferWritesFromEmpty(t *testing.T) {
	for _, n := range []int{0, 1, 8} {
		t.Run(fmt.Sprintf("values=%d", n), func(t *testing.T) {
			col := newNullColumnBuffer(&nullType{}, 0, 16384)
			if col.Len() != 0 {
				t.Fatalf("Len() = %d, want 0", col.Len())
			}

			col.writeValues(columnLevels{}, makeArrayValue(nil, 0))
			if col.Len() != 0 {
				t.Fatalf("Len() after writing zero values = %d, want 0", col.Len())
			}

			writers := []func(){
				func() { col.writeNull(columnLevels{}) },
				func() { col.writeBoolean(columnLevels{}, false) },
				func() { col.writeInt32(columnLevels{}, 0) },
				func() { col.writeInt64(columnLevels{}, 0) },
				func() { col.writeFloat(columnLevels{}, 0) },
				func() { col.writeDouble(columnLevels{}, 0) },
				func() { col.writeByteArray(columnLevels{}, nil) },
				func() { col.writeInt96(columnLevels{}, deprecated.Int96{}) },
			}
			for i := range n {
				writers[i%len(writers)]()
			}
			if n > 0 {
				values := make([]Value, n)
				col.writeValues(columnLevels{}, makeArrayValue(values, 0))
			}
			want := n
			if n > 0 {
				want = 2 * n
			}
			if col.Len() != want {
				t.Fatalf("Len() after writes = %d, want %d", col.Len(), want)
			}

			cloned := col.Clone().(*nullColumnBuffer)
			if cloned.Len() != want {
				t.Fatalf("Clone().Len() = %d, want %d", cloned.Len(), want)
			}

			col.Reset()
			if col.Len() != 0 {
				t.Fatalf("Len() after Reset = %d, want 0", col.Len())
			}
			if cloned.Len() != want {
				t.Fatalf("Clone().Len() after original Reset = %d, want %d", cloned.Len(), want)
			}
		})
	}
}

func TestNullColumnBufferWrapperMissingIndexes(t *testing.T) {
	for _, n := range []int{0, 1, 8} {
		t.Run(fmt.Sprintf("values=%d", n), func(t *testing.T) {
			base := newNullColumnBuffer(&nullType{}, 0, 0)
			optional := newOptionalColumnBuffer(base.Clone(), 1, nullsGoLast)
			repeated := newRepeatedColumnBuffer(base.Clone(), 1, 1, nullsGoLast)

			for range n {
				optional.writeNull(columnLevels{})
				repeated.writeNull(columnLevels{repetitionLevel: 0, definitionLevel: 0})
			}

			for _, col := range []ColumnBuffer{optional, repeated} {
				index, err := col.ColumnIndex()
				if index != nil || !errors.Is(err, ErrMissingColumnIndex) {
					t.Fatalf("%T: ColumnIndex returned %v, %v; want nil, ErrMissingColumnIndex", col, index, err)
				}
				offsetIndex, err := col.OffsetIndex()
				if offsetIndex != nil || !errors.Is(err, ErrMissingOffsetIndex) {
					t.Fatalf("%T: OffsetIndex returned %v, %v; want nil, ErrMissingOffsetIndex", col, offsetIndex, err)
				}
			}
		})
	}
}
