package parquet

import (
	"errors"
	"fmt"
	"testing"
)

func TestNullColumnBufferWrapperMissingIndexes(t *testing.T) {
	for _, n := range []int{0, 1, 8} {
		t.Run(fmt.Sprintf("values=%d", n), func(t *testing.T) {
			base := newNullColumnBuffer(&nullType{}, 0, 0)
			optional := newOptionalColumnBuffer(base.Clone(), 1, nullsGoLast)
			repeated := newRepeatedColumnBuffer(base.Clone(), 1, 1, nullsGoLast)

			for i := 0; i < n; i++ {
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
