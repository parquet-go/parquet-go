package parquet

import (
	"cmp"
	"math"
	"testing"

	"github.com/parquet-go/parquet-go/format"
)

func TestIEEE754PageBounds(t *testing.T) {
	for _, tc := range []struct {
		typ                Type
		negZero, zero, nan Value
	}{
		{FloatType, FloatValue(float32(math.Copysign(0, -1))), FloatValue(0), FloatValue(float32(math.NaN()))},
		{float16Type{}, FixedLenByteArrayValue([]byte{0, 128}), FixedLenByteArrayValue([]byte{0, 0}), FixedLenByteArrayValue([]byte{0, 126})},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			c := &FileColumnChunk{
				column: &Column{typ: tc.typ, order: &format.ColumnOrder{Value: new(format.IEEE754TotalOrder)}},
				chunk:  &format.ColumnChunk{MetaData: format.ColumnMetaData{NumValues: 4}},
			}
			counts := &c.chunk.MetaData.Statistics.NaNCount
			counts.Set(1)
			makeIndex := func() *format.ColumnIndex {
				return &format.ColumnIndex{
					NullPages: []bool{false, false}, NaNCounts: []int64{0, 1},
					MinValues:     [][]byte{tc.zero.Bytes(), tc.negZero.Bytes()},
					MaxValues:     [][]byte{tc.zero.Bytes(), tc.negZero.Bytes()},
					BoundaryOrder: format.Unordered,
				}
			}
			ci, ok := c.makeColumnIndex(makeIndex())
			if !ok {
				t.Fatal("missing unordered index")
			}
			if Search(&ci, tc.negZero, tc.typ) != 1 || Search(&ci, tc.zero, tc.typ) != 0 || Search(&ci, tc.nan, tc.typ) != 1 {
				t.Fatal("wrong page for signed zero or NaN")
			}
			if Find(&ci, tc.negZero, tc.typ.Compare) != 0 {
				t.Fatal("Find must use the supplied comparator")
			}
			if got := Find(&ci, ByteArrayValue([]byte("0")), func(a, b Value) int { return 0 }); got != 0 {
				t.Errorf("custom key matched page %d", got)
			}
			// A comparator may group positive infinity with NaN, outside both bounds.
			rank := func(v Value) int64 {
				if v.Kind() == Int64 {
					return v.Int64()
				}
				if v.Kind() == FixedLenByteArray && len(v.ByteArray()) == 1 {
					return int64(v.ByteArray()[0])
				}
				if math.IsNaN(ieee754Number(v)) || math.IsInf(ieee754Number(v), 1) {
					return 1
				}
				return 0
			}
			compareRank := func(a, b Value) int { return cmp.Compare(rank(a), rank(b)) }
			inf := FloatValue(float32(math.Inf(1)))
			if tc.typ.Kind() == FixedLenByteArray {
				inf = FixedLenByteArrayValue([]byte{0, 124})
			}
			for _, key := range []Value{inf, Int64Value(1), FixedLenByteArrayValue([]byte{1})} {
				if got := Find(&ci, key, compareRank); got != 1 {
					t.Errorf("custom %s NaN key matched page %d", key.Kind(), got)
				}
			}
			withNull := makeIndex()
			withNull.NullPages[0] = true
			withNull.MinValues[0], withNull.MaxValues[0] = nil, nil
			c.chunk.MetaData.Statistics.NullCount = 2
			if idx, ok := c.makeColumnIndex(withNull); !ok || Search(&idx, Value{}, tc.typ) != 0 || Search(&idx, tc.negZero, tc.typ) != 1 {
				t.Fatal("null page")
			}
			c.chunk.MetaData.Statistics.NullCount = 0
			for _, test := range []struct {
				name   string
				change func(*format.ColumnIndex)
			}{
				{"missing count", func(*format.ColumnIndex) { counts.Reset() }},
				{"bounds on null page", func(idx *format.ColumnIndex) { idx.NullPages[0] = true }},
				{"too few numeric values", func(idx *format.ColumnIndex) { idx.NaNCounts[1] = 3; counts.Set(3) }},
				{"negative count", func(*format.ColumnIndex) { counts.Set(-1) }},
				{"all NaN", func(*format.ColumnIndex) { counts.Set(4) }},
				{"missing page counts", func(idx *format.ColumnIndex) { idx.NaNCounts = nil }},
				{"negative page count", func(idx *format.ColumnIndex) { idx.NaNCounts[0] = -1 }},
				{"mismatched counts", func(idx *format.ColumnIndex) { idx.NaNCounts[1] = 0 }},
				{"missing bounds", func(idx *format.ColumnIndex) { idx.MinValues = nil }},
				{"null count mismatch", func(idx *format.ColumnIndex) { idx.NullCounts = []int64{1, 0} }},
				{"short max", func(idx *format.ColumnIndex) { idx.MaxValues[0] = []byte{1} }},
				{"NaN page", func(idx *format.ColumnIndex) { idx.MinValues[1], idx.MaxValues[1] = tc.nan.Bytes(), tc.nan.Bytes() }},
				{"reversed zeros", func(idx *format.ColumnIndex) { idx.MaxValues[0] = tc.negZero.Bytes() }},
				{"false ordering", func(idx *format.ColumnIndex) { idx.BoundaryOrder = format.Ascending }},
				{"null page with NaNs", func(idx *format.ColumnIndex) { idx.NullPages[1] = true }},
			} {
				counts.Set(1)
				bad := makeIndex()
				test.change(bad)
				if _, ok := c.makeColumnIndex(bad); ok {
					t.Errorf("accepted %s", test.name)
				}
			}
		})
	}
}
