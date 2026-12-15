package parquet

import (
	"io"
	"testing"

	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"
)

func TestInt96TimestampOrderSignedFields(t *testing.T) {
	beforeEpochDay := Int96Value(deprecated.Int96{0, 0, 0xffffffff})
	negativeNanos := Int96Value(deprecated.Int96{0xffffffff, 0xffffffff, 0})
	zeroNanos := Int96Value(deprecated.Int96{0, 0, 0})

	// The order is by signed day first, then signed nanos within that day.
	if compareInt96Timestamps(beforeEpochDay, negativeNanos) >= 0 ||
		compareInt96Timestamps(negativeNanos, zeroNanos) >= 0 ||
		compareInt96Timestamps(zeroNanos, zeroNanos) != 0 {
		t.Fatal("INT96 timestamp comparator does not compare signed fields")
	}
	col := &Column{typ: Int96Type, order: &format.ColumnOrder{Value: &format.Int96TimestampOrder{}}}
	index, ok := makeFileColumnIndex(&format.ColumnIndex{
		NullPages:     []bool{false, false},
		MinValues:     [][]byte{negativeNanos.Bytes(), zeroNanos.Bytes()},
		MaxValues:     [][]byte{negativeNanos.Bytes(), zeroNanos.Bytes()},
		BoundaryOrder: format.Ascending,
	}, col)
	if !ok {
		t.Fatal("valid index was discarded")
	}
	if p := Search(&index, zeroNanos, Int96Type); p != 1 {
		t.Fatalf("Search returned page %d, want page 1", p)
	}
	if p := Search(&index, negativeNanos, Int96Type); p != 0 {
		t.Fatalf("Search returned page %d, want page 0", p)
	}

	index.index.MinValues[0] = []byte{1}
	if _, ok := makeFileColumnIndex(index.index, col); ok {
		t.Fatal("malformed index was accepted")
	}
}

func TestInt96TimestampOrderMerge(t *testing.T) {
	type row struct {
		TS deprecated.Int96 `parquet:"ts"`
	}
	five, seven := deprecated.Int96{5, 0, 0}, deprecated.Int96{7, 0, 0}
	negative := deprecated.Int96{0xffffffff, 0xffffffff, 0}
	sorting := SortingRowGroupConfig(SortingColumns(Ascending("ts")))
	col := &Column{typ: Int96Type, order: &format.ColumnOrder{Value: &format.Int96TimestampOrder{}}}

	group := func(min, max deprecated.Int96, rows ...row) RowGroup {
		t.Helper()
		buf := NewGenericBuffer[row](sorting)
		if _, err := buf.Write(rows); err != nil {
			t.Fatal(err)
		}
		index, ok := makeFileColumnIndex(&format.ColumnIndex{
			NullPages:     []bool{false},
			MinValues:     [][]byte{Int96Value(min).Bytes()},
			MaxValues:     [][]byte{Int96Value(max).Bytes()},
			BoundaryOrder: format.Ascending,
		}, col)
		if !ok {
			t.Fatal("timestamp index was discarded")
		}
		return int96IndexedRowGroup{buf, int96IndexedChunk{buf.ColumnChunks()[0], &index}}
	}
	a := group(negative, five, row{five}, row{negative})
	b := group(seven, seven, row{seven})
	if cutAbove, cutBelow := newCutLookups(a, 0, false); cutAbove != nil || cutBelow != nil {
		t.Error("merge refinement used timestamp-ordered bounds")
	}
	if _, err := MultiRowGroup(a, b).ColumnChunks()[0].ColumnIndex(); err != ErrMissingColumnIndex {
		t.Errorf("combined column index error = %v, want ErrMissingColumnIndex", err)
	}

	merged, err := MergeRowGroups([]RowGroup{a, b}, sorting)
	if err != nil {
		t.Fatal(err)
	}
	rows := merged.Rows()
	defer rows.Close()
	got := make([]Row, 3)
	for offset := 0; offset < len(got); {
		n, err := rows.ReadRows(got[offset:])
		offset += n
		if (err != nil && err != io.EOF) || (offset < len(got) && (n == 0 || err == io.EOF)) {
			t.Fatalf("ReadRows stopped at row %d: %v", offset, err)
		}
	}
	for i, want := range []deprecated.Int96{five, seven, negative} {
		if v := got[i][0].Int96(); v != want {
			t.Errorf("merged row %d = %v, want %v", i, v, want)
		}
	}
}

type int96IndexedRowGroup struct {
	RowGroup
	chunk ColumnChunk
}

func (g int96IndexedRowGroup) ColumnChunks() []ColumnChunk { return []ColumnChunk{g.chunk} }

type int96IndexedChunk struct {
	ColumnChunk
	index *FileColumnIndex
}

func (c int96IndexedChunk) ColumnIndex() (ColumnIndex, error) { return c.index, nil }

func (c int96IndexedChunk) OffsetIndex() (OffsetIndex, error) {
	return int96OffsetIndex{}, nil
}
