package parquet

import (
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
