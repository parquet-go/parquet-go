package format_test

import (
	"bytes"
	"reflect"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

func TestColumnOrderIdentifiers(t *testing.T) {
	proto := new(thrift.CompactProtocol)
	for _, tc := range []struct {
		order format.ColumnOrderValue
		wire  []byte
	}{
		{new(format.TypeDefinedOrder), []byte{0x1c, 0, 0}},
		{new(format.IEEE754TotalOrder), []byte{0x2c, 0, 0}},
		{new(format.Int96TimestampOrder), []byte{0x3c, 0, 0}},
	} {
		var order format.ColumnOrder
		if err := thrift.Unmarshal(proto, tc.wire, &order); err != nil {
			t.Fatal(err)
		}
		if reflect.TypeOf(order.Value) != reflect.TypeOf(tc.order) {
			t.Fatalf("decoded %T, want %T", order.Value, tc.order)
		}
		wire, err := thrift.Marshal(proto, order)
		if err != nil || !bytes.Equal(wire, tc.wire) {
			t.Fatalf("encoded %T as %x, want %x (error %v)", order.Value, wire, tc.wire, err)
		}
	}
}

func TestColumnIndexNaNCounts(t *testing.T) {
	proto := new(thrift.CompactProtocol)
	type wireIndex struct {
		NullPages thrift.Slice[bool]   `thrift:"1,required"`
		MinValues thrift.Slice[[]byte] `thrift:"2,required"`
		MaxValues thrift.Slice[[]byte] `thrift:"3,required"`
		Order     format.BoundaryOrder `thrift:"4,required"`
		Counts    thrift.Slice[int64]  `thrift:"8,optional"`
	}
	want := wireIndex{NullPages: []bool{false, false}, MinValues: [][]byte{{1}, {2}}, MaxValues: [][]byte{{2}, {3}}, Counts: []int64{0, 3}}
	wire, err := thrift.Marshal(proto, want)
	if err != nil {
		t.Fatal(err)
	}
	var index format.ColumnIndex
	if err := thrift.Unmarshal(proto, wire, &index); err != nil || !slices.Equal(index.NaNCounts, want.Counts) {
		t.Fatalf("decoded NaN counts = %v, want %v (error %v)", index.NaNCounts, want.Counts, err)
	}
	roundTrip, err := thrift.Marshal(proto, index)
	if err != nil {
		t.Fatal(err)
	}
	var got wireIndex
	if err := thrift.Unmarshal(proto, roundTrip, &got); err != nil || !slices.Equal(got.Counts, want.Counts) {
		t.Fatalf("NaN counts after encoding = %v, want %v (error %v)", got.Counts, want.Counts, err)
	}
	index.Reset()
	if len(index.NaNCounts) != 0 {
		t.Fatalf("reset kept NaN counts: %v", index.NaNCounts)
	}
}
