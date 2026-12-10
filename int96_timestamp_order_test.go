package parquet_test

import (
	"bytes"
	"os"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"
)

func TestInt96TimestampOrderBounds(t *testing.T) {
	// Parquet Java interop fixture, with chronological order different from
	// bytewise order:
	// https://github.com/apache/parquet-testing/blob/735451181735bdd40de9a3ce85699cc8e016aed3/data/int96_timestamp_order.md
	data, err := os.ReadFile("testdata/int96_timestamp_order.parquet")
	if err != nil {
		t.Fatal(err)
	}
	early := deprecated.Int96{123, 0, 2440000}
	late := deprecated.Int96{0, 0, 2440589}

	for _, tc := range []struct {
		name string
		lazy bool
	}{{"eager", false}, {"lazy", true}} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)), parquet.SkipPageIndex(tc.lazy))
			if err != nil {
				t.Fatal(err)
			}
			if order := f.Metadata().ColumnOrders[0].Value; order == nil || order.FieldID() != 3 {
				t.Fatalf("column order = %T, want INT96_TIMESTAMP_ORDER", order)
			}
			chunk := f.RowGroups()[0].ColumnChunks()[0].(*parquet.FileColumnChunk)
			min, max, ok := chunk.Bounds()
			if !ok || min.Int96() != early || max.Int96() != late {
				t.Errorf("Bounds() = (%v, %v, %v), want (%v, %v, true)", min, max, ok, early, late)
			}
			index, err := chunk.ColumnIndex()
			if err != nil {
				t.Fatal(err)
			}
			if index.NumPages() != 1 || index.MinValue(0).Int96() != early || index.MaxValue(0).Int96() != late {
				t.Fatalf("page index does not contain the Java fixture bounds")
			}
			for _, value := range []deprecated.Int96{early, {1000, 0, 2440588}, late} {
				if page := parquet.Search(index, parquet.Int96Value(value), chunk.Type()); page != 0 {
					t.Errorf("Search(%v) = %d, want 0", value, page)
				}
			}
			if page := parquet.Search(index, parquet.Int96Value(deprecated.Int96{1, 0, 2440589}), chunk.Type()); page != 1 {
				t.Errorf("Search(after max) = %d, want 1", page)
			}
		})
	}

	t.Run("malformed footer bounds are unavailable", func(t *testing.T) {
		bad := withColumnOrders(t, data, []testColumnOrder{{Value: &testINT96TimestampOrder{}}}, func(meta *format.FileMetaData) {
			meta.RowGroups[0].Columns[0].MetaData.Statistics.MinValue = []byte{1}
		})
		f, err := parquet.OpenFile(bytes.NewReader(bad), int64(len(bad)))
		if err != nil {
			t.Fatal(err)
		}
		if _, _, ok := f.RowGroups()[0].ColumnChunks()[0].(*parquet.FileColumnChunk).Bounds(); ok {
			t.Fatal("malformed INT96 bound was accepted")
		}
	})
}

func TestInt96TimestampOrderDoesNotPropagateToWriter(t *testing.T) {
	type row struct {
		TS deprecated.Int96 `parquet:"ts"`
	}
	first, last := deprecated.Int96{10, 0, 2440588}, deprecated.Int96{20, 0, 2440588}
	var input bytes.Buffer
	w := parquet.NewGenericWriter[row](&input, parquet.SortingWriterConfig(parquet.SortingColumns(parquet.Ascending("ts"))))
	if _, err := w.Write([]row{{TS: first}, {TS: last}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// A deliberately loose bound makes reuse of the source metadata visible.
	source := withColumnOrders(t, input.Bytes(), []testColumnOrder{{Value: &testINT96TimestampOrder{}}}, func(meta *format.FileMetaData) {
		meta.RowGroups[0].Columns[0].MetaData.Statistics.MinValue = parquet.Int96Value(deprecated.Int96{1, 0, 2440588}).Bytes()
	})
	f, err := parquet.OpenFile(bytes.NewReader(source), int64(len(source)))
	if err != nil {
		t.Fatal(err)
	}
	rg := f.RowGroups()[0]
	if len(rg.SortingColumns()) != 0 {
		t.Fatal("advertised timestamp sorting as the writer's type-defined sorting")
	}
	var output bytes.Buffer
	dst := parquet.NewGenericWriter[row](&output)
	if _, err := dst.WriteRowGroup(rg); err != nil {
		t.Fatal(err)
	}
	if err := dst.Close(); err != nil {
		t.Fatal(err)
	}
	written, err := parquet.OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := written.Metadata().ColumnOrders[0].Value.(*format.TypeDefinedOrder); !ok {
		t.Fatal("writer did not preserve its type-defined column order")
	}
	min, max, ok := written.RowGroups()[0].ColumnChunks()[0].(*parquet.FileColumnChunk).Bounds()
	if !ok || min.Int96() != first || max.Int96() != last {
		t.Fatalf("writer reused source statistic: Bounds() = (%v, %v, %v)", min, max, ok)
	}
}
