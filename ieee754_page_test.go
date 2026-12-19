package parquet_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

func TestIEEE754PageSearch(t *testing.T) {
	type row struct{ X float64 }
	neg := math.Copysign(0, -1)
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[row](&buf, parquet.DataPageStatistics(false))
	for _, page := range [][]row{{{math.Inf(-1)}, {neg}}, {{0}, {math.NaN()}}, {{5}, {math.Inf(1)}}} {
		if _, err := w.Write(page); err != nil {
			t.Fatal(err)
		}
		if err := w.ColumnWriters()[0].Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// Replace the index and footer with those of a total-order writer.
	data := buf.Bytes()
	end := len(data) - 8
	start := end - int(binary.LittleEndian.Uint32(data[end:]))
	var protocol thrift.CompactProtocol
	var meta format.FileMetaData
	if err := thrift.Unmarshal(&protocol, data[start:end], &meta); err != nil {
		t.Fatal(err)
	}
	meta.ColumnOrders[0].Value = new(format.IEEE754TotalOrder)
	chunk := &meta.RowGroups[0].Columns[0]
	chunk.MetaData.Statistics.NaNCount.Set(1)
	v := func(x float64) []byte { return parquet.DoubleValue(x).Bytes() }
	index := format.ColumnIndex{
		NullPages: []bool{false, false, false}, NullCounts: []int64{0, 0, 0}, NaNCounts: []int64{0, 1, 0},
		MinValues: [][]byte{v(math.Inf(-1)), v(0), v(5)}, MaxValues: [][]byte{v(neg), v(0), v(math.Inf(1))},
		BoundaryOrder: format.Ascending,
	}
	buf.Truncate(start)
	enc := thrift.NewEncoder(protocol.NewWriter(&buf))
	chunk.ColumnIndexOffset = int64(buf.Len())
	if err := enc.Encode(&index); err != nil {
		t.Fatal(err)
	}
	chunk.ColumnIndexLength = int32(buf.Len() - start)
	start = buf.Len()
	if err := enc.Encode(&meta); err != nil {
		t.Fatal(err)
	}
	if err := binary.Write(&buf, binary.LittleEndian, uint32(buf.Len()-start)); err != nil {
		t.Fatal(err)
	}
	buf.WriteString("PAR1")

	for _, lazy := range []bool{false, true} {
		f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.SkipPageIndex(lazy))
		if err != nil {
			t.Fatal(err)
		}
		g := f.RowGroups()[0]
		col := g.ColumnChunks()[0]
		ci, err := col.ColumnIndex()
		if err != nil {
			t.Errorf("lazy=%t: %v", lazy, err)
			continue
		}
		for _, q := range []struct {
			x    float64
			want int
		}{{neg, 0}, {0, 1}, {math.NaN(), 1}, {1, 3}, {math.Inf(1), 2}} {
			if got := parquet.Search(ci, parquet.DoubleValue(q.x), col.Type()); got != q.want {
				t.Errorf("Search(%v) = %d, want %d", q.x, got, q.want)
			}
		}
		if _, err := parquet.MultiRowGroup(g, g).ColumnChunks()[0].ColumnIndex(); !errors.Is(err, parquet.ErrMissingColumnIndex) {
			t.Errorf("combined index: %v", err)
		}
	}
}
