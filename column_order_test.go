package parquet_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

type testIEEE754TotalOrder struct{}

func (*testIEEE754TotalOrder) FieldID() int16 { return 2 }

type testINT96TimestampOrder struct{}

func (*testINT96TimestampOrder) FieldID() int16 { return 3 }

type testColumnOrder struct {
	Value thrift.UnionMember
}

func (*testColumnOrder) UnionMembers() []thrift.UnionMember {
	return []thrift.UnionMember{
		(*format.TypeDefinedOrder)(nil), // 1
		(*testIEEE754TotalOrder)(nil),   // 2
		(*testINT96TimestampOrder)(nil), // 3
	}
}

type testFileMetaData struct {
	Version          int32                              `thrift:"1,required"`
	Schema           thrift.Slice[format.SchemaElement] `thrift:"2,required"`
	NumRows          int64                              `thrift:"3,required"`
	RowGroups        thrift.Slice[format.RowGroup]      `thrift:"4,required"`
	KeyValueMetadata thrift.Slice[format.KeyValue]      `thrift:"5,optional"`
	CreatedBy        string                             `thrift:"6,optional"`
	ColumnOrders     []testColumnOrder                  `thrift:"7,optional"`
}

func withColumnOrders(t *testing.T, file []byte, orders []testColumnOrder, mutate func(*format.FileMetaData)) []byte {
	t.Helper()

	n := len(file)
	footerSize := int(binary.LittleEndian.Uint32(file[n-8 : n-4]))
	footerStart := n - 8 - footerSize

	var proto thrift.CompactProtocol
	var meta format.FileMetaData
	if err := thrift.Unmarshal(&proto, file[footerStart:n-8], &meta); err != nil {
		t.Fatal(err)
	}
	if mutate != nil {
		mutate(&meta)
	}

	wire := testFileMetaData{
		Version:          meta.Version,
		Schema:           meta.Schema,
		NumRows:          meta.NumRows,
		RowGroups:        meta.RowGroups,
		KeyValueMetadata: meta.KeyValueMetadata,
		CreatedBy:        meta.CreatedBy,
		ColumnOrders:     orders,
	}

	var out bytes.Buffer
	out.Write(file[:footerStart])
	start := out.Len()
	if err := thrift.NewEncoder(proto.NewWriter(&out)).Encode(&wire); err != nil {
		t.Fatal(err)
	}

	var trailer [8]byte
	binary.LittleEndian.PutUint32(trailer[:4], uint32(out.Len()-start))
	copy(trailer[4:], "PAR1")
	out.Write(trailer[:])
	return out.Bytes()
}

func TestUnsupportedColumnOrderIgnoresStatisticsAndIndex(t *testing.T) {
	type row struct {
		Score float64 `parquet:"score"`
		ID    int64   `parquet:"id"`
	}

	var buf bytes.Buffer
	w := parquet.NewGenericWriter[row](&buf,
		parquet.SortingWriterConfig(
			parquet.SortingColumns(
				parquet.Ascending("score"),
				parquet.Ascending("id"),
			),
		),
	)
	input := []row{
		{Score: -1.5, ID: 10},
		{Score: 0.0, ID: 20},
		{Score: 2.5, ID: 30},
	}
	if _, err := w.Write(input); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	base := buf.Bytes()

	t.Run("unknown column order disables stats, index, and sorting on that column only", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			order thrift.UnionMember
			want  format.ColumnOrderValue
		}{
			{name: "IEEE_754_TOTAL_ORDER", order: &testIEEE754TotalOrder{}, want: &format.IEEE754TotalOrder{}},
			{name: "INT96_TIMESTAMP_ORDER", order: &testINT96TimestampOrder{}, want: &format.Int96TimestampOrder{}},
			{name: "empty union", order: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				data := withColumnOrders(t, base, []testColumnOrder{
					{Value: tc.order},
					{Value: &format.TypeDefinedOrder{}},
				}, nil)

				for _, mode := range []struct {
					name string
					opts []parquet.FileOption
				}{
					{name: "default", opts: nil},
					{name: "lazy", opts: []parquet.FileOption{parquet.SkipPageIndex(true)}},
				} {
					t.Run(mode.name, func(t *testing.T) {
						f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)), mode.opts...)
						if err != nil {
							t.Fatal(err)
						}

						gotOrder := f.Metadata().ColumnOrders[0].Value
						if reflect.TypeOf(gotOrder) != reflect.TypeOf(tc.want) {
							t.Errorf("metadata order = %T, want %T", gotOrder, tc.want)
						}

						rg := f.RowGroups()[0]
						chunks := rg.ColumnChunks()

						// Column 0 has an unsupported order: bounds and column index must be unavailable.
						if min, max, ok := chunks[0].(*parquet.FileColumnChunk).Bounds(); ok {
							t.Errorf("column 0 Bounds() = (%v, %v, true), want ok=false", min, max)
						}
						if _, err := chunks[0].ColumnIndex(); !errors.Is(err, parquet.ErrMissingColumnIndex) {
							t.Errorf("column 0 ColumnIndex() err = %v, want ErrMissingColumnIndex", err)
						}

						// Column 1 has TypeDefinedOrder: bounds and column index stay available.
						min, max, ok := chunks[1].(*parquet.FileColumnChunk).Bounds()
						if !ok || min.Int64() != 10 || max.Int64() != 30 {
							t.Errorf("column 1 Bounds() = (%v, %v, %v), want (10, 30, true)", min, max, ok)
						}
						colIdx, err := chunks[1].ColumnIndex()
						if err != nil {
							t.Errorf("column 1 ColumnIndex() unexpected err: %v", err)
						} else if colIdx.NumPages() == 0 || colIdx.MinValue(0).Int64() != 10 || colIdx.MaxValue(0).Int64() != 30 {
							t.Errorf("column 1 ColumnIndex() page 0 = (%v, %v), want (10, 30)", colIdx.MinValue(0), colIdx.MaxValue(0))
						}

						// Sorting starts with column 0, so sorting columns must be dropped.
						if got := rg.SortingColumns(); len(got) != 0 {
							t.Errorf("SortingColumns() = %v, want empty", got)
						}

						// Values are still readable.
						r := parquet.NewGenericReader[row](f)
						defer r.Close()
						got := make([]row, len(input))
						n, err := r.Read(got)
						if n != len(input) {
							t.Fatalf("Read() = (%d, %v), want %d rows", n, err, len(input))
						}
						for i := range input {
							if got[i] != input[i] {
								t.Errorf("row %d = %+v, want %+v", i, got[i], input[i])
							}
						}
					})
				}
			})
		}
	})

	t.Run("missing column_orders preserves legacy behavior", func(t *testing.T) {
		data := withColumnOrders(t, base, nil, nil)
		f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		rg := f.RowGroups()[0]
		chunks := rg.ColumnChunks()

		min, max, ok := chunks[0].(*parquet.FileColumnChunk).Bounds()
		if !ok || min.Double() != -1.5 || max.Double() != 2.5 {
			t.Errorf("column 0 Bounds() = (%v, %v, %v), want (-1.5, 2.5, true)", min, max, ok)
		}
		if _, err := chunks[0].ColumnIndex(); err != nil {
			t.Errorf("column 0 ColumnIndex() unexpected err: %v", err)
		}
		if got := rg.SortingColumns(); len(got) != 2 {
			t.Errorf("SortingColumns() len = %d, want 2", len(got))
		}
	})

	t.Run("copy path recomputes TypeDefinedOrder statistics instead of copying unsupported stats", func(t *testing.T) {
		// Replace column 0 footer statistics with inverted bounds that do not
		// match TypeDefinedOrder, and mark column 0 as IEEE_754_TOTAL_ORDER.
		data := withColumnOrders(t, base, []testColumnOrder{
			{Value: &testIEEE754TotalOrder{}},
			{Value: &format.TypeDefinedOrder{}},
		}, func(meta *format.FileMetaData) {
			stats := &meta.RowGroups[0].Columns[0].MetaData.Statistics
			stats.MinValue = parquet.DoubleValue(99.0).Bytes()
			stats.MaxValue = parquet.DoubleValue(-99.0).Bytes()
		})

		src, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}

		var dstBuf bytes.Buffer
		dstWriter := parquet.NewGenericWriter[row](&dstBuf)
		if _, err := parquet.CopyRows(dstWriter, src.RowGroups()[0].Rows()); err != nil {
			t.Fatal(err)
		}
		if err := dstWriter.Close(); err != nil {
			t.Fatal(err)
		}

		// Also test Writer.WriteRowGroup directly (the L0 chunk-copy path).
		var rgBuf bytes.Buffer
		rgWriter := parquet.NewGenericWriter[row](&rgBuf)
		if _, err := rgWriter.WriteRowGroup(src.RowGroups()[0]); err != nil {
			t.Fatal(err)
		}
		if err := rgWriter.Close(); err != nil {
			t.Fatal(err)
		}

		for _, tc := range []struct {
			name string
			out  []byte
		}{
			{name: "CopyRows", out: dstBuf.Bytes()},
			{name: "WriteRowGroup", out: rgBuf.Bytes()},
		} {
			t.Run(tc.name, func(t *testing.T) {
				outFile, err := parquet.OpenFile(bytes.NewReader(tc.out), int64(len(tc.out)))
				if err != nil {
					t.Fatal(err)
				}
				min, max, ok := outFile.RowGroups()[0].ColumnChunks()[0].(*parquet.FileColumnChunk).Bounds()
				if !ok || min.Double() != -1.5 || max.Double() != 2.5 {
					t.Errorf("copied column 0 Bounds() = (%v, %v, %v), want (-1.5, 2.5, true)", min, max, ok)
				}
			})
		}
	})
}

func TestIEEE754TotalOrderChunkBounds(t *testing.T) {
	type row struct {
		D float64
		F float32
		H [2]byte
	}
	negZero := float32(math.Copysign(0, -1))
	rows := []row{
		{-1.5, negZero, [2]byte{0, 0xfc}}, // -Inf in binary16
		{math.NaN(), 0, [2]byte{}},
		{2.5, 0, [2]byte{0, 0x7c}}, // +Inf in binary16
	}
	var buf bytes.Buffer
	if err := parquet.Write(&buf, rows, parquet.DataPageStatistics(false)); err != nil {
		t.Fatal(err)
	}
	order := testColumnOrder{Value: &testIEEE754TotalOrder{}}
	bounds := []struct {
		min, max []byte
		nans     int64
	}{
		{parquet.DoubleValue(-1.5).Bytes(), parquet.DoubleValue(2.5).Bytes(), 1},
		{parquet.FloatValue(negZero).Bytes(), parquet.FloatValue(0).Bytes(), 0},
		{rows[0].H[:], rows[2].H[:], 0},
	}
	data := withColumnOrders(t, buf.Bytes(), []testColumnOrder{order, order, order}, func(m *format.FileMetaData) {
		m.Schema[3].LogicalType.Value = new(format.Float16Type)
		for i, b := range bounds {
			stats := &m.RowGroups[0].Columns[i].MetaData.Statistics
			stats.NaNCount.Set(b.nans)
			stats.MinValue, stats.MaxValue = b.min, b.max
		}
	})
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	for i, chunk := range f.RowGroups()[0].ColumnChunks() {
		min, max, ok := chunk.(*parquet.FileColumnChunk).Bounds()
		if !ok || !bytes.Equal(min.Bytes(), bounds[i].min) || !bytes.Equal(max.Bytes(), bounds[i].max) {
			t.Errorf("column %d Bounds() = (%v, %v, %t), want (%x, %x, true)", i, min, max, ok, bounds[i].min, bounds[i].max)
		}
		if _, err := chunk.ColumnIndex(); !errors.Is(err, parquet.ErrMissingColumnIndex) {
			t.Errorf("column %d ColumnIndex() error = %v, want ErrMissingColumnIndex", i, err)
		}
	}

	// Keep the decoded footer but invalidate one statistic at a time.
	chunk := f.RowGroups()[0].ColumnChunks()[1].(*parquet.FileColumnChunk)
	stats := &f.Metadata().RowGroups[0].Columns[1].MetaData.Statistics
	original := *stats
	for _, tc := range []struct {
		name   string
		change func()
	}{
		{"missing NaN count", func() { stats.NaNCount.Reset() }},
		{"negative NaN count", func() { stats.NaNCount.Set(-1) }},
		{"invalid null count", func() { stats.NullCount = 4 }},
		{"all NaN or null", func() { stats.NaNCount.Set(2); stats.NullCount = 1 }},
		{"NaN endpoint", func() { stats.MaxValue = parquet.FloatValue(float32(math.NaN())).Bytes() }},
		{"reversed zeros", func() { stats.MinValue, stats.MaxValue = stats.MaxValue, stats.MinValue }},
		{"short min", func() { stats.MinValue = stats.MinValue[:2] }},
	} {
		*stats = original
		tc.change()
		if min, max, ok := chunk.Bounds(); ok {
			t.Errorf("%s: Bounds() = (%v, %v, true), want ok=false", tc.name, min, max)
		}
	}
}
