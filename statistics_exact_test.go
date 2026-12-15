package parquet

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

// exactWant is the exactness flag a statistics value must carry.
type exactWant int

const (
	exactUnset exactWant = iota
	exactFalse
	exactTrue
)

func (w exactWant) String() string {
	switch w {
	case exactUnset:
		return "unset"
	case exactFalse:
		return "false"
	default:
		return "true"
	}
}

func assertExactFlag(t *testing.T, name string, got thrift.Null[bool], want exactWant) {
	t.Helper()
	switch want {
	case exactUnset:
		if got.Valid {
			t.Errorf("%s = %s, want unset", name, formatExact(got))
		}
	case exactFalse:
		if !got.Valid || got.V {
			t.Errorf("%s = %s, want false", name, formatExact(got))
		}
	case exactTrue:
		if !got.Valid || !got.V {
			t.Errorf("%s = %s, want true", name, formatExact(got))
		}
	}
}

func formatExact(v thrift.Null[bool]) string {
	if !v.Valid {
		return "unset"
	}
	if v.V {
		return "true"
	}
	return "false"
}

func assertExactPair(t *testing.T, stats format.Statistics, min, max exactWant) {
	t.Helper()
	assertExactFlag(t, "is_min_value_exact", stats.IsMinValueExact, min)
	assertExactFlag(t, "is_max_value_exact", stats.IsMaxValueExact, max)
	if stats.MinValue == nil && min == exactTrue {
		t.Error("is_min_value_exact is true with no min_value")
	}
	if stats.MaxValue == nil && max == exactTrue {
		t.Error("is_max_value_exact is true with no max_value")
	}
}

type writtenFile struct {
	data []byte
	file *File
}

func writeOnePerPage[T any](t *testing.T, rows []T, opts ...WriterOption) writtenFile {
	t.Helper()
	var buf bytes.Buffer
	w := NewGenericWriter[T](&buf, append(opts, PageBufferSize(1))...)
	for i := range rows {
		if _, err := w.Write(rows[i : i+1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := bytes.Clone(buf.Bytes())
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return writtenFile{data: data, file: f}
}

func writeExact[T any](t *testing.T, rows []T, opts ...WriterOption) writtenFile {
	t.Helper()
	var buf bytes.Buffer
	w := NewGenericWriter[T](&buf, opts...)
	if len(rows) > 0 {
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := bytes.Clone(buf.Bytes())
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return writtenFile{data: data, file: f}
}

func chunkStats(t *testing.T, f *File, rowGroup, column int) format.Statistics {
	t.Helper()
	return f.Metadata().RowGroups[rowGroup].Columns[column].MetaData.Statistics
}

func pageStatsAt(t *testing.T, data []byte, f *File, rowGroup, column int) format.Statistics {
	t.Helper()
	meta := f.Metadata().RowGroups[rowGroup].Columns[column].MetaData
	return dataPageStatistics(t, data, meta.DataPageOffset)
}

func rewriteStatistics(t *testing.T, data []byte, mutate func(*format.Statistics)) []byte {
	t.Helper()
	n := len(data)
	if n < 8 || string(data[n-4:]) != "PAR1" {
		t.Fatal("not a parquet file")
	}
	footerSize := int(binary.LittleEndian.Uint32(data[n-8 : n-4]))
	footerStart := n - 8 - footerSize
	if footerStart < 0 {
		t.Fatalf("footer size %d exceeds file", footerSize)
	}
	var meta format.FileMetaData
	proto := thrift.CompactProtocol{}
	if err := thrift.Unmarshal(&proto, data[footerStart:n-8], &meta); err != nil {
		t.Fatal(err)
	}
	for i := range meta.RowGroups {
		for j := range meta.RowGroups[i].Columns {
			mutate(&meta.RowGroups[i].Columns[j].MetaData.Statistics)
		}
	}
	var out bytes.Buffer
	out.Write(data[:footerStart])
	start := out.Len()
	if err := thrift.NewEncoder(proto.NewWriter(&out)).Encode(&meta); err != nil {
		t.Fatal(err)
	}
	var trailer [8]byte
	binary.LittleEndian.PutUint32(trailer[:4], uint32(out.Len()-start))
	copy(trailer[4:], "PAR1")
	out.Write(trailer[:])
	return out.Bytes()
}

func setExact(min, max thrift.Null[bool]) func(*format.Statistics) {
	return func(s *format.Statistics) {
		s.IsMinValueExact = min
		s.IsMaxValueExact = max
	}
}

type intRow struct {
	V int64 `parquet:"v"`
}

func TestStatisticsExactOnWrite(t *testing.T) {
	// Zero rows writes no row group, so there is no statistics object to flag.
	for _, n := range []int{0, 1, 5} {
		rows := make([]intRow, n)
		for i := range rows {
			rows[i].V = int64(i - 1) // one row: -1; many: -1,0,1,2,3
		}
		got := writeExact(t, rows)
		if n == 0 {
			if len(got.file.RowGroups()) != 0 {
				t.Fatalf("zero rows wrote %d row groups", len(got.file.RowGroups()))
			}
			continue
		}
		stats := chunkStats(t, got.file, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		page := pageStatsAt(t, got.data, got.file, 0, 0)
		assertExactPair(t, page, exactTrue, exactTrue)
		if n == 1 {
			if stats.MinValue == nil || stats.MaxValue == nil || !bytes.Equal(stats.MinValue, stats.MaxValue) {
				t.Fatalf("one row min/max = %v/%v, want equal", stats.MinValue, stats.MaxValue)
			}
		} else if !bytes.Equal(stats.MinValue, stats.MaxValue) {
			// many rows span more than one value; min and max differ
		} else {
			t.Fatal("many rows collapsed to a single bound")
		}
	}

	t.Run("many rows merged across pages", func(t *testing.T) {
		rows := []intRow{{V: 10}, {V: -4}, {V: 7}, {V: 1}}
		var buf bytes.Buffer
		w := NewGenericWriter[intRow](&buf, PageBufferSize(1))
		for _, row := range rows {
			if _, err := w.Write([]intRow{row}); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		data := bytes.Clone(buf.Bytes())
		f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		got := writtenFile{data: data, file: f}
		stats := chunkStats(t, got.file, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		if got := int64(binary.LittleEndian.Uint64(stats.MinValue)); got != -4 {
			t.Errorf("merged min = %d, want -4", got)
		}
		if got := int64(binary.LittleEndian.Uint64(stats.MaxValue)); got != 10 {
			t.Errorf("merged max = %d, want 10", got)
		}
		oi, err := got.file.RowGroups()[0].ColumnChunks()[0].OffsetIndex()
		if err != nil {
			t.Fatal(err)
		}
		if oi.NumPages() < 2 {
			t.Fatalf("pages = %d, want a merge of more than one page", oi.NumPages())
		}
		for i := range oi.NumPages() {
			page := dataPageStatistics(t, got.data, oi.Offset(i))
			assertExactPair(t, page, exactTrue, exactTrue)
		}
	})
}

func TestStatisticsExactAllNull(t *testing.T) {
	type row struct {
		V *int64 `parquet:"v,optional"`
	}
	for _, n := range []int{0, 1, 5} {
		t.Run(exactCountName(n), func(t *testing.T) {
			rows := make([]row, n)
			got := writeExact(t, rows)
			if n == 0 {
				if len(got.file.RowGroups()) != 0 {
					t.Fatalf("row groups = %d, want 0", len(got.file.RowGroups()))
				}
				return
			}
			stats := chunkStats(t, got.file, 0, 0)
			if stats.MinValue != nil || stats.MaxValue != nil {
				t.Fatalf("all-null bounds = %v/%v, want absent", stats.MinValue, stats.MaxValue)
			}
			assertExactPair(t, stats, exactUnset, exactUnset)
			page := pageStatsAt(t, got.data, got.file, 0, 0)
			assertExactPair(t, page, exactUnset, exactUnset)
			if stats.NullCount != int64(n) {
				t.Errorf("null count = %d, want %d", stats.NullCount, n)
			}
		})
	}
}

func exactCountName(n int) string {
	switch n {
	case 0:
		return "zero"
	case 1:
		return "one"
	default:
		return "many"
	}
}

func TestStatisticsExactOptions(t *testing.T) {
	type row struct {
		V string `parquet:"v"`
	}
	values := []row{{V: "aaa"}, {V: "zzz"}, {V: "mmm"}}

	cases := []struct {
		name       string
		opts       []WriterOption
		chunk      exactWant
		page       exactWant
		hasBounds  bool
		deprecated bool
	}{
		{name: "default", chunk: exactTrue, page: exactTrue, hasBounds: true},
		{name: "skip page bounds", opts: []WriterOption{SkipPageBounds("v")}, chunk: exactUnset, page: exactTrue},
		{name: "skip page statistics", opts: []WriterOption{SkipPageStatistics("v")}, chunk: exactTrue, page: exactUnset, hasBounds: true},
		{name: "no page statistics", opts: []WriterOption{DataPageStatistics(false)}, chunk: exactTrue, page: exactUnset, hasBounds: true},
		{name: "skip bounds and page statistics", opts: []WriterOption{SkipPageBounds("v"), SkipPageStatistics("v")}, chunk: exactUnset, page: exactUnset},
		{name: "deprecated statistics", opts: []WriterOption{DeprecatedDataPageStatistics(true)}, chunk: exactTrue, page: exactTrue, hasBounds: true, deprecated: true},
		{name: "data page v1", opts: []WriterOption{DataPageVersion(1)}, chunk: exactTrue, page: exactTrue, hasBounds: true},
		{name: "dictionary", opts: []WriterOption{DefaultEncodingFor(ByteArray, &RLEDictionary)}, chunk: exactTrue, page: exactTrue, hasBounds: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, n := range []int{1, len(values)} {
				t.Run(exactCountName(n), func(t *testing.T) {
					got := writeExact(t, values[:n], tc.opts...)
					stats := chunkStats(t, got.file, 0, 0)
					page := pageStatsAt(t, got.data, got.file, 0, 0)
					assertExactPair(t, stats, tc.chunk, tc.chunk)
					assertExactPair(t, page, tc.page, tc.page)
					if tc.hasBounds {
						if stats.MinValue == nil || stats.MaxValue == nil {
							t.Fatal("expected chunk bounds")
						}
						if string(stats.MinValue) != "aaa" || (n == 1 && string(stats.MaxValue) != "aaa") || (n > 1 && string(stats.MaxValue) != "zzz") {
							t.Fatalf("bounds = %q/%q", stats.MinValue, stats.MaxValue)
						}
					} else if stats.MinValue != nil || stats.MaxValue != nil {
						t.Fatalf("bounds = %q/%q, want absent", stats.MinValue, stats.MaxValue)
					}
					if tc.deprecated {
						if !bytes.Equal(stats.Min, stats.MinValue) || !bytes.Equal(stats.Max, stats.MaxValue) {
							t.Fatalf("deprecated min/max = %q/%q, values %q/%q", stats.Min, stats.Max, stats.MinValue, stats.MaxValue)
						}
					}
				})
			}
		})
	}

	t.Run("zero rows with each option", func(t *testing.T) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := writeExact(t, []row(nil), tc.opts...)
				if len(got.file.RowGroups()) != 0 {
					t.Fatalf("row groups = %d, want 0", len(got.file.RowGroups()))
				}
			})
		}
	})
}

func TestStatisticsExactByteArrayNotTruncated(t *testing.T) {
	type row struct {
		V string `parquet:"v"`
	}
	longMin := "aaaa"         // equal to the truncation limit below
	longMax := "zzzzzzzzzzzz" // longer than the limit
	empty := ""
	rows := []row{{V: longMax}, {V: longMin}, {V: "mmm"}, {V: empty}}
	got := writeExact(t, rows, ColumnIndexSizeLimit(func([]string) int { return 4 }), PageBufferSize(1))
	stats := chunkStats(t, got.file, 0, 0)
	assertExactPair(t, stats, exactTrue, exactTrue)
	if string(stats.MinValue) != empty || stats.MinValue == nil {
		t.Fatalf("min = %q (nil=%v), want empty and present", stats.MinValue, stats.MinValue == nil)
	}
	if string(stats.MaxValue) != longMax {
		t.Fatalf("max = %q, want the full value", stats.MaxValue)
	}
	index, err := got.file.RowGroups()[0].ColumnChunks()[0].ColumnIndex()
	if err != nil {
		t.Fatal(err)
	}
	truncated := false
	for i := range index.NumPages() {
		if index.NullPage(i) {
			continue
		}
		if len(index.MaxValue(i).ByteArray()) < len(longMax) {
			truncated = true
		}
	}
	if !truncated {
		t.Fatal("column index was not truncated; the test no longer separates it from statistics")
	}
}

func TestStatisticsExactNumericOrders(t *testing.T) {
	t.Run("uint32", func(t *testing.T) {
		type row struct {
			V uint32 `parquet:"v,uint(32)"`
		}
		for _, n := range []int{1, 3} {
			rows := []row{{V: 0xFFFFFFFF}, {V: 0}, {V: 2}}
			got := writeExact(t, rows[:n])
			stats := chunkStats(t, got.file, 0, 0)
			assertExactPair(t, stats, exactTrue, exactTrue)
			min := binary.LittleEndian.Uint32(stats.MinValue)
			max := binary.LittleEndian.Uint32(stats.MaxValue)
			if n == 1 {
				if min != 0xFFFFFFFF || max != 0xFFFFFFFF {
					t.Fatalf("one row bounds = %d/%d", min, max)
				}
			} else if min != 0 || max != 0xFFFFFFFF {
				t.Fatalf("bounds = %d/%d, want 0/4294967295", min, max)
			}
		}
	})

	t.Run("decimal", func(t *testing.T) {
		type row struct {
			V int64 `parquet:"v,decimal(2:10)"`
		}
		got := writeExact(t, []row{{V: -100}, {V: 50}, {V: 20}})
		stats := chunkStats(t, got.file, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		min := int64(binary.LittleEndian.Uint64(stats.MinValue))
		max := int64(binary.LittleEndian.Uint64(stats.MaxValue))
		if min != -100 || max != 50 {
			t.Fatalf("bounds = %d/%d, want -100/50", min, max)
		}
	})

	t.Run("int96", func(t *testing.T) {
		schema := NewSchema("s", Group{"v": Leaf(Int96Type)})
		var buf bytes.Buffer
		w := NewWriter(&buf, schema)
		rows := []Row{
			{Int96Value(deprecated.Int96{2, 0, 0}).Level(0, 0, 0)},
			{Int96Value(deprecated.Int96{1, 0, 0}).Level(0, 0, 0)},
			{Int96Value(deprecated.Int96{9, 0, 0}).Level(0, 0, 0)},
		}
		if _, err := w.WriteRows(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}
		stats := chunkStats(t, f, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		if len(stats.MinValue) != 12 || len(stats.MaxValue) != 12 {
			t.Fatalf("int96 bounds len = %d/%d, want 12/12", len(stats.MinValue), len(stats.MaxValue))
		}
	})

	t.Run("list", func(t *testing.T) {
		type row struct {
			V []int32 `parquet:"v,list"`
		}
		got := writeExact(t, []row{{V: []int32{5, 1}}, {V: nil}, {V: []int32{-3, 4}}})
		stats := chunkStats(t, got.file, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		min := int32(binary.LittleEndian.Uint32(stats.MinValue))
		max := int32(binary.LittleEndian.Uint32(stats.MaxValue))
		if min != -3 || max != 5 {
			t.Fatalf("bounds = %d/%d, want -3/5", min, max)
		}
	})
}

func TestStatisticsExactFloatNaN(t *testing.T) {
	type f32row struct {
		V float32 `parquet:"v"`
	}
	type f64row struct {
		V float64 `parquet:"v"`
	}
	nan32 := float32(math.NaN())
	nan64 := math.NaN()

	t.Run("float32 finite", func(t *testing.T) {
		for _, rows := range [][]f32row{
			{{V: 1}},
			{{V: 3}, {V: -1}, {V: 2}},
		} {
			got := writeExact(t, rows, PageBufferSize(1))
			assertExactPair(t, chunkStats(t, got.file, 0, 0), exactTrue, exactTrue)
			assertExactPair(t, pageStatsAt(t, got.data, got.file, 0, 0), exactTrue, exactTrue)
		}
	})
	t.Run("float64 finite", func(t *testing.T) {
		got := writeExact(t, []f64row{{V: 3}, {V: -1}, {V: 2}})
		assertExactPair(t, chunkStats(t, got.file, 0, 0), exactTrue, exactTrue)
	})
	t.Run("float32 NaN page then finite pages", func(t *testing.T) {
		got := writeOnePerPage(t, []f32row{{V: nan32}, {V: 4}, {V: 1}})
		stats := chunkStats(t, got.file, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		if math.Float32frombits(binary.LittleEndian.Uint32(stats.MinValue)) != 1 ||
			math.Float32frombits(binary.LittleEndian.Uint32(stats.MaxValue)) != 4 {
			t.Fatalf("bounds = %v/%v, want 1/4",
				math.Float32frombits(binary.LittleEndian.Uint32(stats.MinValue)),
				math.Float32frombits(binary.LittleEndian.Uint32(stats.MaxValue)))
		}
		// The all-NaN page keeps an unordered bound, so its flag stays unset.
		assertExactPair(t, pageStatsAt(t, got.data, got.file, 0, 0), exactUnset, exactUnset)
	})
	t.Run("float64 finite page then NaN page", func(t *testing.T) {
		got := writeOnePerPage(t, []f64row{{V: 4}, {V: nan64}, {V: 1}})
		stats := chunkStats(t, got.file, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		if math.Float64frombits(binary.LittleEndian.Uint64(stats.MinValue)) != 1 ||
			math.Float64frombits(binary.LittleEndian.Uint64(stats.MaxValue)) != 4 {
			t.Fatalf("bounds = %v/%v, want 1/4",
				math.Float64frombits(binary.LittleEndian.Uint64(stats.MinValue)),
				math.Float64frombits(binary.LittleEndian.Uint64(stats.MaxValue)))
		}
	})
	t.Run("all NaN", func(t *testing.T) {
		for _, n := range []int{1, 4} {
			rows := make([]f64row, n)
			for i := range rows {
				rows[i].V = nan64
			}
			got := writeOnePerPage(t, rows)
			stats := chunkStats(t, got.file, 0, 0)
			if stats.MinValue == nil || !isNaN(Double.Value(stats.MinValue)) || !isNaN(Double.Value(stats.MaxValue)) {
				t.Fatalf("n=%d bounds = %v/%v, want NaN", n, stats.MinValue, stats.MaxValue)
			}
			assertExactPair(t, stats, exactUnset, exactUnset)
			assertExactPair(t, pageStatsAt(t, got.data, got.file, 0, 0), exactUnset, exactUnset)
		}
	})
	t.Run("signed zero", func(t *testing.T) {
		negZero := math.Float64frombits(1 << 63)
		got := writeExact(t, []f64row{{V: 0}, {V: negZero}})
		assertExactPair(t, chunkStats(t, got.file, 0, 0), exactTrue, exactTrue)
	})
	t.Run("infinity", func(t *testing.T) {
		got := writeExact(t, []f64row{{V: math.Inf(-1)}, {V: 1}, {V: math.Inf(1)}})
		stats := chunkStats(t, got.file, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		if !math.IsInf(math.Float64frombits(binary.LittleEndian.Uint64(stats.MinValue)), -1) ||
			!math.IsInf(math.Float64frombits(binary.LittleEndian.Uint64(stats.MaxValue)), 1) {
			t.Fatal("infinity was not stored as the extreme")
		}
	})
}

func TestStatisticsExactFloat16(t *testing.T) {
	schema := NewSchema("row", Group{"v": Leaf(float16Type{})})
	one := float16Bytes(0x3C00)
	neg := float16Bytes(0xC000)
	nan := float16Bytes(0x7E00)

	write := func(t *testing.T, values [][]byte) writtenFile {
		t.Helper()
		var buf bytes.Buffer
		w := NewWriter(&buf, schema, PageBufferSize(1))
		for _, v := range values {
			if _, err := w.WriteRows([]Row{{FixedLenByteArrayValue(v).Level(0, 0, 0)}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		data := bytes.Clone(buf.Bytes())
		f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		return writtenFile{data: data, file: f}
	}

	t.Run("finite", func(t *testing.T) {
		for _, values := range [][][]byte{{one}, {neg, one, neg}} {
			got := write(t, values)
			assertExactPair(t, chunkStats(t, got.file, 0, 0), exactTrue, exactTrue)
			assertExactPair(t, pageStatsAt(t, got.data, got.file, 0, 0), exactTrue, exactTrue)
		}
	})
	t.Run("NaN with finite", func(t *testing.T) {
		got := write(t, [][]byte{nan, neg, one})
		stats := chunkStats(t, got.file, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		if !bytes.Equal(stats.MinValue, neg) || !bytes.Equal(stats.MaxValue, one) {
			t.Fatalf("bounds = %x/%x, want %x/%x", stats.MinValue, stats.MaxValue, neg, one)
		}
	})
	t.Run("all NaN", func(t *testing.T) {
		for _, values := range [][][]byte{{nan}, {nan, nan, nan}} {
			got := write(t, values)
			stats := chunkStats(t, got.file, 0, 0)
			if !binary16NaN(stats.MinValue) || !binary16NaN(stats.MaxValue) {
				t.Fatalf("bounds = %x/%x, want NaN", stats.MinValue, stats.MaxValue)
			}
			assertExactPair(t, stats, exactUnset, exactUnset)
			assertExactPair(t, pageStatsAt(t, got.data, got.file, 0, 0), exactUnset, exactUnset)
		}
	})
}

func TestStatisticsExactGeospatial(t *testing.T) {
	// Little-endian WKB points. The statistics bounds are the byte-wise
	// extremes of those values; the bbox is a separate structure.
	a := []byte{0x01, 0x01, 0x00, 0x00, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	b := []byte{0x01, 0x01, 0x00, 0x00, 0x00, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f}
	if bytes.Compare(a, b) > 0 {
		t.Fatal("fixture order")
	}

	check := func(t *testing.T, got writtenFile) {
		t.Helper()
		stats := chunkStats(t, got.file, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		if !bytes.Equal(stats.MinValue, a) || !bytes.Equal(stats.MaxValue, b) {
			t.Fatalf("bounds = %x/%x", stats.MinValue, stats.MaxValue)
		}
		geo := got.file.Metadata().RowGroups[0].Columns[0].MetaData.GeospatialStatistics
		if geo.BBox.XMax == 0 && geo.BBox.YMax == 0 {
			t.Fatal("geospatial bbox was not recorded")
		}
	}

	t.Run("geometry", func(t *testing.T) {
		type row struct {
			Geom []byte `parquet:"geom,geometry(OGC:CRS84)"`
		}
		check(t, writeExact(t, []row{{Geom: b}, {Geom: a}}))
	})
	t.Run("geography", func(t *testing.T) {
		type row struct {
			Geom []byte `parquet:"geom,geography(OGC:CRS84:Spherical)"`
		}
		check(t, writeExact(t, []row{{Geom: a}, {Geom: b}}))
	})
}

func TestStatisticsExactSortingAndBuffer(t *testing.T) {
	rows := []intRow{{V: 3}, {V: 1}, {V: 2}}
	t.Run("sorting writer", func(t *testing.T) {
		got := writeExact(t, rows, SortingWriterConfig(SortingColumns(Ascending("v"))))
		stats := chunkStats(t, got.file, 0, 0)
		assertExactPair(t, stats, exactTrue, exactTrue)
		if int64(binary.LittleEndian.Uint64(stats.MinValue)) != 1 || int64(binary.LittleEndian.Uint64(stats.MaxValue)) != 3 {
			t.Fatalf("bounds = %v/%v", stats.MinValue, stats.MaxValue)
		}
	})

	for _, n := range []int{0, 1, 3} {
		t.Run("buffer "+exactCountName(n), func(t *testing.T) {
			buf := NewGenericBuffer[intRow]()
			if n > 0 {
				if _, err := buf.Write(rows[:n]); err != nil {
					t.Fatal(err)
				}
			}
			var out bytes.Buffer
			w := NewGenericWriter[intRow](&out)
			if _, err := w.WriteRowGroup(buf); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			f, err := OpenFile(bytes.NewReader(out.Bytes()), int64(out.Len()))
			if err != nil {
				t.Fatal(err)
			}
			if n == 0 {
				if len(f.RowGroups()) != 0 {
					t.Fatalf("row groups = %d, want 0", len(f.RowGroups()))
				}
				return
			}
			assertExactPair(t, chunkStats(t, f, 0, 0), exactTrue, exactTrue)
		})
	}
}

func TestStatisticsExactCopyPreservesFlags(t *testing.T) {
	rows := []intRow{{V: 1}, {V: 5}, {V: -2}}
	states := []struct {
		name             string
		min              thrift.Null[bool]
		max              thrift.Null[bool]
		wantMin, wantMax exactWant
	}{
		{name: "true", min: thrift.New(true), max: thrift.New(true), wantMin: exactTrue, wantMax: exactTrue},
		{name: "false", min: thrift.New(false), max: thrift.New(false), wantMin: exactFalse, wantMax: exactFalse},
		{name: "unset", min: thrift.Null[bool]{}, max: thrift.Null[bool]{}, wantMin: exactUnset, wantMax: exactUnset},
		{name: "mixed", min: thrift.New(true), max: thrift.New(false), wantMin: exactTrue, wantMax: exactFalse},
	}

	copyFile := func(t *testing.T, src []byte, opts ...WriterOption) []byte {
		t.Helper()
		f, err := OpenFile(bytes.NewReader(src), int64(len(src)))
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		w := NewGenericWriter[intRow](&out, opts...)
		if len(f.RowGroups()) > 0 {
			if _, err := w.WriteRowGroup(f.RowGroups()[0]); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return out.Bytes()
	}

	for _, n := range []int{1, len(rows)} {
		t.Run(exactCountName(n), func(t *testing.T) {
			base := writeExact(t, rows[:n])
			for _, st := range states {
				t.Run(st.name, func(t *testing.T) {
					src := rewriteStatistics(t, base.data, setExact(st.min, st.max))
					// The patched footer must be what the reader reports before
					// the copy, including a flag state this writer does not emit.
					opened, err := OpenFile(bytes.NewReader(src), int64(len(src)))
					if err != nil {
						t.Fatal(err)
					}
					assertExactPair(t, chunkStats(t, opened, 0, 0), st.wantMin, st.wantMax)

					dst := copyFile(t, src)
					copied, err := OpenFile(bytes.NewReader(dst), int64(len(dst)))
					if err != nil {
						t.Fatal(err)
					}
					assertExactPair(t, chunkStats(t, copied, 0, 0), st.wantMin, st.wantMax)
					// Page headers are copied with the data pages, so they keep
					// the flags the original writer stored.
					assertExactPair(t, pageStatsAt(t, dst, copied, 0, 0), exactTrue, exactTrue)
				})
			}
		})
	}

	t.Run("deprecated fields do not replace flags", func(t *testing.T) {
		base := writeExact(t, rows)
		src := rewriteStatistics(t, base.data, setExact(thrift.New(false), thrift.New(true)))
		f, err := OpenFile(bytes.NewReader(src), int64(len(src)))
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		w := NewGenericWriter[intRow](&out, DeprecatedDataPageStatistics(true))
		if _, err := w.WriteRowGroup(f.RowGroups()[0]); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		copied, err := OpenFile(bytes.NewReader(out.Bytes()), int64(out.Len()))
		if err != nil {
			t.Fatal(err)
		}
		stats := chunkStats(t, copied, 0, 0)
		assertExactPair(t, stats, exactFalse, exactTrue)
		if !bytes.Equal(stats.Min, stats.MinValue) || !bytes.Equal(stats.Max, stats.MaxValue) {
			t.Fatal("deprecated fields were not filled from the copied values")
		}
	})

	t.Run("recompute replaces source flags", func(t *testing.T) {
		for _, n := range []int{1, len(rows)} {
			base := writeExact(t, rows[:n])
			src := rewriteStatistics(t, base.data, setExact(thrift.New(false), thrift.Null[bool]{}))
			f, err := OpenFile(bytes.NewReader(src), int64(len(src)))
			if err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			w := NewGenericWriter[intRow](&out, Compression(&Snappy))
			if _, err := w.WriteRowGroup(f.RowGroups()[0]); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			copied, err := OpenFile(bytes.NewReader(out.Bytes()), int64(out.Len()))
			if err != nil {
				t.Fatal(err)
			}
			assertExactPair(t, chunkStats(t, copied, 0, 0), exactTrue, exactTrue)
			assertExactPair(t, pageStatsAt(t, out.Bytes(), copied, 0, 0), exactTrue, exactTrue)
		}
	})

	t.Run("merge preserves each segment", func(t *testing.T) {
		left := writeExact(t, []intRow{{V: 1}})
		right := writeExact(t, []intRow{{V: 2}, {V: 9}})
		right.data = rewriteStatistics(t, right.data, setExact(thrift.New(false), thrift.New(false)))
		lf, err := OpenFile(bytes.NewReader(left.data), int64(len(left.data)))
		if err != nil {
			t.Fatal(err)
		}
		rf, err := OpenFile(bytes.NewReader(right.data), int64(len(right.data)))
		if err != nil {
			t.Fatal(err)
		}
		merged, err := MergeRowGroups([]RowGroup{lf.RowGroups()[0], rf.RowGroups()[0]})
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		w := NewGenericWriter[intRow](&out)
		if _, err := w.WriteRowGroup(merged); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		got, err := OpenFile(bytes.NewReader(out.Bytes()), int64(out.Len()))
		if err != nil {
			t.Fatal(err)
		}
		switch len(got.RowGroups()) {
		case 1:
			// Segments packed into one row group are re-encoded, so the flags
			// describe the merged values rather than either source footer.
			stats := chunkStats(t, got, 0, 0)
			assertExactPair(t, stats, exactTrue, exactTrue)
			min := int64(binary.LittleEndian.Uint64(stats.MinValue))
			max := int64(binary.LittleEndian.Uint64(stats.MaxValue))
			if min != 1 || max != 9 {
				t.Fatalf("merged bounds = %d/%d, want 1/9", min, max)
			}
		case 2:
			assertExactPair(t, chunkStats(t, got, 0, 0), exactTrue, exactTrue)
			assertExactPair(t, chunkStats(t, got, 1, 0), exactFalse, exactFalse)
		default:
			t.Fatalf("row groups = %d, want 1 or 2", len(got.RowGroups()))
		}
	})

	t.Run("empty buffer into non-empty writer", func(t *testing.T) {
		var out bytes.Buffer
		w := NewGenericWriter[intRow](&out)
		if _, err := w.Write([]intRow{{V: 4}}); err != nil {
			t.Fatal(err)
		}
		empty := NewGenericBuffer[intRow]()
		if _, err := w.WriteRowGroup(empty); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(bytes.NewReader(out.Bytes()), int64(out.Len()))
		if err != nil {
			t.Fatal(err)
		}
		if len(f.RowGroups()) != 1 {
			t.Fatalf("row groups = %d, want the rows written before the empty group", len(f.RowGroups()))
		}
		assertExactPair(t, chunkStats(t, f, 0, 0), exactTrue, exactTrue)
	})
}

func TestStatisticsExactFlagsDoNotChangeBounds(t *testing.T) {
	base := writeExact(t, []intRow{{V: -2}, {V: 5}, {V: 1}})
	states := []struct {
		name string
		min  thrift.Null[bool]
		max  thrift.Null[bool]
	}{
		{name: "unset", min: thrift.Null[bool]{}, max: thrift.Null[bool]{}},
		{name: "false", min: thrift.New(false), max: thrift.New(false)},
		{name: "true", min: thrift.New(true), max: thrift.New(true)},
	}
	for _, st := range states {
		t.Run(st.name, func(t *testing.T) {
			data := rewriteStatistics(t, base.data, setExact(st.min, st.max))
			f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatal(err)
			}
			min, max, ok := f.RowGroups()[0].ColumnChunks()[0].(*FileColumnChunk).Bounds()
			if !ok || min.Int64() != -2 || max.Int64() != 5 {
				t.Fatalf("Bounds() = (%v, %v, %v), want (-2, 5, true)", min, max, ok)
			}
			r := NewGenericReader[intRow](f)
			rows := make([]intRow, 3)
			n, err := r.Read(rows)
			r.Close()
			if n != 3 || (err != nil && err != io.EOF) {
				t.Fatalf("Read = (%d, %v), want 3 rows", n, err)
			}
		})
	}

	t.Run("unsupported column order", func(t *testing.T) {
		data := rewriteStatistics(t, base.data, func(s *format.Statistics) {
			s.IsMinValueExact = thrift.New(true)
			s.IsMaxValueExact = thrift.New(false)
		})
		n := len(data)
		footerSize := int(binary.LittleEndian.Uint32(data[n-8 : n-4]))
		footerStart := n - 8 - footerSize
		var meta format.FileMetaData
		proto := thrift.CompactProtocol{}
		if err := thrift.Unmarshal(&proto, data[footerStart:n-8], &meta); err != nil {
			t.Fatal(err)
		}
		meta.ColumnOrders = []format.ColumnOrder{{}}
		var out bytes.Buffer
		out.Write(data[:footerStart])
		start := out.Len()
		if err := thrift.NewEncoder(proto.NewWriter(&out)).Encode(&meta); err != nil {
			t.Fatal(err)
		}
		var trailer [8]byte
		binary.LittleEndian.PutUint32(trailer[:4], uint32(out.Len()-start))
		copy(trailer[4:], "PAR1")
		out.Write(trailer[:])
		patched := out.Bytes()

		f, err := OpenFile(bytes.NewReader(patched), int64(len(patched)))
		if err != nil {
			t.Fatal(err)
		}
		if _, _, ok := f.RowGroups()[0].ColumnChunks()[0].(*FileColumnChunk).Bounds(); ok {
			t.Fatal("Bounds() ok = true for an unsupported column order")
		}
		stats := chunkStats(t, f, 0, 0)
		assertExactPair(t, stats, exactTrue, exactFalse)
		if stats.MinValue == nil || stats.MaxValue == nil {
			t.Fatal("unsupported order dropped the stored bounds")
		}
	})
}

func TestParquetTestingFilesDecodeExactFlags(t *testing.T) {
	paths, err := filepath.Glob("testdata/*.parquet")
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatal("no testdata parquet files")
	}
	proto := thrift.CompactProtocol{}
	// binary_min_val_exact.parquet is a parquet-testing fixture whose min is
	// exact and whose max flag is omitted. Both states have to survive the
	// read, and a regression that drops the fields would report both unset.
	sawBinary := false
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Errorf("%s: %v", path, err)
			continue
		}
		n := len(data)
		footerSize := int(binary.LittleEndian.Uint32(data[n-8 : n-4]))
		var fresh format.FileMetaData
		if err := thrift.Unmarshal(&proto, data[n-8-footerSize:n-8], &fresh); err != nil {
			t.Errorf("%s: footer: %v", path, err)
			continue
		}
		got := f.Metadata()
		if len(got.RowGroups) != len(fresh.RowGroups) {
			t.Errorf("%s: row groups %d != %d", path, len(got.RowGroups), len(fresh.RowGroups))
			continue
		}
		for i := range fresh.RowGroups {
			for j := range fresh.RowGroups[i].Columns {
				want := fresh.RowGroups[i].Columns[j].MetaData.Statistics
				have := got.RowGroups[i].Columns[j].MetaData.Statistics
				if have.IsMinValueExact != want.IsMinValueExact || have.IsMaxValueExact != want.IsMaxValueExact {
					t.Errorf("%s row group %d column %d flags = %s/%s, footer %s/%s", path, i, j,
						formatExact(have.IsMinValueExact), formatExact(have.IsMaxValueExact),
						formatExact(want.IsMinValueExact), formatExact(want.IsMaxValueExact))
				}
				if filepath.Base(path) == "binary_min_val_exact.parquet" && i == 0 && j == 0 {
					sawBinary = true
					assertExactPair(t, have, exactTrue, exactUnset)
					if len(have.MinValue) == 0 {
						t.Error("binary_min_val_exact.parquet min_value is empty")
					}
				}
				if want.IsMinValueExact.Valid && want.MinValue == nil {
					t.Errorf("%s: min flag set with no min_value", path)
				}
				if want.IsMaxValueExact.Valid && want.MaxValue == nil {
					t.Errorf("%s: max flag set with no max_value", path)
				}
			}
		}
	}
	if !sawBinary {
		t.Fatal("testdata/binary_min_val_exact.parquet did not decode is_min_value_exact")
	}
}
