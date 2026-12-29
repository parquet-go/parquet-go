package parquet_test

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/parquet-go/bitpack/unsafecast"
	"github.com/parquet-go/jsonlite"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

var testdataFiles []string

func init() {
	testdataFiles, _ = filepath.Glob("testdata/*.parquet")
}

func TestOpenFile(t *testing.T) {
	for _, path := range testdataFiles {
		t.Run(path, func(t *testing.T) {
			f, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()

			s, err := f.Stat()
			if err != nil {
				t.Fatal(err)
			}

			p, err := parquet.OpenFile(f, s.Size(),
				parquet.OptimisticRead(true),
				parquet.FileReadMode(parquet.ReadModeAsync),
			)
			if err != nil {
				t.Fatal(err)
			}

			if size := p.Size(); size != s.Size() {
				t.Errorf("file size mismatch: want=%d got=%d", s.Size(), size)
			}

			root := p.Root()
			b := new(strings.Builder)
			parquet.PrintSchema(b, root.Name(), root)
			t.Log(b)

			printColumns(t, p.Root(), "")
		})
	}
}

// TestOpenFileFooterLargerThanFile verifies that a file whose trailer claims a
// footer larger than the file is rejected before the footer buffer is
// allocated. The claimed length comes from the file, so a small file could
// otherwise make the process allocate gigabytes.
func TestOpenFileFooterLargerThanFile(t *testing.T) {
	// The magic header, a footer of a few bytes, and the trailer: four bytes
	// of length and the magic footer.
	data := make([]byte, 0, 32)
	data = append(data, "PAR1"...)
	data = append(data, 0, 0, 0, 0)
	trailer := make([]byte, 8)
	binary.LittleEndian.PutUint32(trailer[:4], 1<<20)
	copy(trailer[4:], "PAR1")
	data = append(data, trailer...)

	_, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err == nil {
		t.Fatal("OpenFile: expected an error for a footer larger than the file, got nil")
	}
	if !strings.Contains(err.Error(), "does not fit") {
		t.Fatalf("OpenFile: expected a footer size error, got %v", err)
	}
}

func TestOpenFileWithoutPageIndex(t *testing.T) {
	for _, path := range testdataFiles {
		t.Run(path, func(t *testing.T) {
			f, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()

			s, err := f.Stat()
			if err != nil {
				t.Fatal(err)
			}

			fileWithIndex, err := parquet.OpenFile(f, s.Size())
			if err != nil {
				t.Fatal(err)
			}
			fileWithoutIndex, err := parquet.OpenFile(f, s.Size(),
				parquet.SkipPageIndex(true))
			if err != nil {
				t.Fatal(err)
			}

			if size := fileWithoutIndex.Size(); size != s.Size() {
				t.Errorf("file size mismatch: want=%d got=%d", s.Size(), size)
			}

			for iRowGroup, rowGroup := range fileWithoutIndex.RowGroups() {
				for iChunk, chunk := range rowGroup.ColumnChunks() {
					chunkMeta := fileWithoutIndex.Metadata().RowGroups[iRowGroup].Columns[iChunk].MetaData

					preloadedColumnIndex, pErr := fileWithIndex.RowGroups()[iRowGroup].ColumnChunks()[iChunk].ColumnIndex()
					if errors.Is(pErr, parquet.ErrMissingColumnIndex) && chunkMeta.IndexPageOffset != 0 {
						t.Errorf("get column index for %s: %s", chunkMeta.PathInSchema[0], pErr)
					}
					columnIndex, err := chunk.ColumnIndex()
					if errors.Is(err, parquet.ErrMissingColumnIndex) && chunkMeta.IndexPageOffset != 0 {
						t.Errorf("get column index for %s: %s", chunkMeta.PathInSchema[0], err)
					}
					if !errors.Is(err, pErr) {
						t.Errorf("mismatch when opening file with and without index, chunk=%d, row group=%d", iChunk, iRowGroup)
					}
					if preloadedColumnIndex == nil && columnIndex != nil || preloadedColumnIndex != nil && columnIndex == nil {
						t.Errorf("mismatch when opening file with and without index, chunk=%d, row group=%d", iChunk, iRowGroup)
					}

					preloadedOffsetIndex, pErr := fileWithIndex.RowGroups()[iRowGroup].ColumnChunks()[iChunk].OffsetIndex()
					if errors.Is(pErr, parquet.ErrMissingOffsetIndex) && chunkMeta.IndexPageOffset != 0 {
						t.Errorf("get offset index for %s: %s", chunkMeta.PathInSchema[0], pErr)
					}
					offsetIndex, err := chunk.OffsetIndex()
					if errors.Is(err, parquet.ErrMissingOffsetIndex) && chunkMeta.IndexPageOffset != 0 {
						t.Errorf("get offset index for %s: %s", chunkMeta.PathInSchema[0], err)
					}
					if !errors.Is(err, pErr) {
						t.Errorf("mismatch when opening file with and without index, chunk=%d, row group=%d", iChunk, iRowGroup)
					}
					if preloadedOffsetIndex == nil && offsetIndex != nil || preloadedOffsetIndex != nil && offsetIndex == nil {
						t.Errorf("mismatch when opening file with and without index, chunk=%d, row group=%d", iChunk, iRowGroup)
					}
				}
			}
		})
	}
}

func TestReadZeroColumns(t *testing.T) {
	// zero_columns.parquet is pq.write_table(pa.table({}), path) from pyarrow
	// 25.0.1: one row group with zero rows and zero column chunks.
	b, err := os.ReadFile("testdata/zero_columns.parquet")
	if err != nil {
		t.Fatal(err)
	}
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	n, err := parquet.NewReader(f).ReadRows(make([]parquet.Row, 1))
	if n != 0 || err != io.EOF {
		t.Errorf("ReadRows = %d, %v, want 0, EOF", n, err)
	}
}

// hasLogicalType reports whether lt carries a T annotation, tolerating a nil lt.
func hasLogicalType[T format.LogicalTypeValue](lt *format.LogicalType) bool {
	if lt == nil {
		return false
	}
	_, ok := lt.Value.(T)
	return ok
}

func printColumns(t *testing.T, col *parquet.Column, indent string) {
	if t.Failed() {
		return
	}

	path := strings.Join(col.Path(), ".")
	if col.Leaf() {
		t.Logf("%s%s %v %v", indent, path, col.Encoding(), col.Compression())
	} else {
		t.Logf("%s%s", indent, path)
	}
	indent += ". "

	// Check column logical types and validate constraints
	isJSONColumn := false
	if col.Leaf() {
		colType := col.Type()
		if logicalType := colType.LogicalType(); logicalType != nil {
			if hasLogicalType[*format.JsonType](logicalType) {
				isJSONColumn = true
			}
			// Validate UUID logical type is only applied to FIXED_LEN_BYTE_ARRAY(16)
			if hasLogicalType[*format.UUIDType](logicalType) {
				if colType.Kind() != parquet.FixedLenByteArray {
					t.Errorf("UUID logical type at path %s must be applied to FIXED_LEN_BYTE_ARRAY, got %v", path, colType.Kind())
				} else if colType.Length() != 16 {
					t.Errorf("UUID logical type at path %s must be applied to FIXED_LEN_BYTE_ARRAY(16), got length %d", path, colType.Length())
				}
			}
		}
	}

	buffer := make([]parquet.Value, 42)
	pages := col.Pages()
	defer pages.Close()
	for {
		p, err := pages.ReadPage()
		if err != nil {
			if err != io.EOF {
				t.Error(err)
			}
			break
		}

		values := p.Values()
		numValues := int64(0)
		nullCount := int64(0)

		for {
			n, err := values.ReadValues(buffer)
			for _, v := range buffer[:n] {
				if v.Column() != col.Index() {
					t.Errorf("value read from page of column %d says it belongs to column %d", col.Index(), v.Column())
					return
				}
				if v.IsNull() {
					nullCount++
				} else if isJSONColumn {
					// Validate that the value is valid JSON
					data := v.ByteArray()
					if !jsonlite.Valid(unsafecast.String(data)) {
						t.Errorf("invalid JSON in column %d at path %s: %q", col.Index(), path, data)
					}
				}
			}
			numValues += int64(n)
			if err != nil {
				if err != io.EOF {
					t.Error(err)
					return
				}
				break
			}
		}

		if numValues != p.NumValues() {
			t.Errorf("page of column %d declared %d values but %d were read", col.Index(), p.NumValues(), numValues)
			return
		}

		if nullCount != p.NumNulls() {
			t.Errorf("page of column %d declared %d nulls but %d were read", col.Index(), p.NumNulls(), nullCount)
			return
		}

		parquet.Release(p)
	}

	for _, child := range col.Columns() {
		printColumns(t, child, indent)
	}
}

func TestFileKeyValueMetadata(t *testing.T) {
	type Row struct {
		Name string
	}

	f, err := createParquetFile(
		makeRows([]Row{{Name: "A"}, {Name: "B"}, {Name: "C"}}),
		parquet.KeyValueMetadata("hello", "ignore this one"),
		parquet.KeyValueMetadata("hello", "world"),
		parquet.KeyValueMetadata("answer", "42"),
	)
	if err != nil {
		t.Fatal(err)
	}

	for _, want := range [][2]string{
		{"hello", "world"},
		{"answer", "42"},
	} {
		key, value := want[0], want[1]
		if found, ok := f.Lookup(key); !ok || found != value {
			t.Errorf("key/value metadata mismatch: want %q=%q but got %q=%q (found=%t)", key, value, key, found, ok)
		}
	}
}

func TestFileTypes(t *testing.T) {
	f, err := os.Open("testdata/data_index_bloom_encoding_stats.parquet")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}

	p, err := parquet.OpenFile(f, s.Size(),
		parquet.FileReadMode(parquet.ReadModeAsync),
	)
	if err != nil {
		t.Fatal(err)
	}

	for _, rowGroup := range p.RowGroups() {
		if _, ok := rowGroup.(*parquet.FileRowGroup); !ok {
			t.Fatalf("row group of parquet.File must be of type *parquet.FileRowGroup but got %T", rowGroup)
		}
		for _, columnChunk := range rowGroup.ColumnChunks() {
			fcc, ok := columnChunk.(*parquet.FileColumnChunk)
			if !ok {
				t.Fatalf("column chunk of parquet.File must be of type *parquet.FileColumnChunk but got %T", columnChunk)
			}
			min, max, ok := fcc.Bounds()
			if !ok {
				t.Error("column chunk is missing statistics")
			} else {
				if min.IsNull() {
					t.Error("column chunk has null min value")
				}
				if max.IsNull() {
					t.Error("column chunk has null max value")
				}
			}
		}
	}
}

func TestFileColumnChunkBoundsNaN(t *testing.T) {
	for _, test := range []struct {
		name       string
		min, max   float64
		omitMin    bool
		omitMax    bool
		wantOK     bool
		doubleOnly bool
	}{
		{name: "nan_min", min: math.NaN(), max: 1},
		{name: "nan_max", min: -1, max: math.NaN()},
		{name: "all_nan", min: math.NaN(), max: math.NaN()},
		{name: "finite", min: -1, max: 1, wantOK: true},
		{name: "float32_limits", min: -math.MaxFloat32, max: math.MaxFloat32, wantOK: true},
		// MaxFloat64 does not fit in FLOAT: float32(MaxFloat64) is +Inf.
		// This case writes a DOUBLE column so the footer holds the real limit.
		{name: "float64_limits", min: -math.MaxFloat64, max: math.MaxFloat64, wantOK: true, doubleOnly: true},
		{name: "infinities", min: math.Inf(-1), max: math.Inf(1), wantOK: true},
		// Type-defined column order says a +0 minimum may also contain -0 and
		// a -0 maximum may also contain +0. Bounds keeps the stored sign.
		{name: "positive_zero", min: 0, max: 0, wantOK: true},
		{name: "negative_zero", min: math.Copysign(0, -1), max: math.Copysign(0, -1), wantOK: true},
		{name: "positive_zero_min", min: 0, max: 1, wantOK: true},
		{name: "negative_zero_max", min: -1, max: math.Copysign(0, -1), wantOK: true},
		{name: "missing_min", max: 1, omitMin: true},
		{name: "missing_max", min: -1, omitMax: true},
		{name: "no_statistics", omitMin: true, omitMax: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			type bothRow struct {
				Float  float32 `parquet:"float"`
				Double float64 `parquet:"double"`
				Int    int64   `parquet:"int"`
			}
			type doubleRow struct {
				Double float64 `parquet:"double"`
				Int    int64   `parquet:"int"`
			}
			// These integer bits encode a NaN as DOUBLE, but INT64 bounds must
			// remain valid. Only the physical floating-point types need filtering.
			integer := int64(math.Float64bits(math.NaN()))
			var buf bytes.Buffer
			var err error
			if test.doubleOnly {
				rows := []doubleRow{
					{test.min, integer},
					{test.max, integer},
				}
				writer := parquet.NewGenericWriter[doubleRow](&buf)
				if _, err = writer.Write(rows); err != nil {
					t.Fatal(err)
				}
				if err = writer.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				rows := []bothRow{
					{float32(test.min), test.min, integer},
					{float32(test.max), test.max, integer},
				}
				writer := parquet.NewGenericWriter[bothRow](&buf)
				if _, err = writer.Write(rows); err != nil {
					t.Fatal(err)
				}
				if err = writer.Close(); err != nil {
					t.Fatal(err)
				}
			}
			data := buf.Bytes()
			file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatal(err)
			}

			// Model statistics from other producers independently of the writer's
			// NaN aggregation. Keep the real data pages and replace only the footer.
			metadata := file.Metadata()
			for i := range metadata.RowGroups[0].Columns {
				column := &metadata.RowGroups[0].Columns[i].MetaData
				var min, max []byte
				switch column.Type {
				case format.Float:
					min = binary.LittleEndian.AppendUint32(nil, math.Float32bits(float32(test.min)))
					max = binary.LittleEndian.AppendUint32(nil, math.Float32bits(float32(test.max)))
				case format.Double:
					min = binary.LittleEndian.AppendUint64(nil, math.Float64bits(test.min))
					max = binary.LittleEndian.AppendUint64(nil, math.Float64bits(test.max))
				default:
					continue
				}
				if test.omitMin {
					min = nil
				}
				if test.omitMax {
					max = nil
				}
				column.Statistics = format.Statistics{MinValue: min, MaxValue: max}
			}
			footer, err := thrift.Marshal(new(thrift.CompactProtocol), metadata)
			if err != nil {
				t.Fatal(err)
			}
			footerSize := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
			data = slices.Concat(data[:len(data)-8-footerSize:len(data)-8-footerSize], footer)
			data = binary.LittleEndian.AppendUint32(data, uint32(len(footer)))
			data = append(data, "PAR1"...)
			file, err = parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatal(err)
			}
			for i, chunk := range file.RowGroups()[0].ColumnChunks() {
				column := chunk.(*parquet.FileColumnChunk)
				stats := &file.Metadata().RowGroups[0].Columns[i].MetaData.Statistics
				storedMin, storedMax := bytes.Clone(stats.MinValue), bytes.Clone(stats.MaxValue)
				min, max, ok := column.Bounds()
				if column.Type().Kind() == parquet.Int64 {
					if !ok || min.Int64() != integer || max.Int64() != integer {
						t.Fatalf("INT64 Bounds() = (%v, %v, %v)", min, max, ok)
					}
					continue
				}
				if ok != test.wantOK {
					t.Errorf("%s Bounds() = (%v, %v, %v), want ok=%v", column.Type(), min, max, ok, test.wantOK)
				}
				if test.wantOK {
					// Compare bits so +0 and -0 stay distinct. Numeric == would
					// hide a rewrite of the stored sign.
					var gotMin, gotMax, wantMin, wantMax uint64
					if column.Type().Kind() == parquet.Float {
						gotMin = uint64(math.Float32bits(min.Float()))
						gotMax = uint64(math.Float32bits(max.Float()))
						wantMin = uint64(math.Float32bits(float32(test.min)))
						wantMax = uint64(math.Float32bits(float32(test.max)))
					} else {
						gotMin = math.Float64bits(min.Double())
						gotMax = math.Float64bits(max.Double())
						wantMin = math.Float64bits(test.min)
						wantMax = math.Float64bits(test.max)
					}
					if gotMin != wantMin || gotMax != wantMax {
						t.Errorf("%s Bounds() bits = (%#x, %#x), want (%#x, %#x)", column.Type(), gotMin, gotMax, wantMin, wantMax)
					}
				}
				if !bytes.Equal(stats.MinValue, storedMin) || !bytes.Equal(stats.MaxValue, storedMax) {
					t.Errorf("%s Bounds() changed the stored statistics", column.Type())
				}
			}
		})
	}
}

func TestOpenFileOptimisticRead(t *testing.T) {
	for _, filename := range []string{
		"alltypes_tiny_pages_plain.parquet",
		"data_index_bloom_encoding_stats.parquet",
	} {
		t.Run(filename, func(t *testing.T) {
			f, err := os.Open(filepath.Join("testdata", filename))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			s, err := f.Stat()
			if err != nil {
				t.Fatal(err)
			}

			r := &measuredReaderAt{reader: f}
			if _, err := parquet.OpenFile(r, s.Size(),
				parquet.OptimisticRead(true),
				parquet.SkipMagicBytes(true),
				parquet.ReadBufferSize(int(s.Size())),
			); err != nil {
				t.Fatal(err)
			}

			if reads := r.reads.Load(); reads != 1 {
				t.Errorf("expected 1 read, got %d", reads)
			}
		})
	}
}

func TestOpenFileOptimisticReadWithPrefetchBloomFilters(t *testing.T) {
	f, err := os.Open(filepath.Join("testdata", "data_index_bloom_encoding_stats.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		OptimisticRead       bool
		PrefetchBloomFilters bool
		ExpectedReads        int64
	}{
		{false, false, 6},
		{true, false, 2},
		{true, true, 1},
	} {
		r := &measuredReaderAt{reader: f}
		pf, err := parquet.OpenFile(r, s.Size(),
			parquet.OptimisticRead(tt.OptimisticRead),
			parquet.SkipMagicBytes(true),
			parquet.ReadBufferSize(int(s.Size())),
			parquet.PrefetchBloomFilters(tt.PrefetchBloomFilters),
		)
		if err != nil {
			t.Fatal(err)
		}

		for _, rg := range pf.RowGroups() {
			for _, cc := range rg.ColumnChunks() {
				if bf := cc.BloomFilter(); bf != nil {
					_, err := bf.Check(parquet.NullValue())
					if err != nil {
						t.Fatal(err)
					}
				}
			}
		}

		if reads := r.reads.Load(); reads != tt.ExpectedReads {
			t.Errorf("expected %d read, got %d", tt.ExpectedReads, reads)
		}
	}
}

// Verifies that lazily loading a bloom filter (SkipBloomFilters(true)) issues
// read calls within the bloom filter's section in the file. Before the fix,
// readBloomFilter passed a section-relative offset to newBloomFilter as if it
// were an absolute file offset, so the underlying reads happened near byte 0 of
// the file instead of inside the bloom filter section, resulting in always
// returning false negative matches.
func TestBloomFilterMatchesWhenLoadedOnOpenOrLazyLoad(t *testing.T) {
	type Row struct {
		Name string `parquet:"name"`
	}

	// Write enough rows to push offset past the 1024-byte bufio buffer used by
	// readBloomFilter.
	rows := make([]Row, 600)
	for range 200 {
		rows = append(rows,
			Row{Name: "alice"},
			Row{Name: "bob"},
			Row{Name: "charlie"},
		)
	}

	buf := new(bytes.Buffer)
	w := parquet.NewGenericWriter[Row](buf,
		parquet.BloomFilters(parquet.SplitBlockFilter(12, "name")),
	)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	data := buf.Bytes()
	size := int64(len(data))

	for _, tt := range []struct {
		skipBloomFilters bool
	}{
		{skipBloomFilters: false},
		{skipBloomFilters: true},
	} {
		t.Run(fmt.Sprintf("skipBloomFilters=%t", tt.skipBloomFilters), func(t *testing.T) {
			pf, err := parquet.OpenFile(bytes.NewReader(data), size,
				parquet.SkipBloomFilters(tt.skipBloomFilters),
			)
			if err != nil {
				t.Fatal(err)
			}
			bf := pf.RowGroups()[0].ColumnChunks()[0].BloomFilter()
			if bf == nil {
				t.Fatal("expected bloom filter on 'name' column")
			}
			if maybeMatch, err := bf.Check(parquet.ValueOf("charlie")); err != nil {
				t.Fatal(err)
			} else if !maybeMatch {
				t.Errorf("bloom filter should have matched 'charlie' but didn't")
			}
			if maybeMatch, err := bf.Check(parquet.ValueOf("james")); err != nil {
				t.Fatal(err)
			} else if maybeMatch {
				t.Errorf("bloom filter should not match 'james' but did")
			}
		})
	}
}

func TestIssue229(t *testing.T) {
	// https://github.com/grafana/tempo/blob/5cae77c9cf8da51e0db7c5556b19d305130ea9c4/tempodb/encoding/vparquet2/schema.go
	type Attribute struct {
		Key string `parquet:",snappy,dict"`

		// This is a bad design that leads to millions of null values. How can we fix this?
		Value       *string  `parquet:",dict,snappy,optional"`
		ValueInt    *int64   `parquet:",snappy,optional"`
		ValueDouble *float64 `parquet:",snappy,optional"`
		ValueBool   *bool    `parquet:",snappy,optional"`
		ValueKVList string   `parquet:",snappy,optional"`
		ValueArray  string   `parquet:",snappy,optional"`
	}

	type EventAttribute struct {
		Key   string `parquet:",snappy,dict"`
		Value []byte `parquet:",snappy"` // Was json-encoded data, is now proto encoded data
	}

	type Event struct {
		TimeUnixNano           uint64           `parquet:",delta"`
		Name                   string           `parquet:",snappy"`
		Attrs                  []EventAttribute `parquet:",list"`
		DroppedAttributesCount int32            `parquet:",snappy,delta"`
		Test                   string           `parquet:",snappy,dict,optional"` // Always empty for testing
	}

	type Span struct {
		// SpanID is []byte to save space. It doesn't need to be user
		// friendly like trace ID, and []byte is half the size of string.
		SpanID                 []byte      `parquet:","`
		ParentSpanID           []byte      `parquet:","`
		ParentID               int32       `parquet:",delta"` // can be zero for non-root spans, use IsRoot to check for root spans
		NestedSetLeft          int32       `parquet:",delta"` // doubles as numeric ID and is used to fill ParentID of child spans
		NestedSetRight         int32       `parquet:",delta"`
		Name                   string      `parquet:",snappy,dict"`
		Kind                   int         `parquet:",delta"`
		TraceState             string      `parquet:",snappy"`
		StartTimeUnixNano      uint64      `parquet:",delta"`
		DurationNano           uint64      `parquet:",delta"`
		StatusCode             int         `parquet:",delta"`
		StatusMessage          string      `parquet:",snappy"`
		Attrs                  []Attribute `parquet:",list"`
		DroppedAttributesCount int32       `parquet:",snappy"`
		Events                 []Event     `parquet:",list"`
		DroppedEventsCount     int32       `parquet:",snappy"`
		Links                  []byte      `parquet:",snappy"` // proto encoded []*v1_trace.Span_Link
		DroppedLinksCount      int32       `parquet:",snappy"`

		// Known attributes
		HttpMethod     *string `parquet:",snappy,optional,dict"`
		HttpUrl        *string `parquet:",snappy,optional,dict"`
		HttpStatusCode *int64  `parquet:",snappy,optional"`
	}

	type InstrumentationScope struct {
		Name    string `parquet:",snappy,dict"`
		Version string `parquet:",snappy,dict"`
	}

	type ScopeSpans struct {
		Scope InstrumentationScope `parquet:""`
		Spans []Span               `parquet:",list"`
	}

	type Resource struct {
		Attrs []Attribute `parquet:",list"`

		// Known attributes
		ServiceName      string  `parquet:",snappy,dict"`
		Cluster          *string `parquet:",snappy,optional,dict"`
		Namespace        *string `parquet:",snappy,optional,dict"`
		Pod              *string `parquet:",snappy,optional,dict"`
		Container        *string `parquet:",snappy,optional,dict"`
		K8sClusterName   *string `parquet:",snappy,optional,dict"`
		K8sNamespaceName *string `parquet:",snappy,optional,dict"`
		K8sPodName       *string `parquet:",snappy,optional,dict"`
		K8sContainerName *string `parquet:",snappy,optional,dict"`

		Test string `parquet:",snappy,dict,optional"` // Always empty for testing
	}

	type ResourceSpans struct {
		Resource   Resource     `parquet:""`
		ScopeSpans []ScopeSpans `parquet:"ss,list"`
	}

	type Trace struct {
		// TraceID is a byte slice as it helps maintain the sort order of traces within a parquet file
		TraceID       []byte          `parquet:""`
		ResourceSpans []ResourceSpans `parquet:"rs,list"`

		// TraceIDText is for better usability on downstream systems i.e: something other than Tempo is reading these files.
		// It will not be used as the primary traceID field within Tempo and is only helpful for debugging purposes.
		TraceIDText string `parquet:",snappy"`

		// Trace-level attributes for searching
		StartTimeUnixNano uint64 `parquet:",delta"`
		EndTimeUnixNano   uint64 `parquet:",delta"`
		DurationNano      uint64 `parquet:",delta"`
		RootServiceName   string `parquet:",dict"`
		RootSpanName      string `parquet:",dict"`
	}

	file, err := os.Open("testdata/issue229.parquet")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}

	pf, err := parquet.OpenFile(file, info.Size())
	if err != nil {
		t.Fatal(err)
	}

	r := parquet.NewReader(pf)

	if err := r.SeekToRow(3); err != nil {
		t.Fatal(err)
	}

	firstRows := []parquet.Row{{}}
	if n, err := r.ReadRows(firstRows); n != 1 {
		t.Fatalf("expected 1 row, got %d", n)
	} else if err != nil {
		t.Fatal(err)
	}
	tr := &Trace{}
	sch := parquet.SchemaOf(tr)
	sch.Reconstruct(tr, firstRows[0])

	if err := r.SeekToRow(8); err != nil {
		t.Fatal(err)
	}

	secondRows := []parquet.Row{{}}
	if n, err := r.ReadRows(secondRows); n != 1 {
		t.Fatalf("expected 1 row, got %d", n)
	} else if err != nil {
		t.Fatal(err)
	}
	tr = &Trace{}
	sch.Reconstruct(tr, secondRows[0])
}

func TestReadDictionaryPage(t *testing.T) {
	type A struct {
		Index string `parquet:",dict"`
	}

	b := new(bytes.Buffer)
	w := parquet.NewGenericWriter[A](b)

	// Create and write 1000 rows with index-based names
	const totalRows = 1000
	for i := range totalRows {
		_, err := w.Write([]A{{Index: fmt.Sprintf("%d", i)}})
		if err != nil {
			t.Fatal(err)
		}

		if (i+1)%37 == 0 { // force row group flush at purposefully unaligned rows
			if err := w.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	pf, err := parquet.OpenFile(bytes.NewReader(b.Bytes()), int64(b.Len()), parquet.ReadBufferSize(2)) // read buffer size of 3 should expose any issues with buffer overread
	if err != nil {
		t.Fatal(err)
	}

	foundRows := 0
	for _, rg := range pf.RowGroups() {
		cc := rg.ColumnChunks()[0]
		pages := cc.Pages()

		filePages := pages.(*parquet.FilePages)
		dict, err := filePages.ReadDictionary()
		if err != nil {
			t.Fatal(err)
		}
		if dict == nil {
			t.Fatal("expected dictionary page to be available")
		}

		for {
			page, err := pages.ReadPage()
			if err != nil && err != io.EOF {
				t.Fatal(err)
			}
			if page == nil {
				break
			}

			vr := page.Values()
			values := make([]parquet.Value, 1)

			for {
				n, err := vr.ReadValues(values)
				if err != nil && err != io.EOF {
					t.Fatal(err)
				}
				if n == 0 {
					break
				}

				actual := values[0].String()
				expected := fmt.Sprintf("%d", foundRows)
				if actual != expected {
					t.Fatalf("expected value %s, got %s", expected, actual)
				}
				foundRows++
			}

			parquet.Release(page)
		}

		pages.Close()
	}

	if foundRows != totalRows {
		t.Fatalf("expected %d rows, got %d", totalRows, foundRows)
	}
}

func TestCopyFilePages(t *testing.T) {
	type A struct {
		OptionalField *string
	}
	b := new(bytes.Buffer)
	w := parquet.NewGenericWriter[A](b)
	val := "test-val"
	if _, err := w.Write([]A{{OptionalField: &val}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	pf, err := parquet.OpenFile(bytes.NewReader(b.Bytes()), int64(b.Len()))
	if err != nil {
		t.Fatal(err)
	}
	pages := pf.RowGroups()[0].ColumnChunks()[0].Pages()
	if _, err := parquet.CopyPages(nopPageWriter{}, pages); err != nil {
		t.Fatal(err)
	}
	if err := pages.Close(); err != nil {
		t.Fatal(err)
	}
	// Sleep and run GC to trigger collection of buffer.
	time.Sleep(time.Second)
	runtime.GC()
}

func TestSeekToRowGeneral(t *testing.T) {
	type Row struct {
		A int `parquet:","`
		B int `parquet:",dict"`
	}

	// Create test data with 100 rows
	const numRows = 100

	// Create a parquet file in memory with a small page buffer to force many pages
	buf := new(bytes.Buffer)
	w := parquet.NewGenericWriter[Row](buf, parquet.PageBufferSize(128))

	// Write rows individually with frequent flushes to create multiple row groups
	for i := range numRows {
		if _, err := w.Write([]Row{{A: i, B: i}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Random rows to seek to
	randomRows := make([]int, 100)
	for i := range randomRows {
		randomRows[i] = rand.Intn(numRows)
	}
	t.Logf("Testing random rows: %v", randomRows)

	// values to read
	vals := make([]parquet.Value, 1)

	for _, col := range []int{0, 1} {
		for _, mode := range []parquet.ReadMode{parquet.ReadModeSync, parquet.ReadModeAsync} {
			t.Run(fmt.Sprintf("%s/col%d", readModeToString(mode), col), func(t *testing.T) {
				// Open parquet file for reading
				pf, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.FileReadMode(mode))
				if err != nil {
					t.Fatal(err)
				}

				rgs := pf.RowGroups()
				if len(rgs) != 1 {
					t.Fatalf("expected exactly 1 row group, got %d", len(rgs))
				}

				// Test 1: SeekToRow forward through every row
				t.Run("forward", func(t *testing.T) {
					pages := rgs[0].ColumnChunks()[col].Pages()
					t.Cleanup(func() {
						_ = pages.Close()
					})

					for i := range numRows {
						err = pages.SeekToRow(int64(i))
						if err != nil {
							t.Fatalf("SeekToRow(%d) failed: %v", i, err)
						}

						pg1, err := pages.ReadPage()
						if err != nil {
							t.Fatalf("ReadPage failed at row %d: %v", i, err)
						}

						pg2, err := pages.ReadPage()
						if err != nil && !errors.Is(err, io.EOF) {
							t.Fatalf("ReadPage failed at row %d: %v", i, err)
						}
						parquet.Release(pg2)

						n, err := pg1.Values().ReadValues(vals)
						if err != nil && !errors.Is(err, io.EOF) {
							t.Fatalf("ReadValues failed at row %d: %v", i, err)
						}
						parquet.Release(pg1)

						if n != 1 {
							t.Fatalf("expected 1 value, got %d at position %d", n, i)
						}

						if vals[0].Int64() != int64(i) {
							t.Errorf("row %d: expected value %d, got %d", i, i, vals[0].Int64())
						}
					}
				})

				// Test 2: SeekToRow backward through every row
				t.Run("backward", func(t *testing.T) {
					pages := rgs[0].ColumnChunks()[col].Pages()
					t.Cleanup(func() {
						_ = pages.Close()
					})

					for i := numRows - 1; i >= 0; i-- {
						err = pages.SeekToRow(int64(i))
						if err != nil {
							t.Fatalf("SeekToRow(%d) failed: %v", i, err)
						}

						pg1, err := pages.ReadPage()
						if err != nil {
							t.Fatalf("ReadPage failed at row %d: %v", i, err)
						}

						pg2, err := pages.ReadPage()
						if err != nil && !errors.Is(err, io.EOF) {
							t.Fatalf("ReadPage failed at row %d: %v", i, err)
						}
						parquet.Release(pg2)

						n, err := pg1.Values().ReadValues(vals)
						if err != nil && !errors.Is(err, io.EOF) {
							t.Fatalf("ReadValues failed at row %d: %v", i, err)
						}
						parquet.Release(pg1)

						if n != 1 {
							t.Fatalf("expected 1 value, got %d at position %d", n, i)
						}

						if vals[0].Int64() != int64(i) {
							t.Errorf("row %d: expected value %d, got %d", i, i, vals[0].Int64())
						}
					}
				})

				// Test 3: SeekToRow to random rows
				t.Run("random", func(t *testing.T) {
					pages := rgs[0].ColumnChunks()[col].Pages()
					t.Cleanup(func() {
						_ = pages.Close()
					})

					for _, rowNum := range randomRows {
						err = pages.SeekToRow(int64(rowNum))
						if err != nil {
							t.Fatalf("SeekToRow(%d) failed: %v", rowNum, err)
						}

						pg1, err := pages.ReadPage()
						if err != nil {
							t.Fatalf("ReadPage failed at row %d: %v", rowNum, err)
						}

						pg2, err := pages.ReadPage()
						if err != nil && !errors.Is(err, io.EOF) {
							t.Fatalf("ReadPage failed at row %d: %v", rowNum, err)
						}
						parquet.Release(pg2)

						n, err := pg1.Values().ReadValues(vals)
						if err != nil && !errors.Is(err, io.EOF) {
							t.Fatalf("ReadValues failed at row %d: %v", rowNum, err)
						}
						parquet.Release(pg1)

						if n != 1 {
							t.Fatalf("expected 1 value, got %d at position %d", n, rowNum)
						}

						if vals[0].Int64() != int64(rowNum) {
							t.Errorf("row %d: expected value %d, got %d", rowNum, rowNum, vals[0].Int64())
						}
					}
				})
			})
		}
	}
}

func TestFilePagesConsecutiveSeeks(t *testing.T) {
	type Row struct {
		Plain int64
		Dict  int64 `parquet:",dict"`
	}

	for _, version := range []int{1, 2} {
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[Row](&buf, parquet.DataPageVersion(version))
		const numRows = 8
		for i := 0; i < numRows; i += 2 {
			if _, err := w.Write([]Row{{int64(i), int64(i)}, {int64(i + 1), int64(i + 1)}}); err != nil {
				t.Fatal(err)
			}
			for _, column := range w.ColumnWriters() {
				if err := column.Flush(); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		for _, bufferSize := range []int{16, 4096} {
			f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.ReadBufferSize(bufferSize))
			if err != nil {
				t.Fatal(err)
			}
			for col, chunk := range f.RowGroups()[0].ColumnChunks() {
				for _, test := range []struct {
					name  string
					reads int
					seeks []int64
				}{
					{"next-page", 1, []int64{0, 3}},
					{"skip-page", 1, []int64{0, 5}},
					{"backward", 3, []int64{4, 1}},
					{"away-and-back", 1, []int64{5, 1}},
					{"replace-replay", 1, []int64{0, 5, 1}},
					{"same-page", 1, []int64{1, 0}},
				} {
					t.Run(fmt.Sprintf("v%d/buffer%d/col%d/%s", version, bufferSize, col, test.name), func(t *testing.T) {
						pages := chunk.Pages()
						defer pages.Close()
						for range test.reads {
							page, err := pages.ReadPage()
							if err != nil {
								t.Fatal(err)
							}
							parquet.Release(page)
						}
						for _, row := range test.seeks {
							if err := pages.SeekToRow(row); err != nil {
								t.Fatalf("SeekToRow(%d): %v", row, err)
							}
						}

						row := test.seeks[len(test.seeks)-1]
						for row < numRows {
							page, err := pages.ReadPage()
							if err != nil {
								t.Fatalf("ReadPage at row %d: %v", row, err)
							}
							values := make([]parquet.Value, page.NumValues())
							n, err := page.Values().ReadValues(values)
							parquet.Release(page)
							if (err != nil && err != io.EOF) || n == 0 {
								t.Fatalf("ReadValues at row %d: n=%d err=%v", row, n, err)
							}
							for _, value := range values[:n] {
								if value.Int64() != row {
									t.Fatalf("row %d: got %d, want %d", row, value.Int64(), row)
								}
								row++
							}
						}
						page, err := pages.ReadPage()
						parquet.Release(page)
						if err != io.EOF {
							t.Fatalf("ReadPage after last row: got %v, want EOF", err)
						}
					})
				}
			}

			t.Run(fmt.Sprintf("v%d/buffer%d/reader", version, bufferSize), func(t *testing.T) {
				r := parquet.NewGenericReader[Row](f)
				defer r.Close()
				rows := make([]Row, 1)
				if n, err := r.Read(rows); n != 1 || (err != nil && err != io.EOF) {
					t.Fatalf("initial Read: n=%d err=%v", n, err)
				}
				for _, row := range []int64{0, 3} {
					if err := r.SeekToRow(row); err != nil {
						t.Fatal(err)
					}
				}
				for row := int64(3); row < numRows; row++ {
					n, err := r.Read(rows)
					if n != 1 || (err != nil && err != io.EOF) || rows[0] != (Row{row, row}) {
						t.Fatalf("row %d: got %v n=%d err=%v", row, rows, n, err)
					}
				}
				if n, err := r.Read(rows); n != 0 || err != io.EOF {
					t.Fatalf("Read after last row: n=%d err=%v, want EOF", n, err)
				}
			})
		}
	}
}

func TestFilePagesSeekToRowIndexState(t *testing.T) {
	type Row struct {
		Plain int64
		Dict  int64 `parquet:",dict"`
	}

	for _, version := range []int{1, 2} {
		var buf bytes.Buffer
		w := parquet.NewGenericWriter[Row](&buf, parquet.DataPageVersion(version))
		for i := range 2 {
			if _, err := w.Write([]Row{{int64(i), int64(i)}}); err != nil {
				t.Fatal(err)
			}
			for _, column := range w.ColumnWriters() {
				if err := column.Flush(); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		for _, test := range []struct {
			name      string
			lazyIndex bool
			reads     int
		}{
			{"load-before-read", true, 0},
			{"load-after-read", true, 1},
			{"away-and-back-at-eof", false, 2},
		} {
			for col := range 2 {
				t.Run(fmt.Sprintf("v%d/col%d/%s", version, col, test.name), func(t *testing.T) {
					f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.SkipPageIndex(test.lazyIndex))
					if err != nil {
						t.Fatal(err)
					}
					chunk := f.RowGroups()[0].ColumnChunks()[col]
					pages := chunk.Pages()
					defer pages.Close()
					if test.lazyIndex {
						if err := pages.SeekToRow(0); err != nil {
							t.Fatal(err)
						}
					}
					for range test.reads {
						page, err := pages.ReadPage()
						if err != nil {
							t.Fatal(err)
						}
						parquet.Release(page)
					}
					if test.lazyIndex {
						if _, err := chunk.OffsetIndex(); err != nil {
							t.Fatal(err)
						}
					} else if err := pages.SeekToRow(0); err != nil {
						t.Fatal(err)
					}
					if err := pages.SeekToRow(1); err != nil {
						t.Fatal(err)
					}
					page, err := pages.ReadPage()
					if err != nil {
						t.Fatalf("ReadPage at row 1: %v", err)
					}
					values := make([]parquet.Value, 1)
					n, err := page.Values().ReadValues(values)
					rows := page.NumRows()
					parquet.Release(page)
					if (err != nil && err != io.EOF) || n != 1 || rows != 1 || values[0].Int64() != 1 {
						t.Fatalf("row 1: got values=%v rows=%d n=%d err=%v, want one row with value 1", values, rows, n, err)
					}
					page, err = pages.ReadPage()
					parquet.Release(page)
					if err != io.EOF {
						t.Fatalf("ReadPage after last row: got %v, want EOF", err)
					}
				})
			}
		}
	}
}

type nopPageWriter struct{}

func (n nopPageWriter) WritePage(page parquet.Page) (int64, error) {
	return page.NumValues(), nil
}

type countingReaderAt struct {
	ra    io.ReaderAt
	reads atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	return c.ra.ReadAt(p, off)
}

type benchRow struct {
	K string   `parquet:",snappy,dict"`
	V []string `parquet:",snappy,list"`
}

// TestAsyncPagesSeekReadCount verifies that seeking forward in small steps with
// ReadModeAsync avoids repeatedly re-reading pages and resetting the read buffer.
func TestAsyncPagesSeekReadCount(t *testing.T) {
	const numRows int64 = 2_000
	data := makeSeekBenchFile(t, numRows)

	countReads := func(stepSize int64) int64 {
		ctr := &countingReaderAt{ra: bytes.NewReader(data)}
		f, err := parquet.OpenFile(ctr, int64(len(data)),
			parquet.SkipBloomFilters(true),
			parquet.FileReadMode(parquet.ReadModeAsync),
			parquet.ReadBufferSize(90*1024),
		)
		if err != nil {
			t.Fatalf("open file: %v", err)
		}
		ctr.reads.Store(0)

		for _, rg := range f.RowGroups() {
			pages := rg.ColumnChunks()[1].Pages()
			if stepSize == 0 {
				for {
					p, err := pages.ReadPage()
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						t.Fatalf("read page: %v", err)
					}
					parquet.Release(p)
				}
			} else {
				for pos := int64(0); pos < rg.NumRows(); pos += stepSize {
					if err := pages.SeekToRow(pos); err != nil {
						t.Fatalf("seek page %d: %v", pos, err)
					}
					p, err := pages.ReadPage()
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						t.Fatalf("read page %d: %v", pos, err)
					}
					parquet.Release(p)
				}
			}
			if err := pages.Close(); err != nil {
				t.Fatalf("close pages: %v", err)
			}
		}
		return ctr.reads.Load()
	}

	seqReads := countReads(0)
	// Allow at most a small constant overhead per row group for the initial
	// transition from eager prefetch to lazy seek mode.
	maxExpected := seqReads + 10
	for _, step := range []int64{7, 29, 61} {
		seekReads := countReads(step)
		if seekReads > maxExpected {
			t.Errorf("step=%d: got %d ReadAt calls, want <= %d (sequential scan: %d)", step, seekReads, maxExpected, seqReads)
		}
	}
}

// TestGenericReaderSeekReadCount verifies that seeking forward in small steps
// across a multi-row-group file via GenericReader reuses the active chunk's
// page reader in both sync and async modes.
func TestGenericReaderSeekReadCount(t *testing.T) {
	const numRows int64 = 2_000
	data := makeSeekBenchFile(t, numRows)

	for _, mode := range []parquet.ReadMode{parquet.ReadModeSync, parquet.ReadModeAsync} {
		t.Run(readModeToString(mode), func(t *testing.T) {
			countReads := func(stepSize int64) int64 {
				ctr := &countingReaderAt{ra: bytes.NewReader(data)}
				f, err := parquet.OpenFile(ctr, int64(len(data)),
					parquet.SkipBloomFilters(true),
					parquet.FileReadMode(mode),
					parquet.ReadBufferSize(90*1024),
				)
				if err != nil {
					t.Fatalf("open file: %v", err)
				}
				ctr.reads.Store(0)

				r := parquet.NewGenericReader[benchRow](f)
				row := make([]benchRow, 1)
				if stepSize == 0 {
					for {
						_, err := r.Read(row)
						if errors.Is(err, io.EOF) {
							break
						}
						if err != nil {
							t.Fatalf("read row: %v", err)
						}
					}
				} else {
					for pos := int64(0); pos < numRows; pos += stepSize {
						if err := r.SeekToRow(pos); err != nil {
							t.Fatalf("seek row %d: %v", pos, err)
						}
						_, err := r.Read(row)
						if errors.Is(err, io.EOF) {
							break
						}
						if err != nil {
							t.Fatalf("read row %d: %v", pos, err)
						}
					}
				}
				if err := r.Close(); err != nil {
					t.Fatalf("close reader: %v", err)
				}
				return ctr.reads.Load()
			}

			seqReads := countReads(0)
			// Sync mode should never exceed a sequential scan; async mode can
			// have a modest overhead at page boundaries on repeated columns.
			maxExpected := seqReads
			if mode == parquet.ReadModeAsync {
				maxExpected = seqReads * 2
			}
			for _, step := range []int64{7, 29, 61} {
				seekReads := countReads(step)
				if seekReads > maxExpected {
					t.Errorf("step=%d: got %d ReadAt calls, want <= %d (sequential scan: %d)", step, seekReads, maxExpected, seqReads)
				}
			}
		})
	}
}

// BenchmarkSeekThroughFile reads / seeks through the whole file while tracking the number of reads.
// Hypothesis: seeking through the whole file should always require equal or fewer reads than reading
// the whole file.
func BenchmarkSeekThroughFile(b *testing.B) {
	rnd := rand.New(rand.NewSource(1234))

	var numRows int64 = 10_000
	data := makeSeekBenchFile(b, numRows)

	steps := [6]int64{0, 7, 29, 61, 127, 251}
	var positions [6][]int64

	// precompute all seek positions for all steps
	for i, stepSize := range steps {
		positions[i] = make([]int64, 0, numRows/10)
		if stepSize > 0 {
			var pos int64
			for range numRows {
				jitter := rnd.Int63n(stepSize)
				pos += stepSize/2 + jitter
				positions[i] = append(positions[i], pos)
				if pos >= int64(numRows) {
					break
				}
			}
		}
	}

	// wrap bytes.Reader with counting ReaderAt and open file
	br := bytes.NewReader(data)
	ctr := &countingReaderAt{ra: br}

	for _, mode := range []parquet.ReadMode{parquet.ReadModeSync, parquet.ReadModeAsync} {
		b.Run(readModeToString(mode), func(b *testing.B) {
			opts := []parquet.FileOption{
				parquet.SkipBloomFilters(true),
				parquet.FileReadMode(mode),
				parquet.ReadBufferSize(90 * 1024), // roughly 1.5x the page size in the 'V' column
			}

			f, err := parquet.OpenFile(ctr, int64(len(data)), opts...)
			if err != nil {
				b.Fatalf("open file: %v", err)
			}

			// seek / read through the whole file using Reader
			b.Run("reader", func(b *testing.B) {
				row := make([]benchRow, 1)

				for i, stepSize := range steps {
					name := fmt.Sprintf("step size=%d", stepSize)
					if stepSize == 0 {
						name = "no-seek"
					}
					b.Run(name, func(b *testing.B) {
						ctr.reads.Store(0)

						// benchmark loop: read / seek through the whole file
						b.ResetTimer()
						for b.Loop() {
							r := parquet.NewGenericReader[benchRow](f)

							for j := range numRows {
								if stepSize > 0 { // if seek is zero, we don't seek at all (baseline)
									err = r.SeekToRow(positions[i][j])
									if err != nil {
										if errors.Is(err, io.EOF) {
											break
										}
										b.Fatalf("read row %d: %v", j, err)
									}
								}

								_, err = r.Read(row)
								if err != nil {
									if errors.Is(err, io.EOF) {
										break
									}
									b.Fatalf("read row %d: %v", j, err)
								}
							}
							_ = r.Close()
						}

						b.ReportMetric(float64(ctr.reads.Load())/float64(b.N), "reads/op")
					})
				}
			})

			// seek / read through the whole column 1 using Pages
			b.Run("pages", func(b *testing.B) {
				for i, stepSize := range steps {
					name := fmt.Sprintf("step size=%d", stepSize)
					if stepSize == 0 {
						name = "no-seek"
					}
					b.Run(name, func(b *testing.B) {
						ctr.reads.Store(0)

						b.ResetTimer()
						for b.Loop() {
							// sequentially read all pages of column 1 (baseline)
							if stepSize == 0 {
								for _, rg := range f.RowGroups() {
									pages := rg.ColumnChunks()[1].Pages()
									for {
										_, err := pages.ReadPage()
										if err != nil {
											if errors.Is(err, io.EOF) {
												break
											}
											b.Fatalf("read page: %v", err)
										}
									}
									_ = pages.Close()
								}
								continue
							}

							// read column 1 seeking through rg pages
							var j int
							var rgOffset int64
							for _, rg := range f.RowGroups() {
								pages := rg.ColumnChunks()[1].Pages()

								for {
									pos := positions[i][j] - rgOffset
									if pos >= rg.NumRows() {
										_ = pages.Close()
										rgOffset += rg.NumRows()
										break
									}

									err = pages.SeekToRow(pos)
									if err != nil {
										b.Fatalf("seek page: %v", err)
									}

									_, err := pages.ReadPage()
									if err != nil {
										if errors.Is(err, io.EOF) {
											break
										}
										b.Fatalf("read page: %v", err)
									}
									j++
								}
							}
						}

						b.ReportMetric(float64(ctr.reads.Load())/float64(b.N), "reads/op")
					})
				}
			})
		})
	}
}

func makeSeekBenchFile(t testing.TB, numRows int64) []byte {
	rnd := rand.New(rand.NewSource(1234))
	var buf bytes.Buffer

	w := parquet.NewGenericWriter[benchRow](&buf,
		parquet.MaxRowsPerRowGroup(numRows/3),
	)

	strs := make([]string, 500) // max cardinality
	for i := range strs {
		b := make([]byte, 50+rnd.Intn(50))
		for k := range b {
			b[k] = byte('a' + rnd.Intn(26))
		}
		strs[i] = string(b)
	}

	baseLen := 10
	for i := range numRows {
		if i != 0 && i%50 == 0 { // make pages with varying sizes
			baseLen = 1 + rnd.Intn(75)
		}
		vals := make([]string, baseLen+rnd.Intn(10))
		for j := range vals {
			vals[j] = strs[rnd.Intn(len(strs))]
		}

		_, err := w.Write([]benchRow{{K: fmt.Sprintf("key-%s", strs[rnd.Intn(len(strs))]), V: vals}})
		if err != nil {
			t.Fatalf("write row %d: %v", i, err)
		}
	}

	err := w.Close()
	if err != nil {
		t.Fatalf("close writer: %v", err)
	}

	return buf.Bytes()
}

func readModeToString(m parquet.ReadMode) string {
	switch m {
	case parquet.ReadModeSync:
		return "sync"
	case parquet.ReadModeAsync:
		return "async"
	default:
		return "unknown"
	}
}

// TestEmptyGroup tests reading and writing a struct with an empty group field
func TestEmptyGroup(t *testing.T) {
	type EmptyStruct struct {
		// This struct has no fields, creating an empty GROUP in parquet
	}

	type Record struct {
		ID    int         `parquet:"id"`
		Empty EmptyStruct `parquet:"empty"`
		Name  string      `parquet:"name"`
	}

	// Create some test data
	records := []Record{
		{ID: 1, Name: "Alice"},
		{ID: 2, Name: "Bob"},
		{ID: 3, Name: "Charlie"},
	}

	// Write to parquet
	buf := new(bytes.Buffer)
	writer := parquet.NewGenericWriter[Record](buf)

	n, err := writer.Write(records)
	if err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if n != len(records) {
		t.Fatalf("expected to write %d records, wrote %d", len(records), n)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	t.Logf("Successfully wrote %d bytes", buf.Len())

	// Read back
	reader := parquet.NewGenericReader[Record](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]Record, len(records))
	n, err = reader.Read(readRecords)
	// EOF is expected when all rows have been read
	if err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	if n != len(records) {
		t.Fatalf("expected to read %d records, read %d", len(records), n)
	}

	// Verify data
	for i := range readRecords {
		if readRecords[i].ID != records[i].ID {
			t.Errorf("record %d: expected ID=%d, got %d", i, records[i].ID, readRecords[i].ID)
		}
		if readRecords[i].Name != records[i].Name {
			t.Errorf("record %d: expected Name=%s, got %s", i, records[i].Name, readRecords[i].Name)
		}
	}

	t.Logf("Successfully read back %d records", n)
}

// TestOptionalEmptyGroup tests an optional empty group.
// Note: Optional empty groups cannot preserve nullability information
// since there are no columns to store definition levels.
func TestOptionalEmptyGroup(t *testing.T) {
	type EmptyStruct struct{}

	type Record struct {
		ID    int          `parquet:"id"`
		Empty *EmptyStruct `parquet:"empty,optional"`
		Name  string       `parquet:"name"`
	}

	records := []Record{
		{ID: 1, Empty: &EmptyStruct{}, Name: "Alice"},
		{ID: 2, Empty: nil, Name: "Bob"},
		{ID: 3, Empty: &EmptyStruct{}, Name: "Charlie"},
	}

	buf := new(bytes.Buffer)
	writer := parquet.NewGenericWriter[Record](buf)

	n, err := writer.Write(records)
	if err != nil {
		t.Fatalf("failed to write records: %v", err)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := parquet.NewGenericReader[Record](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]Record, len(records))
	n, err = reader.Read(readRecords)
	// EOF is expected when all rows have been read
	if err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	if n != len(records) {
		t.Fatalf("expected to read %d records, read %d", len(records), n)
	}

	// Verify basic data (ID and Name)
	for i := range readRecords {
		if readRecords[i].ID != records[i].ID {
			t.Errorf("record %d: expected ID=%d, got %d", i, records[i].ID, readRecords[i].ID)
		}
		if readRecords[i].Name != records[i].Name {
			t.Errorf("record %d: expected Name=%s, got %s", i, records[i].Name, readRecords[i].Name)
		}
		// Note: We cannot verify Empty field nullability because empty groups
		// have no columns to store definition levels
	}
}

// TestRepeatedEmptyGroup tests a repeated empty group.
// Note: Repeated empty groups cannot preserve array length information
// since there are no columns to store repetition levels.
func TestRepeatedEmptyGroup(t *testing.T) {
	type EmptyStruct struct{}

	type Record struct {
		ID      int           `parquet:"id"`
		Empties []EmptyStruct `parquet:"empties"`
		Name    string        `parquet:"name"`
	}

	records := []Record{
		{ID: 1, Empties: []EmptyStruct{{}}, Name: "Alice"},
		{ID: 2, Empties: []EmptyStruct{{}, {}}, Name: "Bob"},
		{ID: 3, Empties: nil, Name: "Charlie"},
	}

	buf := new(bytes.Buffer)
	writer := parquet.NewGenericWriter[Record](buf)

	n, err := writer.Write(records)
	if err != nil {
		t.Fatalf("failed to write records: %v", err)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := parquet.NewGenericReader[Record](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]Record, len(records))
	n, err = reader.Read(readRecords)
	// EOF is expected when all rows have been read
	if err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	if n != len(records) {
		t.Fatalf("expected to read %d records, read %d", len(records), n)
	}

	// Verify basic data (ID and Name)
	for i := range readRecords {
		if readRecords[i].ID != records[i].ID {
			t.Errorf("record %d: expected ID=%d, got %d", i, records[i].ID, readRecords[i].ID)
		}
		if readRecords[i].Name != records[i].Name {
			t.Errorf("record %d: expected Name=%s, got %s", i, records[i].Name, readRecords[i].Name)
		}
		// Note: We cannot verify Empties array length because empty groups
		// have no columns to store repetition levels
	}
}

// TestIssue537NegativeRowGroupNumRows verifies that OpenFile rejects a footer
// whose row-group num_rows is negative, rather than letting the value reach
// callers who would panic.
func TestIssue537NegativeRowGroupNumRows(t *testing.T) {
	f, err := os.Open("testdata/malformed/negative_row_group_num_rows.parquet")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	s, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}

	_, err = parquet.OpenFile(f, s.Size())
	if err == nil {
		t.Fatal("OpenFile: expected error for negative row-group num_rows, got nil")
	}
	if !strings.Contains(err.Error(), "num_rows") {
		t.Fatalf("OpenFile: expected num_rows validation error, got %v", err)
	}
}

// TestIssue537MalformedPageHeader verifies that files with corrupted page
// headers return an ErrCorrupted error from ReadPage instead of panicking
// later in the read path.
func TestIssue537MalformedPageHeader(t *testing.T) {
	for _, name := range []string{
		"negative_page_size",      // compressed_page_size < 0
		"num_values_exceeds_data", // header num_values larger than the decoded data can hold
	} {
		t.Run(name, func(t *testing.T) {
			f, err := os.Open("testdata/malformed/" + name + ".parquet")
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()

			s, err := f.Stat()
			if err != nil {
				t.Fatal(err)
			}

			p, err := parquet.OpenFile(f, s.Size())
			if err != nil {
				t.Fatalf("OpenFile: footer is intact, expected success, got %v", err)
			}

			pages := p.RowGroups()[0].ColumnChunks()[0].Pages()
			defer pages.Close()

			_, err = pages.ReadPage()
			if !errors.Is(err, parquet.ErrCorrupted) {
				t.Fatalf("ReadPage: got %v, want error wrapping ErrCorrupted", err)
			}
		})
	}
}

// TestIssue727NegativeNumChildren verifies that OpenFile rejects a footer
// whose schema group declares a negative num_children, rather than panicking
// in columnLoader.open when that count is used to slice the children slab.
//
// The bytes are the 297-byte file from issue #727.
func TestIssue727NegativeNumChildren(t *testing.T) {
	const encoded = "UEFSMRUwGTxIBTAwMDAwFTEwFTAVgDAVMBgCMDA3MDAwMDAwMDAwFTAjMBgEMDAwMDgALDgAMDAWMBkcGSwmMDcwMDAwMDAwMEMwQzAsMTExMTExOSEwMCw4IzAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAxMTExMTE4AjAwMCYwLDk5MTAwMDEwMDA3MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMTgVMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDFDMDAWrjAWMDcwMDAwMDAwMDA5KRgwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMTAwMEMwMTlhMDAwMDAwMB0BAABQQVIx"
	b, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}

	_, err = parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err == nil {
		t.Fatal("OpenFile: expected error for negative num_children, got nil")
	}
	if !strings.Contains(err.Error(), "children") || !strings.Contains(err.Error(), "-25") {
		t.Fatalf("OpenFile: expected a num_children validation error, got %v", err)
	}
}

func TestIssue406(t *testing.T) {
	type Row struct {
		A *string `parquet:"a"`
		B int32   `parquet:"b"`
		C float64 `parquet:"c"`
		D bool    `parquet:"d"`
		E []int32 `parquet:"e,list"`
	}
	rows, err := parquet.ReadFile[Row]("./testdata/datapage_v2.snappy.parquet")
	if err != nil {
		t.Fatalf("failed to read file: %v", err)
	}
	wantD := []bool{true, true, true, false, true}
	for i, row := range rows {
		if got, want := row.D, wantD[i]; got != want {
			t.Errorf("[%d].d: got %v want %v", i, got, want)
		}
	}
}

// pow2BloomFilter is a user-defined BloomFilterColumn: a split block filter
// whose size is rounded up to a power of two (some readers built on Arrow C++
// only accept power-of-two sizes). BloomFilterColumn is an exported interface,
// so implementations other than SplitBlockFilter are expected to work.
type pow2BloomFilter struct {
	parquet.BloomFilterColumn
}

func (f pow2BloomFilter) Size(numValues int64) int {
	size := f.BloomFilterColumn.Size(numValues)
	pow2 := 32
	for pow2 < size {
		pow2 *= 2
	}
	return pow2
}

// A BloomFilterColumn that is not the type returned by SplitBlockFilter must
// still produce a bloom filter header that names the split block algorithm:
// the header is what every reader (including this package) uses to decide
// whether it understands the filter.
func TestBloomFilterCustomColumnWritesAlgorithm(t *testing.T) {
	type Row struct {
		Name string `parquet:"name"`
	}

	rows := make([]Row, 0, 6554)
	for i := range 6554 { // 6554 rows x 10 bits is 257 blocks, rounded up to 512
		rows = append(rows, Row{Name: fmt.Sprintf("name-%d", i)})
	}

	buf := new(bytes.Buffer)
	w := parquet.NewGenericWriter[Row](buf,
		parquet.BloomFilters(pow2BloomFilter{parquet.SplitBlockFilter(10, "name")}),
	)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	pf, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("a file written with a custom bloom filter column must open: %v", err)
	}
	bf := pf.RowGroups()[0].ColumnChunks()[0].BloomFilter()
	if bf == nil {
		t.Fatal("expected a bloom filter on the 'name' column")
	}
	if got, want := bf.Size(), int64(512*32); got != want {
		t.Errorf("bloom filter size: got %d, want %d (power of two)", got, want)
	}
	for _, name := range []string{"name-0", "name-3277", "name-6553"} {
		ok, err := bf.Check(parquet.ValueOf(name))
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Errorf("bloom filter should have matched %q", name)
		}
	}
}

func TestOpenFileHugeSchemaList(t *testing.T) {
	var buf bytes.Buffer
	w := new(thrift.CompactProtocol).NewWriter(&buf)
	// Field 2 is FileMetaData.Schema. The compact field id is also the delta
	// from zero when this is the first field on the wire.
	if err := w.WriteField(thrift.Field{ID: 2, Type: thrift.LIST}); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteList(thrift.List{Size: math.MaxInt32, Type: thrift.STRUCT}); err != nil {
		t.Fatal(err)
	}
	footer := append([]byte(nil), buf.Bytes()...)
	file := make([]byte, 0, 4+len(footer)+8)
	file = append(file, "PAR1"...)
	file = append(file, footer...)
	trailer := make([]byte, 8)
	binary.LittleEndian.PutUint32(trailer[:4], uint32(len(footer)))
	copy(trailer[4:], "PAR1")
	file = append(file, trailer...)

	warm, err := os.ReadFile(filepath.Join("testdata", "list_columns.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parquet.OpenFile(bytes.NewReader(warm), int64(len(warm))); err != nil {
		t.Fatal(err)
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err = parquet.OpenFile(bytes.NewReader(file), int64(len(file)))
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("OpenFile succeeded")
	}
	if !strings.Contains(err.Error(), "exceeds remaining input") {
		t.Fatalf("OpenFile error = %v", err)
	}
	if delta := after.TotalAlloc - before.TotalAlloc; delta > 1<<20 {
		t.Fatalf("OpenFile allocated %d bytes", delta)
	}
}

func BenchmarkOpenFile(b *testing.B) {
	files := []string{
		"list_columns.parquet",
		"alltypes_tiny_pages_plain.parquet",
		"nested_structs.rust.parquet",
		"trace.snappy.parquet",
	}
	for _, name := range files {
		b.Run(name, func(b *testing.B) {
			data, err := os.ReadFile(filepath.Join("testdata", name))
			if err != nil {
				b.Fatal(err)
			}
			r := bytes.NewReader(data)
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				r.Reset(data)
				f, err := parquet.OpenFile(r, int64(len(data)))
				if err != nil {
					b.Fatal(err)
				}
				if f.NumRows() < 0 {
					b.Fatal(f.NumRows())
				}
			}
		})
	}
}

type bloomPrefetchReader struct {
	*bytes.Reader
	offsets             map[int64]bool
	sections            [][2]int64
	active, peak, calls atomic.Int32
	release             chan struct{}
	failAt              int64
	err                 error
}

func (r *bloomPrefetchReader) SetBloomFilterSection(offset, length int64) {
	r.sections = append(r.sections, [2]int64{offset, length})
}

func (r *bloomPrefetchReader) ReadAt(p []byte, off int64) (int, error) {
	if r.offsets[off] {
		n := r.active.Add(1)
		defer r.active.Add(-1)
		for old := r.peak.Load(); n > old; old = r.peak.Load() {
			if r.peak.CompareAndSwap(old, n) {
				break
			}
		}
		if r.calls.Add(1) == 4 && r.release != nil {
			close(r.release)
		}
		if r.release != nil {
			select {
			case <-r.release:
			case <-time.After(5 * time.Second):
				return 0, errors.New("bloom reads did not overlap")
			}
		}
		if off == r.failAt {
			return 0, r.err
		}
	}
	return r.Reader.ReadAt(p, off)
}

func TestOpenFileAsyncBloomPrefetch(t *testing.T) {
	type row struct{ A, B int64 }
	var buf bytes.Buffer
	if err := parquet.Write(&buf, make([]row, 5), parquet.MaxRowsPerRowGroup(1), parquet.BloomFilters(parquet.SplitBlockFilter(10, "A"), parquet.SplitBlockFilter(10, "B"))); err != nil {
		t.Fatal(err)
	}
	size := int64(buf.Len())
	offsets := make(map[int64]bool)
	newReader := func() *bloomPrefetchReader {
		return &bloomPrefetchReader{Reader: bytes.NewReader(buf.Bytes()), offsets: offsets}
	}
	baseline := newReader()
	if _, err := parquet.OpenFile(baseline, size); err != nil {
		t.Fatal(err)
	}
	for _, section := range baseline.sections {
		offsets[section[0]] = true
	}
	if len(offsets) != 10 {
		t.Fatalf("got %d filters, want 10", len(offsets))
	}
	for _, tc := range []struct {
		name     string
		mode     parquet.ReadMode
		prefetch bool
		peak     int32
	}{
		{"sync", parquet.ReadModeSync, true, 1},
		{"headers", parquet.ReadModeAsync, false, 1},
		{"async", parquet.ReadModeAsync, true, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newReader()
			// Hold the first reads until all four are in flight.
			if tc.peak > 1 {
				r.release = make(chan struct{})
			}
			f, err := parquet.OpenFile(r, size, parquet.FileReadMode(tc.mode), parquet.PrefetchBloomFilters(tc.prefetch))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(r.sections, baseline.sections) {
				t.Fatalf("sections %v, want %v", r.sections, baseline.sections)
			}
			if got := r.peak.Load(); got != tc.peak {
				t.Fatalf("peak %d, want %d", got, tc.peak)
			}
			if tc.prefetch {
				for _, g := range f.RowGroups() {
					for _, c := range g.ColumnChunks() {
						if hit, err := c.BloomFilter().Check(parquet.Int64Value(0)); err != nil || !hit {
							t.Fatalf("check = %v, %v", hit, err)
						}
					}
				}
			}
			if got := r.calls.Load(); got != 10 {
				t.Fatalf("got %d reads, want 10", got)
			}
		})
	}
	r := newReader()
	r.err = errors.New("read failed")
	r.failAt = baseline.sections[5][0]
	_, err := parquet.OpenFile(r, size, parquet.FileReadMode(parquet.ReadModeAsync), parquet.PrefetchBloomFilters(true))
	if !errors.Is(err, r.err) || r.active.Load() != 0 || !slices.Equal(r.sections, baseline.sections[:5]) {
		t.Fatalf("error %v, active %d, sections %v", err, r.active.Load(), r.sections)
	}
}
