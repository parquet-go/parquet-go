package parquet

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

// TestFilePagesSeekToRowEmptyOffsetIndex tests that SeekToRow(0) returns nil
// (not ErrSeekOutOfRange) when the offset index exists but has no page
// locations. This happens with 0-row row groups written by other Parquet
// implementations (e.g., arrow-go) that still include OffsetIndex metadata.
func TestFilePagesSeekToRowEmptyOffsetIndex(t *testing.T) {
	chunk := &FileColumnChunk{
		file: &File{config: DefaultFileConfig()},
		chunk: &format.ColumnChunk{
			MetaData: format.ColumnMetaData{
				DataPageOffset:      0,
				TotalCompressedSize: 0,
			},
		},
	}
	// Store an offset index with zero page locations.
	chunk.offsetIndex.Store(&FileOffsetIndex{
		index: &format.OffsetIndex{
			PageLocations: []format.PageLocation{},
		},
	})

	var fp FilePages
	fp.chunk = chunk
	fp.section = *io.NewSectionReader(emptyReaderAt{}, 0, 0)

	// SeekToRow(0) should succeed for a 0-row row group.
	if err := fp.SeekToRow(0); err != nil {
		t.Fatalf("SeekToRow(0) with empty offset index: got %v, want nil", err)
	}

	// SeekToRow(1) should still fail.
	if err := fp.SeekToRow(1); err != ErrSeekOutOfRange {
		t.Fatalf("SeekToRow(1) with empty offset index: got %v, want %v", err, ErrSeekOutOfRange)
	}
}

// TestFilePagesSeekToRowEmptyOffsetIndexResetsSkip verifies that SeekToRow(0)
// on an empty offset index resets f.skip to 0. This matters when a prior seek
// set skip to a non-zero value (e.g., on a different column in the same row
// group); without the reset, ReadPage could try to slice into an empty page
// using the stale skip value.
func TestFilePagesSeekToRowEmptyOffsetIndexResetsSkip(t *testing.T) {
	chunk := &FileColumnChunk{
		file: &File{config: DefaultFileConfig()},
		chunk: &format.ColumnChunk{
			MetaData: format.ColumnMetaData{
				DataPageOffset:      0,
				TotalCompressedSize: 0,
			},
		},
	}
	chunk.offsetIndex.Store(&FileOffsetIndex{
		index: &format.OffsetIndex{
			PageLocations: []format.PageLocation{},
		},
	})

	var fp FilePages
	fp.chunk = chunk
	fp.section = *io.NewSectionReader(emptyReaderAt{}, 0, 0)

	// Simulate a stale skip from a prior seek.
	fp.skip = 42

	if err := fp.SeekToRow(0); err != nil {
		t.Fatalf("SeekToRow(0): got %v, want nil", err)
	}
	if fp.skip != 0 {
		t.Fatalf("after SeekToRow(0): skip = %d, want 0", fp.skip)
	}
}

type emptyReaderAt struct{}

func (emptyReaderAt) ReadAt(p []byte, off int64) (int, error) { return 0, io.EOF }

// TestReadFileWithTrailingZeroRowRowGroup is an end-to-end test that constructs
// a parquet file with a trailing 0-row row group (as produced by arrow-go
// compaction pipelines) and verifies that reading through all row groups with
// ReadRows completes without error.
//
// The file layout mimics the production scenario:
//   - Row group 0: N rows of data with page index metadata
//   - Row group 1: 0 rows with empty OffsetIndex/ColumnIndex metadata
func TestReadFileWithTrailingZeroRowRowGroup(t *testing.T) {
	// Step 1: Write a normal parquet file with some data.
	type TestRow struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"`
	}
	testRows := []TestRow{
		{ID: 1, Name: "alice"},
		{ID: 2, Name: "bob"},
		{ID: 3, Name: "charlie"},
	}

	var buf bytes.Buffer
	w := NewWriter(&buf)
	for i := range testRows {
		if err := w.Write(&testRows[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Step 2: Re-open the file, decode the footer, and inject a trailing
	// 0-row row group with offset index metadata.
	data := buf.Bytes()
	patchedData := injectEmptyRowGroup(t, data)

	// Step 3: Open the patched file and read through all row groups.
	reader := bytes.NewReader(patchedData)
	f, err := OpenFile(reader, int64(len(patchedData)))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}

	rowGroups := f.RowGroups()
	if len(rowGroups) != 2 {
		t.Fatalf("expected 2 row groups, got %d", len(rowGroups))
	}

	// The first row group should have 3 rows.
	if n := rowGroups[0].NumRows(); n != 3 {
		t.Fatalf("row group 0: expected 3 rows, got %d", n)
	}
	// The second row group should have 0 rows.
	if n := rowGroups[1].NumRows(); n != 0 {
		t.Fatalf("row group 1: expected 0 rows, got %d", n)
	}

	// Read all rows from each row group using NewRowGroupRowReader, which is
	// the code path that triggers SeekToRow(0) on the first ReadRows call.
	totalRows := 0
	for i, rg := range rowGroups {
		reader := NewRowGroupRowReader(rg)
		defer reader.Close()

		rowBuf := make([]Row, 10)
		for {
			n, err := reader.ReadRows(rowBuf)
			totalRows += n
			if err != nil {
				if err == io.EOF {
					break
				}
				t.Fatalf("row group %d: ReadRows: %v", i, err)
			}
		}
	}

	if totalRows != 3 {
		t.Fatalf("expected 3 total rows, got %d", totalRows)
	}
}

// injectEmptyRowGroup takes a valid parquet file's bytes and returns a new file
// with an additional trailing 0-row row group that has column and offset index
// metadata (empty page locations). This mimics files produced by arrow-go's
// compaction pipeline.
func injectEmptyRowGroup(t *testing.T, data []byte) []byte {
	t.Helper()

	// Parse footer size from the last 8 bytes: [4-byte footer size][PAR1]
	n := len(data)
	footerSize := int(binary.LittleEndian.Uint32(data[n-8 : n-4]))
	footerData := data[n-8-footerSize : n-8]

	var proto thrift.CompactProtocol
	var meta format.FileMetaData
	if err := thrift.Unmarshal(&proto, footerData, &meta); err != nil {
		t.Fatalf("unmarshal footer: %v", err)
	}

	if len(meta.RowGroups) == 0 {
		t.Fatal("expected at least 1 row group in source file")
	}

	// Clone the column structure from the first row group to build the
	// empty row group. We need the same number of columns with the same
	// type/path metadata so the schema lines up.
	srcRG := meta.RowGroups[0]
	numCols := len(srcRG.Columns)

	emptyColumns := make([]format.ColumnChunk, numCols)
	for i := range numCols {
		emptyColumns[i] = format.ColumnChunk{
			MetaData: format.ColumnMetaData{
				Type:         srcRG.Columns[i].MetaData.Type,
				Encoding:     srcRG.Columns[i].MetaData.Encoding,
				PathInSchema: srcRG.Columns[i].MetaData.PathInSchema,
				Codec:        srcRG.Columns[i].MetaData.Codec,
				// Point data offset at the start of the first row group's data
				// (a valid offset in the file). No data will actually be read
				// for a 0-row row group.
				DataPageOffset:        srcRG.Columns[i].MetaData.DataPageOffset,
				TotalCompressedSize:   0,
				TotalUncompressedSize: 0,
				NumValues:             0,
			},
		}
	}

	emptyRG := format.RowGroup{
		Columns:       emptyColumns,
		TotalByteSize: 0,
		NumRows:       0,
		Ordinal:       int16(len(meta.RowGroups)),
	}
	meta.RowGroups = append(meta.RowGroups, emptyRG)

	// Now we need to rebuild the page index section. We'll write:
	// [original data pages] [column indexes] [offset indexes] [footer] [footer size + PAR1]
	//
	// The original file layout is:
	// [PAR1] [row group data] [column indexes] [offset indexes] [footer] [4-byte footer size] [PAR1]
	//
	// We figure out where the page index section starts from the first row group's
	// column metadata.
	pageIndexStart := int64(n) // default: end of file if no page index
	for _, col := range srcRG.Columns {
		if col.ColumnIndexOffset > 0 && col.ColumnIndexOffset < pageIndexStart {
			pageIndexStart = col.ColumnIndexOffset
		}
		if col.OffsetIndexOffset > 0 && col.OffsetIndexOffset < pageIndexStart {
			pageIndexStart = col.OffsetIndexOffset
		}
	}

	// Start building the new file: keep everything up to the page index section.
	var out bytes.Buffer
	out.Write(data[:pageIndexStart])

	// Write column indexes for all row groups.
	encoder := thrift.NewEncoder(proto.NewWriter(&out))
	baseOffset := pageIndexStart

	// Re-encode column indexes for the original row group(s)
	for i := range len(meta.RowGroups) - 1 {
		rg := &meta.RowGroups[i]
		for j := range rg.Columns {
			col := &rg.Columns[j]
			// Read original column index data
			origOffset := col.ColumnIndexOffset
			origLength := int64(col.ColumnIndexLength)
			if origOffset == 0 || origLength == 0 {
				continue
			}
			var ci format.ColumnIndex
			if err := thrift.Unmarshal(&proto, data[origOffset:origOffset+origLength], &ci); err != nil {
				t.Fatalf("unmarshal column index [%d][%d]: %v", i, j, err)
			}

			col.ColumnIndexOffset = baseOffset + int64(out.Len()) - pageIndexStart
			before := out.Len()
			if err := encoder.Encode(&ci); err != nil {
				t.Fatalf("encode column index: %v", err)
			}
			col.ColumnIndexLength = int32(out.Len() - before)
		}
	}

	// Write empty column indexes for the trailing 0-row row group
	emptyRGIdx := len(meta.RowGroups) - 1
	for j := range meta.RowGroups[emptyRGIdx].Columns {
		col := &meta.RowGroups[emptyRGIdx].Columns[j]
		emptyCI := format.ColumnIndex{}
		col.ColumnIndexOffset = baseOffset + int64(out.Len()) - pageIndexStart
		before := out.Len()
		if err := encoder.Encode(&emptyCI); err != nil {
			t.Fatalf("encode empty column index: %v", err)
		}
		col.ColumnIndexLength = int32(out.Len() - before)
	}

	// Write offset indexes for the original row group(s)
	for i := range len(meta.RowGroups) - 1 {
		rg := &meta.RowGroups[i]
		for j := range rg.Columns {
			col := &rg.Columns[j]
			origOffset := col.OffsetIndexOffset
			origLength := int64(col.OffsetIndexLength)
			if origOffset == 0 || origLength == 0 {
				continue
			}
			var oi format.OffsetIndex
			if err := thrift.Unmarshal(&proto, data[origOffset:origOffset+origLength], &oi); err != nil {
				t.Fatalf("unmarshal offset index [%d][%d]: %v", i, j, err)
			}

			col.OffsetIndexOffset = baseOffset + int64(out.Len()) - pageIndexStart
			before := out.Len()
			if err := encoder.Encode(&oi); err != nil {
				t.Fatalf("encode offset index: %v", err)
			}
			col.OffsetIndexLength = int32(out.Len() - before)
		}
	}

	// Write empty offset indexes for the trailing 0-row row group (0 page locations)
	for j := range meta.RowGroups[emptyRGIdx].Columns {
		col := &meta.RowGroups[emptyRGIdx].Columns[j]
		emptyOI := format.OffsetIndex{
			PageLocations: []format.PageLocation{}, // key: empty page locations
		}
		col.OffsetIndexOffset = baseOffset + int64(out.Len()) - pageIndexStart
		before := out.Len()
		if err := encoder.Encode(&emptyOI); err != nil {
			t.Fatalf("encode empty offset index: %v", err)
		}
		col.OffsetIndexLength = int32(out.Len() - before)
	}

	// Write the footer (FileMetaData)
	footerStart := out.Len()
	if err := encoder.Encode(&meta); err != nil {
		t.Fatalf("encode footer: %v", err)
	}
	newFooterSize := out.Len() - footerStart

	// Write footer size + magic
	var trailer [8]byte
	binary.LittleEndian.PutUint32(trailer[:4], uint32(newFooterSize))
	copy(trailer[4:], "PAR1")
	out.Write(trailer[:])

	return out.Bytes()
}

func newDictionaryPageHeader(body int32) []byte {
	header := format.PageHeader{
		Type:                 format.DictionaryPage,
		UncompressedPageSize: body,
		CompressedPageSize:   body,
	}
	var buf bytes.Buffer
	proto := thrift.CompactProtocol{}
	if err := thrift.NewEncoder(proto.NewWriter(&buf)).Encode(&header); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func dictionaryFilePages(t *testing.T, data []byte) FilePages {
	t.Helper()
	var fp FilePages
	fp.chunk = &FileColumnChunk{column: &Column{path: columnPath{"", "values"}}}
	fp.dictionary = Int32Type.NewDictionary(0, 0, encoding.Int32Values(nil))
	fp.rbuf = bufio.NewReader(bytes.NewReader(data))
	return fp
}

func TestReadPageDiscardShortDictionaryPage(t *testing.T) {
	fp := dictionaryFilePages(t, newDictionaryPageHeader(8))
	_, err := fp.ReadPage()
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("ReadPage: got %v, want a short read", err)
	}
}

func TestReadPageDiscardDuplicateDictionaryPage(t *testing.T) {
	body := []byte{1, 2, 3, 4}
	data := append(newDictionaryPageHeader(int32(len(body))), body...)
	fp := dictionaryFilePages(t, data)
	_, err := fp.ReadPage()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("ReadPage after discarding the dictionary page: got %v, want EOF", err)
	}
}

func buildSingleColumnParquet(t *testing.T, version int32, numRows, numValues, dictOffset, dataOffset int64, writeEmptyDictPage bool) []byte {
	t.Helper()

	var out bytes.Buffer
	out.WriteString("PAR1")

	var proto thrift.CompactProtocol
	enc := thrift.NewEncoder(proto.NewWriter(&out))

	var chunkSize int64
	if writeEmptyDictPage {
		dictHeader := format.PageHeader{
			Type:                 format.DictionaryPage,
			UncompressedPageSize: 0,
			CompressedPageSize:   0,
			DictionaryPageHeader: thrift.New(format.DictionaryPageHeader{
				NumValues: 0,
				Encoding:  format.Plain,
			}),
		}
		before := out.Len()
		if err := enc.Encode(&dictHeader); err != nil {
			t.Fatalf("encode dictionary page header: %v", err)
		}
		chunkSize = int64(out.Len() - before)
	}

	encodings := []format.Encoding{format.Plain}
	if dictOffset != 0 {
		if version == 2 {
			encodings = []format.Encoding{format.Plain, format.RLEDictionary}
		} else {
			encodings = []format.Encoding{format.Plain, format.PlainDictionary}
		}
	}

	meta := format.FileMetaData{
		Version: version,
		Schema: []format.SchemaElement{
			{
				Name:        "schema",
				NumChildren: thrift.New(int32(1)),
			},
			{
				Name:           "x",
				Type:           thrift.New(format.Int64),
				RepetitionType: thrift.New(format.Optional),
			},
		},
		NumRows: numRows,
		RowGroups: []format.RowGroup{
			{
				NumRows:       numRows,
				TotalByteSize: chunkSize,
				Columns: []format.ColumnChunk{
					{
						FileOffset: dictOffset,
						MetaData: format.ColumnMetaData{
							Type:                  format.Int64,
							Encoding:              encodings,
							PathInSchema:          []string{"x"},
							Codec:                 format.Uncompressed,
							NumValues:             numValues,
							TotalUncompressedSize: chunkSize,
							TotalCompressedSize:   chunkSize,
							DataPageOffset:        dataOffset,
							DictionaryPageOffset:  dictOffset,
						},
					},
				},
			},
		},
	}

	footerStart := out.Len()
	if err := enc.Encode(&meta); err != nil {
		t.Fatalf("encode footer: %v", err)
	}
	footerSize := out.Len() - footerStart

	var trailer [8]byte
	binary.LittleEndian.PutUint32(trailer[:4], uint32(footerSize))
	copy(trailer[4:], "PAR1")
	out.Write(trailer[:])
	return out.Bytes()
}

func TestEmptyDictionaryColumnChunk(t *testing.T) {
	type row struct {
		X *int64 `parquet:"x,optional"`
	}

	cases := []struct {
		name               string
		version            int32
		dictOffset         int64
		dataOffset         int64
		writeEmptyDictPage bool
	}{
		{
			name:               "v1_dict4_data0",
			version:            1,
			dictOffset:         4,
			dataOffset:         0,
			writeEmptyDictPage: true,
		},
		{
			name:               "v2_dict4_data0",
			version:            2,
			dictOffset:         4,
			dataOffset:         0,
			writeEmptyDictPage: true,
		},
		{
			name:               "v1_dict4_data0_zero_size",
			version:            1,
			dictOffset:         4,
			dataOffset:         0,
			writeEmptyDictPage: false,
		},
		{
			name:               "v1_dict4_data4_control",
			version:            1,
			dictOffset:         4,
			dataOffset:         4,
			writeEmptyDictPage: true,
		},
		{
			name:               "v1_no_dict_data0",
			version:            1,
			dictOffset:         0,
			dataOffset:         0,
			writeEmptyDictPage: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := buildSingleColumnParquet(t, tc.version, 0, 0, tc.dictOffset, tc.dataOffset, tc.writeEmptyDictPage)

			rows, err := Read[row](bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("Read: got err=%v, want nil", err)
			}
			if len(rows) != 0 {
				t.Fatalf("Read: got %d rows, want 0", len(rows))
			}

			f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("OpenFile: %v", err)
			}

			r := NewGenericReader[row](f)
			defer r.Close()
			n, err := r.Read(make([]row, 4))
			if n != 0 || err != io.EOF {
				t.Fatalf("GenericReader.Read: got n=%d err=%v, want n=0 err=EOF", n, err)
			}

			chunk := f.RowGroups()[0].ColumnChunks()[0]

			pages := chunk.Pages()
			if p, err := pages.ReadPage(); p != nil || err != io.EOF {
				pages.Close()
				t.Fatalf("Pages.ReadPage: got p=%v err=%v, want nil, EOF", p, err)
			}
			if err := pages.Close(); err != nil {
				t.Fatalf("Pages.Close: %v", err)
			}

			for _, seekRow := range []int64{0, 5} {
				p := chunk.Pages()
				if err := p.SeekToRow(seekRow); err != nil {
					p.Close()
					t.Fatalf("Pages.SeekToRow(%d): got %v, want nil", seekRow, err)
				}
				if page, err := p.ReadPage(); page != nil || err != io.EOF {
					p.Close()
					t.Fatalf("Pages.ReadPage after SeekToRow(%d): got page=%v err=%v, want nil, EOF", seekRow, page, err)
				}
				if err := p.Close(); err != nil {
					t.Fatalf("Pages.Close: %v", err)
				}
			}
		})
	}
}

func TestNonEmptyCorruptDataPageOffsetFails(t *testing.T) {
	type row struct {
		X *int64 `parquet:"x,optional"`
	}

	cases := []struct {
		name       string
		numRows    int64
		numValues  int64
		dictOffset int64
		dataOffset int64
	}{
		{
			name:       "non_empty_values",
			numRows:    1,
			numValues:  1,
			dictOffset: 4,
			dataOffset: 0,
		},
		{
			// A row group with rows but no values in the column chunk is
			// corrupt, not an empty column chunk.
			name:       "inconsistent_nonzero_rows_zero_values",
			numRows:    1,
			numValues:  0,
			dictOffset: 4,
			dataOffset: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := buildSingleColumnParquet(t, 1, tc.numRows, tc.numValues, tc.dictOffset, tc.dataOffset, true)

			if _, err := Read[row](bytes.NewReader(data), int64(len(data))); err == nil {
				t.Fatal("Read on corrupt chunk: got nil error, want error")
			}

			f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("OpenFile: %v", err)
			}

			r := NewGenericReader[row](f)
			defer r.Close()
			if _, err := r.Read(make([]row, 4)); err == nil {
				t.Fatal("GenericReader.Read on corrupt chunk: got nil error, want error")
			}

			pages := f.RowGroups()[0].ColumnChunks()[0].Pages()
			defer pages.Close()
			if err := pages.SeekToRow(0); err == nil {
				t.Fatal("Pages.SeekToRow(0) on corrupt chunk: got nil error, want error")
			}
		})
	}
}

func TestReadPageIndexReorderedAndGapped(t *testing.T) {
	type row struct {
		A int32 `parquet:"a"`
		B int32 `parquet:"b"`
	}

	var src bytes.Buffer
	w := NewGenericWriter[row](&src, PageBufferSize(1))
	for _, r := range []row{{A: 10, B: 100}, {A: 20, B: 200}} {
		if _, err := w.Write([]row{r}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	orig := src.Bytes()

	rewriteWithLayout := func(t *testing.T, gap int, reverse bool) []byte {
		t.Helper()
		n := len(orig)
		footerSize := int(binary.LittleEndian.Uint32(orig[n-8 : n-4]))
		var proto thrift.CompactProtocol
		var meta format.FileMetaData
		if err := thrift.Unmarshal(&proto, orig[n-8-footerSize:n-8], &meta); err != nil {
			t.Fatal(err)
		}

		cols := meta.RowGroups[0].Columns
		ciBytes := make([][]byte, len(cols))
		oiBytes := make([][]byte, len(cols))
		pageIndexStart := int64(n)
		for i := range cols {
			ciBytes[i] = orig[cols[i].ColumnIndexOffset : cols[i].ColumnIndexOffset+int64(cols[i].ColumnIndexLength)]
			oiBytes[i] = orig[cols[i].OffsetIndexOffset : cols[i].OffsetIndexOffset+int64(cols[i].OffsetIndexLength)]
			pageIndexStart = min(pageIndexStart, cols[i].ColumnIndexOffset, cols[i].OffsetIndexOffset)
		}

		var out bytes.Buffer
		out.Write(orig[:pageIndexStart])

		order := []int{0, 1}
		if reverse {
			order = []int{1, 0}
		}
		for idx, colIdx := range order {
			if idx > 0 && gap > 0 {
				out.Write(make([]byte, gap))
			}
			cols[colIdx].ColumnIndexOffset = int64(out.Len())
			out.Write(ciBytes[colIdx])
			cols[colIdx].ColumnIndexLength = int32(len(ciBytes[colIdx]))
		}
		for idx, colIdx := range order {
			if idx > 0 && gap > 0 {
				out.Write(make([]byte, gap))
			}
			cols[colIdx].OffsetIndexOffset = int64(out.Len())
			out.Write(oiBytes[colIdx])
			cols[colIdx].OffsetIndexLength = int32(len(oiBytes[colIdx]))
		}

		footerStart := out.Len()
		encoder := thrift.NewEncoder(proto.NewWriter(&out))
		if err := encoder.Encode(&meta); err != nil {
			t.Fatal(err)
		}
		var trailer [8]byte
		binary.LittleEndian.PutUint32(trailer[:4], uint32(out.Len()-footerStart))
		copy(trailer[4:], "PAR1")
		out.Write(trailer[:])
		return out.Bytes()
	}

	cases := []struct {
		name    string
		gap     int
		reverse bool
	}{
		{name: "reordered", gap: 0, reverse: true},
		{name: "small gap", gap: 64, reverse: false},
		{name: "large gap", gap: (1 << 20) + 64, reverse: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := rewriteWithLayout(t, tc.gap, tc.reverse)
			f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("OpenFile: %v", err)
			}
			chunks := f.RowGroups()[0].ColumnChunks()
			for i, wantMin := range []int32{10, 100} {
				ci, err := chunks[i].ColumnIndex()
				if err != nil {
					t.Fatalf("col %d ColumnIndex(): %v", i, err)
				}
				if got := ci.MinValue(0).Int32(); got != wantMin {
					t.Errorf("col %d page 0 min = %d, want %d", i, got, wantMin)
				}
				oi, err := chunks[i].OffsetIndex()
				if err != nil {
					t.Fatalf("col %d OffsetIndex(): %v", i, err)
				}
				if oi.NumPages() != 2 {
					t.Errorf("col %d OffsetIndex NumPages = %d, want 2", i, oi.NumPages())
				}
			}
		})
	}
}

func TestReadPageIndexMalformedBounds(t *testing.T) {
	type row struct {
		A int32 `parquet:"a"`
	}
	var src bytes.Buffer
	w := NewGenericWriter[row](&src)
	if _, err := w.Write([]row{{A: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	orig := src.Bytes()

	n := len(orig)
	footerSize := int(binary.LittleEndian.Uint32(orig[n-8 : n-4]))
	var proto thrift.CompactProtocol
	var baseMeta format.FileMetaData
	if err := thrift.Unmarshal(&proto, orig[n-8-footerSize:n-8], &baseMeta); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name   string
		mutate func(c *format.ColumnChunk)
	}{
		{
			name:   "negative column index offset",
			mutate: func(c *format.ColumnChunk) { c.ColumnIndexOffset = -1 },
		},
		{
			name:   "negative column index length",
			mutate: func(c *format.ColumnChunk) { c.ColumnIndexLength = -1 },
		},
		{
			name:   "column index past eof",
			mutate: func(c *format.ColumnChunk) { c.ColumnIndexOffset = int64(len(orig)); c.ColumnIndexLength = 16 },
		},
		{
			name:   "column index offset overflow",
			mutate: func(c *format.ColumnChunk) { c.ColumnIndexOffset = math.MaxInt64 - 4; c.ColumnIndexLength = 16 },
		},
		{
			name:   "negative offset index offset",
			mutate: func(c *format.ColumnChunk) { c.OffsetIndexOffset = -1 },
		},
		{
			name:   "negative offset index length",
			mutate: func(c *format.ColumnChunk) { c.OffsetIndexLength = -1 },
		},
		{
			name:   "offset index past eof",
			mutate: func(c *format.ColumnChunk) { c.OffsetIndexOffset = int64(len(orig)); c.OffsetIndexLength = 16 },
		},
		{
			name:   "offset index offset overflow",
			mutate: func(c *format.ColumnChunk) { c.OffsetIndexOffset = math.MaxInt64 - 4; c.OffsetIndexLength = 16 },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			meta := baseMeta
			meta.RowGroups = append([]format.RowGroup(nil), baseMeta.RowGroups...)
			meta.RowGroups[0].Columns = append([]format.ColumnChunk(nil), baseMeta.RowGroups[0].Columns...)
			tc.mutate(&meta.RowGroups[0].Columns[0])

			f := &File{
				metadata: meta,
				reader:   bytes.NewReader(orig),
				size:     int64(len(orig)),
			}
			if _, _, err := f.ReadPageIndex(); err == nil {
				t.Fatalf("ReadPageIndex() = nil, want error")
			}
		})
	}
}

func TestFileSortingColumnsWithUnsupportedAnnotation(t *testing.T) {
	type row struct {
		Group int32
		Stamp [12]byte
		ID    int32
	}
	var data bytes.Buffer
	// 255 and 256 in little endian are sorted as timestamps, but not as bytes.
	err := Write(&data, []row{{Stamp: [12]byte{255}}, {Stamp: [12]byte{0, 1}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		order []int32
		want  []SortingColumn
	}{
		{"first", []int32{1, 2}, nil},
		{"middle", []int32{0, 1, 2}, []SortingColumn{Ascending("Group")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := data.Bytes()
			start := len(original) - 8 - int(binary.LittleEndian.Uint32(original[len(original)-8:]))
			var meta format.FileMetaData
			var proto thrift.CompactProtocol
			if err := thrift.Unmarshal(&proto, original[start:len(original)-8], &meta); err != nil {
				t.Fatal(err)
			}
			meta.Schema[2].LogicalType = *Timestamp(Millisecond).Type().LogicalType()
			for _, idx := range tc.order {
				meta.RowGroups[0].SortingColumns = append(meta.RowGroups[0].SortingColumns, format.SortingColumn{ColumnIdx: idx})
			}
			footer, err := thrift.Marshal(&proto, &meta)
			if err != nil {
				t.Fatal(err)
			}
			b := append(bytes.Clone(original[:start]), footer...)
			b = binary.LittleEndian.AppendUint32(b, uint32(len(footer)))
			b = append(b, "PAR1"...)
			f, err := OpenFile(bytes.NewReader(b), int64(len(b)))
			if err != nil {
				t.Fatal(err)
			}
			if got := f.RowGroups()[0].SortingColumns(); !EqualSortingColumns(got, tc.want) {
				t.Fatalf("sorting columns = %v, want %v", got, tc.want)
			}
			var copied bytes.Buffer
			w := NewWriter(&copied, f.Schema())
			if _, err := w.WriteRowGroup(f.RowGroups()[0]); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			rows, err := Read[row](bytes.NewReader(copied.Bytes()), int64(copied.Len()))
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 2 || rows[0].Stamp != [12]byte{255} || rows[1].Stamp != [12]byte{0, 1} {
				t.Fatalf("unexpected rows after WriteRowGroup: %v", rows)
			}
		})
	}
}

func TestColumnChunkBufferSize(t *testing.T) {
	const mib = 1 << 20

	tests := []struct {
		name       string
		bufferSize int
		chunkSize  int64
		want       int
	}{
		{"unknown chunk size", 4 * mib, 0, 4 * mib},
		{"negative chunk size", 4 * mib, -1, 4 * mib},
		{"tiny chunk uses minimum", 4 * mib, 1, defaultReadBufferSize},
		{"chunk below minimum", 4 * mib, defaultReadBufferSize - 1, defaultReadBufferSize},
		{"exact power of two", 4 * mib, 64 << 10, 64 << 10},
		{"rounds up to power of two", 4 * mib, 64<<10 + 1, 128 << 10},
		{"chunk just below buffer size", 4 * mib, 4*mib - 1, 4 * mib},
		{"chunk equal to buffer size", 4 * mib, 4 * mib, 4 * mib},
		{"chunk larger than buffer size", 4 * mib, 100 * mib, 4 * mib},
		{"non power of two buffer caps result", 3 * mib, 3*mib - 1, 3 * mib},
		{"buffer below minimum is respected", 1024, 10, 1024},
		// Values near math.MaxInt exercise the signed shift overflow on
		// 64-bit as well as 32-bit. The next power of two does not fit in
		// a positive int (1<<63, or 1<<31 on 32-bit) and must saturate at
		// the configured size instead of collapsing to 4 KiB.
		{"saturates at MaxInt", math.MaxInt, int64(math.MaxInt) - 1, math.MaxInt},
		{"saturates just above last positive power of two", math.MaxInt, int64(1)<<(bits.UintSize-2) + 1, math.MaxInt},
		{"saturates when buffer is between chunk and power of two", 1<<(bits.UintSize-2) + 8192, int64(1)<<(bits.UintSize-2) + 1, 1<<(bits.UintSize-2) + 8192},
		{"last positive power of two", math.MaxInt, int64(1) << (bits.UintSize - 2), 1 << (bits.UintSize - 2)},
		{"rounds up to last positive power of two", math.MaxInt, int64(1)<<(bits.UintSize-2) - 1, 1 << (bits.UintSize - 2)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := columnChunkBufferSize(test.bufferSize, test.chunkSize); got != test.want {
				t.Errorf("columnChunkBufferSize(%d, %d) = %d, want %d",
					test.bufferSize, test.chunkSize, got, test.want)
			}
		})
	}
}

// TestFilePagesInitUsesColumnChunkBufferSize guards the call site in
// FilePages.init. TestColumnChunkBufferSize only calls the helper; this test
// fails if init stops sizing the bufio.Reader with columnChunkBufferSize.
func TestFilePagesInitUsesColumnChunkBufferSize(t *testing.T) {
	const (
		readBufferSize = 4 << 20 // 4 MiB, larger than either column chunk
		nrows          = 10000
	)

	type row struct {
		N    int64 `parquet:"n"`
		Flag bool  `parquet:"flag"`
	}
	rows := make([]row, nrows)
	for i := range rows {
		rows[i] = row{N: int64(i), Flag: i%2 == 0}
	}

	var buf bytes.Buffer
	if err := Write(&buf, rows); err != nil {
		t.Fatal(err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()), ReadBufferSize(readBufferSize))
	if err != nil {
		t.Fatal(err)
	}

	reader := NewGenericReader[row](f)
	gotRows := make([]row, 0, len(rows))
	scratch := make([]row, 64)
	for {
		n, err := reader.Read(scratch)
		gotRows = append(gotRows, scratch[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			t.Fatal("Read returned no rows and no error")
		}
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if len(gotRows) != len(rows) {
		t.Fatalf("read %d rows, want %d", len(gotRows), len(rows))
	}
	for i := range rows {
		if gotRows[i] != rows[i] {
			t.Fatalf("row %d = %+v, want %+v", i, gotRows[i], rows[i])
		}
	}

	rowGroups := f.RowGroups()
	if len(rowGroups) != 1 {
		t.Fatalf("row groups = %d, want 1", len(rowGroups))
	}
	chunks := rowGroups[0].ColumnChunks()
	if len(chunks) != 2 {
		t.Fatalf("columns = %d, want 2", len(chunks))
	}

	check := func(t *testing.T, chunk ColumnChunk, kind Kind, accept func(chunkSize int64, want int)) {
		t.Helper()
		cc, ok := chunk.(*FileColumnChunk)
		if !ok {
			t.Fatalf("column chunk type = %T, want *FileColumnChunk", chunk)
		}
		if got := cc.Type().Kind(); got != kind {
			t.Fatalf("column kind = %s, want %s", got, kind)
		}

		chunkSize := cc.chunk.MetaData.TotalCompressedSize
		want := columnChunkBufferSize(readBufferSize, chunkSize)
		accept(chunkSize, want)

		opened := cc.Pages()
		defer opened.Close()
		pages, ok := opened.(*FilePages)
		if !ok {
			t.Fatalf("Pages() = %T, want *FilePages", opened)
		}

		switch kind {
		case Int64:
			got := readPageColumn(t, pages, Value.Int64)
			if len(got) != nrows {
				t.Fatalf("read %d int64 values, want %d", len(got), nrows)
			}
			for i, v := range got {
				if v != int64(i) {
					t.Fatalf("value %d = %d, want %d", i, v, i)
				}
			}
		case Boolean:
			got := readPageColumn(t, pages, Value.Boolean)
			if len(got) != nrows {
				t.Fatalf("read %d bool values, want %d", len(got), nrows)
			}
			for i, v := range got {
				if v != (i%2 == 0) {
					t.Fatalf("value %d = %v, want %v", i, v, i%2 == 0)
				}
			}
		default:
			t.Fatalf("unexpected kind %s", kind)
		}

		if pages.rbuf == nil {
			t.Fatal("FilePages.rbuf is nil after init")
		}
		if got := pages.bufferSize; got != want {
			t.Errorf("FilePages.bufferSize = %d, want %d (ReadBufferSize %d, chunk %d)", got, want, readBufferSize, chunkSize)
		}
		if got := pages.rbuf.Size(); got != want {
			t.Errorf("bufio.Reader size = %d, want %d (ReadBufferSize %d, chunk %d)", got, want, readBufferSize, chunkSize)
		}
	}

	t.Run("int64", func(t *testing.T) {
		check(t, chunks[0], Int64, func(chunkSize int64, want int) {
			if chunkSize <= defaultReadBufferSize || chunkSize >= readBufferSize {
				t.Fatalf("chunk size %d is not strictly between %d and %d", chunkSize, defaultReadBufferSize, readBufferSize)
			}
			// Distinct from both the 4 KiB floor and the configured size, so
			// a hardcoded buffer in FilePages.init cannot satisfy the check.
			if want <= defaultReadBufferSize || want >= readBufferSize {
				t.Fatalf("columnChunkBufferSize(%d, %d) = %d, want a size strictly between the two", readBufferSize, chunkSize, want)
			}
		})
	})
	t.Run("bool", func(t *testing.T) {
		check(t, chunks[1], Boolean, func(chunkSize int64, want int) {
			if chunkSize <= 0 || chunkSize >= int64(defaultReadBufferSize) {
				t.Fatalf("chunk size %d is not below %d", chunkSize, defaultReadBufferSize)
			}
			if want != defaultReadBufferSize {
				t.Fatalf("columnChunkBufferSize(%d, %d) = %d, want %d", readBufferSize, chunkSize, want, defaultReadBufferSize)
			}
		})
	})
}

func readPageColumn[T any](t *testing.T, pages *FilePages, value func(Value) T) []T {
	t.Helper()
	var out []T
	buf := make([]Value, 128)
	for {
		page, err := pages.ReadPage()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("ReadPage: %v", err)
		}
		values := page.Values()
		for {
			n, err := values.ReadValues(buf)
			for _, v := range buf[:n] {
				out = append(out, value(v))
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				Release(page)
				t.Fatalf("ReadValues: %v", err)
			}
			if n == 0 {
				Release(page)
				t.Fatal("ReadValues returned no values and no error")
			}
		}
		Release(page)
	}
}

type recordedRead struct {
	off int64
	n   int
}

type recordingReaderAt struct {
	reader io.ReaderAt
	reads  []recordedRead
	errAt  func(off int64, n int) (int, error)
}

func (r *recordingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.reads = append(r.reads, recordedRead{off: off, n: len(p)})
	if r.errAt != nil {
		return r.errAt(off, len(p))
	}
	return r.reader.ReadAt(p, off)
}

// readerAtFunc is an io.ReaderAt backed by a function, used to simulate
// readers that violate the io.ReaderAt contract.
type readerAtFunc func(p []byte, off int64) (int, error)

func (f readerAtFunc) ReadAt(p []byte, off int64) (int, error) { return f(p, off) }

func TestOptimisticFileReaderAt(t *testing.T) {
	data := []byte("0123456789abcdefghij") // 20 bytes
	const offset = 12

	newReader := func() (*optimisticFileReaderAt, *recordingReaderAt) {
		rec := &recordingReaderAt{reader: bytes.NewReader(data)}
		return &optimisticFileReaderAt{
			reader: rec,
			offset: offset,
			footer: data[offset:],
		}, rec
	}

	t.Run("inside footer", func(t *testing.T) {
		r, rec := newReader()
		buf := make([]byte, 4)
		n, err := r.ReadAt(buf, 14)
		if err != nil || n != 4 || string(buf) != "efgh" {
			t.Fatalf("ReadAt = (%d, %q, %v), want (4, %q, nil)", n, buf, err, "efgh")
		}
		if len(rec.reads) != 0 {
			t.Fatalf("underlying reads = %v, want none", rec.reads)
		}
	})

	t.Run("inside footer past eof", func(t *testing.T) {
		r, rec := newReader()
		buf := make([]byte, 8)
		n, err := r.ReadAt(buf, 16)
		if err != io.EOF || n != 4 || string(buf[:n]) != "ghij" {
			t.Fatalf("ReadAt = (%d, %q, %v), want (4, %q, io.EOF)", n, buf[:n], err, "ghij")
		}
		if len(rec.reads) != 0 {
			t.Fatalf("underlying reads = %v, want none", rec.reads)
		}
	})

	t.Run("at or past eof", func(t *testing.T) {
		r, rec := newReader()
		buf := make([]byte, 4)
		for _, off := range []int64{20, 25} {
			n, err := r.ReadAt(buf, off)
			if err != io.EOF || n != 0 {
				t.Fatalf("ReadAt(off=%d) = (%d, %v), want (0, io.EOF)", off, n, err)
			}
		}
		if len(rec.reads) != 0 {
			t.Fatalf("underlying reads = %v, want none", rec.reads)
		}
	})

	t.Run("before footer", func(t *testing.T) {
		r, rec := newReader()
		buf := make([]byte, 8)
		n, err := r.ReadAt(buf, 4)
		if err != nil || n != 8 || string(buf) != "456789ab" {
			t.Fatalf("ReadAt = (%d, %q, %v), want (8, %q, nil)", n, buf, err, "456789ab")
		}
		wantReads := []recordedRead{{off: 4, n: 8}}
		if len(rec.reads) != 1 || rec.reads[0] != wantReads[0] {
			t.Fatalf("underlying reads = %v, want %v", rec.reads, wantReads)
		}
	})

	t.Run("straddling offset within eof", func(t *testing.T) {
		r, rec := newReader()
		buf := make([]byte, 10)
		n, err := r.ReadAt(buf, 8)
		if err != nil || n != 10 || string(buf) != "89abcdefgh" {
			t.Fatalf("ReadAt = (%d, %q, %v), want (10, %q, nil)", n, buf, err, "89abcdefgh")
		}
		wantReads := []recordedRead{{off: 8, n: 4}}
		if len(rec.reads) != 1 || rec.reads[0] != wantReads[0] {
			t.Fatalf("underlying reads = %v, want %v", rec.reads, wantReads)
		}
	})

	t.Run("straddling offset past eof", func(t *testing.T) {
		r, rec := newReader()
		buf := make([]byte, 16)
		n, err := r.ReadAt(buf, 8)
		if err != io.EOF || n != 12 || string(buf[:n]) != "89abcdefghij" {
			t.Fatalf("ReadAt = (%d, %q, %v), want (12, %q, io.EOF)", n, buf[:n], err, "89abcdefghij")
		}
		wantReads := []recordedRead{{off: 8, n: 4}}
		if len(rec.reads) != 1 || rec.reads[0] != wantReads[0] {
			t.Fatalf("underlying reads = %v, want %v", rec.reads, wantReads)
		}
	})

	t.Run("straddling offset underlying error", func(t *testing.T) {
		sentinel := errors.New("disk read failed")
		rec := &recordingReaderAt{
			errAt: func(off int64, n int) (int, error) {
				return 2, sentinel
			},
		}
		r := &optimisticFileReaderAt{
			reader: rec,
			offset: offset,
			footer: data[offset:],
		}
		buf := bytes.Repeat([]byte{'X'}, 10)
		n, err := r.ReadAt(buf, 8)
		if !errors.Is(err, sentinel) || n != 2 {
			t.Fatalf("ReadAt = (%d, %v), want (2, %v)", n, err, sentinel)
		}
		if string(buf[4:]) != "XXXXXX" {
			t.Fatalf("suffix buffer was modified on error: %q", buf[4:])
		}
	})

	// A straddling prefix ends at the optimistic buffer, so it is not EOF.
	// Readers that return the full prefix together with an error must not
	// fail the read; the suffix comes from the buffer.
	t.Run("straddling full prefix with error", func(t *testing.T) {
		sentinel := errors.New("spurious")
		tests := []struct {
			name    string
			bufLen  int
			retErr  error
			wantN   int
			wantErr error
			want    string
		}{
			{name: "within eof io.EOF", bufLen: 10, retErr: io.EOF, wantN: 10, want: "89abcdefgh"},
			{name: "within eof other", bufLen: 10, retErr: sentinel, wantN: 10, want: "89abcdefgh"},
			{name: "past eof io.EOF", bufLen: 16, retErr: io.EOF, wantN: 12, wantErr: io.EOF, want: "89abcdefghij"},
			{name: "past eof other", bufLen: 16, retErr: sentinel, wantN: 12, wantErr: io.EOF, want: "89abcdefghij"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				calls := 0
				r := &optimisticFileReaderAt{
					reader: readerAtFunc(func(p []byte, off int64) (int, error) {
						calls++
						if off < 0 || off > int64(len(data)) {
							t.Fatalf("ReadAt off=%d len=%d", off, len(p))
						}
						n := copy(p, data[off:])
						return n, tt.retErr
					}),
					offset: offset,
					footer: data[offset:],
				}
				buf := make([]byte, tt.bufLen)
				n, err := r.ReadAt(buf, 8)
				if n != tt.wantN || !errors.Is(err, tt.wantErr) || string(buf[:n]) != tt.want {
					t.Fatalf("ReadAt = (%d, %q, %v), want (%d, %q, %v)", n, buf[:n], err, tt.wantN, tt.want, tt.wantErr)
				}
				if calls != 1 {
					t.Fatalf("underlying reads = %d, want 1", calls)
				}
			})
		}
	})

	// io.ReaderAt requires a non-nil error when n < len(p). A prefix read
	// that stops early with a nil error must surface io.ErrUnexpectedEOF
	// and must not fill the rest of the call from the optimistic buffer.
	t.Run("straddling short prefix", func(t *testing.T) {
		sentinel := errors.New("disk read failed")
		tests := []struct {
			name    string
			readN   int
			readErr error
			wantErr error
		}{
			{name: "nil error", readN: 2, readErr: nil, wantErr: io.ErrUnexpectedEOF},
			{name: "zero nil error", readN: 0, readErr: nil, wantErr: io.ErrUnexpectedEOF},
			{name: "short io.EOF", readN: 2, readErr: io.EOF, wantErr: io.EOF},
			{name: "short other", readN: 2, readErr: sentinel, wantErr: sentinel},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				calls := 0
				r := &optimisticFileReaderAt{
					reader: readerAtFunc(func(p []byte, off int64) (int, error) {
						calls++
						n := min(tt.readN, len(p))
						for i := range n {
							p[i] = 'Q'
						}
						return n, tt.readErr
					}),
					offset: offset,
					footer: data[offset:],
				}
				buf := bytes.Repeat([]byte{'X'}, 10)
				n, err := r.ReadAt(buf, 8)
				if n != tt.readN || !errors.Is(err, tt.wantErr) {
					t.Fatalf("ReadAt = (%d, %v), want (%d, %v)", n, err, tt.readN, tt.wantErr)
				}
				if tt.readN > 0 && buf[0] != 'Q' {
					t.Fatalf("prefix byte = %q, want Q", buf[0])
				}
				if string(buf[tt.readN:]) != strings.Repeat("X", len(buf)-tt.readN) {
					t.Fatalf("bytes past the short read were modified: %q", buf[tt.readN:])
				}
				if calls != 1 {
					t.Fatalf("underlying reads = %d, want 1", calls)
				}
			})
		}
	})

	t.Run("negative offset", func(t *testing.T) {
		r, rec := newReader()
		buf := make([]byte, 4)
		_, err := r.ReadAt(buf, -1)
		if err == nil {
			t.Fatal("ReadAt(off=-1) = nil, want error")
		}
		wantReads := []recordedRead{{off: -1, n: 4}}
		if len(rec.reads) != 1 || rec.reads[0] != wantReads[0] {
			t.Fatalf("underlying reads = %v, want %v", rec.reads, wantReads)
		}
	})
}

type sectionRange struct {
	set    bool
	offset int64
	length int64
}

type sectionRecordingReaderAt struct {
	reader       io.ReaderAt
	reads        []recordedRead
	magicFooter  sectionRange
	footer       sectionRange
	columnIndex  sectionRange
	offsetIndex  sectionRange
	bloomFilters []sectionRange
}

func (r *sectionRecordingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.reads = append(r.reads, recordedRead{off: off, n: len(p)})
	return r.reader.ReadAt(p, off)
}

func (r *sectionRecordingReaderAt) SetMagicFooterSection(offset, length int64) {
	r.magicFooter = sectionRange{set: true, offset: offset, length: length}
}

func (r *sectionRecordingReaderAt) SetFooterSection(offset, length int64) {
	r.footer = sectionRange{set: true, offset: offset, length: length}
}

func (r *sectionRecordingReaderAt) SetColumnIndexSection(offset, length int64) {
	r.columnIndex = sectionRange{set: true, offset: offset, length: length}
}

func (r *sectionRecordingReaderAt) SetOffsetIndexSection(offset, length int64) {
	r.offsetIndex = sectionRange{set: true, offset: offset, length: length}
}

func (r *sectionRecordingReaderAt) SetBloomFilterSection(offset, length int64) {
	r.bloomFilters = append(r.bloomFilters, sectionRange{set: true, offset: offset, length: length})
}

func TestOpenFileOptimisticReadSectionHooksAndSuffixReuse(t *testing.T) {
	type row struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"`
	}

	var buf bytes.Buffer
	w := NewGenericWriter[row](&buf,
		PageBufferSize(64),
		BloomFilters(
			SplitBlockFilter(10, "id"),
			SplitBlockFilter(10, "name"),
		),
	)
	for i := range 200 {
		if _, err := w.Write([]row{{ID: int64(i), Name: "value"}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	size := int64(len(data))

	baseline := &sectionRecordingReaderAt{reader: bytes.NewReader(data)}
	if _, err := OpenFile(baseline, size, SkipMagicBytes(true)); err != nil {
		t.Fatalf("baseline OpenFile: %v", err)
	}
	if !baseline.magicFooter.set || !baseline.footer.set || !baseline.columnIndex.set || !baseline.offsetIndex.set || len(baseline.bloomFilters) < 2 {
		t.Fatalf("expected all sections to be recorded in baseline: magic=%+v footer=%+v colIdx=%+v offIdx=%+v bloom=%+v",
			baseline.magicFooter, baseline.footer, baseline.columnIndex, baseline.offsetIndex, baseline.bloomFilters)
	}

	// Pick buffer sizes that exercise:
	// 1. Entire file covered by optimistic read (footer + indexes + bloom filter all in buffer).
	// 2. Partial footer coverage (footer fallback straddles optimistic offset).
	// 3. Partial column-index coverage (footer in buffer, column index straddles optimistic offset).
	partialFooterBuf := int(baseline.footer.length/2) + 8
	if partialFooterBuf <= 8 || int64(partialFooterBuf) >= baseline.footer.length+8 {
		t.Fatalf("unexpected footer length %d for partial footer test", baseline.footer.length)
	}
	partialColIdxBuf := int(size - (baseline.columnIndex.offset + baseline.columnIndex.length/2))
	if partialColIdxBuf <= int(baseline.footer.length+8) || int64(partialColIdxBuf) >= size {
		t.Fatalf("unexpected column index layout: colIdx=%+v size=%d", baseline.columnIndex, size)
	}

	cases := []struct {
		name           string
		readBufferSize int
		checkReads     func(t *testing.T, optimisticOffset int64, reads []recordedRead)
	}{
		{
			name:           "full_file_buffer",
			readBufferSize: int(size),
			checkReads: func(t *testing.T, optimisticOffset int64, reads []recordedRead) {
				// All sections (footer, column index, offset index, bloom filter)
				// are served from the single optimistic read with no follow-up reads.
				if len(reads) != 1 {
					t.Errorf("reads = %v, want only the single optimistic read", reads)
				}
			},
		},
		{
			name:           "partial_footer_buffer",
			readBufferSize: partialFooterBuf,
			checkReads: func(t *testing.T, optimisticOffset int64, reads []recordedRead) {
				wantFooterPrefix := recordedRead{
					off: baseline.footer.offset,
					n:   int(optimisticOffset - baseline.footer.offset),
				}
				if len(reads) < 2 || reads[1] != wantFooterPrefix {
					t.Errorf("footer fallback read = %v, want %+v", reads[1:], wantFooterPrefix)
				}
			},
		},
		{
			name:           "partial_column_index_buffer",
			readBufferSize: partialColIdxBuf,
			checkReads: func(t *testing.T, optimisticOffset int64, reads []recordedRead) {
				// Footer and offset index are fully inside the optimistic buffer;
				// the first follow-up read must be the unbuffered column-index prefix.
				wantColIdxPrefix := recordedRead{
					off: baseline.columnIndex.offset,
					n:   int(optimisticOffset - baseline.columnIndex.offset),
				}
				if len(reads) < 2 || reads[1] != wantColIdxPrefix {
					t.Errorf("column index read = %v, want first follow-up %+v", reads[1:], wantColIdxPrefix)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &sectionRecordingReaderAt{reader: bytes.NewReader(data)}
			f, err := OpenFile(rec, size,
				OptimisticRead(true),
				SkipMagicBytes(true),
				ReadBufferSize(tc.readBufferSize),
			)
			if err != nil {
				t.Fatalf("OpenFile: %v", err)
			}

			if rec.magicFooter != baseline.magicFooter {
				t.Errorf("SetMagicFooterSection = %+v, want %+v", rec.magicFooter, baseline.magicFooter)
			}
			if rec.footer != baseline.footer {
				t.Errorf("SetFooterSection = %+v, want %+v", rec.footer, baseline.footer)
			}
			if rec.columnIndex != baseline.columnIndex {
				t.Errorf("SetColumnIndexSection = %+v, want %+v", rec.columnIndex, baseline.columnIndex)
			}
			if rec.offsetIndex != baseline.offsetIndex {
				t.Errorf("SetOffsetIndexSection = %+v, want %+v", rec.offsetIndex, baseline.offsetIndex)
			}
			if !slices.Equal(rec.bloomFilters, baseline.bloomFilters) {
				t.Errorf("SetBloomFilterSection = %+v, want %+v", rec.bloomFilters, baseline.bloomFilters)
			}

			// First read is the optimistic tail read [optimisticOffset, size).
			optimisticOffset := size - int64(tc.readBufferSize)
			if len(rec.reads) == 0 || rec.reads[0] != (recordedRead{off: optimisticOffset, n: tc.readBufferSize}) {
				t.Fatalf("first read = %v, want {off:%d n:%d}", rec.reads, optimisticOffset, tc.readBufferSize)
			}
			tc.checkReads(t, optimisticOffset, rec.reads)
			// No subsequent read should re-read bytes already fetched in [optimisticOffset, size).
			for i, rd := range rec.reads[1:] {
				if rd.off+int64(rd.n) > optimisticOffset {
					t.Errorf("read[%d] = {off:%d n:%d} overlaps already-fetched tail starting at %d",
						i+1, rd.off, rd.n, optimisticOffset)
				}
			}

			// Sanity-check that opened metadata, page indexes, and rows are intact.
			if got := f.NumRows(); got != 200 {
				t.Errorf("NumRows() = %d, want 200", got)
			}
			if len(f.ColumnIndexes()) != 2 || len(f.OffsetIndexes()) != 2 {
				t.Errorf("page indexes = (%d, %d), want (2, 2)", len(f.ColumnIndexes()), len(f.OffsetIndexes()))
			}
		})
	}
}

type bloomFilterWrappedChunk struct{ ColumnChunk }
type bloomFilterWrappedRowGroup struct {
	RowGroup
	columns []ColumnChunk
}

func (g bloomFilterWrappedRowGroup) ColumnChunks() []ColumnChunk { return g.columns }

func TestMultiRowGroupBloomFilterCache(t *testing.T) {
	type row struct {
		ID int64 `parquet:"id"`
	}
	key := bytes.Repeat([]byte{1}, 16)
	for _, rowCount := range []int{512, 32768} {
		for _, groupCount := range []int{2, 8} {
			for _, wrapped := range []bool{false, true} {
				for _, gzip := range []bool{false, true} {
					var outputs [2]bytes.Buffer
					options := []WriterOption{
						WithEncryption(&EncryptionConfig{FooterKey: key, EncryptedFooter: true}),
						BloomFilters(SplitBlockFilter(10, "id")),
					}
					if gzip {
						options = append(options, BloomFilterCompression(&Gzip))
					}
					rows := make([]row, rowCount)
					for i := range rows {
						rows[i].ID = int64(i + 1)
					}
					for i, values := range [][]row{rows, {{ID: int64(rowCount + 1)}}} {
						if err := Write(&outputs[i], values, options...); err != nil {
							t.Fatal(err)
						}
					}
					for _, shape := range []string{"flat", "async", "nested", "converted", "merged"} {
						for _, missing := range []bool{false, true} {
							t.Run(fmt.Sprintf("rows=%d/groups=%d/wrapped=%t/gzip=%t/%s/missing=%t", rowCount, groupCount, wrapped, gzip, shape, missing), func(t *testing.T) {
								chunks := make([]*FileColumnChunk, groupCount)
								groups := make([]RowGroup, len(chunks))
								for i := range groups {
									output := &outputs[0]
									if i == len(groups)-1 {
										output = &outputs[1]
									}
									reader := bytes.NewReader(output.Bytes())
									var acquisitions atomic.Int32
									offset := int64(-1)
									once := readerAtFunc(func(p []byte, off int64) (int, error) {
										if off == offset && acquisitions.Add(1) > 1 {
											return 0, io.ErrUnexpectedEOF
										}
										return reader.ReadAt(p, off)
									})
									file, err := OpenFile(once, int64(output.Len()), WithDecryption(schemeKeys{footer: key}))
									if err != nil {
										t.Fatal(err)
									}
									groups[i] = file.RowGroups()[0]
									chunks[i] = groups[i].ColumnChunks()[0].(*FileColumnChunk)
									// A successful acquisition is readable only once. Eager
									// discovery must not discard it and require a replay.
									offset = chunks[i].chunk.MetaData.BloomFilterOffset
									if wrapped {
										columns := slices.Clone(groups[i].ColumnChunks())
										for j, column := range columns {
											columns[j] = bloomFilterWrappedChunk{column}
										}
										groups[i] = bloomFilterWrappedRowGroup{groups[i], columns}
									}
									if shape == "async" {
										groups[i] = AsyncRowGroup(groups[i])
									}
								}
								if missing {
									buffer := NewGenericBuffer[row]()
									if _, err := buffer.Write([]row{{ID: int64(rowCount + 2)}}); err != nil {
										t.Fatal(err)
									}
									groups = append(groups, buffer)
								}
								group := MultiRowGroup(groups...)
								if shape == "merged" {
									var err error
									group, err = MergeRowGroups(groups, SchemaOf(new(row)))
									if err != nil {
										t.Fatal(err)
									}
								}
								if shape == "nested" {
									group = MultiRowGroup(group, groups[0])
								}
								if shape == "converted" {
									target := SchemaOf(new(struct {
										ID int64  `parquet:"id"`
										Z  *int64 `parquet:"z,optional"`
									}))
									conversion, err := Convert(target, group.Schema())
									if err != nil {
										t.Fatal(err)
									}
									converted := ConvertRowGroup(group, conversion)
									group = MultiRowGroup(converted, converted)
								}
								filter := group.ColumnChunks()[0].BloomFilter()
								if filter == nil {
									t.Fatal("BloomFilter() = nil for a combined column")
								}
								if missing {
									total := 0
									for _, chunk := range chunks {
										total += bloomFilterBackingSize(t, chunk.bloomFilter.Load())
									}
									if total != 0 {
										t.Errorf("availability retained %d unused bloom backing bytes", total)
									}
								}
								if !missing {
									if n := bloomFilterBackingSize(t, filter); n != 0 {
										t.Errorf("availability retained %d unused bloom backing bytes", n)
									}
									ready := make(chan struct{})
									release, done := make(chan struct{}), make(chan struct{})
									go func(held BloomFilter) {
										defer close(done)
										close(ready)
										<-release
										if ok, err := held.Check(Int64Value(1)); err != nil || !ok {
											t.Errorf("held Check(1) = %t, %v", ok, err)
										}
									}(filter)
									<-ready
									t.Cleanup(func() { close(release); <-done })
									// Reacquiring through the embedded ColumnChunk must
									// also leave the constituent filters unloaded.
									filter = filter.(ColumnChunk).BloomFilter()
								}
								for _, chunk := range chunks {
									if chunk.bloomFilter.Load() != nil {
										t.Error("availability check cached an unused encrypted bloom filter")
									}
								}
								// Keep another getter's live reference across the
								// combined filter's next consumption.
								if gzip && shape == "flat" && !missing {
									ready := make(chan *FileBloomFilter)
									release, done := make(chan struct{}), make(chan struct{})
									go func() {
										defer close(done)
										held, err := chunks[0].BloomFilterFrom(chunks[0].file.reader)
										if err != nil {
											t.Error(err)
										}
										ready <- held
										<-release
										if held != nil {
											if ok, err := held.Check(Int64Value(int64(rowCount))); err != nil || !ok {
												t.Errorf("held Check(%d) = %t, %v", rowCount, ok, err)
											}
										}
									}()
									held := <-ready
									t.Cleanup(func() { close(release); <-done })
									acquired := filter.(multiBloomFilter).chunks[0].BloomFilter()
									if acquired != held {
										t.Error("combined consumer did not use the winning cached filter")
									}
								}
								// Only the next actual consumer should populate the cache.
								if ok, err := filter.Check(Int64Value(1)); err != nil || !ok {
									t.Errorf("Check(1) = %t, %v", ok, err)
								}
								if chunks[0].bloomFilter.Load() == nil || chunks[len(chunks)-1].bloomFilter.Load() != nil {
									t.Error("early hit did not cache only the consumed filter")
								}
								if missing {
									if ok, err := filter.Check(Int64Value(int64(rowCount + 2))); err != nil || !ok {
										t.Errorf("Check(%d) = %t, %v for a value in the unfiltered group", rowCount+2, ok, err)
									}
								} else {
									if got, want := bloomFilterBackingSize(t, filter), bloomFilterBackingSize(t, chunks[0].bloomFilter.Load()); got != want {
										t.Errorf("first hit retained %d bloom backing bytes, want only the consumed %d", got, want)
									}
									if ok, err := filter.Check(Int64Value(int64(rowCount + 1))); err != nil || !ok {
										t.Errorf("later Check(%d) = %t, %v", rowCount+1, ok, err)
									}
									if chunks[len(chunks)-1].bloomFilter.Load() == nil {
										t.Error("later hit did not consume its filter")
									}
									if ok, err := filter.Check(Int64Value(int64(rowCount))); err != nil || !ok {
										t.Errorf("carried-over Check(%d) = %t, %v", rowCount, ok, err)
									}
								}
							})
						}
					}
				}
			}
		}
	}
}

// Inspect storage without calling getters, Size or Check: those can consume
// filter acquisitions. A new owner must be added explicitly to this walk.
func bloomFilterBackingSize(t *testing.T, filter BloomFilter) int {
	t.Helper()
	seen := make(map[*bytes.Reader]bool)
	var chunkBytes func(ColumnChunk) int
	var filterBytes func(BloomFilter) int
	chunkBytes = func(chunk ColumnChunk) int {
		switch c := chunk.(type) {
		case *FileColumnChunk:
			return filterBytes(c.bloomFilter.Load())
		case bloomFilterWrappedChunk:
			return chunkBytes(c.ColumnChunk)
		case *asyncColumnChunk:
			return chunkBytes(c.ColumnChunk)
		case *convertedColumnChunk:
			return chunkBytes(c.chunk)
		case *multiColumnChunk:
			n := 0
			for _, child := range c.chunks {
				n += chunkBytes(child)
			}
			return n
		default:
			t.Fatalf("unrecognized bloom chunk owner %T", chunk)
			return 0
		}
	}
	filterBytes = func(filter BloomFilter) int {
		if filter == nil {
			return 0
		}
		if combined, ok := filter.(multiBloomFilter); ok {
			return chunkBytes(combined.multiColumnChunk)
		}
		if value := reflect.ValueOf(filter); value.Kind() == reflect.Pointer && value.IsNil() {
			return 0
		}
		if outer, ok := filter.(interface {
			Outer() (io.ReaderAt, int64, int64)
		}); ok {
			reader, _, _ := outer.Outer()
			if bits, ok := reader.(*bytes.Reader); ok && !seen[bits] {
				seen[bits] = true
				return reflect.ValueOf(bits).Elem().FieldByName("s").Cap()
			}
			return 0
		}
		t.Fatalf("unrecognized bloom filter owner %T", filter)
		return 0
	}
	return filterBytes(filter)
}

func TestWriterFileIndexes(t *testing.T) {
	type row struct {
		Key   string
		Value int64
	}
	var buf bytes.Buffer
	w := NewGenericWriter[row](&buf, MaxRowsPerRowGroup(1))
	for _, rows := range [][]row{{{"a", 1}, {"bb", 2}}, {{"ccc", 3}}, nil} {
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		file := openTestFile(t, buf.Bytes())
		view := w.File()
		if got, want := view.OffsetIndexes(), file.OffsetIndexes(); !reflect.DeepEqual(got, want) {
			t.Errorf("OffsetIndexes() = %+v, want %+v", got, want)
		}
		if got, want := view.ColumnIndexes(), file.ColumnIndexes(); !reflect.DeepEqual(got, want) {
			t.Errorf("ColumnIndexes() = %+v, want %+v", got, want)
		}
		buf.Reset()
		w.Reset(&buf)
	}
}

func TestWriterFileSkippedBounds(t *testing.T) {
	type row struct {
		Key   int64
		Value *int64
	}
	// Only the all-null page in the last group has a column index.
	n := int64(7)
	rows := []row{{1, &n}, {2, &n}, {3, nil}}
	var buf bytes.Buffer
	w := NewWriter(&buf, MaxRowsPerRowGroup(1), SkipPageBounds("Key"), SkipPageBounds("Value"))
	for _, batch := range [][]row{rows, rows[:2]} {
		for _, r := range batch {
			if err := w.Write(r); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		file := openTestFile(t, buf.Bytes())
		if got, want := w.File().ColumnIndexes(), file.ColumnIndexes(); !reflect.DeepEqual(got, want) {
			t.Errorf("ColumnIndexes() = %+v, want %+v", got, want)
		}
		buf.Reset()
		w.Reset(&buf)
	}
}

func TestWriterFileResetLeavesCallerDataIntact(t *testing.T) {
	src := writeCopyTestFile(t, []copyTestRow{{ID: 1}})
	src.ColumnIndexes()[2].NaNCounts = []int64{0}
	var buf bytes.Buffer
	w := NewGenericWriter[copyTestRow](&buf)
	// Exercise both a single group and an earlier group copied from a file.
	for _, copyGroup := range []bool{false, true} {
		write := func() {
			t.Helper()
			if copyGroup {
				if _, err := w.WriteRowGroup(src.RowGroups()[0]); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := w.Write([]copyTestRow{{ID: 2}}); err != nil {
				t.Fatal(err)
			}
		}
		buf.Reset()
		w.Reset(&buf)
		write()
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		want := openTestFile(t, bytes.Clone(buf.Bytes()))
		view := w.File()
		offsets := view.OffsetIndexes()
		columns := view.ColumnIndexes()

		// Concurrent readers must not write to shared page bounds.
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() { view.ColumnIndexes() })
		}
		wg.Wait()

		buf.Reset()
		w.Reset(&buf)
		if !reflect.DeepEqual(columns, want.ColumnIndexes()) || !reflect.DeepEqual(offsets, want.OffsetIndexes()) {
			t.Fatalf("saved indexes after Reset: columns %+v, offsets %+v", columns, offsets)
		}
		write()
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if got := w.File().OffsetIndexes(); got != nil {
			t.Errorf("OffsetIndexes() after Flush, before Close = %+v, want nil", got)
		}
		// Neither the saved slices nor their first group's nested values
		// may overwrite the next file's committed indexes.
		clear(columns[0].MinValues[0])
		clear(columns[0].MaxValues[0])
		if copyGroup {
			if len(columns[2].NaNCounts) != 1 {
				t.Fatal("missing NaN count for copied group")
			}
			columns[2].NaNCounts[0] = 1
		}
		clear(columns)
		clear(offsets)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		got := openTestFile(t, buf.Bytes())
		if !reflect.DeepEqual(got.ColumnIndexes(), want.ColumnIndexes()) {
			t.Errorf("second file column indexes = %+v, want %+v", got.ColumnIndexes(), want.ColumnIndexes())
		}
		if !reflect.DeepEqual(got.OffsetIndexes(), want.OffsetIndexes()) {
			t.Errorf("second file offset indexes = %+v, want %+v", got.OffsetIndexes(), want.OffsetIndexes())
		}
	}
}

func TestWriterFileColumnIndexesConcurrentWithRowGroups(t *testing.T) {
	type row struct{ ID int64 }
	w := NewGenericWriter[row](io.Discard)
	if _, err := w.Write([]row{{ID: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// RowGroups fills in the ordinal even for a single row group.
	view := w.File()
	var wg sync.WaitGroup
	wg.Go(func() { view.RowGroups() })
	wg.Go(func() { view.ColumnIndexes() })
	wg.Wait()
}
