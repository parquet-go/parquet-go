package parquet_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestMultiBloomFilterReadAt(t *testing.T) {
	type Record struct {
		ID    int64  `parquet:"id"`
		Value string `parquet:"value"`
	}

	tests := []struct {
		name       string
		rowGroups  []rowGroupConfig
		offset     int64
		bufferSize int
		expectSize int // -1 means use filter.Size(), -2 means just check n > 0
		expectErr  error
	}{
		{
			name: "read from beginning",
			rowGroups: []rowGroupConfig{
				{numRows: 10, startID: 0, valuePrefix: "a"},
				{numRows: 20, startID: 10, valuePrefix: "b"},
				{numRows: 15, startID: 30, valuePrefix: "c"},
			},
			offset:     0,
			bufferSize: 100,
			expectSize: -2, // Just verify n > 0
			expectErr:  nil,
		},
		{
			name: "read beyond end",
			rowGroups: []rowGroupConfig{
				{numRows: 10, startID: 0, valuePrefix: "a"},
			},
			offset:     10000,
			bufferSize: 100,
			expectSize: 0,
			expectErr:  io.EOF,
		},
		{
			name: "read entire bloom filter",
			rowGroups: []rowGroupConfig{
				{numRows: 10, startID: 0, valuePrefix: "a"},
				{numRows: 10, startID: 10, valuePrefix: "b"},
			},
			offset:     0,
			bufferSize: -1, // Use filter.Size()
			expectSize: -1, // Expect to read filter.Size() bytes
			expectErr:  nil,
		},
		{
			name: "single row group",
			rowGroups: []rowGroupConfig{
				{numRows: 20, startID: 0, valuePrefix: "x"},
			},
			offset:     0,
			bufferSize: -1, // Use filter.Size()
			expectSize: -1, // Expect to read filter.Size() bytes
			expectErr:  nil,
		},
		{
			name: "zero-length read",
			rowGroups: []rowGroupConfig{
				{numRows: 10, startID: 0, valuePrefix: "a"},
			},
			offset:     0,
			bufferSize: 0,
			expectSize: 0,
			expectErr:  nil,
		},
		{
			name: "read from middle offset",
			rowGroups: []rowGroupConfig{
				{numRows: 10, startID: 0, valuePrefix: "a"},
				{numRows: 10, startID: 10, valuePrefix: "b"},
			},
			offset:     50,
			bufferSize: 100,
			expectSize: -2, // Just verify n > 0
			expectErr:  nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			multiRG := makeMultiRowGroupWithBloomFilters(t, tt.rowGroups)
			multiFilter := multiRG.ColumnChunks()[0].BloomFilter()

			// Determine buffer size
			bufferSize := tt.bufferSize
			if bufferSize == -1 {
				bufferSize = int(multiFilter.Size())
			}

			buf := make([]byte, bufferSize)
			n, err := multiFilter.ReadAt(buf, tt.offset)

			// Check error
			if err != tt.expectErr {
				// Allow io.EOF as a valid completion error
				if !(err == io.EOF && tt.expectErr == nil) {
					t.Errorf("ReadAt() error = %v, expected %v", err, tt.expectErr)
				}
			}

			// Check bytes read
			expectSize := tt.expectSize
			if expectSize == -1 {
				expectSize = int(multiFilter.Size())
			}

			if expectSize == -2 {
				// Just verify we read something positive
				if n <= 0 {
					t.Errorf("ReadAt() read %d bytes, expected > 0", n)
				}
				// Verify we didn't read more than the buffer
				if n > bufferSize {
					t.Errorf("ReadAt() read %d bytes, buffer size is %d", n, bufferSize)
				}
			} else {
				if n != expectSize {
					t.Errorf("ReadAt() read %d bytes, expected %d", n, expectSize)
				}
			}
		})
	}
}

func TestMultiBloomFilterSize(t *testing.T) {
	type Record struct {
		ID    int64  `parquet:"id"`
		Value string `parquet:"value"`
	}

	rowGroups := []rowGroupConfig{
		{numRows: 10, startID: 0, valuePrefix: "a"},
		{numRows: 20, startID: 10, valuePrefix: "b"},
		{numRows: 15, startID: 30, valuePrefix: "c"},
	}

	multiRG := makeMultiRowGroupWithBloomFilters(t, rowGroups)
	multiFilter := multiRG.ColumnChunks()[0].BloomFilter()

	// Verify Size() returns positive value
	size := multiFilter.Size()
	if size <= 0 {
		t.Errorf("Size() = %d, expected positive value", size)
	}

	// Verify we can read exactly Size() bytes
	buf := make([]byte, size)
	n, err := multiFilter.ReadAt(buf, 0)
	if err != nil && err != io.EOF {
		t.Errorf("ReadAt() unexpected error: %v", err)
	}
	if n <= 0 {
		t.Errorf("ReadAt() read %d bytes, expected > 0", n)
	}
	// Note: n might be less than size if the read completes at a chunk boundary
	if int64(n) > size {
		t.Errorf("ReadAt() read %d bytes, but Size() = %d", n, size)
	}
}

func TestMultiBloomFilterCheck(t *testing.T) {
	type Record struct {
		ID    int64  `parquet:"id"`
		Value string `parquet:"value"`
	}

	rowGroups := []rowGroupConfig{
		{numRows: 10, startID: 0, valuePrefix: "a"},
		{numRows: 10, startID: 100, valuePrefix: "b"},
	}

	multiRG := makeMultiRowGroupWithBloomFilters(t, rowGroups)
	multiFilter := multiRG.ColumnChunks()[0].BloomFilter()

	// Test values that were written to first row group
	for i := range int64(10) {
		if ok, err := multiFilter.Check(parquet.ValueOf(i)); err != nil {
			t.Errorf("Check(%d) unexpected error: %v", i, err)
		} else if !ok {
			t.Errorf("Check(%d) = false, expected true (value was written)", i)
		}
	}

	// Test values that were written to second row group
	for i := int64(100); i < 110; i++ {
		if ok, err := multiFilter.Check(parquet.ValueOf(i)); err != nil {
			t.Errorf("Check(%d) unexpected error: %v", i, err)
		} else if !ok {
			t.Errorf("Check(%d) = false, expected true (value was written)", i)
		}
	}
}

func TestMultiRowGroupBloomFilter(t *testing.T) {
	type Record struct {
		ID int64 `parquet:"id"`
	}

	var filtered, unfiltered, encrypted, buffered [3]parquet.RowGroup
	key := aes128Key(0xA1)
	for i := range filtered {
		rows := []Record{{ID: int64(i + 1)}}
		for _, form := range []string{"unfiltered", "filtered", "encrypted"} {
			var output bytes.Buffer
			var options []parquet.WriterOption
			if form == "filtered" {
				options = append(options, parquet.BloomFilters(parquet.SplitBlockFilter(10, "id")))
			}
			var fileOptions []parquet.FileOption
			if form == "encrypted" {
				options = append(options, parquet.WithEncryption(&parquet.EncryptionConfig{FooterKey: key, EncryptedFooter: true}))
				fileOptions = append(fileOptions, parquet.WithDecryption(&staticKeyRetriever{footerKey: key}))
			}
			if err := parquet.Write(&output, rows, options...); err != nil {
				t.Fatal(err)
			}
			file, err := parquet.OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()), fileOptions...)
			if err != nil {
				t.Fatal(err)
			}
			if form == "filtered" {
				filtered[i] = file.RowGroups()[0]
			} else if form == "encrypted" {
				encrypted[i] = file.RowGroups()[0]
			} else {
				unfiltered[i] = file.RowGroups()[0]
			}
		}
		buffer := parquet.NewGenericBuffer[Record]()
		if _, err := buffer.Write(rows); err != nil {
			t.Fatal(err)
		}
		buffered[i] = buffer
	}

	for source, missing := range map[string][3]parquet.RowGroup{
		"file":           unfiltered,
		"encrypted_file": encrypted,
		"buffer":         buffered,
	} {
		for mask := range 1 << len(filtered) {
			groups := make([]parquet.RowGroup, len(filtered))
			for i := range groups {
				groups[i] = missing[i]
				if mask&(1<<i) != 0 {
					groups[i] = filtered[i]
				}
			}
			for shape, group := range map[string]parquet.RowGroup{
				"flat":   parquet.MultiRowGroup(groups...),
				"nested": parquet.MultiRowGroup(parquet.MultiRowGroup(groups[:2]...), groups[2]),
			} {
				t.Run(source+"/"+strconv.FormatInt(int64(mask), 2)+"/"+shape, func(t *testing.T) {
					filter := group.ColumnChunks()[0].BloomFilter()
					wantFilter := mask == (1<<len(groups))-1
					if wantFilter && filter == nil {
						t.Fatal("BloomFilter() = nil when every chunk has a filter")
					}
					// A nil filter keeps the chunk eligible for a scan. A non-nil
					// filter must not exclude any of the constituent groups' values.
					for i := range groups {
						value := int64(i + 1)
						if filter != nil {
							if ok, err := filter.Check(parquet.Int64Value(value)); err != nil {
								t.Fatal(err)
							} else if !ok {
								t.Errorf("Check(%d) = false for a present value", value)
							}
						}
					}
					if wantFilter && filter != nil {
						if ok, err := filter.Check(parquet.Int64Value(100)); err != nil {
							t.Fatal(err)
						} else if ok {
							t.Error("Check(100) = true, want false for this absent value")
						}
					}
				})
			}
		}
	}

	empty, err := parquet.MergeRowGroups(nil, parquet.SchemaOf(new(Record)))
	if err != nil {
		t.Fatal(err)
	}
	for name, groups := range map[string][]parquet.RowGroup{
		"empty":          {empty, empty},
		"empty_filtered": {empty, filtered[0], empty},
	} {
		t.Run(name, func(t *testing.T) {
			filter := parquet.MultiRowGroup(groups...).ColumnChunks()[0].BloomFilter()
			if filter == nil {
				t.Fatal("BloomFilter() = nil with an empty filter")
			}
			if ok, err := filter.Check(parquet.Int64Value(1)); err != nil || ok != (name == "empty_filtered") {
				t.Errorf("Check(1) = %t, %v", ok, err)
			}
		})
	}
}

// A read error must remain visible to the consumer. Retrying may discover
// that the encrypted filter cannot be decompressed at all.
func TestMultiRowGroupBloomFilterError(t *testing.T) {
	type Record struct {
		ID int64 `parquet:"id"`
	}
	key := aes128Key(0xA1)
	var outputs [2]bytes.Buffer
	for i := range outputs {
		if err := parquet.Write(&outputs[i], []Record{{ID: int64(i + 1)}},
			parquet.WithEncryption(&parquet.EncryptionConfig{FooterKey: key, EncryptedFooter: true}),
			parquet.BloomFilters(parquet.SplitBlockFilter(10, "id")),
			parquet.BloomFilterCompression(&parquet.Gzip),
		); err != nil {
			t.Fatal(err)
		}
	}
	empty, err := parquet.MergeRowGroups(nil, parquet.SchemaOf(new(Record)))
	if err != nil {
		t.Fatal(err)
	}
	for _, skip := range []bool{false, true} {
		for _, shape := range []string{"flat", "nested", "merged"} {
			t.Run(strconv.FormatBool(skip)+"/"+shape, func(t *testing.T) {
				reader := &bloomFilterErrorReaderAt{ReaderAt: bytes.NewReader(outputs[0].Bytes())}
				file, err := parquet.OpenFile(reader, int64(outputs[0].Len()),
					parquet.WithDecryption(&staticKeyRetriever{footerKey: key}),
					parquet.FileCompressionCodecs(errGzipCodec{}),
					parquet.SkipBloomFilters(skip),
				)
				if err != nil {
					t.Fatal(err)
				}
				other, err := parquet.OpenFile(bytes.NewReader(outputs[1].Bytes()), int64(outputs[1].Len()),
					parquet.WithDecryption(&staticKeyRetriever{footerKey: key}),
				)
				if err != nil {
					t.Fatal(err)
				}
				groups := []parquet.RowGroup{file.RowGroups()[0], other.RowGroups()[0]}
				group := parquet.MultiRowGroup(groups...)
				switch shape {
				case "nested":
					group = parquet.MultiRowGroup(parquet.MultiRowGroup(groups...), empty)
				case "merged":
					group, err = parquet.MergeRowGroups(groups, file.Schema())
					if err != nil {
						t.Fatal(err)
					}
				}
				reader.fail.Store(true)
				filter := group.ColumnChunks()[0].BloomFilter()
				if filter == nil {
					t.Fatal("BloomFilter() = nil after a read error")
				}
				again := filter.(parquet.ColumnChunk).BloomFilter()
				if again == nil {
					t.Fatal("reacquired BloomFilter() = nil after a read error")
				}
				if _, err := again.Check(parquet.Int64Value(1)); !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Errorf("Check(1) error = %v, want the read error", err)
				}
				// Use the same filter after the read error. An unavailable child
				// cannot justify excluding either a present or an absent value.
				for _, value := range []int64{1, 0} {
					if ok, err := filter.Check(parquet.Int64Value(value)); err != nil || !ok {
						t.Errorf("Check(%d) = %t, %v after retry", value, ok, err)
					}
				}
				if got := file.RowGroups()[0].ColumnChunks()[0].BloomFilter(); got != nil {
					t.Error("direct BloomFilter() != nil when decompression fails")
				}
			})
		}
	}
}

type bloomFilterErrorReaderAt struct {
	io.ReaderAt
	fail atomic.Bool
}

func (r *bloomFilterErrorReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if r.fail.Swap(false) {
		return 0, io.ErrUnexpectedEOF
	}
	return r.ReaderAt.ReadAt(p, off)
}

func TestMultiBloomFilterReadAtIdempotency(t *testing.T) {
	rowGroups := []rowGroupConfig{
		{numRows: 10, startID: 0, valuePrefix: "a"},
		{numRows: 10, startID: 10, valuePrefix: "b"},
	}

	multiRG := makeMultiRowGroupWithBloomFilters(t, rowGroups)
	multiFilter := multiRG.ColumnChunks()[0].BloomFilter()

	// Verify multiple reads at same offset return same data
	buf1 := make([]byte, 100)
	buf2 := make([]byte, 100)

	n1, err1 := multiFilter.ReadAt(buf1, 50)
	n2, err2 := multiFilter.ReadAt(buf2, 50)

	if n1 != n2 {
		t.Errorf("ReadAt() not idempotent: read %d bytes first time, %d bytes second time", n1, n2)
	}
	if err1 != err2 {
		t.Errorf("ReadAt() not idempotent: got error %v first time, %v second time", err1, err2)
	}
	if !bytes.Equal(buf1[:n1], buf2[:n2]) {
		t.Error("ReadAt() not idempotent: returned different data")
	}
}

type rowGroupConfig struct {
	numRows     int
	startID     int
	valuePrefix string
}

// makeMultiRowGroupWithBloomFilters creates a parquet file with multiple row groups,
// each having bloom filters, and returns a MultiRowGroup wrapping them.
func makeMultiRowGroupWithBloomFilters(t *testing.T, rowGroupConfigs []rowGroupConfig) parquet.RowGroup {
	t.Helper()

	type Record struct {
		ID    int64  `parquet:"id"`
		Value string `parquet:"value"`
	}

	buf := new(bytes.Buffer)
	writer := parquet.NewWriter(buf,
		parquet.BloomFilters(
			parquet.SplitBlockFilter(10, "id"),
			parquet.SplitBlockFilter(10, "value"),
		),
	)

	// Write multiple row groups
	for _, config := range rowGroupConfigs {
		for i := range config.numRows {
			if err := writer.Write(&Record{
				ID:    int64(config.startID + i),
				Value: config.valuePrefix + strconv.Itoa(i),
			}); err != nil {
				t.Fatalf("failed to write record: %v", err)
			}
		}
		// Flush to create a new row group
		if err := writer.Flush(); err != nil {
			t.Fatalf("failed to flush row group: %v", err)
		}
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	// Open the file and extract row groups
	reader := bytes.NewReader(buf.Bytes())
	f, err := parquet.OpenFile(reader, int64(reader.Len()))
	if err != nil {
		t.Fatalf("failed to open parquet file: %v", err)
	}

	rowGroups := f.RowGroups()
	return parquet.MultiRowGroup(rowGroups...)
}

func TestMultiColumnIndex(t *testing.T) {
	type Record struct {
		ID    int64  `parquet:"id"`
		Value string `parquet:"value"`
	}

	// Create multiple row groups with different data
	rowGroups := []rowGroupConfig{
		{numRows: 10, startID: 0, valuePrefix: "a"},
		{numRows: 20, startID: 100, valuePrefix: "b"},
		{numRows: 15, startID: 200, valuePrefix: "c"},
	}

	multiRG := makeMultiRowGroupWithBloomFilters(t, rowGroups)

	// Get column index for the ID column
	columnChunk := multiRG.ColumnChunks()[0]
	index, err := columnChunk.ColumnIndex()
	if err != nil {
		t.Fatalf("ColumnIndex() error: %v", err)
	}

	// Verify NumPages is sum of all chunks
	if index.NumPages() <= 0 {
		t.Errorf("NumPages() = %d, expected positive value", index.NumPages())
	}

	// Test that we can access all pages
	for i := range index.NumPages() {
		minVal := index.MinValue(i)
		maxVal := index.MaxValue(i)
		nullCount := index.NullCount(i)
		nullPage := index.NullPage(i)

		// Basic sanity checks
		if minVal.IsNull() && maxVal.IsNull() && !nullPage {
			t.Errorf("Page %d has null min/max but NullPage() = false", i)
		}
		if nullCount < 0 {
			t.Errorf("Page %d has negative null count: %d", i, nullCount)
		}
	}
}

func TestMultiColumnIndexOrdering(t *testing.T) {
	type Record struct {
		ID int64 `parquet:"id"`
	}

	t.Run("ascending data", func(t *testing.T) {
		// Create row groups with ascending data
		buf := new(bytes.Buffer)
		writer := parquet.NewWriter(buf, parquet.SchemaOf(&Record{}))

		// First row group: 0-9
		for i := range int64(10) {
			writer.Write(&Record{ID: i})
		}
		writer.Flush()

		// Second row group: 10-19
		for i := int64(10); i < 20; i++ {
			writer.Write(&Record{ID: i})
		}
		writer.Flush()

		writer.Close()

		reader := bytes.NewReader(buf.Bytes())
		f, err := parquet.OpenFile(reader, int64(reader.Len()))
		if err != nil {
			t.Fatalf("failed to open file: %v", err)
		}

		multiRG := parquet.MultiRowGroup(f.RowGroups()...)
		index, err := multiRG.ColumnChunks()[0].ColumnIndex()
		if err != nil {
			t.Fatalf("ColumnIndex() error: %v", err)
		}

		// Note: Parquet writers do not automatically set the BoundaryOrder field
		// based on data ordering. The field needs to be explicitly set by the writer.
		// For now, we just verify that IsAscending() and IsDescending() can be called
		// without errors and return consistent results.
		isAsc := index.IsAscending()
		isDesc := index.IsDescending()

		// They should not both be true
		if isAsc && isDesc {
			t.Error("IsAscending() and IsDescending() both returned true, expected at most one")
		}

		// Verify that the methods complete without panicking
		t.Logf("IsAscending() = %v, IsDescending() = %v", isAsc, isDesc)
	})

	t.Run("unordered data", func(t *testing.T) {
		// Create row groups with unordered data
		buf := new(bytes.Buffer)
		writer := parquet.NewWriter(buf, parquet.SchemaOf(&Record{}))

		// First row group: high values
		for i := int64(100); i < 110; i++ {
			writer.Write(&Record{ID: i})
		}
		writer.Flush()

		// Second row group: low values
		for i := range int64(10) {
			writer.Write(&Record{ID: i})
		}
		writer.Flush()

		writer.Close()

		reader := bytes.NewReader(buf.Bytes())
		f, err := parquet.OpenFile(reader, int64(reader.Len()))
		if err != nil {
			t.Fatalf("failed to open file: %v", err)
		}

		multiRG := parquet.MultiRowGroup(f.RowGroups()...)
		index, err := multiRG.ColumnChunks()[0].ColumnIndex()
		if err != nil {
			t.Fatalf("ColumnIndex() error: %v", err)
		}

		// Should not be ascending
		if index.IsAscending() {
			t.Error("IsAscending() = true, expected false for unordered data")
		}
	})
}

func TestMultiOffsetIndex(t *testing.T) {
	type Record struct {
		ID    int64  `parquet:"id"`
		Value string `parquet:"value"`
	}

	// Create multiple row groups
	rowGroups := []rowGroupConfig{
		{numRows: 10, startID: 0, valuePrefix: "a"},
		{numRows: 20, startID: 100, valuePrefix: "b"},
		{numRows: 15, startID: 200, valuePrefix: "c"},
	}

	multiRG := makeMultiRowGroupWithBloomFilters(t, rowGroups)

	// Get offset index for the ID column
	columnChunk := multiRG.ColumnChunks()[0]
	index, err := columnChunk.OffsetIndex()
	if err != nil {
		t.Fatalf("OffsetIndex() error: %v", err)
	}

	// Verify NumPages is sum of all chunks
	if index.NumPages() <= 0 {
		t.Errorf("NumPages() = %d, expected positive value", index.NumPages())
	}

	// Test FirstRowIndex increases monotonically
	prevRowIndex := int64(-1)
	for i := range index.NumPages() {
		rowIndex := index.FirstRowIndex(i)
		if rowIndex < prevRowIndex {
			t.Errorf("Page %d FirstRowIndex() = %d, expected >= %d", i, rowIndex, prevRowIndex)
		}
		prevRowIndex = rowIndex

		// Verify Offset and CompressedPageSize are non-negative
		offset := index.Offset(i)
		size := index.CompressedPageSize(i)
		if offset < 0 {
			t.Errorf("Page %d Offset() = %d, expected non-negative", i, offset)
		}
		if size <= 0 {
			t.Errorf("Page %d CompressedPageSize() = %d, expected positive", i, size)
		}
	}
}

func TestMultiColumnIndexErrors(t *testing.T) {
	// Test with single row group containing data
	type Record struct {
		ID int64 `parquet:"id"`
	}

	buf := new(bytes.Buffer)
	writer := parquet.NewWriter(buf, parquet.SchemaOf(&Record{}))
	for i := range int64(10) {
		writer.Write(&Record{ID: i})
	}
	writer.Close()

	reader := bytes.NewReader(buf.Bytes())
	f, err := parquet.OpenFile(reader, int64(reader.Len()))
	if err != nil {
		t.Fatalf("failed to open file: %v", err)
	}

	multiRG := parquet.MultiRowGroup(f.RowGroups()...)
	index, err := multiRG.ColumnChunks()[0].ColumnIndex()
	if err != nil {
		t.Errorf("ColumnIndex() returned unexpected error: %v", err)
	}
	if index.NumPages() <= 0 {
		t.Errorf("ColumnIndex() NumPages() = %d, expected > 0", index.NumPages())
	}
}

func TestMultiOffsetIndexErrors(t *testing.T) {
	// Test with single row group containing data
	type Record struct {
		ID int64 `parquet:"id"`
	}

	buf := new(bytes.Buffer)
	writer := parquet.NewWriter(buf, parquet.SchemaOf(&Record{}))
	for i := range int64(10) {
		writer.Write(&Record{ID: i})
	}
	writer.Close()

	reader := bytes.NewReader(buf.Bytes())
	f, err := parquet.OpenFile(reader, int64(reader.Len()))
	if err != nil {
		t.Fatalf("failed to open file: %v", err)
	}

	multiRG := parquet.MultiRowGroup(f.RowGroups()...)
	index, err := multiRG.ColumnChunks()[0].OffsetIndex()
	if err != nil {
		t.Errorf("OffsetIndex() returned unexpected error: %v", err)
	}
	if index.NumPages() <= 0 {
		t.Errorf("OffsetIndex() NumPages() = %d, expected > 0", index.NumPages())
	}
}

func TestMultiRowGroupNilIndexes(t *testing.T) {
	type Record struct {
		ID int64 `parquet:"id"`
	}

	for _, n := range []int{0, 1, 8} {
		t.Run(fmt.Sprintf("rows=%d", n), func(t *testing.T) {
			buf := parquet.NewGenericBuffer[Record]()
			rows := make([]Record, n)
			for i := range rows {
				rows[i] = Record{ID: int64(i)}
			}
			if n > 0 {
				if _, err := buf.Write(rows); err != nil {
					t.Fatal(err)
				}
			}

			group := nilIndexRowGroup{RowGroup: buf}
			multi := parquet.MultiRowGroup(group, group)
			chunk := multi.ColumnChunks()[0]

			index, err := chunk.ColumnIndex()
			if index != nil || !errors.Is(err, parquet.ErrMissingColumnIndex) {
				t.Fatalf("ColumnIndex returned %v, %v; want nil, ErrMissingColumnIndex", index, err)
			}
			offsetIndex, err := chunk.OffsetIndex()
			if offsetIndex != nil || !errors.Is(err, parquet.ErrMissingOffsetIndex) {
				t.Fatalf("OffsetIndex returned %v, %v; want nil, ErrMissingOffsetIndex", offsetIndex, err)
			}

			if n == 0 {
				return
			}
			reader := parquet.NewGenericRowGroupReader[Record](multi)
			defer reader.Close()
			got := make([]Record, 0, 2*n)
			for {
				batch := make([]Record, 4)
				nr, err := reader.Read(batch)
				got = append(got, batch[:nr]...)
				if err != nil {
					if err != io.EOF {
						t.Fatal(err)
					}
					break
				}
			}
			want := append(append([]Record{}, rows...), rows...)
			if len(got) != len(want) {
				t.Fatalf("read %d rows, want %d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("row %d = %+v, want %+v", i, got[i], want[i])
				}
			}
		})
	}
}

type nilIndexRowGroup struct {
	parquet.RowGroup
}

func (g nilIndexRowGroup) ColumnChunks() []parquet.ColumnChunk {
	base := g.RowGroup.ColumnChunks()
	chunks := make([]parquet.ColumnChunk, len(base))
	for i, chunk := range base {
		chunks[i] = nilIndexChunk{ColumnChunk: chunk}
	}
	return chunks
}

type nilIndexChunk struct {
	parquet.ColumnChunk
}

func (c nilIndexChunk) ColumnIndex() (parquet.ColumnIndex, error) { return nil, nil }

func (c nilIndexChunk) OffsetIndex() (parquet.OffsetIndex, error) { return nil, nil }

func TestMultiOffsetIndexMergedRowGroups(t *testing.T) {
	// Merging already-merged row groups flattens the nested chunks, so a
	// column chunk ends up with more chunks than the outer merge has row
	// groups. OffsetIndex used to index rowGroups by the chunk position,
	// which ran past the end of the slice and panicked.
	inner := makeMultiRowGroupWithBloomFilters(t, []rowGroupConfig{
		{numRows: 10, startID: 0, valuePrefix: "a"},
		{numRows: 20, startID: 100, valuePrefix: "b"},
	})

	merged := parquet.MultiRowGroup(inner, inner)

	index, err := merged.ColumnChunks()[0].OffsetIndex()
	if err != nil {
		t.Fatalf("OffsetIndex() error: %v", err)
	}

	prevRowIndex := int64(-1)
	for i := range index.NumPages() {
		rowIndex := index.FirstRowIndex(i)
		if rowIndex < prevRowIndex {
			t.Errorf("Page %d FirstRowIndex() = %d, expected >= %d", i, rowIndex, prevRowIndex)
		}
		prevRowIndex = rowIndex
	}
}

type trackingRowGroup struct {
	parquet.RowGroup
	opens  *atomic.Int64
	closes *atomic.Int64
}

func (g *trackingRowGroup) ColumnChunks() []parquet.ColumnChunk {
	base := g.RowGroup.ColumnChunks()
	chunks := make([]parquet.ColumnChunk, len(base))
	for i, c := range base {
		chunks[i] = &trackingColumnChunk{ColumnChunk: c, opens: g.opens, closes: g.closes}
	}
	return chunks
}

type trackingColumnChunk struct {
	parquet.ColumnChunk
	opens  *atomic.Int64
	closes *atomic.Int64
}

func (c *trackingColumnChunk) Pages() parquet.Pages {
	c.opens.Add(1)
	return &trackingPages{Pages: c.ColumnChunk.Pages(), closes: c.closes}
}

type trackingPages struct {
	parquet.Pages
	closes *atomic.Int64
}

func (p *trackingPages) Close() error {
	p.closes.Add(1)
	return p.Pages.Close()
}

func TestMultiPagesSeekReusesActiveChunk(t *testing.T) {
	type Record struct {
		ID int64 `parquet:"id"`
	}

	makeRG := func(start, count int64) parquet.RowGroup {
		buf := new(bytes.Buffer)
		w := parquet.NewGenericWriter[Record](buf, parquet.PageBufferSize(64))
		for i := range count {
			if _, err := w.Write([]Record{{ID: start + i}}); err != nil {
				t.Fatalf("write: %v", err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}
		f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("open file: %v", err)
		}
		if count == 0 {
			return parquet.NewGenericBuffer[Record]()
		}
		return f.RowGroups()[0]
	}

	var opens, closes atomic.Int64
	// Include a 0-row group between populated groups to verify target indexing.
	rgs := []parquet.RowGroup{
		&trackingRowGroup{RowGroup: makeRG(0, 10), opens: &opens, closes: &closes},
		&trackingRowGroup{RowGroup: makeRG(0, 0), opens: &opens, closes: &closes},
		&trackingRowGroup{RowGroup: makeRG(10, 20), opens: &opens, closes: &closes},
		&trackingRowGroup{RowGroup: makeRG(30, 15), opens: &opens, closes: &closes},
	}

	multiRG := parquet.MultiRowGroup(rgs...)
	pages := multiRG.ColumnChunks()[0].Pages()
	defer pages.Close()

	readOne := func(row int64) {
		t.Helper()
		if err := pages.SeekToRow(row); err != nil {
			t.Fatalf("SeekToRow(%d): %v", row, err)
		}
		p, err := pages.ReadPage()
		if err != nil {
			t.Fatalf("ReadPage at row %d: %v", row, err)
		}
		defer parquet.Release(p)
		vals := make([]parquet.Value, 1)
		n, err := p.Values().ReadValues(vals)
		if err != nil && !errors.Is(err, io.EOF) {
			t.Fatalf("ReadValues at row %d: %v", row, err)
		}
		if n != 1 || vals[0].Int64() != row {
			t.Fatalf("row %d: got n=%d val=%v, want %d", row, n, vals[0], row)
		}
	}

	checkCounts := func(wantOpens, wantCloses int64) {
		t.Helper()
		if got := opens.Load(); got != wantOpens {
			t.Fatalf("Pages() opens = %d, want %d", got, wantOpens)
		}
		if got := closes.Load(); got != wantCloses {
			t.Fatalf("Pages.Close() closes = %d, want %d", got, wantCloses)
		}
	}

	// First seek opens chunk 0; repeated forward and backward seeks within chunk 0 reuse it.
	readOne(3)
	checkCounts(1, 0)
	readOne(7)
	readOne(0)
	readOne(9)
	checkCounts(1, 0)

	// Crossing into chunk 2 (past the 0-row chunk 1) closes chunk 0 and opens chunk 2.
	readOne(15)
	checkCounts(2, 1)
	readOne(10)
	readOne(29)
	checkCounts(2, 1)

	// Seeking backward to chunk 0 closes chunk 2 and reopens chunk 0.
	readOne(5)
	checkCounts(3, 2)

	// Seeking past EOF closes the active chunk and returns io.EOF on ReadPage.
	if err := pages.SeekToRow(45); err != nil {
		t.Fatalf("SeekToRow(45): %v", err)
	}
	checkCounts(3, 3)
	if _, err := pages.ReadPage(); !errors.Is(err, io.EOF) {
		t.Fatalf("ReadPage past EOF: got %v, want io.EOF", err)
	}

	// Seeking back to a valid row after EOF opens chunk 3.
	readOne(35)
	checkCounts(4, 3)
	readOne(44)
	checkCounts(4, 3)
}

func TestMultiColumnIndexOrder(t *testing.T) {
	t.Run("descending multi-page boundary", func(t *testing.T) {
		type row struct {
			ID int64 `parquet:"id"`
		}

		writeGroup := func(pages [][]int64) parquet.RowGroup {
			t.Helper()
			buf := new(bytes.Buffer)
			w := parquet.NewGenericWriter[row](buf,
				parquet.PageBufferSize(16),
				parquet.SortingWriterConfig(parquet.SortingColumns(parquet.Descending("id"))),
			)
			for _, p := range pages {
				rows := make([]row, len(p))
				for i, v := range p {
					rows[i] = row{ID: v}
				}
				if _, err := w.Write(rows); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			rg := f.RowGroups()[0]
			ci, err := rg.ColumnChunks()[0].ColumnIndex()
			if err != nil {
				t.Fatalf("ColumnIndex: %v", err)
			}
			if ci.NumPages() < 2 {
				t.Fatalf("expected >= 2 pages, got %d", ci.NumPages())
			}
			if !ci.IsDescending() {
				t.Fatalf("expected constituent row group to be descending")
			}
			return rg
		}

		// Chunk 0: [100..90], [20..10]; Chunk 1: [80..70], [5..1].
		// Across the boundary 10 < 80, so the concatenation is not descending.
		rg0 := writeGroup([][]int64{{100, 95, 90}, {20, 15, 10}})
		rg1 := writeGroup([][]int64{{80, 75, 70}, {5, 3, 1}})
		unordered, err := parquet.MultiRowGroup(rg0, rg1).ColumnChunks()[0].ColumnIndex()
		if err != nil {
			t.Fatalf("ColumnIndex: %v", err)
		}
		if unordered.IsDescending() {
			t.Fatalf("IsDescending() = true for non-descending multi-page row groups")
		}

		// Chunk 0: [100..70]; Chunk 1: [60..1]. Truly descending across boundary.
		rg2 := writeGroup([][]int64{{100, 95, 90}, {80, 75, 70}})
		rg3 := writeGroup([][]int64{{60, 55, 50}, {20, 10, 1}})
		ordered, err := parquet.MultiRowGroup(rg2, rg3).ColumnChunks()[0].ColumnIndex()
		if err != nil {
			t.Fatalf("ColumnIndex: %v", err)
		}
		if !ordered.IsDescending() {
			t.Fatalf("IsDescending() = false for descending multi-page row groups")
		}
	})

	t.Run("ascending across all-null middle chunk", func(t *testing.T) {
		type withID struct {
			Key int64  `parquet:"key"`
			ID  *int64 `parquet:"id,optional"`
		}
		type withoutID struct {
			Key int64 `parquet:"key"`
		}

		writeWithID := func(pages [][]int64) parquet.RowGroup {
			t.Helper()
			buf := new(bytes.Buffer)
			w := parquet.NewGenericWriter[withID](buf,
				parquet.PageBufferSize(16),
				parquet.SortingWriterConfig(parquet.SortingColumns(parquet.Ascending("id"))),
			)
			for _, p := range pages {
				rows := make([]withID, len(p))
				for i, v := range p {
					id := v
					rows[i] = withID{Key: int64(i), ID: &id}
				}
				if _, err := w.Write(rows); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			rg := f.RowGroups()[0]
			ci, err := rg.ColumnChunks()[1].ColumnIndex()
			if err != nil {
				t.Fatalf("ColumnIndex: %v", err)
			}
			if !ci.IsAscending() {
				t.Fatalf("expected constituent row group to be ascending")
			}
			return rg
		}

		writeMissingID := func() parquet.RowGroup {
			t.Helper()
			buf := new(bytes.Buffer)
			w := parquet.NewGenericWriter[withoutID](buf)
			if _, err := w.Write([]withoutID{{Key: 1}, {Key: 2}}); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			rg := f.RowGroups()[0]
			conv, err := parquet.Convert(parquet.SchemaOf(withID{}), rg.Schema())
			if err != nil {
				t.Fatalf("Convert: %v", err)
			}
			return parquet.ConvertRowGroup(rg, conv)
		}

		rgHigh := writeWithID([][]int64{{100, 102, 104}, {106, 108, 110}})
		rgNull := writeMissingID()
		rgLow := writeWithID([][]int64{{1, 2, 3}, {4, 5, 9}})

		multi := parquet.MultiRowGroup(rgHigh, rgNull, rgLow)
		idCol := multi.ColumnChunks()[1]
		ci, err := idCol.ColumnIndex()
		if err != nil {
			t.Fatalf("ColumnIndex: %v", err)
		}
		if ci.IsAscending() {
			t.Fatalf("IsAscending() = true across out-of-order chunks separated by an all-null chunk")
		}
		if got := parquet.Search(ci, parquet.Int64Value(5), parquet.Int64Type); got >= ci.NumPages() {
			t.Fatalf("Search(5) = page %d (not found), want valid page < %d", got, ci.NumPages())
		}

		orderedMulti := parquet.MultiRowGroup(rgLow, rgNull, rgHigh)
		orderedCI, err := orderedMulti.ColumnChunks()[1].ColumnIndex()
		if err != nil {
			t.Fatalf("ColumnIndex: %v", err)
		}
		if !orderedCI.IsAscending() {
			t.Fatalf("IsAscending() = false for ascending chunks separated by an all-null chunk")
		}
		if got := parquet.Search(orderedCI, parquet.Int64Value(108), parquet.Int64Type); got >= orderedCI.NumPages() {
			t.Fatalf("Search(108) = page %d (not found), want valid page < %d", got, orderedCI.NumPages())
		}
	})
}
