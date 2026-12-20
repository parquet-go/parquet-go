package parquet

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

// oversizedIndexLen is longer than the fixture files and longer than the
// allocation bound, so a read that buffers this many bytes fails the test.
const (
	oversizedIndexLen = int32(4 << 20)
	indexAllocBound   = 1 << 20
)

func TestPageIndexLengthBounds(t *testing.T) {
	type indexRow struct {
		A int32 `parquet:"a"`
	}
	rows := []indexRow{{A: 10}, {A: 30}, {A: 20}}
	var buf bytes.Buffer
	w := NewGenericWriter[indexRow](&buf)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	orig := buf.Bytes()

	lengths := []struct {
		name    string
		length  int32
		keep    bool
		errText string
	}{
		{name: "negative", length: -1, errText: "invalid"},
		{name: "zero", length: 0, errText: ""},
		{name: "longer_than_remaining", length: oversizedIndexLen, errText: "exceeds file size"},
		{name: "near_int32_max", length: math.MaxInt32, errText: "exceeds file size"},
		{name: "round_trip", keep: true},
	}
	kinds := []struct {
		name   string
		column bool
	}{
		{name: "column_index", column: true},
		{name: "offset_index", column: false},
	}
	loads := []struct {
		name string
		skip bool
	}{
		{name: "eager", skip: false},
		{name: "skip_page_index", skip: true},
	}

	for _, kind := range kinds {
		for _, load := range loads {
			for _, length := range lengths {
				t.Run(kind.name+"/"+load.name+"/"+length.name, func(t *testing.T) {
					data := orig
					if !length.keep {
						data = rewriteIndexLength(t, orig, kind.column, length.length)
						assertIndexLengthExceedsFile(t, data, kind.column, length.length)
					}

					var openErr, readErr error
					var pages int
					var minValue, maxValue int32
					var firstRow int64
					read := func() {
						opts := []FileOption(nil)
						if load.skip {
							opts = append(opts, SkipPageIndex(true))
						}
						f, err := OpenFile(bytes.NewReader(data), int64(len(data)), opts...)
						openErr = err
						if err != nil {
							return
						}
						if load.skip && (len(f.ColumnIndexes()) != 0 || len(f.OffsetIndexes()) != 0) {
							openErr = errLoadedPageIndex
							return
						}
						chunk := f.RowGroups()[0].ColumnChunks()[0]
						if kind.column {
							idx, err := chunk.ColumnIndex()
							readErr = err
							if err != nil {
								return
							}
							again, err := chunk.ColumnIndex()
							if err != nil {
								readErr = err
								return
							}
							pages = idx.NumPages()
							minValue = idx.MinValue(0).Int32()
							maxValue = idx.MaxValue(0).Int32()
							if again.NumPages() != pages || again.MinValue(0).Int32() != minValue || again.MaxValue(0).Int32() != maxValue {
								readErr = errIndexMismatch
							}
						} else {
							idx, err := chunk.OffsetIndex()
							readErr = err
							if err != nil {
								return
							}
							again, err := chunk.OffsetIndex()
							if err != nil {
								readErr = err
								return
							}
							pages = idx.NumPages()
							firstRow = idx.FirstRowIndex(0)
							if again.NumPages() != pages || again.FirstRowIndex(0) != firstRow || again.Offset(0) != idx.Offset(0) {
								readErr = errIndexMismatch
							}
						}
						if load.skip && (len(f.ColumnIndexes()) != 0 || len(f.OffsetIndexes()) != 0) {
							readErr = errLoadedPageIndex
						}
					}

					if length.keep {
						read()
					} else {
						alloc := bytesAllocated(read)
						if alloc > indexAllocBound {
							t.Fatalf("allocated %d bytes, bound %d", alloc, indexAllocBound)
						}
					}
					if length.keep {
						if openErr != nil {
							t.Fatalf("OpenFile: %v", openErr)
						}
						if readErr != nil {
							t.Fatal(readErr)
						}
						if pages != 1 {
							t.Fatalf("NumPages = %d, want 1", pages)
						}
						if kind.column {
							if minValue != 10 || maxValue != 30 {
								t.Fatalf("bounds = [%d, %d], want [10, 30]", minValue, maxValue)
							}
							return
						}
						if firstRow != 0 {
							t.Fatalf("FirstRowIndex(0) = %d, want 0", firstRow)
						}
						return
					}

					got := openErr
					if load.skip {
						if openErr != nil {
							t.Fatalf("OpenFile: %v", openErr)
						}
						got = readErr
					}
					if got == nil {
						t.Fatal("expected an error")
					}
					if length.errText != "" && !strings.Contains(got.Error(), length.errText) {
						t.Fatalf("error %q, want it to contain %q", got, length.errText)
					}
					if length.errText == "" && (strings.Contains(got.Error(), "invalid") || strings.Contains(got.Error(), "exceeds file size")) {
						t.Fatalf("length 0 rejected as a bad range: %v", got)
					}
					if length.errText != "" && !strings.Contains(got.Error(), strconv.FormatInt(int64(length.length), 10)) {
						t.Fatalf("error %q does not report length %d", got, length.length)
					}
				})
			}
		}
	}
}

func TestBloomFilterLengthBounds(t *testing.T) {
	type bloomRow struct {
		Name string `parquet:"name"`
	}
	write := func(t *testing.T, gzip bool) []byte {
		t.Helper()
		opts := []WriterOption{BloomFilters(SplitBlockFilter(10, "name"))}
		if gzip {
			opts = append(opts, BloomFilterCompression(&Gzip))
		}
		var buf bytes.Buffer
		w := NewGenericWriter[bloomRow](&buf, opts...)
		rows := []bloomRow{{Name: "Alice"}, {Name: "Bob"}, {Name: "Charlie"}}
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}

	plain := write(t, false)
	gzipped := write(t, true)

	lengths := []struct {
		name    string
		length  int32
		keep    bool
		errText string
	}{
		{name: "negative", length: -1, errText: "invalid bloom filter"},
		{name: "zero", length: 0},
		{name: "longer_than_remaining", length: oversizedIndexLen, errText: "exceeds file size"},
		{name: "near_int32_max", length: math.MaxInt32, errText: "exceeds file size"},
		{name: "round_trip", keep: true},
	}
	paths := []struct {
		name     string
		gzip     bool
		prefetch bool
		skip     bool
		// openSite is true when a bad NumBytes must fail OpenFile. Gzip
		// filters that are not prefetched allocate on the first Check.
		openSite bool
	}{
		{name: "prefetch", gzip: false, prefetch: true, openSite: true},
		{name: "prefetch_gzip", gzip: true, prefetch: true, openSite: true},
		{name: "gzip", gzip: true, openSite: false},
		{name: "gzip_skipped", gzip: true, skip: true, openSite: false},
	}

	for _, path := range paths {
		base := plain
		if path.gzip {
			base = gzipped
		}
		for _, length := range lengths {
			t.Run(path.name+"/"+length.name, func(t *testing.T) {
				data := base
				if !length.keep {
					data = rewriteBloomNumBytes(t, base, length.length)
					assertBloomLengthExceedsFile(t, data, length.length)
				}
				opts := make([]FileOption, 0, 2)
				if path.prefetch {
					opts = append(opts, PrefetchBloomFilters(true))
				}
				if path.skip {
					opts = append(opts, SkipBloomFilters(true))
				}

				var openErr, checkErr error
				var present bool
				read := func() {
					f, err := OpenFile(bytes.NewReader(data), int64(len(data)), opts...)
					openErr = err
					if err != nil {
						return
					}
					bf := f.RowGroups()[0].ColumnChunks()[0].BloomFilter()
					if bf == nil {
						checkErr = errMissingBloom
						return
					}
					ok, err := bf.Check(ValueOf("Alice"))
					checkErr = err
					present = ok
					if err != nil {
						_, againErr := bf.Check(ValueOf("Bob"))
						if againErr == nil {
							checkErr = errBloomRepeat
						}
						return
					}
					for _, name := range []string{"Bob", "Charlie"} {
						ok, err := bf.Check(ValueOf(name))
						if err != nil || !ok {
							checkErr = errBloomMiss
							return
						}
					}
				}

				if length.keep {
					read()
				} else {
					alloc := bytesAllocated(read)
					if alloc > indexAllocBound {
						t.Fatalf("allocated %d bytes, bound %d", alloc, indexAllocBound)
					}
				}

				if length.keep {
					if openErr != nil {
						t.Fatalf("OpenFile: %v", openErr)
					}
					if checkErr != nil {
						t.Fatal(checkErr)
					}
					if !present {
						t.Fatal("Check(Alice) = false, want true")
					}
					return
				}

				got := checkErr
				if path.openSite && length.errText != "" {
					got = openErr
					if checkErr != nil && openErr == nil {
						t.Fatalf("Check error %v with a successful OpenFile", checkErr)
					}
				} else if openErr != nil {
					t.Fatalf("OpenFile: %v", openErr)
				}
				if got == nil {
					t.Fatal("expected an error")
				}
				if length.errText != "" && !strings.Contains(got.Error(), length.errText) {
					t.Fatalf("error %q, want it to contain %q", got, length.errText)
				}
				if length.errText == "" && (strings.Contains(got.Error(), "invalid bloom filter") || strings.Contains(got.Error(), "exceeds file size")) {
					t.Fatalf("length 0 rejected as a bad range: %v", got)
				}
				if length.errText != "" && !strings.Contains(got.Error(), strconv.FormatInt(int64(length.length), 10)) {
					t.Fatalf("error %q does not report length %d", got, length.length)
				}
				if path.openSite && length.errText != "" && strings.Contains(got.Error(), "reading compressed bloom filter") {
					t.Fatalf("prefetched filter failed in Check instead of OpenFile: %v", got)
				}
				if !path.openSite && length.errText != "" && !strings.Contains(got.Error(), "reading compressed bloom filter") {
					t.Fatalf("gzip filter error %q, want the Check path", got)
				}
			})
		}
	}
}

var (
	errLoadedPageIndex = errString("page index was loaded despite SkipPageIndex(true)")
	errIndexMismatch   = errString("repeated index read returned different values")
	errMissingBloom    = errString("missing bloom filter")
	errBloomRepeat     = errString("repeated Check lost the error")
	errBloomMiss       = errString("bloom filter missed a written value")
)

type errString string

func (e errString) Error() string { return string(e) }

func readFileMeta(t *testing.T, data []byte) (format.FileMetaData, int) {
	t.Helper()
	if len(data) < 8 || string(data[len(data)-4:]) != "PAR1" {
		t.Fatalf("fixture is not a parquet file (%d bytes)", len(data))
	}
	footerSize := int(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footerStart := len(data) - 8 - footerSize
	if footerStart < 4 || footerStart > len(data)-8 {
		t.Fatalf("footer size %d in a file of %d bytes", footerSize, len(data))
	}
	var meta format.FileMetaData
	var proto thrift.CompactProtocol
	if err := thrift.Unmarshal(&proto, data[footerStart:len(data)-8], &meta); err != nil {
		t.Fatal(err)
	}
	return meta, footerStart
}

func rewriteIndexLength(t *testing.T, data []byte, column bool, length int32) []byte {
	t.Helper()
	meta, footerStart := readFileMeta(t, data)
	if len(meta.RowGroups) != 1 || len(meta.RowGroups[0].Columns) != 1 {
		t.Fatalf("fixture row groups %d", len(meta.RowGroups))
	}
	col := &meta.RowGroups[0].Columns[0]
	if column {
		if col.ColumnIndexOffset <= 0 || col.ColumnIndexLength <= 0 {
			t.Fatalf("column index offset %d length %d", col.ColumnIndexOffset, col.ColumnIndexLength)
		}
		col.ColumnIndexLength = length
	} else {
		if col.OffsetIndexOffset <= 0 || col.OffsetIndexLength <= 0 {
			t.Fatalf("offset index offset %d length %d", col.OffsetIndexOffset, col.OffsetIndexLength)
		}
		col.OffsetIndexLength = length
	}
	return replaceFooter(t, data[:footerStart], &meta)
}

func assertIndexLengthExceedsFile(t *testing.T, data []byte, column bool, length int32) {
	t.Helper()
	if length <= 0 {
		return
	}
	meta, _ := readFileMeta(t, data)
	col := meta.RowGroups[0].Columns[0]
	offset := col.OffsetIndexOffset
	if column {
		offset = col.ColumnIndexOffset
	}
	remaining := int64(len(data)) - offset
	if offset <= 0 || int64(length) <= remaining {
		t.Fatalf("length %d at offset %d does not exceed %d remaining bytes", length, offset, remaining)
	}
}

func rewriteBloomNumBytes(t *testing.T, data []byte, numBytes int32) []byte {
	t.Helper()
	meta, footerStart := readFileMeta(t, data)
	if len(meta.RowGroups) != 1 || len(meta.RowGroups[0].Columns) != 1 {
		t.Fatal("fixture has no single column")
	}
	offset := meta.RowGroups[0].Columns[0].MetaData.BloomFilterOffset
	if offset <= 0 || offset >= int64(footerStart) {
		t.Fatalf("bloom offset %d, footer at %d", offset, footerStart)
	}
	var proto thrift.CompactProtocol
	var header format.BloomFilterHeader
	reader := proto.NewReaderFromBytes(data[offset:])
	if err := thrift.NewDecoder(reader).Decode(&header); err != nil {
		t.Fatal(err)
	}
	if header.NumBytes <= 0 {
		t.Fatalf("fixture bloom NumBytes = %d", header.NumBytes)
	}
	header.NumBytes = numBytes
	encoded, err := thrift.Marshal(&proto, &header)
	if err != nil {
		t.Fatal(err)
	}
	if int(offset)+len(encoded) > footerStart {
		t.Fatalf("rewritten bloom header of %d bytes overlaps footer at %d", len(encoded), footerStart)
	}
	out := bytes.Clone(data)
	copy(out[offset:], encoded)
	var got format.BloomFilterHeader
	check := proto.NewReaderFromBytes(out[offset:])
	if err := thrift.NewDecoder(check).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.NumBytes != numBytes {
		t.Fatalf("rewritten NumBytes = %d, want %d", got.NumBytes, numBytes)
	}
	return out
}

func assertBloomLengthExceedsFile(t *testing.T, data []byte, length int32) {
	t.Helper()
	if length <= 0 {
		return
	}
	meta, _ := readFileMeta(t, data)
	offset := meta.RowGroups[0].Columns[0].MetaData.BloomFilterOffset
	var proto thrift.CompactProtocol
	reader := proto.NewReaderFromBytes(data[offset:])
	var header format.BloomFilterHeader
	if err := thrift.NewDecoder(reader).Decode(&header); err != nil {
		t.Fatal(err)
	}
	dataOffset := offset + int64(reader.BytesRead())
	remaining := int64(len(data)) - dataOffset
	if dataOffset <= 0 || int64(length) <= remaining {
		t.Fatalf("NumBytes %d at offset %d does not exceed %d remaining bytes", length, dataOffset, remaining)
	}
}

func TestGzipBloomFilterOneByte(t *testing.T) {
	type bloomRow struct {
		Name string `parquet:"name"`
	}
	var buf bytes.Buffer
	w := NewGenericWriter[bloomRow](&buf,
		BloomFilters(SplitBlockFilter(10, "name")),
		BloomFilterCompression(&Gzip),
	)
	if _, err := w.Write([]bloomRow{{Name: "Alice"}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := rewriteBloomNumBytes(t, buf.Bytes(), 1)
	off, payload := bloomFilterPayload(t, data)
	if len(payload) != 1 {
		t.Fatalf("bloom payload is %d bytes, want 1", len(payload))
	}
	// The byte on disk is the first byte of a real gzip member. Force the
	// truncated header the decoder rejects with unexpected EOF.
	data[off] = 0x1f

	modes := []struct {
		name string
		opts []FileOption
	}{
		{name: "check"},
		{name: "prefetch", opts: []FileOption{PrefetchBloomFilters(true)}},
		{name: "skipped", opts: []FileOption{SkipBloomFilters(true)}},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			f, err := OpenFile(bytes.NewReader(data), int64(len(data)), mode.opts...)
			if err != nil {
				t.Fatal(err)
			}
			bf := f.RowGroups()[0].ColumnChunks()[0].BloomFilter()
			if bf == nil {
				t.Fatal("missing bloom filter")
			}
			for attempt := range 2 {
				ok, err := bf.Check(ValueOf("Alice"))
				if err == nil || !strings.Contains(err.Error(), "unexpected EOF") {
					t.Fatalf("attempt %d: Check returned %v, %v; want unexpected EOF", attempt+1, ok, err)
				}
			}
			r := NewGenericReader[bloomRow](f)
			defer r.Close()
			rows := make([]bloomRow, 1)
			n, err := r.Read(rows)
			if n != 1 || rows[0].Name != "Alice" || (err != nil && err != io.EOF) {
				t.Fatalf("Read: n=%d row=%+v err=%v", n, rows[:n], err)
			}
		})
	}
}

func bloomFilterPayload(t *testing.T, data []byte) (int, []byte) {
	t.Helper()
	meta, _ := readFileMeta(t, data)
	if len(meta.RowGroups) != 1 || len(meta.RowGroups[0].Columns) != 1 {
		t.Fatal("fixture has no single column")
	}
	offset := meta.RowGroups[0].Columns[0].MetaData.BloomFilterOffset
	var proto thrift.CompactProtocol
	reader := proto.NewReaderFromBytes(data[offset:])
	var header format.BloomFilterHeader
	if err := thrift.NewDecoder(reader).Decode(&header); err != nil {
		t.Fatal(err)
	}
	dataOff := int(offset) + reader.BytesRead()
	n := int(header.NumBytes)
	if dataOff < 0 || n < 0 || dataOff+n > len(data) {
		t.Fatalf("bloom payload [%d:%d) outside file of %d bytes", dataOff, dataOff+n, len(data))
	}
	return dataOff, data[dataOff : dataOff+n]
}

func replaceFooter(t *testing.T, prefix []byte, meta *format.FileMetaData) []byte {
	t.Helper()
	var proto thrift.CompactProtocol
	footer, err := thrift.Marshal(&proto, meta)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]byte, len(prefix)+len(footer)+8)
	copy(out, prefix)
	copy(out[len(prefix):], footer)
	binary.LittleEndian.PutUint32(out[len(out)-8:], uint32(len(footer)))
	copy(out[len(out)-4:], "PAR1")
	return out
}

type repeatedBoundsIndexer struct {
	ColumnIndexer
	pages int
}

func (i repeatedBoundsIndexer) ColumnIndex() format.ColumnIndex {
	// Reuse the same bytes on every page instead of allocating a 2 GiB index.
	index := i.ColumnIndexer.ColumnIndex()
	index.NullPages = slices.Repeat(index.NullPages, i.pages)
	index.NullCounts = slices.Repeat(index.NullCounts, i.pages)
	index.MinValues = slices.Repeat(index.MinValues, i.pages)
	index.MaxValues = slices.Repeat(index.MaxValues, i.pages)
	return index
}

func TestFlushOmitsOversizedColumnIndex(t *testing.T) {
	type row struct{ Keys [][32767]byte }
	for _, test := range []struct {
		pages     int
		encrypted bool
		wantPages int
	}{
		// At 32763 pages the compact index including level histograms is
		// 16 bytes below MaxInt32. Only the encrypted envelope puts it over.
		{32763, false, 32763},
		{32763, true, 0},
		{32762, true, 32762},
		{32768, false, 0},
	} {
		var opts []WriterOption
		if test.encrypted {
			opts = append(opts, WithEncryption(testEncryptionConfig()))
		}
		w := NewGenericWriter[row](io.Discard, opts...)
		c := w.ColumnWriters()[0]
		c.columnIndex = repeatedBoundsIndexer{c.columnIndex, test.pages}
		if _, err := w.Write([]row{{Keys: make([][32767]byte, 1)}}); err != nil {
			t.Fatal(err)
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		c.pageRepetitionLevelHistograms = slices.Repeat(c.pageRepetitionLevelHistograms, test.pages)
		c.pageDefinitionLevelHistograms = slices.Repeat(c.pageDefinitionLevelHistograms, test.pages)
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if n := len(w.base.writer.columnIndexes[0][0].NullPages); n != test.wantPages {
			t.Errorf("pages=%d encrypted=%v: retained %d pages, want %d", test.pages, test.encrypted, n, test.wantPages)
		}
	}
}
