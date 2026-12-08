package parquet

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"runtime"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

const bloomCopyBits = 10

// inconsistentNumValues is a column count far above the rows in the files
// built below. At bloomCopyBits, SplitBlockFilter.Size of this count is
// hundreds of megabytes.
const inconsistentNumValues int64 = 1 << 28

type bloomCopyRow struct {
	ID   int64   `parquet:"id"`
	Tags []int64 `parquet:"tags,list"`
}

func bloomCopyFilters() WriterOption {
	return BloomFilters(
		SplitBlockFilter(bloomCopyBits, "id"),
		SplitBlockFilter(bloomCopyBits, "tags", "list", "element"),
	)
}

// bloomCopyRows returns n rows. Each row has more than one tag, so the repeated
// column's value count is not the row count. descending reverses write order;
// the set of values stays the same.
func bloomCopyRows(n int, descending bool) []bloomCopyRow {
	rows := make([]bloomCopyRow, n)
	for i := range rows {
		id := int64(i + 1)
		tags := []int64{id, id + 1000}
		if i%2 == 1 {
			tags = append(tags, id+2000)
		}
		rows[i] = bloomCopyRow{ID: id, Tags: tags}
	}
	if descending {
		slices.Reverse(rows)
	}
	return rows
}

func bloomCopyTagCount(rows []bloomCopyRow) int64 {
	var n int64
	for _, row := range rows {
		n += int64(len(row.Tags))
	}
	return n
}

func writeBloomCopyFile(t *testing.T, rows []bloomCopyRow, opts ...WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewGenericWriter[bloomCopyRow](&buf, opts...)
	if len(rows) > 0 {
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func openBloomCopyFile(t *testing.T, data []byte) *File {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// rewriteColumnNumValues returns a copy of a parquet file whose column chunks
// all report numValues. Page bytes are left as written.
func rewriteColumnNumValues(t *testing.T, data []byte, numValues int64) []byte {
	t.Helper()
	footerSize := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
	footerStart := len(data) - 8 - footerSize
	var proto thrift.CompactProtocol
	var meta format.FileMetaData
	if err := thrift.Unmarshal(&proto, data[footerStart:footerStart+footerSize], &meta); err != nil {
		t.Fatalf("unmarshal footer: %v", err)
	}
	if len(meta.RowGroups) == 0 {
		t.Fatal("file has no row group to rewrite")
	}
	for i := range meta.RowGroups {
		for j := range meta.RowGroups[i].Columns {
			meta.RowGroups[i].Columns[j].MetaData.NumValues = numValues
		}
	}
	footer, err := thrift.Marshal(&proto, &meta)
	if err != nil {
		t.Fatal(err)
	}
	out := slices.Clone(data[:footerStart])
	out = append(out, footer...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(footer)))
	out = append(out, "PAR1"...)
	return out
}

func copyBloomRows(t *testing.T, src RowGroup, prime []bloomCopyRow) (int64, []byte) {
	t.Helper()
	var buf bytes.Buffer
	w := NewGenericWriter[bloomCopyRow](&buf, bloomCopyFilters())
	if len(prime) > 0 {
		if _, err := w.Write(prime); err != nil {
			t.Fatal(err)
		}
	}
	n, err := w.WriteRowGroup(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return n, buf.Bytes()
}

func bloomColumn(t *testing.T, file *File, rowGroup int, path ...string) (int, format.ColumnMetaData) {
	t.Helper()
	cols := file.Metadata().RowGroups[rowGroup].Columns
	for i, col := range cols {
		if slices.Equal([]string(col.MetaData.PathInSchema), path) {
			return i, col.MetaData
		}
	}
	t.Fatalf("row group %d: column %v not found", rowGroup, path)
	return 0, format.ColumnMetaData{}
}

func bloomFilterBits(t *testing.T, file *File, rowGroup, column int) (int, []byte) {
	t.Helper()
	meta := file.Metadata().RowGroups[rowGroup].Columns[column].MetaData
	if meta.BloomFilterOffset == 0 || meta.BloomFilterLength <= 0 {
		t.Fatalf("row group %d column %d: bloom filter missing (offset %d length %d)",
			rowGroup, column, meta.BloomFilterOffset, meta.BloomFilterLength)
	}
	section := io.NewSectionReader(file, meta.BloomFilterOffset, int64(meta.BloomFilterLength))
	var header format.BloomFilterHeader
	proto := thrift.CompactProtocol{}
	if err := thrift.NewDecoder(proto.NewReader(section)).Decode(&header); err != nil {
		t.Fatal(err)
	}
	bits, err := io.ReadAll(section)
	if err != nil {
		t.Fatal(err)
	}
	if int(header.NumBytes) != len(bits) {
		t.Fatalf("bloom header num bytes %d, bitset %d", header.NumBytes, len(bits))
	}
	return int(header.NumBytes), bits
}

func assertBloomCopyRowGroup(t *testing.T, file *File, rowGroup int, rows []bloomCopyRow) {
	t.Helper()
	idIndex, idMeta := bloomColumn(t, file, rowGroup, "id")
	tagIndex, tagMeta := bloomColumn(t, file, rowGroup, "tags", "list", "element")
	tags := bloomCopyTagCount(rows)
	if idMeta.NumValues != int64(len(rows)) {
		t.Errorf("id NumValues = %d, want %d", idMeta.NumValues, len(rows))
	}
	if tagMeta.NumValues != tags {
		t.Errorf("tags NumValues = %d, want %d", tagMeta.NumValues, tags)
	}
	idSize, idBits := bloomFilterBits(t, file, rowGroup, idIndex)
	tagSize, tagBits := bloomFilterBits(t, file, rowGroup, tagIndex)
	wantID := SplitBlockFilter(bloomCopyBits, "id").Size(int64(len(rows)))
	wantTags := SplitBlockFilter(bloomCopyBits, "tags", "list", "element").Size(tags)
	if idSize != wantID {
		t.Errorf("id bloom filter = %d bytes, want %d", idSize, wantID)
	}
	if tagSize != wantTags {
		t.Errorf("tags bloom filter = %d bytes, want %d", tagSize, wantTags)
	}
	if tags != int64(len(rows)) && tagSize == wantID && wantTags != wantID {
		t.Errorf("tags filter was sized from the row count (%d bytes), want %d", tagSize, wantTags)
	}

	chunks := file.RowGroups()[rowGroup].ColumnChunks()
	idFilter := chunks[idIndex].BloomFilter()
	tagFilter := chunks[tagIndex].BloomFilter()
	if idFilter == nil || tagFilter == nil {
		t.Fatal("bloom filter interface is nil")
	}
	for _, row := range rows {
		ok, err := idFilter.Check(Int64Value(row.ID))
		if err != nil || !ok {
			t.Errorf("id %d in bloom filter: ok=%v err=%v", row.ID, ok, err)
		}
		for _, tag := range row.Tags {
			ok, err := tagFilter.Check(Int64Value(tag))
			if err != nil || !ok {
				t.Errorf("tag %d in bloom filter: ok=%v err=%v", tag, ok, err)
			}
		}
	}
	// Keep the bitsets reachable so a caller can compare them.
	if idBits == nil || tagBits == nil {
		t.Fatal("missing bitset")
	}
}

func bloomBitsets(t *testing.T, file *File, rowGroup int) (id, tags []byte) {
	t.Helper()
	idIndex, _ := bloomColumn(t, file, rowGroup, "id")
	tagIndex, _ := bloomColumn(t, file, rowGroup, "tags", "list", "element")
	_, id = bloomFilterBits(t, file, rowGroup, idIndex)
	_, tags = bloomFilterBits(t, file, rowGroup, tagIndex)
	return id, tags
}

func allocOf(fn func()) uint64 {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// TestWriteRowGroupBloomFilterInconsistentNumValues copies row groups into a
// writer configured with SplitBlockFilter. Source files are valid; some copies
// rewrite column NumValues in the footer before the copy.
func TestWriteRowGroupBloomFilterInconsistentNumValues(t *testing.T) {
	forgedSize := SplitBlockFilter(bloomCopyBits, "id").Size(inconsistentNumValues)
	if forgedSize < 32<<20 {
		t.Fatalf("test count %d sizes a filter of %d bytes; want a large filter", inconsistentNumValues, forgedSize)
	}

	reference := func(t *testing.T, rows []bloomCopyRow) (id, tags []byte) {
		t.Helper()
		file := openBloomCopyFile(t, writeBloomCopyFile(t, rows, bloomCopyFilters()))
		if len(rows) == 0 {
			if n := len(file.RowGroups()); n != 0 {
				t.Fatalf("direct write of zero rows produced %d row groups", n)
			}
			return nil, nil
		}
		assertBloomCopyRowGroup(t, file, 0, rows)
		return bloomBitsets(t, file, 0)
	}

	copyFile := func(t *testing.T, rows []bloomCopyRow, numValues int64, prime []bloomCopyRow) []byte {
		t.Helper()
		data := writeBloomCopyFile(t, rows)
		if numValues != 0 {
			data = rewriteColumnNumValues(t, data, numValues)
		}
		src := openBloomCopyFile(t, data)
		if len(src.RowGroups()) != 1 {
			t.Fatalf("source row groups = %d, want 1", len(src.RowGroups()))
		}
		n, out := copyBloomRows(t, src.RowGroups()[0], prime)
		if n != int64(len(rows)) {
			t.Fatalf("WriteRowGroup wrote %d rows, want %d", n, len(rows))
		}
		return out
	}

	t.Run("consistent", func(t *testing.T) {
		for _, n := range []int{1, 17} {
			for _, descending := range []bool{false, true} {
				rows := bloomCopyRows(n, descending)
				wantID, wantTags := reference(t, rows)
				out := openBloomCopyFile(t, copyFile(t, rows, 0, nil))
				assertBloomCopyRowGroup(t, out, 0, rows)
				gotID, gotTags := bloomBitsets(t, out, 0)
				if !bytes.Equal(gotID, wantID) || !bytes.Equal(gotTags, wantTags) {
					t.Errorf("n=%d descending=%v: copied bloom filter differs from a direct write", n, descending)
				}
			}
		}
		// Same values in either order produce the same filter.
		ascID, ascTags := reference(t, bloomCopyRows(17, false))
		descID, descTags := reference(t, bloomCopyRows(17, true))
		if !bytes.Equal(ascID, descID) || !bytes.Equal(ascTags, descTags) {
			t.Error("bloom filter bitset changed with row order")
		}
	})

	t.Run("buffer", func(t *testing.T) {
		for _, n := range []int{0, 1, 17} {
			rows := bloomCopyRows(n, false)
			buf := NewGenericBuffer[bloomCopyRow]()
			if len(rows) > 0 {
				if _, err := buf.Write(rows); err != nil {
					t.Fatal(err)
				}
			}
			for _, primeN := range []int{0, 1} {
				prime := bloomCopyRows(primeN, false)
				// Prime ids overlap the source. Shift them so the two row
				// groups stay distinguishable.
				for i := range prime {
					prime[i].ID = -prime[i].ID
					for j := range prime[i].Tags {
						prime[i].Tags[j] = -prime[i].Tags[j]
					}
				}
				nWritten, out := copyBloomRows(t, buf, prime)
				if nWritten != int64(len(rows)) {
					t.Fatalf("n=%d prime=%d: wrote %d rows, want %d", n, primeN, nWritten, len(rows))
				}
				file := openBloomCopyFile(t, out)
				wantGroups := 0
				if primeN > 0 {
					wantGroups++
				}
				if n > 0 {
					wantGroups++
				}
				if got := len(file.RowGroups()); got != wantGroups {
					t.Fatalf("n=%d prime=%d: row groups = %d, want %d", n, primeN, got, wantGroups)
				}
				next := 0
				if primeN > 0 {
					assertBloomCopyRowGroup(t, file, 0, prime)
					next = 1
				}
				if n > 0 {
					assertBloomCopyRowGroup(t, file, next, rows)
					wantID, wantTags := reference(t, rows)
					gotID, gotTags := bloomBitsets(t, file, next)
					if !bytes.Equal(gotID, wantID) || !bytes.Equal(gotTags, wantTags) {
						t.Errorf("n=%d: buffer copy filter differs from a direct write", n)
					}
				}
			}
		}
	})

	t.Run("primed destination", func(t *testing.T) {
		rows := bloomCopyRows(17, false)
		prime := bloomCopyRows(1, false)
		prime[0].ID = -7
		prime[0].Tags = []int64{-8, -9}
		wantPrimeID, wantPrimeTags := reference(t, prime)
		wantID, wantTags := reference(t, rows)
		for _, numValues := range []int64{0, -1, inconsistentNumValues} {
			out := openBloomCopyFile(t, copyFile(t, rows, numValues, prime))
			if got := len(out.RowGroups()); got != 2 {
				t.Fatalf("numValues=%d: row groups = %d, want 2", numValues, got)
			}
			assertBloomCopyRowGroup(t, out, 0, prime)
			assertBloomCopyRowGroup(t, out, 1, rows)
			gotPrimeID, gotPrimeTags := bloomBitsets(t, out, 0)
			gotID, gotTags := bloomBitsets(t, out, 1)
			if !bytes.Equal(gotPrimeID, wantPrimeID) || !bytes.Equal(gotPrimeTags, wantPrimeTags) {
				t.Errorf("numValues=%d: destination row group filter changed", numValues)
			}
			if !bytes.Equal(gotID, wantID) || !bytes.Equal(gotTags, wantTags) {
				t.Errorf("numValues=%d: copied filter differs from a direct write", numValues)
			}
		}
	})

	assertBounded := func(t *testing.T, delta uint64) {
		t.Helper()
		// Well under one forged column, and under two of them.
		limit := uint64(forgedSize) / 8
		if delta >= limit {
			t.Fatalf("allocated %d bytes, want well under forged filter size %d", delta, forgedSize)
		}
	}

	t.Run("huge", func(t *testing.T) {
		rows := bloomCopyRows(17, false)
		wantID, wantTags := reference(t, rows)
		src := openBloomCopyFile(t, rewriteColumnNumValues(t, writeBloomCopyFile(t, rows), inconsistentNumValues))
		var out []byte
		delta := allocOf(func() {
			n, buf := copyBloomRows(t, src.RowGroups()[0], nil)
			if n != int64(len(rows)) {
				t.Fatalf("WriteRowGroup wrote %d rows, want %d", n, len(rows))
			}
			out = buf
		})
		assertBounded(t, delta)
		file := openBloomCopyFile(t, out)
		assertBloomCopyRowGroup(t, file, 0, rows)
		gotID, gotTags := bloomBitsets(t, file, 0)
		if !bytes.Equal(gotID, wantID) || !bytes.Equal(gotTags, wantTags) {
			t.Error("huge NumValues: bloom filter differs from a direct write")
		}
	})

	t.Run("negative", func(t *testing.T) {
		rows := bloomCopyRows(17, true)
		wantID, wantTags := reference(t, rows)
		out := openBloomCopyFile(t, copyFile(t, rows, -1, nil))
		assertBloomCopyRowGroup(t, out, 0, rows)
		gotID, gotTags := bloomBitsets(t, out, 0)
		if !bytes.Equal(gotID, wantID) || !bytes.Equal(gotTags, wantTags) {
			t.Error("negative NumValues: bloom filter differs from a direct write")
		}
	})

	t.Run("row path", func(t *testing.T) {
		prevCopy, prevReencode := disableWriteCopy, disableWriteReencode
		disableWriteCopy, disableWriteReencode = true, true
		t.Cleanup(func() {
			disableWriteCopy, disableWriteReencode = prevCopy, prevReencode
		})
		for _, n := range []int{1, 17} {
			rows := bloomCopyRows(n, false)
			wantID, wantTags := reference(t, rows)
			for _, numValues := range []int64{0, -1, inconsistentNumValues} {
				data := writeBloomCopyFile(t, rows)
				if numValues != 0 {
					data = rewriteColumnNumValues(t, data, numValues)
				}
				src := openBloomCopyFile(t, data)
				var out []byte
				copyRows := func() {
					wrote, buf := copyBloomRows(t, src.RowGroups()[0], nil)
					if wrote != int64(len(rows)) {
						t.Fatalf("WriteRowGroup wrote %d rows, want %d", wrote, len(rows))
					}
					out = buf
				}
				if numValues == inconsistentNumValues && n == 17 {
					if delta := allocOf(copyRows); delta >= uint64(forgedSize)/8 {
						t.Fatalf("row path allocated %d bytes, want well under %d", delta, forgedSize)
					}
				} else {
					copyRows()
				}
				file := openBloomCopyFile(t, out)
				assertBloomCopyRowGroup(t, file, 0, rows)
				gotID, gotTags := bloomBitsets(t, file, 0)
				if !bytes.Equal(gotID, wantID) || !bytes.Equal(gotTags, wantTags) {
					t.Errorf("n=%d numValues=%d: row path filter differs from a direct write", n, numValues)
				}
			}
		}
	})

	t.Run("packed", func(t *testing.T) {
		left := bloomCopyRows(4, false)
		right := bloomCopyRows(5, true)
		for i := range right {
			right[i].ID += 100
			for j := range right[i].Tags {
				right[i].Tags[j] += 100
			}
		}
		combined := append(append([]bloomCopyRow{}, left...), right...)
		wantID, wantTags := reference(t, combined)

		openMerged := func(t *testing.T, numValues int64) RowGroup {
			t.Helper()
			a := writeBloomCopyFile(t, left)
			b := writeBloomCopyFile(t, right)
			if numValues != 0 {
				a = rewriteColumnNumValues(t, a, numValues)
			}
			fa := openBloomCopyFile(t, a)
			fb := openBloomCopyFile(t, b)
			merged, err := MergeRowGroups([]RowGroup{fa.RowGroups()[0], fb.RowGroups()[0]})
			if err != nil {
				t.Fatal(err)
			}
			return merged
		}

		for _, numValues := range []int64{0, -1, inconsistentNumValues} {
			merged := openMerged(t, numValues)
			var out []byte
			copyMerged := func() {
				n, buf := copyBloomRows(t, merged, nil)
				if n != int64(len(combined)) {
					t.Fatalf("numValues=%d: wrote %d rows, want %d", numValues, n, len(combined))
				}
				out = buf
			}
			if numValues == inconsistentNumValues {
				if delta := allocOf(copyMerged); delta >= uint64(forgedSize)/8 {
					t.Fatalf("packed copy allocated %d bytes, want well under %d", delta, forgedSize)
				}
			} else {
				copyMerged()
			}
			file := openBloomCopyFile(t, out)
			if got := len(file.RowGroups()); got != 1 {
				t.Fatalf("numValues=%d: packed row groups = %d, want 1", numValues, got)
			}
			assertBloomCopyRowGroup(t, file, 0, combined)
			gotID, gotTags := bloomBitsets(t, file, 0)
			if !bytes.Equal(gotID, wantID) || !bytes.Equal(gotTags, wantTags) {
				t.Errorf("numValues=%d: packed filter differs from a direct write", numValues)
			}
		}
	})

	t.Run("zero rows", func(t *testing.T) {
		empty := NewGenericBuffer[bloomCopyRow]()
		prime := bloomCopyRows(1, false)
		prime[0].ID = -1
		prime[0].Tags = []int64{-2, -3}
		n, out := copyBloomRows(t, empty, nil)
		if n != 0 {
			t.Fatalf("empty source wrote %d rows", n)
		}
		if groups := len(openBloomCopyFile(t, out).RowGroups()); groups != 0 {
			t.Fatalf("empty source and destination produced %d row groups", groups)
		}
		wantID, wantTags := reference(t, prime)
		n, out = copyBloomRows(t, empty, prime)
		if n != 0 {
			t.Fatalf("empty source wrote %d rows onto a primed destination", n)
		}
		file := openBloomCopyFile(t, out)
		if groups := len(file.RowGroups()); groups != 1 {
			t.Fatalf("primed destination row groups = %d, want 1", groups)
		}
		assertBloomCopyRowGroup(t, file, 0, prime)
		gotID, gotTags := bloomBitsets(t, file, 0)
		if !bytes.Equal(gotID, wantID) || !bytes.Equal(gotTags, wantTags) {
			t.Error("empty source changed the destination bloom filter")
		}
	})
}

func TestLimitSourceBloomFilterValues(t *testing.T) {
	tests := []struct {
		name   string
		rep    byte
		values int64
		rows   int64
		want   int64
		ok     bool
	}{
		{name: "negative values", rep: 0, values: -1, rows: 10, ok: false},
		{name: "negative rows", rep: 0, values: 10, rows: -1, ok: false},
		{name: "zero", rep: 0, values: 0, rows: 0, want: 0, ok: true},
		{name: "one row", rep: 0, values: 1, rows: 1, want: 1, ok: true},
		{name: "many rows", rep: 0, values: 17, rows: 17, want: 17, ok: true},
		{name: "non-repeated above row count", rep: 0, values: inconsistentNumValues, rows: 17, want: 17, ok: true},
		{name: "non-repeated below row count", rep: 0, values: 4, rows: 17, want: 4, ok: true},
		{name: "repeated above row count", rep: 1, values: 40, rows: 17, want: 40, ok: true},
		{name: "repeated negative", rep: 1, values: -1, rows: 17, ok: false},
		{name: "repeated zero values", rep: 1, values: 0, rows: 17, want: 0, ok: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := limitSourceBloomFilterValues(tt.rep, tt.values, tt.rows)
			if ok != tt.ok || (ok && got != tt.want) {
				t.Fatalf("limitSourceBloomFilterValues(%d, %d, %d) = (%d, %v), want (%d, %v)",
					tt.rep, tt.values, tt.rows, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestBloomFilterPreallocSize(t *testing.T) {
	filter := SplitBlockFilter(bloomCopyBits, "id")
	if _, ok := bloomFilterPreallocSize(filter, -1); ok {
		t.Fatal("negative count was accepted")
	}
	if n, ok := bloomFilterPreallocSize(filter, 0); !ok || n != filter.Size(0) {
		t.Fatalf("zero count = (%d, %v), want (%d, true)", n, ok, filter.Size(0))
	}
	if n, ok := bloomFilterPreallocSize(filter, 17); !ok || n != filter.Size(17) {
		t.Fatalf("17 values = (%d, %v), want (%d, true)", n, ok, filter.Size(17))
	}
	if _, ok := bloomFilterPreallocSize(filter, inconsistentNumValues); ok {
		t.Fatal("huge count was accepted for preallocation")
	}
	if _, ok := bloomFilterPreallocSize(filter, math.MaxInt64); ok {
		t.Fatal("max int64 count was accepted for preallocation")
	}
	if _, ok := bloomFilterPreallocSize(nil, 17); ok {
		t.Fatal("nil filter was accepted")
	}
}

type bloomCountChunk struct{ n int64 }

func (c bloomCountChunk) Type() Type                        { return Int64Type }
func (c bloomCountChunk) Column() int                       { return 0 }
func (c bloomCountChunk) Pages() Pages                      { return nil }
func (c bloomCountChunk) ColumnIndex() (ColumnIndex, error) { return nil, nil }
func (c bloomCountChunk) OffsetIndex() (OffsetIndex, error) { return nil, nil }
func (c bloomCountChunk) BloomFilter() BloomFilter          { return nil }
func (c bloomCountChunk) NumValues() int64                  { return c.n }

type bloomCountGroup struct {
	rows int64
	cols []ColumnChunk
}

func (g bloomCountGroup) NumRows() int64                  { return g.rows }
func (g bloomCountGroup) ColumnChunks() []ColumnChunk     { return g.cols }
func (g bloomCountGroup) Schema() *Schema                 { return nil }
func (g bloomCountGroup) SortingColumns() []SortingColumn { return nil }
func (g bloomCountGroup) Rows() Rows                      { return nil }

func TestSumSourceBloomFilterValues(t *testing.T) {
	flat := &ColumnWriter{maxRepetitionLevel: 0}
	repeated := &ColumnWriter{maxRepetitionLevel: 1}
	group := func(rows, values int64) RowGroup {
		return bloomCountGroup{rows: rows, cols: []ColumnChunk{bloomCountChunk{n: values}}}
	}

	total, ok := sumSourceBloomFilterValues(flat, nil, 0)
	if !ok || total != 0 {
		t.Fatalf("no segments = (%d, %v), want (0, true)", total, ok)
	}

	total, ok = sumSourceBloomFilterValues(flat, []RowGroup{group(0, 0)}, 0)
	if !ok || total != 0 {
		t.Fatalf("zero = (%d, %v), want (0, true)", total, ok)
	}
	total, ok = sumSourceBloomFilterValues(flat, []RowGroup{group(1, 1)}, 0)
	if !ok || total != 1 {
		t.Fatalf("one = (%d, %v), want (1, true)", total, ok)
	}
	total, ok = sumSourceBloomFilterValues(flat, []RowGroup{group(4, 4), group(5, 5)}, 0)
	if !ok || total != 9 {
		t.Fatalf("many = (%d, %v), want (9, true)", total, ok)
	}
	// A non-repeated count above the segment row count contributes only the rows.
	total, ok = sumSourceBloomFilterValues(flat, []RowGroup{group(4, inconsistentNumValues), group(5, 5)}, 0)
	if !ok || total != 9 {
		t.Fatalf("capped = (%d, %v), want (9, true)", total, ok)
	}
	if _, ok := sumSourceBloomFilterValues(flat, []RowGroup{group(4, -1)}, 0); ok {
		t.Fatal("negative flat count was accepted")
	}
	if _, ok := sumSourceBloomFilterValues(repeated, []RowGroup{group(4, -1)}, 0); ok {
		t.Fatal("negative repeated count was accepted")
	}
	// Repeated columns keep counts above the row count.
	total, ok = sumSourceBloomFilterValues(repeated, []RowGroup{group(2, 5), group(3, 8)}, 0)
	if !ok || total != 13 {
		t.Fatalf("repeated = (%d, %v), want (13, true)", total, ok)
	}
	if _, ok := sumSourceBloomFilterValues(repeated, []RowGroup{
		group(1, math.MaxInt64),
		group(1, math.MaxInt64),
	}, 0); ok {
		t.Fatal("overflowing sum was accepted")
	}
	// An inexact repeated range is not a size.
	base := group(10, 10)
	view := &rangeColumnChunk{base: base.ColumnChunks()[0], off: 0, length: 4, exact: false}
	inexact := bloomCountGroup{rows: 4, cols: []ColumnChunk{view}}
	if _, ok := sumSourceBloomFilterValues(repeated, []RowGroup{inexact}, 0); ok {
		t.Fatal("inexact repeated count was accepted")
	}
}
