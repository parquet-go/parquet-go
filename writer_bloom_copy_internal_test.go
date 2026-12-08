package parquet

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"runtime"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

const bloomCopyBits = 10

// inflatedNumValues is far above the rows in the files built below.
const inflatedNumValues int64 = 1 << 28

// wideInflatedCount sizes one SplitBlockFilter just under maxBloomFilterPreallocBytes.
const wideInflatedCount int64 = 13_000_000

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

func bloomCopyRows(n int) []bloomCopyRow {
	rows := make([]bloomCopyRow, n)
	for i := range rows {
		id := int64(i + 1)
		tags := []int64{id, id + 1000}
		if i%2 == 1 {
			tags = append(tags, id+2000)
		}
		rows[i] = bloomCopyRow{ID: id, Tags: tags}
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

func writeBloomFile(t *testing.T, rows []bloomCopyRow, opts ...WriterOption) []byte {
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

func openBloomFile(t *testing.T, data []byte) *File {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func rewriteFooter(t *testing.T, data []byte, numValues, numRows int64, setRows bool) []byte {
	t.Helper()
	footerSize := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
	footerStart := len(data) - 8 - footerSize
	var proto thrift.CompactProtocol
	var meta format.FileMetaData
	if err := thrift.Unmarshal(&proto, data[footerStart:footerStart+footerSize], &meta); err != nil {
		t.Fatalf("unmarshal footer: %v", err)
	}
	if setRows {
		meta.NumRows = numRows * int64(len(meta.RowGroups))
	}
	for i := range meta.RowGroups {
		if setRows {
			meta.RowGroups[i].NumRows = numRows
		}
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

func bloomBits(t *testing.T, file *File, rowGroup int, path ...string) []byte {
	t.Helper()
	cols := file.Metadata().RowGroups[rowGroup].Columns
	var meta format.ColumnMetaData
	found := false
	for _, col := range cols {
		if slices.Equal([]string(col.MetaData.PathInSchema), path) {
			meta = col.MetaData
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("row group %d: column %v not found", rowGroup, path)
	}
	if meta.BloomFilterOffset == 0 || meta.BloomFilterLength <= 0 {
		t.Fatalf("row group %d column %v: bloom filter missing", rowGroup, path)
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
	want := SplitBlockFilter(bloomCopyBits, path...).Size(meta.NumValues)
	if int(header.NumBytes) != want || len(bits) != want {
		t.Fatalf("column %v bloom filter = %d bytes, want %d", path, header.NumBytes, want)
	}
	return bits
}

func allocOf(fn func()) uint64 {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func directBloomBits(t *testing.T, rows []bloomCopyRow) (id, tags []byte) {
	t.Helper()
	if len(rows) == 0 {
		return nil, nil
	}
	file := openBloomFile(t, writeBloomFile(t, rows, bloomCopyFilters()))
	return bloomBits(t, file, 0, "id"), bloomBits(t, file, 0, "tags", "list", "element")
}

// TestWriteRowGroupBloomFilterNumValues copies row groups into a writer
// configured with SplitBlockFilter. Some copies rewrite footer NumValues first.
func TestWriteRowGroupBloomFilterNumValues(t *testing.T) {
	inflatedSize := SplitBlockFilter(bloomCopyBits, "id").Size(inflatedNumValues)
	if inflatedSize <= maxBloomFilterPreallocBytes {
		t.Fatalf("inflated filter %d bytes is inside the budget %d", inflatedSize, maxBloomFilterPreallocBytes)
	}

	cases := []struct {
		name      string
		n         int
		numValues int64
		prime     bool
		rowPath   bool
		packed    bool
		alloc     bool
	}{
		{name: "consistent", n: 17},
		{name: "negative", n: 17, numValues: -1},
		{name: "huge", n: 17, numValues: inflatedNumValues, alloc: true},
		{name: "primed", n: 17, numValues: -1, prime: true},
		{name: "row path", n: 17, numValues: inflatedNumValues, rowPath: true, alloc: true},
		{name: "packed", n: 4, numValues: inflatedNumValues, packed: true, alloc: true},
		{name: "zero", n: 0},
		{name: "zero primed", n: 0, prime: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.rowPath {
				prevCopy, prevReencode := disableWriteCopy, disableWriteReencode
				disableWriteCopy, disableWriteReencode = true, true
				t.Cleanup(func() {
					disableWriteCopy, disableWriteReencode = prevCopy, prevReencode
				})
			}

			var prime []bloomCopyRow
			if tc.prime {
				prime = bloomCopyRows(1)
				prime[0].ID = -7
				prime[0].Tags = []int64{-8, -9}
			}

			var src RowGroup
			var rows []bloomCopyRow
			switch {
			case tc.n == 0:
				src = NewGenericBuffer[bloomCopyRow]()
			case tc.packed:
				left := bloomCopyRows(tc.n)
				right := bloomCopyRows(tc.n)
				for i := range right {
					right[i].ID += 100
					for j := range right[i].Tags {
						right[i].Tags[j] += 100
					}
				}
				rows = append(append([]bloomCopyRow{}, left...), right...)
				a := writeBloomFile(t, left)
				b := writeBloomFile(t, right)
				if tc.numValues != 0 {
					a = rewriteFooter(t, a, tc.numValues, 0, false)
				}
				fa, fb := openBloomFile(t, a), openBloomFile(t, b)
				merged, err := MergeRowGroups([]RowGroup{fa.RowGroups()[0], fb.RowGroups()[0]})
				if err != nil {
					t.Fatal(err)
				}
				src = merged
			default:
				rows = bloomCopyRows(tc.n)
				data := writeBloomFile(t, rows)
				if tc.numValues != 0 {
					data = rewriteFooter(t, data, tc.numValues, 0, false)
				}
				src = openBloomFile(t, data).RowGroups()[0]
			}

			var n int64
			var out []byte
			copyRows := func() {
				var buf bytes.Buffer
				w := NewGenericWriter[bloomCopyRow](&buf, bloomCopyFilters())
				if len(prime) > 0 {
					if _, err := w.Write(prime); err != nil {
						t.Fatal(err)
					}
				}
				var err error
				n, err = w.WriteRowGroup(src)
				if err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				out = buf.Bytes()
			}
			if tc.alloc {
				if delta := allocOf(copyRows); delta >= uint64(inflatedSize)/8 {
					t.Fatalf("allocated %d bytes, want well under inflated filter size %d", delta, inflatedSize)
				}
			} else {
				copyRows()
			}
			if n != int64(len(rows)) {
				t.Fatalf("WriteRowGroup wrote %d rows, want %d", n, len(rows))
			}
			file := openBloomFile(t, out)
			wantGroups := 0
			if len(prime) > 0 {
				wantGroups++
			}
			if len(rows) > 0 {
				wantGroups++
			}
			if got := len(file.RowGroups()); got != wantGroups {
				t.Fatalf("row groups = %d, want %d", got, wantGroups)
			}
			rg := 0
			if len(prime) > 0 {
				wantID, wantTags := directBloomBits(t, prime)
				if gotID, gotTags := bloomBits(t, file, 0, "id"), bloomBits(t, file, 0, "tags", "list", "element"); !bytes.Equal(gotID, wantID) || !bytes.Equal(gotTags, wantTags) {
					t.Fatal("primed destination filter changed")
				}
				rg = 1
			}
			if len(rows) > 0 {
				wantID, wantTags := directBloomBits(t, rows)
				gotID, gotTags := bloomBits(t, file, rg, "id"), bloomBits(t, file, rg, "tags", "list", "element")
				if !bytes.Equal(gotID, wantID) || !bytes.Equal(gotTags, wantTags) {
					t.Fatal("copied bloom filter differs from a direct write")
				}
			}
		})
	}
}

// TestWriteRowGroupBloomFilterBudget copies a wide file whose footer counts
// size each column's filter just under maxBloomFilterPreallocBytes. The budget
// is shared, so the copy must not allocate one full filter per column.
func TestWriteRowGroupBloomFilterBudget(t *testing.T) {
	const (
		cols    = 100
		groups  = 3
		rowsPer = 2
	)
	one := SplitBlockFilter(bloomCopyBits, "c000").Size(wideInflatedCount)
	if one <= 0 || one > maxBloomFilterPreallocBytes || 2*one <= maxBloomFilterPreallocBytes {
		t.Fatalf("filter size %d is not just under budget %d", one, maxBloomFilterPreallocBytes)
	}

	for _, repeated := range []bool{false, true} {
		name := "flat"
		if repeated {
			name = "repeated"
		}
		t.Run(name, func(t *testing.T) {
			group := make(Group, cols)
			names := make([]string, cols)
			for i := range names {
				names[i] = fmt.Sprintf("c%03d", i)
				if repeated {
					group[names[i]] = List(Int(64))
				} else {
					group[names[i]] = Int(64)
				}
			}
			schema := NewSchema("wide", group)
			filters := make([]BloomFilterColumn, len(schema.Columns()))
			for i, path := range schema.Columns() {
				filters[i] = SplitBlockFilter(bloomCopyBits, path...)
			}
			valuesPerRow := int64(1)
			if repeated {
				valuesPerRow = 2
			}

			writeRows := func(withBloom bool) []byte {
				t.Helper()
				var buf bytes.Buffer
				opts := []WriterOption{schema, MaxRowsPerRowGroup(rowsPer)}
				if withBloom {
					opts = append(opts, BloomFilters(filters...))
				}
				w := NewWriter(&buf, opts...)
				for r := range groups * rowsPer {
					row := make(map[string]any, cols)
					for _, col := range names {
						if repeated {
							row[col] = []int64{int64(r + 1), int64(r + 1000)}
						} else {
							row[col] = int64(r + 1)
						}
					}
					if err := w.Write(row); err != nil {
						t.Fatal(err)
					}
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				return buf.Bytes()
			}

			direct := openBloomFile(t, writeRows(true))
			inflated := openBloomFile(t, rewriteFooter(t, writeRows(false), wideInflatedCount, wideInflatedCount, true))
			if got := len(inflated.RowGroups()); got != groups {
				t.Fatalf("row groups = %d, want %d", got, groups)
			}

			var buf bytes.Buffer
			w := NewWriter(&buf, schema, BloomFilters(filters...))
			delta := allocOf(func() {
				for _, rg := range inflated.RowGroups() {
					if _, err := w.WriteRowGroup(rg); err != nil {
						t.Fatal(err)
					}
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
			})
			// The shared budget is one filter per row group. The copy also builds
			// the tiny filters for the columns that did not fit. The race
			// detector inflates TotalAlloc, so the ceiling is 512 MiB: still
			// far under one filter per column.
			limit := uint64(512 << 20)
			if delta >= limit || delta >= uint64(one)*cols/2 {
				t.Fatalf("allocated %d bytes, want under %d (one filter is %d, %d columns)", delta, limit, one, cols)
			}

			copied := openBloomFile(t, buf.Bytes())
			if got := len(copied.RowGroups()); got != groups {
				t.Fatalf("copied row groups = %d, want %d", got, groups)
			}
			for g := range groups {
				var large int
				var total int
				for i, col := range copied.Metadata().RowGroups[g].Columns {
					meta := col.MetaData
					if meta.NumValues != valuesPerRow*rowsPer {
						t.Errorf("group %d column %v NumValues = %d, want %d", g, meta.PathInSchema, meta.NumValues, valuesPerRow*rowsPer)
					}
					section := io.NewSectionReader(copied, meta.BloomFilterOffset, int64(meta.BloomFilterLength))
					var header format.BloomFilterHeader
					proto := thrift.CompactProtocol{}
					if err := thrift.NewDecoder(proto.NewReader(section)).Decode(&header); err != nil {
						t.Fatal(err)
					}
					total += int(header.NumBytes)
					if int(header.NumBytes) > 1<<20 {
						large++
					}
					directMeta := direct.Metadata().RowGroups[g].Columns[i].MetaData
					if meta.NumValues != directMeta.NumValues {
						t.Errorf("group %d column %v NumValues = %d, direct write %d", g, meta.PathInSchema, meta.NumValues, directMeta.NumValues)
					}
					// The column that consumed the budget may be larger than a
					// direct write. Every other column matches it.
					if int(header.NumBytes) <= 1<<20 {
						want := readBloomBytes(t, direct, g, i)
						got, err := io.ReadAll(section)
						if err != nil {
							t.Fatal(err)
						}
						if !bytes.Equal(got, want) {
							t.Errorf("group %d column %v filter differs from a direct write", g, meta.PathInSchema)
						}
					}
				}
				if large > 1 {
					t.Errorf("group %d has %d filters over 1 MiB, want at most 1", g, large)
				}
				if total > maxBloomFilterPreallocBytes+4096 {
					t.Errorf("group %d bloom filters total %d bytes, budget is %d", g, total, maxBloomFilterPreallocBytes)
				}
			}
		})
	}
}

func readBloomBytes(t *testing.T, file *File, rowGroup, column int) []byte {
	t.Helper()
	meta := file.Metadata().RowGroups[rowGroup].Columns[column].MetaData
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
	return bits
}

// TestColumnBloomValuesRejectsNegativeRows locks the case where a negative
// row count would be copied into the value count. SplitBlockFilter.Size
// converts the count with uint, and some negative counts wrap to a byte
// size inside the shared budget. That filter would be kept, and
// flushFilterPages does not rebuild a non-empty filter.
func TestColumnBloomValuesRejectsNegativeRows(t *testing.T) {
	u := uint64(1)<<63 + 1
	numRows := int64(u)
	size := SplitBlockFilter(bloomCopyBits, "id").Size(numRows)
	if numRows >= 0 || size <= 0 || size > maxBloomFilterPreallocBytes {
		t.Fatalf("Size(%d) = %d, want a negative count whose size fits in %d", numRows, size, maxBloomFilterPreallocBytes)
	}
	if _, ok := columnBloomValues(0, 10, numRows); ok {
		t.Fatal("negative row count was used as a non-repeated value count")
	}
	if _, ok := columnBloomValues(1, 10, numRows); ok {
		t.Fatal("negative row count was accepted for a repeated column")
	}
	if got, ok := columnBloomValues(0, 4, 17); !ok || got != 4 {
		t.Fatalf("consistent count = (%d, %v), want (4, true)", got, ok)
	}
}

func BenchmarkWriteRowGroupBloom(b *testing.B) {
	const numRows = 50_000
	rows := makeBenchRows(numRows)
	var src bytes.Buffer
	sw := NewGenericWriter[benchRow](&src, MaxRowsPerRowGroup(numRows))
	if _, err := sw.Write(rows); err != nil {
		b.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		b.Fatal(err)
	}
	file, err := OpenFile(bytes.NewReader(src.Bytes()), int64(src.Len()))
	if err != nil {
		b.Fatal(err)
	}
	groups := file.RowGroups()
	b.ReportAllocs()
	b.SetBytes(int64(src.Len()))
	b.ResetTimer()
	for b.Loop() {
		w := NewGenericWriter[benchRow](io.Discard, MaxRowsPerRowGroup(numRows), BloomFilters(
			SplitBlockFilter(bloomCopyBits, "id"),
			SplitBlockFilter(bloomCopyBits, "name"),
		))
		for _, rg := range groups {
			if _, err := w.WriteRowGroup(rg); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
