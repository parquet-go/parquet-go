package parquet

import (
	"bytes"
	"io"
	"sort"
	"testing"
	"unsafe"
)

// Column indexes truncate BYTE_ARRAY page bounds (16 bytes by default) but the
// truncated slices used to keep the untruncated values alive in their backing
// arrays. Those indexes are retained until Close, so every committed row group
// pinned the full page min/max values.
func TestRowGroupCommitDropsTruncatedColumnIndexBytes(t *testing.T) {
	t.Run("byte array", func(t *testing.T) {
		const (
			valueSize = 64
			pages     = 5
			groups    = 3
			limit     = DefaultColumnIndexSizeLimit
		)
		type row struct {
			HTML []byte `parquet:"html,string"`
		}

		var buf bytes.Buffer
		w := NewGenericWriter[row](&buf, PageBufferSize(valueSize/2))
		rg := w.BeginGenericRowGroup()

		for g := range groups {
			for p := range pages {
				value := bytes.Repeat([]byte{0x11}, valueSize)
				value[0] = byte(g)
				value[1] = byte(p)
				if _, err := rg.Write([]row{{HTML: value}}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := rg.Commit(); err != nil {
				t.Fatal(err)
			}
		}

		assertTruncatedColumnIndexBytes(t, w.base.writer, limit, func(g int) (min, max []byte) {
			value := bytes.Repeat([]byte{0x11}, valueSize)
			value[0] = byte(g)
			value[1] = 0
			min = value[:limit]
			max = bytes.Clone(min)
			incrementByteArrayInplace(max)
			return min, max
		})

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}
		indexes := f.ColumnIndexes()
		if len(indexes) != groups {
			t.Fatalf("file column indexes = %d, want %d", len(indexes), groups)
		}
		for i, idx := range indexes {
			if len(idx.MinValues) != pages || len(idx.MaxValues) != pages {
				t.Fatalf("row group %d: pages min=%d max=%d, want %d", i, len(idx.MinValues), len(idx.MaxValues), pages)
			}
			wantMin := bytes.Repeat([]byte{0x11}, limit)
			wantMin[0] = byte(i)
			wantMin[1] = 0
			wantMax := bytes.Clone(wantMin)
			incrementByteArrayInplace(wantMax)
			if !bytes.Equal(idx.MinValues[0], wantMin) || !bytes.Equal(idx.MaxValues[0], wantMax) {
				t.Fatalf("row group %d page 0 bounds = %x / %x, want %x / %x", i, idx.MinValues[0], idx.MaxValues[0], wantMin, wantMax)
			}
		}
	})

	t.Run("fixed length byte array", func(t *testing.T) {
		const (
			valueSize = 64
			pages     = 4
			groups    = 2
		)
		type row struct {
			V [valueSize]byte `parquet:"v"`
		}

		w := NewGenericWriter[row](io.Discard, PageBufferSize(valueSize/2))
		rg := w.BeginGenericRowGroup()
		for g := range groups {
			batch := make([]row, pages)
			for p := range pages {
				batch[p].V[0] = byte(g)
				batch[p].V[1] = byte(p)
				for i := 2; i < valueSize; i++ {
					batch[p].V[i] = 0x11
				}
			}
			// One value per page: the buffer target is half a value.
			for p := range pages {
				if _, err := rg.Write(batch[p : p+1]); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := rg.Commit(); err != nil {
				t.Fatal(err)
			}
		}
		assertTruncatedColumnIndexBytes(t, w.base.writer, valueSize, func(g int) (min, max []byte) {
			var value [valueSize]byte
			value[0] = byte(g)
			for i := 2; i < valueSize; i++ {
				value[i] = 0x11
			}
			return value[:], value[:]
		})
	})
}

// A column index returned earlier must stay intact when the indexer is reused
// for the next row group. Reuse appends into the indexer's buffer, so the
// published index has to own its truncated bytes.
func TestColumnIndexTruncationOwnsItsBytes(t *testing.T) {
	const sizeLimit = 16
	value := bytes.Repeat([]byte{0x21}, 128)
	value[0] = 0x02

	indexer := newByteArrayColumnIndexer(sizeLimit)
	indexer.IndexPage(1, 0, makeValueBytes(ByteArray, value), makeValueBytes(ByteArray, value))
	first := indexer.ColumnIndex()
	assertOwnsTruncatedBytes(t, first.MinValues, sizeLimit)
	assertOwnsTruncatedBytes(t, first.MaxValues, sizeLimit)

	wantMin := bytes.Clone(first.MinValues[0])
	wantMax := bytes.Clone(first.MaxValues[0])

	indexer.Reset()
	other := bytes.Repeat([]byte{0x7f}, 256)
	indexer.IndexPage(1, 0, makeValueBytes(ByteArray, other), makeValueBytes(ByteArray, other))
	indexer.IndexPage(1, 0, makeValueBytes(ByteArray, other), makeValueBytes(ByteArray, other))
	second := indexer.ColumnIndex()
	assertOwnsTruncatedBytes(t, second.MinValues, sizeLimit)
	assertOwnsTruncatedBytes(t, second.MaxValues, sizeLimit)

	if !bytes.Equal(first.MinValues[0], wantMin) || !bytes.Equal(first.MaxValues[0], wantMax) {
		t.Fatalf("reused indexer overwrote the previous column index: min %x max %x", first.MinValues[0], first.MaxValues[0])
	}

	fixed := FixedLenByteArrayType(64).NewColumnIndexer(sizeLimit)
	fixedValue := bytes.Repeat([]byte{0x21}, 64)
	fixed.IndexPage(1, 0, makeValueBytes(FixedLenByteArray, fixedValue), makeValueBytes(FixedLenByteArray, fixedValue))
	fixedIndex := fixed.ColumnIndex()
	if !bytes.Equal(fixedIndex.MinValues[0], fixedValue) || !bytes.Equal(fixedIndex.MaxValues[0], fixedValue) {
		t.Fatalf("fixed bounds = %x / %x, want %x", fixedIndex.MinValues[0], fixedIndex.MaxValues[0], fixedValue)
	}
	assertOwnedColumnIndexBytes(t, fixedIndex.MinValues)
	assertOwnedColumnIndexBytes(t, fixedIndex.MaxValues)
}

func assertTruncatedColumnIndexBytes(t *testing.T, w *writer, limit int, page0 func(group int) (min, max []byte)) {
	t.Helper()
	if len(w.columnIndexes) == 0 {
		t.Fatal("writer kept no column indexes")
	}
	for g, indexes := range w.columnIndexes {
		if len(indexes) != 1 {
			t.Fatalf("row group %d: columns = %d, want 1", g, len(indexes))
		}
		idx := indexes[0]
		if len(idx.MinValues) == 0 || len(idx.MaxValues) == 0 {
			t.Fatalf("row group %d: empty column index", g)
		}
		assertOwnsTruncatedBytes(t, idx.MinValues, limit)
		assertOwnsTruncatedBytes(t, idx.MaxValues, limit)
		wantMin, wantMax := page0(g)
		if !bytes.Equal(idx.MinValues[0], wantMin) || !bytes.Equal(idx.MaxValues[0], wantMax) {
			t.Fatalf("row group %d page 0 bounds = %x / %x, want %x / %x", g, idx.MinValues[0], idx.MaxValues[0], wantMin, wantMax)
		}
	}
}

func assertOwnsTruncatedBytes(t *testing.T, values [][]byte, limit int) {
	t.Helper()
	logical := 0
	for _, v := range values {
		if len(v) > limit {
			t.Errorf("truncated value length = %d, limit %d", len(v), limit)
		}
		logical += len(v)
	}
	retained := byteSliceFootprint(values)
	if retained != logical {
		t.Errorf("column index retained %d bytes for %d logical bytes", retained, logical)
	}
}

// byteSliceFootprint is the number of distinct bytes reachable through values,
// including capacity past len. Subslices of one backing array count once.
func byteSliceFootprint(values [][]byte) int {
	type span struct{ lo, hi uintptr }
	spans := make([]span, 0, len(values))
	for _, v := range values {
		if cap(v) == 0 {
			continue
		}
		lo := uintptr(unsafe.Pointer(unsafe.SliceData(v)))
		spans = append(spans, span{lo, lo + uintptr(cap(v))})
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i].lo < spans[j].lo })
	total := 0
	var cur span
	open := false
	for _, s := range spans {
		if !open || s.lo > cur.hi {
			if open {
				total += int(cur.hi - cur.lo)
			}
			cur = s
			open = true
			continue
		}
		if s.hi > cur.hi {
			cur.hi = s.hi
		}
	}
	if open {
		total += int(cur.hi - cur.lo)
	}
	return total
}
