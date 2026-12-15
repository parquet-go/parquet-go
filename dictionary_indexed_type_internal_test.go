package parquet

import (
	"bytes"
	"fmt"
	"io"
	"testing"
	"time"
)

type indexedPageRow struct {
	S  string    `parquet:"s,dict"`
	I  int64     `parquet:"i,dict"`
	TS time.Time `parquet:"ts,timestamp(millisecond),dict"`
	D  int32     `parquet:"d,date,dict"`
	U  [16]byte  `parquet:"u,uuid,dict"`
}

func buildMultiPageDictParquet(tb testing.TB, version, numBatches, batchSize int) ([]byte, []indexedPageRow) {
	tb.Helper()
	var buf bytes.Buffer
	w := NewGenericWriter[indexedPageRow](&buf, DataPageVersion(version), PageBufferSize(128))
	all := make([]indexedPageRow, 0, numBatches*batchSize)
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	batch := make([]indexedPageRow, batchSize)
	for b := range numBatches {
		for i := range batch {
			k := (b*batchSize + i) % 16
			var u [16]byte
			u[15] = byte(k)
			batch[i] = indexedPageRow{
				S:  fmt.Sprintf("value-%02d", k),
				I:  int64(k * 100),
				TS: baseTime.Add(time.Duration(k) * time.Second),
				D:  int32(20000 + k),
				U:  u,
			}
		}
		if _, err := w.Write(batch); err != nil {
			tb.Fatal(err)
		}
		all = append(all, batch...)
	}
	if err := w.Close(); err != nil {
		tb.Fatal(err)
	}
	return buf.Bytes(), all
}

func TestFilePagesCachesIndexedType(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			data, wantRows := buildMultiPageDictParquet(t, version, 20, 64)
			f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatal(err)
			}

			rg := f.RowGroups()[0]
			for colIdx, chunk := range rg.ColumnChunks() {
				pages := chunk.Pages()
				fp, ok := pages.(*FilePages)
				if !ok {
					t.Fatalf("col %d: pages = %T, want *FilePages", colIdx, pages)
				}
				var first *indexedType
				pageCount := 0
				for {
					page, err := pages.ReadPage()
					if err == io.EOF {
						break
					}
					if err != nil {
						t.Fatalf("col %d: ReadPage: %v", colIdx, err)
					}
					dict := page.Dictionary()
					if dict == nil {
						Release(page)
						t.Fatalf("col %d page %d: expected dictionary-encoded page", colIdx, pageCount)
					}
					ipt, ok := page.Type().(indexedPageType)
					if !ok {
						Release(page)
						t.Fatalf("col %d page %d: page.Type() = %T, want indexedPageType", colIdx, pageCount, page.Type())
					}
					if first == nil {
						first = ipt.indexedType
					} else if ipt.indexedType != first {
						Release(page)
						t.Fatalf("col %d page %d: page *indexedType %p != first %p", colIdx, pageCount, ipt.indexedType, first)
					}
					if ipt.indexedType != fp.dictType {
						Release(page)
						t.Fatalf("col %d page %d: page *indexedType %p != FilePages.dictType %p", colIdx, pageCount, ipt.indexedType, fp.dictType)
					}
					if ipt.indexedType.Type != chunk.Type() {
						Release(page)
						t.Fatalf("col %d page %d: page *indexedType.Type = %v, want %v", colIdx, pageCount, ipt.indexedType.Type, chunk.Type())
					}
					if dt, ok := dict.Type().(*indexedType); !ok || dt.Type != dict.Page().Type() {
						Release(page)
						t.Fatalf("col %d page %d: dict.Type() = %v, want %v", colIdx, pageCount, dict.Type(), dict.Page().Type())
					}
					Release(page)
					pageCount++
				}
				if err := pages.Close(); err != nil {
					t.Fatalf("col %d: Close: %v", colIdx, err)
				}
				if fp.dictType != nil {
					t.Fatalf("col %d: FilePages.dictType not cleared on Close", colIdx)
				}
				if pageCount < 2 {
					t.Fatalf("col %d: read %d pages, want at least 2", colIdx, pageCount)
				}
			}

			r := NewGenericReader[indexedPageRow](bytes.NewReader(data))
			defer r.Close()
			got := make([]indexedPageRow, len(wantRows))
			n, err := r.Read(got)
			if err != nil && err != io.EOF {
				t.Fatal(err)
			}
			if n != len(wantRows) {
				t.Fatalf("read %d rows, want %d", n, len(wantRows))
			}
			for i := range wantRows {
				if got[i] != wantRows[i] {
					t.Fatalf("row %d: got %+v, want %+v", i, got[i], wantRows[i])
				}
			}
		})
	}
}

func BenchmarkDecodeIndexedDataPages(b *testing.B) {
	data, _ := buildMultiPageDictParquet(b, 2, 64, 64)
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		b.Fatal(err)
	}
	chunks := f.RowGroups()[0].ColumnChunks()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for _, chunk := range chunks {
			pages := chunk.Pages()
			for {
				page, err := pages.ReadPage()
				if err == io.EOF {
					break
				}
				if err != nil {
					b.Fatal(err)
				}
				Release(page)
			}
			if err := pages.Close(); err != nil {
				b.Fatal(err)
			}
		}
	}
}
