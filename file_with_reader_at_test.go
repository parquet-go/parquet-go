package parquet_test

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"weak"

	"github.com/parquet-go/parquet-go"
)

type trackingReaderAt struct {
	r        io.ReaderAt
	poisoned atomic.Bool
	reads    atomic.Int64
	maxOff   atomic.Int64
}

func newTrackingReaderAt(data []byte) *trackingReaderAt {
	return &trackingReaderAt{r: bytes.NewReader(data)}
}

func (t *trackingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	t.reads.Add(1)
	if t.poisoned.Load() {
		return 0, errors.New("read from poisoned reader")
	}
	end := off + int64(len(p))
	for cur := t.maxOff.Load(); end > cur && !t.maxOff.CompareAndSwap(cur, end); cur = t.maxOff.Load() {
	}
	return t.r.ReadAt(p, off)
}

type countingKeyRetriever struct {
	inner parquet.KeyRetriever
	calls atomic.Int64
	fail  atomic.Bool
}

func (c *countingKeyRetriever) FooterKey(meta []byte) ([]byte, error) {
	c.calls.Add(1)
	if c.fail.Load() {
		return nil, errors.New("unexpected post-open FooterKey call")
	}
	return c.inner.FooterKey(meta)
}

func (c *countingKeyRetriever) ColumnKey(path []string, meta []byte) ([]byte, error) {
	c.calls.Add(1)
	if c.fail.Load() {
		return nil, errors.New("unexpected post-open ColumnKey call")
	}
	return c.inner.ColumnKey(path, meta)
}

type withReaderAtRow struct {
	ID     int64  `parquet:"id"`
	Name   string `parquet:"name"`
	Nested struct {
		Tag string `parquet:"tag"`
	} `parquet:"nested"`
}

func buildWithReaderAtTestFile(t *testing.T, numRowGroups int, opts ...parquet.WriterOption) ([]byte, []withReaderAtRow) {
	t.Helper()
	var buf bytes.Buffer
	baseOpts := append([]parquet.WriterOption{
		parquet.BloomFilters(parquet.SplitBlockFilter(10, "name")),
		parquet.PageBufferSize(128),
		parquet.SortingWriterConfig(parquet.SortingColumns(parquet.Ascending("id"))),
	}, opts...)
	w := parquet.NewGenericWriter[withReaderAtRow](&buf, baseOpts...)
	var want []withReaderAtRow
	for rg := range numRowGroups {
		batch := make([]withReaderAtRow, 20)
		for i := range batch {
			id := int64(rg*20 + i)
			batch[i].ID = id
			batch[i].Name = string(rune('a' + (id % 26)))
			batch[i].Nested.Tag = string(rune('A' + (id % 26)))
		}
		if _, err := w.Write(batch); err != nil {
			t.Fatalf("write batch %d: %v", rg, err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("flush batch %d: %v", rg, err)
		}
		want = append(want, batch...)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}
	return buf.Bytes(), want
}

func readAllRowsFromRowGroup[T any](rg parquet.RowGroup) ([]T, error) {
	r := parquet.NewGenericRowGroupReader[T](rg)
	defer r.Close()
	out := make([]T, rg.NumRows())
	n, err := r.Read(out)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return out[:n], nil
}

func copyPages(pages parquet.Pages) (int64, error) {
	defer pages.Close()
	return parquet.CopyPages(nopPageWriter{}, pages)
}

func TestFileWithReaderAt(t *testing.T) {
	customSchema := parquet.SchemaOf(new(withReaderAtRow))
	cases := []struct {
		name         string
		writerOpts   []parquet.WriterOption
		openOpts     []parquet.FileOption
		customSchema bool
	}{
		{name: "default_uncompressed_bloom"},
		{name: "gzip_bloom_lazy", writerOpts: []parquet.WriterOption{parquet.BloomFilterCompression(&parquet.Gzip)}},
		{name: "prefetched_uncompressed_bloom", openOpts: []parquet.FileOption{parquet.PrefetchBloomFilters(true)}},
		{name: "prefetched_gzip_bloom", writerOpts: []parquet.WriterOption{parquet.BloomFilterCompression(&parquet.Gzip)}, openOpts: []parquet.FileOption{parquet.PrefetchBloomFilters(true)}},
		{name: "skip_indexes_and_bloom", writerOpts: []parquet.WriterOption{parquet.BloomFilterCompression(&parquet.Gzip)}, openOpts: []parquet.FileOption{parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true)}},
		{name: "async_mode", openOpts: []parquet.FileOption{parquet.FileReadMode(parquet.ReadModeAsync)}},
		{name: "custom_schema", openOpts: []parquet.FileOption{parquet.FileSchema(customSchema)}, customSchema: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data, want := buildWithReaderAtTestFile(t, 3, tc.writerOpts...)
			orig := newTrackingReaderAt(data)
			f, err := parquet.OpenFile(orig, int64(len(data)), tc.openOpts...)
			if err != nil {
				t.Fatalf("OpenFile: %v", err)
			}

			origReadsBefore := orig.reads.Load()
			orig.poisoned.Store(true)

			fresh := newTrackingReaderAt(data)
			f2 := f.WithReaderAt(fresh)

			if got := fresh.reads.Load(); got != 0 {
				t.Fatalf("WithReaderAt performed %d reads, want 0", got)
			}
			if tc.customSchema {
				if f2.Schema() != customSchema {
					t.Fatalf("f2.Schema() did not reuse custom schema")
				}
			} else if f2.Schema() == f.Schema() || f2.Schema().Fields()[0] != f2.Root().Column("id") {
				t.Fatalf("f2.Schema() was not rebound to f2.Root()")
			}

			var magic [4]byte
			if _, err := f2.ReadAt(magic[:], 0); err != nil || string(magic[:]) != "PAR1" {
				t.Fatalf("f2.ReadAt(0) = (%q, %v), want (PAR1, nil)", magic[:], err)
			}

			var gotRows []withReaderAtRow
			for rgIdx, rg := range f2.RowGroups() {
				if rg.(*parquet.FileRowGroup).File() != f2 {
					t.Fatalf("rg[%d].File() != f2", rgIdx)
				}
				if sc := rg.SortingColumns(); len(sc) != 1 || !reflect.DeepEqual(sc[0].Path(), []string{"id"}) || sc[0].Descending() {
					t.Fatalf("rg[%d].SortingColumns() = %v, want [ascending(id)]", rgIdx, sc)
				}
				rows, err := readAllRowsFromRowGroup[withReaderAtRow](rg)
				if err != nil {
					t.Fatalf("rg[%d] generic read: %v", rgIdx, err)
				}
				gotRows = append(gotRows, rows...)
				rawRows := rg.Rows()
				n, err := parquet.CopyRows(discardRows{}, rawRows)
				rawRows.Close()
				if err != nil || n != rg.NumRows() {
					t.Fatalf("rg[%d] Rows() = (%d, %v), want (%d, nil)", rgIdx, n, err, rg.NumRows())
				}
				for colIdx, cc := range rg.ColumnChunks() {
					if cc.(*parquet.FileColumnChunk).File() != f2 {
						t.Fatalf("rg[%d].col[%d].File() != f2", rgIdx, colIdx)
					}
					if _, err := cc.ColumnIndex(); err != nil {
						t.Fatalf("rg[%d].col[%d].ColumnIndex(): %v", rgIdx, colIdx, err)
					}
					if _, err := cc.OffsetIndex(); err != nil {
						t.Fatalf("rg[%d].col[%d].OffsetIndex(): %v", rgIdx, colIdx, err)
					}
					if bf := cc.BloomFilter(); bf != nil {
						ok, err := bf.Check(parquet.ValueOf("a"))
						if err != nil || (!ok && rgIdx == 0) {
							t.Fatalf("rg[%d].col[%d].BloomFilter().Check(a) = (%v, %v)", rgIdx, colIdx, ok, err)
						}
					}
				}
			}
			if !reflect.DeepEqual(gotRows, want) {
				t.Fatalf("rows mismatch: got %d rows, want %d", len(gotRows), len(want))
			}

			if n, err := copyPages(f2.Root().Column("id").Pages()); err != nil || n != int64(len(want)) {
				t.Fatalf("Root().Column(id).Pages() = (%d, %v), want (%d, nil)", n, err, len(want))
			}
			if n, err := copyPages(f2.Root().Column("nested").Column("tag").Pages()); err != nil || n != int64(len(want)) {
				t.Fatalf("Root().Column(nested).Column(tag).Pages() = (%d, %v), want (%d, nil)", n, err, len(want))
			}

			var copyBuf bytes.Buffer
			cw := parquet.NewWriter(&copyBuf, f2.Schema(), parquet.BloomFilters(parquet.SplitBlockFilter(10, "name")))
			for _, rg := range f2.RowGroups() {
				if _, err := cw.WriteRowGroup(rg); err != nil {
					t.Fatalf("WriteRowGroup: %v", err)
				}
			}
			if err := cw.Close(); err != nil {
				t.Fatalf("close copy writer: %v", err)
			}

			if got := orig.reads.Load(); got != origReadsBefore {
				t.Fatalf("original reader received %d reads after WithReaderAt, want 0", got-origReadsBefore)
			}
			if fresh.reads.Load() == 0 {
				t.Fatalf("expected reads on fresh reader, got 0")
			}
			if fresh.maxOff.Load() > int64(len(data))-8 {
				t.Fatalf("fresh reader read up to offset %d (file size %d), footer was re-read", fresh.maxOff.Load(), len(data))
			}
		})
	}
}

func TestFileWithReaderAtBytesReaderLazyBloom(t *testing.T) {
	for _, tc := range []struct {
		name       string
		writerOpts []parquet.WriterOption
	}{
		{name: "uncompressed"},
		{name: "gzip", writerOpts: []parquet.WriterOption{parquet.BloomFilterCompression(&parquet.Gzip)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, _ := buildWithReaderAtTestFile(t, 1, tc.writerOpts...)
			f := openParquet(t, data, parquet.SkipBloomFilters(true))
			if bf := f.RowGroups()[0].ColumnChunks()[1].BloomFilter(); bf == nil {
				t.Fatalf("expected bloom filter on name column")
			}

			fresh := newTrackingReaderAt(data)
			f2 := f.WithReaderAt(fresh)
			ok, err := f2.RowGroups()[0].ColumnChunks()[1].BloomFilter().Check(parquet.ValueOf("a"))
			if err != nil || !ok {
				t.Fatalf("bf2.Check(a) = (%v, %v), want (true, nil)", ok, err)
			}
			if fresh.reads.Load() == 0 {
				t.Fatalf("expected rebound bloom filter to read from fresh reader, got 0 reads")
			}
		})
	}
}

func TestFileWithReaderAtGzipBloomTransientError(t *testing.T) {
	data, _ := buildWithReaderAtTestFile(t, 1, parquet.BloomFilterCompression(&parquet.Gzip))
	orig := newTrackingReaderAt(data)
	f, err := parquet.OpenFile(orig, int64(len(data)))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}

	orig.poisoned.Store(true)
	if _, err := f.RowGroups()[0].ColumnChunks()[1].BloomFilter().Check(parquet.ValueOf("a")); err == nil {
		t.Fatalf("expected error checking gzip bloom filter on poisoned reader")
	}

	f2 := f.WithReaderAt(newTrackingReaderAt(data))
	ok, err := f2.RowGroups()[0].ColumnChunks()[1].BloomFilter().Check(parquet.ValueOf("a"))
	if err != nil || !ok {
		t.Fatalf("rebound gzip bloom Check(a) = (%v, %v), want (true, nil)", ok, err)
	}
}

func TestFileWithReaderAtEmptyGroupGC(t *testing.T) {
	type emptyGroupRow struct {
		ID    int64    `parquet:"id"`
		Empty struct{} `parquet:"empty"`
	}
	data := writeParquet(t, []emptyGroupRow{{ID: 1}, {ID: 2}})

	var weakFile weak.Pointer[parquet.File]
	var weakOrig weak.Pointer[trackingReaderAt]
	var f2 *parquet.File
	func() {
		orig := newTrackingReaderAt(data)
		f, err := parquet.OpenFile(orig, int64(len(data)))
		if err != nil {
			t.Fatalf("OpenFile: %v", err)
		}
		weakFile = weak.Make(f)
		weakOrig = weak.Make(orig)
		f2 = f.WithReaderAt(newTrackingReaderAt(data))
	}()

	for range 20 {
		runtime.GC()
		if weakFile.Value() == nil && weakOrig.Value() == nil {
			break
		}
	}
	if weakFile.Value() != nil || weakOrig.Value() != nil {
		t.Fatalf("original File (%v) or ReaderAt (%v) remained reachable from clone", weakFile.Value() != nil, weakOrig.Value() != nil)
	}
	runtime.KeepAlive(f2)
}

func TestFileWithReaderAtNil(t *testing.T) {
	var nilFile *parquet.File
	if got := nilFile.WithReaderAt(bytes.NewReader(nil)); got != nil {
		t.Fatalf("(*File)(nil).WithReaderAt(...) = %v, want nil", got)
	}
	defer func() {
		const want = "parquet: (*File).WithReaderAt called with nil reader"
		if got, ok := recover().(string); !ok || got != want {
			t.Fatalf("panic = %q, want %q", got, want)
		}
	}()
	_ = new(parquet.File).WithReaderAt(nil)
}

func TestFileWithReaderAtEncrypted(t *testing.T) {
	footerKey := aes128Key(0x10)
	colKeys := map[string][]byte{"name": aes128Key(0x20), "value": aes128Key(0x30)}
	want := []encryptionTestRow{{Name: "alice", Value: 1}, {Name: "bob", Value: 2}, {Name: "carol", Value: 3}}

	cases := []struct {
		name      string
		encCfg    *parquet.EncryptionConfig
		retriever parquet.KeyRetriever
		wantMiss  bool
	}{
		{
			name:      "aes_gcm_v1_encrypted_footer_with_missing_key",
			encCfg:    &parquet.EncryptionConfig{EncryptedFooter: true, FooterKey: footerKey, ColumnKeys: colKeys},
			retriever: &partialKeyRetriever{footerKey: footerKey, columnKeys: map[string][]byte{"name": colKeys["name"]}},
			wantMiss:  true,
		},
		{
			name:      "aes_gcm_ctr_v1_plaintext_signed_footer",
			encCfg:    &parquet.EncryptionConfig{Algorithm: parquet.AES_GCM_CTR_V1, FooterKey: footerKey, ColumnKeys: colKeys},
			retriever: &staticKeyRetriever{footerKey: footerKey, columnKeys: colKeys},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := writeParquet(t, want, parquet.WithEncryption(tc.encCfg), parquet.BloomFilters(parquet.SplitBlockFilter(10, "name")))
			keys := &countingKeyRetriever{inner: tc.retriever}
			orig := newTrackingReaderAt(data)
			f, err := parquet.OpenFile(orig, int64(len(data)), parquet.WithDecryption(keys), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
			if err != nil {
				t.Fatalf("OpenFile: %v", err)
			}

			origReads, keyCallsBefore := orig.reads.Load(), keys.calls.Load()
			orig.poisoned.Store(true)
			keys.fail.Store(true)

			fresh := newTrackingReaderAt(data)
			f2 := f.WithReaderAt(fresh)
			if _, _, err := f2.ReadPageIndex(); err != nil {
				t.Fatalf("f2.ReadPageIndex: %v", err)
			}

			r := parquet.NewReader(f2)
			defer r.Close()
			for _, src := range []struct {
				name string
				rgs  []parquet.RowGroup
			}{
				{name: "File.RowGroups", rgs: f2.RowGroups()},
				{name: "Reader.File.RowGroups", rgs: r.File().RowGroups()},
			} {
				if len(src.rgs) == 0 {
					t.Fatalf("%s returned empty slice", src.name)
				}
				rg := src.rgs[0]
				chunks := rg.ColumnChunks()
				if n, err := copyPages(chunks[0].Pages()); err != nil || n != int64(len(want)) {
					t.Fatalf("%s: name pages = (%d, %v), want (%d, nil)", src.name, n, err, len(want))
				}
				if _, err := chunks[0].ColumnIndex(); err != nil {
					t.Fatalf("%s: name ColumnIndex: %v", src.name, err)
				}
				if _, err := chunks[0].OffsetIndex(); err != nil {
					t.Fatalf("%s: name OffsetIndex: %v", src.name, err)
				}
				if ok, err := chunks[0].BloomFilter().Check(parquet.ValueOf("alice")); err != nil || !ok {
					t.Fatalf("%s: name BloomFilter.Check(alice) = (%v, %v), want (true, nil)", src.name, ok, err)
				}

				if tc.wantMiss {
					pages := chunks[1].Pages()
					_, err := pages.ReadPage()
					pages.Close()
					if !errors.Is(err, parquet.ErrKeyNotFound) {
						t.Fatalf("%s: value ReadPage err = %v, want ErrKeyNotFound", src.name, err)
					}
				} else if got, err := readAllRowsFromRowGroup[encryptionTestRow](rg); err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("%s: read rows = (%+v, %v), want (%+v, nil)", src.name, got, err, want)
				}
			}

			if keys.calls.Load() != keyCallsBefore {
				t.Fatalf("KeyRetriever called %d times after OpenFile, want 0", keys.calls.Load()-keyCallsBefore)
			}
			if orig.reads.Load() != origReads {
				t.Fatalf("original reader received reads after WithReaderAt")
			}
			if fresh.reads.Load() == 0 {
				t.Fatalf("expected reads on clone reader, got 0")
			}
		})
	}
}

func TestFileWithReaderAtConcurrent(t *testing.T) {
	data, want := buildWithReaderAtTestFile(t, 3, parquet.BloomFilterCompression(&parquet.Gzip))
	f := openParquet(t, data, parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))

	const workers = 8
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(id int) {
			defer wg.Done()
			target := f
			if id%2 == 1 {
				target = f.WithReaderAt(bytes.NewReader(data))
			}
			if _, _, err := target.ReadPageIndex(); err != nil {
				t.Errorf("worker %d ReadPageIndex: %v", id, err)
			}
			for rgIdx, rg := range target.RowGroups() {
				if got, err := readAllRowsFromRowGroup[withReaderAtRow](rg); err != nil || !reflect.DeepEqual(got, want[rgIdx*20:(rgIdx+1)*20]) {
					t.Errorf("worker %d rg %d read err=%v", id, rgIdx, err)
				}
				for colIdx, cc := range rg.ColumnChunks() {
					if _, err := cc.ColumnIndex(); err != nil {
						t.Errorf("worker %d rg %d col %d ColumnIndex: %v", id, rgIdx, colIdx, err)
					}
					if _, err := cc.OffsetIndex(); err != nil {
						t.Errorf("worker %d rg %d col %d OffsetIndex: %v", id, rgIdx, colIdx, err)
					}
					if bf := cc.BloomFilter(); bf != nil {
						if _, err := bf.Check(parquet.ValueOf("a")); err != nil {
							t.Errorf("worker %d rg %d col %d BloomFilter: %v", id, rgIdx, colIdx, err)
						}
					}
				}
			}
			if n, err := copyPages(target.Root().Column("id").Pages()); err != nil || n != int64(len(want)) {
				t.Errorf("worker %d root pages = (%d, %v), want (%d, nil)", id, n, err, len(want))
			}
		}(i)
	}
	wg.Wait()

	footerKey := aes128Key(0x10)
	colKeys := map[string][]byte{"name": aes128Key(0x20), "value": aes128Key(0x30)}
	encData := writeParquet(t, []encryptionTestRow{{Name: "alice", Value: 1}},
		parquet.WithEncryption(&parquet.EncryptionConfig{EncryptedFooter: true, FooterKey: footerKey, ColumnKeys: colKeys}),
	)
	keys := &countingKeyRetriever{inner: &staticKeyRetriever{footerKey: footerKey, columnKeys: colKeys}}
	ef := openParquet(t, encData, parquet.WithDecryption(keys), parquet.SkipPageIndex(true))
	keyCallsBefore := keys.calls.Load()
	wg.Add(workers)
	for i := range workers {
		go func(id int) {
			defer wg.Done()
			target := ef
			if id%2 == 1 {
				target = ef.WithReaderAt(bytes.NewReader(encData))
			}
			if _, _, err := target.ReadPageIndex(); err != nil {
				t.Errorf("encrypted worker %d ReadPageIndex: %v", id, err)
			}
		}(i)
	}
	wg.Wait()
	if keys.calls.Load() != keyCallsBefore {
		t.Fatalf("concurrent ReadPageIndex invoked KeyRetriever %d times, want 0", keys.calls.Load()-keyCallsBefore)
	}
}

func TestFileWithReaderAtSingleRowGroupReaderFileViewConcurrent(t *testing.T) {
	data, want := buildWithReaderAtTestFile(t, 1, parquet.BloomFilterCompression(&parquet.Gzip))
	orig := newTrackingReaderAt(data)
	f, err := parquet.OpenFile(orig, int64(len(data)), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}

	checkLazyMeta := func(label string, rg parquet.RowGroup) {
		for _, cc := range rg.ColumnChunks() {
			if _, err := cc.ColumnIndex(); err != nil {
				t.Errorf("%s ColumnIndex: %v", label, err)
			}
			if _, err := cc.OffsetIndex(); err != nil {
				t.Errorf("%s OffsetIndex: %v", label, err)
			}
			if bf := cc.BloomFilter(); bf != nil {
				if ok, err := bf.Check(parquet.ValueOf("a")); err != nil || !ok {
					t.Errorf("%s BloomFilter.Check(a) = (%v, %v), want (true, nil)", label, ok, err)
				}
			}
		}
	}

	const workers = 4
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers * 2)

	for range workers {
		go func() {
			defer wg.Done()
			<-start
			checkLazyMeta("orig", f.RowGroups()[0])
		}()
		go func() {
			defer wg.Done()
			<-start
			fresh := newTrackingReaderAt(data)
			clone := f.WithReaderAt(fresh)
			r := parquet.NewReader(clone)
			defer r.Close()
			rgs := r.File().RowGroups()
			if len(rgs) != 1 {
				t.Errorf("NewReader(clone).File().RowGroups() len = %d, want 1", len(rgs))
				return
			}
			got, err := readAllRowsFromRowGroup[withReaderAtRow](rgs[0])
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("clone FileView rows err=%v len=%d", err, len(got))
			}
			checkLazyMeta("clone FileView", rgs[0])
			if fresh.reads.Load() == 0 {
				t.Errorf("expected reads on clone reader, got 0")
			}
		}()
	}

	close(start)
	wg.Wait()
}
