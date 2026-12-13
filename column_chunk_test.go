// These tests look at buffer reuse via sync.Pool, which does not work under
// the race detector.  There also seems to be a platform difference on s390x,
// so we skip the tests in those cases.
//go:build !race && !s390x

package parquet_test

import (
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/variant"
)

func BenchmarkColumnChunkScan(b *testing.B) {
	benchmarkColumnChunkScan[benchmarkRowType](b)
	benchmarkColumnChunkScan[booleanColumn](b)
	benchmarkColumnChunkScan[int32Column](b)
	benchmarkColumnChunkScan[int64Column](b)
	benchmarkColumnChunkScan[floatColumn](b)
	benchmarkColumnChunkScan[doubleColumn](b)
	benchmarkColumnChunkScan[byteArrayColumn](b)
	benchmarkColumnChunkScan[fixedLenByteArrayColumn](b)
	benchmarkColumnChunkScan[stringColumn](b)
	benchmarkColumnChunkScan[indexedStringColumn](b)
	benchmarkColumnChunkScan[uuidColumn](b)
	benchmarkColumnChunkScan[timeColumn](b)
	benchmarkColumnChunkScan[timeInMillisColumn](b)
	benchmarkColumnChunkScan[mapColumn](b)
	benchmarkColumnChunkScan[decimalColumn](b)
	benchmarkColumnChunkScan[contact](b)
	benchmarkColumnChunkScan[paddedBooleanColumn](b)
	benchmarkColumnChunkScan[optionalInt32Column](b)
}

func benchmarkColumnChunkScan[Row generator[Row]](b *testing.B) {
	var model Row
	b.Run(reflect.TypeOf(model).Name(), func(b *testing.B) {
		var (
			f     = fileWithRows[Row](benchmarkNumRows)
			cc    = f.RowGroups()[0].ColumnChunks()[0]
			vbuf  = make([]parquet.Value, 1024)
			count = 0
		)

		b.ResetTimer()
		for b.Loop() {
			// Read all values in all pages.
			pages := cc.Pages()
			for {
				page, err := pages.ReadPage()
				if err == io.EOF {
					break
				}
				if err != nil {
					panic(err)
				}

				values := page.Values()
				for {
					n, err := values.ReadValues(vbuf)
					count += n
					if n < len(vbuf) || err != nil {
						break
					}
				}
				parquet.Release(page)
			}
			pages.Close()
		}
		b.ReportMetric(float64(count)/b.Elapsed().Seconds(), "values/s")
	})
}

func TestColumnChunkAllocs(t *testing.T) {
	testColumnChunkScan[benchmarkRowType](t)
	testColumnChunkScan[booleanColumn](t)
	testColumnChunkScan[int32Column](t)
	testColumnChunkScan[int64Column](t)
	testColumnChunkScan[floatColumn](t)
	testColumnChunkScan[doubleColumn](t)
	testColumnChunkScan[byteArrayColumn](t)
	testColumnChunkScan[fixedLenByteArrayColumn](t)
	testColumnChunkScan[stringColumn](t)
	testColumnChunkScan[indexedStringColumn](t)
	testColumnChunkScan[uuidColumn](t)
	testColumnChunkScan[timeColumn](t)
	testColumnChunkScan[timeInMillisColumn](t)
	testColumnChunkScan[mapColumn](t)
	testColumnChunkScan[decimalColumn](t)
	testColumnChunkScan[contact](t)
	testColumnChunkScan[paddedBooleanColumn](t)
	testColumnChunkScan[optionalInt32Column](t)
}

func testColumnChunkScan[Row generator[Row]](t *testing.T) {
	var (
		model   Row
		numRows = benchmarkNumRows * 5 // This is enough to get several pages of each type.
		runs    = 10
	)

	t.Run(reflect.TypeOf(model).Name(), func(t *testing.T) {
		f := fileWithRows[Row](numRows)
		cc := f.RowGroups()[0].ColumnChunks()[0]

		offsetIndex, err := cc.OffsetIndex()
		if err != nil {
			panic(err)
		}

		numPages := offsetIndex.NumPages()

		allocPerRun := allocBytesPerRun(runs, func() {
			// Iterate through all pages and return them to the pool.
			// Value/offset buffers should be reused each run.
			pages := cc.Pages()
			defer pages.Close()
			for {
				page, err := pages.ReadPage()
				if err == io.EOF {
					break
				}
				if err != nil {
					panic(err)
				}
				parquet.Release(page)
			}
		})

		// Remaining alloc consists of format.PageHeader, bufferedPage, FilePages, etc.
		// Note: With Null[T] types for optional fields, PageHeader is slightly larger
		// (~328 bytes) because it embeds values inline instead of using pointers,
		// but this eliminates heap allocations during thrift decoding.
		avgAllocPerPage := allocPerRun / uint64(numPages)

		// NaNCount adds 32 bytes to PageHeader through the two embedded statistics structs.
		if int(avgAllocPerPage) > 1200 {
			t.Errorf("avg alloc per page should be at most 1200 bytes, got %d", avgAllocPerPage)
		}
	})
}

func fileWithRows[Row generator[Row]](numRows int) *parquet.File {
	prng := rand.New(rand.NewSource(0))
	rows := make([]Row, numRows)
	for i := range rows {
		rows[i] = rows[i].generate(prng)
	}

	buf := bytes.Buffer{}
	writer := parquet.NewGenericWriter[Row](&buf)
	_, err := writer.Write(rows)
	if err != nil {
		panic(err)
	}
	err = writer.Close()
	if err != nil {
		panic(err)
	}

	f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		panic(err)
	}

	return f
}

// allocBytesPerRun is like testing.AllocsPerRun but finds the average
// number of bytes allocated instead of the number of allocations.
func allocBytesPerRun(runs int, f func()) (avg uint64) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))

	// Warm up the function
	f()

	// Measure the starting statistics
	var memstats runtime.MemStats
	runtime.ReadMemStats(&memstats)
	start := memstats.TotalAlloc

	// Run the function the specified number of times
	for range runs {
		f()
	}

	// Read the final statistics
	runtime.ReadMemStats(&memstats)

	// Average the mallocs over the runs (not counting the warm-up).
	return (memstats.TotalAlloc - start) / uint64(runs)
}

func TestDictionaryPoolReuseAllocs(t *testing.T) {
	if os.Getenv("PARQUETGODEBUG") != "" {
		t.Skip("buffer pool reuse checks require PARQUETGODEBUG unset")
	}

	const (
		cardinality = 512
		numRows     = 4096
		runs        = 20
	)

	t.Run("NonEscapingReadPage", func(t *testing.T) {
		type wideDictRow struct {
			Str string `parquet:"str,dict"`
			I64 int64  `parquet:"i64,dict"`
		}
		rows := make([]wideDictRow, numRows)
		pad := strings.Repeat("x", 120)
		for i := range rows {
			k := i % cardinality
			rows[i] = wideDictRow{Str: fmt.Sprintf("%s-%04d", pad, k), I64: int64(100000 + k)}
		}
		f := openParquet(t, writeParquet(t, rows, parquet.Compression(&parquet.Zstd)))
		for colIdx, col := range f.Metadata().RowGroups[0].Columns {
			if col.MetaData.DictionaryPageOffset == 0 {
				t.Fatalf("col %d expected dictionary page", colIdx)
			}
		}
		for colIdx, cc := range f.RowGroups()[0].ColumnChunks() {
			avg := allocBytesPerRun(runs, func() {
				pages := cc.Pages()
				for {
					p, err := pages.ReadPage()
					if err == io.EOF {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
					parquet.Release(p)
				}
				if err := pages.Close(); err != nil {
					t.Fatal(err)
				}
			})
			if avg > 4096 {
				t.Errorf("col %d avg alloc = %d B/run, want <= 4096", colIdx, avg)
			}
		}
	})

	t.Run("NumericGenericReader", func(t *testing.T) {
		type numDictRow struct {
			A int64   `parquet:"a,dict"`
			B int64   `parquet:"b,dict"`
			C float64 `parquet:"c,dict"`
			D int32   `parquet:"d,dict"`
		}
		const numRGs = 8
		rows := make([]numDictRow, numRGs*numRows)
		for rg := range numRGs {
			for i := range numRows {
				k := i % cardinality
				rows[rg*numRows+i] = numDictRow{
					A: int64(rg*10000 + k),
					B: int64(rg*20000 + k*7),
					C: float64(rg*1000+k) * 0.5,
					D: int32(rg*1000 + k*3),
				}
			}
		}
		f := openParquet(t, writeParquet(t, rows,
			parquet.Compression(&parquet.Zstd),
			parquet.MaxRowsPerRowGroup(numRows),
		))
		if len(f.RowGroups()) != numRGs {
			t.Fatalf("row groups = %d, want %d", len(f.RowGroups()), numRGs)
		}
		for rgIdx, rg := range f.Metadata().RowGroups {
			for colIdx, col := range rg.Columns {
				if col.MetaData.DictionaryPageOffset == 0 {
					t.Fatalf("rg %d col %d expected dictionary page", rgIdx, colIdx)
				}
			}
		}
		out := make([]numDictRow, 256)
		// 8 row groups x 4 numeric dictionaries = ~115 KiB of dictionary buffers
		// alone when unpooled (~199 KiB/run total); pooled reuse drops it to ~84 KiB/run.
		avg := allocBytesPerRun(runs, func() {
			r := parquet.NewGenericReader[numDictRow](f)
			for {
				_, err := r.Read(out)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		})
		if avg > 120_000 {
			t.Errorf("numeric GenericReader (%d row groups) avg alloc = %d B/run, want <= 120000", numRGs, avg)
		}
	})

	t.Run("VariantReader", func(t *testing.T) {
		pad := strings.Repeat("v", 120)
		vals := make([]*variant.Value, numRows)
		for i := range vals {
			k := i % cardinality
			v := variant.MakeObject([]variant.Field{
				{Name: "s", Value: variant.String(fmt.Sprintf("%s-%04d", pad, k))},
				{Name: "n", Value: variant.Int64(int64(k))},
			})
			vals[i] = &v
		}
		schema := parquet.Group{
			"s": parquet.Encoded(parquet.String(), &parquet.RLEDictionary),
			"n": parquet.Encoded(parquet.Int(64), &parquet.RLEDictionary),
		}
		f := openParquet(t, buildVariantFile(t, schema, vals))
		dictCols := 0
		for _, col := range f.Metadata().RowGroups[0].Columns {
			if col.MetaData.DictionaryPageOffset > 0 {
				dictCols++
			}
		}
		if dictCols < 2 {
			t.Fatalf("expected at least 2 dictionary-encoded columns, got %d", dictCols)
		}
		const numRGs = 16
		rgs := make([]parquet.RowGroup, numRGs)
		for i := range rgs {
			rgs[i] = f.RowGroups()[0]
		}
		multi := parquet.MultiRowGroup(rgs...)
		avg := allocBytesPerRun(5, func() {
			r, err := parquet.NewVariantReader(multi, "var")
			if err != nil {
				t.Fatal(err)
			}
			_ = r.Path("s")
			_ = r.Path("n")
			for {
				_, err := r.Next(256)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		})
		if avg > 400_000 {
			t.Errorf("VariantReader (%d row groups) avg alloc = %d B/run, want <= 400000", numRGs, avg)
		}
	})
}

func TestWriterIndexedColumnBufferPooling(t *testing.T) {
	check := func(name string, write func()) {
		t.Run(name, func(t *testing.T) {
			if got := allocBytesPerRun(10, write); got > 256<<10 {
				t.Fatalf("allocBytesPerRun = %d bytes, want <= %d", got, 256<<10)
			}
		})
	}
	small := buildRows(256, makeIndexedPoolRow)
	capped := buildRows(32_768, makeIndexedPoolRow)
	boolRows := buildRows(256, func(i int) indexedBoolPoolRow {
		return indexedBoolPoolRow{indexedPoolRow: makeIndexedPoolRow(i), Active: i%2 == 0}
	})
	check("SmallFile256", func() {
		w := parquet.NewGenericWriter[indexedPoolRow](io.Discard, parquet.PageBufferSize(1<<20), parquet.WriteBufferSize(0))
		if _, err := w.Write(small); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	})
	check("RowGroupCapped32k", func() {
		w := parquet.NewGenericWriter[indexedPoolRow](io.Discard, parquet.MaxRowsPerRowGroup(16384), parquet.PageBufferSize(1<<20), parquet.WriteBufferSize(0))
		if _, err := w.Write(capped); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	})
	check("BoolDict256", func() {
		w := parquet.NewGenericWriter[indexedBoolPoolRow](io.Discard, parquet.PageBufferSize(1<<20), parquet.WriteBufferSize(0))
		if _, err := w.Write(boolRows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
