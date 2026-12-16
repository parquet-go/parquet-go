package parquet_test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

type mergeRangeLeakRow struct {
	ID      int64    `parquet:"id"`
	Name    string   `parquet:"name,dict"`
	Payload string   `parquet:"payload"`
	Opt     *float64 `parquet:"opt,optional"`
	List    []int32  `parquet:"list,list"`
}

func writeSortedRangeLeakFile(t *testing.T, start, count int, version int) *parquet.File {
	t.Helper()
	rows := make([]mergeRangeLeakRow, count)
	for i := range rows {
		id := start + i
		rows[i] = mergeRangeLeakRow{
			ID:      int64(id),
			Name:    fmt.Sprintf("name-%04d", id%29),
			Payload: strings.Repeat("x", (id%17)+10),
		}
		if id%3 != 0 {
			v := float64(id) * 0.5
			rows[i].Opt = &v
		}
		for j := range id % 4 {
			rows[i].List = append(rows[i].List, int32(id+j))
		}
	}

	return openParquet(t, writeParquet(t, rows,
		parquet.SortingWriterConfig(parquet.SortingColumns(parquet.Ascending("id"))),
		parquet.DataPageVersion(version),
		parquet.PageBufferSize(512),
	))
}

func TestRowRangePagesRelease(t *testing.T) {
	if !withTracebufLeakCheck(t, "(*rangePages).ReadPage") {
		return
	}

	t.Run("DirectRange", func(t *testing.T) {
		parquet.TestRowRangeRowGroup(t)
		parquet.TestRowRangeRowGroupWriteRoundTrip(t)
	})
	collectTracebufLeaks(t)

	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("MergePartialOverlap/v%d", version), func(t *testing.T) {
			const nRows = 3000
			f1 := writeSortedRangeLeakFile(t, 0, nRows, version)
			f2 := writeSortedRangeLeakFile(t, 2000, nRows, version)

			merged, err := parquet.MergeRowGroups(
				[]parquet.RowGroup{f1.RowGroups()[0], f2.RowGroups()[0]},
				&parquet.RowGroupConfig{Schema: f1.Schema()},
				parquet.SortingRowGroupConfig(parquet.SortingColumns(parquet.Ascending("id"))),
			)
			if err != nil {
				t.Fatal(err)
			}

			var out bytes.Buffer
			w := parquet.NewWriter(&out,
				merged.Schema(),
				parquet.SortingWriterConfig(parquet.SortingColumns(parquet.Ascending("id"))),
			)
			if _, err := w.WriteRowGroup(merged); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			got, err := parquet.Read[mergeRangeLeakRow](bytes.NewReader(out.Bytes()), int64(out.Len()))
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 2*nRows {
				t.Fatalf("merged row count = %d, want %d", len(got), 2*nRows)
			}
			for i := 1; i < len(got); i++ {
				if got[i].ID < got[i-1].ID {
					t.Fatalf("merged rows out of order at %d: %d < %d", i, got[i].ID, got[i-1].ID)
				}
			}
		})
		collectTracebufLeaks(t)
	}
}
