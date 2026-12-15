package parquet_test

import (
	"bytes"
	"io"
	"os"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// BenchmarkReadProjectedTrace scans two columns of the trace fixture, retaining
// the file metadata between scans as a caller using OpenFile would.
func BenchmarkReadProjectedTrace(b *testing.B) {
	data, err := os.ReadFile("testdata/trace.snappy.parquet")
	if err != nil {
		b.Fatal(err)
	}
	file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		b.Fatal(err)
	}
	type Target struct {
		Offset int64 `parquet:"kafka_offset"`
		Time   int64 `parquet:"timestamp_ms"`
	}
	conv, err := parquet.Convert(parquet.SchemaOf(new(Target)), file.Schema())
	if err != nil {
		b.Fatal(err)
	}
	group := parquet.ConvertRowGroup(parquet.MultiRowGroup(file.RowGroups()...), conv)

	b.Run("Rows", func(b *testing.B) {
		out := make([]parquet.Row, 128)
		b.ReportAllocs()
		for b.Loop() {
			rows := group.Rows()
			var count int64
			for {
				n, err := rows.ReadRows(out)
				count += int64(n)
				if err == io.EOF {
					break
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			if err := rows.Close(); err != nil {
				b.Fatal(err)
			}
			if count != file.NumRows() {
				b.Fatalf("read %d rows, want %d", count, file.NumRows())
			}
		}
		b.ReportMetric(float64(cap(out[0])), "row-cap")
	})
	b.Run("GenericReader", func(b *testing.B) {
		out := make([]Target, 128)
		b.ReportAllocs()
		for b.Loop() {
			reader := parquet.NewGenericReader[Target](file)
			var count int64
			for {
				n, err := reader.Read(out)
				count += int64(n)
				if err == io.EOF {
					break
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			if err := reader.Close(); err != nil {
				b.Fatal(err)
			}
			if count != file.NumRows() {
				b.Fatalf("read %d rows, want %d", count, file.NumRows())
			}
		}
	})
}
