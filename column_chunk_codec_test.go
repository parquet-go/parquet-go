package parquet_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/compress/gzip"
	"github.com/parquet-go/parquet-go/compress/snappy"
	"github.com/parquet-go/parquet-go/compress/uncompressed"
	"github.com/parquet-go/parquet-go/compress/zstd"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

type mixedCodecRow struct {
	X int64  `parquet:"x"`
	S string `parquet:"s,dict"`
}

// writeMixedCodecFile returns a file with one row group per codec, each row
// group compressed with its own codec. Tools that append row groups without
// recompressing them, such as parquet-java's ParquetFileWriter.appendFile,
// write files like this. parquet-go always uses one codec per column, so the
// file is assembled from the row groups of single-codec files.
func writeMixedCodecFile(t *testing.T, dataPageVersion int, codecs []compress.Codec, rowsPerGroup int) ([]byte, []mixedCodecRow) {
	t.Helper()

	out := []byte("PAR1")
	var meta format.FileMetaData
	var want []mixedCodecRow

	for i, codec := range codecs {
		rows := make([]mixedCodecRow, rowsPerGroup)
		for j := range rows {
			n := i*rowsPerGroup + j
			rows[j] = mixedCodecRow{X: int64(n), S: fmt.Sprintf("value-%d", n%3)}
		}
		want = append(want, rows...)

		buf := new(bytes.Buffer)
		w := parquet.NewGenericWriter[mixedCodecRow](buf,
			parquet.Compression(codec),
			parquet.DataPageVersion(dataPageVersion),
		)
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}
		src := f.Metadata()
		if len(src.RowGroups) != 1 {
			t.Fatalf("expected one row group, got %d", len(src.RowGroups))
		}
		if i == 0 {
			meta = *src
			meta.RowGroups = nil
			meta.NumRows = 0
		}

		rg := src.RowGroups[0]
		rg.Columns = slices.Clone(rg.Columns)
		rg.Ordinal = int16(i)
		for k := range rg.Columns {
			cc := &rg.Columns[k]
			md := &cc.MetaData
			if md.Codec != codec.CompressionCodec() {
				t.Fatalf("column chunk codec is %v, want %v", md.Codec, codec.CompressionCodec())
			}
			start := md.DataPageOffset
			if md.DictionaryPageOffset != 0 && md.DictionaryPageOffset < start {
				start = md.DictionaryPageOffset
			}
			shift := int64(len(out)) - start
			out = append(out, buf.Bytes()[start:start+md.TotalCompressedSize]...)

			md.DataPageOffset += shift
			if md.DictionaryPageOffset != 0 {
				md.DictionaryPageOffset += shift
			}
			if k == 0 {
				rg.FileOffset = start + shift
			}
			cc.FileOffset = 0
			// The page indexes and bloom filters are not copied.
			cc.OffsetIndexOffset, cc.OffsetIndexLength = 0, 0
			cc.ColumnIndexOffset, cc.ColumnIndexLength = 0, 0
			md.BloomFilterOffset, md.BloomFilterLength = 0, 0
		}
		meta.RowGroups = append(meta.RowGroups, rg)
		meta.NumRows += rg.NumRows
	}

	footer, err := thrift.Marshal(&thrift.CompactProtocol{}, &meta)
	if err != nil {
		t.Fatal(err)
	}
	out = append(out, footer...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(footer)))
	out = append(out, "PAR1"...)
	return out, want
}

func TestReadRowGroupsWithDifferentCodecs(t *testing.T) {
	tests := []struct {
		name   string
		codecs []compress.Codec
	}{
		{"uncompressed then gzip", []compress.Codec{&uncompressed.Codec{}, &gzip.Codec{}}},
		{"gzip then uncompressed", []compress.Codec{&gzip.Codec{}, &uncompressed.Codec{}}},
		{"snappy then zstd then gzip", []compress.Codec{&snappy.Codec{}, &zstd.Codec{}, &gzip.Codec{}}},
	}

	for _, test := range tests {
		for _, version := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/v%d", test.name, version), func(t *testing.T) {
				data, want := writeMixedCodecFile(t, version, test.codecs, 5)

				got, err := parquet.Read[mixedCodecRow](bytes.NewReader(data), int64(len(data)))
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(got, want) {
					t.Errorf("rows mismatch\nwant: %v\ngot:  %v", want, got)
				}
			})
		}
	}
}
