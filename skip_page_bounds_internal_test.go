package parquet

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestSkipPageBoundsFloat16(t *testing.T) {
	one := float16Bytes(0x3C00)
	neg := float16Bytes(0xC000)
	zero := float16Bytes(0)
	schema := NewSchema("row", Group{"v": Optional(Leaf(float16Type{}))})

	t.Run("skipped values", func(t *testing.T) {
		f := writeFloat16Rows(t, schema, [][]byte{one, neg}, true, true)
		assertFloat16IndexOmitted(t, f)
		assertFloat16Values(t, f, [][]byte{one, neg})
	})
	t.Run("kept values", func(t *testing.T) {
		f := writeFloat16Rows(t, schema, [][]byte{neg, one}, false, true)
		index, err := f.RowGroups()[0].ColumnChunks()[0].ColumnIndex()
		if err != nil {
			t.Fatal(err)
		}
		if index.NumPages() != 2 || !index.IsAscending() {
			t.Fatalf("pages=%d ascending=%v, want 2/true", index.NumPages(), index.IsAscending())
		}
		if !bytes.Equal(index.MinValue(0).ByteArray(), neg) || !bytes.Equal(index.MaxValue(1).ByteArray(), one) {
			t.Fatalf("bounds = %x/%x, want %x/%x", index.MinValue(0).ByteArray(), index.MaxValue(1).ByteArray(), neg, one)
		}
		assertFloat16Values(t, f, [][]byte{neg, one})
	})
	t.Run("skipped zero", func(t *testing.T) {
		f := writeFloat16Rows(t, schema, [][]byte{zero}, true, false)
		assertFloat16IndexOmitted(t, f)
		stats := f.Metadata().RowGroups[0].Columns[0].MetaData.Statistics
		if stats.MinValue != nil || stats.MaxValue != nil {
			t.Fatalf("statistics min=%x max=%x, want none", stats.MinValue, stats.MaxValue)
		}
	})
	t.Run("kept zero", func(t *testing.T) {
		f := writeFloat16Rows(t, schema, [][]byte{zero}, false, false)
		index, err := f.RowGroups()[0].ColumnChunks()[0].ColumnIndex()
		if err != nil {
			t.Fatal(err)
		}
		if index.NumPages() != 1 || index.NullPage(0) || !bytes.Equal(index.MinValue(0).ByteArray(), zero) {
			t.Fatalf("zero page was not kept: pages=%d null=%v min=%x", index.NumPages(), index.NullPage(0), index.MinValue(0).ByteArray())
		}
	})
	t.Run("all nulls skipped", func(t *testing.T) {
		f := writeFloat16Rows(t, schema, [][]byte{nil, nil}, true, true)
		index, err := f.RowGroups()[0].ColumnChunks()[0].ColumnIndex()
		if err != nil {
			t.Fatal(err)
		}
		if index.NumPages() != 2 || !index.NullPage(0) || !index.NullPage(1) {
			t.Fatalf("null pages = %d/%v/%v, want 2/true/true", index.NumPages(), index.NullPage(0), index.NullPage(1))
		}
		assertFloat16Values(t, f, [][]byte{nil, nil})
	})
	t.Run("zero rows", func(t *testing.T) {
		f := writeFloat16Rows(t, schema, nil, true, false)
		if n := len(f.RowGroups()); n != 0 {
			t.Fatalf("row groups = %d, want 0", n)
		}
	})

	indexer := float16Type{}.NewColumnIndexer(0)
	indexer.IndexPage(1, 0, Value{}, Value{})
	if index := indexer.ColumnIndex(); len(index.NullPages) != 0 {
		t.Fatalf("missing bounds wrote %d pages", len(index.NullPages))
	}
	indexer.Reset()
	indexer.IndexPage(1, 0, FixedLenByteArrayValue(zero), FixedLenByteArrayValue(zero))
	index := indexer.ColumnIndex()
	if len(index.NullPages) != 1 || index.NullPages[0] || !bytes.Equal(index.MinValues[0], zero) {
		t.Fatalf("zero after reset = pages %v min %x", index.NullPages, index.MinValues)
	}
	indexer.IndexPage(1, 1, Value{}, Value{})
	index = indexer.ColumnIndex()
	if len(index.NullPages) != 2 || !index.NullPages[1] {
		t.Fatalf("null page after zero = %v", index.NullPages)
	}
	indexer.IndexPage(1, 0, Value{}, Value{})
	if index = indexer.ColumnIndex(); len(index.NullPages) != 0 {
		t.Fatalf("missing bounds after a zero page wrote %d pages", len(index.NullPages))
	}
}

func writeFloat16Rows(t *testing.T, schema *Schema, values [][]byte, skip, pagePerRow bool) *File {
	t.Helper()
	var buf bytes.Buffer
	opts := []WriterOption{schema}
	if skip {
		opts = append(opts, SkipPageBounds("v"))
	}
	if pagePerRow {
		opts = append(opts, PageBufferSize(1))
	}
	w := NewWriter(&buf, opts...)
	if pagePerRow {
		for _, v := range values {
			if _, err := w.WriteRows([]Row{float16Row(v)}); err != nil {
				t.Fatal(err)
			}
		}
	} else if len(values) > 0 {
		rows := make([]Row, len(values))
		for i, v := range values {
			rows[i] = float16Row(v)
		}
		if _, err := w.WriteRows(rows); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func float16Row(v []byte) Row {
	if v == nil {
		return Row{NullValue().Level(0, 0, 0)}
	}
	return Row{FixedLenByteArrayValue(v).Level(0, 1, 0)}
}

func assertFloat16IndexOmitted(t *testing.T, f *File) {
	t.Helper()
	column := f.Metadata().RowGroups[0].Columns[0]
	if column.ColumnIndexOffset != 0 || column.ColumnIndexLength != 0 {
		t.Fatalf("column index offset=%d length=%d, want 0/0", column.ColumnIndexOffset, column.ColumnIndexLength)
	}
	if _, err := f.RowGroups()[0].ColumnChunks()[0].ColumnIndex(); !errors.Is(err, ErrMissingColumnIndex) {
		t.Fatalf("ColumnIndex error = %v, want ErrMissingColumnIndex", err)
	}
}

func assertFloat16Values(t *testing.T, f *File, want [][]byte) {
	t.Helper()
	rows := f.RowGroups()[0].Rows()
	defer rows.Close()
	buf := make([]Row, len(want))
	n, err := rows.ReadRows(buf)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if n != len(want) {
		t.Fatalf("read %d rows, want %d", n, len(want))
	}
	for i := range n {
		buf[i] = buf[i].Clone()
	}
	if err := rows.SeekToRow(int64(len(want) - 1)); err != nil {
		t.Fatal(err)
	}
	one := make([]Row, 1)
	if _, err := rows.ReadRows(one); err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if !float16ValueEqual(one[0][0], want[len(want)-1]) {
		t.Fatalf("SeekToRow last = %x, want %x", one[0][0].ByteArray(), want[len(want)-1])
	}
	for i, v := range want {
		if !float16ValueEqual(buf[i][0], v) {
			t.Fatalf("row %d = %x null=%v, want %x", i, buf[i][0].ByteArray(), buf[i][0].IsNull(), v)
		}
	}
}

func float16ValueEqual(got Value, want []byte) bool {
	if want == nil {
		return got.IsNull()
	}
	return !got.IsNull() && bytes.Equal(got.ByteArray(), want)
}
