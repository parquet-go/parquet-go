package parquet

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"reflect"
	"testing"

	"github.com/parquet-go/parquet-go/format"
)

type dictFallbackBufferSizeRow struct {
	ReqString string   `parquet:"req_string,dict"`
	ReqInt64  int64    `parquet:"req_int64,dict"`
	ReqFixed  [16]byte `parquet:"req_fixed,dict"`
	OptString *string  `parquet:"opt_string,optional,dict"`
	RepString []string `parquet:"rep_string,dict"`
}

func makeDictFallbackBufferSizeRows(n int) []dictFallbackBufferSizeRow {
	rows := make([]dictFallbackBufferSizeRow, n)
	for i := range rows {
		var fixed [16]byte
		binary.LittleEndian.PutUint64(fixed[:8], uint64(i))
		binary.LittleEndian.PutUint64(fixed[8:], ^uint64(i))

		var opt *string
		if i%5 != 0 {
			s := fmt.Sprintf("opt-value-%016d", i)
			opt = &s
		}

		var rep []string
		switch i % 7 {
		case 0:
			rep = []string{}
		case 1:
			rep = []string{fmt.Sprintf("rep-only-%012d", i)}
		default:
			rep = []string{fmt.Sprintf("rep-a-%012d", i), fmt.Sprintf("rep-b-%012d", i)}
		}

		rows[i] = dictFallbackBufferSizeRow{
			ReqString: fmt.Sprintf("req-value-%016d", i),
			ReqInt64:  int64(i),
			ReqFixed:  fixed,
			OptString: opt,
			RepString: rep,
		}
	}
	return rows
}

func TestDictionaryFallbackBufferSize(t *testing.T) {
	const (
		pageBufferSize     = 1 << 20
		dictionaryMaxBytes = 4096
		numRows            = 1000
	)

	rows := makeDictFallbackBufferSizeRows(numRows)

	var out bytes.Buffer
	w := NewGenericWriter[dictFallbackBufferSizeRow](&out,
		PageBufferSize(pageBufferSize),
		DictionaryMaxBytes(dictionaryMaxBytes),
	)

	if _, err := w.Write(rows[:600]); err != nil {
		t.Fatalf("writing first batch: %v", err)
	}

	cols := w.ColumnWriters()
	if len(cols) != 5 {
		t.Fatalf("got %d columns, want 5", len(cols))
	}

	requiredMaxCap := map[int]int{
		0: 65536,  // req_string (BYTE_ARRAY)
		1: 196608, // req_int64 (INT64)
		2: 98304,  // req_fixed (FIXED_LEN_BYTE_ARRAY(16))
	}

	for _, c := range cols {
		if err := c.Flush(); err != nil {
			t.Fatalf("flushing column %d: %v", c.bufferIndex, err)
		}
		if !c.hasSwitchedToPlain {
			t.Fatalf("column %d: expected hasSwitchedToPlain to be true", c.bufferIndex)
		}
		if c.plainColumnBuffer == nil {
			t.Fatalf("column %d: expected fallback plainColumnBuffer to be initialized", c.bufferIndex)
		}
		if c.columnBuffer != c.plainColumnBuffer {
			t.Fatalf("column %d: expected columnBuffer to point to plainColumnBuffer after fallback", c.bufferIndex)
		}

		switch {
		case c.maxRepetitionLevel > 0:
			rep, ok := c.plainColumnBuffer.(*repeatedColumnBuffer)
			if !ok {
				t.Fatalf("column %d: expected *repeatedColumnBuffer, got %T", c.bufferIndex, c.plainColumnBuffer)
			}
			if gotCap := rep.base.Cap(); gotCap != 0 {
				t.Errorf("column %d: repeated plainColumnBuffer base cap = %d, want 0", c.bufferIndex, gotCap)
			}
		case c.maxDefinitionLevel > 0:
			opt, ok := c.plainColumnBuffer.(*optionalColumnBuffer)
			if !ok {
				t.Fatalf("column %d: expected *optionalColumnBuffer, got %T", c.bufferIndex, c.plainColumnBuffer)
			}
			if gotCap := opt.base.Cap(); gotCap != 0 {
				t.Errorf("column %d: optional plainColumnBuffer base cap = %d, want 0", c.bufferIndex, gotCap)
			}
		default:
			maxCap, ok := requiredMaxCap[int(c.bufferIndex)]
			if !ok {
				t.Fatalf("unexpected required column index %d", c.bufferIndex)
			}
			gotCap := c.plainColumnBuffer.Cap()
			if gotCap <= 0 || gotCap > maxCap {
				t.Errorf("column %d: plainColumnBuffer cap = %d, want in (0, %d] (bufferSize=%d)",
					c.bufferIndex, gotCap, maxCap, c.bufferSize)
			}
		}
	}

	if _, err := w.Write(rows[600:]); err != nil {
		t.Fatalf("writing second batch: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("closing writer: %v", err)
	}

	f, err := OpenFile(bytes.NewReader(out.Bytes()), int64(out.Len()))
	if err != nil {
		t.Fatalf("opening written file: %v", err)
	}
	if len(f.Metadata().RowGroups) != 1 {
		t.Fatalf("got %d row groups, want 1", len(f.Metadata().RowGroups))
	}
	for i, col := range f.Metadata().RowGroups[0].Columns {
		var hasDictDataPage, hasPlainDataPage bool
		for _, stat := range col.MetaData.EncodingStats {
			if stat.Count <= 0 || (stat.PageType != format.DataPage && stat.PageType != format.DataPageV2) {
				continue
			}
			switch stat.Encoding {
			case format.RLEDictionary:
				hasDictDataPage = true
			case format.Plain:
				hasPlainDataPage = true
			}
		}
		if !hasDictDataPage || !hasPlainDataPage {
			t.Errorf("column %d: encoding stats missing expected data pages (hasDict=%v hasPlain=%v): %+v",
				i, hasDictDataPage, hasPlainDataPage, col.MetaData.EncodingStats)
		}
	}

	got, err := Read[dictFallbackBufferSizeRow](bytes.NewReader(out.Bytes()), int64(out.Len()))
	if err != nil {
		t.Fatalf("reading back rows: %v", err)
	}
	if len(got) != len(rows) {
		t.Fatalf("read %d rows, want %d", len(got), len(rows))
	}
	for i := range rows {
		if !reflect.DeepEqual(got[i], rows[i]) {
			t.Fatalf("row %d mismatch:\n got: %#v\nwant: %#v", i, got[i], rows[i])
		}
	}
}

func BenchmarkDictionaryFallbackToPlain(b *testing.B) {
	const (
		pageBufferSize     = 1 << 20
		dictionaryMaxBytes = 4096
		numRows            = 1000
	)

	rows := makeDictFallbackBufferSizeRows(numRows)

	b.ReportAllocs()
	for b.Loop() {
		w := NewGenericWriter[dictFallbackBufferSizeRow](io.Discard,
			PageBufferSize(pageBufferSize),
			DictionaryMaxBytes(dictionaryMaxBytes),
		)
		if _, err := w.Write(rows[:600]); err != nil {
			b.Fatal(err)
		}
		for _, c := range w.ColumnWriters() {
			if err := c.Flush(); err != nil {
				b.Fatal(err)
			}
		}
		if _, err := w.Write(rows[600:]); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
