package parquet

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"math"
	"testing"

	"github.com/parquet-go/parquet-go/format"
)

func TestAADOrdinal(t *testing.T) {
	tests := []struct {
		kind    string
		n       int
		want    int16
		wantErr bool
	}{
		{kind: "row group", n: 0, want: 0},
		{kind: "column", n: 1, want: 1},
		{kind: "page", n: math.MaxInt16, want: math.MaxInt16},
		{kind: "page", n: math.MaxInt16 + 1, wantErr: true},
		{kind: "column", n: math.MaxInt16 + 1, wantErr: true},
		{kind: "row group", n: -1, wantErr: true},
		{kind: "page", n: math.MaxInt32, wantErr: true},
	}
	for _, test := range tests {
		got, err := aadOrdinal(test.kind, test.n)
		if test.wantErr {
			var ordErr *aadOrdinalError
			if !errors.As(err, &ordErr) {
				t.Fatalf("aadOrdinal(%q, %d) err = %v, want aadOrdinalError", test.kind, test.n, err)
			}
			if ordErr.kind != test.kind || ordErr.ordinal != int64(test.n) {
				t.Fatalf("aadOrdinal(%q, %d) error = %+v", test.kind, test.n, ordErr)
			}
			if got != 0 {
				t.Fatalf("aadOrdinal(%q, %d) = %d, want 0 on error", test.kind, test.n, got)
			}
			continue
		}
		if err != nil {
			t.Fatalf("aadOrdinal(%q, %d): %v", test.kind, test.n, err)
		}
		if got != test.want {
			t.Fatalf("aadOrdinal(%q, %d) = %d, want %d", test.kind, test.n, got, test.want)
		}
	}
}

func testEncryptionConfig() *EncryptionConfig {
	return &EncryptionConfig{
		FooterKey:       bytes.Repeat([]byte{1}, 16),
		EncryptedFooter: true,
		FileIdentifier:  []byte("ordinal!"),
	}
}

type ordinalRow struct {
	V int32 `parquet:"v"`
}

// TestEncryptedPageOrdinalBoundary forces the page counter to the int16
// boundary so the check runs without writing 32768 pages.
func TestEncryptedPageOrdinalBoundary(t *testing.T) {
	w := NewGenericWriter[ordinalRow](io.Discard, WithEncryption(testEncryptionConfig()))
	col := w.ColumnWriters()[0]

	col.numPages = math.MaxInt16
	if _, err := w.Write([]ordinalRow{{V: 1}}); err != nil {
		t.Fatalf("buffer page at ordinal %d: %v", math.MaxInt16, err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush page at ordinal %d: %v", math.MaxInt16, err)
	}
	if col.numPages != math.MaxInt16+1 {
		t.Fatalf("numPages = %d, want %d", col.numPages, math.MaxInt16+1)
	}

	if _, err := w.Write([]ordinalRow{{V: 2}}); err != nil {
		t.Fatalf("buffering the next page: %v", err)
	}
	err := col.Flush()
	var ordErr *aadOrdinalError
	if !errors.As(err, &ordErr) {
		t.Fatalf("flush past max page ordinal: %v", err)
	}
	if ordErr.kind != "page" || ordErr.ordinal != int64(math.MaxInt16)+1 {
		t.Fatalf("error = %+v", ordErr)
	}
}

// TestUnencryptedPageOrdinalUnaffected writes a page whose counter is past
// the encryption limit. Unencrypted files do not put that counter in an AAD.
func TestUnencryptedPageOrdinalUnaffected(t *testing.T) {
	var buf bytes.Buffer
	w := NewGenericWriter[ordinalRow](&buf, PageBufferSize(1))
	col := w.ColumnWriters()[0]
	col.numPages = math.MaxInt16 + 8
	if _, err := w.Write([]ordinalRow{{V: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]ordinalRow, 1)
	n, err := NewGenericReader[ordinalRow](f).Read(rows)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != 1 || rows[0].V != 1 {
		t.Fatalf("read %+v n=%d", rows[:n], n)
	}
}

func TestEncryptedRowGroupOrdinalBoundary(t *testing.T) {
	w := NewGenericWriter[ordinalRow](io.Discard, WithEncryption(testEncryptionConfig()))
	base := w.base.writer

	base.nextRowGroupOrdinal.Store(math.MaxInt16)
	ok := w.BeginRowGroup()
	if ok.columns[0].rowGroupOrdinal != math.MaxInt16 || ok.columns[0].ordinalErr != nil {
		t.Fatalf("ordinal=%d err=%v", ok.columns[0].rowGroupOrdinal, ok.columns[0].ordinalErr)
	}
	if _, err := ok.WriteRows([]Row{{Int32Value(1)}}); err != nil {
		t.Fatalf("row group ordinal %d: %v", math.MaxInt16, err)
	}
	if _, err := ok.Commit(); err != nil {
		t.Fatalf("commit row group ordinal %d: %v", math.MaxInt16, err)
	}

	base.nextRowGroupOrdinal.Store(uint32(math.MaxInt16) + 1)
	bad := w.BeginRowGroup()
	if bad.columns[0].ordinalErr == nil {
		t.Fatal("expected row group ordinal error")
	}
	if _, err := bad.WriteRows([]Row{{Int32Value(2)}}); err != nil {
		t.Fatal(err)
	}
	_, err := bad.Commit()
	var ordErr *aadOrdinalError
	if !errors.As(err, &ordErr) {
		t.Fatalf("row group ordinal %d: %v", math.MaxInt16+1, err)
	}
	if ordErr.kind != "row group" || ordErr.ordinal != int64(math.MaxInt16)+1 {
		t.Fatalf("error = %+v", ordErr)
	}
}

func TestReaderKeepsWrappedRowGroupOrdinal(t *testing.T) {
	f := &File{decryption: &DecryptionConfig{}}
	n := math.MaxInt16 + 2
	f.metadata.RowGroups = make([]format.RowGroup, n)
	if err := f.decryptAllColumnMetadata(); err != nil {
		t.Fatal(err)
	}
	if got := f.metadata.RowGroups[n-1].Ordinal; got != legacyAADOrdinal(n-1) {
		t.Fatalf("row group ordinal = %d, want %d", got, legacyAADOrdinal(n-1))
	}
}

func TestFileRowGroupColumnOrdinalWraps(t *testing.T) {
	n := math.MaxInt16 + 2
	cols := make([]format.ColumnChunk, n)
	columns := make([]*Column, n)
	for i := range columns {
		columns[i] = &Column{}
	}
	f := &File{decryption: &DecryptionConfig{}}
	g := &FileRowGroup{}
	if err := g.init(f, columns, &format.RowGroup{Columns: cols}, 0); err != nil {
		t.Fatal(err)
	}
	got := g.columns[n-1].(*FileColumnChunk).columnOrdinal
	if got != legacyAADOrdinal(n-1) {
		t.Fatalf("column ordinal = %d, want %d", got, legacyAADOrdinal(n-1))
	}
}

func TestSeekWrappedPageOrdinal(t *testing.T) {
	const past = math.MaxInt16 + 1
	pages := make([]format.PageLocation, past+1)
	for i := range pages {
		pages[i].FirstRowIndex = int64(i)
		pages[i].CompressedPageSize = 1
	}
	chunk := &FileColumnChunk{}
	chunk.offsetIndex.Store(&FileOffsetIndex{index: &format.OffsetIndex{PageLocations: pages}})

	// A seek that cannot move the section leaves the previous position alone.
	pages[past].Offset = -1
	failed := &FilePages{
		chunk: chunk,
		dec:   &filePagesDecryptionState{},
		index: 4,
		skip:  9,
	}
	failed.rbuf = bufio.NewReader(bytes.NewReader(nil))
	failed.section = *io.NewSectionReader(bytes.NewReader(make([]byte, 8)), 0, 8)
	if err := failed.SeekToRow(past); err == nil {
		t.Fatal("seek to a negative page offset succeeded")
	}
	if failed.index != 4 || failed.skip != 9 {
		t.Fatalf("failed seek changed position: index=%d skip=%d", failed.index, failed.skip)
	}

	pages[past].Offset = 0
	ok := &FilePages{
		chunk: chunk,
		dec:   &filePagesDecryptionState{},
	}
	ok.rbuf = bufio.NewReader(bytes.NewReader(nil))
	ok.section = *io.NewSectionReader(bytes.NewReader(make([]byte, 8)), 0, 8)
	if err := ok.SeekToRow(past); err != nil {
		t.Fatal(err)
	}
	if ok.index != past || ok.dec.dataPageOrd != legacyAADOrdinal(past) {
		t.Fatalf("index=%d dataPageOrd=%d, want page %d ordinal %d", ok.index, ok.dec.dataPageOrd, past, legacyAADOrdinal(past))
	}
}

type ordinalTestKey struct{ key []byte }

func (k ordinalTestKey) FooterKey([]byte) ([]byte, error) { return k.key, nil }
func (k ordinalTestKey) ColumnKey([]string, []byte) ([]byte, error) {
	return k.key, nil
}

// TestEncryptedLegacyWrappedPageOrdinals reads a file whose page AADs use the
// int16 truncation released parquet-go writers produced past math.MaxInt16.
func TestEncryptedLegacyWrappedPageOrdinals(t *testing.T) {
	if legacyAADOrdinal(math.MaxInt16+1) != math.MinInt16 {
		t.Fatalf("legacy ordinal %d = %d, want %d", math.MaxInt16+1, legacyAADOrdinal(math.MaxInt16+1), int16(math.MinInt16))
	}
	legacyEncryptAADOrdinals = true
	t.Cleanup(func() { legacyEncryptAADOrdinals = false })

	const pages = math.MaxInt16 + 4 // 0..32770, so 32768 is in the middle of the tail
	type row struct {
		V int64 `parquet:"v"`
	}
	var buf bytes.Buffer
	w := NewGenericWriter[row](&buf, WithEncryption(testEncryptionConfig()))
	for i := range pages {
		if _, err := w.Write([]row{{V: int64(i)}}); err != nil {
			t.Fatalf("write row %d: %v", i, err)
		}
		if err := w.ColumnWriters()[0].Flush(); err != nil {
			t.Fatalf("flush row %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()), WithDecryption(ordinalTestKey{key: testEncryptionConfig().FooterKey}))
	if err != nil {
		t.Fatal(err)
	}
	if got := len(f.OffsetIndexes()[0].PageLocations); got != pages {
		t.Fatalf("pages = %d, want %d", got, pages)
	}

	r := NewGenericReader[row](f)
	defer r.Close()
	got := make([]row, pages)
	n, err := r.Read(got)
	if n != pages || (err != nil && !errors.Is(err, io.EOF)) {
		t.Fatalf("read rows: n=%d err=%v", n, err)
	}
	for i := range got {
		if got[i].V != int64(i) {
			t.Fatalf("row %d = %d", i, got[i].V)
		}
	}

	for _, target := range []int64{0, int64(pages / 2), math.MaxInt16, math.MaxInt16 + 1, int64(pages - 1)} {
		if err := r.SeekToRow(target); err != nil {
			t.Fatalf("SeekToRow(%d): %v", target, err)
		}
		var one [1]row
		n, err := r.Read(one[:])
		if n != 1 || (err != nil && !errors.Is(err, io.EOF)) {
			t.Fatalf("read after SeekToRow(%d): n=%d err=%v", target, n, err)
		}
		if one[0].V != target {
			t.Fatalf("SeekToRow(%d) = %d", target, one[0].V)
		}
	}
}
